//! Cloud-optimized `GeoTIFF` files: the header and its levels, and whole blocks of one level.
//!
//! `async-tiff` parses the IFDs and decodes the blocks; it gets its bytes through the byte source,
//! so the byte source's planning, cache and limits apply.

use crate::decode::DecodePool;
use crate::error::{Error, InvalidSnafu, LimitExceededSnafu, Result, UnsupportedSnafu};
use crate::header::{Header, HeaderLimits, Level, MetadataItem};
use crate::pixels::{Block, DataType, Pixels};
use crate::source::{ByteSource, OpenFile, ReadStats};
use crate::util::to_usize;
use async_tiff::decoder::DecoderRegistry;
use async_tiff::error::{AsyncTiffError, AsyncTiffResult};
use async_tiff::metadata::TiffMetadataReader;
use async_tiff::metadata::cache::ReadaheadMetadataCache;
use async_tiff::reader::AsyncFileReader;
use async_tiff::tags::{Compression, PhotometricInterpretation, SampleFormat};
use async_tiff::{ImageFileDirectory, TileByteRange, TypedArray};
use bytes::Bytes;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// `NewSubfileType` bits: a reduced-resolution image (an overview), a transparency mask.
const REDUCED: u32 = 1;
const MASK: u32 = 4;

/// The `GeoKey` value of a user-defined code.
const USER_DEFINED: u16 = 32767;

/// The `GTRasterTypeGeoKey` value of rasters whose pixels are points, not areas.
const PIXEL_IS_POINT: u16 = 2;

/// Per level: the IFD of its data and of its mask.
type LevelIfds = Vec<(ImageFileDirectory, Option<ImageFileDirectory>)>;

/// An opened COG: its header and the IFDs of its levels and masks.
#[derive(Debug)]
pub struct Cog {
    file: OpenFile,
    header: Header,
    ifds: LevelIfds,
}

impl Cog {
    /// The raster's header.
    pub fn header(&self) -> &Header {
        &self.header
    }

    /// The file it was opened from, in the version it had then.
    pub fn file(&self) -> &OpenFile {
        &self.file
    }

    /// Reads and checks the header of `file`. The byte source fetched the file's start when it
    /// was opened, so a COG's header usually costs no request of its own.
    pub(crate) async fn open(
        source: Arc<ByteSource>,
        file: OpenFile,
        limits: HeaderLimits,
    ) -> Result<Self> {
        // reads ahead as much as the open fetched, so a header that fits costs no request
        let open_bytes = file.fetch().open_bytes;
        let reader = TiffReader::new(source, file.clone());
        let cache = ReadaheadMetadataCache::new(reader.clone()).with_initial_size(open_bytes);
        let location = file.location().to_string();
        let mut meta = TiffMetadataReader::try_open(&cache)
            .await
            .map_err(|e| from_tiff(&location, e))?;
        let ifds = meta
            .read_all_ifds(&cache)
            .await
            .map_err(|e| from_tiff(&location, e))?;
        let (header, ifds) = check(&location, ifds, limits)?;
        Ok(Self { file, header, ifds })
    }

    /// The blocks `x` by `y` (in blocks) of `level`, decoded; cropped at the level's edges.
    pub(crate) async fn read_blocks(
        &self,
        source: Arc<ByteSource>,
        decode: &DecodePool,
        level: usize,
        x: Range<u64>,
        y: Range<u64>,
        limits: HeaderLimits,
    ) -> Result<(Block, ReadStats)> {
        let location = self.file.location().to_string();
        let (Some(info), Some((data_ifd, mask_ifd))) =
            (self.header.levels.get(level), self.ifds.get(level))
        else {
            return InvalidSnafu {
                location,
                message: format!("no level {level}"),
            }
            .fail();
        };
        let (columns, rows) = info.blocks();
        if x.start >= x.end || y.start >= y.end || x.end > columns || y.end > rows {
            return InvalidSnafu {
                location,
                message: format!("no blocks {x:?} by {y:?} in level {level}"),
            }
            .fail();
        }
        let x0 = x.start * info.block_width;
        let y0 = y.start * info.block_height;
        let width = (x.end * info.block_width).min(info.width) - x0;
        let height = (y.end * info.block_height).min(info.height) - y0;
        let decoded = width * height * self.header.data_type.size() as u64;
        if decoded > limits.max_decoded_bytes_per_read {
            return LimitExceededSnafu {
                what: format!("a read of {decoded} decoded bytes"),
            }
            .fail();
        }

        let reader = TiffReader::new(source, self.file.clone());
        let blocks: Vec<(u64, u64)> = y
            .clone()
            .flat_map(|by| x.clone().map(move |bx| (bx, by)))
            .collect();
        let fill = self.header.nodata.unwrap_or(0.0);
        let mut pixels = Pixels::filled(self.header.data_type, to_usize(width * height), fill);
        let data = fetch_and_decode(&reader, decode, data_ifd, &blocks, &location);
        let mask = async {
            match mask_ifd {
                Some(ifd) => fetch_and_decode(&reader, decode, ifd, &blocks, &location)
                    .await
                    .map(Some),
                None => Ok(None),
            }
        };
        let (data, mask) = futures::future::try_join(data, mask).await?;
        let stored = !data.is_empty() || mask.as_ref().is_some_and(|tiles| !tiles.is_empty());

        let area = Area {
            x0,
            y0,
            width,
            height,
            block_width: info.block_width,
            block_height: info.block_height,
        };
        for (block, decoded) in &data {
            copy_block(&mut pixels, decoded, *block, &area, &location)?;
        }
        let mask = mask.map(|tiles| {
            // missing mask blocks are invalid
            let mut valid = vec![false; to_usize(width * height)];
            for (block, decoded) in &tiles {
                copy_mask(&mut valid, decoded, *block, &area);
            }
            valid
        });
        Ok((
            Block {
                width: to_usize(width),
                height: to_usize(height),
                pixels,
                mask,
                stored,
            },
            reader.stats(),
        ))
    }
}

/// The rectangle of a read in a level's pixels, and the level's block size.
struct Area {
    x0: u64,
    y0: u64,
    width: u64,
    height: u64,
    block_width: u64,
    block_height: u64,
}

/// Fetches `blocks` of `ifd` with one read of the byte source and decodes each on a blocking
/// thread. Blocks without bytes (a sparse file) are left out.
async fn fetch_and_decode(
    reader: &TiffReader,
    decode: &DecodePool,
    ifd: &ImageFileDirectory,
    blocks: &[(u64, u64)],
    location: &str,
) -> Result<Vec<((u64, u64), TypedArray)>> {
    let present: Vec<(usize, usize)> = blocks
        .iter()
        .map(|&(x, y)| (to_usize(x), to_usize(y)))
        .filter(|&(x, y)| {
            !matches!(ifd.tile_byte_range(x, y), Some(TileByteRange::Chunky(r)) if r.is_empty())
        })
        .collect();
    if present.is_empty() {
        return Ok(Vec::new());
    }
    let tiles = ifd
        .fetch_tiles(&present, reader)
        .await
        .map_err(|e| from_tiff(location, e))?;
    let decodes = tiles.into_iter().map(|tile| {
        let location = location.to_string();
        let block = (tile.x() as u64, tile.y() as u64);
        async move {
            let decoded = decode
                .run(1, move || {
                    tile.decode(&DecoderRegistry::default())
                        .map(|array| array.into_inner().0)
                })
                .await
                .ok_or_else(|| {
                    InvalidSnafu {
                        location: location.clone(),
                        message: "a decode panicked".to_string(),
                    }
                    .build()
                })?
                .map_err(|e| from_tiff(&location, e))?;
            Ok::<_, Error>((block, decoded))
        }
    });
    futures::future::try_join_all(decodes).await
}

/// Copies the part of a decoded block that lies in the read into `pixels`.
fn copy_block(
    pixels: &mut Pixels,
    decoded: &TypedArray,
    (bx, by): (u64, u64),
    area: &Area,
    location: &str,
) -> Result<()> {
    macro_rules! copy {
        ($($ours:ident = $theirs:ident),*) => {
            match (pixels, decoded) {
                $((Pixels::$ours(out), TypedArray::$theirs(block)) => {
                    copy_rows(out, block, (bx, by), area);
                    Ok(())
                })*
                (out, _) => InvalidSnafu {
                    location: location.to_string(),
                    message: format!("a block decoded to another type than {:?}", out.data_type()),
                }
                .fail(),
            }
        };
    }
    copy!(
        U8 = UInt8,
        U16 = UInt16,
        U32 = UInt32,
        U64 = UInt64,
        I8 = Int8,
        I16 = Int16,
        I32 = Int32,
        I64 = Int64,
        F32 = Float32,
        F64 = Float64
    )
}

/// Copies a decoded mask block into `valid`; any non-zero value is valid.
fn copy_mask(valid: &mut [bool], decoded: &TypedArray, block: (u64, u64), area: &Area) {
    match decoded {
        TypedArray::Bool(values) => copy_rows(valid, values, block, area),
        TypedArray::UInt8(values) => {
            let values: Vec<bool> = values.iter().map(|&v| v != 0).collect();
            copy_rows(valid, &values, block, area);
        }
        // a mask of another type is ignored: every pixel stays invalid
        _ => {}
    }
}

/// Copies the rows of `block` (`block_width` by `block_height` samples) that lie in the area.
fn copy_rows<T: Copy>(out: &mut [T], block: &[T], (bx, by): (u64, u64), area: &Area) {
    let (left, top) = (bx * area.block_width, by * area.block_height);
    let columns = to_usize(area.block_width.min(area.x0 + area.width - left));
    for row in 0..area.block_height.min(area.y0 + area.height - top) {
        let from = to_usize(row * area.block_width);
        let to = to_usize((top + row - area.y0) * area.width + left - area.x0);
        if let (Some(source), Some(target)) = (
            block.get(from..from + columns),
            out.get_mut(to..to + columns),
        ) {
            target.copy_from_slice(source);
        }
    }
}

/// The header of a COG from its IFDs, or why the native reader does not read it.
fn check(
    location: &str,
    ifds: Vec<ImageFileDirectory>,
    limits: HeaderLimits,
) -> Result<(Header, LevelIfds)> {
    let Some(first) = ifds.first() else {
        return InvalidSnafu {
            location: location.to_string(),
            message: "no image".to_string(),
        }
        .fail();
    };
    let sample_type = data_type(first).ok_or_else(|| unsupported(location, "its sample type"))?;

    let mut levels: Vec<(Level, ImageFileDirectory)> = Vec::new();
    let mut masks: Vec<ImageFileDirectory> = Vec::new();
    for (index, ifd) in ifds.into_iter().enumerate() {
        let kind = ifd.new_subfile_type().unwrap_or(0);
        if kind & MASK != 0 {
            masks.push(ifd);
        } else if index == 0 || kind & REDUCED != 0 {
            if data_type(&ifd) != Some(sample_type) {
                return Err(unsupported(location, "levels of different sample types"));
            }
            levels.push((level_of(location, &ifd, limits)?, ifd));
        }
        // other images, e.g. thumbnails of another kind, are ignored as GDAL does
    }
    if levels.is_empty() {
        return InvalidSnafu {
            location: location.to_string(),
            message: "no image but masks".to_string(),
        }
        .fail();
    }
    levels[1..].sort_by_key(|(level, _)| std::cmp::Reverse(level.width));

    let first = &levels[0].1;
    let header = Header {
        levels: levels.iter().map(|(level, _)| *level).collect(),
        data_type: sample_type,
        nodata: first.gdal_nodata().and_then(|v| v.trim().parse().ok()),
        geo_transform: geo_transform(first),
        epsg: first.geo_key_directory().and_then(|keys| {
            keys.projected_type
                .filter(|&code| code != USER_DEFINED)
                .or(keys.geographic_type.filter(|&code| code != USER_DEFINED))
                .map(u32::from)
        }),
        has_mask: !masks.is_empty(),
        metadata: metadata(first),
    };
    let ifds = levels
        .into_iter()
        .map(|(level, ifd)| {
            let mask = masks
                .iter()
                .position(|m| {
                    u64::from(m.image_width()) == level.width
                        && u64::from(m.image_height()) == level.height
                })
                .map(|i| masks.swap_remove(i));
            // mask blocks are read and placed by the data's block grid
            if let Some(mask) = &mask
                && level_of(location, mask, limits)? != level
            {
                return Err(unsupported(
                    location,
                    "a mask with other blocks than its data",
                ));
            }
            Ok((ifd, mask))
        })
        .collect::<Result<_>>()?;
    Ok((header, ifds))
}

fn unsupported(location: &str, what: &str) -> Error {
    UnsupportedSnafu {
        what: format!("{location}: {what}"),
    }
    .build()
}

/// The size and block size of the level in `ifd`, if the reader reads it.
fn level_of(location: &str, ifd: &ImageFileDirectory, limits: HeaderLimits) -> Result<Level> {
    let (Some(block_width), Some(block_height)) = (ifd.tile_width(), ifd.tile_height()) else {
        return Err(unsupported(location, "strips"));
    };
    if ifd.samples_per_pixel() != 1 {
        return Err(unsupported(location, "several samples per pixel"));
    }
    if !matches!(
        ifd.compression(),
        Compression::None
            | Compression::LZW
            | Compression::Deflate
            | Compression::OldDeflate
            | Compression::ZSTD
    ) {
        return Err(unsupported(
            location,
            &format!("{:?} compression", ifd.compression()),
        ));
    }
    if matches!(
        ifd.photometric_interpretation(),
        PhotometricInterpretation::RGBPalette | PhotometricInterpretation::YCbCr
    ) {
        return Err(unsupported(
            location,
            &format!("{:?} images", ifd.photometric_interpretation()),
        ));
    }
    let block_pixels = u64::from(block_width) * u64::from(block_height);
    if block_pixels == 0 || block_pixels > limits.max_block_pixels {
        return LimitExceededSnafu {
            what: format!("{location}: blocks of {block_width} by {block_height} pixels"),
        }
        .fail();
    }
    Ok(Level {
        width: u64::from(ifd.image_width()),
        height: u64::from(ifd.image_height()),
        block_width: u64::from(block_width),
        block_height: u64::from(block_height),
    })
}

fn data_type(ifd: &ImageFileDirectory) -> Option<DataType> {
    let format = ifd
        .sample_format()
        .first()
        .copied()
        .unwrap_or(SampleFormat::Uint);
    let bits = ifd.bits_per_sample().first().copied()?;
    Some(match (format, bits) {
        (SampleFormat::Uint, 8) => DataType::U8,
        (SampleFormat::Uint, 16) => DataType::U16,
        (SampleFormat::Uint, 32) => DataType::U32,
        (SampleFormat::Uint, 64) => DataType::U64,
        (SampleFormat::Int, 8) => DataType::I8,
        (SampleFormat::Int, 16) => DataType::I16,
        (SampleFormat::Int, 32) => DataType::I32,
        (SampleFormat::Int, 64) => DataType::I64,
        (SampleFormat::Float, 32) => DataType::F32,
        (SampleFormat::Float, 64) => DataType::F64,
        _ => return None,
    })
}

/// The geo transform as GDAL reports it, from a transformation matrix or a tie point and a pixel
/// scale; shifted by half a pixel for `PixelIsPoint`, as GDAL does by default.
fn geo_transform(ifd: &ImageFileDirectory) -> Option<[f64; 6]> {
    let mut transform = if let Some(&[a, b, _, d, e, f, _, h, ..]) = ifd.model_transformation() {
        [d, a, b, h, e, f]
    } else {
        let (&[i, j, _, x, y, ..], &[sx, sy, ..]) =
            (ifd.model_tiepoint()?, ifd.model_pixel_scale()?)
        else {
            return None;
        };
        [x - i * sx, sx, 0.0, y + j * sy, 0.0, -sy]
    };
    if ifd.geo_key_directory().and_then(|keys| keys.raster_type) == Some(PIXEL_IS_POINT) {
        transform[0] -= f64::midpoint(transform[1], transform[2]);
        transform[3] -= f64::midpoint(transform[4], transform[5]);
    }
    Some(transform)
}

/// The dataset's metadata as GDAL reports it in the default domain: `AREA_OR_POINT` from the
/// raster type `GeoKey`, then the items of the `GDAL_METADATA` tag.
fn metadata(ifd: &ImageFileDirectory) -> Vec<MetadataItem> {
    let mut items = ifd.gdal_metadata().map(metadata_items).unwrap_or_default();
    let raster_type = ifd.geo_key_directory().and_then(|keys| keys.raster_type);
    let area_or_point = match raster_type {
        Some(PIXEL_IS_POINT) => Some("Point"),
        Some(_) => Some("Area"),
        None => None,
    };
    if let Some(value) = area_or_point
        && !items
            .iter()
            .any(|item| item.sample.is_none() && item.name == "AREA_OR_POINT")
    {
        items.insert(
            0,
            MetadataItem {
                name: "AREA_OR_POINT".to_string(),
                sample: None,
                role: None,
                domain: None,
                value: value.to_string(),
            },
        );
    }
    items
}

/// The `<Item>` entries of GDAL's metadata XML. Unknown markup is skipped.
fn metadata_items(xml: &str) -> Vec<MetadataItem> {
    let mut items = Vec::new();
    let mut rest = xml;
    while let Some(start) = rest.find("<Item") {
        rest = &rest[start + 5..];
        let Some(open_end) = rest.find('>') else {
            break;
        };
        let attributes = &rest[..open_end];
        rest = &rest[open_end + 1..];
        let (value, self_closing) = if attributes.ends_with('/') {
            (String::new(), true)
        } else {
            let Some(close) = rest.find("</Item>") else {
                break;
            };
            // GDAL escapes item values twice and unescapes them twice, for backward
            // compatibility (`gtiffdataset_write.cpp`); attributes are escaped once
            let value = unescape(&unescape(&rest[..close]));
            rest = &rest[close + 7..];
            (value, false)
        };
        let attribute = |name: &str| {
            let key = format!("{name}=\"");
            let at = attributes.find(&key)? + key.len();
            let end = attributes[at..].find('"')?;
            Some(unescape(&attributes[at..at + end]))
        };
        if let Some(name) = attribute("name") {
            items.push(MetadataItem {
                name,
                sample: attribute("sample").and_then(|s| s.parse().ok()),
                role: attribute("role"),
                domain: attribute("domain"),
                value: if self_closing { String::new() } else { value },
            });
        }
    }
    items
}

fn unescape(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

/// Our error of an `async-tiff` failure: ours as it was, if it came from the byte source.
fn from_tiff(location: &str, error: AsyncTiffError) -> Error {
    let tiff = |source: AsyncTiffError| Error::Tiff {
        location: location.to_string(),
        source: Arc::new(source),
    };
    match error {
        // an error of the byte source, which the TIFF reader passed through
        AsyncTiffError::External(inner) => match inner.downcast::<Error>() {
            Ok(ours) => *ours,
            Err(other) => tiff(AsyncTiffError::External(other)),
        },
        other => tiff(other),
    }
}

/// The byte source as `async-tiff`'s reader, adding up what its reads cost.
#[derive(Clone)]
struct TiffReader {
    source: Arc<ByteSource>,
    file: OpenFile,
    stats: Arc<Counters>,
}

/// What the reads of one `TiffReader` cost together.
#[derive(Debug, Default)]
struct Counters {
    requests: AtomicU64,
    bytes: AtomicU64,
    cached_chunks: AtomicU64,
    shared_chunks: AtomicU64,
}

impl std::fmt::Debug for TiffReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TiffReader")
            .field("file", &self.file)
            .finish_non_exhaustive()
    }
}

impl TiffReader {
    fn new(source: Arc<ByteSource>, file: OpenFile) -> Self {
        Self {
            source,
            file,
            stats: Arc::default(),
        }
    }

    fn stats(&self) -> ReadStats {
        let get = |counter: &AtomicU64| counter.load(Ordering::Relaxed);
        ReadStats {
            requests: get(&self.stats.requests),
            bytes: get(&self.stats.bytes),
            cached_chunks: get(&self.stats.cached_chunks),
            shared_chunks: get(&self.stats.shared_chunks),
        }
    }
}

#[async_trait::async_trait]
impl AsyncFileReader for TiffReader {
    async fn get_bytes(&self, range: Range<u64>) -> AsyncTiffResult<Bytes> {
        let mut bytes = self.get_byte_ranges(vec![range]).await?;
        Ok(bytes.pop().unwrap_or_default())
    }

    async fn get_byte_ranges(&self, ranges: Vec<Range<u64>>) -> AsyncTiffResult<Vec<Bytes>> {
        let (bytes, stats) = self
            .source
            .read(&self.file, &ranges)
            .await
            .map_err(|e| AsyncTiffError::External(Box::new(e)))?;
        let add = |counter: &AtomicU64, n: u64| counter.fetch_add(n, Ordering::Relaxed);
        add(&self.stats.requests, stats.requests);
        add(&self.stats.bytes, stats.bytes);
        add(&self.stats.cached_chunks, stats.cached_chunks);
        add(&self.stats.shared_chunks, stats.shared_chunks);
        Ok(bytes)
    }
}

#[cfg(test)]
mod tests;
