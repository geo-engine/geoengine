//! Cloud-optimized `GeoTIFF` files: the header and its levels, and whole blocks of one level.
//!
//! `async-tiff` parses the IFDs and decodes the blocks; it gets its bytes through the byte source,
//! so the byte source's planning, cache and limits apply.

mod blocks;
mod header;
mod tiff_reader;

use crate::bytes::{ByteSource, Fetch, Location, OpenFile, ReadStats};
use crate::error::{Error, InvalidSnafu, LimitExceededSnafu, Result, UnsupportedSnafu};
use crate::jpeg2000::DecodedTile;
use crate::raster::{Area, Block, Header, HeaderLimits, Pixels, copy_mask};
use crate::to_usize;
use crate::{RasterFile, RasterStore};
use async_tiff::ImageFileDirectory;
use async_tiff::error::AsyncTiffResult;
use async_tiff::metadata::{MetadataFetch, TiffMetadataReader};
use async_tiff::reader::Endianness;
use async_tiff::tags::PlanarConfiguration;
use blocks::{Band, Kept, fetch_and_decode, fetch_and_decode_band, fetch_and_decode_shared};
use futures::FutureExt;
pub(crate) use header::epsg_of_geo_keys;
use header::{Image, Role};
use snafu::ensure;
use std::collections::HashSet;
use std::ops::Range;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use tiff_reader::{TiffReader, Window, from_tiff};

/// What a COG has per level: the image file directories (IFDs) of its data and of its mask, and
/// the bytes of their blocks.
#[derive(Debug)]
struct LevelIfds {
    data: ImageFileDirectory,
    mask: Option<ImageFileDirectory>,
    /// from its first to the end of its last stored block, data and the mask in the data's file;
    /// a read of the level reads ahead only within it
    span: Option<Range<u64>>,
    /// the files of the data and of the mask, as indices into the raster's files
    data_file: usize,
    mask_file: usize,
    /// the bands a mask in a file of its own is for; `None` is all
    mask_bands: Option<Vec<u16>>,
}

/// A file of a raster: the raster's own, or one next to it with its overviews or masks.
#[derive(Debug)]
struct TiffFile {
    file: OpenFile,
    endianness: Endianness,
}

/// An opened COG: its header and the IFDs of its levels and masks.
#[derive(Debug)]
pub struct Cog {
    /// the raster's own file first
    files: Vec<TiffFile>,
    header: Header,
    ifds: Vec<LevelIfds>,
    /// the tags and their values in the headers of all its files
    header_values: u64,
}

/// The number of tags of the image (IFD) at `offset` and of their values, from its table of tags;
/// `None` if they are more than `max` or the file ends within the table.
async fn tag_values(
    fetch: &impl MetadataFetch,
    offset: u64,
    meta: &TiffMetadataReader,
    max: u64,
) -> AsyncTiffResult<Option<u64>> {
    // a tag is its number, its type, the count of its values and their place: 2 + 2 + 4 + 4
    // bytes, in a BigTIFF 2 + 2 + 8 + 8; before the tags comes their number in 2 or 8 bytes
    let (number_size, tag_size, count_size) = if meta.bigtiff() {
        (8, 20, 8)
    } else {
        (2, 12, 4)
    };
    let number = |bytes: &[u8]| {
        let mut eight = [0; 8];
        match meta.endianness() {
            Endianness::LittleEndian => {
                eight[..bytes.len()].copy_from_slice(bytes);
                u64::from_le_bytes(eight)
            }
            Endianness::BigEndian => {
                eight[8 - bytes.len()..].copy_from_slice(bytes);
                u64::from_be_bytes(eight)
            }
        }
    };
    let Some(table) = offset.checked_add(number_size) else {
        return Ok(None);
    };
    let tags = fetch.fetch(offset..table).await?;
    if tags.len() as u64 != number_size || number(&tags) > max {
        return Ok(None);
    }
    let tags = number(&tags);
    let Some(end) = table.checked_add(tags.saturating_mul(tag_size)) else {
        return Ok(None);
    };
    let table = fetch.fetch(table..end).await?;
    if table.len() as u64 != tags * tag_size {
        return Ok(None);
    }
    let values = table
        .chunks_exact(to_usize(tag_size))
        .map(|tag| number(&tag[4..4 + count_size]))
        .fold(tags, u64::saturating_add);
    Ok((values <= max).then_some(values))
}

/// The files GDAL reads with a local `GeoTIFF` if they lie next to it and it looks for them: its
/// overviews, its mask and the mask's overviews.
const SIDECARS: [(&str, Role); 3] = [
    (".ovr", Role::Overviews),
    (".msk", Role::Masks),
    (".msk.ovr", Role::Masks),
];

impl Cog {
    /// The file it was opened from, in the version it had then.
    pub fn file(&self) -> &OpenFile {
        &self.files[0].file
    }

    /// The bytes its header takes in memory, about: the values of its tags.
    pub(crate) fn header_bytes(&self) -> u64 {
        self.header_values.saturating_mul(8)
    }

    /// The file at `location` and the files next to it that GDAL reads with it, opened.
    async fn open_files(
        source: &ByteSource,
        location: &Location,
        fetch: Fetch,
    ) -> Result<Vec<(Role, OpenFile)>> {
        let mut opened = vec![(Role::Raster, source.open(location, fetch).await?)];
        for (suffix, role) in SIDECARS.iter().filter(|_| location.with_neighbours()) {
            let Some(sidecar) = location.with_suffix(suffix) else {
                continue;
            };
            match source.open(&sidecar, fetch).await {
                Ok(file) => opened.push((*role, file)),
                Err(Error::NotFound { .. }) => {}
                Err(error) => return Err(error),
            }
        }
        Ok(opened)
    }

    /// Reads and checks the headers of the `opened` files of a raster. The byte source fetched
    /// each file's start when it was opened, so a COG's header usually costs no request of its
    /// own.
    async fn parse(
        source: Arc<ByteSource>,
        opened: Vec<(Role, OpenFile)>,
        limits: HeaderLimits,
    ) -> Result<Self> {
        let location = opened[0].1.location().clone();
        let (mut files, mut images, mut header_values) = (Vec::new(), Vec::new(), 0);
        for (role, file) in opened {
            let (endianness, ifds, values) =
                Self::read_ifds(source.clone(), file.clone(), limits).await?;
            header_values += values;
            let images_of_file = ifds.into_iter().map(|ifd| Image {
                file: files.len(),
                role,
                ifd,
            });
            images.extend(images_of_file);
            files.push(TiffFile { file, endianness });
        }
        let (header, ifds) = header::check(&location.to_string(), images, limits)?;
        Ok(Self {
            files,
            header,
            ifds,
            header_values,
        })
    }

    /// The images (IFDs) of `file`. The values of each one's tags are counted before `async-tiff`
    /// reads it, as it reserves memory by the counts the file states.
    async fn read_ifds(
        source: Arc<ByteSource>,
        file: OpenFile,
        limits: HeaderLimits,
    ) -> Result<(Endianness, Vec<ImageFileDirectory>, u64)> {
        // The header is read in stretches as long as what the open fetched: one at the file's
        // start costs no request. An image further on, e.g. overviews added behind the blocks,
        // is read from where it is, so the blocks in between are not downloaded.
        // the header read is a read of its own
        let budget = Arc::new(source.budget());
        let reader = TiffReader::new(source, file.clone(), budget);
        let cache = Window::new(reader, file.fetch().open_bytes);
        let location = file.location().to_string();
        // shortcut: async-tiff 0.4 panics on some broken headers (missing required tags, unknown
        // tag types); a panic is an invalid file. Drop this once async-tiff returns errors.
        let tiff = |error| from_tiff(&location, error);
        let invalid = |message: &str| InvalidSnafu {
            location: location.clone(),
            message: message.to_string(),
        };
        let read = AssertUnwindSafe(async {
            let mut meta = TiffMetadataReader::try_open(&cache).await.map_err(tiff)?;
            let (mut ifds, mut offsets, mut values) = (Vec::new(), HashSet::new(), 0);
            while let Some(offset) = meta.next_ifd_offset() {
                if !offsets.insert(offset) {
                    return invalid("images that follow each other in a circle").fail();
                }
                let left = limits.max_header_values - values;
                let Some(of_image) = tag_values(&cache, offset, &meta, left)
                    .await
                    .map_err(tiff)?
                else {
                    // a property of the file, which GDAL reads: not a limit of one read
                    return UnsupportedSnafu {
                        what: format!(
                            "{location}: a header of more than {} values, or one that is cut off",
                            limits.max_header_values
                        ),
                    }
                    .fail();
                };
                values += of_image;
                ifds.extend(meta.read_next_ifd(&cache).await.map_err(tiff)?);
            }
            Ok((meta.endianness(), ifds, values))
        })
        .catch_unwind()
        .await;
        read.unwrap_or_else(|_| invalid("a header the TIFF parser panicked on").fail())
    }

    /// The decoded `blocks` of `band` (from 0) of `level`.
    async fn fetch_band(
        &self,
        store: &RasterStore,
        reader: &TiffReader,
        level: usize,
        band: u16,
        blocks: &[(u64, u64)],
    ) -> Result<Vec<((u64, u64), Pixels)>> {
        let (ifds, decode) = (&self.ifds[level], &store.decode);
        let location = self.file().location().to_string();
        let ifd = &ifds.data;
        let bands = self.header.bands;
        if bands == 1 {
            return fetch_and_decode(reader, decode, ifd, blocks, &location).await;
        }
        if ifd.planar_configuration() != PlanarConfiguration::Planar {
            // a block holds all bands: the reads of the bands share its decode
            let kept = self.kept(store, level, false);
            let decoded =
                fetch_and_decode_shared(reader, decode, ifd, blocks, &location, kept.as_ref())
                    .await?;
            return Ok(decoded
                .into_iter()
                .map(|(block, all)| (block, all.bands[usize::from(band)].clone()))
                .collect());
        }
        let band = Band {
            index: band,
            endianness: self.files[ifds.data_file].endianness,
            data_type: self.header.data_type,
        };
        fetch_and_decode_band(reader, decode, ifd, &band, blocks, &location).await
    }

    /// Where the decoded blocks of the data or of the mask of `level` are kept, if the file has
    /// several bands, whose reads share them.
    fn kept<'a>(&'a self, store: &'a RasterStore, level: usize, mask: bool) -> Option<Kept<'a>> {
        let ifds = &self.ifds[level];
        let file = if mask { ifds.mask_file } else { ifds.data_file };
        Some(Kept {
            blocks: store.decoded.as_ref().filter(|_| self.header.bands > 1)?,
            file: &self.files[file].file,
            level,
            mask,
        })
    }
}

impl RasterFile for Cog {
    async fn open(store: &RasterStore, location: &Location) -> Result<Arc<Self>> {
        let source = &store.source;
        let opened = Self::open_files(source, location, store.cogs.fetch).await?;
        // of all its files: one next to the raster may change alone
        let versions: Vec<&str> = opened.iter().map(|(_, file)| file.version()).collect();
        let parse = Self::parse(source.clone(), opened.clone(), store.limits);
        store.cogs.header(location, versions.join("|"), parse).await
    }

    fn header(&self) -> &Header {
        &self.header
    }

    /// Cropped at the level's edges.
    async fn read_blocks(
        &self,
        store: &RasterStore,
        band: u16,
        level: usize,
        x: Range<u64>,
        y: Range<u64>,
    ) -> Result<(Block, ReadStats)> {
        let (source, decode, limits) = (store.source.clone(), &store.decode, store.limits);
        let location = self.file().location().to_string();
        let (Some(info), Some(ifds)) = (self.header.levels.get(level), self.ifds.get(level)) else {
            return InvalidSnafu {
                location,
                message: format!("no level {level}"),
            }
            .fail();
        };
        ensure!(
            band < self.header.bands,
            InvalidSnafu {
                location,
                message: format!("no band {band}"),
            }
        );
        let (columns, rows) = info.blocks();
        ensure!(
            x.start < x.end && y.start < y.end && x.end <= columns && y.end <= rows,
            InvalidSnafu {
                location,
                message: format!("no blocks {x:?} by {y:?} in level {level}"),
            }
        );
        let x0 = x.start * info.block_width;
        let y0 = y.start * info.block_height;
        let width = (x.end * info.block_width).min(info.width) - x0;
        let height = (y.end * info.block_height).min(info.height) - y0;
        // bands that share their blocks are decoded together
        let together = match ifds.data.planar_configuration() {
            PlanarConfiguration::Planar => 1,
            _ => u64::from(self.header.bands),
        };
        let decoded = width
            .saturating_mul(height)
            .saturating_mul(self.header.data_type.size() as u64)
            .saturating_mul(together);
        ensure!(
            decoded <= limits.max_decoded_bytes_per_read,
            LimitExceededSnafu {
                what: format!("a read of {decoded} decoded bytes"),
            }
        );

        // what the level's neighbouring blocks need is read ahead, nothing of other levels
        let file = &self.files[ifds.data_file].file;
        let file = match &ifds.span {
            Some(span) => file.reading_ahead_within(span.clone()),
            None => file.clone(),
        };
        // one budget for the files of the read
        let budget = Arc::new(source.budget());
        let reader = TiffReader::new(source.clone(), file, budget.clone());
        // a mask in a file of its own
        let mask_reader = (ifds.mask_file != ifds.data_file)
            .then(|| TiffReader::new(source, self.files[ifds.mask_file].file.clone(), budget));
        let blocks: Vec<(u64, u64)> = y
            .clone()
            .flat_map(|by| x.clone().map(move |bx| (bx, by)))
            .collect();
        let data = self.fetch_band(store, &reader, level, band, &blocks);
        // the alpha band, the last one, is the mask of the others and has none itself
        let alpha = self.header.bands - 1;
        let mask = async {
            let for_band = ifds.mask_bands.as_ref().is_none_or(|b| b.contains(&band));
            match ifds.mask.as_ref().filter(|_| for_band) {
                Some(ifd) => {
                    let reader = mask_reader.as_ref().unwrap_or(&reader);
                    let kept = self.kept(store, level, true);
                    let kept = kept.as_ref();
                    let shared =
                        fetch_and_decode_shared(reader, decode, ifd, &blocks, &location, kept);
                    let first =
                        |(block, mask): (_, Arc<DecodedTile>)| (block, mask.bands[0].clone());
                    Ok(Some(shared.await?.into_iter().map(first).collect()))
                }
                None if self.header.mask_is_alpha && band != alpha => {
                    let alpha = self.fetch_band(store, &reader, level, alpha, &blocks);
                    alpha.await.map(Some)
                }
                None => Ok(None),
            }
        };
        let (data, mask) = futures::future::try_join(data, mask).await?;
        let area = Area {
            x0,
            y0,
            width,
            height,
            block_width: info.block_width,
            block_height: info.block_height,
        };
        let block = self.compose(data, mask, &area, &location)?;
        let mut stats = reader.stats();
        if let Some(mask) = mask_reader {
            stats += mask.stats();
        }
        Ok((block, stats))
    }
}

impl Cog {
    /// The pixels and the mask of `area` from the decoded blocks of the data and of the mask.
    fn compose(
        &self,
        mut data: Vec<((u64, u64), Pixels)>,
        mask: Option<Vec<((u64, u64), Pixels)>>,
        area: &Area,
        location: &str,
    ) -> Result<Block> {
        let (width, height) = (area.width, area.height);
        let stored = !data.is_empty() || mask.as_ref().is_some_and(|tiles| !tiles.is_empty());
        // a read of one whole block, the common case, is the decoded block itself
        let whole = (width, height) == (area.block_width, area.block_height) && data.len() == 1;
        let pixels = match whole.then(|| data.pop()).flatten() {
            Some((_, pixels)) => {
                ensure!(
                    pixels.data_type() == self.header.data_type,
                    InvalidSnafu {
                        location,
                        message: "a block decoded to another type than the header's",
                    }
                );
                ensure!(
                    pixels.len() == to_usize(width * height),
                    InvalidSnafu {
                        location,
                        message: "a block of another size than its level states",
                    }
                );
                pixels
            }
            None => {
                let fill = self.header.nodata.unwrap_or(0.0);
                let mut pixels =
                    Pixels::filled(self.header.data_type, to_usize(width * height), fill);
                for (block, decoded) in &data {
                    ensure!(
                        pixels.copy_block(decoded, *block, area),
                        InvalidSnafu {
                            location,
                            message: "a block decoded to another type than the header's",
                        }
                    );
                }
                pixels
            }
        };
        let mask = mask.map(|tiles| {
            // missing mask blocks are invalid
            let mut valid = vec![false; to_usize(width * height)];
            for (block, decoded) in &tiles {
                copy_mask(&mut valid, decoded, *block, area);
            }
            valid
        });
        Ok(Block {
            width: to_usize(width),
            height: to_usize(height),
            pixels,
            mask,
            stored,
        })
    }
}

#[cfg(test)]
mod tests;
