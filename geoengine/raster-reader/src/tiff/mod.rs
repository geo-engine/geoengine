//! Tiled `GeoTIFF` files, cloud-optimized or not: the header and its levels, and whole blocks of
//! one level.
//!
//! `async-tiff` parses the IFDs and decodes the blocks; it gets its bytes through the byte source,
//! so the byte source's planning, cache and limits apply.

mod blocks;
mod header;
mod reader;

use crate::bytes::{ByteSource, Fetch, Location, OpenFile};
use crate::error::{Error, InvalidSnafu, Result, UnsupportedSnafu};
use crate::jpeg2000::SharedBlock;
use crate::raster::{
    Area, Block, BlockPosition, DecodedBlock, Header, HeaderLimits, Pixels, copy_mask,
};
use crate::store::Plane;
use crate::to_usize;
use crate::{BlockRead, RasterFile, RasterStore};
use async_tiff::ImageFileDirectory;
use async_tiff::error::AsyncTiffResult;
use async_tiff::metadata::{MetadataFetch, TiffMetadataReader};
use async_tiff::reader::Endianness;
use async_tiff::tags::PlanarConfiguration;
use blocks::{Band, BlockSource, SharedDecodes};
use futures::FutureExt;
pub(crate) use header::epsg_of_geo_keys;
use header::{Image, Role};
use reader::{TiffReader, Window, from_tiff};
use snafu::ensure;
use std::collections::HashSet;
use std::num::{NonZeroU16, NonZeroUsize};
use std::ops::Range;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

/// What a TIFF has per level: the image file directories (IFDs) of its data and of its mask, and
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

/// A file of a raster opened, and what it is to the raster.
struct RoleFile {
    role: Role,
    file: OpenFile,
}

/// The images (IFDs) of a file, its byte order, and the tags and their values in its header.
struct FileIfds {
    endianness: Endianness,
    ifds: Vec<ImageFileDirectory>,
    header_values: u64,
}

/// A file of a raster: the raster's own, or one next to it with its overviews or masks.
#[derive(Debug)]
struct TiffFile {
    file: OpenFile,
    endianness: Endianness,
}

/// An opened TIFF: its header and the IFDs of its levels and masks.
#[derive(Debug)]
pub struct Tiff {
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
    // bytes in TIFF 6.0, 2 + 2 + 8 + 8 in BigTIFF; before the tags comes their number in 2 or 8
    // bytes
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
    let tag_count_bytes = fetch.fetch(offset..table).await?;
    if tag_count_bytes.len() as u64 != number_size || number(&tag_count_bytes) > max {
        return Ok(None);
    }
    let tag_count = number(&tag_count_bytes);
    let Some(end) = table.checked_add(tag_count.saturating_mul(tag_size)) else {
        return Ok(None);
    };
    let table = fetch.fetch(table..end).await?;
    if table.len() as u64 != tag_count * tag_size {
        return Ok(None);
    }
    let values = table
        .chunks_exact(to_usize(tag_size))
        .map(|tag| number(&tag[4..4 + count_size]))
        .fold(tag_count, u64::saturating_add);
    Ok((values <= max).then_some(values))
}

/// The files GDAL reads with a local `GeoTIFF` if they lie next to it and it looks for them: its
/// overviews, its mask and the mask's overviews.
const SIDECARS: [(&str, Role); 3] = [
    (".ovr", Role::Overviews),
    (".msk", Role::Masks),
    (".msk.ovr", Role::Masks),
];

impl Tiff {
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
    ) -> Result<Vec<RoleFile>> {
        let raster = RoleFile {
            role: Role::Raster,
            file: source.open(location, fetch).await?,
        };
        let mut opened = vec![raster];
        for (suffix, role) in SIDECARS.iter().filter(|_| location.reads_sidecar_files()) {
            let Some(sidecar) = location.sidecar_file(suffix) else {
                continue;
            };
            match source.open(&sidecar, fetch).await {
                Ok(file) => opened.push(RoleFile { role: *role, file }),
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
        opened: Vec<RoleFile>,
        limits: HeaderLimits,
    ) -> Result<Self> {
        let location = opened[0].file.location().clone();
        let (mut files, mut images, mut header_values) = (Vec::new(), Vec::new(), 0);
        for RoleFile { role, file } in opened {
            let of_file = Self::read_ifds(&source, &file, limits).await?;
            header_values += of_file.header_values;
            let images_of_file = of_file.ifds.into_iter().map(|ifd| Image {
                file: files.len(),
                role,
                ifd,
            });
            images.extend(images_of_file);
            files.push(TiffFile {
                file,
                endianness: of_file.endianness,
            });
        }
        let checked = header::check(&location.to_string(), images, limits)?;
        Ok(Self {
            files,
            header: checked.header,
            ifds: checked.levels,
            header_values,
        })
    }

    /// The images (IFDs) of `file`. The values of each one's tags are counted before `async-tiff`
    /// reads it, as it reserves memory by the counts the file states.
    async fn read_ifds(
        source: &Arc<ByteSource>,
        file: &OpenFile,
        limits: HeaderLimits,
    ) -> Result<FileIfds> {
        // The header is read in stretches as long as what the open fetched: one at the file's
        // start costs no request. An image further on, e.g. overviews added behind the blocks,
        // is read from where it is, so the blocks in between are not downloaded.
        // the header read is a read of its own
        let budget = Arc::new(source.budget());
        let reader = TiffReader::new(source.clone(), file.clone(), budget);
        let cache = Window::new(reader, file.fetch().open_bytes.get());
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
            Ok(FileIfds {
                endianness: meta.endianness(),
                ifds,
                header_values: values,
            })
        })
        .catch_unwind()
        .await;
        read.unwrap_or_else(|_| invalid("a header the TIFF parser panicked on").fail())
    }

    /// The decoded `blocks` of `band` (from 0) of `level`.
    async fn fetch_band(
        &self,
        store: &RasterStore,
        source: &BlockSource<'_>,
        level: usize,
        band: u16,
        blocks: &[BlockPosition],
    ) -> Result<Vec<DecodedBlock>> {
        let ifds = &self.ifds[level];
        let shape = self.header.levels[level].block;
        let ifd = &ifds.data;
        let (bands, data_type) = (self.header.bands, self.header.data_type);
        if bands == NonZeroU16::MIN {
            return source.fetch_and_decode(ifd, shape, data_type, blocks).await;
        }
        if ifd.planar_configuration() != PlanarConfiguration::Planar {
            // a block holds all bands: the reads of the bands share its decode
            let shared = self.shared_decodes(store, level, Plane::Data);
            let decoded = source
                .fetch_and_decode_shared(
                    ifd,
                    shape,
                    bands,
                    data_type.size(),
                    blocks,
                    shared.as_ref(),
                )
                .await?;
            return Ok(decoded
                .into_iter()
                .map(|SharedBlock { at, tile }| DecodedBlock {
                    at,
                    pixels: tile.bands[usize::from(band)].clone(),
                })
                .collect());
        }
        let band = Band {
            index: band,
            endianness: self.files[ifds.data_file].endianness,
            data_type,
        };
        source
            .fetch_and_decode_band(ifd, shape, &band, blocks)
            .await
    }

    /// The decoded blocks of the mask of `band` of `level`: of the file's mask, or of the alpha
    /// band; `None` if the band has no mask.
    async fn fetch_mask(
        &self,
        store: &RasterStore,
        source: &BlockSource<'_>,
        level: usize,
        band: u16,
        blocks: &[BlockPosition],
    ) -> Result<Option<MaskBlocks>> {
        let ifds = &self.ifds[level];
        // the alpha band, the last one, is the mask of the others and has none itself
        let alpha = self.header.bands.get() - 1;
        let for_band = ifds.mask_bands.as_ref().is_none_or(|b| b.contains(&band));
        match ifds.mask.as_ref().filter(|_| for_band) {
            Some(ifd) => {
                let shape = self.header.levels[level].block;
                let shared = self.shared_decodes(store, level, Plane::Mask);
                // `level_ifds` takes only masks of one band of 1 or 8 bits
                let (bands, sample_bytes) = (NonZeroU16::MIN, NonZeroUsize::MIN);
                let mask = source
                    .fetch_and_decode_shared(
                        ifd,
                        shape,
                        bands,
                        sample_bytes,
                        blocks,
                        shared.as_ref(),
                    )
                    .await?;
                Ok(Some(MaskBlocks::Mask(mask)))
            }
            None if self.header.mask_is_alpha && band != alpha => {
                let alpha = self.fetch_band(store, source, level, alpha, blocks).await?;
                Ok(Some(MaskBlocks::Alpha(alpha)))
            }
            None => Ok(None),
        }
    }

    /// Where the decoded blocks of the data or of the mask of `level` are shared between reads, if
    /// the file has several bands, whose reads share them.
    fn shared_decodes<'a>(
        &'a self,
        store: &'a RasterStore,
        level: usize,
        plane: Plane,
    ) -> Option<SharedDecodes<'a>> {
        let ifds = &self.ifds[level];
        let file = match plane {
            Plane::Data => ifds.data_file,
            Plane::Mask => ifds.mask_file,
        };
        Some(SharedDecodes {
            blocks: store
                .decoded
                .as_ref()
                .filter(|_| self.header.bands > NonZeroU16::MIN)?,
            file: &self.files[file].file,
            level,
            plane,
        })
    }

    /// The readers of the files of a read of `level`, under one budget.
    fn readers(&self, source: &Arc<ByteSource>, level: usize) -> Readers {
        let ifds = &self.ifds[level];
        // what the level's neighbouring blocks need is read ahead, nothing of other levels
        let file = &self.files[ifds.data_file].file;
        let file = match &ifds.span {
            Some(span) => file.reading_ahead_within(span.clone()),
            None => file.clone(),
        };
        // one budget for the files of the read
        let budget = Arc::new(source.budget());
        let data = TiffReader::new(source.clone(), file, budget.clone());
        // a mask in a file of its own
        let mask_file = (ifds.mask_file != ifds.data_file).then(|| {
            TiffReader::new(
                source.clone(),
                self.files[ifds.mask_file].file.clone(),
                budget,
            )
        });
        Readers { data, mask_file }
    }
}

/// The readers of a read: of the data's file, and of the mask's if it has a file of its own.
struct Readers {
    data: TiffReader,
    mask_file: Option<TiffReader>,
}

/// The decoded blocks of a mask: of the file's mask, or of the alpha band.
enum MaskBlocks {
    Mask(Vec<SharedBlock>),
    Alpha(Vec<DecodedBlock>),
}

impl MaskBlocks {
    fn is_empty(&self) -> bool {
        match self {
            Self::Mask(blocks) => blocks.is_empty(),
            Self::Alpha(blocks) => blocks.is_empty(),
        }
    }
}

impl RasterFile for Tiff {
    async fn open(store: &RasterStore, location: &Location) -> Result<Arc<Self>> {
        let source = &store.source;
        let opened = Self::open_files(source, location, store.tiffs.fetch).await?;
        // of all its files: one next to the raster may change alone
        let version_tag = (opened.iter())
            .map(|opened| opened.file.version_tag())
            .collect::<Vec<_>>()
            .join("|");
        let parse = Self::parse(source.clone(), opened, store.limits);
        store.tiffs.header(location, version_tag, parse).await
    }

    fn header(&self) -> &Header {
        &self.header
    }

    /// Cropped at the level's edges.
    async fn read_blocks(
        &self,
        store: &RasterStore,
        pool: &Arc<rayon::ThreadPool>,
        band: u16,
        level: usize,
        x: Range<u64>,
        y: Range<u64>,
    ) -> Result<BlockRead> {
        let location = self.file().location().to_string();

        // the area of the read; bands that share their blocks are decoded together
        let planar = self
            .ifds
            .get(level)
            .map(|ifds| ifds.data.planar_configuration());
        let samples_per_decode = match planar {
            Some(PlanarConfiguration::Planar) => 1,
            _ => u64::from(self.header.bands.get()),
        };
        let area = (self.header).area(
            &location,
            band,
            level,
            (&x, &y),
            samples_per_decode,
            store.limits,
        )?;

        // the data and the mask of its blocks, fetched and decoded together
        let readers = self.readers(&store.source, level);
        let blocks: Vec<BlockPosition> = y
            .clone()
            .flat_map(|row| x.clone().map(move |column| BlockPosition { column, row }))
            .collect();
        let data_source = BlockSource {
            reader: &readers.data,
            decode_limit: &store.decode_limit,
            pool,
            location: &location,
        };
        let mask_source = BlockSource {
            reader: readers.mask_file.as_ref().unwrap_or(&readers.data),
            ..data_source
        };
        let data = self.fetch_band(store, &data_source, level, band, &blocks);
        let mask = self.fetch_mask(store, &mask_source, level, band, &blocks);
        let (data, mask) = futures::future::try_join(data, mask).await?;

        // the read's pixels and what reading them cost
        let block = self.compose(data, mask, &area, &location)?;
        let mut stats = readers.data.stats();
        if let Some(mask) = readers.mask_file {
            stats += mask.stats();
        }
        Ok(BlockRead { block, stats })
    }
}

impl Tiff {
    /// The pixels and the mask of `area` from the decoded blocks of the data and of the mask.
    fn compose(
        &self,
        mut data: Vec<DecodedBlock>,
        mask: Option<MaskBlocks>,
        area: &Area,
        location: &str,
    ) -> Result<Block> {
        let (width, height) = (area.width, area.height);
        // decoded blocks are whole, also at the level's edges
        let stride = to_usize(area.block_width);
        let stored = !data.is_empty() || mask.as_ref().is_some_and(|mask| !mask.is_empty());
        // a read of one whole block, the common case, is the decoded block itself
        let whole = (width, height) == (area.block_width, area.block_height) && data.len() == 1;
        let pixels = match whole.then(|| data.pop()).flatten() {
            Some(DecodedBlock { pixels, .. }) => {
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
                for decoded in &data {
                    ensure!(
                        pixels.copy_block(&decoded.pixels, stride, decoded.at, area),
                        InvalidSnafu {
                            location,
                            message: "a block decoded to another type than the header's",
                        }
                    );
                }
                pixels
            }
        };
        let mask = mask.map(|mask| {
            // missing mask blocks are invalid
            let mut valid = vec![false; to_usize(width * height)];
            let mut copy = |at, pixels| copy_mask(&mut valid, pixels, stride, at, area);
            match &mask {
                // a mask is one band
                MaskBlocks::Mask(blocks) => {
                    for block in blocks {
                        copy(block.at, &block.tile.bands[0]);
                    }
                }
                MaskBlocks::Alpha(blocks) => {
                    for block in blocks {
                        copy(block.at, &block.pixels);
                    }
                }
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
