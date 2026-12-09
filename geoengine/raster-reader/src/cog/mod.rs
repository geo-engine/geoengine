//! Cloud-optimized `GeoTIFF` files: the header and its levels, and whole blocks of one level.
//!
//! `async-tiff` parses the IFDs and decodes the blocks; it gets its bytes through the byte source,
//! so the byte source's planning, cache and limits apply.

mod blocks;
mod header;
mod tiff_reader;

use crate::bytes::{ByteSource, Location, OpenFile, ReadStats};
use crate::decode::DecodePool;
use crate::error::{InvalidSnafu, LimitExceededSnafu, Result};
use crate::raster::{Block, Header, HeaderLimits, Pixels};
use crate::to_usize;
use crate::{RasterFile, RasterStore};
use async_tiff::metadata::TiffMetadataReader;
use async_tiff::metadata::cache::ReadaheadMetadataCache;
use async_tiff::reader::Endianness;
use async_tiff::tags::PlanarConfiguration;
use async_tiff::{ImageFileDirectory, TypedArray};
use blocks::{
    Area, Band, band_samples, copy_block, copy_mask, fetch_and_decode, fetch_and_decode_band,
    into_pixels,
};
use futures::FutureExt;
use std::ops::Range;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use tiff_reader::{TiffReader, from_tiff};

/// What a COG has per level: the image file directories (IFDs) of its data and of its mask, and
/// the bytes of their blocks.
#[derive(Debug)]
struct LevelIfds {
    data: ImageFileDirectory,
    mask: Option<ImageFileDirectory>,
    /// from its first to the end of its last stored block, data and mask; a read of the level
    /// reads ahead only within it
    span: Option<Range<u64>>,
}

/// An opened COG: its header and the IFDs of its levels and masks.
#[derive(Debug)]
pub struct Cog {
    file: OpenFile,
    header: Header,
    ifds: Vec<LevelIfds>,
    endianness: Endianness,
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
    async fn parse(source: Arc<ByteSource>, file: OpenFile, limits: HeaderLimits) -> Result<Self> {
        // reads ahead as much as the open fetched, so a header that fits costs no request
        let open_bytes = file.fetch().open_bytes;
        let reader = TiffReader::new(source, file.clone());
        let cache = ReadaheadMetadataCache::new(reader.clone()).with_initial_size(open_bytes);
        let location = file.location().to_string();
        // shortcut: async-tiff 0.4 panics on some broken headers (missing required tags, unknown
        // tag types); a panic is an invalid file. Drop this once async-tiff returns errors.
        let read = AssertUnwindSafe(async {
            let mut meta = TiffMetadataReader::try_open(&cache).await?;
            let ifds = meta.read_all_ifds(&cache).await?;
            Ok((meta, ifds))
        })
        .catch_unwind()
        .await;
        let (meta, ifds) = match read {
            Ok(read) => read.map_err(|e| from_tiff(&location, e))?,
            Err(_) => {
                return InvalidSnafu {
                    location,
                    message: "a header the TIFF parser panicked on".to_string(),
                }
                .fail();
            }
        };
        let (header, ifds) = header::check(&location, ifds, limits)?;
        Ok(Self {
            file,
            header,
            ifds,
            endianness: meta.endianness(),
        })
    }

    /// The decoded `blocks` of `band` (from 0) of the level in `ifd`.
    async fn fetch_band(
        &self,
        reader: &TiffReader,
        decode: &DecodePool,
        ifd: &ImageFileDirectory,
        band: u16,
        blocks: &[(u64, u64)],
        location: &str,
    ) -> Result<Vec<((u64, u64), TypedArray)>> {
        let bands = self.header.bands;
        if bands == 1 {
            return fetch_and_decode(reader, decode, ifd, blocks, location).await;
        }
        if ifd.planar_configuration() != PlanarConfiguration::Planar {
            // shortcut: bands interleaved by pixel are fetched and decoded whole for the read of
            // each band; the byte cache shares the bytes, not the decode. Keep decoded blocks if
            // such files are read often.
            let decoded = fetch_and_decode(reader, decode, ifd, blocks, location).await?;
            return Ok(decoded
                .into_iter()
                .map(|(block, all)| (block, band_samples(all, band, bands)))
                .collect());
        }
        let band = Band {
            index: band,
            endianness: self.endianness,
            data_type: self.header.data_type,
        };
        fetch_and_decode_band(reader, decode, ifd, &band, blocks, location).await
    }
}

impl RasterFile for Cog {
    async fn open(store: &RasterStore, location: &Location) -> Result<Arc<Self>> {
        let source = &store.source;
        let open = |file| Self::parse(source.clone(), file, store.limits);
        store.cogs.open(source, location, open).await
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
        let location = self.file.location().to_string();
        let (Some(info), Some(ifds)) = (self.header.levels.get(level), self.ifds.get(level)) else {
            return InvalidSnafu {
                location,
                message: format!("no level {level}"),
            }
            .fail();
        };
        if band >= self.header.bands {
            return InvalidSnafu {
                location,
                message: format!("no band {band}"),
            }
            .fail();
        }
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

        // what the level's neighbouring blocks need is read ahead, nothing of other levels
        let file = match &ifds.span {
            Some(span) => self.file.reading_ahead_within(span.clone()),
            None => self.file.clone(),
        };
        let reader = TiffReader::new(source, file);
        let blocks: Vec<(u64, u64)> = y
            .clone()
            .flat_map(|by| x.clone().map(move |bx| (bx, by)))
            .collect();
        let data = self.fetch_band(&reader, decode, &ifds.data, band, &blocks, &location);
        // the alpha band, the last one, is the mask of the others and has none itself
        let alpha = self.header.bands - 1;
        let mask = async {
            match &ifds.mask {
                Some(ifd) => fetch_and_decode(&reader, decode, ifd, &blocks, &location)
                    .await
                    .map(Some),
                None if self.header.mask_is_alpha && band != alpha => self
                    .fetch_band(&reader, decode, &ifds.data, alpha, &blocks, &location)
                    .await
                    .map(Some),
                None => Ok(None),
            }
        };
        let (mut data, mask) = futures::future::try_join(data, mask).await?;
        let stored = !data.is_empty() || mask.as_ref().is_some_and(|tiles| !tiles.is_empty());

        let area = Area {
            x0,
            y0,
            width,
            height,
            block_width: info.block_width,
            block_height: info.block_height,
        };
        // a read of one whole block, the common case, is the decoded block itself
        let whole = (width, height) == (info.block_width, info.block_height) && data.len() == 1;
        let pixels = match whole.then(|| data.pop()).flatten() {
            Some((_, decoded)) => into_pixels(decoded, self.header.data_type, &location)?,
            None => {
                let fill = self.header.nodata.unwrap_or(0.0);
                let mut pixels =
                    Pixels::filled(self.header.data_type, to_usize(width * height), fill);
                for (block, decoded) in &data {
                    copy_block(&mut pixels, decoded, *block, &area, &location)?;
                }
                pixels
            }
        };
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

#[cfg(test)]
mod tests;
