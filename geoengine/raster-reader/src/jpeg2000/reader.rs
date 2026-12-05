//! JPEG 2000 files read tile by tile: level n is the image without its n finest resolutions, and
//! a block of a level is a tile at that resolution.
//!
//! A read finds where its tiles are (from the tile index in TLM markers, else by searching), reads
//! their tile-part headers, then only the bytes of the resolutions it needs, cuts each tile out
//! and decodes it on a blocking thread.

use super::index::{self, MainHeader, Parse, TilePart};
use super::{DecodedTile, TileDecoder};
use crate::bytes::{ByteSource, OpenFile, ReadStats};
use crate::decode::DecodePool;
use crate::error::{Error, InvalidSnafu, LimitExceededSnafu, Result, UnsupportedSnafu};
use crate::raster::{Block, DataType, Pixels};
use crate::raster::{Header, HeaderLimits, Level};
use crate::to_usize;
use bytes::Bytes;
use std::ops::Range;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, OnceLock};

/// GDAL lists one more overview while the level before is larger than this in either direction.
const GDAL_OVERVIEW_THRESHOLD: u64 = 128;
/// What a read fetches of a tile-part first: its header and, at coarse levels, all it needs.
const TILE_PART_PREFIX: u64 = 64 * 1024;
/// The least a search for tile-parts reads at once.
const MIN_SEARCH_WINDOW: u64 = 256 * 1024;
/// Guesses by the tile-parts' average size before the search halves the unknown range instead.
const GUESSES: usize = 2;

/// An opened JPEG 2000 file: its header and what is known of where its tiles are.
#[derive(Debug)]
pub struct Jp2 {
    file: OpenFile,
    header: Header,
    main: MainHeader,
    /// the file from offset 0 to its first tile-part: the boxes and the main header
    main_bytes: Bytes,
    /// start and length of each tile's tile-part, once known
    parts: Box<[OnceLock<(u64, u32)>]>,
    /// the longest tile-part seen, so that a search window holds at least two
    longest: AtomicU32,
}

impl Jp2 {
    /// The raster's header.
    pub fn header(&self) -> &Header {
        &self.header
    }

    /// The file it was opened from, in the version it had then.
    pub fn file(&self) -> &OpenFile {
        &self.file
    }

    /// Reads and checks the main header of `file`. With a tile index, the tiles' positions come
    /// with it; without, reads search for them.
    pub(crate) async fn open(
        source: &ByteSource,
        file: OpenFile,
        limits: HeaderLimits,
    ) -> Result<Self> {
        let location = file.location().to_string();
        let mut stats = ReadStats::default();
        let size = file.size();
        let mut have = Bytes::new();
        let mut want = file.fetch().open_bytes.min(size);
        let main = loop {
            if want > size {
                return invalid(&location, "the file ends inside its header");
            }
            if want > have.len() as u64 {
                have = read_one(source, &file, 0..want, &mut stats).await?;
            }
            let start = match index::codestream_start(&location, &have)? {
                Parse::Done(start) => start,
                Parse::Need(n) => {
                    want = n.max(want * 2).min(size.max(n));
                    continue;
                }
            };
            match index::main_header(&location, &have, 0, start, limits)? {
                Parse::Done(main) => break main,
                Parse::Need(n) => want = n.max(want * 2).min(size.max(n)),
            }
        };
        let levels = levels(&location, &main)?;
        let data_type = match (main.precision, main.signed) {
            (1..=8, false) => DataType::U8,
            (1..=8, true) => DataType::I8,
            (9..=16, false) => DataType::U16,
            (9..=16, true) => DataType::I16,
            (17..=31, false) => DataType::U32,
            (17..=32, true) => DataType::I32,
            (bits, _) => return unsupported(&location, &format!("samples of {bits} bits")),
        };
        let (columns, rows) = main.tiles();
        let tiles = usize::try_from(u64::from(columns) * u64::from(rows)).unwrap_or(usize::MAX);
        let parts: Box<[OnceLock<(u64, u32)>]> = (0..tiles).map(|_| OnceLock::new()).collect();
        let main_end = usize::try_from(main.first_tile_part).unwrap_or(usize::MAX);
        let jp2 = Self {
            header: Header {
                levels,
                data_type,
                // georeference and nodata come from the dataset; GMLJP2 and GeoJP2 boxes are not
                // read. shortcut: RasterInfo reports none, upgrade when a reader of it needs it
                nodata: None,
                geo_transform: None,
                epsg: None,
                has_mask: false,
                metadata: Vec::new(),
            },
            main_bytes: have.slice(..main_end.min(have.len())),
            parts,
            longest: AtomicU32::new(0),
            main,
            file,
        };
        if let Some(index) = &jp2.main.tile_parts {
            let mut at = jp2.main.first_tile_part;
            for &(tile, length) in index {
                jp2.register(&location, tile, at, length)?;
                at += u64::from(length);
            }
            if at > size || jp2.parts.iter().any(|p| p.get().is_none()) {
                return invalid(&location, "a tile index that does not fit the file");
            }
        } else {
            // the first tile-part's marker usually came with the header
            jp2.scan(&location, &have, 0)?;
        }
        Ok(jp2)
    }

    /// The blocks `x` by `y` (in tiles) of `level`, decoded; cropped at the level's edges.
    pub(crate) async fn read_blocks(
        &self,
        source: &ByteSource,
        decoder: &Arc<dyn TileDecoder>,
        decode: &DecodePool,
        level: usize,
        (x, y): (Range<u64>, Range<u64>),
        limits: HeaderLimits,
    ) -> Result<(Block, ReadStats)> {
        let location = self.file.location().to_string();
        let Some(info) = self.header.levels.get(level) else {
            return invalid(&location, &format!("no level {level}"));
        };
        let (columns, rows) = info.blocks();
        if x.start >= x.end || y.start >= y.end || x.end > columns || y.end > rows {
            return invalid(
                &location,
                &format!("no blocks {x:?} by {y:?} in level {level}"),
            );
        }
        let x0 = x.start * info.block_width;
        let y0 = y.start * info.block_height;
        let width = (x.end * info.block_width).min(info.width) - x0;
        let height = (y.end * info.block_height).min(info.height) - y0;
        if width * height * self.header.data_type.size() as u64 > limits.max_decoded_bytes_per_read
        {
            return LimitExceededSnafu {
                what: format!("a read of {width} by {height} pixels of {location}"),
            }
            .fail();
        }
        let mut stats = ReadStats::default();
        let blocks: Vec<(u64, u64)> = y
            .clone()
            .flat_map(|by| x.clone().map(move |bx| (bx, by)))
            .collect();

        let mut positions = Vec::with_capacity(blocks.len());
        for &(bx, by) in &blocks {
            let tile = usize::try_from(by * columns + bx).unwrap_or(usize::MAX);
            positions.push((
                tile,
                self.locate(source, &location, tile, &mut stats).await?,
            ));
        }

        let reduce = u8::try_from(level).unwrap_or(u8::MAX);
        let parts = self
            .tile_parts(source, &location, &positions, reduce, &mut stats)
            .await?;

        let decodes = blocks
            .iter()
            .zip(&parts)
            .map(|(&block, (part, needed, bytes))| {
                let cut = index::cut_out(
                    &location,
                    &self.main,
                    &self.main_bytes,
                    0,
                    part,
                    bytes,
                    *needed,
                );
                let decoder = decoder.clone();
                let location = location.clone();
                let tile = u32::from(part.tile);
                async move {
                    let cut = cut?;
                    let decoded = decode
                        .run(decoder.threads(), move || {
                            decoder.decode(&location, &cut, tile, u32::from(reduce))
                        })
                        .await
                        .ok_or_else(|| Error::Invalid {
                            location: self.file.location().to_string(),
                            message: "a decode panicked".to_string(),
                        })??;
                    Ok::<_, Error>((block, decoded))
                }
            });
        let decoded = futures::future::try_join_all(decodes).await?;

        let pixels = self.compose(&location, level, (x0, y0, width, height), decoded)?;
        Ok((
            Block {
                width: to_usize(width),
                height: to_usize(height),
                pixels,
                mask: None,
                stored: true,
            },
            stats,
        ))
    }

    /// The pixels of the area `(x0, y0, width, height)` of `level` from its decoded tiles.
    fn compose(
        &self,
        location: &str,
        level: usize,
        (x0, y0, width, height): (u64, u64, u64, u64),
        decoded: Vec<((u64, u64), DecodedTile)>,
    ) -> Result<Pixels> {
        let info = self.header.levels[level];
        let mut pixels = Pixels::filled(self.header.data_type, to_usize(width * height), 0.0);
        for ((bx, by), tile) in decoded {
            let expected = (
                info.block_width.min(info.width - bx * info.block_width),
                info.block_height.min(info.height - by * info.block_height),
            );
            if (tile.width as u64, tile.height as u64) != expected {
                let size = format!("{}x{}", tile.width, tile.height);
                return invalid(
                    location,
                    &format!("tile {bx}, {by} of level {level} decoded to {size} pixels"),
                );
            }
            let at = (
                to_usize(bx * info.block_width - x0),
                to_usize(by * info.block_height - y0),
            );
            if !copy_tile(&mut pixels, to_usize(width), &tile.pixels, tile.width, at) {
                return invalid(
                    location,
                    "a tile decoded to another sample type than the header's",
                );
            }
        }
        Ok(pixels)
    }

    /// The headers of the tile-parts at `positions` and the bytes a decode without `reduce`
    /// resolutions needs of each: the headers, and at coarse levels all their bytes, with one
    /// read; the rest, where it is more, with a second.
    async fn tile_parts(
        &self,
        source: &ByteSource,
        location: &str,
        positions: &[(usize, (u64, u32))],
        reduce: u8,
        stats: &mut ReadStats,
    ) -> Result<Vec<(TilePart, u64, Bytes)>> {
        let prefixes: Vec<Range<u64>> = positions
            .iter()
            .map(|&(_, (start, length))| start..start + u64::from(length).min(TILE_PART_PREFIX))
            .collect();
        let prefix_bytes = read(source, &self.file, &prefixes, stats).await?;
        let mut parts = Vec::with_capacity(positions.len());
        for (&(tile, (start, length)), mut bytes) in positions.iter().zip(prefix_bytes) {
            let part = loop {
                match index::tile_part(location, &bytes, start, start)? {
                    Parse::Done(part) => break part,
                    Parse::Need(n) if n <= u64::from(length) && n > bytes.len() as u64 => {
                        bytes = read_one(source, &self.file, start..start + n, stats).await?;
                    }
                    Parse::Need(_) => {
                        return invalid(location, "a tile-part header beyond its tile-part");
                    }
                }
            };
            if usize::from(part.tile) != tile || part.index != 0 || part.count != 1 {
                // a count of 0 is "not stated": more parts may follow that are never looked for
                return unsupported(location, "tiles of several tile-parts");
            }
            let needed = part.needed(&self.main, reduce);
            parts.push((part, needed, bytes));
        }

        let missing: Vec<(usize, Range<u64>)> = parts
            .iter()
            .enumerate()
            .filter(|(_, (_, needed, bytes))| *needed > bytes.len() as u64)
            .map(|(i, (part, needed, _))| (i, part.start..part.start + needed))
            .collect();
        if !missing.is_empty() {
            let ranges: Vec<Range<u64>> = missing.iter().map(|(_, r)| r.clone()).collect();
            let fetched = read(source, &self.file, &ranges, stats).await?;
            for ((i, _), bytes) in missing.iter().zip(fetched) {
                parts[*i].2 = bytes;
            }
        }
        Ok(parts)
    }

    /// Where `tile`'s tile-part is: known, or searched for. Each step reads a window and keeps
    /// every tile-part it finds there; a guess first, then halving the unknown range, then hops
    /// from the nearest tile-part before.
    async fn locate(
        &self,
        source: &ByteSource,
        location: &str,
        tile: usize,
        stats: &mut ReadStats,
    ) -> Result<(u64, u32)> {
        let size = self.file.size();
        let tiles = self.parts.len();
        if tile >= tiles {
            return invalid(location, &format!("no tile {tile}"));
        }
        // each round finds a tile-part, so this bounds a search through every one
        for round in 0..tiles + 16 {
            if let Some(&found) = self.parts[tile].get() {
                return Ok(found);
            }
            let below = (0..tile)
                .rev()
                .find_map(|t| self.parts[t].get().map(|&p| (t, p)));
            let above = (tile + 1..tiles).find_map(|t| self.parts[t].get().map(|&p| (t, p)));
            let window = MIN_SEARCH_WINDOW.max(2 * u64::from(self.longest.load(Ordering::Relaxed)));
            let from = match below {
                Some((t, (start, length))) if tile - t == 1 || round >= 2 * GUESSES => {
                    start + u64::from(length)
                }
                _ => {
                    let (low, low_tile) =
                        below.map_or((self.main.first_tile_part, 0), |(t, (s, _))| (s, t));
                    let (high, high_tile) = above.map_or((size, tiles), |(t, (s, _))| (s, t));
                    let guess = if round < GUESSES {
                        let share = (tile - low_tile) as u64;
                        low + (high - low) * share / ((high_tile - low_tile) as u64).max(1)
                    } else {
                        // sizes too uneven for a guess, e.g. runs of empty tiles
                        low + (high - low) / 2
                    };
                    guess
                        .saturating_sub(window / 4)
                        .min(high.saturating_sub(window))
                        .max(low)
                }
            };
            let end = (from + window).min(size);
            if from >= end {
                break;
            }
            let bytes = read_one(source, &self.file, from..end, stats).await?;
            self.scan(location, &bytes, from)?;
        }
        unsupported(
            location,
            "tile-parts that are not in the order of their tiles",
        )
    }

    /// Keeps the tile-parts that start in `bytes` (the file from `base`). A marker counts only if
    /// its fields are plausible and, where the window shows it, another tile-part or the end of
    /// the codestream follows it.
    fn scan(&self, location: &str, bytes: &[u8], base: u64) -> Result<()> {
        let size = self.file.size();
        let mut i = 0;
        while let Some(offset) = bytes.get(i..).and_then(find_sot) {
            let at = i + offset;
            let Some(sot) = bytes.get(at..at + 12) else {
                break;
            };
            let tile = u16::from_be_bytes([sot[4], sot[5]]);
            let length = u32::from_be_bytes([sot[6], sot[7], sot[8], sot[9]]);
            let (part, parts) = (sot[10], sot[11]);
            let start = base + at as u64;
            let end = start + u64::from(length);
            let next = usize::try_from(end - base)
                .ok()
                .and_then(|n| bytes.get(n..n + 2));
            let plausible = usize::from(tile) < self.parts.len()
                && length >= 14
                && end <= size
                && (parts == 0 || part < parts)
                && next.is_none_or(|n| n == [0xFF, 0x90] || n == [0xFF, 0xD9]);
            if !plausible {
                i = at + 2;
                continue;
            }
            if part != 0 {
                return unsupported(location, "tiles of several tile-parts");
            }
            self.register(location, tile, start, length)?;
            i = usize::try_from(end - base).unwrap_or(usize::MAX);
        }
        Ok(())
    }

    fn register(&self, location: &str, tile: u16, start: u64, length: u32) -> Result<()> {
        let Some(slot) = self.parts.get(usize::from(tile)) else {
            return invalid(
                location,
                &format!("a tile-part of tile {tile}, beyond the tiles"),
            );
        };
        if *slot.get_or_init(|| (start, length)) != (start, length) {
            return unsupported(location, "tiles of several tile-parts");
        }
        self.longest.fetch_max(length, Ordering::Relaxed);
        Ok(())
    }
}

/// The offset of the next SOT marker with its fixed segment length in `bytes`.
fn find_sot(bytes: &[u8]) -> Option<usize> {
    bytes.windows(4).position(|w| w == [0xFF, 0x90, 0x00, 0x0A])
}

/// The levels as GDAL lists them: one per dropped resolution while the level before is larger
/// than 128 pixels in either direction, each with the tile as block. The tiles must halve evenly,
/// so that a block of every level is one tile.
fn levels(location: &str, main: &MainHeader) -> Result<Vec<Level>> {
    if main.origin != (0, 0) || main.tile_origin != (0, 0) {
        return unsupported(location, "an image or tile grid that does not start at 0");
    }
    let (width, height) = (u64::from(main.size.0), u64::from(main.size.1));
    let (tile_width, tile_height) = (u64::from(main.tile.0), u64::from(main.tile.1));
    let mut levels = vec![Level {
        width,
        height,
        block_width: tile_width,
        block_height: tile_height,
    }];
    for n in 1..=main.levels {
        let before = levels[levels.len() - 1];
        if before.width <= GDAL_OVERVIEW_THRESHOLD && before.height <= GDAL_OVERVIEW_THRESHOLD {
            break;
        }
        let d = 1_u64 << n;
        if tile_width % d != 0 || tile_height % d != 0 {
            return unsupported(location, "tiles that do not halve evenly at every level");
        }
        levels.push(Level {
            width: width.div_ceil(d),
            height: height.div_ceil(d),
            block_width: tile_width / d,
            block_height: tile_height / d,
        });
    }
    Ok(levels)
}

/// Copies `tile` (`tile_width` wide) into `out` (`out_width` wide) at `(x, y)`; false if the
/// sample types differ.
fn copy_tile(
    out: &mut Pixels,
    out_width: usize,
    tile: &Pixels,
    tile_width: usize,
    (x, y): (usize, usize),
) -> bool {
    fn rows<T: Copy>(
        out: &mut [T],
        out_width: usize,
        tile: &[T],
        tile_width: usize,
        (x, y): (usize, usize),
    ) {
        for (row, source) in tile.chunks_exact(tile_width).enumerate() {
            let start = (y + row) * out_width + x;
            out[start..start + tile_width].copy_from_slice(source);
        }
    }
    match (out, tile) {
        (Pixels::U8(o), Pixels::U8(t)) => rows(o, out_width, t, tile_width, (x, y)),
        (Pixels::I8(o), Pixels::I8(t)) => rows(o, out_width, t, tile_width, (x, y)),
        (Pixels::U16(o), Pixels::U16(t)) => rows(o, out_width, t, tile_width, (x, y)),
        (Pixels::I16(o), Pixels::I16(t)) => rows(o, out_width, t, tile_width, (x, y)),
        (Pixels::U32(o), Pixels::U32(t)) => rows(o, out_width, t, tile_width, (x, y)),
        (Pixels::I32(o), Pixels::I32(t)) => rows(o, out_width, t, tile_width, (x, y)),
        _ => return false,
    }
    true
}

/// `ranges` of `file` with one read of the byte source, adding its cost to `stats`.
async fn read(
    source: &ByteSource,
    file: &OpenFile,
    ranges: &[Range<u64>],
    stats: &mut ReadStats,
) -> Result<Vec<Bytes>> {
    let (bytes, cost) = source.read(file, ranges).await?;
    stats.requests += cost.requests;
    stats.bytes += cost.bytes;
    stats.cached_chunks += cost.cached_chunks;
    stats.shared_chunks += cost.shared_chunks;
    Ok(bytes)
}

/// `range` of `file`, as [`read`].
async fn read_one(
    source: &ByteSource,
    file: &OpenFile,
    range: Range<u64>,
    stats: &mut ReadStats,
) -> Result<Bytes> {
    let mut bytes = read(source, file, std::slice::from_ref(&range), stats).await?;
    Ok(bytes.pop().unwrap_or_default())
}

fn invalid<T>(location: &str, message: &str) -> Result<T> {
    InvalidSnafu {
        location: location.to_string(),
        message: format!("JPEG 2000: {message}"),
    }
    .fail()
}

fn unsupported<T>(location: &str, what: &str) -> Result<T> {
    UnsupportedSnafu {
        what: format!("JPEG 2000 with {what} ({location})"),
    }
    .fail()
}

#[cfg(test)]
mod tests;
