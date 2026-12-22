//! JPEG 2000 files read tile by tile: level n is the image without its n finest resolutions, and
//! a block of a level is a tile at that resolution.
//!
//! A read finds where its tiles are (from the tile index in TLM markers, else by searching), reads
//! their tile-part headers, then only the bytes of the resolutions it needs, cuts each tile out
//! and decodes it in the read's rayon pool.
//!
//! # Tiles of several tile-parts
//!
//! A tile's data may be split into tile-parts, e.g. one per resolution. Its packets are then
//! those of its parts in the order of the parts, coarsest resolution first, so a read takes the
//! tile's parts from the first on until it has the packets of the resolutions it decodes:
//!
//! - With a tile index, the position of every part is known when the file is opened, and the
//!   parts of a tile may be anywhere in the file.
//! - Without one, the first part of a tile is searched for as for tiles of one part, and each
//!   further part must start where the part before ends, as `OpenJPEG` and GDAL write them. Parts
//!   that are interleaved with those of other tiles are `Unsupported`.
//!
//! A read stops taking parts at the first of these:
//!
//! 1. The parts so far list their packets (PLT) and hold all packets the decode needs. At a
//!    coarse level these are the first parts only, and the last of them is cut after its last
//!    needed packet.
//! 2. The part is the tile's last: by the tile index, or by the number of parts that a part
//!    states (`TNsot`).
//!
//! If neither can be told (no packet lengths, no tile index and no stated number of parts), there
//! may be parts the read never sees, and the file is `Unsupported`.
//!
//! Requests: the headers of the parts come with one read per part taken, of all tiles of the
//! read at once; at full resolution of an indexed file with one read for all parts. One more
//! read fetches what the headers' reads did not bring of the parts' bytes.

use super::gml::{self, Georeference};
use super::index::{self, CutPart, MainHeader, Parse, TilePart, TlmEntry};
use super::{DecodedTile, SharedBlock, j2k_native};
use crate::bytes::{ByteSource, Location, OpenFile, RangeRead, RangesRead, ReadBudget, ReadStats};
use crate::error::{Error, InvalidSnafu, Result, UnsupportedSnafu};
use crate::raster::{Area, Block, BlockPosition, DataType, Pixels, copy_mask};
use crate::raster::{BlockShape, Header, HeaderLimits, Level, last_alpha_band_is_mask};
use crate::store::{DecodedKey, Plane};
use crate::to_usize;
use crate::{BlockRead, RasterFile, RasterStore};
use bytes::Bytes;
use std::num::{NonZeroU8, NonZeroU64};
use std::ops::Range;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, OnceLock};

/// GDAL lists one more overview while the level before is larger than this in either direction
/// (`nW > 128 || nH > 128` in `jp2opjlikedataset.cpp`, checked in GDAL 3.8.5 and 3.12.2).
const GDAL_OVERVIEW_THRESHOLD: u64 = 128;
/// What a read fetches of a tile-part first: its header and, at coarse levels, all it needs.
const TILE_PART_PREFIX: u64 = 64 * 1024;
/// The least a search for tile-parts reads at once.
const MIN_SEARCH_WINDOW: u64 = 256 * 1024;
/// Guesses by the tile-parts' average size before the search halves the unknown range instead.
const GUESSES: usize = 2;
/// The most bytes of boxes after the codestream that an open fetches for their georeference.
const MAX_TAIL_BYTES: u64 = 1 << 20;

/// An opened JPEG 2000 file: its header and what is known of where its tiles are.
#[derive(Debug)]
pub struct Jp2 {
    file: OpenFile,
    header: Header,
    main: MainHeader,
    /// the codestream from its start, at `main_base` in the file, to its first tile-part: the
    /// main header
    main_bytes: Bytes,
    main_base: u64,
    /// start and length of each tile's first tile-part, once known
    first_parts: Box<[OnceLock<PartAt>]>,
    /// with a tile index: start and length of every tile-part of each tile, in file order
    indexed_parts: Option<Box<[Positions]>>,
    /// the longest tile-part seen, so that a search window holds at least two
    longest: AtomicU32,
    /// the most tile-parts a tile was seen to have, so that a search window reaches past a tile
    most_parts: AtomicU32,
    /// the offset of the codestream's end marker, where a last tile-part without length ends
    end_of_codestream: u64,
    /// the component that is the alpha band; the mask of the other bands if the header says so
    alpha_component: Option<u16>,
}

/// Start and length of tile-parts.
type Positions = Vec<PartAt>;

/// Where a tile-part is in the file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PartAt {
    start: u64,
    length: u32,
}

/// A tile-part of a read: its header, how many of its bytes the read needs, and its bytes from
/// its start.
type ReadPart = CutPart<Bytes>;

/// A tile of a read and where its first tile-part is.
#[derive(Clone, Copy)]
struct TileStart {
    tile: u16,
    first_part: PartAt,
}

/// A tile-part whose header a read fetches next: its start and, where known, its length.
#[derive(Clone, Copy)]
struct NextPart {
    start: u64,
    length: Option<u32>,
}

/// A [`NextPart`] of the tile in slot `slot` of a read.
struct PlannedPart {
    slot: usize,
    part: NextPart,
}

/// The bytes at `range` that a read still needs of part `part` of the tile in slot `tile_slot`.
struct MissingBytes {
    tile_slot: usize,
    part: usize,
    range: Range<u64>,
}

/// Tiles searched for together under one budget: a Sentinel-2 file of 121 tiles stays one group.
const SEARCH_GROUP: usize = 128;

/// What a read knows of one of its tiles while it takes the tile's parts.
struct TileRead {
    tile: u16,
    /// the packets the decode needs: those of the resolutions it keeps
    packets_needed: u64,
    /// the tile's first parts, in order
    parts: Vec<ReadPart>,
    /// the packets of `parts`
    packets: u64,
    /// whether the decode needs all of the tile, see [`MainHeader::whole_tiles`]
    needs_whole_tile: bool,
    /// whether each of `parts` lists its packets
    parts_list_packets: bool,
    /// the tile's number of parts, if one of `parts` states it
    part_count: Option<NonZeroU8>,
    /// whether `parts` are all the read needs
    done: bool,
}

impl Jp2 {
    /// The bytes its header takes in memory, about: the main header and the tiles' positions.
    pub(crate) fn header_bytes(&self) -> u64 {
        let position = size_of::<OnceLock<PartAt>>() + size_of::<Positions>();
        let indexed = self
            .indexed_parts
            .iter()
            .flatten()
            .map(Vec::len)
            .sum::<usize>();
        let first_parts = self.first_parts.len() * position;
        (self.main_bytes.len() + first_parts + indexed * size_of::<PartAt>()) as u64
    }

    /// Reads and checks the main header of `file`. With a tile index, the tiles' positions come
    /// with it; without, reads search for them. Its steps:
    ///
    /// 1. the file's start, read until the main header parses;
    /// 2. the levels and the sample type;
    /// 3. a slot per tile for its first tile-part, and the tile index if there is one;
    /// 4. the boxes after the codestream, and the georeference;
    /// 5. the alpha band and whether it is the mask of the others;
    /// 6. the `Jp2`;
    /// 7. the first tile-parts from the tile index, or those that came with the header.
    async fn parse(source: &ByteSource, file: OpenFile, limits: HeaderLimits) -> Result<Self> {
        let location = file.location().to_string();
        let mut stats = ReadStats::default();
        // the header read is a read of its own
        let budget = source.budget();
        let size = file.size();

        // 1. the file's start up to the end of the main header
        let mut have = Bytes::new();
        let mut want = file.fetch().open_bytes.get().min(size);
        let (main, main_base, end) = loop {
            if want > size {
                return invalid(&location, "the file ends inside its header");
            }
            if want > have.len() as u64 {
                have = read_one(source, &file, 0..want, &budget, &mut stats).await?;
            }
            let codestream = match index::codestream(&location, &have, size)? {
                Parse::Done(codestream) => codestream,
                Parse::Need(n) => {
                    want = n.max(want * 2).min(size.max(n));
                    continue;
                }
            };
            match index::main_header(&location, &have, 0, codestream.start, limits)? {
                Parse::Done(main) => break (main, codestream.start, codestream.end),
                Parse::Need(n) => want = n.max(want * 2).min(size.max(n)),
            }
        };

        // 2. the levels and the sample type
        let levels = levels(&location, &main)?;
        let Some(data_type) = super::data_type(main.precision.into(), main.signed) else {
            let bits = main.precision;
            return unsupported(&location, &format!("samples of {bits} bits"));
        };

        // 3. the tiles' slots and the tile index
        let grid = main.tiles();
        let tiles = usize::try_from(grid.columns * grid.rows).unwrap_or(usize::MAX);
        let first_parts: Box<[OnceLock<PartAt>]> = (0..tiles).map(|_| OnceLock::new()).collect();
        let main_end = usize::try_from(main.first_tile_part).unwrap_or(usize::MAX);
        let indexed_parts = (main.tile_parts.as_ref())
            .map(|index| indexed(&location, index, main.first_tile_part, tiles, size))
            .transpose()?;

        // 4. the boxes before the codestream are in what was read to find it; GDAL reads the
        // boxes after it too, where it writes a georeference changed in place
        let long_tail = size.saturating_sub(end) > MAX_TAIL_BYTES;
        let tail = if end >= size || long_tail {
            Bytes::new()
        } else if have.len() as u64 >= size {
            have.slice(to_usize(end)..)
        } else {
            read_one(source, &file, end..size, &budget, &mut stats).await?
        };
        let georeference = georeference(&location, &have, &tail, long_tail);

        // 5. the alpha band and its mask
        let alpha_component = alpha_component(&have, main.components.get());
        if main.one_bit.is_some() && (main.one_bit != alpha_component || main.signed) {
            return unsupported(&location, "a 1-bit component that is not an alpha band");
        }
        let mask_is_alpha = alpha_component == Some(main.components.get() - 1)
            && last_alpha_band_is_mask(main.components.get(), data_type);

        // 6. the opened file
        let jp2 = Self {
            header: Header {
                levels,
                data_type,
                // nodata comes from the dataset
                nodata: None,
                geo_transform: georeference.map(|g| g.geo_transform),
                geo_transform_of_negative_scale_y: None,
                epsg: georeference.and_then(|g| g.epsg),
                bands: main.components,
                has_mask: mask_is_alpha,
                mask_is_alpha,
                metadata: Vec::new(),
            },
            // a copy: a slice would keep all that the open downloaded for as long as the header
            main_bytes: Bytes::copy_from_slice(
                have.get(to_usize(main_base)..main_end.min(have.len()))
                    .unwrap_or_default(),
            ),
            main_base,
            first_parts,
            indexed_parts,
            longest: AtomicU32::new(0),
            most_parts: AtomicU32::new(1),
            // the codestream ends with its end marker
            end_of_codestream: end.saturating_sub(2),
            alpha_component,
            main,
            file,
        };

        // 7. the first tile-parts that are known already
        if let Some(indexed) = &jp2.indexed_parts {
            for (slot, of_tile) in jp2.first_parts.iter().zip(indexed) {
                slot.get_or_init(|| of_tile[0]);
            }
        } else {
            // the first tile-part's marker usually came with the header; the header itself is not
            // searched, as its segments may hold any bytes
            let parts = have.get(main_end..).unwrap_or_default();
            jp2.scan(&location, parts, jp2.main.first_tile_part)?;
        }
        Ok(jp2)
    }
}

/// The tile-parts of each of the `tiles` by a tile index (TLM), which lists the tile and length
/// of every tile-part from `first` on, in a file of `size` bytes.
fn indexed(
    location: &str,
    index: &[TlmEntry],
    first: u64,
    tiles: usize,
    size: u64,
) -> Result<Box<[Positions]>> {
    let mut by_tile = vec![Vec::new(); tiles];
    let mut at = first;
    for &TlmEntry { tile, length } in index {
        let Some(of_tile) = by_tile.get_mut(usize::from(tile)) else {
            return invalid(
                location,
                &format!("a tile-part of tile {tile}, beyond the tiles"),
            );
        };
        of_tile.push(PartAt { start: at, length });
        at += u64::from(length);
    }
    if at > size || by_tile.iter().any(Vec::is_empty) {
        return invalid(location, "a tile index that does not fit the file");
    }
    Ok(by_tile.into_boxed_slice())
}

impl RasterFile for Jp2 {
    /// The positions of the file's tiles are kept with its header as reads find them.
    async fn open(store: &RasterStore, location: &Location) -> Result<Arc<Self>> {
        let source = &store.source;
        let file = source.open(location, store.jp2s.fetch).await?;
        let version_tag = file.version_tag().to_string();
        let parse = async {
            let jp2 = Self::parse(source, file, store.limits).await?;
            // a refusal by the main header's coding style, before any tile is read
            jp2.main
                .coding
                .supported(&jp2.file.location().to_string(), store.wavelet_9_7)?;
            Ok(jp2)
        };
        store.jp2s.header(location, version_tag, parse).await
    }

    fn header(&self) -> &Header {
        &self.header
    }

    /// Tiles, cropped at the level's edges. A band is a component of the codestream.
    async fn read_blocks(
        &self,
        store: &RasterStore,
        pool: &Arc<rayon::ThreadPool>,
        band: u16,
        level: usize,
        x: Range<u64>,
        y: Range<u64>,
    ) -> Result<BlockRead> {
        let location = self.file.location().to_string();
        let (source, limits) = (&*store.source, store.limits);
        // a decode holds the samples of all bands
        let bands = u64::from(self.header.bands.get());
        let area = (self.header).area(&location, band, level, (&x, &y), bands, limits)?;
        // `area` refuses a level beyond the header's, which are at most 33
        let reduce = u8::try_from(level).unwrap_or(u8::MAX);
        let mut stats = ReadStats::default();
        // the tiles of the read are its blocks
        let blocks: Vec<BlockPosition> = y
            .flat_map(|row| x.clone().map(move |column| BlockPosition { column, row }))
            .collect();

        // Without a tile index each tile is searched for. The searches of a group run together,
        // as their windows lie all over the file, and what one finds, the others take from
        // `first_parts`. Each group has a budget of its own and drops its windows when it ends.
        let mut starts = Vec::with_capacity(blocks.len());
        for group in blocks.chunks(SEARCH_GROUP) {
            let (location_ref, budget) = (&location, &source.budget());
            let searches = group.iter().map(|&at| async move {
                let tile = self.tile_index(location_ref, at)?;
                let mut stats = ReadStats::default();
                let first_part = self
                    .locate(source, location_ref, tile, budget, &mut stats)
                    .await?;
                Ok::<_, Error>((TileStart { tile, first_part }, stats))
            });
            for (start, searched) in futures::future::try_join_all(searches).await? {
                stats += searched;
                starts.push(start);
            }
        }

        let budget = source.budget();
        let parts = self
            .tile_parts(source, &location, &starts, reduce, &budget, &mut stats)
            .await?;
        // a refusal by a tile's own coding style, before its decode
        for parts in &parts {
            (self.main)
                .coding_of(parts.iter().map(|read| &read.part))
                .supported(&location, store.wavelet_9_7)?;
        }

        let decodes = blocks.iter().zip(&parts).map(|(&at, parts)| {
            let decoded = self.decode_tile(store, pool, &location, parts, at, reduce);
            async move {
                Ok::<_, Error>(SharedBlock {
                    at,
                    tile: decoded.await?,
                })
            }
        });
        let decoded = futures::future::try_join_all(decodes).await?;

        let block = self.compose(&location, band, &area, &decoded)?;
        Ok(BlockRead { block, stats })
    }
}

impl Jp2 {
    /// The index of the tile that is `block` of every level.
    fn tile_index(&self, location: &str, block: BlockPosition) -> Result<u16> {
        let index = block.row * self.main.tiles().columns + block.column;
        // `parse_siz` refuses a grid of more than 65536 tiles
        u16::try_from(index).or_else(|_| invalid(location, &format!("no tile {index}")))
    }

    /// The tile at `block` of level `reduce`, decoded from `parts`. The reads of a tile share one
    /// decode: those of its bands, and those of the windows of a tile larger than a read's unit.
    async fn decode_tile(
        &self,
        store: &RasterStore,
        pool: &Arc<rayon::ThreadPool>,
        location: &str,
        parts: &[ReadPart],
        block: BlockPosition,
        reduce: u8,
    ) -> Result<Arc<DecodedTile>> {
        let tile = self.tile_index(location, block)?;
        let decoded = async move {
            let Some(rect) = self.main.tile_rect(tile, reduce) else {
                return invalid(location, &format!("tile {tile} outside the grid"));
            };
            let cut = index::cut_out(
                location,
                &self.main,
                &self.main_bytes,
                self.main_base,
                parts,
            )?;
            let location_owned = location.to_string();
            // 16 bytes per pixel of the largest block; a decode needs about 10 in all
            let max_working_bytes =
                usize::try_from(store.limits.max_block_pixels.saturating_mul(16))
                    .unwrap_or(usize::MAX);
            let decoded = store
                .decode_limit
                .run(
                    crate::decode::Decoder::J2kNative,
                    pool,
                    location,
                    move || {
                        j2k_native::decode(
                            &location_owned,
                            &cut,
                            tile.into(),
                            rect,
                            reduce.into(),
                            max_working_bytes,
                        )
                    },
                )
                .await??;
            Ok(Arc::new(decoded))
        };
        let key = DecodedKey {
            location: self.file.location().clone(),
            version_tag: self.file.version_tag().to_string(),
            level: usize::from(reduce),
            plane: Plane::Data,
            block,
        };
        store.decode_shared(key, decoded).await
    }

    /// The pixels of `band` in `area` from its decoded tiles, and the mask of the alpha band.
    fn compose(
        &self,
        location: &str,
        band: u16,
        area: &Area,
        decoded: &[SharedBlock],
    ) -> Result<Block> {
        let samples = to_usize(area.width * area.height);
        let mut pixels = Pixels::filled(self.header.data_type, samples, 0.0);
        // the alpha band is the mask of the others, and has none itself
        let alpha = self
            .alpha_component
            .filter(|&alpha| alpha != band && self.header.mask_is_alpha);
        let mut mask = alpha.map(|_| vec![false; samples]);
        for SharedBlock { at, tile } in decoded {
            let (bx, by) = (at.column, at.row);
            // the tile is the block, cut at the level's edges
            let width =
                (area.x0 + area.width).min((bx + 1) * area.block_width) - bx * area.block_width;
            let height =
                (area.y0 + area.height).min((by + 1) * area.block_height) - by * area.block_height;
            if (tile.width as u64, tile.height as u64) != (width, height) {
                let size = format!("{}x{}", tile.width, tile.height);
                return invalid(
                    location,
                    &format!("tile {bx}, {by} decoded to {size} pixels"),
                );
            }
            let samples = band_of(location, tile, *at, band)?;
            // GDAL reads a 1-bit alpha band in the others' type, as 0 and 255 next to 8-bit bands
            let scale = if self.main.precision == 8 { 255 } else { 1 };
            let widened = (self.main.one_bit == Some(band))
                .then(|| widen(samples, self.header.data_type, scale))
                .flatten();
            let samples = widened.as_ref().unwrap_or(samples);
            if !pixels.copy_block(samples, tile.width, *at, area) {
                return invalid(
                    location,
                    "a tile decoded to another sample type than the header's",
                );
            }
            if let (Some(mask), Some(alpha)) = (&mut mask, alpha) {
                copy_mask(
                    mask,
                    band_of(location, tile, *at, alpha)?,
                    tile.width,
                    *at,
                    area,
                );
            }
        }
        Ok(Block {
            width: to_usize(area.width),
            height: to_usize(area.height),
            pixels,
            mask,
            stored: true,
        })
    }

    /// The tile-parts a decode without `reduce` resolutions needs of each tile at `starts`, with
    /// the bytes it needs of each. See the module's documentation for which parts these are and
    /// what reading them costs. Its steps:
    ///
    /// 1. a `TileRead` per tile;
    /// 2. in rounds: the next parts each unfinished tile needs, their prefixes read at once, and
    ///    each part's header parsed (reading more until it fits), checked against the tile index
    ///    and the file, and added to its tile;
    /// 3. the missing bytes of all parts, with one read.
    async fn tile_parts(
        &self,
        source: &ByteSource,
        location: &str,
        starts: &[TileStart],
        reduce: u8,
        budget: &ReadBudget,
        stats: &mut ReadStats,
    ) -> Result<Vec<Vec<ReadPart>>> {
        let size = self.file.size();

        // 1. a read per tile
        let resolution = self.main.levels.saturating_sub(reduce);
        let mut tiles: Vec<TileRead> = starts
            .iter()
            .map(|start| TileRead {
                tile: start.tile,
                packets_needed: self.main.packets_up_to(start.tile, resolution),
                parts: Vec::new(),
                packets: 0,
                needs_whole_tile: false,
                parts_list_packets: true,
                part_count: None,
                done: false,
            })
            .collect();

        // 2. each round takes at least one part of every unfinished tile, and a tile has at most
        // 256: a part is only taken with the index that follows the part before
        loop {
            let mut next = Vec::new();
            for (slot, (tile, start)) in tiles.iter().zip(starts).enumerate() {
                if !tile.done {
                    let parts = self.next_parts(location, tile, start.first_part, reduce)?;
                    next.extend(parts.into_iter().map(|part| PlannedPart { slot, part }));
                }
            }
            if next.is_empty() {
                break;
            }
            let prefixes: Vec<Range<u64>> = next
                .iter()
                .map(|planned| {
                    let NextPart { start, length } = planned.part;
                    let prefix = length.map_or(TILE_PART_PREFIX, |length| {
                        u64::from(length).min(TILE_PART_PREFIX)
                    });
                    start..(start + prefix).min(size)
                })
                .collect();
            let prefix_bytes = read(source, &self.file, &prefixes, budget, stats).await?;
            for (PlannedPart { slot, part }, mut bytes) in next.into_iter().zip(prefix_bytes) {
                if tiles[slot].done {
                    // read ahead for a tile that needed fewer parts
                    continue;
                }
                let part = self
                    .parse_part(source, location, part, &mut bytes, budget, stats)
                    .await?;
                self.add_part(location, &mut tiles[slot], part, bytes, reduce)?;
            }
        }
        if tiles.iter().any(|tile| !tile.done) {
            return invalid(location, "a tile without the tile-parts of its tile index");
        }

        // 3. the bytes of the parts that their prefixes did not bring
        let missing: Vec<MissingBytes> = tiles
            .iter()
            .enumerate()
            .flat_map(|(tile_slot, tile)| {
                tile.parts
                    .iter()
                    .enumerate()
                    .filter(|(_, read)| read.needed > read.bytes.len() as u64)
                    .map(move |(part, read)| MissingBytes {
                        tile_slot,
                        part,
                        range: read.part.start..read.part.start + read.needed,
                    })
            })
            .collect();
        if !missing.is_empty() {
            let ranges: Vec<Range<u64>> = missing.iter().map(|m| m.range.clone()).collect();
            let fetched = read(source, &self.file, &ranges, budget, stats).await?;
            for (missing, bytes) in missing.iter().zip(fetched) {
                tiles[missing.tile_slot].parts[missing.part].bytes = bytes;
            }
        }
        Ok(tiles.into_iter().map(|tile| tile.parts).collect())
    }

    /// The header of the tile-part `next`, of which `bytes` are the start, checked against the
    /// tile index and the file. Until the header fits, `bytes` grow by reading more of the part.
    async fn parse_part(
        &self,
        source: &ByteSource,
        location: &str,
        next: NextPart,
        bytes: &mut Bytes,
        budget: &ReadBudget,
        stats: &mut ReadStats,
    ) -> Result<TilePart> {
        let (size, start) = (self.file.size(), next.start);
        // a part of unknown length ends with the file at the latest
        let limit = next.length.map_or(size - start, u64::from);
        let part = loop {
            match index::tile_part(location, bytes, start, start, self.end_of_codestream)? {
                Parse::Done(part) => break part,
                Parse::Need(n) if n <= limit && n > bytes.len() as u64 => {
                    // at least twice as much: the header is parsed anew each time
                    let more = n.max(2 * bytes.len() as u64).min(limit);
                    *bytes =
                        read_one(source, &self.file, start..start + more, budget, stats).await?;
                }
                Parse::Need(_) => {
                    return invalid(location, "a tile-part header beyond its tile-part");
                }
            }
        };
        if next.length.is_some_and(|length| length != part.length)
            || part.start + u64::from(part.length) > size
        {
            return invalid(
                location,
                "a tile-part of another length than the tile index or the file allows",
            );
        }
        Ok(part)
    }

    /// The parts of `tile` whose headers its read fetches next; `first` is where its first part
    /// is.
    fn next_parts(
        &self,
        location: &str,
        tile: &TileRead,
        first: PartAt,
        reduce: u8,
    ) -> Result<Vec<NextPart>> {
        let have = tile.parts.len();
        if let Some(indexed) = &self.indexed_parts {
            let rest = indexed
                .get(usize::from(tile.tile))
                .and_then(|parts| parts.get(have..))
                .unwrap_or_default();
            // full resolution needs every part, so their headers come with one read; a coarser
            // level stops at a part that only the headers before it tell
            let ahead = if reduce == 0 { rest.len() } else { 1 };
            return Ok(rest
                .iter()
                .take(ahead)
                .map(|at| NextPart {
                    start: at.start,
                    length: Some(at.length),
                })
                .collect());
        }
        let Some(CutPart { part: last, .. }) = tile.parts.last() else {
            return Ok(vec![NextPart {
                start: first.start,
                length: Some(first.length),
            }]);
        };
        // without a tile index, a further part is only looked for where the part before ends
        let start = last.start + u64::from(last.length);
        if start + 12 > self.file.size() {
            return unsupported(
                location,
                "tiles that do not tell where their tile-parts end",
            );
        }
        Ok(vec![NextPart {
            start,
            length: None,
        }])
    }

    /// Adds `part`, the next of `tile`'s parts, with its `bytes` to the tile's read, and decides
    /// how much of it the read needs and whether it is the last the read takes.
    fn add_part(
        &self,
        location: &str,
        tile: &mut TileRead,
        part: TilePart,
        bytes: Bytes,
        reduce: u8,
    ) -> Result<()> {
        let have = tile.parts.len();
        if part.tile != tile.tile || usize::from(part.part_index) != have {
            return unsupported(
                location,
                "tile-parts of a tile that do not follow each other",
            );
        }
        if part.part_count.is_some() {
            tile.part_count = part.part_count;
        }
        let listed = self
            .indexed_parts
            .as_ref()
            .and_then(|indexed| indexed.get(usize::from(tile.tile)));
        if let Some(listed) = listed
            && let Some(count) = part.part_count
            && usize::from(count.get()) != listed.len()
        {
            // the read would end with the listed parts, and the decode would miss the others
            return invalid(
                location,
                "a tile index with another number of tile-parts than the tile states",
            );
        }
        let before = tile.packets;
        tile.packets += part.packets.len() as u64;
        tile.parts_list_packets &= !part.packets.is_empty();
        // a part that ends with the codestream is the last of all
        let last = part.start + u64::from(part.length) >= self.end_of_codestream
            || match &self.indexed_parts {
                Some(indexed) => indexed
                    .get(usize::from(tile.tile))
                    .is_none_or(|parts| have + 1 >= parts.len()),
                None => tile
                    .part_count
                    .is_some_and(|count| have + 1 >= usize::from(count.get())),
            };
        // only packet lengths tell that the decode's packets are all there before the last part,
        // and only where the first packets are those of the coarse resolutions. With EPH markers,
        // decoders such as OpenJPEG read on into the next packet's header and fail at a missing
        // one, also where the read ends with a tile-part: such tiles are read whole.
        tile.needs_whole_tile |= self.main.whole_tiles || part.own_coding;
        let enough = !tile.needs_whole_tile
            && tile.parts_list_packets
            && tile.packets >= tile.packets_needed;
        let needed = if enough && reduce > 0 {
            part.needed(tile.packets_needed - before)
        } else {
            u64::from(part.length)
        };
        tile.parts.push(CutPart {
            part,
            needed,
            bytes,
        });
        tile.done = enough || last;
        Ok(())
    }

    /// Where `tile`'s first tile-part is: known, or searched for. Each round reads a window and
    /// keeps every tile-part it finds there; a guess first, then halving the unknown range, then
    /// hops from the nearest tile-part before. A round's steps:
    ///
    /// 1. return the position if a search has found it;
    /// 2. the nearest tiles before and after whose position is known;
    /// 3. the window's size;
    /// 4. the window's start: after the tile before, or a guess between the known tiles;
    /// 5. a window the round before scanned already is not read again;
    /// 6. read and scan the window, or widen the next one.
    async fn locate(
        &self,
        source: &ByteSource,
        location: &str,
        tile: u16,
        budget: &ReadBudget,
        stats: &mut ReadStats,
    ) -> Result<PartAt> {
        let size = self.file.size();
        let tiles = self.first_parts.len();
        let tile = usize::from(tile);
        if tile >= tiles {
            return invalid(location, &format!("no tile {tile}"));
        }
        // A window shows a tile-part only with its end, and its size follows the parts found. If
        // a window shows none, the parts are longer than it: the next one is twice as long. It
        // stays that wide after a hit on purpose: smaller windows would need more requests for
        // the next hops.
        let mut doublings = 0;
        // rounds whose window showed a tile-part; a round that widens searches the same place again
        let mut hits = 0;
        // the window of the round before: the same bytes show nothing new
        let mut scanned = None;
        // each round finds a tile-part or widens, so this bounds a search through every one
        for _ in 0..tiles + 48 {
            // 1. a position found
            if let Some(&found) = self.first_parts[tile].get() {
                return Ok(found);
            }

            // 2. the nearest known tiles
            let below = (0..tile)
                .rev()
                .find_map(|t| self.first_parts[t].get().map(|&p| (t, p)));
            let above = (tile + 1..tiles).find_map(|t| self.first_parts[t].get().map(|&p| (t, p)));

            // 3. two tiles of the longest parts seen, so that a hop from a tile reaches the next
            let window = MIN_SEARCH_WINDOW
                .max(
                    2 * u64::from(self.longest.load(Ordering::Relaxed))
                        * u64::from(self.most_parts.load(Ordering::Relaxed)),
                )
                .saturating_mul(1 << doublings)
                .min(size);

            // 4. the window's start
            let from = match below {
                Some((t, at)) if tile - t == 1 || hits >= 2 * GUESSES => {
                    at.start + u64::from(at.length)
                }
                _ => {
                    let (high, high_tile) = above.map_or((size, tiles), |(t, at)| (at.start, t));
                    // a tile out of order may start after a later one; the bounds keep to tiles
                    // in order
                    let (low, low_tile) = (0..tile)
                        .rev()
                        .find_map(|t| {
                            let start = self.first_parts[t].get()?.start;
                            (start < high).then_some((start, t))
                        })
                        .unwrap_or((self.main.first_tile_part.min(high), 0));
                    let guess = if hits < GUESSES {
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

            // 5. a window scanned already
            if scanned.replace((from, end)) == Some((from, end)) {
                if hits >= 2 * GUESSES {
                    // the last way to look, from the nearest tile before, found no further one
                    break;
                }
                hits += 1;
                continue;
            }

            // 6. read and scan, or widen
            let bytes = read_one(source, &self.file, from..end, budget, stats).await?;
            if self.scan(location, &bytes, from)? {
                hits += 1;
            } else {
                doublings = (doublings + 1).min(32);
            }
        }
        unsupported(
            location,
            "tile-parts that a search does not find, e.g. not in the order of their tiles",
        )
    }

    /// Keeps the first tile-parts of tiles that start in `bytes` (the file from `base`), and
    /// skips their further parts. A marker counts only if its fields are plausible and the window
    /// shows another tile-part or the end of the codestream after it. Says whether it saw one.
    fn scan(&self, location: &str, bytes: &[u8], base: u64) -> Result<bool> {
        let size = self.file.size();
        let mut i = 0;
        let mut seen = false;
        while let Some(offset) = bytes.get(i..).and_then(find_sot) {
            let at = i + offset;
            let Some(sot) = bytes.get(at..at + 12) else {
                break;
            };
            let tile = u16::from_be_bytes([sot[4], sot[5]]);
            let start = base + at as u64;
            // a last tile-part may state no length: it ends with the codestream
            let length = match u32::from_be_bytes([sot[6], sot[7], sot[8], sot[9]]) {
                0 => u32::try_from(self.end_of_codestream.saturating_sub(start)).unwrap_or(0),
                length => length,
            };
            let (part_index, part_count) = (sot[10], sot[11]);
            let end = start + u64::from(length);
            let next = usize::try_from(end - base)
                .ok()
                .and_then(|n| bytes.get(n..n + 2));
            // Only a marker that another tile-part or the codestream's end follows counts. One
            // whose end lies beyond the window may be bytes of a marker segment, e.g. of packet
            // lengths, and is looked at again by a window that shows its end.
            let confirmed = usize::from(tile) < self.first_parts.len()
                && length >= 14
                && end <= size
                && (part_count == 0 || part_index < part_count)
                && next.is_some_and(|n| n == [0xFF, 0x90] || n == [0xFF, 0xD9]);
            if !confirmed {
                i = at + 2;
                continue;
            }
            seen = true;
            self.longest.fetch_max(length, Ordering::Relaxed);
            let parts_seen = u32::from(part_count).max(u32::from(part_index) + 1);
            self.most_parts.fetch_max(parts_seen, Ordering::Relaxed);
            // a further part of a tile is read after the tile's part before, not searched for
            if part_index == 0 {
                self.register(location, tile, start, length)?;
            }
            i = usize::try_from(end - base).unwrap_or(usize::MAX);
        }
        Ok(seen)
    }

    fn register(&self, location: &str, tile: u16, start: u64, length: u32) -> Result<()> {
        let Some(slot) = self.first_parts.get(usize::from(tile)) else {
            return invalid(
                location,
                &format!("a tile-part of tile {tile}, beyond the tiles"),
            );
        };
        let at = PartAt { start, length };
        if *slot.get_or_init(|| at) != at {
            return unsupported(location, "a tile with two first tile-parts");
        }
        Ok(())
    }
}

/// The samples of `band` of `tile`, the decoded block at `at`.
fn band_of<'a>(
    location: &str,
    tile: &'a DecodedTile,
    at: BlockPosition,
    band: u16,
) -> Result<&'a Pixels> {
    tile.bands.get(usize::from(band)).map_or_else(
        || {
            let (bx, by, bands) = (at.column, at.row, tile.bands.len());
            invalid(
                location,
                &format!("tile {bx}, {by} decoded to {bands} bands"),
            )
        },
        Ok,
    )
}

/// The offset of the next SOT marker with its fixed segment length in `bytes`.
fn find_sot(bytes: &[u8]) -> Option<usize> {
    bytes.windows(4).position(|w| w == [0xFF, 0x90, 0x00, 0x0A])
}

/// The component that the `cdef` box in the header box of `bytes` (the file from offset 0) names
/// as opacity, as GDAL looks for it: in a box that describes all `components`.
fn alpha_component(bytes: &[u8], components: u16) -> Option<u16> {
    let cdef = gml::boxes(bytes)
        .take_while(|(kind, _)| *kind != b"jp2c")
        .filter(|(kind, _)| *kind == b"jp2h")
        .flat_map(|(_, content)| gml::boxes(content))
        .find(|(kind, _)| *kind == b"cdef")?
        .1;
    if cdef.get(..2)? != components.to_be_bytes() {
        return None;
    }
    // per channel its number, type (1: opacity) and association
    let channels = cdef.get(2..)?.as_chunks::<6>().0;
    channels
        .iter()
        .filter(|channel| channel[2..4] == [0, 1])
        .map(|channel| u16::from_be_bytes([channel[0], channel[1]]))
        .next_back()
        .filter(|&component| component < components)
}

/// The samples of a 1-bit component (0 or 1) as `data_type`, times `scale`.
fn widen(bits: &Pixels, data_type: DataType, scale: u8) -> Option<Pixels> {
    let Pixels::U8(bits) = bits else {
        return None;
    };
    let scaled = bits.iter().map(move |&bit| bit * scale);
    Some(match data_type {
        DataType::U8 => Pixels::U8(scaled.collect()),
        DataType::U16 => Pixels::U16(scaled.map(u16::from).collect()),
        DataType::I16 => Pixels::I16(scaled.map(i16::from).collect()),
        DataType::U32 => Pixels::U32(scaled.map(u32::from).collect()),
        DataType::I32 => Pixels::I32(scaled.map(i32::from).collect()),
        _ => return None,
    })
}

/// The levels as GDAL lists them (`jp2opjlikedataset.cpp`), so that a file gives the same picture
/// whether the workers or this reader read it: one per dropped resolution while the level before
/// is larger than 128 pixels in either direction and the tiles halve evenly. GDAL does not ask the
/// tiles to halve if they are under 32 pixels in an image of up to 1024, if one tile is an image
/// over 1024 pixels, or if the image is smaller than its tile. The block of each level is the
/// tile, cut to the level.
fn levels(location: &str, main: &MainHeader) -> Result<Vec<Level>> {
    let (width, height) = (
        u64::from(main.size.width.get()),
        u64::from(main.size.height.get()),
    );
    let (tile_width, tile_height) = (
        u64::from(main.tile.width.get()),
        u64::from(main.tile.height.get()),
    );
    let one_tile = width <= tile_width && height <= tile_height;
    let halving = !((width <= 1024 && height <= 1024 && tile_width < 32 && tile_height < 32)
        || ((width, height) == (tile_width, tile_height) && (width > 1024 || height > 1024))
        || (width < tile_width && height < tile_height));
    let level = |d: u64| {
        let (width, height) = (width.div_ceil(d), height.div_ceil(d));
        // `parse_siz` refuses an image or tile without pixels
        let block = |tile: u64, size: u64| NonZeroU64::new(tile.div_ceil(d).min(size));
        let (Some(block_width), Some(block_height)) =
            (block(tile_width, width), block(tile_height, height))
        else {
            return invalid(location, "an image or tile without pixels");
        };
        Ok(Level {
            width,
            height,
            block: BlockShape {
                width: block_width,
                height: block_height,
            },
        })
    };
    let mut levels = vec![level(1)?];
    for n in 1..=main.levels {
        let before = levels[levels.len() - 1];
        if before.width <= GDAL_OVERVIEW_THRESHOLD && before.height <= GDAL_OVERVIEW_THRESHOLD {
            break;
        }
        let d = 1_u64 << n;
        if tile_width % d != 0 || tile_height % d != 0 {
            if halving {
                break;
            }
            // a block is one tile only while the tiles halve evenly
            // TODO: GDAL reads these (image up to 1024 px, tiles under 32 px); to support them,
            // make the whole level one block and put each tile at ceil(k * tile / 2^n)
            if !one_tile {
                return unsupported(location, "small tiles that do not halve evenly");
            }
        }
        levels.push(level(d)?);
    }
    Ok(levels)
}

/// `ranges` of `file` with one read of the byte source within `budget`, adding its cost to
/// `stats`.
async fn read(
    source: &ByteSource,
    file: &OpenFile,
    ranges: &[Range<u64>],
    budget: &ReadBudget,
    stats: &mut ReadStats,
) -> Result<Vec<Bytes>> {
    let RangesRead { bytes, stats: cost } = source.read(file, ranges, budget).await?;
    *stats += cost;
    Ok(bytes)
}

/// The georeference in the boxes `head` before and `tail` after the codestream, of which more than
/// `MAX_TAIL_BYTES` were not read if `long_tail`; logs a georeference that is there but not read,
/// which the GDAL workers then give.
fn georeference(location: &str, head: &[u8], tail: &[u8], long_tail: bool) -> Option<Georeference> {
    let (georeference, unread) = match gml::georeference(location, head, tail) {
        Ok(None) if long_tail => (None, Some("more than 1 MiB of boxes after its codestream")),
        Ok(georeference) => (georeference, None),
        Err(unread) => (None, Some(unread)),
    };
    if let Some(unread) = unread {
        tracing::warn!(
            location,
            unread,
            "the native reader reads this JPEG 2000 file without a georeference"
        );
    }
    georeference
}

/// `range` of `file`, as [`read`].
async fn read_one(
    source: &ByteSource,
    file: &OpenFile,
    range: Range<u64>,
    budget: &ReadBudget,
    stats: &mut ReadStats,
) -> Result<Bytes> {
    let RangeRead { bytes, stats: cost } = source.read_one(file, range, budget).await?;
    *stats += cost;
    Ok(bytes)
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
