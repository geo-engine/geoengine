//! Where the bytes of a JPEG 2000 tile are, and the cut-out a decoder needs for it.
//!
//! Parses only the `jp2c` box and the codestream's markers, no wavelet or entropy data. The parser
//! does no I/O: each step takes the bytes read so far, starting at a known file offset, and either
//! returns its result or how many bytes it needs, so the reader fetches exactly those.
//!
//! Supported is the layout of Sentinel-2 and similar ones: progression LRCP with one quality
//! layer, RLCP or RPCL with any, PCRL and CPRL with one component and one precinct per resolution;
//! one component or several of the same precision without subsampling (the true colour image),
//! besides which one may be of 1 bit (an alpha band). A last tile-part may state no length.
//! Anything else is `Unsupported`, so the file is read with GDAL.
//!
//! These store a tile's packets by resolution, coarsest first, with the packets of all layers and
//! components of a resolution together. So a decode that drops resolutions needs only the first packets of the tile,
//! and the packet lengths in PLT markers say how many bytes those are. A tile may be stored in
//! several tile-parts, e.g. one per resolution: its packets are those of its parts, in the order
//! of the parts. Which parts a read needs is decided in the reader; [`cut_out`] joins them.

use crate::HeaderLimits;
use crate::error::{Error, Result};
use std::ops::Range;

const SOC: u16 = 0xFF4F;
const SIZ: u16 = 0xFF51;
const COD: u16 = 0xFF52;
const COC: u16 = 0xFF53;
const TLM: u16 = 0xFF55;
const PLT: u16 = 0xFF58;
const QCD: u16 = 0xFF5C;
const QCC: u16 = 0xFF5D;
const RGN: u16 = 0xFF5E;
const POC: u16 = 0xFF5F;
const PPM: u16 = 0xFF60;
const PPT: u16 = 0xFF61;
const SOT: u16 = 0xFF90;
const SOD: u16 = 0xFF93;

/// Progression orders: layer, resolution, position or component first.
const LRCP: u8 = 0;
const RPCL: u8 = 2;
const CPRL: u8 = 4;
const EOC: u16 = 0xFFD9;

/// The most bytes a main header or tile-part header may take.
const MAX_HEADER_BYTES: u64 = 1 << 20;
/// The most decomposition levels the standard allows.
const MAX_LEVELS: u8 = 32;

/// The result of a parse step: done, or the number of bytes from the start of the given bytes it
/// needs at least.
#[derive(Debug, PartialEq, Eq)]
pub enum Parse<T> {
    Done(T),
    Need(u64),
}

/// The main header of a codestream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MainHeader {
    /// width and height of the reference grid
    pub size: (u32, u32),
    /// offset of the image in the reference grid
    pub origin: (u32, u32),
    /// width and height of a tile
    pub tile: (u32, u32),
    /// offset of the tile grid
    pub tile_origin: (u32, u32),
    /// components, i.e. bands
    pub components: u16,
    /// of all components but `one_bit`
    pub precision: u8,
    pub signed: bool,
    /// a component of unsigned 1-bit samples, unlike the others
    pub one_bit: Option<u16>,
    /// quality layers, all of which a read decodes
    pub layers: u16,
    /// whether a read of a coarse level also needs all of a tile: its packets are not stored by
    /// resolution, the progression changes (POC), or packet headers end with EPH markers
    pub whole_tiles: bool,
    /// decomposition levels; a decode can drop up to this many resolutions
    pub levels: u8,
    /// how all components are coded (the main header has no COC, which is refused)
    pub coding: Coding,
    /// `(PPx, PPy)` per resolution, coarsest first
    pub precincts: Vec<(u8, u8)>,
    /// `(tile, length)` of every tile-part in file order, from TLM markers
    pub tile_parts: Option<Vec<(u16, u32)>>,
    /// file ranges of the marker segments a cut-out repeats: all but SOC and TLM
    pub segments: Vec<(u64, u64)>,
    /// file offset of the first tile-part
    pub first_tile_part: u64,
}

impl MainHeader {
    /// Tiles per row and per column.
    pub fn tiles(&self) -> (u32, u32) {
        (
            (self.size.0 - self.tile_origin.0).div_ceil(self.tile.0),
            (self.size.1 - self.tile_origin.1).div_ceil(self.tile.1),
        )
    }

    /// The area of `tile` in the reference grid: `(x0, y0, x1, y1)`, empty for a tile beyond
    /// the grid.
    pub(crate) fn tile_area(&self, tile: u32) -> (u64, u64, u64, u64) {
        let columns = self.tiles().0;
        let (tx, ty) = (u64::from(tile % columns), u64::from(tile / columns));
        let (xt, yt) = (u64::from(self.tile.0), u64::from(self.tile.1));
        let (xo, yo) = (u64::from(self.tile_origin.0), u64::from(self.tile_origin.1));
        let x0 = (xo + tx * xt).max(u64::from(self.origin.0));
        let y0 = (yo + ty * yt).max(u64::from(self.origin.1));
        (
            x0,
            y0,
            (xo + (tx + 1) * xt).min(u64::from(self.size.0)).max(x0),
            (yo + (ty + 1) * yt).min(u64::from(self.size.1)).max(y0),
        )
    }

    /// Packets of the resolutions `0..=resolution` of `tile`, of all components: with one layer,
    /// the progressions read here store them first.
    pub fn packets_up_to(&self, tile: u32, resolution: u8) -> u64 {
        let (x0, y0, x1, y1) = self.tile_area(tile);
        (0..=resolution.min(self.levels))
            .map(|r| {
                let d = 1_u64 << (self.levels - r);
                let (rx0, ry0) = (x0.div_ceil(d), y0.div_ceil(d));
                let (rx1, ry1) = (x1.div_ceil(d), y1.div_ceil(d));
                let (ppx, ppy) = self.precincts[usize::from(r)];
                let across = |from: u64, to: u64, pp: u8| {
                    if to <= from {
                        0
                    } else {
                        to.div_ceil(1 << pp) - (from >> pp)
                    }
                };
                across(rx0, rx1, ppx) * across(ry0, ry1, ppy)
            })
            .sum::<u64>()
            * u64::from(self.components)
            * u64::from(self.layers)
    }
}

/// The header of one tile-part.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TilePart {
    pub tile: u16,
    /// file offset of its SOT marker
    pub start: u64,
    /// its length from SOT to its end
    pub length: u32,
    pub index: u8,
    /// tile-parts of the tile; 0 if not given
    pub count: u8,
    /// lengths of its packets in order, from PLT markers; empty without them
    pub packets: Vec<u32>,
    /// file offset of its first packet, after SOD
    pub data: u64,
    /// whether it states a coding style or progression of the tile's own, so that a read needs
    /// all of the tile
    pub own_coding: bool,
    /// the wavelet of the tile's own coding style (COD), if it states one
    pub wavelet: Option<Wavelet>,
    /// whether it states quantization steps (QCD, QCC)
    pub quantized: bool,
    /// whether it states a region of interest (RGN)
    pub roi: bool,
}

/// What of a tile's coding decoders may decode differently.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Coding {
    pub wavelet: Wavelet,
    /// Whether a QCD or QCC states quantization steps. The 5/3 wavelet takes none: `OpenJPEG`
    /// ignores stated ones then, other decoders scale by them.
    pub quantized: bool,
    /// whether an RGN marker states a region of interest
    pub roi: bool,
}

/// The wavelet transform of a coding style (the transform byte of COD).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wavelet {
    /// the reversible 5/3 filter, of integers
    Reversible,
    /// the irreversible 9/7 filter, of floating point numbers, whose results decoders round
    /// differently
    Irreversible,
}

impl TilePart {
    /// The bytes of the tile-part, from its start, that hold its first `packets` packets; all of
    /// it without packet lengths.
    pub fn needed(&self, packets: u64) -> u64 {
        if self.packets.is_empty() {
            return u64::from(self.length);
        }
        let packets = usize::try_from(packets).unwrap_or(usize::MAX);
        let bytes: u64 = self
            .packets
            .iter()
            .take(packets)
            .map(|&n| u64::from(n))
            .sum();
        (self.data - self.start + bytes).min(u64::from(self.length))
    }
}

/// Bytes of a file from a known offset.
struct Window<'a> {
    bytes: &'a [u8],
    base: u64,
    location: &'a str,
}

/// A parse step that stopped: more bytes needed, or an error.
enum Stop {
    Need(u64),
    Error(Error),
}

impl From<Error> for Stop {
    fn from(error: Error) -> Self {
        Self::Error(error)
    }
}

fn finish<T>(result: Result<T, Stop>) -> Result<Parse<T>> {
    match result {
        Ok(value) => Ok(Parse::Done(value)),
        Err(Stop::Need(n)) => Ok(Parse::Need(n)),
        Err(Stop::Error(error)) => Err(error),
    }
}

impl<'a> Window<'a> {
    /// `len` bytes at file offset `at`.
    fn get(&self, at: u64, len: u64) -> Result<&'a [u8], Stop> {
        let from = at
            .checked_sub(self.base)
            .ok_or_else(|| self.invalid("an offset before the read bytes"))?;
        let to = from
            .checked_add(len)
            .ok_or_else(|| self.invalid("an offset beyond any file"))?;
        match (usize::try_from(from), usize::try_from(to)) {
            (Ok(from), Ok(to)) if to <= self.bytes.len() => Ok(&self.bytes[from..to]),
            // counted from the start of the given bytes, as `Parse::Need` says
            _ => Err(Stop::Need(to)),
        }
    }

    /// The `N` bytes at file offset `at`, of a big-endian number.
    fn be<const N: usize>(&self, at: u64) -> Result<[u8; N], Stop> {
        self.get(at, N as u64)?
            .try_into()
            .map_err(|_| self.invalid("a short read"))
    }

    fn invalid(&self, message: &str) -> Stop {
        Stop::Error(Error::Invalid {
            location: self.location.to_string(),
            message: format!("JPEG 2000: {message}"),
        })
    }
}

fn unsupported(location: &str, what: &str) -> Stop {
    Stop::Error(Error::Unsupported {
        what: format!("JPEG 2000 with {what} ({location})"),
    })
}

/// Where the codestream is in a file of `size` bytes, of which `bytes` are the start: from after the
/// header of the `jp2c` box to its end, or the whole file for a raw codestream.
pub fn codestream(location: &str, bytes: &[u8], size: u64) -> Result<Parse<Range<u64>>> {
    let b = Window {
        bytes,
        base: 0,
        location,
    };
    finish((|| {
        if u16::from_be_bytes(b.be(0)?) == SOC {
            return Ok(0..size);
        }
        let mut position = 0_u64;
        // boxes before the codestream are few; this bounds a file of empty boxes
        for _ in 0..1024 {
            let (length, kind) = (
                u64::from(u32::from_be_bytes(b.be(position)?)),
                b.get(position + 4, 4)?,
            );
            let (length, header) = if length == 1 {
                (u64::from_be_bytes(b.be(position + 8)?), 16)
            } else {
                (length, 8)
            };
            if length != 0 && length < header {
                return Err(b.invalid("a box shorter than its header"));
            }
            if kind == b"jp2c" {
                // a box of length 0 runs to the end of the file
                let end = if length == 0 {
                    size
                } else {
                    position.saturating_add(length).min(size)
                };
                return Ok(position + header..end);
            }
            if length < header {
                return Err(b.invalid("a box before the codestream reaches to the end of the file"));
            }
            position = position
                .checked_add(length)
                .ok_or_else(|| b.invalid("a box beyond any file"))?;
        }
        Err(b.invalid("no codestream box"))
    })())
}

/// The main header of the codestream at file offset `start`; `bytes` are the file from offset
/// `base`.
pub fn main_header(
    location: &str,
    bytes: &[u8],
    base: u64,
    start: u64,
    limits: HeaderLimits,
) -> Result<Parse<MainHeader>> {
    let b = Window {
        bytes,
        base,
        location,
    };
    finish((|| {
        if u16::from_be_bytes(b.be(start)?) != SOC {
            return Err(b.invalid("no start of codestream"));
        }
        let mut position = start + 2;
        let mut siz = None;
        let mut cod = None;
        let mut tlm = Vec::new();
        let mut changes_progression = false;
        let (mut quantized, mut roi) = (false, false);
        let mut segments = Vec::new();
        loop {
            if position - start > MAX_HEADER_BYTES {
                return Err(Stop::Error(Error::Unsupported {
                    what: format!(
                        "a JPEG 2000 main header of more than {MAX_HEADER_BYTES} bytes ({location})"
                    ),
                }));
            }
            let marker = u16::from_be_bytes(b.be(position)?);
            if marker == SOT {
                break;
            }
            let length = u64::from(u16::from_be_bytes(b.be(position + 2)?));
            if length < 2 {
                return Err(b.invalid("a marker segment shorter than its length field"));
            }
            let body = b.get(position + 4, length - 2)?;
            match marker {
                SIZ => siz = Some(parse_siz(&b, body)?),
                COD => cod = Some(parse_cod(&b, body)?),
                TLM => tlm.push(body),
                COC => {
                    return Err(unsupported(
                        location,
                        "a component's own coding style (COC)",
                    ));
                }
                QCD | QCC => quantized |= quantization_style(&b, marker, body)? != 0,
                RGN => roi = true,
                POC => changes_progression = true,
                PPM => return Err(unsupported(location, "packed packet headers (PPM)")),
                _ => {}
            }
            if marker != TLM {
                segments.push((position, 2 + length));
            }
            position += 2 + length;
        }
        let Some(siz) = siz else {
            return Err(b.invalid("no SIZ marker"));
        };
        let Some(cod) = cod else {
            return Err(b.invalid("no COD marker"));
        };
        let whole_tiles = changes_progression || cod.eph || !cod.by_resolution(&siz);
        // a decode holds the samples of all components
        let tile_samples = (u64::from(siz.tile.0) * u64::from(siz.tile.1))
            .saturating_mul(u64::from(siz.components));
        if tile_samples > limits.max_block_pixels {
            // a property of the file, which GDAL reads: not a limit of one read
            return Err(Stop::Error(Error::Unsupported {
                what: format!(
                    "JPEG 2000 tiles of {} by {} pixels ({location})",
                    siz.tile.0, siz.tile.1
                ),
            }));
        }
        let tile_parts = if tlm.is_empty() {
            None
        } else {
            Some(parse_tlm(&b, &mut tlm)?)
        };
        Ok(MainHeader {
            size: siz.size,
            origin: siz.origin,
            tile: siz.tile,
            tile_origin: siz.tile_origin,
            components: siz.components,
            precision: siz.precision,
            one_bit: siz.one_bit,
            signed: siz.signed,
            layers: cod.layers,
            whole_tiles,
            levels: cod.levels,
            coding: Coding {
                wavelet: cod.wavelet,
                quantized,
                roi,
            },
            precincts: cod.precincts,
            tile_parts,
            segments,
            first_tile_part: position,
        })
    })())
}

struct Siz {
    size: (u32, u32),
    origin: (u32, u32),
    tile: (u32, u32),
    tile_origin: (u32, u32),
    components: u16,
    precision: u8,
    signed: bool,
    one_bit: Option<u16>,
}

fn parse_siz(b: &Window, body: &[u8]) -> Result<Siz, Stop> {
    if body.len() < 37 {
        return Err(b.invalid("a short SIZ marker"));
    }
    let n = |i: usize| u32::from_be_bytes([body[i], body[i + 1], body[i + 2], body[i + 3]]);
    let components = u16::from_be_bytes([body[34], body[35]]);
    // Ssiz, XRsiz and YRsiz of each component
    let Some(sampling) = body.get(36..36 + 3 * usize::from(components)) else {
        return Err(b.invalid("a SIZ marker without all its components"));
    };
    if components == 0 {
        return Err(b.invalid("no components"));
    }
    // so that the component index of COC, QCC and RGN markers is one byte
    if components > 256 {
        return Err(unsupported(b.location, "more than 256 components"));
    }
    let first = sampling[0];
    // besides the others, one unsigned 1-bit component, as a mask of RGB images often is
    let other: Vec<u16> = (0..components)
        .filter(|&c| sampling[3 * usize::from(c)] != first)
        .collect();
    let one_bit = match other[..] {
        [] => None,
        [c] if sampling[3 * usize::from(c)] == 0 => Some(c),
        _ => {
            return Err(unsupported(
                b.location,
                "components of different precisions",
            ));
        }
    };
    if sampling.chunks(3).any(|c| c[1..] != [1, 1]) {
        return Err(unsupported(b.location, "subsampled components"));
    }
    let siz = Siz {
        size: (n(2), n(6)),
        origin: (n(10), n(14)),
        tile: (n(18), n(22)),
        tile_origin: (n(26), n(30)),
        components,
        precision: (first & 0x7F) + 1,
        signed: first & 0x80 != 0,
        one_bit,
    };
    let valid = siz.tile.0 > 0
        && siz.tile.1 > 0
        && siz.origin.0 < siz.size.0
        && siz.origin.1 < siz.size.1
        && siz.tile_origin.0 <= siz.origin.0
        && siz.tile_origin.1 <= siz.origin.1
        && siz
            .tile_origin
            .0
            .checked_add(siz.tile.0)
            .is_some_and(|end| end > siz.origin.0)
        && siz
            .tile_origin
            .1
            .checked_add(siz.tile.1)
            .is_some_and(|end| end > siz.origin.1);
    if !valid {
        return Err(b.invalid("an image or tile grid that SIZ does not allow"));
    }
    // the tile grid's far edges must fit into u32 arithmetic
    let (columns, rows) = (
        (siz.size.0 - siz.tile_origin.0).div_ceil(siz.tile.0),
        (siz.size.1 - siz.tile_origin.1).div_ceil(siz.tile.1),
    );
    let fits = |origin: u32, count: u32, tile: u32| {
        u32::try_from(u64::from(origin) + u64::from(count) * u64::from(tile)).is_ok()
    };
    if !fits(siz.tile_origin.0, columns, siz.tile.0)
        || !fits(siz.tile_origin.1, rows, siz.tile.1)
        || u64::from(columns) * u64::from(rows) > u64::from(u16::MAX) + 1
    {
        return Err(b.invalid("a tile grid larger than the standard allows"));
    }
    Ok(siz)
}

/// What the reader needs of the COD marker.
struct Cod {
    order: u8,
    /// whether packet headers end with EPH markers
    eph: bool,
    layers: u16,
    levels: u8,
    wavelet: Wavelet,
    /// `(PPx, PPy)` per resolution, coarsest first
    precincts: Vec<(u8, u8)>,
}

impl Cod {
    /// Whether the tiles store their packets by resolution, so that a level needs only the first
    /// ones: LRCP goes by layer first, PCRL and CPRL by position or component, so these only with
    /// one of each.
    fn by_resolution(&self, siz: &Siz) -> bool {
        let one_precinct = |(r, &(ppx, ppy)): (usize, &(u8, u8))| {
            let d = 1_u64 << (usize::from(self.levels) - r);
            u64::from(siz.size.0).div_ceil(d) <= 1 << ppx
                && u64::from(siz.size.1).div_ceil(d) <= 1 << ppy
        };
        match self.order {
            LRCP => self.layers == 1,
            order if order <= RPCL => true,
            _ => siz.components == 1 && self.precincts.iter().enumerate().all(one_precinct),
        }
    }
}

fn parse_cod(b: &Window, body: &[u8]) -> Result<Cod, Stop> {
    if body.len() < 10 {
        return Err(b.invalid("a short COD marker"));
    }
    let (scod, order, layers, mct, levels, style, transform) = (
        body[0],
        body[1],
        u16::from_be_bytes([body[2], body[3]]),
        body[4],
        body[5],
        body[8],
        body[9],
    );
    // Values that decoders do not all check: one read other pixels from such a header without
    // an error. Bit 6 of the code-block style is HT (Part 15), bit 7 only valid with it.
    if mct > 1 {
        return Err(b.invalid(&format!("a multiple component transform {mct}")));
    }
    if style & 0x40 != 0 {
        return Err(unsupported(b.location, "HT code-blocks (HTJ2K)"));
    }
    if style & 0x80 != 0 {
        return Err(b.invalid("a reserved code-block style bit"));
    }
    let wavelet = match transform {
        0 => Wavelet::Irreversible,
        1 => Wavelet::Reversible,
        other => {
            return Err(unsupported(
                b.location,
                &format!("wavelet transform {other}"),
            ));
        }
    };
    if order > CPRL {
        return Err(unsupported(
            b.location,
            &format!("progression order {order}"),
        ));
    }
    if layers == 0 {
        return Err(b.invalid("no quality layers"));
    }
    if levels > MAX_LEVELS {
        return Err(b.invalid("more decomposition levels than the standard allows"));
    }
    let resolutions = usize::from(levels) + 1;
    let precincts = if scod & 1 == 0 {
        vec![(15, 15); resolutions]
    } else {
        let sizes = body
            .get(10..10 + resolutions)
            .ok_or_else(|| b.invalid("a COD marker without its precinct sizes"))?;
        sizes.iter().map(|p| (p & 0x0F, p >> 4)).collect()
    };
    Ok(Cod {
        order,
        eph: scod & 4 != 0,
        layers,
        levels,
        wavelet,
        precincts,
    })
}

/// The quantization style of a QCD or QCC body (`Sqcd`, `Sqcc`): 0 none, else steps are
/// stated. A QCC starts with a component index of one byte, as SIZ allows at most 256
/// components here.
fn quantization_style(b: &Window, marker: u16, body: &[u8]) -> Result<u8, Stop> {
    let at = usize::from(marker == QCC);
    body.get(at)
        .map(|style| style & 0x1F)
        .ok_or_else(|| b.invalid("a short quantization marker"))
}

/// `(tile, length)` of every tile-part, from the TLM marker bodies in index order.
fn parse_tlm(b: &Window, bodies: &mut [&[u8]]) -> Result<Vec<(u16, u32)>, Stop> {
    bodies.sort_by_key(|body| body.first().copied());
    let mut parts = Vec::new();
    let mut tile = 0_u16;
    for body in bodies.iter() {
        let [_, stlm, entries @ ..] = body else {
            return Err(b.invalid("a short TLM marker"));
        };
        let tile_bytes = usize::from((stlm >> 4) & 3);
        let length_bytes = if (stlm >> 6) & 1 == 1 { 4 } else { 2 };
        if tile_bytes == 3 {
            return Err(b.invalid("a TLM marker with a reserved tile field size"));
        }
        let entry = tile_bytes + length_bytes;
        if entries.len() % entry != 0 {
            return Err(b.invalid("a TLM marker with a partial entry"));
        }
        for e in entries.chunks(entry) {
            let number = |bytes: &[u8]| bytes.iter().fold(0_u32, |n, &x| (n << 8) | u32::from(x));
            if tile_bytes > 0 {
                tile = u16::try_from(number(&e[..tile_bytes]))
                    .map_err(|_| b.invalid("a tile index beyond 65535"))?;
            }
            parts.push((tile, number(&e[tile_bytes..])));
            if tile_bytes == 0 {
                tile = tile.wrapping_add(1);
            }
        }
    }
    Ok(parts)
}

/// Tile, length, index and number of parts of the tile-part at `start`. A last tile-part may state
/// no length: it runs to the end marker of the codestream at `eoc`.
fn sot(b: &Window, start: u64, eoc: u64) -> Result<(u16, u32, u8, u8), Stop> {
    let marker = b.get(start, 12)?;
    if u16::from_be_bytes([marker[0], marker[1]]) != SOT
        || u16::from_be_bytes([marker[2], marker[3]]) != 10
    {
        return Err(b.invalid("no tile-part where one should start"));
    }
    let length = match u32::from_be_bytes([marker[6], marker[7], marker[8], marker[9]]) {
        0 => eoc
            .checked_sub(start)
            .and_then(|length| u32::try_from(length).ok())
            .ok_or_else(|| b.invalid("a last tile-part beyond the end of the codestream"))?,
        length => length,
    };
    if length < 14 {
        return Err(b.invalid("a tile-part shorter than its header"));
    }
    Ok((
        u16::from_be_bytes([marker[4], marker[5]]),
        length,
        marker[10],
        marker[11],
    ))
}

/// The header of the tile-part at file offset `start`; `bytes` are the file from offset `base`, and
/// `eoc` is the offset of the codestream's end marker.
pub fn tile_part(
    location: &str,
    bytes: &[u8],
    base: u64,
    start: u64,
    eoc: u64,
) -> Result<Parse<TilePart>> {
    let b = Window {
        bytes,
        base,
        location,
    };
    finish((|| {
        let (tile, length, index, count) = sot(&b, start, eoc)?;
        let mut packets = Vec::new();
        let mut own_coding = false;
        let mut wavelet = None;
        let (mut quantized, mut roi) = (false, false);
        let mut position = start + 12;
        loop {
            if position - start > MAX_HEADER_BYTES || position - start >= u64::from(length) {
                return Err(b.invalid("a tile-part header without its end (SOD)"));
            }
            let marker = u16::from_be_bytes(b.be(position)?);
            if marker == SOD {
                return Ok(TilePart {
                    tile,
                    start,
                    length,
                    index,
                    count,
                    packets,
                    data: position + 2,
                    own_coding,
                    wavelet,
                    quantized,
                    roi,
                });
            }
            let segment = u64::from(u16::from_be_bytes(b.be(position + 2)?));
            if segment < 2 {
                return Err(b.invalid("a marker segment shorter than its length field"));
            }
            match marker {
                PLT => {
                    let body = b.get(position + 4, segment - 2)?;
                    let mut value = 0_u32;
                    for &byte in body.get(1..).unwrap_or_default() {
                        value = value
                            .checked_mul(128)
                            .ok_or_else(|| b.invalid("a packet length beyond 4 GB"))?
                            | u32::from(byte & 0x7F);
                        if byte & 0x80 == 0 {
                            packets.push(value);
                            value = 0;
                        }
                    }
                }
                COD => {
                    own_coding = true;
                    wavelet = Some(parse_cod(&b, b.get(position + 4, segment - 2)?)?.wavelet);
                }
                QCD | QCC => {
                    let body = b.get(position + 4, segment - 2)?;
                    quantized |= quantization_style(&b, marker, body)? != 0;
                }
                RGN => roi = true,
                POC => own_coding = true,
                COC => {
                    return Err(unsupported(
                        location,
                        "a component's own coding style in a tile (COC)",
                    ));
                }
                PPT => return Err(unsupported(location, "packed packet headers (PPT)")),
                _ => {}
            }
            position += 2 + segment;
        }
    })())
}

/// Checks a cut-out as a decoder gets it: its headers are those the reader reads, and it holds a
/// tile-part of `tile`, without which a decoder may give a tile of one value and no error. Returns
/// its main header and how the tile is coded: the 9/7 wavelet if a coding style of it uses that.
pub fn check_cut_out(location: &str, codestream: &[u8], tile: u32) -> Result<(MainHeader, Coding)> {
    let invalid = |message: String| Error::Invalid {
        location: location.to_string(),
        message: format!("JPEG 2000: {message}"),
    };
    let short = || invalid("a cut-out that ends inside a header".to_string());
    // the reader checked the tile size against its limits; the main header uses no other
    let limits = HeaderLimits {
        max_block_pixels: u64::MAX,
        max_decoded_bytes_per_read: u64::MAX,
        max_tiles_per_read: u64::MAX,
        max_header_values: u64::MAX,
    };
    let Parse::Done(header) = main_header(location, codestream, 0, 0, limits)? else {
        return Err(short());
    };
    let (columns, rows) = header.tiles();
    if u64::from(tile) >= u64::from(columns) * u64::from(rows) {
        return Err(invalid(format!("no tile {tile}")));
    }
    let eoc = (codestream.len() as u64).saturating_sub(2);
    let (mut coding, mut found) = (header.coding, false);
    let mut at = header.first_tile_part;
    while at < eoc {
        let Parse::Done(part) = tile_part(location, codestream, 0, at, eoc)? else {
            return Err(short());
        };
        found |= u32::from(part.tile) == tile;
        if part.wavelet == Some(Wavelet::Irreversible) {
            coding.wavelet = Wavelet::Irreversible;
        }
        coding.quantized |= part.quantized;
        coding.roi |= part.roi;
        at += u64::from(part.length);
    }
    if !found {
        return Err(invalid(format!(
            "a cut-out without a tile-part of tile {tile}"
        )));
    }
    Ok((header, coding))
}

/// A tile-part for a cut-out: its header, how many of its bytes the cut-out takes, and its bytes
/// from its start.
#[derive(Clone, Debug)]
pub struct CutPart<B> {
    pub part: TilePart,
    pub needed: u64,
    pub bytes: B,
}

/// A codestream of the main header (without TLM) and the tile-parts `parts` of one tile, which a
/// decoder decodes as the tile. `header_bytes` are the file from offset `header_base`.
///
/// `parts` are the tile's first parts in order; the last may be cut short, the others are whole.
/// In the cut-out each part states its cut length and that the tile has as many parts as were
/// given, so that the decoder waits for no further one.
pub fn cut_out<B: AsRef<[u8]>>(
    location: &str,
    header: &MainHeader,
    header_bytes: &[u8],
    header_base: u64,
    parts: &[CutPart<B>],
) -> Result<Vec<u8>> {
    let h = Window {
        bytes: header_bytes,
        base: header_base,
        location,
    };
    let stopped = |stop: Stop| match stop {
        Stop::Error(error) => error,
        Stop::Need(_) => Error::Invalid {
            location: location.to_string(),
            message: "JPEG 2000: a cut-out from bytes that were not read".to_string(),
        },
    };
    let count = u8::try_from(parts.len())
        .map_err(|_| stopped(h.invalid("a tile of more than 255 tile-parts")))?;
    let bytes: u64 = parts.iter().map(|cut| cut.needed).sum();
    let mut out = Vec::with_capacity(usize::try_from(bytes).unwrap_or(0) + 4096);
    out.extend_from_slice(&SOC.to_be_bytes());
    for &(start, length) in &header.segments {
        out.extend_from_slice(h.get(start, length).map_err(stopped)?);
    }
    for CutPart {
        part,
        needed,
        bytes,
    } in parts
    {
        let p = Window {
            bytes: bytes.as_ref(),
            base: part.start,
            location,
        };
        let needed32 =
            u32::try_from(*needed).map_err(|_| stopped(p.invalid("a tile-part beyond 4 GB")))?;
        let tile_part_start = out.len();
        out.extend_from_slice(p.get(part.start, *needed).map_err(stopped)?);
        // Psot: the cut tile-part's length
        out[tile_part_start + 6..tile_part_start + 10].copy_from_slice(&needed32.to_be_bytes());
        // TNsot: the parts of the tile in this cut-out
        out[tile_part_start + 11] = count;
    }
    out.extend_from_slice(&EOC.to_be_bytes());
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A file read to its end, as parsed by the steps above; panics where a step needs more bytes.
    fn done<T>(parsed: Result<Parse<T>>) -> T {
        match parsed.unwrap() {
            Parse::Done(value) => value,
            Parse::Need(n) => panic!("the whole file should be enough, but {n} bytes are needed"),
        }
    }

    /// A file with packet lengths, and with a tile index if `tlm`, written by GDAL: 3 by 3
    /// tiles of 128 pixels, 3 resolutions.
    fn written(tlm: bool) -> Vec<u8> {
        let dir = tempfile::tempdir().unwrap();
        let mut options = vec![
            "BLOCKXSIZE=128",
            "BLOCKYSIZE=128",
            "RESOLUTIONS=3",
            "PLT=YES",
        ];
        if tlm {
            options.push("TLM=YES");
        }
        let value = |x: usize, y: usize| ((y * 300 + x) * 997 % 4096) as u16;
        let path =
            crate::test_data::write_jpeg2000(dir.path(), "t.jp2", (300, 260), 1, value, &options);
        std::fs::read(path).unwrap()
    }

    #[test]
    fn it_indexes_a_written_file() {
        for tlm in [true, false] {
            let file = written(tlm);
            let start = done(codestream("t.jp2", &file, file.len() as u64)).start;
            assert!(start > 0, "a JP2 box holds the codestream");
            let header = done(main_header(
                "t.jp2",
                &file,
                0,
                start,
                HeaderLimits::default(),
            ));
            assert_eq!(
                (header.size, header.tile, header.levels),
                ((300, 260), (128, 128), 2)
            );
            assert_eq!(header.tiles(), (3, 3));
            assert_eq!(header.tile_parts.as_ref().map(Vec::len), tlm.then_some(9));

            let part = done(tile_part(
                "t.jp2",
                &file,
                0,
                header.first_tile_part,
                file.len() as u64 - 2,
            ));
            assert_eq!((part.tile, part.index), (0, 0));
            // one packet per resolution with the default precincts
            assert_eq!(part.packets.len(), 3);
            assert_eq!(header.packets_up_to(0, 0), 1);
            assert!(part.needed(1) < part.needed(2));
            assert_eq!(part.needed(3), u64::from(part.length));
            assert_eq!(header.packets_up_to(0, header.levels), 3, "all of the tile");
        }
    }

    #[test]
    fn it_asks_for_the_bytes_it_needs() {
        let file = written(true);
        let start = done(codestream("t.jp2", &file, file.len() as u64)).start;
        let mut have = 16;
        let header = loop {
            match main_header("t.jp2", &file[..have], 0, start, HeaderLimits::default()).unwrap() {
                Parse::Done(header) => break header,
                Parse::Need(n) => {
                    assert!(n as usize > have, "a step asks for more than it has");
                    have = n as usize;
                }
            }
        };
        assert_eq!(
            header,
            done(main_header(
                "t.jp2",
                &file,
                0,
                start,
                HeaderLimits::default()
            ))
        );
    }

    /// Header values that decoders do not all check: refused for every decoder, HT code-blocks
    /// left to GDAL. The wavelet is the file's.
    #[test]
    fn it_refuses_coding_styles_it_does_not_read() {
        let file = written(false);
        let start = done(codestream("t.jp2", &file, file.len() as u64)).start;
        let header = |file: &[u8]| main_header("t.jp2", file, 0, start, HeaderLimits::default());
        assert_eq!(done(header(&file)).coding.wavelet, Wavelet::Reversible);
        let cod = header_segment(&file, start, COD);
        let changed = |at: usize, value: u8| {
            let mut file = file.clone();
            file[cod + at] = value;
            header(&file)
        };
        // SPcod: the code-block style, 4 + 8, and the transform, 4 + 9; SGcod's MCT, 4 + 4
        assert!(matches!(
            changed(4 + 8, 0x40),
            Err(Error::Unsupported { .. })
        ));
        assert!(matches!(changed(4 + 8, 0x80), Err(Error::Invalid { .. })));
        assert!(matches!(changed(4 + 4, 2), Err(Error::Invalid { .. })));
        assert!(matches!(changed(4 + 9, 2), Err(Error::Unsupported { .. })));
        assert_eq!(
            done(changed(4 + 9, 0)).coding.wavelet,
            Wavelet::Irreversible
        );
    }

    /// The offset of the first marker segment `marker` of the main header at `start`.
    fn header_segment(file: &[u8], start: u64, marker: u16) -> usize {
        let mut at = usize::try_from(start).unwrap() + 2;
        while u16::from_be_bytes([file[at], file[at + 1]]) != marker {
            at += 2 + usize::from(u16::from_be_bytes([file[at + 2], file[at + 3]]));
        }
        at
    }

    #[test]
    fn it_refuses_a_codestream_box_shorter_than_its_header() {
        let mut file = b"\x00\x00\x00\x04jp2c".to_vec();
        file.resize(64, 0);
        let result = codestream("t.jp2", &file, 64);
        assert!(matches!(result, Err(Error::Invalid { .. })), "{result:?}");
    }

    /// Every prefix and some corruptions of a file give a result, a request for more bytes or an
    /// error, never a panic.
    #[test]
    fn it_survives_truncated_and_corrupt_input() {
        let file = written(true);
        let start = done(codestream("t.jp2", &file, file.len() as u64)).start;
        let header = done(main_header(
            "t.jp2",
            &file,
            0,
            start,
            HeaderLimits::default(),
        ));
        let header_end = usize::try_from(header.first_tile_part).unwrap() + 600;
        for n in 0..header_end.min(file.len()) {
            let _ = codestream("t.jp2", &file[..n], file.len() as u64);
            let _ = main_header("t.jp2", &file[..n], 0, start, HeaderLimits::default());
            let _ = tile_part(
                "t.jp2",
                &file[..n],
                0,
                header.first_tile_part,
                file.len() as u64 - 2,
            );
        }
        let mut corrupt = file.clone();
        for i in 0..header_end.min(file.len()) {
            for value in [0x00, 0xFF, 0x7F] {
                corrupt[i] = value;
                let _ = codestream("t.jp2", &corrupt, corrupt.len() as u64);
                let _ = main_header("t.jp2", &corrupt, 0, start, HeaderLimits::default());
                if let Ok(Parse::Done(part)) = tile_part(
                    "t.jp2",
                    &corrupt,
                    0,
                    header.first_tile_part,
                    corrupt.len() as u64 - 2,
                ) {
                    let _ = part.needed(header.packets_up_to(0, 1));
                }
                corrupt[i] = file[i];
            }
        }
    }
}
