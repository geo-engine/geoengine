//! A [`TileDecoder`] on the system's `OpenJPEG` (`libopenjp2`), the library GDAL decodes JPEG 2000
//! with, so both read paths decode the same way and the process holds one copy of it.
//!
//! The functions are bound here and not through a `-sys` crate, unlike GDAL and PROJ:
//! `openjpeg-sys` compiles its own copy of the library into the binary, and the process would
//! then decode JPEG 2000 with two versions of it. Only the few functions a decode needs are bound.
//! The decoder parameters are set through functions, so their large struct is passed as an opaque
//! buffer and never mirrored. The two structs that are mirrored, `opj_image_t` and
//! `opj_image_comp_t`, were checked against `openjpeg.h` of 2.5.4.

use crate::Pixels;
use crate::error::{InvalidSnafu, Result, UnsupportedSnafu};
use crate::jpeg2000::{DecodedTile, TileDecoder};
use std::ffi::{CStr, c_char, c_int, c_void};
use std::num::NonZeroU16;
use std::ptr::NonNull;

/// Decodes tiles with the system's `OpenJPEG`. Each call has its own codec and stream, so calls
/// share no state and may run on any number of threads at once.
#[derive(Clone, Copy, Debug)]
pub struct OpenJpeg {
    threads: u16,
}

impl Default for OpenJpeg {
    fn default() -> Self {
        Self { threads: 1 }
    }
}

impl OpenJpeg {
    /// A decoder that decodes each tile with `threads` threads of its own; a full Sentinel-2
    /// tile takes about 100 ms with one and 30 ms with four.
    pub fn with_threads(threads: NonZeroU16) -> Self {
        Self {
            threads: threads.get(),
        }
    }
}

impl TileDecoder for OpenJpeg {
    fn decode(
        &self,
        location: &str,
        codestream: &[u8],
        tile: u32,
        reduce: u32,
    ) -> Result<DecodedTile> {
        let mut errors = String::new();
        let decoded = decode(codestream, tile, reduce, self.threads, &mut errors);
        let invalid = |what: &str| {
            InvalidSnafu {
                location: location.to_string(),
                message: format!("OpenJPEG could not {what} tile {tile}: {}", errors.trim()),
            }
            .build()
        };
        match decoded {
            Ok(tile) => Ok(tile),
            Err(Failure::Setup) => Err(invalid("set up a decoder for")),
            Err(Failure::Header) => Err(invalid("read the header of")),
            Err(Failure::Decode) => Err(invalid("decode")),
            Err(Failure::Components(n)) => UnsupportedSnafu {
                what: format!("a JPEG 2000 codestream with {n} components ({location})"),
            }
            .fail(),
            Err(Failure::Precision(bits)) => UnsupportedSnafu {
                what: format!("JPEG 2000 samples of {bits} bits ({location})"),
            }
            .fail(),
        }
    }

    fn threads(&self) -> u32 {
        u32::from(self.threads)
    }
}

enum Failure {
    Setup,
    Header,
    Decode,
    Components(u32),
    Precision(u32),
}

fn decode(
    codestream: &[u8],
    tile: u32,
    reduce: u32,
    threads: u16,
    errors: &mut String,
) -> Result<DecodedTile, Failure> {
    // SAFETY: every pointer handed to OpenJPEG lives until the guards below destroy the codec,
    // stream and image, which happens before `codestream` and `errors` go out of scope.
    unsafe {
        let codec = Codec(
            NonNull::new(ffi::opj_create_decompress(ffi::OPJ_CODEC_J2K)).ok_or(Failure::Setup)?,
        );
        ffi::opj_set_error_handler(
            codec.0.as_ptr(),
            Some(collect_error),
            std::ptr::from_mut(errors).cast(),
        );

        let mut parameters = ffi::DecoderParameters::zeroed();
        ffi::opj_set_default_decoder_parameters(parameters.as_mut_ptr());
        if ffi::opj_setup_decoder(codec.0.as_ptr(), parameters.as_mut_ptr()) == 0 {
            return Err(Failure::Setup);
        }
        // before the header; a library built without threads decodes with one
        if threads > 1 {
            ffi::opj_codec_set_threads(codec.0.as_ptr(), c_int::from(threads));
        }

        let stream = Stream::new(codestream).ok_or(Failure::Setup)?;
        let mut image_ptr = std::ptr::null_mut();
        if ffi::opj_read_header(stream.0.as_ptr(), codec.0.as_ptr(), &raw mut image_ptr) == 0 {
            return Err(Failure::Header);
        }
        let image = Image(NonNull::new(image_ptr).ok_or(Failure::Header)?);
        let components = image.0.as_ref().numcomps;
        if components != 1 {
            return Err(Failure::Components(components));
        }
        // after the header, as the factor is checked against the tiles' resolutions
        if ffi::opj_set_decoded_resolution_factor(codec.0.as_ptr(), reduce) == 0
            || ffi::opj_get_decoded_tile(
                codec.0.as_ptr(),
                stream.0.as_ptr(),
                image.0.as_ptr(),
                tile,
            ) == 0
        {
            return Err(Failure::Decode);
        }

        let component = &*image.0.as_ref().comps;
        let (width, height) = (component.w as usize, component.h as usize);
        if component.data.is_null() {
            return Err(Failure::Decode);
        }
        let samples = std::slice::from_raw_parts(component.data, width * height);
        let pixels = match (component.prec, component.sgnd != 0) {
            (1..=8, false) => Pixels::U8(samples.iter().map(|&s| s as u8).collect()),
            (1..=8, true) => Pixels::I8(samples.iter().map(|&s| s as i8).collect()),
            (9..=16, false) => Pixels::U16(samples.iter().map(|&s| s as u16).collect()),
            (9..=16, true) => Pixels::I16(samples.iter().map(|&s| s as i16).collect()),
            (17..=31, false) => Pixels::U32(samples.iter().map(|&s| s as u32).collect()),
            (17..=32, true) => Pixels::I32(samples.to_vec()),
            (bits, _) => return Err(Failure::Precision(bits)),
        };
        Ok(DecodedTile {
            width,
            height,
            pixels,
        })
    }
}

/// Appends `OpenJPEG`'s error messages to the `String` behind `errors`.
unsafe extern "C" fn collect_error(message: *const c_char, errors: *mut c_void) {
    if message.is_null() || errors.is_null() {
        return;
    }
    // SAFETY: `errors` is the `&mut String` registered in `decode`, alive for the codec's lifetime;
    // OpenJPEG passes a NUL-terminated message.
    unsafe {
        (*errors.cast::<String>()).push_str(&CStr::from_ptr(message).to_string_lossy());
    }
}

struct Codec(NonNull<c_void>);

impl Drop for Codec {
    fn drop(&mut self) {
        // SAFETY: created by `opj_create_decompress`, destroyed once
        unsafe { ffi::opj_destroy_codec(self.0.as_ptr()) }
    }
}

struct Image(NonNull<ffi::Image>);

impl Drop for Image {
    fn drop(&mut self) {
        // SAFETY: created by `opj_read_header`, destroyed once
        unsafe { ffi::opj_image_destroy(self.0.as_ptr()) }
    }
}

/// An input stream over a byte slice. `OpenJPEG` owns the cursor and frees it with the stream.
struct Stream(NonNull<c_void>);

struct Cursor {
    data: *const u8,
    len: usize,
    position: usize,
}

impl Stream {
    /// SAFETY: `bytes` must outlive the stream.
    unsafe fn new(bytes: &[u8]) -> Option<Self> {
        // SAFETY: the callbacks only touch the cursor, which the stream frees with `free_cursor`
        unsafe {
            let stream = NonNull::new(ffi::opj_stream_create(bytes.len().clamp(1, 1 << 20), 1))?;
            let cursor = Box::into_raw(Box::new(Cursor {
                data: bytes.as_ptr(),
                len: bytes.len(),
                position: 0,
            }));
            ffi::opj_stream_set_user_data(stream.as_ptr(), cursor.cast(), Some(free_cursor));
            ffi::opj_stream_set_user_data_length(stream.as_ptr(), bytes.len() as u64);
            ffi::opj_stream_set_read_function(stream.as_ptr(), Some(read));
            ffi::opj_stream_set_skip_function(stream.as_ptr(), Some(skip));
            ffi::opj_stream_set_seek_function(stream.as_ptr(), Some(seek));
            Some(Self(stream))
        }
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        // SAFETY: created by `opj_stream_create`, destroyed once; frees the cursor
        unsafe { ffi::opj_stream_destroy(self.0.as_ptr()) }
    }
}

unsafe extern "C" fn read(buffer: *mut c_void, wanted: usize, cursor: *mut c_void) -> usize {
    // SAFETY: `cursor` is the stream's `Cursor`; `buffer` holds `wanted` bytes
    unsafe {
        let cursor = &mut *cursor.cast::<Cursor>();
        let n = wanted.min(cursor.len - cursor.position);
        if n == 0 {
            return usize::MAX; // OpenJPEG's end of stream
        }
        std::ptr::copy_nonoverlapping(cursor.data.add(cursor.position), buffer.cast::<u8>(), n);
        cursor.position += n;
        n
    }
}

unsafe extern "C" fn skip(n: i64, cursor: *mut c_void) -> i64 {
    // SAFETY: `cursor` is the stream's `Cursor`
    let cursor = unsafe { &mut *cursor.cast::<Cursor>() };
    let target = (cursor.position as i64)
        .saturating_add(n)
        .clamp(0, cursor.len as i64);
    let moved = target - cursor.position as i64;
    cursor.position = target as usize;
    moved
}

unsafe extern "C" fn seek(position: i64, cursor: *mut c_void) -> c_int {
    // SAFETY: `cursor` is the stream's `Cursor`
    let cursor = unsafe { &mut *cursor.cast::<Cursor>() };
    match usize::try_from(position) {
        Ok(position) if position <= cursor.len => {
            cursor.position = position;
            1
        }
        _ => 0,
    }
}

unsafe extern "C" fn free_cursor(cursor: *mut c_void) {
    if !cursor.is_null() {
        // SAFETY: created by `Box::into_raw` in `Stream::new`, freed once by OpenJPEG
        drop(unsafe { Box::from_raw(cursor.cast::<Cursor>()) });
    }
}

/// The bound part of `openjpeg.h` (`OpenJPEG` 2.x, ABI `libopenjp2.so.7`).
#[allow(non_camel_case_types, reason = "names of the C API")]
mod ffi {
    use std::ffi::{c_char, c_int, c_void};

    pub const OPJ_CODEC_J2K: c_int = 0;

    /// `opj_image_comp_t`
    #[repr(C)]
    pub struct Component {
        pub dx: u32,
        pub dy: u32,
        pub w: u32,
        pub h: u32,
        pub x0: u32,
        pub y0: u32,
        pub prec: u32,
        pub bpp: u32,
        pub sgnd: u32,
        pub resno_decoded: u32,
        pub factor: u32,
        pub data: *mut i32,
        pub alpha: u16,
    }

    /// `opj_image_t`
    #[repr(C)]
    pub struct Image {
        pub x0: u32,
        pub y0: u32,
        pub x1: u32,
        pub y1: u32,
        pub numcomps: u32,
        pub color_space: c_int,
        pub comps: *mut Component,
        pub icc_profile_buf: *mut u8,
        pub icc_profile_len: u32,
    }

    /// `opj_dparameters_t` as an opaque buffer: it is filled and read only by `OpenJPEG`. 8252 bytes
    /// in `OpenJPEG` 2.5; the buffer leaves room for growth.
    #[repr(C, align(8))]
    pub struct DecoderParameters([u8; 16 * 1024]);

    impl DecoderParameters {
        pub fn zeroed() -> Box<Self> {
            Box::new(Self([0; 16 * 1024]))
        }

        pub fn as_mut_ptr(&mut self) -> *mut c_void {
            self.0.as_mut_ptr().cast()
        }
    }

    pub type MessageCallback = unsafe extern "C" fn(*const c_char, *mut c_void);

    #[link(name = "openjp2")]
    unsafe extern "C" {
        pub fn opj_create_decompress(format: c_int) -> *mut c_void;
        pub fn opj_destroy_codec(codec: *mut c_void);
        pub fn opj_set_error_handler(
            codec: *mut c_void,
            callback: Option<MessageCallback>,
            data: *mut c_void,
        ) -> c_int;
        pub fn opj_set_default_decoder_parameters(parameters: *mut c_void);
        pub fn opj_setup_decoder(codec: *mut c_void, parameters: *mut c_void) -> c_int;
        pub fn opj_codec_set_threads(codec: *mut c_void, threads: c_int) -> c_int;
        pub fn opj_read_header(
            stream: *mut c_void,
            codec: *mut c_void,
            image: *mut *mut Image,
        ) -> c_int;
        pub fn opj_set_decoded_resolution_factor(codec: *mut c_void, factor: u32) -> c_int;
        pub fn opj_get_decoded_tile(
            codec: *mut c_void,
            stream: *mut c_void,
            image: *mut Image,
            tile: u32,
        ) -> c_int;
        pub fn opj_image_destroy(image: *mut Image);

        pub fn opj_stream_create(buffer_size: usize, is_input: c_int) -> *mut c_void;
        pub fn opj_stream_destroy(stream: *mut c_void);
        pub fn opj_stream_set_user_data(
            stream: *mut c_void,
            data: *mut c_void,
            free: Option<unsafe extern "C" fn(*mut c_void)>,
        );
        pub fn opj_stream_set_user_data_length(stream: *mut c_void, length: u64);
        pub fn opj_stream_set_read_function(
            stream: *mut c_void,
            read: Option<unsafe extern "C" fn(*mut c_void, usize, *mut c_void) -> usize>,
        );
        pub fn opj_stream_set_skip_function(
            stream: *mut c_void,
            skip: Option<unsafe extern "C" fn(i64, *mut c_void) -> i64>,
        );
        pub fn opj_stream_set_seek_function(
            stream: *mut c_void,
            seek: Option<unsafe extern "C" fn(i64, *mut c_void) -> c_int>,
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::test::{values, write_jpeg2000};
    use gdal::raster::GdalType;
    use gdal::{Dataset, DatasetOptions};
    use std::path::{Path, PathBuf};

    /// The creation options of the test files: tiles of 128 by 128 pixels, three resolutions.
    const TILES: [&str; 3] = ["BLOCKXSIZE=128", "BLOCKYSIZE=128", "RESOLUTIONS=3"];

    /// A J2K codestream of `width` by `height` with `value(x, y)`.
    fn write_j2k<T: GdalType + Copy>(
        dir: &Path,
        size: (usize, usize),
        value: impl Fn(usize, usize) -> T,
    ) -> PathBuf {
        let options = [&TILES[..], &["CODEC=J2K"]].concat();
        write_jpeg2000(dir, "tiles.j2k", size, 1, value, &options)
    }

    /// GDAL's pixels of tile `(tx, ty)` (128 by 128) of `path` at `reduce`.
    fn gdal_tile(path: &Path, (tx, ty): (usize, usize), reduce: u32) -> (usize, usize, Vec<f64>) {
        // the level as a dataset of its own, as small images list no overviews
        let level = format!("OVERVIEW_LEVEL={}", reduce.saturating_sub(1));
        let level = [level.as_str()];
        let options = DatasetOptions {
            open_options: (reduce > 0).then_some(&level[..]),
            ..DatasetOptions::default()
        };
        let (width, height) = Dataset::open(path).unwrap().raster_size();
        let dataset = Dataset::open_ex(path, options).unwrap();
        let band = dataset.rasterband(1).unwrap();
        let d = 1 << reduce;
        let x0 = (tx * 128).div_ceil(d);
        let y0 = (ty * 128).div_ceil(d);
        let x1 = ((tx + 1) * 128).min(width).div_ceil(d);
        let y1 = ((ty + 1) * 128).min(height).div_ceil(d);
        let pixels = band
            .read_as::<f64>(
                (x0 as isize, y0 as isize),
                (x1 - x0, y1 - y0),
                (x1 - x0, y1 - y0),
                None,
            )
            .unwrap()
            .data()
            .to_vec();
        (x1 - x0, y1 - y0, pixels)
    }

    /// Every tile at every resolution, of unsigned and signed samples, edge tiles included.
    fn assert_tiles_equal_gdal(path: &Path) {
        let codestream = std::fs::read(path).unwrap();
        for decoder in [
            OpenJpeg::default(),
            OpenJpeg::with_threads(NonZeroU16::new(4).unwrap()),
        ] {
            assert_tiles_equal_gdal_with(path, &codestream, decoder);
        }
    }

    fn assert_tiles_equal_gdal_with(path: &Path, codestream: &[u8], decoder: OpenJpeg) {
        for (tile, xy) in (0..9).map(|t| (t, (t as usize % 3, t as usize / 3))) {
            for reduce in 0..3 {
                let got = decoder
                    .decode("tiles.j2k", codestream, tile, reduce)
                    .unwrap();
                let (width, height, want) = gdal_tile(path, xy, reduce);
                assert_eq!(
                    (got.width, got.height),
                    (width, height),
                    "tile {tile} reduce {reduce}"
                );
                assert_eq!(values(&got.pixels), want, "tile {tile} reduce {reduce}");
            }
        }
    }

    #[test]
    fn it_decodes_every_tile_and_resolution_as_gdal_does() {
        let dir = tempfile::tempdir().unwrap();
        // 300 by 260, 3 by 3 tiles: the right and lower ones are cut at the edge; GDAL lists the
        // levels of a J2K only from about this size
        let unsigned = write_j2k(dir.path(), (300, 260), |x, y| {
            ((x * 997 + y * 31) % 4096) as u16
        });
        assert_tiles_equal_gdal(&unsigned);

        let signed = write_j2k(dir.path(), (300, 260), |x, y| {
            ((x * 997 + y * 31) % 4096) as i16 - 2048
        });
        let decoded = OpenJpeg::default()
            .decode("tiles.j2k", &std::fs::read(&signed).unwrap(), 0, 0)
            .unwrap();
        assert_eq!(decoded.pixels.data_type(), crate::DataType::I16);
        assert_tiles_equal_gdal(&signed);
    }

    /// The index's cut-outs of a JP2 with packet lengths decode to GDAL's pixels of the file, at
    /// every tile and resolution.
    #[test]
    fn it_decodes_cut_outs_of_the_index_as_gdal_reads_the_file() {
        use crate::HeaderLimits;
        use crate::jpeg2000::index::{self, Parse};
        fn done<T>(parsed: crate::Result<Parse<T>>) -> T {
            match parsed.unwrap() {
                Parse::Done(value) => value,
                Parse::Need(n) => panic!("the whole file should be enough, not {n} bytes"),
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let path = write_jpeg2000(
            dir.path(),
            "tiles.jp2",
            (300, 260),
            1,
            |x, y| ((x * 997 + y * 31) % 4096) as u16,
            &[&TILES[..], &["PLT=YES"]].concat(),
        );
        let file = std::fs::read(&path).unwrap();
        let start = done(index::codestream_start("tiles.jp2", &file));
        let header = done(index::main_header(
            "tiles.jp2",
            &file,
            0,
            start,
            HeaderLimits::default(),
        ));

        let mut at = header.first_tile_part;
        for tile in 0..9_u32 {
            let part = done(index::tile_part("tiles.jp2", &file, 0, at));
            assert_eq!(u32::from(part.tile), tile);
            assert!(!part.packets.is_empty(), "GDAL writes packet lengths");
            let part_bytes = &file[usize::try_from(at).unwrap()..];
            for reduce in 0..3_u8 {
                let needed = part.needed(&header, reduce);
                let cut = index::cut_out("tiles.jp2", &header, &file, 0, &part, part_bytes, needed)
                    .unwrap();
                let got = OpenJpeg::default()
                    .decode("tiles.jp2", &cut, tile, u32::from(reduce))
                    .unwrap();
                let (width, height, want) = gdal_tile(
                    &path,
                    (tile as usize % 3, tile as usize / 3),
                    u32::from(reduce),
                );
                assert_eq!(
                    (got.width, got.height),
                    (width, height),
                    "tile {tile} reduce {reduce}"
                );
                assert_eq!(values(&got.pixels), want, "tile {tile} reduce {reduce}");
                if reduce > 0 {
                    assert!(
                        needed < u64::from(part.length),
                        "tile {tile} reduce {reduce}: cut"
                    );
                }
            }
            at += u64::from(part.length);
        }
    }

    #[test]
    fn it_rejects_bytes_that_are_no_codestream() {
        let error = OpenJpeg::default()
            .decode("x.jp2", b"not a codestream", 0, 0)
            .unwrap_err();
        assert!(matches!(error, crate::Error::Invalid { .. }), "{error}");

        let error = OpenJpeg::default().decode("x.jp2", &[], 0, 0).unwrap_err();
        assert!(matches!(error, crate::Error::Invalid { .. }), "{error}");
    }
}
