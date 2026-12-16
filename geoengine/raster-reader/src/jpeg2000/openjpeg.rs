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
    threads: NonZeroU16,
}

impl Default for OpenJpeg {
    fn default() -> Self {
        Self {
            threads: NonZeroU16::MIN,
        }
    }
}

impl OpenJpeg {
    /// A decoder that decodes each tile with `threads` threads of its own; a full Sentinel-2
    /// tile takes about 100 ms with one and 30 ms with four.
    pub fn with_threads(threads: NonZeroU16) -> Self {
        Self { threads }
    }

    /// The version of the system's `OpenJPEG`, if it is one this decoder works with: 2.2 to 2.x.
    /// `Unsupported` for any other, which must not decode.
    pub fn checked_version() -> Result<String> {
        // SAFETY: `opj_version` takes nothing and returns a static, NUL-terminated string
        let version = unsafe { CStr::from_ptr(ffi::opj_version()) };
        let version = version.to_string_lossy().into_owned();
        if !has_known_layout(&version) {
            return UnsupportedSnafu {
                what: format!("OpenJPEG {version}; the decoder needs 2.2 to 2.x"),
            }
            .fail();
        }
        Ok(version)
    }
}

/// Whether `OpenJPEG` of `version` has what is bound here: the layout of `opj_image_t` and
/// `opj_image_comp_t` (stable since 2.1) and `opj_codec_set_threads` (since 2.2, as Debian's
/// symbols file of libopenjp2-7 states), before 3.
fn has_known_layout(version: &str) -> bool {
    let mut numbers = version.split('.').map(str::parse::<u32>);
    matches!((numbers.next(), numbers.next()), (Some(Ok(2)), Some(Ok(minor))) if minor >= 2)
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
        let decoded = decode(codestream, tile, reduce, self.threads.get(), &mut errors);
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
            Err(Failure::Precision(bits)) => UnsupportedSnafu {
                what: format!("JPEG 2000 samples of {bits} bits ({location})"),
            }
            .fail(),
        }
    }

    fn threads(&self) -> u32 {
        u32::from(self.threads.get())
    }
    fn name(&self) -> &'static str {
        "openjpeg"
    }
}

enum Failure {
    Setup,
    Header,
    Decode,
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

        let image = image.0.as_ref();
        if image.comps.is_null() || image.numcomps == 0 {
            return Err(Failure::Decode);
        }
        let components = std::slice::from_raw_parts(image.comps, image.numcomps as usize);
        let (width, height) = (components[0].w as usize, components[0].h as usize);
        let mut bands = Vec::with_capacity(components.len());
        for component in components {
            // the header check refuses subsampled components, so all have the tile's size
            if component.data.is_null()
                || (component.w as usize, component.h as usize) != (width, height)
            {
                return Err(Failure::Decode);
            }
            let samples = std::slice::from_raw_parts(component.data, width * height);
            bands.push(match (component.prec, component.sgnd != 0) {
                (1..=8, false) => Pixels::U8(samples.iter().map(|&s| s as u8).collect()),
                (1..=8, true) => Pixels::I8(samples.iter().map(|&s| s as i8).collect()),
                (9..=16, false) => Pixels::U16(samples.iter().map(|&s| s as u16).collect()),
                (9..=16, true) => Pixels::I16(samples.iter().map(|&s| s as i16).collect()),
                (17..=31, false) => Pixels::U32(samples.iter().map(|&s| s as u32).collect()),
                (17..=32, true) => Pixels::I32(samples.to_vec()),
                (bits, _) => return Err(Failure::Precision(bits)),
            });
        }
        Ok(DecodedTile {
            width,
            height,
            bands,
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
    // -1 is the end of the stream: OpenJPEG asks again for what is left after a shorter skip
    if moved == 0 && n > 0 { -1 } else { moved }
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

#[allow(non_camel_case_types, reason = "names of the C API")]
mod ffi;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_accepts_openjpeg_versions_with_the_known_layout() {
        for (version, known) in [
            ("2.5.4", true),
            ("2.2.0", true),
            ("2.1.2", false),
            ("2.10.1", true),
            ("2.0.1", false),
            ("1.5.2", false),
            ("3.0.0", false),
            ("2", false),
            ("", false),
            ("x.y", false),
        ] {
            assert_eq!(has_known_layout(version), known, "{version}");
        }
        // the library the tests link
        assert!(OpenJpeg::checked_version().is_ok());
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
