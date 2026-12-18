//! The bound part of `openjpeg.h` (`OpenJPEG` 2.x, ABI `libopenjp2.so.7`).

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
    /// The library's version, e.g. `2.5.4`, as a static string.
    pub fn opj_version() -> *const c_char;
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
