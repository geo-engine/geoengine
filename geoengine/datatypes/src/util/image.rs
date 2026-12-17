use std::path::Path;

use image::{DynamicImage, GenericImageView};

/// Compare two images
///
/// # Panics
/// - if the `expected` image cannot be loaded
/// - if the `found` bytes cannot be loaded as an image
/// - if the images differ
///
pub fn assert_image_equals(expected: &Path, found: &[u8]) {
    let left_buf = std::fs::read(expected).expect("Failed to read `expected` path");
    let left =
        image::load_from_memory(&left_buf).expect("Failed to make image from `expected` path");
    let right = image::load_from_memory(found).expect("Failed to make image from `found` bytes");

    assert_image_equals_helper(&left, &right, expected);
}

/// Compare two images
///
/// # Panics
/// - if the `expected` image cannot be loaded
/// - if the `found` bytes cannot be loaded as an image
/// - if the images differ
///
pub fn assert_image_equals_with_format(expected: &Path, found: &[u8], format: ImageFormat) {
    // `image` and `tiff` do not currently support planar tiffs, so we need to use `gdal` for that
    if format == ImageFormat::Tiff {
        return assert_image_equals_tiff(expected, found);
    }

    let left_buf = std::fs::read(expected).expect("Failed to read `expected` path");
    let left = image::load_from_memory_with_format(&left_buf, format.into())
        .expect("Failed to make image from `expected` path");
    let right = image::load_from_memory_with_format(found, format.into())
        .expect("Failed to make image from `found` bytes");

    assert_image_equals_helper(&left, &right, expected);
}

fn assert_image_equals_helper(left: &DynamicImage, right: &DynamicImage, expected: &Path) {
    assert!(
        left.dimensions() == right.dimensions(),
        "Images differ in dimensions: {} ({}x{}) vs ({}x{})",
        expected.display(),
        left.width(),
        left.height(),
        right.width(),
        right.height()
    );
    assert!(left == right, "Images differ: {}", expected.display());
}

/// Compare two tiff images using GDAL compare
///
/// # Panics
/// - if the `found` bytes cannot be stored as a temporary file
/// - if the images differ
///
pub fn assert_image_equals_tiff(expected: &Path, found: &[u8]) {
    use std::io::Write;

    let mut tmp_file = tempfile::NamedTempFile::new().expect("Failed to create temporary file");
    tmp_file
        .write_all(found)
        .expect("Failed to write `found` bytes to temporary file");

    let output = std::process::Command::new("gdal")
        .args(["raster", "compare", "--skip-binary", "--skip-metadata"])
        .arg(expected)
        .arg(tmp_file.path())
        .output()
        .expect("Failed to execute gdal raster compare");

    assert!(
        output.status.success(),
        "Images differ: {}\n{}",
        expected.display(),
        String::from_utf8_lossy(&output.stdout) // somehow, the error messages are in stdout
    );
}

/// Whether the image has data: a pixel that is not transparent (PNG), or not the no-data value 0 (single-band TIFF)
///
/// # Panics
/// - if the bytes cannot be loaded as an image
///
pub fn image_has_data(bytes: &[u8], format: ImageFormat) -> bool {
    let image = image::load_from_memory_with_format(bytes, format.into())
        .expect("Failed to make image from bytes");
    match format {
        ImageFormat::Png => image.to_rgba8().pixels().any(|pixel| pixel[3] > 0),
        ImageFormat::Tiff => image.to_luma8().pixels().any(|pixel| pixel[0] > 0),
    }
}

/// The number of pixels of two images of the same size that differ, and the largest difference of
/// a channel
///
/// # Panics
/// - if the bytes cannot be loaded as images
///
pub fn image_differences(a: &[u8], b: &[u8], format: ImageFormat) -> (usize, u8) {
    let load = |bytes| {
        image::load_from_memory_with_format(bytes, format.into())
            .expect("Failed to make image from bytes")
            .to_rgba8()
    };
    load(a)
        .pixels()
        .zip(load(b).pixels())
        .map(|(a, b)| {
            a.0.iter()
                .zip(b.0)
                .map(|(a, b)| a.abs_diff(b))
                .max()
                .unwrap_or(0)
        })
        .filter(|&difference| difference > 0)
        .fold((0, 0), |(count, max), difference| {
            (count + 1, max.max(difference))
        })
}

/// Image format
#[derive(Debug, Clone, Copy, PartialEq, Eq)]

pub enum ImageFormat {
    Png,
    Tiff,
}

impl From<ImageFormat> for image::ImageFormat {
    fn from(format: ImageFormat) -> Self {
        match format {
            ImageFormat::Png => image::ImageFormat::Png,
            ImageFormat::Tiff => image::ImageFormat::Tiff,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn it_asserts_images() {
        const PIXELS_PER_AXIS: u32 = 8;

        let tmp_file = tempfile::NamedTempFile::new().unwrap();

        let mut img = image::RgbaImage::new(PIXELS_PER_AXIS, PIXELS_PER_AXIS);
        image::save_buffer_with_format(
            tmp_file.path(),
            &img,
            PIXELS_PER_AXIS,
            PIXELS_PER_AXIS,
            image::ExtendedColorType::Rgba8,
            image::ImageFormat::Png,
        )
        .unwrap();

        let mut bytes: Vec<u8> = Vec::new();
        img.write_to(&mut Cursor::new(&mut bytes), image::ImageFormat::Png)
            .unwrap();

        assert_image_equals(tmp_file.path(), &bytes);

        img.put_pixel(0, 0, image::Rgba([0, 1, 2, 3]));

        let mut bytes: Vec<u8> = Vec::new();
        img.write_to(&mut Cursor::new(&mut bytes), image::ImageFormat::Png)
            .unwrap();

        std::panic::catch_unwind(|| {
            assert_image_equals(tmp_file.path(), &bytes);
        })
        .unwrap_err();
    }
}
