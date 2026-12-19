mod any;
pub mod arrow;
mod byte_size;
mod db_types;
pub mod gdal;
pub mod helpers;
pub mod identifiers;
mod image;
pub mod ranges;
mod result;
pub mod test;
mod typed_float;
pub mod well_known_data;

pub use self::identifiers::Identifier;
use crate::error::CannotCanonicalizePath;
pub use any::{AsAny, AsAnyArc};
pub use byte_size::ByteSize;
pub use db_types::{HashMapTextTextDbType, StringPair, TextTextKeyValue};
pub use image::{
    ImageFormat, assert_image_equals, assert_image_equals_tiff, assert_image_equals_with_format,
};
pub use result::Result;
use snafu::ResultExt;
use std::path::{Path, PathBuf};
pub use typed_float::{
    FiniteF64, NonNanF64, NonNegativeFiniteF64, NonZeroFiniteF64, PositiveFiniteF64,
};

/// Canonicalize `base`/`sub_path` and ensure the `sub_path` doesn't escape the `base`
/// returns an error if the `sub_path` escapes the `base`
///
/// This only works if the `Path` you are referring to actually exists.
///
pub fn canonicalize_subpath(base: &Path, sub_path: &Path) -> Result<PathBuf> {
    let base = base
        .canonicalize()
        .context(CannotCanonicalizePath { path: base })?;
    let path = base.join(sub_path);
    let path = path
        .canonicalize()
        .context(CannotCanonicalizePath { path: &path })?;

    if path.starts_with(&base) {
        Ok(path)
    } else {
        Err(crate::error::Error::SubPathMustNotEscapeBasePath {
            base,
            sub_path: sub_path.into(),
        })
    }
}

#[cfg(test)]
mod mod_tests {
    use super::*;
    #[test]
    fn it_doesnt_escape_base_path() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let tmp_path = tmp_dir.path();
        std::fs::create_dir_all(tmp_path.join("foo/bar/foobar")).unwrap();
        std::fs::create_dir_all(tmp_path.join("foo/barfoo")).unwrap();

        assert_eq!(
            canonicalize_subpath(&tmp_path.join("foo/bar"), Path::new("foobar"))
                .unwrap()
                .to_string_lossy(),
            tmp_path.join("foo/bar/foobar").to_string_lossy()
        );

        assert!(canonicalize_subpath(&tmp_path.join("foo/bar"), Path::new("../barfoo")).is_err());
    }

    #[test]
    fn it_names_the_path_that_cannot_be_canonicalized() {
        let tmp_dir = tempfile::tempdir().unwrap();
        let base = tmp_dir.path().join("missing");

        let error = canonicalize_subpath(&base, Path::new("foo")).unwrap_err();

        // the message of the operating system depends on the platform, so only our own level is compared
        let report = geoengine_error::ErrorReport::new(&error);
        assert_eq!(report.messages().len(), 2);
        assert_eq!(
            report.messages()[0],
            format!("Cannot canonicalize the path '{}'", base.display())
        );
    }
}
