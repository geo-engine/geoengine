use std::fmt::{Display, Formatter};
use std::path::{Component, Path, PathBuf};

use crate::error::Result;
use crate::identifier;
use crate::util::{path_with_base_path, validate_relative_path};
use crate::{
    config::{self, get_config_element},
    error,
};
use async_trait::async_trait;
use postgres_types::{FromSql, ToSql};
use serde::{Deserialize, Deserializer, Serialize};
use utoipa::ToSchema;

identifier!(UploadId);
identifier!(FileId);

/// The name of a file in an upload directory.
///
/// It is exactly one normal path component: not empty, not `.` or `..`,
/// and without `/`, `\` or NUL characters.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSql)]
#[serde(try_from = "String", into = "String")]
#[postgres(transparent)]
pub struct UploadFileName(String);

impl TryFrom<String> for UploadFileName {
    type Error = error::Error;

    fn try_from(file_name: String) -> Result<Self> {
        let has_forbidden_char = file_name.contains(['/', '\\', '\0']);

        let mut components = Path::new(&file_name).components();
        let is_single_normal_component = matches!(
            (components.next(), components.next()),
            (Some(Component::Normal(_)), None)
        );

        if has_forbidden_char || !is_single_normal_component {
            return Err(error::Error::InvalidUploadFileName { file_name });
        }

        Ok(Self(file_name))
    }
}

impl AsRef<Path> for UploadFileName {
    fn as_ref(&self) -> &Path {
        Path::new(&self.0)
    }
}

impl Display for UploadFileName {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<UploadFileName> for String {
    fn from(file_name: UploadFileName) -> Self {
        file_name.0
    }
}

/// Validates the name like every other way to create one.
impl FromSql<'_> for UploadFileName {
    fn from_sql(
        ty: &postgres_types::Type,
        raw: &[u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        let file_name = <String as FromSql>::from_sql(ty, raw)?;
        Ok(Self::try_from(file_name)?)
    }

    fn accepts(ty: &postgres_types::Type) -> bool {
        <String as FromSql>::accepts(ty)
    }
}

pub trait AdjustFilePath {
    fn adjust_file_path(&self, file_path: &Path) -> Result<PathBuf>;
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq, ToSchema)]
pub struct Volume {
    pub name: VolumeName,
    #[schema(value_type  = String)]
    pub path: PathBuf,
}

impl Volume {
    /// The path of the file `file_path` of the volume.
    pub fn file_path(&self, file_path: &VolumeFilePath) -> PathBuf {
        self.path.join(file_path)
    }
}

/// The path of a file in a volume, relative to the volume.
///
/// It may contain directories, but is not absolute and has no `.` or `..` components,
/// so it never leaves the volume.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeFilePath(String);

impl TryFrom<String> for VolumeFilePath {
    type Error = error::Error;

    fn try_from(file_path: String) -> Result<Self> {
        let path = Path::new(&file_path);

        if path.file_name().is_none() || validate_relative_path(Path::new(""), path).is_err() {
            return Err(error::Error::InvalidVolumeFilePath { file_path });
        }

        Ok(Self(file_path))
    }
}

impl AsRef<Path> for VolumeFilePath {
    fn as_ref(&self) -> &Path {
        Path::new(&self.0)
    }
}

impl From<VolumeFilePath> for String {
    fn from(file_path: VolumeFilePath) -> Self {
        file_path.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, ToSchema, Serialize, Hash)]
pub struct VolumeName(pub String);

impl Display for VolumeName {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl<'de> Deserialize<'de> for VolumeName {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;

        if s.chars()
            .all(|c| c.is_alphanumeric() || c == '_' || c == '-')
        {
            Ok(VolumeName(s))
        } else {
            Err(serde::de::Error::custom(
                "Volume name must only contain alphanumeric characters, underscores and dashes",
            ))
        }
    }
}

impl AdjustFilePath for Volume {
    fn adjust_file_path(&self, file_path: &Path) -> Result<PathBuf> {
        let _file_name = file_path.file_name().ok_or(error::Error::PathIsNotAFile)?;

        path_with_base_path(&self.path, file_path)
    }
}

#[derive(Debug, Clone)]
pub struct Volumes {
    pub volumes: Vec<Volume>,
}

impl Default for Volumes {
    fn default() -> Self {
        // TODO: implement proper volume management in the database
        #[cfg(test)]
        {
            let exe_dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                .canonicalize() // get a full path
                .expect("should be available during testing")
                .parent()
                .expect("should be available during testing")
                .to_path_buf();

            let volumes = crate::config::get_config_element::<crate::config::Data>()
                .expect("volumes should be defined, because they are in the default config")
                .volumes
                .into_iter()
                .map(|(name, path)| {
                    // make relative paths absolute with respect to executable for tests (because tests have different working directories depending on how they are run)
                    let path = if path.is_relative() {
                        exe_dir.join(path)
                    } else {
                        path
                    };

                    Volume { name, path }
                })
                .collect::<Vec<_>>();

            Self { volumes }
        }
        #[cfg(not(test))]
        {
            let volumes = crate::config::get_config_element::<crate::config::Data>()
                .expect("volumes should be defined, because they are in the default config")
                .volumes
                .into_iter()
                .map(|(name, path)| Volume { name, path })
                .collect::<Vec<_>>();

            Self { volumes }
        }
    }
}

// impl TestDefault for Volumes {
//     fn test_default() -> Self {
//         Self {
//             volumes: vec![Volume {
//                 name: VolumeName("test_data".to_string()),
//                 path: test_data!("").to_path_buf(),
//             }],
//         }
//     }
// }

pub trait UploadRootPath {
    fn root_path(&self) -> Result<PathBuf>;

    /// The path of the file `file_name` in the upload directory.
    fn file_path(&self, file_name: &UploadFileName) -> Result<PathBuf> {
        Ok(self.root_path()?.join(file_name))
    }
}

impl UploadRootPath for UploadId {
    fn root_path(&self) -> Result<PathBuf> {
        let root = get_config_element::<config::Upload>()?.path;
        Ok(root.join(self.to_string()))
    }
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct Upload {
    pub id: UploadId,
    pub files: Vec<FileUpload>,
}

impl AdjustFilePath for Upload {
    /// turns a user defined file path (pattern) into a path that points to the upload directory
    fn adjust_file_path(&self, file_path: &Path) -> Result<PathBuf> {
        let file_name = file_path.file_name().ok_or(error::Error::PathIsNotAFile)?;

        // Reject absolute / remote paths — upload paths must be relative filenames
        crate::util::validate_relative_path(&self.id.root_path()?, file_path)?;

        Ok(self.id.root_path()?.join(file_name))
    }
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct FileUpload {
    pub id: FileId,
    pub name: String,
    pub byte_size: u64,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
pub struct UploadListing {
    pub id: UploadId,
    pub num_files: usize,
}

#[async_trait]
pub trait UploadDb {
    async fn load_upload(&self, upload: UploadId) -> Result<Upload>;

    async fn create_upload(&self, upload: Upload) -> Result<()>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use geoengine_datatypes::util::Identifier;
    use std::path::Path;

    fn make_upload() -> Upload {
        Upload {
            id: UploadId::new(),
            files: vec![],
        }
    }

    #[test]
    fn it_adjusts_upload_file_path() {
        let upload = make_upload();
        let result = upload.adjust_file_path(Path::new("test_file.tif"));
        assert!(result.is_ok());

        let path = result.unwrap();
        assert_eq!(
            path.file_name(),
            Some(std::ffi::OsStr::new("test_file.tif"))
        );
        assert!(path.to_string_lossy().contains("test_upload"));
    }

    #[test]
    fn it_adjusts_upload_file_path_with_subdirectory() {
        let upload = make_upload();
        let result = upload.adjust_file_path(Path::new("subdir/test_file.tif"));
        assert!(result.is_ok());

        // The file name is extracted from the path, subdirectory is ignored
        let path = result.unwrap();
        assert_eq!(
            path.file_name(),
            Some(std::ffi::OsStr::new("test_file.tif"))
        );
        // The path must be relative to the upload dir, not include the subdirectory
        assert!(!path.to_string_lossy().contains("subdir"));
    }

    #[test]
    fn it_rejects_upload_file_path_with_root_dir() {
        let upload = make_upload();
        let result = upload.adjust_file_path(Path::new("/etc/passwd"));
        assert!(result.is_err());
        assert!(
            matches!(
                result.unwrap_err(),
                error::Error::PathMustNotContainParentReferences { .. }
            ),
            "expected PathMustNotContainParentReferences"
        );
    }

    #[test]
    fn it_rejects_upload_file_path_with_cur_dir() {
        let upload = make_upload();
        let result = upload.adjust_file_path(Path::new("./file.txt"));
        assert!(result.is_err());
        assert!(
            matches!(
                result.unwrap_err(),
                error::Error::PathMustNotContainParentReferences { .. }
            ),
            "expected PathMustNotContainParentReferences"
        );
    }

    #[test]
    fn it_rejects_upload_file_path_with_parent_dir() {
        let upload = make_upload();
        let result = upload.adjust_file_path(Path::new("../file.txt"));
        assert!(result.is_err());
        assert!(
            matches!(
                result.unwrap_err(),
                error::Error::PathMustNotContainParentReferences { .. }
            ),
            "expected PathMustNotContainParentReferences"
        );
    }

    #[test]
    fn it_accepts_a_plain_upload_file_name() {
        let file_name = UploadFileName::try_from("foo.tif".to_string())
            .expect("a plain file name should be valid");

        assert_eq!(file_name.as_ref(), Path::new("foo.tif"));
        assert_eq!(String::from(file_name), "foo.tif");
    }

    #[test]
    fn it_rejects_upload_file_names_that_are_not_a_single_component() {
        for file_name in ["../x", "/abs/x", "a/b", "a\\b", "..", ".", "", "a\0b"] {
            let result = UploadFileName::try_from(file_name.to_string());

            assert!(
                matches!(result, Err(error::Error::InvalidUploadFileName { .. })),
                "expected InvalidUploadFileName for {file_name:?}, got {result:?}"
            );
        }
    }

    #[test]
    fn it_accepts_only_volume_file_paths_inside_of_the_volume() {
        for file_path in ["foo.tif", "a/b/foo.tif"] {
            let file_path = VolumeFilePath::try_from(file_path.to_string()).unwrap();
            let volume = Volume {
                name: VolumeName("test".to_string()),
                path: "./volume".into(),
            };

            assert_eq!(
                volume.file_path(&file_path),
                Path::new("./volume").join(file_path.as_ref())
            );
        }

        for file_path in ["", "/abs/x", "../x", "a/../x", "a/..", "./x"] {
            let result = VolumeFilePath::try_from(file_path.to_string());

            assert!(
                matches!(result, Err(error::Error::InvalidVolumeFilePath { .. })),
                "expected InvalidVolumeFilePath for {file_path:?}, got {result:?}"
            );
        }
    }

    #[test]
    fn it_validates_upload_file_names_from_the_database() {
        let from_sql =
            |raw: &str| UploadFileName::from_sql(&postgres_types::Type::TEXT, raw.as_bytes());

        assert_eq!(from_sql("foo.tif").unwrap().as_ref(), Path::new("foo.tif"));
        assert!(from_sql("../foo.tif").is_err());
    }

    #[test]
    fn it_rejects_upload_file_path_without_file_name() {
        let upload = make_upload();
        let result = upload.adjust_file_path(Path::new(""));
        assert!(result.is_err());
        assert!(
            matches!(result.unwrap_err(), error::Error::PathIsNotAFile),
            "expected PathIsNotAFile"
        );
    }
}
