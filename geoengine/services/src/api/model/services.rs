use crate::{
    api::model::{
        datatypes::{
            CacheTtlSeconds, DataId, DataProviderId, DatasetId, GdalConfigOption, LayerId,
            MlModelName, RasterDataType, RasterToDatasetQueryRectangle, SpatialReference,
            SpatialResolution, TimeGranularity, TimeInterval,
        },
        operators::{
            GdalMetaDataList, GdalMetaDataRegular, GdalMetaDataStatic, GdalMetadataNetCdfCf,
            MlModelMetadata, MockMetaData, OgrMetaData, SpatialGridDescriptor, TimeDimension,
            TypedResultDescriptor,
        },
        processing_graphs::ProcessingGraph,
    },
    datasets::{
        DatasetName,
        external::{GdalRetries, WildliveDataConnectorAuth},
        storage::validate_tags,
        upload::{UploadId, UploadRootPath, VolumeName, Volumes},
    },
    error::{self, Error, Result},
    layers::layer::{Property, ProviderLayerId},
    projects::Symbology,
    quota::ComputationId,
    util::{Secret, oidc::RefreshToken, parsing::deserialize_base_url},
};
use geoengine_datatypes::{primitives::DateTime, util::test::TestDefault};
use geoengine_macros::type_tag;
use serde::{Deserialize, Serialize};
use snafu::ResultExt;
use std::{
    collections::HashMap,
    path::{Path, PathBuf},
};
use url::Url;
use utoipa::ToSchema;
use validator::{Validate, ValidationErrors};

use super::operators::{GdalMdMetaData, GdalMultiBand};
pub const SECRET_REPLACEMENT: &str = "*****";

#[expect(
    clippy::large_enum_variant,
    reason = "only few values exist at the same time"
)]
#[derive(Serialize, Deserialize, Debug, Clone, ToSchema, PartialEq)]
#[serde(untagged)]
#[schema(discriminator = "type")]
pub enum MetaDataDefinition {
    MockMetaData(MockMetaData),
    OgrMetaData(OgrMetaData),
    GdalMetaDataRegular(GdalMetaDataRegular),
    GdalStatic(GdalMetaDataStatic),
    GdalMetadataNetCdfCf(GdalMetadataNetCdfCf),
    GdalMetaDataList(GdalMetaDataList),
    GdalMultiBand(GdalMultiBand),
    GdalMdMetaData(GdalMdMetaData),
}

impl From<crate::datasets::storage::MetaDataDefinition> for MetaDataDefinition {
    fn from(value: crate::datasets::storage::MetaDataDefinition) -> Self {
        match value {
            crate::datasets::storage::MetaDataDefinition::MockMetaData(x) => {
                Self::MockMetaData(MockMetaData {
                    r#type: Default::default(),
                    loading_info: x.loading_info.into(),
                    result_descriptor: x.result_descriptor.into(),
                })
            }
            crate::datasets::storage::MetaDataDefinition::OgrMetaData(x) => {
                Self::OgrMetaData(OgrMetaData {
                    r#type: Default::default(),
                    loading_info: x.loading_info.into(),
                    result_descriptor: x.result_descriptor.into(),
                })
            }
            crate::datasets::storage::MetaDataDefinition::GdalMetaDataRegular(x) => {
                Self::GdalMetaDataRegular(x.into())
            }
            crate::datasets::storage::MetaDataDefinition::GdalStatic(x) => {
                Self::GdalStatic(x.into())
            }
            crate::datasets::storage::MetaDataDefinition::GdalMetadataNetCdfCf(x) => {
                Self::GdalMetadataNetCdfCf(x.into())
            }
            crate::datasets::storage::MetaDataDefinition::GdalMetaDataList(x) => {
                Self::GdalMetaDataList(x.into())
            }
            crate::datasets::storage::MetaDataDefinition::GdalMultiBand(x) => {
                Self::GdalMultiBand(x.into())
            }
            crate::datasets::storage::MetaDataDefinition::GdalMdMetaData(x) => {
                Self::GdalMdMetaData(x.into())
            }
        }
    }
}

impl From<MetaDataDefinition> for crate::datasets::storage::MetaDataDefinition {
    fn from(value: MetaDataDefinition) -> Self {
        match value {
            MetaDataDefinition::MockMetaData(x) => Self::MockMetaData(x.into()),
            MetaDataDefinition::OgrMetaData(x) => Self::OgrMetaData(x.into()),
            MetaDataDefinition::GdalMetaDataRegular(x) => Self::GdalMetaDataRegular(x.into()),
            MetaDataDefinition::GdalStatic(x) => Self::GdalStatic(x.into()),
            MetaDataDefinition::GdalMetadataNetCdfCf(x) => Self::GdalMetadataNetCdfCf(x.into()),
            MetaDataDefinition::GdalMetaDataList(x) => Self::GdalMetaDataList(x.into()),
            MetaDataDefinition::GdalMultiBand(x) => Self::GdalMultiBand(x.into()),
            MetaDataDefinition::GdalMdMetaData(x) => Self::GdalMdMetaData(x.into()),
        }
    }
}

#[derive(Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MetaDataSuggestion {
    pub main_file: String,
    pub layer_name: String,
    pub meta_data: MetaDataDefinition,
}

#[derive(Debug, Serialize, Deserialize, Clone, ToSchema)]
#[serde(rename_all = "camelCase")]
// TODO: validate user input
pub struct AddDataset {
    pub name: Option<DatasetName>,
    pub display_name: String,
    pub description: String,
    pub source_operator: String,
    pub symbology: Option<Symbology>,
    pub provenance: Option<Vec<Provenance>>,
    pub tags: Option<Vec<String>>,
}

impl From<AddDataset> for crate::datasets::storage::AddDataset {
    fn from(value: AddDataset) -> Self {
        Self {
            name: value.name,
            display_name: value.display_name,
            description: value.description,
            source_operator: value.source_operator,
            symbology: value.symbology,
            provenance: value
                .provenance
                .map(|v| v.into_iter().map(Into::into).collect()),
            tags: value.tags,
        }
    }
}

impl From<crate::datasets::storage::AddDataset> for AddDataset {
    fn from(value: crate::datasets::storage::AddDataset) -> Self {
        Self {
            name: value.name,
            display_name: value.display_name,
            description: value.description,
            source_operator: value.source_operator,
            symbology: value.symbology,
            provenance: value
                .provenance
                .map(|v| v.into_iter().map(Into::into).collect()),
            tags: value.tags,
        }
    }
}

#[derive(Deserialize, Serialize, Debug, Clone, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DatasetDefinition {
    pub properties: AddDataset,
    pub meta_data: MetaDataDefinition,
}

#[derive(Deserialize, Serialize, Debug, Clone, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateDataset {
    pub data_path: DataPath, // TODO: move into `AddDataset`?
    pub definition: DatasetDefinition,
}

/// A data path is a reference to a location where data is stored.
/// It can be a volume, an upload, or an external source.
/// This information is used when turning a relative file path of a `Dataset` file
/// into an absolute file path on the server.
#[derive(Deserialize, Serialize, Debug, Clone, ToSchema)]
#[serde(rename_all = "camelCase")]
pub enum DataPath {
    #[schema(title = "DataPathVolume")]
    Volume(VolumeName),
    #[schema(title = "DataPathUpload")]
    Upload(UploadId),
    #[schema(title = "DataPathExternal")]
    External,
}

impl TestDefault for DataPath {
    fn test_default() -> Self {
        DataPath::Volume(VolumeName("test_data".to_string()))
    }
}

impl DataPath {
    /// Resolves the data path to its base directory path.
    /// Returns `Ok(None)` for external data (no base path needed).
    /// Returns `Ok(Some(path))` for volume and upload data.
    pub fn resolve_base_path(&self) -> Result<Option<PathBuf>> {
        match self {
            DataPath::Volume(volume_name) => {
                let volumes = Volumes::default();
                let volume = volumes
                    .volumes
                    .iter()
                    .find(|v| v.name == *volume_name)
                    .ok_or_else(|| Error::UnknownVolumeName {
                        volume_name: volume_name.0.clone(),
                    })?;
                Ok(Some(volume.path.clone()))
            }
            DataPath::Upload(upload_id) => Ok(Some(upload_id.root_path()?)),
            DataPath::External => Ok(None),
        }
    }

    /// Resolves a file path relative to the data path into an absolute file path.
    /// For external data, the file path is treated as already absolute.
    pub fn resolve_file_path(&self, file_path: &Path) -> Result<PathBuf> {
        match self.resolve_base_path()? {
            Some(base_path) => Ok(base_path.join(file_path)),
            None => Ok(file_path.to_path_buf()),
        }
    }

    /// Validates that a file path is appropriate for this data path variant.
    ///
    /// For `External`, the file path must be a remote URL with an `http://`, `https://`,
    /// or `s3://` scheme, or a GDAL VSI path under one of the *remote* handlers
    /// (`/vsicurl/`, `/vsis3/`, ...). Local handlers such as `/vsizip/` and `/vsigzip/`
    /// are rejected because they would let a dataset read arbitrary local files.
    /// The GDAL virtual file system prefix is only added when the dataset is actually opened.
    /// For `Volume` and `Upload`, the file path must be a relative path
    /// with no root, parent, or current-directory components.
    pub fn validate_file_path(&self, file_path: &Path) -> Result<()> {
        match self {
            DataPath::External => {
                let path_str = file_path.to_string_lossy();
                let is_url = path_str.starts_with("http://")
                    || path_str.starts_with("https://")
                    || path_str.starts_with("s3://");
                // only *remote* VSI handlers: /vsizip/, /vsigzip/, /vsitar/ and friends
                // would let an external dataset read arbitrary local files, as would /vsihdfs/
                // and a `file:` URL behind a curl-based handler
                let is_remote_vsi =
                    geoengine_operators::source::gdal_worker_process::is_remote_gdal_path(
                        &path_str,
                    ) && !path_str.starts_with("/vsihdfs/")
                        && ["/vsicurl/", "/vsicurl_streaming/", "/vsiwebhdfs/"]
                            .iter()
                            .all(|prefix| {
                                path_str.strip_prefix(prefix).is_none_or(|url| {
                                    url.starts_with("http://") || url.starts_with("https://")
                                })
                            });
                if !is_url && !is_remote_vsi {
                    return Err(Error::InvalidPath);
                }
                Ok(())
            }
            DataPath::Volume(_) | DataPath::Upload(_) => {
                let _file_name = file_path.file_name().ok_or(Error::PathIsNotAFile)?;

                crate::util::validate_relative_path(Path::new(""), file_path)?;

                Ok(())
            }
        }
    }
}

#[derive(Deserialize, Serialize, Debug, Clone, ToSchema, Validate)]
pub struct UpdateDataset {
    pub name: DatasetName,
    #[validate(length(min = 1))]
    pub display_name: String,
    pub description: String,
    #[validate(custom(function = "validate_tags"))]
    pub tags: Vec<String>,
}

#[derive(Deserialize, Serialize, PartialEq, Eq, Debug, Clone, ToSchema, Validate)]
pub struct Provenance {
    #[validate(length(min = 1))]
    pub citation: String,
    #[validate(length(min = 1))]
    pub license: String,
    #[validate(length(min = 1))]
    pub uri: String,
}

impl From<Provenance> for crate::datasets::listing::Provenance {
    fn from(value: Provenance) -> Self {
        Self {
            citation: value.citation,
            license: value.license,
            uri: value.uri,
        }
    }
}

impl From<crate::datasets::listing::Provenance> for Provenance {
    fn from(value: crate::datasets::listing::Provenance) -> Self {
        Self {
            citation: value.citation,
            license: value.license,
            uri: value.uri,
        }
    }
}

#[derive(Deserialize, Serialize, Debug, Clone, ToSchema)]
pub struct Provenances {
    pub provenances: Vec<Provenance>,
}

impl Validate for Provenances {
    fn validate(&self) -> Result<(), ValidationErrors> {
        for provenance in &self.provenances {
            provenance.validate()?;
        }
        Ok(())
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct ProvenanceOutput {
    pub data: DataId,
    pub provenance: Option<Vec<Provenance>>,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub struct Volume {
    pub name: String,
    pub path: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, ToSchema, Serialize, Deserialize)]
pub struct LayerProviderListing {
    pub id: DataProviderId,
    pub name: String,
    pub priority: i16,
}

impl From<crate::layers::storage::LayerProviderListing> for LayerProviderListing {
    fn from(value: crate::layers::storage::LayerProviderListing) -> Self {
        LayerProviderListing {
            id: value.id.into(),
            name: value.name,
            priority: value.priority,
        }
    }
}

#[type_tag(value = "CopernicusDataspace")]
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CopernicusDataspaceDataProviderDefinition {
    pub name: String,
    pub description: String,
    pub id: DataProviderId,
    pub stac_url: String,
    pub s3_url: String,
    pub s3_access_key: String,
    pub s3_secret_key: String,
    pub gdal_config: Vec<GdalConfigOption>,
    pub priority: Option<i16>,
}

impl From<CopernicusDataspaceDataProviderDefinition>
    for crate::datasets::external::copernicus_dataspace::CopernicusDataspaceDataProviderDefinition
{
    fn from(value: CopernicusDataspaceDataProviderDefinition) -> Self {
        crate::datasets::external::copernicus_dataspace::CopernicusDataspaceDataProviderDefinition {
            name: value.name,
            description: value.description,
            id: value.id.into(),
            stac_url: value.stac_url,
            s3_url: value.s3_url,
            s3_access_key: value.s3_access_key,
            s3_secret_key: value.s3_secret_key,
            gdal_config: value.gdal_config,
            priority: value.priority,
        }
    }
}

impl
    From<crate::datasets::external::copernicus_dataspace::CopernicusDataspaceDataProviderDefinition>
    for CopernicusDataspaceDataProviderDefinition
{
    fn from(
        value: crate::datasets::external::copernicus_dataspace::CopernicusDataspaceDataProviderDefinition,
    ) -> Self {
        CopernicusDataspaceDataProviderDefinition {
            r#type: Default::default(),
            name: value.name,
            description: value.description,
            id: value.id.into(),
            stac_url: value.stac_url,
            s3_url: value.s3_url,
            s3_access_key: value.s3_access_key,
            s3_secret_key: SECRET_REPLACEMENT.to_string(),
            gdal_config: value.gdal_config,
            priority: value.priority,
        }
    }
}

#[type_tag(value = "EbvPortal")]
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct EbvPortalDataProviderDefinition {
    pub name: String,
    pub description: String,
    pub priority: Option<i16>,
    pub base_url: Url,
    /// Path were the `NetCDF` data can be found
    #[schema(value_type = String)]
    pub data: PathBuf,
    /// Path were overview files are stored
    #[schema(value_type = String)]
    pub overviews: PathBuf,
    #[serde(default)]
    pub cache_ttl: Option<CacheTtlSeconds>,
}

impl From<EbvPortalDataProviderDefinition>
    for crate::datasets::external::netcdfcf::EbvPortalDataProviderDefinition
{
    fn from(value: EbvPortalDataProviderDefinition) -> Self {
        crate::datasets::external::netcdfcf::EbvPortalDataProviderDefinition {
            name: value.name,
            description: value.description,
            priority: value.priority,
            base_url: value.base_url,
            data: value.data,
            overviews: value.overviews,
            cache_ttl: value.cache_ttl.map(Into::into),
        }
    }
}

impl From<crate::datasets::external::netcdfcf::EbvPortalDataProviderDefinition>
    for EbvPortalDataProviderDefinition
{
    fn from(value: crate::datasets::external::netcdfcf::EbvPortalDataProviderDefinition) -> Self {
        EbvPortalDataProviderDefinition {
            r#type: Default::default(),
            name: value.name,
            description: value.description,
            priority: value.priority,
            base_url: value.base_url,
            data: value.data,
            overviews: value.overviews,
            cache_ttl: value.cache_ttl.map(Into::into),
        }
    }
}

#[type_tag(value = "NetCdfCf")]
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct NetCdfCfDataProviderDefinition {
    pub name: String,
    pub description: String,
    pub priority: Option<i16>,
    /// Path were the `NetCDF` data can be found
    #[schema(value_type = String)]
    pub data: PathBuf,
    /// Path were overview files are stored
    #[schema(value_type = String)]
    pub overviews: PathBuf,
    #[serde(default)]
    pub cache_ttl: Option<CacheTtlSeconds>,
}

impl From<NetCdfCfDataProviderDefinition>
    for crate::datasets::external::netcdfcf::NetCdfCfDataProviderDefinition
{
    fn from(value: NetCdfCfDataProviderDefinition) -> Self {
        crate::datasets::external::netcdfcf::NetCdfCfDataProviderDefinition {
            name: value.name,
            description: value.description,
            priority: value.priority,
            data: value.data,
            overviews: value.overviews,
            cache_ttl: value.cache_ttl.map(Into::into),
        }
    }
}

impl From<crate::datasets::external::netcdfcf::NetCdfCfDataProviderDefinition>
    for NetCdfCfDataProviderDefinition
{
    fn from(value: crate::datasets::external::netcdfcf::NetCdfCfDataProviderDefinition) -> Self {
        NetCdfCfDataProviderDefinition {
            r#type: Default::default(),
            name: value.name,
            description: value.description,
            priority: value.priority,
            data: value.data,
            overviews: value.overviews,
            cache_ttl: value.cache_ttl.map(Into::into),
        }
    }
}

#[type_tag(value = "Pangaea")]
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PangaeaDataProviderDefinition {
    pub name: String,
    pub description: String,
    pub priority: Option<i16>,
    pub base_url: Url,
    pub cache_ttl: Option<CacheTtlSeconds>,
}

impl From<PangaeaDataProviderDefinition>
    for crate::datasets::external::pangaea::PangaeaDataProviderDefinition
{
    fn from(value: PangaeaDataProviderDefinition) -> Self {
        crate::datasets::external::pangaea::PangaeaDataProviderDefinition {
            name: value.name,
            description: value.description,
            priority: value.priority,
            base_url: value.base_url,
            cache_ttl: value.cache_ttl.map(Into::into),
        }
    }
}

impl From<crate::datasets::external::pangaea::PangaeaDataProviderDefinition>
    for PangaeaDataProviderDefinition
{
    fn from(value: crate::datasets::external::pangaea::PangaeaDataProviderDefinition) -> Self {
        PangaeaDataProviderDefinition {
            r#type: Default::default(),
            name: value.name,
            description: value.description,
            priority: value.priority,
            base_url: value.base_url,
            cache_ttl: value.cache_ttl.map(Into::into),
        }
    }
}

#[type_tag(value = "Edr")]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct EdrDataProviderDefinition {
    pub name: String,
    pub description: String,
    pub priority: Option<i16>,
    pub id: DataProviderId,
    #[serde(deserialize_with = "deserialize_base_url")]
    pub base_url: Url,
    pub vector_spec: Option<EdrVectorSpec>,
    #[serde(default)]
    pub cache_ttl: Option<CacheTtlSeconds>,
    #[serde(default)]
    /// List of vertical reference systems with a discrete scale
    pub discrete_vrs: Vec<String>,
    pub provenance: Option<Vec<Provenance>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, ToSchema)]
pub struct EdrVectorSpec {
    pub x: String,
    pub y: Option<String>,
    pub time: String,
}

impl From<EdrVectorSpec> for crate::datasets::external::edr::EdrVectorSpec {
    fn from(value: EdrVectorSpec) -> Self {
        crate::datasets::external::edr::EdrVectorSpec {
            x: value.x,
            y: value.y,
            time: value.time,
        }
    }
}

impl From<crate::datasets::external::edr::EdrVectorSpec> for EdrVectorSpec {
    fn from(value: crate::datasets::external::edr::EdrVectorSpec) -> Self {
        EdrVectorSpec {
            x: value.x,
            y: value.y,
            time: value.time,
        }
    }
}

impl From<EdrDataProviderDefinition> for crate::datasets::external::edr::EdrDataProviderDefinition {
    fn from(value: EdrDataProviderDefinition) -> Self {
        crate::datasets::external::edr::EdrDataProviderDefinition {
            name: value.name,
            description: value.description,
            priority: value.priority,
            id: value.id.into(),
            base_url: value.base_url,
            vector_spec: value.vector_spec.map(Into::into),
            cache_ttl: value.cache_ttl.map(Into::into),
            discrete_vrs: value.discrete_vrs,
            provenance: value
                .provenance
                .map(|v| v.into_iter().map(Into::into).collect()),
        }
    }
}

impl From<crate::datasets::external::edr::EdrDataProviderDefinition> for EdrDataProviderDefinition {
    fn from(value: crate::datasets::external::edr::EdrDataProviderDefinition) -> Self {
        EdrDataProviderDefinition {
            r#type: Default::default(),
            name: value.name,
            description: value.description,
            priority: value.priority,
            id: value.id.into(),
            base_url: value.base_url,
            vector_spec: value.vector_spec.map(Into::into),
            cache_ttl: value.cache_ttl.map(Into::into),
            discrete_vrs: value.discrete_vrs,
            provenance: value
                .provenance
                .map(|v| v.into_iter().map(Into::into).collect()),
        }
    }
}

#[type_tag(value = "Gbif")]
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct GbifDataProviderDefinition {
    pub name: String,
    pub description: String,
    pub priority: Option<i16>,
    pub db_config: DatabaseConnectionConfig,
    #[serde(default)]
    pub cache_ttl: Option<CacheTtlSeconds>,
    pub autocomplete_timeout: i32,
    pub columns: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
pub struct DatabaseConnectionConfig {
    pub host: String,
    pub port: u16,
    pub database: String,
    pub schema: String,
    pub user: String,
    pub password: String,
}

impl From<DatabaseConnectionConfig> for crate::util::postgres::DatabaseConnectionConfig {
    fn from(value: DatabaseConnectionConfig) -> Self {
        crate::util::postgres::DatabaseConnectionConfig {
            host: value.host,
            port: value.port,
            database: value.database,
            schema: value.schema,
            user: value.user,
            password: value.password,
        }
    }
}

impl From<crate::util::postgres::DatabaseConnectionConfig> for DatabaseConnectionConfig {
    fn from(value: crate::util::postgres::DatabaseConnectionConfig) -> Self {
        DatabaseConnectionConfig {
            host: value.host,
            port: value.port,
            database: value.database,
            schema: value.schema,
            user: value.user,
            password: SECRET_REPLACEMENT.to_string(),
        }
    }
}

impl From<GbifDataProviderDefinition>
    for crate::datasets::external::gbif::GbifDataProviderDefinition
{
    fn from(value: GbifDataProviderDefinition) -> Self {
        crate::datasets::external::gbif::GbifDataProviderDefinition {
            name: value.name,
            description: value.description,
            priority: value.priority,
            db_config: value.db_config.into(),
            cache_ttl: value.cache_ttl.map(Into::into),
            autocomplete_timeout: value.autocomplete_timeout,
            columns: value.columns,
        }
    }
}

impl From<crate::datasets::external::gbif::GbifDataProviderDefinition>
    for GbifDataProviderDefinition
{
    fn from(value: crate::datasets::external::gbif::GbifDataProviderDefinition) -> Self {
        GbifDataProviderDefinition {
            r#type: Default::default(),
            name: value.name,
            description: value.description,
            priority: value.priority,
            db_config: value.db_config.into(),
            cache_ttl: value.cache_ttl.map(Into::into),
            autocomplete_timeout: value.autocomplete_timeout,
            columns: value.columns,
        }
    }
}

#[type_tag(value = "GfbioAbcd")]
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct GfbioAbcdDataProviderDefinition {
    pub name: String,
    pub description: String,
    pub priority: Option<i16>,
    pub db_config: DatabaseConnectionConfig,
    #[serde(default)]
    pub cache_ttl: Option<CacheTtlSeconds>,
}

impl From<GfbioAbcdDataProviderDefinition>
    for crate::datasets::external::gfbio_abcd::GfbioAbcdDataProviderDefinition
{
    fn from(value: GfbioAbcdDataProviderDefinition) -> Self {
        crate::datasets::external::gfbio_abcd::GfbioAbcdDataProviderDefinition {
            name: value.name,
            description: value.description,
            priority: value.priority,
            db_config: value.db_config.into(),
            cache_ttl: value.cache_ttl.map(Into::into),
        }
    }
}

impl From<crate::datasets::external::gfbio_abcd::GfbioAbcdDataProviderDefinition>
    for GfbioAbcdDataProviderDefinition
{
    fn from(value: crate::datasets::external::gfbio_abcd::GfbioAbcdDataProviderDefinition) -> Self {
        GfbioAbcdDataProviderDefinition {
            r#type: Default::default(),
            name: value.name,
            description: value.description,
            priority: value.priority,
            db_config: value.db_config.into(),
            cache_ttl: value.cache_ttl.map(Into::into),
        }
    }
}

#[type_tag(value = "GfbioCollections")]
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct GfbioCollectionsDataProviderDefinition {
    pub name: String,
    pub description: String,
    pub priority: Option<i16>,
    pub collection_api_url: Url,
    pub collection_api_auth_token: String,
    pub abcd_db_config: DatabaseConnectionConfig,
    pub pangaea_url: Url,
    #[serde(default)]
    pub cache_ttl: Option<CacheTtlSeconds>,
}

impl From<GfbioCollectionsDataProviderDefinition>
    for crate::datasets::external::gfbio_collections::GfbioCollectionsDataProviderDefinition
{
    fn from(value: GfbioCollectionsDataProviderDefinition) -> Self {
        crate::datasets::external::gfbio_collections::GfbioCollectionsDataProviderDefinition {
            name: value.name,
            description: value.description,
            priority: value.priority,
            collection_api_url: value.collection_api_url,
            collection_api_auth_token: value.collection_api_auth_token,
            abcd_db_config: value.abcd_db_config.into(),
            pangaea_url: value.pangaea_url,
            cache_ttl: value.cache_ttl.map(Into::into),
        }
    }
}

impl From<crate::datasets::external::gfbio_collections::GfbioCollectionsDataProviderDefinition>
    for GfbioCollectionsDataProviderDefinition
{
    fn from(
        value: crate::datasets::external::gfbio_collections::GfbioCollectionsDataProviderDefinition,
    ) -> Self {
        GfbioCollectionsDataProviderDefinition {
            r#type: Default::default(),
            name: value.name,
            description: value.description,
            priority: value.priority,
            collection_api_url: value.collection_api_url,
            collection_api_auth_token: value.collection_api_auth_token,
            abcd_db_config: value.abcd_db_config.into(),
            pangaea_url: value.pangaea_url,
            cache_ttl: value.cache_ttl.map(Into::into),
        }
    }
}

#[type_tag(value = "SentinelS2L2ACogs")]
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SentinelS2L2ACogsProviderDefinition {
    pub name: String,
    pub id: DataProviderId,
    pub description: String,
    pub priority: Option<i16>,
    pub api_url: String,
    #[serde(default)]
    pub stac_api_retries: StacApiRetries,
    #[serde(default)]
    pub gdal_retries: usize,
    #[serde(default)]
    pub cache_ttl: Option<CacheTtlSeconds>,
    #[serde(default)]
    pub query_buffer: StacQueryBuffer,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, ToSchema, Default)]
#[serde(rename_all = "camelCase")]
pub struct StacApiRetries {
    pub number_of_retries: usize,
    pub initial_delay_ms: u64,
    pub exponential_backoff_factor: f64,
}

impl From<StacApiRetries> for crate::datasets::external::sentinel_s2_l2a_cogs::StacApiRetries {
    fn from(value: StacApiRetries) -> Self {
        crate::datasets::external::sentinel_s2_l2a_cogs::StacApiRetries {
            number_of_retries: value.number_of_retries,
            initial_delay_ms: value.initial_delay_ms,
            exponential_backoff_factor: value.exponential_backoff_factor,
        }
    }
}

impl From<crate::datasets::external::sentinel_s2_l2a_cogs::StacApiRetries> for StacApiRetries {
    fn from(value: crate::datasets::external::sentinel_s2_l2a_cogs::StacApiRetries) -> Self {
        StacApiRetries {
            number_of_retries: value.number_of_retries,
            initial_delay_ms: value.initial_delay_ms,
            exponential_backoff_factor: value.exponential_backoff_factor,
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, ToSchema, Default)]
#[serde(rename_all = "camelCase")]
/// A struct that represents buffers to apply to stac requests
pub struct StacQueryBuffer {
    pub start_seconds: i64,
    pub end_seconds: i64,
    // TODO: add also spatial buffers?
}

impl From<StacQueryBuffer> for crate::datasets::external::sentinel_s2_l2a_cogs::StacQueryBuffer {
    fn from(value: StacQueryBuffer) -> Self {
        crate::datasets::external::sentinel_s2_l2a_cogs::StacQueryBuffer {
            start_seconds: value.start_seconds,
            end_seconds: value.end_seconds,
        }
    }
}

impl From<crate::datasets::external::sentinel_s2_l2a_cogs::StacQueryBuffer> for StacQueryBuffer {
    fn from(value: crate::datasets::external::sentinel_s2_l2a_cogs::StacQueryBuffer) -> Self {
        StacQueryBuffer {
            start_seconds: value.start_seconds,
            end_seconds: value.end_seconds,
        }
    }
}

impl From<usize> for GdalRetries {
    fn from(value: usize) -> Self {
        GdalRetries {
            number_of_retries: value,
        }
    }
}

impl From<GdalRetries> for usize {
    fn from(value: GdalRetries) -> Self {
        value.number_of_retries
    }
}

impl From<SentinelS2L2ACogsProviderDefinition>
    for crate::datasets::external::sentinel_s2_l2a_cogs::SentinelS2L2ACogsProviderDefinition
{
    fn from(value: SentinelS2L2ACogsProviderDefinition) -> Self {
        crate::datasets::external::sentinel_s2_l2a_cogs::SentinelS2L2ACogsProviderDefinition {
            name: value.name,
            id: value.id.into(),
            description: value.description,
            priority: value.priority,
            api_url: value.api_url,
            stac_api_retries: value.stac_api_retries.into(),
            gdal_retries: value.gdal_retries.into(),
            cache_ttl: value.cache_ttl.map(Into::into),
            query_buffer: value.query_buffer.into(),
        }
    }
}

impl From<crate::datasets::external::sentinel_s2_l2a_cogs::SentinelS2L2ACogsProviderDefinition>
    for SentinelS2L2ACogsProviderDefinition
{
    fn from(
        value: crate::datasets::external::sentinel_s2_l2a_cogs::SentinelS2L2ACogsProviderDefinition,
    ) -> Self {
        SentinelS2L2ACogsProviderDefinition {
            r#type: Default::default(),
            name: value.name,
            id: value.id.into(),
            description: value.description,
            priority: value.priority,
            api_url: value.api_url,
            stac_api_retries: value.stac_api_retries.into(),
            gdal_retries: value.gdal_retries.into(),
            cache_ttl: value.cache_ttl.map(Into::into),
            query_buffer: value.query_buffer.into(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StacProviderS3Config {
    pub endpoint: String,
    pub access_key: Option<Secret<String>>,
    pub secret_key: Option<Secret<String>>,
}

impl From<StacProviderS3Config> for crate::datasets::external::stac::StacProviderS3Config {
    fn from(value: StacProviderS3Config) -> Self {
        Self {
            endpoint: value.endpoint,
            access_key: value.access_key.map(|v| v.0),
            secret_key: value.secret_key.map(|v| v.0),
        }
    }
}

impl From<crate::datasets::external::stac::StacProviderS3Config> for StacProviderS3Config {
    fn from(value: crate::datasets::external::stac::StacProviderS3Config) -> Self {
        Self {
            endpoint: value.endpoint,
            access_key: value.access_key.map(Secret),
            secret_key: value.secret_key.map(Secret),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StacProviderAuthentication {
    pub endpoint: String,
    pub client_id: String,
    pub username: String,
    pub password: Secret<String>,
}

impl From<StacProviderAuthentication>
    for crate::datasets::external::stac::StacProviderAuthentication
{
    fn from(value: StacProviderAuthentication) -> Self {
        Self {
            endpoint: value.endpoint,
            client_id: value.client_id,
            username: value.username,
            password: value.password.0,
        }
    }
}

impl From<crate::datasets::external::stac::StacProviderAuthentication>
    for StacProviderAuthentication
{
    fn from(value: crate::datasets::external::stac::StacProviderAuthentication) -> Self {
        Self {
            endpoint: value.endpoint,
            client_id: value.client_id,
            username: value.username,
            password: Secret(value.password),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StacAssetBand {
    pub asset_title: String,
    pub band_name: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StacProviderDatasetBand {
    /// The band inside the STAC asset that this dataset band reads from
    /// (addressing: which asset file + which raster channel within it).
    pub asset_band: StacAssetBand,
    /// The band descriptor of the resulting geo engine dataset layer.
    pub band_descriptor: crate::api::model::operators::RasterBandDescriptor,
    /// Coarser assets with the same band, finest first.
    ///
    /// When the source reads an overview level, it reads the coarsest of these
    /// assets whose factor is not larger than the overview level, so it
    /// transfers less data.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub coarser_assets: Vec<StacCoarserAsset>,
}

/// A coarser asset that holds the same band as a dataset band, e.g. the 60 m
/// file of a band whose dataset has a resolution of 10 m.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StacCoarserAsset {
    /// How many times coarser than the dataset's resolution the asset's pixels
    /// are, in both axes, e.g. 6 for 60 m files of a 10 m dataset. At least 2,
    /// and increasing within a band.
    #[schema(value_type = u32, minimum = 2)]
    pub factor: std::num::NonZeroU32,
    /// The band inside the coarser asset.
    pub asset_band: StacAssetBand,
}

impl From<StacCoarserAsset> for crate::datasets::external::stac::StacCoarserAsset {
    fn from(value: StacCoarserAsset) -> Self {
        Self {
            factor: value.factor,
            asset_band: value.asset_band.into(),
        }
    }
}

impl From<crate::datasets::external::stac::StacCoarserAsset> for StacCoarserAsset {
    fn from(value: crate::datasets::external::stac::StacCoarserAsset) -> Self {
        Self {
            factor: value.factor,
            asset_band: value.asset_band.into(),
        }
    }
}

impl From<StacAssetBand> for crate::datasets::external::stac::StacAssetBand {
    fn from(value: StacAssetBand) -> Self {
        Self {
            asset_title: value.asset_title,
            band_name: value.band_name,
        }
    }
}

impl From<crate::datasets::external::stac::StacAssetBand> for StacAssetBand {
    fn from(value: crate::datasets::external::stac::StacAssetBand) -> Self {
        Self {
            asset_title: value.asset_title,
            band_name: value.band_name,
        }
    }
}

impl From<StacProviderDatasetBand> for crate::datasets::external::stac::StacProviderDatasetBand {
    fn from(value: StacProviderDatasetBand) -> Self {
        Self {
            asset_band: value.asset_band.into(),
            band_descriptor: value.band_descriptor.into(),
            coarser_assets: value.coarser_assets.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<crate::datasets::external::stac::StacProviderDatasetBand> for StacProviderDatasetBand {
    fn from(value: crate::datasets::external::stac::StacProviderDatasetBand) -> Self {
        Self {
            asset_band: value.asset_band.into(),
            band_descriptor: value.band_descriptor.into(),
            coarser_assets: value.coarser_assets.into_iter().map(Into::into).collect(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StacProviderDataset {
    pub name: String,
    pub description: String,
    pub data_type: RasterDataType,
    pub resolution: SpatialResolution,
    #[schema(value_type = String)]
    pub projection: SpatialReference,
    pub spatial_grid: SpatialGridDescriptor,
    pub bands: Vec<StacProviderDatasetBand>,
}

impl From<StacProviderDataset> for crate::datasets::external::stac::StacProviderDataset {
    fn from(value: StacProviderDataset) -> Self {
        Self {
            name: value.name,
            description: value.description,
            data_type: value.data_type.into(),
            resolution: value.resolution.into(),
            projection: value.projection.into(),
            spatial_grid: value.spatial_grid.into(),
            bands: value.bands.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<crate::datasets::external::stac::StacProviderDataset> for StacProviderDataset {
    fn from(value: crate::datasets::external::stac::StacProviderDataset) -> Self {
        Self {
            name: value.name,
            description: value.description,
            data_type: value.data_type.into(),
            resolution: value.resolution.into(),
            projection: value.projection.into(),
            spatial_grid: value.spatial_grid.into(),
            bands: value.bands.into_iter().map(Into::into).collect(),
        }
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StacTimeStep {
    pub granularity: TimeGranularity,
    pub value: u32,
}

impl From<StacTimeStep> for geoengine_datatypes::primitives::TimeStep {
    fn from(value: StacTimeStep) -> Self {
        Self {
            granularity: value.granularity.into(),
            step: value.value,
        }
    }
}

impl From<geoengine_datatypes::primitives::TimeStep> for StacTimeStep {
    fn from(value: geoengine_datatypes::primitives::TimeStep) -> Self {
        Self {
            granularity: value.granularity.into(),
            value: value.step,
        }
    }
}

#[type_tag(value = "StacProviderDefinition")]
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StacDataProviderDefinition {
    pub name: String,
    pub id: DataProviderId,
    pub description: String,
    pub priority: Option<i16>,
    pub api_url: String,
    pub collection_name: String,
    pub s3_config: Option<StacProviderS3Config>,
    pub authentication: Option<StacProviderAuthentication>,
    pub time_dimension: TimeDimension,
    pub datasets: Vec<StacProviderDataset>,
    /// Timeout in seconds for outgoing STAC API HTTP requests.
    #[serde(default = "default_query_timeout")]
    pub query_timeout_secs: i64,
    #[serde(default = "default_page_limit")]
    pub page_limit: i64,
    /// Optional output cache lifetime; omitted values use the global cache default.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cache_ttl_secs: Option<CacheTtlSeconds>,
    /// Target number of square search cells per dataset CRS projected area of use; omitted values use 512.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stac_grid: Option<StacGrid>,
    /// STAC searches one loading info request runs in parallel; omitted values use 8.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_concurrent_cell_searches: Option<i32>,
    /// Whether the STAC server has the `datetime_frequency` aggregation and answers in the bucket
    /// size it is asked for with `datetime_frequency_interval` (e.g. CODE-DE; Earth Search and the
    /// Copernicus Data Space cannot).
    ///
    /// If set, the availability of a calendar comes from one aggregation over the view per chunk
    /// of time steps, at any zoom, instead of one search per grid cell and page, which is much
    /// faster. Days without items are stored as empty for the grid cells inside the view, so
    /// their map tiles need no search. Map tiles and the boxes of a date on the map still search.
    /// Omitted values do not use it.
    ///
    /// The aggregation counts an item only in the time step of its start. Do not set it for a
    /// source whose items are longer than a time step, like composites of ten days on daily steps:
    /// their later steps would read as empty, so such an item is answered with an error. A shorter
    /// item that crosses the border of a step, like an orbit pass over midnight, is not rejected:
    /// its part in the later step can read as empty.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub datetime_frequency_aggregation: Option<bool>,
    /// The time of the datasets. Omitted values come from the temporal extent of the collection,
    /// so this is only needed where that is missing or wrong. Apps use it to ask no dates before
    /// the data starts.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time_bounds: Option<TimeInterval>,
    /// Which item time decides the layer time steps an item belongs to; omitted values use
    /// `datetime`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub item_time: Option<StacItemTime>,
    /// Asset file headers one STAC search reads in parallel to complete grid metadata the STAC
    /// items lack, as for `NetCDF` assets; omitted values use 8.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<u16>, minimum = 1, maximum = 65_535)]
    pub max_concurrent_asset_probes: Option<std::num::NonZeroU16>,
}

/// Which time of a STAC item decides the layer time steps it belongs to.
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub enum StacItemTime {
    /// The item `datetime`, snapped to the time step that contains it.
    Datetime,
    /// The item's `start_datetime`/`end_datetime` range: the item belongs to every time step it
    /// overlaps, as composites over several days do. Items without a range use their `datetime`.
    Range,
}

impl From<StacItemTime> for crate::datasets::external::stac::StacItemTime {
    fn from(value: StacItemTime) -> Self {
        match value {
            StacItemTime::Datetime => Self::Datetime,
            StacItemTime::Range => Self::Range,
        }
    }
}

impl From<crate::datasets::external::stac::StacItemTime> for StacItemTime {
    fn from(value: crate::datasets::external::stac::StacItemTime) -> Self {
        match value {
            crate::datasets::external::stac::StacItemTime::Datetime => Self::Datetime,
            crate::datasets::external::stac::StacItemTime::Range => Self::Range,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StacGrid {
    /// Target number of square cells; actual count may differ due to square geometry.
    // TODO: find better default value
    #[schema(default = 512, minimum = 1, maximum = 2_147_483_647)]
    pub target_number_of_cells: i32,
}

fn default_query_timeout() -> i64 {
    60
}

fn default_page_limit() -> i64 {
    100
}

impl From<StacDataProviderDefinition>
    for crate::datasets::external::stac::StacDataProviderDefinition
{
    fn from(value: StacDataProviderDefinition) -> Self {
        crate::datasets::external::stac::StacDataProviderDefinition {
            name: value.name,
            id: value.id.into(),
            description: value.description,
            priority: value.priority,
            api_url: value.api_url,
            collection_name: value.collection_name,
            s3_config: value.s3_config.map(Into::into),
            authentication: value.authentication.map(Into::into),
            time_dimension: value.time_dimension.into(),
            datasets: value.datasets.into_iter().map(Into::into).collect(),
            page_limit: value.page_limit,
            query_timeout_secs: value.query_timeout_secs,
            cache_ttl_secs: value.cache_ttl_secs.map(Into::into),
            stac_grid: value.stac_grid.map(Into::into),
            max_concurrent_cell_searches: value.max_concurrent_cell_searches,
            datetime_frequency_aggregation: value.datetime_frequency_aggregation,
            time_bounds: value.time_bounds.map(Into::into),
            item_time: value.item_time.map(Into::into),
            max_concurrent_asset_probes: value
                .max_concurrent_asset_probes
                .map(|limit| i32::from(limit.get())),
        }
    }
}

impl From<crate::datasets::external::stac::StacDataProviderDefinition>
    for StacDataProviderDefinition
{
    fn from(value: crate::datasets::external::stac::StacDataProviderDefinition) -> Self {
        StacDataProviderDefinition {
            r#type: Default::default(),
            name: value.name,
            id: value.id.into(),
            description: value.description,
            priority: value.priority,
            api_url: value.api_url,
            collection_name: value.collection_name,
            s3_config: value.s3_config.map(Into::into),
            authentication: value.authentication.map(Into::into),
            time_dimension: value.time_dimension.into(),
            datasets: value.datasets.into_iter().map(Into::into).collect(),
            page_limit: value.page_limit,
            query_timeout_secs: value.query_timeout_secs,
            cache_ttl_secs: value.cache_ttl_secs.map(Into::into),
            stac_grid: value.stac_grid.map(Into::into),
            max_concurrent_cell_searches: value.max_concurrent_cell_searches,
            datetime_frequency_aggregation: value.datetime_frequency_aggregation,
            time_bounds: value.time_bounds.map(Into::into),
            item_time: value.item_time.map(Into::into),
            // the database stores a positive `int`, which providers validate
            max_concurrent_asset_probes: value
                .max_concurrent_asset_probes
                .and_then(|limit| u16::try_from(limit).ok())
                .and_then(std::num::NonZeroU16::new),
        }
    }
}

impl From<StacGrid> for crate::datasets::external::stac::StacGrid {
    fn from(value: StacGrid) -> Self {
        Self {
            target_number_of_cells: value.target_number_of_cells,
        }
    }
}

impl From<crate::datasets::external::stac::StacGrid> for StacGrid {
    fn from(value: crate::datasets::external::stac::StacGrid) -> Self {
        Self {
            target_number_of_cells: value.target_number_of_cells,
        }
    }
}

#[type_tag(value = "DatasetLayerListing")]
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DatasetLayerListingProviderDefinition {
    pub id: DataProviderId,
    pub name: String,
    pub description: String,
    pub priority: Option<i16>,
    pub collections: Vec<DatasetLayerListingCollection>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
pub struct DatasetLayerListingCollection {
    pub name: String,
    pub description: String,
    pub tags: Vec<String>,
}

impl From<DatasetLayerListingCollection>
    for crate::datasets::dataset_listing_provider::DatasetLayerListingCollection
{
    fn from(value: DatasetLayerListingCollection) -> Self {
        crate::datasets::dataset_listing_provider::DatasetLayerListingCollection {
            name: value.name,
            description: value.description,
            tags: value.tags,
        }
    }
}

impl From<crate::datasets::dataset_listing_provider::DatasetLayerListingCollection>
    for DatasetLayerListingCollection
{
    fn from(
        value: crate::datasets::dataset_listing_provider::DatasetLayerListingCollection,
    ) -> Self {
        DatasetLayerListingCollection {
            name: value.name,
            description: value.description,
            tags: value.tags,
        }
    }
}

impl From<DatasetLayerListingProviderDefinition>
    for crate::datasets::dataset_listing_provider::DatasetLayerListingProviderDefinition
{
    fn from(value: DatasetLayerListingProviderDefinition) -> Self {
        crate::datasets::dataset_listing_provider::DatasetLayerListingProviderDefinition {
            id: value.id.into(),
            name: value.name,
            description: value.description,
            priority: value.priority,
            collections: value.collections.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<crate::datasets::dataset_listing_provider::DatasetLayerListingProviderDefinition>
    for DatasetLayerListingProviderDefinition
{
    fn from(
        value: crate::datasets::dataset_listing_provider::DatasetLayerListingProviderDefinition,
    ) -> Self {
        DatasetLayerListingProviderDefinition {
            r#type: Default::default(),
            id: value.id.into(),
            name: value.name,
            description: value.description,
            priority: value.priority,
            collections: value.collections.into_iter().map(Into::into).collect(),
        }
    }
}

#[type_tag(value = "WildLIVE!")]
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct WildliveDataConnectorDefinition {
    pub id: DataProviderId,
    pub name: String,
    pub description: String,
    pub user: Option<String>,
    pub refresh_token: Option<Secret<String>>,
    pub expiry_date: Option<DateTime>,
    pub priority: Option<i16>,
}

impl From<WildliveDataConnectorDefinition>
    for crate::datasets::external::WildliveDataConnectorDefinition
{
    fn from(value: WildliveDataConnectorDefinition) -> Self {
        crate::datasets::external::WildliveDataConnectorDefinition {
            id: value.id.into(),
            name: value.name,
            description: value.description,
            auth: value.refresh_token.map(|t| WildliveDataConnectorAuth {
                user: value.user.unwrap_or_else(|| "<unknown user>".to_string()),
                refresh_token: Secret::new(RefreshToken::new(t.0)),
                expiry_date: value.expiry_date.unwrap_or_else(DateTime::now),
            }),
            priority: value.priority,
        }
    }
}

impl From<crate::datasets::external::WildliveDataConnectorDefinition>
    for WildliveDataConnectorDefinition
{
    fn from(value: crate::datasets::external::WildliveDataConnectorDefinition) -> Self {
        let (user, refresh_token, expiry_date) = match value.auth {
            Some(auth) => (
                Some(auth.user),
                Some(Secret::new(
                    auth.refresh_token.into_inner().into_inner().into_secret(),
                )),
                Some(auth.expiry_date),
            ),
            _ => (None, None, None),
        };

        WildliveDataConnectorDefinition {
            r#type: Default::default(),
            id: value.id.into(),
            name: value.name,
            description: value.description,
            user,
            refresh_token,
            expiry_date,
            priority: value.priority,
        }
    }
}

#[derive(PartialEq, Debug, Serialize, Deserialize, Clone, ToSchema)]
#[expect(clippy::enum_variant_names, reason = "TODO: think about better names")]
#[schema(discriminator = "type")]
#[serde(untagged)]
pub enum TypedDataProviderDefinition {
    CopernicusDataspaceDataProviderDefinition(CopernicusDataspaceDataProviderDefinition),
    DatasetLayerListingProviderDefinition(DatasetLayerListingProviderDefinition),
    EbvPortalDataProviderDefinition(EbvPortalDataProviderDefinition),
    EdrDataProviderDefinition(EdrDataProviderDefinition),
    GbifDataProviderDefinition(GbifDataProviderDefinition),
    GfbioAbcdDataProviderDefinition(GfbioAbcdDataProviderDefinition),
    GfbioCollectionsDataProviderDefinition(GfbioCollectionsDataProviderDefinition),
    NetCdfCfDataProviderDefinition(NetCdfCfDataProviderDefinition),
    PangaeaDataProviderDefinition(PangaeaDataProviderDefinition),
    SentinelS2L2ACogsProviderDefinition(SentinelS2L2ACogsProviderDefinition),
    StacDataProviderDefinition(StacDataProviderDefinition),
    WildliveDataConnectorDefinition(WildliveDataConnectorDefinition),
}

impl From<TypedDataProviderDefinition> for crate::layers::external::TypedDataProviderDefinition {
    fn from(value: TypedDataProviderDefinition) -> Self {
        match value {
            TypedDataProviderDefinition::CopernicusDataspaceDataProviderDefinition(def) => crate::layers::external::TypedDataProviderDefinition::CopernicusDataspaceDataProviderDefinition(def.into()),
            TypedDataProviderDefinition::DatasetLayerListingProviderDefinition(def) => crate::layers::external::TypedDataProviderDefinition::DatasetLayerListingProviderDefinition(def.into()),
            TypedDataProviderDefinition::EbvPortalDataProviderDefinition(def) => crate::layers::external::TypedDataProviderDefinition::EbvPortalDataProviderDefinition(def.into()),
            TypedDataProviderDefinition::EdrDataProviderDefinition(def) => crate::layers::external::TypedDataProviderDefinition::EdrDataProviderDefinition(def.into()),
            TypedDataProviderDefinition::GbifDataProviderDefinition(def) => crate::layers::external::TypedDataProviderDefinition::GbifDataProviderDefinition(def.into()),
            TypedDataProviderDefinition::GfbioAbcdDataProviderDefinition(def) => crate::layers::external::TypedDataProviderDefinition::GfbioAbcdDataProviderDefinition(def.into()),
            TypedDataProviderDefinition::GfbioCollectionsDataProviderDefinition(def) => crate::layers::external::TypedDataProviderDefinition::GfbioCollectionsDataProviderDefinition(def.into()),
            TypedDataProviderDefinition::NetCdfCfDataProviderDefinition(def) => crate::layers::external::TypedDataProviderDefinition::NetCdfCfDataProviderDefinition(def.into()),
            TypedDataProviderDefinition::PangaeaDataProviderDefinition(def) => crate::layers::external::TypedDataProviderDefinition::PangaeaDataProviderDefinition(def.into()),
            TypedDataProviderDefinition::SentinelS2L2ACogsProviderDefinition(def) => crate::layers::external::TypedDataProviderDefinition::SentinelS2L2ACogsProviderDefinition(def.into()),
            TypedDataProviderDefinition::StacDataProviderDefinition(def) => crate::layers::external::TypedDataProviderDefinition::StacDataProviderDefinition(def.into()),
            TypedDataProviderDefinition::WildliveDataConnectorDefinition(def) => crate::layers::external::TypedDataProviderDefinition::WildliveDataConnectorDefinition(def.into()),
        }
    }
}

impl From<crate::layers::external::TypedDataProviderDefinition> for TypedDataProviderDefinition {
    fn from(value: crate::layers::external::TypedDataProviderDefinition) -> Self {
        match value {
            crate::layers::external::TypedDataProviderDefinition::CopernicusDataspaceDataProviderDefinition(def) => TypedDataProviderDefinition::CopernicusDataspaceDataProviderDefinition(def.into()),
            crate::layers::external::TypedDataProviderDefinition::DatasetLayerListingProviderDefinition(def) => TypedDataProviderDefinition::DatasetLayerListingProviderDefinition(def.into()),
            crate::layers::external::TypedDataProviderDefinition::EbvPortalDataProviderDefinition(def) => TypedDataProviderDefinition::EbvPortalDataProviderDefinition(def.into()),
            crate::layers::external::TypedDataProviderDefinition::EdrDataProviderDefinition(def) => TypedDataProviderDefinition::EdrDataProviderDefinition(def.into()),
            crate::layers::external::TypedDataProviderDefinition::GbifDataProviderDefinition(def) => TypedDataProviderDefinition::GbifDataProviderDefinition(def.into()),
            crate::layers::external::TypedDataProviderDefinition::GfbioAbcdDataProviderDefinition(def) => TypedDataProviderDefinition::GfbioAbcdDataProviderDefinition(def.into()),
            crate::layers::external::TypedDataProviderDefinition::GfbioCollectionsDataProviderDefinition(def) => TypedDataProviderDefinition::GfbioCollectionsDataProviderDefinition(def.into()),
            crate::layers::external::TypedDataProviderDefinition::NetCdfCfDataProviderDefinition(def) => TypedDataProviderDefinition::NetCdfCfDataProviderDefinition(def.into()),
            crate::layers::external::TypedDataProviderDefinition::PangaeaDataProviderDefinition(def) => TypedDataProviderDefinition::PangaeaDataProviderDefinition(def.into()),
            crate::layers::external::TypedDataProviderDefinition::SentinelS2L2ACogsProviderDefinition(def) => TypedDataProviderDefinition::SentinelS2L2ACogsProviderDefinition(def.into()),
            crate::layers::external::TypedDataProviderDefinition::StacDataProviderDefinition(def) => TypedDataProviderDefinition::StacDataProviderDefinition(def.into()),
            crate::layers::external::TypedDataProviderDefinition::WildliveDataConnectorDefinition(def) => TypedDataProviderDefinition::WildliveDataConnectorDefinition(def.into()),
        }
    }
}

impl From<&Volume> for crate::datasets::upload::Volume {
    fn from(value: &Volume) -> Self {
        Self {
            name: VolumeName(value.name.clone()),
            path: value.path.as_ref().map_or_else(PathBuf::new, PathBuf::from),
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone, ToSchema, Validate)]
#[serde(rename_all = "camelCase")]
pub struct Dataset {
    pub id: DatasetId,
    pub name: DatasetName,
    pub display_name: String,
    pub description: String,
    pub result_descriptor: TypedResultDescriptor,
    pub source_operator: String,
    pub symbology: Option<Symbology>,
    pub provenance: Option<Vec<Provenance>>,
    pub tags: Option<Vec<String>>,
    pub data_path: Option<DataPath>,
}

impl From<Dataset> for crate::datasets::storage::Dataset {
    fn from(value: Dataset) -> Self {
        crate::datasets::storage::Dataset {
            id: value.id.into(),
            name: value.name,
            display_name: value.display_name,
            description: value.description,
            result_descriptor: value.result_descriptor.into(),
            source_operator: value.source_operator,
            symbology: value.symbology,
            provenance: value
                .provenance
                .map(|v| v.into_iter().map(Into::into).collect::<Vec<_>>()),
            tags: value.tags,
            data_path: value.data_path,
        }
    }
}

impl From<crate::datasets::storage::Dataset> for Dataset {
    fn from(value: crate::datasets::storage::Dataset) -> Self {
        Dataset {
            id: value.id.into(),
            name: value.name,
            display_name: value.display_name,
            description: value.description,
            result_descriptor: value.result_descriptor.into(),
            source_operator: value.source_operator,
            symbology: value.symbology,
            provenance: value
                .provenance
                .map(|v| v.into_iter().map(Into::into).collect::<Vec<_>>()),
            tags: value.tags,
            data_path: value.data_path,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MlModel {
    pub name: MlModelName,
    pub display_name: String,
    pub description: String,
    pub upload: UploadId,
    pub metadata: MlModelMetadata,
    pub file_name: String,
}

impl From<MlModel> for crate::machine_learning::MlModel {
    fn from(value: MlModel) -> Self {
        crate::machine_learning::MlModel {
            name: value.name.into(),
            display_name: value.display_name,
            description: value.description,
            upload: value.upload,
            metadata: value.metadata.into(),
            file_name: value.file_name,
        }
    }
}

impl From<crate::machine_learning::MlModel> for MlModel {
    fn from(value: crate::machine_learning::MlModel) -> Self {
        MlModel {
            name: value.name.into(),
            display_name: value.display_name,
            description: value.description,
            upload: value.upload,
            metadata: value.metadata.into(),
            file_name: value.file_name,
        }
    }
}

/// The `x-computation-id` header of a response.
impl axum::response::IntoResponseParts for ComputationId {
    type Error = std::convert::Infallible;

    fn into_response_parts(
        self,
        mut response: axum::response::ResponseParts,
    ) -> std::result::Result<axum::response::ResponseParts, Self::Error> {
        response.headers_mut().insert(
            "x-computation-id",
            axum::http::HeaderValue::from_str(&self.to_string())
                .expect("an identifier is always a valid header value"),
        );
        Ok(response)
    }
}

/// parameter for the dataset from processing graph handler (body)
#[derive(Clone, Debug, Deserialize, Serialize, ToSchema)]
#[schema(example = json!({"name": "foo", "displayName": "a new dataset", "description": null, "query": {"spatialBounds": {"upperLeftCoordinate": {"x": -10.0, "y": 80.0}, "lowerRightCoordinate": {"x": 50.0, "y": 20.0}}, "timeInterval": {"start": 1_388_534_400_000_i64, "end": 1_388_534_401_000_i64}}}))]
#[serde(rename_all = "camelCase")]
pub struct RasterDatasetFromProcessingGraph {
    pub name: Option<DatasetName>,
    pub display_name: String,
    pub description: Option<String>,
    pub query: RasterToDatasetQueryRectangle,
    #[schema(default = default_as_cog)]
    #[serde(default = "default_as_cog")]
    pub as_cog: bool,
}

/// By default, we set [`RasterDatasetFromProcessingGraph::as_cog`] to true to produce cloud-optmized `GeoTiff`s.
#[inline]
const fn default_as_cog() -> bool {
    true
}

impl From<RasterDatasetFromProcessingGraph> for crate::datasets::RasterDatasetFromProcessingGraph {
    fn from(value: RasterDatasetFromProcessingGraph) -> Self {
        Self {
            name: value.name,
            display_name: value.display_name,
            description: value.description,
            query: value.query,
            as_cog: value.as_cog,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, ToSchema)]
pub struct Layer {
    pub id: ProviderLayerId,
    pub name: String,
    pub description: String,
    #[serde(rename = "processingGraph")]
    pub processing_graph: ProcessingGraph,
    pub symbology: Option<Symbology>,
    /// properties, for instance, to be rendered in the UI
    #[serde(default)]
    pub properties: Vec<Property>,
    /// metadata used for loading the data
    #[serde(default)]
    pub metadata: HashMap<String, String>,
}

#[derive(Debug, Serialize, Deserialize, Clone, ToSchema)]
// TODO: validate user input
pub struct AddLayer {
    #[schema(example = "Example Layer")]
    pub name: String,
    #[schema(example = "Example layer description")]
    pub description: String,
    #[serde(rename = "processingGraph")]
    pub processing_graph: ProcessingGraph,
    pub symbology: Option<Symbology>,
    /// properties, for instance, to be rendered in the UI
    #[serde(default)]
    pub properties: Vec<Property>,
    /// metadata used for loading the data
    #[serde(default)]
    pub metadata: HashMap<String, String>,
}

#[derive(Debug, Serialize, Deserialize, Clone, Validate, ToSchema)]
pub struct UpdateLayer {
    #[schema(example = "Example Layer")]
    #[validate(length(min = 1))]
    pub name: String,
    #[schema(example = "Example layer description")]
    pub description: String,
    #[serde(rename = "processingGraph")]
    pub processing_graph: ProcessingGraph,
    #[serde(default)]
    pub symbology: Option<Symbology>,
    /// properties, for instance, to be rendered in the UI
    #[serde(default)]
    pub properties: Vec<Property>,
    /// metadata used for loading the data
    #[serde(default)]
    pub metadata: HashMap<String, String>,
}

#[derive(Debug, Serialize, Deserialize, Clone, ToSchema)]
pub struct LayerDefinition {
    pub id: LayerId,
    pub name: String,
    pub description: String,
    #[serde(rename = "processingGraph")]
    pub processing_graph: ProcessingGraph,
    pub symbology: Option<Symbology>,
    /// properties, for instance, to be rendered in the UI
    #[serde(default)]
    pub properties: Vec<Property>,
    /// metadata used for loading the data
    #[serde(default)]
    pub metadata: HashMap<String, String>,
}

impl TryFrom<Layer> for crate::layers::layer::Layer {
    type Error = Error;

    fn try_from(value: Layer) -> Result<Self, Self::Error> {
        Ok(Self {
            id: value.id,
            name: value.name,
            description: value.description,
            processing_graph: value.processing_graph.try_into().context(error::Api)?,
            symbology: value.symbology,
            properties: value.properties,
            metadata: value.metadata,
        })
    }
}

impl TryFrom<crate::layers::layer::Layer> for Layer {
    type Error = Error;

    fn try_from(value: crate::layers::layer::Layer) -> Result<Self, Self::Error> {
        Ok(Self {
            id: value.id,
            name: value.name,
            description: value.description,
            processing_graph: ProcessingGraph::try_from(&value.processing_graph)
                .context(error::Api)?,
            symbology: value.symbology,
            properties: value.properties,
            metadata: value.metadata,
        })
    }
}

impl TryFrom<AddLayer> for crate::layers::layer::AddLayer {
    type Error = Error;

    fn try_from(value: AddLayer) -> Result<Self, Self::Error> {
        Ok(Self {
            name: value.name,
            description: value.description,
            processing_graph: value.processing_graph.try_into().context(error::Api)?,
            symbology: value.symbology,
            properties: value.properties,
            metadata: value.metadata,
        })
    }
}

impl TryFrom<UpdateLayer> for crate::layers::layer::UpdateLayer {
    type Error = Error;

    fn try_from(value: UpdateLayer) -> Result<Self, Self::Error> {
        Ok(Self {
            name: value.name,
            description: value.description,
            processing_graph: value.processing_graph.try_into().context(error::Api)?,
            symbology: value.symbology,
            properties: value.properties,
            metadata: value.metadata,
        })
    }
}

impl TryFrom<LayerDefinition> for crate::layers::layer::LayerDefinition {
    type Error = Error;

    fn try_from(value: LayerDefinition) -> Result<Self, Self::Error> {
        Ok(Self {
            id: value.id.into(),
            name: value.name,
            description: value.description,
            processing_graph: value.processing_graph.try_into().context(error::Api)?,
            symbology: value.symbology,
            properties: value.properties,
            metadata: value.metadata,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{
        SpatialResolution, StacDataProviderDefinition, StacProviderAuthentication,
        StacProviderS3Config, TypedDataProviderDefinition,
    };
    use crate::api::model::services::{DataPath, SECRET_REPLACEMENT};
    use geoengine_datatypes::test_data;
    use geoengine_datatypes::util::PositiveFiniteF64;
    use std::fs;

    #[test]
    fn it_rejects_external_paths_that_read_local_files() {
        let valid = |path: &str| DataPath::External.validate_file_path(path.as_ref()).is_ok();

        assert!(!valid("/etc/passwd"));
        assert!(!valid("/vsizip//etc/archive.zip/data.nc"));
        assert!(!valid("/vsigzip//etc/data.nc.gz"));
        assert!(!valid("/vsihdfs/file:/etc/passwd"));
        assert!(!valid("/vsicurl/file:///etc/passwd"));
        assert!(!valid("/vsicurl_streaming/FILE:///etc/passwd"));
        assert!(valid("/vsicurl/https://example.invalid/data.nc"));
        assert!(valid("/vsis3/bucket/data.nc"));
    }

    #[test]
    #[allow(clippy::float_cmp)]
    fn stac_fixture_deserializes_to_api_type() {
        let fixture = fs::read_to_string(test_data!("provider_defs_api/stac_sentinel2.json"))
            .expect("failed to read stac fixture");

        let stac_definition: StacDataProviderDefinition = serde_json::from_str(&fixture)
            .expect("stac fixture must deserialize to StacDataProviderDefinition");

        assert_eq!(stac_definition.collection_name, "sentinel-2-l2a");
        assert!(matches!(
            stac_definition.datasets[0].resolution,
            SpatialResolution { x, y } if x == PositiveFiniteF64::new_unchecked(10.) && y == PositiveFiniteF64::new_unchecked(10.)
        ));

        let definition: TypedDataProviderDefinition =
            serde_json::from_str(&fixture).expect("stac fixture must deserialize");

        let TypedDataProviderDefinition::StacDataProviderDefinition(definition) = definition else {
            panic!("fixture must deserialize into StacDataProviderDefinition");
        };

        assert_eq!(definition.collection_name, "sentinel-2-l2a");
        assert!(matches!(
            definition.datasets[0].resolution,
            SpatialResolution { x, y } if x == PositiveFiniteF64::new_unchecked(10.) && y == PositiveFiniteF64::new_unchecked(10.)
        ));
    }

    #[test]
    fn stac_s3_credentials_are_redacted_in_api_conversion() {
        let internal = crate::datasets::external::stac::StacProviderS3Config {
            endpoint: "https://example-s3.local".to_owned(),
            access_key: Some("my-access-key".to_owned()),
            secret_key: Some("my-secret-key".to_owned()),
        };

        let api: StacProviderS3Config = internal.into();

        let api_json = serde_json::to_value(&api).expect("api config must serialize to json");

        assert_eq!(
            api_json,
            serde_json::json!({
                "endpoint":"https://example-s3.local",
                "accessKey": SECRET_REPLACEMENT,
                "secretKey": SECRET_REPLACEMENT
            })
        );
    }

    #[test]
    fn stac_authentication_password_is_redacted_in_api_conversion() {
        let internal = crate::datasets::external::stac::StacProviderAuthentication {
            endpoint: "https://identity.example/token".to_owned(),
            client_id: "code-de3-public".to_owned(),
            username: "test-user".to_owned(),
            password: "test-password".to_owned(),
        };

        let api: StacProviderAuthentication = internal.into();
        let api_json = serde_json::to_value(&api).expect("api config must serialize to json");

        assert_eq!(
            api_json,
            serde_json::json!({
                "endpoint": "https://identity.example/token",
                "clientId": "code-de3-public",
                "username": "test-user",
                "password": SECRET_REPLACEMENT,
            })
        );
    }
}
