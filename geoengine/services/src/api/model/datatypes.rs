use crate::datasets::DatasetName;
use crate::error::{self, Error, Result};
use crate::identifier;
use geoengine_datatypes::operations::image::RgbParams;
use geoengine_datatypes::primitives::{
    AxisAlignedRectangle, MultiLineStringAccess, MultiPointAccess, MultiPolygonAccess,
};
use geoengine_datatypes::raster::GridBounds;
use geoengine_datatypes::util::{NonNanF64, NonZeroFiniteF64, PositiveFiniteF64};
use geoengine_macros::type_tag;
use postgres_types::{FromSql, ToSql};
use serde::de::Error as SerdeError;
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Visitor};
use snafu::ResultExt;
use std::borrow::Cow;
use std::{
    collections::BTreeMap,
    fmt::{Debug, Formatter},
    str::FromStr,
};
use typed_floats::tf64::NonNaN;
use utoipa::{PartialSchema, ToSchema, openapi};

identifier!(DataProviderId);

impl From<DataProviderId> for geoengine_datatypes::dataset::DataProviderId {
    fn from(value: DataProviderId) -> Self {
        Self(value.0)
    }
}

// Identifier for datasets managed by Geo Engine
identifier!(DatasetId);

impl From<DatasetId> for geoengine_datatypes::dataset::DatasetId {
    fn from(value: DatasetId) -> Self {
        Self(value.0)
    }
}

#[derive(Debug, Clone, Hash, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "camelCase", untagged)]
#[schema(discriminator = "type")]
/// The identifier for loadable data. It is used in the source operators to get the loading info (aka parametrization)
/// for accessing the data. Internal data is loaded from datasets, external from `DataProvider`s.
pub enum DataId {
    Internal(InternalDataId),
    External(ExternalDataId),
}

#[type_tag(value = "internal")]
#[derive(Debug, Clone, Hash, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct InternalDataId {
    pub dataset_id: DatasetId,
}

impl DataId {
    pub fn internal(&self) -> Option<DatasetId> {
        if let Self::Internal(internal) = self {
            return Some(internal.dataset_id);
        }
        None
    }

    pub fn external(&self) -> Option<ExternalDataId> {
        if let Self::External(id) = self {
            return Some(id.clone());
        }
        None
    }
}

impl From<DatasetId> for DataId {
    fn from(value: DatasetId) -> Self {
        Self::Internal(InternalDataId {
            r#type: Default::default(),
            dataset_id: value,
        })
    }
}

impl From<ExternalDataId> for DataId {
    fn from(value: ExternalDataId) -> Self {
        Self::External(value)
    }
}

impl From<ExternalDataId> for geoengine_datatypes::dataset::DataId {
    fn from(value: ExternalDataId) -> Self {
        Self::External(value.into())
    }
}

impl From<DatasetId> for geoengine_datatypes::dataset::DataId {
    fn from(value: DatasetId) -> Self {
        Self::Internal {
            dataset_id: value.into(),
        }
    }
}

impl From<ExternalDataId> for geoengine_datatypes::dataset::ExternalDataId {
    fn from(value: ExternalDataId) -> Self {
        Self {
            provider_id: value.provider_id.into(),
            layer_id: value.layer_id.into(),
        }
    }
}

impl From<geoengine_datatypes::dataset::DataId> for DataId {
    fn from(id: geoengine_datatypes::dataset::DataId) -> Self {
        match id {
            geoengine_datatypes::dataset::DataId::Internal { dataset_id } => {
                Self::Internal(InternalDataId {
                    r#type: Default::default(),
                    dataset_id: dataset_id.into(),
                })
            }
            geoengine_datatypes::dataset::DataId::External(external_id) => {
                Self::External(external_id.into())
            }
        }
    }
}

impl From<DataId> for geoengine_datatypes::dataset::DataId {
    fn from(id: DataId) -> Self {
        match id {
            DataId::Internal(internal) => Self::Internal {
                dataset_id: internal.dataset_id.into(),
            },
            DataId::External(external_id) => Self::External(external_id.into()),
        }
    }
}

impl From<&DataId> for geoengine_datatypes::dataset::DataId {
    fn from(id: &DataId) -> Self {
        match id {
            DataId::Internal(internal) => Self::Internal {
                dataset_id: internal.dataset_id.into(),
            },
            DataId::External(external_id) => Self::External(external_id.into()),
        }
    }
}

impl From<geoengine_datatypes::dataset::DatasetId> for DatasetId {
    fn from(id: geoengine_datatypes::dataset::DatasetId) -> Self {
        Self(id.0)
    }
}

impl From<&DatasetId> for geoengine_datatypes::dataset::DatasetId {
    fn from(value: &DatasetId) -> Self {
        Self(value.0)
    }
}

impl From<&ExternalDataId> for geoengine_datatypes::dataset::ExternalDataId {
    fn from(value: &ExternalDataId) -> Self {
        Self {
            provider_id: value.provider_id.into(),
            layer_id: value.layer_id.clone().into(),
        }
    }
}

/// The user-facing identifier for loadable data.
/// It can be resolved into a [`DataId`].
#[derive(Debug, Clone, Hash, Eq, PartialEq, Deserialize, Serialize)]
// TODO: Have separate type once `geoengine_datatypes::dataset::NamedData` is not part of the API anymore.
#[serde(
    from = "geoengine_datatypes::dataset::NamedData",
    into = "geoengine_datatypes::dataset::NamedData"
)]
pub struct NamedData {
    pub namespace: Option<String>,
    pub provider: Option<String>,
    pub name: String,
}

impl NamedData {
    pub fn with_system_name(name: &str) -> Self {
        Self {
            namespace: None,
            provider: None,
            name: name.into(),
        }
    }
}

impl From<geoengine_datatypes::dataset::NamedData> for NamedData {
    fn from(
        geoengine_datatypes::dataset::NamedData {
            namespace,
            provider,
            name,
        }: geoengine_datatypes::dataset::NamedData,
    ) -> Self {
        Self {
            namespace,
            provider,
            name,
        }
    }
}

impl From<&geoengine_datatypes::dataset::NamedData> for NamedData {
    fn from(named_data: &geoengine_datatypes::dataset::NamedData) -> Self {
        Self::from(named_data.clone())
    }
}

impl From<NamedData> for geoengine_datatypes::dataset::NamedData {
    fn from(
        NamedData {
            namespace,
            provider,
            name,
        }: NamedData,
    ) -> Self {
        Self {
            namespace,
            provider,
            name,
        }
    }
}

impl From<&NamedData> for geoengine_datatypes::dataset::NamedData {
    fn from(named_data: &NamedData) -> Self {
        Self::from(named_data.clone())
    }
}

impl From<DatasetName> for NamedData {
    fn from(name: DatasetName) -> Self {
        geoengine_datatypes::dataset::NamedData::from(name).into()
    }
}

impl PartialSchema for NamedData {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::Schema> {
        use utoipa::openapi::schema::{ObjectBuilder, SchemaType, Type};
        ObjectBuilder::new()
            .schema_type(SchemaType::Type(Type::String))
            .into()
    }
}

impl ToSchema for NamedData {}

#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq, Hash, ToSchema, ToSql, FromSql)]
pub struct LayerId(pub String); // TODO: differentiate between internal layer ids (UUID) and external layer ids (String)

impl From<LayerId> for geoengine_datatypes::dataset::LayerId {
    fn from(value: LayerId) -> Self {
        Self(value.0)
    }
}

impl std::fmt::Display for LayerId {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[type_tag(value = "external")]
#[derive(Debug, Clone, Hash, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ExternalDataId {
    pub provider_id: DataProviderId,
    pub layer_id: LayerId,
}

impl From<geoengine_datatypes::dataset::ExternalDataId> for ExternalDataId {
    fn from(id: geoengine_datatypes::dataset::ExternalDataId) -> Self {
        Self {
            r#type: Default::default(),
            provider_id: id.provider_id.into(),
            layer_id: id.layer_id.into(),
        }
    }
}

impl From<geoengine_datatypes::dataset::DataProviderId> for DataProviderId {
    fn from(id: geoengine_datatypes::dataset::DataProviderId) -> Self {
        Self(id.0)
    }
}

impl From<geoengine_datatypes::dataset::LayerId> for LayerId {
    fn from(id: geoengine_datatypes::dataset::LayerId) -> Self {
        Self(id.0)
    }
}

/// A spatial reference authority that is part of a spatial reference definition
#[derive(
    Debug,
    Copy,
    Clone,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
    Hash,
    Serialize,
    Deserialize,
    ToSchema,
    FromSql,
    ToSql,
)]
#[serde(rename_all = "SCREAMING-KEBAB-CASE")]
pub enum SpatialReferenceAuthority {
    Epsg,
    SrOrg,
    Iau2000,
    Esri,
}

impl From<geoengine_datatypes::spatial_reference::SpatialReferenceAuthority>
    for SpatialReferenceAuthority
{
    fn from(value: geoengine_datatypes::spatial_reference::SpatialReferenceAuthority) -> Self {
        match value {
            geoengine_datatypes::spatial_reference::SpatialReferenceAuthority::Epsg => Self::Epsg,
            geoengine_datatypes::spatial_reference::SpatialReferenceAuthority::SrOrg => Self::SrOrg,
            geoengine_datatypes::spatial_reference::SpatialReferenceAuthority::Iau2000 => {
                Self::Iau2000
            }
            geoengine_datatypes::spatial_reference::SpatialReferenceAuthority::Esri => Self::Esri,
        }
    }
}

impl From<SpatialReferenceAuthority>
    for geoengine_datatypes::spatial_reference::SpatialReferenceAuthority
{
    fn from(value: SpatialReferenceAuthority) -> Self {
        match value {
            SpatialReferenceAuthority::Epsg => Self::Epsg,
            SpatialReferenceAuthority::SrOrg => Self::SrOrg,
            SpatialReferenceAuthority::Iau2000 => Self::Iau2000,
            SpatialReferenceAuthority::Esri => Self::Esri,
        }
    }
}

impl FromStr for SpatialReferenceAuthority {
    type Err = error::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s {
            "EPSG" => SpatialReferenceAuthority::Epsg,
            "SR-ORG" => SpatialReferenceAuthority::SrOrg,
            "IAU2000" => SpatialReferenceAuthority::Iau2000,
            "ESRI" => SpatialReferenceAuthority::Esri,
            _ => {
                return Err(error::Error::InvalidSpatialReferenceString {
                    spatial_reference_string: s.into(),
                });
            }
        })
    }
}

impl std::fmt::Display for SpatialReferenceAuthority {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}",
            match self {
                SpatialReferenceAuthority::Epsg => "EPSG",
                SpatialReferenceAuthority::SrOrg => "SR-ORG",
                SpatialReferenceAuthority::Iau2000 => "IAU2000",
                SpatialReferenceAuthority::Esri => "ESRI",
            }
        )
    }
}

/// A spatial reference consists of an authority and a code
#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, FromSql, ToSql)]
pub struct SpatialReference {
    authority: SpatialReferenceAuthority,
    code: u32,
}

impl SpatialReference {
    pub fn proj_string(self) -> Result<String> {
        match self.authority {
            SpatialReferenceAuthority::Epsg | SpatialReferenceAuthority::Iau2000 => {
                Ok(format!("{}:{}", self.authority, self.code))
            }
            // poor-mans integration of Meteosat Second Generation
            SpatialReferenceAuthority::SrOrg if self.code == 81 => Ok("+proj=geos +lon_0=0 +h=35785831 +x_0=0 +y_0=0 +ellps=WGS84 +units=m +no_defs +type=crs".to_owned()),
            SpatialReferenceAuthority::SrOrg | SpatialReferenceAuthority::Esri => {
                Err(error::Error::ProjStringUnresolvable { spatial_ref: self })
                //TODO: we might need to look them up somehow! Best solution would be a registry where we can store user definexd srs strings.
            }
        }
    }

    /// Return the srs-string "authority:code"
    #[allow(clippy::trivially_copy_pass_by_ref)]
    pub fn srs_string(&self) -> String {
        format!("{}:{}", self.authority, self.code)
    }
}

impl From<geoengine_datatypes::spatial_reference::SpatialReference> for SpatialReference {
    fn from(value: geoengine_datatypes::spatial_reference::SpatialReference) -> Self {
        Self {
            authority: (*value.authority()).into(),
            code: value.code(),
        }
    }
}

impl From<SpatialReference> for geoengine_datatypes::spatial_reference::SpatialReference {
    fn from(value: SpatialReference) -> Self {
        geoengine_datatypes::spatial_reference::SpatialReference::new(
            value.authority.into(),
            value.code,
        )
    }
}

impl SpatialReference {
    pub fn new(authority: SpatialReferenceAuthority, code: u32) -> Self {
        Self { authority, code }
    }

    pub fn authority(&self) -> &SpatialReferenceAuthority {
        &self.authority
    }

    pub fn code(self) -> u32 {
        self.code
    }
}

impl FromStr for SpatialReference {
    type Err = error::Error;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mut split = s.split(':');

        match (split.next(), split.next(), split.next()) {
            (Some(authority), Some(code), None) => Ok(Self::new(
                authority.parse()?,
                code.parse::<u32>().context(error::ParseU32)?,
            )),
            _ => Err(error::Error::InvalidSpatialReferenceString {
                spatial_reference_string: s.into(),
            }),
        }
    }
}

impl std::fmt::Display for SpatialReference {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}:{}", self.authority, self.code)
    }
}

impl Serialize for SpatialReference {
    fn serialize<S>(&self, serializer: S) -> Result<<S as Serializer>::Ok, <S as Serializer>::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

/// Helper struct for deserializing a `SpatialReferencce`
struct SpatialReferenceDeserializeVisitor;

impl Visitor<'_> for SpatialReferenceDeserializeVisitor {
    type Value = SpatialReference;

    fn expecting(&self, formatter: &mut Formatter) -> std::fmt::Result {
        formatter.write_str("a spatial reference in the form authority:code")
    }

    fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        v.parse().map_err(serde::de::Error::custom)
    }
}

impl<'de> Deserialize<'de> for SpatialReference {
    fn deserialize<D>(deserializer: D) -> Result<Self, <D as Deserializer<'de>>::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_str(SpatialReferenceDeserializeVisitor)
    }
}

#[derive(Debug, Copy, Clone, Eq, PartialEq, Ord, PartialOrd)]
pub enum SpatialReferenceOption {
    SpatialReference(SpatialReference),
    Unreferenced,
}

impl From<geoengine_datatypes::spatial_reference::SpatialReferenceOption>
    for SpatialReferenceOption
{
    fn from(value: geoengine_datatypes::spatial_reference::SpatialReferenceOption) -> Self {
        match value {
            geoengine_datatypes::spatial_reference::SpatialReferenceOption::SpatialReference(s) => {
                Self::SpatialReference(s.into())
            }
            geoengine_datatypes::spatial_reference::SpatialReferenceOption::Unreferenced => {
                Self::Unreferenced
            }
        }
    }
}

impl From<SpatialReferenceOption>
    for geoengine_datatypes::spatial_reference::SpatialReferenceOption
{
    fn from(value: SpatialReferenceOption) -> Self {
        match value {
            SpatialReferenceOption::SpatialReference(sr) => Self::SpatialReference(sr.into()),
            SpatialReferenceOption::Unreferenced => Self::Unreferenced,
        }
    }
}

impl From<SpatialReference> for SpatialReferenceOption {
    fn from(spatial_reference: SpatialReference) -> Self {
        Self::SpatialReference(spatial_reference)
    }
}

impl std::fmt::Display for SpatialReferenceOption {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SpatialReferenceOption::SpatialReference(p) => write!(f, "{p}"),
            SpatialReferenceOption::Unreferenced => Ok(()),
        }
    }
}

impl Serialize for SpatialReferenceOption {
    fn serialize<S>(&self, serializer: S) -> Result<<S as Serializer>::Ok, <S as Serializer>::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(&self.to_string())
    }
}

/// Helper struct for deserializing a `SpatialReferenceOption`
struct SpatialReferenceOptionDeserializeVisitor;

impl Visitor<'_> for SpatialReferenceOptionDeserializeVisitor {
    type Value = SpatialReferenceOption;

    fn expecting(&self, formatter: &mut Formatter) -> std::fmt::Result {
        formatter.write_str("a spatial reference in the form authority:code")
    }

    fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
    where
        E: serde::de::Error,
    {
        if v.is_empty() {
            return Ok(SpatialReferenceOption::Unreferenced);
        }

        let spatial_reference: SpatialReference = v.parse().map_err(serde::de::Error::custom)?;

        Ok(spatial_reference.into())
    }
}

impl<'de> Deserialize<'de> for SpatialReferenceOption {
    fn deserialize<D>(deserializer: D) -> Result<Self, <D as Deserializer<'de>>::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_str(SpatialReferenceOptionDeserializeVisitor)
    }
}

impl From<Option<SpatialReference>> for SpatialReferenceOption {
    fn from(option: Option<SpatialReference>) -> Self {
        match option {
            Some(p) => SpatialReferenceOption::SpatialReference(p),
            None => SpatialReferenceOption::Unreferenced,
        }
    }
}

impl From<SpatialReferenceOption> for Option<SpatialReference> {
    fn from(option: SpatialReferenceOption) -> Self {
        match option {
            SpatialReferenceOption::SpatialReference(p) => Some(p),
            SpatialReferenceOption::Unreferenced => None,
        }
    }
}

impl ToSql for SpatialReferenceOption {
    fn to_sql(
        &self,
        ty: &postgres_types::Type,
        out: &mut bytes::BytesMut,
    ) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>>
    where
        Self: Sized,
    {
        match self {
            SpatialReferenceOption::SpatialReference(sref) => sref.to_sql(ty, out),
            SpatialReferenceOption::Unreferenced => Ok(postgres_types::IsNull::Yes),
        }
    }

    fn accepts(ty: &postgres_types::Type) -> bool
    where
        Self: Sized,
    {
        <SpatialReference as ToSql>::accepts(ty)
    }

    fn to_sql_checked(
        &self,
        ty: &postgres_types::Type,
        out: &mut bytes::BytesMut,
    ) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        match self {
            SpatialReferenceOption::SpatialReference(sref) => sref.to_sql_checked(ty, out),
            SpatialReferenceOption::Unreferenced => Ok(postgres_types::IsNull::Yes),
        }
    }
}

impl<'a> FromSql<'a> for SpatialReferenceOption {
    fn from_sql(
        ty: &postgres_types::Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(SpatialReferenceOption::SpatialReference(
            SpatialReference::from_sql(ty, raw)?,
        ))
    }

    fn from_sql_null(
        _: &postgres_types::Type,
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(SpatialReferenceOption::Unreferenced)
    }

    fn accepts(ty: &postgres_types::Type) -> bool {
        <SpatialReference as FromSql>::accepts(ty)
    }
}

/// An enum that contains all possible vector data types
#[derive(
    Debug, Ord, PartialOrd, Eq, PartialEq, Hash, Deserialize, Serialize, Copy, Clone, ToSchema,
)]
pub enum VectorDataType {
    Data,
    MultiPoint,
    MultiLineString,
    MultiPolygon,
}

impl From<geoengine_datatypes::collections::VectorDataType> for VectorDataType {
    fn from(value: geoengine_datatypes::collections::VectorDataType) -> Self {
        match value {
            geoengine_datatypes::collections::VectorDataType::Data => Self::Data,
            geoengine_datatypes::collections::VectorDataType::MultiPoint => Self::MultiPoint,
            geoengine_datatypes::collections::VectorDataType::MultiLineString => {
                Self::MultiLineString
            }
            geoengine_datatypes::collections::VectorDataType::MultiPolygon => Self::MultiPolygon,
        }
    }
}

impl From<VectorDataType> for geoengine_datatypes::collections::VectorDataType {
    fn from(value: VectorDataType) -> Self {
        match value {
            VectorDataType::Data => Self::Data,
            VectorDataType::MultiPoint => Self::MultiPoint,
            VectorDataType::MultiLineString => Self::MultiLineString,
            VectorDataType::MultiPolygon => Self::MultiPolygon,
        }
    }
}

#[derive(
    Clone,
    Copy,
    Debug,
    Deserialize,
    PartialEq,
    PartialOrd,
    Serialize,
    Default,
    ToSchema,
    ToSql,
    FromSql,
)]
pub struct Coordinate2D {
    pub x: f64,
    pub y: f64,
}

impl From<geoengine_datatypes::primitives::Coordinate2D> for Coordinate2D {
    fn from(coordinate: geoengine_datatypes::primitives::Coordinate2D) -> Self {
        Self {
            x: coordinate.x,
            y: coordinate.y,
        }
    }
}

impl From<Coordinate2D> for geoengine_datatypes::primitives::Coordinate2D {
    fn from(coordinate: Coordinate2D) -> Self {
        Self {
            x: coordinate.x,
            y: coordinate.y,
        }
    }
}

impl From<(f64, f64)> for Coordinate2D {
    fn from(value: (f64, f64)) -> Self {
        Self {
            x: value.0,
            y: value.1,
        }
    }
}

#[derive(Copy, Clone, Serialize, Deserialize, PartialEq, Debug, ToSchema, ToSql, FromSql)]
#[serde(rename_all = "camelCase")]
/// A bounding box that includes all border points.
/// Note: may degenerate to a point!
pub struct BoundingBox2D {
    pub lower_left_coordinate: Coordinate2D,
    pub upper_right_coordinate: Coordinate2D,
}

impl From<geoengine_datatypes::primitives::BoundingBox2D> for BoundingBox2D {
    fn from(bbox: geoengine_datatypes::primitives::BoundingBox2D) -> Self {
        Self {
            lower_left_coordinate:
                geoengine_datatypes::primitives::AxisAlignedRectangle::lower_left(&bbox).into(),
            upper_right_coordinate:
                geoengine_datatypes::primitives::AxisAlignedRectangle::upper_right(&bbox).into(),
        }
    }
}

impl From<BoundingBox2D> for geoengine_datatypes::primitives::BoundingBox2D {
    fn from(bbox: BoundingBox2D) -> Self {
        Self::new_unchecked(
            bbox.lower_left_coordinate.into(),
            bbox.upper_right_coordinate.into(),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SpatialGridDefinition {
    pub geo_transform: GeoTransform,
    pub grid_bounds: GridBoundingBox2D,
}

impl From<geoengine_datatypes::raster::SpatialGridDefinition> for SpatialGridDefinition {
    fn from(value: geoengine_datatypes::raster::SpatialGridDefinition) -> Self {
        Self {
            geo_transform: value.geo_transform().into(),
            grid_bounds: value.grid_bounds().into(),
        }
    }
}

impl From<SpatialGridDefinition> for geoengine_datatypes::raster::SpatialGridDefinition {
    fn from(value: SpatialGridDefinition) -> Self {
        geoengine_datatypes::raster::SpatialGridDefinition::new(
            value.geo_transform.into(),
            value.grid_bounds.into(),
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct GeoTransform {
    pub origin_coordinate: Coordinate2D,
    // finite and non-zero
    #[schema(value_type = f64)]
    pub x_pixel_size: NonZeroFiniteF64,
    // finite and non-zero
    #[schema(value_type = f64)]
    pub y_pixel_size: NonZeroFiniteF64,
}

impl From<geoengine_datatypes::raster::GeoTransform> for GeoTransform {
    fn from(value: geoengine_datatypes::raster::GeoTransform) -> Self {
        GeoTransform {
            origin_coordinate: value.origin_coordinate().into(),
            x_pixel_size: value.x_pixel_size().into(),
            y_pixel_size: value.y_pixel_size().into(),
        }
    }
}

impl From<GeoTransform> for geoengine_datatypes::raster::GeoTransform {
    fn from(value: GeoTransform) -> Self {
        geoengine_datatypes::raster::GeoTransform::new_typed(
            value.origin_coordinate.into(),
            value.x_pixel_size,
            value.y_pixel_size,
        )
    }
}

impl From<geoengine_operators::source::GdalDatasetGeoTransform> for GeoTransform {
    fn from(value: geoengine_operators::source::GdalDatasetGeoTransform) -> Self {
        Self {
            origin_coordinate: value.origin_coordinate.into(),
            x_pixel_size: value.x_pixel_size,
            y_pixel_size: value.y_pixel_size,
        }
    }
}

impl From<GeoTransform> for geoengine_operators::source::GdalDatasetGeoTransform {
    fn from(value: GeoTransform) -> Self {
        Self {
            origin_coordinate: value.origin_coordinate.into(),
            x_pixel_size: value.x_pixel_size,
            y_pixel_size: value.y_pixel_size,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct GridIdx2D {
    pub y_idx: isize,
    pub x_idx: isize,
}

impl From<geoengine_datatypes::raster::GridIdx2D> for GridIdx2D {
    fn from(value: geoengine_datatypes::raster::GridIdx2D) -> Self {
        Self {
            y_idx: value.y(),
            x_idx: value.x(),
        }
    }
}

impl From<GridIdx2D> for geoengine_datatypes::raster::GridIdx2D {
    fn from(value: GridIdx2D) -> Self {
        geoengine_datatypes::raster::GridIdx::new_y_x(value.y_idx, value.x_idx)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct GridBoundingBox2D {
    pub top_left_idx: GridIdx2D,
    pub bottom_right_idx: GridIdx2D,
}

impl From<geoengine_datatypes::raster::GridBoundingBox2D> for GridBoundingBox2D {
    fn from(value: geoengine_datatypes::raster::GridBoundingBox2D) -> Self {
        Self {
            top_left_idx: value.min_index().into(),
            bottom_right_idx: value.max_index().into(),
        }
    }
}

impl From<GridBoundingBox2D> for geoengine_datatypes::raster::GridBoundingBox2D {
    fn from(value: GridBoundingBox2D) -> Self {
        geoengine_datatypes::raster::GridBoundingBox2D::new_min_max(
            value.top_left_idx.y_idx,
            value.bottom_right_idx.y_idx,
            value.top_left_idx.x_idx,
            value.bottom_right_idx.x_idx,
        )
        .expect("Bounds were correct before") // TODO: maybe try from?
    }
}

/// An object that composes the date and a timestamp with time zone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct DateTimeString {
    datetime: chrono::DateTime<chrono::Utc>,
}

// TODO: use derive ToSchema when OpenAPI derive does not break
impl PartialSchema for DateTimeString {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::schema::Schema> {
        use utoipa::openapi::schema::{ObjectBuilder, SchemaType, Type};
        ObjectBuilder::new()
            .schema_type(SchemaType::Type(Type::String))
            .into()
    }
}

impl ToSchema for DateTimeString {}

impl FromStr for DateTimeString {
    type Err = geoengine_datatypes::primitives::DateTimeError;

    fn from_str(input: &str) -> Result<Self, Self::Err> {
        let date_time = chrono::DateTime::<chrono::FixedOffset>::from_str(input).map_err(|e| {
            Self::Err::DateParse {
                source: Box::new(e),
            }
        })?;

        Ok(date_time.into())
    }
}

impl From<chrono::DateTime<chrono::FixedOffset>> for DateTimeString {
    fn from(datetime: chrono::DateTime<chrono::FixedOffset>) -> Self {
        Self {
            datetime: datetime.into(),
        }
    }
}

impl From<geoengine_datatypes::primitives::DateTime> for DateTimeString {
    fn from(datetime: geoengine_datatypes::primitives::DateTime) -> Self {
        Self {
            datetime: datetime.into(),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub enum FeatureDataType {
    Category,
    Int,
    Float,
    Text,
    Bool,
    DateTime,
}

impl From<geoengine_datatypes::primitives::FeatureDataType> for FeatureDataType {
    fn from(value: geoengine_datatypes::primitives::FeatureDataType) -> Self {
        match value {
            geoengine_datatypes::primitives::FeatureDataType::Category => Self::Category,
            geoengine_datatypes::primitives::FeatureDataType::Int => Self::Int,
            geoengine_datatypes::primitives::FeatureDataType::Float => Self::Float,
            geoengine_datatypes::primitives::FeatureDataType::Text => Self::Text,
            geoengine_datatypes::primitives::FeatureDataType::Bool => Self::Bool,
            geoengine_datatypes::primitives::FeatureDataType::DateTime => Self::DateTime,
        }
    }
}

impl From<FeatureDataType> for geoengine_datatypes::primitives::FeatureDataType {
    fn from(value: FeatureDataType) -> Self {
        match value {
            FeatureDataType::Category => Self::Category,
            FeatureDataType::Int => Self::Int,
            FeatureDataType::Float => Self::Float,
            FeatureDataType::Text => Self::Text,
            FeatureDataType::Bool => Self::Bool,
            FeatureDataType::DateTime => Self::DateTime,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "camelCase", untagged)]
#[schema(discriminator = "type")]
pub enum Measurement {
    Unitless(UnitlessMeasurement),
    Continuous(ContinuousMeasurement),
    Classification(ClassificationMeasurement),
}

impl From<geoengine_datatypes::primitives::Measurement> for Measurement {
    fn from(value: geoengine_datatypes::primitives::Measurement) -> Self {
        match value {
            geoengine_datatypes::primitives::Measurement::Unitless => {
                Self::Unitless(UnitlessMeasurement {
                    r#type: Default::default(),
                })
            }
            geoengine_datatypes::primitives::Measurement::Continuous(cm) => {
                Self::Continuous(cm.into())
            }
            geoengine_datatypes::primitives::Measurement::Classification(cm) => {
                Self::Classification(cm.into())
            }
        }
    }
}

impl From<Measurement> for geoengine_datatypes::primitives::Measurement {
    fn from(value: Measurement) -> Self {
        match value {
            Measurement::Unitless { .. } => Self::Unitless,
            Measurement::Continuous(cm) => Self::Continuous(cm.into()),
            Measurement::Classification(cm) => Self::Classification(cm.into()),
        }
    }
}

#[type_tag(value = "unitless")]
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize, ToSchema, Default)]
pub struct UnitlessMeasurement {}

#[type_tag(value = "continuous")]
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize, ToSchema)]
pub struct ContinuousMeasurement {
    pub measurement: String,
    pub unit: Option<String>,
}

impl From<geoengine_datatypes::primitives::ContinuousMeasurement> for ContinuousMeasurement {
    fn from(value: geoengine_datatypes::primitives::ContinuousMeasurement) -> Self {
        Self {
            r#type: Default::default(),
            measurement: value.measurement,
            unit: value.unit,
        }
    }
}

impl From<ContinuousMeasurement> for geoengine_datatypes::primitives::ContinuousMeasurement {
    fn from(value: ContinuousMeasurement) -> Self {
        Self {
            measurement: value.measurement,
            unit: value.unit,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SerializableClasses(BTreeMap<u8, String>);

impl PartialSchema for SerializableClasses {
    fn schema() -> openapi::RefOr<openapi::schema::Schema> {
        BTreeMap::<String, String>::schema()
    }
}

impl ToSchema for SerializableClasses {
    fn name() -> Cow<'static, str> {
        <BTreeMap<String, String> as ToSchema>::name() // TODO: is this needed?
    }
}

impl Serialize for SerializableClasses {
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let classes: BTreeMap<String, &String> =
            self.0.iter().map(|(k, v)| (k.to_string(), v)).collect();
        classes.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for SerializableClasses {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let tree: BTreeMap<String, String> = Deserialize::deserialize(deserializer)?;
        let classes: Result<BTreeMap<u8, String>, _> = tree
            .into_iter()
            .map(|(k, v)| k.parse::<u8>().map(|x| (x, v)))
            .collect();
        Ok(SerializableClasses(
            classes.map_err(serde::de::Error::custom)?,
        ))
    }
}

#[type_tag(value = "classification")]
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize, ToSchema)]
pub struct ClassificationMeasurement {
    pub measurement: String,
    // use a BTreeMap to preserve the order of the keys
    #[serde(serialize_with = "serialize_classes")]
    #[serde(deserialize_with = "deserialize_classes")]
    pub classes: BTreeMap<u8, String>,
}

fn serialize_classes<S>(classes: &BTreeMap<u8, String>, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    let mut map = serializer.serialize_map(Some(classes.len()))?;
    for (k, v) in classes {
        map.serialize_entry(&k.to_string(), v)?;
    }
    map.end()
}

fn deserialize_classes<'de, D>(deserializer: D) -> Result<BTreeMap<u8, String>, D::Error>
where
    D: Deserializer<'de>,
{
    let map = BTreeMap::<String, String>::deserialize(deserializer)?;
    let mut classes = BTreeMap::new();
    for (k, v) in map {
        classes.insert(
            k.parse::<u8>()
                .map_err(|e| D::Error::custom(format!("Failed to parse key as u8: {e}")))?,
            v,
        );
    }
    Ok(classes)
}

impl From<geoengine_datatypes::primitives::ClassificationMeasurement>
    for ClassificationMeasurement
{
    fn from(value: geoengine_datatypes::primitives::ClassificationMeasurement) -> Self {
        Self {
            r#type: Default::default(),
            measurement: value.measurement,
            classes: value.classes,
        }
    }
}

impl From<ClassificationMeasurement>
    for geoengine_datatypes::primitives::ClassificationMeasurement
{
    fn from(measurement: ClassificationMeasurement) -> Self {
        Self {
            measurement: measurement.measurement,
            classes: measurement.classes,
        }
    }
}

/// A partition of space that include the upper left but excludes the lower right coordinate
#[derive(Copy, Clone, Serialize, Deserialize, PartialEq, Debug, ToSchema, FromSql, ToSql)]
#[serde(rename_all = "camelCase")]
pub struct SpatialPartition2D {
    pub upper_left_coordinate: Coordinate2D,
    pub lower_right_coordinate: Coordinate2D,
}

impl From<geoengine_datatypes::primitives::SpatialPartition2D> for SpatialPartition2D {
    fn from(value: geoengine_datatypes::primitives::SpatialPartition2D) -> Self {
        Self {
            upper_left_coordinate: value.upper_left().into(),
            lower_right_coordinate: value.lower_right().into(),
        }
    }
}

impl From<SpatialPartition2D> for geoengine_datatypes::primitives::SpatialPartition2D {
    fn from(value: SpatialPartition2D) -> Self {
        Self::new_unchecked(
            value.upper_left_coordinate.into(),
            value.lower_right_coordinate.into(),
        )
    }
}

/// A spatio-temporal rectangle with a specified resolution
#[derive(Copy, Clone, Debug, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RasterToDatasetQueryRectangle {
    pub spatial_bounds: SpatialPartition2D,
    pub time_interval: TimeInterval,
}

/// A spatio-temporal rectangle with a specified resolution
#[derive(Copy, Clone, Debug, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct VectorQueryRectangle {
    pub spatial_bounds: BoundingBox2D,
    pub time_interval: TimeInterval,
    pub spatial_resolution: SpatialResolution,
}

/// A spatio-temporal rectangle with a specified resolution
#[derive(Copy, Clone, Debug, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PlotQueryRectangle {
    pub spatial_bounds: BoundingBox2D,
    pub time_interval: TimeInterval,
    pub spatial_resolution: SpatialResolution,
}

/// A set of bands. The order of the list does not matter: the tiles of a tile position are returned in ascending band order.
#[derive(Clone, Debug, PartialEq, Deserialize, Serialize, ToSchema)]
pub struct BandSelection(pub Vec<usize>);

impl From<geoengine_datatypes::primitives::BandSelection> for BandSelection {
    fn from(value: geoengine_datatypes::primitives::BandSelection) -> Self {
        Self(value.as_vec().into_iter().map(|b| b as usize).collect())
    }
}

impl TryFrom<BandSelection> for geoengine_datatypes::primitives::BandSelection {
    type Error = Error;

    fn try_from(value: BandSelection) -> Result<Self> {
        geoengine_datatypes::primitives::BandSelection::new(
            value.0.into_iter().map(|b| b as u32).collect(),
        )
        .map_err(Into::into)
    }
}

/// The spatial resolution in SRS units
#[derive(Copy, Clone, Debug, PartialEq, Deserialize, Serialize, ToSchema)]
pub struct SpatialResolution {
    // finite and positive
    #[schema(value_type = f64)]
    pub x: PositiveFiniteF64,
    // finite and positive
    #[schema(value_type = f64)]
    pub y: PositiveFiniteF64,
}

impl From<geoengine_datatypes::primitives::SpatialResolution> for SpatialResolution {
    fn from(value: geoengine_datatypes::primitives::SpatialResolution) -> Self {
        Self {
            x: value.x().into(),
            y: value.y().into(),
        }
    }
}

impl From<SpatialResolution> for geoengine_datatypes::primitives::SpatialResolution {
    fn from(value: SpatialResolution) -> Self {
        Self::new_typed(value.x, value.y)
    }
}

#[derive(
    Clone, Copy, Serialize, PartialEq, Eq, PartialOrd, Ord, Debug, ToSchema, FromSql, ToSql,
)]
#[repr(C)]
#[postgres(transparent)]
pub struct TimeInstance(i64);

impl FromStr for TimeInstance {
    type Err = geoengine_datatypes::primitives::DateTimeError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let date_time = DateTimeString::from_str(s)?;
        Ok(date_time.into())
    }
}

impl From<geoengine_datatypes::primitives::TimeInstance> for TimeInstance {
    fn from(value: geoengine_datatypes::primitives::TimeInstance) -> Self {
        Self(value.inner())
    }
}

impl From<TimeInstance> for geoengine_datatypes::primitives::TimeInstance {
    fn from(value: TimeInstance) -> Self {
        geoengine_datatypes::primitives::TimeInstance::from_millis_unchecked(value.inner())
    }
}

impl From<DateTimeString> for TimeInstance {
    fn from(datetime: DateTimeString) -> Self {
        Self::from(&datetime)
    }
}

impl From<&DateTimeString> for TimeInstance {
    fn from(datetime: &DateTimeString) -> Self {
        geoengine_datatypes::primitives::TimeInstance::from_millis_unchecked(
            datetime.datetime.timestamp_millis(),
        )
        .into()
    }
}

impl TimeInstance {
    pub const fn inner(self) -> i64 {
        self.0
    }
}

impl<'de> Deserialize<'de> for TimeInstance {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct IsoStringOrUnixTimestamp;

        impl serde::de::Visitor<'_> for IsoStringOrUnixTimestamp {
            type Value = TimeInstance;

            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
                formatter.write_str("RFC 3339 timestamp string or Unix timestamp integer")
            }

            fn visit_str<E>(self, value: &str) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                TimeInstance::from_str(value).map_err(E::custom)
            }

            fn visit_i64<E>(self, v: i64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                geoengine_datatypes::primitives::TimeInstance::from_millis(v)
                    .map(Into::into)
                    .map_err(E::custom)
            }

            fn visit_u64<E>(self, v: u64) -> Result<Self::Value, E>
            where
                E: serde::de::Error,
            {
                Self::visit_i64(self, v as i64)
            }
        }

        deserializer.deserialize_any(IsoStringOrUnixTimestamp)
    }
}

/// A time granularity.
#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema, FromSql, ToSql)]
#[serde(rename_all = "camelCase")]
pub enum TimeGranularity {
    Millis,
    Seconds,
    Minutes,
    Hours,
    Days,
    Months,
    Years,
}

impl From<geoengine_datatypes::primitives::TimeGranularity> for TimeGranularity {
    fn from(value: geoengine_datatypes::primitives::TimeGranularity) -> Self {
        match value {
            geoengine_datatypes::primitives::TimeGranularity::Millis => Self::Millis,
            geoengine_datatypes::primitives::TimeGranularity::Seconds => Self::Seconds,
            geoengine_datatypes::primitives::TimeGranularity::Minutes => Self::Minutes,
            geoengine_datatypes::primitives::TimeGranularity::Hours => Self::Hours,
            geoengine_datatypes::primitives::TimeGranularity::Days => Self::Days,
            geoengine_datatypes::primitives::TimeGranularity::Months => Self::Months,
            geoengine_datatypes::primitives::TimeGranularity::Years => Self::Years,
        }
    }
}

impl From<TimeGranularity> for geoengine_datatypes::primitives::TimeGranularity {
    fn from(value: TimeGranularity) -> Self {
        match value {
            TimeGranularity::Millis => Self::Millis,
            TimeGranularity::Seconds => Self::Seconds,
            TimeGranularity::Minutes => Self::Minutes,
            TimeGranularity::Hours => Self::Hours,
            TimeGranularity::Days => Self::Days,
            TimeGranularity::Months => Self::Months,
            TimeGranularity::Years => Self::Years,
        }
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema, FromSql, ToSql)]
pub struct TimeStep {
    pub granularity: TimeGranularity,
    pub step: u32, // TODO: ensure on deserialization it is > 0
}

impl From<geoengine_datatypes::primitives::TimeStep> for TimeStep {
    fn from(value: geoengine_datatypes::primitives::TimeStep) -> Self {
        Self {
            granularity: value.granularity.into(),
            step: value.step,
        }
    }
}

impl From<TimeStep> for geoengine_datatypes::primitives::TimeStep {
    fn from(value: TimeStep) -> Self {
        Self {
            granularity: value.granularity.into(),
            step: value.step,
        }
    }
}

/// Stores time intervals in ms in close-open semantic [start, end)
#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq, ToSql, FromSql, ToSchema)]
pub struct TimeInterval {
    pub start: TimeInstance,
    pub end: TimeInstance,
}

impl From<TimeInterval> for geoengine_datatypes::primitives::TimeInterval {
    fn from(value: TimeInterval) -> Self {
        geoengine_datatypes::primitives::TimeInterval::new_unchecked::<
            geoengine_datatypes::primitives::TimeInstance,
            geoengine_datatypes::primitives::TimeInstance,
        >(value.start.into(), value.end.into())
    }
}

impl From<geoengine_datatypes::primitives::TimeInterval> for TimeInterval {
    fn from(value: geoengine_datatypes::primitives::TimeInterval) -> Self {
        Self {
            start: value.start().into(),
            end: value.end().into(),
        }
    }
}

impl core::fmt::Debug for TimeInterval {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> Result<(), std::fmt::Error> {
        write!(
            f,
            "TimeInterval [{}, {})",
            self.start.inner(),
            self.end.inner()
        )
    }
}

#[derive(
    Debug,
    Ord,
    PartialOrd,
    Eq,
    PartialEq,
    Hash,
    Deserialize,
    Serialize,
    Copy,
    Clone,
    ToSchema,
    FromSql,
    ToSql,
)]
pub enum RasterDataType {
    U8,
    U16,
    U32,
    U64,
    I8,
    I16,
    I32,
    I64,
    F32,
    F64,
}

impl From<geoengine_datatypes::raster::RasterDataType> for RasterDataType {
    fn from(value: geoengine_datatypes::raster::RasterDataType) -> Self {
        match value {
            geoengine_datatypes::raster::RasterDataType::U8 => Self::U8,
            geoengine_datatypes::raster::RasterDataType::U16 => Self::U16,
            geoengine_datatypes::raster::RasterDataType::U32 => Self::U32,
            geoengine_datatypes::raster::RasterDataType::U64 => Self::U64,
            geoengine_datatypes::raster::RasterDataType::I8 => Self::I8,
            geoengine_datatypes::raster::RasterDataType::I16 => Self::I16,
            geoengine_datatypes::raster::RasterDataType::I32 => Self::I32,
            geoengine_datatypes::raster::RasterDataType::I64 => Self::I64,
            geoengine_datatypes::raster::RasterDataType::F32 => Self::F32,
            geoengine_datatypes::raster::RasterDataType::F64 => Self::F64,
        }
    }
}

impl From<RasterDataType> for geoengine_datatypes::raster::RasterDataType {
    fn from(value: RasterDataType) -> Self {
        match value {
            RasterDataType::U8 => Self::U8,
            RasterDataType::U16 => Self::U16,
            RasterDataType::U32 => Self::U32,
            RasterDataType::U64 => Self::U64,
            RasterDataType::I8 => Self::I8,
            RasterDataType::I16 => Self::I16,
            RasterDataType::I32 => Self::I32,
            RasterDataType::I64 => Self::I64,
            RasterDataType::F32 => Self::F32,
            RasterDataType::F64 => Self::F64,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "UPPERCASE")]
pub enum ResamplingMethod {
    Nearest,
    Average,
    Bilinear,
    Cubic,
    CubicSpline,
    Lanczos,
}

impl std::fmt::Display for ResamplingMethod {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ResamplingMethod::Nearest => write!(f, "NEAREST"),
            ResamplingMethod::Average => write!(f, "AVERAGE"),
            ResamplingMethod::Bilinear => write!(f, "BILINEAR"),
            ResamplingMethod::Cubic => write!(f, "CUBIC"),
            ResamplingMethod::CubicSpline => write!(f, "CUBICSPLINE"),
            ResamplingMethod::Lanczos => write!(f, "LANCZOS"),
        }
    }
}

impl From<ResamplingMethod> for geoengine_datatypes::util::gdal::ResamplingMethod {
    fn from(value: ResamplingMethod) -> Self {
        match value {
            ResamplingMethod::Nearest => Self::Nearest,
            ResamplingMethod::Average => Self::Average,
            ResamplingMethod::Bilinear => Self::Bilinear,
            ResamplingMethod::Cubic => Self::Cubic,
            ResamplingMethod::CubicSpline => Self::CubicSpline,
            ResamplingMethod::Lanczos => Self::Lanczos,
        }
    }
}

/// `RgbaColor` defines a 32 bit RGB color with alpha value
#[derive(Copy, Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub struct RgbaColor(pub [u8; 4]);

impl PartialSchema for RgbaColor {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::Schema> {
        use utoipa::openapi::schema::{ArrayBuilder, ObjectBuilder, SchemaType, Type};
        ArrayBuilder::new()
            .items(ObjectBuilder::new().schema_type(SchemaType::Type(Type::Integer)))
            .min_items(Some(4))
            .max_items(Some(4))
            .into()
    }
}

// manual implementation utoipa generates an integer field
impl ToSchema for RgbaColor {}

impl From<geoengine_datatypes::operations::image::RgbaColor> for RgbaColor {
    fn from(color: geoengine_datatypes::operations::image::RgbaColor) -> Self {
        Self(color.into_inner())
    }
}

impl From<RgbaColor> for geoengine_datatypes::operations::image::RgbaColor {
    fn from(color: RgbaColor) -> Self {
        Self::new(color.0[0], color.0[1], color.0[2], color.0[3])
    }
}

/// A container type for breakpoints that specify a value to color mapping
#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq)]
pub struct Breakpoint {
    pub value: NonNanF64,
    pub color: RgbaColor,
}

impl PartialSchema for Breakpoint {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::Schema> {
        use utoipa::openapi::schema::{Object, ObjectBuilder, Ref, SchemaType, Type};
        ObjectBuilder::new()
            .property("value", Object::with_type(SchemaType::Type(Type::Number)))
            .property("color", Ref::from_schema_name("RgbaColor"))
            .required("value")
            .required("color")
            .into()
    }
}

// manual implementation because of NonNanF64
impl ToSchema for Breakpoint {}

impl From<geoengine_datatypes::operations::image::Breakpoint> for Breakpoint {
    fn from(breakpoint: geoengine_datatypes::operations::image::Breakpoint) -> Self {
        Self {
            value: breakpoint.value.into(),
            color: breakpoint.color.into(),
        }
    }
}

impl From<Breakpoint> for geoengine_datatypes::operations::image::Breakpoint {
    fn from(breakpoint: Breakpoint) -> Self {
        Self {
            value: breakpoint.value.into(),
            color: breakpoint.color.into(),
        }
    }
}

#[type_tag(value = "linearGradient")]
#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct LinearGradient {
    pub breakpoints: Vec<Breakpoint>,
    pub no_data_color: RgbaColor,
    pub over_color: RgbaColor,
    pub under_color: RgbaColor,
}

#[type_tag(value = "logarithmicGradient")]
#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct LogarithmicGradient {
    pub breakpoints: Vec<Breakpoint>,
    pub no_data_color: RgbaColor,
    pub over_color: RgbaColor,
    pub under_color: RgbaColor,
}

#[type_tag(value = "palette")]
#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PaletteColorizer {
    pub colors: Palette,
    pub no_data_color: RgbaColor,
    pub default_color: RgbaColor,
}

/// A colorizer specifies a mapping between raster values and an output image
/// There are different variants that perform different kinds of mapping.
#[derive(Clone, Debug, Deserialize, Serialize, Eq, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase", untagged)]
#[schema(discriminator = "type")]
pub enum Colorizer {
    LinearGradient(LinearGradient),
    LogarithmicGradient(LogarithmicGradient),
    Palette(PaletteColorizer),
}

impl From<geoengine_datatypes::operations::image::Colorizer> for Colorizer {
    fn from(v: geoengine_datatypes::operations::image::Colorizer) -> Self {
        match v {
            geoengine_datatypes::operations::image::Colorizer::LinearGradient {
                breakpoints,
                no_data_color,
                over_color,
                under_color,
            } => Self::LinearGradient(LinearGradient {
                r#type: Default::default(),
                breakpoints: breakpoints
                    .into_iter()
                    .map(Into::into)
                    .collect::<Vec<Breakpoint>>(),
                no_data_color: no_data_color.into(),
                over_color: over_color.into(),
                under_color: under_color.into(),
            }),
            geoengine_datatypes::operations::image::Colorizer::LogarithmicGradient {
                breakpoints,
                no_data_color,
                over_color,
                under_color,
            } => Self::LogarithmicGradient(LogarithmicGradient {
                r#type: Default::default(),
                breakpoints: breakpoints
                    .into_iter()
                    .map(Into::into)
                    .collect::<Vec<Breakpoint>>(),
                no_data_color: no_data_color.into(),
                over_color: over_color.into(),
                under_color: under_color.into(),
            }),
            geoengine_datatypes::operations::image::Colorizer::Palette {
                colors,
                no_data_color,
                default_color,
            } => Self::Palette(PaletteColorizer {
                r#type: Default::default(),
                colors: colors.into(),
                no_data_color: no_data_color.into(),
                default_color: default_color.into(),
            }),
        }
    }
}

impl From<Colorizer> for geoengine_datatypes::operations::image::Colorizer {
    fn from(v: Colorizer) -> Self {
        match v {
            Colorizer::LinearGradient(linear_gradient) => Self::LinearGradient {
                breakpoints: linear_gradient
                    .breakpoints
                    .into_iter()
                    .map(Into::into)
                    .collect::<Vec<geoengine_datatypes::operations::image::Breakpoint>>(),
                no_data_color: linear_gradient.no_data_color.into(),
                over_color: linear_gradient.over_color.into(),
                under_color: linear_gradient.under_color.into(),
            },
            Colorizer::LogarithmicGradient(logarithmic_gradient) => Self::LogarithmicGradient {
                breakpoints: logarithmic_gradient
                    .breakpoints
                    .into_iter()
                    .map(Into::into)
                    .collect::<Vec<geoengine_datatypes::operations::image::Breakpoint>>(),
                no_data_color: logarithmic_gradient.no_data_color.into(),
                over_color: logarithmic_gradient.over_color.into(),
                under_color: logarithmic_gradient.under_color.into(),
            },

            Colorizer::Palette(PaletteColorizer {
                colors,
                no_data_color,
                default_color,
                ..
            }) => Self::Palette {
                colors: colors.into(),
                no_data_color: no_data_color.into(),
                default_color: default_color.into(),
            },
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase", untagged)]
#[schema(discriminator = "type")]
pub enum RasterColorizer {
    SingleBand(SingleBandRasterColorizer),
    MultiBand(MultiBandRasterColorizer),
}

#[type_tag(value = "singleBand")]
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SingleBandRasterColorizer {
    pub band: u32,
    pub band_colorizer: Colorizer,
}

#[type_tag(value = "multiBand")]
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MultiBandRasterColorizer {
    /// The band index of the red channel.
    pub red_band: u32,
    /// The minimum value for the red channel.
    pub red_min: f64,
    /// The maximum value for the red channel.
    pub red_max: f64,
    /// A scaling factor for the red channel between 0 and 1.
    #[serde(default = "num_traits::One::one")]
    pub red_scale: f64,

    /// The band index of the green channel.
    pub green_band: u32,
    /// The minimum value for the red channel.
    pub green_min: f64,
    /// The maximum value for the red channel.
    pub green_max: f64,
    /// A scaling factor for the green channel between 0 and 1.
    #[serde(default = "num_traits::One::one")]
    pub green_scale: f64,

    /// The band index of the blue channel.
    pub blue_band: u32,
    /// The minimum value for the red channel.
    pub blue_min: f64,
    /// The maximum value for the red channel.
    pub blue_max: f64,
    /// A scaling factor for the blue channel between 0 and 1.
    #[serde(default = "num_traits::One::one")]
    pub blue_scale: f64,

    /// The color to use for no data values.
    /// If not specified, the no data values will be transparent.
    #[serde(default = "rgba_transparent")]
    pub no_data_color: RgbaColor,
}

fn rgba_transparent() -> RgbaColor {
    RgbaColor([0, 0, 0, 0])
}

impl Eq for RasterColorizer {}

impl RasterColorizer {
    pub fn band_selection(&self) -> BandSelection {
        match self {
            RasterColorizer::SingleBand(SingleBandRasterColorizer { band, .. }) => {
                BandSelection(vec![*band as usize])
            }
            RasterColorizer::MultiBand(MultiBandRasterColorizer {
                red_band,
                green_band,
                blue_band,
                ..
            }) => {
                let mut bands = Vec::with_capacity(3);
                for band in [
                    *red_band as usize,
                    *green_band as usize,
                    *blue_band as usize,
                ] {
                    if !bands.contains(&band) {
                        bands.push(band);
                    }
                }
                bands.sort_unstable(); // bands will be returned in ascending order anyway
                BandSelection(bands)
            }
        }
    }
}

impl From<geoengine_datatypes::operations::image::RasterColorizer> for RasterColorizer {
    fn from(v: geoengine_datatypes::operations::image::RasterColorizer) -> Self {
        match v {
            geoengine_datatypes::operations::image::RasterColorizer::SingleBand {
                band,
                band_colorizer: colorizer,
            } => Self::SingleBand(SingleBandRasterColorizer {
                r#type: Default::default(),
                band,
                band_colorizer: colorizer.into(),
            }),
            geoengine_datatypes::operations::image::RasterColorizer::MultiBand {
                red_band,
                green_band,
                blue_band,
                rgb_params,
            } => Self::MultiBand(MultiBandRasterColorizer {
                r#type: Default::default(),
                red_band,
                green_band,
                blue_band,
                red_min: rgb_params.red_min,
                red_max: rgb_params.red_max,
                red_scale: rgb_params.red_scale,
                green_min: rgb_params.green_min,
                green_max: rgb_params.green_max,
                green_scale: rgb_params.green_scale,
                blue_min: rgb_params.blue_min,
                blue_max: rgb_params.blue_max,
                blue_scale: rgb_params.blue_scale,
                no_data_color: rgb_params.no_data_color.into(),
            }),
        }
    }
}

impl From<RasterColorizer> for geoengine_datatypes::operations::image::RasterColorizer {
    fn from(v: RasterColorizer) -> Self {
        match v {
            RasterColorizer::SingleBand(SingleBandRasterColorizer {
                band,
                band_colorizer: colorizer,
                ..
            }) => Self::SingleBand {
                band,
                band_colorizer: colorizer.into(),
            },
            RasterColorizer::MultiBand(MultiBandRasterColorizer {
                red_band,
                red_min,
                red_max,
                red_scale,
                green_band,
                green_min,
                green_max,
                green_scale,
                blue_band,
                blue_min,
                blue_max,
                blue_scale,
                no_data_color,
                ..
            }) => Self::MultiBand {
                red_band,
                green_band,
                blue_band,
                rgb_params: RgbParams {
                    red_min,
                    red_max,
                    red_scale,
                    green_min,
                    green_max,
                    green_scale,
                    blue_min,
                    blue_max,
                    blue_scale,
                    no_data_color: no_data_color.into(),
                },
            },
        }
    }
}

/// A map from value to color
///
/// It is assumed that is has at least one and at most 256 entries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(try_from = "SerializablePalette", into = "SerializablePalette")]
#[schema(value_type = BTreeMap<f64, RgbaColor>)]
pub struct Palette(pub BTreeMap<NonNaN, RgbaColor>);

impl From<geoengine_datatypes::operations::image::Palette> for Palette {
    fn from(palette: geoengine_datatypes::operations::image::Palette) -> Self {
        Self(
            palette
                .into_inner()
                .into_iter()
                .map(|(value, color)| (value, color.into()))
                .collect(),
        )
    }
}

impl From<Palette> for geoengine_datatypes::operations::image::Palette {
    fn from(palette: Palette) -> Self {
        Self::new(
            palette
                .0
                .into_iter()
                .map(|(value, color)| (value, color.into()))
                .collect(),
        )
    }
}

/// A type that is solely for serde's serializability.
/// You cannot serialize floats as JSON map keys.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SerializablePalette(BTreeMap<String, RgbaColor>);

impl From<Palette> for SerializablePalette {
    fn from(palette: Palette) -> Self {
        Self(
            palette
                .0
                .into_iter()
                .map(|(k, v)| (k.to_string(), v))
                .collect(),
        )
    }
}

impl TryFrom<SerializablePalette> for Palette {
    type Error = <NonNaN as FromStr>::Err;

    fn try_from(palette: SerializablePalette) -> Result<Self, Self::Error> {
        let mut inner = BTreeMap::<NonNaN, RgbaColor>::new();
        for (k, v) in palette.0 {
            inner.insert(k.parse()?, v);
        }
        Ok(Self(inner))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Hash, Eq, PartialOrd, Ord, ToSchema)]
pub struct RasterPropertiesKey {
    pub domain: Option<String>,
    pub key: String,
}

impl From<geoengine_datatypes::raster::RasterPropertiesKey> for RasterPropertiesKey {
    fn from(value: geoengine_datatypes::raster::RasterPropertiesKey) -> Self {
        Self {
            domain: value.domain,
            key: value.key,
        }
    }
}

impl From<RasterPropertiesKey> for geoengine_datatypes::raster::RasterPropertiesKey {
    fn from(value: RasterPropertiesKey) -> Self {
        Self {
            domain: value.domain,
            key: value.key,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, ToSchema)]
pub enum RasterPropertiesEntryType {
    Number,
    String,
}

impl From<geoengine_datatypes::raster::RasterPropertiesEntryType> for RasterPropertiesEntryType {
    fn from(value: geoengine_datatypes::raster::RasterPropertiesEntryType) -> Self {
        match value {
            geoengine_datatypes::raster::RasterPropertiesEntryType::Number => Self::Number,
            geoengine_datatypes::raster::RasterPropertiesEntryType::String => Self::String,
        }
    }
}

impl From<RasterPropertiesEntryType> for geoengine_datatypes::raster::RasterPropertiesEntryType {
    fn from(value: RasterPropertiesEntryType) -> Self {
        match value {
            RasterPropertiesEntryType::Number => Self::Number,
            RasterPropertiesEntryType::String => Self::String,
        }
    }
}

#[derive(PartialEq, Eq, Clone, Debug)]
pub struct DateTimeParseFormat {
    fmt: String,
    has_tz: bool,
    has_time: bool,
}

impl PartialSchema for DateTimeParseFormat {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::Schema> {
        use utoipa::openapi::schema::{ObjectBuilder, SchemaType, Type};
        ObjectBuilder::new()
            .schema_type(SchemaType::Type(Type::String))
            .into()
    }
}

impl ToSchema for DateTimeParseFormat {}

impl<'de> Deserialize<'de> for DateTimeParseFormat {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        Ok(geoengine_datatypes::primitives::DateTimeParseFormat::custom(s).into())
    }
}

impl Serialize for DateTimeParseFormat {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(&self.fmt)
    }
}

impl From<geoengine_datatypes::primitives::DateTimeParseFormat> for DateTimeParseFormat {
    fn from(value: geoengine_datatypes::primitives::DateTimeParseFormat) -> Self {
        Self {
            fmt: value.parse_format().to_string(),
            has_tz: value.has_tz(),
            has_time: value.has_time(),
        }
    }
}

impl From<DateTimeParseFormat> for geoengine_datatypes::primitives::DateTimeParseFormat {
    fn from(value: DateTimeParseFormat) -> Self {
        Self::custom(value.fmt)
    }
}

impl DateTimeParseFormat {
    // this is used as default value
    pub fn unix() -> Self {
        geoengine_datatypes::primitives::DateTimeParseFormat::unix().into()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct NoGeometry;

impl From<geoengine_datatypes::primitives::NoGeometry> for NoGeometry {
    fn from(_: geoengine_datatypes::primitives::NoGeometry) -> Self {
        Self {}
    }
}

impl From<NoGeometry> for geoengine_datatypes::primitives::NoGeometry {
    fn from(_: NoGeometry) -> Self {
        Self {}
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct MultiPoint {
    pub coordinates: Vec<Coordinate2D>,
}

impl From<geoengine_datatypes::primitives::MultiPoint> for MultiPoint {
    fn from(value: geoengine_datatypes::primitives::MultiPoint) -> Self {
        Self {
            coordinates: value.points().iter().map(|x| (*x).into()).collect(),
        }
    }
}

impl From<MultiPoint> for geoengine_datatypes::primitives::MultiPoint {
    fn from(value: MultiPoint) -> Self {
        Self::new(value.coordinates.into_iter().map(Into::into).collect())
            .expect("it should always be able to convert it")
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct MultiLineString {
    pub coordinates: Vec<Vec<Coordinate2D>>,
}

impl From<geoengine_datatypes::primitives::MultiLineString> for MultiLineString {
    fn from(value: geoengine_datatypes::primitives::MultiLineString) -> Self {
        Self {
            coordinates: value
                .lines()
                .iter()
                .map(|x| x.iter().map(|x| (*x).into()).collect())
                .collect(),
        }
    }
}

impl From<MultiLineString> for geoengine_datatypes::primitives::MultiLineString {
    fn from(value: MultiLineString) -> Self {
        Self::new(
            value
                .coordinates
                .into_iter()
                .map(|x| x.into_iter().map(Into::into).collect())
                .collect(),
        )
        .expect("it should always be able to convert it")
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, ToSchema)]
pub struct MultiPolygon {
    pub polygons: Vec<Vec<Vec<Coordinate2D>>>,
}

impl From<geoengine_datatypes::primitives::MultiPolygon> for MultiPolygon {
    fn from(value: geoengine_datatypes::primitives::MultiPolygon) -> Self {
        Self {
            polygons: value
                .polygons()
                .iter()
                .map(|x| {
                    x.iter()
                        .map(|y| y.iter().map(|y| (*y).into()).collect())
                        .collect()
                })
                .collect(),
        }
    }
}

impl From<MultiPolygon> for geoengine_datatypes::primitives::MultiPolygon {
    fn from(value: MultiPolygon) -> Self {
        Self::new(
            value
                .polygons
                .iter()
                .map(|x| {
                    x.iter()
                        .map(|y| y.iter().map(|y| (*y).into()).collect())
                        .collect()
                })
                .collect(),
        )
        .expect("it should always be able to convert it")
    }
}

#[derive(PartialEq, Eq, Serialize, Deserialize, Debug, Clone)]
pub struct StringPair((String, String));

pub type GdalConfigOption = StringPair;
pub type AxisLabels = StringPair;

impl PartialSchema for StringPair {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::Schema> {
        use utoipa::openapi::schema::{ArrayBuilder, Object, SchemaType, Type};
        ArrayBuilder::new()
            .items(Object::with_type(SchemaType::Type(Type::String)))
            .min_items(Some(2))
            .max_items(Some(2))
            .into()
    }
}

impl ToSchema for StringPair {
    // fn aliases() -> Vec<(&'a str, utoipa::openapi::Schema)> { // TODO: how to do this?
    //     let utoipa::openapi::RefOr::T(unpacked_schema) = Self::schema().1 else {
    //         unreachable!()
    //     };
    //     vec![
    //         ("GdalConfigOption", unpacked_schema.clone()),
    //         ("AxisLabels", unpacked_schema),
    //     ]
    // }
}

impl From<(String, String)> for StringPair {
    fn from(value: (String, String)) -> Self {
        Self(value)
    }
}

impl From<StringPair> for (String, String) {
    fn from(value: StringPair) -> Self {
        value.0
    }
}

impl From<StringPair> for geoengine_datatypes::util::StringPair {
    fn from(value: StringPair) -> Self {
        Self::new(value.0.0, value.0.1)
    }
}

/// A list that contains at least one element and no duplicates.
/// The order of the elements is preserved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    try_from = "Vec<T>",
    into = "Vec<T>",
    bound(
        serialize = "T: Clone + Serialize",
        deserialize = "T: Eq + std::hash::Hash + Deserialize<'de>"
    )
)]
pub struct NonEmptyUniqueVec<T>(Vec<T>);

#[derive(Debug, snafu::Snafu)]
pub enum NonEmptyUniqueVecError {
    #[snafu(display("The list must contain at least one element"))]
    Empty,
    #[snafu(display("The list must not contain duplicates"))]
    Duplicates,
}

impl<T> NonEmptyUniqueVec<T> {
    pub fn into_inner(self) -> Vec<T> {
        self.0
    }
}

impl<T: Eq + std::hash::Hash> TryFrom<Vec<T>> for NonEmptyUniqueVec<T> {
    type Error = NonEmptyUniqueVecError;

    fn try_from(values: Vec<T>) -> Result<Self, Self::Error> {
        if values.is_empty() {
            return Err(NonEmptyUniqueVecError::Empty);
        }

        let mut seen = std::collections::HashSet::with_capacity(values.len());
        if !values.iter().all(|value| seen.insert(value)) {
            return Err(NonEmptyUniqueVecError::Duplicates);
        }

        Ok(Self(values))
    }
}

impl<T> From<NonEmptyUniqueVec<T>> for Vec<T> {
    fn from(value: NonEmptyUniqueVec<T>) -> Self {
        value.0
    }
}

impl<T> std::ops::Deref for NonEmptyUniqueVec<T> {
    type Target = [T];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

// `ComposeSchema` instead of `PartialSchema` since utoipa composes generic field types with it.
impl<T: ToSchema> utoipa::__dev::ComposeSchema for NonEmptyUniqueVec<T> {
    fn compose(
        generics: Vec<utoipa::openapi::RefOr<utoipa::openapi::Schema>>,
    ) -> utoipa::openapi::RefOr<utoipa::openapi::Schema> {
        use utoipa::openapi::schema::ArrayBuilder;
        ArrayBuilder::new()
            .items(generics.into_iter().next().unwrap_or_else(T::schema))
            .min_items(Some(1))
            .unique_items(true)
            .into()
    }
}

impl<T: ToSchema> ToSchema for NonEmptyUniqueVec<T> {}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq, Serialize, ToSchema)]
pub enum PlotOutputFormat {
    JsonPlain,
    JsonVega,
    ImagePng,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, ToSchema)]
pub struct CacheTtlSeconds(u32);

const MAX_CACHE_TTL_SECONDS: u32 = 31_536_000;

impl CacheTtlSeconds {
    pub fn new(seconds: u32) -> Self {
        Self(seconds.min(MAX_CACHE_TTL_SECONDS))
    }
    pub fn max() -> Self {
        Self(MAX_CACHE_TTL_SECONDS)
    }
    pub fn seconds(self) -> u32 {
        self.0
    }
}

impl From<geoengine_datatypes::primitives::CacheTtlSeconds> for CacheTtlSeconds {
    fn from(value: geoengine_datatypes::primitives::CacheTtlSeconds) -> Self {
        Self(value.seconds())
    }
}

impl From<CacheTtlSeconds> for geoengine_datatypes::primitives::CacheTtlSeconds {
    fn from(value: CacheTtlSeconds) -> Self {
        Self::new(value.0)
    }
}

impl ToSql for CacheTtlSeconds {
    fn to_sql(
        &self,
        ty: &postgres_types::Type,
        w: &mut bytes::BytesMut,
    ) -> Result<postgres_types::IsNull, Box<dyn std::error::Error + Sync + Send>> {
        <i32 as ToSql>::to_sql(&(self.0 as i32), ty, w)
    }

    fn accepts(ty: &postgres_types::Type) -> bool {
        <i32 as ToSql>::accepts(ty)
    }

    postgres_types::to_sql_checked!();
}

impl<'a> FromSql<'a> for CacheTtlSeconds {
    fn from_sql(
        ty: &postgres_types::Type,
        raw: &'a [u8],
    ) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(<i32 as FromSql>::from_sql(ty, raw)? as u32))
    }

    fn accepts(ty: &postgres_types::Type) -> bool {
        <i32 as FromSql>::accepts(ty)
    }
}

/// A struct describing tensor shape for `MlModelMetadata`
#[derive(Debug, Copy, Clone, Eq, PartialEq, Deserialize, Serialize, ToSchema, FromSql, ToSql)]
pub struct MlTensorShape3D {
    pub y: u32,
    pub x: u32,
    pub bands: u32, // TODO: named attributes?
}

impl MlTensorShape3D {
    pub fn new_y_x_attr(y: u32, x: u32, bands: u32) -> Self {
        Self { y, x, bands }
    }

    pub fn new_single_pixel_bands(bands: u32) -> Self {
        Self { y: 1, x: 1, bands }
    }

    pub fn new_single_pixel_single_band() -> Self {
        Self::new_single_pixel_bands(1)
    }
}

impl From<geoengine_datatypes::machine_learning::MlTensorShape3D> for MlTensorShape3D {
    fn from(value: geoengine_datatypes::machine_learning::MlTensorShape3D) -> Self {
        Self {
            y: value.y,
            x: value.x,
            bands: value.bands,
        }
    }
}

impl From<MlTensorShape3D> for geoengine_datatypes::machine_learning::MlTensorShape3D {
    fn from(value: MlTensorShape3D) -> Self {
        Self {
            y: value.y,
            x: value.x,
            bands: value.bands,
        }
    }
}

#[derive(Debug, Clone, Hash, Eq, PartialEq)]
pub struct MlModelName {
    pub namespace: Option<String>,
    pub name: String,
}

impl From<MlModelName> for geoengine_datatypes::machine_learning::MlModelName {
    fn from(name: MlModelName) -> Self {
        Self {
            namespace: name.namespace,
            name: name.name,
        }
    }
}

impl From<geoengine_datatypes::machine_learning::MlModelName> for MlModelName {
    fn from(name: geoengine_datatypes::machine_learning::MlModelName) -> Self {
        Self {
            namespace: name.namespace,
            name: name.name,
        }
    }
}

impl std::fmt::Display for MlModelName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let dt_mmn: geoengine_datatypes::machine_learning::MlModelName = self.clone().into();
        std::fmt::Display::fmt(&dt_mmn, f)
    }
}

impl Serialize for MlModelName {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        geoengine_datatypes::machine_learning::MlModelName::serialize(
            &self.clone().into(),
            serializer,
        )
    }
}

impl<'de> Deserialize<'de> for MlModelName {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        geoengine_datatypes::machine_learning::MlModelName::deserialize(deserializer)
            .map(Into::into)
    }
}

impl ToSchema for MlModelName {} // TODO: why is this needed?

impl PartialSchema for MlModelName {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::Schema> {
        use utoipa::openapi::schema::{ObjectBuilder, SchemaType, Type};
        ObjectBuilder::new()
            .schema_type(SchemaType::Type(Type::String))
            .into()
    }
}

#[cfg(test)]
mod tests {
    use crate::api::model::datatypes::ClassificationMeasurement;
    use crate::error::Error;
    use std::collections::BTreeMap;

    #[test]
    fn tile_size_is_rows_columns_and_rejects_zero() {
        let tile_size: super::TileSize = serde_json::from_str("[256, 512]").unwrap();
        assert_eq!(serde_json::to_string(&tile_size).unwrap(), "[256,512]");
        assert!(serde_json::from_str::<super::TileSize>("[0, 512]").is_err());
        assert!(serde_json::from_str::<super::TileSize>("[4096, 4096]").is_ok());
        assert!(serde_json::from_str::<super::TileSize>("[512, 4097]").is_err());
        assert!(serde_json::from_str::<super::TileSize>("[64, 64]").is_ok());
        assert!(serde_json::from_str::<super::TileSize>("[63, 512]").is_err());
        assert!(serde_json::from_str::<super::TileSize>("[512, 1]").is_err());
    }

    #[test]
    fn it_serializes_classification_measurement() -> Result<(), Error> {
        let measurement = ClassificationMeasurement {
            r#type: Default::default(),
            measurement: "Test".to_string(),
            classes: BTreeMap::<u8, String>::from([
                (0, "Class 0".to_string()),
                (1, "Class 1".to_string()),
            ]),
        };

        let serialized = serde_json::to_string(&measurement)?;

        assert_eq!(
            serialized,
            r#"{"type":"classification","measurement":"Test","classes":{"0":"Class 0","1":"Class 1"}}"#
        );
        Ok(())
    }

    #[test]
    fn it_deserializes_classification_measurement() -> Result<(), Error> {
        let measurement = ClassificationMeasurement {
            r#type: Default::default(),
            measurement: "Test".to_string(),
            classes: BTreeMap::<u8, String>::from([
                (0, "Class 0".to_string()),
                (1, "Class 1".to_string()),
            ]),
        };

        let serialized = r#"{"type":"classification","measurement":"Test","classes":{"0":"Class 0","1":"Class 1"}}"#;
        let deserialized: ClassificationMeasurement = serde_json::from_str(serialized)?;

        assert_eq!(measurement, deserialized);
        Ok(())
    }

    #[test]
    fn it_throws_error_on_deserializing_non_integer_classification_measurement_class_value() {
        let serialized =
            r#"{"type":"classification","measurement":"Test","classes":{"Zero":"Class 0"}}"#;
        let deserialized = serde_json::from_str::<ClassificationMeasurement>(serialized);

        assert!(deserialized.is_err());
        assert_eq!(
            deserialized.unwrap_err().to_string(),
            "Failed to parse key as u8: invalid digit found in string at line 1 column 75"
        );
    }

    #[test]
    fn it_deserializes_non_empty_unique_vec() {
        let values: super::NonEmptyUniqueVec<String> =
            serde_json::from_str(r#"["b", "a"]"#).unwrap();

        assert_eq!(&*values, ["b".to_string(), "a".to_string()]);
        assert_eq!(serde_json::to_string(&values).unwrap(), r#"["b","a"]"#);
    }

    #[test]
    fn it_rejects_empty_non_empty_unique_vec() {
        let result = serde_json::from_str::<super::NonEmptyUniqueVec<String>>("[]");

        assert_eq!(
            result.unwrap_err().to_string(),
            "The list must contain at least one element"
        );
    }

    #[test]
    fn it_rejects_duplicates_in_non_empty_unique_vec() {
        let result = serde_json::from_str::<super::NonEmptyUniqueVec<String>>(r#"["a", "a"]"#);

        assert_eq!(
            result.unwrap_err().to_string(),
            "The list must not contain duplicates"
        );
    }
}

/// The largest tile size accepted from API users, per axis.
/// Larger tiles let a single request allocate huge grids.
pub const MAX_TILE_SIZE_AXIS: usize = 4096;

/// The smallest tile size accepted from API users, per axis.
/// Smaller tiles make one sub-query per tiny tile, e.g. in `ReTile`, each reading a whole input tile.
pub const MIN_TILE_SIZE_AXIS: usize = 64;

/// A tile size in pixels `[rows, columns]`.
/// Both axes must be at least 64 and at most 4096.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "[usize; 2]", into = "[usize; 2]")]
pub struct TileSize(geoengine_datatypes::raster::TileSize);

impl PartialSchema for TileSize {
    fn schema() -> utoipa::openapi::RefOr<utoipa::openapi::Schema> {
        use utoipa::openapi::schema::{ArrayBuilder, ObjectBuilder, SchemaType, Type};
        ArrayBuilder::new()
            .items(
                ObjectBuilder::new()
                    .schema_type(SchemaType::Type(Type::Integer))
                    .minimum(Some(MIN_TILE_SIZE_AXIS as f64))
                    .maximum(Some(MAX_TILE_SIZE_AXIS as f64)),
            )
            .min_items(Some(2))
            .max_items(Some(2))
            .description(Some(
                "A tile size in pixels `[rows, columns]`.\nBoth axes must be at least 64 and at most 4096.\nTiles start at the pixel edge nearest to (0, 0) unless a tile origin is set, not at the corner of a file or of the data, so a tile size equal to a file's size gives one tile per file only with the file's corner as tile origin.",
            ))
            .examples([serde_json::json!([512, 512])])
            .into()
    }
}

impl ToSchema for TileSize {}

impl TryFrom<[usize; 2]> for TileSize {
    type Error = String;

    fn try_from([y, x]: [usize; 2]) -> Result<Self, Self::Error> {
        if y > MAX_TILE_SIZE_AXIS || x > MAX_TILE_SIZE_AXIS {
            return Err(format!(
                "tile size {y}x{x} exceeds the maximum of {MAX_TILE_SIZE_AXIS} pixels per axis"
            ));
        }
        if y < MIN_TILE_SIZE_AXIS || x < MIN_TILE_SIZE_AXIS {
            return Err(format!(
                "tile size {y}x{x} is below the minimum of {MIN_TILE_SIZE_AXIS} pixels per axis"
            ));
        }
        geoengine_datatypes::raster::TileSize::new(y, x)
            .map(Self)
            .map_err(|e| e.to_string())
    }
}

impl From<TileSize> for [usize; 2] {
    fn from(value: TileSize) -> Self {
        value.0.into_inner()
    }
}

impl From<geoengine_datatypes::raster::TileSize> for TileSize {
    fn from(value: geoengine_datatypes::raster::TileSize) -> Self {
        Self(value)
    }
}

impl From<TileSize> for geoengine_datatypes::raster::TileSize {
    fn from(value: TileSize) -> Self {
        value.0
    }
}
