use crate::api::model::datatypes::{
    AxisLabels, BoundingBox2D, Coordinate2D, SpatialReference, SpatialReferenceAuthority,
};
use crate::contexts::ApplicationContext;
use crate::util::extractors::Path;
use crate::util::route_filter::RouteFilter;
use crate::util::server::AppState;
use crate::util::server::routes;
use crate::{error::Error, error::Result};
use axum::Json;
use axum::extract::{FromRequestParts, State};
use geoengine_datatypes::error::ErrorReport;
use geoengine_datatypes::operations::reproject::ReprojectClipped;
use geoengine_datatypes::primitives::{AxisAlignedRectangle, SpatialPartition2D};
use geoengine_datatypes::spatial_reference::{
    CoordinateProjection, CrsMetadata, CrsMetadataLookup, DefaultCoordinateProjector,
    MixedCrsMetadataProvider, ProjCrsMetadataProvider, ProjDefinition, ProjJsonCrs,
};
use geoengine_datatypes::util::FiniteF64;
use serde::{Deserialize, Serialize};
use std::str::FromStr;
use std::sync::Arc;
use tracing::warn;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;

pub(crate) fn init_spatial_reference_routes<C>(filter: &RouteFilter) -> OpenApiRouter<AppState<C>>
where
    C: ApplicationContext,
    C::Session: FromRequestParts<AppState<C>> + Send,
{
    routes!(
        OpenApiRouter::new(),
        filter,
        get_spatial_reference_specification_handler,
    )
}

/// The specification of a spatial reference, where extent and axis labels are given
/// in natural order (x, y) = (east, north)
#[derive(Deserialize, Serialize, Debug, Clone, PartialEq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SpatialReferenceSpecification {
    pub name: String,
    #[schema(value_type = String)]
    pub spatial_reference: SpatialReference,
    pub proj_string: String,
    pub extent: BoundingBox2D,
    pub axis_labels: Option<AxisLabels>,
    pub axis_order: Option<AxisOrder>,
}

#[derive(Debug, Deserialize, Serialize, Clone, Copy, PartialEq, Eq, ToSchema)]
#[serde(rename_all = "camelCase")]
pub enum AxisOrder {
    NorthEast,
    EastNorth,
}

impl AxisOrder {
    pub fn xy_to_native_order<T: Copy>(self, input: [T; 2]) -> [T; 2] {
        match &self {
            AxisOrder::EastNorth => input,
            AxisOrder::NorthEast => [input[1], input[0]],
        }
    }
}

/// Returns the name, PROJ string, extent and axis order of a spatial reference.
#[allow(
    clippy::unused_async, // the function signature of request handlers requires it
    clippy::no_effect_underscore_binding // need `_session` to quire authentication
)]
#[utoipa::path(
    tag = "Spatial References",
    get,
    path = "/spatialReferenceSpecification/{srsString}",
    responses(
        (status = 200, description = "OK", body = SpatialReferenceSpecification,
            example = json!({
                "name": "WGS 84",
                "spatialReference": "EPSG:4326",
                "projString": "+proj=longlat +datum=WGS84 +no_defs +type=crs",
                "extent": {
                    "lowerLeftCoordinate": {
                        "x": -180.0,
                        "y": -90.0
                    },
                    "upperRightCoordinate": {
                        "x": 180.0,
                        "y": 90.0
                    }
                },
                "axisLabels": [
                    "Geodetic longitude",
                    "Geodetic latitude"
                ],
                "axisOrder": "northEast"
            })
        )
    ),
    params(
        ("srsString" = String, Path, example = "EPSG:4326")
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn get_spatial_reference_specification_handler<C: ApplicationContext>(
    State(state): State<AppState<C>>,
    Path(srs_string): Path<String>,
    _session: C::Session,
) -> Result<Json<SpatialReferenceSpecification>> {
    let spatial_ref = SpatialReference::from_str(&srs_string)?;
    state
        .app_ctx
        .spatial_reference_cache()
        .specification(spatial_ref)
        .map(Json)
}

/// What PROJ resolved about spatial references, kept for the lifetime of the application
/// context and shared with the execution contexts, so that requests and operators do not ask PROJ
/// and its SQLite database again.
///
/// - `crs_metadata`: the metadata, e.g., the area of use, of spatial references outside the static
///   registry of `crs-constants`, which knows those of EPSG and ESRI without PROJ
///   (see [`MixedCrsMetadataProvider`]),
/// - `proj_definitions`: the definitions as PROJJSON and PROJ string, which only PROJ knows,
/// - `crs84_bounds`: the bounds of data in CRS84, which PROJ reprojects.
///
/// The first two keep successes only, so that an unknown spatial reference gives the same error
/// every time and requests with arbitrary codes do not fill them. Each is bounded by its capacity
/// in the settings (`[spatial_reference_cache]`).
#[derive(Clone, Debug)]
pub struct SpatialReferenceCache {
    crs_metadata: moka::sync::Cache<SpatialReference, CrsMetadata>,
    /// The PROJJSON as text: parsed, it takes about seven times the memory
    proj_definitions: moka::sync::Cache<SpatialReference, Arc<ProjDefinition>>,
    crs84_bounds: moka::sync::Cache<Crs84BoundsKey, Option<SpatialPartition2D>>,
}

/// The memory that moka needs per entry besides its key and value, measured as 210–300 bytes
const CACHE_ENTRY_OVERHEAD_BYTES: usize = 256;

/// A cache that holds entries of at most `size_in_mb` megabytes, by the bytes that `weigh` estimates
fn cache_in_mb<K, V>(size_in_mb: u64, weigh: fn(&V) -> usize) -> moka::sync::Cache<K, V>
where
    K: std::hash::Hash + Eq + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    moka::sync::Cache::builder()
        .max_capacity(size_in_mb.saturating_mul(1024 * 1024))
        .weigher(move |_key: &K, value: &V| {
            let bytes = std::mem::size_of::<K>() + weigh(value) + CACHE_ENTRY_OVERHEAD_BYTES;
            u32::try_from(bytes).unwrap_or(u32::MAX)
        })
        .build()
}

/// Bounds in a spatial reference, as key of their bounds in CRS84.
/// A [`SpatialPartition2D`] has `f64` coordinates, which are neither `Eq` nor `Hash`.
// TODO: take the `SpatialPartition2D` as it is, once it is `Eq` and `Hash`
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Crs84BoundsKey {
    spatial_reference: SpatialReference,
    upper_left: FiniteCoordinate2D,
    lower_right: FiniteCoordinate2D,
}

impl Crs84BoundsKey {
    /// The key of `bounds`, unless one of their coordinates is not finite
    fn new(spatial_reference: SpatialReference, bounds: SpatialPartition2D) -> Option<Self> {
        Some(Self {
            spatial_reference,
            upper_left: FiniteCoordinate2D::new(bounds.upper_left())?,
            lower_right: FiniteCoordinate2D::new(bounds.lower_right())?,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct FiniteCoordinate2D {
    x: FiniteF64,
    y: FiniteF64,
}

impl FiniteCoordinate2D {
    fn new(coordinate: geoengine_datatypes::primitives::Coordinate2D) -> Option<Self> {
        Some(Self {
            x: FiniteF64::new(coordinate.x).ok()?,
            y: FiniteF64::new(coordinate.y).ok()?,
        })
    }
}

/// A CRS definition as PROJJSON object
pub type ProjJsonObject = serde_json::Map<String, serde_json::Value>;

impl SpatialReferenceCache {
    pub fn new(sizes: crate::config::SpatialReferenceCache) -> Self {
        Self {
            crs_metadata: cache_in_mb(sizes.crs_metadata_size_in_mb, std::mem::size_of_val),
            proj_definitions: cache_in_mb(sizes.proj_definitions_size_in_mb, |definition| {
                std::mem::size_of_val(definition.as_ref())
                    + definition.projjson.len()
                    + definition.proj_string.as_ref().map_or(0, String::len)
            }),
            crs84_bounds: cache_in_mb(sizes.crs84_bounds_size_in_mb, std::mem::size_of_val),
        }
    }

    /// Returns the name, PROJ string, extent and axis order of a spatial reference.
    pub fn specification(
        &self,
        spatial_reference: SpatialReference,
    ) -> Result<SpatialReferenceSpecification> {
        if let Some(sref) = custom_spatial_reference_specification(spatial_reference) {
            return Ok(sref);
        }

        let unknown = || Error::UnknownSrsString {
            srs_string: spatial_reference.srs_string(),
        };
        let definition = self.proj_definition(spatial_reference)?;
        let (crs, axis_order) = east_north_crs(spatial_reference, &definition)?;
        let proj_string = definition.proj_string.clone().ok_or_else(unknown)?;

        let extent: geoengine_datatypes::primitives::BoundingBox2D = self
            .lookup(spatial_reference.into())?
            .area_of_use_projected()?;

        let [first, second] = [0, 1].map(|i| crs.axes()[i].name.clone());
        let axis_labels = match axis_order {
            AxisOrder::EastNorth => (first, second),
            AxisOrder::NorthEast => (second, first),
        };
        Ok(SpatialReferenceSpecification {
            axis_order: Some(axis_order),
            name: crs.name,
            spatial_reference,
            proj_string,
            extent: extent.into(),
            axis_labels: Some(axis_labels.into()),
        })
    }

    /// Returns the definition of a spatial reference as PROJJSON, as PROJ exports it.
    ///
    /// PROJ resolves the definition of
    /// [`geoengine_datatypes::spatial_reference::SpatialReference::proj_string`], e.g.,
    /// `ESRI:102033` from its database, once per reference.
    pub fn projjson(&self, spatial_reference: SpatialReference) -> Result<ProjJsonObject> {
        serde_json::from_str(&self.proj_definition(spatial_reference)?.projjson).map_err(|_| {
            Error::UnknownSrsString {
                srs_string: spatial_reference.srs_string(),
            }
        })
    }

    /// The definition of `spatial_reference` that PROJ exports, asked once per reference.
    fn proj_definition(&self, spatial_reference: SpatialReference) -> Result<Arc<ProjDefinition>> {
        if let Some(definition) = self.proj_definitions.get(&spatial_reference) {
            return Ok(definition);
        }

        let definition = Arc::new(ProjDefinition::lookup(spatial_reference.into()).map_err(
            |_| Error::UnknownSrsString {
                srs_string: spatial_reference.srs_string(),
            },
        )?);

        self.proj_definitions
            .insert(spatial_reference, definition.clone());
        Ok(definition)
    }

    /// Returns `bounds` in `spatial_reference`, reprojected to WGS 84 longitude/latitude (CRS84),
    /// clipped to the area of use of the spatial reference.
    ///
    /// It is `None` if the bounds lie outside the area of use, or if they cannot be reprojected,
    /// e.g., because they are not finite.
    /// PROJ reprojects each spatial reference and bounds once, as long as they stay in the cache.
    /// Since the result does not change, failures are kept too, and logged only once.
    pub fn crs84_bounds(
        &self,
        spatial_reference: geoengine_datatypes::spatial_reference::SpatialReference,
        bounds: SpatialPartition2D,
    ) -> Option<SpatialPartition2D> {
        let key = Crs84BoundsKey::new(spatial_reference.into(), bounds)?;
        if let Some(crs84_bounds) = self.crs84_bounds.get(&key) {
            return crs84_bounds;
        }

        let crs84_bounds = match DefaultCoordinateProjector::from_known_srs(
            spatial_reference,
            geoengine_datatypes::spatial_reference::SpatialReference::epsg_4326(),
        )
        .and_then(|projector| bounds.reproject_clipped(&projector, self))
        {
            Ok(Some(crs84_bounds)) => Some(crs84_bounds),
            Ok(None) => {
                warn!(
                    spatial_reference = %spatial_reference,
                    "The bounds lie outside the area of use of their CRS"
                );
                None
            }
            Err(error) => {
                warn!(
                    spatial_reference = %spatial_reference,
                    error = %ErrorReport::new(&error),
                    "Cannot reproject the bounds to CRS84"
                );
                None
            }
        };

        self.crs84_bounds.insert(key, crs84_bounds);
        crs84_bounds
    }

    /// Returns the axis order of a spatial reference, the same as its specification has, but
    /// without building its name, PROJ string and extent.
    ///
    /// Custom references come first, then the metadata, which the static registry knows for EPSG
    /// and ESRI codes without PROJ, then the PROJJSON from PROJ.
    pub fn axis_order(&self, spatial_reference: SpatialReference) -> Result<AxisOrder> {
        if let Some(spec) = custom_spatial_reference_specification(spatial_reference) {
            return spec
                .axis_order
                .ok_or_else(|| Error::AxisOrderingNotKnownForSrs {
                    srs_string: spatial_reference.srs_string(),
                });
        }

        let metadata_axis_order = self
            .lookup(spatial_reference.into())
            .ok()
            .and_then(|metadata| metadata.axis_order());
        let axis_order = match metadata_axis_order {
            Some(axis_order) => Some(axis_order.into()),
            None => {
                let definition = self.proj_definition(spatial_reference)?;
                Some(east_north_crs(spatial_reference, &definition)?.1)
            }
        };
        axis_order.ok_or_else(|| Error::AxisOrderingNotKnownForSrs {
            srs_string: spatial_reference.srs_string(),
        })
    }
}

/// The CRS of `definition` and the order of its first two axes. Geo Engine knows only axes that
/// point east and north, so any other CRS is unknown.
fn east_north_crs(
    spatial_reference: SpatialReference,
    definition: &ProjDefinition,
) -> Result<(ProjJsonCrs, AxisOrder)> {
    let crs: ProjJsonCrs =
        serde_json::from_str(&definition.projjson).map_err(|_| Error::UnknownSrsString {
            srs_string: spatial_reference.srs_string(),
        })?;
    let axis_order = crs.axis_order().ok_or_else(|| Error::UnknownSrsString {
        srs_string: spatial_reference.srs_string(),
    })?;
    Ok((crs, axis_order.into()))
}

/// The sizes of the tests, as the defaults of the settings
#[cfg(test)]
impl Default for SpatialReferenceCache {
    fn default() -> Self {
        Self::new(crate::config::SpatialReferenceCache {
            crs_metadata_size_in_mb: 1,
            proj_definitions_size_in_mb: 4,
            crs84_bounds_size_in_mb: 1,
        })
    }
}

/// The metadata from the static registry, else from PROJ via `crs_metadata`
impl CrsMetadataLookup for SpatialReferenceCache {
    fn lookup(
        &self,
        spatial_reference: geoengine_datatypes::spatial_reference::SpatialReference,
    ) -> geoengine_datatypes::util::Result<CrsMetadata> {
        MixedCrsMetadataProvider::new(CachedProjCrsMetadataProvider(&self.crs_metadata))
            .lookup(spatial_reference)
    }
}

/// Asks PROJ once per spatial reference and keeps what it resolved
#[derive(Debug)]
struct CachedProjCrsMetadataProvider<'c>(&'c moka::sync::Cache<SpatialReference, CrsMetadata>);

impl CrsMetadataLookup for CachedProjCrsMetadataProvider<'_> {
    fn lookup(
        &self,
        spatial_reference: geoengine_datatypes::spatial_reference::SpatialReference,
    ) -> geoengine_datatypes::util::Result<CrsMetadata> {
        if let Some(metadata) = self.0.get(&SpatialReference::from(spatial_reference)) {
            return Ok(metadata);
        }
        let metadata = ProjCrsMetadataProvider.lookup(spatial_reference)?;
        self.0
            .insert(SpatialReference::from(spatial_reference), metadata);
        Ok(metadata)
    }
}

impl From<geoengine_datatypes::spatial_reference::AxisOrder> for AxisOrder {
    fn from(axis_order: geoengine_datatypes::spatial_reference::AxisOrder) -> Self {
        match axis_order {
            geoengine_datatypes::spatial_reference::AxisOrder::EastNorth => AxisOrder::EastNorth,
            geoengine_datatypes::spatial_reference::AxisOrder::NorthEast => AxisOrder::NorthEast,
        }
    }
}

/// custom spatial references not known by proj or that shall be overriden
fn custom_spatial_reference_specification(
    spatial_ref: SpatialReference,
) -> Option<SpatialReferenceSpecification> {
    // TODO: provide a generic storage for custom spatial reference specifications
    match spatial_ref.srs_string().to_uppercase().as_str() {
        "SR-ORG:81" => Some(SpatialReferenceSpecification {
            name: "GEOS - GEOstationary Satellite".to_owned(),
            spatial_reference: SpatialReference::new(SpatialReferenceAuthority::SrOrg, 81),
            // the same definition as the PROJJSON of `SpatialReferenceCache::projjson`
            proj_string: geoengine_datatypes::spatial_reference::SpatialReference::from(
                spatial_ref,
            )
            .proj_string()
            .ok()?,
            extent: BoundingBox2D {
                lower_left_coordinate: Coordinate2D {
                    x: -5_568_748.276,
                    y: -5_568_748.276,
                },
                upper_right_coordinate: Coordinate2D {
                    x: 5_568_748.276,
                    y: 5_568_748.276,
                },
            },
            axis_labels: None,
            axis_order: Some(AxisOrder::EastNorth),
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contexts::PostgresContext;
    use crate::contexts::Session;
    use crate::ge_context;
    use crate::users::UserAuth;
    use crate::util::tests::send_test_request;
    use crate::util::tests::{Bearer, TestRequest, read_body_json_as};
    use axum::http::header;
    use float_cmp::assert_approx_eq;
    use geoengine_datatypes::primitives::BoundingBox2D;
    use geoengine_datatypes::spatial_reference::StaticCrsMetadataProvider;
    use geoengine_datatypes::spatial_reference::{SpatialReference, SpatialReferenceAuthority};
    use tokio_postgres::NoTls;

    fn spatial_reference_specification(
        spatial_reference: crate::api::model::datatypes::SpatialReference,
    ) -> Result<SpatialReferenceSpecification> {
        SpatialReferenceCache::default().specification(spatial_reference)
    }

    /// The number of entries, after the cache has applied all pending inserts
    fn entries<K, V>(cache: &moka::sync::Cache<K, V>) -> u64
    where
        K: std::hash::Hash + Eq + Send + Sync + 'static,
        V: Clone + Send + Sync + 'static,
    {
        cache.run_pending_tasks();
        cache.entry_count()
    }

    /// What `spatial_reference_specification` returned before it was cached; the regression baseline
    /// for the axis order lookups. Extents are compared to 0.001, like the static `crs-constants`.
    #[test]
    #[allow(clippy::too_many_lines, reason = "a table of expected values")]
    fn it_keeps_the_specifications_of_common_spatial_references() {
        let expected = [
            (
                "EPSG:4326",
                "WGS 84",
                "+proj=longlat +datum=WGS84 +no_defs +type=crs",
                [-180., -90., 180., 90.],
                Some(("Geodetic longitude", "Geodetic latitude")),
                Some(AxisOrder::NorthEast),
            ),
            (
                "EPSG:3857",
                "WGS 84 / Pseudo-Mercator",
                "+proj=merc +a=6378137 +b=6378137 +lat_ts=0 +lon_0=0 +x_0=0 +y_0=0 +k=1 +units=m +nadgrids=@null +wktext +no_defs +type=crs",
                [
                    -20_037_508.343,
                    -20_048_966.104,
                    20_037_508.343,
                    20_048_966.104,
                ],
                Some(("Easting", "Northing")),
                Some(AxisOrder::EastNorth),
            ),
            (
                "EPSG:25832",
                "ETRS89 / UTM zone 32N",
                "+proj=utm +zone=32 +ellps=GRS80 +units=m +no_defs +type=crs",
                [239_323.445, 4_290_144.086, 761_545.651, 9_365_801.909],
                Some(("Easting", "Northing")),
                Some(AxisOrder::EastNorth),
            ),
            (
                "EPSG:32632",
                "WGS 84 / UTM zone 32N",
                "+proj=utm +zone=32 +datum=WGS84 +units=m +no_defs +type=crs",
                [166_021.443, 0., 833_978.557, 9_329_005.182],
                Some(("Easting", "Northing")),
                Some(AxisOrder::EastNorth),
            ),
            (
                "EPSG:3035",
                "ETRS89-extended / LAEA Europe",
                "+proj=laea +lat_0=52 +lon_0=10 +x_0=4321000 +y_0=3210000 +ellps=GRS80 +units=m +no_defs +type=crs",
                [-146_473.113, 196_462.701, 7_824_928.564, 6_971_477.485],
                Some(("Easting", "Northing")),
                Some(AxisOrder::NorthEast),
            ),
            (
                "EPSG:4258",
                "ETRS89",
                "+proj=longlat +ellps=GRS80 +no_defs +type=crs",
                [-16.1, 32.88, 40.18, 84.73],
                Some(("Geodetic longitude", "Geodetic latitude")),
                Some(AxisOrder::NorthEast),
            ),
            (
                "EPSG:31467",
                "DHDN / 3-degree Gauss-Kruger zone 3",
                "+proj=tmerc +lat_0=0 +lon_0=9 +k=1 +x_0=3500000 +y_0=0 +ellps=bessel +units=m +no_defs +type=crs",
                [3_386_568.198, 5_236_824.133, 3_614_339.428, 6_107_852.276],
                Some(("Easting", "Northing")),
                Some(AxisOrder::NorthEast),
            ),
            (
                "ESRI:54009",
                "World_Mollweide",
                "+proj=moll +lon_0=0 +x_0=0 +y_0=0 +datum=WGS84 +units=m +no_defs +type=crs",
                [
                    -18_040_095.696,
                    -9_020_047.848,
                    18_040_095.696,
                    9_020_047.848,
                ],
                Some(("Easting", "Northing")),
                Some(AxisOrder::EastNorth),
            ),
            (
                "SR-ORG:81",
                "GEOS - GEOstationary Satellite",
                "+proj=geos +lon_0=0 +h=35785831 +x_0=0 +y_0=0 +ellps=WGS84 +units=m +no_defs +type=crs",
                [-5_568_748.276, -5_568_748.276, 5_568_748.276, 5_568_748.276],
                None,
                Some(AxisOrder::EastNorth),
            ),
        ];
        for (srs, name, proj_string, [x1, y1, x2, y2], axis_labels, axis_order) in expected {
            let spec =
                spatial_reference_specification(SpatialReference::from_str(srs).unwrap().into())
                    .unwrap();
            assert_eq!(
                spec.spatial_reference,
                SpatialReference::from_str(srs).unwrap().into(),
                "{srs}"
            );
            assert_eq!(spec.name, name, "{srs}");
            assert_eq!(spec.proj_string, proj_string, "{srs}");
            assert_approx_eq!(
                BoundingBox2D,
                spec.extent.into(),
                BoundingBox2D::new_unchecked((x1, y1).into(), (x2, y2).into()),
                epsilon = 0.001
            );
            assert_eq!(
                spec.axis_labels,
                axis_labels.map(|(a, b)| (a.to_owned(), b.to_owned()).into()),
                "{srs}"
            );
            assert_eq!(spec.axis_order, axis_order, "{srs}");
        }
    }

    /// Axes that do not point east and north, e.g., south or west, and unknown codes are unknown
    #[test]
    fn it_keeps_unknown_spatial_references_unknown() {
        for srs in ["EPSG:3413", "EPSG:2299", "EPSG:99999"] {
            let result =
                spatial_reference_specification(SpatialReference::from_str(srs).unwrap().into());
            assert!(
                matches!(&result, Err(Error::UnknownSrsString { srs_string }) if srs_string == srs),
                "{srs}: {result:?}"
            );
        }
    }

    #[test]
    fn it_caches_known_spatial_references_only() {
        let cache = SpatialReferenceCache::default();
        let known = SpatialReference::from_str("ESRI:54009").unwrap().into();
        let first = cache.specification(known).unwrap();
        assert_eq!(cache.specification(known).unwrap(), first);
        assert_eq!(first, spatial_reference_specification(known).unwrap());
        assert_eq!(entries(&cache.proj_definitions), 1);
        assert_eq!(
            entries(&cache.crs_metadata),
            0,
            "the static registry knows the metadata of ESRI:54009"
        );

        let unknown = SpatialReference::from_str("EPSG:99999").unwrap().into();
        for _ in 0..2 {
            assert!(matches!(
                cache.specification(unknown),
                Err(Error::UnknownSrsString { .. })
            ));
        }
        assert_eq!(entries(&cache.proj_definitions), 1);
    }

    #[test]
    fn it_caches_the_projjson_of_known_spatial_references_only() {
        let cache = SpatialReferenceCache::default();
        for srs in ["ESRI:102033", "SR-ORG:81"] {
            let spatial_reference = SpatialReference::from_str(srs).unwrap().into();
            let first = cache.projjson(spatial_reference).unwrap();
            assert_eq!(first["type"], "ProjectedCRS", "{srs}");
            assert_eq!(cache.projjson(spatial_reference).unwrap(), first, "{srs}");
        }
        assert_eq!(entries(&cache.proj_definitions), 2);

        let unknown = SpatialReference::from_str("IAU2000:49900").unwrap().into();
        for _ in 0..2 {
            assert!(matches!(
                cache.projjson(unknown),
                Err(Error::UnknownSrsString { .. })
            ));
        }
        assert_eq!(entries(&cache.proj_definitions), 2);
    }

    #[test]
    fn it_caches_the_crs84_bounds_including_those_outside_the_area_of_use() {
        use geoengine_datatypes::spatial_reference::SpatialReference as DataSpatialReference;

        let cache = SpatialReferenceCache::default();
        let esri_102033 = DataSpatialReference::from_str("ESRI:102033").unwrap();
        let inside =
            SpatialPartition2D::new_unchecked((-5_000., 5_000.).into(), (5_000., -5_000.).into());
        let outside = SpatialPartition2D::new_unchecked(
            (15_000_000., 15_000_000.).into(),
            (15_010_000., 14_990_000.).into(),
        );

        // the origin of ESRI:102033 is at 60° W, 32° S
        let crs84 = cache.crs84_bounds(esri_102033, inside).unwrap();
        assert!(crs84.contains_coordinate(&(-60., -32.).into()), "{crs84:?}");
        assert!(cache.crs84_bounds(esri_102033, outside).is_none());
        assert_eq!(entries(&cache.crs84_bounds), 2);

        assert_eq!(cache.crs84_bounds(esri_102033, inside), Some(crs84));
        assert!(cache.crs84_bounds(esri_102033, outside).is_none());
        assert_eq!(entries(&cache.crs84_bounds), 2);
    }

    /// The spatial references of the regression tests above, known and unknown
    const BASELINE: [&str; 13] = [
        "EPSG:4326",
        "EPSG:3857",
        "EPSG:25832",
        "EPSG:32632",
        "EPSG:3035",
        "EPSG:4258",
        "EPSG:31467",
        "ESRI:54009",
        "SR-ORG:81",
        "EPSG:2263",
        "EPSG:3413",
        "EPSG:2299",
        "EPSG:99999",
    ];

    #[test]
    fn it_looks_up_the_axis_order_of_the_specification() {
        let cache = SpatialReferenceCache::default();
        for srs in BASELINE {
            let spatial_reference = SpatialReference::from_str(srs).unwrap().into();
            let expected = spatial_reference_specification(spatial_reference).and_then(|spec| {
                spec.axis_order.ok_or(Error::AxisOrderingNotKnownForSrs {
                    srs_string: srs.to_owned(),
                })
            });
            assert_eq!(
                format!("{:?}", cache.axis_order(spatial_reference)),
                format!("{expected:?}"),
                "{srs}"
            );
        }
    }

    #[test]
    fn it_asks_proj_only_for_spatial_references_outside_the_registry() {
        // every metadata and definition that PROJ resolves ends up in the cache
        let cache = SpatialReferenceCache::default();
        for srs in [
            "EPSG:3857",
            "EPSG:4326",
            "EPSG:31467",
            "ESRI:54009",
            "ESRI:102033",
        ] {
            let spatial_reference = SpatialReference::from_str(srs).unwrap().into();
            for _ in 0..10 {
                let _: BoundingBox2D = crate::api::ogc::util::OgcBoundingBox::new(1., 2., 3., 4.)
                    .bounds(spatial_reference, &cache)
                    .unwrap();
            }
        }
        assert_eq!(
            entries(&cache.crs_metadata) + entries(&cache.proj_definitions),
            0,
            "EPSG and ESRI codes of the registry need no PROJ"
        );

        // deprecated, so the registry does not know it
        let outside = SpatialReference::from_str("EPSG:2037").unwrap().into();
        for _ in 0..10 {
            assert_eq!(cache.axis_order(outside).unwrap(), AxisOrder::EastNorth);
        }
        assert_eq!(
            entries(&cache.crs_metadata),
            1,
            "PROJ is asked once per reference"
        );
    }

    #[test]
    fn it_keeps_failed_lookups_out_of_the_crs_metadata() {
        let cache = SpatialReferenceCache::default();
        let unknown =
            geoengine_datatypes::spatial_reference::SpatialReference::from_str("EPSG:99999")
                .unwrap();
        for _ in 0..2 {
            assert!(cache.lookup(unknown).is_err());
        }
        assert_eq!(entries(&cache.crs_metadata), 0);
    }

    /// The settings say how many entries a megabyte holds; the weights must stay close to that
    #[test]
    fn it_weighs_the_entries_as_the_settings_document() {
        let cache = SpatialReferenceCache::default();
        let weight = |weighted_size: u64, entries: u64| weighted_size / entries;

        let outside =
            geoengine_datatypes::spatial_reference::SpatialReference::from_str("EPSG:2037")
                .unwrap();
        cache.lookup(outside).unwrap();
        cache.crs_metadata.run_pending_tasks();
        let crs_metadata = weight(cache.crs_metadata.weighted_size(), 1);
        assert!((300..450).contains(&crs_metadata), "{crs_metadata} bytes");

        for srs in ["EPSG:4326", "EPSG:3035", "ESRI:102033", "ESRI:54009"] {
            cache
                .projjson(SpatialReference::from_str(srs).unwrap().into())
                .unwrap();
        }
        let proj_definitions = weight(
            {
                cache.proj_definitions.run_pending_tasks();
                cache.proj_definitions.weighted_size()
            },
            4,
        );
        assert!(
            (3_000..6_000).contains(&proj_definitions),
            "{proj_definitions} bytes"
        );

        let bounds =
            SpatialPartition2D::new_unchecked((-5_000., 5_000.).into(), (5_000., -5_000.).into());
        cache.crs84_bounds(outside, bounds);
        cache.crs84_bounds.run_pending_tasks();
        let crs84_bounds = weight(cache.crs84_bounds.weighted_size(), 1);
        assert!((300..400).contains(&crs84_bounds), "{crs84_bounds} bytes");
    }

    #[test]
    fn it_evicts_entries_beyond_its_size() {
        let cache = SpatialReferenceCache::new(crate::config::SpatialReferenceCache {
            crs_metadata_size_in_mb: 1,
            proj_definitions_size_in_mb: 1,
            crs84_bounds_size_in_mb: 1,
        });
        let esri_102033 = SpatialReference::from_str("ESRI:102033").unwrap().into();
        // the entries as `crs84_bounds` inserts them, without asking PROJ 5,000 times
        for i in 0..5_000 {
            let x = f64::from(i);
            let bounds = SpatialPartition2D::new_unchecked((x, 1.).into(), (x + 1., 0.).into());
            let key = Crs84BoundsKey::new(esri_102033, bounds).unwrap();
            cache.crs84_bounds.insert(key, Some(bounds));
        }
        cache.crs84_bounds.run_pending_tasks();
        assert!(cache.crs84_bounds.weighted_size() <= 1024 * 1024);
        assert!(
            (2_500..4_000).contains(&cache.crs84_bounds.entry_count()),
            "{} entries",
            cache.crs84_bounds.entry_count()
        );
    }

    /// Units with a conversion factor, e.g., US survey feet, are known
    #[test]
    fn it_knows_spatial_references_in_feet() {
        let cache = SpatialReferenceCache::default();
        for (srs, name) in [
            ("EPSG:2263", "NAD83 / New York Long Island (ftUS)"),
            (
                "ESRI:102645",
                "NAD_1983_StatePlane_California_V_FIPS_0405_Feet",
            ),
        ] {
            let spatial_reference = SpatialReference::from_str(srs).unwrap().into();
            let spec = cache.specification(spatial_reference).unwrap();
            assert_eq!(spec.name, name, "{srs}");
            assert!(spec.proj_string.contains("+units=us-ft"), "{srs}");
            assert_eq!(spec.axis_order, Some(AxisOrder::EastNorth), "{srs}");
            assert_eq!(
                cache.axis_order(spatial_reference).unwrap(),
                AxisOrder::EastNorth,
                "{srs}"
            );
            let meters_per_unit = cache
                .lookup(spatial_reference.into())
                .unwrap()
                .meters_per_unit()
                .get();
            assert_approx_eq!(f64, meters_per_unit, 0.304_800_609_6, epsilon = 1e-9);
        }
    }

    /// The registry was generated with pyproj; the server must give the same axis order and unit
    /// with the PROJ it links
    #[test]
    fn it_has_the_axis_order_and_unit_of_proj_for_every_code_of_the_registry() {
        // TODO: the generator takes every geographic CRS as degrees, these are in grad
        const GRAD: [&str; 9] = [
            "EPSG:4807",
            "EPSG:4810",
            "EPSG:4811",
            "EPSG:4816",
            "EPSG:4821",
            "EPSG:4901",
            "ESRI:37225",
            "ESRI:104139",
            "ESRI:104140",
        ];
        let mut checked = 0;
        let mut mismatches = Vec::new();
        let codes = (0..=u32::from(u16::MAX))
            .map(|code| (SpatialReferenceAuthority::Epsg, code))
            .chain((0..=200_000).map(|code| (SpatialReferenceAuthority::Esri, code)));
        for (authority, code) in codes {
            let spatial_reference =
                geoengine_datatypes::spatial_reference::SpatialReference::new(authority, code);
            let Some(metadata) = StaticCrsMetadataProvider::find(spatial_reference) else {
                continue;
            };
            if GRAD.contains(&spatial_reference.to_string().as_str()) {
                continue;
            }
            let crs = ProjDefinition::lookup(spatial_reference)
                .ok()
                .and_then(|definition| {
                    serde_json::from_str::<ProjJsonCrs>(&definition.projjson).ok()
                });
            let proj_order = crs.as_ref().and_then(ProjJsonCrs::axis_order);
            let proj_meters_per_unit = crs.as_ref().and_then(ProjJsonCrs::meters_per_unit);
            let static_meters_per_unit = metadata.meters_per_unit().get();
            let same_order = metadata
                .axis_order()
                .is_none_or(|static_order| proj_order == Some(static_order));
            let same_unit = proj_meters_per_unit.is_some_and(|meters| {
                (meters - static_meters_per_unit).abs() <= 1e-6 * static_meters_per_unit
            });
            if !same_order || !same_unit {
                mismatches.push((
                    spatial_reference.to_string(),
                    metadata.axis_order(),
                    proj_order,
                    static_meters_per_unit,
                    proj_meters_per_unit,
                ));
            }
            checked += 1;
        }
        assert!(
            checked > 5000,
            "the registry should know most EPSG and ESRI codes, got {checked}"
        );
        assert!(
            mismatches.is_empty(),
            "{} of {checked} differ: {mismatches:?}",
            mismatches.len()
        );
    }

    /// PROJ knows these codes but cannot write them as a PROJ string; this crashed the server
    #[test]
    fn it_rejects_spatial_references_without_a_proj_string() {
        let cache = SpatialReferenceCache::default();
        for srs in ["EPSG:22700", "EPSG:32600", "EPSG:32700"] {
            let spatial_reference = SpatialReference::from_str(srs).unwrap().into();
            assert!(
                matches!(
                    cache.specification(spatial_reference),
                    Err(Error::UnknownSrsString { .. })
                ),
                "{srs}"
            );
            assert_eq!(
                cache.axis_order(spatial_reference).unwrap(),
                AxisOrder::EastNorth,
                "{srs}"
            );
        }
    }

    #[ge_context::test]
    async fn get_spatial_reference(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let req = TestRequest::get()
            .uri("/spatialReferenceSpecification/EPSG:4326")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200);

        let spec: SpatialReferenceSpecification = read_body_json_as(res).await;
        assert_eq!(
            SpatialReferenceSpecification {
                name: "WGS 84".to_owned(),
                spatial_reference: SpatialReference::epsg_4326().into(),
                proj_string: "+proj=longlat +datum=WGS84 +no_defs +type=crs".to_owned(),
                extent: BoundingBox2D::new_unchecked((-180., -90.).into(), (180., 90.).into())
                    .into(),
                axis_labels: Some(
                    (
                        "Geodetic longitude".to_owned(),
                        "Geodetic latitude".to_owned()
                    )
                        .into()
                ),
                axis_order: Some(AxisOrder::NorthEast),
            },
            spec
        );
    }

    #[test]
    fn spec_webmercator() {
        let spec = spatial_reference_specification(
            SpatialReference::from_str("EPSG:3857").unwrap().into(),
        )
        .unwrap();
        assert_eq!(spec.name, "WGS 84 / Pseudo-Mercator");
        assert_eq!(
            spec.spatial_reference,
            SpatialReference::new(SpatialReferenceAuthority::Epsg, 3857).into()
        );
        assert_eq!(
            spec.proj_string,
            "+proj=merc +a=6378137 +b=6378137 +lat_ts=0 +lon_0=0 +x_0=0 +y_0=0 +k=1 +units=m +nadgrids=@null +wktext +no_defs +type=crs",
        );
        assert_approx_eq!(
            BoundingBox2D,
            spec.extent.into(),
            BoundingBox2D::new_unchecked(
                (-20_037_508.342_789_244, -20_048_966.104_014_6).into(),
                (20_037_508.342_789_244, 20_048_966.104_014_594).into()
            ),
            epsilon = 0.001 // NOTE: changed to match with shortened numbers in static crs-constants crate.
        );
        assert_eq!(
            spec.axis_labels,
            Some(("Easting".to_owned(), "Northing".to_owned()).into())
        );
        assert_eq!(spec.axis_order, Some(AxisOrder::EastNorth));
    }

    #[test]
    fn spec_wgs84() {
        let spec = spatial_reference_specification(
            SpatialReference::from_str("EPSG:4326").unwrap().into(),
        )
        .unwrap();
        assert_eq!(
            SpatialReferenceSpecification {
                name: "WGS 84".to_owned(),
                spatial_reference: SpatialReference::epsg_4326().into(),
                proj_string: "+proj=longlat +datum=WGS84 +no_defs +type=crs".to_owned(),
                extent: BoundingBox2D::new_unchecked((-180., -90.).into(), (180., 90.).into())
                    .into(),
                axis_labels: Some(
                    (
                        "Geodetic longitude".to_owned(),
                        "Geodetic latitude".to_owned()
                    )
                        .into()
                ),
                axis_order: Some(AxisOrder::NorthEast),
            },
            spec
        );
    }

    #[test]
    fn spec_utm32n() {
        let spec = spatial_reference_specification(
            SpatialReference::from_str("EPSG:32632").unwrap().into(),
        )
        .unwrap();
        assert_eq!(spec.name, "WGS 84 / UTM zone 32N");
        assert_eq!(
            spec.spatial_reference,
            SpatialReference::new(SpatialReferenceAuthority::Epsg, 32632).into()
        );
        assert_eq!(
            spec.proj_string,
            "+proj=utm +zone=32 +datum=WGS84 +units=m +no_defs +type=crs",
        );
        assert_approx_eq!(
            BoundingBox2D,
            spec.extent.into(),
            BoundingBox2D::new_unchecked(
                (166_021.443_080_539_64, 0.0).into(),
                (833_978.556_919_460_4, 9_329_005.182_447_437).into()
            ),
            epsilon = 0.001 // NOTE: changed to match with shortened numbers in static crs-constants crate.
        );

        assert_eq!(
            spec.axis_labels,
            Some(("Easting".to_owned(), "Northing".to_owned()).into())
        );
        assert_eq!(spec.axis_order, Some(AxisOrder::EastNorth));
    }

    #[test]
    fn spec_geos() {
        let spec = spatial_reference_specification(
            SpatialReference::from_str("SR-ORG:81").unwrap().into(),
        )
        .unwrap();
        assert_eq!(
            SpatialReferenceSpecification {
                name: "GEOS - GEOstationary Satellite".to_owned(),
                spatial_reference: SpatialReference::new(SpatialReferenceAuthority::SrOrg, 81)
                    .into(),
                proj_string: "+proj=geos +lon_0=0 +h=35785831 +x_0=0 +y_0=0 +ellps=WGS84 +units=m +no_defs +type=crs".into(),
                extent: BoundingBox2D::new_unchecked(
                    (-5_568_748.276, -5_568_748.276).into(),
                    (5_568_748.276, 5_568_748.276).into()
                )
                .into(),
                axis_labels: None,
                axis_order: Some(AxisOrder::EastNorth),
            },
            spec
        );
    }
}
