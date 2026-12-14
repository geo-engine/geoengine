use crate::api::model::services::SECRET_REPLACEMENT;
use crate::contexts::GeoEngineDb;
use crate::datasets::listing::ProvenanceOutput;
use crate::layers::external::{DataProvider, DataProviderDefinition, TypedDataProviderDefinition};
use async_trait::async_trait;
use geoengine_datatypes::dataset::DataProviderId;
use geoengine_datatypes::primitives::{
    CacheTtlSeconds, SpatialResolution, TimeDimension, TimeInterval,
};
use geoengine_datatypes::raster::RasterDataType;
use geoengine_datatypes::spatial_reference::SpatialReference;
use geoengine_operators::engine::{RasterBandDescriptor, SpatialGridDescriptor};
use geoengine_operators::source::gdal_worker_process::GdalProcessPool;
use postgres_types::{FromSql, ToSql};
use serde::{Deserialize, Serialize};
use std::{
    fmt,
    num::{NonZeroU32, NonZeroUsize},
    sync::Arc,
};

pub(crate) mod asset_probe;
mod auth;
mod cache;
pub(crate) mod common;
mod coordinator;
pub(crate) mod delegation;
mod grid;
mod listing;
mod loading_info;
mod storage;
mod ted;
mod throttles;
use cache::StacQueryCache;
pub(crate) use coordinator::StacClient;
pub use coordinator::StacRequestRegistry;
pub use grid::{ProjectedStacGrid, StacGrid, StacGridCell, StacGridCells};
pub use loading_info::{StacMultiBandMetaData, StacTileFile};
pub(crate) use ted::GrantRevision;

const DEFAULT_QUERY_TIMEOUT_SECS: i64 = 60;
const DEFAULT_PAGE_LIMIT: i64 = 100;
/// The default of the limits of parallel cell searches and asset header probes
const DEFAULT_MAX_CONCURRENCY: NonZeroUsize = NonZeroUsize::new(8).expect("not zero");

/// The positive number of parallel `what`, e.g. cell searches, since a limit of zero would never
/// make progress
fn positive_limit(limit: Option<i32>, what: &str) -> crate::error::Result<NonZeroUsize> {
    let Some(limit) = limit else {
        return Ok(DEFAULT_MAX_CONCURRENCY);
    };
    usize::try_from(limit)
        .ok()
        .and_then(NonZeroUsize::new)
        .ok_or_else(|| crate::error::Error::InvalidConfig {
            reason: format!("STAC max concurrent {what} must be positive"),
        })
}

fn validate_authentication(
    authentication: Option<&StacProviderAuthentication>,
) -> crate::error::Result<()> {
    if authentication.is_some_and(|authentication| authentication.password == SECRET_REPLACEMENT) {
        return Err(crate::error::Error::InvalidConfig {
            reason: "STAC authentication password must not be the secret replacement placeholder"
                .to_owned(),
        });
    }
    Ok(())
}

fn validate_s3_config(s3_config: Option<&StacProviderS3Config>) -> crate::error::Result<()> {
    if s3_config.is_some_and(|s3_config| {
        s3_config.access_key.as_deref() == Some(SECRET_REPLACEMENT)
            || s3_config.secret_key.as_deref() == Some(SECRET_REPLACEMENT)
    }) {
        return Err(crate::error::Error::InvalidConfig {
            reason: "STAC S3 credentials must not use the secret replacement placeholder"
                .to_owned(),
        });
    }
    Ok(())
}

/// Coarser assets need a factor of at least 2, and each band lists them finest first, so that
/// every factor names one file.
fn validate_coarser_assets(datasets: &[StacProviderDataset]) -> crate::error::Result<()> {
    for dataset in datasets {
        for band in &dataset.bands {
            let mut previous = 1;
            for coarser in &band.coarser_assets {
                if coarser.factor.get() <= previous {
                    return Err(crate::error::Error::InvalidConfig {
                        reason: format!(
                            "STAC coarser assets of band `{}` in dataset `{}` need factors of at least 2, finest first",
                            band.band_descriptor.name, dataset.name
                        ),
                    });
                }
                previous = coarser.factor.get();
            }
        }
    }
    Ok(())
}

fn validate_time_dimension(time_dimension: TimeDimension) -> crate::error::Result<()> {
    match time_dimension {
        TimeDimension::Regular(regular) if regular.step.step > 0 => Ok(()),
        TimeDimension::Regular(_) => Err(crate::error::Error::InvalidConfig {
            reason: "STAC regular time dimension step must be positive".to_owned(),
        }),
        TimeDimension::Irregular => {
            Err(crate::error::Error::StacIrregularTimeDimensionNotSupported)
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSql, FromSql)]
#[postgres(name = "StacDataProviderDefinition")]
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
    pub time_dimension: TimeDimension, // TODO: should this be on dataset level?
    pub datasets: Vec<StacProviderDataset>,
    /// Timeout in seconds for outgoing STAC API HTTP requests.
    #[serde(default = "default_query_timeout")]
    pub query_timeout_secs: i64,
    #[serde(default = "default_page_limit")]
    pub page_limit: i64,
    /// Optional output cache lifetime; omitted values use the global cache default.
    pub cache_ttl_secs: Option<CacheTtlSeconds>,
    /// Target square cell count per dataset CRS projected area of use for STAC metadata searches.
    #[serde(default)]
    pub stac_grid: Option<StacGrid>,
    /// STAC searches one loading info request runs in parallel; omitted values use 8.
    #[serde(default)]
    pub max_concurrent_cell_searches: Option<i32>,
    /// Whether the STAC server has the `datetime_frequency` aggregation and answers in the bucket
    /// size it is asked for with `datetime_frequency_interval` (e.g. CODE-DE; Earth Search and the
    /// Copernicus Data Space cannot).
    ///
    /// If set, the availability of a calendar comes from one aggregation over the view per
    /// `search_chunk_steps` time steps, at any zoom, instead of one search per grid cell and page
    /// (measured on CODE-DE for 100 days: 0.6-1.3 s instead of 27-42 s). Days without items are
    /// stored as empty for the grid cells inside the view, so their map tiles need no search. Map
    /// tiles and the boxes of a date on the map still search. Omitted values do not use it.
    ///
    /// The aggregation counts an item only in the time step of its start. Do not set it for a
    /// source whose items are longer than a time step, like composites of ten days on daily steps:
    /// their later steps would read as empty, so such an item is answered with an error. A shorter
    /// item that crosses the border of a step, like an orbit pass over midnight, is not rejected:
    /// its part in the later step can read as empty.
    #[serde(default)]
    pub datetime_frequency_aggregation: Option<bool>,
    /// The time of the datasets. Omitted values come from the temporal extent of the collection,
    /// so this is only needed where that is missing or wrong. Apps use it to ask no dates before
    /// the data starts.
    #[serde(default)]
    pub time_bounds: Option<TimeInterval>,
    /// Which item time decides the layer time steps an item belongs to; omitted values use
    /// [`StacItemTime::Datetime`].
    #[serde(default)]
    pub item_time: Option<StacItemTime>,
    /// Asset file headers one STAC search reads in parallel to complete missing grid
    /// metadata; omitted values use 8.
    #[serde(default)]
    pub max_concurrent_asset_probes: Option<i32>,
}

/// Which time of a STAC item decides the layer time steps it belongs to.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, ToSql, FromSql)]
#[postgres(name = "StacItemTime")]
#[serde(rename_all = "camelCase")]
pub enum StacItemTime {
    /// The item `datetime`, snapped to the time step that contains it.
    #[default]
    Datetime,
    /// The item's `start_datetime`/`end_datetime` range: the item belongs to every time step it
    /// overlaps, as composites over several days do. Items without a range use their `datetime`.
    Range,
}

fn default_query_timeout() -> i64 {
    DEFAULT_QUERY_TIMEOUT_SECS
}

fn default_page_limit() -> i64 {
    DEFAULT_PAGE_LIMIT
}

#[derive(Clone, Serialize, Deserialize, PartialEq)]
pub struct StacProviderS3Config {
    pub endpoint: String,
    pub access_key: Option<String>,
    pub secret_key: Option<String>,
}

impl fmt::Debug for StacProviderS3Config {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StacProviderS3Config")
            .field("endpoint", &self.endpoint)
            .field(
                "access_key",
                &self.access_key.as_ref().map(|_| "[REDACTED]"),
            )
            .field(
                "secret_key",
                &self.secret_key.as_ref().map(|_| "[REDACTED]"),
            )
            .finish()
    }
}

#[derive(Clone, Serialize, Deserialize, PartialEq)]
pub struct StacProviderAuthentication {
    pub endpoint: String,
    pub client_id: String,
    pub username: String,
    pub password: String,
}

impl fmt::Debug for StacProviderAuthentication {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("StacProviderAuthentication")
            .field("endpoint", &self.endpoint)
            .field("client_id", &self.client_id)
            .field("username", &self.username)
            .field("password", &"[REDACTED]")
            .finish()
    }
}

/// A geo engine dataset derived from a STAC collection.
/// As all bands and tiles of a geo engine data set must have the same data type, resolution and projection,
/// a stac collection will be split into multiple geo engine datasets if it contains bands with different data types, resolutions or projections.
/// In order to make them browsable they are defined as part of the stac provider definition.
///
/// TODO: different approach would be to just provide data type, resolution and projection + bands and compute all combinations as possible datasets,
/// but not all combinations actually exist and would lead to empty collection.
///
/// TODO: could also be gathered from collection api and probed from items
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSql, FromSql)]
#[postgres(name = "StacProviderDataset")]
pub struct StacProviderDataset {
    pub name: String, // TODO: derive from collection name + data type + resolution + projection?
    pub description: String,
    pub data_type: RasterDataType,
    pub resolution: SpatialResolution,
    pub projection: SpatialReference,
    pub spatial_grid: SpatialGridDescriptor, // TODO: this could be fetched from STAC, however it is dependent on the projection and the STAC collection API does not include this information for all projections but only the first one. so we would have to probe the items API...
    pub bands: Vec<StacProviderDatasetBand>,
}

/// A band inside a STAC asset.
///
/// *Addresses* the band in the asset files of a STAC collection:
/// [`asset_title`](StacAssetBand::asset_title) selects the asset file,
/// [`band_name`](StacAssetBand::band_name) selects the raster channel within
/// it.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, ToSql, FromSql)]
#[postgres(name = "StacAssetBand")]
pub struct StacAssetBand {
    /// The title of the STAC asset in the collection. Used to *address* the
    /// asset file that contains this band (matched against the STAC asset
    /// `title`).
    pub asset_title: String,
    /// The name of the band *within* the asset file.
    ///
    /// Matches the STAC `bands[].name` metadata (e.g. `B04`) to select the
    /// raster channel inside the asset. `None` for single-band assets.
    pub band_name: Option<String>,
}

/// A coarser asset that holds the same band as a dataset band, e.g. the 60 m
/// file of a band whose dataset has a resolution of 10 m.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct StacCoarserAsset {
    /// How many times coarser than the dataset's resolution the asset's pixels
    /// are, in both axes, e.g. 6 for 60 m files of a 10 m dataset. At least 2.
    pub factor: NonZeroU32,
    /// The band inside the coarser asset, addressed like
    /// [`StacProviderDatasetBand::asset_band`].
    pub asset_band: StacAssetBand,
}

/// The database representation of [`StacCoarserAsset`]. Postgres has no
/// unsigned integers, so the factor is a `bigint` that holds every `u32`.
#[derive(Debug, ToSql, FromSql)]
#[postgres(name = "StacCoarserAsset")]
struct StacCoarserAssetDbType {
    factor: i64,
    asset_band: StacAssetBand,
}

impl From<&StacCoarserAsset> for StacCoarserAssetDbType {
    fn from(value: &StacCoarserAsset) -> Self {
        Self {
            factor: i64::from(value.factor.get()),
            asset_band: value.asset_band.clone(),
        }
    }
}

impl TryFrom<StacCoarserAssetDbType> for StacCoarserAsset {
    type Error = crate::error::Error;

    fn try_from(value: StacCoarserAssetDbType) -> Result<Self, Self::Error> {
        let factor = u32::try_from(value.factor)
            .ok()
            .and_then(NonZeroU32::new)
            .ok_or_else(|| crate::error::Error::InvalidConfig {
                reason: format!("invalid STAC coarser asset factor {}", value.factor),
            })?;
        Ok(Self {
            factor,
            asset_band: value.asset_band,
        })
    }
}

geoengine_datatypes::delegate_from_to_sql!(StacCoarserAsset, StacCoarserAssetDbType);

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct StacProviderDatasetBand {
    /// The band inside the STAC asset that this dataset band reads from.
    ///
    /// This is the *addressing* information: which asset file
    /// ([`StacAssetBand::asset_title`]) and which raster channel within it
    /// ([`StacAssetBand::band_name`]).
    pub asset_band: StacAssetBand,
    /// The band descriptor of the resulting geo engine dataset layer.
    ///
    /// This is independent of [`Self::asset_band`], which *addresses* the band
    /// inside the asset files. During discovery it is populated with the same
    /// naming fallback (`asset_band.band_name`, then
    /// `asset_band.asset_title`) and a unitless measurement.
    pub band_descriptor: RasterBandDescriptor,
    /// Coarser assets with the same band, finest first.
    ///
    /// When the source reads an overview level, it reads the coarsest of these
    /// assets whose factor is not larger than the overview level instead of
    /// the asset at the dataset's resolution, so it transfers less data.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub coarser_assets: Vec<StacCoarserAsset>,
}

/// The database representation of [`StacProviderDatasetBand`]. Bands stored
/// before coarser assets existed have `NULL` there.
#[derive(Debug, ToSql, FromSql)]
#[postgres(name = "StacProviderDatasetBand")]
struct StacProviderDatasetBandDbType {
    asset_band: StacAssetBand,
    band_descriptor: RasterBandDescriptor,
    coarser_assets: Option<Vec<StacCoarserAsset>>,
}

impl From<&StacProviderDatasetBand> for StacProviderDatasetBandDbType {
    fn from(value: &StacProviderDatasetBand) -> Self {
        Self {
            asset_band: value.asset_band.clone(),
            band_descriptor: value.band_descriptor.clone(),
            coarser_assets: Some(value.coarser_assets.clone()),
        }
    }
}

impl From<StacProviderDatasetBandDbType> for StacProviderDatasetBand {
    fn from(value: StacProviderDatasetBandDbType) -> Self {
        Self {
            asset_band: value.asset_band,
            band_descriptor: value.band_descriptor,
            coarser_assets: value.coarser_assets.unwrap_or_default(),
        }
    }
}

geoengine_datatypes::delegate_from_to_sql!(StacProviderDatasetBand, StacProviderDatasetBandDbType);

impl StacProviderDatasetBand {
    /// Create a dataset band whose resulting result-descriptor band is
    /// unitless and named after the asset band using the discovery fallback
    /// ([`StacAssetBand::band_name`], else [`StacAssetBand::asset_title`]).
    pub fn new_unitless(asset_band: StacAssetBand) -> Self {
        let band_descriptor = RasterBandDescriptor::new_unitless(
            asset_band
                .band_name
                .clone()
                .unwrap_or_else(|| asset_band.asset_title.clone()),
        );
        Self {
            asset_band,
            band_descriptor,
            coarser_assets: Vec::new(),
        }
    }
}

impl StacDataProviderDefinition {
    pub(crate) async fn initialize_with_grant_revision<D: GeoEngineDb>(
        mut self,
        db: D,
        grant_revision: Arc<GrantRevision>,
    ) -> crate::error::Result<Box<dyn DataProvider>> {
        let authentication = self.authentication.take();
        validate_authentication(authentication.as_ref())?;
        let mut provider = StacDataProvider::from_definition_with_grant_revision(
            self,
            db.stac_request_registry().clone(),
            db.gdal_process_pool().clone(),
            grant_revision,
        )?;

        provider.client = if provider.client.access.is_some() {
            provider.client.with_lazy_authentication(authentication)
        } else {
            provider.client.with_authentication(authentication).await?
        };

        Ok(Box::new(provider))
    }
}

#[async_trait]
impl<D: GeoEngineDb> DataProviderDefinition<D> for StacDataProviderDefinition {
    async fn initialize(self: Box<Self>, db: D) -> crate::error::Result<Box<dyn DataProvider>> {
        let revision = db.stac_request_registry().provider_grant_revision(self.id);
        self.initialize_with_grant_revision(db, revision).await
    }

    fn type_name(&self) -> &'static str {
        "Stac"
    }

    fn name(&self) -> String {
        self.name.clone()
    }

    fn id(&self) -> DataProviderId {
        self.id
    }

    fn priority(&self) -> i16 {
        self.priority.unwrap_or(0)
    }

    async fn update(
        &self,
        new: TypedDataProviderDefinition,
    ) -> crate::error::Result<TypedDataProviderDefinition>
    where
        Self: Sized,
    {
        Ok(match new {
            TypedDataProviderDefinition::StacDataProviderDefinition(mut new) => {
                if let (Some(current_s3), Some(new_s3)) = (&self.s3_config, &mut new.s3_config) {
                    if new_s3.access_key.as_deref() == Some(SECRET_REPLACEMENT) {
                        new_s3.access_key.clone_from(&current_s3.access_key);
                    }

                    if new_s3.secret_key.as_deref() == Some(SECRET_REPLACEMENT) {
                        new_s3.secret_key.clone_from(&current_s3.secret_key);
                    }
                }

                if let (Some(current_authentication), Some(new_authentication)) =
                    (&self.authentication, &mut new.authentication)
                    && new_authentication.password == SECRET_REPLACEMENT
                {
                    new_authentication
                        .password
                        .clone_from(&current_authentication.password);
                }

                // Validate after replacing redacted values. This also covers
                // provider creation, where the generic insert path calls
                // `update` with the new provider as both `self` and `new`.
                validate_authentication(new.authentication.as_ref())?;
                validate_s3_config(new.s3_config.as_ref())?;
                delegation::DelegationPolicy::from_provider(&new)?;
                new.stac_grid.unwrap_or_default().validate()?;
                positive_limit(new.max_concurrent_cell_searches, "cell searches")?;
                positive_limit(new.max_concurrent_asset_probes, "asset probes")?;
                validate_time_dimension(new.time_dimension)?;
                validate_coarser_assets(&new.datasets)?;

                TypedDataProviderDefinition::StacDataProviderDefinition(new)
            }
            _ => new,
        })
    }
}

#[derive(Debug, Clone)]
pub struct StacDataProvider {
    id: DataProviderId,
    name: String,
    description: String,
    api_url: String,
    collection_name: String,
    s3_config: Option<StacProviderS3Config>,
    time_dimension: TimeDimension,
    datasets: Vec<StacProviderDataset>,
    page_limit: i64,
    cache_ttl_secs: Option<CacheTtlSeconds>,
    /// Shared HTTP client, reused across all requests for this provider.
    client: StacClient,
    /// In-memory cache for complete STAC cell results, keyed by dataset, integer
    /// projected-grid index, and regular layer time step.
    query_cache: Arc<StacQueryCache>,
    /// STAC searches one loading info request runs in parallel
    max_concurrent_cell_searches: NonZeroUsize,
    /// Asset file headers one STAC search reads in parallel
    max_concurrent_asset_probes: NonZeroUsize,
    item_time: StacItemTime,
    /// Whether the server answers `datetime_frequency` aggregations in the size asked for
    datetime_frequency_aggregation: bool,
    /// The time of the datasets from the definition, which overrides that of the collection
    time_bounds: Option<TimeInterval>,
    grid: StacGrid,
    /// Reads the headers of assets that lack grid metadata
    asset_prober: asset_probe::AssetProber,
    grant_revision: Arc<GrantRevision>,
}

impl StacDataProvider {
    /// Builds a provider from its persisted definition after validating its configuration.
    ///
    /// This standalone constructor creates its own request registry. Use
    /// [`Self::from_definition_with_request_registry`] to share quotas across providers.
    ///
    /// Authentication is installed asynchronously by [`StacDataProviderDefinition::initialize`].
    pub fn from_definition(
        definition: StacDataProviderDefinition,
        gdal_process_pool: Arc<GdalProcessPool>,
    ) -> crate::error::Result<Self> {
        Self::from_definition_with_request_registry(
            definition,
            StacRequestRegistry::new(),
            gdal_process_pool,
        )
    }

    /// Builds a provider with the registry shared by its application or standalone operation.
    pub fn from_definition_with_request_registry(
        definition: StacDataProviderDefinition,
        request_registry: StacRequestRegistry,
        gdal_process_pool: Arc<GdalProcessPool>,
    ) -> crate::error::Result<Self> {
        let revision = request_registry.provider_grant_revision(definition.id);
        Self::from_definition_with_grant_revision(
            definition,
            request_registry,
            gdal_process_pool,
            revision,
        )
    }

    fn from_definition_with_grant_revision(
        definition: StacDataProviderDefinition,
        request_registry: StacRequestRegistry,
        gdal_process_pool: Arc<GdalProcessPool>,
        grant_revision: Arc<GrantRevision>,
    ) -> crate::error::Result<Self> {
        validate_s3_config(definition.s3_config.as_ref())?;
        validate_time_dimension(definition.time_dimension)?;
        validate_coarser_assets(&definition.datasets)?;
        let grid = definition.stac_grid.unwrap_or_default().validate()?;
        let max_concurrent_cell_searches =
            positive_limit(definition.max_concurrent_cell_searches, "cell searches")?;
        let max_concurrent_asset_probes =
            positive_limit(definition.max_concurrent_asset_probes, "asset probes")?;

        let policy = delegation::DelegationPolicy::from_provider(&definition)?;
        let mut builder = reqwest::Client::builder().timeout(std::time::Duration::from_secs(
            definition.query_timeout_secs as u64,
        ));
        if policy.is_some() {
            builder = builder.redirect(reqwest::redirect::Policy::none());
        }
        let query_cache = Arc::new(request_registry.new_query_cache());
        let mut client = StacClient::new(builder.build()?, &definition.api_url, request_registry)?;
        client.access = policy.map(|policy| delegation::ProviderAccess {
            policy: Arc::new(policy),
            mode: delegation::AccessMode::Service,
        });

        Ok(Self {
            id: definition.id,
            name: definition.name,
            description: definition.description,
            api_url: definition.api_url,
            collection_name: definition.collection_name,
            s3_config: definition.s3_config,
            time_dimension: definition.time_dimension,
            datasets: definition.datasets,
            page_limit: definition.page_limit,
            client,
            cache_ttl_secs: definition.cache_ttl_secs,
            query_cache,
            max_concurrent_cell_searches,
            datetime_frequency_aggregation: definition
                .datetime_frequency_aggregation
                .unwrap_or(false),
            time_bounds: definition.time_bounds,
            max_concurrent_asset_probes,
            item_time: definition.item_time.unwrap_or_default(),
            grid,
            asset_prober: asset_probe::AssetProber::new(gdal_process_pool),
            grant_revision,
        })
    }

    fn file_access(&self) -> Option<Arc<delegation::FileAccess>> {
        self.client.access.clone().map(|access| {
            Arc::new(delegation::FileAccess {
                access,
                static_s3: self.s3_config.clone(),
                grants: self.client.request_registry.ted_grants.clone(),
                grant_revision: self.grant_revision.clone(),
                client: self.client.http_client().clone(),
            })
        })
    }

    pub(crate) fn uses_delegation(&self) -> bool {
        self.client.access.is_some()
    }

    pub(crate) async fn bind_session(
        &self,
        session: Option<Arc<dyn delegation::SessionAccess>>,
    ) -> crate::error::Result<Self> {
        let mut provider = self.clone();
        if let Some(access) = &mut provider.client.access {
            if !self.grant_revision.is_current() {
                return Err(crate::error::Error::StacDelegationUnavailable);
            }
            if let Some(session) = session {
                access.bind(session).await?;
            } else {
                access.mode = delegation::AccessMode::Unavailable;
            }
            if !self.grant_revision.is_current() {
                return Err(crate::error::Error::StacDelegationUnavailable);
            }
        }
        Ok(provider)
    }

    /// Replace the provider's shared metadata cache with the specified capacity and lifetime.
    /// A zero capacity retains in-flight sharing without caching completed results.
    #[must_use]
    pub fn with_query_cache_capacity(mut self, max_bytes: usize, ttl: std::time::Duration) -> Self {
        self.query_cache = Arc::new(StacQueryCache::new(max_bytes, ttl));
        self
    }
}

#[async_trait]
impl DataProvider for StacDataProvider {
    async fn clear_cache(&self) {
        self.query_cache.clear().await;
    }

    async fn provenance(
        &self,
        _id: &geoengine_datatypes::dataset::DataId,
    ) -> crate::error::Result<ProvenanceOutput> {
        Err(crate::error::Error::NotImplemented {
            message: "STAC provenance is not yet implemented".to_owned(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::coordinator::StacClientError;
    use super::*;
    use geoengine_operators::source::gdal_worker_process::NoopReadStatusListener;
    use httptest::{Expectation, Server, matchers::request, responders};
    use std::time::Duration;

    #[tokio::test]
    async fn it_injects_the_context_registry_into_independently_initialized_providers() {
        use bb8_postgres::{PostgresConnectionManager, bb8::Pool};
        use tokio_postgres::NoTls;

        // No connection is needed: STAC initialization obtains the registry from
        // its database handle without touching PostgreSQL or a remote STAC API.
        let pool = Pool::builder().build_unchecked(PostgresConnectionManager::new(
            tokio_postgres::Config::new(),
            NoTls,
        ));
        let request_registry = StacRequestRegistry::new();
        let db = crate::contexts::PostgresDb::new(
            pool,
            crate::users::UserSession::admin_session(),
            Arc::new(crate::layers::provider_registry::DataConnectorRegistry::default()),
            request_registry.clone(),
            crate::util::tests::gdal_process_pool_without_workers(),
            crate::users::OidcManager::default(),
        );
        let mut definition: StacDataProviderDefinition =
            serde_json::from_str::<crate::api::model::services::StacDataProviderDefinition>(
                include_str!("../../../../../test_data/provider_defs_api/stac_sentinel2.json"),
            )
            .unwrap()
            .into();
        definition.api_url = "https://context-owned-registry.test".to_owned();
        definition.authentication = None;
        definition.s3_config = None;
        let first = Box::new(definition.clone())
            .initialize(db.clone())
            .await
            .unwrap();
        definition.id = DataProviderId::from_u128(2);
        definition.collection_name = "another-collection".to_owned();
        let second = Box::new(definition).initialize(db).await.unwrap();
        let first = first
            .as_ref()
            .as_any()
            .downcast_ref::<StacDataProvider>()
            .unwrap();
        let second = second
            .as_ref()
            .as_any()
            .downcast_ref::<StacDataProvider>()
            .unwrap();
        let origin = url::Url::parse("https://context-owned-registry.test").unwrap();
        let expected = request_registry.shared(&origin, None).unwrap();
        let first_coordinator = first.client.request_registry.shared(&origin, None).unwrap();
        let second_coordinator = second
            .client
            .request_registry
            .shared(&origin, None)
            .unwrap();
        assert!(Arc::ptr_eq(&expected, &first_coordinator));
        assert!(Arc::ptr_eq(&expected, &second_coordinator));
    }

    #[tokio::test]
    async fn a_connector_loaded_before_an_update_cannot_bind_with_the_new_grant_revision() {
        let request_registry = StacRequestRegistry::new();
        let definition: StacDataProviderDefinition =
            serde_json::from_str::<crate::api::model::services::StacDataProviderDefinition>(
                include_str!("../../../../../test_data/provider_defs_api/stac_sentinel2.json"),
            )
            .unwrap()
            .into();
        let revision = request_registry.provider_grant_revision(definition.id);
        let mut old = StacDataProvider::from_definition_with_grant_revision(
            definition.clone(),
            request_registry.clone(),
            crate::util::tests::gdal_process_pool_without_workers(),
            revision.clone(),
        )
        .unwrap();
        let policy = serde_json::from_value(serde_json::json!({
            "issuer": "https://issuer.example/",
            "stac_origin": "https://catalog.example/",
            "ted_credentials_url": "https://ted.example/api/v1/credentials",
            "s3_endpoint": "https://storage.example/",
            "s3_buckets": ["data"],
            "duration_seconds": 3600,
        }))
        .unwrap();
        old.client.access = Some(delegation::ProviderAccess {
            policy: Arc::new(policy),
            mode: delegation::AccessMode::Service,
        });
        request_registry.invalidate_provider_grants(definition.id);
        let current = request_registry.provider_grant_revision(definition.id);

        assert!(!revision.is_current());
        assert!(current.is_current());
        assert!(matches!(
            old.bind_session(None).await,
            Err(crate::error::Error::StacDelegationUnavailable)
        ));
    }

    #[test]
    fn it_configures_the_cache_of_a_provider_with_the_settings_of_its_registry() {
        use geoengine_datatypes::util::test::TestDefault;

        let definition: StacDataProviderDefinition =
            serde_json::from_str::<crate::api::model::services::StacDataProviderDefinition>(
                include_str!("../../../../../test_data/provider_defs_api/stac_sentinel2.json"),
            )
            .unwrap()
            .into();
        let config = crate::config::StacCache {
            search_chunk_steps: std::num::NonZeroU32::new(11).unwrap(),
            max_footprint_searches: 7,
            ..crate::config::StacCache::test_default()
        };

        let configured = StacDataProvider::from_definition_with_request_registry(
            definition,
            StacRequestRegistry::new().with_config(config),
            crate::util::tests::gdal_process_pool_without_workers(),
        )
        .unwrap();

        let cache = &configured.query_cache;
        assert_eq!(cache.search_chunk_steps().get(), 11);
        assert_eq!(cache.max_footprint_searches(), 7);
    }

    type AuthenticationBucketArrivals =
        Arc<std::sync::Mutex<Vec<(&'static str, std::time::Instant)>>>;

    fn authentication_bucket_server(
        authenticated: bool,
    ) -> (httptest::Server, AuthenticationBucketArrivals) {
        use httptest::{
            Expectation, Server, all_of,
            matchers::{any, contains, not, request},
            responders,
        };
        use serde_json::json;
        use std::{sync::Mutex, time::Instant};

        let server = Server::run();
        // Separate token grants for matching credentials deliberately issue
        // different tokens. Renewed/independently issued tokens keep one bucket.
        let tokens = if authenticated {
            vec!["shared-first", "shared-second", "independent"]
        } else {
            vec!["independent"]
        };
        let token_count = tokens.len();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token"))
                .times(token_count)
                .respond_with(responders::cycle(
                    tokens
                        .into_iter()
                        .map(|token| {
                            Box::new(responders::json_encoded(json!({
                                "access_token": token, "expires_in": 3600
                            }))) as Box<dyn responders::Responder>
                        })
                        .collect(),
                )),
        );
        let arrivals = Arc::new(Mutex::new(Vec::new()));
        for (path, token) in [
            ("/probe", authenticated.then_some("shared-first")),
            ("/shared", authenticated.then_some("shared-second")),
            ("/independent", Some("independent")),
            ("/anonymous", None),
        ] {
            if path == "/anonymous" && !authenticated {
                continue;
            }
            let expectation = if let Some(token) = token {
                Expectation::matching(all_of![
                    request::method_path("GET", path),
                    request::headers(contains(("authorization", format!("Bearer {token}"))))
                ])
            } else {
                Expectation::matching(all_of![
                    request::method_path("GET", path),
                    request::headers(not(contains(("authorization", any()))))
                ])
            };
            let arrivals = arrivals.clone();
            server.expect(expectation.times(1).respond_with(move || {
                arrivals.lock().unwrap().push((path, Instant::now()));
                let response = responders::status_code(200).body("null");
                if path == "/probe" {
                    response
                        .append_header("x-ratelimit-limit", "10, 10;w=1, 60;w=60")
                        .append_header("x-ratelimit-remaining", "0")
                        .append_header("x-ratelimit-reset", "1")
                } else {
                    response
                }
            }));
        }
        (server, arrivals)
    }

    async fn authentication_bucket_contract(authenticated: bool) {
        use serde_json::Value;
        use std::time::{Duration, Instant};

        let (server, arrivals) = authentication_bucket_server(authenticated);
        let request_registry = StacRequestRegistry::new();
        let create_client = |username: Option<&str>| {
            let request_registry = request_registry.clone();
            let config = username.map(|username| StacProviderAuthentication {
                endpoint: server.url_str("/token"),
                client_id: "client".into(),
                username: username.into(),
                password: "password".into(),
            });
            let api_url = server.url_str("/");
            async move {
                StacClient::new(reqwest::Client::new(), &api_url, request_registry)
                    .unwrap()
                    .with_authentication(config)
                    .await
                    .unwrap()
            }
        };
        let first = create_client(authenticated.then_some("shared-user")).await;
        let same = create_client(authenticated.then_some("shared-user")).await;
        let other = create_client(Some("different-user")).await;
        let anonymous = create_client(None).await;
        let policy = crate::util::retry::RetryPolicy::new().stop_on_status(&[400, 404]);
        let exhausted = Instant::now();
        first
            .execute_json::<Value>(
                first.get(server.url_str("/probe")),
                &policy,
                &NoopReadStatusListener,
            )
            .await
            .unwrap();
        let waiting = same.execute_json::<Value>(
            same.get(server.url_str("/shared")),
            &policy,
            &NoopReadStatusListener,
        );
        tokio::pin!(waiting);
        assert!(
            tokio::time::timeout(Duration::from_millis(50), &mut waiting)
                .await
                .is_err(),
            "matching authentication must share the exhausted bucket"
        );
        tokio::time::timeout(
            Duration::from_millis(300),
            other.execute_json::<Value>(
                other.get(server.url_str("/independent")),
                &policy,
                &NoopReadStatusListener,
            ),
        )
        .await
        .expect("different authentication has an independent quota")
        .unwrap();
        if authenticated {
            tokio::time::timeout(
                Duration::from_millis(300),
                anonymous.execute_json::<Value>(
                    anonymous.get(server.url_str("/anonymous")),
                    &policy,
                    &NoopReadStatusListener,
                ),
            )
            .await
            .expect("anonymous quota is independent of authenticated quota")
            .unwrap();
        }
        tokio::time::timeout(Duration::from_secs(3), &mut waiting)
            .await
            .unwrap()
            .unwrap();
        let arrivals = arrivals.lock().unwrap();
        let shared_start = arrivals
            .iter()
            .find(|(path, _)| *path == "/shared")
            .unwrap()
            .1;
        assert!(shared_start.duration_since(exhausted) >= Duration::from_secs(1));
    }

    #[tokio::test]
    async fn it_shares_anonymous_rate_limits_across_clients() {
        authentication_bucket_contract(false).await;
    }

    #[tokio::test]
    async fn it_reuses_the_initialized_coordinator_across_clones() {
        use httptest::{Expectation, Server, matchers::request, responders};
        use serde_json::Value;
        use std::time::{Duration, Instant};

        let server = Server::run();
        for path in ["/items", "/next"] {
            server.expect(
                Expectation::matching(request::method_path("GET", path))
                    .times(1)
                    .respond_with(
                        responders::status_code(200)
                            .append_header("x-ratelimit-remaining", "0")
                            .append_header("x-ratelimit-reset", "1")
                            .body("null"),
                    ),
            );
        }
        let client = StacClient::new(
            reqwest::Client::new(),
            &server.url_str("/"),
            StacRequestRegistry::new(),
        )
        .unwrap();
        let cloned = client.clone();
        let policy = crate::util::retry::RetryPolicy::new().max_retries(1);
        let started = Instant::now();
        client
            .execute_json::<Value>(
                client.get(server.url_str("/items")),
                &policy,
                &NoopReadStatusListener,
            )
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(3),
            cloned.execute_json::<Value>(
                cloned.get(server.url_str("/next")),
                &policy,
                &NoopReadStatusListener,
            ),
        )
        .await
        .expect("the cloned client should proceed after the shared quota resets")
        .unwrap();
        assert!(started.elapsed() >= Duration::from_secs(1));
    }

    #[tokio::test]
    async fn it_shares_matching_authentication_and_isolates_other_credentials() {
        authentication_bucket_contract(true).await;
    }

    #[tokio::test]
    async fn it_authorizes_after_queue_wait_and_preserves_request_timeout() {
        use httptest::{
            Expectation, Server, all_of,
            matchers::{contains, request},
            responders,
        };
        use serde_json::json;
        use std::time::Duration;

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token"))
                .times(2)
                .respond_with(responders::cycle![
                    responders::json_encoded(json!({
                        "access_token": "initial", "refresh_token": "refresh",
                        "expires_in": 1
                    })),
                    responders::json_encoded(json!({
                        "access_token": "renewed", "refresh_token": "next-refresh",
                        "expires_in": 3600
                    })),
                ]),
        );
        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/probe"),
                request::headers(contains(("authorization", "Bearer initial"))),
            ])
            .times(1)
            .respond_with(
                responders::status_code(200)
                    .append_header("x-ratelimit-limit", "10, 10;w=1, 60;w=60")
                    .append_header("x-ratelimit-remaining", "0")
                    .append_header("x-ratelimit-reset", "1")
                    .body("null"),
            ),
        );
        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/queued"),
                request::headers(contains(("authorization", "Bearer renewed"))),
            ])
            .times(1)
            .respond_with(responders::status_code(200).body("null")),
        );
        let client = StacClient::new(
            reqwest::Client::new(),
            &server.url_str("/"),
            StacRequestRegistry::new(),
        )
        .unwrap()
        .with_authentication(Some(StacProviderAuthentication {
            endpoint: server.url_str("/token"),
            client_id: "client".into(),
            username: "user".into(),
            password: "password".into(),
        }))
        .await
        .unwrap();
        let queued = client
            .get(server.url_str("/queued"))
            .timeout(Duration::from_millis(100));
        let policy = crate::util::retry::RetryPolicy::new().stop_on_status(&[400, 404]);
        client
            .execute_json::<serde_json::Value>(
                client.get(server.url_str("/probe")),
                &policy,
                &NoopReadStatusListener,
            )
            .await
            .unwrap();
        tokio::time::timeout(
            Duration::from_secs(3),
            client.execute_json::<serde_json::Value>(queued, &policy, &NoopReadStatusListener),
        )
        .await
        .unwrap()
        .unwrap();
    }

    #[test]
    fn secret_replacement_is_rejected_without_existing_authentication() {
        let authentication = StacProviderAuthentication {
            endpoint: "https://identity.example/token".into(),
            client_id: "client".into(),
            username: "user".into(),
            password: SECRET_REPLACEMENT.into(),
        };
        assert!(validate_authentication(Some(&authentication)).is_err());
        assert!(validate_authentication(None).is_ok());
    }

    #[tokio::test]
    async fn secret_replacement_is_rejected_during_provider_creation() {
        let mut provider: StacDataProviderDefinition =
            serde_json::from_str::<crate::api::model::services::StacDataProviderDefinition>(
                include_str!("../../../../../test_data/provider_defs_api/stac_sentinel2.json"),
            )
            .unwrap()
            .into();
        provider.authentication = Some(StacProviderAuthentication {
            endpoint: "https://identity.example/token".into(),
            client_id: "client".into(),
            username: "user".into(),
            password: SECRET_REPLACEMENT.into(),
        });
        provider.s3_config = Some(StacProviderS3Config {
            endpoint: "https://s3.example".into(),
            access_key: Some(SECRET_REPLACEMENT.into()),
            secret_key: Some(SECRET_REPLACEMENT.into()),
        });

        let result =
            DataProviderDefinition::<crate::contexts::PostgresDb<tokio_postgres::NoTls>>::update(
                &provider,
                TypedDataProviderDefinition::StacDataProviderDefinition(provider.clone()),
            )
            .await;

        assert!(result.is_err());
    }

    #[crate::ge_context::test]
    async fn it_round_trips_coarser_assets_through_database_and_api(
        app_ctx: crate::contexts::PostgresContext<tokio_postgres::NoTls>,
    ) {
        use crate::contexts::{ApplicationContext, SessionContext};
        use crate::layers::storage::LayerProviderDb;
        use crate::users::UserSession;
        let db = app_ctx.session_context(UserSession::admin_session()).db();
        let mut api: crate::api::model::services::StacDataProviderDefinition =
            serde_json::from_str(include_str!(
                "../../../../../test_data/provider_defs_api/stac_sentinel2.json"
            ))
            .unwrap();
        api.s3_config = None;
        api.authentication = None;
        let mut definition = StacDataProviderDefinition::from(api);
        let band = &mut definition.datasets[0].bands[0];
        band.coarser_assets = vec![StacCoarserAsset {
            factor: NonZeroU32::new(6).unwrap(),
            asset_band: StacAssetBand {
                asset_title: band.asset_band.asset_title.replace("10m", "60m"),
                band_name: band.asset_band.band_name.clone(),
            },
        }];

        let id = db
            .add_layer_provider(definition.clone().into())
            .await
            .unwrap();
        assert_eq!(
            db.get_layer_provider_definition(id).await.unwrap(),
            definition.clone().into()
        );

        let api = crate::api::model::services::StacDataProviderDefinition::from(definition.clone());
        let json = serde_json::to_value(&api).unwrap();
        assert_eq!(
            json["datasets"][0]["bands"][0]["coarserAssets"][0]["factor"],
            serde_json::json!(6)
        );
        // bands without coarser assets leave the field out
        assert!(
            json["datasets"][0]["bands"][1]
                .get("coarserAssets")
                .is_none()
        );
        let mut zero = json.clone();
        zero["datasets"][0]["bands"][0]["coarserAssets"][0]["factor"] = serde_json::json!(0);
        assert!(
            serde_json::from_value::<crate::api::model::services::StacDataProviderDefinition>(zero)
                .is_err(),
            "a factor of 0 is no valid factor"
        );
        let api: crate::api::model::services::StacDataProviderDefinition =
            serde_json::from_value(json).unwrap();
        assert_eq!(StacDataProviderDefinition::from(api), definition);

        // a factor of 1 is the native asset, and factors are finest first
        for factors in [vec![1], vec![6, 2], vec![2, 2]] {
            let mut invalid = definition.clone();
            let band = &mut invalid.datasets[0].bands[0];
            band.coarser_assets = factors
                .into_iter()
                .map(|factor| StacCoarserAsset {
                    factor: NonZeroU32::new(factor).unwrap(),
                    asset_band: band.coarser_assets[0].asset_band.clone(),
                })
                .collect();
            assert!(
                db.update_layer_provider_definition(id, invalid.into())
                    .await
                    .is_err()
            );
        }
        assert_eq!(
            db.get_layer_provider_definition(id).await.unwrap(),
            definition.into()
        );
    }

    #[crate::ge_context::test]
    async fn grid_configuration_round_trips_through_database_and_api_and_rejects_invalid_updates(
        app_ctx: crate::contexts::PostgresContext<tokio_postgres::NoTls>,
    ) {
        use crate::contexts::{ApplicationContext, SessionContext};
        use crate::layers::storage::LayerProviderDb;
        use crate::users::UserSession;
        let db = app_ctx.session_context(UserSession::admin_session()).db();
        let mut api: crate::api::model::services::StacDataProviderDefinition =
            serde_json::from_str(include_str!(
                "../../../../../test_data/provider_defs_api/stac_sentinel2.json"
            ))
            .unwrap();
        api.s3_config = None;
        api.authentication = None;
        api.stac_grid = Some(
            serde_json::from_value(serde_json::json!({"targetNumberOfCells":259_200})).unwrap(),
        );
        api.max_concurrent_cell_searches = Some(4);
        api.item_time = Some(crate::api::model::services::StacItemTime::Range);
        api.max_concurrent_asset_probes = std::num::NonZeroU16::new(2);
        let mut definition = StacDataProviderDefinition::from(api);
        let id = db
            .add_layer_provider(definition.clone().into())
            .await
            .unwrap();
        assert_eq!(
            db.get_layer_provider_definition(id).await.unwrap(),
            definition.clone().into()
        );
        let api = crate::api::model::services::StacDataProviderDefinition::from(definition.clone());
        let api: crate::api::model::services::StacDataProviderDefinition =
            serde_json::from_value(serde_json::to_value(api).unwrap()).unwrap();
        assert_eq!(StacDataProviderDefinition::from(api), definition);
        let mut invalid = definition.clone();
        invalid.stac_grid.as_mut().unwrap().target_number_of_cells = 0;
        assert!(
            db.update_layer_provider_definition(id, invalid.into())
                .await
                .is_err()
        );
        assert_eq!(
            db.get_layer_provider_definition(id).await.unwrap(),
            definition.clone().into()
        );
        let mut invalid = definition.clone();
        invalid.max_concurrent_cell_searches = Some(0);
        assert!(
            db.update_layer_provider_definition(id, invalid.into())
                .await
                .is_err()
        );
        definition
            .stac_grid
            .as_mut()
            .unwrap()
            .target_number_of_cells = 1440;
        db.update_layer_provider_definition(id, definition.clone().into())
            .await
            .unwrap();
        assert_eq!(
            db.get_layer_provider_definition(id).await.unwrap(),
            definition.into()
        );
    }

    #[test]
    fn it_validates_positive_limits() {
        assert_eq!(positive_limit(None, "cell searches").unwrap().get(), 8);
        assert_eq!(positive_limit(Some(4), "cell searches").unwrap().get(), 4);
        assert!(positive_limit(Some(-1), "cell searches").is_err());

        let Err(crate::error::Error::InvalidConfig { reason }) =
            positive_limit(Some(0), "asset probes")
        else {
            panic!("a limit of zero must be invalid");
        };
        assert_eq!(reason, "STAC max concurrent asset probes must be positive");
    }

    #[tokio::test]
    async fn it_reuses_the_coordinator_across_requests_and_client_clones() {
        use httptest::{Expectation, Server, matchers::request, responders};
        use serde_json::Value;

        let server = Server::run();
        for path in ["/first", "/second", "/third"] {
            server.expect(
                Expectation::matching(request::method_path("GET", path))
                    .times(1)
                    .respond_with(responders::status_code(200).body("null")),
            );
        }
        let registry = StacRequestRegistry::new();
        let client = StacClient::new(
            reqwest::Client::new(),
            &server.url_str("/"),
            registry.clone(),
        )
        .unwrap();
        let clone = client.clone();
        let policy = crate::util::retry::RetryPolicy::new().max_retries(1);

        let origin = url::Url::parse(&server.url_str("/")).unwrap();
        let coordinator = registry.shared(&origin, None).unwrap();

        client
            .execute_json::<Value>(
                client.get(server.url_str("/first")),
                &policy,
                &NoopReadStatusListener,
            )
            .await
            .unwrap();
        clone
            .execute_json::<Value>(
                clone.get(server.url_str("/second")),
                &policy,
                &NoopReadStatusListener,
            )
            .await
            .unwrap();
        client
            .execute_json::<Value>(
                client.get(server.url_str("/third")),
                &policy,
                &NoopReadStatusListener,
            )
            .await
            .unwrap();

        assert!(Arc::ptr_eq(
            &coordinator,
            &registry.shared(&origin, None).unwrap()
        ));
    }

    #[tokio::test]
    async fn it_preserves_existing_clones_authentication_after_reconfiguration() {
        use httptest::{
            Expectation, Server, all_of,
            matchers::{any, contains, not, request},
            responders,
        };
        use serde_json::{Value, json};

        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token"))
                .times(1)
                .respond_with(responders::json_encoded(json!({
                    "access_token": "registry-test-token", "expires_in": 3600
                }))),
        );
        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/anonymous"),
                request::headers(not(contains(("authorization", any())))),
            ])
            .times(2)
            .respond_with(responders::status_code(200).body("null")),
        );
        server.expect(
            Expectation::matching(all_of![
                request::method_path("GET", "/authenticated"),
                request::headers(contains(("authorization", "Bearer registry-test-token"))),
            ])
            .times(2)
            .respond_with(responders::status_code(200).body("null")),
        );

        let registry = StacRequestRegistry::new();
        let anonymous = StacClient::new(
            reqwest::Client::new(),
            &server.url_str("/"),
            registry.clone(),
        )
        .unwrap();
        let existing_anonymous_clone = anonymous.clone();
        let policy = crate::util::retry::RetryPolicy::new().max_retries(1);
        existing_anonymous_clone
            .execute_json::<Value>(
                existing_anonymous_clone.get(server.url_str("/anonymous")),
                &policy,
                &NoopReadStatusListener,
            )
            .await
            .unwrap();

        let authenticated = anonymous
            .clone()
            .with_authentication(Some(StacProviderAuthentication {
                endpoint: server.url_str("/token"),
                client_id: "client".to_owned(),
                username: "user".to_owned(),
                password: "password".to_owned(),
            }))
            .await
            .unwrap();
        for _ in 0..2 {
            authenticated
                .execute_json::<Value>(
                    authenticated.get(server.url_str("/authenticated")),
                    &policy,
                    &NoopReadStatusListener,
                )
                .await
                .unwrap();
        }
        anonymous
            .execute_json::<Value>(
                anonymous.get(server.url_str("/anonymous")),
                &policy,
                &NoopReadStatusListener,
            )
            .await
            .unwrap();
    }

    #[test]
    fn it_replaces_a_closed_coordinator_after_runtime_shutdown() {
        use httptest::{Expectation, Server, matchers::request, responders};
        use serde_json::Value;

        let server = Server::run();
        for path in ["/first", "/second", "/third"] {
            server.expect(
                Expectation::matching(request::method_path("GET", path))
                    .times(1)
                    .respond_with(responders::status_code(200).body("null")),
            );
        }
        let registry = StacRequestRegistry::new();
        let client = StacClient::new(
            reqwest::Client::new(),
            &server.url_str("/"),
            registry.clone(),
        )
        .unwrap();
        let policy = crate::util::retry::RetryPolicy::new().max_retries(1);
        let request = |path: &str| client.get(server.url_str(path));
        let first_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let origin = url::Url::parse(&server.url_str("/")).unwrap();
        let first_coordinator = first_runtime.block_on(async {
            client
                .execute_json::<Value>(request("/first"), &policy, &NoopReadStatusListener)
                .await
                .unwrap();
            registry.shared(&origin, None).unwrap()
        });
        drop(first_runtime);
        assert!(first_coordinator.is_closed());

        let second_runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        second_runtime.block_on(async {
            client
                .execute_json::<Value>(request("/second"), &policy, &NoopReadStatusListener)
                .await
                .unwrap();
            let replacement = registry.shared(&origin, None).unwrap();
            assert!(!replacement.is_closed());
            assert!(!Arc::ptr_eq(&first_coordinator, &replacement));
            client
                .execute_json::<Value>(request("/third"), &policy, &NoopReadStatusListener)
                .await
                .unwrap();
            assert!(Arc::ptr_eq(
                &replacement,
                &registry.shared(&origin, None).unwrap()
            ));
        });
    }

    #[tokio::test]
    async fn it_rejects_streaming_request_bodies_without_panicking() {
        let client = StacClient::new(
            reqwest::Client::new(),
            "https://non-replayable.test",
            StacRequestRegistry::new(),
        )
        .unwrap();
        let body = reqwest::Body::wrap_stream(futures::stream::pending::<
            Result<Vec<u8>, std::io::Error>,
        >());
        let request = client.get("https://non-replayable.test/items").body(body);
        let error = tokio::time::timeout(
            Duration::from_millis(100),
            client.execute_json::<serde_json::Value>(
                request,
                &crate::util::retry::RetryPolicy::new(),
                &NoopReadStatusListener,
            ),
        )
        .await
        .expect("non-replayable requests must fail before sending or retrying")
        .unwrap_err();
        assert!(matches!(error, StacClientError::RequestNotReplayable));
    }

    #[tokio::test]
    async fn it_shares_quota_channels_while_preserving_each_clients_timeout() {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/items"))
                .times(2)
                .respond_with(responders::delay_and_then(
                    Duration::from_millis(400),
                    responders::json_encoded(serde_json::json!({"complete": true})),
                )),
        );
        let registry = StacRequestRegistry::new();
        let fast = StacClient::new(
            reqwest::Client::builder()
                .timeout(Duration::from_millis(100))
                .build()
                .unwrap(),
            &server.url_str("/"),
            registry.clone(),
        )
        .unwrap();
        let slow = StacClient::new(
            reqwest::Client::builder()
                .timeout(Duration::from_secs(2))
                .build()
                .unwrap(),
            &server.url_str("/"),
            registry,
        )
        .unwrap();
        let policy = crate::util::retry::RetryPolicy::new().max_retries(1);
        let error = fast
            .execute_json::<serde_json::Value>(
                fast.get(server.url_str("/items")),
                &policy,
                &NoopReadStatusListener,
            )
            .await
            .unwrap_err();
        assert!(matches!(error, StacClientError::Http { source } if source.is_timeout()));
        let result = slow
            .execute_json::<serde_json::Value>(
                slow.get(server.url_str("/items")),
                &policy,
                &NoopReadStatusListener,
            )
            .await
            .unwrap();
        assert_eq!(result, serde_json::json!({"complete": true}));
        let origin = url::Url::parse(&server.url_str("/")).unwrap();
        assert!(Arc::ptr_eq(
            &fast.request_registry.shared(&origin, None).unwrap(),
            &slow.request_registry.shared(&origin, None).unwrap(),
        ));
    }
}
