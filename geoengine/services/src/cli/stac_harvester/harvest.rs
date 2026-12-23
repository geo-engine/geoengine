use std::{collections::HashMap, io::Read, path::PathBuf, str::FromStr, time::Instant};

use anyhow::Context;
use futures::StreamExt;
use geoengine_datatypes::{
    dataset::NamedData,
    primitives::{SpatialPartition2D, TimeInstance},
    raster::{GeoTransform, GridBoundingBox2D, GridIdx2D},
    spatial_reference::{SpatialReference, SpatialReferenceAuthority, SpatialReferenceOption},
};
use geoengine_operators::source::gdal_worker_process::NoopReadStatusListener;
use geoengine_operators::{
    engine::{RasterOperator, TypedOperator},
    source::{MultiBandGdalSource, MultiBandGdalSourceParameters},
};
use tracing::{debug, error, info, warn};

use crate::{
    api::{
        handlers::{
            datasets::AddDatasetTile,
            permissions::{
                DatasetResource, DatasetResourceTypeTag, LayerCollectionResource,
                LayerCollectionResourceTypeTag, LayerResource, LayerResourceTypeTag,
                PermissionRequest, Resource,
            },
        },
        model::{
            datatypes::{
                GdalConfigOption, GridBoundingBox2D as ApiGridBoundingBox2D,
                GridIdx2D as ApiGridIdx2D, LayerId, SpatialGridDefinition,
            },
            operators::{
                GdalDatasetParameters, GdalMultiBand, GdalMultiBandTypeTag, RasterBandDescriptor,
                RasterBandDescriptors, RasterResultDescriptor, SpatialGridDescriptor,
                SpatialGridDescriptorState, TimeDescriptor, TimeDimension,
            },
            responses::IdResponse,
            services::{
                AddDataset, CreateDataset, DataPath, DatasetDefinition, MetaDataDefinition,
            },
        },
    },
    datasets::{
        DatasetName,
        external::stac::{
            StacClient, StacDataProviderDefinition, StacProviderDataset, StacProviderDatasetBand,
            common,
        },
    },
    layers::{
        layer::{AddLayer, AddLayerCollection, CollectionItem, LayerCollection},
        listing::LayerCollectionId,
        storage::{INTERNAL_LAYER_DB_ROOT_COLLECTION_ID, INTERNAL_PROVIDER_ID},
    },
    permissions::{Permission, Role},
    processing_graphs::processing_graph::ProcessingGraph,
    util::retry::{RetryPolicy, retry_http},
};
use geoengine_api_client::apis::configuration::Configuration as ApiConfig;

// ---------------------------------------------------------------------------
// Harvest
// ---------------------------------------------------------------------------

/// Harvest tiles from a STAC collection using a predefined dataset mapping.
#[derive(Debug, clap::Parser)]
pub struct StacHarvest {
    /// Path to the `StacDataProviderDefinition` JSON file (or `-` for stdin)
    #[arg(long, value_parser = parse_mapping_file)]
    pub mapping: StacDataProviderDefinition,

    /// Time range start to import (optional)
    #[arg(long)]
    pub time_start: Option<String>,

    /// Time range end to import (optional)
    #[arg(long)]
    pub time_end: Option<String>,

    /// Bounding box to import: minx miny maxx maxy (optional)
    #[clap(short, long, value_parser, num_args = 1.., value_delimiter = ' ')]
    pub bbox: Option<Vec<f64>>,

    /// Geo Engine API URL
    #[arg(long, default_value = "http://localhost:3030/api")]
    pub geo_engine_url: String,

    /// Geo Engine API email
    #[arg(long, default_value = "admin@localhost")]
    pub geo_engine_email: String,

    /// Geo Engine API password
    #[arg(long, default_value = "adminadmin")]
    pub geo_engine_password: String,

    /// Verbose output
    #[arg(long, default_value_t = false)]
    pub verbose: bool,

    /// Number of pages to prefetch while processing the current page
    #[arg(long, default_value_t = 2)]
    pub prefetch_pages: usize,

    /// RFC 3339 timestamp property used for the tile z-index
    #[arg(long, default_value = "updated")]
    pub z_index_property_name: Option<String>,

    /// No data value override
    #[arg(long)]
    pub no_data_value: Option<f64>,

    /// GDAL retry count
    #[arg(long)]
    pub gdal_retries: Option<usize>,

    /// Filter item fields to reduce response size
    #[arg(long, default_value_t = false)]
    pub filter_item_fields: bool,
}

/// Parse a JSON file path (or `-` for stdin) into a `StacDataProviderDefinition`.
fn parse_mapping_file(s: &str) -> Result<StacDataProviderDefinition, String> {
    let json = if s == "-" {
        let mut input = String::new();
        std::io::stdin()
            .read_to_string(&mut input)
            .map_err(|e| format!("Failed to read mapping from stdin: {e}"))?;
        input
    } else {
        std::fs::read_to_string(s).map_err(|e| format!("Failed to read mapping from '{s}': {e}"))?
    };
    let api_def: crate::api::model::services::StacDataProviderDefinition =
        serde_json::from_str(&json).map_err(|e| format!("Invalid mapping JSON: {e}"))?;
    Ok(api_def.into())
}

// ---------------------------------------------------------------------------
// Harvest Implementation
// ---------------------------------------------------------------------------

pub(super) async fn harvest_tiles(params: StacHarvest) -> Result<(), anyhow::Error> {
    let start_time = Instant::now();

    let provider_def = &params.mapping;

    if provider_def.time_dimension == geoengine_datatypes::primitives::TimeDimension::Irregular {
        anyhow::bail!("Harvesting does not support irregular time dimensions");
    }

    info!(
        "Harvesting STAC collection '{}' at {} with {} dataset(s)",
        provider_def.collection_name,
        provider_def.api_url,
        provider_def.datasets.len()
    );

    let api_config = create_api_config(
        &params.geo_engine_url,
        &params.geo_engine_email,
        &params.geo_engine_password,
    )
    .await?;

    // Separate reqwest client for STAC API calls (not Geo Engine)
    let stac_client = StacClient::new(
        reqwest::Client::new(),
        &provider_def.api_url,
        crate::datasets::external::stac::StacRequestRegistry::new(),
    )?
    .with_authentication(provider_def.authentication.clone())
    .await
    .context("Cannot authenticate with STAC API")?;

    let created_datasets = setup_datasets(&api_config, &params, provider_def).await?;

    info!(
        "Created {} new dataset(s) out of {}",
        created_datasets.len(),
        provider_def.datasets.len()
    );

    let stac_api_url = provider_def.api_url.trim_end_matches('/').to_string();
    let items_url = format!(
        "{}/collections/{}/items",
        stac_api_url, provider_def.collection_name
    );

    let query_params = build_stac_query_params(&params, provider_def.page_limit as usize);

    let (tiles_by_dataset, items_processed) = process_item_stream(
        &stac_client,
        &items_url,
        &query_params,
        provider_def,
        &params,
        &start_time,
    )
    .await?;

    info!("Processed {} items total", items_processed);

    upload_tiles_to_datasets(&api_config, &params, &tiles_by_dataset).await?;

    create_harvest_layer_collections(&api_config, provider_def, &provider_def.datasets, &params)
        .await?;

    let elapsed = start_time.elapsed();
    info!("Harvest completed in {:.2?}", elapsed);

    Ok(())
}

// ---------------------------------------------------------------------------
// Item Processing (Harvest)
// ---------------------------------------------------------------------------

/// Process a STAC item and add tiles to the appropriate dataset from the mapping.
///
/// Only assets whose EPSG code matches the dataset's projection are included.
/// Items with a different EPSG are silently skipped — all datasets must be
/// predefined in the mapping.
fn process_harvest_item(
    item: &stac::Item,
    provider_def: &StacDataProviderDefinition,
    tiles_by_dataset: &mut HashMap<String, Vec<AddDatasetTile>>,
    params: &StacHarvest,
) -> Result<(), anyhow::Error> {
    // Harvest both STAC 1.0.0 and 1.1.0 items. Discovery supports both versions, so
    // rejecting 1.0.0 here would silently harvest zero items from 1.0.0 collections.
    // The version-aware parsing in `try_create_tile_for_band` handles the different
    // metadata layouts. Skip only unknown versions.
    if !matches!(item.version, stac::Version::v1_0_0 | stac::Version::v1_1_0) {
        warn!(
            "Skipping STAC item with unsupported version: {:?}",
            item.version
        );
        return Ok(());
    }

    let Some(datetime) = item.properties.datetime else {
        return Ok(());
    };

    let time: TimeInstance = TimeInstance::from_millis(datetime.timestamp_millis())
        .map_err(|e| anyhow::anyhow!("Invalid item datetime: {e}"))?;

    let z_index = match params.z_index_property_name.as_deref() {
        Some(property_name) => {
            z_index_from_timestamp_property(item, property_name, datetime.timestamp_millis())?
        }
        None => 0,
    };

    for dataset in &provider_def.datasets {
        for (band_idx, band_def) in dataset.bands.iter().enumerate() {
            if let Some((dataset_name, tile)) = try_create_tile_for_band(
                item,
                dataset,
                band_idx,
                band_def,
                (time, z_index),
                provider_def,
                params,
            ) {
                tiles_by_dataset.entry(dataset_name).or_default().push(tile);
            }
        }
    }

    Ok(())
}
/// Derive a stable ordering value from any RFC 3339 timestamp property.
///
/// Keep the historic `updated` fallback to the acquisition timestamp for catalogs
/// that omit or provide an invalid update time. Explicitly selected properties fail
/// loudly when missing or malformed so a harvest cannot silently create z conflicts.
fn z_index_from_timestamp_property(
    item: &stac::Item,
    property_name: &str,
    updated_fallback: i64,
) -> Result<i64, anyhow::Error> {
    let properties = serde_json::to_value(&item.properties)
        .with_context(|| format!("Cannot serialize properties of STAC item '{}'", item.id))?;
    let value = properties
        .get(property_name)
        .and_then(serde_json::Value::as_str);

    if property_name == "updated" {
        return Ok(value
            .and_then(|value| chrono::DateTime::parse_from_rfc3339(value).ok())
            .map_or(updated_fallback, |timestamp| timestamp.timestamp_millis()));
    }

    let value = value.ok_or_else(|| {
        anyhow::anyhow!(
            "STAC item '{}' has no string timestamp property '{property_name}'",
            item.id
        )
    })?;

    chrono::DateTime::parse_from_rfc3339(value)
        .with_context(|| {
            format!(
                "STAC item '{}' has invalid timestamp property '{property_name}'",
                item.id
            )
        })
        .map(|timestamp| timestamp.timestamp_millis())
}

// ---------------------------------------------------------------------------
// Dataset and Layer Creation (Harvest)
// ---------------------------------------------------------------------------

fn dataset_name_for_harvest(collection_name: &str, dataset: &StacProviderDataset) -> String {
    let cleaned_name: String = collection_name
        .chars()
        .map(|c| {
            if geoengine_datatypes::dataset::is_invalid_name_char(c) {
                '_'
            } else {
                c
            }
        })
        .collect();

    let resolution_str = format!("{}", dataset.resolution.x());
    let clean_resolution: String = resolution_str
        .chars()
        .map(|c| {
            if geoengine_datatypes::dataset::is_invalid_name_char(c) {
                '_'
            } else {
                c
            }
        })
        .collect();

    format!(
        "{}_EPSG{}_{:?}_{}",
        cleaned_name,
        dataset.projection.code(),
        dataset.data_type,
        clean_resolution
    )
}

async fn dataset_exists_api(
    api_config: &ApiConfig,
    dataset_name: &str,
) -> Result<bool, anyhow::Error> {
    // A missing dataset is answered with 404, a definitive "doesn't exist". A 400 will
    // not change on a retry either, but it is an error, not a missing dataset.
    let policy = RetryPolicy::new().stop_on_status(&[400, 404]);

    let result = retry_http(
        || geoengine_api_client::apis::datasets_api::get_dataset_handler(api_config, dataset_name),
        &format!("Check dataset existence for '{dataset_name}'"),
        &policy,
        apis_error_status,
    )
    .await;

    match result {
        Ok(_) => Ok(true),
        Err(geoengine_api_client::apis::Error::ResponseError(resp))
            if resp.status == reqwest::StatusCode::NOT_FOUND =>
        {
            Ok(false)
        }
        Err(e) => Err(anyhow::anyhow!(
            "Failed to check dataset '{dataset_name}': {e}"
        )),
    }
}

/// Extract an HTTP status code from a `geoengine_api_client` API error, so a
/// [`RetryPolicy`] can match on it.
fn apis_error_status<T>(e: &geoengine_api_client::apis::Error<T>) -> Option<u16> {
    match e {
        geoengine_api_client::apis::Error::ResponseError(resp) => Some(resp.status.as_u16()),
        _ => None,
    }
}

async fn create_dataset_api(
    api_config: &ApiConfig,
    dataset_name: &str,
    dataset: &StacProviderDataset,
    time_dimension: &geoengine_datatypes::primitives::TimeDimension,
) -> Result<(), anyhow::Error> {
    let geo_engine_url = &api_config.base_path;
    let session_id = api_config.bearer_access_token.as_deref().unwrap_or("");
    let client = &api_config.client;

    let bands: Vec<RasterBandDescriptor> = dataset
        .bands
        .iter()
        .map(|b| b.band_descriptor.clone().into())
        .collect();

    let dt_gt: GeoTransform = dataset.spatial_grid.geo_transform();
    let api_gt: crate::api::model::datatypes::GeoTransform = dt_gt.into();

    let create_dataset_req = CreateDataset {
        // Tiles reference remote http(s)/s3 URLs, so datasets must be registered as
        // external data. Volume/upload data paths only allow relative local paths.
        data_path: DataPath::External,
        definition: DatasetDefinition {
            properties: AddDataset {
                name: Some(
                    DatasetName::from_str(dataset_name)
                        .map_err(|e| anyhow::anyhow!("Failed to create dataset name: {e}"))?,
                ),
                display_name: dataset_name.to_string(),
                description: format!("{dataset_name} harvested from STAC"),
                source_operator: "MultiBandGdalSource".to_string(),
                symbology: None,
                provenance: None,
                tags: None,
            },
            meta_data: MetaDataDefinition::GdalMultiBand(GdalMultiBand {
                r#type: GdalMultiBandTypeTag::GdalMultiBandTypeTag,
                result_descriptor: RasterResultDescriptor {
                    data_type: dataset.data_type.into(),
                    spatial_reference: SpatialReferenceOption::SpatialReference(dataset.projection)
                        .into(),
                    time: TimeDescriptor {
                        bounds: None,
                        // Use the mapping's time dimension (granularity/step) so
                        // harvested datasets match the STAC provider's time handling.
                        dimension: match time_dimension {
                            geoengine_datatypes::primitives::TimeDimension::Regular(regular) => {
                                TimeDimension::Regular((*regular).into())
                            }
                            geoengine_datatypes::primitives::TimeDimension::Irregular => {
                                TimeDimension::Irregular
                            }
                        },
                    },
                    spatial_grid: SpatialGridDescriptor {
                        spatial_grid: SpatialGridDefinition {
                            geo_transform: api_gt,
                            grid_bounds: ApiGridBoundingBox2D {
                                top_left_idx: ApiGridIdx2D { x_idx: 0, y_idx: 0 },
                                bottom_right_idx: ApiGridIdx2D { x_idx: 1, y_idx: 1 },
                            },
                        },
                        descriptor: SpatialGridDescriptorState::Source,
                        max_overview_level: None,
                    },
                    bands: RasterBandDescriptors::new(bands).context("Invalid band descriptors")?,
                },
                cache_ttl: None,
                tile_size: dataset.tile_size.map(Into::into),
            }),
        },
    };

    let response = retry_http(
        || async {
            client
                .post(format!("{geo_engine_url}/dataset"))
                .header("Content-Type", "application/json")
                .header("Authorization", format!("Bearer {session_id}"))
                .json(&create_dataset_req)
                .send()
                .await?
                .error_for_status()
        },
        &format!("Create dataset '{dataset_name}'"),
        &RetryPolicy::new(),
        |e| e.status().map(|s| s.as_u16()),
    )
    .await?;

    let created_name = if let Ok(json) = response.json::<serde_json::Value>().await {
        json.get("datasetName")
            .and_then(|v| v.as_str())
            .unwrap_or(dataset_name)
            .to_string()
    } else {
        dataset_name.to_string()
    };

    share_dataset_api(api_config, &created_name).await?;

    Ok(())
}

async fn share_dataset_api(
    api_config: &ApiConfig,
    dataset_name: &str,
) -> Result<(), anyhow::Error> {
    let session_id = api_config.bearer_access_token.as_deref().unwrap_or("");

    let permissions = vec![
        PermissionRequest {
            resource: Resource::Dataset(DatasetResource {
                id: DatasetName::new(None, dataset_name.to_string()),
                r#type: DatasetResourceTypeTag::DatasetResourceTypeTag,
            }),
            role_id: Role::registered_user_role_id(),
            permission: Permission::Read,
        },
        PermissionRequest {
            resource: Resource::Dataset(DatasetResource {
                id: DatasetName::new(None, dataset_name.to_string()),
                r#type: DatasetResourceTypeTag::DatasetResourceTypeTag,
            }),
            role_id: Role::anonymous_role_id(),
            permission: Permission::Read,
        },
    ];

    for permission in &permissions {
        retry_http(
            || async {
                api_config
                    .client
                    .put(format!("{}/permissions", api_config.base_path))
                    .header("Content-Type", "application/json")
                    .header("Authorization", format!("Bearer {session_id}"))
                    .json(permission)
                    .send()
                    .await?
                    .error_for_status()
            },
            &format!("Add permission for dataset '{dataset_name}'"),
            &RetryPolicy::new(),
            |e| e.status().map(|s| s.as_u16()),
        )
        .await?;
    }

    Ok(())
}

async fn create_harvest_layer_collections(
    api_config: &ApiConfig,
    provider_def: &StacDataProviderDefinition,
    datasets: &[StacProviderDataset],
    params: &StacHarvest,
) -> Result<(), anyhow::Error> {
    let geo_engine_url = &api_config.base_path;
    let session_id = api_config.bearer_access_token.as_deref().unwrap_or("");
    let client = &api_config.client;

    let root_collection_id = create_layer_collection_api(
        api_config,
        &LayerCollectionId(INTERNAL_LAYER_DB_ROOT_COLLECTION_ID.to_string()),
        &provider_def.collection_name,
        &format!(
            "{} datasets harvested from STAC",
            provider_def.collection_name
        ),
        params,
    )
    .await?;

    let temp_collection_id = create_layer_collection_api(
        api_config,
        &root_collection_id,
        "_layers",
        "All dataset layers (internal)",
        params,
    )
    .await?;

    for dataset in datasets {
        let dataset_name = dataset_name_for_harvest(&provider_def.collection_name, dataset);
        let layer_name = format!(
            "EPSG:{} {:?} {}m",
            dataset.projection.code(),
            dataset.data_type,
            dataset.resolution.x()
        );

        if child_layer_exists(api_config, &temp_collection_id, &layer_name).await? {
            if params.verbose {
                info!("Found existing layer '{layer_name}'");
            }
            continue;
        }

        let add_layer = AddLayer {
            name: layer_name.clone(),
            description: format!("Dataset: {dataset_name}"),
            processing_graph: ProcessingGraph {
                operator: TypedOperator::Raster(
                    MultiBandGdalSource {
                        params: MultiBandGdalSourceParameters::new(NamedData {
                            namespace: None,
                            provider: None,
                            name: dataset_name.clone(),
                        }),
                    }
                    .typed(),
                ),
            },
            symbology: None,
            properties: vec![],
            metadata: Default::default(),
        };

        let response: IdResponse<LayerId> = retry_http(
            || async {
                client
                    .post(format!(
                        "{geo_engine_url}/layerDb/collections/{temp_collection_id}/layers"
                    ))
                    .header("Content-Type", "application/json")
                    .header("Authorization", format!("Bearer {session_id}"))
                    .json(&add_layer)
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await
            },
            &format!("Create layer '{layer_name}'"),
            &RetryPolicy::new(),
            |e| e.status().map(|s| s.as_u16()),
        )
        .await?;

        share_layer_api(api_config, &response.id).await?;
    }

    Ok(())
}

async fn create_layer_collection_api(
    api_config: &ApiConfig,
    parent_id: &LayerCollectionId,
    name: &str,
    description: &str,
    params: &StacHarvest,
) -> Result<LayerCollectionId, anyhow::Error> {
    let geo_engine_url = &api_config.base_path;
    let session_id = api_config.bearer_access_token.as_deref().unwrap_or("");
    let client = &api_config.client;

    if let Some(existing_id) = find_child_collection_by_name(api_config, parent_id, name).await? {
        if params.verbose {
            info!("Found existing layer collection '{name}'");
        }
        return Ok(existing_id);
    }

    let add_collection = AddLayerCollection {
        name: name.to_string(),
        description: description.to_string(),
        properties: vec![],
    };

    let response: IdResponse<LayerCollectionId> = retry_http(
        || async {
            client
                .post(format!(
                    "{geo_engine_url}/layerDb/collections/{parent_id}/collections"
                ))
                .header("Content-Type", "application/json")
                .header("Authorization", format!("Bearer {session_id}"))
                .json(&add_collection)
                .send()
                .await?
                .error_for_status()?
                .json()
                .await
        },
        &format!("Create layer collection '{name}'"),
        &RetryPolicy::new(),
        |e| e.status().map(|s| s.as_u16()),
    )
    .await?;

    share_layer_collection_api(api_config, &response.id).await?;

    Ok(response.id)
}

async fn find_child_collection_by_name(
    api_config: &ApiConfig,
    parent_id: &LayerCollectionId,
    child_name: &str,
) -> Result<Option<LayerCollectionId>, anyhow::Error> {
    let geo_engine_url = &api_config.base_path;
    let session_id = api_config.bearer_access_token.as_deref().unwrap_or("");
    let client = &api_config.client;

    let mut offset: u32 = 0;
    let limit: u32 = 20;

    loop {
        let response: LayerCollection = retry_http(
            || async {
                client
                    .get(format!(
                        "{geo_engine_url}/layers/collections/{INTERNAL_PROVIDER_ID}/{parent_id}"
                    ))
                    .query(&[("offset", offset), ("limit", limit)])
                    .header("Authorization", format!("Bearer {session_id}"))
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await
            },
            &format!("List child collections of {parent_id}"),
            &RetryPolicy::new(),
            |e| e.status().map(|s| s.as_u16()),
        )
        .await?;

        for item in &response.items {
            if let CollectionItem::Collection(collection) = item
                && collection.name == child_name
            {
                return Ok(Some(collection.id.collection_id.clone()));
            }
        }

        if response.items.len() < limit as usize {
            return Ok(None);
        }

        offset += limit;
    }
}

async fn child_layer_exists(
    api_config: &ApiConfig,
    parent_id: &LayerCollectionId,
    child_name: &str,
) -> Result<bool, anyhow::Error> {
    let geo_engine_url = &api_config.base_path;
    let session_id = api_config.bearer_access_token.as_deref().unwrap_or("");
    let client = &api_config.client;
    let mut offset: u32 = 0;
    let limit: u32 = 20;

    loop {
        let response: LayerCollection = retry_http(
            || async {
                client
                    .get(format!(
                        "{geo_engine_url}/layers/collections/{INTERNAL_PROVIDER_ID}/{parent_id}"
                    ))
                    .query(&[("offset", offset), ("limit", limit)])
                    .header("Authorization", format!("Bearer {session_id}"))
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await
            },
            &format!("List child layers of {parent_id}"),
            &RetryPolicy::new(),
            |e| e.status().map(|s| s.as_u16()),
        )
        .await?;

        if response
            .items
            .iter()
            .any(|item| matches!(item, CollectionItem::Layer(layer) if layer.name == child_name))
        {
            return Ok(true);
        }

        if response.items.len() < limit as usize {
            return Ok(false);
        }
        offset += limit;
    }
}

async fn share_layer_collection_api(
    api_config: &ApiConfig,
    collection_id: &LayerCollectionId,
) -> Result<(), anyhow::Error> {
    let geo_engine_url = &api_config.base_path;
    let session_id = api_config.bearer_access_token.as_deref().unwrap_or("");
    let client = &api_config.client;

    let permissions = vec![
        PermissionRequest {
            resource: Resource::LayerCollection(LayerCollectionResource {
                id: collection_id.clone(),
                r#type: LayerCollectionResourceTypeTag::LayerCollectionResourceTypeTag,
            }),
            role_id: Role::registered_user_role_id(),
            permission: Permission::Read,
        },
        PermissionRequest {
            resource: Resource::LayerCollection(LayerCollectionResource {
                id: collection_id.clone(),
                r#type: LayerCollectionResourceTypeTag::LayerCollectionResourceTypeTag,
            }),
            role_id: Role::anonymous_role_id(),
            permission: Permission::Read,
        },
    ];

    for permission in &permissions {
        retry_http(
            || async {
                client
                    .put(format!("{geo_engine_url}/permissions"))
                    .header("Content-Type", "application/json")
                    .header("Authorization", format!("Bearer {session_id}"))
                    .json(permission)
                    .send()
                    .await?
                    .error_for_status()
            },
            &format!("Share collection with role {}", permission.role_id),
            &RetryPolicy::new(),
            |e| e.status().map(|s| s.as_u16()),
        )
        .await?;
    }

    Ok(())
}

async fn share_layer_api(api_config: &ApiConfig, layer_id: &LayerId) -> Result<(), anyhow::Error> {
    let geo_engine_url = &api_config.base_path;
    let session_id = api_config.bearer_access_token.as_deref().unwrap_or("");
    let client = &api_config.client;

    let permissions = vec![
        PermissionRequest {
            resource: Resource::Layer(LayerResource {
                id: layer_id.clone(),
                r#type: LayerResourceTypeTag::LayerResourceTypeTag,
            }),
            role_id: Role::registered_user_role_id(),
            permission: Permission::Read,
        },
        PermissionRequest {
            resource: Resource::Layer(LayerResource {
                id: layer_id.clone(),
                r#type: LayerResourceTypeTag::LayerResourceTypeTag,
            }),
            role_id: Role::anonymous_role_id(),
            permission: Permission::Read,
        },
    ];

    for permission in &permissions {
        retry_http(
            || async {
                client
                    .put(format!("{geo_engine_url}/permissions"))
                    .header("Content-Type", "application/json")
                    .header("Authorization", format!("Bearer {session_id}"))
                    .json(permission)
                    .send()
                    .await?
                    .error_for_status()
            },
            &format!("Share layer with role {}", permission.role_id),
            &RetryPolicy::new(),
            |e| e.status().map(|s| s.as_u16()),
        )
        .await?;
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Pagination
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum QueryState {
    FirstPage {
        query_url: String,
        query_params: Vec<(String, String)>,
    },
    NextPage {
        next_url: String,
    },
    Finished,
}

fn create_page_stream(
    initial_query_state: QueryState,
    client: StacClient,
    _verbose: bool,
    prefetch_buffer: usize,
) -> impl futures::Stream<Item = Result<stac::ItemCollection, anyhow::Error>> {
    let page_stream = futures::stream::unfold(
        (client, initial_query_state),
        move |(client, state)| async move {
            if matches!(state, QueryState::Finished) {
                return None;
            }

            debug!("Fetching page: {state:?}");

            let result = query_item_collection_internal(&client, &state).await;

            match result {
                Ok((item_collection, new_state)) => {
                    if item_collection.items.is_empty() {
                        None
                    } else {
                        Some((Ok(item_collection), (client, new_state)))
                    }
                }
                Err(e) => {
                    error!("Error fetching page: {e:#}");
                    Some((Err(e), (client, QueryState::Finished)))
                }
            }
        },
    );
    page_stream
        .map(|result| async move { result })
        .buffered(prefetch_buffer)
}

async fn query_item_collection_internal(
    client: &StacClient,
    query_state: &QueryState,
) -> Result<(stac::ItemCollection, QueryState), anyhow::Error> {
    match query_state {
        QueryState::FirstPage {
            query_url,
            query_params,
        } => {
            let request = client.get(query_url).query(&query_params);
            let item_collection: stac::ItemCollection = client
                .execute_json(request, &RetryPolicy::new(), &NoopReadStatusListener)
                .await?;

            let new_state = item_collection
                .links
                .iter()
                .find(|link| link.rel == "next")
                .map_or(QueryState::Finished, |link| QueryState::NextPage {
                    next_url: link.href.clone(),
                });

            Ok((item_collection, new_state))
        }
        QueryState::NextPage { next_url } => {
            let request = client.get(next_url);
            let item_collection: stac::ItemCollection = client
                .execute_json(request, &RetryPolicy::new(), &NoopReadStatusListener)
                .await?;

            let new_state = item_collection
                .links
                .iter()
                .find(|link| link.rel == "next")
                .map_or(QueryState::Finished, |link| QueryState::NextPage {
                    next_url: link.href.clone(),
                });

            Ok((item_collection, new_state))
        }
        QueryState::Finished => anyhow::bail!("No more pages to query"),
    }
}

// ---------------------------------------------------------------------------
// Authentication helper
// ---------------------------------------------------------------------------

async fn create_api_config(
    geo_engine_url: &str,
    geo_engine_email: &str,
    geo_engine_password: &str,
) -> Result<ApiConfig, anyhow::Error> {
    use geoengine_api_client::models;

    let config = ApiConfig {
        base_path: geo_engine_url.to_string(),
        ..ApiConfig::default()
    };

    let credentials = models::UserCredentials::new(
        geo_engine_email.to_string(),
        geo_engine_password.to_string(),
    );

    let session = retry_http(
        || geoengine_api_client::apis::session_api::login_handler(&config, credentials.clone()),
        "Login to Geo Engine",
        &RetryPolicy::new(),
        apis_error_status,
    )
    .await
    .context("Failed to authenticate")?;

    Ok(ApiConfig {
        bearer_access_token: Some(session.id.to_string()),
        ..config
    })
}

// ---------------------------------------------------------------------------
// Harvest Helper Functions
// ---------------------------------------------------------------------------

/// Create datasets that don't already exist on the Geo Engine server.
async fn setup_datasets(
    api_config: &ApiConfig,
    params: &StacHarvest,
    provider_def: &StacDataProviderDefinition,
) -> Result<Vec<(usize, StacProviderDataset)>, anyhow::Error> {
    let mut created_datasets: Vec<(usize, StacProviderDataset)> = Vec::new();

    for (idx, dataset) in provider_def.datasets.iter().enumerate() {
        let dataset_name = dataset_name_for_harvest(&provider_def.collection_name, dataset);

        if params.verbose {
            info!("Checking dataset '{}'", dataset_name);
        }

        if !dataset_exists_api(api_config, &dataset_name).await? {
            create_dataset_api(
                api_config,
                &dataset_name,
                dataset,
                &provider_def.time_dimension,
            )
            .await?;
            created_datasets.push((idx, dataset.clone()));
        }
    }

    Ok(created_datasets)
}

/// Build the query parameters for the STAC items API request.
fn build_stac_query_params(params: &StacHarvest, page_limit: usize) -> Vec<(String, String)> {
    let mut query_params: Vec<(String, String)> = Vec::new();

    if let Some(bbox) = &params.bbox
        && bbox.len() == 4
    {
        query_params.push((
            "bbox".to_string(),
            format!("{},{},{},{}", bbox[0], bbox[1], bbox[2], bbox[3]),
        ));
    }

    if params.time_start.is_some() || params.time_end.is_some() {
        query_params.push((
            "datetime".to_string(),
            format!(
                "{}/{}",
                params.time_start.as_deref().unwrap_or(""),
                params.time_end.as_deref().unwrap_or("")
            ),
        ));
    }

    query_params.push(("limit".to_string(), page_limit.to_string()));

    if params.filter_item_fields {
        let fields = params.z_index_property_name.as_ref().map_or_else(
            || common::STAC_ITEM_FIELDS.to_string(),
            |property_name| {
                let property_field = format!("properties.{property_name}");
                if common::STAC_ITEM_FIELDS
                    .split(',')
                    .any(|field| field == property_field)
                {
                    common::STAC_ITEM_FIELDS.to_string()
                } else {
                    format!("{},{property_field}", common::STAC_ITEM_FIELDS)
                }
            },
        );
        query_params.push(("fields".to_string(), fields));
    }

    query_params
}

/// Fetch pages of STAC items, process them, and collect tiles grouped by dataset.
async fn process_item_stream(
    client: &StacClient,
    items_url: &str,
    query_params: &[(String, String)],
    provider_def: &StacDataProviderDefinition,
    params: &StacHarvest,
    start_time: &Instant,
) -> Result<(HashMap<String, Vec<AddDatasetTile>>, u64), anyhow::Error> {
    let initial_query_state = QueryState::FirstPage {
        query_url: items_url.to_string(),
        query_params: query_params.to_vec(),
    };

    let page_stream = create_page_stream(
        initial_query_state,
        client.clone(),
        params.verbose,
        params.prefetch_pages,
    );

    let mut tiles_by_dataset: HashMap<String, Vec<AddDatasetTile>> = HashMap::new();
    let mut items_processed: u64 = 0;
    let mut items_per_sec: f64;

    futures::pin_mut!(page_stream);
    while let Some(result) = page_stream.next().await {
        let item_collection = result?;

        for item in &item_collection.items {
            process_harvest_item(item, provider_def, &mut tiles_by_dataset, params).unwrap_or_else(
                |e| {
                    if params.verbose {
                        warn!("Skipping item {}: {}", item.id, e);
                    }
                },
            );

            items_processed += 1;
        }

        if params.verbose {
            let elapsed = start_time.elapsed().as_secs_f64();
            items_per_sec = if elapsed > 0.0 {
                items_processed as f64 / elapsed
            } else {
                0.0
            };

            if let Some(number_matched) = item_collection
                .additional_fields
                .get("numberMatched")
                .and_then(serde_json::Value::as_u64)
            {
                let progress =
                    (items_processed as f64 / number_matched as f64 * 100.0).clamp(0.0, 100.0);
                let remaining = number_matched.saturating_sub(items_processed);
                let eta_secs = if items_per_sec > 0.0 {
                    remaining as f64 / items_per_sec
                } else {
                    f64::INFINITY
                };
                let eta_str = if eta_secs.is_finite() {
                    format_duration(eta_secs as u64)
                } else {
                    "unknown".to_string()
                };
                println!(
                    "[{progress:.1}%] Processed {items_processed}/{number_matched} items ({items_per_sec:.1} items/s, ETA: {eta_str})"
                );
            } else {
                println!("Processed {items_processed} items ({items_per_sec:.1} items/s)");
            }
        }
    }

    Ok((tiles_by_dataset, items_processed))
}

/// Upload collected tiles to the Geo Engine server in batches.
async fn upload_tiles_to_datasets(
    api_config: &ApiConfig,
    params: &StacHarvest,
    tiles_by_dataset: &HashMap<String, Vec<AddDatasetTile>>,
) -> Result<(), anyhow::Error> {
    let geo_engine_url = &api_config.base_path;
    let session_id = api_config.bearer_access_token.as_deref().unwrap_or("");
    let client = &api_config.client;

    for (dataset_name, tiles) in tiles_by_dataset {
        if tiles.is_empty() {
            continue;
        }

        if params.verbose {
            info!("Adding {} tiles to dataset '{}'", tiles.len(), dataset_name);
        }

        let batch_size = 100;
        for chunk in tiles.chunks(batch_size) {
            let response = retry_http(
                || async {
                    client
                        .post(format!("{geo_engine_url}/dataset/{dataset_name}/tiles"))
                        .header("Content-Type", "application/json")
                        .header("Authorization", format!("Bearer {session_id}"))
                        .json(chunk)
                        .send()
                        .await
                },
                &format!("Add tiles to dataset '{dataset_name}'"),
                &RetryPolicy::new(),
                |e| e.status().map(|s| s.as_u16()),
            )
            .await
            .with_context(|| format!("Failed to add tiles to dataset '{dataset_name}'"))?;

            if !response.status().is_success() {
                let status = response.status();
                let body = response.text().await.unwrap_or_default();
                anyhow::bail!(
                    "Failed to add tiles to dataset '{dataset_name}' (HTTP {status}): {body}"
                );
            }
        }
    }

    Ok(())
}

fn spatial_partition_from_shape(
    geo_transform: &GeoTransform,
    height: usize,
    width: usize,
) -> Option<SpatialPartition2D> {
    let grid_bounds = GridBoundingBox2D::new(
        GridIdx2D::new([0, 0]),
        GridIdx2D::new([(height as isize) - 1, (width as isize) - 1]),
    )
    .ok()?;

    Some(geo_transform.grid_to_spatial_bounds(&grid_bounds))
}

/// Try to create a tile for a single band of a single dataset from a STAC item asset.
///
/// Returns `None` if no matching asset exists, the data types don't match, the EPSG code
/// doesn't match the dataset's projection, the resolution doesn't match, or any required
/// metadata is missing.
fn try_create_tile_for_band(
    item: &stac::Item,
    dataset: &StacProviderDataset,
    band_idx: usize,
    band_def: &StacProviderDatasetBand,
    item_time: (TimeInstance, i64), // (time, z_index)
    provider_def: &StacDataProviderDefinition,
    params: &StacHarvest,
) -> Option<(String, AddDatasetTile)> {
    let (time, z_index) = item_time;
    let (_asset_key, asset) = item
        .assets
        .iter()
        .find(|(_, a)| a.title.as_deref() == Some(&band_def.asset_band.asset_title))?;

    // STAC 1.0.0 and 1.1.0 store data type and projection extension metadata
    // differently, so pick the version-appropriate parsing below.
    let proj_extension_version = match item.version {
        stac::Version::v1_0_0 => common::StacExtensionMajorVersion::V1,
        stac::Version::v1_1_0 => common::StacExtensionMajorVersion::V2,
        _ => return None,
    };

    // Check data type matches. STAC 1.0.0 keeps it in `raster:bands[]`, STAC 1.1.0
    // in the asset's `data_type` field.
    let asset_dt = match item.version {
        stac::Version::v1_0_0 => common::data_type_from_asset_v1_0_0_fallback(asset),
        stac::Version::v1_1_0 => common::data_type_from_asset_v1_1_0_fallback(asset),
        _ => return None,
    };
    if let Some(asset_dt) = asset_dt
        && asset_dt != dataset.data_type
    {
        return None;
    }

    // Extract the item's actual EPSG code from the asset
    // Fall back to the item's EPSG from its serialized properties unless the asset declares
    // its own CRS (an explicit `null` marks the asset as unlocated).
    let props_val = serde_json::to_value(&item.properties)
        .ok()
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default();
    let item_epsg = common::epsg_code_from_asset_or_item(
        asset,
        common::epsg_code_from_fields(proj_extension_version, &props_val),
        proj_extension_version,
    )?;

    // Only process assets whose EPSG matches the dataset's projection
    if dataset.projection != SpatialReference::new(SpatialReferenceAuthority::Epsg, item_epsg) {
        return None;
    }

    let actual_dataset_name = dataset_name_for_harvest(&provider_def.collection_name, dataset);

    let geo_transform = common::geo_transform_from_asset_or_item(asset, item)?;

    if (geo_transform.x_pixel_size().get().abs() - dataset.resolution.x().get()).abs() > 1e-9
        || (geo_transform.y_pixel_size().get().abs() - dataset.resolution.y().get()).abs() > 1e-9
    {
        return None;
    }

    let (height, width) = common::proj_shape_from_asset_or_item(asset, item)?;

    let rasterband_channel = common::rasterband_channel_for_dataset_band(
        asset,
        band_def.asset_band.band_name.as_deref(),
    )?;

    let spatial_partition = spatial_partition_from_shape(&geo_transform, height, width)?;

    let file_path = if asset.href.starts_with("http://")
        || asset.href.starts_with("https://")
        || asset.href.starts_with("s3://")
    {
        PathBuf::from(&asset.href)
    } else {
        return None;
    };

    let gdal_config_options = common::gdal_config_options_for_file_path(
        &file_path,
        provider_def.s3_config.as_ref(),
        params.gdal_retries,
    );

    // Snap the item timestamp to the mapping's time dimension so harvested tile
    // intervals match the provider's (e.g. yearly for BioIS imperviousness data).
    let time_interval = common::snap_time_interval(time, &provider_def.time_dimension)?;

    let tile = AddDatasetTile {
        time: time_interval.into(),
        spatial_partition: spatial_partition.into(),
        band: band_idx as u32,
        z_index,
        params: GdalDatasetParameters {
            file_path,
            rasterband_channel,
            geo_transform: geo_transform.into(),
            width,
            height,
            file_not_found_handling: crate::api::model::operators::FileNotFoundHandling::Error,
            no_data_value: params
                .no_data_value
                .or_else(|| common::no_data_value_for_rasterband(asset, rasterband_channel)),
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: gdal_config_options.map(|opts| {
                opts.into_iter()
                    .map(|(k, v)| GdalConfigOption::from((k, v)))
                    .collect()
            }),
            allow_alphaband_as_mask: false,
        },
    };

    Some((actual_dataset_name, tile))
}

fn format_duration(secs: u64) -> String {
    if secs < 60 {
        format!("{secs}s")
    } else if secs < 3600 {
        format!("{}m{}s", secs / 60, secs % 60)
    } else {
        format!("{}h{}m{}s", secs / 3600, (secs % 3600) / 60, secs % 60)
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::datasets::external::stac::StacAssetBand;
    use float_cmp::approx_eq;
    use geoengine_datatypes::primitives::SpatialResolution;
    use geoengine_datatypes::raster::{RasterDataType, TileSize};

    fn code_de_test_item() -> stac::Item {
        let items: stac::ItemCollection = serde_json::from_str(include_str!(
            "../../../../test_data/stac_responses/items/code-de-harvest-test.json"
        ))
        .expect("valid items fixture");
        items.items[0].clone()
    }

    #[tokio::test]
    async fn it_takes_only_404_as_a_missing_dataset() {
        use httptest::{Expectation, Server, matchers::request, responders};

        for (status, missing) in [(404, true), (400, false)] {
            let server = Server::run();
            let body = serde_json::json!({
                "type": "https://geoengine.io/errors/#some-error",
                "title": "Some error",
                "status": status,
                "detail": "Some error",
                "retryable": false,
                "requestId": "00000000-0000-0000-0000-000000000000",
            })
            .to_string();
            server.expect(
                Expectation::matching(request::method_path("GET", "/dataset/my_dataset"))
                    .respond_with(responders::status_code(status).body(body)),
            );
            let api_config = ApiConfig {
                base_path: server.url_str("").trim_end_matches('/').to_string(),
                ..ApiConfig::default()
            };

            let result = dataset_exists_api(&api_config, "my_dataset").await;

            if missing {
                assert!(!result.unwrap(), "status {status}");
            } else {
                assert!(result.is_err(), "status {status}: {result:?}");
            }
        }
    }

    #[tokio::test]
    async fn it_harvests_pages_with_authentication_only_for_the_configured_origin() {
        use crate::datasets::external::stac::StacProviderAuthentication;
        use httptest::{
            Expectation, Server, all_of,
            matchers::{any, contains, not, request},
            responders,
        };

        for (authenticated, same_origin) in
            [(false, false), (false, true), (true, false), (true, true)]
        {
            let server = Server::run();
            let next_server = Server::run();
            let next_server = if same_origin { &server } else { &next_server };
            let authentication = authenticated.then(|| StacProviderAuthentication {
                endpoint: server.url_str("/token"),
                client_id: "client".into(),
                username: "user".into(),
                password: "password".into(),
            });
            if authenticated {
                server.expect(
                    Expectation::matching(request::method_path("POST", "/token")).respond_with(
                        responders::json_encoded(serde_json::json!({
                            "access_token": "access", "expires_in": 3600
                        })),
                    ),
                );
            }
            let mut first_page: serde_json::Value = serde_json::from_str(include_str!(
                "../../../../test_data/stac_responses/items/code-de-harvest-test.json"
            ))
            .unwrap();
            first_page["links"] = serde_json::json!([{
                "rel": "next", "href": next_server.url_str("/next")
            }]);
            let last_page =
                serde_json::json!({"type": "FeatureCollection", "features": [], "links": []});
            for (page_server, path, page) in [
                (&server, "/items", first_page),
                (next_server, "/next", last_page),
            ] {
                let expectation = if authenticated && (path == "/items" || same_origin) {
                    Expectation::matching(all_of![
                        request::method_path("GET", path),
                        request::headers(contains(("authorization", "Bearer access"))),
                    ])
                } else {
                    Expectation::matching(all_of![
                        request::method_path("GET", path),
                        request::headers(not(contains(("authorization", any())))),
                    ])
                };
                page_server.expect(expectation.respond_with(responders::json_encoded(page)));
            }
            let client = StacClient::new(
                reqwest::Client::new(),
                &server.url_str("/"),
                crate::datasets::external::stac::StacRequestRegistry::new(),
            )
            .unwrap()
            .with_authentication(authentication)
            .await
            .unwrap();
            let pages = create_page_stream(
                QueryState::FirstPage {
                    query_url: server.url_str("/items"),
                    query_params: vec![],
                },
                client,
                false,
                1,
            );
            futures::pin_mut!(pages);
            assert_ne!(pages.next().await.unwrap().unwrap().items, [] as [_; 0]);
            assert!(pages.next().await.is_none());
        }
    }

    #[test]
    fn test_z_index_uses_configured_timestamp_property() {
        let mut item = code_de_test_item();
        item.properties.additional_fields.insert(
            "published".to_string(),
            serde_json::json!("2026-04-03T15:28:29.203696Z"),
        );

        assert_eq!(
            z_index_from_timestamp_property(&item, "published", 0).unwrap(),
            chrono::DateTime::parse_from_rfc3339("2026-04-03T15:28:29.203696Z")
                .unwrap()
                .timestamp_millis()
        );
    }

    #[test]
    fn test_z_index_rejects_missing_configured_property() {
        let item = code_de_test_item();

        assert!(z_index_from_timestamp_property(&item, "published", 0).is_err());
    }

    #[test]
    fn test_updated_z_index_keeps_acquisition_time_fallback() {
        let mut item = code_de_test_item();
        item.properties.updated = Some("not-a-timestamp".to_string());

        assert_eq!(
            z_index_from_timestamp_property(&item, "updated", 42).unwrap(),
            42
        );
    }

    #[test]
    fn test_spatial_partition_from_non_square_shape() {
        let geo_transform = GeoTransform::new_unchecked((100.0, 200.0).into(), 10.0, -10.0);

        let partition =
            spatial_partition_from_shape(&geo_transform, 2, 3).expect("positive raster dimensions");

        assert_eq!(
            partition,
            SpatialPartition2D::new_unchecked((100.0, 200.0).into(), (130.0, 180.0).into())
        );
    }

    #[test]
    fn test_dataset_name_for_harvest() {
        let collection = "sentinel-2-l2a";
        let dataset = StacProviderDataset {
            name: "Test".to_string(),
            description: String::new(),
            data_type: RasterDataType::U16,
            resolution: SpatialResolution::new_unchecked(10.0, 10.0),
            projection: SpatialReference::new(SpatialReferenceAuthority::Epsg, 32632),
            spatial_grid: geoengine_operators::engine::SpatialGridDescriptor::source_from_parts(
                GeoTransform::new_unchecked((0.0, 0.0).into(), 10.0, -10.0),
                GridBoundingBox2D::new(GridIdx2D::new([0, 0]), GridIdx2D::new([0, 0])).unwrap(),
            ),
            bands: vec![],
            tile_size: None,
        };

        let name = dataset_name_for_harvest(collection, &dataset);
        assert!(name.contains("sentinel-2-l2a"));
        assert!(name.contains("EPSG"));
        assert!(name.contains("U16"));
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn test_process_harvest_item_produces_correct_tiles() {
        let api_mapping: crate::api::model::services::StacDataProviderDefinition =
            serde_json::from_str(include_str!(
                "../../../../test_data/stac_responses/expected-mapping-code-de.json"
            ))
            .expect("valid mapping fixture");
        let mapping: StacDataProviderDefinition = api_mapping.into();

        let mut items: stac::ItemCollection = serde_json::from_str(include_str!(
            "../../../../test_data/stac_responses/items/code-de-harvest-test.json"
        ))
        .expect("valid items fixture");

        for asset in items.items[0].assets.values_mut() {
            asset.nodata = Some(0.);
        }

        let mut params = StacHarvest {
            mapping: mapping.clone(),
            time_start: None,
            time_end: None,
            bbox: None,
            geo_engine_url: String::new(),
            geo_engine_email: String::new(),
            geo_engine_password: String::new(),
            verbose: false,
            prefetch_pages: 1,
            z_index_property_name: Some("updated".to_string()),
            no_data_value: None,
            gdal_retries: None,
            filter_item_fields: true,
        };

        let mut tiles_by_dataset: HashMap<String, Vec<AddDatasetTile>> = HashMap::new();

        // Process the first item from the fixture
        let item = &items.items[0];

        process_harvest_item(item, &mapping, &mut tiles_by_dataset, &params)
            .expect("item processing should succeed");

        // The mapping has 2 datasets (10m and 20m), the item has assets for both
        assert_eq!(
            tiles_by_dataset.len(),
            2,
            "tiles should be produced for 2 datasets (10m and 20m)"
        );

        // Check each dataset has valid tiles
        for (dataset_name, tiles) in &tiles_by_dataset {
            assert!(
                !tiles.is_empty(),
                "dataset {dataset_name} should have tiles"
            );
            for tile in tiles {
                assert_eq!(tile.params.no_data_value, Some(0.));
                assert!(tile.band < 10, "band index should be reasonable");
                assert!(
                    tile.params.width > 0 && tile.params.height > 0,
                    "tile dimensions should be positive"
                );
                assert!(
                    tile.params.file_path.to_string_lossy().starts_with("s3://"),
                    "file path should be an S3 URL: {}",
                    tile.params.file_path.display()
                );
            }
        }

        // 10m dataset should have 4 tiles (B02, B03, B04, B08)
        let total_tiles_10m: usize = tiles_by_dataset
            .iter()
            .filter(|(name, _)| name.contains("10"))
            .map(|(_, tiles)| tiles.len())
            .sum();
        assert_eq!(
            total_tiles_10m, 4,
            "first item should produce 4 tiles for 10m bands"
        );

        // 20m dataset should have 2 tiles (B11, B12)
        let total_tiles_20m: usize = tiles_by_dataset
            .iter()
            .filter(|(name, _)| name.contains("20"))
            .map(|(_, tiles)| tiles.len())
            .sum();
        assert_eq!(
            total_tiles_20m, 2,
            "first item should produce 2 tiles for 20m bands"
        );

        // An explicit CLI override still takes precedence over STAC metadata.
        params.no_data_value = Some(123.);
        tiles_by_dataset.clear();
        process_harvest_item(item, &mapping, &mut tiles_by_dataset, &params).unwrap();
        for tile in tiles_by_dataset.values().flatten() {
            assert_eq!(tile.params.no_data_value, Some(123.));
        }
    }

    #[test]
    fn test_process_harvest_landsat_item_produces_correct_tiles() {
        let api_mapping: crate::api::model::services::StacDataProviderDefinition =
            serde_json::from_str(include_str!(
                "../../../../test_data/stac_responses/expected-mapping-landsat-c2-l1.json"
            ))
            .expect("valid Landsat mapping fixture");
        let mapping: StacDataProviderDefinition = api_mapping.into();

        let items: stac::ItemCollection = serde_json::from_str(include_str!(
            "../../../../test_data/stac_responses/items/landsat-c2-l1-harvest-test.json"
        ))
        .expect("valid Landsat items fixture");

        let params = StacHarvest {
            mapping: mapping.clone(),
            time_start: None,
            time_end: None,
            bbox: None,
            geo_engine_url: String::new(),
            geo_engine_email: String::new(),
            geo_engine_password: String::new(),
            verbose: false,
            prefetch_pages: 1,
            z_index_property_name: Some("updated".to_string()),
            no_data_value: None,
            gdal_retries: None,
            filter_item_fields: true,
        };

        let mut tiles_by_dataset: HashMap<String, Vec<AddDatasetTile>> = HashMap::new();

        let item = &items.items[0];

        process_harvest_item(item, &mapping, &mut tiles_by_dataset, &params)
            .expect("Landsat item processing should succeed");

        // Mapping has 1 dataset (30m), the item has assets for it
        assert_eq!(
            tiles_by_dataset.len(),
            1,
            "tiles should be produced for 1 dataset (30m)"
        );

        for (dataset_name, tiles) in &tiles_by_dataset {
            assert!(
                !tiles.is_empty(),
                "dataset {dataset_name} should have tiles"
            );
            for tile in tiles {
                assert!(tile.band < 10, "band index should be reasonable");
                assert!(
                    tile.params.width > 0 && tile.params.height > 0,
                    "tile dimensions should be positive"
                );
                assert!(
                    tile.params.file_path.to_string_lossy().starts_with("s3://"),
                    "file path should be an S3 URL: {}",
                    tile.params.file_path.display()
                );
            }
        }

        // 30m dataset should have 4 tiles (Blue, Green, Red, NIR)
        let total_tiles_30m: usize = tiles_by_dataset
            .iter()
            .filter(|(name, _)| name.contains("30"))
            .map(|(_, tiles)| tiles.len())
            .sum();
        assert_eq!(
            total_tiles_30m, 4,
            "first item should produce 4 tiles for 30m bands"
        );
    }

    /// Verifies that STAC 1.0.0 items (e.g. from element84's STAC API) are harvested
    /// rather than skipped. Their data type lives in `raster:bands[]` and the EPSG
    /// code on the item properties (`proj:epsg`), so this exercises the version-aware
    /// parsing in `try_create_tile_for_band`. The item fixture is a recorded response
    /// from the element84 STAC API and contains no external dependencies.
    #[allow(clippy::too_many_lines)]
    #[test]
    fn test_process_harvest_item_recovers_v1_0_0_item() {
        use geoengine_datatypes::{dataset::DataProviderId, util::Identifier};

        let mapping = StacDataProviderDefinition {
            name: "element84-test".to_string(),
            id: DataProviderId::new(),
            description: String::new(),
            priority: None,
            api_url: "https://earth-search.aws.element84.com/v0".to_string(),
            collection_name: "sentinel-2-l2a".to_string(),
            s3_config: None,
            authentication: None,
            time_dimension: geoengine_datatypes::primitives::TimeDimension::Regular(
                geoengine_datatypes::primitives::RegularTimeDimension::new_with_epoch_origin(
                    geoengine_datatypes::primitives::TimeStep {
                        granularity: geoengine_datatypes::primitives::TimeGranularity::Days,
                        step: 1,
                    },
                ),
            ),
            datasets: vec![StacProviderDataset {
                name: "test".to_string(),
                description: String::new(),
                data_type: RasterDataType::U16,
                resolution: SpatialResolution::new_unchecked(10.0, 10.0),
                projection: SpatialReference::new(SpatialReferenceAuthority::Epsg, 32632),
                spatial_grid: geoengine_operators::engine::SpatialGridDescriptor::source_from_parts(
                    GeoTransform::new_unchecked((0.0, 0.0).into(), 10.0, -10.0),
                    GridBoundingBox2D::new(GridIdx2D::new([0, 0]), GridIdx2D::new([0, 0])).unwrap(),
                ),
                bands: vec![StacProviderDatasetBand::new_unitless(StacAssetBand {
                    asset_title: "Blue - 10m".to_string(),
                    band_name: Some("blue".to_string()),
                })],
                tile_size: None,
            }],
            query_timeout_secs: 60,
            page_limit: 10,
            cache_ttl_secs: None,
            stac_grid: None,
            max_concurrent_cell_searches: None,
            datetime_frequency_aggregation: None,
            time_bounds: None,
            item_time: None,
            max_concurrent_asset_probes: None,
        };

        let items: stac::ItemCollection = serde_json::from_str(include_str!(
            "../../../../test_data/stac_responses/items/element84-marburg-minimal.json"
        ))
        .expect("valid element84 items fixture");

        let params = StacHarvest {
            mapping: mapping.clone(),
            time_start: None,
            time_end: None,
            bbox: None,
            geo_engine_url: String::new(),
            geo_engine_email: String::new(),
            geo_engine_password: String::new(),
            verbose: false,
            prefetch_pages: 1,
            z_index_property_name: Some("updated".to_string()),
            no_data_value: None,
            gdal_retries: None,
            filter_item_fields: true,
        };

        let mut tiles_by_dataset: HashMap<String, Vec<AddDatasetTile>> = HashMap::new();

        let item = &items.items[0];

        // Sanity check: this fixture is a STAC 1.0.0 response.
        assert_eq!(item.version, stac::Version::v1_0_0);

        process_harvest_item(item, &mapping, &mut tiles_by_dataset, &params)
            .expect("1.0.0 item processing should succeed");

        // The 1.0.0 item must be recovered (not skipped) and produce a tile.
        assert_eq!(
            tiles_by_dataset.len(),
            1,
            "one dataset should receive tiles from the 1.0.0 item"
        );

        let (_dataset_name, tiles) = tiles_by_dataset.iter().next().expect("one dataset");
        assert_eq!(tiles.len(), 1, "blue band should produce exactly one tile");
        let tile = &tiles[0];

        // Data type (uint16 from `raster:bands[]`) and EPSG (`proj:epsg` on the item)
        // must have been recovered from the 1.0.0 metadata layout.
        assert_eq!(tile.band, 0, "band index should be 0");
        assert_eq!(tile.params.rasterband_channel, 1);
        assert_eq!(tile.params.width, 10_980);
        assert_eq!(tile.params.height, 10_980);

        // The first matching asset is the COG GeoTIFF (https) asset.
        assert!(
            tile.params
                .file_path
                .to_string_lossy()
                .starts_with("https://"),
            "file path should be the COG URL: {}",
            tile.params.file_path.display()
        );

        assert!(approx_eq!(
            f64,
            tile.params.geo_transform.x_pixel_size.get(),
            10.0
        ));
        assert!(approx_eq!(
            f64,
            tile.params.geo_transform.origin_coordinate.x,
            399_960.0
        ));
        assert!(approx_eq!(
            f64,
            tile.params.geo_transform.origin_coordinate.y,
            5_700_000.0
        ));

        // The item timestamp (2026-01-28T10:36:43Z) is snapped to the daily time
        // dimension: [2026-01-28T00:00:00Z, 2026-01-29T00:00:00Z).
        assert_eq!(tile.time.start.inner(), 1_769_558_400_000);
        assert_eq!(tile.time.end.inner(), 1_769_644_800_000);
    }

    /// Verifies the tile-import contract: datasets are created with an `External`
    /// data path (so remote http/s3 tile URLs pass `validate_tile`) and with the
    /// mapping's time dimension instead of a hardcoded daily one.
    #[tokio::test]
    async fn test_create_dataset_api_uses_external_data_path_and_time_dimension() {
        use httptest::{
            Expectation, Server, all_of,
            matchers::{json_decoded, request},
            responders,
        };

        let mut server = Server::run();

        server.expect(
            Expectation::matching(all_of![
                request::method_path("POST", "/dataset"),
                request::body(json_decoded(|value: &serde_json::Value| {
                    value["dataPath"] == serde_json::json!("external")
                        && value["definition"]["metaData"]["resultDescriptor"]["time"]["dimension"]
                            ["type"]
                            == serde_json::json!("regular")
                        && value["definition"]["metaData"]["resultDescriptor"]["time"]["dimension"]
                            ["step"]["granularity"]
                            == serde_json::json!("years")
                        // the tile size of the mapping's dataset
                        && value["definition"]["metaData"]["tileSize"]
                            == serde_json::json!([1024, 2048])
                })),
            ])
            .times(1)
            .respond_with(responders::status_code(200).body(r#"{"datasetName": "test_dataset"}"#)),
        );

        // create_dataset_api shares the new dataset with registered + anonymous users.
        server.expect(
            Expectation::matching(request::method_path("PUT", "/permissions"))
                .times(2)
                .respond_with(responders::status_code(200)),
        );

        let api_config = geoengine_api_client::apis::configuration::Configuration {
            base_path: server.url_str("/").trim_end_matches('/').to_string(),
            ..Default::default()
        };

        let dataset = StacProviderDataset {
            name: "test".to_string(),
            description: String::new(),
            data_type: RasterDataType::U16,
            resolution: SpatialResolution::new_unchecked(10.0, 10.0),
            projection: SpatialReference::new(SpatialReferenceAuthority::Epsg, 32632),
            spatial_grid: geoengine_operators::engine::SpatialGridDescriptor::source_from_parts(
                GeoTransform::new_unchecked((0.0, 0.0).into(), 10.0, -10.0),
                GridBoundingBox2D::new(GridIdx2D::new([0, 0]), GridIdx2D::new([0, 0])).unwrap(),
            ),
            bands: vec![],
            tile_size: Some(TileSize::new_unchecked(1024, 2048)),
        };

        // A yearly time dimension, as used for BioIS imperviousness data.
        let time_dimension = geoengine_datatypes::primitives::TimeDimension::Regular(
            geoengine_datatypes::primitives::RegularTimeDimension::new_with_epoch_origin(
                geoengine_datatypes::primitives::TimeStep {
                    granularity: geoengine_datatypes::primitives::TimeGranularity::Years,
                    step: 1,
                },
            ),
        );

        create_dataset_api(&api_config, "test_dataset", &dataset, &time_dimension)
            .await
            .expect("create_dataset_api should succeed");

        server.verify_and_clear();
    }
}
