use std::{collections::HashMap, path::PathBuf};

use anyhow::Context;
use clap::{Parser, ValueEnum};
use geoengine_datatypes::{
    dataset::DataProviderId,
    primitives::{AxisAlignedRectangle, BoundingBox2D, SpatialResolution},
    raster::{GeoTransform, GridBoundingBox2D, GridIdx2D, RasterDataType},
    spatial_reference::{
        CrsMetadataLookup, MixedCrsMetadataProvider, SpatialReference, SpatialReferenceAuthority,
    },
    util::{Identifier, NonZeroFiniteF64, PositiveFiniteF64},
};
use tracing::{info, warn};

use crate::api::model::{
    datatypes::{TimeGranularity, TimeStep},
    operators::{RegularTimeDimension, TimeDimension},
};
use crate::datasets::external::stac::{
    StacAssetBand, StacDataProviderDefinition, StacProviderDataset, StacProviderDatasetBand,
    StacProviderS3Config,
    asset_probe::{self, AssetProbe},
    common,
};
use crate::util::retry::{RetryPolicy, retry_http};
use futures::StreamExt;
use geoengine_datatypes::raster::TileSize;
use geoengine_operators::engine::SpatialGridDescriptor as GeoOpSpatialGridDescriptor;
use geoengine_operators::source::gdal_worker_process::{
    DEFAULT_HEADER_CACHE_ENTRIES, GdalProcessPool, WorkerConfig,
};

// ---------------------------------------------------------------------------
// Discover Mapping
// ---------------------------------------------------------------------------

/// Probe a STAC collection and sample items to auto-discover the dataset mapping.
#[derive(Debug, Parser)]
#[expect(
    clippy::struct_excessive_bools,
    reason = "independent command line flags, no state machine"
)]
pub struct StacDiscoverMapping {
    /// STAC API URL
    #[arg(long)]
    pub stac_url: String,

    /// STAC collection to scan
    #[arg(long, default_value = "sentinel-2-l2a")]
    pub stac_collection: String,

    /// S3 endpoint (if assets are hosted on S3-compatible storage)
    #[arg(long)]
    pub s3_endpoint: Option<String>,

    /// S3 access key
    #[arg(long)]
    pub s3_access_key: Option<String>,

    /// S3 secret key
    #[arg(long)]
    pub s3_secret_key: Option<String>,

    /// Number of sample items to probe (default: 5)
    #[arg(long, default_value_t = 5)]
    pub sample_items: usize,

    /// Page size for querying items from the STAC server (default: 100)
    #[arg(long, default_value_t = 100)]
    pub page_limit: usize,

    /// Output file for the mapping JSON (default: stdout)
    #[arg(long)]
    pub output: Option<PathBuf>,

    /// Filter STAC item fields to reduce response size
    #[arg(long, default_value_t = false)]
    pub filter_item_fields: bool,

    /// File types to import
    #[arg(long, value_enum, num_args = 1.., value_delimiter = ' ', default_values_t = [ImportFileType::Cog])]
    pub file_types: Vec<ImportFileType>,

    /// Filter by EPSG codes (only include datasets for these codes)
    #[clap(long, value_parser, num_args = 0.., value_delimiter = ' ')]
    pub epsgs: Vec<u32>,

    /// Verbose output
    #[arg(long, default_value_t = false)]
    pub verbose: bool,

    /// Bounding box to probe: minx miny maxx maxy (optional, defaults to UTM 32N area)
    #[clap(short, long, value_parser, num_args = 1.., value_delimiter = ' ', default_value = "6.0 47.0 12.0 55.0")]
    pub bbox: Option<Vec<f64>>,

    /// Use the full projected CRS extent for grid bounds instead of the first asset's shape.
    /// For UTM projections, this computes grid indices covering the entire zone (easting 0-1,000,000,
    /// northing 0-10,000,000) so that multi-tile datasets have correct global raster bounds.
    #[arg(long, default_value_t = false)]
    pub full_projection_grid: bool,

    /// Provider id to write into the output definition.
    ///
    /// Discovery normally assigns a fresh random id. Pass the `id` of the
    /// existing mapping file when regenerating it so that provider-scoped
    /// references (e.g. `_:<id>:...` in layer bodies) stay valid.
    #[arg(long)]
    pub id: Option<DataProviderId>,

    /// Time dimension granularity (default: days)
    #[arg(long, default_value = "days", value_parser = parse_time_granularity)]
    pub time_granularity: TimeGranularity,

    /// Time dimension step (default: 1)
    #[arg(long, default_value_t = 1)]
    pub time_step: u32,

    /// Write `datetimeFrequencyAggregation` into the definition: the server has the
    /// `datetime_frequency` aggregation and answers in the bucket size it is asked for.
    #[arg(long, default_value_t = false)]
    pub datetime_frequency_aggregation: bool,

    /// Tile size `ROWSxCOLUMNS` (e.g. `1024x1024`) the datasets of the mapping are read in, written
    /// into the mapping next to their grid; default: the server's configured tile size
    #[arg(long, value_parser = crate::cli::parse_tile_size)]
    pub tile_size: Option<crate::api::model::datatypes::TileSize>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum ImportFileType {
    Cog,
    Jp2,
    /// `NetCDF` assets. Missing grid metadata, data types and CRSs are read from the header of one
    /// sample file per asset, with S3 credentials from the `AWS_*` environment variables.
    Netcdf,
}

/// The maximum number of sample asset headers discovery reads in parallel.
const MAX_CONCURRENT_SAMPLE_PROBES: usize = 8;

// ---------------------------------------------------------------------------
// Discover Mapping Implementation
// ---------------------------------------------------------------------------

pub(super) async fn discover_mapping(params: StacDiscoverMapping) -> Result<(), anyhow::Error> {
    let client = reqwest::Client::new();

    info!(
        "Discovering mapping for STAC collection '{}' at {}",
        params.stac_collection, params.stac_url
    );

    let collection_url = format!(
        "{}/collections/{}",
        params.stac_url.trim_end_matches('/'),
        params.stac_collection
    );

    let collection: stac::Collection =
        stac_api_request_parse(&client, &collection_url, &stac_request_policy())
            .await
            .context("Failed to fetch STAC collection")?;

    let dataset_bands = scan_collection_bands(&collection, &params.file_types);

    if params.verbose {
        info!(
            "Found {} data type/resolution combinations from collection metadata",
            dataset_bands.len()
        );
    }

    let items_response = fetch_sample_items(&client, &params).await?;

    if items_response.items.is_empty() {
        anyhow::bail!("No items found in the collection. Cannot discover mapping.");
    }

    info!(
        "Probing {} sample item(s) to discover EPSG codes and additional bands",
        items_response.items.len()
    );

    let sample_probes = probe_netcdf_sample_assets(&items_response, &params.file_types).await;

    let (discovered_datasets, sample_band_info) = process_sample_assets(
        &items_response,
        &params.file_types,
        &params.epsgs,
        &sample_probes,
    );

    if discovered_datasets.is_empty() {
        anyhow::bail!(
            "No matching assets found in sample items. Check your --file-types and --epsgs filters."
        );
    }

    let time_dimension: geoengine_datatypes::primitives::TimeDimension =
        TimeDimension::Regular(RegularTimeDimension {
            origin: geoengine_datatypes::primitives::TimeInstance::from_millis_unchecked(0).into(),
            step: TimeStep {
                granularity: params.time_granularity,
                step: params.time_step,
            },
        })
        .into();

    let s3_config = params
        .s3_endpoint
        .as_ref()
        .map(|endpoint| StacProviderS3Config {
            endpoint: endpoint.clone(),
            access_key: params.s3_access_key.clone(),
            secret_key: params.s3_secret_key.clone(),
        });

    let datasets = build_datasets(
        &discovered_datasets,
        &dataset_bands,
        &sample_band_info,
        params.full_projection_grid,
        &params.stac_collection,
        params.tile_size.map(Into::into),
    );

    let provider_def = StacDataProviderDefinition {
        name: format!("{} from STAC", params.stac_collection),
        id: params.id.unwrap_or_else(DataProviderId::new),
        description: format!(
            "Auto-discovered mapping for STAC collection '{}' at {}",
            params.stac_collection, params.stac_url
        ),
        priority: Some(50),
        api_url: params.stac_url.clone(),
        collection_name: params.stac_collection.clone(),
        s3_config,
        authentication: None,
        time_dimension,
        datasets,
        page_limit: params.page_limit as i64,
        query_timeout_secs: 60,
        cache_ttl_secs: None,
        stac_grid: None,
        max_concurrent_cell_searches: None,
        datetime_frequency_aggregation: params.datetime_frequency_aggregation.then_some(true),
        time_bounds: None,
        item_time: None,
        max_concurrent_asset_probes: None,
    };

    write_discovered_mapping(provider_def, params.output.as_ref())?;

    Ok(())
}

/// Serialize an auto-discovered provider definition to the JSON output format
/// and write it to `output` (or print it to stdout when none is given).
///
/// S3 credentials are kept as plain values (e.g. `__AWS_ACCESS_KEY_ID__` markers)
/// rather than the `*****` redaction the API model applies, so they can be
/// substituted at runtime.
fn write_discovered_mapping(
    provider_def: StacDataProviderDefinition,
    output: Option<&PathBuf>,
) -> Result<(), anyhow::Error> {
    let s3_config = provider_def.s3_config.clone();

    let mut json_value = serde_json::to_value(
        crate::api::model::services::StacDataProviderDefinition::from(provider_def),
    )
    .context("Failed to serialize mapping to JSON")?;

    // The API model wraps S3 credentials in `Secret`, which serializes as
    // `*****`. Keep the plain values (e.g. `__AWS_ACCESS_KEY_ID__` markers) in
    // the output file instead, so they can be substituted at runtime.
    if let (Some(obj), Some(s3)) = (json_value.as_object_mut(), &s3_config)
        && let Some(s3_obj) = obj.get_mut("s3Config").and_then(|v| v.as_object_mut())
    {
        if let Some(key) = &s3.access_key {
            s3_obj.insert("accessKey".to_string(), serde_json::json!(key));
        }
        if let Some(key) = &s3.secret_key {
            s3_obj.insert("secretKey".to_string(), serde_json::json!(key));
        }
    }

    let json =
        serde_json::to_string_pretty(&json_value).context("Failed to serialize mapping to JSON")?;

    if let Some(output_path) = output {
        std::fs::write(output_path, &json)
            .with_context(|| format!("Failed to write mapping to {}", output_path.display()))?;
        println!("Mapping written to {}", output_path.display());
    } else {
        println!("{json}");
    }

    Ok(())
}

struct DiscoveredDatasetInfo {
    geo_transform: Option<GeoTransform>,
    proj_shape: Option<(usize, usize)>,
    srs: SpatialReference,
    asset_count: u32,
}

// ---------------------------------------------------------------------------
// Discover Helper Functions
// ---------------------------------------------------------------------------

/// Scan the collection-level `item_assets` for band metadata (data type, resolution, band names).
fn scan_collection_bands(
    collection: &stac::Collection,
    file_types: &[ImportFileType],
) -> HashMap<PartialDatasetKey, Vec<StacProviderDatasetBand>> {
    let mut dataset_bands: HashMap<PartialDatasetKey, Vec<StacProviderDatasetBand>> =
        HashMap::new();

    for (asset_key, asset) in &collection.item_assets {
        if !matches_selected_file_types(asset.r#type.as_deref(), file_types) {
            continue;
        }

        if let Ok(Some(bands)) = scan_collection_item_asset(
            &collection.version,
            asset,
            collection.summaries.as_ref(),
            Some(asset_key.as_str()),
        ) {
            merge_dataset_bands(&mut dataset_bands, bands);
        }
    }

    dataset_bands
}

/// Build query parameters and fetch sample items from the STAC items API.
/// Follows pagination links until `sample_items` items are collected or no
/// more pages are available.
async fn fetch_sample_items(
    client: &reqwest::Client,
    params: &StacDiscoverMapping,
) -> Result<stac::ItemCollection, anyhow::Error> {
    let base_url = format!(
        "{}/collections/{}/items",
        params.stac_url.trim_end_matches('/'),
        params.stac_collection
    );

    let mut query_params = Vec::new();
    if params.filter_item_fields {
        query_params.push((
            "fields".to_string(),
            "stac_version,stac_extensions,properties.datetime,properties.updated,properties.gsd,properties.proj:epsg,properties.proj:code,properties.proj:shape,properties.proj:transform,assets.*.title,assets.*.href,assets.*.data_type,assets.*.bands,assets.*.eo:bands,assets.*.raster:bands,assets.*.proj:epsg,assets.*.proj:code,assets.*.proj:transform,assets.*.proj:shape,assets.*.gsd,assets.*.type".to_string(),
        ));
    }
    if let Some(bbox) = &params.bbox
        && bbox.len() == 4
    {
        query_params.push((
            "bbox".to_string(),
            format!("{},{},{},{}", bbox[0], bbox[1], bbox[2], bbox[3]),
        ));
    }

    query_params.push(("limit".to_string(), params.page_limit.to_string()));

    let mut all_items = Vec::new();
    let mut next_url: Option<String> = None;

    loop {
        let page = if let Some(ref url) = next_url {
            stac_api_request_parse::<stac::ItemCollection>(client, url, &stac_request_policy())
                .await
                .context("Failed to fetch sample items page")?
        } else {
            stac_api_request_with_params(client, &base_url, &query_params, &stac_request_policy())
                .await
                .context("Failed to fetch sample items")?
        };

        all_items.extend(page.items);

        if all_items.len() >= params.sample_items {
            all_items.truncate(params.sample_items);
            break;
        }

        // Follow the `next` link if available
        next_url = page
            .links
            .iter()
            .find(|link| link.rel == "next")
            .map(|link| link.href.clone());

        if next_url.is_none() {
            break;
        }
    }

    Ok(all_items.into())
}

/// Process sample items to discover unique datasets (by EPSG, data type, resolution)
/// and their associated bands.
type DiscoveredDatasets = HashMap<DatasetKey, DiscoveredDatasetInfo>;
type SampleBandInfo = HashMap<PartialDatasetKey, Vec<(String, String)>>;

fn process_sample_assets(
    items_response: &stac::ItemCollection,
    file_types: &[ImportFileType],
    epsgs: &[u32],
    sample_probes: &SampleAssetProbes,
) -> (DiscoveredDatasets, SampleBandInfo) {
    let mut discovered_datasets: HashMap<DatasetKey, DiscoveredDatasetInfo> = HashMap::new();
    let mut sample_band_info: HashMap<PartialDatasetKey, Vec<(String, String)>> = HashMap::new();

    for item in &items_response.items {
        let item_epsg = common::epsg_code_from_item(item, common::StacExtensionMajorVersion::V2);

        for (asset_key, asset) in &item.assets {
            if !matches_selected_file_types(asset.r#type.as_deref(), file_types) {
                continue;
            }

            // the header of a sample file completes the metadata NetCDF assets lack
            let metadata = common::AssetGridMetadata::from_asset_or_item(asset, item, item_epsg);
            let probe = metadata
                .needs_header_probe(asset)
                .then(|| sample_probes.get(asset_key))
                .flatten();

            let geo_transform = metadata
                .geo_transform
                .or(probe.map(|probe| probe.geo_transform));
            let proj_shape = metadata
                .shape
                .or(probe.map(|probe| (probe.height.get(), probe.width.get())));

            let data_type = metadata.data_type.or(probe.map(|probe| probe.data_type));
            let Some(data_type) = data_type else {
                continue;
            };

            let epsg = metadata
                .epsg
                // dataset keys, names and the `--epsg` filter use EPSG codes
                .or(probe
                    .and_then(|probe| probe.spatial_reference)
                    .filter(|spatial_reference| {
                        *spatial_reference.authority() == SpatialReferenceAuthority::Epsg
                    })
                    .map(SpatialReference::code));
            let Some(epsg) = epsg else {
                continue;
            };

            if !epsgs.is_empty() && !epsgs.contains(&epsg) {
                continue;
            }

            let resolution = geo_transform
                .map(|gt| gt.x_pixel_size().get().abs())
                .or_else(|| {
                    asset
                        .additional_fields
                        .get("gsd")
                        .and_then(serde_json::Value::as_f64)
                })
                .or_else(|| {
                    item.properties
                        .additional_fields
                        .get("gsd")
                        .and_then(serde_json::Value::as_f64)
                });
            let Some(Ok(resolution)) = resolution.map(PositiveFiniteF64::try_from) else {
                continue;
            };

            let dataset_key = DatasetKey {
                epsg,
                data_type,
                resolution,
            };
            let partial_key = PartialDatasetKey {
                data_type,
                resolution,
            };

            let asset_title = asset.title.as_deref().unwrap_or(asset_key).to_string();
            let asset_info = common::band_names_from_asset_v1_1_0(asset, Some(asset_key.as_str()))
                .unwrap_or_else(|_| common::AssetBandInfo {
                    asset_title: asset_title.clone(),
                    band_names: vec![asset_title.clone()],
                });

            let entry = sample_band_info.entry(partial_key.clone()).or_default();
            for bn in &asset_info.band_names {
                if !entry.iter().any(|(t, _)| t == &asset_info.asset_title) {
                    entry.push((asset_info.asset_title.clone(), bn.clone()));
                }
            }

            let info_entry =
                discovered_datasets
                    .entry(dataset_key)
                    .or_insert(DiscoveredDatasetInfo {
                        geo_transform,
                        proj_shape,
                        srs: SpatialReference::new(SpatialReferenceAuthority::Epsg, epsg),
                        asset_count: 0,
                    });
            info_entry.asset_count += 1;
            // Prefer the sampled asset with the most complete grid metadata, taking the
            // transform and shape from the same sample.
            if grid_metadata_rank(geo_transform, proj_shape)
                > grid_metadata_rank(info_entry.geo_transform, info_entry.proj_shape)
            {
                info_entry.geo_transform = geo_transform;
                info_entry.proj_shape = proj_shape;
            }
        }
    }

    (discovered_datasets, sample_band_info)
}

/// Rank the grid metadata of a sampled asset: a transform with a shape beats a transform alone.
/// A shape without a transform is useless, since the grid origin is unknown.
fn grid_metadata_rank(
    geo_transform: Option<GeoTransform>,
    proj_shape: Option<(usize, usize)>,
) -> u8 {
    match (geo_transform, proj_shape) {
        (Some(_), Some(_)) => 2,
        (Some(_), None) => 1,
        (None, _) => 0,
    }
}

/// Build the `StacProviderDataset` list from discovered datasets, collection bands,
/// and sample band information.
fn build_datasets(
    discovered_datasets: &HashMap<DatasetKey, DiscoveredDatasetInfo>,
    dataset_bands: &HashMap<PartialDatasetKey, Vec<StacProviderDatasetBand>>,
    sample_band_info: &HashMap<PartialDatasetKey, Vec<(String, String)>>,
    full_projection_grid: bool,
    stac_collection: &str,
    tile_size: Option<TileSize>,
) -> Vec<StacProviderDataset> {
    let mut datasets: Vec<StacProviderDataset> = Vec::new();

    for (dataset_key, info) in discovered_datasets {
        let partial_key = PartialDatasetKey {
            data_type: dataset_key.data_type,
            resolution: dataset_key.resolution,
        };

        let mut bands: Vec<StacProviderDatasetBand> = Vec::new();
        // Track the *resolved* band name (what the harvest uses:
        // `band_name`, falling back to the asset title). Raster band names must
        // be unique, so skip any band whose resolved name is already present.
        let mut seen_names: std::collections::HashSet<String> = std::collections::HashSet::new();

        // Use bands from collection-level scan
        if let Some(descriptors) = dataset_bands.get(&partial_key) {
            for band in descriptors {
                let resolved = band
                    .asset_band
                    .band_name
                    .clone()
                    .unwrap_or_else(|| band.asset_band.asset_title.clone());
                if seen_names.insert(resolved) {
                    bands.push(band.clone());
                }
            }
        }

        // Enrich with sample item band info
        if let Some(sample_bands) = sample_band_info.get(&partial_key) {
            for (asset_title, band_name) in sample_bands {
                // Sample bands always carry an explicit band name; skip any
                // whose resolved name is already present.
                if seen_names.insert(band_name.clone()) {
                    bands.push(StacProviderDatasetBand::new_unitless(StacAssetBand {
                        asset_title: asset_title.clone(),
                        band_name: Some(band_name.clone()),
                    }));
                }
            }
        }

        if bands.is_empty() {
            warn!("No bands found for dataset {:?}, skipping", dataset_key);
            continue;
        }

        bands.sort_by(|a, b| {
            let a_name = a
                .asset_band
                .band_name
                .as_deref()
                .unwrap_or(&a.asset_band.asset_title);
            let b_name = b
                .asset_band
                .band_name
                .as_deref()
                .unwrap_or(&b.asset_band.asset_title);
            a_name.cmp(b_name)
        });

        let spatial_grid = build_dataset_spatial_grid(info, dataset_key, full_projection_grid);

        let unit_suffix = get_unit_suffix(dataset_key.epsg);
        let dataset_name = format!(
            "{} EPSG:{} {:?} {}{}",
            stac_collection,
            dataset_key.epsg,
            dataset_key.data_type,
            dataset_key.resolution,
            unit_suffix
        );

        datasets.push(StacProviderDataset {
            name: dataset_name,
            description: format!("Auto-discovered from STAC collection '{stac_collection}'"),
            data_type: dataset_key.data_type,
            resolution: SpatialResolution::new_typed(
                dataset_key.resolution,
                dataset_key.resolution,
            ),
            projection: info.srs,
            spatial_grid,
            bands,
            tile_size,
        });
    }

    datasets
}

/// Build the spatial grid descriptor for a discovered dataset, optionally using the
/// full projected CRS extent instead of the first asset's shape.
fn build_dataset_spatial_grid(
    info: &DiscoveredDatasetInfo,
    dataset_key: &DatasetKey,
    full_projection_grid: bool,
) -> GeoOpSpatialGridDescriptor {
    let fallback_grid = || {
        warn!(
            "Could not determine the spatial grid origin for dataset {:?}; using (0, 0) as fallback. The generated mapping may need to be adjusted manually",
            dataset_key
        );
        GeoOpSpatialGridDescriptor::source_from_parts(
            GeoTransform::new_typed(
                (0.0, 0.0).into(),
                NonZeroFiniteF64::from(dataset_key.resolution),
                -NonZeroFiniteF64::from(dataset_key.resolution),
            ),
            zero_size_grid(),
        )
    };

    if full_projection_grid {
        if let Some(gt) = info.geo_transform {
            let grid_bounds = projection_grid_bounds(gt, dataset_key.epsg)
                .unwrap_or_else(|| fallback_grid_bounds(info));
            GeoOpSpatialGridDescriptor::source_from_parts(gt, grid_bounds)
        } else {
            fallback_grid()
        }
    } else if let Some(gt) = info.geo_transform {
        let grid_bounds = info
            .proj_shape
            .and_then(|(height, width)| asset_shape_bounds(height, width).ok())
            .unwrap_or_else(zero_size_grid);
        GeoOpSpatialGridDescriptor::source_from_parts(gt, grid_bounds)
    } else {
        fallback_grid()
    }
}

/// Fallback grid bounds: use the first asset's shape, or a single-pixel grid.
fn fallback_grid_bounds(info: &DiscoveredDatasetInfo) -> GridBoundingBox2D {
    if let Some((height, width)) = info.proj_shape {
        asset_shape_bounds(height, width).unwrap_or_else(|()| zero_size_grid())
    } else {
        zero_size_grid()
    }
}

/// Build grid bounds from an asset's `(height, width)` shape.
/// Returns `Err` if dimensions are zero (causing negative indices).
fn asset_shape_bounds(height: usize, width: usize) -> Result<GridBoundingBox2D, ()> {
    GridBoundingBox2D::new(
        GridIdx2D::new([0, 0]),
        GridIdx2D::new([
            height.saturating_sub(1) as isize,
            width.saturating_sub(1) as isize,
        ]),
    )
    .map_err(|_| ())
}

/// A single-pixel grid at the origin, used as a safe fallback when no shape info is available.
fn zero_size_grid() -> GridBoundingBox2D {
    GridBoundingBox2D::new(GridIdx2D::new([0, 0]), GridIdx2D::new([0, 0]))
        .expect("zero-size grid bounds should always be valid")
}

/// Compute the grid bounds (in pixel space) that cover the full extent of the
/// given CRS, snapping the extent to the pixel grid defined by `gt`'s origin and
/// pixel size.
///
/// The extent is taken from PROJ's area of use for the CRS, projected into the
/// CRS's own coordinates, so no per-CRS coordinates are hard-coded here.
fn projection_grid_bounds(gt: GeoTransform, epsg: u32) -> Option<GridBoundingBox2D> {
    let extent: BoundingBox2D = MixedCrsMetadataProvider::default()
        .lookup(SpatialReference::new(SpatialReferenceAuthority::Epsg, epsg))
        .and_then(|metadata| metadata.area_of_use_projected())
        .ok()?;

    let ox = gt.origin_coordinate.x;
    let oy = gt.origin_coordinate.y;
    let ps_x = gt.x_pixel_size().get();
    let ps_y = gt.y_pixel_size().get();

    // `grid_to_spatial_bounds` interprets the box's min index as the upper-left
    // (top) pixel and the max index as the last pixel, so the box spans
    // [min_idx, max_idx] inclusive in index space.
    //
    // In normalized index space a pixel with index `k` occupies `[k, k+1)`, so the
    // pixel that *contains* a coordinate is `floor((coord - origin)/pixel_size)`.
    // Using `floor` (rather than `round`/`ceil`) guarantees the resulting box is a
    // superset of the extent for either pixel-size sign, so no per-axis special
    // casing is needed. Snapping the extent's corners this way covers the whole
    // projected area of use.
    let corner_index = |x: f64, y: f64| -> (isize, isize) {
        let idx_x = ((x - ox) / ps_x).floor() as isize;
        let idx_y = ((y - oy) / ps_y).floor() as isize;
        // The grid index array is ordered [y, x].
        (idx_y, idx_x)
    };

    let mut y_min = isize::MAX;
    let mut y_max = isize::MIN;
    let mut x_min = isize::MAX;
    let mut x_max = isize::MIN;
    for (y_idx, x_idx) in [
        corner_index(extent.lower_left().x, extent.lower_left().y),
        corner_index(extent.upper_right().x, extent.upper_right().y),
        corner_index(extent.lower_left().x, extent.upper_right().y),
        corner_index(extent.upper_right().x, extent.lower_left().y),
    ] {
        y_min = y_min.min(y_idx);
        y_max = y_max.max(y_idx);
        x_min = x_min.min(x_idx);
        x_max = x_max.max(x_idx);
    }

    GridBoundingBox2D::new(
        GridIdx2D::new([y_min, x_min]),
        GridIdx2D::new([y_max, x_max]),
    )
    .ok()
}

/// A key that uniquely identifies a Geo Engine dataset derived from STAC assets.
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
struct DatasetKey {
    epsg: u32,
    data_type: RasterDataType,
    resolution: PositiveFiniteF64,
}

/// Partial dataset key without EPSG (used during collection scanning).
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
struct PartialDatasetKey {
    data_type: RasterDataType,
    resolution: PositiveFiniteF64,
}

// ---------------------------------------------------------------------------
// Collection scanning helpers
// ---------------------------------------------------------------------------

fn scan_collection_item_asset(
    collection_version: &stac::Version,
    asset: &stac::ItemAsset,
    collection_summaries: Option<&serde_json::Map<String, serde_json::Value>>,
    asset_key: Option<&str>,
) -> Result<Option<HashMap<PartialDatasetKey, Vec<StacProviderDatasetBand>>>, String> {
    match collection_version {
        stac::Version::v1_0_0 => scan_collection_item_asset_v1_0_0(asset, asset_key),
        stac::Version::v1_1_0 => {
            scan_collection_item_asset_v1_1_0(asset, collection_summaries, asset_key)
        }
        _ => {
            // For unknown STAC versions, try v1.1.0 first (more common), fall back to v1.0.0
            scan_collection_item_asset_v1_1_0(asset, collection_summaries, asset_key)
                .or_else(|_| scan_collection_item_asset_v1_0_0(asset, asset_key))
                .or(Ok(None))
        }
    }
}

fn scan_collection_item_asset_v1_0_0(
    asset: &stac::ItemAsset,
    asset_key: Option<&str>,
) -> Result<Option<HashMap<PartialDatasetKey, Vec<StacProviderDatasetBand>>>, String> {
    let mut dataset_bands: HashMap<PartialDatasetKey, Vec<StacProviderDatasetBand>> =
        HashMap::new();

    let Some(raster_bands) = asset.additional_fields.get("raster:bands") else {
        return Ok(None);
    };
    let raster_bands: Vec<stac_extensions::raster::Band> =
        serde_json::from_value(raster_bands.clone())
            .map_err(|e| format!("invalid raster:bands: {e}"))?;

    let band_count = raster_bands.len();

    let eo_bands = asset
        .additional_fields
        .get("eo:bands")
        .and_then(|v| serde_json::from_value::<Vec<common::EoBand>>(v.clone()).ok());

    if let Some(ref eo_bands_vec) = eo_bands {
        if band_count != eo_bands_vec.len() {
            return Ok(None);
        }
    } else if band_count != 1 {
        return Ok(None);
    }

    let asset_title = asset.title.clone().unwrap_or_default();

    for (index, raster_band) in raster_bands.into_iter().enumerate() {
        let data_type = raster_band
            .data_type
            .ok_or_else(|| "Missing data_type in raster band".to_string())?;
        let raster_data_type = common::raster_data_type_from_stac_data_type(&data_type)
            .ok_or_else(|| format!("Unsupported data type: {data_type:?}"))?;

        let geo_transform = common::geo_transform_from_fields(&asset.additional_fields)
            .ok_or_else(|| "Missing proj:transform".to_string())?;
        let resolution: PositiveFiniteF64 = geo_transform.x_pixel_size().abs().into();

        let band_name = if let Some(ref eo_bands_vec) = eo_bands {
            common::v1_0_0_band_name(
                asset_key.or(asset.title.as_deref()),
                Some(&eo_bands_vec[index]),
                band_count,
            )
        } else {
            common::v1_0_0_band_name(asset_key.or(asset.title.as_deref()), None, 1)
        };

        dataset_bands
            .entry(PartialDatasetKey {
                data_type: raster_data_type,
                resolution,
            })
            .or_default()
            .push(StacProviderDatasetBand::new_unitless(StacAssetBand {
                asset_title: asset_title.clone(),
                band_name: Some(band_name),
            }));
    }

    Ok(Some(dataset_bands))
}

fn scan_collection_item_asset_v1_1_0(
    asset: &stac::ItemAsset,
    collection_summaries: Option<&serde_json::Map<String, serde_json::Value>>,
    asset_key: Option<&str>,
) -> Result<Option<HashMap<PartialDatasetKey, Vec<StacProviderDatasetBand>>>, String> {
    let mut dataset_bands: HashMap<PartialDatasetKey, Vec<StacProviderDatasetBand>> =
        HashMap::new();

    let data_type = asset
        .additional_fields
        .get("data_type")
        .ok_or_else(|| "Missing data_type in asset additional fields".to_string())?
        .as_str()
        .ok_or_else(|| "data_type is not a string".to_string())?;

    let raster_data_type = common::raster_data_type_from_stac_data_type_str(data_type)
        .ok_or_else(|| format!("Unsupported data_type: {data_type}"))?;

    let asset_info = common::band_names_from_item_asset_v1_1_0(asset, asset_key)?;

    let resolution = asset
        .additional_fields
        .get("gsd")
        .and_then(serde_json::Value::as_f64)
        .or_else(|| {
            common::geo_transform_from_fields(&asset.additional_fields)
                .map(|gt| gt.x_pixel_size().get().abs())
        })
        .or_else(|| {
            collection_summaries
                .and_then(|s| s.get("gsd"))
                .and_then(|v| v.as_array())
                .and_then(|arr| arr.first())
                .and_then(serde_json::Value::as_f64)
        })
        .ok_or_else(|| "Missing attribute `gsd` or `proj:transform`".to_string())?;
    let resolution = PositiveFiniteF64::try_from(resolution)
        .map_err(|e| format!("Invalid resolution {resolution}: {e}"))?;

    let entry = dataset_bands
        .entry(PartialDatasetKey {
            data_type: raster_data_type,
            resolution,
        })
        .or_default();
    for band_name in asset_info.band_names {
        entry.push(StacProviderDatasetBand::new_unitless(StacAssetBand {
            asset_title: asset_info.asset_title.clone(),
            band_name: Some(band_name),
        }));
    }

    Ok(Some(dataset_bands))
}

fn matches_selected_file_types(media_type: Option<&str>, file_types: &[ImportFileType]) -> bool {
    file_types.iter().any(|file_type| match file_type {
        ImportFileType::Cog => common::is_cog_media_type(media_type),
        ImportFileType::Jp2 => common::is_jp2_media_type(media_type),
        ImportFileType::Netcdf => common::is_netcdf_media_type(media_type),
    })
}

/// Header probes of `NetCDF` sample assets, keyed by asset key.
type SampleAssetProbes = HashMap<String, AssetProbe>;

/// Read the header of one sample file per `NetCDF` asset key whose STAC metadata lacks the
/// data type, CRS, transform or shape.
///
/// The probe uses no provider S3 config, since discovery writes placeholders there. GDAL reads
/// the S3 endpoint and credentials from the `AWS_*` environment variables instead.
/// Assets whose header cannot be read are skipped with a warning.
async fn probe_netcdf_sample_assets(
    items_response: &stac::ItemCollection,
    file_types: &[ImportFileType],
) -> SampleAssetProbes {
    if !file_types.contains(&ImportFileType::Netcdf) {
        return SampleAssetProbes::new();
    }

    let mut sample_hrefs: HashMap<String, String> = HashMap::new();
    for item in &items_response.items {
        let item_epsg = common::epsg_code_from_item(item, common::StacExtensionMajorVersion::V2);
        for (asset_key, asset) in &item.assets {
            if common::AssetGridMetadata::from_asset_or_item(asset, item, item_epsg)
                .needs_header_probe(asset)
            {
                sample_hrefs
                    .entry(asset_key.clone())
                    .or_insert_with(|| asset.href.clone());
            }
        }
    }

    if sample_hrefs.is_empty() {
        return SampleAssetProbes::new();
    }

    // the workers inherit the `AWS_*` environment variables
    let workers = sample_hrefs.len().min(MAX_CONCURRENT_SAMPLE_PROBES);
    let prober = asset_probe::AssetProber::new(GdalProcessPool::new(
        workers,
        workers,
        workers,
        DEFAULT_HEADER_CACHE_ENTRIES,
        WorkerConfig::default(),
    ));
    let prober = &prober;

    futures::stream::iter(sample_hrefs)
        .map(|(asset_key, href)| async move {
            match prober
                .probe(
                    PathBuf::from(&href),
                    None,
                    None,
                    geoengine_operators::source::gdal_worker_process::noop_read_status_listener(),
                )
                .await
            {
                Ok(probe) => Some((asset_key, probe)),
                Err(error) => {
                    warn!("Skipping NetCDF asset '{asset_key}', could not read {href}: {error}");
                    None
                }
            }
        })
        .buffer_unordered(MAX_CONCURRENT_SAMPLE_PROBES)
        .filter_map(std::future::ready)
        .collect()
        .await
}

fn merge_dataset_bands(
    dataset_bands: &mut HashMap<PartialDatasetKey, Vec<StacProviderDatasetBand>>,
    additions: HashMap<PartialDatasetKey, Vec<StacProviderDatasetBand>>,
) {
    for (partial_key, bands) in additions {
        let existing_bands = dataset_bands.entry(partial_key).or_default();
        for band in bands {
            let resolved = band
                .asset_band
                .band_name
                .clone()
                .unwrap_or_else(|| band.asset_band.asset_title.clone());
            let already_present = existing_bands.iter().any(|b| {
                b.asset_band
                    .band_name
                    .clone()
                    .unwrap_or_else(|| b.asset_band.asset_title.clone())
                    == resolved
            });
            if !already_present {
                existing_bands.push(band);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Helper Functions
// ---------------------------------------------------------------------------

/// Determine the unit suffix for a dataset based on its EPSG code.
/// Geographic CRS (like EPSG:4326) use degrees, projected CRS (like UTM) use meters.
fn get_unit_suffix(epsg: u32) -> &'static str {
    let spatial_reference = SpatialReference::new(SpatialReferenceAuthority::Epsg, epsg);

    let uses_meters = MixedCrsMetadataProvider::default()
        .lookup(spatial_reference)
        .is_ok_and(|metadata| metadata.uses_meters());
    if uses_meters { "m" } else { "deg" }
}

fn parse_time_granularity(value: &str) -> Result<TimeGranularity, String> {
    serde_json::from_value(serde_json::Value::String(value.to_lowercase()))
        .map_err(|error| error.to_string())
}

// ---------------------------------------------------------------------------
// STAC API helpers
// ---------------------------------------------------------------------------

/// Retry policy for STAC API requests: retry transient failures but fail fast
/// on definitive 4xx responses (e.g. collection/items not found).
fn stac_request_policy() -> RetryPolicy {
    RetryPolicy::new().stop_on_status(&[400, 404])
}

async fn stac_api_request_parse<T: serde::de::DeserializeOwned>(
    client: &reqwest::Client,
    url: &str,
    policy: &RetryPolicy,
) -> Result<T, anyhow::Error> {
    let response = retry_http(
        || async { client.get(url).send().await?.error_for_status() },
        &format!("Fetch {url}"),
        policy,
        |e| e.status().map(|s| s.as_u16()),
    )
    .await
    .with_context(|| format!("Failed to fetch {url}"))?;

    response
        .json()
        .await
        .with_context(|| format!("Failed to parse response from {url}"))
}

async fn stac_api_request_with_params(
    client: &reqwest::Client,
    url: &str,
    params: &[(String, String)],
    policy: &RetryPolicy,
) -> Result<stac::ItemCollection, anyhow::Error> {
    let response = retry_http(
        || async {
            client
                .get(url)
                .query(params)
                .send()
                .await?
                .error_for_status()
        },
        &format!("Fetch {url}"),
        policy,
        |e| e.status().map(|s| s.as_u16()),
    )
    .await
    .with_context(|| format!("Failed to fetch {url}"))?;

    response
        .json()
        .await
        .with_context(|| format!("Failed to parse response from {url}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use float_cmp::approx_eq;
    use httptest::{Expectation, Server, all_of, matchers::request, responders};

    /// Snap a projected coordinate to the pixel that contains it, using the same
    /// origin/pixel-size convention as `projection_grid_bounds`. The containing
    /// pixel is `floor` of the normalized index (a pixel at index `k` occupies the
    /// half-open range `[k, k+1)` in index space), which is independent of the
    /// pixel-size sign.
    fn expect_index(coord: f64, origin: f64, pixel_size: f64) -> isize {
        ((coord - origin) / pixel_size).floor() as isize
    }

    #[test]
    fn full_projection_grid_covers_projection_area_of_use() {
        let geo_transform =
            GeoTransform::new_with_coordinate_x_y_unchecked(363_600., 30., 4_105_800., -30.);
        let extent: BoundingBox2D = MixedCrsMetadataProvider::default()
            .lookup(SpatialReference::new(
                SpatialReferenceAuthority::Epsg,
                32632,
            ))
            .and_then(|metadata| metadata.area_of_use_projected())
            .expect("EPSG:32632 should have a projected area of use");

        let bounds = projection_grid_bounds(geo_transform, 32632)
            .expect("grid bounds should be computable for a valid projection");

        // The returned pixel grid must contain the full projected area of use.
        let covered = geo_transform.grid_to_spatial_bounds(&bounds);
        assert!(covered.upper_left().x <= extent.lower_left().x);
        assert!(covered.upper_left().y >= extent.upper_right().y);
        assert!(covered.lower_right().x >= extent.upper_right().x);
        assert!(covered.lower_right().y <= extent.lower_left().y);
    }

    #[test]
    fn full_projection_grid_epsg_32632_utm_32n_subregion() {
        // EPSG:32632 (WGS 84 / UTM zone 32N) has an area of use that is a
        // subregion of the full UTM zone (0..1_000_000 in x, 0..10_000_000 in y).
        // The expected projected area-of-use bounds (west, east, south, north)
        // are hard-coded below as the reference.
        const WEST: f64 = 166_021.44;
        const EAST: f64 = 833_978.56;
        const SOUTH: f64 = 0.0;
        const NORTH: f64 = 9_329_005.18;
        const TOL: f64 = 1.0;

        let extent: BoundingBox2D = MixedCrsMetadataProvider::default()
            .lookup(SpatialReference::new(
                SpatialReferenceAuthority::Epsg,
                32632,
            ))
            .and_then(|metadata| metadata.area_of_use_projected())
            .expect("EPSG:32632 should have a projected area of use");
        assert!(approx_eq!(f64, extent.lower_left().x, WEST, epsilon = TOL));
        assert!(approx_eq!(f64, extent.upper_right().x, EAST, epsilon = TOL));
        assert!(approx_eq!(f64, extent.lower_left().y, SOUTH, epsilon = TOL));
        assert!(approx_eq!(
            f64,
            extent.upper_right().y,
            NORTH,
            epsilon = TOL
        ));

        // A north-up raster grid (100 m pixels) whose origin sits inside the
        // subregion, slightly outside it so the grid extends in both directions.
        let (ox, oy) = (166_000.0, 9_330_000.0);
        let ps = 100.0;
        let gt = GeoTransform::new_with_coordinate_x_y_unchecked(ox, ps, oy, -ps);

        let bounds = projection_grid_bounds(gt, 32632)
            .expect("grid bounds should be computable for EPSG:32632");

        // The pixel grid must cover the whole projected area of use.
        let covered = gt.grid_to_spatial_bounds(&bounds);
        assert!(covered.upper_left().x <= extent.lower_left().x);
        assert!(covered.upper_left().y >= extent.upper_right().y);
        assert!(covered.lower_right().x >= extent.upper_right().x);
        assert!(covered.lower_right().y <= extent.lower_left().y);

        // The pixel indices must be exactly derived from the reference bounds.
        assert_eq!(
            bounds.x_bounds(),
            [expect_index(WEST, ox, ps), expect_index(EAST, ox, ps)]
        );
        assert_eq!(
            bounds.y_bounds(),
            [expect_index(NORTH, oy, -ps), expect_index(SOUTH, oy, -ps)]
        );
    }

    #[test]
    fn full_projection_grid_epsg_4326_wgs84_globe() {
        // EPSG:4326 (WGS 84 lat/lon) has the full globe as its area of use.
        const WEST: f64 = -180.0;
        const EAST: f64 = 180.0;
        const SOUTH: f64 = -90.0;
        const NORTH: f64 = 90.0;
        const TOL: f64 = 1e-6;

        let extent: BoundingBox2D = MixedCrsMetadataProvider::default()
            .lookup(SpatialReference::new(SpatialReferenceAuthority::Epsg, 4326))
            .and_then(|metadata| metadata.area_of_use_projected())
            .expect("EPSG:4326 should have a projected area of use");
        assert!(approx_eq!(f64, extent.lower_left().x, WEST, epsilon = TOL));
        assert!(approx_eq!(f64, extent.upper_right().x, EAST, epsilon = TOL));
        assert!(approx_eq!(f64, extent.lower_left().y, SOUTH, epsilon = TOL));
        assert!(approx_eq!(
            f64,
            extent.upper_right().y,
            NORTH,
            epsilon = TOL
        ));

        // A north-up geographic grid (1° pixels) with a top-left origin inside
        // the globe, so the grid must extend west, east and south of it.
        let (ox, oy) = (0.0, 60.0);
        let ps = 1.0;
        let gt = GeoTransform::new_with_coordinate_x_y_unchecked(ox, ps, oy, -ps);

        let bounds = projection_grid_bounds(gt, 4326)
            .expect("grid bounds should be computable for EPSG:4326");

        // The pixel grid must cover the whole globe.
        let covered = gt.grid_to_spatial_bounds(&bounds);
        assert!(covered.upper_left().x <= extent.lower_left().x);
        assert!(covered.upper_left().y >= extent.upper_right().y);
        assert!(covered.lower_right().x >= extent.upper_right().x);
        assert!(covered.lower_right().y <= extent.lower_left().y);

        assert_eq!(
            bounds.x_bounds(),
            [expect_index(WEST, ox, ps), expect_index(EAST, ox, ps)]
        );
        assert_eq!(
            bounds.y_bounds(),
            [expect_index(NORTH, oy, -ps), expect_index(SOUTH, oy, -ps)]
        );
    }

    const COLLECTION_PATH: &str = "/v1/collections/sentinel-2-l2a";
    const ITEMS_PATH: &str = "/v1/collections/sentinel-2-l2a/items";

    fn stac_collection_json() -> serde_json::Value {
        serde_json::from_str(include_str!(
            "../../../../test_data/stac_responses/collections/code-de-minimal.json"
        ))
        .expect("valid collection fixture")
    }

    fn stac_items_json() -> serde_json::Value {
        serde_json::from_str(include_str!(
            "../../../../test_data/stac_responses/items/code-de-harvest-test.json"
        ))
        .expect("valid items fixture")
    }

    fn expected_mapping_json() -> serde_json::Value {
        let mut mapping: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../test_data/stac_responses/expected-mapping-code-de.json"
        ))
        .expect("valid expected mapping fixture");
        // Remove the id since it is auto-generated
        mapping.as_object_mut().unwrap().remove("id");
        mapping
    }

    #[tokio::test]
    async fn test_discover_mapping_produces_expected_mapping() {
        let stac_server = Server::run();

        // Mock collection endpoint
        stac_server.expect(
            Expectation::matching(request::method_path("GET", COLLECTION_PATH))
                .times(1)
                .respond_with(responders::json_encoded(stac_collection_json())),
        );

        // Mock items endpoint
        stac_server.expect(
            Expectation::matching(all_of![request::method("GET"), request::path(ITEMS_PATH),])
                .times(1)
                .respond_with(responders::json_encoded(stac_items_json())),
        );

        let output_path = std::env::temp_dir().join("test_discover_mapping_output.json");

        let params = StacDiscoverMapping {
            stac_url: stac_server.url_str("/v1").trim_end_matches('/').to_string(),
            stac_collection: "sentinel-2-l2a".to_string(),
            s3_endpoint: None,
            s3_access_key: None,
            s3_secret_key: None,
            sample_items: 2,
            output: Some(output_path.clone()),
            filter_item_fields: true,
            file_types: vec![ImportFileType::Jp2],
            epsgs: vec![],
            bbox: None,
            full_projection_grid: false,
            tile_size: None,
            verbose: false,
            time_granularity: TimeGranularity::Days,
            time_step: 1,
            page_limit: 100,
            id: None,
            datetime_frequency_aggregation: true,
        };

        discover_mapping(params)
            .await
            .expect("discover mapping should succeed");

        assert!(output_path.exists(), "output mapping file should exist");

        let output_content =
            std::fs::read_to_string(&output_path).expect("should read output file");
        let mut output_json: serde_json::Value =
            serde_json::from_str(&output_content).expect("output should be valid JSON");

        // Normalize variable fields before comparison
        let output_obj = output_json.as_object_mut().unwrap();
        output_obj.remove("id");
        // the expected mapping is shared with tests of providers that do not aggregate
        assert_eq!(
            output_obj.remove("datetimeFrequencyAggregation"),
            Some(serde_json::json!(true))
        );
        output_obj.insert(
            "apiUrl".to_string(),
            serde_json::json!("https://stac.test/v1"),
        );
        output_obj.insert("description".to_string(), serde_json::json!("Auto-discovered mapping for STAC collection 'sentinel-2-l2a' at https://stac.test/v1"));

        // Sort datasets by name for deterministic comparison (HashMap order)
        if let Some(datasets) = output_obj
            .get_mut("datasets")
            .and_then(|d| d.as_array_mut())
        {
            datasets.sort_by(|a, b| {
                a["name"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(b["name"].as_str().unwrap_or(""))
            });
        }

        let expected = expected_mapping_json();

        pretty_assertions::assert_eq!(expected, output_json);

        // Clean up
        let _ = std::fs::remove_file(&output_path);
    }

    // -----------------------------------------------------------------------
    // Landsat C2 L1 discover test
    // -----------------------------------------------------------------------

    fn landsat_collection_json() -> serde_json::Value {
        serde_json::from_str(include_str!(
            "../../../../test_data/stac_responses/collections/landsat-c2-l1-minimal.json"
        ))
        .expect("valid Landsat collection fixture")
    }

    fn landsat_items_json() -> serde_json::Value {
        serde_json::from_str(include_str!(
            "../../../../test_data/stac_responses/items/landsat-c2-l1-harvest-test.json"
        ))
        .expect("valid Landsat items fixture")
    }

    fn expected_landsat_mapping_json() -> serde_json::Value {
        let mut mapping: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../test_data/stac_responses/expected-mapping-landsat-c2-l1.json"
        ))
        .expect("valid Landsat expected mapping fixture");
        mapping.as_object_mut().unwrap().remove("id");
        mapping
    }

    const LANDSAT_COLLECTION_PATH: &str = "/v1/collections/landsat-c2-l1";
    const LANDSAT_ITEMS_PATH: &str = "/v1/collections/landsat-c2-l1/items";

    #[tokio::test]
    async fn test_discover_landsat_mapping_produces_expected_mapping() {
        let stac_server = Server::run();

        stac_server.expect(
            Expectation::matching(request::method_path("GET", LANDSAT_COLLECTION_PATH))
                .times(1)
                .respond_with(responders::json_encoded(landsat_collection_json())),
        );

        stac_server.expect(
            Expectation::matching(all_of![
                request::method("GET"),
                request::path(LANDSAT_ITEMS_PATH)
            ])
            .times(1)
            .respond_with(responders::json_encoded(landsat_items_json())),
        );

        let output_path = std::env::temp_dir().join("test_discover_landsat_mapping_output.json");

        let params = StacDiscoverMapping {
            stac_url: stac_server.url_str("/v1").trim_end_matches('/').to_string(),
            stac_collection: "landsat-c2-l1".to_string(),
            s3_endpoint: None,
            s3_access_key: None,
            s3_secret_key: None,
            sample_items: 1,
            output: Some(output_path.clone()),
            filter_item_fields: true,
            file_types: vec![ImportFileType::Cog],
            epsgs: vec![],
            bbox: None,
            full_projection_grid: false,
            tile_size: None,
            verbose: false,
            time_granularity: TimeGranularity::Days,
            time_step: 1,
            page_limit: 100,
            id: None,
            datetime_frequency_aggregation: false,
        };

        discover_mapping(params)
            .await
            .expect("Landsat discover mapping should succeed");

        assert!(output_path.exists(), "output mapping file should exist");

        let output_content =
            std::fs::read_to_string(&output_path).expect("should read output file");
        let mut output_json: serde_json::Value =
            serde_json::from_str(&output_content).expect("output should be valid JSON");

        let output_obj = output_json.as_object_mut().unwrap();
        output_obj.remove("id");
        output_obj.insert(
            "apiUrl".to_string(),
            serde_json::json!("https://stac.test/v1"),
        );
        output_obj.insert("description".to_string(), serde_json::json!("Auto-discovered mapping for STAC collection 'landsat-c2-l1' at https://stac.test/v1"));

        if let Some(datasets) = output_obj
            .get_mut("datasets")
            .and_then(|d| d.as_array_mut())
        {
            datasets.sort_by(|a, b| {
                a["name"]
                    .as_str()
                    .unwrap_or("")
                    .cmp(b["name"].as_str().unwrap_or(""))
            });
        }

        let expected = expected_landsat_mapping_json();

        pretty_assertions::assert_eq!(expected, output_json);

        let _ = std::fs::remove_file(&output_path);
    }

    // -----------------------------------------------------------------------
    // build_datasets band dedup
    // -----------------------------------------------------------------------

    fn unitless_band_descriptor(asset_title: &str, band_name: &str) -> StacProviderDatasetBand {
        StacProviderDatasetBand::new_unitless(StacAssetBand {
            asset_title: asset_title.to_string(),
            band_name: Some(band_name.to_string()),
        })
    }

    #[test]
    fn test_missing_transform_produces_fallback_spatial_grid() {
        let mut items_json = stac_items_json();
        for item in items_json["features"].as_array_mut().unwrap() {
            for asset in item["assets"].as_object_mut().unwrap().values_mut() {
                asset.as_object_mut().unwrap().remove("proj:transform");
            }
        }
        let items: stac::ItemCollection = serde_json::from_value(items_json).unwrap();

        let (discovered_datasets, sample_band_info) = process_sample_assets(
            &items,
            &[ImportFileType::Jp2],
            &[],
            &SampleAssetProbes::new(),
        );
        assert!(!discovered_datasets.is_empty());
        assert!(
            discovered_datasets
                .values()
                .all(|info| info.geo_transform.is_none())
        );

        let tile_size = Some(TileSize::new_unchecked(1024, 2048));
        let datasets = build_datasets(
            &discovered_datasets,
            &HashMap::new(),
            &sample_band_info,
            false,
            "sentinel-2-l2a",
            tile_size,
        );
        assert_ne!(datasets, [] as [_; 0]);
        assert!(datasets.iter().all(|dataset| {
            dataset.spatial_grid.geo_transform().origin_coordinate == (0.0, 0.0).into()
        }));
        // the mapping keeps the tile size next to the grid of each dataset
        assert!(
            datasets
                .iter()
                .all(|dataset| dataset.tile_size == tile_size)
        );
    }

    #[test]
    fn it_discovers_grid_from_item_level_projection_fields() {
        // CLMS WSI items on CODE-DE declare `proj:code`, `proj:shape` and a 9-element
        // `proj:transform` only in `properties`, not on the assets.
        let items: stac::ItemCollection = serde_json::from_value(serde_json::json!({
            "type": "FeatureCollection",
            "features": [{
                "type": "Feature",
                "stac_version": "1.1.0",
                "id": "CLMS_WSI_WCD_100m_E42N30_20250901P1Y_COMB_V100",
                "geometry": null,
                "properties": {
                    "datetime": "2025-09-01T00:00:00Z",
                    "proj:code": "EPSG:3035",
                    "proj:shape": [500, 400],
                    "proj:transform": [100, 0, 4_200_000, 0, -100, 3_100_000, 0, 0, 1]
                },
                "links": [],
                "assets": {
                    "WCD": {
                        "href": "https://example.com/WCD.tif",
                        "title": "WCD",
                        "type": "image/tiff; application=geotiff; profile=cloud-optimized",
                        "data_type": "uint16"
                    }
                }
            }]
        }))
        .expect("valid items");

        let (discovered_datasets, sample_band_info) = process_sample_assets(
            &items,
            &[ImportFileType::Cog],
            &[3035],
            &SampleAssetProbes::new(),
        );
        let expected_transform =
            GeoTransform::new_unchecked((4_200_000.0, 3_100_000.0).into(), 100.0, -100.0);
        assert_eq!(discovered_datasets.len(), 1);
        let (dataset_key, info) = discovered_datasets.iter().next().unwrap();
        assert_eq!(dataset_key.epsg, 3035);
        assert_eq!(dataset_key.data_type, RasterDataType::U16);
        assert_eq!(
            dataset_key.resolution,
            PositiveFiniteF64::new_unchecked(100.0)
        );
        assert_eq!(info.geo_transform, Some(expected_transform));
        assert_eq!(info.proj_shape, Some((500, 400)));

        let datasets = build_datasets(
            &discovered_datasets,
            &HashMap::new(),
            &sample_band_info,
            false,
            "clms_wsi_water-cover-duration_europe_laea_100m_yearly_v1",
            None,
        );
        assert_eq!(datasets.len(), 1);
        assert_eq!(datasets[0].spatial_grid.geo_transform(), expected_transform);
        assert_eq!(
            datasets[0].spatial_grid.grid_shape(),
            geoengine_datatypes::raster::GridShape2D::new([500, 400])
        );

        // With the full projection grid, the bounds cover the whole EPSG:3035 area of use.
        let spatial_grid = build_dataset_spatial_grid(info, dataset_key, true);
        assert_eq!(spatial_grid.geo_transform(), expected_transform);
        let [full_height, full_width] = spatial_grid.grid_shape().shape_array;
        assert!(full_height > 1000 && full_width > 1000);
    }

    #[test]
    fn it_prefers_samples_with_transform_and_shape() {
        let item = |id: &str, with_shape: bool| {
            let mut properties = serde_json::json!({
                "datetime": "2025-09-01T00:00:00Z",
                "proj:code": "EPSG:3035",
                "proj:transform": [100, 0, 4_200_000, 0, -100, 3_100_000, 0, 0, 1]
            });
            if with_shape {
                properties["proj:shape"] = serde_json::json!([500, 400]);
            }
            serde_json::json!({
                "type": "Feature",
                "stac_version": "1.1.0",
                "id": id,
                "geometry": null,
                "properties": properties,
                "links": [],
                "assets": {
                    "WCD": {
                        "href": format!("https://example.com/{id}.tif"),
                        "title": "WCD",
                        "type": "image/tiff; application=geotiff; profile=cloud-optimized",
                        "data_type": "uint16"
                    }
                }
            })
        };
        let transform_only = item("transform_only", false);
        let complete = item("complete", true);

        for features in [
            vec![transform_only.clone(), complete.clone()],
            vec![complete.clone(), transform_only.clone()],
        ] {
            let items: stac::ItemCollection = serde_json::from_value(serde_json::json!({
                "type": "FeatureCollection",
                "features": features
            }))
            .expect("valid items");

            let (discovered_datasets, _) = process_sample_assets(
                &items,
                &[ImportFileType::Cog],
                &[3035],
                &SampleAssetProbes::new(),
            );
            assert_eq!(discovered_datasets.len(), 1);
            let (dataset_key, info) = discovered_datasets.iter().next().unwrap();
            assert_eq!(info.asset_count, 2);
            assert_eq!(
                info.geo_transform,
                Some(GeoTransform::new_unchecked(
                    (4_200_000.0, 3_100_000.0).into(),
                    100.0,
                    -100.0
                ))
            );
            assert_eq!(info.proj_shape, Some((500, 400)));

            let spatial_grid = build_dataset_spatial_grid(info, dataset_key, false);
            assert_eq!(
                spatial_grid.grid_shape(),
                geoengine_datatypes::raster::GridShape2D::new([500, 400])
            );
        }
    }

    #[test]
    fn it_skips_assets_with_explicit_null_crs() {
        // An explicit `proj:code: null` marks an asset as unlocated, so it must not inherit
        // the item's projection fields.
        let items: stac::ItemCollection = serde_json::from_value(serde_json::json!({
            "type": "FeatureCollection",
            "features": [{
                "type": "Feature",
                "stac_version": "1.1.0",
                "id": "item",
                "geometry": null,
                "properties": {
                    "datetime": "2025-09-01T00:00:00Z",
                    "proj:code": "EPSG:3035",
                    "proj:shape": [1000, 1000],
                    "proj:transform": [100, 0, 4_200_000, 0, -100, 3_100_000, 0, 0, 1]
                },
                "links": [],
                "assets": {
                    "thumbnail": {
                        "href": "https://example.com/thumbnail.tif",
                        "title": "thumbnail",
                        "type": "image/tiff; application=geotiff; profile=cloud-optimized",
                        "data_type": "uint8",
                        "proj:code": null
                    }
                }
            }]
        }))
        .expect("valid items");

        let (discovered_datasets, _) = process_sample_assets(
            &items,
            &[ImportFileType::Cog],
            &[],
            &SampleAssetProbes::new(),
        );
        assert!(discovered_datasets.is_empty());
    }

    #[test]
    fn it_completes_netcdf_assets_from_their_sample_header() {
        // Sentinel-3 SYN items on CODE-DE declare neither projection nor raster metadata
        let items: stac::ItemCollection = serde_json::from_value(serde_json::json!({
            "type": "FeatureCollection",
            "features": [{
                "type": "Feature",
                "stac_version": "1.1.0",
                "id": "item",
                "geometry": null,
                "properties": {"datetime": "2026-11-01T00:00:00Z", "proj:code": null},
                "links": [],
                "assets": {
                    "NDVI": {
                        "href": "s3://eodata/NDVI.nc",
                        "title": "Normalised difference vegetation index",
                        "type": "application/netcdf"
                    },
                    "B2": {
                        "href": "s3://eodata/B2.nc",
                        "title": "B2",
                        "type": "application/netcdf"
                    }
                }
            }]
        }))
        .expect("valid items");
        let geo_transform = GeoTransform::new_unchecked(
            (-10.995_535_714_285_715, 75.004_464_285_714_29).into(),
            0.008_928_571_428_571,
            -0.008_928_571_428_571,
        );
        let probes = SampleAssetProbes::from([(
            "NDVI".to_owned(),
            AssetProbe {
                geo_transform,
                width: std::num::NonZeroUsize::new(8176).unwrap(),
                height: std::num::NonZeroUsize::new(5601).unwrap(),
                data_type: RasterDataType::U8,
                no_data_value: Some(255.),
                spatial_reference: Some(SpatialReference::epsg_4326()),
            },
        )]);

        let (discovered_datasets, sample_band_info) =
            process_sample_assets(&items, &[ImportFileType::Netcdf], &[], &probes);

        // `B2` has no probe, so its data type stays unknown
        assert_eq!(discovered_datasets.len(), 1);
        let (key, info) = discovered_datasets.iter().next().expect("one dataset");
        assert_eq!(key.epsg, 4326);
        assert_eq!(key.data_type, RasterDataType::U8);
        assert_eq!(key.resolution.get(), 0.008_928_571_428_571);
        assert_eq!(info.geo_transform, Some(geo_transform));
        assert_eq!(info.proj_shape, Some((5601, 8176)));
        assert_eq!(sample_band_info.len(), 1);

        // without `netcdf` among the file types, the assets are not considered
        let (discovered_datasets, _) =
            process_sample_assets(&items, &[ImportFileType::Cog], &[], &probes);
        assert!(discovered_datasets.is_empty());
    }

    #[test]
    fn test_missing_shape_preserves_known_grid_origin() {
        let geo_transform = GeoTransform::new_unchecked((123.0, 456.0).into(), 10.0, -10.0);
        let info = DiscoveredDatasetInfo {
            geo_transform: Some(geo_transform),
            proj_shape: None,
            srs: SpatialReference::new(SpatialReferenceAuthority::Epsg, 32_632),
            asset_count: 1,
        };
        let dataset_key = DatasetKey {
            epsg: 32_632,
            data_type: RasterDataType::U8,
            resolution: PositiveFiniteF64::new_unchecked(10.0),
        };

        let spatial_grid = build_dataset_spatial_grid(&info, &dataset_key, false);

        assert_eq!(spatial_grid.geo_transform(), geo_transform);
    }

    #[test]
    fn test_build_datasets_dedupes_duplicate_resolved_band_names() {
        let partial_key = PartialDatasetKey {
            data_type: RasterDataType::U8,
            resolution: PositiveFiniteF64::new_unchecked(10.0),
        };
        let dataset_key = DatasetKey {
            epsg: 32_632,
            data_type: RasterDataType::U8,
            resolution: PositiveFiniteF64::new_unchecked(10.0),
        };

        // Collection-level scan reports the true-color asset as one dataset
        // band per STAC band, keeping the real asset title separate from the
        // band name (no `True color image [B02]`-style synthetic titles).
        let mut dataset_bands = HashMap::new();
        dataset_bands.insert(
            partial_key.clone(),
            vec![
                unitless_band_descriptor("True color image", "B02"),
                unitless_band_descriptor("True color image", "B03"),
                unitless_band_descriptor("True color image", "B04"),
            ],
        );

        // Sample items report the same true-color asset with an explicit band
        // name that would collide with the collection scan's `B04` band.
        let mut sample_band_info = HashMap::new();
        sample_band_info.insert(
            partial_key.clone(),
            vec![("True color image".to_string(), "B04".to_string())],
        );

        let mut discovered_datasets = HashMap::new();
        discovered_datasets.insert(
            dataset_key,
            DiscoveredDatasetInfo {
                geo_transform: Some(GeoTransform::new_unchecked((0.0, 0.0).into(), 10.0, -10.0)),
                proj_shape: Some((100, 100)),
                srs: SpatialReference::new(SpatialReferenceAuthority::Epsg, 32_632),
                asset_count: 1,
            },
        );

        let datasets = build_datasets(
            &discovered_datasets,
            &dataset_bands,
            &sample_band_info,
            false,
            "sentinel-2-l2a",
            None,
        );

        assert_eq!(datasets.len(), 1);

        let names: Vec<String> = datasets[0]
            .bands
            .iter()
            .map(|b| {
                b.asset_band
                    .band_name
                    .clone()
                    .unwrap_or_else(|| b.asset_band.asset_title.clone())
            })
            .collect();

        // The duplicate `B04` from the sample item must be dropped so that all
        // resolved band names are unique.
        assert_eq!(names, vec!["B02", "B03", "B04"]);

        // All bands keep the real asset title.
        assert!(
            datasets[0]
                .bands
                .iter()
                .all(|b| b.asset_band.asset_title == "True color image")
        );

        let unique: std::collections::HashSet<_> = names.iter().collect();
        assert_eq!(unique.len(), names.len());
    }
}
