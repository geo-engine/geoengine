use crate::util::route_filter::RouteFilter;
use crate::util::server::routes;
use crate::{
    api::model::{
        datatypes::SpatialPartition2D,
        operators::{GdalDatasetParameters, GdalLoadingInfoTemporalSlice, GdalMetaDataList},
        responses::{
            ProblemDetails,
            datasets::{DatasetNameResponse, errors::*},
        },
        services::{
            AddDataset, CreateDataset, DataPath, Dataset, DatasetDefinition, MetaDataDefinition,
            MetaDataSuggestion, Provenances, UpdateDataset, Volume,
        },
    },
    config::{DatasetService, get_config_element},
    contexts::{ApplicationContext, SessionContext},
    datasets::{
        DatasetName,
        listing::{DatasetListOptions, DatasetListing, DatasetProvider},
        storage::{AutoCreateDataset, DatasetStore, SuggestMetaData},
        upload::{AdjustFilePath, Upload, UploadDb, UploadId, UploadRootPath, VolumeName, Volumes},
    },
    error::{self, Error, Result},
    permissions::{Permission, PermissionDb, Role},
    projects::Symbology,
    util::{
        extractors::{Json, JsonLimit, Path, ValidatedJson, ValidatedQuery},
        path_with_base_path,
        server::AppState,
    },
};
use axum::Extension;
use axum::extract::{FromRequestParts, State};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use float_cmp::approx_eq;
use futures::{StreamExt, TryStreamExt};
use gdal::{
    DatasetOptions,
    vector::{Layer, LayerAccess, OGRFieldType},
};
use geoengine_datatypes::{
    collections::VectorDataType,
    error::BoxedResultExt,
    primitives::{
        AxisAlignedRectangle, FeatureDataType, Measurement, TimeInterval, VectorQueryRectangle,
    },
    raster::GridSize,
    spatial_reference::{SpatialReference, SpatialReferenceOption},
};
use geoengine_operators::{
    engine::{
        OperatorName, RasterResultDescriptor, StaticMetaData, TypedResultDescriptor,
        VectorColumnInfo, VectorResultDescriptor,
    },
    source::{
        GdalProcessPoolAccess, MdPresentation, MultiBandGdalSource as OperatorsMultiBandGdalSource,
        OgrSourceColumnSpec, OgrSourceDataset, OgrSourceDatasetTimeType, OgrSourceDurationSpec,
        OgrSourceErrorSpec, OgrSourceTimeFormat,
        gdal_worker_process::{GdalPoolReader, MdArrayInfo},
    },
    util::gdal::{
        gdal_open_dataset, gdal_open_dataset_ex, gdal_parameters_from_dataset,
        raster_descriptor_from_dataset,
    },
};
use serde::{Deserialize, Serialize};
use snafu::{ResultExt, ensure};
use std::{
    collections::HashMap,
    convert::{TryFrom, TryInto},
    path::PathBuf,
};
use utoipa::{ToResponse, ToSchema};
use utoipa_axum::router::OpenApiRouter;

pub(crate) fn init_dataset_routes<C>(filter: &RouteFilter) -> OpenApiRouter<AppState<C>>
where
    C: ApplicationContext,
    C::Session: FromRequestParts<AppState<C>> + Send,
{
    let config_dataset_json_limit = get_config_element::<DatasetService>()
        .expect("DatasetService config element not found")
        .json_size_limit;

    let dataset_routes = routes!(
        OpenApiRouter::new(),
        filter,
        suggest_meta_data_handler,
        auto_create_dataset_handler,
        list_volume_file_layers_handler,
        list_volumes_handler,
        get_loading_info_handler,
        update_loading_info_handler,
        update_dataset_symbology_handler,
        update_dataset_provenance_handler,
        add_dataset_tiles_handler,
        add_md_dataset_tiles_handler,
        get_dataset_handler,
        update_dataset_handler,
        delete_dataset_handler,
        create_dataset_handler,
    )
    .layer(Extension(JsonLimit(config_dataset_json_limit)));

    routes!(dataset_routes, filter, list_datasets_handler,)
}

/// Lists available volumes.
#[utoipa::path(
    tag = "Datasets",
    get,
    path = "/dataset/volumes",
    responses(
        (status = 200, description = "OK", body = [Volume],
            example = json!([
                {
                    "name": "test_data",
                    "path": "./test_data/"
                }
            ])
        ),
        (status = 401, response = crate::api::model::responses::UnauthorizedAdminResponse)
    ),
    security(
        ("session_token" = [])
    )
)]
pub async fn list_volumes_handler<C: ApplicationContext>(
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    session: C::Session,
) -> Result<impl IntoResponse> {
    let volumes = app_ctx.session_context(session).volumes()?;
    Ok(axum::Json(volumes))
}

/// Lists available datasets.
#[utoipa::path(
    tag = "Datasets",
    get,
    path = "/datasets",
    responses(
        (status = 200, description = "OK", body = [DatasetListing],
            example = json!([
                {
                    "id": {
                        "internal": "9c874b9e-cea0-4553-b727-a13cb26ae4bb"
                    },
                    "name": "Germany",
                    "description": "Boundaries of Germany",
                    "tags": [],
                    "sourceOperator": "OgrSource",
                    "resultDescriptor": {
                        "vector": {
                            "dataType": "MultiPolygon",
                            "spatialReference": "EPSG:4326",
                            "columns": {}
                        }
                    }
                }
            ])
        ),
        (status = 400, response = crate::api::model::responses::BadRequestQueryResponse),
        (status = 401, response = crate::api::model::responses::UnauthorizedUserResponse)
    ),
    params(
        DatasetListOptions
    ),
    security(
        ("session_token" = [])
    )
)]
pub async fn list_datasets_handler<C: ApplicationContext>(
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    ValidatedQuery(options): ValidatedQuery<DatasetListOptions>,
) -> Result<impl IntoResponse> {
    let list = app_ctx
        .session_context(session)
        .db()
        .list_datasets(options)
        .await?;
    Ok(axum::Json(list))
}

/// Add a tile to a gdal dataset.
#[utoipa::path(
    tag = "Datasets",
    post,
    path = "/dataset/{dataset}/tiles",
    request_body = Vec<AddDatasetTile>,
    responses(
        (status = 200, description = "Tiles were added to the dataset"),
    ),
    params(
        ("dataset" = DatasetName, description = "Dataset Name"),
    ),
    security(
        ("session_token" = [])
    )
)]
pub async fn add_dataset_tiles_handler<C: ApplicationContext>(
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    Path(dataset): Path<DatasetName>,
    Json(tiles): Json<Vec<AddDatasetTile>>,
) -> Result<StatusCode, AddDatasetTilesError> {
    let session_context = app_ctx.session_context(session);
    let db = session_context.db();

    let dataset_id = db
        .resolve_dataset_name_to_id(&dataset)
        .await
        .context(CannotLoadDatasetForAddingTiles)?;

    // handle the case where the dataset name is not known
    let dataset_id = dataset_id
        .ok_or(error::Error::UnknownDatasetName {
            dataset_name: dataset.to_string(),
        })
        .context(CannotLoadDatasetForAddingTiles)?;

    // checked before any posted file is opened, so a non-owner cannot probe paths
    db.ensure_permission(dataset_id, Permission::Owner)
        .await
        .boxed_context(crate::error::PermissionDb)
        .context(CannotLoadDatasetForAddingTiles)?;

    let dataset = db
        .load_dataset(&dataset_id)
        .await
        .context(CannotLoadDatasetForAddingTiles)?;

    ensure!(
        dataset.source_operator == OperatorsMultiBandGdalSource::TYPE_NAME,
        DatasetIsNotGdalMultiBand
    );

    let TypedResultDescriptor::Raster(dataset_descriptor) = dataset.result_descriptor else {
        return Err(AddDatasetTilesError::DatasetIsNotGdalMultiBand);
    };

    let data_path = dataset
        .data_path
        .ok_or(AddDatasetTilesError::DatasetIsMissingDataPath)?;

    let data_path_file_path =
        file_path_from_data_path(&data_path, &session_context).context(CannotAddTilesToDataset)?;

    // headers are read in a GDAL worker: GDAL must not run in the server process
    let reader = GdalPoolReader::from(
        session_context
            .execution_context()
            .context(CannotAddTilesToDataset)?
            .get_gdal_worker(),
    );
    for tile in &tiles {
        validate_tile(
            tile,
            &data_path,
            &data_path_file_path,
            &dataset_descriptor,
            &reader,
        )
        .await?;
    }

    db.add_dataset_tiles(dataset_id, tiles)
        .await
        .context(CannotAddTilesToDataset)?;

    Ok(StatusCode::OK)
}

/// Validates a tile file path against the dataset's data path and returns the path to open.
/// External data uses remote URLs (http://, https://, s3://) or remote GDAL VSI handlers
/// (/vsicurl/, /vsis3/, ...) and must not refer to local filesystem paths; it is opened at
/// its own path, to which GDAL's virtual file system prefix is added only when it is opened.
fn validate_tile_file_path(
    file_path: &std::path::Path,
    data_path: &DataPath,
    data_path_file_path: &std::path::Path,
) -> Result<PathBuf, AddDatasetTilesError> {
    if data_path.validate_file_path(file_path).is_err() {
        let file_path = file_path.to_string_lossy().to_string();
        return Err(match data_path {
            DataPath::External => AddDatasetTilesError::TileFileMustBeExternalPath { file_path },
            DataPath::Volume(_) | DataPath::Upload(_) => {
                AddDatasetTilesError::TileFilePathNotRelative { file_path }
            }
        });
    }
    if matches!(data_path, DataPath::External) {
        return Ok(file_path.to_path_buf());
    }

    let absolute_path = data_path_file_path.join(file_path);

    ensure!(
        absolute_path.exists(),
        TileFilePathDoesNotExist {
            file_path: file_path.to_string_lossy().to_string(),
            absolute_path: absolute_path.to_string_lossy().to_string(),
        }
    );

    Ok(absolute_path)
}

async fn validate_tile(
    tile: &AddDatasetTile,
    data_path: &DataPath,
    data_path_file_path: &std::path::Path,
    dataset_descriptor: &RasterResultDescriptor,
    reader: &GdalPoolReader,
) -> Result<(), AddDatasetTilesError> {
    let absolute_path =
        validate_tile_file_path(&tile.params.file_path, data_path, data_path_file_path)?;

    // external paths are opened through GDAL's virtual file system, which the caller
    // already prefixed, so there is no local file to inspect
    if matches!(data_path, DataPath::External) {
        return Ok(());
    }

    let mut params: geoengine_operators::source::GdalDatasetParameters = tile.params.clone().into();
    params.file_path = absolute_path;
    let rd = reader
        .read_raster_info(params)
        .await
        .context(CannotOpenTileFile {
            file_path: tile.params.file_path.to_string_lossy().to_string(),
        })?;

    // TODO: move this inside the db? we do not want to open datasets while keeping a database transaction, though
    ensure!(
        rd.data_type == dataset_descriptor.data_type,
        TileFileDataTypeMismatch {
            expected: dataset_descriptor.data_type,
            found: rd.data_type,
            file_path: tile.params.file_path.to_string_lossy().to_string(),
        }
    );

    ensure!(
        rd.spatial_reference == dataset_descriptor.spatial_reference,
        TileFileSpatialReferenceMismatch {
            expected: dataset_descriptor.spatial_reference,
            found: rd.spatial_reference,
            file_path: tile.params.file_path.to_string_lossy().to_string(),
        }
    );

    ensure!(
        tile.band < dataset_descriptor.bands.count(),
        TileFileBandDoesNotExist {
            band_count: dataset_descriptor.bands.count(),
            found: tile.band,
            file_path: tile.params.file_path.to_string_lossy().to_string(),
        }
    );

    // sources read the declared overview levels as they are, so every tile must have them
    if let Some(overview_level) = dataset_descriptor
        .spatial_grid
        .max_overview_level()
        .and_then(|declared| rd.missing_overview_level(declared))
    {
        return Err(AddDatasetTilesError::TileFileMissingOverviewLevel {
            overview_level: overview_level.get(),
            file_path: tile.params.file_path.to_string_lossy().to_string(),
        });
    }

    // TODO: also check that the tiles bbox (from the tile definition, and not the actual gdal dataset of the tile's file) fits into the dataset's spatial grid?
    let tile_geotransform = geoengine_datatypes::raster::GeoTransform::from(
        geoengine_operators::source::GdalDatasetGeoTransform::from(tile.params.geo_transform),
    );
    ensure!(
        dataset_descriptor
            .spatial_grid
            .geo_transform()
            .is_compatible_grid(tile_geotransform),
        TileFileGeoTransformMismatch {
            expected: dataset_descriptor.spatial_grid.geo_transform(),
            found: tile_geotransform,
            file_path: tile.params.file_path.to_string_lossy().to_string(),
        }
    );

    Ok(())
}

fn file_path_from_data_path<T: SessionContext>(
    data_path: &DataPath,
    session_context: &T,
) -> Result<std::path::PathBuf> {
    Ok(match data_path {
        DataPath::Volume(volume_name) => session_context
            .volumes()?
            .iter()
            .find(|v| v.name == volume_name.0)
            .ok_or(Error::UnknownVolumeName {
                volume_name: volume_name.0.clone(),
            })?
            .path
            .clone()
            .ok_or(Error::CannotAccessVolumePath {
                volume_name: volume_name.0.clone(),
            })?
            .into(),
        DataPath::Upload(upload_id) => upload_id.root_path()?,
        DataPath::External => PathBuf::new(),
    })
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, ToSchema)]
pub struct AddDatasetTile {
    pub time: crate::api::model::datatypes::TimeInterval,
    pub spatial_partition: SpatialPartition2D,
    pub band: u32,
    pub z_index: i64,
    pub params: GdalDatasetParameters,
}

/// One MD array file of an `MultiDimensionalGdalSource` dataset, covering all of that file's z slices.
#[derive(Clone, Serialize, Deserialize, PartialEq, Debug, ToSchema)]
pub struct AddDatasetMdTile {
    /// the raw footprint, in the file's own longitudes (0..360 is not shifted)
    pub spatial_partition: SpatialPartition2D,
    pub band: u32,
    /// orders the files of `band` that hold the same time step, e.g. overlapping spatial
    /// pieces: where they overlap, the one with the higher `z_index` wins
    pub z_index: i64,
    pub array_name: String,
    /// "/"-separated path to the MD group below the root group; `None` = root group
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub array_group: Option<String>,
    /// One interval per z slice, in slice order.
    pub time_steps: Vec<crate::api::model::datatypes::TimeInterval>,
    pub params: GdalDatasetParameters,
}

impl AddDatasetMdTile {
    /// The file's overall time bounds, derived from the declared steps.
    ///
    /// Row filtering and gap filling read the stored `time` column, so it has to be the
    /// extent the steps actually cover. Deriving it keeps a row from being described as
    /// covering a window it does not.
    pub(crate) fn file_time_bounds(&self) -> crate::api::model::datatypes::TimeInterval {
        let (Some(first), Some(last)) = (self.time_steps.first(), self.time_steps.last()) else {
            return geoengine_datatypes::primitives::TimeInterval::default().into();
        };
        crate::api::model::datatypes::TimeInterval {
            start: first.start,
            end: last.end,
        }
    }
}

/// Adds MD array files to an `MultiDimensionalGdalSource` dataset.
///
/// One row per file, covering all of that file's z slices. The per-slice times live in
/// `timeSteps`, and the file's overall bounds are derived from them
/// when the row is stored, so a request cannot describe a row as covering a window it does
/// not.
#[utoipa::path(
    tag = "Datasets",
    post,
    path = "/dataset/{dataset}/mdTiles",
    request_body = Vec<AddDatasetMdTile>,
    responses(
        (status = 200, description = "Tiles were added to the dataset"),
        (status = 400, description = "Bad request", body = ProblemDetails, content_type = "application/problem+json"),
        (status = 401, response = crate::api::model::responses::UnauthorizedUserResponse)
    ),
    params(
        ("dataset" = DatasetName, description = "Dataset Name"),
    ),
    security(
        ("session_token" = [])
    )
)]
pub async fn add_md_dataset_tiles_handler<C: ApplicationContext>(
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    Path(dataset): Path<DatasetName>,
    Json(tiles): Json<Vec<AddDatasetMdTile>>,
) -> Result<StatusCode, AddDatasetMdTilesError> {
    let session_context = app_ctx.session_context(session);
    let db = session_context.db();

    let dataset_id = db
        .resolve_dataset_name_to_id(&dataset)
        .await
        .context(CannotLoadDatasetForAddingMdTiles)?;

    let dataset_id = dataset_id
        .ok_or(error::Error::UnknownDatasetName {
            dataset_name: dataset.to_string(),
        })
        .context(CannotLoadDatasetForAddingMdTiles)?;

    // checked before any posted file is opened, so a non-owner cannot probe paths
    db.ensure_permission(dataset_id, Permission::Owner)
        .await
        .boxed_context(crate::error::PermissionDb)
        .context(CannotLoadDatasetForAddingMdTiles)?;

    let dataset = db
        .load_dataset(&dataset_id)
        .await
        .context(CannotLoadDatasetForAddingMdTiles)?;

    // the stored grid is raw, while `dataset.result_descriptor` is the presented one
    let crate::datasets::storage::MetaDataDefinition::GdalMdMetaData(
        geoengine_operators::source::GdalMdMetaData {
            result_descriptor: dataset_descriptor,
            variables,
            presentation,
            ..
        },
    ) = db
        .load_loading_info(&dataset_id)
        .await
        .context(CannotLoadDatasetForAddingMdTiles)?
    else {
        return Err(AddDatasetMdTilesError::DatasetIsNotMdGdal);
    };

    let data_path = dataset
        .data_path
        .ok_or(AddDatasetMdTilesError::MdDatasetIsMissingDataPath)?;

    let data_path_file_path = file_path_from_data_path(&data_path, &session_context)
        .context(CannotAddMdTilesToDataset)?;

    // Each distinct array is read once, in a GDAL worker: the header is the only way to
    // validate axis-mapping sizes (in particular `Fixed` indices) at the registration trust
    // boundary, and GDAL must not run in the server process.
    let reader = GdalPoolReader::from(
        session_context
            .execution_context()
            .context(CannotAddMdTilesToDataset)?
            .get_gdal_worker(),
    );
    let mut keys = Vec::new();
    let mut to_read = HashMap::new();
    for tile in &tiles {
        let absolute_path = validate_md_tile(
            tile,
            presentation,
            &variables,
            &data_path,
            &data_path_file_path,
            &dataset_descriptor,
        )?;
        let mut params: geoengine_operators::source::GdalDatasetParameters =
            tile.params.clone().into();
        params.file_path = absolute_path;
        let key = (
            params.file_path.clone(),
            tile.array_group.clone(),
            tile.array_name.clone(),
        );
        to_read.entry(key.clone()).or_insert((tile, params));
        keys.push(key);
    }

    // remote headers cost a round trip each, so up to 16 are read concurrently
    let reads: Vec<_> = to_read
        .into_iter()
        .map(|(key, (tile, params))| {
            let reader = &reader;
            async move {
                Ok::<_, AddDatasetMdTilesError>((
                    key,
                    read_md_tile_info(reader, tile, params).await?,
                ))
            }
        })
        .collect();
    let array_infos: HashMap<_, _> = futures::stream::iter(reads)
        .buffer_unordered(16)
        .try_collect()
        .await?;

    for (tile, key) in tiles.iter().zip(&keys) {
        // the band's variable exists, `validate_md_tile` checked it
        check_md_tile_against_array(
            tile,
            &variables[tile.band as usize].axis_mapping,
            &array_infos[key],
            &dataset_descriptor,
        )?;
    }

    db.add_md_dataset_tiles(dataset_id, tiles)
        .await
        .context(CannotAddMdTilesToDataset)?;

    Ok(StatusCode::OK)
}

/// Reads the header of the tile's MD array in a GDAL worker.
async fn read_md_tile_info(
    reader: &GdalPoolReader,
    tile: &AddDatasetMdTile,
    params: geoengine_operators::source::GdalDatasetParameters,
) -> Result<MdArrayInfo, AddDatasetMdTilesError> {
    reader
        .read_md_array_info(params, tile.array_group.as_deref(), &tile.array_name)
        .await
        .context(CannotOpenMdTileFile {
            file_path: tile.params.file_path.to_string_lossy(),
            array: tile.array_group.as_ref().map_or_else(
                || tile.array_name.clone(),
                |g| format!("{g}/{}", tile.array_name),
            ),
        })
}

/// Checks a tile's declared metadata against the array it names.
///
/// This is the only place a wrong data type, axis size, grid, slice count or CRS can be caught, so
/// it runs on every data path, external included. `shape` comes from [`read_md_tile_info`].
fn check_md_tile_against_array(
    tile: &AddDatasetMdTile,
    axis_mapping: &[geoengine_operators::source::MdAxisMapping],
    shape: &MdArrayInfo,
    dataset_descriptor: &RasterResultDescriptor,
) -> Result<(), AddDatasetMdTilesError> {
    use geoengine_operators::source::MdAxisMapping;

    let file_path = tile.params.file_path.to_string_lossy().to_string();

    ensure!(
        shape.data_type == dataset_descriptor.data_type,
        MdTileDataTypeMismatch {
            expected: dataset_descriptor.data_type,
            found: shape.data_type,
            file_path,
        }
    );

    geoengine_operators::source::validate_md_axis_mapping(axis_mapping, &shape.axis_sizes)
        .context(MdTileAxisMappingInvalid {
            file_path: file_path.clone(),
        })?;

    // the size and coordinates of the axis `role`; X and Y exist in a valid mapping
    let axis = |role: MdAxisMapping| {
        std::iter::zip(axis_mapping, &shape.axis_sizes)
            .zip(&shape.coordinates)
            .find(|((axis, _), _)| **axis == role)
            .map_or((1, None), |((_, size), coordinates)| (*size, *coordinates))
    };
    let slices = tile.time_steps.len();
    // a variable without a z dimension is a single slice
    let (z_size, _) = axis(MdAxisMapping::Time);
    if z_size != slices {
        return Err(AddDatasetMdTilesError::MdTileSliceCountMismatch {
            expected: slices,
            found: z_size,
            file_path,
        });
    }

    let (x_size, x_coordinates) = axis(MdAxisMapping::X);
    let (y_size, y_coordinates) = axis(MdAxisMapping::Y);
    if (x_size, y_size) != (tile.params.width, tile.params.height) {
        return Err(AddDatasetMdTilesError::MdTileArraySizeMismatch {
            declared: (tile.params.width, tile.params.height),
            found: (x_size, y_size),
            file_path,
        });
    }

    // a declared CRS the file contradicts is a mislabelled dataset; a file that declares
    // none is not an error, because degrees-based x units justify EPSG:4326 on their own
    if let (Some(declared), Some(found)) = (
        Option::<SpatialReference>::from(dataset_descriptor.spatial_reference),
        shape.crs,
    ) && declared != found
    {
        return Err(AddDatasetMdTilesError::MdTileCrsMismatch {
            declared: declared.to_string(),
            found: found.to_string(),
            file_path,
        });
    }

    // the stated transform must put the cell centres where the file's coordinates are; the
    // usual mistake is taking the first centre for the edge, half a pixel off
    let gt = tile.params.geo_transform;
    for (role, origin, pixel, size, coordinates) in [
        (
            MdAxisMapping::X,
            gt.origin_coordinate.x,
            f64::from(gt.x_pixel_size),
            x_size,
            x_coordinates,
        ),
        (
            MdAxisMapping::Y,
            gt.origin_coordinate.y,
            f64::from(gt.y_pixel_size),
            y_size,
            y_coordinates,
        ),
    ] {
        let Some(found) = coordinates else {
            continue;
        };
        let centre = |i: usize| origin + (i as f64 + 0.5) * pixel;
        let (first, last) = (centre(0), centre(size - 1));
        let tolerance = 1e-3 * pixel.abs();
        if !found.uniform
            || (found.first.get() - first).abs() > tolerance
            || (found.last.get() - last).abs() > tolerance
        {
            return Err(AddDatasetMdTilesError::MdTileCoordinateMismatch {
                axis: format!("{role:?}"),
                expected: format!("uniform cell centres {first} .. {last}"),
                found: format!(
                    "{}cell centres {} .. {}",
                    if found.uniform { "" } else { "non-uniform " },
                    found.first,
                    found.last
                ),
                file_path,
            });
        }
    }

    Ok(())
}

/// Validates the declared parts of one MD tile at the trust boundary, without opening it: the
/// path must be valid, the band and its variable must exist, the time steps must be
/// consecutive, and the raw grid must match the dataset's, fit its `presentation` and fill the
/// row's spatial partition.
/// Returns the resolved path. The array itself is checked by [`check_md_tile_against_array`].
fn validate_md_tile(
    tile: &AddDatasetMdTile,
    presentation: MdPresentation,
    variables: &[geoengine_operators::source::MdVariable],
    data_path: &DataPath,
    data_path_file_path: &std::path::Path,
    dataset_descriptor: &RasterResultDescriptor,
) -> Result<PathBuf, AddDatasetMdTilesError> {
    let file_path = tile.params.file_path.to_string_lossy().to_string();

    let absolute_path =
        validate_tile_file_path(&tile.params.file_path, data_path, data_path_file_path).context(
            InvalidMdTileFile {
                file_path: file_path.clone(),
            },
        )?;

    // each band has a variable, unless the dataset is from `add_from_directory`, which did not
    // pass `create_dataset_handler`
    let band_count = dataset_descriptor.bands.count().min(variables.len() as u32);
    ensure!(
        tile.band < band_count,
        MdTileBandDoesNotExist {
            band_count,
            found: tile.band,
            file_path: file_path.clone(),
        }
    );

    // required for every file, on every data path: the slice count below is derived from it,
    // and a file with no declared slices would contribute nothing to the time axis
    ensure!(
        !tile.time_steps.is_empty(),
        MdTileMissingTimeSteps {
            file_path: file_path.clone(),
        }
    );

    // the dataset declares the raw grid: the file's own transform (south-up y and 0..360
    // longitudes are only normalised to north-up, never shifted) has to match it exactly.
    // The descriptor may be declared in the file's own orientation, so it is normalised the
    // same way before the comparison.
    let expected = MdPresentation::Raw.presented_geo_transform(
        dataset_descriptor.spatial_grid.geo_transform().into(),
        dataset_descriptor.spatial_grid.grid_shape().axis_size_y() as isize,
    );
    let file_transform = MdPresentation::Raw.presented_geo_transform(
        geoengine_operators::source::GdalDatasetGeoTransform::from(tile.params.geo_transform),
        tile.params.height as isize,
    );
    // a wrapped dataset reads its rows in raw windows from the dataset origin, so a file that
    // starts whole pixels further east would be missed there
    let same_origin_x = (expected.origin_coordinate().x - file_transform.origin_coordinate().x)
        .abs()
        < expected.x_pixel_size().get().abs() / 2.0;
    ensure!(
        expected.is_compatible_grid(file_transform)
            && (presentation == MdPresentation::Raw || same_origin_x),
        MdTileGeoTransformMismatch {
            expected,
            found: file_transform,
            file_path: file_path.clone(),
        }
    );
    let params: geoengine_operators::source::GdalDatasetParameters = tile.params.clone().into();
    presentation
        .validate(&params)
        .context(MdTileUnpresentable {
            file_path: file_path.clone(),
        })?;

    // queries find a file by this box, so a wrong one, e.g. the presented box of a wrapped
    // file, would silently leave parts of the file unread
    let declared =
        geoengine_datatypes::primitives::SpatialPartition2D::from(tile.spatial_partition);
    let expected = params.spatial_grid_definition().spatial_partition();
    let pixel_size = f64::from(params.geo_transform.x_pixel_size)
        .abs()
        .min(f64::from(params.geo_transform.y_pixel_size).abs());
    ensure!(
        approx_eq!(
            geoengine_datatypes::primitives::SpatialPartition2D,
            declared,
            expected,
            epsilon = 1e-3 * pixel_size
        ),
        MdTileSpatialPartitionMismatch {
            declared,
            expected,
            file_path: file_path.clone(),
        }
    );

    // a file's slices must be consecutive and not inverted, which orders them: the reader maps a global z
    // index onto a slice by offset (`gz - z_start + local_offset`), so a hole in the file's own
    // steps would shift every slice after it and silently read the wrong data. The dataset axis
    // fills the hole with an empty step, which no file's offset accounts for. Only a single step
    // may be an instant: of consecutive ones, two would be the same step.
    let single_step = tile.time_steps.len() == 1;
    ensure!(
        tile.time_steps
            .iter()
            .all(|step| step.start < step.end || (single_step && step.start == step.end))
            && tile
                .time_steps
                .windows(2)
                .all(|pair| pair[0].end == pair[1].start),
        MdTileTimeAxisHoles {
            file_path: file_path.clone(),
        }
    );

    Ok(absolute_path)
}

/// Retrieves details about a dataset using the internal name.
#[utoipa::path(
    tag = "Datasets",
    get,
    path = "/dataset/{dataset}",
    responses(
        (status = 200, description = "OK", body = Dataset,
            example = json!({
                "id": {
                    "internal": "9c874b9e-cea0-4553-b727-a13cb26ae4bb"
                },
                "name": "Germany",
                "description": "Boundaries of Germany",
                "resultDescriptor": {
                    "vector": {
                        "dataType": "MultiPolygon",
                        "spatialReference": "EPSG:4326",
                        "columns": {}
                    }
                },
                "sourceOperator": "OgrSource"
            })
        ),
        (status = 404, description = "Unknown dataset", body = ProblemDetails, content_type = "application/problem+json", examples(
            ("Referenced an unknown dataset" = (value = json!({
                "type": "https://geoengine.io/errors/#unknown-dataset-name",
                "title": "Unknown dataset name",
                "status": 404,
                "detail": "Dataset with name 'ndvi' does not exist or is not accessible",
                "retryable": false,
                "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
            })))
        )),
        (status = 401, response = crate::api::model::responses::UnauthorizedUserResponse)
    ),
    params(
        ("dataset" = DatasetName, description = "Dataset Name")
    ),
    security(
        ("session_token" = [])
    )
)]
pub async fn get_dataset_handler<C: ApplicationContext>(
    Path(real_dataset): Path<DatasetName>,
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
) -> Result<impl IntoResponse, GetDatasetError> {
    let session_ctx = app_ctx.session_context(session).db();

    let dataset_id = session_ctx
        .resolve_dataset_name_to_id(&real_dataset)
        .await
        .context(CannotLoadDataset)?;

    // handle the case where the dataset name is not known
    let dataset_id = dataset_id
        .ok_or(error::Error::UnknownDatasetName {
            dataset_name: real_dataset.to_string(),
        })
        .context(CannotLoadDataset)?;

    let dataset = session_ctx
        .load_dataset(&dataset_id)
        .await
        .context(CannotLoadDataset)?;

    let dataset: Dataset = dataset.into();

    Ok(axum::Json(dataset))
}

/// Update details about a dataset using the internal name.
#[utoipa::path(
    tag = "Datasets",
    post,
    path = "/dataset/{dataset}",
    request_body = UpdateDataset,
    responses(
        (status = 200, description = "OK" ),
        (status = 404, description = "Unknown dataset", body = ProblemDetails, content_type = "application/problem+json", examples(
            ("Referenced an unknown dataset" = (value = json!({
                "type": "https://geoengine.io/errors/#unknown-dataset-name",
                "title": "Unknown dataset name",
                "status": 404,
                "detail": "Cannot load dataset for update",
                "causes": ["Dataset with name 'ndvi' does not exist or is not accessible"],
                "retryable": false,
                "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
            })))
        )),
        (status = 401, response = crate::api::model::responses::UnauthorizedUserResponse)
    ),
    params(
        ("dataset" = DatasetName, description = "Dataset Name"),
    ),
    security(
        ("session_token" = [])
    )
)]
pub async fn update_dataset_handler<C: ApplicationContext>(
    Path(real_dataset): Path<DatasetName>,
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    ValidatedJson(update): ValidatedJson<UpdateDataset>,
) -> Result<impl IntoResponse, UpdateDatasetError> {
    let session_ctx = app_ctx.session_context(session).db();

    let dataset_id = session_ctx
        .resolve_dataset_name_to_id(&real_dataset)
        .await
        .context(CannotLoadDatasetForUpdate)?;

    // handle the case where the dataset name is not known
    let dataset_id = dataset_id
        .ok_or(error::Error::UnknownDatasetName {
            dataset_name: real_dataset.to_string(),
        })
        .context(CannotLoadDatasetForUpdate)?;

    session_ctx
        .update_dataset(dataset_id, update)
        .await
        .context(CannotUpdateDataset)?;

    Ok(StatusCode::OK)
}

/// Retrieves the loading information of a dataset
#[utoipa::path(
    tag = "Datasets",
    get,
    path = "/dataset/{dataset}/loadingInfo",
    responses(
        (status = 200, description = "OK", body = MetaDataDefinition)
    ),
    params(
        ("dataset" = DatasetName, description = "Dataset Name")
    ),
    security(
        ("session_token" = [])
    )
)]
pub async fn get_loading_info_handler<C: ApplicationContext>(
    Path(real_dataset): Path<DatasetName>,
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
) -> Result<axum::Json<MetaDataDefinition>> {
    let session_ctx = app_ctx.session_context(session).db();

    let dataset_id = session_ctx
        .resolve_dataset_name_to_id(&real_dataset)
        .await?;

    // handle the case where the dataset name is not known
    let dataset_id = dataset_id.ok_or(error::Error::UnknownDatasetName {
        dataset_name: real_dataset.to_string(),
    })?;

    let dataset = session_ctx.load_loading_info(&dataset_id).await?;

    Ok(axum::Json(dataset.into()))
}

/// Updates the dataset's loading info
#[utoipa::path(
    tag = "Datasets",
    put,
    path = "/dataset/{dataset}/loadingInfo",
    request_body = MetaDataDefinition,
    responses(
        (status = 200, description = "OK"),
        (status = 400, description = "Bad request", body = ProblemDetails, content_type = "application/problem+json"),
        (status = 401, response = crate::api::model::responses::UnauthorizedUserResponse)
    ),
    params(
        ("dataset" = DatasetName, description = "Dataset Name"),
    ),
    security(
        ("session_token" = [])
    )
)]
pub async fn update_loading_info_handler<C: ApplicationContext>(
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    Path(real_dataset): Path<DatasetName>,
    Json(meta_data): Json<MetaDataDefinition>,
) -> Result<StatusCode> {
    let session_ctx = app_ctx.session_context(session).db();

    let dataset_id = session_ctx
        .resolve_dataset_name_to_id(&real_dataset)
        .await?;

    // handle the case where the dataset name is not known
    let dataset_id = dataset_id.ok_or(error::Error::UnknownDatasetName {
        dataset_name: real_dataset.to_string(),
    })?;

    if let MetaDataDefinition::GdalMdMetaData(md) = &meta_data {
        validate_md_meta_data(md).map_err(|source| error::Error::InvalidMdMetaData {
            source: Box::new(source),
        })?;
    }
    session_ctx
        .update_dataset_loading_info(dataset_id, &meta_data.into())
        .await?;

    Ok(StatusCode::OK)
}

/// Updates the dataset's symbology
#[utoipa::path(
    tag = "Datasets",
    put,
    path = "/dataset/{dataset}/symbology",
    request_body = Symbology,
    responses(
        (status = 200, description = "OK"),
        (status = 400, description = "Bad request", body = ProblemDetails, content_type = "application/problem+json"),
        (status = 401, response = crate::api::model::responses::UnauthorizedUserResponse)
    ),
    params(
        ("dataset" = DatasetName, description = "Dataset Name"),
    ),
    security(
        ("session_token" = [])
    )
)]
pub async fn update_dataset_symbology_handler<C: ApplicationContext>(
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    Path(real_dataset): Path<DatasetName>,
    Json(symbology): Json<Symbology>,
) -> Result<impl IntoResponse> {
    let session_ctx = app_ctx.session_context(session).db();

    let dataset_id = session_ctx
        .resolve_dataset_name_to_id(&real_dataset)
        .await?;

    // handle the case where the dataset name is not known
    let dataset_id = dataset_id.ok_or(error::Error::UnknownDatasetName {
        dataset_name: real_dataset.to_string(),
    })?;

    session_ctx
        .update_dataset_symbology(dataset_id, &symbology)
        .await?;

    Ok(StatusCode::OK)
}

/// Updates the dataset's provenance.
#[utoipa::path(
    tag = "Datasets",
    put,
    path = "/dataset/{dataset}/provenance",
    request_body = Provenances,
    responses(
        (status = 200, description = "OK"),
        (status = 400, description = "Bad request", body = ProblemDetails, content_type = "application/problem+json"),
        (status = 401, response = crate::api::model::responses::UnauthorizedUserResponse)
    ),
    params(
        ("dataset" = DatasetName, description = "Dataset Name"),
    ),
    security(
        ("session_token" = [])
    )
)]
pub async fn update_dataset_provenance_handler<C: ApplicationContext>(
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    Path(real_dataset): Path<DatasetName>,
    ValidatedJson(provenance): ValidatedJson<Provenances>,
) -> Result<StatusCode> {
    let session_ctx = app_ctx.session_context(session).db();

    let dataset_id = session_ctx
        .resolve_dataset_name_to_id(&real_dataset)
        .await?;

    // handle the case where the dataset name is not known
    let dataset_id = dataset_id.ok_or(error::Error::UnknownDatasetName {
        dataset_name: real_dataset.to_string(),
    })?;

    let provenance = provenance
        .provenances
        .into_iter()
        .map(Into::into)
        .collect::<Vec<_>>();

    session_ctx
        .update_dataset_provenance(dataset_id, &provenance)
        .await?;

    Ok(StatusCode::OK)
}

pub async fn create_upload_dataset<C: ApplicationContext>(
    session: C::Session,
    app_ctx: C,
    upload_id: UploadId,
    mut definition: DatasetDefinition,
) -> Result<axum::Json<DatasetNameResponse>, CreateDatasetError> {
    let db = app_ctx.session_context(session).db();
    let upload = db.load_upload(upload_id).await.context(CannotLoadUpload)?;

    add_tag(&mut definition.properties, "upload".to_owned());

    adjust_meta_data_path(&mut definition.meta_data, &upload)
        .context(CannotResolveUploadFilePath)?;

    let result = db
        .add_dataset(
            definition.properties.into(),
            definition.meta_data.into(),
            Some(DataPath::Upload(upload_id)),
        )
        .await
        .context(CannotCreateDataset)?;

    Ok(axum::Json(result.name.into()))
}

pub fn adjust_meta_data_path<A: AdjustFilePath>(
    meta: &mut MetaDataDefinition,
    adjust: &A,
) -> Result<()> {
    match meta {
        MetaDataDefinition::MockMetaData(_) => {}
        MetaDataDefinition::OgrMetaData(m) => {
            m.loading_info.file_name = adjust.adjust_file_path(&m.loading_info.file_name)?;
        }
        MetaDataDefinition::GdalMetaDataRegular(m) => {
            m.params.file_path = adjust.adjust_file_path(&m.params.file_path)?;
        }
        MetaDataDefinition::GdalStatic(m) => {
            m.params.file_path = adjust.adjust_file_path(&m.params.file_path)?;
        }
        MetaDataDefinition::GdalMetadataNetCdfCf(m) => {
            m.params.file_path = adjust.adjust_file_path(&m.params.file_path)?;
        }
        MetaDataDefinition::GdalMetaDataList(m) => {
            for p in &mut m.params {
                if let Some(ref mut params) = p.params {
                    params.file_path = adjust.adjust_file_path(&params.file_path)?;
                }
            }
        }
        MetaDataDefinition::GdalMultiBand(_gdal_multi_band) => {
            // do nothing, the file paths are not inside the meta data defintion but inside the dataset's tiles
        }
        MetaDataDefinition::GdalMdMetaData(_gdal_md_meta_data) => {
            // do nothing, the file paths are not inside the meta data definition but inside the dataset's MD tiles
        }
    }
    Ok(())
}

/// Add the upload tag to the dataset properties.
/// If the tag already exists, it will not be added again.
pub fn add_tag(properties: &mut AddDataset, tag: String) {
    if let Some(ref mut tags) = properties.tags {
        if !tags.contains(&tag) {
            tags.push(tag);
        }
    } else {
        properties.tags = Some(vec![tag]);
    }
}

/// Creates a new dataset using previously uploaded files.
/// The format of the files will be automatically detected when possible.
#[utoipa::path(
    tag = "Datasets",
    post,
    path = "/dataset/auto",
    request_body = AutoCreateDataset,
    responses(
        (status = 200, description = "Name of the created dataset", body = DatasetNameResponse),
        (status = 400, description = "Bad request", body = ProblemDetails, content_type = "application/problem+json", examples(
            ("Body is invalid json" = (value = json!({
                "type": "https://geoengine.io/errors/#invalid-body",
                "title": "Invalid body",
                "status": 400,
                "detail": "The request body is invalid",
                "causes": ["expected `,` or `}` at line 13 column 7"],
                "retryable": false,
                "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
            }))),
            ("Failed to read body" = (value = json!({
                "type": "https://geoengine.io/errors/#unreadable-payload",
                "title": "Unreadable payload",
                "status": 400,
                "detail": "Could not read the request body",
                "retryable": false,
                "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
            }))),
            ("Dataset name is empty" = (value = json!({
                "type": "https://geoengine.io/errors/#invalid-dataset-name",
                "title": "Invalid dataset name",
                "status": 400,
                "detail": "Invalid dataset name",
                "retryable": false,
                "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
            }))),
            ("Upload filename is invalid" = (value = json!({
                "type": "https://geoengine.io/errors/#invalid-upload-file-name",
                "title": "Invalid upload file name",
                "status": 400,
                "detail": "Invalid upload file name",
                "retryable": false,
                "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
            }))),
            ("Dataset has no auto-importable layer" = (value = json!({
                "type": "https://geoengine.io/errors/#dataset-has-no-auto-importable-layer",
                "title": "Dataset has no auto importable layer",
                "status": 400,
                "detail": "Dataset has no auto importable layer",
                "retryable": false,
                "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
            })))
        )),
        (status = 404, description = "Unknown upload", body = ProblemDetails, content_type = "application/problem+json", examples(
            ("Referenced an unknown upload" = (value = json!({
                "type": "https://geoengine.io/errors/#unknown-upload-id",
                "title": "Unknown upload id",
                "status": 404,
                "detail": "Unknown upload id",
                "retryable": false,
                "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
            })))
        )),
        (status = 401, response = crate::api::model::responses::UnauthorizedUserResponse),
        (status = 413, response = crate::api::model::responses::PayloadTooLargeResponse),
        (status = 415, response = crate::api::model::responses::UnsupportedMediaTypeForJsonResponse)
    ),
    security(
        ("session_token" = [])
    )
)]
pub async fn auto_create_dataset_handler<C: ApplicationContext>(
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    ValidatedJson(create): ValidatedJson<AutoCreateDataset>,
) -> Result<axum::Json<DatasetNameResponse>> {
    let db = app_ctx.session_context(session).db();
    let upload = db.load_upload(create.upload).await?;

    let main_file_path = upload.id.root_path()?.join(&create.main_file);
    let meta_data = auto_detect_vector_meta_data_definition(&main_file_path, &create.layer_name)?;
    let meta_data = crate::datasets::storage::MetaDataDefinition::OgrMetaData(meta_data);

    let properties = AddDataset {
        name: None,
        display_name: create.dataset_name,
        description: create.dataset_description,
        source_operator: meta_data.source_operator_type().to_owned(),
        symbology: None,
        provenance: None,
        tags: Some(vec!["upload".to_owned(), "auto".to_owned()]),
    };

    let result = db
        .add_dataset(
            properties.into(),
            meta_data,
            Some(DataPath::Upload(upload.id)),
        )
        .await?;

    Ok(axum::Json(result.name.into()))
}

/// Inspects an upload and suggests metadata that can be used when creating a new dataset based on it.
/// Tries to automatically detect the main file and layer name if not specified.
#[utoipa::path(
    tag = "Datasets",
    post,
    path = "/dataset/suggest",
    request_body = SuggestMetaData,
    responses(
        (status = 200, description = "OK", body = MetaDataSuggestion,
            example = json!({
                "mainFile": "germany_polygon.gpkg",
                "metaData": {
                    "type": "OgrMetaData",
                    "loadingInfo": {
                        "fileName": "upload/23c9ea9e-15d6-453b-a243-1390967a5669/germany_polygon.gpkg",
                        "layerName": "test_germany",
                        "dataType": "MultiPolygon",
                        "time": {
                            "type": "none"
                        },
                        "defaultGeometry": null,
                        "columns": {
                            "formatSpecifics": null,
                            "x": "",
                            "y": null,
                            "int": [],
                            "float": [],
                            "text": [],
                            "bool": [],
                            "datetime": [],
                            "rename": null
                        },
                        "forceOgrTimeFilter": false,
                        "forceOgrSpatialFilter": false,
                        "onError": "ignore",
                        "sqlQuery": null,
                        "attributeQuery": null
                    },
                    "resultDescriptor": {
                        "dataType": "MultiPolygon",
                        "spatialReference": "EPSG:4326",
                        "columns": {},
                        "time": null,
                        "bbox": null
                    }
                }
            })
        ),
        (status = 400, description = "Bad request", body = ProblemDetails, content_type = "application/problem+json", examples(
            ("Body is invalid json" = (value = json!({
                "type": "https://geoengine.io/errors/#invalid-body",
                "title": "Invalid body",
                "status": 400,
                "detail": "The request body is invalid",
                "causes": ["expected `,` or `}` at line 13 column 7"],
                "retryable": false,
                "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
            }))),
            ("No suitable mainfile found" = (value = json!({
                "type": "https://geoengine.io/errors/#no-main-file-candidate-found",
                "title": "No main file candidate found",
                "status": 400,
                "detail": "No main file candidate found",
                "retryable": false,
                "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
            })))
        )),
        (status = 404, description = "Unknown upload", body = ProblemDetails, content_type = "application/problem+json", examples(
            ("Referenced an unknown upload" = (value = json!({
                "type": "https://geoengine.io/errors/#unknown-upload-id",
                "title": "Unknown upload id",
                "status": 404,
                "detail": "Unknown upload id",
                "retryable": false,
                "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
            })))
        )),
        (status = 401, response = crate::api::model::responses::UnauthorizedUserResponse)
    ),
    security(
        ("session_token" = [])
    )
)]
pub async fn suggest_meta_data_handler<C: ApplicationContext>(
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    Json(suggest): Json<SuggestMetaData>,
) -> Result<impl IntoResponse> {
    let (root_path, main_file) = match suggest.data_path {
        DataPath::Upload(upload) => {
            let upload = app_ctx
                .session_context(session)
                .db()
                .load_upload(upload)
                .await?;

            let main_file = suggest
                .main_file
                .or_else(|| suggest_main_file(&upload))
                .ok_or(error::Error::NoMainFileCandidateFound)?;

            let root_path = upload.id.root_path()?;

            (Some(root_path), main_file)
        }
        DataPath::Volume(volume) => {
            let main_file = suggest
                .main_file
                .ok_or(error::Error::NoMainFileCandidateFound)?;

            let volumes = Volumes::default();

            let root_path = volumes.volumes.iter().find(|v| v.name == volume).ok_or(
                crate::error::Error::UnknownVolumeName {
                    volume_name: volume.0,
                },
            )?;

            (Some(root_path.path.clone()), main_file)
        }
        DataPath::External => {
            let main_file = suggest
                .main_file
                .ok_or(error::Error::NoMainFileCandidateFound)?;

            // Validate that the file path is a valid external path (GDAL VSI path)
            DataPath::External
                .validate_file_path(std::path::Path::new(&main_file))
                .map_err(|_| error::Error::InvalidPath)?;

            // For external data, the file path is already absolute; no root path to resolve against
            (None, main_file)
        }
    };

    let layer_name = suggest.layer_name;

    let main_file_path = if let Some(ref root_path) = root_path {
        path_with_base_path(root_path, std::path::Path::new(&main_file))?
    } else {
        // For external data, the file path is already absolute
        std::path::Path::new(&main_file).to_path_buf()
    };

    let dataset = gdal_open_dataset(&main_file_path)?;

    if dataset.layer_count() > 0 {
        let meta_data = auto_detect_vector_meta_data_definition(&main_file_path, &layer_name)?;

        let layer_name = meta_data.loading_info.layer_name.clone();

        let meta_data = crate::datasets::storage::MetaDataDefinition::OgrMetaData(meta_data);

        Ok(axum::Json(MetaDataSuggestion {
            main_file,
            layer_name,
            meta_data: meta_data.into(),
        }))
    } else {
        let mut gdal_params =
            gdal_parameters_from_dataset(&dataset, 1, &main_file_path, None, None)?;
        if let Some(ref root_path) = root_path
            && let Ok(relative_path) = gdal_params.file_path.strip_prefix(root_path)
        {
            gdal_params.file_path = relative_path.to_path_buf();
        }
        let result_descriptor = raster_descriptor_from_dataset(&dataset, 1)?;

        Ok(axum::Json(MetaDataSuggestion {
            main_file,
            layer_name: String::new(),
            meta_data: MetaDataDefinition::GdalMetaDataList(GdalMetaDataList {
                r#type: Default::default(),
                result_descriptor: result_descriptor.into(),
                params: vec![GdalLoadingInfoTemporalSlice {
                    time: TimeInterval::default().into(),
                    params: Some(gdal_params.into()),
                    cache_ttl: None,
                }],
            }),
        }))
    }
}

fn suggest_main_file(upload: &Upload) -> Option<String> {
    let known_extensions = ["csv", "shp", "json", "geojson", "gpkg", "sqlite"]; // TODO: rasters

    if upload.files.len() == 1 {
        return Some(upload.files[0].name.clone());
    }

    let mut sorted_files = upload.files.clone();
    sorted_files.sort_by_key(|b| std::cmp::Reverse(b.byte_size));

    for file in sorted_files {
        if known_extensions.iter().any(|ext| file.name.ends_with(ext)) {
            return Some(file.name);
        }
    }
    None
}

#[expect(
    clippy::ref_option,
    reason = "the callers have a reference to an `Option`"
)]
fn select_layer_from_dataset<'a>(
    dataset: &'a gdal::Dataset,
    layer_name: &Option<String>,
) -> Result<Layer<'a>> {
    if let Some(layer_name) = layer_name {
        dataset.layer_by_name(layer_name).map_err(|_| {
            crate::error::Error::DatasetInvalidLayerName {
                layer_name: layer_name.clone(),
            }
        })
    } else {
        dataset
            .layer(0)
            .map_err(|_| crate::error::Error::DatasetHasNoAutoImportableLayer)
    }
}

#[expect(
    clippy::ref_option,
    reason = "the callers have a reference to an `Option`"
)]
fn auto_detect_vector_meta_data_definition(
    main_file_path: &std::path::Path,
    layer_name: &Option<String>,
) -> Result<StaticMetaData<OgrSourceDataset, VectorResultDescriptor, VectorQueryRectangle>> {
    let dataset = gdal_open_dataset(main_file_path)?;

    auto_detect_vector_meta_data_definition_from_dataset(&dataset, main_file_path, layer_name)
}

#[expect(
    clippy::ref_option,
    reason = "the callers have a reference to an `Option`"
)]
fn auto_detect_vector_meta_data_definition_from_dataset(
    dataset: &gdal::Dataset,
    main_file_path: &std::path::Path,
    layer_name: &Option<String>,
) -> Result<StaticMetaData<OgrSourceDataset, VectorResultDescriptor, VectorQueryRectangle>> {
    let layer = select_layer_from_dataset(dataset, layer_name)?;

    let columns_map = detect_columns(&layer);
    let columns_vecs = column_map_to_column_vecs(&columns_map);

    let mut geometry = detect_vector_geometry(&layer);
    let mut x = String::new();
    let mut y: Option<String> = None;

    if geometry.data_type == VectorDataType::Data {
        // help Gdal detecting geometry
        if let Some(auto_detect) = gdal_autodetect(main_file_path, &columns_vecs.text) {
            let layer = select_layer_from_dataset(&auto_detect.dataset, layer_name)?;
            geometry = detect_vector_geometry(&layer);
            if geometry.data_type != VectorDataType::Data {
                x = auto_detect.x;
                y = auto_detect.y;
            }
        }
    }

    let time = detect_time_type(&columns_vecs);

    Ok(StaticMetaData::<_, _, VectorQueryRectangle> {
        loading_info: OgrSourceDataset {
            file_name: main_file_path.into(),
            layer_name: geometry.layer_name.unwrap_or_else(|| layer.name()),
            data_type: Some(geometry.data_type),
            time,
            default_geometry: None,
            columns: Some(OgrSourceColumnSpec {
                format_specifics: None,
                x,
                y,
                int: columns_vecs.int,
                float: columns_vecs.float,
                text: columns_vecs.text,
                bool: vec![],
                datetime: columns_vecs.date,
                rename: None,
            }),
            force_ogr_time_filter: false,
            force_ogr_spatial_filter: false,
            on_error: OgrSourceErrorSpec::Ignore,
            sql_query: None,
            attribute_query: None,
            cache_ttl: None,
        },
        result_descriptor: VectorResultDescriptor {
            data_type: geometry.data_type,
            spatial_reference: geometry.spatial_reference,
            columns: columns_map
                .into_iter()
                .filter_map(|(k, v)| {
                    v.try_into()
                        .map(|v| {
                            (
                                k,
                                VectorColumnInfo {
                                    data_type: v,
                                    measurement: Measurement::Unitless,
                                },
                            )
                        })
                        .ok()
                }) // ignore all columns here that don't have a corresponding type in our collections
                .collect(),
            time: None,
            bbox: None,
        },
        phantom: Default::default(),
    })
}

/// create Gdal dataset with autodetect parameters based on available columns
fn gdal_autodetect(path: &std::path::Path, columns: &[String]) -> Option<GdalAutoDetect> {
    let columns_lower = columns.iter().map(|s| s.to_lowercase()).collect::<Vec<_>>();

    // TODO: load candidates from config
    let xy = [("x", "y"), ("lon", "lat"), ("longitude", "latitude")];

    for (x, y) in xy {
        let mut found_x = None;
        let mut found_y = None;

        for (column_lower, column) in columns_lower.iter().zip(columns) {
            if x == column_lower {
                found_x = Some(column);
            }

            if y == column_lower {
                found_y = Some(column);
            }

            if let (Some(x), Some(y)) = (found_x, found_y) {
                let mut dataset_options = DatasetOptions::default();

                let open_opts = &[
                    &format!("X_POSSIBLE_NAMES={x}"),
                    &format!("Y_POSSIBLE_NAMES={y}"),
                    "AUTODETECT_TYPE=YES",
                ];

                dataset_options.open_options = Some(open_opts);

                return gdal_open_dataset_ex(path, dataset_options)
                    .ok()
                    .map(|dataset| GdalAutoDetect {
                        dataset,
                        x: x.clone(),
                        y: Some(y.clone()),
                    });
            }
        }
    }

    // TODO: load candidates from config
    let geoms = ["geom", "wkt"];
    for geom in geoms {
        for (column_lower, column) in columns_lower.iter().zip(columns) {
            if geom == column_lower {
                let mut dataset_options = DatasetOptions::default();

                let open_opts = &[
                    &format!("GEOM_POSSIBLE_NAMES={column}"),
                    "AUTODETECT_TYPE=YES",
                ];

                dataset_options.open_options = Some(open_opts);

                return gdal_open_dataset_ex(path, dataset_options)
                    .ok()
                    .map(|dataset| GdalAutoDetect {
                        dataset,
                        x: geom.to_owned(),
                        y: None,
                    });
            }
        }
    }

    None
}

fn detect_time_type(columns: &Columns) -> OgrSourceDatasetTimeType {
    // TODO: load candidate names from config
    let known_start = [
        "start",
        "time",
        "begin",
        "date",
        "time_start",
        "start time",
        "date_start",
        "start date",
        "datetime",
        "date_time",
        "date time",
        "event",
        "timestamp",
        "time_from",
        "t1",
        "t",
    ];
    let known_end = [
        "end",
        "stop",
        "time2",
        "date2",
        "time_end",
        "time_stop",
        "time end",
        "time stop",
        "end time",
        "stop time",
        "date_end",
        "date_stop",
        "date end",
        "date stop",
        "end date",
        "stop date",
        "time_to",
        "t2",
    ];
    let known_duration = ["duration", "length", "valid for", "valid_for"];

    let mut start = None;
    let mut end = None;
    for column in &columns.date {
        if known_start.contains(&column.as_ref()) && start.is_none() {
            start = Some(column);
        } else if known_end.contains(&column.as_ref()) && end.is_none() {
            end = Some(column);
        }

        if start.is_some() && end.is_some() {
            break;
        }
    }

    let duration = columns
        .int
        .iter()
        .find(|c| known_duration.contains(&c.as_ref()));

    match (start, end, duration) {
        (Some(start), Some(end), _) => OgrSourceDatasetTimeType::StartEnd {
            start_field: start.clone(),
            start_format: OgrSourceTimeFormat::Auto,
            end_field: end.clone(),
            end_format: OgrSourceTimeFormat::Auto,
        },
        (Some(start), None, Some(duration)) => OgrSourceDatasetTimeType::StartDuration {
            start_field: start.clone(),
            start_format: OgrSourceTimeFormat::Auto,
            duration_field: duration.clone(),
        },
        (Some(start), None, None) => OgrSourceDatasetTimeType::Start {
            start_field: start.clone(),
            start_format: OgrSourceTimeFormat::Auto,
            duration: OgrSourceDurationSpec::Zero,
        },
        _ => OgrSourceDatasetTimeType::None,
    }
}

fn detect_vector_geometry(layer: &Layer) -> DetectedGeometry {
    for g in layer.defn().geom_fields() {
        if let Ok(data_type) = VectorDataType::try_from_ogr_type_code(g.field_type()) {
            return DetectedGeometry {
                layer_name: Some(layer.name()),
                data_type,
                spatial_reference: g
                    .spatial_ref()
                    .context(error::Gdal)
                    .and_then(|s| {
                        let s: Result<SpatialReference> = s.try_into().map_err(Into::into);
                        s
                    })
                    .map_or(SpatialReferenceOption::Unreferenced, Into::into),
            };
        }
    }

    // fallback type if no geometry was found
    DetectedGeometry {
        layer_name: Some(layer.name()),
        data_type: VectorDataType::Data,
        spatial_reference: SpatialReferenceOption::Unreferenced,
    }
}

struct GdalAutoDetect {
    dataset: gdal::Dataset,
    x: String,
    y: Option<String>,
}

struct DetectedGeometry {
    layer_name: Option<String>,
    data_type: VectorDataType,
    spatial_reference: SpatialReferenceOption,
}

struct Columns {
    int: Vec<String>,
    float: Vec<String>,
    text: Vec<String>,
    date: Vec<String>,
}

enum ColumnDataType {
    Int,
    Float,
    Text,
    Date,
    Unknown,
}

impl TryFrom<ColumnDataType> for FeatureDataType {
    type Error = error::Error;

    fn try_from(value: ColumnDataType) -> Result<Self, Self::Error> {
        match value {
            ColumnDataType::Int => Ok(Self::Int),
            ColumnDataType::Float => Ok(Self::Float),
            ColumnDataType::Text => Ok(Self::Text),
            ColumnDataType::Date => Ok(Self::DateTime),
            ColumnDataType::Unknown => Err(error::Error::NoFeatureDataTypeForColumnDataType),
        }
    }
}

impl TryFrom<ColumnDataType> for crate::api::model::datatypes::FeatureDataType {
    type Error = error::Error;

    fn try_from(value: ColumnDataType) -> Result<Self, Self::Error> {
        match value {
            ColumnDataType::Int => Ok(Self::Int),
            ColumnDataType::Float => Ok(Self::Float),
            ColumnDataType::Text => Ok(Self::Text),
            ColumnDataType::Date => Ok(Self::DateTime),
            ColumnDataType::Unknown => Err(error::Error::NoFeatureDataTypeForColumnDataType),
        }
    }
}

fn detect_columns(layer: &Layer) -> HashMap<String, ColumnDataType> {
    let mut columns = HashMap::default();

    for field in layer.defn().fields() {
        let field_type = field.field_type();

        let data_type = match field_type {
            OGRFieldType::OFTInteger | OGRFieldType::OFTInteger64 => ColumnDataType::Int,
            OGRFieldType::OFTReal => ColumnDataType::Float,
            OGRFieldType::OFTString => ColumnDataType::Text,
            OGRFieldType::OFTDate | OGRFieldType::OFTDateTime => ColumnDataType::Date,
            _ => ColumnDataType::Unknown,
        };

        columns.insert(field.name(), data_type);
    }

    columns
}

fn column_map_to_column_vecs(columns: &HashMap<String, ColumnDataType>) -> Columns {
    let mut int = Vec::new();
    let mut float = Vec::new();
    let mut text = Vec::new();
    let mut date = Vec::new();

    for (k, v) in columns {
        match v {
            ColumnDataType::Int => int.push(k.clone()),
            ColumnDataType::Float => float.push(k.clone()),
            ColumnDataType::Text => text.push(k.clone()),
            ColumnDataType::Date => date.push(k.clone()),
            ColumnDataType::Unknown => {}
        }
    }

    Columns {
        int,
        float,
        text,
        date,
    }
}

/// Delete a dataset
#[utoipa::path(
    tag = "Datasets",
    delete,
    path = "/dataset/{dataset}",
    responses(
        (status = 200, description = "OK"),
        (status = 403, description = "Permission denied", body = ProblemDetails, content_type = "application/problem+json", examples(
            ("Given dataset can only be deleted by owner" = (value = json!({
                "type": "https://geoengine.io/errors/#operation-requires-owner-permission",
                "title": "Operation requires owner permission",
                "status": 403,
                "detail": "Operation requires owner permission",
                "retryable": false,
                "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
            })))
        )),
        (status = 404, description = "Unknown dataset", body = ProblemDetails, content_type = "application/problem+json", examples(
            ("Referenced an unknown dataset" = (value = json!({
                "type": "https://geoengine.io/errors/#unknown-dataset-name",
                "title": "Unknown dataset name",
                "status": 404,
                "detail": "Dataset with name 'ndvi' does not exist or is not accessible",
                "retryable": false,
                "requestId": "a1b2c3d4-e5f6-4a7b-8c9d-0e1f2a3b4c5d"
            })))
        )),
        (status = 401, response = crate::api::model::responses::UnauthorizedUserResponse)
    ),
    params(
        ("dataset" = DatasetName, description = "Dataset id")
    ),
    security(
        ("session_token" = [])
    )
)]
pub async fn delete_dataset_handler<C: ApplicationContext>(
    Path(real_dataset): Path<DatasetName>,
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
) -> Result<StatusCode> {
    let session_ctx = app_ctx.session_context(session).db();

    let dataset_id = session_ctx
        .resolve_dataset_name_to_id(&real_dataset)
        .await?;

    // handle the case where the dataset name is not known
    let dataset_id = dataset_id.ok_or(error::Error::UnknownDatasetName {
        dataset_name: real_dataset.to_string(),
    })?;

    session_ctx.delete_dataset(dataset_id).await?;

    Ok(StatusCode::OK)
}

#[derive(Deserialize, Serialize, ToSchema, ToResponse)]
pub struct VolumeFileLayersResponse {
    layers: Vec<String>,
}

/// List the layers of a file in a volume.
#[utoipa::path(
    tag = "Datasets",
    get,
    path = "/dataset/volumes/{volume_name}/files/{file_name}/layers",
    responses(
        (status = 200, description = "Layers of the volume file", body = VolumeFileLayersResponse,
             example = json!({"layers": ["layer1", "layer2"]}))
    ),
    params(
        ("volume_name" = VolumeName, description = "Volume name"),
        ("file_name" = String, description = "File name")
    ),
    security(
        ("session_token" = [])
    )
)]
pub async fn list_volume_file_layers_handler<C: ApplicationContext>(
    Path((volume_name, file_name)): Path<(VolumeName, String)>,
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
) -> Result<impl IntoResponse> {
    let session_ctx = app_ctx.session_context(session);
    let volumes = session_ctx.volumes()?;

    let volume = volumes.iter().find(|v| v.name == volume_name.0).ok_or(
        crate::error::Error::UnknownVolumeName {
            volume_name: volume_name.0.clone(),
        },
    )?;

    let Some(volume_path) = volume.path.as_ref() else {
        return Err(crate::error::Error::CannotAccessVolumePath {
            volume_name: volume_name.0.clone(),
        });
    };

    let file_path = path_with_base_path(
        std::path::Path::new(volume_path),
        std::path::Path::new(&file_name),
    )?;

    let layers = crate::util::spawn_blocking(move || {
        let dataset = gdal_open_dataset(&file_path)?;

        // TODO: hide system/internal layer like "layer_styles"
        Result::<_, Error>::Ok(dataset.layers().map(|l| l.name()).collect::<Vec<_>>())
    })
    .await??;

    Ok(axum::Json(VolumeFileLayersResponse { layers }))
}

/// The largest magnitude of a grid index of an MD dataset: up to here `f64` holds every integer
/// exactly and adding two indices cannot overflow an `isize`.
const MAX_MD_GRID_INDEX: usize = 1 << f64::MANTISSA_DIGITS;

/// The per-dataset rules every MD tile relies on: one variable per band, each with valid axis
/// roles, that can be queried together, and a grid whose indices and coordinates are in range.
fn validate_md_meta_data(
    md: &crate::api::model::operators::GdalMdMetaData,
) -> Result<(), CreateDatasetError> {
    ensure!(!md.variables.is_empty(), MdDatasetWithoutVariables);
    ensure!(
        md.variables.len() == md.result_descriptor.bands.count(),
        MdVariableCountMismatch {
            variables: md.variables.len(),
            bands: md.result_descriptor.bands.count(),
        }
    );
    let variables: Vec<geoengine_operators::source::MdVariable> =
        md.variables.iter().cloned().map(Into::into).collect();
    for variable in &variables {
        geoengine_operators::source::validate_md_axis_roles(&variable.axis_mapping).context(
            MdVariableAxisMappingInvalid {
                variable: &variable.name,
            },
        )?;
    }
    geoengine_operators::source::validate_md_variables(&variables).context(MdVariablesInvalid)?;

    // JSON has no NaN or infinity, but its numbers can overflow when the grid is presented: first
    // the indices, then the coordinates. The grid of every tile has to match this one, so its
    // coordinates are finite, too.
    let raw_grid = &md.result_descriptor.spatial_grid.spatial_grid;
    let (top_left, bottom_right) = (
        &raw_grid.grid_bounds.top_left_idx,
        &raw_grid.grid_bounds.bottom_right_idx,
    );
    ensure!(
        [
            top_left.x_idx,
            top_left.y_idx,
            bottom_right.x_idx,
            bottom_right.y_idx
        ]
        .into_iter()
        .all(|idx| idx.unsigned_abs() <= MAX_MD_GRID_INDEX),
        MdGridOutOfRange
    );
    let presented = MdPresentation::from(md.presentation)
        .presented_grid(&raw_grid.clone().into())
        .spatial_partition();
    let (upper_left, lower_right) = (presented.upper_left(), presented.lower_right());
    ensure!(
        [upper_left.x, upper_left.y, lower_right.x, lower_right.y]
            .into_iter()
            .all(f64::is_finite),
        MdGridOutOfRange
    );
    Ok(())
}

/// Creates a new dataset referencing files.
/// Users can reference previously uploaded files.
/// Admins can reference files from a volume.
#[utoipa::path(
    tag = "Datasets",
    post,
    path = "/dataset", 
    request_body = CreateDataset,
    responses(
        (status = 200, description = "Name of the created dataset", body = DatasetNameResponse),
    ),
    security(
        ("session_token" = [])
    )
)]
async fn create_dataset_handler<C: ApplicationContext>(
    session: C::Session,
    State(AppState { app_ctx, .. }): State<AppState<C>>,
    Json(create): Json<CreateDataset>,
) -> Result<axum::Json<DatasetNameResponse>, CreateDatasetError> {
    if let MetaDataDefinition::GdalMdMetaData(md) = &create.definition.meta_data {
        validate_md_meta_data(md)?;
    }
    match create {
        CreateDataset {
            data_path: DataPath::Volume(upload),
            definition,
        } => create_system_dataset(session, app_ctx, upload, definition).await,
        CreateDataset {
            data_path: DataPath::Upload(volume),
            definition,
        } => create_upload_dataset(session, app_ctx, volume, definition).await,
        CreateDataset {
            data_path: DataPath::External,
            definition,
        } => create_external_dataset(session, app_ctx, definition).await,
    }
}

async fn create_system_dataset<C: ApplicationContext>(
    session: C::Session,
    app_ctx: C,
    volume_name: VolumeName,
    mut definition: DatasetDefinition,
) -> Result<axum::Json<DatasetNameResponse>, CreateDatasetError> {
    let volumes = Volumes::default().volumes;
    let volume = volumes
        .iter()
        .find(|v| v.name == volume_name)
        .ok_or(CreateDatasetError::UnknownVolume)?;

    adjust_meta_data_path(&mut definition.meta_data, volume)
        .context(CannotResolveUploadFilePath)?;

    let db = app_ctx.session_context(session).db();

    let dataset = db
        .add_dataset(
            definition.properties.into(),
            definition.meta_data.into(),
            Some(DataPath::Volume(volume_name)),
        )
        .await
        .context(CannotCreateDataset)?;

    db.add_permission(
        Role::registered_user_role_id(),
        dataset.id,
        Permission::Read,
    )
    .await
    .boxed_context(crate::error::PermissionDb)
    .context(DatabaseAccess)?;

    db.add_permission(Role::anonymous_role_id(), dataset.id, Permission::Read)
        .await
        .boxed_context(crate::error::PermissionDb)
        .context(DatabaseAccess)?;

    Ok(axum::Json(dataset.name.into()))
}

async fn create_external_dataset<C: ApplicationContext>(
    session: C::Session,
    app_ctx: C,
    definition: DatasetDefinition,
) -> Result<axum::Json<DatasetNameResponse>, CreateDatasetError> {
    let db = app_ctx.session_context(session).db();

    let dataset = db
        .add_dataset(
            definition.properties.into(),
            definition.meta_data.into(),
            Some(DataPath::External),
        )
        .await
        .context(CannotCreateDataset)?;

    db.add_permission(
        Role::registered_user_role_id(),
        dataset.id,
        Permission::Read,
    )
    .await
    .boxed_context(crate::error::PermissionDb)
    .context(DatabaseAccess)?;

    db.add_permission(Role::anonymous_role_id(), dataset.id, Permission::Read)
        .await
        .boxed_context(crate::error::PermissionDb)
        .context(DatabaseAccess)?;

    Ok(axum::Json(dataset.name.into()))
}

#[cfg(test)]
mod tests {
    use geoengine_datatypes::util::NonZeroFiniteF64;

    use super::*;
    use crate::util::tests::{Bearer, TestRequest, TestResponse, read_body, read_body_json_as};
    use crate::{
        api::model::{
            datatypes::{
                Coordinate2D, DataId, GeoTransform, GridBoundingBox2D, GridIdx2D, InternalDataId,
                NamedData, RasterDataType, SingleBandRasterColorizer, SpatialGridDefinition,
                TimeInstance,
            },
            operators::{
                FileNotFoundHandling, GdalMultiBand, MdAxisMapping, RasterBandDescriptor,
                RasterBandDescriptors, RasterResultDescriptor, SpatialGridDescriptor,
                SpatialGridDescriptorState, TimeDescriptor, TimeDimension,
            },
            processing_graphs::{
                GdalSourceParameters, MultiBandGdalSource, RasterOperator, TypedOperator,
            },
            responses::{IdResponse, datasets::DatasetNameResponse},
            services::{DatasetDefinition, Provenance},
        },
        contexts::{PostgresContext, PostgresDb, PostgresSessionContext, Session, SessionId},
        datasets::{
            DatasetIdAndName,
            storage::DatasetStore,
            upload::{UploadId, VolumeName},
        },
        error::Result,
        ge_context,
        processing_graphs::{
            processing_graph::{ProcessingGraph, ProcessingGraphId},
            registry::ProcessingGraphRegistry,
        },
        projects::{PointSymbology, RasterSymbology, Symbology},
        quota::ComputationId,
        test_data,
        users::{RoleDb, UserAuth},
        util::tests::{
            MockQueryContext, SetMultipartBody, TestDataUploads, add_file_definition_to_datasets,
            admin_login, read_body_json, read_body_string, send_test_request,
        },
    };
    use axum::http::header;
    use geoengine_datatypes::{
        collections::{GeometryCollection, MultiPointCollection, VectorDataType},
        operations::image::{RasterColorizer, RgbaColor},
        primitives::{
            BandSelection, BoundingBox2D, ColumnSelection, DateTimeParseFormat,
            RasterQueryRectangle, SpatialPartition2D,
        },
        raster::{TileSize, TilingSpecification},
        spatial_reference::SpatialReferenceOption,
        util::{Identifier, assert_image_equals, test::assert_eq_two_list_of_tiles},
    };
    use geoengine_error::{ClassifiedError, ErrorKind};
    use geoengine_operators::{
        engine::{
            ExecutionContext, InitializedVectorOperator, MetaData, MetaDataProvider,
            ProcessingGraphOperatorPath, QueryProcessor, RasterOperator as _, StaticMetaData,
            VectorOperator, VectorResultDescriptor,
        },
        source::{
            MdLoadingInfo, MultiBandGdalLoadingInfoQueryRectangle, MultiBandGdalMetaDataProvider,
            OgrSource, OgrSourceDataset, OgrSourceErrorSpec, OgrSourceParameters,
        },
        util::{
            gdal::{create_ndvi_meta_data, create_ndvi_result_descriptor},
            test::raster_tile_from_file,
        },
    };
    use httptest::{Expectation, Server, all_of, matchers::request, responders::status_code};
    use serde_json::{Value, json};
    use std::str::FromStr;
    use tokio_postgres::NoTls;

    #[ge_context::test]
    async fn it_accepts_json_bodies_up_to_the_dataset_limit(app_ctx: PostgresContext<NoTls>) {
        let session = admin_login(&app_ctx).await;

        // larger than the default JSON limit of 2 MiB, smaller than the dataset limit
        let body = format!("{}{{}}", " ".repeat(3_000_000));
        let req = TestRequest::post()
            .uri("/dataset")
            .append_header((header::CONTENT_TYPE, "application/json"))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .set_payload(body);
        let res = send_test_request(req, app_ctx).await;

        let problem: ProblemDetails = read_body_json_as(res).await;
        assert_eq!(
            problem.r#type, "https://geoengine.io/errors/#invalid-body",
            "{problem:?}"
        );
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn test_list_datasets(app_ctx: PostgresContext<NoTls>) {
        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let descriptor = VectorResultDescriptor {
            data_type: VectorDataType::MultiPoint,
            spatial_reference: SpatialReferenceOption::Unreferenced,
            columns: Default::default(),
            time: None,
            bbox: None,
        };

        let ds = AddDataset {
            name: Some(DatasetName::new(None, "My_Dataset")),
            display_name: "OgrDataset".to_string(),
            description: "My Ogr dataset".to_string(),
            source_operator: "OgrSource".to_string(),
            symbology: None,
            provenance: None,
            tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
        };

        let meta = crate::datasets::storage::MetaDataDefinition::OgrMetaData(StaticMetaData {
            loading_info: OgrSourceDataset {
                file_name: Default::default(),
                layer_name: String::new(),
                data_type: None,
                time: Default::default(),
                default_geometry: None,
                columns: None,
                force_ogr_time_filter: false,
                force_ogr_spatial_filter: false,
                on_error: OgrSourceErrorSpec::Ignore,
                sql_query: None,
                attribute_query: None,
                cache_ttl: None,
            },
            result_descriptor: descriptor.clone(),
            phantom: Default::default(),
        });

        let db = ctx.db();
        let DatasetIdAndName { id: id1, name: _ } =
            db.add_dataset(ds.into(), meta, None).await.unwrap();

        let ds = AddDataset {
            name: Some(DatasetName::new(None, "My_Dataset2")),
            display_name: "OgrDataset2".to_string(),
            description: "My Ogr dataset2".to_string(),
            source_operator: "OgrSource".to_string(),
            symbology: Some(Symbology::Point(PointSymbology::default())),
            provenance: None,
            tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
        };

        let meta = crate::datasets::storage::MetaDataDefinition::OgrMetaData(StaticMetaData {
            loading_info: OgrSourceDataset {
                file_name: Default::default(),
                layer_name: String::new(),
                data_type: None,
                time: Default::default(),
                default_geometry: None,
                columns: None,
                force_ogr_time_filter: false,
                force_ogr_spatial_filter: false,
                on_error: OgrSourceErrorSpec::Ignore,
                sql_query: None,
                attribute_query: None,
                cache_ttl: None,
            },
            result_descriptor: descriptor,
            phantom: Default::default(),
        });

        let DatasetIdAndName { id: id2, name: _ } =
            db.add_dataset(ds.into(), meta, None).await.unwrap();

        let req = TestRequest::get()
            .uri(&format!(
                "/datasets?{}",
                serde_urlencoded::to_string([
                    ("order", "NameAsc"),
                    ("offset", "0"),
                    ("limit", "2"),
                ])
                .unwrap()
            ))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200);

        assert_eq!(
            read_body_json(res).await,
            json!([ {
                "id": id1,
                "name": "My_Dataset",
                "displayName": "OgrDataset",
                "description": "My Ogr dataset",
                "tags": ["upload", "test"],
                "sourceOperator": "OgrSource",
                "resultDescriptor": {
                    "type": "vector",
                    "dataType": "MultiPoint",
                    "spatialReference": "",
                    "columns": {},
                    "time": null,
                    "bbox": null
                },
                "symbology": null
            },{
                "id": id2,
                "name": "My_Dataset2",
                "displayName": "OgrDataset2",
                "description": "My Ogr dataset2",
                "tags": ["upload", "test"],
                "sourceOperator": "OgrSource",
                "resultDescriptor": {
                    "type": "vector",
                    "dataType": "MultiPoint",
                    "spatialReference": "",
                    "columns": {},
                    "time": null,
                    "bbox": null
                },
                "symbology": {
                    "type": "point",
                    "radius": {
                        "type": "static",
                        "value": 10
                    },
                    "fillColor": {
                        "type": "static",
                        "color": [255, 255, 255, 255]
                    },
                    "stroke": {
                        "width": {
                            "type": "static",
                            "value": 1
                        },
                        "color": {
                            "type": "static",
                            "color": [0, 0, 0, 255]
                        }
                    },
                    "text": null
                }
            }])
        );
    }

    async fn upload_ne_10m_ports_files(
        app_ctx: PostgresContext<NoTls>,
        session_id: SessionId,
    ) -> Result<UploadId> {
        let files = vec![
            test_data!("vector/data/ne_10m_ports/ne_10m_ports.shp").to_path_buf(),
            test_data!("vector/data/ne_10m_ports/ne_10m_ports.shx").to_path_buf(),
            test_data!("vector/data/ne_10m_ports/ne_10m_ports.prj").to_path_buf(),
            test_data!("vector/data/ne_10m_ports/ne_10m_ports.dbf").to_path_buf(),
            test_data!("vector/data/ne_10m_ports/ne_10m_ports.cpg").to_path_buf(),
        ];

        let req = TestRequest::post()
            .uri("/upload")
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .set_multipart_files(&files);
        let res = send_test_request(req, app_ctx).await;
        assert_eq!(res.status(), 200);

        let upload: IdResponse<UploadId> = read_body_json_as(res).await;
        let root = upload.id.root_path()?;

        for file in files {
            let file_name = file.file_name().unwrap();
            assert!(root.join(file_name).exists());
        }

        Ok(upload.id)
    }

    pub async fn construct_dataset_from_upload(
        app_ctx: PostgresContext<NoTls>,
        upload_id: UploadId,
        session_id: SessionId,
    ) -> DatasetName {
        let s = json!({
            "dataPath": {
                "upload": upload_id
            },
            "definition": {
                "properties": {
                    "name": null,
                    "displayName": "Uploaded Natural Earth 10m Ports",
                    "description": "Ports from Natural Earth",
                    "sourceOperator": "OgrSource"
                },
                "metaData": {
                    "type": "OgrMetaData",
                    "loadingInfo": {
                        "fileName": "ne_10m_ports.shp",
                        "layerName": "ne_10m_ports",
                        "dataType": "MultiPoint",
                        "time": {
                            "type": "none"
                        },
                        "columns": {
                            "x": "",
                            "y": null,
                            "float": ["natlscale"],
                            "int": ["scalerank"],
                            "text": ["featurecla", "name", "website"],
                            "bool": [],
                            "datetime": []
                        },
                        "forceOgrTimeGilter": false,
                        "onError": "ignore",
                        "provenance": null
                    },
                    "resultDescriptor": {
                        "dataType": "MultiPoint",
                        "spatialReference": "EPSG:4326",
                        "columns": {
                            "website": {
                                "dataType": "text",
                                "measurement": {
                                    "type": "unitless"
                                }
                            },
                            "name": {
                                "dataType": "text",
                                "measurement": {
                                    "type": "unitless"
                                }
                            },
                            "natlscale": {
                                "dataType": "float",
                                "measurement": {
                                    "type": "unitless"
                                }
                            },
                            "scalerank": {
                                "dataType": "int",
                                "measurement": {
                                    "type": "unitless"
                                }
                            },
                            "featurecla": {
                                "dataType": "text",
                                "measurement": {
                                    "type": "unitless"
                                }
                            }
                        }
                    }
                }
            }
        });

        let req = TestRequest::post()
            .uri("/dataset")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .set_json(s);
        let res = send_test_request(req, app_ctx).await;
        assert_eq!(res.status(), 200, "response: {res:?}");

        let DatasetNameResponse { dataset_name } = read_body_json_as(res).await;
        dataset_name
    }

    async fn make_ogr_source<C: ExecutionContext>(
        exe_ctx: &C,
        named_data: NamedData,
    ) -> Result<Box<dyn InitializedVectorOperator>> {
        OgrSource {
            params: OgrSourceParameters {
                data: named_data.into(),
                attribute_projection: None,
                attribute_filters: None,
            },
        }
        .typed()
        .initialize(ProcessingGraphOperatorPath::initialize_root(), exe_ctx)
        .await
        .map_err(Into::into)
    }

    fn ctx_tiling_spec_600x600() -> TilingSpecification {
        TilingSpecification {
            tile_size: TileSize::new_unchecked(600, 600),
        }
    }

    #[ge_context::test(tiling_spec = "ctx_tiling_spec_600x600")]
    async fn create_dataset(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let mut test_data = TestDataUploads::default(); // remember created folder and remove them on drop

        let session = app_ctx.create_anonymous_session().await.unwrap();
        let session_id = session.id();
        let session_context = app_ctx.session_context(session);

        let upload_id = upload_ne_10m_ports_files(app_ctx.clone(), session_id).await?;
        test_data.uploads.push(upload_id);

        let dataset_name =
            construct_dataset_from_upload(app_ctx.clone(), upload_id, session_id).await;
        let exe_ctx = session_context.execution_context()?;

        let source = make_ogr_source(
            &exe_ctx,
            NamedData {
                namespace: dataset_name.namespace,
                provider: None,
                name: dataset_name.name,
            },
        )
        .await?;

        let query_processor = source.query_processor()?.multi_point().unwrap();
        let query_ctx =
            session_context.query_context(ProcessingGraphId::new(), ComputationId::new())?;

        let query = query_processor
            .query(
                VectorQueryRectangle::new(
                    BoundingBox2D::new((1.85, 50.88).into(), (4.82, 52.95).into())?,
                    Default::default(),
                    ColumnSelection::all(),
                ),
                &query_ctx,
            )
            .await?;

        let result: Vec<MultiPointCollection> = query.try_collect().await?;

        let coords = result[0].coordinates();
        assert_eq!(coords.len(), 10);
        assert_eq!(
            coords,
            &[
                [2.933_686_69, 51.23].into(),
                [3.204_593_64_f64, 51.336_388_89].into(),
                [4.651_413_428, 51.805_833_33].into(),
                [4.11, 51.95].into(),
                [4.386_160_188, 50.886_111_11].into(),
                [3.767_373_38, 51.114_444_44].into(),
                [4.293_757_362, 51.297_777_78].into(),
                [1.850_176_678, 50.965_833_33].into(),
                [2.170_906_949, 51.021_666_67].into(),
                [4.292_873_969, 51.927_222_22].into(),
            ]
        );

        Ok(())
    }

    #[ge_context::test]
    async fn it_creates_system_dataset(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let volume = VolumeName("test_data".to_string());

        let mut meta_data = create_ndvi_meta_data();

        // make path relative to volume
        meta_data.params.file_path = "raster/modis_ndvi/MOD13A2_M_NDVI_%_START_TIME_%.TIFF".into();

        let create = CreateDataset {
            data_path: DataPath::Volume(volume.clone()),
            definition: DatasetDefinition {
                properties: AddDataset {
                    name: None,
                    display_name: "ndvi".to_string(),
                    description: "ndvi".to_string(),
                    source_operator: "GdalSource".to_string(),
                    symbology: None,
                    provenance: None,
                    tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
                },
                meta_data: MetaDataDefinition::GdalMetaDataRegular(meta_data.into()),
            },
        };

        // create via admin session
        let req = TestRequest::post()
            .uri("/dataset")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(&create)?);
        let res = send_test_request(req, app_ctx.clone()).await;
        assert_eq!(res.status(), 200);

        let DatasetNameResponse { dataset_name } = read_body_json_as(res).await;

        // assert dataset is accessible via regular session
        let req = TestRequest::get()
            .uri(&format!("/dataset/{dataset_name}"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(&create)?);

        let res = send_test_request(req, app_ctx.clone()).await;
        assert_eq!(res.status(), 200);

        Ok(())
    }

    #[ge_context::test]
    async fn it_creates_external_gdal_dataset(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let mut meta_data = create_ndvi_meta_data();

        // For external data, the file path is already absolute; no resolution against a volume
        meta_data.params.file_path =
            test_data!("raster/modis_ndvi/MOD13A2_M_NDVI_%_START_TIME_%.TIFF").to_path_buf();

        let create = CreateDataset {
            data_path: DataPath::External,
            definition: DatasetDefinition {
                properties: AddDataset {
                    name: None,
                    display_name: "ndvi external".to_string(),
                    description: "ndvi".to_string(),
                    source_operator: "GdalSource".to_string(),
                    symbology: None,
                    provenance: None,
                    tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
                },
                meta_data: MetaDataDefinition::GdalMetaDataRegular(meta_data.into()),
            },
        };

        // create via admin session
        let admin_session = admin_login(&app_ctx).await;
        let req = TestRequest::post()
            .uri("/dataset")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((
                header::AUTHORIZATION,
                Bearer::new(admin_session.id().to_string()),
            ))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_json(create);
        let res = send_test_request(req, app_ctx.clone()).await;
        assert_eq!(res.status(), 200);

        let DatasetNameResponse { dataset_name } = read_body_json_as(res).await;

        // assert dataset is accessible via regular session
        let req = TestRequest::get()
            .uri(&format!("/dataset/{dataset_name}"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));

        let res = send_test_request(req, app_ctx.clone()).await;
        assert_eq!(res.status(), 200);

        Ok(())
    }

    #[test]
    fn it_auto_detects() {
        let meta_data = auto_detect_vector_meta_data_definition(
            test_data!("vector/data/ne_10m_ports/ne_10m_ports.shp"),
            &None,
        )
        .unwrap();
        let mut meta_data = crate::datasets::storage::MetaDataDefinition::OgrMetaData(meta_data);

        if let crate::datasets::storage::MetaDataDefinition::OgrMetaData(meta_data) = &mut meta_data
            && let Some(columns) = &mut meta_data.loading_info.columns
        {
            columns.text.sort();
        }

        assert_eq!(
            meta_data,
            crate::datasets::storage::MetaDataDefinition::OgrMetaData(StaticMetaData {
                loading_info: OgrSourceDataset {
                    file_name: test_data!("vector/data/ne_10m_ports/ne_10m_ports.shp").into(),
                    layer_name: "ne_10m_ports".to_string(),
                    data_type: Some(VectorDataType::MultiPoint),
                    time: OgrSourceDatasetTimeType::None,
                    default_geometry: None,
                    columns: Some(OgrSourceColumnSpec {
                        format_specifics: None,
                        x: String::new(),
                        y: None,
                        int: vec!["scalerank".to_string()],
                        float: vec!["natlscale".to_string()],
                        text: vec![
                            "featurecla".to_string(),
                            "name".to_string(),
                            "website".to_string(),
                        ],
                        bool: vec![],
                        datetime: vec![],
                        rename: None,
                    }),
                    force_ogr_time_filter: false,
                    force_ogr_spatial_filter: false,
                    on_error: OgrSourceErrorSpec::Ignore,
                    sql_query: None,
                    attribute_query: None,
                    cache_ttl: None
                },
                result_descriptor: VectorResultDescriptor {
                    data_type: VectorDataType::MultiPoint,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    columns: [
                        (
                            "name".to_string(),
                            VectorColumnInfo {
                                data_type: FeatureDataType::Text,
                                measurement: Measurement::Unitless
                            }
                        ),
                        (
                            "scalerank".to_string(),
                            VectorColumnInfo {
                                data_type: FeatureDataType::Int,
                                measurement: Measurement::Unitless
                            }
                        ),
                        (
                            "website".to_string(),
                            VectorColumnInfo {
                                data_type: FeatureDataType::Text,
                                measurement: Measurement::Unitless
                            }
                        ),
                        (
                            "natlscale".to_string(),
                            VectorColumnInfo {
                                data_type: FeatureDataType::Float,
                                measurement: Measurement::Unitless
                            }
                        ),
                        (
                            "featurecla".to_string(),
                            VectorColumnInfo {
                                data_type: FeatureDataType::Text,
                                measurement: Measurement::Unitless
                            }
                        ),
                    ]
                    .iter()
                    .cloned()
                    .collect(),
                    time: None,
                    bbox: None,
                },
                phantom: Default::default(),
            })
        );
    }

    #[test]
    fn it_detects_time_json() {
        let meta_data = auto_detect_vector_meta_data_definition(
            test_data!("vector/data/points_with_iso_time.json"),
            &None,
        )
        .unwrap();

        let mut meta_data = crate::datasets::storage::MetaDataDefinition::OgrMetaData(meta_data);

        if let crate::datasets::storage::MetaDataDefinition::OgrMetaData(meta_data) = &mut meta_data
            && let Some(columns) = &mut meta_data.loading_info.columns
        {
            columns.datetime.sort();
        }

        assert_eq!(
            meta_data,
            crate::datasets::storage::MetaDataDefinition::OgrMetaData(StaticMetaData {
                loading_info: OgrSourceDataset {
                    file_name: test_data!("vector/data/points_with_iso_time.json").into(),
                    layer_name: "points_with_iso_time".to_string(),
                    data_type: Some(VectorDataType::MultiPoint),
                    time: OgrSourceDatasetTimeType::StartEnd {
                        start_field: "time_start".to_owned(),
                        start_format: OgrSourceTimeFormat::Auto,
                        end_field: "time_end".to_owned(),
                        end_format: OgrSourceTimeFormat::Auto,
                    },
                    default_geometry: None,
                    columns: Some(OgrSourceColumnSpec {
                        format_specifics: None,
                        x: String::new(),
                        y: None,
                        float: vec![],
                        int: vec![],
                        text: vec![],
                        bool: vec![],
                        datetime: vec!["time_end".to_owned(), "time_start".to_owned()],
                        rename: None,
                    }),
                    force_ogr_time_filter: false,
                    force_ogr_spatial_filter: false,
                    on_error: OgrSourceErrorSpec::Ignore,
                    sql_query: None,
                    attribute_query: None,
                    cache_ttl: None
                },
                result_descriptor: VectorResultDescriptor {
                    data_type: VectorDataType::MultiPoint,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    columns: [
                        (
                            "time_start".to_owned(),
                            VectorColumnInfo {
                                data_type: FeatureDataType::DateTime,
                                measurement: Measurement::Unitless
                            }
                        ),
                        (
                            "time_end".to_owned(),
                            VectorColumnInfo {
                                data_type: FeatureDataType::DateTime,
                                measurement: Measurement::Unitless
                            }
                        )
                    ]
                    .iter()
                    .cloned()
                    .collect(),
                    time: None,
                    bbox: None,
                },
                phantom: Default::default()
            })
        );
    }

    #[test]
    fn it_detects_time_gpkg() {
        let meta_data = auto_detect_vector_meta_data_definition(
            test_data!("vector/data/points_with_time.gpkg"),
            &None,
        )
        .unwrap();

        let mut meta_data = crate::datasets::storage::MetaDataDefinition::OgrMetaData(meta_data);

        if let crate::datasets::storage::MetaDataDefinition::OgrMetaData(meta_data) = &mut meta_data
            && let Some(columns) = &mut meta_data.loading_info.columns
        {
            columns.datetime.sort();
        }

        assert_eq!(
            meta_data,
            crate::datasets::storage::MetaDataDefinition::OgrMetaData(StaticMetaData {
                loading_info: OgrSourceDataset {
                    file_name: test_data!("vector/data/points_with_time.gpkg").into(),
                    layer_name: "points_with_time".to_string(),
                    data_type: Some(VectorDataType::MultiPoint),
                    time: OgrSourceDatasetTimeType::StartEnd {
                        start_field: "time_start".to_owned(),
                        start_format: OgrSourceTimeFormat::Auto,
                        end_field: "time_end".to_owned(),
                        end_format: OgrSourceTimeFormat::Auto,
                    },
                    default_geometry: None,
                    columns: Some(OgrSourceColumnSpec {
                        format_specifics: None,
                        x: String::new(),
                        y: None,
                        float: vec![],
                        int: vec![],
                        text: vec![],
                        bool: vec![],
                        datetime: vec!["time_end".to_owned(), "time_start".to_owned()],
                        rename: None,
                    }),
                    force_ogr_time_filter: false,
                    force_ogr_spatial_filter: false,
                    on_error: OgrSourceErrorSpec::Ignore,
                    sql_query: None,
                    attribute_query: None,
                    cache_ttl: None
                },
                result_descriptor: VectorResultDescriptor {
                    data_type: VectorDataType::MultiPoint,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    columns: [
                        (
                            "time_start".to_owned(),
                            VectorColumnInfo {
                                data_type: FeatureDataType::DateTime,
                                measurement: Measurement::Unitless
                            }
                        ),
                        (
                            "time_end".to_owned(),
                            VectorColumnInfo {
                                data_type: FeatureDataType::DateTime,
                                measurement: Measurement::Unitless
                            }
                        )
                    ]
                    .iter()
                    .cloned()
                    .collect(),
                    time: None,
                    bbox: None,
                },
                phantom: Default::default(),
            })
        );
    }

    #[test]
    fn it_detects_time_shp() {
        let meta_data = auto_detect_vector_meta_data_definition(
            test_data!("vector/data/points_with_date.shp"),
            &None,
        )
        .unwrap();

        let mut meta_data = crate::datasets::storage::MetaDataDefinition::OgrMetaData(meta_data);

        if let crate::datasets::storage::MetaDataDefinition::OgrMetaData(meta_data) = &mut meta_data
            && let Some(columns) = &mut meta_data.loading_info.columns
        {
            columns.datetime.sort();
        }

        assert_eq!(
            meta_data,
            crate::datasets::storage::MetaDataDefinition::OgrMetaData(StaticMetaData {
                loading_info: OgrSourceDataset {
                    file_name: test_data!("vector/data/points_with_date.shp").into(),
                    layer_name: "points_with_date".to_string(),
                    data_type: Some(VectorDataType::MultiPoint),
                    time: OgrSourceDatasetTimeType::StartEnd {
                        start_field: "time_start".to_owned(),
                        start_format: OgrSourceTimeFormat::Auto,
                        end_field: "time_end".to_owned(),
                        end_format: OgrSourceTimeFormat::Auto,
                    },
                    default_geometry: None,
                    columns: Some(OgrSourceColumnSpec {
                        format_specifics: None,
                        x: String::new(),
                        y: None,
                        float: vec![],
                        int: vec![],
                        text: vec![],
                        bool: vec![],
                        datetime: vec!["time_end".to_owned(), "time_start".to_owned()],
                        rename: None,
                    }),
                    force_ogr_time_filter: false,
                    force_ogr_spatial_filter: false,
                    on_error: OgrSourceErrorSpec::Ignore,
                    sql_query: None,
                    attribute_query: None,
                    cache_ttl: None
                },
                result_descriptor: VectorResultDescriptor {
                    data_type: VectorDataType::MultiPoint,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    columns: [
                        (
                            "time_end".to_owned(),
                            VectorColumnInfo {
                                data_type: FeatureDataType::DateTime,
                                measurement: Measurement::Unitless
                            }
                        ),
                        (
                            "time_start".to_owned(),
                            VectorColumnInfo {
                                data_type: FeatureDataType::DateTime,
                                measurement: Measurement::Unitless
                            }
                        )
                    ]
                    .iter()
                    .cloned()
                    .collect(),
                    time: None,
                    bbox: None,
                },
                phantom: Default::default(),
            })
        );
    }

    #[test]
    fn it_detects_time_start_duration() {
        let meta_data = auto_detect_vector_meta_data_definition(
            test_data!("vector/data/points_with_iso_start_duration.json"),
            &None,
        )
        .unwrap();

        let meta_data = crate::datasets::storage::MetaDataDefinition::OgrMetaData(meta_data);

        assert_eq!(
            meta_data,
            crate::datasets::storage::MetaDataDefinition::OgrMetaData(StaticMetaData {
                loading_info: OgrSourceDataset {
                    file_name: test_data!("vector/data/points_with_iso_start_duration.json").into(),
                    layer_name: "points_with_iso_start_duration".to_string(),
                    data_type: Some(VectorDataType::MultiPoint),
                    time: OgrSourceDatasetTimeType::StartDuration {
                        start_field: "time_start".to_owned(),
                        start_format: OgrSourceTimeFormat::Auto,
                        duration_field: "duration".to_owned(),
                    },
                    default_geometry: None,
                    columns: Some(OgrSourceColumnSpec {
                        format_specifics: None,
                        x: String::new(),
                        y: None,
                        float: vec![],
                        int: vec!["duration".to_owned()],
                        text: vec![],
                        bool: vec![],
                        datetime: vec!["time_start".to_owned()],
                        rename: None,
                    }),
                    force_ogr_time_filter: false,
                    force_ogr_spatial_filter: false,
                    on_error: OgrSourceErrorSpec::Ignore,
                    sql_query: None,
                    attribute_query: None,
                    cache_ttl: None
                },
                result_descriptor: VectorResultDescriptor {
                    data_type: VectorDataType::MultiPoint,
                    spatial_reference: SpatialReference::epsg_4326().into(),
                    columns: [
                        (
                            "time_start".to_owned(),
                            VectorColumnInfo {
                                data_type: FeatureDataType::DateTime,
                                measurement: Measurement::Unitless
                            }
                        ),
                        (
                            "duration".to_owned(),
                            VectorColumnInfo {
                                data_type: FeatureDataType::Int,
                                measurement: Measurement::Unitless
                            }
                        )
                    ]
                    .iter()
                    .cloned()
                    .collect(),
                    time: None,
                    bbox: None,
                },
                phantom: Default::default()
            })
        );
    }

    #[test]
    fn it_detects_csv() {
        let meta_data =
            auto_detect_vector_meta_data_definition(test_data!("vector/data/lonlat.csv"), &None)
                .unwrap();

        let mut meta_data = crate::datasets::storage::MetaDataDefinition::OgrMetaData(meta_data);

        if let crate::datasets::storage::MetaDataDefinition::OgrMetaData(meta_data) = &mut meta_data
            && let Some(columns) = &mut meta_data.loading_info.columns
        {
            columns.text.sort();
        }

        assert_eq!(
            meta_data,
            crate::datasets::storage::MetaDataDefinition::OgrMetaData(StaticMetaData {
                loading_info: OgrSourceDataset {
                    file_name: test_data!("vector/data/lonlat.csv").into(),
                    layer_name: "lonlat".to_string(),
                    data_type: Some(VectorDataType::MultiPoint),
                    time: OgrSourceDatasetTimeType::None,
                    default_geometry: None,
                    columns: Some(OgrSourceColumnSpec {
                        format_specifics: None,
                        x: "Longitude".to_string(),
                        y: Some("Latitude".to_string()),
                        float: vec![],
                        int: vec![],
                        text: vec![
                            "Latitude".to_string(),
                            "Longitude".to_string(),
                            "Name".to_string()
                        ],
                        bool: vec![],
                        datetime: vec![],
                        rename: None,
                    }),
                    force_ogr_time_filter: false,
                    force_ogr_spatial_filter: false,
                    on_error: OgrSourceErrorSpec::Ignore,
                    sql_query: None,
                    attribute_query: None,
                    cache_ttl: None
                },
                result_descriptor: VectorResultDescriptor {
                    data_type: VectorDataType::MultiPoint,
                    spatial_reference: SpatialReferenceOption::Unreferenced,
                    columns: [
                        (
                            "Latitude".to_string(),
                            VectorColumnInfo {
                                data_type: FeatureDataType::Text,
                                measurement: Measurement::Unitless
                            }
                        ),
                        (
                            "Longitude".to_string(),
                            VectorColumnInfo {
                                data_type: FeatureDataType::Text,
                                measurement: Measurement::Unitless
                            }
                        ),
                        (
                            "Name".to_string(),
                            VectorColumnInfo {
                                data_type: FeatureDataType::Text,
                                measurement: Measurement::Unitless
                            }
                        )
                    ]
                    .iter()
                    .cloned()
                    .collect(),
                    time: None,
                    bbox: None,
                },
                phantom: Default::default()
            })
        );
    }

    #[ge_context::test]
    async fn it_answers_inaccessible_datasets_like_unknown_ones(app_ctx: PostgresContext<NoTls>) {
        let (dataset_id, dataset_name) =
            crate::util::tests::add_ndvi_to_datasets2(&app_ctx, false, false).await;
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let problem = |name: String| {
            let app_ctx = app_ctx.clone();
            let session_id = session.id();
            async move {
                let req = TestRequest::get()
                    .uri(&format!("/dataset/{name}"))
                    .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
                let res = send_test_request(req, app_ctx).await;
                let mut problem = crate::api::model::responses::ProblemDetails::read(
                    res,
                    404,
                    "unknown-dataset-name",
                )
                .await;
                problem.request_id = uuid::Uuid::nil();
                // the name is the one of the request
                problem.detail = problem.detail.replace(&name, "<name>");
                problem
            }
        };

        let inaccessible = problem(dataset_name.to_string()).await;
        assert_eq!(
            inaccessible.detail,
            "Dataset with name '<name>' does not exist or is not accessible"
        );
        assert_eq!(inaccessible.causes, Vec::<String>::new());
        assert_eq!(inaccessible, problem("unknown_dataset".to_string()).await);

        // who may read the dataset learns that the permission to delete it is missing
        app_ctx
            .session_context(crate::users::UserSession::admin_session())
            .db()
            .add_permission(Role::anonymous_role_id(), dataset_id, Permission::Read)
            .await
            .unwrap();
        let req = TestRequest::delete()
            .uri(&format!("/dataset/{dataset_name}"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx.clone()).await;
        assert_eq!(res.status(), 403);
    }

    #[ge_context::test]
    async fn get_dataset(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let descriptor = VectorResultDescriptor {
            data_type: VectorDataType::Data,
            spatial_reference: SpatialReferenceOption::Unreferenced,
            columns: Default::default(),
            time: None,
            bbox: None,
        };

        let ds = AddDataset {
            name: None,
            display_name: "OgrDataset".to_string(),
            description: "My Ogr dataset".to_string(),
            source_operator: "OgrSource".to_string(),
            symbology: None,
            provenance: None,
            tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
        };

        let meta = crate::datasets::storage::MetaDataDefinition::OgrMetaData(StaticMetaData {
            loading_info: OgrSourceDataset {
                file_name: Default::default(),
                layer_name: String::new(),
                data_type: None,
                time: Default::default(),
                default_geometry: None,
                columns: None,
                force_ogr_time_filter: false,
                force_ogr_spatial_filter: false,
                on_error: OgrSourceErrorSpec::Ignore,
                sql_query: None,
                attribute_query: None,
                cache_ttl: None,
            },
            result_descriptor: descriptor,
            phantom: Default::default(),
        });

        let db = ctx.db();
        let DatasetIdAndName {
            id,
            name: dataset_name,
        } = db.add_dataset(ds.into(), meta, None).await?;

        let req = TestRequest::get()
            .uri(&format!("/dataset/{dataset_name}"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx).await;

        let res_status = res.status();
        let res_body = serde_json::from_str::<Value>(&read_body_string(res).await).unwrap();
        assert_eq!(res_status, 200, "{res_body}");

        assert_eq!(
            res_body,
            json!({
                "name": dataset_name,
                "id": id,
                "displayName": "OgrDataset",
                "description": "My Ogr dataset",
                "resultDescriptor": {
                    "type": "vector",
                    "dataType": "Data",
                    "spatialReference": "",
                    "columns": {},
                    "time": null,
                    "bbox": null
                },
                "sourceOperator": "OgrSource",
                "symbology": null,
                "provenance": null,
                "tags": ["upload", "test"],
                "dataPath": null,
            })
        );

        Ok(())
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_suggests_metadata(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let mut test_data = TestDataUploads::default(); // remember created folder and remove them on drop

        let session = app_ctx.create_anonymous_session().await.unwrap();

        let body = vec![(
            "test.json",
            r#"{
                "type": "FeatureCollection",
                "features": [
                  {
                    "type": "Feature",
                    "geometry": {
                      "type": "Point",
                      "coordinates": [
                        1,
                        1
                      ]
                    },
                    "properties": {
                      "name": "foo",
                      "id": 1
                    }
                  },
                  {
                    "type": "Feature",
                    "geometry": {
                      "type": "Point",
                      "coordinates": [
                        2,
                        2
                      ]
                    },
                    "properties": {
                      "name": "bar",
                      "id": 2
                    }
                  }
                ]
              }"#,
        )];

        let req = TestRequest::post()
            .uri("/upload")
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .set_multipart(body.clone());

        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);

        let upload: IdResponse<UploadId> = read_body_json_as(res).await;
        test_data.uploads.push(upload.id);

        let upload_content =
            std::fs::read_to_string(upload.id.root_path().unwrap().join("test.json")).unwrap();

        assert_eq!(&upload_content, body[0].1);

        let req = TestRequest::post()
            .uri("/dataset/suggest")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .set_json(SuggestMetaData {
                data_path: DataPath::Upload(upload.id),
                layer_name: None,
                main_file: None,
            });
        let res = send_test_request(req, app_ctx.clone()).await;

        let res_status = res.status();
        let res_body = read_body_string(res).await;
        assert_eq!(res_status, 200, "{res_body}");

        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&res_body).unwrap(),
            json!({
              "mainFile": "test.json",
              "layerName": "test",
              "metaData": {
                "type": "OgrMetaData",
                "loadingInfo": {
                  "fileName": format!("test_upload/{}/test.json", upload.id),
                  "layerName": "test",
                  "dataType": "MultiPoint",
                  "time": {
                    "type": "none"
                  },
                  "defaultGeometry": null,
                  "columns": {
                    "formatSpecifics": null,
                    "x": "",
                    "y": null,
                    "int": [
                      "id"
                    ],
                    "float": [],
                    "text": [
                      "name"
                    ],
                    "bool": [],
                    "datetime": [],
                    "rename": null
                  },
                  "forceOgrTimeFilter": false,
                  "forceOgrSpatialFilter": false,
                  "onError": "ignore",
                  "sqlQuery": null,
                  "attributeQuery": null,
                },
                "resultDescriptor": {
                  "dataType": "MultiPoint",
                  "spatialReference": "EPSG:4326",
                  "columns": {
                    "id": {
                      "dataType": "int",
                      "measurement": {
                        "type": "unitless"
                      }
                    },
                    "name": {
                      "dataType": "text",
                      "measurement": {
                        "type": "unitless"
                      }
                    }
                  },
                  "time": null,
                  "bbox": null
                }
              }
            })
        );

        let req = TestRequest::post()
            .uri("/dataset/suggest")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .set_json(SuggestMetaData {
                data_path: DataPath::Volume(VolumeName("test_data".to_string())),
                layer_name: None,
                main_file: Some(
                    "raster/modis_ndvi/tiled/MOD13A2_M_NDVI_2014-01-01_1_1.tif".to_string(),
                ),
            });
        let res = send_test_request(req, app_ctx).await;
        let res_status = res.status();
        let suggestion: Value = read_body_json(res).await;

        assert_eq!(res_status, 200, "{suggestion}");
        assert_eq!(
            suggestion["metaData"]["type"], "GdalMetaDataList",
            "{suggestion}"
        );
        assert!(
            suggestion["metaData"]["params"][0]
                .get("cacheTtl")
                .is_none()
        );

        Ok(())
    }

    #[ge_context::test]
    async fn it_deletes_system_dataset(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let volume = VolumeName("test_data".to_string());

        let mut meta_data = create_ndvi_meta_data();

        // make path relative to volume
        meta_data.params.file_path = "raster/modis_ndvi/MOD13A2_M_NDVI_%_START_TIME_%.TIFF".into();

        let create = CreateDataset {
            data_path: DataPath::Volume(volume.clone()),
            definition: DatasetDefinition {
                properties: AddDataset {
                    name: None,
                    display_name: "ndvi".to_string(),
                    description: "ndvi".to_string(),
                    source_operator: "GdalSource".to_string(),
                    symbology: None,
                    provenance: None,
                    tags: None,
                },
                meta_data: MetaDataDefinition::GdalMetaDataRegular(meta_data.into()),
            },
        };

        let req = TestRequest::post()
            .uri("/dataset")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(&create)?);
        let res = send_test_request(req, app_ctx.clone()).await;

        let DatasetNameResponse { dataset_name } = read_body_json_as(res).await;

        let db = ctx.db();
        let dataset_id = db
            .resolve_dataset_name_to_id(&dataset_name)
            .await
            .unwrap()
            .unwrap();
        assert!(db.load_dataset(&dataset_id).await.is_ok());

        let req = TestRequest::delete()
            .uri(&format!("/dataset/{dataset_name}"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"));

        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);

        assert!(db.load_dataset(&dataset_id).await.is_err());

        Ok(())
    }

    #[ge_context::test]
    async fn it_gets_loading_info(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let descriptor = VectorResultDescriptor {
            data_type: VectorDataType::Data,
            spatial_reference: SpatialReferenceOption::Unreferenced,
            columns: Default::default(),
            time: None,
            bbox: None,
        };

        let ds = AddDataset {
            name: None,
            display_name: "OgrDataset".to_string(),
            description: "My Ogr dataset".to_string(),
            source_operator: "OgrSource".to_string(),
            symbology: None,
            provenance: None,
            tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
        };

        let meta = crate::datasets::storage::MetaDataDefinition::OgrMetaData(StaticMetaData {
            loading_info: OgrSourceDataset {
                file_name: Default::default(),
                layer_name: String::new(),
                data_type: None,
                time: Default::default(),
                default_geometry: None,
                columns: None,
                force_ogr_time_filter: false,
                force_ogr_spatial_filter: false,
                on_error: OgrSourceErrorSpec::Ignore,
                sql_query: None,
                attribute_query: None,
                cache_ttl: None,
            },
            result_descriptor: descriptor,
            phantom: Default::default(),
        });

        let db = ctx.db();
        let DatasetIdAndName {
            id: _,
            name: dataset_name,
        } = db.add_dataset(ds.into(), meta, None).await?;

        let req = TestRequest::get()
            .uri(&format!("/dataset/{dataset_name}/loadingInfo"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx).await;

        let res_status = res.status();
        let res_body = serde_json::from_str::<Value>(&read_body_string(res).await).unwrap();
        assert_eq!(res_status, 200, "{res_body}");

        assert_eq!(
            res_body,
            json!({
                "loadingInfo":  {
                    "attributeQuery": null,
                    "columns": null,
                    "dataType": null,
                    "defaultGeometry": null,
                    "fileName": "",
                    "forceOgrSpatialFilter": false,
                    "forceOgrTimeFilter": false,
                    "layerName": "",
                    "onError": "ignore",
                    "sqlQuery": null,
                    "time":  {
                        "type": "none"
                    }
                },
                 "resultDescriptor":  {
                    "bbox": null,
                    "columns":  {},
                    "dataType": "Data",
                    "spatialReference": "",
                    "time": null
                },
                "type": "OgrMetaData"
            })
        );

        Ok(())
    }

    #[ge_context::test]
    async fn it_updates_loading_info(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let descriptor = VectorResultDescriptor {
            data_type: VectorDataType::Data,
            spatial_reference: SpatialReferenceOption::Unreferenced,
            columns: Default::default(),
            time: None,
            bbox: None,
        };

        let ds = AddDataset {
            name: None,
            display_name: "OgrDataset".to_string(),
            description: "My Ogr dataset".to_string(),
            source_operator: "OgrSource".to_string(),
            symbology: None,
            provenance: None,
            tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
        };

        let meta = crate::datasets::storage::MetaDataDefinition::OgrMetaData(StaticMetaData {
            loading_info: OgrSourceDataset {
                file_name: Default::default(),
                layer_name: String::new(),
                data_type: None,
                time: Default::default(),
                default_geometry: None,
                columns: None,
                force_ogr_time_filter: false,
                force_ogr_spatial_filter: false,
                on_error: OgrSourceErrorSpec::Ignore,
                sql_query: None,
                attribute_query: None,
                cache_ttl: None,
            },
            result_descriptor: descriptor.clone(),
            phantom: Default::default(),
        });

        let db = ctx.db();
        let DatasetIdAndName {
            id,
            name: dataset_name,
        } = db.add_dataset(ds.into(), meta, None).await?;

        let update: MetaDataDefinition =
            crate::datasets::storage::MetaDataDefinition::OgrMetaData(StaticMetaData {
                loading_info: OgrSourceDataset {
                    file_name: "foo.bar".into(),
                    layer_name: "baz".to_string(),
                    data_type: None,
                    time: Default::default(),
                    default_geometry: None,
                    columns: None,
                    force_ogr_time_filter: false,
                    force_ogr_spatial_filter: false,
                    on_error: OgrSourceErrorSpec::Ignore,
                    sql_query: None,
                    attribute_query: None,
                    cache_ttl: None,
                },
                result_descriptor: descriptor,
                phantom: Default::default(),
            })
            .into();

        let req = TestRequest::put()
            .uri(&format!("/dataset/{dataset_name}/loadingInfo"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .set_json(update.clone());

        let res = send_test_request(req, app_ctx).await;
        assert_eq!(res.status(), 200);

        let loading_info: MetaDataDefinition = db.load_loading_info(&id).await.unwrap().into();

        assert_eq!(loading_info, update);

        Ok(())
    }

    #[ge_context::test]
    async fn it_gets_updates_symbology(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let DatasetIdAndName {
            id: dataset_id,
            name: dataset_name,
        } = add_file_definition_to_datasets(&ctx.db(), test_data!("dataset_defs/ndvi.json")).await;

        let symbology = Symbology::Raster(RasterSymbology {
            r#type: Default::default(),
            opacity: 1.0,
            raster_colorizer: RasterColorizer::SingleBand {
                band: 0,
                band_colorizer: geoengine_datatypes::operations::image::Colorizer::linear_gradient(
                    vec![
                        (0.0, RgbaColor::white())
                            .try_into()
                            .expect("valid breakpoint"),
                        (10_000.0, RgbaColor::black())
                            .try_into()
                            .expect("valid breakpoint"),
                    ],
                    RgbaColor::transparent(),
                    RgbaColor::white(),
                    RgbaColor::black(),
                )
                .expect("valid colorizer"),
            },
        });

        let req = TestRequest::put()
            .uri(&format!("/dataset/{dataset_name}/symbology"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .set_json(symbology.clone());
        let res = send_test_request(req, app_ctx).await;

        let res_status = res.status();
        assert_eq!(res_status, 200);

        let dataset = ctx.db().load_dataset(&dataset_id).await?;

        assert_eq!(dataset.symbology, Some(symbology));

        Ok(())
    }

    #[ge_context::test()]
    async fn it_updates_dataset(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let DatasetIdAndName {
            id: dataset_id,
            name: dataset_name,
        } = add_file_definition_to_datasets(&ctx.db(), test_data!("dataset_defs/ndvi.json")).await;

        let update: UpdateDataset = UpdateDataset {
            name: DatasetName::new(None, "new_name"),
            display_name: "new display name".to_string(),
            description: "new description".to_string(),
            tags: vec!["foo".to_string(), "bar".to_string()],
        };

        let req = TestRequest::post()
            .uri(&format!("/dataset/{dataset_name}"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .set_json(update.clone());
        let res = send_test_request(req, app_ctx).await;

        let res_status = res.status();
        assert_eq!(res_status, 200);

        let dataset = ctx.db().load_dataset(&dataset_id).await?;

        assert_eq!(dataset.name, update.name);
        assert_eq!(dataset.display_name, update.display_name);
        assert_eq!(dataset.description, update.description);
        assert_eq!(dataset.tags, Some(update.tags));

        Ok(())
    }

    #[ge_context::test()]
    async fn it_updates_provenance(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let DatasetIdAndName {
            id: dataset_id,
            name: dataset_name,
        } = add_file_definition_to_datasets(&ctx.db(), test_data!("dataset_defs/ndvi.json")).await;

        let provenances: Provenances = Provenances {
            provenances: vec![Provenance {
                citation: "foo".to_string(),
                license: "bar".to_string(),
                uri: "http://example.com".to_string(),
            }],
        };

        let req = TestRequest::put()
            .uri(&format!("/dataset/{dataset_name}/provenance"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .set_json(provenances.clone());
        let res = send_test_request(req, app_ctx).await;

        let res_status = res.status();
        assert_eq!(res_status, 200);

        let dataset = ctx.db().load_dataset(&dataset_id).await?;

        assert_eq!(
            dataset.provenance,
            Some(
                provenances
                    .provenances
                    .into_iter()
                    .map(Into::into)
                    .collect()
            )
        );

        Ok(())
    }

    // TODO: better way to get to the root of the project
    struct TestWorkdirChanger {
        package_dir: &'static str,
        modified: bool,
    }

    impl TestWorkdirChanger {
        fn go_to_workspace(package_dir: &'static str) -> Self {
            let mut working_dir = std::env::current_dir().unwrap();

            if !working_dir.ends_with(package_dir) {
                return Self {
                    package_dir,
                    modified: false,
                };
            }

            working_dir.pop();

            std::env::set_current_dir(working_dir).unwrap();

            Self {
                package_dir,
                modified: true,
            }
        }
    }

    impl Drop for TestWorkdirChanger {
        fn drop(&mut self) {
            if !self.modified {
                return;
            }

            let mut working_dir = std::env::current_dir().unwrap();
            working_dir.push(self.package_dir);
            std::env::set_current_dir(working_dir).unwrap();
        }
    }

    #[ge_context::test(test_execution = "serial")]
    async fn it_lists_layers(app_ctx: PostgresContext<NoTls>) {
        let changed_workdir = TestWorkdirChanger::go_to_workspace("services");

        let session = admin_login(&app_ctx).await;

        let volume_name = "test_data";
        let file_name = "vector%2Fdata%2Ftwo_layers.gpkg";

        let req = TestRequest::get()
            .uri(&format!(
                "/dataset/volumes/{volume_name}/files/{file_name}/layers"
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));

        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200, "{res:?}");

        let layers: VolumeFileLayersResponse = read_body_json_as(res).await;

        assert_eq!(
            layers.layers,
            vec![
                "points_with_time".to_string(),
                "points_with_time_and_more".to_string(),
                "layer_styles".to_string() // TOOO: remove once internal/system layers are hidden
            ]
        );

        drop(changed_workdir);
    }

    /// override the pixel size since this test was designed for 600 x 600 pixel tiles
    fn create_dataset_tiling_specification() -> TilingSpecification {
        TilingSpecification {
            tile_size: TileSize::new_unchecked(600, 600),
        }
    }

    #[ge_context::test(tiling_spec = "create_dataset_tiling_specification")]
    async fn create_datasets(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let mut test_data = TestDataUploads::default(); // remember created folder and remove them on drop

        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let upload_id = upload_ne_10m_ports_files(app_ctx.clone(), session.id()).await?;
        test_data.uploads.push(upload_id);

        let dataset_name =
            construct_dataset_from_upload(app_ctx.clone(), upload_id, session.id()).await;
        let exe_ctx = ctx.execution_context()?;

        let source = make_ogr_source(
            &exe_ctx,
            geoengine_datatypes::dataset::NamedData::from(dataset_name).into(),
        )
        .await?;

        let query_processor = source.query_processor()?.multi_point().unwrap();
        let query_ctx = ctx.mock_query_context()?;

        let query = query_processor
            .query(
                VectorQueryRectangle::new(
                    BoundingBox2D::new((1.85, 50.88).into(), (4.82, 52.95).into())?,
                    Default::default(),
                    ColumnSelection::all(),
                ),
                &query_ctx,
            )
            .await
            .unwrap();

        let result: Vec<MultiPointCollection> = query.try_collect().await?;

        let coords = result[0].coordinates();
        assert_eq!(coords.len(), 10);
        assert_eq!(
            coords,
            &[
                [2.933_686_69, 51.23].into(),
                [3.204_593_64_f64, 51.336_388_89].into(),
                [4.651_413_428, 51.805_833_33].into(),
                [4.11, 51.95].into(),
                [4.386_160_188, 50.886_111_11].into(),
                [3.767_373_38, 51.114_444_44].into(),
                [4.293_757_362, 51.297_777_78].into(),
                [1.850_176_678, 50.965_833_33].into(),
                [2.170_906_949, 51.021_666_67].into(),
                [4.292_873_969, 51.927_222_22].into(),
            ]
        );

        Ok(())
    }

    #[ge_context::test]
    async fn it_creates_volume_dataset(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let volume = VolumeName("test_data".to_string());

        let mut meta_data = create_ndvi_meta_data();

        // make path relative to volume
        meta_data.params.file_path = "raster/modis_ndvi/MOD13A2_M_NDVI_%_START_TIME_%.TIFF".into();

        let create = CreateDataset {
            data_path: DataPath::Volume(volume.clone()),
            definition: DatasetDefinition {
                properties: AddDataset {
                    name: None,
                    display_name: "ndvi".to_string(),
                    description: "ndvi".to_string(),
                    source_operator: "GdalSource".to_string(),
                    symbology: None,
                    provenance: None,
                    tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
                },
                meta_data: MetaDataDefinition::GdalMetaDataRegular(meta_data.into()),
            },
        };

        // create via admin session
        let admin_session = admin_login(&app_ctx).await;
        let req = TestRequest::post()
            .uri("/dataset")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((
                header::AUTHORIZATION,
                Bearer::new(admin_session.id().to_string()),
            ))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_json(create);
        let res = send_test_request(req, app_ctx.clone()).await;
        assert_eq!(res.status(), 200);

        let DatasetNameResponse { dataset_name } = read_body_json_as(res).await;

        let req = TestRequest::get()
            .uri(&format!("/dataset/{dataset_name}"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));

        let res = send_test_request(req, app_ctx.clone()).await;
        assert_eq!(res.status(), 200);

        Ok(())
    }

    #[ge_context::test]
    async fn it_deletes_dataset(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let mut test_data = TestDataUploads::default(); // remember created folder and remove them on drop

        let session = app_ctx.create_anonymous_session().await.unwrap();
        let session_id = session.id();
        let ctx = app_ctx.session_context(session);

        let upload_id = upload_ne_10m_ports_files(app_ctx.clone(), session_id).await?;
        test_data.uploads.push(upload_id);

        let dataset_name =
            construct_dataset_from_upload(app_ctx.clone(), upload_id, session_id).await;

        let db = ctx.db();
        let dataset_id = db
            .resolve_dataset_name_to_id(&dataset_name)
            .await
            .unwrap()
            .unwrap();

        assert!(db.load_dataset(&dataset_id).await.is_ok());

        let req = TestRequest::delete()
            .uri(&format!("/dataset/{dataset_name}"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"));

        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200, "response: {res:?}");

        assert!(db.load_dataset(&dataset_id).await.is_err());

        Ok(())
    }

    #[ge_context::test]
    async fn it_deletes_dataset_with_additional_read_permission(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let mut test_data = TestDataUploads::default(); // remember created folder and remove them on drop

        let session = app_ctx.create_anonymous_session().await.unwrap();
        let session_id = session.id();
        let ctx = app_ctx.session_context(session);

        let upload_id = upload_ne_10m_ports_files(app_ctx.clone(), session_id).await?;
        test_data.uploads.push(upload_id);

        let dataset_name =
            construct_dataset_from_upload(app_ctx.clone(), upload_id, session_id).await;

        let db = ctx.db();
        let dataset_id = db
            .resolve_dataset_name_to_id(&dataset_name)
            .await
            .unwrap()
            .unwrap();

        assert!(db.load_dataset(&dataset_id).await.is_ok());

        let admin_session = admin_login(&app_ctx).await;
        let admin_ctx = app_ctx.session_context(admin_session);
        let admin_db = admin_ctx.db();

        let role_id = admin_db.add_role("test_role").await.unwrap();
        admin_db
            .assign_role(&role_id, &ctx.session().user.id)
            .await
            .unwrap();

        db.add_permission(role_id, dataset_id, Permission::Read)
            .await
            .unwrap();

        let req = TestRequest::delete()
            .uri(&format!("/dataset/{dataset_name}"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"));

        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200, "response: {res:?}");

        assert!(db.load_dataset(&dataset_id).await.is_err());

        Ok(())
    }

    #[ge_context::test]
    async fn it_deletes_volume_dataset(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let volume = VolumeName("test_data".to_string());

        let mut meta_data = create_ndvi_meta_data();

        // make path relative to volume
        meta_data.params.file_path = "raster/modis_ndvi/MOD13A2_M_NDVI_%_START_TIME_%.TIFF".into();

        let create = CreateDataset {
            data_path: DataPath::Volume(volume.clone()),
            definition: DatasetDefinition {
                properties: AddDataset {
                    name: None,
                    display_name: "ndvi".to_string(),
                    description: "ndvi".to_string(),
                    source_operator: "GdalSource".to_string(),
                    symbology: None,
                    provenance: None,
                    tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
                },
                meta_data: MetaDataDefinition::GdalMetaDataRegular(meta_data.into()),
            },
        };

        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let db = ctx.db();

        let req = TestRequest::post()
            .uri("/dataset")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(&create)?);
        let res = send_test_request(req, app_ctx.clone()).await;

        let DatasetNameResponse { dataset_name } = read_body_json_as(res).await;
        let dataset_id = db
            .resolve_dataset_name_to_id(&dataset_name)
            .await
            .unwrap()
            .unwrap();

        assert!(db.load_dataset(&dataset_id).await.is_ok());

        let req = TestRequest::delete()
            .uri(&format!("/dataset/{dataset_name}"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"));

        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);

        assert!(db.load_dataset(&dataset_id).await.is_err());

        Ok(())
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_adds_tiles_to_dataset(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let volume = VolumeName("test_data".to_string());

        // add data
        let create = CreateDataset {
            data_path: DataPath::Volume(volume.clone()),
            definition: DatasetDefinition {
                properties: AddDataset {
                    name: None,
                    display_name: "ndvi (tiled)".to_string(),
                    description: "ndvi".to_string(),
                    source_operator: "MultiBandGdalSource".to_string(),
                    symbology: None,
                    provenance: None,
                    tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
                },
                meta_data: MetaDataDefinition::GdalMultiBand(GdalMultiBand {
                    r#type: Default::default(),
                    result_descriptor: create_ndvi_result_descriptor(true).into(),
                    cache_ttl: None,
                }),
            },
        };

        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let db = ctx.db();

        let req = TestRequest::post()
            .uri("/dataset")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(&create)?);
        let res = send_test_request(req, app_ctx.clone()).await;

        let DatasetNameResponse { dataset_name } = read_body_json_as(res).await;
        let dataset_id = db
            .resolve_dataset_name_to_id(&dataset_name)
            .await
            .unwrap()
            .unwrap();

        assert!(db.load_dataset(&dataset_id).await.is_ok());

        // add tiles
        let tiles = create_ndvi_tiles();

        let req = TestRequest::post()
            .uri(&format!("/dataset/{dataset_name}/tiles"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(&tiles)?);

        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200, "response: {res:?}");

        // create processing graph
        let processing_graph = ProcessingGraph {
            operator: TypedOperator::Raster(RasterOperator::MultiBandGdalSource(
                MultiBandGdalSource {
                    r#type: Default::default(),
                    params: GdalSourceParameters {
                        data: dataset_name.into(),
                    },
                },
            ))
            .try_into()
            .unwrap(),
        };

        let id = ctx
            .db()
            .register_processing_graph(processing_graph.clone())
            .await
            .unwrap();

        let colorizer = geoengine_datatypes::operations::image::Colorizer::linear_gradient(
            vec![
                (0.0, RgbaColor::white()).try_into().unwrap(),
                (255.0, RgbaColor::black()).try_into().unwrap(),
            ],
            RgbaColor::transparent(),
            RgbaColor::white(),
            RgbaColor::black(),
        )
        .unwrap();

        let raster_colorizer =
            crate::api::model::datatypes::RasterColorizer::SingleBand(SingleBandRasterColorizer {
                r#type: Default::default(),
                band: 0,
                band_colorizer: colorizer.into(),
            });

        let params = &[
            ("request", "GetMap"),
            ("service", "WMS"),
            ("version", "1.3.0"),
            ("layers", &id.to_string()),
            ("bbox", "-90,-180,90,180"),
            ("width", "3600"),
            ("height", "1800"),
            ("crs", "EPSG:4326"),
            (
                "styles",
                &format!(
                    "custom:{}",
                    serde_json::to_string(&raster_colorizer).unwrap()
                ),
            ),
            ("format", "image/png"),
            ("time", "2014-01-01T00:00:00.0Z"),
        ];

        let req = TestRequest::get()
            .uri(&format!(
                "/wms/{}?{}",
                id,
                serde_urlencoded::to_string(params).unwrap()
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200);

        let image_bytes = read_body(res).await;

        // geoengine_datatypes::util::test::save_test_bytes(&image_bytes, "wms.png");

        assert_image_equals(test_data!("raster/multi_tile/wms.png"), &image_bytes);

        Ok(())
    }

    /// Serves a file and answers `Range: bytes=first-last` requests with that part of it, as the
    /// HEAD response promises (`Accept-Ranges: bytes`). GDAL asks for ranges when it reads with
    /// several threads, and fails if it gets the whole file instead.
    struct FileWithRanges(httptest::bytes::Bytes);

    impl httptest::responders::Responder for FileWithRanges {
        fn respond<'a>(
            &mut self,
            request: &'a httptest::http::Request<httptest::bytes::Bytes>,
        ) -> std::pin::Pin<
            Box<
                dyn std::future::Future<Output = httptest::http::Response<httptest::bytes::Bytes>>
                    + Send
                    + 'a,
            >,
        > {
            let file = &self.0;
            let range = request
                .headers()
                .get(httptest::http::header::RANGE)
                .and_then(|range| range.to_str().ok()?.strip_prefix("bytes=")?.split_once('-'))
                .and_then(|(first, last)| {
                    let first: usize = first.parse().ok()?;
                    // an open end, or one beyond the file, reads up to the last byte
                    let last = last.parse().map_or(file.len(), |last: usize| last + 1);
                    (first < file.len()).then(|| first..last.min(file.len()))
                });
            let response = httptest::http::Response::builder().header("Content-Type", "image/tiff");
            let response = match range {
                Some(range) => response
                    .status(206)
                    .header(
                        "Content-Range",
                        format!("bytes {}-{}/{}", range.start, range.end - 1, file.len()),
                    )
                    .body(file.slice(range)),
                None => response.status(200).body(file.clone()),
            }
            .expect("the headers are valid");
            Box::pin(async move { response })
        }
    }

    /// Registers tile files on a mock HTTP server and creates tiles with plain `http://` URLs.
    /// The `/vsicurl/` prefix is only added when GDAL opens the dataset.
    /// The mock server serves the actual test data files so GDAL can read them via `/vsicurl/`.
    fn create_ndvi_tiles_vsicurl(server: &Server) -> Vec<AddDatasetTile> {
        let mut tiles = create_ndvi_tiles();

        for tile in &mut tiles {
            let file_path_str = tile.params.file_path.to_string_lossy().to_string();

            // Read the actual tile file from the test data directory
            let local_path: PathBuf = test_data!(&file_path_str).into();
            let data = std::fs::read(&local_path).unwrap();
            let content_length = data.len();

            let server_path = format!("/{file_path_str}");

            // HEAD request (GDAL uses this to discover file size)
            server.expect(
                Expectation::matching(all_of![
                    request::method("HEAD"),
                    request::path(server_path.clone())
                ])
                .times(0..)
                .respond_with(
                    status_code(200)
                        .append_header("Content-Length", content_length.to_string())
                        .append_header("Accept-Ranges", "bytes"),
                ),
            );

            // GET request (GDAL fetches tile data via /vsicurl/), whole or a byte range
            server.expect(
                Expectation::matching(all_of![request::method("GET"), request::path(server_path)])
                    .times(0..)
                    .respond_with(FileWithRanges(data.into())),
            );

            // Store the plain http URL — the /vsicurl/ prefix is added when opening the dataset
            tile.params.file_path = server.url_str(&format!("/{file_path_str}")).into();
        }

        tiles
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_adds_tiles_to_external_dataset(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        // Start a mock HTTP server that serves the tile files (GDAL reads them via /vsicurl/)
        let mock_server = httptest::Server::run();

        // Create tiles with plain http URLs backed by the mock server.
        // The mock server is kept alive for the full test duration (including the WMS query).
        let tiles = create_ndvi_tiles_vsicurl(&mock_server);

        // add data
        let create = CreateDataset {
            data_path: DataPath::External,
            definition: DatasetDefinition {
                properties: AddDataset {
                    name: None,
                    display_name: "ndvi external (tiled)".to_string(),
                    description: "ndvi".to_string(),
                    source_operator: "MultiBandGdalSource".to_string(),
                    symbology: None,
                    provenance: None,
                    tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
                },
                meta_data: MetaDataDefinition::GdalMultiBand(GdalMultiBand {
                    r#type: Default::default(),
                    result_descriptor: create_ndvi_result_descriptor(true).into(),
                    cache_ttl: None,
                }),
            },
        };

        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let db = ctx.db();

        let req = TestRequest::post()
            .uri("/dataset")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(&create)?);
        let res = send_test_request(req, app_ctx.clone()).await;

        let DatasetNameResponse { dataset_name } = read_body_json_as(res).await;
        let dataset_id = db
            .resolve_dataset_name_to_id(&dataset_name)
            .await
            .unwrap()
            .unwrap();

        assert!(db.load_dataset(&dataset_id).await.is_ok());

        // Add tiles through the API handler — validate_tile now checks that the paths
        // are valid http URLs (which they are), so this succeeds.
        let req = TestRequest::post()
            .uri(&format!("/dataset/{dataset_name}/tiles"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(&tiles)?);

        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200, "response: {res:?}");

        // create processing graph
        let processing_graph = ProcessingGraph {
            operator: TypedOperator::Raster(RasterOperator::MultiBandGdalSource(
                MultiBandGdalSource {
                    r#type: Default::default(),
                    params: GdalSourceParameters {
                        data: dataset_name.into(),
                    },
                },
            ))
            .try_into()
            .unwrap(),
        };

        let id = ctx
            .db()
            .register_processing_graph(processing_graph.clone())
            .await
            .unwrap();

        let colorizer = geoengine_datatypes::operations::image::Colorizer::linear_gradient(
            vec![
                (0.0, RgbaColor::white()).try_into().unwrap(),
                (255.0, RgbaColor::black()).try_into().unwrap(),
            ],
            RgbaColor::transparent(),
            RgbaColor::white(),
            RgbaColor::black(),
        )
        .unwrap();

        let raster_colorizer =
            crate::api::model::datatypes::RasterColorizer::SingleBand(SingleBandRasterColorizer {
                r#type: Default::default(),
                band: 0,
                band_colorizer: colorizer.into(),
            });

        let params = &[
            ("request", "GetMap"),
            ("service", "WMS"),
            ("version", "1.3.0"),
            ("layers", &id.to_string()),
            ("bbox", "-90,-180,90,180"),
            ("width", "3600"),
            ("height", "1800"),
            ("crs", "EPSG:4326"),
            (
                "styles",
                &format!(
                    "custom:{}",
                    serde_json::to_string(&raster_colorizer).unwrap()
                ),
            ),
            ("format", "image/png"),
            ("time", "2014-01-01T00:00:00.0Z"),
        ];

        let req = TestRequest::get()
            .uri(&format!(
                "/wms/{}?{}",
                id,
                serde_urlencoded::to_string(params).unwrap()
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx).await;

        assert_eq!(res.status(), 200);

        let image_bytes = read_body(res).await;

        assert_image_equals(test_data!("raster/multi_tile/wms.png"), &image_bytes);

        Ok(())
    }

    pub fn create_ndvi_tiles() -> Vec<AddDatasetTile> {
        let no_data_value = Some(0.); // TODO: is it really 0?

        let starts: Vec<TimeInstance> = vec![
            TimeInstance::from_str("2014-01-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2014-02-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2014-03-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2014-04-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2014-05-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2014-06-01T00:00:00Z").unwrap(),
        ];

        let ends: Vec<TimeInstance> = vec![
            TimeInstance::from_str("2014-02-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2014-03-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2014-04-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2014-05-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2014-06-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2014-07-01T00:00:00Z").unwrap(),
        ];

        let mut tiles = vec![];

        for (start, end) in starts.iter().zip(ends.iter()) {
            let start_time: geoengine_datatypes::primitives::TimeInstance = (*start).into();
            let time_str = start_time
                .as_date_time()
                .unwrap()
                .format(&DateTimeParseFormat::custom("%Y-%m-%d".to_string()));

            // left
            tiles.push(AddDatasetTile {
                time: TimeInterval::new_unchecked(*start, *end).into(),
                spatial_partition:
                    geoengine_datatypes::primitives::SpatialPartition2D::new_unchecked(
                        (-180., 90.).into(),
                        (0.0, -90.).into(),
                    )
                    .into(),
                band: 0,
                z_index: 0,
                params: GdalDatasetParameters {
                    file_path: format!("raster/modis_ndvi/tiled/MOD13A2_M_NDVI_{time_str}_1_1.tif")
                        .into(),
                    rasterband_channel: 1,
                    geo_transform: geoengine_operators::source::GdalDatasetGeoTransform {
                        origin_coordinate: (-180., 90.).into(),
                        x_pixel_size: NonZeroFiniteF64::new_unchecked(0.1),
                        y_pixel_size: NonZeroFiniteF64::new_unchecked(-0.1),
                    }
                    .into(),
                    width: 1800,
                    height: 1800,
                    file_not_found_handling: FileNotFoundHandling::Error,
                    no_data_value,
                    properties_mapping: None,
                    gdal_open_options: None,
                    gdal_config_options: None,
                    allow_alphaband_as_mask: true,
                },
            });

            // right
            tiles.push(AddDatasetTile {
                time: TimeInterval::new_unchecked(*start, *end).into(),
                spatial_partition:
                    geoengine_datatypes::primitives::SpatialPartition2D::new_unchecked(
                        (0., 90.).into(),
                        (180.0, -90.).into(),
                    )
                    .into(),
                band: 0,
                z_index: 0,
                params: GdalDatasetParameters {
                    file_path: format!("raster/modis_ndvi/tiled/MOD13A2_M_NDVI_{time_str}_1_2.tif")
                        .into(),
                    rasterband_channel: 1,
                    geo_transform: geoengine_operators::source::GdalDatasetGeoTransform {
                        origin_coordinate: (0., 90.).into(),
                        x_pixel_size: NonZeroFiniteF64::new_unchecked(0.1),
                        y_pixel_size: NonZeroFiniteF64::new_unchecked(-0.1),
                    }
                    .into(),
                    width: 1800,
                    height: 1800,
                    file_not_found_handling: FileNotFoundHandling::Error,
                    no_data_value,
                    properties_mapping: None,
                    gdal_open_options: None,
                    gdal_config_options: None,
                    allow_alphaband_as_mask: true,
                },
            });
        }

        tiles
    }

    async fn add_multi_tile_dataset(
        app_ctx: &PostgresContext<NoTls>,
        reverse_z_order: bool,
        as_regular_dataset: bool,
    ) -> Result<(PostgresSessionContext<NoTls>, DatasetName)> {
        // add data
        let create: CreateDataset = if as_regular_dataset {
            serde_json::from_str(&std::fs::read_to_string(test_data!(
                "raster/multi_tile/metadata/dataset_regular.json"
            ))?)?
        } else {
            serde_json::from_str(&std::fs::read_to_string(test_data!(
                "raster/multi_tile/metadata/dataset_irregular.json"
            ))?)?
        };

        let session = admin_login(app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let db = ctx.db();

        let req = TestRequest::post()
            .uri("/dataset")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(&create)?);
        let res = send_test_request(req, app_ctx.clone()).await;

        let DatasetNameResponse { dataset_name } = read_body_json_as(res).await;
        let dataset_id = db
            .resolve_dataset_name_to_id(&dataset_name)
            .await
            .unwrap()
            .unwrap();

        assert!(db.load_dataset(&dataset_id).await.is_ok());

        // add tiles
        let tiles: Vec<AddDatasetTile> = if reverse_z_order {
            serde_json::from_str(&std::fs::read_to_string(test_data!(
                "raster/multi_tile/metadata/loading_info_rev.json"
            ))?)?
        } else {
            serde_json::from_str(&std::fs::read_to_string(test_data!(
                "raster/multi_tile/metadata/loading_info.json"
            ))?)?
        };

        let req = TestRequest::post()
            .uri(&format!("/dataset/{dataset_name}/tiles"))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_json(tiles);

        let res = send_test_request(req, app_ctx.clone()).await;
        assert_eq!(res.status(), 200, "response: {res:?}");

        Ok((ctx, dataset_name))
    }

    #[ge_context::test]
    async fn it_loads_multi_band_multi_file_mosaics(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let (ctx, dataset_name) = add_multi_tile_dataset(&app_ctx, false, true).await?;

        let operator = MultiBandGdalSource {
            r#type: Default::default(),
            params: GdalSourceParameters {
                data: dataset_name.into(),
            },
        };

        let execution_context = ctx.execution_context()?;

        let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

        let initialized = OperatorsMultiBandGdalSource::try_from(operator.clone())
            .unwrap()
            .typed()
            .initialize(processing_graph_operator_path_root, &execution_context)
            .await?;

        let processor = initialized.query_processor()?;

        let query_ctx = ctx.query_context(ProcessingGraphId::new(), ComputationId::new())?;

        let tiling_spec = execution_context.tiling_specification();

        let tiling_spatial_grid_definition = processor
            .result_descriptor()
            .spatial_grid_descriptor()
            .tiling_grid_definition(tiling_spec);

        let query_tiling_pixel_grid = tiling_spatial_grid_definition
            .tiling_spatial_grid_definition()
            .spatial_bounds_to_compatible_spatial_grid(SpatialPartition2D::new_unchecked(
                (-180., 90.).into(),
                (180.0, -90.).into(),
            ));

        let query_rect = RasterQueryRectangle::new(
            query_tiling_pixel_grid.grid_bounds(),
            TimeInterval::new_instant(
                geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                    .unwrap(),
            )
            .unwrap(),
            BandSelection::first(),
        );

        let tiles = processor
            .get_u16()
            .unwrap()
            .query(query_rect, &query_ctx)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await?;

        let expected_tiles = [
            "2025-01-01_global_b0_tile_0.tif",
            "2025-01-01_global_b0_tile_1.tif",
            "2025-01-01_global_b0_tile_2.tif",
            "2025-01-01_global_b0_tile_3.tif",
            "2025-01-01_global_b0_tile_4.tif",
            "2025-01-01_global_b0_tile_5.tif",
            "2025-01-01_global_b0_tile_6.tif",
            "2025-01-01_global_b0_tile_7.tif",
        ];

        let expected_time = TimeInterval::new(
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                .unwrap(),
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-02-01T00:00:00Z")
                .unwrap(),
        )
        .unwrap();

        let expected_tiles: Vec<_> = expected_tiles
            .iter()
            .map(|f| {
                raster_tile_from_file::<u16>(
                    test_data!(format!("raster/multi_tile/results/z_index/tiles/{f}")),
                    tiling_spatial_grid_definition,
                    expected_time,
                    0,
                )
                .unwrap()
            })
            .collect();

        assert_eq_two_list_of_tiles(&tiles, &expected_tiles, false);

        Ok(())
    }

    #[ge_context::test]
    async fn it_loads_multi_band_multi_file_mosaics_2_bands(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let (ctx, dataset_name) = add_multi_tile_dataset(&app_ctx, false, false).await?;

        let operator = MultiBandGdalSource {
            r#type: Default::default(),
            params: GdalSourceParameters {
                data: dataset_name.into(),
            },
        };

        let execution_context = ctx.execution_context()?;

        let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

        let initialized = OperatorsMultiBandGdalSource::try_from(operator.clone())
            .unwrap()
            .typed()
            .initialize(processing_graph_operator_path_root, &execution_context)
            .await?;

        let processor = initialized.query_processor()?;

        let query_ctx = ctx.query_context(ProcessingGraphId::new(), ComputationId::new())?;

        let tiling_spec = execution_context.tiling_specification();

        let tiling_spatial_grid_definition = processor
            .result_descriptor()
            .spatial_grid_descriptor()
            .tiling_grid_definition(tiling_spec);

        let query_tiling_pixel_grid = tiling_spatial_grid_definition
            .tiling_spatial_grid_definition()
            .spatial_bounds_to_compatible_spatial_grid(SpatialPartition2D::new_unchecked(
                (-180., 90.).into(),
                (180.0, -90.).into(),
            ));

        let query_rect = RasterQueryRectangle::new(
            query_tiling_pixel_grid.grid_bounds(),
            TimeInterval::new_instant(
                geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                    .unwrap(),
            )
            .unwrap(),
            BandSelection::first_n(2),
        );

        let tiles = processor
            .get_u16()
            .unwrap()
            .query(query_rect, &query_ctx)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await?;

        let expected_tiles = [
            ("2025-01-01_global_b0_tile_0.tif", 0u32),
            ("2025-01-01_global_b1_tile_0.tif", 1),
            ("2025-01-01_global_b0_tile_1.tif", 0),
            ("2025-01-01_global_b1_tile_1.tif", 1),
            ("2025-01-01_global_b0_tile_2.tif", 0),
            ("2025-01-01_global_b1_tile_2.tif", 1),
            ("2025-01-01_global_b0_tile_3.tif", 0),
            ("2025-01-01_global_b1_tile_3.tif", 1),
            ("2025-01-01_global_b0_tile_4.tif", 0),
            ("2025-01-01_global_b1_tile_4.tif", 1),
            ("2025-01-01_global_b0_tile_5.tif", 0),
            ("2025-01-01_global_b1_tile_5.tif", 1),
            ("2025-01-01_global_b0_tile_6.tif", 0),
            ("2025-01-01_global_b1_tile_6.tif", 1),
            ("2025-01-01_global_b0_tile_7.tif", 0),
            ("2025-01-01_global_b1_tile_7.tif", 1),
        ];

        let expected_time = TimeInterval::new(
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                .unwrap(),
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-02-01T00:00:00Z")
                .unwrap(),
        )
        .unwrap();

        let expected_tiles: Vec<_> = expected_tiles
            .iter()
            .map(|(f, b)| {
                raster_tile_from_file::<u16>(
                    test_data!(format!("raster/multi_tile/results/z_index/tiles/{f}")),
                    tiling_spatial_grid_definition,
                    expected_time,
                    *b,
                )
                .unwrap()
            })
            .collect();

        assert_eq_two_list_of_tiles(&tiles, &expected_tiles, false);

        Ok(())
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_loads_multi_band_multi_file_mosaics_2_bands_2_timesteps(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let (ctx, dataset_name) = add_multi_tile_dataset(&app_ctx, false, false).await?;

        let operator = MultiBandGdalSource {
            r#type: Default::default(),
            params: GdalSourceParameters {
                data: dataset_name.into(),
            },
        };

        let execution_context = ctx.execution_context()?;

        let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

        let initialized = OperatorsMultiBandGdalSource::try_from(operator.clone())
            .unwrap()
            .typed()
            .initialize(processing_graph_operator_path_root, &execution_context)
            .await?;

        let processor = initialized.query_processor()?;

        let query_ctx = ctx.query_context(ProcessingGraphId::new(), ComputationId::new())?;

        let tiling_spec = execution_context.tiling_specification();

        let tiling_spatial_grid_definition = processor
            .result_descriptor()
            .spatial_grid_descriptor()
            .tiling_grid_definition(tiling_spec);

        let query_tiling_pixel_grid = tiling_spatial_grid_definition
            .tiling_spatial_grid_definition()
            .spatial_bounds_to_compatible_spatial_grid(SpatialPartition2D::new_unchecked(
                (-180., 90.).into(),
                (180.0, -90.).into(),
            ));

        let query_rect = RasterQueryRectangle::new(
            query_tiling_pixel_grid.grid_bounds(),
            TimeInterval::new(
                geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                    .unwrap(),
                geoengine_datatypes::primitives::TimeInstance::from_str("2025-03-01T00:00:00Z")
                    .unwrap(),
            )
            .unwrap(),
            BandSelection::first_n(2),
        );

        let tiles = processor
            .get_u16()
            .unwrap()
            .query(query_rect, &query_ctx)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await?;

        let expected_time1 = TimeInterval::new(
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                .unwrap(),
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-02-01T00:00:00Z")
                .unwrap(),
        )
        .unwrap();

        let expected_time2 = TimeInterval::new(
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-02-01T00:00:00Z")
                .unwrap(),
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-03-01T00:00:00Z")
                .unwrap(),
        )
        .unwrap();

        let expected_tiles = [
            ("2025-01-01_global_b0_tile_0.tif", 0u32, expected_time1),
            ("2025-01-01_global_b1_tile_0.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_1.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_1.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_2.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_2.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_3.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_3.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_4.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_4.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_5.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_5.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_6.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_6.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_7.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_7.tif", 1, expected_time1),
            ("2025-02-01_global_b0_tile_0.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_0.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_1.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_1.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_2.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_2.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_3.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_3.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_4.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_4.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_5.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_5.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_6.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_6.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_7.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_7.tif", 1, expected_time2),
        ];

        let expected_tiles: Vec<_> = expected_tiles
            .iter()
            .map(|(f, b, t)| {
                raster_tile_from_file::<u16>(
                    test_data!(format!("raster/multi_tile/results/z_index/tiles/{f}")),
                    tiling_spatial_grid_definition,
                    *t,
                    *b,
                )
                .unwrap()
            })
            .collect();

        assert_eq_two_list_of_tiles(&tiles, &expected_tiles, false);

        Ok(())
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_loads_multi_band_multi_file_mosaics_with_time_gaps_regular(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let (ctx, dataset_name) = add_multi_tile_dataset(&app_ctx, false, true).await?;

        let operator = MultiBandGdalSource {
            r#type: Default::default(),
            params: GdalSourceParameters {
                data: dataset_name.into(),
            },
        };

        let execution_context = ctx.execution_context()?;

        let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

        let initialized = OperatorsMultiBandGdalSource::try_from(operator.clone())
            .unwrap()
            .typed()
            .initialize(processing_graph_operator_path_root, &execution_context)
            .await?;

        let processor = initialized.query_processor()?;

        let query_ctx = ctx.query_context(ProcessingGraphId::new(), ComputationId::new())?;

        let tiling_spec = execution_context.tiling_specification();

        let tiling_spatial_grid_definition = processor
            .result_descriptor()
            .spatial_grid_descriptor()
            .tiling_grid_definition(tiling_spec);

        let query_tiling_pixel_grid = tiling_spatial_grid_definition
            .tiling_spatial_grid_definition()
            .spatial_bounds_to_compatible_spatial_grid(SpatialPartition2D::new_unchecked(
                (-180., 90.).into(),
                (180.0, -90.).into(),
            ));

        // query a time interval that is greater than the time interval of the tiles and covers a region with a temporal gap
        let query_rect = RasterQueryRectangle::new(
            query_tiling_pixel_grid.grid_bounds(),
            TimeInterval::new(
                geoengine_datatypes::primitives::TimeInstance::from_str("2024-12-01T00:00:00Z")
                    .unwrap(),
                geoengine_datatypes::primitives::TimeInstance::from_str("2025-05-15T00:00:00Z")
                    .unwrap(),
            )
            .unwrap(),
            BandSelection::first_n(2),
        );

        let mut tiles = processor
            .get_u16()
            .unwrap()
            .query(query_rect, &query_ctx)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await?;

        // first 8 (spatial) x 2 (bands) tiles must be no data
        for tile in tiles.drain(..16) {
            assert_eq!(
                tile.time,
                TimeInterval::new(
                    geoengine_datatypes::primitives::TimeInstance::from_str("2024-12-01T00:00:00Z")
                        .unwrap(),
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                        .unwrap(),
                )
                .unwrap()
            );
            assert!(tile.is_empty());
        }

        // next comes data
        let expected_time1 = TimeInterval::new(
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                .unwrap(),
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-02-01T00:00:00Z")
                .unwrap(),
        )
        .unwrap();

        let expected_time2 = TimeInterval::new(
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-02-01T00:00:00Z")
                .unwrap(),
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-03-01T00:00:00Z")
                .unwrap(),
        )
        .unwrap();

        let expected_tiles = [
            ("2025-01-01_global_b0_tile_0.tif", 0u32, expected_time1),
            ("2025-01-01_global_b1_tile_0.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_1.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_1.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_2.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_2.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_3.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_3.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_4.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_4.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_5.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_5.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_6.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_6.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_7.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_7.tif", 1, expected_time1),
            ("2025-02-01_global_b0_tile_0.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_0.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_1.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_1.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_2.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_2.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_3.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_3.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_4.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_4.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_5.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_5.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_6.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_6.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_7.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_7.tif", 1, expected_time2),
        ];

        let expected_tiles: Vec<_> = expected_tiles
            .iter()
            .map(|(f, b, t)| {
                raster_tile_from_file::<u16>(
                    test_data!(format!("raster/multi_tile/results/z_index/tiles/{f}")),
                    tiling_spatial_grid_definition,
                    *t,
                    *b,
                )
                .unwrap()
            })
            .collect();

        assert_eq_two_list_of_tiles(
            &tiles.drain(..expected_tiles.len()).collect::<Vec<_>>(),
            &expected_tiles,
            false,
        );

        // next comes a gap of no data
        for tile in tiles.drain(..16) {
            assert_eq!(
                tile.time,
                TimeInterval::new(
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-03-01T00:00:00Z")
                        .unwrap(),
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-04-01T00:00:00Z")
                        .unwrap(),
                )
                .unwrap()
            );
            assert!(tile.is_empty());
        }

        // next comes data again
        let expected_time = TimeInterval::new(
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-04-01T00:00:00Z")
                .unwrap(),
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-05-01T00:00:00Z")
                .unwrap(),
        )
        .unwrap();

        let expected_tiles = [
            ("2025-04-01_global_b0_tile_0.tif", 0u32, expected_time),
            ("2025-04-01_global_b1_tile_0.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_1.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_1.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_2.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_2.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_3.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_3.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_4.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_4.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_5.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_5.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_6.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_6.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_7.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_7.tif", 1, expected_time),
        ];

        let expected_tiles: Vec<_> = expected_tiles
            .iter()
            .map(|(f, b, t)| {
                raster_tile_from_file::<u16>(
                    test_data!(format!("raster/multi_tile/results/z_index/tiles/{f}")),
                    tiling_spatial_grid_definition,
                    *t,
                    *b,
                )
                .unwrap()
            })
            .collect();

        assert_eq_two_list_of_tiles(
            &tiles.drain(..expected_tiles.len()).collect::<Vec<_>>(),
            &expected_tiles,
            false,
        );

        // last 8 (spatial) x 2 (bands) tiles must be no data
        for tile in &tiles[..16] {
            assert_eq!(
                tile.time,
                TimeInterval::new(
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-05-01T00:00:00Z")
                        .unwrap(),
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-06-01T00:00:00Z")
                        .unwrap()
                )
                .unwrap()
            );
            assert!(tile.is_empty());
        }

        Ok(())
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_loads_multi_band_multi_file_mosaics_with_time_gaps_irregular(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let (ctx, dataset_name) = add_multi_tile_dataset(&app_ctx, false, false).await?;

        let operator = MultiBandGdalSource {
            r#type: Default::default(),
            params: GdalSourceParameters {
                data: dataset_name.into(),
            },
        };

        let execution_context = ctx.execution_context()?;

        let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

        let initialized = OperatorsMultiBandGdalSource::try_from(operator.clone())
            .unwrap()
            .typed()
            .initialize(processing_graph_operator_path_root, &execution_context)
            .await?;

        let processor = initialized.query_processor()?;

        let query_ctx = ctx.query_context(ProcessingGraphId::new(), ComputationId::new())?;

        let tiling_spec = execution_context.tiling_specification();

        let tiling_spatial_grid_definition = processor
            .result_descriptor()
            .spatial_grid_descriptor()
            .tiling_grid_definition(tiling_spec);

        let query_tiling_pixel_grid = tiling_spatial_grid_definition
            .tiling_spatial_grid_definition()
            .spatial_bounds_to_compatible_spatial_grid(SpatialPartition2D::new_unchecked(
                (-180., 90.).into(),
                (180.0, -90.).into(),
            ));

        // query a time interval that is greater than the time interval of the tiles and covers a region with a temporal gap
        let query_rect = RasterQueryRectangle::new(
            query_tiling_pixel_grid.grid_bounds(),
            TimeInterval::new(
                geoengine_datatypes::primitives::TimeInstance::from_str("2024-12-01T00:00:00Z")
                    .unwrap(),
                geoengine_datatypes::primitives::TimeInstance::from_str("2025-05-15T00:00:00Z")
                    .unwrap(),
            )
            .unwrap(),
            BandSelection::first_n(2),
        );

        let mut tiles = processor
            .get_u16()
            .unwrap()
            .query(query_rect, &query_ctx)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await?;

        // first 8 (spatial) x 2 (bands) tiles must be no data
        for tile in tiles.drain(..16) {
            assert_eq!(
                tile.time,
                TimeInterval::new(
                    geoengine_datatypes::primitives::TimeInstance::MIN,
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                        .unwrap(),
                )
                .unwrap()
            );
            assert!(tile.is_empty());
        }

        // next comes data
        let expected_time1 = TimeInterval::new(
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                .unwrap(),
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-02-01T00:00:00Z")
                .unwrap(),
        )
        .unwrap();

        let expected_time2 = TimeInterval::new(
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-02-01T00:00:00Z")
                .unwrap(),
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-03-01T00:00:00Z")
                .unwrap(),
        )
        .unwrap();

        let expected_tiles = [
            ("2025-01-01_global_b0_tile_0.tif", 0u32, expected_time1),
            ("2025-01-01_global_b1_tile_0.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_1.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_1.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_2.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_2.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_3.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_3.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_4.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_4.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_5.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_5.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_6.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_6.tif", 1, expected_time1),
            ("2025-01-01_global_b0_tile_7.tif", 0, expected_time1),
            ("2025-01-01_global_b1_tile_7.tif", 1, expected_time1),
            ("2025-02-01_global_b0_tile_0.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_0.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_1.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_1.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_2.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_2.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_3.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_3.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_4.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_4.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_5.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_5.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_6.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_6.tif", 1, expected_time2),
            ("2025-02-01_global_b0_tile_7.tif", 0, expected_time2),
            ("2025-02-01_global_b1_tile_7.tif", 1, expected_time2),
        ];

        let expected_tiles: Vec<_> = expected_tiles
            .iter()
            .map(|(f, b, t)| {
                raster_tile_from_file::<u16>(
                    test_data!(format!("raster/multi_tile/results/z_index/tiles/{f}")),
                    tiling_spatial_grid_definition,
                    *t,
                    *b,
                )
                .unwrap()
            })
            .collect();

        assert_eq_two_list_of_tiles(
            &tiles.drain(..expected_tiles.len()).collect::<Vec<_>>(),
            &expected_tiles,
            false,
        );

        // next comes a gap of no data
        for tile in tiles.drain(..16) {
            assert_eq!(
                tile.time,
                TimeInterval::new(
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-03-01T00:00:00Z")
                        .unwrap(),
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-04-01T00:00:00Z")
                        .unwrap(),
                )
                .unwrap()
            );
            assert!(tile.is_empty());
        }

        // next comes data again
        let expected_time = TimeInterval::new(
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-04-01T00:00:00Z")
                .unwrap(),
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-05-01T00:00:00Z")
                .unwrap(),
        )
        .unwrap();

        let expected_tiles = [
            ("2025-04-01_global_b0_tile_0.tif", 0u32, expected_time),
            ("2025-04-01_global_b1_tile_0.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_1.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_1.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_2.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_2.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_3.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_3.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_4.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_4.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_5.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_5.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_6.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_6.tif", 1, expected_time),
            ("2025-04-01_global_b0_tile_7.tif", 0, expected_time),
            ("2025-04-01_global_b1_tile_7.tif", 1, expected_time),
        ];

        let expected_tiles: Vec<_> = expected_tiles
            .iter()
            .map(|(f, b, t)| {
                raster_tile_from_file::<u16>(
                    test_data!(format!("raster/multi_tile/results/z_index/tiles/{f}")),
                    tiling_spatial_grid_definition,
                    *t,
                    *b,
                )
                .unwrap()
            })
            .collect();

        assert_eq_two_list_of_tiles(
            &tiles.drain(..expected_tiles.len()).collect::<Vec<_>>(),
            &expected_tiles,
            false,
        );

        // last 8 (spatial) x 2 (bands) tiles must be no data
        for tile in &tiles[..16] {
            assert_eq!(
                tile.time,
                TimeInterval::new(
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-05-01T00:00:00Z")
                        .unwrap(),
                    geoengine_datatypes::primitives::TimeInstance::MAX
                )
                .unwrap()
            );
            assert!(tile.is_empty());
        }

        Ok(())
    }

    #[ge_context::test]
    async fn it_loads_multi_band_multi_file_mosaics_reverse_z_index(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let (ctx, dataset_name) = add_multi_tile_dataset(&app_ctx, true, false).await?;

        let operator = MultiBandGdalSource {
            r#type: Default::default(),
            params: GdalSourceParameters {
                data: dataset_name.into(),
            },
        };

        let execution_context = ctx.execution_context()?;

        let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

        let initialized = OperatorsMultiBandGdalSource::try_from(operator.clone())
            .unwrap()
            .typed()
            .initialize(processing_graph_operator_path_root, &execution_context)
            .await?;

        let processor = initialized.query_processor()?;

        let query_ctx = ctx.query_context(ProcessingGraphId::new(), ComputationId::new())?;

        let tiling_spec = execution_context.tiling_specification();

        let tiling_spatial_grid_definition = processor
            .result_descriptor()
            .spatial_grid_descriptor()
            .tiling_grid_definition(tiling_spec);

        let query_tiling_pixel_grid = tiling_spatial_grid_definition
            .tiling_spatial_grid_definition()
            .spatial_bounds_to_compatible_spatial_grid(SpatialPartition2D::new_unchecked(
                (-180., 90.).into(),
                (180.0, -90.).into(),
            ));

        let query_rect = RasterQueryRectangle::new(
            query_tiling_pixel_grid.grid_bounds(),
            TimeInterval::new_instant(
                geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                    .unwrap(),
            )
            .unwrap(),
            BandSelection::first(),
        );

        let tiles = processor
            .get_u16()
            .unwrap()
            .query(query_rect, &query_ctx)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await?;

        let expected_tiles = [
            "2025-01-01_global_b0_tile_0.tif",
            "2025-01-01_global_b0_tile_1.tif",
            "2025-01-01_global_b0_tile_2.tif",
            "2025-01-01_global_b0_tile_3.tif",
            "2025-01-01_global_b0_tile_4.tif",
            "2025-01-01_global_b0_tile_5.tif",
            "2025-01-01_global_b0_tile_6.tif",
            "2025-01-01_global_b0_tile_7.tif",
        ];

        let expected_time = TimeInterval::new(
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                .unwrap(),
            geoengine_datatypes::primitives::TimeInstance::from_str("2025-02-01T00:00:00Z")
                .unwrap(),
        )
        .unwrap();

        let expected_tiles: Vec<_> = expected_tiles
            .iter()
            .map(|f| {
                raster_tile_from_file::<u16>(
                    test_data!(format!(
                        "raster/multi_tile/results/z_index_reversed/tiles/{f}"
                    )),
                    tiling_spatial_grid_definition,
                    expected_time,
                    0,
                )
                .unwrap()
            })
            .collect();

        assert_eq_two_list_of_tiles(&tiles, &expected_tiles, false);

        Ok(())
    }

    #[ge_context::test]
    async fn it_loads_multi_band_nodata_only(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let (ctx, dataset_name) = add_multi_tile_dataset(&app_ctx, false, false).await?;

        let operator = MultiBandGdalSource {
            r#type: Default::default(),
            params: GdalSourceParameters {
                data: dataset_name.into(),
            },
        };

        let execution_context = ctx.execution_context()?;

        let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

        let initialized = OperatorsMultiBandGdalSource::try_from(operator.clone())
            .unwrap()
            .typed()
            .initialize(processing_graph_operator_path_root, &execution_context)
            .await?;

        let processor = initialized.query_processor()?;

        let query_ctx = ctx.query_context(ProcessingGraphId::new(), ComputationId::new())?;

        let tiling_spec = execution_context.tiling_specification();

        let tiling_spatial_grid_definition = processor
            .result_descriptor()
            .spatial_grid_descriptor()
            .tiling_grid_definition(tiling_spec);

        let query_tiling_pixel_grid = tiling_spatial_grid_definition
            .tiling_spatial_grid_definition()
            .spatial_bounds_to_compatible_spatial_grid(SpatialPartition2D::new_unchecked(
                (-180., 90.).into(),
                (180.0, -90.).into(),
            ));

        let query_rect = RasterQueryRectangle::new(
            query_tiling_pixel_grid.grid_bounds(),
            TimeInterval::new_instant(
                geoengine_datatypes::primitives::TimeInstance::from_str("2024-01-01T00:00:00Z")
                    .unwrap(),
            )
            .unwrap(),
            BandSelection::first(),
        );

        let tiles = processor
            .get_u16()
            .unwrap()
            .query(query_rect, &query_ctx)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await?;

        assert_eq!(tiles.len(), 8);

        for tile in tiles {
            assert!(tile.is_empty());
            assert_eq!(tile.time, geoengine_datatypes::primitives::TimeInterval::new(
                geoengine_datatypes::primitives::TimeInstance::MIN,
                geoengine_datatypes::primitives::TimeInstance::from_str(
                    "2025-01-01T00:00:00Z",
                )
                .unwrap(),
            ).unwrap());
        }

        Ok(())
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_checks_tile_times_regular_before_adding_to_dataset(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let volume = VolumeName("test_data".to_string());

        // add data
        let create = CreateDataset {
            data_path: DataPath::Volume(volume.clone()),
            definition: DatasetDefinition {
                properties: AddDataset {
                    name: None,
                    display_name: "ndvi (tiled)".to_string(),
                    description: "ndvi".to_string(),
                    source_operator: "MultiBandGdalSource".to_string(),
                    symbology: None,
                    provenance: None,
                    tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
                },
                meta_data: MetaDataDefinition::GdalMultiBand(GdalMultiBand {
                    r#type: Default::default(),
                    result_descriptor: create_ndvi_result_descriptor(true).into(),
                    cache_ttl: None,
                }),
            },
        };

        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let db = ctx.db();

        let req = TestRequest::post()
            .uri("/dataset")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(&create)?);
        let res = send_test_request(req, app_ctx.clone()).await;

        let DatasetNameResponse { dataset_name } = read_body_json_as(res).await;
        let dataset_id = db
            .resolve_dataset_name_to_id(&dataset_name)
            .await
            .unwrap()
            .unwrap();

        assert!(db.load_dataset(&dataset_id).await.is_ok());

        // add tiles
        let tiles = create_ndvi_tiles();

        let req = TestRequest::post()
            .uri(&format!("/dataset/{dataset_name}/tiles"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(&tiles)?);

        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200, "response: {res:?}");

        // try to insert tiles with time that conflicts with existing tiles
        let mut tiles = tiles[..1].to_vec();
        tiles[0].time = TimeInterval::new_unchecked(
            TimeInstance::from_str("2014-01-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2014-01-03T00:00:00Z").unwrap(),
        )
        .into();

        let req = TestRequest::post()
            .uri(&format!("/dataset/{dataset_name}/tiles"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(&tiles)?);

        let res = send_test_request(req, app_ctx.clone()).await;

        let problem = ProblemDetails::assert(
            res,
            409,
            "dataset-tile-regular-time-conflict",
            "Cannot add tiles to dataset",
        )
        .await;
        assert_eq!(
            problem.causes,
            [
                "Dataset tile times `[TimeInterval [1388534400000, 1388707200000)]` conflict with dataset regularity RegularTimeDimension { origin: TimeInstance(0), step: TimeStep { granularity: Months, step: 1 } }"
            ]
        );

        Ok(())
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_checks_tile_times_irregular_before_adding_to_dataset(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let volume = VolumeName("test_data".to_string());

        // add data
        let create = CreateDataset {
            data_path: DataPath::Volume(volume.clone()),
            definition: DatasetDefinition {
                properties: AddDataset {
                    name: None,
                    display_name: "ndvi (tiled)".to_string(),
                    description: "ndvi".to_string(),
                    source_operator: "MultiBandGdalSource".to_string(),
                    symbology: None,
                    provenance: None,
                    tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
                },
                meta_data: MetaDataDefinition::GdalMultiBand(GdalMultiBand {
                    r#type: Default::default(),
                    result_descriptor: create_ndvi_result_descriptor(false).into(),
                    cache_ttl: None,
                }),
            },
        };

        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let db = ctx.db();

        let req = TestRequest::post()
            .uri("/dataset")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(&create)?);
        let res = send_test_request(req, app_ctx.clone()).await;

        let DatasetNameResponse { dataset_name } = read_body_json_as(res).await;
        let dataset_id = db
            .resolve_dataset_name_to_id(&dataset_name)
            .await
            .unwrap()
            .unwrap();

        assert!(db.load_dataset(&dataset_id).await.is_ok());

        // add tiles
        let tiles = create_ndvi_tiles();

        let req = TestRequest::post()
            .uri(&format!("/dataset/{dataset_name}/tiles"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(&tiles)?);

        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200, "response: {res:?}");

        // try to insert tiles with time that conflicts with existing tiles
        let mut tiles = tiles[..1].to_vec();
        tiles[0].time = TimeInterval::new_unchecked(
            TimeInstance::from_str("2014-01-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2014-01-03T00:00:00Z").unwrap(),
        )
        .into();

        let req = TestRequest::post()
            .uri(&format!("/dataset/{dataset_name}/tiles"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(&tiles)?);

        let res = send_test_request(req, app_ctx.clone()).await;

        let problem = ProblemDetails::assert(
            res,
            409,
            "dataset-tile-time-conflict",
            "Cannot add tiles to dataset",
        )
        .await;
        assert_eq!(
            problem.causes,
            [
                "Dataset tile time `[TimeInterval [1388534400000, 1388707200000)]` conflict with existing times `[TimeInterval [1388534400000, 1391212800000)]`"
            ]
        );

        Ok(())
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_checks_tile_z_indexes_before_adding_to_dataset(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let volume = VolumeName("test_data".to_string());

        // add data
        let create = CreateDataset {
            data_path: DataPath::Volume(volume.clone()),
            definition: DatasetDefinition {
                properties: AddDataset {
                    name: None,
                    display_name: "ndvi (tiled)".to_string(),
                    description: "ndvi".to_string(),
                    source_operator: "MultiBandGdalSource".to_string(),
                    symbology: None,
                    provenance: None,
                    tags: Some(vec!["upload".to_owned(), "test".to_owned()]),
                },
                meta_data: MetaDataDefinition::GdalMultiBand(GdalMultiBand {
                    r#type: Default::default(),
                    result_descriptor: create_ndvi_result_descriptor(true).into(),
                    cache_ttl: None,
                }),
            },
        };

        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let db = ctx.db();

        let req = TestRequest::post()
            .uri("/dataset")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(&create)?);
        let res = send_test_request(req, app_ctx.clone()).await;

        let DatasetNameResponse { dataset_name } = read_body_json_as(res).await;
        let dataset_id = db
            .resolve_dataset_name_to_id(&dataset_name)
            .await
            .unwrap()
            .unwrap();

        assert!(db.load_dataset(&dataset_id).await.is_ok());

        // add tiles
        let tiles = create_ndvi_tiles();

        let req = TestRequest::post()
            .uri(&format!("/dataset/{dataset_name}/tiles"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(&tiles)?);

        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200, "response: {res:?}");

        // try to insert tiles with z index that conflicts with existing tiles
        let tiles = tiles[..1].to_vec();

        let req = TestRequest::post()
            .uri(&format!("/dataset/{dataset_name}/tiles"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(&tiles)?);

        let res = send_test_request(req, app_ctx.clone()).await;

        let problem = ProblemDetails::assert(
            res,
            409,
            "dataset-tile-z-index-conflict",
            "Cannot add tiles to dataset",
        )
        .await;

        let conflict_tile = "raster/modis_ndvi/tiled/MOD13A2_M_NDVI_2014-01-01_1_1.tif";
        assert_eq!(
            problem.causes,
            [format!(
                "Dataset tile z-index of files `[\"{conflict_tile}\"]` conflict with existing tiles with the same z-indexes",
            )]
        );

        Ok(())
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_extends_dataset_bounds_when_inserting_new_tiles(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let volume = VolumeName("test_data".to_string());

        let create = CreateDataset {
            data_path: DataPath::Volume(volume.clone()),
            definition: DatasetDefinition {
                properties: AddDataset {
                    name: None,
                    display_name: "fake dataset".to_string(),
                    description: "fake".to_string(),
                    source_operator: "MultiBandGdalSource".to_string(),
                    symbology: None,
                    provenance: None,
                    tags: None,
                },
                meta_data: MetaDataDefinition::GdalMultiBand(GdalMultiBand {
                    r#type: Default::default(),
                    result_descriptor: RasterResultDescriptor {
                        data_type: RasterDataType::U8,
                        spatial_reference: SpatialReferenceOption::SpatialReference(
                            SpatialReference::epsg_4326(),
                        )
                        .into(),
                        time: TimeDescriptor {
                            bounds: None,
                            dimension: TimeDimension::Irregular,
                        },
                        spatial_grid: SpatialGridDescriptor {
                            spatial_grid: SpatialGridDefinition {
                                geo_transform: GeoTransform {
                                    origin_coordinate: Coordinate2D { x: 0., y: 0. },
                                    x_pixel_size: NonZeroFiniteF64::new_unchecked(1.),
                                    y_pixel_size: NonZeroFiniteF64::new_unchecked(-1.),
                                },
                                grid_bounds: GridBoundingBox2D {
                                    top_left_idx: GridIdx2D { y_idx: 0, x_idx: 0 },
                                    bottom_right_idx: GridIdx2D {
                                        y_idx: 100,
                                        x_idx: 100,
                                    },
                                },
                            },
                            descriptor: SpatialGridDescriptorState::Source,
                            max_overview_level: None,
                        },
                        bands: RasterBandDescriptors::new(vec![RasterBandDescriptor {
                            name: "band_1".to_string(),
                            measurement: Measurement::Unitless.into(),
                        }])
                        .unwrap(),
                    },
                    cache_ttl: None,
                }),
            },
        };

        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let db = ctx.db();

        let id_and_name = db
            .add_dataset(
                create.definition.properties.into(),
                create.definition.meta_data.into(),
                Some(DataPath::Volume(volume.clone())),
            )
            .await
            .unwrap();

        let tile = AddDatasetTile {
            time: TimeInterval::new_unchecked(
                TimeInstance::from_str("2014-01-01T00:00:00Z").unwrap(),
                TimeInstance::from_str("2014-01-02T00:00:00Z").unwrap(),
            )
            .into(),
            spatial_partition: SpatialPartition2D::new_unchecked(
                (0., 0.).into(),
                (100., -100.).into(),
            )
            .into(),
            band: 0,
            z_index: 0,
            params: GdalDatasetParameters {
                file_path: "fake_path".into(),
                rasterband_channel: 0,
                geo_transform: GeoTransform {
                    origin_coordinate: Coordinate2D { x: 0., y: 0. },
                    x_pixel_size: NonZeroFiniteF64::new_unchecked(1.),
                    y_pixel_size: NonZeroFiniteF64::new_unchecked(-1.),
                },
                width: 100,
                height: 100,
                file_not_found_handling: FileNotFoundHandling::NoData,
                no_data_value: None,
                properties_mapping: None,
                gdal_open_options: None,
                gdal_config_options: None,
                allow_alphaband_as_mask: false,
            },
        };

        db.add_dataset_tiles(id_and_name.id, vec![tile]).await?;

        let ds = db.load_dataset(&id_and_name.id).await?;
        let TypedResultDescriptor::Raster(dataset_rd) = ds.result_descriptor else {
            panic!("expected raster dataset");
        };

        let meta_data = db
            .multi_band_gdal_meta_data(
                &DataId::Internal(InternalDataId {
                    dataset_id: id_and_name.id.into(),
                    r#type:
                        crate::api::model::datatypes::InternalDataIdTypeTag::InternalDataIdTypeTag,
                })
                .into(),
            )
            .await?;
        let metadata_rd = meta_data.result_descriptor().await?;

        assert_eq!(metadata_rd, dataset_rd);

        assert_eq!(
            dataset_rd.spatial_grid,
            SpatialGridDescriptor {
                spatial_grid: SpatialGridDefinition {
                    geo_transform: GeoTransform {
                        origin_coordinate: Coordinate2D { x: 0., y: 0. },
                        x_pixel_size: NonZeroFiniteF64::new_unchecked(1.),
                        y_pixel_size: NonZeroFiniteF64::new_unchecked(-1.),
                    },
                    grid_bounds: GridBoundingBox2D {
                        top_left_idx: GridIdx2D { y_idx: 0, x_idx: 0 },
                        bottom_right_idx: GridIdx2D {
                            y_idx: 100,
                            x_idx: 100,
                        },
                    },
                },
                descriptor: SpatialGridDescriptorState::Source,
                max_overview_level: None,
            }
            .into()
        );

        assert_eq!(
            dataset_rd.time.bounds,
            TimeInterval::new_unchecked(
                TimeInstance::from_str("2014-01-01T00:00:00Z").unwrap(),
                TimeInstance::from_str("2014-01-02T00:00:00Z").unwrap(),
            )
            .into()
        );

        let tile = AddDatasetTile {
            time: TimeInterval::new_unchecked(
                TimeInstance::from_str("2014-01-03T00:00:00Z").unwrap(),
                TimeInstance::from_str("2014-01-04T00:00:00Z").unwrap(),
            )
            .into(),
            spatial_partition: SpatialPartition2D::new_unchecked(
                (-50., 50.).into(),
                (0., 0.).into(),
            )
            .into(),
            band: 0,
            z_index: 0,
            params: GdalDatasetParameters {
                file_path: "fake_path".into(),
                rasterband_channel: 0,
                geo_transform: GeoTransform {
                    origin_coordinate: Coordinate2D { x: -50., y: 50. },
                    x_pixel_size: NonZeroFiniteF64::new_unchecked(1.),
                    y_pixel_size: NonZeroFiniteF64::new_unchecked(-1.),
                },
                width: 50,
                height: 50,
                file_not_found_handling: FileNotFoundHandling::NoData,
                no_data_value: None,
                properties_mapping: None,
                gdal_open_options: None,
                gdal_config_options: None,
                allow_alphaband_as_mask: false,
            },
        };

        db.add_dataset_tiles(id_and_name.id, vec![tile]).await?;

        let ds = db.load_dataset(&id_and_name.id).await?;
        let TypedResultDescriptor::Raster(dataset_rd) = ds.result_descriptor else {
            panic!("expected raster dataset");
        };

        let meta_data = db
            .multi_band_gdal_meta_data(
                &DataId::Internal(InternalDataId {
                    dataset_id: id_and_name.id.into(),
                    r#type:
                        crate::api::model::datatypes::InternalDataIdTypeTag::InternalDataIdTypeTag,
                })
                .into(),
            )
            .await?;
        let metadata_rd = meta_data.result_descriptor().await?;

        assert_eq!(metadata_rd, dataset_rd);

        assert_eq!(
            dataset_rd.spatial_grid,
            SpatialGridDescriptor {
                spatial_grid: SpatialGridDefinition {
                    geo_transform: GeoTransform {
                        origin_coordinate: Coordinate2D { x: 0., y: 0. },
                        x_pixel_size: NonZeroFiniteF64::new_unchecked(1.),
                        y_pixel_size: NonZeroFiniteF64::new_unchecked(-1.),
                    },
                    grid_bounds: GridBoundingBox2D {
                        top_left_idx: GridIdx2D {
                            y_idx: -50,
                            x_idx: -50
                        },
                        bottom_right_idx: GridIdx2D {
                            y_idx: 100,
                            x_idx: 100,
                        },
                    },
                },
                descriptor: SpatialGridDescriptorState::Source,
                max_overview_level: None,
            }
            .into()
        );

        assert_eq!(
            dataset_rd.time.bounds,
            TimeInterval::new_unchecked(
                TimeInstance::from_str("2014-01-01T00:00:00Z").unwrap(),
                TimeInstance::from_str("2014-01-04T00:00:00Z").unwrap(),
            )
            .into()
        );

        Ok(())
    }

    #[ge_context::test]
    async fn it_answers_a_long_time_range_in_parts(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let (ctx, dataset_name) = add_multi_tile_dataset(&app_ctx, false, true).await?;
        let db = ctx.db();
        let dataset_id = db
            .resolve_dataset_name_to_id(&dataset_name)
            .await?
            .expect("the dataset exists");
        let meta_data = db
            .multi_band_gdal_meta_data(
                &DataId::Internal(InternalDataId {
                    dataset_id: dataset_id.into(),
                    r#type:
                        crate::api::model::datatypes::InternalDataIdTypeTag::InternalDataIdTypeTag,
                })
                .into(),
            )
            .await?;
        // 40 monthly steps, the tiles are in the last four months
        let parts: Vec<_> = meta_data
            .loading_info(MultiBandGdalLoadingInfoQueryRectangle::new(
                SpatialPartition2D::new_unchecked((-180., 90.).into(), (180., -90.).into()),
                TimeInterval::new(
                    geoengine_datatypes::primitives::TimeInstance::from_str("2022-01-01T00:00:00Z")
                        .unwrap(),
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-05-01T00:00:00Z")
                        .unwrap(),
                )?,
                BandSelection::first(),
            ))
            .await?
            .try_collect()
            .await?;
        let [first, rest] = parts.as_slice() else {
            panic!("expected two parts, got {}", parts.len());
        };

        assert_eq!(first.time_steps().len(), 32);
        assert_eq!(first.file_bounds(first.time_steps()[0], &[0]).count(), 0);

        assert_eq!(
            rest.time_steps()[0].start(),
            geoengine_datatypes::primitives::TimeInstance::from_str("2024-09-01T00:00:00Z")
                .unwrap()
        );
        assert_eq!(rest.time_steps().len(), 8);
        let last = *rest.time_steps().last().unwrap();
        assert!(rest.file_bounds(last, &[0]).count() > 0);

        // The monthly steps up to the end of time cannot all be built: the last one would end
        // after it. So only steps built as they are read answer the time query and the first part.
        let open_end = TimeInterval::new(
            geoengine_datatypes::primitives::DateTime::new_utc(2000, 1, 1, 0, 0, 0),
            geoengine_datatypes::primitives::TimeInstance::MAX,
        )?;
        let steps: Vec<_> = meta_data
            .time_steps(open_end)
            .await?
            .take(3)
            .try_collect()
            .await?;
        assert_eq!(steps.len(), 3);
        assert_eq!(steps[0].start(), open_end.start());
        let first = meta_data
            .loading_info(MultiBandGdalLoadingInfoQueryRectangle::new(
                SpatialPartition2D::new_unchecked((-180., 90.).into(), (180., -90.).into()),
                open_end,
                BandSelection::first(),
            ))
            .await?
            .try_next()
            .await?
            .expect("a first part");
        assert_eq!(first.time_steps().len(), 32);

        Ok(())
    }

    #[ge_context::test]
    async fn it_tells_the_footprints_of_a_dataset_like_its_files(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let (ctx, dataset_name) = add_multi_tile_dataset(&app_ctx, false, true).await?;
        let db = ctx.db();
        let dataset_id = db
            .resolve_dataset_name_to_id(&dataset_name)
            .await?
            .expect("the dataset exists");
        let meta_data = db
            .multi_band_gdal_meta_data(
                &DataId::Internal(InternalDataId {
                    dataset_id: dataset_id.into(),
                    r#type:
                        crate::api::model::datatypes::InternalDataIdTypeTag::InternalDataIdTypeTag,
                })
                .into(),
            )
            .await?;
        // 40 monthly steps in two parts, the tiles are in the last four months
        let query = geoengine_datatypes::primitives::QueryRectangle::new(
            SpatialPartition2D::new_unchecked((-180., 90.).into(), (180., -90.).into()),
            TimeInterval::new(
                geoengine_datatypes::primitives::TimeInstance::from_str("2022-01-01T00:00:00Z")
                    .unwrap(),
                geoengine_datatypes::primitives::TimeInstance::from_str("2025-05-01T00:00:00Z")
                    .unwrap(),
            )?,
            BandSelection::first(),
        );
        let sorted = |mut steps: Vec<geoengine_operators::source::StepFootprint>| {
            for step in &mut steps {
                step.areas.sort_by(|a, b| {
                    let key = |area: &SpatialPartition2D| {
                        let (ul, lr) = (area.upper_left(), area.lower_right());
                        [ul.x, ul.y, lr.x, lr.y]
                    };
                    key(a).partial_cmp(&key(b)).expect("finite coordinates")
                });
            }
            steps
        };

        let footprints: Vec<Vec<_>> = meta_data
            .footprints(
                query.clone(),
                geoengine_operators::engine::FootprintDetail::Areas,
            )
            .await?
            .try_collect()
            .await?;
        let of_files: Vec<Vec<_>> = meta_data
            .loading_info(
                MultiBandGdalLoadingInfoQueryRectangle::with_query_rectangle(
                    query,
                    geoengine_operators::source::LoadingInfoResolution::Native,
                ),
            )
            .await?
            .map_ok(|part| part.footprints(&[0]))
            .try_collect()
            .await?;

        assert_eq!(footprints.iter().map(Vec::len).collect::<Vec<_>>(), [32, 8]);
        let (footprints, of_files) = (sorted(footprints.concat()), sorted(of_files.concat()));
        assert!(footprints.iter().any(|step| !step.areas.is_empty()));
        assert_eq!(footprints, of_files);

        Ok(())
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_answers_multiband_time_queries(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let (ctx, dataset_name) = add_multi_tile_dataset(&app_ctx, false, false).await?;

        let operator = MultiBandGdalSource {
            r#type: Default::default(),
            params: GdalSourceParameters {
                data: dataset_name.into(),
            },
        };

        let execution_context = ctx.execution_context()?;

        let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

        let initialized = OperatorsMultiBandGdalSource::try_from(operator.clone())
            .unwrap()
            .typed()
            .initialize(processing_graph_operator_path_root, &execution_context)
            .await?;

        let processor = initialized.query_processor()?;

        let query_ctx = ctx.query_context(ProcessingGraphId::new(), ComputationId::new())?;

        let processor = processor.get_u16().unwrap();

        let time_stream = processor
            .time_query(
                TimeInterval::new(
                    geoengine_datatypes::primitives::TimeInstance::from_str("2024-12-01T00:00:00Z")
                        .unwrap(),
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-05-15T00:00:00Z")
                        .unwrap(),
                )
                .unwrap(),
                &query_ctx,
            )
            .await?;

        let times: Vec<TimeInterval> = time_stream.try_collect().await?;

        assert_eq!(
            times,
            vec![
                TimeInterval::new(
                    geoengine_datatypes::primitives::TimeInstance::MIN,
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                        .unwrap(),
                )
                .unwrap(),
                TimeInterval::new(
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-01-01T00:00:00Z")
                        .unwrap(),
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-02-01T00:00:00Z")
                        .unwrap(),
                )
                .unwrap(),
                TimeInterval::new(
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-02-01T00:00:00Z")
                        .unwrap(),
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-03-01T00:00:00Z")
                        .unwrap(),
                )
                .unwrap(),
                TimeInterval::new(
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-03-01T00:00:00Z")
                        .unwrap(),
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-04-01T00:00:00Z")
                        .unwrap(),
                )
                .unwrap(),
                TimeInterval::new(
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-04-01T00:00:00Z")
                        .unwrap(),
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-05-01T00:00:00Z")
                        .unwrap(),
                )
                .unwrap(),
                TimeInterval::new(
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-05-01T00:00:00Z")
                        .unwrap(),
                    geoengine_datatypes::primitives::TimeInstance::MAX
                )
                .unwrap()
            ]
        );

        Ok(())
    }

    #[ge_context::test]
    async fn it_loads_time_gap_in_multi_band_multi_file_mosaics(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let (ctx, dataset_name) = add_multi_tile_dataset(&app_ctx, false, false).await?;

        let operator = MultiBandGdalSource {
            r#type: Default::default(),
            params: GdalSourceParameters {
                data: dataset_name.into(),
            },
        };

        let execution_context = ctx.execution_context()?;

        let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

        let initialized = OperatorsMultiBandGdalSource::try_from(operator.clone())
            .unwrap()
            .typed()
            .initialize(processing_graph_operator_path_root, &execution_context)
            .await?;

        let processor = initialized.query_processor()?;

        let query_ctx = ctx.query_context(ProcessingGraphId::new(), ComputationId::new())?;

        let times = processor
            .get_u16()
            .unwrap()
            .time_query(
                TimeInterval::new(
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-03-01T00:00:00Z")
                        .unwrap(),
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-04-01T00:00:00Z")
                        .unwrap(),
                )
                .unwrap(),
                &query_ctx,
            )
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await?;

        assert_eq!(
            times,
            vec![
                TimeInterval::new(
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-03-01T00:00:00Z")
                        .unwrap(),
                    geoengine_datatypes::primitives::TimeInstance::from_str("2025-04-01T00:00:00Z")
                        .unwrap(),
                )
                .unwrap(),
            ]
        );

        Ok(())
    }
    /// One MD dataset row, declared the way an importer declares it. Constants are transcribed
    /// from the fixture manifest in `test_data/md/generate_md_fixtures.py`.
    struct MdRow {
        path: &'static str,
        array_name: &'static str,
        group: Option<&'static str>,
        band: u32,
        /// position of this file in the concatenated z axis of `band`
        z_index: i64,
        /// first slice of this file in the dataset's global z axis
        z_start: usize,
        slices: usize,
        axis_mapping: Vec<MdAxisMapping>,
    }

    impl MdRow {
        /// A row of the 8x8 `time_series` grid: edges lon 0..240 (30 degree pixels),
        /// lat 0..-8, daily slices from 2000-01-01.
        fn of(path: &'static str, array_name: &'static str, z_start: usize, slices: usize) -> Self {
            Self {
                path,
                array_name,
                group: None,
                band: 0,
                z_index: 0,
                z_start,
                slices,
                axis_mapping: vec![MdAxisMapping::Time, MdAxisMapping::Y, MdAxisMapping::X],
            }
        }
    }

    /// The presented footprint of the 8x8 / 30 degree fixture grid: pixel edges 0..240 and
    /// 0..-8, so the box spans lon 0..240 and lat -8..0. No wrap, so the presented transform
    /// is the stored one.
    fn grid_8x8_spatial_bounds() -> SpatialPartition2D {
        let grid = geoengine_datatypes::raster::GridBoundingBox2D::new_unchecked([0, 0], [7, 7]);
        geoengine_datatypes::raster::GeoTransform::new_unchecked((0.0, 0.0).into(), 30.0, -1.0)
            .grid_to_spatial_bounds(&grid)
    }

    /// A regular daily axis over `steps`.
    fn daily_descriptor(
        steps: &[geoengine_datatypes::primitives::TimeInterval],
    ) -> geoengine_operators::engine::TimeDescriptor {
        geoengine_operators::engine::TimeDescriptor::new_regular(
            Some(
                geoengine_datatypes::primitives::TimeInterval::new_unchecked(
                    steps[0].start(),
                    steps[steps.len() - 1].end(),
                ),
            ),
            steps[0].start(),
            geoengine_datatypes::primitives::TimeStep::days(1).expect("one day is a valid step"),
        )
    }

    fn api_band(name: &str) -> RasterBandDescriptor {
        RasterBandDescriptor {
            name: name.to_owned(),
            measurement: geoengine_datatypes::primitives::Measurement::Unitless.into(),
        }
    }

    const MD_DAY: i64 = 86_400_000;
    const MD_EPOCH_2000: i64 = 946_684_800_000;

    /// The rows plus the `GdalMdMetaData` that describes them, as a caller would post them to
    /// the `test_data` volume: the paths are relative to its root.
    #[allow(clippy::too_many_lines)]
    fn md_dataset_meta(
        rows: &[MdRow],
        bands: Vec<RasterBandDescriptor>,
    ) -> (
        geoengine_operators::source::GdalMdMetaData,
        Vec<AddDatasetMdTile>,
    ) {
        let total = rows.iter().map(|r| r.z_start + r.slices).max().unwrap();
        let time_steps: Vec<TimeInterval> = (0..total)
            .map(|i| {
                TimeInterval::new_unchecked(
                    MD_EPOCH_2000 + i as i64 * MD_DAY,
                    MD_EPOCH_2000 + (i as i64 + 1) * MD_DAY,
                )
            })
            .collect();

        let tiles =
            rows.iter()
                .map(|r| {
                    let file_steps = &time_steps[r.z_start..r.z_start + r.slices];
                    let params = GdalDatasetParameters {
                        file_path: r.path.into(),
                        rasterband_channel: 1,
                        geo_transform: GeoTransform {
                            origin_coordinate: Coordinate2D { x: 0.0, y: 0.0 },
                            x_pixel_size:
                                geoengine_datatypes::util::NonZeroFiniteF64::new_unchecked(30.0),
                            y_pixel_size:
                                geoengine_datatypes::util::NonZeroFiniteF64::new_unchecked(-1.0),
                        },
                        width: 8,
                        height: 8,
                        file_not_found_handling: FileNotFoundHandling::NoData,
                        no_data_value: Some(-9999.0),
                        properties_mapping: None,
                        gdal_open_options: None,
                        gdal_config_options: None,
                        allow_alphaband_as_mask: false,
                    };
                    let bounds = grid_8x8_spatial_bounds();
                    AddDatasetMdTile {
                        spatial_partition: bounds.into(),
                        band: r.band,
                        z_index: r.z_index,
                        array_name: r.array_name.to_owned(),
                        array_group: r.group.map(str::to_string),
                        time_steps: file_steps.iter().map(|&iv| iv.into()).collect(),
                        params,
                    }
                })
                .collect::<Vec<_>>();

        let variables = bands
            .iter()
            .enumerate()
            .map(|(band, b)| geoengine_operators::source::MdVariable {
                name: b.name.clone(),
                axis_mapping: rows
                    .iter()
                    .find(|r| r.band == band as u32)
                    .map_or_else(
                        || vec![MdAxisMapping::Time, MdAxisMapping::Y, MdAxisMapping::X],
                        |r| r.axis_mapping.clone(),
                    )
                    .into_iter()
                    .map(Into::into)
                    .collect(),
            })
            .collect::<Vec<_>>();

        // the operators descriptor, so `GdalMdMetaData` takes it directly
        let result_descriptor = geoengine_operators::engine::RasterResultDescriptor::new(
            geoengine_datatypes::raster::RasterDataType::F32,
            geoengine_datatypes::spatial_reference::SpatialReference::epsg_4326().into(),
            daily_descriptor(&time_steps),
            geoengine_operators::engine::SpatialGridDescriptor::source_from_parts(
                geoengine_datatypes::raster::GeoTransform::new_unchecked(
                    (0.0, 0.0).into(),
                    30.0,
                    -1.0,
                ),
                geoengine_datatypes::raster::GridBoundingBox2D::new_unchecked([0, 0], [7, 7]),
            ),
            geoengine_operators::engine::RasterBandDescriptors::new(
                bands
                    .into_iter()
                    .map(|b| {
                        geoengine_operators::engine::RasterBandDescriptor::new(
                            b.name,
                            b.measurement.into(),
                        )
                    })
                    .collect(),
            )
            .unwrap(),
        );

        (
            geoengine_operators::source::GdalMdMetaData {
                result_descriptor,
                variables,
                presentation: MdPresentation::Raw,
                cache_ttl: None,
            },
            tiles,
        )
    }

    /// The MD provider of a stored dataset, as the operator asks for it.
    type MdProvider = Box<
        dyn MetaData<
                MdLoadingInfo,
                geoengine_operators::engine::RasterResultDescriptor,
                geoengine_operators::source::MdLoadingInfoQueryRectangle,
            >,
    >;

    /// The MD provider of a stored dataset.
    async fn md_provider(
        db: &PostgresDb<NoTls>,
        dataset_id: geoengine_datatypes::dataset::DatasetId,
    ) -> Result<MdProvider> {
        let provider = db
            .meta_data(
                &DataId::Internal(InternalDataId {
                    dataset_id: dataset_id.into(),
                    r#type:
                        crate::api::model::datatypes::InternalDataIdTypeTag::InternalDataIdTypeTag,
                })
                .into(),
            )
            .await?;
        Ok(provider)
    }

    /// A loading-info query that also loads the files.
    fn md_query(
        query_rectangle: RasterQueryRectangle,
    ) -> geoengine_operators::source::MdLoadingInfoQueryRectangle {
        geoengine_operators::source::MdLoadingInfoQueryRectangle {
            query_rectangle,
            fetch_files: true,
        }
    }

    /// The time steps over `time`, asked the way a time query asks: without files.
    async fn md_time_steps(provider: &MdProvider, time: TimeInterval) -> Result<Vec<TimeInterval>> {
        let loading_info = provider
            .loading_info(geoengine_operators::source::MdLoadingInfoQueryRectangle {
                query_rectangle: RasterQueryRectangle::new(
                    geoengine_datatypes::raster::GridBoundingBox2D::new_unchecked([0, 0], [7, 7]),
                    time,
                    BandSelection::first(),
                ),
                fetch_files: false,
            })
            .await?;
        assert!(
            loading_info.files().is_empty(),
            "a time-only query loads no files"
        );
        Ok(loading_info.time_steps().to_vec())
    }

    /// Stores `meta_data` as an MD dataset on the `test_data` volume plus its rows and returns
    /// the id.
    async fn add_md_dataset(
        db: &PostgresDb<NoTls>,
        display_name: &str,
        meta_data: geoengine_operators::source::GdalMdMetaData,
        tiles: Vec<AddDatasetMdTile>,
    ) -> Result<DatasetIdAndName> {
        let id_and_name = db
            .add_dataset(
                AddDataset {
                    name: None,
                    display_name: display_name.to_owned(),
                    description: display_name.to_owned(),
                    source_operator: "MultiDimensionalGdalSource".to_string(),
                    symbology: None,
                    provenance: None,
                    tags: None,
                }
                .into(),
                meta_data.into(),
                Some(DataPath::Volume(VolumeName("test_data".to_string()))),
            )
            .await?;

        db.add_md_dataset_tiles(id_and_name.id, tiles).await?;

        Ok(id_and_name)
    }

    /// Posts `meta_data` as an MD dataset on the `test_data` volume and returns its name.
    async fn post_md_dataset(
        app_ctx: &PostgresContext<NoTls>,
        session_id: SessionId,
        display_name: &str,
        meta_data: geoengine_operators::source::GdalMdMetaData,
    ) -> Result<DatasetName> {
        let res = send_md_dataset(app_ctx, session_id, display_name, meta_data).await?;
        let DatasetNameResponse { dataset_name } = read_body_json_as(res).await;
        Ok(dataset_name)
    }

    /// Posts `meta_data` as an MD dataset on the `test_data` volume and returns the response.
    async fn send_md_dataset(
        app_ctx: &PostgresContext<NoTls>,
        session_id: SessionId,
        display_name: &str,
        meta_data: geoengine_operators::source::GdalMdMetaData,
    ) -> Result<TestResponse> {
        let create = CreateDataset {
            data_path: DataPath::Volume(VolumeName("test_data".to_string())),
            definition: DatasetDefinition {
                properties: AddDataset {
                    name: None,
                    display_name: display_name.to_string(),
                    description: display_name.to_string(),
                    source_operator: "MultiDimensionalGdalSource".to_string(),
                    symbology: None,
                    provenance: None,
                    tags: None,
                },
                meta_data: crate::datasets::storage::MetaDataDefinition::from(meta_data).into(),
            },
        };
        let req = TestRequest::post()
            .uri("/dataset")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(&create)?);
        Ok(send_test_request(req, app_ctx.clone()).await)
    }

    /// Replaces the loading info of the MD dataset `dataset_name` by `meta_data`.
    async fn put_md_loading_info(
        app_ctx: &PostgresContext<NoTls>,
        session_id: SessionId,
        dataset_name: &DatasetName,
        meta_data: geoengine_operators::source::GdalMdMetaData,
    ) -> Result<TestResponse> {
        let meta_data: MetaDataDefinition =
            crate::datasets::storage::MetaDataDefinition::from(meta_data).into();
        let req = TestRequest::put()
            .uri(&format!("/dataset/{dataset_name}/loadingInfo"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(&meta_data)?);
        Ok(send_test_request(req, app_ctx.clone()).await)
    }

    /// Posts `tiles` to the MD dataset `dataset_name`.
    async fn post_md_tiles(
        app_ctx: &PostgresContext<NoTls>,
        session_id: SessionId,
        dataset_name: &DatasetName,
        tiles: &[AddDatasetMdTile],
    ) -> Result<TestResponse> {
        let req = TestRequest::post()
            .uri(&format!("/dataset/{dataset_name}/mdTiles"))
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .append_header((header::CONTENT_TYPE, "application/json"))
            .set_payload(serde_json::to_string(tiles)?);
        Ok(send_test_request(req, app_ctx.clone()).await)
    }

    /// The MD loading info's time axis must come from the files' *per-slice* intervals, not
    /// from one interval per stored row. A stored row spans a whole file (365 daily slices
    /// for a year of CMIP6), so deriving the axis from row times collapses it to one step
    /// per file and every query then reads the wrong slice. The gap rows make it
    /// observable: `split_a` covers t 0..4, `gap_b` covers t 8..12, t 4..8 is absent.
    /// Fixture values are exact integers in f32
    #[allow(clippy::float_cmp)]
    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_reads_md_tiles_across_a_gap_in_the_file_sequence(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let (meta_data, tiles) = md_dataset_meta(&gap_rows(), vec![api_band("temperature")]);

        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let dataset_name = post_md_dataset(&app_ctx, session.id(), "md gap", meta_data).await?;

        // two rows: one per file, z_index 0 and 1
        assert_eq!(tiles.len(), 2);
        assert_eq!(tiles[0].z_index, 0);
        assert_eq!(tiles[1].z_index, 1);

        let res = post_md_tiles(&app_ctx, session.id(), &dataset_name, &tiles).await?;
        assert_eq!(
            res.status(),
            200,
            "response: {}",
            String::from_utf8_lossy(&read_body(res).await)
        );

        // query the whole series in one go: 4 + 1 gap step + 4 = 9 steps
        let operator = geoengine_operators::source::MultiDimensionalGdalSource {
            params: geoengine_operators::source::MultiDimensionalGdalSourceParameters::new(
                dataset_name.into(),
            ),
        };
        let execution_context = ctx.execution_context()?;
        let initialized = operator
            .typed()
            .initialize(
                ProcessingGraphOperatorPath::initialize_root(),
                &execution_context,
            )
            .await?;
        let processor = initialized.query_processor()?;
        let query_ctx = ctx.query_context(ProcessingGraphId::new(), ComputationId::new())?;

        let tiling_grid = processor
            .result_descriptor()
            .spatial_grid_descriptor()
            .tiling_grid_definition(execution_context.tiling_specification());
        let query_grid = tiling_grid
            .tiling_spatial_grid_definition()
            .spatial_bounds_to_compatible_spatial_grid(SpatialPartition2D::new_unchecked(
                (0., 0.).into(),
                (240., -8.).into(),
            ));

        // 2000-01-01 .. 2000-01-13 covers t 0..12, i.e. both files plus the hole
        let query_rect = RasterQueryRectangle::new(
            query_grid.grid_bounds(),
            TimeInterval::new(
                geoengine_datatypes::primitives::TimeInstance::from_str("2000-01-01T00:00:00Z")
                    .unwrap(),
                geoengine_datatypes::primitives::TimeInstance::from_str("2000-01-13T00:00:00Z")
                    .unwrap(),
            )
            .unwrap(),
            BandSelection::first(),
        );

        let tiles = processor
            .get_f32()
            .unwrap()
            .query(query_rect, &query_ctx)
            .await
            .unwrap()
            .try_collect::<Vec<_>>()
            .await?;

        // The query asks for 13 days but only 8 are covered, so the axis is
        // [t0..t3] [gap t4..t8] [t8..t11] - 9 steps, one tile each. The uncovered tail past
        // the last slice is not represented as a step of its own.
        let mut daily = tiles;
        daily.sort_by_key(|t| t.time.start());

        let is_empty = |t: &geoengine_datatypes::raster::RasterTile2D<f32>| {
            matches!(
                t.grid_array,
                geoengine_datatypes::raster::GridOrEmpty::Empty(_)
            )
        };
        let first_value = |t: &geoengine_datatypes::raster::RasterTile2D<f32>| match &t.grid_array {
            geoengine_datatypes::raster::GridOrEmpty::Grid(g) => g.inner_grid.data[0],
            geoengine_datatypes::raster::GridOrEmpty::Empty(_) => f32::NAN,
        };

        assert_eq!(daily.len(), 9, "got {} steps", daily.len());

        // before the gap: one tile per day, each stamped with its own date
        for (i, tile) in daily.iter().enumerate().take(4) {
            assert_eq!(
                tile.time.start().inner(),
                946_684_800_000 + i64::try_from(i).unwrap() * 86_400_000,
                "step {i} must carry its own timestamp"
            );
            assert_eq!(first_value(tile), i as f32 * 1000.0);
        }

        // t 4..8 is absent from the data: one gap interval, and its tile must be empty
        assert_eq!(
            daily[4].time.start().inner(),
            946_684_800_000 + 4 * 86_400_000
        );
        assert!(is_empty(&daily[4]), "the gap step must be an empty tile");

        // after the gap: file b's slices, NOT a repeat of file a's. A z_start taken from a
        // running slice count would put t=8..12 at indices 4..8 and hand back t=3 here.
        assert_eq!(
            daily[5].time.start().inner(),
            946_684_800_000 + 8 * 86_400_000
        );
        assert_eq!(first_value(&daily[5]), 8_000.0);
        assert_eq!(first_value(&daily[8]), 11_000.0);

        Ok(())
    }

    /// `gap_a` (== `time_series_split_a.nc`) covers z 0..4 and `gap_b` covers 8..12, so z 4..8
    /// is a hole the read path and the time axis have to gap-fill.
    fn gap_rows() -> Vec<MdRow> {
        vec![
            MdRow {
                z_index: 0,
                ..MdRow::of("md/time_series_split_a.nc", "temperature", 0, 4)
            },
            MdRow {
                z_index: 1,
                ..MdRow::of("md/time_series_gap_b.nc", "temperature", 8, 4)
            },
        ]
    }

    /// A time-only loading info (`fetch_files: false`) must answer the same gap-filled axis
    /// as one with files, without loading the file rows: an axis derived from stored *row*
    /// times would collapse to one step per file.
    #[ge_context::test]
    async fn it_answers_the_md_time_axis_without_a_bbox(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session);
        let db = ctx.db();

        let (meta_data, tiles) = md_dataset_meta(&gap_rows(), vec![api_band("temperature")]);
        let id_and_name = add_md_dataset(&db, "md time axis", meta_data, tiles).await?;
        let provider = md_provider(&db, id_and_name.id).await?;

        // 2000-01-01 .. 2000-01-13 spans t 0..12: 4 covered + 1 gap + 4 covered = 9 steps
        let axis = md_time_steps(
            &provider,
            TimeInterval::new_unchecked(
                TimeInstance::from_str("2000-01-01T00:00:00Z").unwrap(),
                TimeInstance::from_str("2000-01-13T00:00:00Z").unwrap(),
            ),
        )
        .await?;

        assert_eq!(axis.len(), 9);
        assert_eq!(axis[0].start().inner(), 946_684_800_000);
        // the gap step starts where file a stopped, and file b resumes after it
        assert_eq!(axis[4].start().inner(), 946_684_800_000 + 4 * 86_400_000);
        assert_eq!(axis[5].start().inner(), 946_684_800_000 + 8 * 86_400_000);

        let with_files = provider
            .loading_info(md_query(RasterQueryRectangle::new(
                geoengine_datatypes::raster::GridBoundingBox2D::new_unchecked([0, 0], [7, 7]),
                TimeInterval::new_unchecked(
                    TimeInstance::from_str("2000-01-01T00:00:00Z").unwrap(),
                    TimeInstance::from_str("2000-01-13T00:00:00Z").unwrap(),
                ),
                BandSelection::first(),
            )))
            .await?;
        assert_ne!(with_files.files(), []);
        assert_eq!(with_files.time_steps(), axis.as_slice());

        // a window inside a file reads only that file's steps it touches
        let day = |d: u32| TimeInstance::from_str(&format!("2000-01-{d:02}T00:00:00Z")).unwrap();
        assert_eq!(
            md_time_steps(&provider, TimeInterval::new_unchecked(day(2), day(3))).await?,
            vec![axis[1]]
        );
        // a window inside the gap reads no row at all, so its gap step is the window itself,
        // as in the multi-band time query
        assert_eq!(
            md_time_steps(&provider, TimeInterval::new_unchecked(day(6), day(7))).await?,
            vec![TimeInterval::new_unchecked(day(6), day(7))]
        );

        Ok(())
    }

    #[ge_context::test]
    async fn it_rejects_md_tiles_from_a_non_owner(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let (meta_data, tiles) = md_dataset_meta(&gap_rows(), vec![api_band("temperature")]);

        let admin_session = admin_login(&app_ctx).await;
        let dataset_name =
            post_md_dataset(&app_ctx, admin_session.id(), "md owner", meta_data).await?;

        // the anonymous role can read the dataset, but does not own it
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let res = post_md_tiles(&app_ctx, session.id(), &dataset_name, &tiles).await?;

        ProblemDetails::assert_detail_starts_with(
            res,
            403,
            "permission-denied",
            "Cannot load dataset for adding MD tiles",
        )
        .await;

        Ok(())
    }

    #[ge_context::test]
    async fn it_rejects_md_tiles_for_a_dataset_that_is_not_md(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let (_, tiles) = md_dataset_meta(&gap_rows(), vec![api_band("temperature")]);
        let (_, ndvi) = crate::util::tests::add_ndvi_to_datasets(&app_ctx).await;

        let session = admin_login(&app_ctx).await;
        let res = post_md_tiles(&app_ctx, session.id(), &ndvi.into(), &tiles).await?;

        ProblemDetails::assert(
            res,
            400,
            "dataset-is-not-md-gdal",
            "Cannot add MD tiles to dataset that is not an MultiDimensionalGdalSource",
        )
        .await;

        Ok(())
    }

    #[ge_context::test]
    async fn it_rejects_an_md_dataset_without_variables(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let (mut meta_data, _) = md_dataset_meta(&gap_rows(), vec![api_band("temperature")]);
        meta_data.variables.clear();

        let session = admin_login(&app_ctx).await;
        let res = send_md_dataset(&app_ctx, session.id(), "md empty", meta_data).await?;

        ProblemDetails::assert(
            res,
            400,
            "md-dataset-without-variables",
            "An MD dataset must declare at least one variable",
        )
        .await;

        Ok(())
    }

    #[ge_context::test]
    async fn it_rejects_md_variables_that_do_not_fit_the_bands(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let session = admin_login(&app_ctx).await;

        let (mut meta_data, _) = md_dataset_meta(&gap_rows(), vec![api_band("temperature")]);
        meta_data.variables.push(meta_data.variables[0].clone());
        let res = send_md_dataset(&app_ctx, session.id(), "md two variables", meta_data).await?;
        ProblemDetails::assert_detail_starts_with(
            res,
            400,
            "md-variable-count-mismatch",
            "An MD dataset needs one variable per band",
        )
        .await;

        let (mut meta_data, _) = md_dataset_meta(&gap_rows(), vec![api_band("temperature")]);
        meta_data.variables[0]
            .axis_mapping
            .retain(|axis| *axis != geoengine_operators::source::MdAxisMapping::X);
        let res = send_md_dataset(&app_ctx, session.id(), "md without x", meta_data).await?;
        ProblemDetails::assert_detail_starts_with(
            res,
            400,
            "md-variable-axis-mapping-invalid",
            "MD variable 'temperature' has an invalid axis mapping",
        )
        .await;

        Ok(())
    }

    /// The presentation computes with plain floats, so what it starts from must be finite.
    #[test]
    fn it_rejects_an_md_grid_that_is_out_of_range() {
        // JSON cannot carry a non-finite origin ..
        for x in ["NaN", "Infinity", "1e999", "null"] {
            let origin = format!(r#"{{"x": {x}, "y": 0.0}}"#);
            assert!(serde_json::from_str::<Coordinate2D>(&origin).is_err());
        }

        // .. but finite numbers can overflow: the north edge of a south-up grid is origin + height
        // pixels, the west edge of a wrapped one divides by the pixel size
        let validate_grid = |x_pixel_size, y_pixel_size, max_idx, presentation| {
            let (mut md, _) = md_dataset_meta(&gap_rows(), vec![api_band("temperature")]);
            md.result_descriptor.spatial_grid =
                geoengine_operators::engine::SpatialGridDescriptor::source_from_parts(
                    geoengine_datatypes::raster::GeoTransform::new_unchecked(
                        (0.0, 0.0).into(),
                        x_pixel_size,
                        y_pixel_size,
                    ),
                    geoengine_datatypes::raster::GridBoundingBox2D::new_unchecked([0, 0], max_idx),
                );
            md.presentation = presentation;
            validate_md_meta_data(&md.into())
        };
        let validate = |x_pixel_size, y_pixel_size, presentation| {
            validate_grid(x_pixel_size, y_pixel_size, [7, 7], presentation)
        };
        assert!(validate(1.0, 1.0, MdPresentation::Raw).is_ok());
        assert!(validate(1.0, 1.0, MdPresentation::Wrap180).is_ok());
        for result in [
            validate(1.0, 1e308, MdPresentation::Raw),
            validate(1e-308, 1.0, MdPresentation::Wrap180),
        ] {
            assert!(matches!(result, Err(CreateDatasetError::MdGridOutOfRange)));
        }

        // .. and so can the integers of the grid bounds, in either axis
        let limit = MAX_MD_GRID_INDEX as isize;
        assert!(validate_grid(1.0, 1.0, [limit, limit], MdPresentation::Raw).is_ok());
        for max_idx in [[isize::MAX, 7], [7, isize::MAX], [limit + 1, 7]] {
            let result = validate_grid(1.0, 1.0, max_idx, MdPresentation::Raw);
            assert!(matches!(result, Err(CreateDatasetError::MdGridOutOfRange)));
        }
    }

    /// Two variables of one name, or only one of two with a time axis, fail every query, so they
    /// are rejected when the dataset is created or its loading info is updated.
    #[ge_context::test]
    async fn it_rejects_md_variables_that_cannot_be_queried_together(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let session = admin_login(&app_ctx).await;
        let bands = || vec![api_band("temperature"), api_band("precipitation")];
        let detail = "The variables of the MD dataset cannot be queried together";

        let (valid, _) = md_dataset_meta(&gap_rows(), bands());
        let mut same_name = valid.clone();
        same_name.variables[1].name = "temperature".to_owned();
        let mut mixed_time = valid.clone();
        mixed_time.variables[1].axis_mapping[0] =
            geoengine_operators::source::MdAxisMapping::Fixed { index: 0 };

        let dataset_name = post_md_dataset(&app_ctx, session.id(), "md variables", valid).await?;

        for (invalid, cause) in [
            (
                same_name,
                "The variable name 'temperature' is used more than once",
            ),
            (
                mixed_time,
                "Some variables have a time axis and some have none, but all variables must share one time axis",
            ),
        ] {
            let res =
                send_md_dataset(&app_ctx, session.id(), "md invalid", invalid.clone()).await?;
            ProblemDetails::assert_with_causes(res, 400, "md-variables-invalid", detail, &[cause])
                .await;

            let res = put_md_loading_info(&app_ctx, session.id(), &dataset_name, invalid).await?;
            ProblemDetails::assert_with_causes(res, 400, "md-variables-invalid", detail, &[cause])
                .await;
        }

        Ok(())
    }

    /// A dataset's `cache_ttl` must survive the round trip through the database and reach
    /// the loading info, mirroring `MultiBandGdalSource`. A dataset without one must fall
    /// back to the caller's context default instead of a frozen hint.
    #[ge_context::test]
    async fn it_carries_a_dataset_cache_ttl_onto_md_tiles(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session);
        let db = ctx.db();

        for (label, cache_ttl) in [("with ttl", Some(1234_u32)), ("without ttl", None)] {
            let (mut meta_data, tiles) = md_dataset_meta(
                &[MdRow::of("md/time_series_split_a.nc", "temperature", 0, 4)],
                vec![api_band("temperature")],
            );
            meta_data.cache_ttl =
                cache_ttl.map(geoengine_datatypes::primitives::CacheTtlSeconds::new);

            let id_and_name =
                add_md_dataset(&db, &format!("md ttl {label}"), meta_data, tiles).await?;
            let provider = md_provider(&db, id_and_name.id).await?;

            let loading_info = provider
                .loading_info(md_query(RasterQueryRectangle::new(
                    geoengine_datatypes::raster::GridBoundingBox2D::new_unchecked([0, 0], [7, 7]),
                    TimeInterval::new_unchecked(
                        TimeInstance::from_str("2000-01-01T00:00:00Z").unwrap(),
                        TimeInstance::from_str("2000-01-05T00:00:00Z").unwrap(),
                    ),
                    BandSelection::first(),
                )))
                .await?;
            assert!(
                !loading_info.files().is_empty(),
                "a dataset {label} must match its stored rows"
            );

            // a `CacheHint` embeds its own creation time, so compare the expiry the TTL
            // yields rather than two hints built microseconds apart
            let context_ttl = geoengine_datatypes::primitives::CacheTtlSeconds::new(7);
            let expected_ttl = cache_ttl.map_or(context_ttl, |secs| {
                geoengine_datatypes::primitives::CacheTtlSeconds::new(secs)
            });
            let expires_in = loading_info
                .cache_hint(context_ttl)
                .expires()
                .seconds_to_expiration();
            let expected_in = expected_ttl.seconds();
            assert!(
                expires_in.abs_diff(expected_in) <= 2,
                "a dataset {label} cached for {expires_in}s, expected ~{expected_in}s"
            );
        }

        Ok(())
    }

    /// Deleting a dataset removes its MD rows; nothing else ever would.
    #[ge_context::test]
    async fn it_deletes_md_tiles_with_their_dataset(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let (meta_data, tiles) = md_dataset_meta(
            &[MdRow::of("md/time_series.nc", "temperature", 0, 8)],
            vec![api_band("temperature")],
        );

        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session);
        let db = ctx.db();

        let id_and_name = add_md_dataset(&db, "md delete", meta_data, tiles).await?;

        let count = || async {
            let conn = db.conn_pool.get().await?;
            let row = conn
                .query_one(
                    "SELECT count(*) FROM dataset_md_tiles WHERE dataset_id = $1",
                    &[&id_and_name.id],
                )
                .await?;
            Result::<i64>::Ok(row.get(0))
        };

        assert_eq!(count().await?, 1);
        db.delete_dataset(id_and_name.id).await?;
        assert_eq!(count().await?, 0);

        Ok(())
    }

    #[ge_context::test]
    async fn it_rejects_duplicate_md_tiles(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let (meta_data, tiles) = md_dataset_meta(
            &[MdRow::of("md/time_series.nc", "temperature", 0, 8)],
            vec![api_band("temperature")],
        );

        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session);
        let db = ctx.db();

        // within one batch
        let doubled = [tiles.clone(), tiles.clone()].concat();
        assert!(matches!(
            add_md_dataset(&db, "md duplicate batch", meta_data.clone(), doubled).await,
            Err(crate::error::Error::DuplicateMdTiles { .. })
        ));

        // against an existing row, even at another z index
        let id_and_name = add_md_dataset(&db, "md duplicate row", meta_data, tiles.clone()).await?;
        let mut again = tiles[0].clone();
        again.z_index += 1;
        assert!(matches!(
            db.add_md_dataset_tiles(id_and_name.id, vec![again]).await,
            Err(crate::error::Error::DuplicateMdTiles { .. })
        ));

        Ok(())
    }

    /// Where files of a band overlap, the one with the higher `z_index` wins, also if it starts
    /// earlier; two overlapping files with the same `z_index` have no winner and are rejected.
    #[ge_context::test]
    async fn it_orders_overlapping_md_files_by_z_index(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let row = |path, z_start, z_index| MdRow {
            z_index,
            ..MdRow::of(path, "temperature", z_start, 4)
        };
        let (meta_data, tiles) = md_dataset_meta(
            &[
                row("md/time_series_split_a.nc", 0, 10),
                row("md/time_series_split_b.nc", 2, 0),
            ],
            vec![api_band("temperature")],
        );

        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session);
        let db = ctx.db();

        let mut same_z_index = tiles.clone();
        same_z_index[0].z_index = 0;
        assert!(matches!(
            add_md_dataset(&db, "md same z index", meta_data.clone(), same_z_index).await,
            Err(crate::error::Error::DatasetTileZIndexConflict { .. })
        ));

        let id_and_name = add_md_dataset(&db, "md overlap", meta_data, tiles).await?;
        let loading_info = md_provider(&db, id_and_name.id)
            .await?
            .loading_info(md_query(RasterQueryRectangle::new(
                geoengine_datatypes::raster::GridBoundingBox2D::new_unchecked([0, 0], [7, 7]),
                TimeInterval::new_unchecked(MD_EPOCH_2000, MD_EPOCH_2000 + 6 * MD_DAY),
                BandSelection::first(),
            )))
            .await?;

        let slices = loading_info.z_slices(&[2], 0);
        let painted: Vec<_> = slices[0]
            .reads
            .iter()
            .map(|read| loading_info.files()[read.file_idx].params.file_path.clone())
            .collect();
        assert_eq!(painted.len(), 2);
        assert!(
            painted[1].ends_with("time_series_split_a.nc"),
            "the file with the higher z_index must be painted last: {painted:?}"
        );

        Ok(())
    }

    /// All files of a dataset share one time axis, so a file with one step over two days cannot
    /// join daily files: every query over them would fail.
    #[ge_context::test]
    async fn it_rejects_md_time_steps_that_overlap_unequal_ones(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let (meta_data, tiles) = md_dataset_meta(
            &[MdRow::of("md/time_series_split_a.nc", "temperature", 0, 4)],
            vec![api_band("temperature")],
        );
        let mut two_days = tiles[0].clone();
        two_days.params.file_path = "md/time_series_split_b.nc".into();
        two_days.z_index = 1;
        two_days.time_steps[0].end = two_days.time_steps[1].end;
        two_days.time_steps.truncate(1);

        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session);
        let db = ctx.db();

        // within one batch
        let batch = vec![tiles[0].clone(), two_days.clone()];
        let error = add_md_dataset(&db, "md mixed batch", meta_data.clone(), batch)
            .await
            .unwrap_err();
        assert!(
            matches!(error, crate::error::Error::MdTileTimeConflict { .. }),
            "{error:?}"
        );
        assert_eq!(error.kind(), ErrorKind::Conflict);

        // against an existing row
        let id_and_name = add_md_dataset(&db, "md mixed rows", meta_data, tiles).await?;
        assert!(matches!(
            db.add_md_dataset_tiles(id_and_name.id, vec![two_days.clone()])
                .await,
            Err(crate::error::Error::MdTileTimeConflict { .. })
        ));

        // it fits after the stored steps
        let four_days = geoengine_datatypes::primitives::TimeStep::days(4).unwrap();
        let time: TimeInterval = two_days.time_steps[0].into();
        two_days.time_steps[0] = (time + four_days)?.into();
        db.add_md_dataset_tiles(id_and_name.id, vec![two_days])
            .await?;

        Ok(())
    }

    /// Variables need not have the same files: here `precipitation` lacks the middle file.
    /// The axis must still be the union over all bands, whichever bands a query selects. An
    /// axis built from one band would hold a single gap step for days 5..9, and
    /// `temperature`'s middle file - placed by its first slice - would spill its four slices
    /// onto days 9..13 and return the wrong days' data.
    #[ge_context::test]
    async fn it_builds_the_md_time_axis_from_all_bands(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let row = |band, z_index, path, z_start| MdRow {
            band,
            z_index,
            ..MdRow::of(path, "temperature", z_start, 4)
        };
        let (meta_data, tiles) = md_dataset_meta(
            &[
                row(0, 0, "md/time_series_split_a.nc", 0),
                row(0, 1, "md/time_series_split_b.nc", 4),
                row(0, 2, "md/time_series_gap_b.nc", 8),
                row(1, 0, "md/time_series_split_a.nc", 0),
                row(1, 1, "md/time_series_gap_b.nc", 8),
            ],
            vec![api_band("temperature"), api_band("precipitation")],
        );

        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session);
        let db = ctx.db();

        let id_and_name = add_md_dataset(&db, "md uneven bands", meta_data, tiles).await?;
        let provider = md_provider(&db, id_and_name.id).await?;

        let time = TimeInterval::new_unchecked(
            TimeInstance::from_str("2000-01-01T00:00:00Z").unwrap(),
            TimeInstance::from_str("2000-01-13T00:00:00Z").unwrap(),
        );
        let query = |bands: Vec<u32>| {
            RasterQueryRectangle::new(
                geoengine_datatypes::raster::GridBoundingBox2D::new_unchecked([0, 0], [7, 7]),
                time,
                BandSelection::new(bands).unwrap(),
            )
        };

        let both = provider.loading_info(md_query(query(vec![0, 1]))).await?;
        assert_eq!(both.time_steps().len(), 12, "one step per day, no gap step");

        let middle = both
            .files()
            .iter()
            .find(|f| f.output_band == 0 && f.params.file_path.ends_with("time_series_split_b.nc"))
            .expect("temperature's middle file is loaded");
        assert_eq!((middle.z_start, middle.z_end), (4, 8));

        // the same axis whichever bands are selected, and for a plain time query
        let precipitation_only = provider.loading_info(md_query(query(vec![1]))).await?;
        assert_eq!(precipitation_only.time_steps(), both.time_steps());
        let axis = md_time_steps(&provider, time).await?;
        assert_eq!(axis.as_slice(), both.time_steps());

        Ok(())
    }

    /// A band dimension is declared as one variable per fixed index, each its own output band.
    /// A `band = ANY(...)` filter must pick the requested variable's row: if it matched
    /// nothing, a request for band 2 would silently come back as an empty tile instead of data.
    #[ge_context::test]
    async fn it_reads_md_fixed_axis_rows_for_the_requested_band(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        // `bands.nc` holds one `(band, y, x)` array; each variable pins one index of the band
        // dimension, so every variable is a single-slice file on its own output band
        let rows: Vec<MdRow> = (0..4)
            .map(|band| MdRow {
                band,
                axis_mapping: vec![
                    MdAxisMapping::Fixed {
                        index: u64::from(band),
                    },
                    MdAxisMapping::Y,
                    MdAxisMapping::X,
                ],
                ..MdRow::of("md/bands.nc", "reflectance", 0, 1)
            })
            .collect();
        let (meta_data, tiles) = md_dataset_meta(
            &rows,
            (0..4).map(|b| api_band(&format!("band {b}"))).collect(),
        );
        assert_eq!(tiles.len(), 4);

        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session);
        let db = ctx.db();

        let id_and_name = add_md_dataset(&db, "md bands", meta_data, tiles).await?;
        let provider = md_provider(&db, id_and_name.id).await?;

        let loading_info = provider
            .loading_info(md_query(RasterQueryRectangle::new(
                geoengine_datatypes::raster::GridBoundingBox2D::new_unchecked([0, 0], [7, 7]),
                TimeInterval::new_unchecked(
                    TimeInstance::from_str("2000-01-01T00:00:00Z").unwrap(),
                    TimeInstance::from_str("2000-01-02T00:00:00Z").unwrap(),
                ),
                BandSelection::new_single(2),
            )))
            .await?;

        assert_eq!(loading_info.time_steps().len(), 1);
        assert_eq!(
            loading_info
                .variable_of(&loading_info.files()[0])
                .axis_mapping,
            vec![
                geoengine_operators::source::MdAxisMapping::Fixed { index: 2 },
                geoengine_operators::source::MdAxisMapping::Y,
                geoengine_operators::source::MdAxisMapping::X,
            ],
        );

        // band 2 must be read from its own row, not come back as a gap
        let slices = loading_info.z_slices(&[0], 2);
        assert_eq!(slices.len(), 1);
        assert!(
            !slices[0].reads.is_empty(),
            "band 2 must be read, not a gap"
        );

        Ok(())
    }

    /// `tile` as an external row: a bare URL is external data, the fixture's path is not.
    fn external_md_tile(tile: &AddDatasetMdTile) -> AddDatasetMdTile {
        let mut tile = tile.clone();
        tile.params.file_path = "/vsicurl/https://example.invalid/variables.nc".into();
        tile
    }

    /// Validates `tile` as an external row of `md`.
    fn validate_external_md_tile(
        tile: &AddDatasetMdTile,
        presentation: MdPresentation,
        md: &geoengine_operators::source::GdalMdMetaData,
    ) -> Result<PathBuf, AddDatasetMdTilesError> {
        validate_md_tile(
            tile,
            presentation,
            &md.variables,
            &DataPath::External,
            std::path::Path::new(""),
            &md.result_descriptor,
        )
    }

    #[test]
    fn it_rejects_an_md_tile_without_time_steps() {
        let (md, tiles) = md_dataset_meta(
            &[MdRow::of("md/time_series.nc", "temperature", 0, 8)],
            vec![api_band("temperature")],
        );
        let mut tile = external_md_tile(&tiles[0]);
        tile.time_steps.clear();

        assert!(matches!(
            validate_external_md_tile(&tile, MdPresentation::Raw, &md),
            Err(AddDatasetMdTilesError::MdTileMissingTimeSteps { .. })
        ));
    }

    /// A tile path must not leave its volume or upload, even when the target exists.
    #[test]
    fn it_rejects_tile_paths_that_leave_the_data_path() {
        let volume = DataPath::Volume(VolumeName("test_data".to_string()));
        let base = test_data!("md").to_path_buf();
        let escaping = std::path::Path::new("../md/time_series.nc");
        assert!(base.join(escaping).exists());

        assert!(matches!(
            validate_tile_file_path(escaping, &volume, &base),
            Err(AddDatasetTilesError::TileFilePathNotRelative { .. })
        ));

        let (md, tiles) = md_dataset_meta(
            &[MdRow::of("md/time_series.nc", "temperature", 0, 8)],
            vec![api_band("temperature")],
        );
        let mut tile = tiles[0].clone();
        tile.params.file_path = escaping.into();
        assert!(matches!(
            validate_md_tile(
                &tile,
                MdPresentation::Raw,
                &md.variables,
                &volume,
                &base,
                &md.result_descriptor
            ),
            Err(AddDatasetMdTilesError::InvalidMdTileFile { .. })
        ));
    }

    /// Reads a tile's MD array header the way the handler does: in a GDAL worker.
    async fn md_tile_info(tile: &AddDatasetMdTile) -> Result<MdArrayInfo, AddDatasetMdTilesError> {
        let pool = geoengine_operators::source::GdalProcessPool::new(
            1,
            1,
            1,
            geoengine_operators::source::gdal_worker_process::DEFAULT_HEADER_CACHE_ENTRIES,
            geoengine_operators::source::gdal_worker_process::WorkerConfig::default(),
        );
        // rows are volume-relative; the worker opens the fixture itself
        let mut params: geoengine_operators::source::GdalDatasetParameters =
            tile.params.clone().into();
        params.file_path = test_data!(&tile.params.file_path).to_path_buf();
        read_md_tile_info(&GdalPoolReader::from(pool.get_gdal_worker()), tile, params).await
    }

    /// Reads the array `row` names, after `edit` changed the row, and checks the row against
    /// it, the way registration does.
    async fn check_md_row(
        row: MdRow,
        edit: impl FnOnce(&mut AddDatasetMdTile),
    ) -> Result<(), AddDatasetMdTilesError> {
        let (md, mut tiles) = md_dataset_meta(&[row], vec![api_band("band")]);
        let mut tile = tiles.remove(0);
        edit(&mut tile);
        let info = md_tile_info(&tile).await?;
        check_md_tile_against_array(
            &tile,
            &md.variables[0].axis_mapping,
            &info,
            &md.result_descriptor,
        )
    }

    /// Registration is the only place a wrong array name, axis mapping, slice count, grid,
    /// CRS or transform can be caught: past it, each is read as wrong data without an error.
    #[tokio::test]
    async fn it_checks_md_rows_against_their_arrays() {
        let series = || MdRow::of("md/time_series.nc", "temperature", 0, 8);
        let flat = |path| MdRow {
            axis_mapping: vec![MdAxisMapping::Y, MdAxisMapping::X],
            ..MdRow::of(path, "grid_2d", 0, 1)
        };

        assert!(check_md_row(series(), |_| {}).await.is_ok());
        // a `[Y, X]` variable has no z axis and is one slice
        assert!(check_md_row(flat("md/grid_2d.nc"), |_| {}).await.is_ok());

        // a missing array or group is an error of the request, not a panic or a server fault
        for edit in [
            (|t| t.array_name = "no_such_array".to_owned()) as fn(&mut AddDatasetMdTile),
            |t| t.array_group = Some("no_such_group".to_owned()),
        ] {
            let error = check_md_row(series(), edit).await.unwrap_err();
            assert!(
                matches!(error, AddDatasetMdTilesError::CannotOpenMdTileFile { .. }),
                "{error:?}"
            );
            assert_eq!(error.kind(), ErrorKind::InvalidInput, "{error:?}");
        }
        // the dataset declares F32, the file stores packed integers
        assert!(matches!(
            check_md_row(
                MdRow {
                    axis_mapping: vec![MdAxisMapping::Y, MdAxisMapping::X],
                    ..MdRow::of("md/packed.nc", "Band1", 0, 1)
                },
                |_| {}
            )
            .await,
            Err(AddDatasetMdTilesError::MdTileDataTypeMismatch {
                expected: geoengine_datatypes::raster::RasterDataType::F32,
                found: geoengine_datatypes::raster::RasterDataType::I16,
                ..
            })
        ));
        // every dimension needs exactly one valid role
        let short_mapping = MdRow {
            axis_mapping: vec![MdAxisMapping::Time, MdAxisMapping::Y],
            ..series()
        };
        assert!(matches!(
            check_md_row(short_mapping, |_| {}).await,
            Err(AddDatasetMdTilesError::MdTileAxisMappingInvalid { .. })
        ));
        assert!(matches!(
            check_md_row(series(), |t| {
                t.time_steps.pop();
            })
            .await,
            Err(AddDatasetMdTilesError::MdTileSliceCountMismatch {
                expected: 7,
                found: 8,
                ..
            })
        ));
        assert!(matches!(
            check_md_row(series(), |t| t.params.width = 7).await,
            Err(AddDatasetMdTilesError::MdTileArraySizeMismatch {
                declared: (7, 8),
                found: (8, 8),
                ..
            })
        ));
        // the file declares EPSG:32633, the dataset EPSG:4326
        assert!(matches!(
            check_md_row(MdRow::of("md/projected_crs.nc", "elevation", 0, 4), |_| {}).await,
            Err(AddDatasetMdTilesError::MdTileCrsMismatch { .. })
        ));
        // grid_2d's lon centres are 15, 45, ..; an origin at the first centre is half a pixel
        // off, and a Gaussian-like latitude axis has no affine transform at all
        assert!(matches!(
            check_md_row(flat("md/grid_2d.nc"), |t| {
                t.params.geo_transform.origin_coordinate.x += 15.0;
            })
            .await,
            Err(AddDatasetMdTilesError::MdTileCoordinateMismatch { axis, .. }) if axis == "X"
        ));
        assert!(matches!(
            check_md_row(flat("md/non_uniform_lat.nc"), |_| {}).await,
            Err(AddDatasetMdTilesError::MdTileCoordinateMismatch { axis, .. }) if axis == "Y"
        ));
    }

    /// Out-of-order steps derive an inverted file extent and a hole shifts every later slice, so
    /// both have to be rejected on every data path, before the file is opened.
    #[test]
    fn it_rejects_a_bad_axis_on_external_rows() {
        let (md, tiles) = md_dataset_meta(
            &[MdRow::of("md/variables.nc", "temperature", 0, 8)],
            vec![api_band("temperature")],
        );

        // reversed: the file extent is taken from the first and last step, so it would
        // describe the file as covering an inverted window
        let mut tile = external_md_tile(&tiles[0]);
        tile.time_steps.reverse();
        assert!(matches!(
            validate_external_md_tile(&tile, md.presentation, &md),
            Err(AddDatasetMdTilesError::MdTileTimeAxisHoles { .. }),
        ));

        // consecutive, but one step is inverted
        let mut tile = external_md_tile(&tiles[0]);
        let (start, end) = (tile.time_steps[1].start, tile.time_steps[1].end);
        tile.time_steps[1].start = end;
        tile.time_steps[1].end = start;
        tile.time_steps[0].end = end;
        tile.time_steps[2].start = start;
        assert!(matches!(
            validate_external_md_tile(&tile, md.presentation, &md),
            Err(AddDatasetMdTilesError::MdTileTimeAxisHoles { .. }),
        ));

        // the same instant twice: the second slice could never be read, a single one can
        let mut tile = external_md_tile(&tiles[0]);
        tile.time_steps.truncate(2);
        tile.time_steps[0].end = tile.time_steps[0].start;
        tile.time_steps[1] = tile.time_steps[0];
        assert!(matches!(
            validate_external_md_tile(&tile, md.presentation, &md),
            Err(AddDatasetMdTilesError::MdTileTimeAxisHoles { .. }),
        ));
        tile.time_steps.truncate(1);
        assert!(validate_external_md_tile(&tile, md.presentation, &md).is_ok());

        // ordered, but with a hole: the reader maps a global z index onto a slice by offset,
        // so the slice after the hole would be read as the hole's step
        let mut tile = external_md_tile(&tiles[0]);
        tile.time_steps.remove(3);
        assert!(matches!(
            validate_external_md_tile(&tile, md.presentation, &md),
            Err(AddDatasetMdTilesError::MdTileTimeAxisHoles { .. }),
        ));
    }

    /// A wrapped dataset is rejected at registration unless its grid can actually be shown at
    /// −180..180. The 8x8 fixture at 30° spans 240°, not 360°, so it is not wrappable - while
    /// the same row as a raw dataset is fine.
    #[test]
    fn it_rejects_a_wrapped_md_row_whose_grid_cannot_be_presented() {
        let (md, tiles) = md_dataset_meta(
            &[MdRow::of("md/variables.nc", "temperature", 0, 8)],
            vec![api_band("temperature")],
        );
        let tile = external_md_tile(&tiles[0]);

        assert!(matches!(
            validate_external_md_tile(&tile, MdPresentation::Wrap180, &md),
            Err(AddDatasetMdTilesError::MdTileUnpresentable { .. })
        ));
        assert!(validate_external_md_tile(&tile, MdPresentation::Raw, &md).is_ok());
    }

    /// A south-up declaration (origin at the bottom, positive y pixel size) is the same grid
    /// as its north-up normalisation, so both the descriptor and the file must be accepted.
    #[test]
    fn it_accepts_a_south_up_md_grid_declaration() {
        let (mut md, tiles) = md_dataset_meta(
            &[MdRow::of("md/variables.nc", "temperature", 0, 8)],
            vec![api_band("temperature")],
        );
        md.result_descriptor.spatial_grid =
            geoengine_operators::engine::SpatialGridDescriptor::source_from_parts(
                geoengine_datatypes::raster::GeoTransform::new_unchecked(
                    (0.0, -8.0).into(),
                    30.0,
                    1.0,
                ),
                geoengine_datatypes::raster::GridBoundingBox2D::new_unchecked([0, 0], [7, 7]),
            );
        let mut tile = external_md_tile(&tiles[0]);
        tile.params.geo_transform = GeoTransform {
            origin_coordinate: Coordinate2D { x: 0.0, y: -8.0 },
            x_pixel_size: geoengine_datatypes::util::NonZeroFiniteF64::new_unchecked(30.0),
            y_pixel_size: geoengine_datatypes::util::NonZeroFiniteF64::new_unchecked(1.0),
        };

        assert!(validate_external_md_tile(&tile, MdPresentation::Raw, &md).is_ok());
    }

    /// A wrapped dataset over `md/wrap_0_360_multitile.nc` and its one row, both in the
    /// file's own 0..360 grid.
    fn wrapped_md_dataset() -> (
        geoengine_operators::source::GdalMdMetaData,
        AddDatasetMdTile,
    ) {
        let time_steps: Vec<TimeInterval> = (0..2)
            .map(|i| {
                TimeInterval::new_unchecked(
                    MD_EPOCH_2000 + i * MD_DAY,
                    MD_EPOCH_2000 + (i + 1) * MD_DAY,
                )
            })
            .collect();

        // the file's own grid: 1440 quarter-degree columns from 0° to 360°, four rows from 1° down
        let raw_geo_transform = GeoTransform {
            origin_coordinate: Coordinate2D { x: 0.0, y: 1.0 },
            x_pixel_size: geoengine_datatypes::util::NonZeroFiniteF64::new_unchecked(0.25),
            y_pixel_size: geoengine_datatypes::util::NonZeroFiniteF64::new_unchecked(-0.25),
        };
        let raw_bounds = SpatialPartition2D::new_unchecked((0., 1.).into(), (360., 0.).into());

        let tile = AddDatasetMdTile {
            spatial_partition: raw_bounds.into(),
            band: 0,
            z_index: 0,
            array_name: "temperature".to_owned(),
            array_group: None,
            time_steps: time_steps.iter().map(|&iv| iv.into()).collect(),
            params: GdalDatasetParameters {
                // a volume row stores the path relative to the volume root
                file_path: std::path::Path::new("md").join("wrap_0_360_multitile.nc"),
                rasterband_channel: 1,
                geo_transform: raw_geo_transform,
                width: 1440,
                height: 4,
                file_not_found_handling: FileNotFoundHandling::NoData,
                no_data_value: Some(-9999.0),
                properties_mapping: None,
                gdal_open_options: None,
                gdal_config_options: None,
                allow_alphaband_as_mask: false,
            },
        };

        let result_descriptor = geoengine_operators::engine::RasterResultDescriptor::new(
            geoengine_datatypes::raster::RasterDataType::F32,
            geoengine_datatypes::spatial_reference::SpatialReference::epsg_4326().into(),
            daily_descriptor(&time_steps),
            geoengine_operators::engine::SpatialGridDescriptor::source_from_parts(
                geoengine_datatypes::raster::GeoTransform::new_unchecked(
                    (0.0, 1.0).into(),
                    0.25,
                    -0.25,
                ),
                geoengine_datatypes::raster::GridBoundingBox2D::new_unchecked([0, 0], [3, 1439]),
            ),
            geoengine_operators::engine::RasterBandDescriptors::new(vec![
                geoengine_operators::engine::RasterBandDescriptor::new(
                    "temperature".to_owned(),
                    geoengine_datatypes::primitives::Measurement::Unitless,
                ),
            ])
            .unwrap(),
        );

        let meta_data = geoengine_operators::source::GdalMdMetaData {
            result_descriptor,
            variables: vec![geoengine_operators::source::MdVariable {
                name: "temperature".to_owned(),
                axis_mapping: vec![MdAxisMapping::Time, MdAxisMapping::Y, MdAxisMapping::X]
                    .into_iter()
                    .map(Into::into)
                    .collect(),
            }],
            presentation: MdPresentation::Wrap180,
            cache_ttl: None,
        };

        (meta_data, tile)
    }

    /// A wrapped row must start at the dataset origin: the wrap reads from there.
    #[test]
    fn it_rejects_a_wrapped_md_row_with_a_shifted_origin() {
        let (md, mut tile) = wrapped_md_dataset();
        tile = external_md_tile(&tile);
        assert!(validate_external_md_tile(&tile, MdPresentation::Wrap180, &md).is_ok());

        tile.params.geo_transform.origin_coordinate.x += 0.25;
        assert!(matches!(
            validate_external_md_tile(&tile, MdPresentation::Wrap180, &md),
            Err(AddDatasetMdTilesError::MdTileGeoTransformMismatch { .. })
        ));
    }

    /// Queries look a file up by its raw box; with the presented one, half of it is never found.
    #[test]
    fn it_rejects_a_wrapped_md_row_with_the_presented_box() {
        let (md, tile) = wrapped_md_dataset();
        let mut tile = external_md_tile(&tile);
        assert!(validate_external_md_tile(&tile, MdPresentation::Wrap180, &md).is_ok());

        tile.spatial_partition =
            SpatialPartition2D::new_unchecked((-180., 1.).into(), (180., 0.).into()).into();
        assert!(matches!(
            validate_external_md_tile(&tile, MdPresentation::Wrap180, &md),
            Err(AddDatasetMdTilesError::MdTileSpatialPartitionMismatch { .. })
        ));
    }

    /// A wrapped dataset takes rows in its stored 0..360 grid through the upload handler.
    #[ge_context::test]
    async fn it_adds_md_tiles_to_a_wrapped_dataset(app_ctx: PostgresContext<NoTls>) -> Result<()> {
        let (meta_data, tile) = wrapped_md_dataset();
        let session = admin_login(&app_ctx).await;

        let dataset_name =
            post_md_dataset(&app_ctx, session.id(), "md wrapped upload", meta_data).await?;
        let res = post_md_tiles(&app_ctx, session.id(), &dataset_name, &[tile]).await?;
        assert_eq!(
            res.status(),
            200,
            "response: {}",
            String::from_utf8_lossy(&read_body(res).await)
        );

        Ok(())
    }

    /// Stored MD metadata stays raw: `dataset_md_tiles.bbox` and the descriptor keep the file's
    /// own 0..360° grid and transform, and only the API and the operator present −180..180.
    #[allow(clippy::float_cmp)]
    #[allow(clippy::too_many_lines)]
    #[ge_context::test]
    async fn it_stores_a_wrapped_md_dataset_raw_and_presents_it(
        app_ctx: PostgresContext<NoTls>,
    ) -> Result<()> {
        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session);
        let db = ctx.db();

        let (meta_data, tile) = wrapped_md_dataset();

        let id_and_name = add_md_dataset(&db, "md wrapped", meta_data, vec![tile]).await?;

        // the row is stored raw: 0..360 longitudes and the file's own transform
        let conn = db.conn_pool.get().await?;
        let row = conn
            .query_one(
                indoc::indoc! {"
                    SELECT
                        (bbox).upper_left_coordinate.x,
                        (bbox).lower_right_coordinate.x,
                        ((gdal_params).geo_transform).origin_coordinate.x
                    FROM
                        dataset_md_tiles
                    WHERE
                        dataset_id = $1
                "},
                &[&id_and_name.id],
            )
            .await?;
        assert_eq!(row.get::<_, f64>(0), 0.0, "stored bbox must be raw");
        assert_eq!(row.get::<_, f64>(1), 360.0, "stored bbox must be raw");
        assert_eq!(row.get::<_, f64>(2), 0.0, "stored transform must be raw");

        // the API presents the stored grid: −180..180 over the same 1440 pixels
        let dataset = db.load_dataset(&id_and_name.id).await?;
        let geoengine_operators::engine::TypedResultDescriptor::Raster(raster) =
            &dataset.result_descriptor
        else {
            panic!("an MD dataset is a raster");
        };
        assert_eq!(
            raster
                .spatial_grid_descriptor()
                .geo_transform()
                .origin_coordinate()
                .x,
            -180.0
        );

        // and so does the operator's metadata provider
        let provider = md_provider(&db, id_and_name.id).await?;
        assert_eq!(
            provider
                .result_descriptor()
                .await?
                .spatial_grid_descriptor()
                .geo_transform()
                .origin_coordinate()
                .x,
            -180.0
        );

        // a presented query across the seam maps onto the raw stored rows
        let loading_info = provider
            .loading_info(md_query(RasterQueryRectangle::new(
                // presented grid indices: −180 is index 0, so lon −10..10 is indices 680..760
                geoengine_datatypes::raster::GridBoundingBox2D::new_unchecked([0, 680], [3, 760]),
                TimeInterval::new_unchecked(MD_EPOCH_2000, MD_EPOCH_2000 + MD_DAY),
                BandSelection::first(),
            )))
            .await?;
        assert_eq!(
            loading_info.files().len(),
            1,
            "the seam query must find the raw row"
        );
        // the file params round trip unchanged
        assert_eq!(loading_info.files()[0].params.width, 1440);

        Ok(())
    }
}
