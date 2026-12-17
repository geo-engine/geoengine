use crate::{
    api::{
        handlers::datasets::AddDatasetTile,
        model::{
            datatypes::{DataProviderId, LayerId},
            processing_graphs::{
                GdalSourceParameters, MultiBandGdalSource, RasterOperator, TypedOperator,
            },
        },
    },
    contexts::{ApplicationContext, PostgresContext, Session, SessionContext, SessionId},
    datasets::storage::DatasetStore,
    layers::{
        listing::LayerCollectionProvider,
        storage::{INTERNAL_PROVIDER_ID, LayerDb},
    },
    permissions::PermissionDb,
    util::tests::{
        add_file_definition_to_datasets, add_file_definition_to_datasets_and_return_layer,
        add_file_definition_to_layers, add_ndvi_3857_to_layers, add_ndvi_to_layers, admin_login,
        ndvi_255_symbology,
    },
};
use geoengine_datatypes::util::NonZeroFiniteF64;
use geoengine_datatypes::{
    raster::{GridShape2D, GridSize, TilingSpatialGridDefinition},
    test_data,
};
use tokio_postgres::NoTls;

/// Returns a session id, data connector id and layer id for the Modis NDVI dataset in EPSG:4326 projection.
pub async fn session_and_4326_layer_id(
    app_ctx: &PostgresContext<NoTls>,
) -> (SessionId, DataProviderId, LayerId) {
    let session = admin_login(app_ctx).await;
    let ctx = app_ctx.session_context(session.clone());

    let session_id = ctx.session().id();
    let (data_connector_id, layer_id) = add_ndvi_to_layers(app_ctx).await;

    (session_id, data_connector_id.into(), layer_id.into())
}

/// Returns a session id, data connector id and layer id for a project layer that is a copy of the
/// Modis NDVI layer in EPSG:4326 projection.
#[allow(clippy::missing_panics_doc)]
pub async fn session_and_4326_project_layer_id(
    app_ctx: &PostgresContext<NoTls>,
) -> (SessionId, DataProviderId, LayerId) {
    use crate::processing_graphs::registry::ProcessingGraphRegistry;
    use crate::projects::{LayerUpdate, ProjectDb, ProjectLayerUpdate, UpdateProject};
    use crate::util::tests::create_project_helper;

    let session = admin_login(app_ctx).await;
    let ctx = app_ctx.session_context(session.clone());
    let db = ctx.db();

    let (data_connector_id, catalog_layer_id) = add_ndvi_to_layers(app_ctx).await;
    let catalog_layer = db.load_layer(&catalog_layer_id).await.unwrap();

    let processing_graph = db
        .register_processing_graph(catalog_layer.processing_graph)
        .await
        .unwrap();

    let project = create_project_helper(&ctx).await;
    let project = db
        .update_project(UpdateProject {
            id: project,
            name: None,
            description: None,
            layers: Some(vec![LayerUpdate::UpdateOrInsert(ProjectLayerUpdate {
                id: None,
                name: catalog_layer.name,
                description: catalog_layer.description,
                processing_graph,
                symbology: catalog_layer.symbology,
                properties: catalog_layer.properties,
                metadata: catalog_layer.metadata,
                visibility: Default::default(),
                source: Some(crate::layers::layer::ProviderLayerId {
                    provider_id: data_connector_id,
                    layer_id: catalog_layer_id,
                }),
            })]),
            plots: None,
            bounds: None,
            time_step: None,
        })
        .await
        .unwrap();

    let layer_id = project.layers[0].layer.id.clone();

    (
        ctx.session().id(),
        layer_id.provider_id.into(),
        layer_id.layer_id.into(),
    )
}

/// Returns a session id, data connector id and layer id for the Modis NDVI dataset in reprojected EPSG:3857 projection.
pub async fn session_and_3857_layer_id(
    app_ctx: &PostgresContext<NoTls>,
) -> (SessionId, DataProviderId, LayerId) {
    let session = admin_login(app_ctx).await;
    let ctx = app_ctx.session_context(session.clone());

    let session_id = ctx.session().id();
    let (data_connector_id, layer_id) = add_ndvi_3857_to_layers(app_ctx).await;

    (session_id, data_connector_id.into(), layer_id.into())
}

/// Returns a session id, data connector id and layer id for the Modis NDVI dataset in native EPSG:3857 projection.
pub async fn session_and_native_3857_layer_id(
    app_ctx: &PostgresContext<NoTls>,
) -> (SessionId, DataProviderId, LayerId) {
    let session = admin_login(app_ctx).await;
    let ctx = app_ctx.session_context(session.clone());

    let session_id = ctx.session().id();
    let (data_connector_id, layer_id) = add_file_definition_to_datasets_and_return_layer(
        &ctx.db(),
        test_data!("dataset_defs/ndvi (3587).json"),
        Some(ndvi_255_symbology()),
    )
    .await;

    (session_id, data_connector_id.into(), layer_id.into())
}

/// Returns a session id, data connector id and layer id for the Modis NDVI of April 2014 in EPSG:32632 (UTM 32N)
/// over Central Europe.
pub async fn session_and_utm32n_layer_id(
    app_ctx: &PostgresContext<NoTls>,
) -> (SessionId, DataProviderId, LayerId) {
    let session = admin_login(app_ctx).await;
    let ctx = app_ctx.session_context(session.clone());

    let session_id = ctx.session().id();
    let (data_connector_id, layer_id) = add_file_definition_to_datasets_and_return_layer(
        &ctx.db(),
        test_data!("dataset_defs/ndvi_utm32n.json"),
        Some(ndvi_255_symbology()),
    )
    .await;

    (session_id, data_connector_id.into(), layer_id.into())
}

/// Returns a session id, data connector id and layer id for the Modis NDVI dataset in native EPSG:3857 projection.
pub async fn session_and_4326_rgb_layer_id(
    app_ctx: &PostgresContext<NoTls>,
) -> (SessionId, DataProviderId, LayerId) {
    let session = admin_login(app_ctx).await;
    let ctx = app_ctx.session_context(session.clone());

    let session_id = ctx.session().id();

    for color in ["red", "green", "blue"] {
        let _ = add_file_definition_to_datasets(
            &ctx.db(),
            test_data!(&format!("dataset_defs/natural_earth_2_{color}.json")),
        )
        .await;
    }

    let (data_connector_id, layer_id) =
        add_file_definition_to_layers(&ctx.db(), test_data!("layer_defs/natural_earth_rgb.json"))
            .await;

    (session_id, data_connector_id.into(), layer_id.into())
}

/// Calculates the number of tiles in x and y direction for a given tiling spatial grid definition.
pub fn calculate_number_of_tiles(
    tiling_spatial_grid_definition: &TilingSpatialGridDefinition,
) -> GridShape2D {
    let grid_bounds = tiling_spatial_grid_definition.tiling_grid_bounds();

    let tiling_strategy = tiling_spatial_grid_definition.generate_data_tiling_strategy();
    let tile_bounds = tiling_strategy.global_pixel_grid_bounds_to_tile_grid_bounds(grid_bounds);

    GridShape2D::new(tile_bounds.grid_bounds().axis_size())
}

/// Returns a session id, data connector id and layer id for an NDVI dataset loaded via [`MultiBandGdalSource`].
#[allow(
    clippy::too_many_lines,
    reason = "Test utility function, not production code"
)]
pub async fn session_and_ndvi_multi_band_layer_id(
    app_ctx: &PostgresContext<NoTls>,
) -> (SessionId, DataProviderId, LayerId) {
    let session = admin_login(app_ctx).await;
    let ctx = app_ctx.session_context(session.clone());

    let session_id = ctx.session().id();
    let db = ctx.db();

    // Create GdalMultiBand metadata for NDVI data
    let result_descriptor = geoengine_operators::engine::RasterResultDescriptor {
        data_type: geoengine_datatypes::raster::RasterDataType::U8,
        spatial_reference: geoengine_datatypes::spatial_reference::SpatialReferenceOption::from(
            geoengine_datatypes::spatial_reference::SpatialReference::epsg_4326(),
        ),
        time: geoengine_operators::engine::TimeDescriptor::new_irregular(Some(
            geoengine_datatypes::primitives::TimeInterval::new_unchecked(
                1_396_310_400_000,
                1_398_902_400_000,
            ),
        )),
        spatial_grid: geoengine_operators::engine::SpatialGridDescriptor::new_source(
            geoengine_datatypes::raster::SpatialGridDefinition::new(
                geoengine_datatypes::raster::GeoTransform::new_unchecked(
                    (-180.0, 90.0).into(),
                    0.1,
                    -0.1,
                ),
                geoengine_datatypes::raster::GridBoundingBox2D::new([0, 0], [1799, 3599]).unwrap(),
            ),
        ),
        bands: vec![geoengine_operators::engine::RasterBandDescriptor::new(
            "ndvi".to_string(),
            Default::default(),
        )]
        .try_into()
        .unwrap(),
    };

    let dataset = db
        .add_dataset(
            crate::datasets::AddDataset {
                name: None,
                display_name: "NDVI MultiBand".to_string(),
                description: "NDVI data loaded via MultiBandGdalSource".to_string(),
                source_operator: "MultiBandGdalSource".to_string(),
                symbology: None,
                provenance: None,
                tags: Some(vec!["raster".to_string(), "test".to_string()]),
            },
            crate::datasets::storage::MetaDataDefinition::GdalMultiBand(
                geoengine_operators::source::GdalMultiBand {
                    result_descriptor,
                    cache_ttl: None,
                },
            ),
            Some(crate::api::model::services::DataPath::Volume(
                crate::datasets::upload::VolumeName("test_data".to_string()),
            )),
        )
        .await
        .unwrap();

    // Add permissions for the dataset
    for role in [
        crate::permissions::Role::registered_user_role_id(),
        crate::permissions::Role::anonymous_role_id(),
    ] {
        db.add_permission(role, dataset.id, crate::permissions::Permission::Read)
            .await
            .unwrap();
    }

    // Create a single tile for the NDVI data
    let tile = AddDatasetTile {
        time: crate::api::model::datatypes::TimeInterval {
            start: geoengine_datatypes::primitives::TimeInstance::from_millis_unchecked(
                1_396_310_400_000,
            )
            .into(),
            end: geoengine_datatypes::primitives::TimeInstance::from_millis_unchecked(
                1_398_902_400_000,
            )
            .into(),
        },
        spatial_partition: crate::api::model::datatypes::SpatialPartition2D {
            upper_left_coordinate: crate::api::model::datatypes::Coordinate2D { x: -180., y: 90. },
            lower_right_coordinate: crate::api::model::datatypes::Coordinate2D { x: 180., y: -90. },
        },
        band: 0,
        z_index: 0,
        params: crate::api::model::operators::GdalDatasetParameters {
            file_path: test_data!("raster/modis_ndvi/MOD13A2_M_NDVI_2014-04-01.TIFF").into(),
            rasterband_channel: 1,
            geo_transform: crate::api::model::datatypes::GeoTransform {
                origin_coordinate: crate::api::model::datatypes::Coordinate2D { x: -180., y: 90. },
                x_pixel_size: NonZeroFiniteF64::new_unchecked(0.1),
                y_pixel_size: NonZeroFiniteF64::new_unchecked(-0.1),
            },
            width: 3600,
            height: 1800,
            file_not_found_handling: crate::api::model::operators::FileNotFoundHandling::NoData,
            no_data_value: Some(0.),
            properties_mapping: None,
            gdal_open_options: None,
            gdal_config_options: None,
            allow_alphaband_as_mask: true,
        },
    };

    db.add_dataset_tiles(dataset.id, vec![tile]).await.unwrap();

    // Create a layer with MultiBandGdalSource processing graph
    let db_layer_id = geoengine_datatypes::dataset::LayerId(dataset.id.to_string());
    let layer_id = LayerId(dataset.id.to_string());

    let root_collection_id = db.get_root_layer_collection_id().await.unwrap();

    let operator =
        TypedOperator::Raster(RasterOperator::MultiBandGdalSource(MultiBandGdalSource {
            r#type: Default::default(),
            params: GdalSourceParameters {
                data: dataset.name.into(),
            },
        }));

    db.add_layer_with_id(
        &db_layer_id,
        crate::layers::layer::AddLayer {
            name: "NDVI MultiBand".to_string(),
            description: "NDVI data loaded via MultiBandGdalSource".to_string(),
            processing_graph: crate::processing_graphs::processing_graph::ProcessingGraph {
                operator: operator.try_into().unwrap(),
                parameters: Vec::new(),
            },
            symbology: Some(ndvi_255_symbology()),
            properties: vec![],
            metadata: Default::default(),
        },
        &root_collection_id,
    )
    .await
    .unwrap();

    for role in [
        crate::permissions::Role::registered_user_role_id(),
        crate::permissions::Role::anonymous_role_id(),
    ] {
        db.add_permission(
            role,
            db_layer_id.clone(),
            crate::permissions::Permission::Read,
        )
        .await
        .unwrap();
    }

    (session_id, INTERNAL_PROVIDER_ID.into(), layer_id)
}

/// Returns a session id, data connector id and layer id for a layer with the Modis NDVI dataset
/// in EPSG:4326 shifted in time by the parameter `shift` (months, default 0, range -3 to 3).
///
/// Its graph is `TimeShift` over `GdalSource`, so a binding of `shift` changes the tiles and the
/// time of the result descriptor.
#[allow(clippy::missing_panics_doc)]
pub async fn session_and_parametrized_ndvi_layer_id(
    app_ctx: &PostgresContext<NoTls>,
) -> (SessionId, DataProviderId, LayerId) {
    session_and_shifted_ndvi_layer_id(app_ctx, "/operator/params/value", true).await
}

/// Returns a session id, data connector id and layer id for a layer like the one of
/// [`session_and_parametrized_ndvi_layer_id`], whose declaration of `shift` is invalid, because its
/// target does not exist.
///
/// The layer database stores it as it is, because only the handlers validate declarations.
/// It stands for a broken layer of a provider or a layer definition file.
pub async fn session_and_layer_with_invalid_declaration(
    app_ctx: &PostgresContext<NoTls>,
) -> (SessionId, DataProviderId, LayerId) {
    session_and_shifted_ndvi_layer_id(app_ctx, "/operator/params/nope", false).await
}

async fn session_and_shifted_ndvi_layer_id(
    app_ctx: &PostgresContext<NoTls>,
    target: &str,
    valid: bool,
) -> (SessionId, DataProviderId, LayerId) {
    use crate::layers::layer::AddLayer;
    use crate::processing_graphs::processing_graph::ProcessingGraph;
    use crate::util::tests::add_ndvi_to_datasets2;
    use geoengine_datatypes::primitives::TimeGranularity;
    use geoengine_operators::{
        engine::{RasterOperator as _, SingleRasterOrVectorSource, TypedOperator},
        processing::{TimeShift, TimeShiftParams},
        source::{GdalSource, GdalSourceParameters as OperatorsGdalSourceParameters},
    };

    let session = admin_login(app_ctx).await;
    let ctx = app_ctx.session_context(session.clone());
    let db = ctx.db();

    let (_, named_data) = add_ndvi_to_datasets2(app_ctx, true, true).await;

    let processing_graph = ProcessingGraph {
        operator: TypedOperator::Raster(
            TimeShift {
                params: TimeShiftParams::Relative {
                    granularity: TimeGranularity::Months,
                    value: 0,
                },
                sources: SingleRasterOrVectorSource {
                    source: GdalSource {
                        params: OperatorsGdalSourceParameters::new(named_data),
                    }
                    .typed()
                    .into(),
                },
            }
            .typed(),
        ),
        parameters: vec![
            serde_json::from_value(serde_json::json!({
                "name": "shift",
                "type": "integer",
                "title": "Shift",
                "description": "Months to shift the data in time",
                "targets": [target],
                "minimum": -3,
                "maximum": 3
            }))
            .expect("the declaration should be valid"),
        ],
    };
    assert_eq!(
        crate::processing_graphs::bind::validate_parameters(&processing_graph).is_ok(),
        valid
    );

    let root_collection_id = db.get_root_layer_collection_id().await.unwrap();
    let layer_id = db
        .add_layer(
            AddLayer {
                name: "Shifted NDVI".to_string(),
                description: "NDVI Layer shifted in time".to_string(),
                processing_graph,
                symbology: Some(ndvi_255_symbology()),
                properties: vec![],
                metadata: Default::default(),
            },
            &root_collection_id,
        )
        .await
        .unwrap();

    (
        ctx.session().id(),
        INTERNAL_PROVIDER_ID.into(),
        layer_id.into(),
    )
}

/// The number of rows in `processing_graphs`
#[allow(clippy::missing_panics_doc)]
pub async fn number_of_processing_graphs(app_ctx: &PostgresContext<NoTls>) -> i64 {
    let conn = app_ctx.pool.get().await.unwrap();
    conn.query_one("SELECT COUNT(*) FROM processing_graphs", &[])
        .await
        .unwrap()
        .get(0)
}

/// The ids of the processing graphs under which the quota of the computation `computation_id`
/// (the `x-computation-id` header of a response) is logged.
///
/// Waits until the quota is logged, which happens in the background.
#[allow(clippy::missing_panics_doc)]
pub async fn quota_log_processing_graphs(
    app_ctx: &PostgresContext<NoTls>,
    computation_id: &str,
) -> Vec<uuid::Uuid> {
    let computation_id = uuid::Uuid::parse_str(computation_id).unwrap();
    let conn = app_ctx.pool.get().await.unwrap();
    for _ in 0..100 {
        let ids: Vec<uuid::Uuid> = conn
            .query(
                "SELECT DISTINCT processing_graph_id FROM quota_log WHERE computation_id = $1",
                &[&computation_id],
            )
            .await
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect();
        if !ids.is_empty() {
            return ids;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    panic!("the quota of computation {computation_id} is not logged");
}
