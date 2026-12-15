use crate::{
    api::{
        handlers::tasks::TaskResponse,
        model::{
            datatypes::{
                BandSelection, DataId, SpatialPartition2D as ApiSpatialPartition2D,
                SpatialReferenceOption, TimeInterval,
            },
            processing_graphs::{ProcessingGraph, ProcessingGraphId},
            responses::IdResponse,
            services::RasterDatasetFromProcessingGraph,
        },
        ogc::util::{parse_bbox, parse_time},
    },
    config::get_config_element,
    contexts::{ApplicationContext, SessionContext},
    datasets::{
        RasterDatasetFromProcessingGraphParams,
        listing::{DatasetProvider, Provenance, ProvenanceOutput},
        schedule_raster_dataset_from_processing_graph_task,
    },
    error::Result,
    layers::storage::LayerProviderDb,
    processing_graphs::{
        bind::{Bindings, ResolveFor, resolve},
        handle_websocket_message,
        processing_graph::{
            ProcessingGraph as ServicesProcessingGraph,
            ProcessingGraphId as ServicesProcessingGraphId,
        },
        registry::ProcessingGraphRegistry,
        send_websocket_message,
    },
    queries::{
        footprints::raster_footprints,
        run_query,
        stream::{raster_stream, vector_stream},
    },
    util::{
        extractors::QueryBindings,
        parsing::{parse_band_selection, parse_spatial_partition},
        processing_graphs::validate_processing_graph,
        server::connection_closed,
    },
};
use actix_web::{FromRequest, HttpRequest, HttpResponse, Responder, web};
use futures::{StreamExt, future::join_all};
use geoengine_datatypes::{
    error::{BoxedResultExt, ErrorSource},
    primitives::{BoundingBox2D, ColumnSelection, SpatialPartition2D, VectorQueryRectangle},
};
use geoengine_operators::{
    call_on_typed_operator,
    engine::{ExecutionContext, OperatorData, ProcessingGraphOperatorPath},
};
use serde::{Deserialize, Serialize};
use snafu::{ResultExt, Snafu};
use std::{
    collections::HashMap,
    io::{Cursor, Write},
    sync::Arc,
};
use utoipa::{IntoParams, ToSchema};
use zip::{ZipWriter, write::SimpleFileOptions};

pub(crate) fn init_processing_graph_routes<C>(cfg: &mut web::ServiceConfig)
where
    C: ApplicationContext,
    C::Session: FromRequest,
{
    cfg.service(
        web::scope("/processingGraphs")
            .service(
                web::resource("").route(web::post().to(register_processing_graph_handler::<C>)),
            )
            .service(
                web::scope("/{id}")
                    .service(
                        web::resource("").route(web::get().to(load_processing_graph_handler::<C>)),
                    )
                    .service(
                        web::resource("/metadata")
                            .route(web::get().to(get_processing_graph_metadata_handler::<C>)),
                    )
                    .service(
                        web::resource("/footprints")
                            .route(web::get().to(get_processing_graph_footprints_handler::<C>)),
                    )
                    .service(
                        web::resource("/provenance")
                            .route(web::get().to(get_processing_graph_provenance_handler::<C>)),
                    )
                    .service(
                        web::resource("/allMetadata/zip").route(
                            web::get().to(get_processing_graph_all_metadata_zip_handler::<C>),
                        ),
                    )
                    .service(
                        web::resource("/rasterStream")
                            .route(web::get().to(raster_stream_websocket::<C>)),
                    )
                    .service(
                        web::resource("/vectorStream")
                            .route(web::get().to(vector_stream_websocket::<C>)),
                    ),
            ),
    )
    .service(
        web::resource("datasetFromProcessingGraph/{id}")
            .route(web::post().to(dataset_from_processing_graph_handler::<C>)),
    );
}

/// Registers a new processing graph.
///
/// The graph may declare `parameters`. Each one names JSON Pointers (`targets`) into this graph;
/// the values there are the defaults. The declarations are validated on registration.
#[utoipa::path(
    tag = "Processing Graphs",
    post,
    path = "/processingGraphs",
    request_body(content = ProcessingGraph, examples(
        ("MockPointSource" = (value = json!({
            "type": "Vector",
            "operator": {
                "type": "MockPointSource",
                    "params": {
                        "points": [
                            { "x": 0.0, "y": 0.1 },
                            { "x": 1.0, "y": 1.1 }
                        ]
                    }
                }
        }))),
        ("Statistics Plot" = (value = json!({
            "type": "Plot",
            "operator": {
                "type": "Statistics",
                "params": {},
                "sources": {
                    "source": {
                        "type": "OgrSource",
                        "params": {
                            "data": "ne_10m_ports",
                            "attributeProjection": null,
                            "attributeFilters": null
                        }
                    }
                }
            }
        }))),
        ("Expression with a parameter" = (value = json!({
            "type": "Raster",
            "operator": {
                "type": "Expression",
                "params": {
                    "expression": "A * 2",
                    "outputType": "F32",
                    "outputBand": {"name": "result", "measurement": {"type": "unitless"}},
                    "mapNoData": false
                },
                "sources": {
                    "raster": {
                        "type": "GdalSource",
                        "params": {"data": "ndvi"}
                    }
                }
            },
            "parameters": [{
                "name": "expression",
                "type": "string",
                "title": "Expression",
                "targets": ["/operator/params/expression"]
            }]
        }))))
    ),
    responses(
        (status = 200, response = IdResponse::<ProcessingGraphId>)
    ),
    security(
        ("session_token" = [])
    )
)]
async fn register_processing_graph_handler<C: ApplicationContext>(
    session: C::Session,
    app_ctx: web::Data<C>,
    processing_graph: web::Json<ProcessingGraph>,
) -> Result<web::Json<IdResponse<ProcessingGraphId>>> {
    let ctx = app_ctx.session_context(session);

    let processing_graph: ServicesProcessingGraph = processing_graph
        .into_inner()
        .try_into()
        .context(crate::error::Api)?;

    validate_processing_graph(&processing_graph, &ctx.execution_context()?).await?;

    let id: ProcessingGraphId = ctx
        .db()
        .register_processing_graph(processing_graph)
        .await?
        .into();
    Ok(web::Json(IdResponse::from(id)))
}

/// Retrieves an existing processing graph.
///
/// Without bindings, it returns the stored graph with its parameter declarations.
/// With bindings, it returns the fully bound graph: the values are written into the graph and
/// it has no declarations, so a client can embed it into another graph.
#[utoipa::path(
    tag = "Processing Graphs",
    get,
    path = "/processingGraphs/{id}",
    responses(
        (status = 200, description = "Processing graph loaded from database", body = ProcessingGraph,
            example = json!({"type": "Vector", "operator": {"type": "MockPointSource", "params": {"points": [{"x": 0.0, "y": 0.1}, {"x": 1.0, "y": 1.1}]}}})
        )
    ),
    params(
        ("id" = ProcessingGraphId, description = "Processing graph id"),
        QueryBindings,
    ),
    security(
        ("session_token" = [])
    )
)]
async fn load_processing_graph_handler<C: ApplicationContext>(
    id: web::Path<ProcessingGraphId>,
    bindings: QueryBindings,
    session: C::Session,
    app_ctx: web::Data<C>,
) -> Result<impl Responder> {
    let db = app_ctx.session_context(session).db();
    let id = id.into_inner().into();
    let wf = if bindings.is_empty() {
        db.load_processing_graph(&id).await?
    } else {
        resolve(&db, &id, &bindings, ResolveFor::Query).await?.graph
    };
    let processing_graph = ProcessingGraph::try_from(&wf).context(crate::error::Api)?;
    Ok(web::Json(processing_graph))
}

/// Gets the result metadata of a processing graph
#[utoipa::path(
    tag = "Processing Graphs",
    get,
    path = "/processingGraphs/{id}/metadata",
    responses(
        (status = 200, description = "Result metadata of the processing graph", body = crate::api::model::operators::TypedResultDescriptor,
            example = json!({"type": "vector", "dataType": "MultiPoint", "spatialReference": "EPSG:4326", "columns": {}})
        )
    ),
    params(
        ("id" = ProcessingGraphId, description = "Processing graph id"),
        QueryBindings,
    ),
    security(
        ("session_token" = [])
    )
)]
async fn get_processing_graph_metadata_handler<C: ApplicationContext>(
    id: web::Path<ProcessingGraphId>,
    bindings: QueryBindings,
    session: C::Session,
    app_ctx: web::Data<C>,
) -> Result<impl Responder> {
    let ctx = app_ctx.session_context(session);

    // the result descriptor belongs to the bound graph
    let processing_graph = resolve(
        &ctx.db(),
        &id.into_inner().into(),
        &bindings,
        ResolveFor::Metadata,
    )
    .await?
    .graph;

    let execution_context = ctx.execution_context()?;

    let result_descriptor =
        processing_graph_metadata::<C::SessionContext>(processing_graph, execution_context).await?;

    Ok(web::Json(result_descriptor))
}

pub(crate) async fn processing_graph_metadata<C: SessionContext>(
    processing_graph: ServicesProcessingGraph,
    execution_context: C::ExecutionContext,
) -> Result<crate::api::model::operators::TypedResultDescriptor> {
    // TODO: use cache here
    let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

    let result_descriptor: geoengine_operators::engine::TypedResultDescriptor = call_on_typed_operator!(
        processing_graph.operator,
        operator => {
            let operator = operator
                .initialize(processing_graph_operator_path_root, &execution_context).await
                ?;

            #[allow(clippy::clone_on_copy)]
            operator.result_descriptor().clone().into()
        }
    );

    Ok(result_descriptor.into())
}

/// Gets the provenance of all datasets used in a processing graph.
#[utoipa::path(
    tag = "Processing Graphs",
    get,
    path = "/processingGraphs/{id}/provenance",
    responses(
        (status = 200, description = "Provenance of used datasets", body = [ProvenanceEntry],
            example = json!([{"dataset": {"type": "internal", "datasetId": "846a823a-6859-4b94-ab0a-c1de80f593d8"}, "provenance": {"citation": "Author, Dataset Tile", "license": "Some license", "uri": "http://example.org/"}}, {"dataset": {"type": "internal", "datasetId": "453cd398-f271-437b-9c3d-7f42213ea30a"}, "provenance": {"citation": "Another Author, Another Dataset Tile", "license": "Some other license", "uri": "http://example.org/"}}])
        )
    ),
    params(
        ("id" = ProcessingGraphId, description = "Processing graph id"),
        QueryBindings,
    ),
    security(
        ("session_token" = [])
    )
)]
async fn get_processing_graph_provenance_handler<C: ApplicationContext>(
    id: web::Path<ProcessingGraphId>,
    bindings: QueryBindings,
    session: C::Session,
    app_ctx: web::Data<C>,
) -> Result<impl Responder> {
    let ctx = app_ctx.session_context(session);

    // a binding can select other data
    let processing_graph: ServicesProcessingGraph = resolve(
        &ctx.db(),
        &id.into_inner().into(),
        &bindings,
        ResolveFor::Metadata,
    )
    .await?
    .graph;

    let provenance = processing_graph_provenance(&processing_graph, &ctx).await?;

    Ok(web::Json(provenance))
}

#[derive(Serialize, ToSchema)]
pub struct ProvenanceEntry {
    provenance: Provenance,
    data: Vec<DataId>,
}

impl ProvenanceEntry {
    pub fn attribution(&self) -> Option<String> {
        if self.provenance.citation.is_empty() {
            return None;
        }
        Some(self.provenance.citation.clone())
    }
}

pub(crate) async fn processing_graph_provenance<C: SessionContext>(
    processing_graph: &ServicesProcessingGraph,
    ctx: &C,
) -> Result<Vec<ProvenanceEntry>> {
    let db = ctx.db();
    let execution_ctx = ctx.execution_context()?;

    let data_names = processing_graph.operator.data_names();
    let mut datasets = Vec::<DataId>::with_capacity(data_names.len());
    for data_name in data_names {
        let data_id = execution_ctx.resolve_named_data(&data_name).await?;
        datasets.push(data_id.into());
    }

    let provenance: Vec<_> = datasets
        .iter()
        .map(|id| resolve_provenance::<C>(&db, id))
        .collect();
    let provenance: Result<Vec<_>> = join_all(provenance).await.into_iter().collect();

    // Filter duplicate DataIds and missing Provenance
    let provenance: HashMap<DataId, Vec<Provenance>> = provenance?
        .into_iter()
        .filter_map(|p| {
            if let Some(provenance) = p.provenance {
                Some((p.data.into(), provenance))
            } else {
                None
            }
        })
        .collect();

    // Group DataIds by Provenance
    let mut result: HashMap<Provenance, Vec<DataId>> = HashMap::new();
    for (data, provenances) in provenance {
        for item in provenances {
            result.entry(item).or_default().push(data.clone());
        }
    }
    let result = result
        .into_iter()
        .map(|(provenance, data)| ProvenanceEntry { provenance, data })
        .collect();

    Ok(result)
}

/// Gets a ZIP archive of the processing graph, its provenance and the output metadata.
///
/// With bindings, the archive holds the bound graph and its provenance and metadata, and every
/// `required` parameter must be bound, as for a query of the graph.
#[utoipa::path(
    tag = "Processing Graphs",
    get,
    path = "/processingGraphs/{id}/allMetadata/zip",
    responses(
        (status = 200, response = crate::api::model::responses::ZipResponse)
    ),
    params(
        ("id" = ProcessingGraphId, description = "Processing graph id"),
        QueryBindings,
    ),
    security(
        ("session_token" = [])
    )
)]
async fn get_processing_graph_all_metadata_zip_handler<C: ApplicationContext>(
    id: web::Path<ProcessingGraphId>,
    bindings: QueryBindings,
    session: C::Session,
    app_ctx: web::Data<C>,
) -> Result<impl Responder> {
    let ctx = app_ctx.session_context(session);

    let id = id.into_inner();

    let processing_graph = if bindings.is_empty() {
        // the stored graph with its declarations, as before
        ctx.db().load_processing_graph(&id.into()).await?
    } else {
        // the archive holds the bound graph, which a client can query
        resolve(&ctx.db(), &id.into(), &bindings, ResolveFor::Query)
            .await?
            .graph
    };

    let (metadata, provenance) = futures::try_join!(
        processing_graph_metadata::<C::SessionContext>(
            processing_graph.clone(),
            ctx.execution_context()?
        ),
        processing_graph_provenance(&processing_graph, &ctx),
    )?;

    let processing_graph =
        ProcessingGraph::try_from(&processing_graph).context(crate::error::Api)?;

    let output = crate::util::spawn_blocking(move || {
        let mut output = Vec::new();

        let zip_options =
            SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated);
        let mut zip_writer = ZipWriter::new(Cursor::new(&mut output));

        let processing_graph_filename = "processing_graph.json";
        zip_writer
            .start_file(processing_graph_filename, zip_options)
            .boxed_context(error::CannotAddDataToZipFile {
                item: processing_graph_filename,
            })?;
        zip_writer
            .write_all(serde_json::to_string_pretty(&processing_graph)?.as_bytes())
            .boxed_context(error::CannotAddDataToZipFile {
                item: processing_graph_filename,
            })?;

        let metadata_filename = "metadata.json";
        zip_writer
            .start_file(metadata_filename, zip_options)
            .boxed_context(error::CannotAddDataToZipFile {
                item: metadata_filename,
            })?;
        zip_writer
            .write_all(serde_json::to_string_pretty(&metadata)?.as_bytes())
            .boxed_context(error::CannotAddDataToZipFile {
                item: metadata_filename,
            })?;

        let citation_filename = "citation.json";
        zip_writer
            .start_file(citation_filename, zip_options)
            .boxed_context(error::CannotAddDataToZipFile {
                item: citation_filename,
            })?;
        zip_writer
            .write_all(serde_json::to_string_pretty(&provenance)?.as_bytes())
            .boxed_context(error::CannotAddDataToZipFile {
                item: citation_filename,
            })?;

        zip_writer
            .finish()
            .boxed_context(error::CannotFinishZipFile)?;

        Result::<Vec<u8>>::Ok(output)
    })
    .await??;

    let response = HttpResponse::Ok()
        .content_type("application/zip")
        .insert_header((
            "content-disposition",
            format!("attachment; filename=\"metadata_{id}.zip\""),
        ))
        .body(web::Bytes::from(output));

    Ok(response)
}

async fn resolve_provenance<C: SessionContext>(
    db: &C::GeoEngineDB,
    id: &DataId,
) -> Result<ProvenanceOutput> {
    match id {
        DataId::Internal(internal) => db.load_provenance(&internal.dataset_id.into()).await,
        DataId::External(e) => {
            db.load_layer_provider(e.provider_id.into())
                .await?
                .provenance(&id.into())
                .await
        }
    }
}

/// Create a task for creating a new dataset from the result of the processing graph given by its `id` and the dataset parameters in the request body.
/// Returns the id of the created task
///
/// The dataset is computed from the bound graph: `bindings` give the values, unbound parameters
/// keep their defaults and every `required` parameter must be bound. If the graph has parameters,
/// the bound graph is registered, because the dataset refers to it permanently.
/// Unlike queries, which report under the graph `id`, the task reports its quota under the
/// bound graph.
#[utoipa::path(
    tag = "Processing Graphs",
    post,
    path = "/datasetFromProcessingGraph/{id}",
    request_body = RasterDatasetFromProcessingGraph,
    responses(
        (status = 200, description = "Id of created task", body = TaskResponse,
            example = json!({"taskId": "7f8a4cfe-76ab-4972-b347-b197e5ef0f3c"})
        )
    ),
    params(
        ("id" = ProcessingGraphId, description = "Processing graph id")
    ),
    security(
        ("session_token" = [])
    )
)]
async fn dataset_from_processing_graph_handler<C: ApplicationContext>(
    id: web::Path<ProcessingGraphId>,
    session: C::Session,
    app_ctx: web::Data<C>,
    info: web::Json<RasterDatasetFromProcessingGraph>,
) -> Result<web::Json<TaskResponse>> {
    let ctx = Arc::new(app_ctx.session_context(session));

    let id = id.into_inner();
    let mut info = info.into_inner();
    let bindings: Bindings = std::mem::take(&mut info.bindings).into();

    // A dataset is data, so every `required` parameter must be bound, also without bindings.
    // The dataset refers to the graph permanently, so a bound graph is registered. A graph
    // without parameters binds to itself and nothing is registered. Binding nothing and binding
    // the defaults give the same graph and id.
    let db = ctx.db();
    let resolved = resolve(&db, &id.into(), &bindings, ResolveFor::Query).await?;
    let processing_graph_id: ServicesProcessingGraphId = if resolved.id == resolved.stored_id {
        resolved.stored_id
    } else {
        db.register_processing_graph(resolved.graph).await?
    };

    let compression_num_threads =
        get_config_element::<crate::config::Gdal>()?.compression_num_threads;

    let info_inner =
        RasterDatasetFromProcessingGraphParams::from_request_and_result_descriptor(info.into());

    let task_id = schedule_raster_dataset_from_processing_graph_task(
        format!("processing graph {id}"),
        processing_graph_id,
        ctx,
        info_inner,
        compression_num_threads,
    )
    .await?;

    Ok(web::Json(TaskResponse::new(task_id)))
}

/// The most time steps one footprints request can cover.
pub const MAX_FOOTPRINT_TIME_STEPS: usize = 100;

const fn default_footprint_limit() -> usize {
    MAX_FOOTPRINT_TIME_STEPS
}

/// The query parameters for `get_processing_graph_footprints_handler`.
#[derive(Clone, Debug, PartialEq, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct RasterFootprintsQuery {
    /// `minX,minY,maxX,maxY` in the spatial reference of the processing graph.
    #[serde(deserialize_with = "parse_spatial_partition")]
    #[param(value_type = String)]
    pub spatial_bounds: SpatialPartition2D,
    #[serde(deserialize_with = "parse_time")]
    #[param(value_type = String)]
    pub time_interval: TimeInterval,
    #[serde(deserialize_with = "parse_band_selection")]
    #[param(value_type = String)]
    pub attributes: BandSelection,
    /// The number of time steps to answer. At most, and by default, 100.
    #[serde(default = "default_footprint_limit")]
    pub limit: usize,
    /// Whether the answer has the boxes in which each time step may have data (the default).
    /// `false`: only which time steps have data, without `bounds`. This is much cheaper for
    /// catalogs that can count items, and it does not reject large areas that they can count.
    #[serde(default = "default_include_areas")]
    pub include_areas: bool,
}

const fn default_include_areas() -> bool {
    true
}

/// Whether a time step has data in the queried area.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub enum TimeStepFootprintStatus {
    /// Data may exist: inside of `bounds`, or anywhere in the queried area if only the time steps
    /// were asked for. A box can still hold no-data, e.g. clouds.
    Data,
    /// There is certainly no data.
    Empty,
    /// The processing graph cannot tell.
    Unknown,
}

/// Where the data of one time step may exist.
#[derive(Clone, Debug, PartialEq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TimeStepFootprint {
    pub time: TimeInterval,
    pub status: TimeStepFootprintStatus,
    /// The boxes in which the step may have data. Empty if the status is not `data`, or if only
    /// the time steps were asked for (`includeAreas=false`).
    pub bounds: Vec<ApiSpatialPartition2D>,
}

/// When and where the data of a raster processing graph may exist.
#[derive(Clone, Debug, PartialEq, Serialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RasterFootprints {
    /// The spatial reference of the `bounds`, which is the one of the processing graph. It is part
    /// of the answer so that a client can project the boxes onto its map without asking for the
    /// metadata of the graph first.
    #[schema(value_type = String)]
    pub spatial_reference: SpatialReferenceOption,
    pub steps: Vec<TimeStepFootprint>,
    /// The rest of the requested time interval, if it has more time steps than were answered.
    /// Send it as `timeInterval` to get the next steps.
    pub next: Option<TimeInterval>,
}

/// Gets when and where the data of a raster processing graph may exist.
#[utoipa::path(
    tag = "Processing Graphs",
    get,
    path = "/processingGraphs/{id}/footprints",
    responses(
        (status = 200, description = "The footprints per time step", body = RasterFootprints),
        (status = 400, description = "Bad request", body = crate::api::model::responses::ErrorResponse, examples(
            ("Needs too many catalog searches, query a smaller area or time range" = (value = json!({
                "error": "FootprintQueryTooLarge",
                "message": "Footprint query needs 120 catalog searches, the limit is 50. Query a smaller area or time range."
            })))
        ))
    ),
    params(
        ("id" = ProcessingGraphId, description = "Processing graph id"),
        RasterFootprintsQuery,
        QueryBindings,
    ),
    security(
        ("session_token" = [])
    )
)]
async fn get_processing_graph_footprints_handler<C: ApplicationContext>(
    id: web::Path<ProcessingGraphId>,
    session: C::Session,
    app_ctx: web::Data<C>,
    query: web::Query<RasterFootprintsQuery>,
    bindings: QueryBindings,
    request: HttpRequest,
) -> Result<impl Responder> {
    let ctx = app_ctx.session_context(session);
    let query = query.into_inner();

    let footprints = run_query(
        &ctx,
        connection_closed(&request, None),
        raster_footprints(
            ctx.clone(),
            id.into_inner().into(),
            bindings.into_inner(),
            query.spatial_bounds,
            query.time_interval.into(),
            query.attributes.try_into()?,
            query.limit,
            if query.include_areas {
                geoengine_operators::engine::FootprintDetail::Areas
            } else {
                geoengine_operators::engine::FootprintDetail::TimeSteps
            },
        ),
    )
    .await?;

    Ok(web::Json(footprints))
}

/// The query parameters for `raster_stream_websocket`.
#[derive(Clone, Debug, PartialEq, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct RasterStreamWebsocketQuery {
    #[serde(deserialize_with = "parse_spatial_partition")]
    #[param(value_type = crate::api::model::datatypes::SpatialPartition2D)]
    pub spatial_bounds: SpatialPartition2D,
    #[serde(deserialize_with = "parse_time")]
    #[param(value_type = String)]
    pub time_interval: TimeInterval,
    #[serde(deserialize_with = "parse_band_selection")]
    #[param(value_type = String)]
    pub attributes: BandSelection,
    pub result_type: RasterStreamWebsocketResultType,
}

/// The stream result type for `raster_stream_websocket`.
#[derive(Copy, Clone, Debug, PartialEq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub enum RasterStreamWebsocketResultType {
    Arrow,
}

/// Query a processing graph raster result as a stream of tiles via a websocket connection.
#[utoipa::path(
    tag = "Processing Graphs",
    get,
    path = "/processingGraphs/{id}/rasterStream",
    responses(
        (
            status = 101,
            description = "Upgrade to websocket connection",
            example = json!({
                "connection": "upgrade",
                "upgrade": "websocket",
                "sec-websocket-accept": "c31quXa8jR1ISUyecRy0pTdNLXk",
                "date": "Mon, 13 Feb 2023 12:10:15 GMT",
            })
        )
    ),
    params(
        ("id" = ProcessingGraphId, description = "Processing graph id"),
        RasterStreamWebsocketQuery,
        QueryBindings,
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn raster_stream_websocket<C: ApplicationContext>(
    app_ctx: web::Data<C>,
    session: C::Session,
    id: web::Path<ProcessingGraphId>,
    query: web::Query<RasterStreamWebsocketQuery>,
    bindings: QueryBindings,
    request: HttpRequest,
    stream: web::Payload,
) -> Result<HttpResponse> {
    let ctx = app_ctx.session_context(session);
    let processing_graph_id: ServicesProcessingGraphId = id.into_inner().into();
    let query = query.into_inner();

    // this is the only result type for now
    debug_assert!(matches!(
        query.result_type,
        RasterStreamWebsocketResultType::Arrow
    ));

    let mut stream_task = run_query(
        &ctx,
        connection_closed(&request, None),
        raster_stream(
            ctx.clone(),
            processing_graph_id,
            bindings.into_inner(),
            query.spatial_bounds,
            query.time_interval.into(),
            query.attributes.try_into()?,
        ),
    )
    .await?;

    let (response, mut session, mut msg_stream) = match actix_ws::handle(&request, stream) {
        Ok((response, session, msg_stream)) => (response, session, msg_stream),
        Err(e) => return Ok(e.error_response()),
    };

    actix_web::rt::spawn(async move {
        loop {
            let indicator = tokio::select! {
                Some(Ok(msg)) = msg_stream.next() => {
                    handle_websocket_message(msg, &mut stream_task, &mut session).await
                }

                tile = stream_task.receive_tile() => {
                    send_websocket_message(tile, session.clone()).await
                }

                else => {
                    None
                }
            };

            if indicator.is_none() {
                // the stream ended or session was closed, stop processing
                break;
            }
        }

        stream_task.abort_processing();
        let _ = session.close(None).await;
    });

    Ok(response)
}

/// The query parameters for `vector_stream_websocket`.
#[derive(Copy, Clone, Debug, PartialEq, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct VectorStreamWebsocketQuery {
    #[serde(deserialize_with = "parse_bbox")]
    #[param(value_type = crate::api::model::datatypes::BoundingBox2D)]
    pub spatial_bounds: BoundingBox2D,
    #[serde(deserialize_with = "parse_time")]
    #[param(value_type = String)]
    pub time_interval: TimeInterval,
    pub result_type: RasterStreamWebsocketResultType,
}

/// Query a processing graph vector result as a stream of features via a websocket connection.
#[utoipa::path(
    tag = "Processing Graphs",
    get,
    path = "/processingGraphs/{id}/vectorStream",
    responses(
        (
            status = 101,
            description = "Upgrade to websocket connection",
            example = json!({
                "connection": "upgrade",
                "upgrade": "websocket",
                "sec-websocket-accept": "c31quXa8jR1ISUyecRy0pTdNLXk",
                "date": "Mon, 13 Feb 2023 12:10:15 GMT",
            })
        )
    ),
    params(
        ("id" = ProcessingGraphId, description = "Processing graph id"),
        VectorStreamWebsocketQuery,
        QueryBindings,
    ),
    security(
        ("session_token" = [])
    )
)]
pub(crate) async fn vector_stream_websocket<C: ApplicationContext>(
    app_ctx: web::Data<C>,
    session: C::Session,
    id: web::Path<ProcessingGraphId>,
    query: web::Query<VectorStreamWebsocketQuery>,
    bindings: QueryBindings,
    request: HttpRequest,
    stream: web::Payload,
) -> Result<HttpResponse> {
    let ctx = app_ctx.session_context(session);
    let processing_graph_id: ServicesProcessingGraphId = id.into_inner().into();

    let query_rectangle = VectorQueryRectangle::new(
        query.spatial_bounds,
        query.time_interval.into(),
        ColumnSelection::all(),
    );

    // this is the only result type for now
    debug_assert!(matches!(
        query.result_type,
        RasterStreamWebsocketResultType::Arrow
    ));

    let mut stream_task = run_query(
        &ctx,
        connection_closed(&request, None),
        vector_stream(
            ctx.clone(),
            processing_graph_id,
            bindings.into_inner(),
            query_rectangle,
        ),
    )
    .await?;

    let (response, mut session, mut msg_stream) = match actix_ws::handle(&request, stream) {
        Ok((response, session, msg_stream)) => (response, session, msg_stream),
        Err(e) => return Ok(e.error_response()),
    };

    actix_web::rt::spawn(async move {
        loop {
            let indicator = tokio::select! {
                Some(Ok(msg)) = msg_stream.next() => {
                    handle_websocket_message(msg, &mut stream_task, &mut session).await
                }

                tile = stream_task.receive_tile() => {
                    send_websocket_message(tile, session.clone()).await
                }

                else => {
                    None
                }
            };

            if indicator.is_none() {
                // the stream ended or session was closed, stop processing
                break;
                // TODO: send `ComputationId`
            }
        }

        stream_task.abort_processing();
        let _ = session.close(None).await;
    });

    Ok(response)
}

#[derive(Debug, Snafu)]
#[snafu(visibility(pub(crate)))]
#[snafu(module(error), context(suffix(false)))] // disables default `Snafu` suffix
pub enum ProcessingGraphApiError {
    #[snafu(display("Adding data to output ZIP file failed"))]
    CannotAddDataToZipFile {
        item: &'static str,
        source: Box<dyn ErrorSource>,
    },
    #[snafu(display("Finishing to output ZIP file failed"))]
    CannotFinishZipFile { source: Box<dyn ErrorSource> },
    #[snafu(display("You can only query a raster stream for a raster processing graph"))]
    ProcessingGraphMustBeOfTypeRaster { source: Box<dyn ErrorSource> },
    #[snafu(display("You can only query a vector stream for a vector processing graph"))]
    ProcessingGraphMustBeOfTypeVector { source: Box<dyn ErrorSource> },
    #[snafu(display("Unsupported operator type in processing graph: {source}"))]
    EngineTypeConversion { source: anyhow::Error },
}

#[cfg(test)]
mod tests {
    use crate::quota::ComputationId;
    use geoengine_datatypes::util::Identifier;

    use super::*;
    use crate::{
        api::model::{
            datatypes::Coordinate2D,
            processing_graphs::{
                GdalSource, GdalSourceParameters, MockPointSource, MockPointSourceParameters,
                PlotOperator, RasterOperator, SingleRasterOrVectorOperator,
                SingleRasterOrVectorSource, SpatialBoundsDerive, Statistics, StatisticsParameters,
                TypedOperator, VectorOperator,
            },
            responses::ErrorResponse,
        },
        contexts::{PostgresContext, Session},
        datasets::{DatasetName, RasterDatasetFromProcessingGraphResult, storage::DatasetStore},
        ge_context,
        processing_graphs::registry::ProcessingGraphRegistry,
        tasks::{TaskManager, TaskStatus, util::test::wait_for_task_to_finish},
        users::UserAuth,
        util::{
            tests::{
                TestDataUploads, add_ndvi_to_datasets, add_ports_to_datasets, admin_login,
                check_allowed_http_methods, check_allowed_http_methods2, read_body_string,
                register_ndvi_processing_graph_helper, send_test_request,
            },
            websocket_tests,
        },
    };
    use actix_web::{
        dev::ServiceResponse,
        http::{Method, header},
        test,
    };
    use actix_web_httpauth::headers::authorization::Bearer;
    use futures::StreamExt;
    use geoengine_datatypes::{
        collections::MultiPointCollection,
        primitives::{
            CacheHint, ContinuousMeasurement, DateTime, FeatureData, Measurement, MultiPoint,
            RasterQueryRectangle, TimeInterval,
        },
        raster::{
            GeoTransform, GridBoundingBox2D, RasterDataType, TileIdx, TileSize, TilingSpecification,
        },
        spatial_reference::SpatialReference,
        util::{arrow::arrow_ipc_file_to_record_batches, test::TestDefault},
    };
    use geoengine_operators::{
        engine::{
            RasterBandDescriptor, RasterBandDescriptors, RasterOperator as OperatorsRasterOperator,
            RasterResultDescriptor, SpatialGridDescriptor, TimeDescriptor, VectorOperator as _,
        },
        mock::{MockFeatureCollectionSource, MockRasterSourceParams},
        util::test::assert_eq_two_raster_operator_res_u8,
    };
    use serde_json::json;
    use std::io::Read;
    use std::sync::Arc;
    use tokio_postgres::NoTls;
    use zip::ZipArchive;
    use zip::read::ZipFile;

    async fn register_test_helper(
        app_ctx: PostgresContext<NoTls>,
        method: Method,
    ) -> ServiceResponse {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let processing_graph = ServicesProcessingGraph {
            operator: TypedOperator::Vector(VectorOperator::MockPointSource(MockPointSource {
                r#type: Default::default(),
                params: crate::api::model::processing_graphs::MockPointSourceParameters {
                    points: vec![
                        Coordinate2D { x: 0.0, y: 0.1 },
                        Coordinate2D { x: 1.0, y: 1.1 },
                    ],
                    spatial_bounds: crate::api::model::processing_graphs::SpatialBoundsDerive::None(
                        Default::default(),
                    ),
                },
            }))
            .try_into()
            .unwrap(),
            parameters: Vec::new(),
        };

        // insert processing graph
        let req = test::TestRequest::default()
            .method(method)
            .uri("/processingGraphs")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .set_json(&processing_graph);
        send_test_request(req, app_ctx).await
    }

    #[ge_context::test]
    async fn register(app_ctx: PostgresContext<NoTls>) {
        let res = register_test_helper(app_ctx, Method::POST).await;

        assert_eq!(res.status(), 200);

        let _id: IdResponse<ProcessingGraphId> = test::read_body_json(res).await;
    }

    #[ge_context::test]
    async fn register_invalid_method(app_ctx: PostgresContext<NoTls>) {
        check_allowed_http_methods(
            |method| register_test_helper(app_ctx.clone(), method),
            &[Method::POST],
        )
        .await;
    }

    #[ge_context::test]
    async fn register_missing_header(app_ctx: PostgresContext<NoTls>) {
        let processing_graph = ServicesProcessingGraph {
            operator: TypedOperator::Vector(VectorOperator::MockPointSource(MockPointSource {
                r#type: Default::default(),
                params: crate::api::model::processing_graphs::MockPointSourceParameters {
                    points: vec![
                        Coordinate2D::from(geoengine_datatypes::primitives::Coordinate2D::new(
                            0.0, 0.1,
                        )),
                        Coordinate2D::from(geoengine_datatypes::primitives::Coordinate2D::new(
                            1.0, 1.1,
                        )),
                    ],
                    spatial_bounds: crate::api::model::processing_graphs::SpatialBoundsDerive::None(
                        Default::default(),
                    ),
                },
            }))
            .try_into()
            .unwrap(),
            parameters: Vec::new(),
        };

        // insert processing graph
        let req = test::TestRequest::post()
            .uri("/processingGraphs")
            .append_header((header::CONTENT_LENGTH, 0))
            .set_json(&processing_graph);
        let res = send_test_request(req, app_ctx).await;

        ErrorResponse::assert(
            res,
            401,
            "Unauthorized",
            "Authorization error: Header with authorization token not provided.",
        )
        .await;
    }

    #[ge_context::test]
    async fn register_invalid_body(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        // insert processing graph
        let req = test::TestRequest::post()
            .uri("/processingGraphs")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::CONTENT_TYPE, mime::APPLICATION_JSON))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .set_payload("no json");
        let res = send_test_request(req, app_ctx).await;

        ErrorResponse::assert(
            res,
            400,
            "BodyDeserializeError",
            "Error in user input: expected ident at line 1 column 2",
        )
        .await;
    }

    #[ge_context::test]
    async fn register_missing_fields(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let processing_graph = json!({});

        // insert processing graph
        let req = test::TestRequest::post()
            .uri("/processingGraphs")
            .append_header((header::CONTENT_LENGTH, 0))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .set_json(&processing_graph);
        let res = send_test_request(req, app_ctx).await;

        ErrorResponse::assert(
            res,
            400,
            "BodyDeserializeError",
            "Error in user input: missing field `type` at line 1 column 2",
        )
        .await;
    }

    async fn load_test_helper(
        app_ctx: PostgresContext<NoTls>,
        method: Method,
    ) -> (ServicesProcessingGraph, ServiceResponse) {
        let session = admin_login(&app_ctx).await;
        let ctx = app_ctx.session_context(session.clone());

        let session_id = session.id();

        let (processing_graph, id) = register_ndvi_processing_graph_helper(&app_ctx).await;

        let req = test::TestRequest::default()
            .method(method)
            .uri(&format!("/processingGraphs/{id}"))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let res = send_test_request(req, app_ctx).await;

        // remove NDVI to allow calling this method again
        ctx.db()
            .delete_dataset(
                ctx.db()
                    .resolve_dataset_name_to_id(&DatasetName::new(None, "NDVI"))
                    .await
                    .unwrap()
                    .unwrap(),
            )
            .await
            .unwrap();

        (processing_graph, res)
    }

    #[ge_context::test]
    async fn load(app_ctx: PostgresContext<NoTls>) {
        let (processing_graph, res) = load_test_helper(app_ctx, Method::GET).await;

        assert_eq!(res.status(), 200);
        assert_eq!(
            read_body_string(res).await,
            serde_json::to_string(&processing_graph).unwrap()
        );
    }

    fn parametrized_points_graph(target: &str) -> serde_json::Value {
        json!({
            "type": "Vector",
            "operator": {
                "type": "MockPointSource",
                "params": {
                    "points": [{ "x": 0.0, "y": 0.1 }, { "x": 1.0, "y": 1.1 }]
                }
            },
            "parameters": [{
                "name": "x",
                "type": "number",
                "title": "First x",
                "description": "The x coordinate of the first point",
                "targets": [target],
                "minimum": -10.0,
                "maximum": 10.0,
                "required": true
            }]
        })
    }

    #[ge_context::test]
    async fn it_registers_and_loads_parameters(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let processing_graph = parametrized_points_graph("/operator/params/points/0/x");

        let req = test::TestRequest::post()
            .uri("/processingGraphs")
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .set_json(&processing_graph);
        let res = send_test_request(req, app_ctx.clone()).await;
        assert_eq!(res.status(), 200, "{:?}", res.response().body());
        let IdResponse { id } = test::read_body_json::<IdResponse<ProcessingGraphId>, _>(res).await;

        let services_graph: ServicesProcessingGraph =
            serde_json::from_value::<ProcessingGraph>(processing_graph.clone())
                .unwrap()
                .try_into()
                .unwrap();
        assert_eq!(services_graph.parameters.len(), 1);
        assert_eq!(
            ServicesProcessingGraphId::from(id),
            ServicesProcessingGraphId::from_hash(&services_graph)
        );

        let req = test::TestRequest::get()
            .uri(&format!("/processingGraphs/{id}"))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx).await;
        assert_eq!(res.status(), 200);
        let loaded: serde_json::Value = test::read_body_json(res).await;
        assert_eq!(loaded, processing_graph);
    }

    #[ge_context::test]
    async fn it_round_trips_integer_parameters_sent_as_floats(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        // clients that only know floats (e.g. the generated Rust client) send `1.0` for an integer
        let graph = |enum_values: serde_json::Value, minimum: serde_json::Value| {
            json!({
                "type": "Vector",
                "operator": {
                    "type": "TimeShift",
                    "params": { "type": "relative", "granularity": "months", "value": 1 },
                    "sources": {
                        "source": {
                            "type": "MockPointSource",
                            "params": { "points": [{ "x": 0.0, "y": 0.1 }] }
                        }
                    }
                },
                "parameters": [{
                    "name": "shift",
                    "type": "integer",
                    "targets": ["/operator/params/value"],
                    "enum": enum_values,
                    "minimum": minimum
                }]
            })
        };

        let register = |graph: serde_json::Value| {
            let app_ctx = app_ctx.clone();
            let session_id = session.id();
            async move {
                let req = test::TestRequest::post()
                    .uri("/processingGraphs")
                    .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
                    .set_json(&graph);
                let res = send_test_request(req, app_ctx).await;
                assert_eq!(res.status(), 200, "{:?}", res.response().body());
                test::read_body_json::<IdResponse<ProcessingGraphId>, _>(res)
                    .await
                    .id
            }
        };

        let from_floats = register(graph(json!([1.0, 2.0]), json!(0.0))).await;
        let from_integers = register(graph(json!([1, 2]), json!(0))).await;
        assert_eq!(from_floats, from_integers);

        // GET returns the normalized graph, and POSTing it again gives the same id
        let req = test::TestRequest::get()
            .uri(&format!("/processingGraphs/{from_floats}"))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx.clone()).await;
        assert_eq!(res.status(), 200);
        let loaded: serde_json::Value = test::read_body_json(res).await;
        assert_eq!(loaded["parameters"][0]["enum"], json!([1, 2]));
        assert_eq!(register(loaded).await, from_floats);
    }

    #[ge_context::test]
    async fn it_rejects_invalid_parameter_declarations(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let req = test::TestRequest::post()
            .uri("/processingGraphs")
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .set_json(parametrized_points_graph("/operator/params/points/5/x"));
        let res = send_test_request(req, app_ctx.clone()).await;
        ErrorResponse::assert(
            res,
            400,
            "InvalidParameterDeclaration",
            "Invalid declaration of parameter `x`: target `/operator/params/points/5/x` does not exist in the graph",
        )
        .await;

        let mut out_of_range = parametrized_points_graph("/operator/params/points/1/y");
        out_of_range["parameters"][0]["maximum"] = json!(1.0);
        let req = test::TestRequest::post()
            .uri("/processingGraphs")
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())))
            .set_json(out_of_range);
        let res = send_test_request(req, app_ctx).await;
        ErrorResponse::assert(
            res,
            400,
            "InvalidParameterDeclaration",
            "Invalid declaration of parameter `x`: the default value 1.1: 1.1 is greater than the maximum 1",
        )
        .await;
    }

    #[ge_context::test]
    async fn load_invalid_method(app_ctx: PostgresContext<NoTls>) {
        check_allowed_http_methods2(
            |method| load_test_helper(app_ctx.clone(), method),
            &[Method::GET],
            |(_, res)| res,
        )
        .await;
    }

    #[ge_context::test]
    async fn load_missing_header(app_ctx: PostgresContext<NoTls>) {
        let (_, id) = register_ndvi_processing_graph_helper(&app_ctx).await;

        let req = test::TestRequest::get().uri(&format!("/processingGraphs/{id}"));
        let res = send_test_request(req, app_ctx).await;

        ErrorResponse::assert(
            res,
            401,
            "Unauthorized",
            "Authorization error: Header with authorization token not provided.",
        )
        .await;
    }

    #[ge_context::test]
    async fn load_not_exist(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();

        let session_id = session.id();

        let req = test::TestRequest::get()
            .uri("/processingGraphs/1")
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let res = send_test_request(req, app_ctx).await;

        ErrorResponse::assert(res, 404, "NotFound", "Not Found").await;
    }

    async fn vector_metadata_test_helper(
        app_ctx: PostgresContext<NoTls>,
        method: Method,
    ) -> ServiceResponse {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let session_id = session.id();

        let processing_graph = ServicesProcessingGraph {
            operator: MockFeatureCollectionSource::single(
                MultiPointCollection::from_data(
                    MultiPoint::many(vec![(0.0, 0.1)]).unwrap(),
                    vec![TimeInterval::default()],
                    [
                        ("foo".to_string(), FeatureData::Float(vec![42.0])),
                        ("bar".to_string(), FeatureData::Int(vec![23])),
                    ]
                    .iter()
                    .cloned()
                    .collect(),
                    CacheHint::no_cache(),
                )
                .unwrap(),
            )
            .typed()
            .into(),
            parameters: Vec::new(),
        };

        let id = ctx
            .db()
            .register_processing_graph(processing_graph.clone())
            .await
            .unwrap();

        let req = test::TestRequest::default()
            .method(method)
            .uri(&format!("/processingGraphs/{id}/metadata"))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        send_test_request(req, app_ctx).await
    }

    #[ge_context::test]
    async fn vector_metadata(app_ctx: PostgresContext<NoTls>) {
        let res = vector_metadata_test_helper(app_ctx, Method::GET).await;

        let res_status = res.status();
        let res_body = read_body_string(res).await;
        assert_eq!(res_status, 200, "{res_body:?}");

        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&res_body).unwrap(),
            json!({
                "type": "vector",
                "dataType": "MultiPoint",
                "spatialReference": "EPSG:4326",
                "columns": {
                    "bar": {
                        "dataType": "int",
                        "measurement": {
                            "type": "unitless"
                        }
                    },
                    "foo": {
                        "dataType": "float",
                        "measurement": {
                            "type": "unitless"
                        }
                    }
                },
                "time": null,
                "bbox": null
            })
        );
    }

    #[ge_context::test]
    async fn raster_metadata(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let session_id = session.id();

        let processing_graph = ServicesProcessingGraph {
            operator: geoengine_operators::mock::MockRasterSource::<u8> {
                params: MockRasterSourceParams::<u8> {
                    data: vec![],
                    result_descriptor: RasterResultDescriptor {
                        data_type: RasterDataType::U8,
                        spatial_reference: SpatialReference::epsg_4326().into(),
                        time: TimeDescriptor::new_irregular(None),
                        spatial_grid: SpatialGridDescriptor::source_from_parts(
                            GeoTransform::test_default(),
                            geoengine_datatypes::raster::GridBoundingBox2D::new([0, 0], [199, 199])
                                .unwrap(),
                        ),
                        bands: RasterBandDescriptors::new(vec![RasterBandDescriptor::new(
                            "band".into(),
                            Measurement::Continuous(ContinuousMeasurement {
                                measurement: "radiation".to_string(),
                                unit: None,
                            }),
                        )])
                        .unwrap(),
                    },
                },
            }
            .typed()
            .into(),
            parameters: Vec::new(),
        };

        let id = ctx
            .db()
            .register_processing_graph(processing_graph.clone())
            .await
            .unwrap();

        let req = test::TestRequest::get()
            .uri(&format!("/processingGraphs/{id}/metadata"))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let res = send_test_request(req, app_ctx).await;

        let res_status = res.status();
        let res_body = read_body_string(res).await;
        assert_eq!(res_status, 200, "{res_body:?}");

        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&res_body).unwrap(),
            serde_json::json!({
                "type": "raster",
                "dataType": "U8",
                "spatialReference": "EPSG:4326",
                "time": {
                    "bounds": null,
                    "dimension": {
                        "type": "irregular",
                    }
                },
                "spatialGrid": {
                    "descriptor": "source",
                    "spatialGrid": {
                        "geoTransform": {"originCoordinate":{"x":0.0,"y":0.0}, "xPixelSize": 1., "yPixelSize": -1.},
                        "gridBounds": {
                            "bottomRightIdx": {
                                "xIdx": 199,
                                "yIdx": 199
                            },
                            "topLeftIdx": {
                                "xIdx": 0,
                                "yIdx": 0
                            }
                        }
                    }
                },
                "bands": [{
                    "name": "band",
                    "measurement": {
                        "type": "continuous",
                        "measurement": "radiation",
                        "unit": null
                    }
                }]
            })
        );
    }

    /// A raster graph with a tile at 0 to 1000 ms and one at 1000 to 2000 ms. Both cover the pixels
    /// 0 to 1 of band 0.
    async fn register_footprints_test_graph(
        ctx: &<PostgresContext<NoTls> as ApplicationContext>::SessionContext,
    ) -> ServicesProcessingGraphId {
        let tile = |start| geoengine_datatypes::raster::RasterTile2D::<u8> {
            time: TimeInterval::new_unchecked(start, start + 1000),
            tile_position: TileIdx::new_y_x(0, 0),
            band: 0,
            global_geo_transform: GeoTransform::test_default(),
            grid_array: geoengine_datatypes::raster::Grid::new([2, 2].into(), vec![1, 2, 3, 4])
                .unwrap()
                .into(),
            properties: Default::default(),
            cache_hint: geoengine_datatypes::primitives::CacheHint::no_cache(),
        };

        let processing_graph = ServicesProcessingGraph {
            operator: geoengine_operators::mock::MockRasterSource::<u8> {
                params: MockRasterSourceParams::<u8> {
                    data: vec![tile(0), tile(1000)],
                    result_descriptor: RasterResultDescriptor {
                        data_type: RasterDataType::U8,
                        spatial_reference: SpatialReference::epsg_4326().into(),
                        time: TimeDescriptor::new_irregular(None),
                        spatial_grid: SpatialGridDescriptor::source_from_parts(
                            GeoTransform::test_default(),
                            GridBoundingBox2D::new([0, 0], [199, 199]).unwrap(),
                        ),
                        bands: RasterBandDescriptors::new(vec![RasterBandDescriptor::new(
                            "band".into(),
                            Measurement::Unitless,
                        )])
                        .unwrap(),
                    },
                },
            }
            .typed()
            .into(),
            parameters: Vec::new(),
        };

        ctx.db()
            .register_processing_graph(processing_graph)
            .await
            .unwrap()
    }

    /// The mock tile of `register_footprints_test_graph` has 2 x 2 pixels.
    fn footprints_test_tiling_spec() -> TilingSpecification {
        TilingSpecification::new(TileSize::new_unchecked(2, 2))
    }

    const FOOTPRINTS_QUERY: &str =
        "spatialBounds=0,-10,10,0&timeInterval=1970-01-01T00:00:00.000Z/1970-01-01T00:00:01.000Z";

    #[ge_context::test(tiling_spec = "footprints_test_tiling_spec")]
    async fn it_footprints(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());
        let id = register_footprints_test_graph(&ctx).await;

        let req = test::TestRequest::get()
            .uri(&format!(
                "/processingGraphs/{id}/footprints?{FOOTPRINTS_QUERY}&attributes=0"
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx).await;

        let res_status = res.status();
        let res_body = read_body_string(res).await;
        assert_eq!(res_status, 200, "{res_body:?}");

        let body: serde_json::Value = serde_json::from_str(&res_body).unwrap();
        assert_eq!(body["spatialReference"], "EPSG:4326");
        assert_eq!(body["next"], serde_json::Value::Null);
        let steps = body["steps"].as_array().unwrap();
        assert_eq!(steps.len(), 1, "{body}");
        assert_eq!(steps[0]["status"], "data");
        assert_eq!(steps[0]["bounds"].as_array().unwrap().len(), 1);
    }

    #[ge_context::test(tiling_spec = "footprints_test_tiling_spec")]
    async fn it_footprints_without_areas(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());
        let id = register_footprints_test_graph(&ctx).await;

        let req = test::TestRequest::get()
            .uri(&format!(
                "/processingGraphs/{id}/footprints?{FOOTPRINTS_QUERY}&attributes=0&includeAreas=false"
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx).await;

        let res_status = res.status();
        let res_body = read_body_string(res).await;
        assert_eq!(res_status, 200, "{res_body:?}");

        let body: serde_json::Value = serde_json::from_str(&res_body).unwrap();
        let steps = body["steps"].as_array().unwrap();
        assert_eq!(steps.len(), 1, "{body}");
        assert_eq!(steps[0]["status"], "data");
        assert_eq!(steps[0]["bounds"], serde_json::json!([]));
    }

    #[ge_context::test(tiling_spec = "footprints_test_tiling_spec")]
    async fn it_footprints_in_pages(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());
        let id = register_footprints_test_graph(&ctx).await;
        let api_time = |start, end| {
            serde_json::to_value(crate::api::model::datatypes::TimeInterval::from(
                TimeInterval::new_unchecked(start, end),
            ))
            .unwrap()
        };

        // two time steps, one per page
        let mut pages = Vec::new();
        for time_interval in [
            "1970-01-01T00:00:00.000Z/1970-01-01T00:00:02.000Z",
            // the `next` of the first page
            "1970-01-01T00:00:01.000Z/1970-01-01T00:00:02.000Z",
        ] {
            let req = test::TestRequest::get()
                .uri(&format!(
                    "/processingGraphs/{id}/footprints?spatialBounds=0,-10,10,0&timeInterval={time_interval}&attributes=0&limit=1"
                ))
                .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
            let res = send_test_request(req, app_ctx.clone()).await;

            let res_status = res.status();
            let res_body = read_body_string(res).await;
            assert_eq!(res_status, 200, "{res_body:?}");
            pages.push(serde_json::from_str::<serde_json::Value>(&res_body).unwrap());
        }

        let steps = |page: &serde_json::Value| {
            page["steps"]
                .as_array()
                .unwrap()
                .iter()
                .map(|step| step["time"].clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(steps(&pages[0]), [api_time(0, 1000)]);
        // the rest of the requested time, to send as it is
        assert_eq!(pages[0]["next"], api_time(1000, 2000));
        assert_eq!(steps(&pages[1]), [api_time(1000, 2000)]);
        assert_eq!(pages[1]["next"], serde_json::Value::Null);
    }

    #[ge_context::test]
    async fn it_footprints_missing_header(app_ctx: PostgresContext<NoTls>) {
        let req = test::TestRequest::get().uri(&format!(
            "/processingGraphs/{}/footprints?{FOOTPRINTS_QUERY}&attributes=0",
            ServicesProcessingGraphId::new()
        ));
        let res = send_test_request(req, app_ctx).await;

        ErrorResponse::assert(
            res,
            401,
            "Unauthorized",
            "Authorization error: Header with authorization token not provided.",
        )
        .await;
    }

    #[ge_context::test(tiling_spec = "footprints_test_tiling_spec")]
    async fn it_footprints_of_a_band_that_does_not_exist(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());
        let id = register_footprints_test_graph(&ctx).await;

        let req = test::TestRequest::get()
            .uri(&format!(
                "/processingGraphs/{id}/footprints?{FOOTPRINTS_QUERY}&attributes=7"
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session.id().to_string())));
        let res = send_test_request(req, app_ctx).await;

        ErrorResponse::assert(
            res,
            400,
            "FootprintBandOutOfRange",
            "Band 7 does not exist, the processing graph has 1 bands",
        )
        .await;
    }

    #[ge_context::test]
    async fn metadata_invalid_method(app_ctx: PostgresContext<NoTls>) {
        check_allowed_http_methods(
            |method| vector_metadata_test_helper(app_ctx.clone(), method),
            &[Method::GET],
        )
        .await;
    }

    #[ge_context::test]
    async fn metadata_missing_header(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let processing_graph = ServicesProcessingGraph {
            operator: TypedOperator::Vector(VectorOperator::MockPointSource(MockPointSource {
                r#type: Default::default(),
                params: MockPointSourceParameters {
                    points: vec![Coordinate2D::from(
                        geoengine_datatypes::primitives::Coordinate2D::new(0.0, 0.1),
                    )],
                    spatial_bounds: SpatialBoundsDerive::None(Default::default()),
                },
            }))
            .try_into()
            .unwrap(),
            parameters: Vec::new(),
        };

        let id = ctx
            .db()
            .register_processing_graph(processing_graph.clone())
            .await
            .unwrap();

        let req = test::TestRequest::get().uri(&format!("/processingGraphs/{id}/metadata"));
        let res = send_test_request(req, app_ctx).await;

        ErrorResponse::assert(
            res,
            401,
            "Unauthorized",
            "Authorization error: Header with authorization token not provided.",
        )
        .await;
    }

    #[ge_context::test]
    async fn plot_metadata(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let session_id = session.id();

        let processing_graph = ServicesProcessingGraph {
            operator: TypedOperator::Plot(PlotOperator::Statistics(Statistics {
                r#type: Default::default(),
                params: StatisticsParameters {
                    attributes: Default::default(),
                    percentiles: vec![],
                },
                sources: SingleRasterOrVectorSource {
                    source: SingleRasterOrVectorOperator::Vector(VectorOperator::MockPointSource(
                        MockPointSource {
                            r#type: Default::default(),
                            params: MockPointSourceParameters {
                                points: vec![Coordinate2D { x: 1.0, y: 2.0 }],
                                spatial_bounds: SpatialBoundsDerive::Derive(Default::default()),
                            },
                        },
                    )),
                },
            }))
            .try_into()
            .unwrap(),
            parameters: Vec::new(),
        };

        let id = ctx
            .db()
            .register_processing_graph(processing_graph.clone())
            .await
            .unwrap();

        let req = test::TestRequest::get()
            .uri(&format!("/processingGraphs/{id}/metadata"))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let res = send_test_request(req, app_ctx).await;

        let res_status = res.status();
        let res_body = read_body_string(res).await;
        assert_eq!(res_status, 200, "{res_body:?}");

        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&res_body).unwrap(),
            serde_json::json!({
                "type": "plot",
                "spatialReference": "EPSG:4326",
                "time": null,
                "bbox": {
                    "lowerLeftCoordinate": {"x": 1.0, "y": 2.0},
                    "upperRightCoordinate": {"x": 1.0, "y": 2.0}
                }
            })
        );
    }

    #[ge_context::test]
    async fn provenance(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let session_id = session.id();
        let (dataset_id, dataset) = add_ndvi_to_datasets(&app_ctx).await;

        let processing_graph = ServicesProcessingGraph {
            operator: TypedOperator::Raster(RasterOperator::GdalSource(GdalSource {
                r#type: Default::default(),
                params: GdalSourceParameters {
                    data: dataset.into(),
                },
            }))
            .try_into()
            .unwrap(),
            parameters: Vec::new(),
        };

        let id = ctx
            .db()
            .register_processing_graph(processing_graph.clone())
            .await
            .unwrap();

        let req = test::TestRequest::get()
            .uri(&format!("/processingGraphs/{id}/provenance"))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let res = send_test_request(req, app_ctx).await;

        let res_status = res.status();
        let res_body = read_body_string(res).await;
        assert_eq!(res_status, 200, "{res_body:?}");

        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&res_body).unwrap(),
            serde_json::json!([
                {
                    "provenance": {
                        "citation": "Sample Citation",
                        "license": "Sample License",
                        "uri": "http://example.org/"
                    },
                    "data": [
                        {
                            "type": "internal",
                            "datasetId": dataset_id.to_string()
                        }
                    ]
                }
            ])
        );
    }

    #[ge_context::test]
    async fn it_does_not_register_invalid_processing_graph(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());
        let session_id = ctx.session().id();

        let processing_graph = json!({
          "type": "Vector",
          "operator": {
            "type": "Reprojection",
            "params": {
              "targetSpatialReference": "EPSG:4326"
            },
            "sources": {
              "source": {
                "type": "GdalSource",
                "params": {
                  "data": "test"
                }
              }
            }
          }
        });

        let req = test::TestRequest::post()
            .uri("/processingGraphs")
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .append_header((header::CONTENT_TYPE, mime::APPLICATION_JSON))
            .set_payload(processing_graph.to_string());
        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 400);

        let res_body = read_body_string(res).await;
        assert_eq!(
            res_body,
            json!({"error": "InvalidOperatorType", "message": "Invalid operator type: expected Vector found Raster"}).to_string()
        );
    }

    fn test_download_all_metadata_zip_tiling_spec() -> TilingSpecification {
        TilingSpecification {
            tile_size: TileSize::new_unchecked(600, 600),
        }
    }

    #[ge_context::test(tiling_spec = "test_download_all_metadata_zip_tiling_spec")]
    #[allow(clippy::too_many_lines)]
    async fn test_download_all_metadata_zip(app_ctx: PostgresContext<NoTls>) {
        fn zip_file_to_json<R: std::io::Read>(mut zip_file: ZipFile<R>) -> serde_json::Value {
            let mut bytes = Vec::new();
            zip_file.read_to_end(&mut bytes).unwrap();

            serde_json::from_slice(&bytes).unwrap()
        }

        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let session_id = session.id();

        let (dataset_id, dataset_name) = add_ndvi_to_datasets(&app_ctx).await;

        let processing_graph = ServicesProcessingGraph {
            operator: TypedOperator::Raster(RasterOperator::GdalSource(GdalSource {
                r#type: Default::default(),
                params: GdalSourceParameters {
                    data: dataset_name.clone().into(),
                },
            }))
            .try_into()
            .unwrap(),
            parameters: Vec::new(),
        };

        let processing_graph_id = ctx
            .db()
            .register_processing_graph(processing_graph)
            .await
            .unwrap();

        // create dataset from processing graph
        let req = test::TestRequest::get()
            .uri(&format!(
                "/processingGraphs/{processing_graph_id}/allMetadata/zip"
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())));
        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200);

        let zip_bytes = test::read_body(res).await;

        let mut zip = ZipArchive::new(Cursor::new(zip_bytes)).unwrap();

        assert_eq!(zip.len(), 3);

        assert_eq!(
            zip_file_to_json(zip.by_name("processing_graph.json").unwrap()),
            serde_json::json!({
                "type": "Raster",
                "operator": {
                    "type": "GdalSource",
                    "params": {
                        "data": dataset_name,
                    }
                }
            })
        );

        assert_eq!(
            zip_file_to_json(zip.by_name("metadata.json").unwrap()),
            serde_json::json!({
                "type": "raster",
                "dataType": "U8",
                "spatialReference": "EPSG:4326",
                "time": {
                    "dimension": {
                        "type": "regular",
                        "origin": 0,
                        "step": {
                            "granularity": "months",
                            "step": 1
                        }
                    },
                    "bounds": {
                        "start": 1_388_534_400_000_i64,
                        "end": 1_404_172_800_000_i64,
                    }
                },
                "spatialGrid": {
                    "descriptor": "source",
                    "spatialGrid" : {
                        "geoTransform": {"originCoordinate":{"x":-180.0,"y":90.0}, "xPixelSize": 0.1, "yPixelSize": -0.1},
                        "gridBounds": {
                            "bottomRightIdx": {
                                "xIdx": 3599,
                                "yIdx": 1799
                            },
                            "topLeftIdx": {
                                "xIdx": 0,
                                "yIdx": 0
                            }
                        }
                    }

                },
                "bands": [{
                        "name": "ndvi",
                        "measurement": {
                            "type": "continuous",
                            "measurement": "vegetation",
                            "unit": null
                        }
                    }]
            })
        );

        assert_eq!(
            zip_file_to_json(zip.by_name("citation.json").unwrap()),
            serde_json::json!([
                {
                    "provenance": {
                        "citation": "Sample Citation",
                        "license": "Sample License",
                        "uri": "http://example.org/"
                    },
                    "data": [
                        {
                            "type": "internal",
                            "datasetId": dataset_id
                        }
                    ]
                }
            ])
        );
    }

    /// override the pixel size since this test was designed for 600 x 600 pixel tiles
    fn dataset_from_processing_graph_task_success_tiling_spec() -> TilingSpecification {
        TilingSpecification {
            tile_size: TileSize::new_unchecked(512, 512),
        }
    }

    #[ge_context::test(tiling_spec = "dataset_from_processing_graph_task_success_tiling_spec")]
    #[allow(clippy::too_many_lines)]
    async fn dataset_from_processing_graph_task_success(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let session_id = session.id();

        let (_, dataset) = add_ndvi_to_datasets(&app_ctx).await;

        let operator_a = geoengine_operators::source::GdalSource {
            params: geoengine_operators::source::GdalSourceParameters {
                data: dataset.clone(),
                overview_level: None,
            },
        }
        .typed();

        let processing_graph = ServicesProcessingGraph {
            operator: TypedOperator::Raster(RasterOperator::GdalSource(GdalSource {
                r#type: Default::default(),
                params: GdalSourceParameters {
                    data: dataset.into(),
                },
            }))
            .try_into()
            .unwrap(),
            parameters: Vec::new(),
        };

        let processing_graph_id = ctx
            .db()
            .register_processing_graph(processing_graph)
            .await
            .unwrap();

        // create dataset from processing graph
        let req = test::TestRequest::post()
            .uri(&format!(
                "/datasetFromProcessingGraph/{processing_graph_id}"
            ))
            .append_header((header::AUTHORIZATION, Bearer::new(session_id.to_string())))
            .append_header((header::CONTENT_TYPE, mime::APPLICATION_JSON))
            .set_payload(
                r#"{
                "displayName": "foo",
                "description": null,
                "query": {
                    "spatialBounds": {
                        "upperLeftCoordinate": {
                            "x": 0.0,
                            "y": 52.0
                        },
                        "lowerRightCoordinate": {
                            "x": 52.0,
                            "y": 0.0
                        }
                    },
                    "timeInterval": {
                        "start": 1388534400000,
                        "end": 1388534401000
                    },
                    "spatialResolution": {
                        "x": 0.1,
                        "y": 0.1
                    }
                }
            }"#,
            );
        let res = send_test_request(req, app_ctx.clone()).await;

        assert_eq!(res.status(), 200, "{:?}", res.response());

        let task_response =
            serde_json::from_str::<TaskResponse>(&read_body_string(res).await).unwrap();

        let tasks = Arc::new(ctx.tasks());

        wait_for_task_to_finish(tasks.clone(), task_response.task_id).await;

        let status = tasks.get_task_status(task_response.task_id).await.unwrap();

        let response = if let TaskStatus::Completed { info, .. } = status {
            info.as_any_arc()
                .downcast::<RasterDatasetFromProcessingGraphResult>()
                .unwrap()
                .as_ref()
                .clone()
        } else {
            panic!("Task must be completed");
        };

        // automatically deletes uploads on drop
        let _test_uploads = TestDataUploads {
            uploads: vec![response.upload],
        };

        // query the newly created dataset
        let operator_b = geoengine_operators::source::GdalSource {
            params: geoengine_operators::source::GdalSourceParameters {
                data: response.dataset.into(),
                overview_level: None,
            },
        }
        .typed();

        let query_rectangle = RasterQueryRectangle::new(
            GridBoundingBox2D::new_min_max(-512, -1, 0, 511).unwrap(),
            TimeInterval::new_unchecked(1_388_534_400_000, 1_388_534_400_000 + 1000),
            geoengine_datatypes::primitives::BandSelection::first(),
        );

        assert_eq_two_raster_operator_res_u8(
            &ctx.execution_context().unwrap(),
            &ctx.query_context(processing_graph_id, ComputationId::new())
                .unwrap(),
            operator_a,
            operator_b,
            query_rectangle,
            false,
        )
        .await;
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_serves_raster_streams_via_websockets(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let (_, dataset) = add_ndvi_to_datasets(&app_ctx).await;

        let processing_graph = ServicesProcessingGraph {
            operator: TypedOperator::Raster(RasterOperator::GdalSource(GdalSource {
                r#type: Default::default(),
                params: GdalSourceParameters {
                    data: dataset.into(),
                },
            }))
            .try_into()
            .unwrap(),
            parameters: Vec::new(),
        };

        let processing_graph_id = ctx
            .db()
            .register_processing_graph(processing_graph)
            .await
            .unwrap();

        let (req, payload, mut input_tx, send_next_msg_trigger) =
            websocket_tests::test_client().await;

        tokio::task::spawn(async move {
            // Simulate sending messages to the websocket
            for _ in 0..4 {
                websocket_tests::send_text(&mut input_tx, "NEXT").await;
            }
            websocket_tests::send_close(&mut input_tx).await;
        });

        tokio::task::LocalSet::new()
            .run_until(async move {
                let response = raster_stream_websocket(
                    web::Data::new(app_ctx.clone()),
                    session.clone(),
                    web::Path::from(ProcessingGraphId::from(processing_graph_id)),
                    web::Query(RasterStreamWebsocketQuery {
                        spatial_bounds: SpatialPartition2D::new(
                            (-180., 90.).into(),
                            (180., -90.).into(),
                        )
                        .unwrap(),
                        time_interval: TimeInterval::new_instant(DateTime::new_utc(
                            2014, 3, 1, 0, 0, 0,
                        ))
                        .unwrap()
                        .into(),
                        attributes: geoengine_datatypes::primitives::BandSelection::first().into(),
                        result_type: RasterStreamWebsocketResultType::Arrow,
                    }),
                    QueryBindings::from(Bindings::new()),
                    req,
                    payload,
                )
                .await
                .unwrap();

                let mut response_stream =
                    websocket_tests::response_messages(response, send_next_msg_trigger)
                        .boxed_local();

                for _ in 0..4 {
                    let tile_bytes = response_stream.next().await.unwrap();

                    let record_batches = arrow_ipc_file_to_record_batches(&tile_bytes).unwrap();
                    assert_eq!(record_batches.len(), 1);
                    let record_batch = record_batches.first().unwrap();
                    let schema = record_batch.schema();

                    assert_eq!(schema.metadata()["spatialReference"], "EPSG:4326");
                }

                assert!(response_stream.next().await.is_none()); // No more messages expected
            })
            .await;
    }

    #[ge_context::test]
    #[allow(clippy::too_many_lines)]
    async fn it_serves_vector_streams_via_websockets(app_ctx: PostgresContext<NoTls>) {
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session.clone());

        let (_, dataset) = add_ports_to_datasets(&app_ctx, true, true).await;

        let processing_graph = ServicesProcessingGraph {
            operator: TypedOperator::Vector(VectorOperator::OgrSource(
                crate::api::model::processing_graphs::OgrSource {
                    r#type: Default::default(),
                    params: crate::api::model::processing_graphs::OgrSourceParameters {
                        data: dataset.into(),
                        attribute_projection: None,
                        attribute_filters: None,
                    },
                },
            ))
            .try_into()
            .unwrap(),
            parameters: Vec::new(),
        };

        let processing_graph_id = ctx
            .db()
            .register_processing_graph(processing_graph)
            .await
            .unwrap();

        let (req, payload, mut input_tx, send_next_msg_trigger) =
            websocket_tests::test_client().await;

        tokio::task::spawn(async move {
            // Simulate sending messages to the websocket
            for _ in 0..1 {
                websocket_tests::send_text(&mut input_tx, "NEXT").await;
            }
            websocket_tests::send_close(&mut input_tx).await;
        });

        tokio::task::LocalSet::new()
            .run_until(async move {
                let response = vector_stream_websocket(
                    web::Data::new(app_ctx.clone()),
                    session.clone(),
                    web::Path::from(ProcessingGraphId::from(processing_graph_id)),
                    web::Query(VectorStreamWebsocketQuery {
                        spatial_bounds: BoundingBox2D::new(
                            (-180., -90.).into(),
                            (180., 90.).into(),
                        )
                        .unwrap(),
                        time_interval: TimeInterval::new_instant(DateTime::new_utc(
                            2014, 3, 1, 0, 0, 0,
                        ))
                        .unwrap()
                        .into(),
                        result_type: RasterStreamWebsocketResultType::Arrow,
                    }),
                    QueryBindings::from(Bindings::new()),
                    req,
                    payload,
                )
                .await
                .unwrap();

                let mut response_stream =
                    websocket_tests::response_messages(response, send_next_msg_trigger)
                        .boxed_local();

                for _ in 0..1 {
                    let tile_bytes = response_stream.next().await.unwrap();

                    let record_batches = arrow_ipc_file_to_record_batches(&tile_bytes).unwrap();
                    assert_eq!(record_batches.len(), 1);
                    let record_batch = record_batches.first().unwrap();
                    let schema = record_batch.schema();

                    assert_eq!(schema.metadata()["spatialReference"], "EPSG:4326");
                }

                assert!(response_stream.next().await.is_none()); // No more messages expected
            })
            .await;
    }
}
