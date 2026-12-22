//! Vector queries, encoded as `GeoJSON`.

use crate::{
    contexts::SessionContext,
    error::{self, Result},
    processing_graphs::{
        processing_graph::{ProcessingGraph, ProcessingGraphId},
        registry::ProcessingGraphRegistry,
    },
    quota::ComputationId,
};
use futures_util::TryStreamExt;
use geoengine_datatypes::{
    collections::{FeatureCollection, ToGeoJson},
    primitives::{
        BoundingBox2D, CacheHint, ColumnSelection, Geometry, TimeInterval, VectorQueryRectangle,
    },
    spatial_reference::SpatialReference,
    util::Identifier,
};
use geoengine_operators::{
    engine::{
        CanonicOperatorName, ErrorContextOperator, ExecutionContext, InitializedVectorOperator,
        OperatorContext, OperatorName, ProcessingGraphOperatorPath, QueryContext,
        QueryProcessorExt, ResultDescriptor, SingleRasterOrVectorSource, TypedVectorOperator,
        TypedVectorQueryProcessor, VectorOperator, VectorQueryProcessor,
    },
    processing::{
        DeriveOutRasterSpecsSource, InitializedVectorReprojection, Reprojection, ReprojectionParams,
    },
    util::input::RasterOrVectorOperator,
};
use serde_json::json;

/// A vector processing graph, reprojected to `crs` if needed
pub struct VectorQuery {
    pub processing_graph: ProcessingGraphId,
    pub crs: SpatialReference,
    pub bounds: BoundingBox2D,
    pub time: TimeInterval,
}

/// Queries the features of a vector processing graph as a `GeoJSON` feature collection
pub async fn features_geojson<C: SessionContext>(
    ctx: C,
    query: VectorQuery,
) -> Result<(serde_json::Value, CacheHint, ComputationId)> {
    let VectorQuery {
        processing_graph: processing_graph_id,
        crs,
        bounds,
        time,
    } = query;

    let processing_graph: ProcessingGraph =
        ctx.db().load_processing_graph(&processing_graph_id).await?;

    let operator = processing_graph.operator.get_vector()?;

    let execution_context = ctx.execution_context()?;
    let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

    let initialized = operator
        .clone()
        .initialize(processing_graph_operator_path_root, &execution_context)
        .await?;

    // handle request and processing graph crs matching
    let processing_graph_spatial_ref: Option<SpatialReference> =
        initialized.result_descriptor().spatial_reference().into();
    let processing_graph_spatial_ref =
        processing_graph_spatial_ref.ok_or(error::Error::InvalidSpatialReference)?;

    let request_spatial_ref = crs;

    // perform reprojection if necessary
    let initialized = if request_spatial_ref == processing_graph_spatial_ref {
        initialized
    } else {
        tracing::debug!(
            "vector query srs: {request_spatial_ref}, processing graph srs: {processing_graph_spatial_ref} --> injecting reprojection"
        );

        inject_reprojection(
            operator,
            initialized,
            request_spatial_ref,
            &execution_context,
        )
        .await?
    };

    let processor = initialized.query_processor()?;

    let query_rect = VectorQueryRectangle::new(bounds, time, ColumnSelection::all());
    let computation_id = ComputationId::new();
    let query_ctx = ctx.query_context(processing_graph_id, computation_id)?;

    let (json, cache_hint) = match processor {
        TypedVectorQueryProcessor::Data(p) => {
            vector_stream_to_geojson(p, query_rect, query_ctx).await
        }
        TypedVectorQueryProcessor::MultiPoint(p) => {
            vector_stream_to_geojson(p, query_rect, query_ctx).await
        }
        TypedVectorQueryProcessor::MultiLineString(p) => {
            vector_stream_to_geojson(p, query_rect, query_ctx).await
        }
        TypedVectorQueryProcessor::MultiPolygon(p) => {
            vector_stream_to_geojson(p, query_rect, query_ctx).await
        }
    }?;

    Ok((json, cache_hint, computation_id))
}

/// Reprojects the initialized processing graph `initialized` of `operator` to `target_spatial_ref`.
///
/// The `Reprojection` is built around the initialized graph instead of initializing a new graph
/// with the `Reprojection` as its root: the operators of the submitted graph keep their paths, and
/// the injected `Reprojection` has a derived path, so that an error names the operator of the
/// submitted graph that failed, and none for an error of the `Reprojection` itself.
async fn inject_reprojection(
    operator: TypedVectorOperator,
    initialized: Box<dyn InitializedVectorOperator>,
    target_spatial_ref: SpatialReference,
    execution_context: &dyn ExecutionContext,
) -> geoengine_operators::util::Result<Box<dyn InitializedVectorOperator>> {
    let params = ReprojectionParams {
        target_spatial_reference: target_spatial_ref,
        derive_out_spec: DeriveOutRasterSpecsSource::ProjectionBounds,
    };

    // the reprojection operator gives the canonic operator name and the span
    let reprojection = Reprojection {
        params,
        sources: SingleRasterOrVectorSource {
            source: RasterOrVectorOperator::Vector(operator),
        },
    };
    let name = CanonicOperatorName::from(&reprojection);
    let span = VectorOperator::span(&reprojection);

    let path = ProcessingGraphOperatorPath::initialize_derived_root();
    let reprojected = InitializedVectorReprojection::try_new_with_input(
        name,
        path.clone(),
        params,
        initialized,
        execution_context.crs_metadata().clone(),
    )
    .await
    .map_err(|error| {
        error.in_operator(|| OperatorContext::of_initialization(Reprojection::TYPE_NAME, &path))
    })?;

    Ok(ErrorContextOperator::wrap_vector_operator(
        reprojected.boxed(),
        Reprojection::TYPE_NAME,
        path,
        span,
        execution_context,
    ))
}

async fn vector_stream_to_geojson<G, C: QueryContext + 'static>(
    processor: Box<dyn VectorQueryProcessor<VectorType = FeatureCollection<G>>>,
    query_rect: VectorQueryRectangle,
    query_ctx: C,
) -> Result<(serde_json::Value, CacheHint)>
where
    G: Geometry + 'static,
    for<'c> FeatureCollection<G>: ToGeoJson<'c>,
{
    let default_cache_ttl = query_ctx.default_cache_ttl();

    let features: Vec<serde_json::Value> = Vec::new();
    // TODO: more efficient merging of the partial feature collections
    let stream = processor
        .query_into_owned_boxed_stream(query_rect, Box::new(query_ctx))
        .await?;

    let (features, cache_hint) = stream
        .try_fold(
            (features, None::<CacheHint>),
            |(mut output, mut cache_hint), collection| async move {
                // TODO: avoid parsing the generated json
                let mut json: serde_json::Value =
                    serde_json::from_str(&collection.to_geo_json()).expect("to_geojson is correct");
                let more_features = json
                    .get_mut("features")
                    .expect("to_geojson is correct")
                    .as_array_mut()
                    .expect("to geojson is correct");

                output.append(more_features);

                cache_hint
                    .get_or_insert_with(CacheHint::max_duration)
                    .merge_with(&collection.cache_hint);

                Ok((output, cache_hint))
            },
        )
        .await?;
    let cache_hint = cache_hint.unwrap_or_else(|| default_cache_ttl.into());

    let mut output = json!({
        "type": "FeatureCollection"
    });

    output
        .as_object_mut()
        .expect("as defined")
        .insert("features".into(), serde_json::Value::Array(features));

    Ok((output, cache_hint))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::model::responses::ProblemDetails;
    use crate::contexts::{ApplicationContext, PostgresContext};
    use crate::ge_context;
    use crate::users::UserAuth;
    use crate::util::problem::Problem;
    use crate::util::tests::add_broken_ports_to_datasets;
    use geoengine_datatypes::spatial_reference::SpatialReferenceAuthority;
    use geoengine_operators::{
        engine::TypedOperator,
        source::{OgrSource, OgrSourceParameters},
    };
    use tokio_postgres::NoTls;
    use uuid::Uuid;

    /// The problem details of a query of the broken ports in `crs`.
    async fn problem_of_failed_query(
        app_ctx: PostgresContext<NoTls>,
        crs: SpatialReference,
    ) -> ProblemDetails {
        let (_, dataset) = add_broken_ports_to_datasets(&app_ctx).await;
        let session = app_ctx.create_anonymous_session().await.unwrap();
        let ctx = app_ctx.session_context(session);

        let processing_graph = ProcessingGraph {
            operator: TypedOperator::Vector(
                OgrSource {
                    params: OgrSourceParameters {
                        data: dataset,
                        attribute_projection: None,
                        attribute_filters: None,
                    },
                }
                .typed(),
            ),
        };
        let processing_graph_id = ctx
            .db()
            .register_processing_graph(processing_graph)
            .await
            .unwrap();

        let error = features_geojson(
            ctx,
            VectorQuery {
                processing_graph: processing_graph_id,
                crs,
                bounds: BoundingBox2D::new((-10., -10.).into(), (10., 10.).into()).unwrap(),
                time: TimeInterval::default(),
            },
        )
        .await
        .expect_err("the file of the dataset does not exist");

        Problem::from_error(&error).details(Uuid::nil())
    }

    #[ge_context::test]
    async fn it_names_the_failed_operator_of_the_submitted_graph(app_ctx: PostgresContext<NoTls>) {
        let problem = problem_of_failed_query(app_ctx, SpatialReference::epsg_4326()).await;

        let operator = problem.operator.expect("the OgrSource should fail");
        assert_eq!(operator.name, "OgrSource");
        assert_eq!(operator.path, Vec::<u8>::new());
        assert_eq!(operator.ancestors, vec![]);
    }

    #[ge_context::test]
    async fn it_names_the_failed_operator_of_the_submitted_graph_below_an_injected_reprojection(
        app_ctx: PostgresContext<NoTls>,
    ) {
        let problem = problem_of_failed_query(
            app_ctx,
            SpatialReference::new(SpatialReferenceAuthority::Epsg, 3857),
        )
        .await;

        let operator = problem.operator.expect("the OgrSource should fail");
        assert_eq!(operator.name, "OgrSource");
        assert_eq!(
            operator.path,
            Vec::<u8>::new(),
            "the injected reprojection does not shift the path"
        );
        assert_eq!(
            operator.ancestors,
            vec![],
            "the injected reprojection is no ancestor"
        );
    }
}
