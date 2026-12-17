use crate::api::handlers::ogc::common::CollectionsResponseFormat;
use crate::util::middleware::reject_head_requests;
use crate::util::server::routes;
use crate::util::server::{AppState, not_found_handler};
use crate::{api::handlers::ogc::error::OgcApiError, contexts::ApplicationContext, error::Result};
use axum::Router;
use axum::extract::FromRequestParts;
use axum::middleware;
use ogcapi_types::{
    common::{Collection, Collections, Conformance, LandingPage},
    tiles::{TileMatrixSet, TileMatrixSetItem, TileMatrixSets, TileSet, TileSetItem, TileSets},
};
use utoipa::OpenApi;

mod common;
mod cors;
pub(crate) mod error;
#[cfg(test)]
mod test_util;
mod tiles;
mod tms;
pub(crate) mod tms_spec;
pub(crate) mod util;

pub(crate) fn init_ogc_routes<C>() -> Router<AppState<C>>
where
    C: ApplicationContext,
    C::Session: FromRequestParts<AppState<C>> + Send,
{
    let get_routes = routes!(Router::new(), prefix = "/ogc/{dataConnectorId}/{layerId}",
        GET "/conformance" -> common::conformance::<C>,
        GET "/collections" -> common::collections::<C>,
        GET "/collections/" -> common::collections::<C>,
        GET "/collections/{collectionId}" -> common::collection::<C>,
        GET "/collections/{collectionId}/" -> common::collection::<C>,
        GET "/collections/{collectionId}/map/tiles" -> tiles::collection_tilesets::<C>,
        GET "/collections/{collectionId}/map/tiles/" -> tiles::collection_tilesets::<C>,
        GET "/collections/{collectionId}/map/tiles/{tileMatrixSetId}" -> tiles::collection_tileset::<C>,
        GET "/collections/{collectionId}/map/tiles/{tileMatrixSetId}/{tileMatrix}/{tileRow}/{tileCol}" -> tiles::tile::<C>,
        GET "/collections/{collectionId}/coverage/tiles" -> tiles::collection_coverage_tilesets::<C>,
        GET "/collections/{collectionId}/coverage/tiles/" -> tiles::collection_coverage_tilesets::<C>,
        GET "/collections/{collectionId}/coverage/tiles/{tileMatrixSetId}" -> tiles::collection_coverage_tileset::<C>,
        GET "/collections/{collectionId}/coverage/tiles/{tileMatrixSetId}/{tileMatrix}/{tileRow}/{tileCol}" -> tiles::coverage_tile::<C>,
        GET "/tileMatrixSets" -> tms::tile_matrix_sets::<C>,
        GET "/tileMatrixSets/" -> tms::tile_matrix_sets::<C>,
        GET "/tileMatrixSets/{tileMatrixSetId}" -> tms::tile_matrix_set::<C>,
    )
    // `HEAD` only on the landing page, which has its own, cheap handler; see `reject_head_requests`
    .route_layer(middleware::from_fn(reject_head_requests));

    routes!(get_routes, prefix = "/ogc/{dataConnectorId}/{layerId}",
        HEAD "" -> common::landing_page_head::<C>,
        HEAD "/" -> common::landing_page_head::<C>,
        GET "" -> common::landing_page::<C>,
        GET "/" -> common::landing_page::<C>,
        // so the CORS middleware also covers paths without a route
        ANY "/{*rest}" -> not_found_handler,
    )
    .layer(middleware::from_fn(cors::cors_middleware))
}

#[derive(OpenApi)]
#[openapi(
    paths(
        // Common
        common::landing_page,
        common::conformance,
        common::collections,
        common::collection,

        // Tile Matrix Sets
        tms::tile_matrix_sets,
        tms::tile_matrix_set,

        // Tiles
        tiles::collection_tilesets,
        tiles::collection_tileset,
        tiles::tile,
        tiles::collection_coverage_tilesets,
        tiles::collection_coverage_tileset,
        tiles::coverage_tile,

    ),
    components(
        schemas(
            // Common
            Collection,
            Collections,
            CollectionsResponseFormat,
            Conformance,
            LandingPage,

            // Tile Matrix Sets
            TileMatrixSet,
            TileMatrixSetItem,
            TileMatrixSets,

            // Tiles
            TileSets,
            TileSetItem,
            TileSet,
        )
    )
)]
pub struct OgcApiDoc;

pub(crate) type OgcApiResult<T> = Result<T, OgcApiError>;

#[cfg(test)]
mod tests {
    use crate::contexts::PostgresContext;
    use crate::ge_context;
    use crate::util::tests::{TestRequest, send_test_request};
    use axum::http::{Method, StatusCode, header};
    use tokio_postgres::NoTls;

    const LAYER: &str = "/ogc/ce5e84db-cbf9-48a2-9a32-d4b7cc56ea74/layer";

    #[ge_context::test]
    async fn it_answers_head_only_on_the_landing_page(app_ctx: PostgresContext<NoTls>) {
        for path in ["", "/"] {
            let req = TestRequest::default()
                .method(Method::HEAD)
                .uri(&format!("{LAYER}{path}"));
            let res = send_test_request(req, app_ctx.clone()).await;
            // the HEAD handler runs and asks for a session
            assert_eq!(res.status(), StatusCode::UNAUTHORIZED, "{path:?}");
        }

        let req = TestRequest::default()
            .method(Method::HEAD)
            .uri(&format!("{LAYER}/conformance"));
        let res = send_test_request(req, app_ctx).await;
        assert_eq!(res.status(), StatusCode::METHOD_NOT_ALLOWED);
    }

    #[ge_context::test]
    async fn it_applies_cors_to_paths_without_a_route(app_ctx: PostgresContext<NoTls>) {
        let req = TestRequest::get()
            .uri(&format!("{LAYER}/unknown"))
            .insert_header((header::ORIGIN, "https://example.com"));
        let res = send_test_request(req, app_ctx.clone()).await;
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
        assert_eq!(res.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN], "*");

        let req = TestRequest::default()
            .method(Method::OPTIONS)
            .uri(&format!("{LAYER}/unknown"))
            .insert_header((header::ORIGIN, "https://example.com"))
            .insert_header((header::ACCESS_CONTROL_REQUEST_METHOD, "GET"));
        let res = send_test_request(req, app_ctx).await;
        assert_eq!(res.status(), StatusCode::NO_CONTENT);
        assert_eq!(res.headers()[header::ACCESS_CONTROL_ALLOW_ORIGIN], "*");
    }
}
