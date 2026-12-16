use crate::api::handlers::ogc::common::CollectionsResponseFormat;
use crate::util::middleware::reject_head_requests;
use crate::util::server::{AppState, not_found_handler};
use crate::{api::handlers::ogc::error::OgcApiError, contexts::ApplicationContext, error::Result};
use axum::Router;
use axum::extract::FromRequestParts;
use axum::middleware;
use axum::routing::{any, get};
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
    macro_rules! routes {
        ($router:expr, $($path:literal => $method_router:expr),* $(,)?) => {
            $router$(.route(concat!("/ogc/{dataConnectorId}/{layerId}", $path), $method_router))*
        };
    }

    let get_routes = routes!(Router::new(),
        "/conformance" => get(common::conformance::<C>),
        "/collections" => get(common::collections::<C>),
        "/collections/" => get(common::collections::<C>),
        "/collections/{collectionId}" => get(common::collection::<C>),
        "/collections/{collectionId}/" => get(common::collection::<C>),
        "/collections/{collectionId}/map/tiles" => get(tiles::collection_tilesets::<C>),
        "/collections/{collectionId}/map/tiles/" => get(tiles::collection_tilesets::<C>),
        "/collections/{collectionId}/map/tiles/{tileMatrixSetId}" => get(tiles::collection_tileset::<C>),
        "/collections/{collectionId}/map/tiles/{tileMatrixSetId}/{tileMatrix}/{tileRow}/{tileCol}" => get(tiles::tile::<C>),
        "/collections/{collectionId}/coverage/tiles" => get(tiles::collection_coverage_tilesets::<C>),
        "/collections/{collectionId}/coverage/tiles/" => get(tiles::collection_coverage_tilesets::<C>),
        "/collections/{collectionId}/coverage/tiles/{tileMatrixSetId}" => get(tiles::collection_coverage_tileset::<C>),
        "/collections/{collectionId}/coverage/tiles/{tileMatrixSetId}/{tileMatrix}/{tileRow}/{tileCol}" => get(tiles::coverage_tile::<C>),
        "/tileMatrixSets" => get(tms::tile_matrix_sets::<C>),
        "/tileMatrixSets/" => get(tms::tile_matrix_sets::<C>),
        "/tileMatrixSets/{tileMatrixSetId}" => get(tms::tile_matrix_set::<C>),
    )
    // actix answered `HEAD` only on the landing page
    .route_layer(middleware::from_fn(reject_head_requests));

    let landing_page = get(common::landing_page::<C>).head(common::landing_page_head::<C>);

    routes!(get_routes,
        "" => landing_page.clone(),
        "/" => landing_page,
        // like the actix scope, the middleware also covers paths without a route
        "/{*rest}" => any(not_found_handler),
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
