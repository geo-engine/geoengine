use crate::api::handlers::ogc::common::CollectionsResponseFormat;
use crate::util::middleware::reject_head_requests;
use crate::util::route_filter::RouteFilter;
use crate::util::server::routes;
use crate::util::server::{AppState, not_found_handler};
use crate::{api::handlers::ogc::error::OgcApiError, contexts::ApplicationContext, error::Result};
use axum::extract::FromRequestParts;
use axum::middleware;
use axum::routing::{any, get, head};
use ogcapi_types::{
    common::{Collection, Collections, Conformance, LandingPage},
    tiles::{TileMatrixSet, TileMatrixSetItem, TileMatrixSets, TileSet, TileSetItem, TileSets},
};
use utoipa::OpenApi;
use utoipa_axum::router::OpenApiRouter;

mod common;
mod cors;
pub(crate) mod error;
#[cfg(test)]
mod test_util;
mod tiles;
mod tms;
pub(crate) mod tms_spec;
pub(crate) mod util;

/// The OGC API routes, relative to `/ogc`.
pub(crate) fn init_ogc_routes<C>(filter: &RouteFilter) -> OpenApiRouter<AppState<C>>
where
    C: ApplicationContext,
    C::Session: FromRequestParts<AppState<C>> + Send,
{
    // some OGC clients request paths with a trailing slash
    let get_routes = routes!(
        OpenApiRouter::with_openapi(OgcApiDoc::openapi()),
        filter,
        common::conformance,
        common::collections: also_with_trailing_slash,
        common::collection: also_with_trailing_slash,
        tiles::collection_tilesets: also_with_trailing_slash,
        tiles::collection_tileset,
        tiles::tile,
        tiles::collection_coverage_tilesets: also_with_trailing_slash,
        tiles::collection_coverage_tileset,
        tiles::coverage_tile,
        tms::tile_matrix_sets: also_with_trailing_slash,
        tms::tile_matrix_set,
    );
    // `HEAD` only on the landing page, which has its own, cheap handler; see `reject_head_requests`.
    // axum refuses a route layer on a router without routes, e.g. if the filter switched all off.
    let get_routes = if get_routes.get_openapi().paths.paths.is_empty() {
        get_routes
    } else {
        get_routes.route_layer(middleware::from_fn(reject_head_requests))
    };

    let routes = routes!(get_routes, filter, common::landing_page);
    // the landing page is documented with a trailing slash, and also served without it and with `HEAD`
    let routes = if is_routed(&routes, "/{dataConnectorId}/{layerId}/") {
        routes
            .route(
                "/{dataConnectorId}/{layerId}",
                get(common::landing_page::<C>).head(common::landing_page_head::<C>),
            )
            .route(
                "/{dataConnectorId}/{layerId}/",
                head(common::landing_page_head::<C>),
            )
    } else {
        routes
    };

    routes
        // so the CORS middleware also covers paths without a route
        .route(
            "/{dataConnectorId}/{layerId}/{*rest}",
            any(not_found_handler),
        )
        .layer(middleware::from_fn(cors::cors_middleware))
}

/// Whether `router` has a route for `path`, i.e. whether the route filter let it through.
fn is_routed<S>(router: &OpenApiRouter<S>, path: &str) -> bool
where
    S: Send + Sync + Clone + 'static,
{
    router.get_openapi().paths.paths.contains_key(path)
}

#[derive(OpenApi)]
#[openapi(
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
