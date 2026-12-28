use crate::util::route_filter::RouteFilter;
use crate::util::server::AppState;
use crate::util::server::routes;
use crate::{
    api::model::responses::UnauthorizedAdminResponse, contexts::ApplicationContext, error::Result,
};
use axum::extract::{FromRequestParts, State};
use axum::http::StatusCode;
use utoipa_axum::router::OpenApiRouter;

pub(crate) fn init_cache_routes<C>(filter: &RouteFilter) -> OpenApiRouter<AppState<C>>
where
    C: ApplicationContext,
    C::Session: FromRequestParts<AppState<C>> + Send,
{
    routes!(OpenApiRouter::new(), filter, clear_handler,)
}

/// Clear operator results, STAC query metadata and GDAL worker caches.
///
/// Requires an administrator. Caching remains enabled, with unchanged capacities and lifetimes.
/// Waits for every GDAL worker to close its dataset and clear its remote file caches.
/// Run without concurrent queries for comparable fresh-access measurements: concurrent work
/// can repopulate caches during clearance. Does not clear Wildlive's persistent database cache,
/// operating-system caches, or caches in clients, proxies and upstream services.
#[utoipa::path(
    tag = "Cache",
    post,
    path = "/cache/clear",
    responses(
        (status = 204, description = "Caches cleared; all GDAL workers have acknowledged clearance."),
        (status = 401, response = UnauthorizedAdminResponse),
        (status = 500, description = "Cache clearance failed; some caches may already have been cleared.")
    ),
    security(("session_token" = []))
)]
async fn clear_handler<C: ApplicationContext>(
    State(state): State<AppState<C>>,
    session: C::Session,
) -> Result<StatusCode> {
    state.app_ctx.clear_caches(session).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
mod tests {
    use crate::{
        contexts::{PostgresContext, Session},
        ge_context,
        users::UserAuth,
        util::tests::{
            Bearer, TestRequest, admin_login, read_body, register_ndvi_processing_graph_helper,
            send_test_request,
        },
    };
    use axum::http::header;
    use tokio_postgres::NoTls;

    #[ge_context::test]
    async fn it_requires_admin_and_completes_clearance(app_ctx: PostgresContext<NoTls>) {
        let response =
            send_test_request(TestRequest::post().uri("/cache/clear"), app_ctx.clone()).await;
        assert_eq!(response.status(), 401);

        let anonymous = app_ctx.create_anonymous_session().await.unwrap();
        let response = send_test_request(
            TestRequest::post().uri("/cache/clear").append_header((
                header::AUTHORIZATION,
                Bearer::new(anonymous.id().to_string()),
            )),
            app_ctx.clone(),
        )
        .await;
        assert_eq!(response.status(), 403);

        let admin = admin_login(&app_ctx).await;
        // Repeated clearing is supported; caching is not disabled by the endpoint.
        for _ in 0..2 {
            let response = send_test_request(
                TestRequest::post()
                    .uri("/cache/clear")
                    .append_header((header::AUTHORIZATION, Bearer::new(admin.id().to_string()))),
                app_ctx.clone(),
            )
            .await;
            assert_eq!(response.status(), 204);
        }
    }

    /// The endpoint clears what the server keeps for reading raster files, not only the pool's
    /// and the tile caches.
    #[ge_context::test]
    async fn it_clears_the_raster_header_cache(app_ctx: PostgresContext<NoTls>) {
        use crate::contexts::{ApplicationContext, SessionContext};
        use crate::layers::storage::LayerProviderDb;
        use geoengine_datatypes::primitives::CacheHint;
        use geoengine_operators::source::level_reader::{HeaderReader, RasterInfo, ReadHeader};

        let admin = admin_login(&app_ctx).await;
        let headers = app_ctx
            .session_context(admin.clone())
            .db()
            .raster_io()
            .headers
            .clone();
        let info = RasterInfo {
            data_type: geoengine_datatypes::raster::RasterDataType::U8,
            spatial_reference:
                geoengine_datatypes::spatial_reference::SpatialReferenceOption::Unreferenced,
            geo_transform: None,
            no_data_value: None,
            levels: vec![],
        };
        let header = ReadHeader {
            info,
            reader: HeaderReader::Gdal,
        };
        headers.put("a".into(), header, CacheHint::seconds(60));
        assert!(headers.get("a").is_some());

        let response = send_test_request(
            TestRequest::post()
                .uri("/cache/clear")
                .append_header((header::AUTHORIZATION, Bearer::new(admin.id().to_string()))),
            app_ctx.clone(),
        )
        .await;
        assert_eq!(response.status(), 204);

        assert!(headers.get("a").is_none());
    }

    /// With `[cache] block_reads` reading its files through blocks, the second map reads its blocks and header again.
    #[ge_context::test]
    async fn it_renders_the_same_map_after_clearing(app_ctx: PostgresContext<NoTls>) {
        let admin = admin_login(&app_ctx).await;
        let (_, id) = register_ndvi_processing_graph_helper(&app_ctx).await;
        let auth = (header::AUTHORIZATION, Bearer::new(admin.id().to_string()));
        let get_map = async || {
            let response = send_test_request(
                TestRequest::get()
                    .uri(&format!("/wms/{id}?request=GetMap&service=WMS&version=1.3.0&layers={id}&bbox=20,-10,80,50&width=600&height=600&crs=EPSG:4326&styles=ssss&format=image/png&time=2014-01-01T00:00:00.0Z"))
                    .append_header(auth.clone()),
                app_ctx.clone(),
            )
            .await;
            assert_eq!(response.status(), 200);
            read_body(response).await
        };

        let before = get_map().await;
        let response = send_test_request(
            TestRequest::post()
                .uri("/cache/clear")
                .append_header(auth.clone()),
            app_ctx.clone(),
        )
        .await;
        assert_eq!(response.status(), 204);

        assert_eq!(get_map().await, before);
    }
}
