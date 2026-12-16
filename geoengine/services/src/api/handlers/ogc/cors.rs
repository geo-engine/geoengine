use crate::config;
use axum::extract::Request;
use axum::http::header::{
    ACCESS_CONTROL_ALLOW_HEADERS, ACCESS_CONTROL_ALLOW_METHODS, ACCESS_CONTROL_ALLOW_ORIGIN,
    ACCESS_CONTROL_REQUEST_METHOD, HeaderMap, HeaderValue, InvalidHeaderValue, ORIGIN, VARY,
};
use axum::http::{Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};

/// Applies CORS headers to the given response headers based on the OGC configuration.
///
/// # Errors
///
/// Returns an error if any of the configured header values are invalid.
///
fn apply_cors_headers(
    headers: &mut HeaderMap,
    config: &config::CorsConfig,
) -> Result<(), InvalidHeaderValue> {
    if let Some(allowed_origin) = &config.allow_origin {
        headers.insert(
            ACCESS_CONTROL_ALLOW_ORIGIN,
            HeaderValue::from_str(allowed_origin.trim())?,
        );
    }
    if !config.allow_headers.is_empty() {
        headers.insert(
            ACCESS_CONTROL_ALLOW_HEADERS,
            HeaderValue::from_str(config.allow_headers.join(", ").trim())?,
        );
    }
    if !config.allow_methods.is_empty() {
        headers.insert(
            ACCESS_CONTROL_ALLOW_METHODS,
            HeaderValue::from_str(config.allow_methods.join(", ").trim())?,
        );
    }
    // This response depends on the request's Origin, so caches must not reuse the
    // same value for a different origin. Keeping `Vary: Origin` here prevents
    // cross-origin responses from being incorrectly served from cache.
    headers.insert(VARY, HeaderValue::from_static("Origin"));

    Ok(())
}

/// CORS middleware for handling preflight requests and applying CORS headers to OGC responses.
///
/// A missing OGC configuration is answered with its error, an invalid header value with `400`,
/// as actix did.
pub async fn cors_middleware(request: Request, next: Next) -> Response {
    let cors_config = match config::get_config_element::<config::Ogc>() {
        Ok(config) => config.cors,
        Err(error) => return error.into_response(),
    };
    let Some(cors_config) = cors_config else {
        // CORS is disabled: pass through downstream response
        return next.run(request).await;
    };

    let mut response = if is_preflight_request(&request) {
        // Short-circuit preflight: custom 204 response
        StatusCode::NO_CONTENT.into_response()
    } else {
        // CORS-enabled request: pass through downstream response with CORS headers
        next.run(request).await
    };

    match apply_cors_headers(response.headers_mut(), &cors_config) {
        Ok(()) => response,
        Err(error) => (StatusCode::BAD_REQUEST, error.to_string()).into_response(),
    }
}

/// Checks if the incoming request is a CORS preflight request.
///
/// A CORS preflight request is an HTTP OPTIONS request that includes the `Origin` header
/// and the `Access-Control-Request-Method` header, indicating that the browser is checking
/// if the actual request is allowed by the server's CORS policy.
fn is_preflight_request(request: &Request) -> bool {
    request.method() == Method::OPTIONS
        && request.headers().contains_key(ORIGIN)
        && request
            .headers()
            .contains_key(ACCESS_CONTROL_REQUEST_METHOD)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::util::tests::TestRequest;
    use axum::http::header;
    use tower::ServiceExt;

    /// An OGC route behind the CORS middleware that answers `status`.
    async fn send(request: TestRequest, method: Method, status: StatusCode) -> Response {
        let app = axum::Router::new()
            .route(
                "/ogc/{dataConnectorId}/{layerId}/collections/{collectionId}/map/tiles",
                axum::routing::on(
                    axum::routing::MethodFilter::try_from(method).unwrap(),
                    move || async move { status },
                ),
            )
            .layer(axum::middleware::from_fn(cors_middleware));
        app.oneshot(request.into_request()).await.unwrap()
    }

    #[tokio::test]
    async fn it_sets_cors_headers_for_ogc_requests() {
        let req = TestRequest::get()
            .uri("/ogc/123/456/collections/789/map/tiles")
            .insert_header((header::ORIGIN, "https://example.com"));

        let res = send(req, Method::GET, StatusCode::OK).await;

        assert_eq!(
            res.headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .and_then(|value| value.to_str().ok()),
            Some("*"),
        );
        assert_eq!(
            res.headers()
                .get(header::ACCESS_CONTROL_ALLOW_HEADERS)
                .and_then(|value| value.to_str().ok()),
            Some("Authorization, Content-Type"),
        );
        assert_eq!(
            res.headers()
                .get(header::ACCESS_CONTROL_ALLOW_METHODS)
                .and_then(|value| value.to_str().ok()),
            Some("GET, OPTIONS, HEAD"),
        );
        assert_eq!(
            res.headers()
                .get(header::VARY)
                .and_then(|value| value.to_str().ok()),
            Some("Origin"),
        );
    }

    #[tokio::test]
    async fn it_sets_cors_headers_for_options_preflight_requests() {
        let req = TestRequest::default()
            .method(Method::OPTIONS)
            .uri("/ogc/123/456/collections/789/map/tiles")
            .insert_header((header::ORIGIN, "https://example.com"))
            .insert_header((header::ACCESS_CONTROL_REQUEST_METHOD, "GET"))
            .insert_header((header::ACCESS_CONTROL_REQUEST_HEADERS, "Authorization"));

        // the route only answers GET: the middleware answers the preflight itself
        let res = send(req, Method::GET, StatusCode::OK).await;

        assert_eq!(res.status(), StatusCode::NO_CONTENT);
        assert_eq!(
            res.headers()
                .get(header::ACCESS_CONTROL_ALLOW_ORIGIN)
                .and_then(|value| value.to_str().ok()),
            Some("*"),
        );
        assert_eq!(
            res.headers()
                .get(header::ACCESS_CONTROL_ALLOW_HEADERS)
                .and_then(|value| value.to_str().ok()),
            Some("Authorization, Content-Type"),
        );
        assert_eq!(
            res.headers()
                .get(header::ACCESS_CONTROL_ALLOW_METHODS)
                .and_then(|value| value.to_str().ok()),
            Some("GET, OPTIONS, HEAD"),
        );
        assert_eq!(
            res.headers()
                .get(header::VARY)
                .and_then(|value| value.to_str().ok()),
            Some("Origin"),
        );
    }
}
