//! Requests to the remote services of data connectors, with errors that name the URL.

use crate::error::{is_transient_http_status, reqwest_transience};
use geoengine_error::{Classification, ClassifiedError, ErrorLevel};
use reqwest::{RequestBuilder, StatusCode};
use serde::de::DeserializeOwned;
use snafu::{ResultExt, Snafu};
use std::fmt;
use url::Url;

/// Errors of a request to the remote service of a data connector.
///
/// The service is not the caller's fault, so its errors are [`external`](geoengine_error::ErrorKind::External),
/// and transient if retrying may help.
#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(context(suffix(false)), visibility(pub(crate)), module(remote_error))]
#[classify(strict)]
pub enum RemoteRequestError {
    #[snafu(display("Cannot join the path '{path}' to the URL '{base}'"))]
    #[classify(internal)]
    JoinUrl {
        base: RedactedUrl,
        path: String,
        source: url::ParseError,
    },

    #[snafu(display("Cannot build the request"))]
    #[classify(internal)]
    BuildRequest { source: reqwest::Error },

    #[snafu(display("The request to '{url}' failed"))]
    #[classify(external, transience = reqwest_transience)]
    SendRequest {
        url: RedactedUrl,
        source: reqwest::Error,
    },

    #[snafu(display("The response of '{url}' (HTTP status {status}) cannot be read"))]
    #[classify(external, transience = reqwest_transience)]
    ReadResponse {
        url: RedactedUrl,
        status: StatusCode,
        source: reqwest::Error,
    },

    /// The service answered with a status that is not a success.
    ///
    /// The body of the response is left out, since it may hold secrets, e.g. of a token request.
    #[snafu(display("The service at '{url}' answered with HTTP status {status}"))]
    #[classify(with = response_classification(status))]
    ErrorStatus {
        url: RedactedUrl,
        status: StatusCode,
    },

    /// The body of a success response cannot be parsed.
    #[snafu(display(
        "The response of '{url}' (HTTP status {status}) is not JSON of the expected format"
    ))]
    #[classify(with = response_classification(status))]
    ParseJsonResponse {
        url: RedactedUrl,
        status: StatusCode,
        source: serde_json::Error,
    },
}

/// An unexpected response is the fault of the service, and transient if its status says that
/// retrying may help.
#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "the classification gets the field by reference"
)]
fn response_classification(status: &StatusCode) -> ErrorLevel<'static> {
    let classification = Classification::external();
    if is_transient_http_status(*status) {
        classification.transient().into()
    } else {
        classification.into()
    }
}

/// A URL without credentials and query, so that it can be shown in errors and logs without
/// leaking secrets, e.g. API keys in the query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedactedUrl(Url);

impl From<&Url> for RedactedUrl {
    fn from(url: &Url) -> Self {
        let mut url = url.clone();
        // only fails for URLs that cannot have credentials, which then have none
        let _ = url.set_username("");
        let _ = url.set_password(None);
        url.set_query(None);
        url.set_fragment(None);
        Self(url)
    }
}

impl fmt::Display for RedactedUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

/// Joins `path` to `base`, e.g. the base URL of a data connector.
///
/// # Errors
/// Returns an error if the joined URL is invalid.
pub fn join_url(base: &Url, path: &str) -> Result<Url, RemoteRequestError> {
    base.join(path)
        .context(remote_error::JoinUrl { base, path })
}

/// Sends `request` and deserializes the JSON body of its response if its status is a success.
///
/// The status is checked first, since an error response is no JSON of type `T`, e.g. an HTML
/// error page or a token endpoint that answers `401 {"error":"invalid_grant"}`: its status is
/// the error, not the format of its body.
///
/// # Errors
/// Returns an error if the request cannot be sent, the status of its response is not a success
/// or its body is not JSON of type `T`.
pub async fn fetch_json<T: DeserializeOwned>(
    request: RequestBuilder,
) -> Result<T, RemoteRequestError> {
    let (url, response) = send_successfully(request).await?;
    let status = response.status();
    let body = response
        .bytes()
        .await
        .map_err(reqwest::Error::without_url)
        .context(remote_error::ReadResponse {
            url: url.clone(),
            status,
        })?;
    serde_json::from_slice(&body).context(remote_error::ParseJsonResponse { url, status })
}

/// Sends `request` and returns the body of its response as text if its status is a success.
///
/// # Errors
/// Returns an error if the request cannot be sent, the status of its response is not a success
/// or its body cannot be read.
pub async fn fetch_text(request: RequestBuilder) -> Result<String, RemoteRequestError> {
    let (url, response) = send_successfully(request).await?;
    let status = response.status();
    response
        .text()
        .await
        .map_err(reqwest::Error::without_url)
        .context(remote_error::ReadResponse { url, status })
}

/// Sends `request` and returns the URL of the request, without credentials and query, with the
/// stream of the body of its response if its status is a success.
///
/// # Errors
/// Returns an error if the request cannot be sent or the status of its response is not a
/// success.
pub async fn fetch_stream(
    request: RequestBuilder,
) -> Result<(RedactedUrl, reqwest::Response), RemoteRequestError> {
    send_successfully(request).await
}

/// Sends `request` and returns its URL, without credentials and query, with the response if its
/// status is a success.
///
/// The body of an error response is left out, since it may hold secrets, e.g. of a token request.
async fn send_successfully(
    request: RequestBuilder,
) -> Result<(RedactedUrl, reqwest::Response), RemoteRequestError> {
    let (url, response) = send(request).await?;
    let status = response.status();
    snafu::ensure!(
        status.is_success(),
        remote_error::ErrorStatus { url, status }
    );
    Ok((url, response))
}

/// Sends `request` and returns its URL, without credentials and query, with the response.
///
/// The errors of `reqwest` lose their URL, since it may hold secrets in its query.
async fn send(
    request: RequestBuilder,
) -> Result<(RedactedUrl, reqwest::Response), RemoteRequestError> {
    let (client, request) = request.build_split();
    let request = request
        .map_err(reqwest::Error::without_url)
        .context(remote_error::BuildRequest)?;
    let url = RedactedUrl::from(request.url());
    let response = client
        .execute(request)
        .await
        .map_err(reqwest::Error::without_url)
        .context(remote_error::SendRequest { url: url.clone() })?;
    Ok((url, response))
}

#[cfg(test)]
mod tests {
    use super::*;
    use geoengine_error::{ErrorKind, ErrorReport};
    use httptest::{Expectation, Server, matchers::request, responders};

    #[derive(Debug, serde::Deserialize)]
    struct Collection {
        #[allow(dead_code)]
        id: String,
    }

    #[tokio::test]
    async fn it_names_the_url_without_secrets_and_the_status_of_an_error_response() {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/collections")).respond_with(
                responders::status_code(500).body("<html>Internal Server Error</html>"),
            ),
        );
        let mut url = Url::parse(&server.url_str("/collections?api_key=secret"))
            .expect("the URL of the test server should be valid");
        url.set_username("user")
            .expect("an HTTP URL should take a username");

        let error = fetch_json::<Collection>(reqwest::Client::new().get(url))
            .await
            .expect_err("the service should answer with an error");

        assert!(matches!(error, RemoteRequestError::ErrorStatus { .. }));
        assert_eq!(
            ErrorReport::new(&error).to_string(),
            format!(
                "The service at '{url}' answered with HTTP status 500 Internal Server Error",
                url = server.url_str("/collections"),
            )
        );
        assert_eq!(error.kind(), ErrorKind::External);
        assert!(error.is_transient());
    }

    #[tokio::test]
    async fn it_blames_the_service_for_invalid_json() {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/collections"))
                .respond_with(responders::status_code(200).body(r#"{"name": "no id"}"#)),
        );

        let error =
            fetch_json::<Collection>(reqwest::Client::new().get(server.url_str("/collections")))
                .await
                .expect_err("the body should lack the field `id`");

        assert_eq!(
            ErrorReport::new(&error).to_string(),
            indoc::formatdoc! {"
                The response of '{url}' (HTTP status 200 OK) is not JSON of the expected format
                  1: missing field `id` at line 1 column 17",
                url = server.url_str("/collections"),
            }
        );
        assert_eq!(error.kind(), ErrorKind::External);
        assert!(!error.is_transient());
    }

    #[tokio::test]
    async fn it_reports_an_error_status_without_the_body() {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("POST", "/token")).respond_with(
                responders::status_code(401).body(r#"{"error":"invalid_grant","secret":"s3cr3t"}"#),
            ),
        );
        let url = Url::parse(&server.url_str("/token?client_secret=secret"))
            .expect("the URL of the test server should be valid");

        let error = fetch_json::<Collection>(reqwest::Client::new().post(url))
            .await
            .expect_err("the token request should be refused");

        assert!(matches!(
            error,
            RemoteRequestError::ErrorStatus {
                status: StatusCode::UNAUTHORIZED,
                ..
            }
        ));
        assert_eq!(
            ErrorReport::new(&error).to_string(),
            format!(
                "The service at '{url}' answered with HTTP status 401 Unauthorized",
                url = server.url_str("/token"),
            )
        );
        assert_eq!(error.kind(), ErrorKind::External);
        assert!(!error.is_transient());
    }

    #[tokio::test]
    async fn it_retries_error_statuses_that_may_pass() {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/collections"))
                .respond_with(responders::status_code(429)),
        );

        let error =
            fetch_json::<Collection>(reqwest::Client::new().get(server.url_str("/collections")))
                .await
                .expect_err("the service should answer with too many requests");

        assert!(matches!(error, RemoteRequestError::ErrorStatus { .. }));
        assert_eq!(error.kind(), ErrorKind::External);
        assert!(error.is_transient());
    }

    #[tokio::test]
    async fn it_classifies_error_statuses_by_whether_retrying_may_help() {
        for (status, transient) in [
            (500, true),
            (502, true),
            (503, true),
            (504, true),
            (429, true),
            (408, true),
            (400, false),
            (403, false),
            (404, false),
        ] {
            let server = Server::run();
            server.expect(
                Expectation::matching(request::method_path("GET", "/collections"))
                    .respond_with(responders::status_code(status)),
            );

            let error = fetch_text(reqwest::Client::new().get(server.url_str("/collections")))
                .await
                .expect_err("the service should answer with an error status");

            assert!(
                matches!(error, RemoteRequestError::ErrorStatus { .. }),
                "status {status}"
            );
            assert_eq!(error.kind(), ErrorKind::External, "status {status}");
            assert_eq!(error.is_transient(), transient, "status {status}");
        }
    }

    #[tokio::test]
    async fn it_does_not_stream_the_body_of_an_error_response() {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/data.tsv"))
                .respond_with(responders::status_code(404).body("not found")),
        );

        let error = fetch_stream(reqwest::Client::new().get(server.url_str("/data.tsv")))
            .await
            .expect_err("the service should answer with not found");

        assert!(matches!(
            error,
            RemoteRequestError::ErrorStatus {
                status: StatusCode::NOT_FOUND,
                ..
            }
        ));
        assert!(!error.is_transient());
    }

    #[tokio::test]
    async fn it_parses_the_body_of_a_success_status() {
        let server = Server::run();
        server.expect(
            Expectation::matching(request::method_path("GET", "/collections"))
                .respond_with(responders::status_code(200).body(r#"{"id": "c1"}"#)),
        );

        let collection =
            fetch_json::<Collection>(reqwest::Client::new().get(server.url_str("/collections")))
                .await;

        assert!(collection.is_ok());
    }

    #[tokio::test]
    async fn it_retries_requests_that_cannot_reach_the_service() {
        // nothing listens on the discard port
        let url = Url::parse("http://127.0.0.1:9/collections?api_key=secret")
            .expect("the URL should be valid");

        let error = fetch_json::<Collection>(reqwest::Client::new().get(url))
            .await
            .expect_err("nothing should listen on the port");

        assert!(
            ErrorReport::new(&error)
                .to_string()
                .starts_with("The request to 'http://127.0.0.1:9/collections' failed\n")
        );
        assert!(!ErrorReport::new(&error).to_string().contains("secret"));
        assert_eq!(error.kind(), ErrorKind::External);
        assert!(error.is_transient());
    }
}
