use std::fmt;

use actix_http::Payload;
use actix_web::{FromRequest, HttpRequest, web};
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use serde::de::DeserializeOwned;
use validator::Validate;

use crate::api::model::responses::ErrorResponse;
use crate::processing_graphs::bind::{Bindings, ParameterError};

/// A Json extractor that validates the content after deserialization
#[derive(Debug)]
pub struct ValidatedJson<T>(pub T);

impl<T> ValidatedJson<T> {
    /// Deconstruct to an inner value
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> AsRef<T> for ValidatedJson<T> {
    fn as_ref(&self) -> &T {
        &self.0
    }
}

impl<T> std::ops::Deref for ValidatedJson<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> FromRequest for ValidatedJson<T>
where
    T: DeserializeOwned + Validate + 'static,
{
    type Error = actix_web::Error;
    type Future = LocalBoxFuture<'static, Result<Self, Self::Error>>;

    #[inline]
    fn from_request(req: &HttpRequest, payload: &mut Payload) -> Self::Future {
        web::Json::<T>::from_request(req, payload)
            .map(|res: Result<web::Json<T>, _>| match res {
                Ok(data) => data
                    .validate()
                    .map(|()| ValidatedJson(data.into_inner()))
                    .map_err(|validation_errors| {
                        ErrorResponse {
                            error: "ValidationError".to_string(),
                            message: validation_errors_to_string(&validation_errors),
                        }
                        .into()
                    }),
                Err(e) => Err(e),
            })
            .boxed_local()
    }
}

/// A Query extractor that validates the content after deserialization
#[derive(PartialEq, Eq, PartialOrd, Ord)]
pub struct ValidatedQuery<T>(pub T);

impl<T> AsRef<T> for ValidatedQuery<T> {
    fn as_ref(&self) -> &T {
        &self.0
    }
}

impl<T> std::ops::Deref for ValidatedQuery<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T> std::ops::DerefMut for ValidatedQuery<T> {
    fn deref_mut(&mut self) -> &mut T {
        &mut self.0
    }
}

impl<T: fmt::Debug> fmt::Debug for ValidatedQuery<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl<T: fmt::Display> fmt::Display for ValidatedQuery<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl<T> ValidatedQuery<T>
where
    T: Validate,
{
    /// Deconstruct to an inner value.
    pub fn into_inner(self) -> T {
        self.0
    }
}

impl<T> FromRequest for ValidatedQuery<T>
where
    T: DeserializeOwned + Validate + 'static,
{
    type Error = actix_web::Error;
    type Future = LocalBoxFuture<'static, Result<Self, Self::Error>>;

    #[inline]
    fn from_request(
        req: &actix_web::HttpRequest,
        payload: &mut actix_web::dev::Payload,
    ) -> Self::Future {
        web::Query::<T>::from_request(req, payload)
            .map(|res: Result<web::Query<T>, _>| match res {
                Ok(data) => data
                    .validate()
                    .map(|()| ValidatedQuery(data.into_inner()))
                    .map_err(|validation_errors| {
                        ErrorResponse {
                            error: "ValidationError".to_string(),
                            message: validation_errors_to_string(&validation_errors),
                        }
                        .into()
                    }),
                Err(e) => Err(e),
            })
            .boxed_local()
    }
}

// TODO: Validated Extractors for Path and Form

fn validation_errors_to_string(validation_errors: &validator::ValidationErrors) -> String {
    // TODO: display struct, and list level errors
    validation_errors
        .field_errors()
        .iter()
        .map(|(field, errors)| {
            let error_string = errors
                .iter()
                .map(|e| e.code.to_string())
                .collect::<Vec<String>>()
                .join(", ");
            format!("{field}: invalid {error_string}\n")
        })
        .collect::<Vec<String>>()
        .join("\n")
}

/// Extracts the bindings of processing graph parameters from the query string of a request:
/// every query parameter `param.<name>=<value>` binds `value` to the parameter `name`.
///
/// It reads the raw query string, so it can be combined with any typed query extractor
/// (e.g. `web::Query<T>`), which ignores the `param.*` keys.
/// A parameter that is bound more than once is a client error of type `E`:
/// [`crate::error::Error`] for the REST API, [`crate::api::handlers::ogc::error::OgcApiError`]
/// for OGC API endpoints (see [`OgcQueryBindings`]).
///
/// Whether the names are declared is checked when binding, see [`crate::processing_graphs::bind`].
pub struct QueryBindings<E = crate::error::Error> {
    bindings: Bindings,
    error: std::marker::PhantomData<fn() -> E>,
}

/// [`QueryBindings`] that fail with an OGC API exception.
pub type OgcQueryBindings = QueryBindings<crate::api::handlers::ogc::error::OgcApiError>;

impl<E> QueryBindings<E> {
    /// The bindings
    pub fn into_inner(self) -> Bindings {
        self.bindings
    }
}

impl<E> From<Bindings> for QueryBindings<E> {
    fn from(bindings: Bindings) -> Self {
        Self {
            bindings,
            error: std::marker::PhantomData,
        }
    }
}

impl<E> std::ops::Deref for QueryBindings<E> {
    type Target = Bindings;

    fn deref(&self) -> &Bindings {
        &self.bindings
    }
}

impl<E> fmt::Debug for QueryBindings<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.bindings.fmt(f)
    }
}

impl<E> FromRequest for QueryBindings<E>
where
    E: From<ParameterError> + Into<actix_web::Error> + 'static,
{
    type Error = E;
    type Future = std::future::Ready<Result<Self, E>>;

    #[inline]
    fn from_request(req: &HttpRequest, _payload: &mut Payload) -> Self::Future {
        std::future::ready(
            Bindings::from_query_string(req.query_string())
                .map(|bindings| Self {
                    bindings,
                    error: std::marker::PhantomData,
                })
                .map_err(E::from),
        )
    }
}

/// The bindings of processing graph parameters of an OGC service request (WMS, WFS, WCS).
///
/// The keys of these services are case-insensitive (see
/// [`crate::api::ogc::util::OgcQueryExtractor`]), so the prefix `param.` matches in any case, e.g.
/// `PARAM.x=1` binds `x`. The name keeps its case. A parameter that is bound more than once, also
/// with prefixes in different cases, is a 400 error.
/// See [`Bindings::from_ogc_service_query_string`].
pub struct OgcServiceQueryBindings(Bindings);

impl OgcServiceQueryBindings {
    /// The bindings
    pub fn into_inner(self) -> Bindings {
        self.0
    }
}

impl std::ops::Deref for OgcServiceQueryBindings {
    type Target = Bindings;

    fn deref(&self) -> &Bindings {
        &self.0
    }
}

impl fmt::Debug for OgcServiceQueryBindings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl FromRequest for OgcServiceQueryBindings {
    type Error = crate::error::Error;
    type Future = std::future::Ready<Result<Self, crate::error::Error>>;

    #[inline]
    fn from_request(req: &HttpRequest, _payload: &mut Payload) -> Self::Future {
        std::future::ready(
            Bindings::from_ogc_service_query_string(req.query_string())
                .map(Self)
                .map_err(Into::into),
        )
    }
}

impl utoipa::IntoParams for OgcServiceQueryBindings {
    fn into_params(
        _parameter_in_provider: impl Fn() -> Option<utoipa::openapi::path::ParameterIn>,
    ) -> Vec<utoipa::openapi::path::Parameter> {
        vec![bindings_query_parameter()]
    }
}

impl<E> utoipa::IntoParams for QueryBindings<E> {
    fn into_params(
        _parameter_in_provider: impl Fn() -> Option<utoipa::openapi::path::ParameterIn>,
    ) -> Vec<utoipa::openapi::path::Parameter> {
        vec![bindings_query_parameter()]
    }
}

/// The `OpenAPI` description of the `param.*` query parameters.
///
/// `OpenAPI` cannot describe query parameters with a common prefix, so they are one free-form
/// object whose properties are exploded into the query (`style: form`, `explode: true`):
/// each property `param.<name>` becomes the query parameter `param.<name>=<value>`.
fn bindings_query_parameter() -> utoipa::openapi::path::Parameter {
    use utoipa::openapi::{
        ObjectBuilder, Required, Type,
        path::{ParameterBuilder, ParameterIn, ParameterStyle},
    };

    ParameterBuilder::new()
        .name("bindings")
        .parameter_in(ParameterIn::Query)
        .required(Required::False)
        .style(Some(ParameterStyle::Form))
        .explode(Some(true))
        .description(Some(
            "Values for the parameters of the processing graph, one query parameter \
             `param.<name>=<value>` per parameter, e.g. `param.threshold=5`. \
             The value is parsed by the declared type of the parameter and is at most 4096 bytes long. \
             A name that the graph does not declare is rejected with 400. \
             Without a binding, a parameter keeps its default.",
        ))
        .schema(Some(
            ObjectBuilder::new()
                .property_names(Some(
                    ObjectBuilder::new()
                        .schema_type(Type::String)
                        .pattern(Some("^param\\.[A-Za-z0-9_]+$")),
                ))
                .additional_properties(Some(ObjectBuilder::new().schema_type(Type::String)))
                .examples([serde_json::json!({ "param.threshold": "5" })]),
        ))
        .build()
}

#[cfg(test)]
mod tests {
    use super::*;
    use actix_web::test::TestRequest;

    #[tokio::test]
    async fn it_extracts_bindings_from_the_query_string() {
        let (req, mut payload) = TestRequest::get()
            .uri("/x?param.a=1&param.b=x%20y&other=2&param")
            .to_http_parts();
        let bindings = QueryBindings::<crate::error::Error>::from_request(&req, &mut payload)
            .await
            .unwrap();
        assert_eq!(bindings.to_query_string(), "param.a=1&param.b=x+y");

        let (req, mut payload) = TestRequest::get()
            .uri("/x?param.a=1&param.a=2")
            .to_http_parts();
        let error = OgcQueryBindings::from_request(&req, &mut payload)
            .await
            .unwrap_err();
        assert_eq!(
            actix_web::ResponseError::status_code(&error),
            actix_web::http::StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn it_extracts_ogc_service_bindings_with_any_case_of_the_prefix() {
        let (req, mut payload) = TestRequest::get()
            .uri("/x?PARAM.a=1&Param.B=2&param.c=3&REQUEST=GetMap&paramd=4")
            .to_http_parts();
        let bindings = OgcServiceQueryBindings::from_request(&req, &mut payload)
            .await
            .unwrap();
        assert_eq!(bindings.to_query_string(), "param.B=2&param.a=1&param.c=3");

        // REST endpoints keep the prefix case-sensitive
        let bindings = QueryBindings::<crate::error::Error>::from_request(&req, &mut payload)
            .await
            .unwrap();
        assert_eq!(bindings.to_query_string(), "param.c=3");

        let (req, mut payload) = TestRequest::get()
            .uri("/x?param.a=1&PARAM.a=2")
            .to_http_parts();
        let error = OgcServiceQueryBindings::from_request(&req, &mut payload)
            .await
            .unwrap_err();
        assert_eq!(
            actix_web::ResponseError::status_code(&error),
            actix_web::http::StatusCode::BAD_REQUEST
        );
    }
}
