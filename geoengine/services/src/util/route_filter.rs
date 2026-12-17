//! Switches API routes off per deployment, configured in `[web.routes]`.
//!
//! The router always contains every route. [`RouteFilter::disabled_routes`] picks the routes to
//! switch off from the complete OpenAPI specs, [`reject_disabled_routes`] answers requests to them
//! with `404`, and [`DisabledRoutes::remove_from`] removes them from the specs the server serves.

use axum::extract::{MatchedPath, NestedPath, Request, State};
use axum::http::{Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use snafu::Snafu;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use utoipa::openapi::path::Operation;
use utoipa::openapi::{OpenApi, PathItem};

/// Routes with this tag cannot be switched off, since every client needs them to get a session.
pub const ESSENTIAL_TAG: &str = "Session";

/// A pattern in which `*` matches any characters, also none. All other characters match
/// themselves, case-sensitively.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Wildcard(String);

impl Wildcard {
    pub fn new(pattern: impl Into<String>) -> Self {
        Self(pattern.into())
    }

    pub fn matches(&self, text: &str) -> bool {
        let mut parts = self.0.split('*');
        let first = parts.next().unwrap_or_default();
        let Some(mut rest) = text.strip_prefix(first) else {
            return false;
        };

        let mut parts = parts.collect::<Vec<_>>();
        let Some(last) = parts.pop() else {
            // no `*` at all
            return rest.is_empty();
        };

        for part in parts {
            let Some(start) = rest.find(part) else {
                return false;
            };
            rest = &rest[start + part.len()..];
        }

        rest.ends_with(last)
    }
}

impl fmt::Display for Wildcard {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A pattern of `[web.routes]`: with a leading `/` on the path of a route as in the OpenAPI spec,
/// e.g. `/ml/*`, otherwise on its tags, e.g. `OGC *`.
#[derive(Debug, Clone, PartialEq, Eq, serde_with::DeserializeFromStr)]
pub enum RoutePattern {
    Tag(Wildcard),
    Path(Wildcard),
}

impl RoutePattern {
    fn matches(&self, route: &ApiRoute) -> bool {
        match self {
            Self::Tag(pattern) => route.tags.iter().any(|tag| pattern.matches(tag)),
            Self::Path(pattern) => pattern.matches(route.path),
        }
    }
}

impl FromStr for RoutePattern {
    type Err = std::convert::Infallible;

    fn from_str(pattern: &str) -> Result<Self, Self::Err> {
        Ok(if pattern.starts_with('/') {
            Self::Path(Wildcard::new(pattern))
        } else {
            Self::Tag(Wildcard::new(pattern))
        })
    }
}

impl fmt::Display for RoutePattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tag(pattern) | Self::Path(pattern) => pattern.fmt(f),
        }
    }
}

/// Which routes of the API a deployment serves: a route is active if a pattern of `allow`
/// matches it and none of `deny` does.
#[derive(Debug, Clone, Deserialize)]
pub struct RouteFilter {
    pub allow: Vec<RoutePattern>,
    pub deny: Vec<RoutePattern>,
}

/// The route filter is invalid for the routes of the API.
#[derive(Debug, Snafu)]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum RouteFilterError {
    /// A pattern matches no route, e.g. because of a typo.
    #[snafu(display("No route matches {patterns}"))]
    UnmatchedPatterns { patterns: String },
    /// The filter would switch off routes every client needs.
    #[snafu(display("The {ESSENTIAL_TAG} routes {routes} cannot be switched off"))]
    EssentialRoutes { routes: String },
}

impl RouteFilter {
    /// Lets every route through.
    pub fn all() -> Self {
        Self {
            allow: vec![RoutePattern::Tag(Wildcard::new("*"))],
            deny: vec![],
        }
    }

    pub fn is_active(&self, route: &ApiRoute) -> bool {
        self.allow.iter().any(|pattern| pattern.matches(route))
            && !self.deny.iter().any(|pattern| pattern.matches(route))
    }

    /// The routes of `specs` that this filter switches off. Fails if a pattern matches no route or
    /// if an essential route would be switched off.
    pub fn disabled_routes(&self, specs: &[&OpenApi]) -> Result<DisabledRoutes, RouteFilterError> {
        let routes = specs
            .iter()
            .flat_map(|spec| api_routes(spec))
            .collect::<Vec<_>>();

        let unmatched_patterns = self
            .allow
            .iter()
            .chain(&self.deny)
            .filter(|pattern| !routes.iter().any(|route| pattern.matches(route)))
            .map(|pattern| format!("\"{pattern}\""))
            .collect::<Vec<_>>();
        if !unmatched_patterns.is_empty() {
            return UnmatchedPatterns {
                patterns: unmatched_patterns.join(", "),
            }
            .fail();
        }

        let disabled_routes = routes
            .into_iter()
            .filter(|route| !self.is_active(route))
            .collect::<Vec<_>>();

        let essential_routes = disabled_routes
            .iter()
            .filter(|route| route.tags.iter().any(|tag| tag == ESSENTIAL_TAG))
            .map(|route| format!("{} {}", route.method, route.path))
            .collect::<Vec<_>>();
        if !essential_routes.is_empty() {
            return EssentialRoutes {
                routes: essential_routes.join(", "),
            }
            .fail();
        }

        Ok(DisabledRoutes::from_iter(disabled_routes))
    }
}

/// A route of the API as the OpenAPI spec documents it.
#[derive(Debug, Clone, Copy)]
pub struct ApiRoute<'a> {
    pub method: &'static Method,
    /// The path template, e.g. `/ml/models/{model_name}`.
    pub path: &'a str,
    pub tags: &'a [String],
}

/// All routes of `spec`.
pub fn api_routes(spec: &OpenApi) -> impl Iterator<Item = ApiRoute<'_>> {
    spec.paths.paths.iter().flat_map(|(path, item)| {
        operations(item)
            .into_iter()
            .filter_map(move |(method, operation)| {
                operation.as_ref().map(|operation| ApiRoute {
                    method,
                    path,
                    tags: operation.tags.as_deref().unwrap_or_default(),
                })
            })
    })
}

fn operations(item: &PathItem) -> [(&'static Method, &Option<Operation>); 8] {
    [
        (&Method::GET, &item.get),
        (&Method::PUT, &item.put),
        (&Method::POST, &item.post),
        (&Method::DELETE, &item.delete),
        (&Method::OPTIONS, &item.options),
        (&Method::HEAD, &item.head),
        (&Method::PATCH, &item.patch),
        (&Method::TRACE, &item.trace),
    ]
}

fn operation_mut<'a>(item: &'a mut PathItem, method: &Method) -> Option<&'a mut Option<Operation>> {
    match *method {
        Method::GET => Some(&mut item.get),
        Method::PUT => Some(&mut item.put),
        Method::POST => Some(&mut item.post),
        Method::DELETE => Some(&mut item.delete),
        Method::OPTIONS => Some(&mut item.options),
        Method::HEAD => Some(&mut item.head),
        Method::PATCH => Some(&mut item.patch),
        Method::TRACE => Some(&mut item.trace),
        _ => None,
    }
}

/// The routes a [`RouteFilter`] switches off: the methods per path template.
#[derive(Debug, Default)]
pub struct DisabledRoutes(HashMap<String, HashSet<Method>>);

impl<'a> FromIterator<ApiRoute<'a>> for DisabledRoutes {
    fn from_iter<I: IntoIterator<Item = ApiRoute<'a>>>(routes: I) -> Self {
        let mut disabled = HashMap::<String, HashSet<Method>>::new();
        for route in routes {
            disabled
                .entry(without_trailing_slash(route.path).to_owned())
                .or_default()
                .insert(route.method.clone());
        }
        Self(disabled)
    }
}

impl DisabledRoutes {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Whether the route `method` `path` is disabled, with or without a trailing slash.
    pub fn contains(&self, method: &Method, path: &str) -> bool {
        self.0
            .get(without_trailing_slash(path))
            .is_some_and(|methods| methods.contains(method))
    }

    /// Whether `request` goes to a disabled route. The router serves some routes under more
    /// than one template than the spec documents: with a trailing slash, and `HEAD` with `GET`.
    fn contains_request(&self, request: &Request) -> bool {
        let Some(matched_path) = request.extensions().get::<MatchedPath>() else {
            return false;
        };
        // the matched path includes the prefix the API is nested at, e.g. `/api`
        let prefix = request
            .extensions()
            .get::<NestedPath>()
            .map_or("", NestedPath::as_str);
        let path = matched_path.as_str();
        let path = path.strip_prefix(prefix).unwrap_or(path);

        let method = if request.method() == Method::HEAD {
            &Method::GET
        } else {
            request.method()
        };

        self.contains(method, path)
    }

    /// Removes the disabled routes from `spec`, and the paths and tags left without a route.
    pub fn remove_from(&self, spec: &mut OpenApi) {
        for (path, item) in &mut spec.paths.paths {
            let Some(methods) = self.0.get(without_trailing_slash(path)) else {
                continue;
            };
            for method in methods {
                if let Some(operation) = operation_mut(item, method) {
                    *operation = None;
                }
            }
        }
        spec.paths.paths.retain(|_, item| {
            operations(item)
                .iter()
                .any(|(_, operation)| operation.is_some())
        });

        let used_tags = api_routes(spec)
            .flat_map(|route| route.tags.iter().cloned())
            .collect::<HashSet<_>>();
        if let Some(tags) = &mut spec.tags {
            tags.retain(|tag| used_tags.contains(&tag.name));
        }
    }
}

/// The router serves routes with and without a trailing slash, e.g. the OGC API landing page, whose
/// path in the spec has one, so routes are compared without it.
fn without_trailing_slash(path: &str) -> &str {
    match path.strip_suffix('/') {
        Some(path) if !path.is_empty() => path,
        _ => path,
    }
}

/// Answers requests to disabled routes with `404`, as if the route did not exist.
pub async fn reject_disabled_routes(
    State(disabled_routes): State<Arc<DisabledRoutes>>,
    request: Request,
    next: Next,
) -> Response {
    if disabled_routes.contains_request(&request) {
        return StatusCode::NOT_FOUND.into_response();
    }
    next.run(request).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::apidoc::api_specs;

    fn filter(allow: &[&str], deny: &[&str]) -> RouteFilter {
        let parse = |patterns: &[&str]| {
            patterns
                .iter()
                .map(|pattern| pattern.parse().expect("parsing is infallible"))
                .collect()
        };
        RouteFilter {
            allow: parse(allow),
            deny: parse(deny),
        }
    }

    fn route<'a>(method: &'static Method, path: &'a str, tags: &'a [String]) -> ApiRoute<'a> {
        ApiRoute { method, path, tags }
    }

    #[test]
    fn it_matches_wildcards() {
        let ogc = Wildcard::new("OGC *");
        assert!(ogc.matches("OGC API"));
        assert!(ogc.matches("OGC WCS"));
        assert!(!ogc.matches("ML"));
        assert!(!ogc.matches("ogc API"));

        let ml = Wildcard::new("/ml/*");
        assert!(ml.matches("/ml/models/{model_name}"));
        assert!(ml.matches("/ml/"));
        assert!(!ml.matches("/ml"));

        assert!(Wildcard::new("*").matches(""));
        assert!(Wildcard::new("*").matches("anything"));
        assert!(Wildcard::new("/a*b*c").matches("/abc"));
        assert!(Wildcard::new("/a*b*c").matches("/a-b-b-c"));
        assert!(!Wildcard::new("/a*b*c").matches("/a-c-b"));
        assert!(Wildcard::new("ML").matches("ML"));
        assert!(!Wildcard::new("ML").matches("MLX"));
    }

    #[test]
    fn it_parses_tag_and_path_patterns() {
        assert_eq!(
            "/ml/*"
                .parse::<RoutePattern>()
                .expect("parsing is infallible"),
            RoutePattern::Path(Wildcard::new("/ml/*"))
        );
        assert_eq!(
            "OGC *"
                .parse::<RoutePattern>()
                .expect("parsing is infallible"),
            RoutePattern::Tag(Wildcard::new("OGC *"))
        );
    }

    #[test]
    fn it_lets_routes_through_that_allow_matches_and_deny_does_not() {
        let ml = ["ML".to_owned()];
        let ogc = ["OGC WMS".to_owned()];
        let ml_route = route(&Method::GET, "/ml/models", &ml);
        let wms_route = route(&Method::GET, "/wms/{workflow}", &ogc);

        assert!(RouteFilter::all().is_active(&ml_route));

        let deny_ml = filter(&["*"], &["ML"]);
        assert!(!deny_ml.is_active(&ml_route));
        assert!(deny_ml.is_active(&wms_route));

        // deny wins over allow
        assert!(!filter(&["ML"], &["/ml/*"]).is_active(&ml_route));

        // tag and path patterns in the same list
        let only_ogc_and_ml = filter(&["OGC *", "/ml/models"], &[]);
        assert!(only_ogc_and_ml.is_active(&ml_route));
        assert!(only_ogc_and_ml.is_active(&wms_route));
        assert!(!only_ogc_and_ml.is_active(&route(&Method::GET, "/cache", &[])));
    }

    #[test]
    fn it_lets_every_route_through_by_default() {
        let specs = api_specs();
        let disabled = RouteFilter::all()
            .disabled_routes(&[&specs.openapi, &specs.ebv])
            .expect("the default filter is valid");
        assert!(disabled.is_empty(), "every route needs a tag: {disabled:?}");
    }

    #[test]
    fn it_disables_the_denied_routes() {
        let specs = api_specs();
        let disabled = filter(&["*"], &["ML", "/layerDb/*"])
            .disabled_routes(&[&specs.openapi, &specs.ebv])
            .expect("the filter is valid");

        assert!(disabled.contains(&Method::GET, "/ml/models"));
        assert!(disabled.contains(&Method::POST, "/ml/models"));
        assert!(disabled.contains(&Method::GET, "/layerDb/providers"));
        assert!(!disabled.contains(&Method::GET, "/layers/collections"));
        assert!(!disabled.contains(&Method::GET, "/available"));
    }

    #[test]
    fn it_disables_routes_with_and_without_a_trailing_slash() {
        let specs = api_specs();
        let disabled = filter(&["*"], &["OGC API"])
            .disabled_routes(&[&specs.openapi])
            .expect("the filter is valid");

        // the landing page is documented with a trailing slash
        assert!(disabled.contains(&Method::GET, "/ogc/{dataConnectorId}/{layerId}/"));
        assert!(disabled.contains(&Method::GET, "/ogc/{dataConnectorId}/{layerId}"));
        assert!(disabled.contains(
            &Method::GET,
            "/ogc/{dataConnectorId}/{layerId}/collections/"
        ));
        assert!(!disabled.contains(&Method::GET, "/"));

        let mut openapi = specs.openapi.clone();
        disabled.remove_from(&mut openapi);
        assert!(
            !openapi
                .paths
                .paths
                .keys()
                .any(|path| path.starts_with("/ogc/"))
        );
    }

    #[test]
    fn it_rejects_patterns_that_match_no_route() {
        let specs = api_specs();
        let error = filter(&["*"], &["Sesion", "/ml/*", "/nothing/*"])
            .disabled_routes(&[&specs.openapi, &specs.ebv])
            .expect_err("the typos match no route");
        assert_eq!(
            error.to_string(),
            "No route matches \"Sesion\", \"/nothing/*\""
        );
    }

    #[test]
    fn it_does_not_switch_off_the_session_routes() {
        let specs = api_specs();

        let error = filter(&["*"], &["Session"])
            .disabled_routes(&[&specs.openapi, &specs.ebv])
            .expect_err("the session routes are essential");
        assert!(matches!(error, RouteFilterError::EssentialRoutes { .. }));
        assert!(error.to_string().contains("POST /anonymous"), "{error}");

        let error = filter(&["ML"], &[])
            .disabled_routes(&[&specs.openapi, &specs.ebv])
            .expect_err("allowing only ML switches off the session routes");
        assert!(matches!(error, RouteFilterError::EssentialRoutes { .. }));
    }

    #[test]
    fn it_removes_the_disabled_routes_from_the_spec() {
        let specs = api_specs();
        let mut openapi = specs.openapi.clone();
        filter(&["*"], &["ML"])
            .disabled_routes(&[&specs.openapi])
            .expect("the filter is valid")
            .remove_from(&mut openapi);

        assert!(
            !openapi
                .paths
                .paths
                .keys()
                .any(|path| path.starts_with("/ml/"))
        );
        let tags = api_routes(&openapi)
            .flat_map(|route| route.tags)
            .collect::<HashSet<_>>();
        assert!(!tags.iter().any(|tag| *tag == "ML"));
        assert!(tags.iter().any(|tag| *tag == "Session"));
        assert!(openapi.paths.paths.contains_key("/anonymous"));
    }
}
