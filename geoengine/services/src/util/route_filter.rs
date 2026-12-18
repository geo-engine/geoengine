//! Switches API routes off per deployment, configured in `[web.routes]`.
//!
//! The route functions register a handler only if its route is active ([`add_routes`], used by
//! the `routes!` macro), so switched-off routes are neither in the router nor in the served specs.
//! [`RouteFilter::check`] checks the configuration against the complete specs at startup.

use crate::api::apidoc::ApiSpecs;
use axum::http::Method;
use serde::Deserialize;
use snafu::Snafu;
use std::fmt;
use std::str::FromStr;
use utoipa::openapi::PathItem;
use utoipa::openapi::path::{Operation, Paths};
use utoipa_axum::router::{OpenApiRouter, UtoipaMethodRouter};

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
    /// Whether this pattern matches `route`, whose path is the full path as in the spec.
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
    /// The path the routes being registered are nested at, e.g. `/ogc`, so path patterns see the
    /// full path of a route.
    #[serde(skip)]
    prefix: String,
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
            prefix: String::new(),
        }
    }

    /// The filter for routes that are nested at `prefix`.
    #[must_use]
    pub fn nested(&self, prefix: &str) -> Self {
        let mut filter = self.clone();
        filter.prefix.push_str(prefix);
        filter
    }

    /// Whether `route` is served. Its path is relative to the prefix of this filter.
    pub fn is_active(&self, route: &ApiRoute) -> bool {
        let path = format!("{}{}", self.prefix, route.path);
        let route = ApiRoute {
            path: &path,
            ..*route
        };
        self.allow.iter().any(|pattern| pattern.matches(&route))
            && !self.deny.iter().any(|pattern| pattern.matches(&route))
    }

    /// Checks the patterns against the complete `specs`: fails if a pattern matches no route or if
    /// an essential route would be switched off.
    pub fn check(&self, specs: &ApiSpecs) -> Result<(), RouteFilterError> {
        let routes = routes_of(&specs.openapi.paths)
            .chain(routes_of(&specs.ebv.paths))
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

        let essential_routes = routes
            .iter()
            .filter(|route| route.tags.iter().any(|tag| tag == ESSENTIAL_TAG))
            .filter(|route| !self.is_active(route))
            .map(|route| format!("{} {}", route.method, route.path))
            .collect::<Vec<_>>();
        if !essential_routes.is_empty() {
            return EssentialRoutes {
                routes: essential_routes.join(", "),
            }
            .fail();
        }

        Ok(())
    }
}

/// Whether a handler is also served under its path with a trailing slash, which is not part of
/// the spec. Some OGC clients request paths that way.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrailingSlash {
    NotServed,
    AlsoServed,
}

/// Adds the route of a handler to `router` if `filter` lets it through. Used by the `routes!`
/// macro in `util/server.rs`.
pub fn add_routes<S>(
    router: OpenApiRouter<S>,
    filter: &RouteFilter,
    routes: UtoipaMethodRouter<S>,
    trailing_slash: TrailingSlash,
) -> OpenApiRouter<S>
where
    S: Send + Sync + Clone + 'static,
{
    let (_, paths, method_router) = &routes;
    if !routes_of(paths).all(|route| filter.is_active(&route)) {
        return router;
    }

    let aliases = match trailing_slash {
        TrailingSlash::NotServed => vec![],
        TrailingSlash::AlsoServed => paths
            .paths
            .keys()
            .map(|path| (format!("{path}/"), method_router.clone()))
            .collect(),
    };

    aliases
        .into_iter()
        .fold(router.routes(routes), |router, (alias, method_router)| {
            router.route(&alias, method_router)
        })
}

/// A route of the API as the OpenAPI spec documents it.
#[derive(Debug, Clone, Copy)]
pub struct ApiRoute<'a> {
    pub method: &'static Method,
    /// The path template, e.g. `/ml/models/{model_name}`.
    pub path: &'a str,
    pub tags: &'a [String],
}

/// All routes of `paths`.
pub fn routes_of(paths: &Paths) -> impl Iterator<Item = ApiRoute<'_>> {
    paths.paths.iter().flat_map(|(path, item)| {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::apidoc::api_specs;
    use crate::contexts::PostgresContext;
    use tokio_postgres::NoTls;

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
            prefix: String::new(),
        }
    }

    fn route<'a>(method: &'static Method, path: &'a str, tags: &'a [String]) -> ApiRoute<'a> {
        ApiRoute { method, path, tags }
    }

    /// The paths of the main spec the server serves with `filter`.
    fn served_paths(filter: &RouteFilter) -> Vec<String> {
        crate::server::api::<PostgresContext<NoTls>>(true, filter)
            .specs
            .openapi
            .paths
            .paths
            .into_keys()
            .collect()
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
    fn it_matches_path_patterns_on_the_full_path_of_nested_routes() {
        let ogc = ["OGC API".to_owned()];
        let collections = route(
            &Method::GET,
            "/{dataConnectorId}/{layerId}/collections",
            &ogc,
        );

        let deny_ogc = filter(&["*"], &["/ogc/*"]);
        assert!(deny_ogc.is_active(&collections));
        assert!(!deny_ogc.nested("/ogc").is_active(&collections));
    }

    #[test]
    fn it_lets_every_route_through_by_default() {
        let specs = api_specs();
        RouteFilter::all()
            .check(&specs)
            .expect("the default filter is valid");

        let inactive = routes_of(&specs.openapi.paths)
            .chain(routes_of(&specs.ebv.paths))
            .filter(|route| !RouteFilter::all().is_active(route))
            .map(|route| format!("{} {}", route.method, route.path))
            .collect::<Vec<_>>();
        assert!(inactive.is_empty(), "every route needs a tag: {inactive:?}");
    }

    #[test]
    fn it_serves_only_the_active_routes() {
        let paths = served_paths(&filter(&["*"], &["ML", "/layerDb/*", "OGC API"]));

        assert!(paths.iter().any(|path| path == "/layers/collections"));
        assert!(paths.iter().any(|path| path == "/available"));
        assert!(
            !paths.iter().any(|path| path.starts_with("/ml/")
                || path.starts_with("/layerDb/")
                || path.starts_with("/ogc/")),
            "{paths:?}"
        );

        assert_eq!(
            served_paths(&RouteFilter::all()),
            served_paths_of_the_repository()
        );
    }

    fn served_paths_of_the_repository() -> Vec<String> {
        api_specs().openapi.paths.paths.into_keys().collect()
    }

    #[test]
    fn it_rejects_patterns_that_match_no_route() {
        let error = filter(&["*"], &["Sesion", "/ml/*", "/nothing/*"])
            .check(&api_specs())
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
            .check(&specs)
            .expect_err("the session routes are essential");
        assert!(matches!(error, RouteFilterError::EssentialRoutes { .. }));
        assert!(error.to_string().contains("POST /anonymous"), "{error}");

        let error = filter(&["ML"], &[])
            .check(&specs)
            .expect_err("allowing only ML switches off the session routes");
        assert!(matches!(error, RouteFilterError::EssentialRoutes { .. }));

        filter(&["*"], &["ML"])
            .check(&specs)
            .expect("ML can be switched off");
    }
}
