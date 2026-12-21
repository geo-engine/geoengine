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
use utoipa::openapi::PathItem;
use utoipa::openapi::path::{Operation, Paths};

/// Routes these patterns match cannot be switched off, since every client needs them: the UI
/// checks with `/available` whether the backend is up, and the `Session` routes give it a session.
pub const ESSENTIAL_PATTERNS: [&str; 2] = ["Session", "/available"];

/// A pattern of `[web.routes]`: with a leading `/` on the path of a route as in the OpenAPI spec,
/// e.g. `/ml/*`, otherwise on its tags, e.g. `OGC *`. `*` matches any characters, also none; all
/// other characters match themselves, case-sensitively.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(transparent)]
pub struct RoutePattern(String);

impl RoutePattern {
    pub fn new(pattern: impl Into<String>) -> Self {
        Self(pattern.into())
    }

    /// Whether this pattern matches `route`, whose path is the full path as in the spec.
    fn matches(&self, route: &ApiRoute) -> bool {
        pattern_matches(&self.0, route)
    }
}

/// Whether the `[web.routes]` pattern `pattern` matches `route`, see [`RoutePattern`].
fn pattern_matches(pattern: &str, route: &ApiRoute) -> bool {
    if pattern.starts_with('/') {
        wildcard_matches(pattern, route.path)
    } else {
        route.tags.iter().any(|tag| wildcard_matches(pattern, tag))
    }
}

/// Whether `route` cannot be switched off, see [`ESSENTIAL_PATTERNS`].
fn is_essential(route: &ApiRoute) -> bool {
    ESSENTIAL_PATTERNS
        .iter()
        .any(|pattern| pattern_matches(pattern, route))
}

impl fmt::Display for RoutePattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Whether `text` matches `pattern`, in which `*` matches any characters.
fn wildcard_matches(pattern: &str, text: &str) -> bool {
    let mut parts = pattern.split('*');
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

/// Which routes of the API a deployment serves: a route is active if a pattern of `allow`
/// matches it and none of `deny` does.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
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
    #[snafu(display("The essential routes {routes} cannot be switched off"))]
    EssentialRoutes { routes: String },
    /// Routes were registered without the filter, e.g. past the `routes!` macro.
    #[snafu(display("The routes {routes} are served although they are switched off"))]
    UnfilteredRoutes { routes: String },
}

impl RouteFilter {
    /// Lets every route through.
    pub fn all() -> Self {
        Self {
            allow: vec![RoutePattern::new("*")],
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
            .filter(|route| is_essential(route))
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

    /// Checks the `served` specs of the built API: fails if one of their routes is switched off,
    /// i.e. was registered past the filter. It sees the API as it is built for this deployment,
    /// including routes that depend on other settings.
    pub fn check_served(&self, served: &ApiSpecs) -> Result<(), RouteFilterError> {
        let unfiltered_routes = routes_of(&served.openapi.paths)
            .chain(routes_of(&served.ebv.paths))
            .filter(|route| !self.is_active(route))
            .map(|route| format!("{} {}", route.method, route.path))
            .collect::<Vec<_>>();
        if !unfiltered_routes.is_empty() {
            return UnfilteredRoutes {
                routes: unfiltered_routes.join(", "),
            }
            .fail();
        }

        Ok(())
    }
}

/// A route of the API as the OpenAPI spec documents it.
#[derive(Debug, Clone, Copy)]
pub struct ApiRoute<'a> {
    pub method: &'static Method,
    /// The path template, e.g. `/ml/models/{model_name}`.
    pub path: &'a str,
    pub tags: &'a [String],
    pub operation_id: Option<&'a str>,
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
                    operation_id: operation.operation_id.as_deref(),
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
        let parse = |patterns: &[&str]| patterns.iter().copied().map(RoutePattern::new).collect();
        RouteFilter {
            allow: parse(allow),
            deny: parse(deny),
            prefix: String::new(),
        }
    }

    fn route<'a>(method: &'static Method, path: &'a str, tags: &'a [String]) -> ApiRoute<'a> {
        ApiRoute {
            method,
            path,
            tags,
            operation_id: None,
        }
    }

    #[test]
    fn it_matches_wildcards() {
        let ogc = |text| wildcard_matches("OGC *", text);
        assert!(ogc("OGC API"));
        assert!(ogc("OGC WCS"));
        assert!(!ogc("ML"));
        assert!(!ogc("ogc API"));

        let ml = |text| wildcard_matches("/ml/*", text);
        assert!(ml("/ml/models/{model_name}"));
        assert!(ml("/ml/"));
        assert!(!ml("/ml"));

        assert!(wildcard_matches("*", ""));
        assert!(wildcard_matches("*", "anything"));
        assert!(wildcard_matches("/a*b*c", "/abc"));
        assert!(wildcard_matches("/a*b*c", "/a-b-b-c"));
        assert!(!wildcard_matches("/a*b*c", "/a-c-b"));
        assert!(wildcard_matches("ML", "ML"));
        assert!(!wildcard_matches("ML", "MLX"));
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
    fn it_rejects_unknown_keys() {
        let error = serde_json::from_value::<RouteFilter>(serde_json::json!({
            "allow": ["*"],
            "denny": ["ML"],
        }))
        .expect_err("`denny` is a typo of `deny`");
        assert!(
            error.to_string().contains("unknown field `denny`"),
            "{error}"
        );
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
    fn it_serves_only_the_essential_routes_if_only_they_are_allowed() {
        let only_essential = filter(&ESSENTIAL_PATTERNS, &[]);
        for version_api in [true, false] {
            let served =
                crate::server::api::<PostgresContext<NoTls>>(version_api, &only_essential).specs;

            only_essential
                .check_served(&served)
                .expect("every route goes through the filter");
            let routes = routes_of(&served.openapi.paths)
                .chain(routes_of(&served.ebv.paths))
                .collect::<Vec<_>>();
            assert!(!routes.is_empty());
            assert!(routes.iter().all(is_essential), "{routes:?}");
        }
    }

    #[test]
    fn it_finds_served_routes_that_are_switched_off() {
        let served = crate::server::api::<PostgresContext<NoTls>>(true, &RouteFilter::all()).specs;

        let error = filter(&["*"], &["ML"])
            .check_served(&served)
            .expect_err("the ML routes were registered without the filter");
        assert!(matches!(error, RouteFilterError::UnfilteredRoutes { .. }));
        assert!(error.to_string().contains("GET /ml/models"), "{error}");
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
    fn it_does_not_switch_off_the_essential_routes() {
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

        let error = filter(&["*"], &["General"])
            .check(&specs)
            .expect_err("`/available` is essential");
        assert_eq!(
            error.to_string(),
            "The essential routes GET /available cannot be switched off"
        );

        filter(&["*"], &["/info"])
            .check(&specs)
            .expect("`/info` can be switched off");

        filter(&["*"], &["ML"])
            .check(&specs)
            .expect("ML can be switched off");
    }
}
