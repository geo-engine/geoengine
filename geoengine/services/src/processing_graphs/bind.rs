//! Binding of values to the declared parameters of a processing graph.
//!
//! A processing graph declares named parameters. Each declaration names one or more targets:
//! JSON Pointers (RFC 6901) into the API form of the graph, i.e. the JSON that
//! `GET /processingGraphs/{id}` returns. The value that stands at the targets is the default.
//!
//! [`bind`] writes the bound values at the targets and returns an ordinary concrete graph.
//! The stored graph never changes. The id of the bound graph is computed by [`effective_id`]
//! and is never stored by a query.

use crate::api::model::processing_graphs::ProcessingGraph as ApiProcessingGraph;
use crate::error::Result;
use crate::processing_graphs::processing_graph::{
    ParameterDeclaration, ParameterType, ParameterValue, ProcessingGraph, ProcessingGraphId,
};
use crate::processing_graphs::registry::ProcessingGraphRegistry;
use serde::{Deserialize, Serialize};
use snafu::Snafu;
use std::collections::{BTreeMap, HashSet};
use strum::IntoStaticStr;

/// The prefix of query parameters that bind a processing graph parameter, e.g. `param.threshold=5`.
pub const BINDING_QUERY_PREFIX: &str = "param.";

/// The largest number of parameters that a processing graph may declare.
///
/// Declarations are written by graph authors for clients that render a control per parameter,
/// so a handful is typical. The limit bounds the work of validating and binding user input.
pub const MAX_PARAMETERS: usize = 64;

/// The largest number of targets of one parameter, e.g. the sources of one large stack that share a value.
pub const MAX_TARGETS_PER_PARAMETER: usize = 64;

/// The largest length of the name of a parameter in bytes.
///
/// Names are identifiers such as `threshold`. Error messages repeat names from requests, which
/// have no limit, so they repeat at most this many bytes of a name, see [`echoed_name`].
pub const MAX_NAME_LENGTH: usize = 128;

/// A name as error messages repeat it: a name longer than [`MAX_NAME_LENGTH`] bytes, which can
/// never be declared, is cut there (at a character boundary) and ends with `…`.
fn echoed_name(name: &str) -> String {
    if name.len() <= MAX_NAME_LENGTH {
        return name.to_string();
    }
    let mut end = MAX_NAME_LENGTH;
    while !name.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &name[..end])
}

/// The error for a binding to `name`, which the graph does not declare. The message repeats at
/// most [`MAX_NAME_LENGTH`] bytes of the name, see [`echoed_name`].
fn unknown_parameter(name: &str) -> ParameterError {
    ParameterError::UnknownParameter {
        name: echoed_name(name),
    }
}

/// The largest length of a bound string value in bytes, e.g. of `param.expression=...`.
///
/// Parameters are scalars such as a threshold, a band name or a short expression.
/// The limit bounds the memory of a bound graph in the cache of [`resolve`] and the size of
/// error messages, which repeat the value. A longer value is rejected with 400.
pub const MAX_BINDING_LENGTH: usize = 4096;

/// Errors of parameter declarations and bindings. All of them are client errors.
#[derive(Debug, Snafu, IntoStaticStr)]
#[snafu(visibility(pub(crate)), context(suffix(false)))]
pub enum ParameterError {
    #[snafu(display("The processing graph has no parameter `{name}`"))]
    UnknownParameter { name: String },

    #[snafu(display("Invalid value for parameter `{name}`: {reason}"))]
    InvalidParameterValue { name: String, reason: String },

    #[snafu(display("The required parameter `{name}` is not bound"))]
    MissingRequiredParameter { name: String },

    #[snafu(display("Invalid declaration of parameter `{name}`: {reason}"))]
    InvalidParameterDeclaration { name: String, reason: String },

    #[snafu(display("The processing graph with bound parameters is invalid: {reason}"))]
    InvalidBoundProcessingGraph { reason: String },
}

impl ParameterError {
    /// The HTTP status of the error when a request binds values to a stored graph or the graph
    /// of a layer, i.e. at query time.
    ///
    /// The declarations of such a graph were validated when it was registered, or they come from
    /// a layer provider or a layer definition file. An invalid declaration is therefore a fault of
    /// the catalogue (500). Every other error is a fault of the bindings of the request (400).
    ///
    /// When a client registers a graph, an invalid declaration is its own fault (400), see
    /// [`crate::error::Error::ProcessingGraphParameterDeclaration`].
    pub fn status_code(&self) -> actix_http::StatusCode {
        match self {
            Self::InvalidParameterDeclaration { .. } => {
                actix_http::StatusCode::INTERNAL_SERVER_ERROR
            }
            Self::UnknownParameter { .. }
            | Self::InvalidParameterValue { .. }
            | Self::MissingRequiredParameter { .. }
            | Self::InvalidBoundProcessingGraph { .. } => actix_http::StatusCode::BAD_REQUEST,
        }
    }
}

/// Values bound to processing graph parameters, by parameter name.
///
/// The order is deterministic (sorted by name).
/// A value is a JSON scalar. A string is parsed according to the declared type of the parameter,
/// so values from a query string (always strings) and typed values from a JSON body both work.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Bindings(BTreeMap<String, serde_json::Value>);

impl Bindings {
    /// Creates empty bindings.
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns `true` if nothing is bound.
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The number of bound parameters.
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// The bound values, sorted by parameter name.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &serde_json::Value)> {
        self.0.iter().map(|(name, value)| (name.as_str(), value))
    }

    /// The value bound to `name`, if any.
    pub fn get(&self, name: &str) -> Option<&serde_json::Value> {
        self.0.get(name)
    }

    /// Binds `value` to the parameter `name`.
    ///
    /// # Errors
    /// Fails if `name` is already bound.
    pub fn insert(
        &mut self,
        name: impl Into<String>,
        value: impl Into<serde_json::Value>,
    ) -> Result<(), ParameterError> {
        let name = name.into();
        if self.0.contains_key(&name) {
            return Err(ParameterError::InvalidParameterValue {
                name: echoed_name(&name),
                reason: "the parameter is bound more than once".to_string(),
            });
        }
        self.0.insert(name, value.into());
        Ok(())
    }

    /// Reads the bindings from a raw (URL-encoded) query string.
    ///
    /// Only keys with the prefix [`BINDING_QUERY_PREFIX`] (`param.`) are bindings; all other keys are ignored.
    /// The values are kept as strings and parsed by the declared type when binding.
    ///
    /// # Errors
    /// Fails if a parameter is bound more than once.
    pub fn from_query_string(query: &str) -> Result<Self, ParameterError> {
        Self::from_query_pairs(url::form_urlencoded::parse(query.as_bytes()))
    }

    /// Reads the bindings from decoded query key-value pairs, see [`Bindings::from_query_string`].
    ///
    /// # Errors
    /// Fails if a parameter is bound more than once.
    pub fn from_query_pairs<K, V>(
        pairs: impl IntoIterator<Item = (K, V)>,
    ) -> Result<Self, ParameterError>
    where
        K: AsRef<str>,
        V: Into<String>,
    {
        let mut bindings = Self::new();
        for (key, value) in pairs {
            if let Some(name) = key.as_ref().strip_prefix(BINDING_QUERY_PREFIX) {
                bindings.insert(name, serde_json::Value::String(value.into()))?;
            }
        }
        Ok(bindings)
    }

    /// Reads the bindings from a raw (URL-encoded) query string of an OGC service (WMS, WFS, WCS),
    /// whose keys are case-insensitive: the prefix [`BINDING_QUERY_PREFIX`] matches in any case
    /// (`param.`, `PARAM.`, `Param.`, …). The name after it keeps its case, as names of
    /// parameters are case-sensitive.
    ///
    /// # Errors
    /// Fails if a parameter is bound more than once, also with prefixes in different cases.
    pub fn from_ogc_service_query_string(query: &str) -> Result<Self, ParameterError> {
        let prefix_len = BINDING_QUERY_PREFIX.len();
        let mut bindings = Self::new();
        for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
            let is_binding = key
                .get(..prefix_len)
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(BINDING_QUERY_PREFIX));
            if is_binding {
                bindings.insert(
                    &key[prefix_len..],
                    serde_json::Value::String(value.into_owned()),
                )?;
            }
        }
        Ok(bindings)
    }

    /// The bindings as `param.<name>=<value>` query parameters, URL-encoded and sorted by name,
    /// without a leading `?` or `&`. Empty if nothing is bound.
    ///
    /// [`Bindings::from_query_string`] reads them back.
    /// A string is written as it is, any other value as its JSON text.
    pub fn to_query_string(&self) -> String {
        let mut serializer = url::form_urlencoded::Serializer::new(String::new());
        for (name, value) in &self.0 {
            let key = format!("{BINDING_QUERY_PREFIX}{name}");
            match value {
                serde_json::Value::String(s) => serializer.append_pair(&key, s),
                other => serializer.append_pair(&key, &other.to_string()),
            };
        }
        serializer.finish()
    }

    /// Reads the bindings from a JSON object that maps parameter names to values,
    /// e.g. `{"threshold": 5, "expression": "A + 1"}`.
    pub fn from_json_object(object: serde_json::Map<String, serde_json::Value>) -> Self {
        Self(object.into_iter().collect())
    }
}

/// Whether [`bind`] binds the whole graph or only some of its parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BindMode {
    /// Binds a graph for a query: all declarations are removed, unbound parameters keep their defaults
    /// and every `required` parameter must be bound.
    Full,
    /// Fixes some parameters: only the declarations of the bound parameters are removed.
    /// `required` is not checked.
    ///
    /// It is meant for layers that fix some values of their graph and leave the rest to the
    /// client (planned). No handler uses it today.
    Partial,
}

/// Checks the parameter declarations of a processing graph:
///
/// - names are unique, at most [`MAX_NAME_LENGTH`] bytes long and consist of letters, digits and underscores,
/// - every target is a JSON Pointer into the operator that resolves to an existing value,
/// - all targets of one parameter hold the same value, and it has the declared type and satisfies the constraints,
/// - no target lies inside another target or is the same as another target,
/// - the constraints are consistent (`minimum`/`maximum` only for numbers, `enum` values of the declared type),
/// - at most [`MAX_PARAMETERS`] parameters with at most [`MAX_TARGETS_PER_PARAMETER`] targets each.
///
/// # Errors
/// Returns [`ParameterError::InvalidParameterDeclaration`] for the first violation.
pub fn validate_parameters(graph: &ProcessingGraph) -> Result<(), ParameterError> {
    if graph.parameters.is_empty() {
        return Ok(());
    }
    let json = graph_to_api_json(graph)?;
    validate_declarations(&json, &graph.parameters)?;
    Ok(())
}

/// Binds `bindings` to the parameters of `graph` and returns the concrete graph.
///
/// The values are parsed by the declared types and checked against the constraints,
/// then written at the targets of the API form of the graph.
/// The result is converted back to a graph through the same conversion as `POST /processingGraphs`.
///
/// A graph without parameters and empty bindings is returned unchanged.
///
/// # Errors
/// - [`ParameterError::UnknownParameter`] for a binding to a name that the graph does not declare,
/// - [`ParameterError::InvalidParameterValue`] for a value of the wrong type or outside the constraints,
/// - [`ParameterError::MissingRequiredParameter`] for an unbound `required` parameter in [`BindMode::Full`],
/// - [`ParameterError::InvalidParameterDeclaration`] if the declarations of the graph are invalid,
/// - [`ParameterError::InvalidBoundProcessingGraph`] if the graph with the values is no valid graph.
pub fn bind(
    graph: &ProcessingGraph,
    bindings: &Bindings,
    mode: BindMode,
) -> Result<ProcessingGraph, ParameterError> {
    let values = parse_bindings_of_valid_declarations(graph, bindings, mode == BindMode::Full)?;
    bind_values(graph, &values, mode)
}

/// [`parse_bindings`], but an invalid declaration of `graph` takes precedence over an error of the
/// bindings, so that a broken stored graph is reported as such (500) and not as a fault of the
/// request (400).
///
/// The declarations are only validated when the bindings fail. Bindings that parse are bound by
/// [`bind_values`], which validates the declarations, or are served from the cache of [`resolve`],
/// which only holds graphs whose declarations were validated.
fn parse_bindings_of_valid_declarations<'d>(
    graph: &'d ProcessingGraph,
    bindings: &Bindings,
    check_required: bool,
) -> Result<Vec<ParsedBinding<'d>>, ParameterError> {
    parse_bindings(graph, bindings, check_required).map_err(|error| {
        match validate_parameters(graph) {
            Err(declaration_error @ ParameterError::InvalidParameterDeclaration { .. }) => {
                declaration_error
            }
            _ => error,
        }
    })
}

/// A bound value, parsed by the type of its declaration and checked against its constraints.
type ParsedBinding<'d> = (&'d ParameterDeclaration, ParameterValue);

/// Parses `bindings` by the declarations of `graph` and checks them, without touching the graph:
/// every name is declared, every value has the declared type and satisfies the constraints, and
/// with `check_required` every `required` parameter is bound.
///
/// The result is sorted like the declarations and holds normalized values, so spellings of the
/// same value (e.g. `1`, `" 1"` and `"01"` for an integer) give the same result.
fn parse_bindings<'d>(
    graph: &'d ProcessingGraph,
    bindings: &Bindings,
    check_required: bool,
) -> Result<Vec<ParsedBinding<'d>>, ParameterError> {
    check_limits(&graph.parameters)?;

    if let Some((name, _)) = bindings
        .iter()
        .find(|(name, _)| !graph.parameters.iter().any(|d| d.name == *name))
    {
        return Err(unknown_parameter(name));
    }

    // at most one value per declaration, and `check_limits` bounds the declarations
    let mut values = Vec::with_capacity(graph.parameters.len());
    for declaration in &graph.parameters {
        match bindings.get(&declaration.name) {
            Some(value) => {
                let value = parse_binding(declaration, value)?;
                check_constraints(declaration, &value).map_err(|reason| {
                    ParameterError::InvalidParameterValue {
                        name: declaration.name.clone(),
                        reason,
                    }
                })?;
                values.push((declaration, value));
            }
            None if check_required && declaration.required => {
                return Err(ParameterError::MissingRequiredParameter {
                    name: declaration.name.clone(),
                });
            }
            None => {}
        }
    }
    Ok(values)
}

/// Writes the values of [`parse_bindings`] into `graph`, see [`bind`].
fn bind_values(
    graph: &ProcessingGraph,
    values: &[ParsedBinding<'_>],
    mode: BindMode,
) -> Result<ProcessingGraph, ParameterError> {
    if graph.parameters.is_empty() {
        return Ok(graph.clone());
    }

    let mut json = graph_to_api_json(graph)?;
    validate_declarations(&json, &graph.parameters)?;

    for (declaration, value) in values {
        for target in &declaration.targets {
            let slot = json.pointer_mut(target).ok_or_else(|| {
                ParameterError::InvalidParameterDeclaration {
                    name: declaration.name.clone(),
                    reason: format!("target `{target}` does not exist"),
                }
            })?;
            *slot = value_to_json(value, slot);
        }
    }

    if let Some(object) = json.as_object_mut() {
        object.remove("parameters");
    }

    let api_graph: ApiProcessingGraph =
        serde_json::from_value(json).map_err(|e| ParameterError::InvalidBoundProcessingGraph {
            reason: e.to_string(),
        })?;
    let mut bound = ProcessingGraph::try_from(api_graph).map_err(|e| {
        ParameterError::InvalidBoundProcessingGraph {
            reason: e.to_string(),
        }
    })?;

    bound.parameters = match mode {
        BindMode::Full => Vec::new(),
        BindMode::Partial => graph
            .parameters
            .iter()
            .filter(|d| !values.iter().any(|(bound, _)| bound.name == d.name))
            .cloned()
            .collect(),
    };

    Ok(bound)
}

/// The id of a (bound) processing graph: the hash of the graph, computed like the id of a registered graph.
/// It is not written to the database.
pub fn effective_id(graph: &ProcessingGraph) -> ProcessingGraphId {
    ProcessingGraphId::from_hash(graph)
}

/// What a request does with a resolved graph. It decides whether `required` parameters must be bound.
///
/// The rule: an endpoint that only describes the graph uses [`ResolveFor::Metadata`]. Every
/// endpoint that returns data, or a graph that a client can query or keep, uses
/// [`ResolveFor::Query`].
///
/// - [`ResolveFor::Metadata`]: the result descriptor (`/processingGraphs/{id}/metadata`),
///   provenance, WMS/WFS/WCS `GetCapabilities`, WCS `DescribeCoverage`, and the OGC API landing
///   page, conformance, collections, tilesets and tile matrix sets. The OGC API collection may
///   still run a query of the time steps of the graph, with the defaults of unbound parameters.
/// - [`ResolveFor::Query`]: tiles, maps, features, coverages, plots, streams, footprints,
///   datasets from a graph or a layer, `GET /processingGraphs/{id}` with bindings (it returns the
///   bound graph) and `/processingGraphs/{id}/allMetadata/zip` with bindings (it holds the bound
///   graph).
///
/// Reads and quota of a query are reported under [`ResolvedGraph::stored_id`], the graph that the
/// user knows. The exception are datasets from a graph or a layer: they refer to the bound graph
/// permanently, so it is registered, and the task that computes the dataset reports under the
/// registered bound graph ([`ResolvedGraph::id`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolveFor {
    /// A data query, or a bound graph that is returned or kept: every `required` parameter must
    /// be bound.
    Query,
    /// A description of the graph, e.g. a result descriptor, provenance or capabilities: an
    /// unbound `required` parameter keeps its default, like any other unbound parameter.
    Metadata,
}

impl ResolveFor {
    fn check_required(self) -> bool {
        self == Self::Query
    }
}

/// A graph that is fully bound for a query.
#[derive(Debug, Clone, PartialEq)]
pub struct ResolvedGraph {
    /// The concrete graph: the stored graph with the bound values, without declarations.
    pub graph: ProcessingGraph,
    /// The effective id of [`Self::graph`]. It is computed and never stored by a query.
    pub id: ProcessingGraphId,
    /// The id of the stored graph that was bound, i.e. of the graph that the user knows.
    /// Queries report their reads and quota under it.
    ///
    /// Datasets from a graph or a layer do not: they register the bound graph, which the dataset
    /// refers to permanently, and their task reports under [`Self::id`], see [`ResolveFor`].
    pub stored_id: ProcessingGraphId,
}

/// The memory in bytes that [`resolve`] and [`resolve_layer_graph`] use to keep bound graphs.
///
/// Tile requests repeat the same pair of graph and bindings many times.
/// A cache hit saves the validation and the conversion of the graph to its API form and back,
/// at the cost of a clone of the bound graph.
///
/// An entry weighs the length of its key plus the length of the JSON of its bound graph, so a few
/// large graphs cannot use more memory than many small ones. A key is at most
/// [`MAX_PARAMETERS`] values of at most [`MAX_BINDING_LENGTH`] bytes each.
const BOUND_GRAPH_CACHE_BYTES: u64 = 64 * 1024 * 1024;

/// The stored graph and its parsed bindings, see [`bindings_cache_key`].
type BoundGraphCacheKey = (ProcessingGraphId, String);

/// A bound graph, its effective id and its weight in [`BOUND_GRAPH_CACHE`].
struct CachedBoundGraph {
    graph: ProcessingGraph,
    id: ProcessingGraphId,
    weight: u32,
}

static BOUND_GRAPH_CACHE: std::sync::LazyLock<
    moka::future::Cache<BoundGraphCacheKey, std::sync::Arc<CachedBoundGraph>>,
> = std::sync::LazyLock::new(|| {
    moka::future::Cache::builder()
        .weigher(
            |(_, key): &BoundGraphCacheKey, value: &std::sync::Arc<CachedBoundGraph>| {
                u32::try_from(key.len())
                    .unwrap_or(u32::MAX)
                    .saturating_add(value.weight)
            },
        )
        .max_capacity(BOUND_GRAPH_CACHE_BYTES)
        .build()
});

/// The cache key of parsed bindings: the JSON of the names and normalized values, sorted by name.
///
/// Different spellings of the same value (e.g. `1`, `" 1"` and `"01"` for an integer) give the
/// same key. Unbound parameters are not part of it.
fn bindings_cache_key(values: &[ParsedBinding<'_>]) -> Result<String, ParameterError> {
    let mut values: Vec<(&str, &ParameterValue)> = values
        .iter()
        .map(|(declaration, value)| (declaration.name.as_str(), value))
        .collect();
    values.sort_unstable_by_key(|(name, _)| *name);
    serde_json::to_string(&values).map_err(|e| ParameterError::InvalidBoundProcessingGraph {
        reason: e.to_string(),
    })
}

/// Fully binds `graph`, whose (stored) id is `stored_id`.
///
/// A graph without parameters and empty bindings is returned unchanged with its id.
/// Successful binds are cached by `stored_id` and the parsed bindings, so `stored_id` must
/// identify the content of `graph`.
async fn resolve_with_id(
    graph: ProcessingGraph,
    stored_id: ProcessingGraphId,
    bindings: &Bindings,
    resolve_for: ResolveFor,
) -> Result<ResolvedGraph, ParameterError> {
    if graph.parameters.is_empty() {
        if let Some((name, _)) = bindings.iter().next() {
            return Err(unknown_parameter(name));
        }
        return Ok(ResolvedGraph {
            graph,
            id: stored_id,
            stored_id,
        });
    }

    // the bound graph does not depend on `resolve_for`, which only decides whether binding fails
    let values =
        parse_bindings_of_valid_declarations(&graph, bindings, resolve_for.check_required())?;
    let key = (stored_id, bindings_cache_key(&values)?);
    if let Some(cached) = BOUND_GRAPH_CACHE.get(&key).await {
        return Ok(ResolvedGraph {
            graph: cached.graph.clone(),
            id: cached.id,
            stored_id,
        });
    }

    let bound = bind_values(&graph, &values, BindMode::Full)?;
    let id = effective_id(&bound);
    let weight = serde_json::to_vec(&bound)
        .map_err(|e| ParameterError::InvalidBoundProcessingGraph {
            reason: e.to_string(),
        })?
        .len();
    BOUND_GRAPH_CACHE
        .insert(
            key,
            std::sync::Arc::new(CachedBoundGraph {
                graph: bound.clone(),
                id,
                weight: u32::try_from(weight).unwrap_or(u32::MAX),
            }),
        )
        .await;

    Ok(ResolvedGraph {
        graph: bound,
        id,
        stored_id,
    })
}

/// Fully binds the graph of a layer (or any graph that is not loaded by id).
/// Its stored id is the hash of the graph, as `POST /layers/{provider}/{layer}/processingGraphId` registers it.
///
/// A graph without parameters and empty bindings is returned unchanged with its id.
/// Results are cached in memory, see [`BOUND_GRAPH_CACHE_BYTES`].
///
/// # Errors
/// See [`bind`]. An unbound `required` parameter only fails for [`ResolveFor::Query`].
pub async fn resolve_layer_graph(
    graph: ProcessingGraph,
    bindings: &Bindings,
    resolve_for: ResolveFor,
) -> Result<ResolvedGraph, ParameterError> {
    let stored_id = ProcessingGraphId::from_hash(&graph);
    resolve_with_id(graph, stored_id, bindings, resolve_for).await
}

/// Loads the graph `id` and fully binds it. Every request that takes a graph id uses it between
/// loading the graph and initializing it.
///
/// The result is reported under [`ResolvedGraph::stored_id`], which is `id`.
/// A graph without parameters and empty bindings keeps its id.
/// Results are cached in memory, see [`BOUND_GRAPH_CACHE_BYTES`].
///
/// # Errors
/// Fails if the graph cannot be loaded or bound, see [`bind`].
/// An unbound `required` parameter only fails for [`ResolveFor::Query`].
pub async fn resolve<R: ProcessingGraphRegistry + ?Sized>(
    registry: &R,
    id: &ProcessingGraphId,
    bindings: &Bindings,
    resolve_for: ResolveFor,
) -> Result<ResolvedGraph> {
    let graph = registry.load_processing_graph(id).await?;
    Ok(resolve_with_id(graph, *id, bindings, resolve_for).await?)
}

fn graph_to_api_json(graph: &ProcessingGraph) -> Result<serde_json::Value, ParameterError> {
    let api_graph = ApiProcessingGraph::try_from(graph).map_err(|e| {
        ParameterError::InvalidBoundProcessingGraph {
            reason: format!("the graph has no API form: {e}"),
        }
    })?;
    serde_json::to_value(api_graph).map_err(|e| ParameterError::InvalidBoundProcessingGraph {
        reason: e.to_string(),
    })
}

fn is_valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_NAME_LENGTH
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Splits a JSON Pointer into its unescaped reference tokens.
fn pointer_tokens(pointer: &str) -> Option<Vec<String>> {
    let rest = pointer.strip_prefix('/')?;
    rest.split('/')
        .map(|token| {
            let mut out = String::with_capacity(token.len());
            let mut chars = token.chars();
            while let Some(c) = chars.next() {
                if c == '~' {
                    match chars.next() {
                        Some('0') => out.push('~'),
                        Some('1') => out.push('/'),
                        _ => return None,
                    }
                } else {
                    out.push(c);
                }
            }
            Some(out)
        })
        .collect()
}

/// Checks [`MAX_PARAMETERS`] and [`MAX_TARGETS_PER_PARAMETER`] before any further work on the declarations.
fn check_limits(declarations: &[ParameterDeclaration]) -> Result<(), ParameterError> {
    if declarations.len() > MAX_PARAMETERS {
        return Err(ParameterError::InvalidParameterDeclaration {
            name: declarations
                .get(MAX_PARAMETERS)
                .map_or_else(String::new, |d| echoed_name(&d.name)),
            reason: format!("a processing graph declares at most {MAX_PARAMETERS} parameters"),
        });
    }
    if let Some(declaration) = declarations
        .iter()
        .find(|d| d.targets.len() > MAX_TARGETS_PER_PARAMETER)
    {
        return Err(ParameterError::InvalidParameterDeclaration {
            name: echoed_name(&declaration.name),
            reason: format!("a parameter has at most {MAX_TARGETS_PER_PARAMETER} targets"),
        });
    }
    Ok(())
}

fn validate_declarations(
    json: &serde_json::Value,
    declarations: &[ParameterDeclaration],
) -> Result<(), ParameterError> {
    check_limits(declarations)?;

    let mut names = HashSet::new();
    let mut all_targets: Vec<(&str, &str, Vec<String>)> = Vec::new();

    for declaration in declarations {
        let invalid = |reason: String| ParameterError::InvalidParameterDeclaration {
            name: echoed_name(&declaration.name),
            reason,
        };

        if !is_valid_name(&declaration.name) {
            return Err(invalid(format!(
                "the name must be non-empty, at most {MAX_NAME_LENGTH} bytes long and consist of letters, digits and underscores"
            )));
        }
        if !names.insert(declaration.name.as_str()) {
            return Err(invalid("the name is declared more than once".to_string()));
        }

        validate_constraints(declaration).map_err(invalid)?;

        if declaration.targets.is_empty() {
            return Err(invalid("the parameter has no targets".to_string()));
        }

        let mut default: Option<ParameterValue> = None;
        for target in &declaration.targets {
            let tokens = pointer_tokens(target)
                .ok_or_else(|| invalid(format!("target `{target}` is no valid JSON Pointer")))?;
            if tokens.len() < 2 || tokens[0] != "operator" {
                return Err(invalid(format!(
                    "target `{target}` must point into the operator, i.e. start with `/operator/`"
                )));
            }

            let value = json
                .pointer(target)
                .ok_or_else(|| invalid(format!("target `{target}` does not exist in the graph")))?;
            let value = parse_default(declaration.r#type, value).ok_or_else(|| {
                invalid(format!(
                    "the value at target `{target}` is no {}",
                    declaration.r#type
                ))
            })?;

            match &default {
                None => default = Some(value),
                Some(first) if values_equal(first, &value) => {}
                Some(first) => {
                    return Err(invalid(format!(
                        "the targets hold different values: {first} and {value} at `{target}`"
                    )));
                }
            }

            all_targets.push((declaration.name.as_str(), target.as_str(), tokens));
        }

        if let Some(default) = &default {
            check_constraints(declaration, default)
                .map_err(|reason| invalid(format!("the default value {default}: {reason}")))?;
        }
    }

    check_overlaps(all_targets)
}

/// Fails if a target lies inside another target or equals it.
/// Each entry is (parameter name, target, unescaped tokens of the target).
fn check_overlaps(mut targets: Vec<(&str, &str, Vec<String>)>) -> Result<(), ParameterError> {
    // Sorted lexicographically by tokens, a pointer sorts directly before the pointers inside it
    // (anything between a pointer and one of its extensions is an extension as well),
    // so comparing neighbours finds every overlap in O(n log n).
    targets.sort_unstable_by(|(_, _, a), (_, _, b)| a.cmp(b));
    for pair in targets.windows(2) {
        let [(_, a, a_tokens), (name, b, b_tokens)] = pair else {
            continue;
        };
        if b_tokens.starts_with(a_tokens) {
            return Err(ParameterError::InvalidParameterDeclaration {
                name: (*name).to_string(),
                reason: format!("target `{b}` overlaps with target `{a}`"),
            });
        }
    }
    Ok(())
}

fn validate_constraints(declaration: &ParameterDeclaration) -> Result<(), String> {
    let numeric = matches!(
        declaration.r#type,
        ParameterType::Number | ParameterType::Integer
    );
    for (bound, label) in [
        (declaration.minimum, "minimum"),
        (declaration.maximum, "maximum"),
    ] {
        if let Some(bound) = bound {
            if !numeric {
                return Err(format!(
                    "`{label}` is only allowed for number and integer parameters"
                ));
            }
            if !bound.is_finite() {
                return Err(format!("`{label}` must be finite"));
            }
        }
    }
    if let (Some(minimum), Some(maximum)) = (declaration.minimum, declaration.maximum)
        && minimum > maximum
    {
        return Err("`minimum` is greater than `maximum`".to_string());
    }
    if let Some(values) = &declaration.r#enum {
        if values.is_empty() {
            return Err("`enum` must not be empty".to_string());
        }
        for value in values {
            if !value_has_type(value, declaration.r#type) {
                return Err(format!(
                    "the `enum` value {value} is no {}",
                    declaration.r#type
                ));
            }
        }
    }
    Ok(())
}

fn value_has_type(value: &ParameterValue, parameter_type: ParameterType) -> bool {
    match (parameter_type, value) {
        (ParameterType::Number, ParameterValue::Number(v)) => v.is_finite(),
        (ParameterType::Integer, ParameterValue::Number(v)) => {
            ParameterValue::whole_number_as_integer(*v).is_some()
        }
        (ParameterType::Number | ParameterType::Integer, ParameterValue::Integer(_))
        | (ParameterType::String, ParameterValue::String(_))
        | (ParameterType::Boolean, ParameterValue::Boolean(_)) => true,
        _ => false,
    }
}

/// Reads the default value at a target. No conversion from strings.
fn parse_default(
    parameter_type: ParameterType,
    value: &serde_json::Value,
) -> Option<ParameterValue> {
    match (parameter_type, value) {
        (ParameterType::Number, serde_json::Value::Number(n)) => {
            n.as_f64().map(ParameterValue::Number)
        }
        (ParameterType::Integer, serde_json::Value::Number(n)) => {
            n.as_i64().map(ParameterValue::Integer)
        }
        (ParameterType::String, serde_json::Value::String(s)) => {
            Some(ParameterValue::String(s.clone()))
        }
        (ParameterType::Boolean, serde_json::Value::Bool(b)) => Some(ParameterValue::Boolean(*b)),
        _ => None,
    }
}

/// Parses a bound value by the declared type. Strings are converted to the declared type.
fn parse_binding(
    declaration: &ParameterDeclaration,
    value: &serde_json::Value,
) -> Result<ParameterValue, ParameterError> {
    let invalid = |reason: String| ParameterError::InvalidParameterValue {
        name: declaration.name.clone(),
        reason,
    };
    let expected = || {
        invalid(format!(
            "expected {}, got `{value}`",
            declaration.r#type.with_article()
        ))
    };

    if let serde_json::Value::String(s) = value
        && s.len() > MAX_BINDING_LENGTH
    {
        return Err(invalid(format!(
            "the value is longer than {MAX_BINDING_LENGTH} bytes"
        )));
    }

    match (declaration.r#type, value) {
        (ParameterType::Number, serde_json::Value::Number(n)) => n
            .as_f64()
            .filter(|v| v.is_finite())
            .map(ParameterValue::Number)
            .ok_or_else(expected),
        (ParameterType::Number, serde_json::Value::String(s)) => s
            .trim()
            .parse::<f64>()
            .ok()
            .filter(|v| v.is_finite())
            .map(ParameterValue::Number)
            .ok_or_else(expected),
        (ParameterType::Integer, serde_json::Value::Number(n)) => n
            .as_i64()
            .or_else(|| n.as_f64().and_then(ParameterValue::whole_number_as_integer))
            .map(ParameterValue::Integer)
            .ok_or_else(expected),
        (ParameterType::Integer, serde_json::Value::String(s)) => s
            .trim()
            .parse::<i64>()
            .ok()
            .map(ParameterValue::Integer)
            .ok_or_else(expected),
        (ParameterType::String, serde_json::Value::String(s)) => {
            Ok(ParameterValue::String(s.clone()))
        }
        (ParameterType::Boolean, serde_json::Value::Bool(b)) => Ok(ParameterValue::Boolean(*b)),
        (ParameterType::Boolean, serde_json::Value::String(s)) => match s.trim() {
            "true" => Ok(ParameterValue::Boolean(true)),
            "false" => Ok(ParameterValue::Boolean(false)),
            _ => Err(expected()),
        },
        _ => Err(expected()),
    }
}

#[allow(clippy::cast_precision_loss)] // integers in parameter values are compared as numbers
fn as_f64(value: &ParameterValue) -> Option<f64> {
    match value {
        ParameterValue::Integer(v) => Some(*v as f64),
        ParameterValue::Number(v) => Some(*v),
        ParameterValue::Boolean(_) | ParameterValue::String(_) => None,
    }
}

#[allow(clippy::float_cmp)] // parameter values are compared exactly, like the JSON they come from
fn values_equal(a: &ParameterValue, b: &ParameterValue) -> bool {
    match (a, b) {
        (ParameterValue::Integer(a), ParameterValue::Integer(b)) => a == b,
        (ParameterValue::Boolean(a), ParameterValue::Boolean(b)) => a == b,
        (ParameterValue::String(a), ParameterValue::String(b)) => a == b,
        _ => match (as_f64(a), as_f64(b)) {
            (Some(a), Some(b)) => a == b,
            _ => false,
        },
    }
}

/// Checks the value against `minimum`, `maximum` and `enum`.
fn check_constraints(
    declaration: &ParameterDeclaration,
    value: &ParameterValue,
) -> Result<(), String> {
    if let Some(v) = as_f64(value) {
        if let Some(minimum) = declaration.minimum
            && v < minimum
        {
            return Err(format!("{value} is less than the minimum {minimum}"));
        }
        if let Some(maximum) = declaration.maximum
            && v > maximum
        {
            return Err(format!("{value} is greater than the maximum {maximum}"));
        }
    }
    if let Some(allowed) = &declaration.r#enum
        && !allowed.iter().any(|a| values_equal(a, value))
    {
        let allowed = allowed
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>()
            .join(", ");
        return Err(format!("{value} is not one of {allowed}"));
    }
    Ok(())
}

/// Converts a value to JSON for the target `current`.
/// A whole number replaces an integer as an integer, so it also fits integer operator fields.
fn value_to_json(value: &ParameterValue, current: &serde_json::Value) -> serde_json::Value {
    match value {
        ParameterValue::Boolean(b) => serde_json::Value::Bool(*b),
        ParameterValue::Integer(i) => serde_json::Value::from(*i),
        ParameterValue::Number(f) => {
            let current_is_float = current.as_number().is_some_and(serde_json::Number::is_f64);
            match ParameterValue::whole_number_as_integer(*f) {
                Some(i) if !current_is_float => serde_json::Value::from(i),
                _ => serde_json::Number::from_f64(*f).map_or(serde_json::Value::Null, Into::into),
            }
        }
        ParameterValue::String(s) => serde_json::Value::String(s.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    /// Converts an API graph in JSON through the same path as `POST /processingGraphs`.
    fn graph(json: serde_json::Value) -> ProcessingGraph {
        let api_graph: ApiProcessingGraph =
            serde_json::from_value(json).expect("test graph should be a valid API graph");
        ProcessingGraph::try_from(api_graph).expect("test graph should convert")
    }

    /// `TimeShift` (integer `value`) over `Expression` (string `expression`, boolean `mapNoData`) over `GdalSource`.
    fn raster_operator() -> serde_json::Value {
        json!({
            "type": "TimeShift",
            "params": {
                "type": "relative",
                "granularity": "months",
                "value": 1
            },
            "sources": {
                "source": {
                    "type": "Expression",
                    "params": {
                        "expression": "A * 2",
                        "outputType": "F32",
                        "mapNoData": false
                    },
                    "sources": {
                        "raster": {
                            "type": "GdalSource",
                            "params": { "data": "ndvi" }
                        }
                    }
                }
            }
        })
    }

    #[allow(clippy::needless_pass_by_value)]
    fn raster_graph(parameters: serde_json::Value) -> ProcessingGraph {
        graph(json!({
            "type": "Raster",
            "operator": raster_operator(),
            "parameters": parameters,
        }))
    }

    /// `MockPointSource` with two points that share the same `x` (number).
    #[allow(clippy::needless_pass_by_value)]
    fn points_graph(parameters: serde_json::Value) -> ProcessingGraph {
        graph(json!({
            "type": "Vector",
            "operator": {
                "type": "MockPointSource",
                "params": {
                    "points": [{ "x": 1.5, "y": 0.0 }, { "x": 1.5, "y": 1.0 }]
                }
            },
            "parameters": parameters,
        }))
    }

    fn shift_declaration() -> serde_json::Value {
        json!({
            "name": "shift",
            "type": "integer",
            "targets": ["/operator/params/value"],
            "minimum": -12,
            "maximum": 12
        })
    }

    fn expression_declaration() -> serde_json::Value {
        json!({
            "name": "expression",
            "type": "string",
            "title": "Expression",
            "targets": ["/operator/sources/source/params/expression"]
        })
    }

    fn no_data_declaration() -> serde_json::Value {
        json!({
            "name": "map_no_data",
            "type": "boolean",
            "targets": ["/operator/sources/source/params/mapNoData"]
        })
    }

    fn x_declaration() -> serde_json::Value {
        json!({
            "name": "x",
            "type": "number",
            "targets": ["/operator/params/points/0/x", "/operator/params/points/1/x"],
            "minimum": 0,
            "maximum": 10
        })
    }

    fn all_raster_declarations() -> serde_json::Value {
        json!([
            shift_declaration(),
            expression_declaration(),
            no_data_declaration()
        ])
    }

    fn bindings(object: serde_json::Value) -> Bindings {
        serde_json::from_value(object).expect("test bindings should be a JSON object")
    }

    /// Fully binds `graph` and computes the effective id of the bound graph, like [`resolve`]
    /// without the cache.
    fn resolve_graph(
        graph: &ProcessingGraph,
        bindings: &Bindings,
    ) -> Result<(ProcessingGraph, ProcessingGraphId), ParameterError> {
        let bound = bind(graph, bindings, BindMode::Full)?;
        let id = effective_id(&bound);
        Ok((bound, id))
    }

    fn api_json(graph: &ProcessingGraph) -> serde_json::Value {
        graph_to_api_json(graph).expect("graph should have an API form")
    }

    fn declaration_error(parameters: serde_json::Value) -> String {
        match validate_parameters(&raster_graph(parameters)) {
            Err(e @ ParameterError::InvalidParameterDeclaration { .. }) => e.to_string(),
            other => panic!("expected an invalid declaration, got {other:?}"),
        }
    }

    #[test]
    fn it_accepts_valid_declarations() {
        validate_parameters(&raster_graph(all_raster_declarations())).unwrap();
        validate_parameters(&points_graph(json!([x_declaration()]))).unwrap();
        validate_parameters(&raster_graph(json!([{
            "name": "shift",
            "type": "integer",
            "targets": ["/operator/params/value"],
            "enum": [1, 2, 3],
            "required": true,
            "description": "Months to shift"
        }])))
        .unwrap();
    }

    #[test]
    fn it_rejects_invalid_names() {
        for name in ["", "a-b", "a.b", "a b", "ä"] {
            let mut declaration = shift_declaration();
            declaration["name"] = json!(name);
            assert!(
                declaration_error(json!([declaration])).contains("letters, digits and underscores"),
                "{name}"
            );
        }
    }

    #[test]
    fn it_rejects_duplicate_names() {
        let mut other = no_data_declaration();
        other["name"] = json!("shift");
        assert!(declaration_error(json!([shift_declaration(), other])).contains("more than once"));
    }

    #[test]
    fn it_rejects_missing_and_invalid_targets() {
        let mut declaration = shift_declaration();

        declaration["targets"] = json!([]);
        assert!(declaration_error(json!([declaration.clone()])).contains("no targets"));

        declaration["targets"] = json!(["/operator/params/doesNotExist"]);
        assert!(declaration_error(json!([declaration.clone()])).contains("does not exist"));

        declaration["targets"] = json!(["operator/params/value"]);
        assert!(declaration_error(json!([declaration.clone()])).contains("no valid JSON Pointer"));

        declaration["targets"] = json!(["/operator/params/va~2lue"]);
        assert!(declaration_error(json!([declaration.clone()])).contains("no valid JSON Pointer"));

        for target in ["/parameters/0/name", "/type", "/operator", ""] {
            declaration["targets"] = json!([target]);
            let error = declaration_error(json!([declaration.clone()]));
            assert!(
                error.contains("must point into the operator") || error.contains("no valid"),
                "{target}: {error}"
            );
        }
    }

    #[test]
    fn it_rejects_targets_that_are_no_scalar_of_the_type() {
        let mut declaration = shift_declaration();
        declaration["targets"] = json!(["/operator/params"]);
        assert!(declaration_error(json!([declaration.clone()])).contains("is no integer"));

        declaration["targets"] = json!(["/operator/params/granularity"]);
        assert!(declaration_error(json!([declaration])).contains("is no integer"));

        let mut declaration = expression_declaration();
        declaration["type"] = json!("number");
        assert!(declaration_error(json!([declaration])).contains("is no number"));
    }

    #[test]
    fn it_rejects_targets_with_different_values() {
        let declaration = json!({
            "name": "x",
            "type": "number",
            "targets": ["/operator/params/points/0/x", "/operator/params/points/1/y"]
        });
        match validate_parameters(&points_graph(json!([declaration]))) {
            Err(ParameterError::InvalidParameterDeclaration { name, reason }) => {
                assert_eq!(name, "x");
                assert!(reason.contains("different values"), "{reason}");
            }
            other => panic!("expected an invalid declaration, got {other:?}"),
        }
    }

    #[test]
    fn it_rejects_overlapping_targets() {
        let mut other = no_data_declaration();
        other["name"] = json!("shift2");
        other["type"] = json!("integer");
        other["targets"] = json!(["/operator/params/value"]);
        assert!(declaration_error(json!([shift_declaration(), other])).contains("overlaps"));

        let mut twice = shift_declaration();
        twice["targets"] = json!(["/operator/params/value", "/operator/params/value"]);
        assert!(declaration_error(json!([twice])).contains("overlaps"));

        // a target inside another target: checked on the pointers, independent of the graph
        let overlap = |targets: &[(&'static str, &'static str)]| {
            check_overlaps(
                targets
                    .iter()
                    .map(|(name, t)| (*name, *t, pointer_tokens(t).unwrap()))
                    .collect(),
            )
            .err()
            .map(|e| e.to_string())
        };
        assert_eq!(
            overlap(&[
                ("a", "/operator/params/a/x"),
                ("b", "/operator/params/b"),
                ("c", "/operator/params/a"),
            ]),
            Some(
                "Invalid declaration of parameter `a`: target `/operator/params/a/x` overlaps with target `/operator/params/a`"
                    .to_string()
            )
        );
        // a sibling that sorts between a pointer and its extension
        assert!(
            overlap(&[
                ("a", "/operator/params/a/b/c"),
                ("b", "/operator/params/a/a"),
                ("c", "/operator/params/a"),
            ])
            .is_some()
        );
        assert_eq!(
            overlap(&[
                ("a", "/operator/params/ab"),
                ("b", "/operator/params/a"),
                ("c", "/operator/params/a~1b"),
                ("d", "/operator/params/b/0"),
                ("e", "/operator/params/b/1"),
            ]),
            None
        );
    }

    #[test]
    fn it_limits_parameters_and_targets() {
        let many: Vec<_> = (0..=MAX_PARAMETERS)
            .map(|i| {
                let mut d = no_data_declaration();
                d["name"] = json!(format!("p{i}"));
                d
            })
            .collect();
        assert!(
            declaration_error(json!(many)).contains("at most 64 parameters"),
            "{}",
            declaration_error(json!(many))
        );

        let mut declaration = shift_declaration();
        declaration["targets"] = json!(vec![
            "/operator/params/value";
            MAX_TARGETS_PER_PARAMETER + 1
        ]);
        assert!(declaration_error(json!([declaration])).contains("at most 64 targets"));

        // the limits are checked before the bindings
        let graph = ProcessingGraph {
            parameters: vec![
                serde_json::from_value(no_data_declaration()).unwrap();
                MAX_PARAMETERS + 1
            ],
            ..raster_graph(json!([]))
        };
        assert!(matches!(
            bind(&graph, &bindings(json!({ "nope": 1 })), BindMode::Full),
            Err(ParameterError::InvalidParameterDeclaration { .. })
        ));
    }

    #[test]
    fn it_accepts_escaped_pointers() {
        let graph = graph(json!({
            "type": "Vector",
            "operator": {
                "type": "VisualPointClustering",
                "params": {
                    "minRadiusPx": 8.0,
                    "deltaPx": 1.0,
                    "resolution": 1.0,
                    "radiusColumn": "__radius",
                    "countColumn": "__count",
                    "columnAggregates": {
                        "a/b~c": {
                            "columnName": "population",
                            "aggregateType": "meanNumber"
                        }
                    }
                },
                "sources": {
                    "vector": {
                        "type": "MockPointSource",
                        "params": { "points": [{ "x": 0.0, "y": 0.0 }] }
                    }
                }
            },
            "parameters": [{
                "name": "column",
                "type": "string",
                "targets": ["/operator/params/columnAggregates/a~1b~0c/columnName"]
            }]
        }));
        validate_parameters(&graph).unwrap();

        let bound = bind(
            &graph,
            &bindings(json!({ "column": "area" })),
            BindMode::Full,
        )
        .unwrap();
        assert_eq!(
            api_json(&bound)["operator"]["params"]["columnAggregates"]["a/b~c"]["columnName"],
            json!("area")
        );
    }

    #[test]
    fn it_rejects_non_canonical_array_indices() {
        for index in ["00", "-", "+1", "01", " 1", "1 ", "0x1"] {
            let target = format!("/operator/params/points/{index}/x");
            let declaration = json!({
                "name": "x",
                "type": "number",
                "targets": [target]
            });
            match validate_parameters(&points_graph(json!([declaration]))) {
                Err(ParameterError::InvalidParameterDeclaration { reason, .. }) => {
                    assert!(reason.contains("does not exist"), "{target}: {reason}");
                }
                other => panic!("{target}: expected an invalid declaration, got {other:?}"),
            }
        }
    }

    #[test]
    fn it_normalizes_whole_floats_for_integer_parameters() {
        // clients that only know floats (e.g. the generated Rust client) send `1.0` for an integer
        let with_floats = raster_graph(json!([{
            "name": "shift",
            "type": "integer",
            "targets": ["/operator/params/value"],
            "enum": [1.0, 2.0, 3],
            "minimum": 1.0,
            "maximum": 3.0
        }]));
        let with_integers = raster_graph(json!([{
            "name": "shift",
            "type": "integer",
            "targets": ["/operator/params/value"],
            "enum": [1, 2, 3],
            "minimum": 1,
            "maximum": 3
        }]));
        validate_parameters(&with_floats).unwrap();
        assert_eq!(with_floats, with_integers);
        assert_eq!(
            ProcessingGraphId::from_hash(&with_floats),
            ProcessingGraphId::from_hash(&with_integers)
        );
        assert_eq!(
            with_floats.parameters[0].r#enum,
            Some(vec![
                ParameterValue::Integer(1),
                ParameterValue::Integer(2),
                ParameterValue::Integer(3)
            ])
        );
        bind(
            &with_floats,
            &bindings(json!({ "shift": 2.0 })),
            BindMode::Full,
        )
        .unwrap();

        // non-whole floats stay invalid for an integer parameter
        let mut declaration = shift_declaration();
        declaration["enum"] = json!([1.0, 2.5]);
        assert!(declaration_error(json!([declaration])).contains("is no integer"));

        // a number parameter keeps floats
        let points = points_graph(json!([{
            "name": "x",
            "type": "number",
            "targets": ["/operator/params/points/0/x", "/operator/params/points/1/x"],
            "enum": [1.5, 2.0]
        }]));
        assert_eq!(
            points.parameters[0].r#enum,
            Some(vec![
                ParameterValue::Number(1.5),
                ParameterValue::Number(2.0)
            ])
        );
    }

    #[test]
    fn it_rejects_defaults_that_violate_constraints() {
        let mut declaration = shift_declaration();
        declaration["minimum"] = json!(2);
        assert!(declaration_error(json!([declaration])).contains("less than the minimum"));

        let mut declaration = shift_declaration();
        declaration["maximum"] = json!(0);
        assert!(declaration_error(json!([declaration])).contains("greater than the maximum"));

        let mut declaration = shift_declaration();
        declaration["enum"] = json!([2, 3]);
        assert!(declaration_error(json!([declaration])).contains("is not one of"));

        let mut declaration = expression_declaration();
        declaration["enum"] = json!(["A", "A + 1"]);
        assert!(declaration_error(json!([declaration])).contains("is not one of"));
    }

    #[test]
    fn it_rejects_inconsistent_constraints() {
        let mut declaration = shift_declaration();
        declaration["minimum"] = json!(5);
        declaration["maximum"] = json!(4);
        assert!(declaration_error(json!([declaration])).contains("greater than `maximum`"));

        let mut declaration = expression_declaration();
        declaration["minimum"] = json!(0);
        assert!(declaration_error(json!([declaration])).contains("only allowed for number"));

        let mut declaration = shift_declaration();
        declaration["enum"] = json!([1, "two"]);
        assert!(declaration_error(json!([declaration])).contains("is no integer"));

        let mut declaration = shift_declaration();
        declaration["enum"] = json!([1, 1.5]);
        assert!(declaration_error(json!([declaration])).contains("is no integer"));

        let mut declaration = shift_declaration();
        declaration["enum"] = json!([]);
        assert!(declaration_error(json!([declaration])).contains("must not be empty"));
    }

    #[test]
    fn it_returns_a_graph_without_parameters_unchanged() {
        let graph = raster_graph(json!([]));
        let bound = bind(&graph, &Bindings::new(), BindMode::Full).unwrap();
        assert_eq!(bound, graph);
        assert_eq!(effective_id(&bound), ProcessingGraphId::from_hash(&graph));

        let (bound, id) = resolve_graph(&graph, &Bindings::new()).unwrap();
        assert_eq!(bound, graph);
        assert_eq!(id, ProcessingGraphId::from_hash(&graph));
    }

    #[test]
    fn it_round_trips_through_the_api_form() {
        // a graph with parameters is converted to the API form and back;
        // binding nothing gives the same graph as the one without declarations
        for (with_parameters, without_parameters) in [
            (
                raster_graph(all_raster_declarations()),
                raster_graph(json!([])),
            ),
            (
                points_graph(json!([x_declaration()])),
                points_graph(json!([])),
            ),
        ] {
            let (bound, id) = resolve_graph(&with_parameters, &Bindings::new()).unwrap();
            assert_eq!(bound, without_parameters);
            assert_eq!(id, ProcessingGraphId::from_hash(&without_parameters));
        }
    }

    #[test]
    fn it_rejects_unknown_parameters() {
        let unknown = bindings(json!({ "nope": 1 }));

        for graph in [
            raster_graph(json!([])),
            raster_graph(all_raster_declarations()),
        ] {
            for mode in [BindMode::Full, BindMode::Partial] {
                match bind(&graph, &unknown, mode) {
                    Err(ParameterError::UnknownParameter { name }) => assert_eq!(name, "nope"),
                    other => panic!("expected an unknown parameter, got {other:?}"),
                }
            }
        }
    }

    #[test]
    fn it_parses_values_from_strings() {
        let graph = raster_graph(all_raster_declarations());
        let bindings = Bindings::from_query_string(
            "param.shift=-3&param.expression=A%20%2B%201&param.map_no_data=true&other=1",
        )
        .unwrap();

        let bound = bind(&graph, &bindings, BindMode::Full).unwrap();
        let json = api_json(&bound);

        assert_eq!(json["operator"]["params"]["value"], json!(-3));
        assert_eq!(
            json["operator"]["sources"]["source"]["params"]["expression"],
            json!("A + 1")
        );
        assert_eq!(
            json["operator"]["sources"]["source"]["params"]["mapNoData"],
            json!(true)
        );
        assert!(json.get("parameters").is_none());

        let graph = points_graph(json!([x_declaration()]));
        let bound = bind(
            &graph,
            &Bindings::from_query_string("param.x=2.25").unwrap(),
            BindMode::Full,
        )
        .unwrap();
        let json = api_json(&bound);
        assert_eq!(json["operator"]["params"]["points"][0]["x"], json!(2.25));
        assert_eq!(json["operator"]["params"]["points"][1]["x"], json!(2.25));
    }

    #[test]
    fn it_accepts_typed_json_values() {
        let graph = raster_graph(all_raster_declarations());
        let bound = bind(
            &graph,
            &bindings(json!({ "shift": 4.0, "expression": "A", "map_no_data": false })),
            BindMode::Full,
        )
        .unwrap();
        assert_eq!(api_json(&bound)["operator"]["params"]["value"], json!(4));

        let graph = points_graph(json!([x_declaration()]));
        let bound = bind(&graph, &bindings(json!({ "x": 3 })), BindMode::Full).unwrap();
        assert_eq!(
            api_json(&bound)["operator"]["params"]["points"][1]["x"],
            json!(3.0)
        );
    }

    #[test]
    fn it_rejects_values_of_the_wrong_type() {
        let raster = raster_graph(all_raster_declarations());
        let points = points_graph(json!([x_declaration()]));

        for (graph, name, value) in [
            (&raster, "shift", json!("1.5")),
            (&raster, "shift", json!("one")),
            (&raster, "shift", json!(1.5)),
            (&raster, "shift", json!(true)),
            (&raster, "expression", json!(5)),
            (&raster, "expression", json!(null)),
            (&raster, "map_no_data", json!("yes")),
            (&raster, "map_no_data", json!(1)),
            (&points, "x", json!("abc")),
            (&points, "x", json!("NaN")),
            (&points, "x", json!("inf")),
            (&points, "x", json!([1])),
            (&points, "x", json!({ "value": 1 })),
        ] {
            let mut b = Bindings::new();
            b.insert(name, value.clone()).unwrap();
            match bind(graph, &b, BindMode::Full) {
                Err(ParameterError::InvalidParameterValue { name: n, .. }) => assert_eq!(n, name),
                other => panic!("{name}={value}: expected an invalid value, got {other:?}"),
            }
        }
    }

    #[test]
    fn it_checks_range_and_enum() {
        let points = points_graph(json!([x_declaration()]));
        for (value, ok) in [("0", true), ("10", true), ("-0.1", false), ("10.5", false)] {
            let result = bind(
                &points,
                &Bindings::from_query_string(&format!("param.x={value}")).unwrap(),
                BindMode::Full,
            );
            assert_eq!(result.is_ok(), ok, "{value}: {result:?}");
        }

        let mut declaration = expression_declaration();
        declaration["enum"] = json!(["A * 2", "A + 1"]);
        let raster = raster_graph(json!([declaration]));
        bind(
            &raster,
            &bindings(json!({ "expression": "A + 1" })),
            BindMode::Full,
        )
        .unwrap();
        match bind(
            &raster,
            &bindings(json!({ "expression": "A - 1" })),
            BindMode::Full,
        ) {
            Err(ParameterError::InvalidParameterValue { reason, .. }) => {
                assert!(reason.contains("is not one of"), "{reason}");
            }
            other => panic!("expected an invalid value, got {other:?}"),
        }
    }

    #[test]
    fn it_requires_required_parameters_in_full_binding() {
        let mut declaration = shift_declaration();
        declaration["required"] = json!(true);
        let graph = raster_graph(json!([declaration, expression_declaration()]));

        match bind(&graph, &Bindings::new(), BindMode::Full) {
            Err(ParameterError::MissingRequiredParameter { name }) => assert_eq!(name, "shift"),
            other => panic!("expected a missing parameter, got {other:?}"),
        }

        bind(&graph, &bindings(json!({ "shift": 2 })), BindMode::Full).unwrap();

        let partial = bind(
            &graph,
            &bindings(json!({ "expression": "A" })),
            BindMode::Partial,
        )
        .unwrap();
        assert_eq!(partial.parameters.len(), 1);
        assert_eq!(partial.parameters[0].name, "shift");
        assert!(partial.parameters[0].required);
    }

    #[test]
    fn it_keeps_unbound_declarations_in_partial_binding() {
        let graph = raster_graph(all_raster_declarations());
        let partial = bind(&graph, &bindings(json!({ "shift": 5 })), BindMode::Partial).unwrap();

        let names: Vec<_> = partial.parameters.iter().map(|d| d.name.as_str()).collect();
        assert_eq!(names, ["expression", "map_no_data"]);
        assert_eq!(api_json(&partial)["operator"]["params"]["value"], json!(5));
        validate_parameters(&partial).unwrap();

        // binding the rest of a partially bound graph equals binding everything at once
        let rest = bindings(json!({ "expression": "A + 3" }));
        let all = bindings(json!({ "shift": 5, "expression": "A + 3" }));
        assert_eq!(
            resolve_graph(&partial, &rest).unwrap(),
            resolve_graph(&graph, &all).unwrap()
        );

        // a partial binding of nothing keeps the graph
        let unchanged = bind(&graph, &Bindings::new(), BindMode::Partial).unwrap();
        assert_eq!(unchanged, graph);
    }

    #[test]
    fn it_gives_the_same_id_for_no_binding_and_the_defaults() {
        let graph = raster_graph(all_raster_declarations());
        let (_, nothing) = resolve_graph(&graph, &Bindings::new()).unwrap();
        let (_, defaults) = resolve_graph(
            &graph,
            &bindings(json!({ "shift": 1, "expression": "A * 2", "map_no_data": false })),
        )
        .unwrap();
        let (_, defaults_from_strings) = resolve_graph(
            &graph,
            &Bindings::from_query_string(
                "param.shift=1&param.expression=A%20*%202&param.map_no_data=false",
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(nothing, defaults);
        assert_eq!(nothing, defaults_from_strings);
        assert_ne!(nothing, ProcessingGraphId::from_hash(&graph));

        let points = points_graph(json!([x_declaration()]));
        let (_, nothing) = resolve_graph(&points, &Bindings::new()).unwrap();
        let (_, default) = resolve_graph(
            &points,
            &Bindings::from_query_string("param.x=1.5").unwrap(),
        )
        .unwrap();
        assert_eq!(nothing, default);
    }

    #[test]
    fn it_gives_different_ids_for_different_values() {
        let graph = raster_graph(all_raster_declarations());
        let (_, a) = resolve_graph(&graph, &bindings(json!({ "shift": 2 }))).unwrap();
        let (_, b) = resolve_graph(&graph, &bindings(json!({ "shift": 3 }))).unwrap();
        let (_, a_again) = resolve_graph(&graph, &bindings(json!({ "shift": "2" }))).unwrap();
        assert_ne!(a, b);
        assert_eq!(a, a_again);
    }

    #[test]
    fn it_rejects_values_that_the_operator_rejects() {
        // `value` of `TimeShift` is an `i32`
        let graph = raster_graph(all_raster_declarations());
        let mut declaration = shift_declaration();
        declaration
            .as_object_mut()
            .unwrap()
            .remove("maximum")
            .unwrap();
        let unbounded = raster_graph(json!([declaration]));
        assert!(matches!(
            bind(
                &unbounded,
                &bindings(json!({ "shift": 1_i64 << 40 })),
                BindMode::Full
            ),
            Err(ParameterError::InvalidBoundProcessingGraph { .. })
        ));
        assert!(bind(&graph, &bindings(json!({ "shift": 12 })), BindMode::Full).is_ok());
    }

    #[test]
    fn it_keeps_the_ids_of_existing_graphs() {
        // ids of graphs without parameters must not change, because they are stored and referenced
        let cases = [
            (
                json!({
                    "type": "Vector",
                    "operator": {
                        "type": "MockPointSource",
                        "params": { "points": [{ "x": 0.0, "y": 0.1 }, { "x": 1.0, "y": 1.1 }] }
                    }
                }),
                r#"{"type":"Vector","operator":{"type":"MockPointSource","params":{"points":[{"x":0.0,"y":0.1},{"x":1.0,"y":1.1}],"spatialBounds":{"type":"none"}}}}"#,
                "46b213f5-fa26-5a2b-bcd9-9c85f2d1dc0c",
            ),
            (
                json!({ "type": "Raster", "operator": raster_operator() }),
                r#"{"type":"Raster","operator":{"type":"TimeShift","params":{"type":"relative","granularity":"months","value":1},"sources":{"source":{"type":"Expression","params":{"expression":"A * 2","outputType":"F32","outputBand":null,"mapNoData":false},"sources":{"raster":{"type":"GdalSource","params":{"data":"ndvi"}}}}}}}"#,
                "04f72a64-4e6e-5fad-87ca-59e3ed8cfd36",
            ),
        ];

        for (api_json, serialized, id) in cases {
            let graph = graph(api_json);
            assert_eq!(serde_json::to_string(&graph).unwrap(), serialized);
            assert_eq!(ProcessingGraphId::from_hash(&graph).to_string(), id);
        }
    }

    #[test]
    fn it_serializes_declarations() {
        let graph = raster_graph(json!([{
            "name": "shift",
            "type": "integer",
            "targets": ["/operator/params/value"],
            "enum": [1, 2],
            "required": true
        }, {
            "name": "x",
            "type": "number",
            "targets": ["/operator/sources/source/params/expression"],
            "minimum": 0.5
        }]));
        let json = serde_json::to_value(&graph).unwrap();
        assert_eq!(
            json["parameters"],
            json!([{
                "name": "shift",
                "type": "integer",
                "targets": ["/operator/params/value"],
                "required": true,
                "enum": [1, 2]
            }, {
                "name": "x",
                "type": "number",
                "targets": ["/operator/sources/source/params/expression"],
                "minimum": 0.5
            }])
        );
        let back: ProcessingGraph = serde_json::from_value(json).unwrap();
        assert_eq!(back, graph);
    }

    #[test]
    fn it_reads_bindings_from_query_strings_and_bodies() {
        let b = Bindings::from_query_string(
            "service=WMS&param.a=1&param.b=x%20y&param.=z&paramc=2&param.c=",
        )
        .unwrap();
        assert_eq!(
            b.iter().collect::<Vec<_>>(),
            [
                ("", &json!("z")),
                ("a", &json!("1")),
                ("b", &json!("x y")),
                ("c", &json!(""))
            ]
        );

        assert!(matches!(
            Bindings::from_query_string("param.a=1&param.a=2"),
            Err(ParameterError::InvalidParameterValue { name, .. }) if name == "a"
        ));

        let body: Bindings = serde_json::from_str(r#"{"b": 2, "a": "x", "c": true}"#).unwrap();
        assert_eq!(
            body.iter().map(|(k, _)| k).collect::<Vec<_>>(),
            ["a", "b", "c"]
        );
        assert_eq!(
            body,
            Bindings::from_json_object(
                json!({"a": "x", "b": 2, "c": true})
                    .as_object()
                    .unwrap()
                    .clone()
            )
        );
        assert!(serde_json::from_str::<Bindings>("[1]").is_err());
    }

    #[test]
    fn it_writes_bindings_to_query_strings() {
        assert_eq!(Bindings::new().to_query_string(), "");

        let b = bindings(json!({"z": "a b&c=d", "a": 1.5, "m": true, "n": "ü/?"}));
        let query = b.to_query_string();
        assert_eq!(
            query,
            "param.a=1.5&param.m=true&param.n=%C3%BC%2F%3F&param.z=a+b%26c%3Dd"
        );

        // it reads them back as strings, which the declared type parses
        assert_eq!(
            Bindings::from_query_string(&query).unwrap(),
            bindings(json!({"z": "a b&c=d", "a": "1.5", "m": "true", "n": "ü/?"}))
        );
    }

    #[tokio::test]
    async fn it_resolves_layer_graphs_with_and_without_the_cache() {
        let graph = raster_graph(json!([shift_declaration()]));
        let stored_id = ProcessingGraphId::from_hash(&graph);

        for _ in 0..2 {
            let resolved = resolve_layer_graph(
                graph.clone(),
                &bindings(json!({"shift": 3})),
                ResolveFor::Query,
            )
            .await
            .unwrap();
            let (expected, expected_id) =
                resolve_graph(&graph, &bindings(json!({"shift": 3}))).unwrap();
            assert_eq!(resolved.graph, expected);
            assert_eq!(resolved.id, expected_id);
            assert_eq!(resolved.stored_id, stored_id);
            assert_ne!(resolved.id, stored_id);
        }

        // errors are not cached and are returned each time
        for _ in 0..2 {
            assert!(matches!(
                resolve_layer_graph(graph.clone(), &bindings(json!({"nope": 3})), ResolveFor::Query).await,
                Err(ParameterError::UnknownParameter { name }) if name == "nope"
            ));
        }

        // a graph without parameters keeps its id and rejects every binding
        let plain = raster_graph(json!([]));
        let resolved = resolve_layer_graph(plain.clone(), &Bindings::new(), ResolveFor::Query)
            .await
            .unwrap();
        assert_eq!(resolved.graph, plain);
        assert_eq!(resolved.id, ProcessingGraphId::from_hash(&plain));
        assert_eq!(resolved.id, resolved.stored_id);
        assert!(matches!(
            resolve_layer_graph(plain, &bindings(json!({"shift": 3})), ResolveFor::Query).await,
            Err(ParameterError::UnknownParameter { name }) if name == "shift"
        ));
    }

    #[test]
    fn it_limits_the_length_of_string_bindings() {
        let graph = raster_graph(json!([shift_declaration(), expression_declaration()]));

        let longest = "A".repeat(MAX_BINDING_LENGTH);
        bind(
            &graph,
            &bindings(json!({"expression": longest})),
            BindMode::Full,
        )
        .unwrap();

        // also for values of other types that arrive as strings, since errors repeat the value
        for (name, value) in [
            ("expression", "A".repeat(MAX_BINDING_LENGTH + 1)),
            ("shift", "1".repeat(MAX_BINDING_LENGTH + 1)),
        ] {
            let error = bind(&graph, &bindings(json!({ name: value })), BindMode::Full)
                .unwrap_err()
                .to_string();
            assert_eq!(
                error,
                format!(
                    "Invalid value for parameter `{name}`: the value is longer than {MAX_BINDING_LENGTH} bytes"
                )
            );
        }
    }

    #[test]
    fn it_keys_the_cache_by_the_parsed_values() {
        let graph = raster_graph(json!([
            shift_declaration(),
            expression_declaration(),
            no_data_declaration()
        ]));
        let key = |object: serde_json::Value| {
            bindings_cache_key(&parse_bindings(&graph, &bindings(object), true).unwrap()).unwrap()
        };

        // spellings of the same value share a key
        let one = key(json!({"shift": 1}));
        for spelling in [json!(" 1"), json!("01"), json!("+1"), json!(1.0)] {
            assert_eq!(key(json!({ "shift": spelling })), one, "{spelling}");
        }
        assert_eq!(
            key(json!({"map_no_data": " true", "shift": "1"})),
            key(json!({"shift": 1, "map_no_data": true}))
        );

        // different values and different parameters do not
        assert_ne!(key(json!({"shift": 2})), one);
        assert_ne!(key(json!({"expression": "1"})), one);
        assert_ne!(
            key(json!({"expression": "A"})),
            key(json!({"expression": " A"}))
        );
    }

    #[tokio::test]
    async fn it_does_not_mix_up_cached_bound_graphs() {
        let graph_a = raster_graph(json!([shift_declaration()]));
        let mut operator_b = raster_operator();
        operator_b["sources"]["source"]["params"]["expression"] = json!("A * 3");
        let graph_b = graph(json!({
            "type": "Raster",
            "operator": operator_b,
            "parameters": [shift_declaration()],
        }));
        assert_ne!(
            ProcessingGraphId::from_hash(&graph_a),
            ProcessingGraphId::from_hash(&graph_b)
        );

        let cases = [
            (&graph_a, json!({"shift": 2})),
            (&graph_b, json!({"shift": 2})),
            (&graph_a, json!({"shift": 3})),
            (&graph_b, json!({"shift": 3})),
            (&graph_a, json!({})),
            (&graph_b, json!({})),
        ];

        // twice, so that the second round reads every case from the cache
        let mut ids = HashSet::new();
        for round in 0..2 {
            for (stored, object) in &cases {
                let b = bindings(object.clone());
                let resolved = resolve_layer_graph((*stored).clone(), &b, ResolveFor::Query)
                    .await
                    .unwrap();
                let (expected, expected_id) = resolve_graph(stored, &b).unwrap();
                assert_eq!(resolved.graph, expected, "{object}");
                assert_eq!(resolved.id, expected_id, "{object}");
                assert_eq!(resolved.stored_id, ProcessingGraphId::from_hash(stored));
                if round == 0 {
                    ids.insert(resolved.id);
                }
            }
        }
        // two graphs with equal bindings and one graph with two bindings are all different
        assert_eq!(ids.len(), cases.len());
    }

    #[test]
    fn it_names_the_expected_type_with_its_article() {
        let raster = raster_graph(all_raster_declarations());
        let points = points_graph(json!([x_declaration()]));
        for (graph, name, value, expected) in [
            (
                &raster,
                "shift",
                json!("abc"),
                "expected an integer, got `\"abc\"`",
            ),
            (
                &raster,
                "expression",
                json!(5),
                "expected a string, got `5`",
            ),
            (
                &raster,
                "map_no_data",
                json!("yes"),
                "expected a boolean, got `\"yes\"`",
            ),
            (
                &points,
                "x",
                json!("abc"),
                "expected a number, got `\"abc\"`",
            ),
        ] {
            let b = bindings(json!({ name: value }));
            match bind(graph, &b, BindMode::Full) {
                Err(ParameterError::InvalidParameterValue { reason, .. }) => {
                    assert_eq!(reason, expected);
                }
                other => panic!("{name}: expected an invalid value, got {other:?}"),
            }
        }
    }

    /// Names come from requests without a limit, so error messages repeat only their start.
    #[tokio::test]
    async fn it_cuts_long_names_in_error_messages() {
        let long = "a".repeat(10_000);
        let cut = format!("{}…", "a".repeat(MAX_NAME_LENGTH));
        // a multi-byte character across the limit is not split
        let multi_byte = format!("a{}", "ä".repeat(100));
        let multi_byte_cut = format!("a{}…", "ä".repeat((MAX_NAME_LENGTH - 1) / 2));

        for (name, expected) in [
            (long.as_str(), cut.as_str()),
            (multi_byte.as_str(), multi_byte_cut.as_str()),
            ("a-b", "a-b"),
        ] {
            let b =
                Bindings::from_json_object([(name.to_string(), json!(1))].into_iter().collect());
            for graph in [
                raster_graph(json!([])),
                raster_graph(all_raster_declarations()),
            ] {
                match bind(&graph, &b, BindMode::Full) {
                    Err(ParameterError::UnknownParameter { name }) => assert_eq!(name, expected),
                    other => panic!("expected an unknown parameter, got {other:?}"),
                }
                match resolve_layer_graph(graph, &b, ResolveFor::Query).await {
                    Err(ParameterError::UnknownParameter { name }) => assert_eq!(name, expected),
                    other => panic!("expected an unknown parameter, got {other:?}"),
                }
            }

            let twice = format!("param.{name}=1&param.{name}=2");
            match Bindings::from_query_string(&twice) {
                Err(ParameterError::InvalidParameterValue { name, .. }) => {
                    assert_eq!(name, expected);
                }
                other => panic!("expected a duplicate binding, got {other:?}"),
            }
        }

        // a declaration may not have a longer name
        let mut declaration = shift_declaration();
        declaration["name"] = json!("a".repeat(MAX_NAME_LENGTH));
        validate_parameters(&raster_graph(json!([declaration.clone()]))).unwrap();
        declaration["name"] = json!(long);
        match validate_parameters(&raster_graph(json!([declaration]))) {
            Err(ParameterError::InvalidParameterDeclaration { name, reason }) => {
                assert_eq!(name, cut);
                assert!(reason.contains("at most 128 bytes"), "{reason}");
            }
            other => panic!("expected an invalid declaration, got {other:?}"),
        }
    }

    /// An invalid declaration is a fault of the stored graph, which is reported before any fault
    /// of the bindings.
    #[tokio::test]
    async fn it_reports_invalid_declarations_before_invalid_bindings() {
        let mut declaration = shift_declaration();
        declaration["targets"] = json!(["/operator/params/nope"]);
        let graph = raster_graph(json!([declaration]));

        for object in [
            json!({}),
            json!({ "shift": 1 }),
            json!({ "nope": 1 }),
            json!({ "shift": "abc" }),
            json!({ "shift": 99 }),
        ] {
            let b = bindings(object.clone());
            for mode in [BindMode::Full, BindMode::Partial] {
                assert!(
                    matches!(
                        bind(&graph, &b, mode),
                        Err(ParameterError::InvalidParameterDeclaration { .. })
                    ),
                    "{object}"
                );
            }
            for resolve_for in [ResolveFor::Query, ResolveFor::Metadata] {
                assert!(
                    matches!(
                        resolve_layer_graph(graph.clone(), &b, resolve_for).await,
                        Err(ParameterError::InvalidParameterDeclaration { .. })
                    ),
                    "{object}"
                );
            }
        }
    }

    #[tokio::test]
    async fn it_applies_defaults_of_required_parameters_for_metadata() {
        let mut declaration = shift_declaration();
        declaration["required"] = json!(true);
        let graph = raster_graph(json!([declaration]));

        // a query needs the binding, metadata takes the default
        assert!(matches!(
            resolve_layer_graph(graph.clone(), &Bindings::new(), ResolveFor::Query).await,
            Err(ParameterError::MissingRequiredParameter { name }) if name == "shift"
        ));
        let metadata = resolve_layer_graph(graph.clone(), &Bindings::new(), ResolveFor::Metadata)
            .await
            .unwrap();
        assert_eq!(metadata.graph.parameters, Vec::new());
        assert_eq!(
            api_json(&metadata.graph)["operator"],
            api_json(&graph)["operator"]
        );

        // with the binding, both give the same graph
        let b = bindings(json!({"shift": 2}));
        let query = resolve_layer_graph(graph.clone(), &b, ResolveFor::Query)
            .await
            .unwrap();
        let metadata = resolve_layer_graph(graph, &b, ResolveFor::Metadata)
            .await
            .unwrap();
        assert_eq!(query, metadata);
    }
}
