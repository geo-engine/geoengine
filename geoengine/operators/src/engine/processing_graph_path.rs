use std::fmt::{Display, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

/// A path to an operator within an operator graph (processing graph).
///
/// It knows the [`OperatorGraph`] it refers to, so that only paths of the submitted processing
/// graph are shown to users.
///
/// Besides the indices of the sources on the way from the root operator, it knows the names of
/// the operators on that way ([`OperatorPathStep`]), so that a failed operator can be named by the
/// operators above it ([`BreadcrumbLevel`]).
/// The provided `initialize` of the operator traits names the operator at the path and its inputs
/// ([`ProcessingGraphOperatorPath::with_operator`]) before the operator appends the indices of its
/// sources ([`ProcessingGraphOperatorPath::clone_and_append`]).
///
/// Paths are equal if their graphs and indices are equal; the names are no part of their identity,
/// and their [`Display`] shows only the indices, e.g. `[0, 1]`.
///
/// Its contents are immutable and shared, so that a clone allocates nothing: paths are cloned for
/// every query and every item of a result stream, e.g. for the quota, while new contents are only
/// built during the initialization ([`ProcessingGraphOperatorPath::with_operator`],
/// [`ProcessingGraphOperatorPath::clone_and_append`]).
#[derive(Debug, Clone)]
pub struct ProcessingGraphOperatorPath {
    data: Arc<PathData>,
}

/// The shared contents of a [`ProcessingGraphOperatorPath`].
#[derive(Debug, Clone)]
struct PathData {
    steps: Vec<OperatorPathStep>,
    operator: Option<PathOperator>,
    graph: OperatorGraph,
}

/// The operator at a [`ProcessingGraphOperatorPath`], once `initialize` named it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct PathOperator {
    name: &'static str,
    inputs: Vec<OperatorInput>,
}

impl PathOperator {
    /// The 1-based number of the input at `source_index` among the inputs of the operator, if
    /// another input has the same name, so that its name alone does not tell which input it is.
    fn ambiguous_input_number(&self, source_index: u8) -> Option<usize> {
        let position = self
            .inputs
            .iter()
            .position(|input| input.source_index == source_index)?;
        let name = self.inputs[position].operator;
        let same_named = self
            .inputs
            .iter()
            .filter(|input| input.operator == name)
            .count();
        (same_named > 1).then_some(position + 1)
    }
}

/// An input of an operator, i.e. a direct source of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OperatorInput {
    /// The name of the operator at the input, its `type` in the processing graph.
    pub operator: &'static str,
    /// The index that the input appends to the path of the operator
    /// ([`ProcessingGraphOperatorPath::clone_and_append`]).
    pub source_index: u8,
}

impl OperatorInput {
    /// The input `operator` at `source_index`.
    pub fn new(operator: &'static str, source_index: u8) -> Self {
        Self {
            operator,
            source_index,
        }
    }

    /// The inputs `operators`, at consecutive indices from `first_index` on.
    pub fn numbered(
        operators: impl IntoIterator<Item = &'static str>,
        first_index: u8,
    ) -> Vec<Self> {
        (first_index..)
            .zip(operators)
            .map(|(source_index, operator)| Self::new(operator, source_index))
            .collect()
    }
}

/// A step of a [`ProcessingGraphOperatorPath`] from an operator to one of its sources.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OperatorPathStep {
    /// The name of the operator whose source the step leads to, its `type` in the processing
    /// graph, e.g. `Expression`; `None` if the path was not built by `initialize`.
    pub operator: Option<&'static str>,
    /// The index of the source among the sources of the operator.
    pub source_index: u8,
    /// The 1-based number of the source among the inputs of the operator, in the order in which
    /// a user writes them, if another input of the operator has the same name; `None` if its name
    /// is unique among the inputs, or unknown.
    pub ambiguous_input_number: Option<usize>,
}

/// An operator on the way from the root operator of a processing graph to an operator: its name
/// and, if a sibling below the same parent has the same name, the number of its input.
///
/// It is displayed as `GdalSource`, or as `GdalSource (input 2)` if the name is ambiguous.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BreadcrumbLevel {
    /// The name of the operator, its `type` in the processing graph.
    pub name: &'static str,
    /// The 1-based number of the input of the parent at which the operator is, only if a sibling
    /// has the same name.
    pub input_number: Option<usize>,
}

impl Display for BreadcrumbLevel {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self.input_number {
            Some(input_number) => write!(f, "{} (input {input_number})", self.name),
            None => write!(f, "{}", self.name),
        }
    }
}

/// The processing graph that a [`ProcessingGraphOperatorPath`] refers to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OperatorGraph {
    /// The processing graph as it was submitted, e.g. registered by a user, whose paths users
    /// can follow in the graph they sent.
    Submitted,
    /// A graph that the server derived from the submitted one, e.g. optimized for a resolution,
    /// or an operator that the server injected around it, e.g. a reprojection to the requested
    /// spatial reference.
    /// Its paths do not refer to the operators of the submitted graph.
    Derived,
}

impl ProcessingGraphOperatorPath {
    fn new(steps: Vec<OperatorPathStep>, graph: OperatorGraph) -> Self {
        Self {
            data: Arc::new(PathData {
                steps,
                operator: None,
                graph,
            }),
        }
    }

    /// Creates the root path of a submitted processing graph.
    pub fn initialize_root() -> Self {
        Self::new(Vec::new(), OperatorGraph::Submitted)
    }

    /// Creates the root path of a graph that the server derived from a submitted processing
    /// graph ([`OperatorGraph::Derived`]), e.g. after an optimization, or of an operator that it
    /// injected around one.
    pub fn initialize_derived_root() -> Self {
        Self::new(Vec::new(), OperatorGraph::Derived)
    }

    /// The path, with `operator` as the name of the operator at it and `inputs` as its inputs,
    /// so that the paths of its sources ([`ProcessingGraphOperatorPath::clone_and_append`]) know
    /// their ancestors and whether a sibling has the same name.
    #[must_use]
    pub fn with_operator(self, operator: &'static str, inputs: Vec<OperatorInput>) -> Self {
        let data = Arc::unwrap_or_clone(self.data);
        Self {
            data: Arc::new(PathData {
                operator: Some(PathOperator {
                    name: operator,
                    inputs,
                }),
                ..data
            }),
        }
    }

    /// The processing graph that the path refers to.
    pub fn graph(&self) -> OperatorGraph {
        self.data.graph
    }

    /// The steps from the root operator to the operator at the path.
    pub fn steps(&self) -> &[OperatorPathStep] {
        &self.data.steps
    }

    /// The indices of the sources on the way from the root operator.
    pub fn indices(&self) -> Vec<u8> {
        self.source_indices().collect()
    }

    fn source_indices(&self) -> impl Iterator<Item = u8> + '_ {
        self.data.steps.iter().map(|step| step.source_index)
    }

    /// The operators from the root operator down to the parent of the operator at the path, or
    /// `None` if the name of one of them is unknown, i.e. the path was not built by `initialize`.
    pub fn ancestors(&self) -> Option<Vec<BreadcrumbLevel>> {
        let mut input_number = None;
        self.data
            .steps
            .iter()
            .map(|step| {
                let level = BreadcrumbLevel {
                    name: step.operator?,
                    input_number,
                };
                input_number = step.ambiguous_input_number;
                Some(level)
            })
            .collect()
    }

    /// The 1-based number of the input of its parent at which the operator at the path is, if a
    /// sibling has the same name ([`OperatorPathStep::ambiguous_input_number`]).
    pub fn ambiguous_input_number(&self) -> Option<usize> {
        self.data.steps.last()?.ambiguous_input_number
    }

    /// returns the indices of the path
    pub fn inner(self) -> Vec<u8> {
        self.indices()
    }

    /// clone the path and extend it with the given suffix
    ///
    /// Only the first appended source knows its parent, the operator at this path; the operators
    /// in between are unknown.
    #[must_use]
    pub fn clone_and_extend(&self, suffix: &[u8]) -> Self {
        suffix.iter().fold(self.clone(), |path, &source_index| {
            path.clone_and_append(source_index)
        })
    }

    /// clone the path and append the given suffix: the path of the source `suffix` of the
    /// operator at this path
    #[must_use]
    pub fn clone_and_append(&self, suffix: u8) -> Self {
        let operator = self.data.operator.as_ref();
        let mut steps = Vec::with_capacity(self.data.steps.len() + 1);
        steps.extend_from_slice(&self.data.steps);
        steps.push(OperatorPathStep {
            operator: operator.map(|operator| operator.name),
            source_index: suffix,
            ambiguous_input_number: operator
                .and_then(|operator| operator.ambiguous_input_number(suffix)),
        });
        Self::new(steps, self.data.graph)
    }

    /// checks if the path starts with the given prefix
    pub fn starts_with(&self, prefix: &[u8]) -> bool {
        self.data.steps.len() >= prefix.len()
            && self
                .source_indices()
                .zip(prefix)
                .all(|(index, prefix_index)| index == *prefix_index)
    }

    /// checks if the path is the root path
    pub fn is_root(&self) -> bool {
        self.data.steps.is_empty()
    }
}

impl PartialEq for ProcessingGraphOperatorPath {
    fn eq(&self, other: &Self) -> bool {
        self.data.graph == other.data.graph
            && self.data.steps.len() == other.data.steps.len()
            && self.source_indices().eq(other.source_indices())
    }
}

impl Eq for ProcessingGraphOperatorPath {}

impl Hash for ProcessingGraphOperatorPath {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.data.steps.len().hash(state);
        for index in self.source_indices() {
            index.hash(state);
        }
        self.data.graph.hash(state);
    }
}

/// The path of a submitted processing graph with the indices `id`, without the names of the
/// operators on the way.
impl From<&[u8]> for ProcessingGraphOperatorPath {
    fn from(id: &[u8]) -> Self {
        Self::new(
            id.iter()
                .map(|&source_index| OperatorPathStep {
                    operator: None,
                    source_index,
                    ambiguous_input_number: None,
                })
                .collect(),
            OperatorGraph::Submitted,
        )
    }
}

impl Display for ProcessingGraphOperatorPath {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let sep = ", ";

        write!(f, "[")?;

        for (i, index) in self.source_indices().enumerate() {
            if i > 0 {
                write!(f, "{sep}")?;
            }
            write!(f, "{index}")?;
        }

        write!(f, "]")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test() {
        let path = ProcessingGraphOperatorPath::initialize_root();
        assert_eq!(path.to_string(), "[]");

        let path = path.clone_and_append(1);
        assert_eq!(path.to_string(), "[1]");

        let path = path.clone_and_extend(&[2, 3]);
        assert_eq!(path.to_string(), "[1, 2, 3]");
        assert_eq!(path.graph(), OperatorGraph::Submitted);
    }

    #[test]
    fn it_keeps_the_graph_in_the_paths_of_the_sources() {
        let path = ProcessingGraphOperatorPath::initialize_derived_root()
            .clone_and_append(0)
            .clone_and_extend(&[1]);

        assert_eq!(path.graph(), OperatorGraph::Derived);
        assert_eq!(path.to_string(), "[0, 1]");
        assert_ne!(path, ProcessingGraphOperatorPath::from([0, 1].as_slice()));
    }

    fn input(operator: &'static str, source_index: u8) -> OperatorInput {
        OperatorInput {
            operator,
            source_index,
        }
    }

    fn level(name: &'static str, input_number: Option<usize>) -> BreadcrumbLevel {
        BreadcrumbLevel { name, input_number }
    }

    #[test]
    fn it_knows_the_names_of_the_ancestors() {
        let root = ProcessingGraphOperatorPath::initialize_root()
            .with_operator("RasterTypeConversion", vec![input("Expression", 0)]);
        let path = root
            .clone_and_append(0)
            .with_operator("Expression", vec![input("GdalSource", 0)])
            .clone_and_append(0)
            .with_operator("GdalSource", vec![]);

        assert_eq!(
            path.ancestors(),
            Some(vec![
                level("RasterTypeConversion", None),
                level("Expression", None)
            ])
        );
        assert_eq!(path.ambiguous_input_number(), None);
        assert_eq!(path.indices(), vec![0, 0]);
        assert_eq!(path.to_string(), "[0, 0]");
        assert_eq!(root.ancestors(), Some(vec![]));
        assert_eq!(
            ProcessingGraphOperatorPath::from([0, 1].as_slice()).ancestors(),
            None
        );
    }

    #[test]
    fn it_numbers_the_inputs_of_siblings_with_the_same_name() {
        let stacker = ProcessingGraphOperatorPath::initialize_root().with_operator(
            "RasterStacker",
            vec![
                input("GdalSource", 0),
                input("GdalSource", 1),
                input("Expression", 2),
            ],
        );

        let first = stacker.clone_and_append(0);
        let second = stacker.clone_and_append(1);
        let expression = stacker.clone_and_append(2);

        assert_eq!(first.ambiguous_input_number(), Some(1));
        assert_eq!(second.ambiguous_input_number(), Some(2));
        assert_eq!(
            expression.ambiguous_input_number(),
            None,
            "a sibling of another name is unique"
        );
        assert_eq!(
            level("GdalSource", Some(2)).to_string(),
            "GdalSource (input 2)"
        );
        assert_eq!(level("GdalSource", None).to_string(), "GdalSource");
    }

    #[test]
    fn it_numbers_the_inputs_of_an_intermediate_level() {
        let join = ProcessingGraphOperatorPath::initialize_root().with_operator(
            "RasterVectorJoin",
            vec![
                input("OgrSource", 0),
                input("Expression", 1),
                input("Expression", 2),
            ],
        );
        let path = join
            .clone_and_append(2)
            .with_operator("Expression", vec![input("GdalSource", 0)])
            .clone_and_append(0);

        assert_eq!(
            path.ancestors(),
            Some(vec![
                level("RasterVectorJoin", None),
                level("Expression", Some(3))
            ]),
            "the input number is the position among the inputs, not the index of the path"
        );
        assert_eq!(path.ambiguous_input_number(), None);
    }

    #[test]
    fn it_shares_the_contents_of_a_clone() {
        let path = ProcessingGraphOperatorPath::initialize_root()
            .with_operator("Expression", vec![OperatorInput::new("GdalSource", 0)])
            .clone_and_append(0);

        let clone = path.clone();

        assert!(Arc::ptr_eq(&path.data, &clone.data));
        assert_eq!(clone, path);
        assert_eq!(clone.to_string(), "[0]");
        assert!(clone.starts_with(&[0]));
        assert!(!clone.starts_with(&[1]));
        assert!(!clone.starts_with(&[0, 0]));
    }

    #[test]
    fn it_ignores_the_names_in_equality_and_hash() {
        use std::collections::hash_map::DefaultHasher;

        let named = ProcessingGraphOperatorPath::initialize_root()
            .with_operator("Expression", vec![input("GdalSource", 0)])
            .clone_and_append(0)
            .with_operator("GdalSource", vec![]);
        let unnamed = ProcessingGraphOperatorPath::from([0].as_slice());

        let hash = |path: &ProcessingGraphOperatorPath| {
            let mut hasher = DefaultHasher::new();
            path.hash(&mut hasher);
            hasher.finish()
        };

        assert_eq!(named, unnamed);
        assert_eq!(hash(&named), hash(&unnamed));
    }
}
