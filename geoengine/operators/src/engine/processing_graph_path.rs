use std::fmt::{Display, Formatter};

/// A path to an operator within an operator graph (processing graph).
///
/// It knows the [`OperatorGraph`] it refers to, so that only paths of the submitted processing
/// graph are shown to users.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ProcessingGraphOperatorPath {
    id: Vec<u8>,
    graph: OperatorGraph,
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
    /// Creates the root path of a submitted processing graph.
    pub fn initialize_root() -> Self {
        Self {
            id: Vec::new(),
            graph: OperatorGraph::Submitted,
        }
    }

    /// Creates the root path of a graph that the server derived from a submitted processing
    /// graph ([`OperatorGraph::Derived`]), e.g. after an optimization, or of an operator that it
    /// injected around one.
    pub fn initialize_derived_root() -> Self {
        Self {
            id: Vec::new(),
            graph: OperatorGraph::Derived,
        }
    }

    /// The processing graph that the path refers to.
    pub fn graph(&self) -> OperatorGraph {
        self.graph
    }

    /// returns the inner Vec<u8> of the path
    pub fn inner(self) -> Vec<u8> {
        self.id
    }

    /// clone the path and extend it with the given suffix
    #[must_use]
    pub fn clone_and_extend(&self, suffix: &[u8]) -> Self {
        let mut id = self.id.clone();
        id.extend(suffix);
        Self {
            id,
            graph: self.graph,
        }
    }

    /// clone the path and append the given suffix
    #[must_use]
    pub fn clone_and_append(&self, suffix: u8) -> Self {
        let mut id = self.id.clone();
        id.push(suffix);
        Self {
            id,
            graph: self.graph,
        }
    }

    /// checks if the path starts with the given prefix
    pub fn starts_with(&self, prefix: &[u8]) -> bool {
        self.id.starts_with(prefix)
    }

    /// checks if the path is the root path
    pub fn is_root(&self) -> bool {
        self.id.is_empty()
    }
}

impl AsRef<[u8]> for ProcessingGraphOperatorPath {
    fn as_ref(&self) -> &[u8] {
        &self.id
    }
}

/// The path of a submitted processing graph with the indices `id`.
impl From<&[u8]> for ProcessingGraphOperatorPath {
    fn from(id: &[u8]) -> Self {
        Self {
            id: id.to_vec(),
            graph: OperatorGraph::Submitted,
        }
    }
}

impl Display for ProcessingGraphOperatorPath {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        let sep = ", ";

        write!(f, "[")?;

        for (i, id) in self.id.iter().enumerate() {
            if i > 0 {
                write!(f, "{sep}")?;
            }
            write!(f, "{id}")?;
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
}
