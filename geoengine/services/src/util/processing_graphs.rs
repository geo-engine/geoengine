use crate::{
    error::{self, Result},
    processing_graphs::{bind::validate_parameters, processing_graph::ProcessingGraph},
};
use geoengine_operators::engine::{ExecutionContext, ProcessingGraphOperatorPath, TypedOperator};
use snafu::ResultExt;

/// Ensures that a client-supplied processing graph is valid before it is persisted:
/// its parameter declarations are valid and it initializes with its defaults.
pub async fn validate_processing_graph<E: ExecutionContext>(
    processing_graph: &ProcessingGraph,
    execution_context: &E,
) -> Result<()> {
    // an invalid declaration is a fault of the client that registers the graph (400)
    validate_parameters(processing_graph).context(error::ProcessingGraphParameterDeclaration)?;

    let processing_graph_operator_path_root = ProcessingGraphOperatorPath::initialize_root();

    match processing_graph.clone().operator {
        TypedOperator::Vector(o) => {
            o.initialize(processing_graph_operator_path_root, execution_context)
                .await?;
        }
        TypedOperator::Raster(o) => {
            o.initialize(processing_graph_operator_path_root, execution_context)
                .await?;
        }
        TypedOperator::Plot(o) => {
            o.initialize(processing_graph_operator_path_root, execution_context)
                .await?;
        }
    }

    Ok(())
}
