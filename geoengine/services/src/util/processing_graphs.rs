use crate::{
    error::Result,
    processing_graphs::{bind::validate_parameters, processing_graph::ProcessingGraph},
};
use geoengine_operators::engine::{ExecutionContext, ProcessingGraphOperatorPath, TypedOperator};

/// Ensures that a client-supplied processing graph is valid before it is persisted:
/// its parameter declarations are valid and it initializes with its defaults.
pub async fn validate_processing_graph<E: ExecutionContext>(
    processing_graph: &ProcessingGraph,
    execution_context: &E,
) -> Result<()> {
    validate_parameters(processing_graph)?;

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
