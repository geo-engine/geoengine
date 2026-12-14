use geoengine_error::ClassifiedError;
use snafu::Snafu;

use super::TaskId;

#[derive(Debug, Snafu, ClassifiedError)]
#[snafu(visibility(pub(crate)))]
#[snafu(context(suffix(false)))] // disables default `Snafu` suffix
pub enum TaskError {
    #[snafu(display("Task {task_id} does not exist or is not accessible"))]
    #[classify(not_found)]
    TaskNotFound { task_id: TaskId },

    #[snafu(display("Task was aborted by the user: {task_id}"))]
    #[classify(cancelled)]
    TaskAborted { task_id: TaskId },

    #[snafu(display("Task was already aborted by the user: {task_id}"))]
    #[classify(conflict)]
    TaskAlreadyAborted { task_id: TaskId },

    #[snafu(display("Task was already finished: {task_id}"))]
    #[classify(conflict)]
    TaskAlreadyFinished { task_id: TaskId },

    #[snafu(display("Task is duplicate. Type: {task_type}, Unique ID: {task_unique_id}"))]
    #[classify(conflict)]
    DuplicateTask {
        task_type: &'static str,
        task_unique_id: String,
    },

    #[classify(wrapping, recover(crate::error::Error), fallback(internal))]
    TaskManagerOperationFailed {
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}
