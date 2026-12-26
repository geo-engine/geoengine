use geoengine_error::classified_error;

use super::TaskId;

#[classified_error]
pub enum TaskError {
    #[error(not_found, "Task {task_id} does not exist or is not accessible")]
    TaskNotFound { task_id: TaskId },

    #[error(cancelled, "Task was aborted by the user: {task_id}")]
    TaskAborted { task_id: TaskId },

    #[error(conflict, "Task was already aborted by the user: {task_id}")]
    TaskAlreadyAborted { task_id: TaskId },

    #[error(conflict, "Task was already finished: {task_id}")]
    TaskAlreadyFinished { task_id: TaskId },

    #[error(
        conflict,
        "Task is duplicate. Type: {task_type}, Unique ID: {task_unique_id}"
    )]
    DuplicateTask {
        task_type: &'static str,
        task_unique_id: String,
    },

    #[error(wrapping, recover(crate::error::Error), fallback(internal))]
    TaskManagerOperationFailed {
        source: Box<dyn std::error::Error + Send + Sync>,
    },
}
