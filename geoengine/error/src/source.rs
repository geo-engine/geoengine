use snafu::AsErrorSource;
use std::{any::Any, sync::Arc};

/// An error that can be boxed into a source field (`Box<dyn ErrorSource>`) of a `snafu` error.
///
/// It is implemented for every error that is `Send + Sync + 'static`.
pub trait ErrorSource: std::error::Error + Send + Sync + Any + 'static + AsErrorSource {
    /// Boxes the error for a `Box<dyn ErrorSource>` field.
    fn boxed(self) -> Box<dyn ErrorSource>
    where
        Self: Sized + 'static,
    {
        Box::new(self)
    }

    /// The shared error as `Any`, e.g. to downcast it.
    fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync>;
}

impl ErrorSource for dyn std::error::Error + Send + Sync + 'static {
    fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        Arc::new(self)
    }
}

impl<T> ErrorSource for T
where
    T: std::error::Error + Send + Sync + 'static,
{
    fn into_any_arc(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
        self
    }
}
