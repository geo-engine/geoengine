use std::any::Any;
use std::sync::Arc;

use arrow::array::{Array, ArrayBuilder, ArrayRef};
use arrow::datatypes::{DataType, Field, FieldRef};
use arrow::error::ArrowError;
use arrow::ipc::{
    CompressionType,
    writer::{FileWriter, IpcWriteOptions},
};
use arrow::record_batch::RecordBatch;

/// Helper function to downcast an arrow array
///
/// The caller must be sure of its type, otherwise it panics
///
/// # Panics
/// Panics if `array` is not of type `T`
///
pub fn downcast_array<T: Any>(array: &ArrayRef) -> &T {
    array
        .as_any()
        .downcast_ref()
        .expect("the caller has to be sure that it obeys the type")
}

/// Helper function to downcast an arrow array
///
/// The caller must be sure of its type, otherwise it panics
///
/// # Panics
/// Panics if `array` is not of type `T`
///
pub fn downcast_dyn_array<T: Any>(array: &dyn Array) -> &T {
    array
        .as_any()
        .downcast_ref()
        .expect("the caller has to be sure that it obeys the type")
}

/// Helper function to downcast a mutable arrow array from a builder
///
/// The caller must be sure of its type, otherwise it panics
/// # Panics
/// Panics if `array` is not of type `T`
///
pub fn downcast_mut_array<T: Any>(array: &mut dyn ArrayBuilder) -> &mut T {
    array
        .as_any_mut()
        .downcast_mut()
        .expect("the caller has to be sure that it obeys the type")
}

/// Helper function to downcast an arrow array builder to a concrete type
///
/// The caller must be sure of its type, otherwise it panics
/// # Panics
/// Panics if `array` is not of type `T`
///
pub fn downcast_dyn_array_builder<T: Any>(array: &dyn ArrayBuilder) -> &T {
    array
        .as_any()
        .downcast_ref()
        .expect("the caller has to be sure that it obeys the type")
}

/// Helper function to calculate the padded byte size of a buffer
pub fn padded_buffer_size(size: usize, padding: usize) -> usize {
    if !size.is_multiple_of(padding) {
        return ((size / padding) + 1) * padding;
    }
    size
}

/// The field for the elements of a list that never contains nulls
pub fn non_null_element_field(name: &str, data_type: DataType) -> FieldRef {
    Arc::new(Field::new(name, data_type, false))
}

/// A trait to get information about the corresponding `arrow` type
pub trait ArrowTyped {
    type ArrowArray: Array + 'static;
    type ArrowBuilder: ArrayBuilder;

    /// Return the specific arrow data type
    fn arrow_data_type() -> DataType;

    /// Estimates the memory size of the array after it is built
    ///
    /// # Important
    ///
    /// This estimate is only accurate when the array is built with `finish_cloned` since it shrinks the memory to fit.
    /// When using `finish` instead of `finish_cloned`, the capacity of the builder must have been set optimally.
    /// In other cases, this estimate is only a lower bound.
    ///
    fn estimate_array_memory_size(builder: &mut Self::ArrowBuilder) -> usize;

    /// Return a builder for the arrow data type
    fn arrow_builder(capacity: usize) -> Self::ArrowBuilder;

    fn from_vec(data: Vec<Self>) -> Result<Self::ArrowArray, ArrowError>
    where
        Self: Sized;
}

/// The compression of the buffers in an Arrow IPC file
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IpcCompression {
    None,
    /// Fast, but hardly reduces the size of floating point numbers
    Lz4,
    /// Smaller files than with LZ4, but takes longer
    Zstd,
}

impl From<IpcCompression> for Option<CompressionType> {
    fn from(compression: IpcCompression) -> Self {
        match compression {
            IpcCompression::None => None,
            IpcCompression::Lz4 => Some(CompressionType::LZ4_FRAME),
            IpcCompression::Zstd => Some(CompressionType::ZSTD),
        }
    }
}

/// Write an Arrow IPC file with a single record batch
pub fn record_batch_to_arrow_ipc_file(
    record_batch: &RecordBatch,
    compression: IpcCompression,
) -> Result<Vec<u8>, ArrowError> {
    let options = IpcWriteOptions::default().try_with_compression(compression.into())?;

    let mut file_writer =
        FileWriter::try_new_with_options(Vec::new(), record_batch.schema_ref(), options)?;
    file_writer.write(record_batch)?;
    file_writer.finish()?;

    file_writer.into_inner()
}

/// Read record batches from an Arrow IPC file
pub fn arrow_ipc_file_to_record_batches(
    bytes: &[u8],
) -> Result<Vec<arrow::record_batch::RecordBatch>, arrow::error::ArrowError> {
    let reader = arrow::ipc::reader::FileReader::try_new(std::io::Cursor::new(bytes), None)?;

    let mut record_batches = vec![];

    for data in reader {
        let data = data?;

        record_batches.push(data);
    }

    Ok(record_batches)
}
