//! Import and validation of the Arrow C data passed to statement binding.

use std::ffi::{CStr, c_int};
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use adbc_core::error::Result;
use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema, from_ffi_and_data_type};
use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_array::{Array, RecordBatch, RecordBatchOptions, RecordBatchReader, StructArray};
use arrow_data::ArrayData;
use arrow_schema::{ArrowError, DataType, FieldRef, Fields, Schema, SchemaRef};

use super::guard::{drop_panic_payload, missing_argument, panic_message};
use crate::error::invalid_argument;

/// # Safety
/// `values` and `schema` must be null or point to valid Arrow C data. Ownership transfers only
/// after both inputs have been checked for null pointers and release callbacks.
pub(super) unsafe fn import_batch(
    values: *mut FFI_ArrowArray,
    schema: *mut FFI_ArrowSchema,
) -> Result<RecordBatch> {
    let values_ref = unsafe { values.as_ref() }.ok_or_else(|| missing_argument("values"))?;
    if values_ref.release().is_none() {
        return Err(invalid_argument("values has already been released"));
    }
    let schema_ref = unsafe { schema.as_ref() }.ok_or_else(|| missing_argument("schema"))?;
    if schema_ref.release().is_none() {
        return Err(invalid_argument("schema has already been released"));
    }
    let values = unsafe { FFI_ArrowArray::from_raw(values) };
    let schema = unsafe { FFI_ArrowSchema::from_raw(schema) };
    contain_import(|| unsafe { import_struct(values, &DataType::try_from(&schema)?) })
        .map(RecordBatch::from)
        .map_err(|failure| {
            invalid_argument(format!(
                "bind values are not a valid Arrow array: {failure}"
            ))
        })
}

#[derive(Debug)]
pub(super) struct BoundStreamReader {
    stream: FFI_ArrowArrayStream,
    schema: SchemaRef,
    finished: bool,
}

impl BoundStreamReader {
    /// # Safety
    /// `stream` must be null or point to a valid Arrow C stream. The reader takes ownership once
    /// the callbacks are validated; a stream with missing callbacks stays with the caller.
    pub(super) unsafe fn from_raw(stream: *mut FFI_ArrowArrayStream) -> Result<Self> {
        let stream_ref = unsafe { stream.as_ref() }.ok_or_else(|| missing_argument("stream"))?;
        if stream_ref.release().is_none() {
            return Err(invalid_argument("stream has already been released"));
        }
        let get_schema = stream_ref
            .get_schema()
            .ok_or_else(|| invalid_argument("stream is missing its get_schema callback"))?;
        if stream_ref.get_next().is_none() {
            return Err(invalid_argument("stream is missing its get_next callback"));
        }
        if stream_ref.get_last_error().is_none() {
            return Err(invalid_argument(
                "stream is missing its get_last_error callback",
            ));
        }
        let mut stream = unsafe { FFI_ArrowArrayStream::from_raw(stream) };
        let mut schema = FFI_ArrowSchema::empty();
        let code = unsafe { get_schema(&raw mut stream, &raw mut schema) };
        if code != 0 {
            return Err(invalid_argument(stream_error(
                &mut stream,
                "get_schema",
                code,
            )));
        }
        if schema.release().is_none() {
            return Err(invalid_argument(
                "bound stream get_schema returned a released schema",
            ));
        }
        let schema = contain_import(|| Schema::try_from(&schema)).map_err(|failure| {
            invalid_argument(format!(
                "bound stream returned an invalid schema: {failure}"
            ))
        })?;
        Ok(Self {
            stream,
            schema: Arc::new(schema),
            finished: false,
        })
    }
}

impl Iterator for BoundStreamReader {
    type Item = std::result::Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        let mut array = FFI_ArrowArray::empty();
        let get_next = self
            .stream
            .get_next()
            .expect("validated when the stream was bound");
        let code = unsafe { get_next(&raw mut self.stream, &raw mut array) };
        if code != 0 {
            self.finished = true;
            return Some(Err(ArrowError::CDataInterface(stream_error(
                &mut self.stream,
                "get_next",
                code,
            ))));
        }
        if array.release().is_none() {
            self.finished = true;
            return None;
        }
        if array.num_children() != self.schema.fields().len() {
            self.finished = true;
            return Some(Err(ArrowError::CDataInterface(format!(
                "bound stream returned {} columns, but its schema declares {}",
                array.num_children(),
                self.schema.fields().len(),
            ))));
        }
        let result = contain_import(|| {
            let fields = self.schema.fields().clone();
            unsafe { import_struct(array, &DataType::Struct(fields)) }
        })
        .map_err(|failure| {
            ArrowError::CDataInterface(format!(
                "bound stream returned an invalid Arrow array: {failure}"
            ))
        })
        .and_then(|array| {
            let row_count = array.len();
            RecordBatch::try_new_with_options(
                self.schema.clone(),
                array.into_parts().1,
                &RecordBatchOptions::new().with_row_count(Some(row_count)),
            )
        });
        self.finished = result.is_err();
        Some(result)
    }
}

impl RecordBatchReader for BoundStreamReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

/// Run an Arrow C data import and its validation. Arrow asserts instead of returning an error on
/// some malformed input, such as a struct whose children disagree with its fields at any depth.
/// Catching the panic here keeps a caller's mistake from poisoning the statement in `with_state`.
/// Unwinding drops the imported structs, which runs their release callbacks.
fn contain_import<T>(
    import: impl FnOnce() -> std::result::Result<T, ArrowError>,
) -> std::result::Result<T, ArrowError> {
    std::panic::catch_unwind(AssertUnwindSafe(import)).unwrap_or_else(|cause| {
        let message = format!(
            "invalid Arrow array or schema: {}",
            panic_message(cause.as_ref())
        );
        drop_panic_payload(cause);
        Err(ArrowError::CDataInterface(message))
    })
}

/// Import a struct array and validate it, naming the offending column. Arrow's C importer uses
/// `ArrayData::new_unchecked`, so offsets, view indices, UTF-8 and null counts must be checked
/// before safe accessors rely on them.
///
/// # Safety
/// Buffer bounds cannot be checked: the C interface passes pointers without allocation lengths,
/// so producers must still uphold `from_ffi_and_data_type`'s safety contract.
unsafe fn import_struct(
    array: FFI_ArrowArray,
    data_type: &DataType,
) -> std::result::Result<StructArray, ArrowError> {
    let DataType::Struct(fields) = data_type else {
        return Err(ArrowError::CDataInterface(format!(
            "values must be a struct array, not {data_type}"
        )));
    };
    let import_type = import_type(&array, data_type);
    let data = unsafe { from_ffi_and_data_type(array, import_type) }?;
    let data = restore_type(data, data_type)?;
    // The struct has no values of its own; `validate_full` checks each column recursively.
    data.validate_data().map_err(|failure| {
        ArrowError::CDataInterface(format!("the top-level struct is invalid: {failure}"))
    })?;
    for (field, column) in fields.iter().zip(data.child_data()) {
        column.validate_full().map_err(|failure| {
            ArrowError::CDataInterface(format!("column {:?} is invalid: {failure}", field.name()))
        })?;
    }
    if data.null_count() != 0 {
        return Err(ArrowError::CDataInterface(
            "values must not contain top-level null rows; put null values in the individual \
             columns instead"
                .to_owned(),
        ));
    }
    Ok(StructArray::from(data))
}

/// The type to import an array as. A struct without fields stands in for each Null array with a
/// null validity buffer, until [`restore_type`].
///
/// Polars exports Null arrays like that, as old versions of Arrow C++ did. The format gives them no
/// buffers, and arrow-rs refuses any.
fn import_type(array: &FFI_ArrowArray, data_type: &DataType) -> DataType {
    let import = |(index, field): (usize, &FieldRef)| {
        let data_type = import_type(array.child(index), field.data_type());
        Arc::new(field.as_ref().clone().with_data_type(data_type))
    };
    match data_type {
        DataType::Null if array.num_buffers() == 1 && array.buffer(0).is_null() => {
            DataType::Struct(Fields::empty())
        }
        DataType::Struct(fields) => {
            DataType::Struct(fields.iter().enumerate().map(import).collect())
        }
        DataType::List(item) => DataType::List(import((0, item))),
        DataType::LargeList(item) => DataType::LargeList(import((0, item))),
        DataType::FixedSizeList(item, size) => DataType::FixedSizeList(import((0, item)), *size),
        other => other.clone(),
    }
}

/// Give data that was imported as an [`import_type`] the type that was declared.
fn restore_type(
    data: ArrayData,
    data_type: &DataType,
) -> std::result::Result<ArrayData, ArrowError> {
    if data.data_type() == data_type {
        return Ok(data);
    }
    let fields = match data_type {
        DataType::Struct(fields) => fields.as_ref(),
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            std::slice::from_ref(item)
        }
        _ => return Ok(ArrayData::new_null(data_type, data.len())),
    };
    let children = std::iter::zip(data.child_data(), fields)
        .map(|(child, field)| restore_type(child.clone(), field.data_type()))
        .collect::<std::result::Result<_, _>>()?;
    let builder = data.into_builder().data_type(data_type.clone());
    builder.child_data(children).build()
}

fn stream_error(stream: &mut FFI_ArrowArrayStream, callback: &str, code: c_int) -> String {
    let get_last_error = stream
        .get_last_error()
        .expect("validated when the stream was bound");
    let message = unsafe { get_last_error(stream) };
    let detail = if message.is_null() {
        "producer supplied no error description".into()
    } else {
        unsafe { CStr::from_ptr(message) }.to_string_lossy()
    };
    format!("bound Arrow C stream {callback} failed with error code {code}: {detail}")
}

#[cfg(test)]
mod tests;
