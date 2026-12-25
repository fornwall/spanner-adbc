use std::collections::VecDeque;
use std::ffi::{CString, c_char};

use adbc_core::error::Status;
use arrow_array::ffi::to_ffi;
use arrow_array::{
    BinaryViewArray, FixedSizeListArray, Int64Array, LargeListArray, ListArray, NullArray,
    make_array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::Field;
use libc::EIO;

use super::*;
use crate::ffi::test_support::null;

/// A stream that sends what it is given, or fails with an error code.
#[derive(Default)]
struct Producer {
    schema: Option<std::result::Result<FFI_ArrowSchema, c_int>>,
    /// Ends once this is empty.
    arrays: VecDeque<std::result::Result<FFI_ArrowArray, c_int>>,
    error: Option<CString>,
}

impl Producer {
    fn into_stream(self) -> FFI_ArrowArrayStream {
        unsafe fn producer<'a>(stream: *mut FFI_ArrowArrayStream) -> &'a mut Producer {
            unsafe { &mut *(*stream).private_data().cast() }
        }
        unsafe fn send<T>(item: std::result::Result<T, c_int>, out: *mut T) -> c_int {
            match item {
                Ok(item) => unsafe { out.write(item) },
                Err(code) => return code,
            }
            0
        }
        unsafe extern "C" fn get_schema(
            stream: *mut FFI_ArrowArrayStream,
            out: *mut FFI_ArrowSchema,
        ) -> c_int {
            unsafe { send(producer(stream).schema.take().unwrap(), out) }
        }
        unsafe extern "C" fn get_next(
            stream: *mut FFI_ArrowArrayStream,
            out: *mut FFI_ArrowArray,
        ) -> c_int {
            let next = unsafe { producer(stream) }.arrays.pop_front();
            unsafe { send(next.unwrap_or(Ok(FFI_ArrowArray::empty())), out) }
        }
        unsafe extern "C" fn get_last_error(stream: *mut FFI_ArrowArrayStream) -> *const c_char {
            let error = &unsafe { producer(stream) }.error;
            error
                .as_ref()
                .map_or(null(), |error| error.as_ptr().cast_mut())
        }
        unsafe extern "C" fn release(stream: *mut FFI_ArrowArrayStream) {
            unsafe {
                drop(Box::<Producer>::from_raw((*stream).private_data().cast()));
                stream.write(FFI_ArrowArrayStream::empty());
            }
        }
        let data = Box::into_raw(Box::new(self));
        unsafe {
            FFI_ArrowArrayStream::new_unchecked(
                Some(get_schema),
                Some(get_next),
                Some(get_last_error),
                Some(release),
                data.cast(),
            )
        }
    }
}

/// Binds `data`, which need not have the type that the caller declares, as a batch and as the
/// second one of a stream. The driver takes over both inputs, whether it accepts them or not.
fn import(data: &ArrayData, declared: &DataType) -> [std::result::Result<RecordBatch, String>; 2] {
    let schema = || FFI_ArrowSchema::try_from(declared).unwrap();
    let array = |data| to_ffi(data).unwrap().0;
    let (mut values, mut values_schema) = (array(data), schema());
    let batch = unsafe { import_batch(&raw mut values, &raw mut values_schema) };
    assert!(values.release().is_none() && values_schema.release().is_none());
    let batch = batch.map_err(|error| {
        assert_eq!(error.status, Status::InvalidArguments);
        error.message
    });

    let empty = ArrayData::new_empty(declared);
    let producer = Producer {
        schema: Some(Ok(schema())),
        arrays: [Ok(array(&empty)), Ok(array(data))].into(),
        error: None,
    };
    let mut stream = producer.into_stream();
    let mut reader = unsafe { BoundStreamReader::from_raw(&raw mut stream) }.unwrap();
    assert!(stream.release().is_none());
    assert_eq!(reader.next().unwrap().unwrap().num_rows(), 0);
    let next = reader.next().unwrap().map_err(|error| error.to_string());
    assert!(reader.next().is_none());
    [batch, next]
}

fn fields(types: &[DataType]) -> Fields {
    let field = |data_type: &DataType| Field::new("c", data_type.clone(), true);
    types.iter().map(field).collect()
}

fn structs(rows: usize, columns: Vec<ArrayData>) -> ArrayData {
    let types: Vec<_> = columns
        .iter()
        .map(|column| column.data_type().clone())
        .collect();
    let builder = ArrayData::builder(DataType::Struct(fields(&types))).len(rows);
    unsafe { builder.child_data(columns).build_unchecked() }
}

fn ints() -> ArrayData {
    Int64Array::from(vec![Some(1), None, Some(3)]).into_data()
}

/// Polars exports Null arrays with one buffer, a null validity bitmap, and other producers export
/// them with none. A struct without fields has the first layout, so this sends some where the
/// schema declares Null. One that is declared as a struct stays one.
#[test]
fn bound_data_keeps_its_rows() {
    fn one_buffer(len: usize) -> ArrayData {
        StructArray::new_empty_fields(len, None).into_data()
    }
    fn no_buffers(len: usize) -> ArrayData {
        NullArray::new(len).into_data()
    }
    /// `nulls` as a column, as a slice of a longer one and in each kind of list.
    fn columns(nulls: fn(usize) -> ArrayData) -> Vec<ArrayData> {
        let item = Arc::new(Field::new_list_field(nulls(0).data_type().clone(), true));
        let values = make_array(nulls(3));
        let offsets = [0, 1, 2];
        let list = ListArray::new(
            item.clone(),
            OffsetBuffer::from_lengths(offsets),
            values.clone(),
            None,
        );
        let large_list = LargeListArray::new(
            item.clone(),
            OffsetBuffer::from_lengths(offsets),
            values.clone(),
            None,
        );
        vec![
            nulls(3),
            nulls(3).into_builder().offset(2).build().unwrap(),
            list.into_data(),
            large_list.into_data(),
            FixedSizeListArray::new(item, 1, values, None).into_data(),
        ]
    }
    let polars = structs(
        3,
        [
            columns(one_buffer),
            columns(no_buffers),
            vec![one_buffer(3)],
        ]
        .concat(),
    );
    let nulls = structs(
        3,
        [
            columns(no_buffers),
            columns(no_buffers),
            vec![one_buffer(3)],
        ]
        .concat(),
    );
    let (values, _) = to_ffi(&polars).unwrap();
    assert_eq!([0, 5].map(|i| values.child(i).num_buffers()), [1, 0]);
    assert_eq!([1, 6].map(|i| values.child(i).offset()), [2, 2]);
    for (data, expected) in [
        (structs(3, vec![]), structs(3, vec![])),
        (structs(3, vec![ints()]), structs(3, vec![ints()])),
        (polars, nulls),
    ] {
        let declared = expected.data_type().clone();
        let batch = RecordBatch::from(StructArray::from(expected));
        assert_eq!(import(&data, &declared), [Ok(batch.clone()), Ok(batch)]);
    }
}

/// Arrow imports data without validating it, and then asserts that a struct has the declared
/// fields, at any depth. A panic would make the statement unusable.
#[test]
fn malformed_data_is_refused() {
    let binary = BinaryViewArray::from_iter_values([[0xff_u8; 16]]).into_data();
    let pair = structs(3, vec![ints(), ints()]);
    let bitmap = StructArray::new_empty_fields(3, Some(NullBuffer::new_null(3))).into_data();
    let null_row = StructArray::new_null(fields(&[DataType::Int64]), 1).into_data();
    let item = Arc::new(Field::new_list_field(DataType::Int64, true));
    let huge_type = DataType::FixedSizeList(item, i32::MAX);
    let huge = ArrayData::builder(huge_type.clone()).len(1 << 40);
    let huge = unsafe { huge.child_data(vec![ints()]).build_unchecked() };
    let one = DataType::Struct(fields(&[DataType::Int64]));
    for (data, declared, problems) in [
        (null_row, DataType::Int64, ["top-level null rows"; 2]),
        // The layout of the declared type is the same.
        (
            structs(1, vec![binary]),
            DataType::Utf8View,
            [r#"column "c" is invalid: "#; 2],
        ),
        (
            pair.clone(),
            DataType::Int64,
            [
                "invalid Arrow array",
                "returned 2 columns, but its schema declares 1",
            ],
        ),
        (structs(3, vec![pair]), one, ["invalid Arrow array"; 2]),
        (
            structs(1 << 40, vec![huge]),
            huge_type,
            ["nteger overflow"; 2],
        ),
        // Arrow may read a bitmap that is there.
        (
            structs(3, vec![bitmap]),
            DataType::Null,
            ["expect buffer"; 2],
        ),
    ] {
        let declared = DataType::Struct(fields(&[declared]));
        for (result, problem) in std::iter::zip(import(&data, &declared), problems) {
            let message = result.unwrap_err();
            assert!(message.contains(problem), "{message}");
        }
    }

    let (mut values, mut schema) = to_ffi(&ints()).unwrap();
    let error = unsafe { import_batch(&raw mut values, &raw mut schema) }.unwrap_err();
    assert!(
        error.message.ends_with("must be a struct array, not Int64"),
        "{error}"
    );
}

/// Inputs without the callbacks that the driver needs stay with the caller.
#[test]
fn a_released_or_incomplete_input_is_refused() {
    let batch = |values: *mut _, schema: *mut _| unsafe { import_batch(values, schema) }.map(drop);
    let (mut values, mut schema) = to_ffi(&structs(3, vec![])).unwrap();
    let (values, schema) = (&raw mut values, &raw mut schema);
    let mut released = (FFI_ArrowArray::empty(), FFI_ArrowSchema::empty());
    let mut results = vec![
        (batch(null(), schema), "values must not be null"),
        (batch(values, null()), "schema must not be null"),
        (
            batch(&raw mut released.0, schema),
            "values has already been released",
        ),
        (
            batch(values, &raw mut released.1),
            "schema has already been released",
        ),
    ];
    batch(values, schema).unwrap();

    let stream = |stream: *mut _| unsafe { BoundStreamReader::from_raw(stream) }.map(drop);
    results.push((stream(null()), "stream must not be null"));
    let mut empty = FFI_ArrowArrayStream::empty();
    results.push((stream(&raw mut empty), "stream has already been released"));
    for (missing, problem) in [
        "stream is missing its get_schema callback",
        "stream is missing its get_next callback",
        "stream is missing its get_last_error callback",
    ]
    .into_iter()
    .enumerate()
    {
        let complete = std::mem::ManuallyDrop::new(Producer::default().into_stream());
        let mut incomplete = unsafe {
            FFI_ArrowArrayStream::new_unchecked(
                complete.get_schema().filter(|_| missing != 0),
                complete.get_next().filter(|_| missing != 1),
                complete.get_last_error().filter(|_| missing != 2),
                complete.release(),
                complete.private_data(),
            )
        };
        results.push((stream(&raw mut incomplete), problem));
        assert!(incomplete.release().is_some());
    }
    for (result, problem) in results {
        let error = result.unwrap_err();
        assert_eq!(
            (error.status, &*error.message),
            (Status::InvalidArguments, problem)
        );
    }
}

#[test]
fn a_failing_stream_reports_the_producers_error() {
    let schema = Schema::empty();
    let schema = || FFI_ArrowSchema::try_from(&schema).unwrap();
    let failed = |callback, detail| {
        format!("bound Arrow C stream {callback} failed with error code {EIO}: {detail}")
    };
    for (error, detail) in [
        (Some(c"disk full"), "disk full"),
        (None, "producer supplied no error description"),
    ] {
        let producer = |schema| Producer {
            schema: Some(schema),
            arrays: [Err(EIO)].into(),
            error: error.map(CString::from),
        };
        for (schema, message) in [
            (Err(EIO), failed("get_schema", detail)),
            (
                Ok(FFI_ArrowSchema::empty()),
                "bound stream get_schema returned a released schema".to_owned(),
            ),
        ] {
            let mut stream = producer(schema).into_stream();
            let error = unsafe { BoundStreamReader::from_raw(&raw mut stream) }.unwrap_err();
            assert_eq!(
                (error.status, error.message),
                (Status::InvalidArguments, message)
            );
            assert!(stream.release().is_none());
        }

        let mut stream = producer(Ok(schema())).into_stream();
        let mut reader = unsafe { BoundStreamReader::from_raw(&raw mut stream) }.unwrap();
        let error = reader.next().unwrap().unwrap_err().to_string();
        assert!(error.ends_with(&failed("get_next", detail)), "{error}");
        assert!(reader.next().is_none());
    }
}
