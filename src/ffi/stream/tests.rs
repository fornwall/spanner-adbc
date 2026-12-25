use std::ffi::CStr;
use std::sync::Arc;

use adbc_core::error::Status;
use arrow_array::ffi_stream::RecordBatchStreamReader;
use arrow_array::{Int64Array, RecordBatch, RecordBatchIterator};
use arrow_schema::SchemaRef;

use super::super::abi::ADBC_STATUS_CANCELLED;
use super::super::error::{error_get_detail, error_get_detail_count};
use super::*;
use crate::ffi::test_support::{PanicOnDrop, error_message, null};

fn batch() -> RecordBatch {
    let values = Arc::new(Int64Array::from(vec![7])) as _;
    RecordBatch::try_from_iter([("value", values)]).unwrap()
}

fn stream(result: Result<RecordBatch, ArrowError>) -> FFI_ArrowArrayStream {
    export_reader(Box::new(RecordBatchIterator::new(
        [result],
        batch().schema(),
    )))
}

fn external(message: &str, status: Status) -> ArrowError {
    ArrowError::ExternalError(Box::new(err(message, status)))
}

/// The error that `get_last_error` describes, if there is one.
fn last_error(stream: &mut FFI_ArrowArrayStream) -> Option<String> {
    let message = unsafe { stream.get_last_error().unwrap()(stream) };
    (!message.is_null()).then(|| {
        unsafe { CStr::from_ptr(message) }
            .to_str()
            .unwrap()
            .to_owned()
    })
}

/// The errno that `get_next` returns, and the error behind it.
fn read(stream: &mut FFI_ArrowArrayStream) -> (c_int, Option<String>) {
    let mut array = FFI_ArrowArray::empty();
    let errno = unsafe { stream.get_next().unwrap()(stream, &raw mut array) };
    (errno, last_error(stream))
}

/// The status and error from `AdbcErrorFromArrayStream`, or `None` if it writes and returns none.
fn structured(stream: *mut FFI_ArrowArrayStream) -> Option<(AdbcStatusCode, *const AdbcError)> {
    const UNTOUCHED: AdbcStatusCode = 0xEE;
    let mut status = UNTOUCHED;
    let error = unsafe { error_from_array_stream(stream, &raw mut status) };
    assert_eq!(error.is_null(), status == UNTOUCHED);
    (!error.is_null()).then_some((status, error))
}

#[test]
fn a_stream_yields_its_batches() {
    let mut stream = stream(Ok(batch()));
    let mut reader = unsafe { RecordBatchStreamReader::from_raw(&raw mut stream) }.unwrap();
    assert_eq!(reader.next().unwrap().unwrap(), batch());
    assert!(reader.next().is_none());
}

/// The C++ suite's `SqlQueryCancel` requires `ECANCELED` after a cancel.
#[test]
fn a_failed_read_returns_the_errno_of_its_status() {
    let nested = ArrowError::ExternalError(Box::new(external("failed", Status::Cancelled)));
    let plain = ArrowError::NotYetImplemented("failed".into());
    let mut cases = vec![(nested, ECANCELED), (plain, ENOSYS)];
    for (status, errno) in [
        (Status::Unknown, EIO),
        (Status::NotImplemented, ENOTSUP),
        (Status::NotFound, ENOENT),
        (Status::AlreadyExists, EEXIST),
        (Status::InvalidArguments, EINVAL),
        (Status::InvalidState, EINVAL),
        (Status::InvalidData, EIO),
        (Status::Integrity, EIO),
        (Status::Internal, EIO),
        (Status::IO, EIO),
        (Status::Cancelled, ECANCELED),
        (Status::Timeout, ETIMEDOUT),
        (Status::Unauthenticated, EACCES),
        (Status::Unauthorized, EACCES),
    ] {
        cases.push((external("failed", status), errno));
    }
    for (error, errno) in cases {
        let expected = Some(error.to_string());
        assert_eq!(read(&mut stream(Err(error))), (errno, expected));
    }
}

/// The error belongs to the stream, so a host may read it between callbacks. Only Miri can see one
/// that they invalidate. The C++ driver manager writes `private_driver` into it.
#[test]
fn a_failed_read_leaves_a_structured_error_until_the_next_one() {
    let mut error = err("the query was cancelled", Status::Cancelled);
    // Shaped like the details `error::from_spanner` forwards.
    error.details = Some(vec![("google.rpc.retryinfo".into(), b"{}".to_vec())]);
    let mut stream = stream(Err(ArrowError::ExternalError(Box::new(error))));
    assert_eq!(read(&mut stream).0, ECANCELED);

    let (_, exported) = structured(&raw mut stream).unwrap();
    let vtable = std::ptr::without_provenance(0x5eed);
    unsafe { (*exported.cast_mut()).private_driver = vtable };
    let mut schema = FFI_ArrowSchema::empty();
    let errno = unsafe { stream.get_schema().unwrap()(&raw mut stream, &raw mut schema) };
    assert_eq!(errno, 0);
    assert!(last_error(&mut stream).is_some());
    for _ in 0..2 {
        // Without the prefix that Arrow gives the message in `get_last_error`.
        let message = error_message(unsafe { &*exported });
        assert_eq!(message.unwrap(), "the query was cancelled");
        assert_eq!(unsafe { error_get_detail_count(exported) }, 1);
        let detail = unsafe { error_get_detail(exported, 0) };
        let key = unsafe { CStr::from_ptr(detail.key) };
        assert_eq!(key, c"google.rpc.retryinfo");
        assert_eq!(unsafe { (*exported).private_driver }, vtable);
        let again = structured(&raw mut stream);
        assert_eq!(again, Some((ADBC_STATUS_CANCELLED, exported)));
    }
    assert_eq!(
        unsafe { error_from_array_stream(&raw mut stream, null()) },
        exported
    );

    assert_eq!(read(&mut stream), (0, None));
    assert_eq!(
        structured(&raw mut stream),
        Some((ADBC_STATUS_OK, exported))
    );
    assert_eq!(error_message(unsafe { &*exported }), None);
}

#[test]
fn a_foreign_stream_has_no_structured_error() {
    unsafe extern "C" fn release(_: *mut FFI_ArrowArrayStream) {}

    assert_eq!(structured(null()), None);
    let mut data = 0_u8;
    let ours = stream(Ok(batch()));
    // This driver's callback without its data, which its other callbacks tolerate too.
    for (release, data) in [
        (Some(release as _), (&raw mut data).cast()),
        (ours.release(), null()),
    ] {
        let mut foreign =
            unsafe { FFI_ArrowArrayStream::new_unchecked(None, None, None, release, data) };
        assert_eq!(structured(&raw mut foreign), None);
    }
}

/// A host may break the rules by calling saved callbacks after the release.
#[test]
fn a_released_stream_refuses_all_calls() {
    let mut released = stream(Ok(batch()));
    let get_next = released.get_next().unwrap();
    let get_schema = released.get_schema().unwrap();
    let get_last_error = released.get_last_error().unwrap();
    let release = released.release().unwrap();
    // Without an output, a call fails.
    for errno in unsafe {
        [
            get_schema(&raw mut released, null()),
            get_next(&raw mut released, null()),
        ]
    } {
        assert_eq!(errno, EINVAL);
        assert!(
            last_error(&mut released)
                .unwrap()
                .ends_with("must not be null")
        );
    }

    unsafe { release(&raw mut released) };
    assert!(released.release().is_none() && released.private_data().is_null());
    let (mut array, mut schema) = (FFI_ArrowArray::empty(), FFI_ArrowSchema::empty());
    for stream in [&raw mut released, null()] {
        unsafe {
            assert_eq!(get_next(stream, &raw mut array), EINVAL);
            assert_eq!(get_schema(stream, &raw mut schema), EINVAL);
            assert!(get_last_error(stream).is_null());
            release(stream);
        }
        assert_eq!(structured(stream), None);
    }
}

/// Unwinding out of a callback would abort the process.
#[test]
fn a_panicking_reader_fails_the_stream() {
    struct Reader(fn());
    impl Iterator for Reader {
        type Item = Result<RecordBatch, ArrowError>;
        fn next(&mut self) -> Option<Self::Item> {
            self.0();
            None
        }
    }
    impl RecordBatchReader for Reader {
        fn schema(&self) -> SchemaRef {
            self.0();
            batch().schema()
        }
    }
    impl Drop for Reader {
        fn drop(&mut self) {
            self.0();
        }
    }
    let panics: [(fn(), _); 2] = [
        (|| panic!("a NUL: \0"), "a NUL: ?"),
        (
            || std::panic::panic_any(PanicOnDrop),
            "unknown panic payload",
        ),
    ];
    for (panic, message) in panics {
        let expected = format!("Uncaught panic in the Spanner Arrow stream: {message}");
        let mut stream = export_reader(Box::new(Reader(panic)));
        assert_eq!(read(&mut stream), (EINVAL, Some(expected.clone())));
        let (status, _) = structured(&raw mut stream).unwrap();
        assert_eq!(status, AdbcStatusCode::from(Status::Internal));
        // The reader isn't called again, which would replace the error.
        assert_eq!(read(&mut stream), (EINVAL, Some(expected.clone())));

        let mut stream = export_reader(Box::new(Reader(panic)));
        let mut schema = FFI_ArrowSchema::empty();
        let errno = unsafe { stream.get_schema().unwrap()(&raw mut stream, &raw mut schema) };
        assert_eq!((errno, last_error(&mut stream)), (EINVAL, Some(expected)));
    }
}
