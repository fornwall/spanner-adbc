use std::ffi::CStr;

use super::*;
use crate::ffi::abi::AdbcDriver;
use crate::ffi::test_support::{error_message, null, release_error, zeroed_error};

const DATA: *mut c_void = std::ptr::without_provenance_mut(0xf00d);
const DRIVER: *const AdbcDriver = std::ptr::without_provenance(0x5eed);

fn export(out: &mut AdbcError, message: &str, vendor_code: i32, details: &[(&str, &[u8])]) {
    let mut error = crate::error::invalid_argument(message);
    error.vendor_code = vendor_code;
    let details = details
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_vec()));
    error.details = Some(details.collect());
    unsafe { export_error(&raw mut *out, error) };
}

/// The details that the entry points report.
fn details_of(error: &AdbcError) -> Vec<(&str, &[u8])> {
    let count = unsafe { error_get_detail_count(error) };
    let detail = |index| unsafe { error_get_detail(error, index) };
    for outside in [-1, count] {
        assert!(detail(outside).key.is_null());
    }
    let read = |detail: AdbcErrorDetail| unsafe {
        let key = CStr::from_ptr(detail.key).to_str().unwrap();
        (
            key,
            std::slice::from_raw_parts(detail.value, detail.value_length),
        )
    };
    (0..count).map(detail).map(read).collect()
}

/// The sentinel takes the place of the gRPC code, which comes last so that the indices of the
/// other details stay stable. Zero is no code.
#[test]
fn a_1_1_0_error_has_details_until_its_release() {
    let retry = ("google.rpc.retryinfo", &b"{}"[..]);
    let empty = ("empty", &b""[..]);
    let mut out = zeroed_error();
    for (vendor_code, details, expected) in [
        (
            10,
            vec![retry, empty],
            vec![retry, empty, ("spanner.vendor_code", b"10")],
        ),
        (0, vec![retry], vec![retry]),
        (0, vec![], vec![]),
    ] {
        export(&mut out, "before\0after", vendor_code, &details);
        assert_eq!(error_message(&out).unwrap(), "before?after");
        assert_eq!(out.vendor_code, ADBC_ERROR_VENDOR_CODE_PRIVATE_DATA);
        // adbc.h: null "iff the error is uninitialized/freed".
        assert!(!out.private_data.is_null());
        assert_eq!(details_of(&out), expected);
    }
    let release = out.release.unwrap();
    for _ in 0..2 {
        unsafe { release(&raw mut out) };
        assert!(out.message.is_null() && out.private_data.is_null() && out.release.is_none());
        assert_eq!(details_of(&out), []);
    }
}

/// Mirrors the C++ suite's `StatementTest.ErrorCompatibility`. With the sentinel as its code, the
/// next export would write past the end of the caller's struct.
#[test]
fn a_1_0_0_error_ends_before_the_private_data() {
    let mut out = AdbcError {
        vendor_code: 0,
        private_data: DATA,
        private_driver: DRIVER,
        ..zeroed_error()
    };
    for (vendor_code, reported) in [(10, 10), (ADBC_ERROR_VENDOR_CODE_PRIVATE_DATA, 0), (0, 0)] {
        export(&mut out, "legacy", vendor_code, &[("key", b"value")]);
        assert_eq!(error_message(&out).unwrap(), "legacy");
        assert_eq!(out.vendor_code, reported);
        assert_eq!(details_of(&out), []);
    }
    release_error(&mut out);
    assert!(out.message.is_null());
    assert_eq!((out.private_data, out.private_driver), (DATA, DRIVER));
}

/// A driver manager sets `private_driver` before a call and reads it afterwards. The struct may
/// hold another driver's error, whose release may zero it as the reference C++ framework's does.
#[test]
fn an_earlier_error_is_released_but_private_driver_stays() {
    unsafe extern "C" fn clear(error: *mut AdbcError) {
        unsafe {
            (*error).private_data.cast::<[usize; 3]>().write([0; 3]);
            error.write_bytes(0, 1);
        }
    }
    // As a list of details, this would have one.
    let mut data = [1_usize; 3];
    let mut out = AdbcError {
        release: Some(clear),
        private_data: (&raw mut data).cast(),
        private_driver: DRIVER,
        ..zeroed_error()
    };
    assert_eq!(unsafe { error_get_detail_count(&raw const out) }, 0);
    export(&mut out, "ours", 0, &[]);
    assert_eq!(data, [0; 3]);
    assert_eq!(out.vendor_code, ADBC_ERROR_VENDOR_CODE_PRIVATE_DATA);
    assert_eq!(out.private_driver, DRIVER);
    release_error(&mut out);
}

#[test]
fn a_null_error_is_ignored() {
    unsafe {
        export_error(null(), crate::error::invalid_argument("dropped"));
        assert_eq!(error_get_detail_count(null()), 0);
        assert!(error_get_detail(null(), 0).key.is_null());
    }
}
