use std::panic::panic_any;
use std::sync::Arc;

use super::*;
use crate::ffi::test_support::{PanicOnDrop, null};

#[test]
fn a_panic_becomes_an_internal_error() {
    let payload = Arc::new(());
    let clone = payload.clone();
    let panics: [(Box<dyn FnOnce()>, _); 4] = [
        (Box::new(|| panic!("a literal")), "a literal"),
        (Box::new(|| panic_any("a string".to_owned())), "a string"),
        (Box::new(|| panic_any(PanicOnDrop)), "unknown panic payload"),
        (Box::new(|| panic_any(clone)), "unknown panic payload"),
    ];
    for (panic, message) in panics {
        let error = catch(|| {
            panic();
            Ok(())
        });
        let error = error.unwrap_err();
        assert_eq!(error.status, Status::Internal);
        let expected = format!("Uncaught panic in the Spanner driver: {message}");
        assert_eq!(error.message, expected);
    }
    assert_eq!(Arc::strong_count(&payload), 1, "leaked");
}

/// adbc.h: a length of at most the caller's means that the value was written.
#[test]
fn a_value_is_written_only_if_it_fits() {
    const UNTOUCHED: u8 = 0xEE;
    for value in ["", "hello", "smörgås"] {
        let bytes = value.as_bytes();
        for (terminator, required) in [(&[0][..], bytes.len() + 1), (&[], bytes.len())] {
            for capacity in [required.saturating_sub(1), required, 16] {
                let mut buffer = [UNTOUCHED; 16];
                let mut length = capacity;
                let (dst, len) = (buffer.as_mut_ptr(), &raw mut length);
                let written = if terminator.is_empty() {
                    unsafe { write_bytes(bytes, dst, len) }
                } else {
                    unsafe { write_string(value, dst.cast(), len) }
                };
                written.unwrap();
                assert_eq!(length, required);
                let mut expected = [UNTOUCHED; 16];
                if required <= capacity {
                    expected[..required].copy_from_slice(&[bytes, terminator].concat());
                }
                assert_eq!(buffer, expected, "{value:?} in {capacity} bytes");
            }
        }
    }
}

#[test]
fn a_null_buffer_only_asks_for_the_size() {
    let mut length = 0;
    unsafe { write_string("hello", null(), &raw mut length) }.unwrap();
    assert_eq!(length, 6);
    let mut length = 0;
    unsafe { write_bytes(b"abc", null(), &raw mut length) }.unwrap();
    assert_eq!(length, 3);

    let mut buffer = [0; 16];
    let mut length = 16;
    let len = &raw mut length;
    for (result, status, problem) in unsafe {
        [
            (
                write_string("hello", null(), len),
                Status::InvalidArguments,
                "length of 16",
            ),
            (
                write_bytes(b"", null(), len),
                Status::InvalidArguments,
                "length of 16",
            ),
            (
                write_bytes(b"", null(), null()),
                Status::InvalidArguments,
                "length must not be null",
            ),
            (
                write_string("a\0b", buffer.as_mut_ptr(), len),
                Status::Internal,
                "at byte 1",
            ),
        ]
    } {
        let error = result.unwrap_err();
        assert_eq!(error.status, status);
        assert!(error.message.contains(problem), "{error}");
    }
    assert_eq!((length, buffer), (16, [0; 16]));
}

#[test]
fn string_arguments_are_utf8() {
    let list = [c"TABLE".as_ptr(), c"VIEW".as_ptr(), null()];
    unsafe {
        assert_eq!(optional_str(null(), "o").unwrap(), None);
        assert_eq!(optional_str(list[0], "o").unwrap(), Some("TABLE"));
        assert_eq!(optional_str_list(null(), "o").unwrap(), None);
        let read = optional_str_list(list.as_ptr(), "o").unwrap();
        assert_eq!(read, Some(vec!["TABLE", "VIEW"]));
    }
    for (pointer, problem) in [
        (null::<c_char>().cast_const(), "o must not be null"),
        (c"\xFF".as_ptr(), "o must be valid UTF-8"),
    ] {
        let error = unsafe { required_str(pointer, "o") }.unwrap_err();
        assert_eq!(error.status, Status::InvalidArguments);
        assert!(error.message.starts_with(problem), "{error}");
    }
}

/// A length can be -1 in C, where that marks a string that ends with a NUL.
#[test]
fn a_slice_needs_a_pointer_and_a_possible_length() {
    let data = [1_u32, 2];
    unsafe {
        assert_eq!(slice(data.as_ptr(), 2, "o").unwrap(), data);
        assert!(slice::<u32>(null(), 0, "o").unwrap().is_empty());
        for (pointer, length) in [
            (null::<u32>().cast_const(), 1),
            (data.as_ptr(), usize::MAX),
            (data.as_ptr(), isize::MAX as usize / 2),
        ] {
            let error = slice(pointer, length, "o").unwrap_err();
            assert_eq!(error.status, Status::InvalidArguments);
            assert!(error.message.contains(&length.to_string()), "{error}");
        }
    }
}
