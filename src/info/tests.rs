use super::*;
use crate::nested::tests::text;
use arrow_array::{Array, StructArray};

/// adbc.h omits codes a driver doesn't know, while a null stands for a known one without a value.
#[test]
fn known_codes_are_reported_in_order() {
    let info = |codes: Option<&[InfoCode]>| -> Vec<String> {
        let batch = build(codes.map(|codes| codes.iter().copied().collect())).unwrap();
        assert_eq!(batch.schema(), *GET_INFO_SCHEMA);
        let rows = StructArray::from(batch);
        (0..rows.len()).map(|row| text(&rows, row)).collect()
    };
    let all = [
        (0, VENDOR_NAME),
        (1, "null"),
        (2, "null"),
        (3, "true"),
        (4, "false"),
        (5, "null"),
        (6, "null"),
        (100, DRIVER_NAME),
        (101, DRIVER_VERSION),
        (102, ARROW_VERSION),
        (103, "1001000"),
    ]
    .map(|(code, value)| format!("{{info_name: {code}, info_value: {value}}}"));
    assert_eq!(info(None), all);
    let some = [
        InfoCode::Other(500),
        InfoCode::DriverVersion,
        InfoCode::VendorVersion,
        InfoCode::VendorName,
    ];
    assert!(info(Some(&some)).iter().eq([&all[0], &all[1], &all[8]]));
    assert!(info(Some(&[])).is_empty());
    // `build.rs` falls back to "unknown".
    assert!(ARROW_VERSION[1..].starts_with(|c: char| c.is_ascii_digit()));
}
