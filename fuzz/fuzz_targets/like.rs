#![no_main]

use libfuzzer_sys::fuzz_target;

/// LIKE by definition, as a table: whether the pattern so far matches the first `i` characters of
/// `value`. ADBC LIKE has no escape character: only `%` and `_` are special.
fn matches(pattern: &str, value: &str) -> bool {
    let value: Vec<char> = value.chars().collect();
    let mut prefix = vec![false; value.len() + 1];
    prefix[0] = true;
    for c in pattern.chars() {
        if c == '%' {
            for i in 0..value.len() {
                prefix[i + 1] |= prefix[i];
            }
        } else {
            for i in (0..value.len()).rev() {
                prefix[i + 1] = prefix[i] && (c == '_' || c == value[i]);
            }
            prefix[0] = false;
        }
    }
    prefix[value.len()]
}

// The get_objects LIKE matcher must finish quickly on `%`-heavy patterns and agree with the table.
fuzz_target!(|input: (&str, &str)| {
    let (pattern, value) = input;
    assert_eq!(
        spanner_adbc::fuzzing::like_match(pattern, value),
        matches(pattern, value),
        "pattern {pattern:?} value {value:?}"
    );
});
