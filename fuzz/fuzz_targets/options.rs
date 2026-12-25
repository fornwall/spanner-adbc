#![no_main]

use libfuzzer_sys::fuzz_target;
use spanner_adbc::*;

/// One option for each value parser. The rest are booleans, enumerations and plain strings.
const KEYS: [&str; 9] = [
    "uri",
    OPTION_READ_STALENESS,
    OPTION_DIRECTED_READ,
    OPTION_MAX_COMMIT_DELAY,
    OPTION_RPC_TIMEOUT_CONNECT,
    OPTION_RETRY_BACKOFF_MULTIPLIER,
    OPTION_RETRY_MAX_ATTEMPTS,
    OPTION_IMPERSONATE_LIFETIME,
    OPTION_IMPERSONATE_DELEGATES,
];

// Option values are untrusted. The input is a digit that picks the option, then its value. The
// checks live in the wrapper, which can set shared options without a connection.
fuzz_target!(|input: (u8, &str)| {
    let (digit, value) = input;
    let index = usize::from(digit.wrapping_sub(b'0'));
    fuzzing::exercise_option(KEYS[index % KEYS.len()], value);
});
