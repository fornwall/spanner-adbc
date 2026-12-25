use std::sync::Arc;

use google_cloud_gax::error::Error;
use google_cloud_gax::error::rpc::{Code, Status};
use google_cloud_gax::retry_policy::RetryPolicy;
use google_cloud_gax::retry_state::RetryState;

use super::*;
use crate::options::SharedConfig;
use crate::{
    OPTION_RETRY_BACKOFF_INITIAL_SECONDS as INITIAL, OPTION_RETRY_BACKOFF_MAX_SECONDS as MAXIMUM,
    OPTION_RETRY_BACKOFF_MULTIPLIER as MULTIPLIER, OPTION_RETRY_MAX_ATTEMPTS as ATTEMPTS,
    OPTION_RETRY_MAX_ELAPSED_SECONDS as ELAPSED,
};

fn config(options: &[(&str, &str)]) -> RetryConfig {
    let mut config = SharedConfig::default();
    for (key, value) in options {
        config.set_option(key, (*value).into()).unwrap();
    }
    config.retry
}

#[test]
fn limits_of_attempts_and_time_combine() {
    let policy = |options: &[(&str, &str)]| -> Arc<dyn RetryPolicy> {
        config(options).retry_policy_arg().unwrap().into()
    };
    let limits = policy(&[(ATTEMPTS, "2"), (ELAPSED, "60")]);
    let state = RetryState::new(true);
    assert!(limits.remaining_time(&state).unwrap() <= Duration::from_secs(60));
    let ends_after = |attempts: u32| {
        let unavailable = Error::service(Status::default().set_code(Code::Unavailable));
        let state = state.clone().set_attempt_count(attempts);
        limits.on_error(&state, unavailable).is_exhausted()
    };
    assert_eq!([1, 2].map(ends_after), [false, true]);

    // The client adds the limit to an `Instant`, which would panic if it overflowed.
    let endless = policy(&[(ELAPSED, "1e19")]).remaining_time(&state);
    assert!(endless.unwrap() > Duration::from_secs(365 * 24 * 60 * 60));
}

/// The client refuses to build a policy outside its own ranges.
#[test]
fn backoff_is_clamped_to_what_the_client_accepts() {
    let second = Duration::from_secs(1);
    for (options, expected) in [
        (&[(MULTIPLIER, "3")][..], (second, 60, 3.0)),
        (&[(MULTIPLIER, "100")], (second, 60, 32.0)),
        (&[(MAXIMUM, "200000")], (second, 24 * 60 * 60, 2.0)),
        (&[(INITIAL, "0.0005")], (second / 1000, 60, 2.0)),
        (
            &[(INITIAL, "30"), (MAXIMUM, "5"), (MULTIPLIER, "0.5")],
            (second * 5, 5, 1.0),
        ),
    ] {
        let (initial, maximum, scaling) = expected;
        let policy = config(options).backoff_policy_arg();
        assert_eq!(
            format!("{:?}", policy.unwrap()),
            format!(
                "BackoffPolicyArg(ExponentialBackoff {{ initial_delay: {initial:?}, \
                 maximum_delay: {maximum}s, scaling: {scaling:?} }})"
            )
        );
    }
}
