//! Schema changes over gRPC, for Cloud Spanner, the emulator and Omni.
//!
//! The SDK's admin client only speaks REST, which Omni doesn't serve, so the two RPCs that DDL
//! needs are called here on the SDK's authenticated gRPC transport.

use std::time::{Duration, Instant};

use google_cloud_auth::credentials::Credentials;
use google_cloud_gax::error::rpc::Code;
use google_cloud_gax::options::RequestOptions;
use google_cloud_gax::retry_policy::{NeverRetry, RetryPolicy, RetryPolicyExt as _};
use google_cloud_gax::retry_result::RetryResult;
use google_cloud_gax::retry_state::RetryState;
use google_cloud_gax::retry_throttler::CircuitBreaker;
use google_cloud_gax::{Result, error::Error};
use google_cloud_gax_internal::grpc::{Client, status::any_from_prost, tonic};
use google_cloud_gax_internal::options::ClientConfig;
use google_cloud_spanner::retry_policy::SpannerRetryPolicy;
use prost::Message;
use uuid::Uuid;

use crate::error::{commit_outcome_unknown, from_builder, from_spanner, from_status_parts};

mod wire;
use wire::{WireGetOperation, WireOperation, WireUpdateDatabaseDdl};

/// The first wait before a poll. Later ones grow by a fifth, up to [`MAX_POLL_INTERVAL`].
///
/// Callers block on every schema change, but polls count towards the admin API's quota, which is 5
/// requests per second for each project and user.
const FIRST_POLL_INTERVAL: Duration = Duration::from_millis(500);
const MAX_POLL_INTERVAL: Duration = Duration::from_secs(2);

/// Generous for a quick read. A silent network never fails a poll, so without a deadline it would
/// stall the wait for good.
const POLL_TIMEOUT: Duration = Duration::from_secs(30);

/// How long polls may go unanswered before the wait ends.
const FAILING_POLLS_LIMIT: Duration = Duration::from_secs(24 * 60 * 60);

/// The admin API of a database's endpoint. Every schema change opens a connection of its own, since
/// one that idles until the next change can be lost unnoticed.
#[derive(Debug)]
pub(crate) struct DatabaseAdmin {
    config: ClientConfig,
    /// [`FIRST_POLL_INTERVAL`] and [`POLL_TIMEOUT`], shorter in tests.
    first_poll_interval: Duration,
    poll_timeout: Duration,
}

impl DatabaseAdmin {
    pub(super) fn new(endpoint: Option<String>, credentials: Credentials) -> Self {
        let mut config = ClientConfig::default();
        config.endpoint = endpoint;
        config.cred = Some(credentials);
        Self {
            config,
            first_poll_interval: FIRST_POLL_INTERVAL,
            poll_timeout: POLL_TIMEOUT,
        }
    }

    /// Submit `statements` as one schema change of `database` and wait until it ends. While
    /// `unsettled` is set, the change may be applied even if this fails or is dropped.
    pub(crate) async fn update_ddl(
        &self,
        database: &str,
        statements: Vec<String>,
        unsettled: &mut bool,
    ) -> adbc_core::error::Result<()> {
        let client = Client::new(self.config.clone(), "https://spanner.googleapis.com")
            .await
            .map_err(from_builder)?;
        // Spanner accepts an ID only once, so repeating a submission can't repeat the change.
        let operation_id = format!("adbc_{}", Uuid::new_v4().simple());
        let mut repeatable = RequestOptions::default();
        repeatable.set_idempotency(true);
        // An hour, as in Google's clients: the emulator applies the change before it answers.
        let policy = AdminRetryPolicy.with_time_limit(Duration::from_secs(60 * 60));
        repeatable.set_retry_policy(policy.with_attempt_limit(10));
        // Never throttles. The default one would stretch ten failing attempts from 2 to 17 minutes.
        repeatable.set_retry_throttler(CircuitBreaker::clamp(1, 0, 0));
        let submission = call(
            &client,
            "/google.spanner.admin.database.v1.DatabaseAdmin/UpdateDatabaseDdl",
            WireUpdateDatabaseDdl {
                database: database.to_owned(),
                statements,
                operation_id: operation_id.clone(),
            },
            ("database", database),
            repeatable,
        );
        *unsettled = true;
        let mut operation = match submission.await {
            Ok(operation) => operation,
            Err(error) => {
                let name = format!("{database}/operations/{operation_id}");
                let is = |error: &Error, code| error.status().is_some_and(|s| s.code == code);
                let lookup = self.poll(&client, &name);
                if !is(&error, Code::AlreadyExists)
                    || lookup.await.is_err_and(|e| is(&e, Code::NotFound))
                {
                    let refused = refused_by_proxy(&error);
                    let error = from_spanner(error);
                    *unsettled = !refused && commit_outcome_unknown(&error);
                    return Err(error);
                }
                // An earlier attempt arrived, but its answer didn't.
                let running = WireOperation::default();
                WireOperation { name, ..running }
            }
        };

        let mut answered = Instant::now();
        let name = std::mem::take(&mut operation.name);
        let mut interval = self.first_poll_interval;
        while !operation.done {
            tokio::time::sleep(interval).await;
            interval = next_poll_interval(interval);
            match self.poll(&client, &name).await {
                Ok(polled) => {
                    operation = polled;
                    answered = Instant::now();
                }
                Err(error) => poll_again(error, answered.elapsed()).map_err(from_spanner)?,
            }
        }
        *unsettled = false;
        let Some(status) = operation.error else {
            return Ok(());
        };
        let details: Vec<_> = status
            .details
            .into_iter()
            .filter_map(any_from_prost)
            .collect();
        Err(from_status_parts(status.code, &status.message, &details))
    }

    async fn poll(&self, client: &Client, name: &str) -> Result<WireOperation> {
        let mut once = RequestOptions::default();
        once.set_retry_policy(NeverRetry);
        let poll = call(
            client,
            "/google.longrunning.Operations/GetOperation",
            WireGetOperation {
                name: name.to_owned(),
            },
            ("name", name),
            once,
        );
        // An `attempt_timeout` only starts once the channel has a connection, so it wouldn't cover
        // a stalled reconnect.
        tokio::time::timeout(self.poll_timeout, poll)
            .await
            .unwrap_or_else(|elapsed| Err(Error::timeout(elapsed)))
    }
}

/// Call the RPC at `path`, routed by the named request field.
async fn call<T: Message + Clone + 'static>(
    client: &Client,
    path: &'static str,
    request: T,
    routing: (&'static str, &str),
    options: RequestOptions,
) -> Result<WireOperation> {
    let response = client
        .execute::<T, WireOperation>(
            tonic::Extensions::new(),
            http::uri::PathAndQuery::from_static(path),
            request,
            options,
            concat!("spanner-adbc/", env!("CARGO_PKG_VERSION")),
            &google_cloud_gax_internal::routing_parameter::format(&[Some(routing)]),
        )
        .await?;
    Ok(response.into_inner())
}

fn next_poll_interval(interval: Duration) -> Duration {
    interval.mul_f64(1.2).min(MAX_POLL_INTERVAL)
}

/// Return the error of a failed poll if it should end the wait, `silence` after the last answer.
///
/// A poll that failed for a reason the data plane retries, such as a lost connection, says nothing
/// about the running operation. Neither does one that was late or over the admin API's quota.
fn poll_again(error: Error, silence: Duration) -> Result<()> {
    let late_or_throttled = match error.status().map(|status| status.code) {
        Some(code) => matches!(code, Code::DeadlineExceeded | Code::ResourceExhausted),
        None => error.is_timeout(),
    };
    let result = if late_or_throttled {
        RetryResult::Continue(error)
    } else {
        AdminRetryPolicy.on_error(&RetryState::new(true), error)
    };
    match result {
        RetryResult::Continue(_) if silence < FAILING_POLLS_LIMIT => Ok(()),
        RetryResult::Continue(error)
        | RetryResult::Permanent(error)
        | RetryResult::Exhausted(error) => Err(error),
    }
}

/// The data plane's policy, except that a proxy's refusal is final.
#[derive(Debug)]
struct AdminRetryPolicy;

impl RetryPolicy for AdminRetryPolicy {
    fn on_error(&self, state: &RetryState, error: Error) -> RetryResult {
        if refused_by_proxy(&error) {
            RetryResult::Permanent(error)
        } else {
            SpannerRetryPolicy::new().on_error(state, error)
        }
    }
}

/// A non-gRPC reply is a transport error, which the data plane retries whatever the HTTP status.
/// The codes are tonic's for a 401, 403 and 404; a proxy's 5xx during a restart maps to others.
fn refused_by_proxy(error: &Error) -> bool {
    use tonic::Code;
    crate::error::chain(error)
        .filter_map(|source| source.downcast_ref::<tonic::Status>())
        .any(|status| {
            matches!(
                status.code(),
                Code::Unauthenticated | Code::PermissionDenied | Code::Unimplemented
            )
        })
}

#[cfg(test)]
mod tests;
