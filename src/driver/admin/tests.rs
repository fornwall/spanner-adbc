use std::collections::VecDeque;
use std::convert::Infallible;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use ::tonic;
use ::tonic::codegen::{BoxFuture, Service};
use adbc_core::error::Status;
use google_cloud_gax::backoff_policy::BackoffPolicy;
use google_cloud_gax::error::rpc::Code;

use super::wire::WireStatus;
use super::*;

const DATABASE: &str = "projects/p/instances/i/databases/d";
const OPERATION: &str = "projects/p/instances/i/databases/d/operations/ddl-test";
const DDL: &str = "CREATE TABLE t (id INT64) PRIMARY KEY (id)";

struct Recorded {
    polling: bool,
    request: WireUpdateDatabaseDdl,
    metadata: tonic::metadata::MetadataMap,
}

#[derive(Default)]
struct State {
    requests: Vec<Recorded>,
    responses: VecDeque<std::result::Result<WireOperation, tonic::Status>>,
    /// Accept the first submission but reset its stream instead of answering, and refuse to accept
    /// it again.
    lose_submission: bool,
    /// Polls left to answer by resetting their stream, as a lost connection would.
    reset_polls: usize,
    /// HTTP statuses to answer the next requests with instead of gRPC, as a proxy would, or `None`
    /// to let one pass.
    proxy_replies: VecDeque<Option<u16>>,
    /// Polls left to leave unanswered, as a silent network would.
    silent_polls: usize,
    submission_delay: Duration,
    poll_timeout: Option<Duration>,
}

// Both requests use a string field numbered 1 (database/name). Decode with the DDL
// type to inspect requests without a second mock service implementation.
#[derive(Clone)]
struct Mock<const POLLING: bool>(Arc<Mutex<State>>);

impl<const POLLING: bool> tonic::server::NamedService for Mock<POLLING> {
    const NAME: &'static str = if POLLING {
        "google.longrunning.Operations"
    } else {
        "google.spanner.admin.database.v1.DatabaseAdmin"
    };
}

impl<const POLLING: bool> tonic::server::UnaryService<WireUpdateDatabaseDdl> for Mock<POLLING> {
    type Response = WireOperation;
    type Future = BoxFuture<tonic::Response<WireOperation>, tonic::Status>;

    fn call(&mut self, request: tonic::Request<WireUpdateDatabaseDdl>) -> Self::Future {
        let (metadata, _, request) = request.into_parts();
        let mut state = self.0.lock().unwrap();
        state.requests.push(Recorded {
            polling: POLLING,
            request,
            metadata,
        });
        if !POLLING && state.lose_submission {
            if state.requests.len() > 1 {
                return Box::pin(async { Err(tonic::Status::already_exists("mock refusal")) });
            }
            drop(state);
            panic!("the server task's panic resets the stream");
        }
        if POLLING && state.reset_polls > 0 {
            state.reset_polls -= 1;
            drop(state);
            panic!("the server task's panic resets the stream");
        }
        if POLLING && state.silent_polls > 0 {
            state.silent_polls -= 1;
            return Box::pin(std::future::pending());
        }
        let delay = if POLLING {
            Duration::ZERO
        } else {
            state.submission_delay
        };
        // The last response repeats, for polls that timed out before a loaded runner answered them.
        let response = if state.responses.len() > 1 {
            state.responses.pop_front()
        } else {
            state.responses.front().cloned()
        }
        .expect("unexpected admin RPC");
        Box::pin(async move {
            tokio::time::sleep(delay).await;
            response.map(tonic::Response::new)
        })
    }
}

impl<const POLLING: bool> Service<http::Request<tonic::body::Body>> for Mock<POLLING> {
    type Response = http::Response<tonic::body::Body>;
    type Error = Infallible;
    type Future = BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
        assert_eq!(
            request.uri().path(),
            if POLLING {
                "/google.longrunning.Operations/GetOperation"
            } else {
                "/google.spanner.admin.database.v1.DatabaseAdmin/UpdateDatabaseDdl"
            }
        );
        if let Some(Some(status)) = self.0.lock().unwrap().proxy_replies.pop_front() {
            let reply = http::Response::builder()
                .status(status)
                .header("content-type", "text/html")
                .body(tonic::body::Body::empty())
                .unwrap();
            return Box::pin(async { Ok(reply) });
        }
        let service = self.clone();
        Box::pin(async move {
            Ok(tonic::server::Grpc::new(tonic_prost::ProstCodec::default())
                .unary(service, request)
                .await)
        })
    }
}

/// Brief pauses for ten attempts. A throttler would need more, and gets one that's too long.
#[derive(Debug, Default)]
struct TenPauses(AtomicUsize);

impl BackoffPolicy for TenPauses {
    fn on_failure(&self, _: &RetryState) -> Duration {
        match self.0.fetch_add(1, Ordering::Relaxed) {
            0..10 => Duration::from_millis(1),
            _ => Duration::MAX,
        }
    }
}

/// An error comes with whether the change may still be applied.
type Outcome = std::result::Result<(), (adbc_core::error::Error, bool)>;

fn run(
    responses: Vec<std::result::Result<WireOperation, tonic::Status>>,
) -> (Outcome, Vec<Recorded>) {
    run_with(State {
        responses: responses.into(),
        ..Default::default()
    })
}

fn run_with(state: State) -> (Outcome, Vec<Recorded>) {
    let runtime = crate::runtime::new_runtime().unwrap();
    let mut database = crate::driver::SpannerDatabase::new(runtime.clone());
    database.access_token = Some("admin-test-token".into());
    database.quota_project = Some("billing-project".into());
    let credentials = database
        .build_credentials(
            crate::driver::credentials::CredentialChoice::AccessToken,
            None,
        )
        .unwrap();
    runtime.block_on(async {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let mut admin = DatabaseAdmin::new(Some(endpoint), credentials);
        admin.poll_timeout = state.poll_timeout.unwrap_or(POLL_TIMEOUT);
        admin.config.backoff_policy = Some(Arc::new(TenPauses::default()));
        let state = Arc::new(Mutex::new(state));
        let incoming = futures_util::stream::unfold(listener, |listener| async {
            Some((listener.accept().await.map(|(stream, _)| stream), listener))
        });
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(Mock::<false>(state.clone()))
                .add_service(Mock::<true>(state.clone()))
                .serve_with_incoming(incoming),
        );
        let mut unsettled = false;
        let result = tokio::time::timeout(
            Duration::from_secs(60),
            admin.update_ddl(DATABASE, vec![DDL.to_owned()], &mut unsettled),
        )
        .await
        .expect("admin operation hung");
        server.abort();
        let requests = std::mem::take(&mut state.lock().unwrap().requests);
        (result.map_err(|error| (error, unsettled)), requests)
    })
}

#[test]
fn ddl_and_operation_polling_use_grpc_with_credentials_and_routing() {
    let (result, requests) = run(vec![pending(), done()]);
    result.unwrap();
    assert_eq!(requests.len(), 2);
    assert!(!requests[0].polling);
    assert!(requests[1].polling);
    assert_eq!(requests[0].request.database, DATABASE);
    assert_eq!(requests[0].request.statements, [DDL]);
    assert_eq!(requests[1].request.database, OPERATION);
    for request in &requests {
        assert_eq!(
            request.metadata.get("authorization").unwrap(),
            "Bearer admin-test-token"
        );
        assert_eq!(
            request.metadata.get("x-goog-user-project").unwrap(),
            "billing-project"
        );
        assert!(request.metadata.contains_key("x-goog-api-client"));
        let key = if request.polling { "name" } else { "database" };
        assert_eq!(
            request
                .metadata
                .get("x-goog-request-params")
                .unwrap()
                .to_str()
                .unwrap(),
            format!("{key}={}", request.request.database.replace('/', "%2F"))
        );
    }
}

#[test]
fn terminal_operation_errors_are_returned_without_polling_again() {
    let retry_info = prost_types::Any {
        type_url: "type.googleapis.com/google.rpc.RetryInfo".into(),
        value: vec![0x0a, 0x02, 0x08, 0x01], // retry_delay { seconds: 1 }
    };
    let (result, requests) = run(vec![
        pending(),
        Ok(WireOperation {
            done: true,
            error: Some(WireStatus {
                code: Code::Unavailable as i32,
                message: "schema change failed".into(),
                details: vec![retry_info],
            }),
            ..Default::default()
        }),
    ]);
    let (error, unsettled) = result.unwrap_err();
    assert!(!unsettled);
    assert_eq!(error.status, Status::IO);
    assert_eq!(error.vendor_code, Code::Unavailable as i32);
    assert_eq!(
        error.message,
        "Spanner error: UNAVAILABLE: schema change failed"
    );
    let (key, value) = &error.details.unwrap()[0];
    assert_eq!(key, "google.rpc.retryinfo");
    let value: serde_json::Value = serde_json::from_slice(value).unwrap();
    assert_eq!(value["retryDelay"], "1s");
    assert_eq!(requests.len(), 2);
}

/// Spanner refuses the repeated submission, since the first one arrived. The wait outlasts a poll
/// that fails then too.
#[test]
fn a_lost_submission_is_repeated_and_its_operation_waited_on() {
    for first_poll in [pending(), Err(tonic::Status::unavailable("try again"))] {
        let (result, requests) = run_with(State {
            responses: vec![first_poll, done()].into(),
            lose_submission: true,
            ..Default::default()
        });
        result.unwrap();
        let id = &requests[0].request.operation_id;
        assert_eq!(requests[1].request.operation_id, *id);
        let operation = format!("{DATABASE}/operations/{id}");
        let polled: Vec<_> = requests[2..]
            .iter()
            .map(|poll| &poll.request.database)
            .collect();
        assert_eq!(polled, [&operation, &operation]);
    }
}

/// A refusal is final, but a submission that failed in another way may have arrived. If Spanner
/// refuses an object that exists, there is no operation with the ID.
#[test]
fn a_failed_submission_may_have_arrived_unless_it_was_refused() {
    use tonic::Code::{AlreadyExists, NotFound, Unavailable, Unknown};

    for (codes, sent, may_have_arrived) in [
        (&[AlreadyExists, NotFound][..], 2, false),
        (&[Unknown], 1, true),
        (&[Unavailable], 10, true),
    ] {
        let failure = |code: &tonic::Code| Err(tonic::Status::new(*code, "mock failure"));
        let (result, requests) = run(codes.iter().map(failure).collect());
        let (error, unsettled) = result.unwrap_err();
        assert_eq!(error.vendor_code, codes[0] as i32);
        assert_eq!((requests.len(), unsettled), (sent, may_have_arrived));
    }
}

fn pending() -> std::result::Result<WireOperation, tonic::Status> {
    Ok(WireOperation {
        name: OPERATION.into(),
        ..Default::default()
    })
}

fn done() -> std::result::Result<WireOperation, tonic::Status> {
    Ok(WireOperation {
        name: OPERATION.into(),
        done: true,
        ..Default::default()
    })
}

#[test]
fn polls_slow_down_to_one_every_two_seconds() {
    let next = |interval: &Duration| Some(next_poll_interval(*interval));
    let schedule = std::iter::successors(Some(FIRST_POLL_INTERVAL), next);
    let schedule: Vec<_> = schedule.take(10).map(|wait| wait.as_millis()).collect();
    assert_eq!(
        schedule,
        [500, 600, 720, 864, 1036, 1244, 1492, 1791, 2000, 2000]
    );
}

/// None of these says anything about the operation, nor makes the driver poll sooner.
#[test]
fn polling_outlasts_a_reset_stream_a_deadline_and_the_quota() {
    let started = Instant::now();
    let (result, requests) = run_with(State {
        responses: vec![
            pending(),
            Err(tonic::Status::deadline_exceeded("try again")),
            Err(tonic::Status::resource_exhausted("quota exceeded")),
            done(),
        ]
        .into(),
        reset_polls: 1,
        ..Default::default()
    });
    result.unwrap();
    assert_eq!(requests.len(), 5);
    assert!(started.elapsed() >= Duration::from_millis(500 + 600 + 720 + 860));
}

/// A submission may take longer: the emulator only answers once it applied the change.
#[test]
fn a_silent_poll_is_followed_by_another() {
    let poll_timeout = Duration::from_millis(200);
    let (result, requests) = run_with(State {
        responses: vec![pending(), done()].into(),
        silent_polls: 1,
        submission_delay: poll_timeout * 3,
        poll_timeout: Some(poll_timeout),
        ..Default::default()
    });
    result.unwrap();
    assert!(requests.len() >= 3, "{}", requests.len());
}

/// Refusing a poll leaves open how the change ends, while a refused submission never arrived.
#[test]
fn a_proxys_refusal_is_final_but_its_failures_are_not() {
    for refusal in [401, 403, 404] {
        for passed in [0, 1] {
            let mut proxy_replies = vec![None; passed];
            proxy_replies.push(Some(refusal));
            let (result, requests) = run_with(State {
                responses: vec![pending(), done()].into(),
                proxy_replies: proxy_replies.into(),
                ..Default::default()
            });
            let (error, unsettled) = result.unwrap_err();
            assert_eq!(error.status, Status::IO, "{error}");
            assert_eq!((requests.len(), unsettled), (passed, passed == 1));
        }
    }
    let (result, requests) = run_with(State {
        responses: vec![pending(), done()].into(),
        proxy_replies: vec![Some(500), None, Some(502), Some(503)].into(),
        ..Default::default()
    });
    result.unwrap();
    assert_eq!(requests.len(), 2);
}

/// A schema change that is still running is waited on for as long as it takes.
#[test]
fn failing_polls_end_the_wait_after_a_day() {
    use google_cloud_gax::error::rpc::Status;

    let unavailable = || Error::service(Status::default().set_code(Code::Unavailable));
    assert!(poll_again(unavailable(), FAILING_POLLS_LIMIT - Duration::from_secs(60)).is_ok());
    assert!(poll_again(unavailable(), FAILING_POLLS_LIMIT).is_err());
}
