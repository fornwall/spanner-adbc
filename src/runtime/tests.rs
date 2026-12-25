use super::*;
use adbc_core::options::{ObjectDepth, OptionStatement, OptionValue};
use adbc_core::{Connection, Optionable, Statement};
use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Instant;

/// A Rust caller may use the synchronous API, and drop the last handle, from an async task.
#[test]
fn works_and_drops_inside_a_multi_thread_runtime() {
    let runtime = new_runtime().unwrap();
    let outer = tokio::runtime::Builder::new_multi_thread().build().unwrap();
    let cancel = CancelSignal::new();
    let in_task = runtime.clone();
    outer
        .block_on(outer.spawn(async move {
            let result: Result<i32> =
                block_on_cancellable(&in_task, &CancelSignal::new(), async { Ok(1) });
            assert_eq!(result.unwrap(), 1);
        }))
        .unwrap();
    outer.block_on(async move {
        let result: Result<i32> = block_on_cancellable(&runtime, &cancel, async { Ok(2) });
        assert_eq!(result.unwrap(), 2);
        drop(runtime);
    });
}

/// A DNS lookup runs on a blocking thread. One could hold up the exit of a program whose connect
/// had already timed out.
#[test]
fn dropping_the_runtime_does_not_wait_for_a_blocking_call() {
    let runtime = new_runtime().unwrap();
    let (start, started) = std::sync::mpsc::channel();
    let blocked = Duration::from_secs(60);
    runtime.spawn_blocking(move || {
        start.send(Instant::now()).unwrap();
        std::thread::sleep(blocked);
    });
    let started = started.recv().unwrap();
    drop(runtime);
    assert!(started.elapsed() < blocked);
}

/// `spawn_blocking` on a current-thread runtime, such as the `#[tokio::test]` default, is the
/// usual way to call a synchronous client from async code. Its threads carry the runtime's handle
/// but don't run its tasks, so they can block. Connecting sends `CreateSession`.
#[test]
fn a_current_thread_runtimes_blocking_threads_can_connect() {
    let server = crate::mock_server::MockServer::serve(spanner_grpc_mock::MockSpanner::new());
    let outer = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let connected = outer.block_on(outer.spawn_blocking(move || {
        let connection = server.connect();
        let catalog = connection.catalog().to_string();
        drop(connection);
        catalog
    }));
    assert_eq!(connected.unwrap(), "d");
}

/// Threads have 128 KiB of stack by default with musl, where the released library needs 103 KiB.
/// Debug builds, as here, need about 450, and 900 if the calls build their futures on the stack.
#[test]
fn the_deepest_calls_fit_on_a_small_stack() {
    let server = crate::mock_server::MockServer::serve(spanner_grpc_mock::MockSpanner::new());
    let calls = || {
        // The server refuses all but the connection. Sending a request is the deepest part.
        let mut connection = server.connect();
        let objects = connection.get_objects(ObjectDepth::All, None, None, None, None, None);
        assert!(objects.is_err());
        let mut statement = connection.new_statement().unwrap();
        statement.set_sql_query("SELECT 1").unwrap();
        assert!(statement.execute().is_err());
        let table = OptionValue::from("t");
        statement
            .set_option(OptionStatement::TargetTable, table)
            .unwrap();
        let ids: ArrayRef = Arc::new(Int64Array::from(vec![1]));
        statement
            .bind(RecordBatch::try_from_iter([("id", ids)]).unwrap())
            .unwrap();
        assert!(statement.execute_update().is_err());
    };
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .name("a small stack".into())
            .stack_size(640 << 10)
            .spawn_scoped(scope, calls)
            .unwrap();
    });
}

/// Blocking the thread that drives a current-thread runtime would stall its tasks, so Tokio
/// panics there.
#[test]
#[should_panic(expected = "Cannot start a runtime from within a runtime")]
fn the_thread_of_a_current_thread_runtime_panics() {
    let runtime = new_runtime().unwrap();
    let outer = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    outer.block_on(async move {
        let _: Result<i32> = block_on_cancellable(&runtime, &CancelSignal::new(), async { Ok(1) });
    });
}

/// A runtime as a forked child sees it. No process has pid 0.
pub(crate) fn forked_runtime() -> SharedRuntime {
    let mut runtime = Arc::into_inner(new_runtime().unwrap()).unwrap();
    runtime.pid = 0;
    Arc::new(runtime)
}

/// A Python multiprocessing worker forked after connecting hung on its first call, since none
/// of the runtime's threads exist in the child to drive I/O or timers.
#[test]
fn a_forked_child_gets_an_error_instead_of_a_hang() {
    let runtime = forked_runtime();
    assert!(runtime.forked());
    let result: Result<i32> = block_on_cancellable(&runtime, &CancelSignal::new(), async { Ok(1) });
    let error = result.unwrap_err();
    assert_eq!(error.status, Status::InvalidState);
    assert!(error.message.contains("forked"), "{}", error.message);
    assert!(!new_runtime().unwrap().forked());
}

#[test]
fn signal_from_another_thread_cancels_the_operation() {
    let runtime = new_runtime().unwrap();
    let cancel = CancelSignal::new();
    let signaller = cancel.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(100));
        signaller.signal();
    });
    let result: Result<()> = block_on_cancellable(&runtime, &cancel, async {
        tokio::time::sleep(Duration::from_secs(30)).await;
        Ok(())
    });
    assert_eq!(result.unwrap_err().status, Status::Cancelled);
}

// A streamed reader holding the old signal keeps failing.
#[test]
fn begin_operation_does_not_uncancel_an_earlier_operations_signal() {
    let runtime = new_runtime().unwrap();
    let slot = CancelSlot::new();
    let old = slot.begin_operation();
    slot.signal();
    let fresh = slot.begin_operation();
    let revived: Result<i32> = block_on_cancellable(&runtime, &old, async { Ok(1) });
    assert_eq!(revived.unwrap_err().status, Status::Cancelled);
    let new_op: Result<i32> = block_on_cancellable(&runtime, &fresh, async { Ok(2) });
    assert_eq!(new_op.unwrap(), 2);
    slot.signal();
    let cancelled: Result<i32> = block_on_cancellable(&runtime, &slot.current(), async { Ok(3) });
    assert_eq!(cancelled.unwrap_err().status, Status::Cancelled);
}

// See `SlotCancelHandle` for why idle cancellation succeeds.
#[test]
fn cancel_handle_reports_ok_when_nothing_is_in_flight() {
    let runtime = new_runtime().unwrap();
    let slot = Arc::new(CancelSlot::new());
    let handle = SlotCancelHandle(slot.clone());
    assert!(
        handle.try_cancel().is_ok(),
        "an idle cancel still reports Ok"
    );
    let cancel = slot.begin_operation();
    let result: Result<i32> = block_on_cancellable(&runtime, &cancel, async { Ok(5) });
    assert_eq!(
        result.unwrap(),
        5,
        "the idle cancel did not arm the next operation"
    );
}

/// One step of a [`ScriptedSource`]: a ready chunk (or error), or a fetch that never completes.
enum Step {
    Chunk(Result<i32>),
    NeverCompletes,
}

/// Replays a script of chunks, counting fetches.
struct ScriptedSource {
    steps: std::collections::VecDeque<Step>,
    calls: Arc<AtomicUsize>,
}

impl ScriptedSource {
    fn new(steps: Vec<Step>) -> (Self, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let source = Self {
            steps: steps.into(),
            calls: calls.clone(),
        };
        (source, calls)
    }
}

impl ChunkSource for ScriptedSource {
    type Chunk = i32;

    fn next_chunk(&mut self) -> impl Future<Output = Result<Option<i32>>> + Send {
        self.calls.fetch_add(1, Ordering::SeqCst);
        let step = self.steps.pop_front();
        async move {
            match step {
                Some(Step::Chunk(chunk)) => chunk.map(Some),
                Some(Step::NeverCompletes) => std::future::pending().await,
                None => Ok(None),
            }
        }
    }
}

/// Wait, bounded, until the background task has made `at_least` fetches.
fn wait_for_calls(calls: &AtomicUsize, at_least: usize) {
    for _ in 0..1000 {
        if calls.load(Ordering::SeqCst) >= at_least {
            return;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    panic!(
        "background task never reached {at_least} fetches (got {})",
        calls.load(Ordering::SeqCst)
    );
}

#[test]
fn prefetch_delivers_chunks_in_order_and_runs_ahead() {
    let runtime = new_runtime().unwrap();
    let (source, calls) = ScriptedSource::new(vec![
        Step::Chunk(Ok(1)),
        Step::Chunk(Ok(2)),
        Step::Chunk(Ok(3)),
    ]);
    let (mut rx, task) = spawn_prefetch(&runtime, CancelSignal::new(), source);
    // Chunk 1 is buffered and chunk 2 is being fetched before anything is consumed.
    wait_for_calls(&calls, 2);
    assert_eq!(rx.blocking_recv().unwrap().unwrap(), 1);
    assert_eq!(rx.blocking_recv().unwrap().unwrap(), 2);
    assert_eq!(rx.blocking_recv().unwrap().unwrap(), 3);
    assert!(
        rx.blocking_recv().is_none(),
        "drained source closes the channel"
    );
    runtime.block_on(task).unwrap();
}

#[test]
fn prefetch_surfaces_a_fetch_error_then_stops() {
    let runtime = new_runtime().unwrap();
    let (source, _calls) = ScriptedSource::new(vec![
        Step::Chunk(Ok(1)),
        Step::Chunk(Err(err("stream broke", Status::IO))),
    ]);
    let (mut rx, task) = spawn_prefetch(&runtime, CancelSignal::new(), source);
    assert_eq!(rx.blocking_recv().unwrap().unwrap(), 1);
    let error = rx.blocking_recv().unwrap().unwrap_err();
    assert_eq!(error.status, Status::IO);
    assert!(
        rx.blocking_recv().is_none(),
        "an errored source closes the channel"
    );
    runtime.block_on(task).unwrap();
}

#[test]
fn prefetch_cancel_aborts_an_in_flight_fetch() {
    let runtime = new_runtime().unwrap();
    let (source, calls) = ScriptedSource::new(vec![Step::NeverCompletes]);
    let cancel = CancelSignal::new();
    let (mut rx, task) = spawn_prefetch(&runtime, cancel.clone(), source);
    wait_for_calls(&calls, 1);
    cancel.signal();
    let error = rx.blocking_recv().unwrap().unwrap_err();
    assert_eq!(error.status, Status::Cancelled);
    assert!(rx.blocking_recv().is_none());
    runtime.block_on(task).unwrap();
}

/// Cancels from inside a fetch that still returns a chunk.
struct CancelledMidFetch(CancelSignal);

impl ChunkSource for CancelledMidFetch {
    type Chunk = i32;

    async fn next_chunk(&mut self) -> Result<Option<i32>> {
        self.0.signal();
        Ok(Some(1))
    }
}

/// A consumer that checked the signal just before the cancel must not read the closed channel as
/// the end of the stream.
#[test]
fn prefetch_cancel_after_a_fetch_is_not_end_of_stream() {
    let runtime = new_runtime().unwrap();
    let cancel = CancelSignal::new();
    let (mut rx, task) = spawn_prefetch(&runtime, cancel.clone(), CancelledMidFetch(cancel));
    assert!(rx.blocking_recv().is_some());
    runtime.block_on(task).unwrap();
}

#[test]
fn prefetch_cancel_unblocks_a_fetch_error_waiting_on_a_full_channel() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let (source, calls) = ScriptedSource::new(vec![
        Step::Chunk(Ok(1)),
        Step::Chunk(Err(err("stream broke", Status::IO))),
    ]);
    let cancel = CancelSignal::new();
    let (_rx, task) = spawn_prefetch(&runtime, cancel.clone(), source);
    runtime.block_on(async {
        // On one runtime thread the task reaches its blocked send before yielding back here.
        while calls.load(Ordering::SeqCst) < 2 {
            tokio::task::yield_now().await;
        }
        cancel.signal();
        tokio::time::timeout(Duration::from_secs(1), task)
            .await
            .expect("cancel must release a task waiting to send an error")
            .unwrap();
    });
}

#[test]
fn prefetch_stops_when_the_receiver_is_dropped() {
    let runtime = new_runtime().unwrap();
    let (source, calls) = ScriptedSource::new(vec![
        Step::Chunk(Ok(1)),
        Step::Chunk(Ok(2)),
        Step::Chunk(Ok(3)),
    ]);
    let (rx, task) = spawn_prefetch(&runtime, CancelSignal::new(), source);
    drop(rx);
    runtime.block_on(task).unwrap();
    // At most the chunk whose send failed plus the one in flight.
    assert!(calls.load(Ordering::SeqCst) <= 2);
}
