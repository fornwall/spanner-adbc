use std::future::{pending, ready};
use std::sync::mpsc;
use std::time::Instant;

use super::*;

fn run(runtime: &DriverRuntime, cancel: &CancelSignal) -> std::result::Result<(), Status> {
    block_on_cancellable(runtime, cancel, async { Ok(()) }).map_err(|error| error.status)
}

/// A Rust caller may use the synchronous API, and drop the last handle, in async code. On a
/// current-thread runtime, such as the `#[tokio::test]` default, `spawn_blocking` is the way to do
/// it: its threads carry the runtime's handle but don't run its tasks, so they can block.
#[test]
fn works_and_drops_inside_other_runtimes() {
    let call = || {
        let runtime = new_runtime().unwrap();
        assert_eq!(run(&runtime, &CancelSignal::new()), Ok(()));
    };
    let outer = tokio::runtime::Builder::new_multi_thread().build().unwrap();
    outer.block_on(outer.spawn(async move { call() })).unwrap();
    outer.block_on(async { call() });
    let mut outer = tokio::runtime::Builder::new_current_thread();
    let outer = outer.build().unwrap();
    outer.block_on(outer.spawn_blocking(call)).unwrap();
}

/// A DNS lookup runs on a blocking thread. One could hold up the exit of a program whose connect
/// had already timed out.
#[test]
fn dropping_the_runtime_does_not_wait_for_a_blocking_call() {
    let runtime = new_runtime().unwrap();
    let (start, started) = mpsc::channel();
    let blocked = Duration::from_secs(60);
    runtime.spawn_blocking(move || {
        start.send(Instant::now()).unwrap();
        std::thread::sleep(blocked);
    });
    let started = started.recv().unwrap();
    drop(runtime);
    assert!(started.elapsed() < blocked);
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
    let error = block_on(&runtime, async { Ok(()) }).unwrap_err();
    assert_eq!(error.status, Status::InvalidState);
    assert!(error.message.contains("forked"), "{error}");
}

/// A cancel ends the operation that is current, for good: a reader that still has its signal keeps
/// failing. One with nothing in flight succeeds and doesn't touch the next operation.
#[test]
fn a_cancel_belongs_to_one_operation() {
    let runtime = new_runtime().unwrap();
    let slot = Arc::new(CancelSlot::new());
    let handle = SlotCancelHandle(slot.clone());
    handle.try_cancel().unwrap();
    let first = slot.begin_operation();
    assert_eq!(run(&runtime, &first), Ok(()));
    handle.try_cancel().unwrap();
    let second = slot.begin_operation();
    assert_eq!(run(&runtime, &first), Err(Status::Cancelled));
    assert_eq!(run(&runtime, &second), Ok(()));
    handle.try_cancel().unwrap();
    assert_eq!(run(&runtime, &slot.current()), Err(Status::Cancelled));
}

/// Fetches each chunk by calling a function.
pub(crate) struct Source<F>(pub(crate) F);

impl<T, F, R> ChunkSource for Source<F>
where
    T: Send + 'static,
    F: FnMut() -> R + Send + 'static,
    R: Future<Output = Result<Option<T>>> + Send,
{
    type Chunk = T;

    fn next_chunk(&mut self) -> impl Future<Output = Result<Option<T>>> + Send {
        (self.0)()
    }
}

#[test]
fn prefetch_runs_ahead_and_stops_at_an_error() {
    let runtime = new_runtime().unwrap();
    let (fetching, fetches) = mpsc::channel();
    let mut last = 0;
    let source = Source(move || {
        fetching.send(()).unwrap();
        last += 1;
        ready(match last {
            1 | 2 => Ok(Some(last)),
            _ => Err(err("stream broke", Status::IO)),
        })
    });
    let (mut chunks, task) = spawn_prefetch(&runtime, CancelSignal::new(), source);
    // The first chunk is buffered and the second fetched before any is consumed.
    for _ in 0..2 {
        fetches.recv_timeout(Duration::from_secs(30)).unwrap();
    }
    assert_eq!(chunks.blocking_recv().unwrap().unwrap(), 1);
    assert_eq!(chunks.blocking_recv().unwrap().unwrap(), 2);
    let error = chunks.blocking_recv().unwrap().unwrap_err();
    assert_eq!(error.status, Status::IO);
    assert!(chunks.blocking_recv().is_none());
    runtime.block_on(task).unwrap();
}

/// A consumer that checked the signal just before the cancel must not read the closed channel as
/// the end of the stream.
#[test]
fn prefetch_cancel_during_a_fetch_is_not_end_of_stream() {
    let runtime = new_runtime().unwrap();
    for fetched in [false, true] {
        let cancel = CancelSignal::new();
        let signal = cancel.clone();
        let source = Source(move || {
            signal.signal();
            async move {
                if !fetched {
                    pending::<()>().await;
                }
                Ok(Some(1))
            }
        });
        let (mut chunks, task) = spawn_prefetch(&runtime, cancel, source);
        let chunk = chunks.blocking_recv().unwrap();
        assert!(fetched || chunk.unwrap_err().status == Status::Cancelled);
        runtime.block_on(task).unwrap();
    }
}

#[test]
fn prefetch_stops_when_the_receiver_is_dropped() {
    let runtime = new_runtime().unwrap();
    let (fetching, fetches) = mpsc::channel();
    let source = Source(move || {
        fetching.send(()).unwrap();
        ready(Ok(Some(1)))
    });
    let (chunks, task) = spawn_prefetch(&runtime, CancelSignal::new(), source);
    drop(chunks);
    runtime.block_on(task).unwrap();
    // At most the chunk whose send failed plus the one in flight.
    assert!(fetches.try_iter().count() <= 2);
}
