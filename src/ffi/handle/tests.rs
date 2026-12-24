use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::channel;

use super::*;
use crate::ffi::test_support::null;
use adbc_core::options::OptionDatabase;

/// A handle over a plain counter, so these tests need no driver state.
struct Counter {
    private_data: *mut c_void,
}

impl FfiHandle for Counter {
    type State = u32;
    const KIND: &'static str = "statement";

    fn private_data(handle: *mut Self) -> *mut *mut c_void {
        unsafe { &raw mut (*handle).private_data }
    }
}

impl Counter {
    fn empty() -> Self {
        Self {
            private_data: null(),
        }
    }

    fn new() -> Self {
        let mut handle = Self::empty();
        assert_eq!(
            unsafe { new_handle(&raw mut handle, null()) },
            ADBC_STATUS_OK
        );
        handle
    }

    fn with_cancel(cancel: impl CancelHandle + 'static) -> Self {
        let mut handle = Self::new();
        let object = unsafe { object(&raw mut handle) }.unwrap();
        object.install_cancel_handle(Box::new(cancel));
        handle
    }
}

impl Drop for Counter {
    fn drop(&mut self) {
        unsafe { release_handle(self, null()) };
    }
}

/// A cancel handle that records whether it fired.
struct RecordingCancel(Arc<AtomicBool>);

impl CancelHandle for RecordingCancel {
    fn try_cancel(&self) -> Result<()> {
        self.0.store(true, Ordering::SeqCst);
        Ok(())
    }
}

#[test]
fn pending_options_keep_their_order_and_collapse_repeats() {
    use crate::ffi::options::OptionTarget;

    let mut state = crate::ffi::database::State::default();
    let set = [
        (OptionDatabase::Uri, "first"),
        (OptionDatabase::Other("x".into()), "y"),
        (OptionDatabase::Uri, "second"),
    ];
    for (key, value) in set {
        state.set(key, value.into()).unwrap();
    }

    let entries = state.pending("database").unwrap();
    assert_eq!(entries.len(), 2);
    assert_eq!(entries[0].0, OptionDatabase::Other("x".into()));
    assert_eq!(entries[1].0, OptionDatabase::Uri);
    assert!(
        matches!(&entries[1].1, OptionValue::String(value) if value == "second"),
        "the later write must win"
    );
}

#[test]
fn a_pending_object_is_not_ready() {
    let mut staged: Staged<OptionDatabase, u8> = Staged::default();
    let error = staged.ready("database").unwrap_err();
    assert_eq!(error.status, Status::InvalidState);

    staged = Staged::Ready(3);
    assert_eq!(*staged.ready("database").unwrap(), 3);
}

#[test]
fn a_panicking_call_poisons_only_that_object() {
    let mut first = Counter::new();
    let mut second = Counter::new();

    let status = unsafe { with_state(&raw mut first, null(), |_| panic!("inside the driver")) };
    assert_eq!(status, AdbcStatusCode::from(Status::Internal));

    let status = unsafe {
        with_state(&raw mut first, null(), |state| {
            *state = 1;
            Ok(())
        })
    };
    assert_eq!(status, AdbcStatusCode::from(Status::Internal));

    // Another object is unaffected.
    let status = unsafe {
        with_state(&raw mut second, null(), |state| {
            *state = 1;
            Ok(())
        })
    };
    assert_eq!(status, ADBC_STATUS_OK);
}

#[test]
fn a_panicking_call_also_poisons_borrowed_handles() {
    let mut connection = Counter::new();
    let mut database = Counter::new();
    let borrowed = &raw mut database;

    let status = unsafe {
        with_state(&raw mut connection, null(), |state| {
            let borrowed = object(borrowed)?;
            let mut borrowed = borrowed.lock()?;
            *state = 1;
            *borrowed = 1;
            panic!("panic while initializing from a borrowed database");
        })
    };
    assert_eq!(status, AdbcStatusCode::from(Status::Internal));

    for (handle, kind) in [
        (&raw mut connection, "connection"),
        (&raw mut database, "database"),
    ] {
        let mut called = false;
        let status = unsafe {
            with_state(handle, null(), |_| {
                called = true;
                Ok(())
            })
        };
        assert_eq!(status, AdbcStatusCode::from(Status::Internal), "{kind}");
        assert!(!called, "must not reuse the poisoned {kind}");
        assert_eq!(unsafe { release_handle(handle, null()) }, ADBC_STATUS_OK);
        assert!(unsafe { *Counter::private_data(handle) }.is_null());
    }
}

#[test]
fn an_object_refused_by_a_populated_handle_is_dropped() {
    let refused = Arc::new(AtomicBool::new(false));
    let object = Exported::new(0);
    object.install_cancel_handle(Box::new(RecordingCancel(refused.clone())));

    let mut handle = Counter::new();
    let error = unsafe { populate(&raw mut handle, object) }.unwrap_err();
    assert_eq!(error.status, Status::InvalidState);
    assert_eq!(Arc::strong_count(&refused), 1, "leaked");
}

/// A call that a `Release` overlaps keeps a live object, which goes away when the call returns.
#[test]
fn a_release_during_a_call_leaves_the_object_to_that_call() {
    let cancelled = Arc::new(AtomicBool::new(false));
    // The object owns the only other reference to `cancelled`.
    let mut handle = Counter::with_cancel(RecordingCancel(cancelled.clone()));
    let (started_sender, started_receiver) = channel::<()>();
    let (resume_sender, resume_receiver) = channel::<()>();

    let address = (&raw mut handle) as usize;
    let worker = std::thread::spawn(move || unsafe {
        with_state(address as *mut Counter, null(), |state| {
            started_sender.send(()).expect("test channel");
            resume_receiver.recv().expect("test channel");
            *state = 1;
            Ok(())
        })
    });
    started_receiver.recv().unwrap();

    assert_eq!(
        unsafe { release_handle(&raw mut handle, null()) },
        ADBC_STATUS_OK
    );
    assert!(handle.private_data.is_null());
    assert_eq!(Arc::strong_count(&cancelled), 2, "freed during the call");

    resume_sender.send(()).unwrap();
    assert_eq!(worker.join().unwrap(), ADBC_STATUS_OK);
    assert_eq!(Arc::strong_count(&cancelled), 1, "leaked after the call");
}

/// adbc.h lets `Cancel` and the option getters overlap any other call, including `Release`.
#[test]
fn calls_racing_a_release_find_a_live_object_or_none() {
    const ROUNDS: usize = if cfg!(miri) { 100 } else { 20_000 };

    let mut handle = Counter::empty();
    let address = (&raw mut handle) as usize;
    let done = AtomicBool::new(false);
    let recycled = std::thread::scope(|scope| {
        scope.spawn(|| {
            while !done.load(Ordering::Relaxed) {
                unsafe { cancel(address as *mut Counter, null()) };
            }
        });
        scope.spawn(|| {
            while !done.load(Ordering::Relaxed) {
                unsafe {
                    with_state(address as *mut Counter, null(), |state| {
                        *state += 1;
                        Ok(())
                    })
                };
            }
        });
        let handle = address as *mut Counter;
        let recycled = (0..ROUNDS).all(|_| unsafe {
            new_handle(handle, null()) == ADBC_STATUS_OK
                && release_handle(handle, null()) == ADBC_STATUS_OK
        });
        done.store(true, Ordering::Relaxed);
        recycled
    });
    assert!(recycled);
}

#[test]
fn returning_an_error_does_not_poison() {
    let mut handle = Counter::new();
    let status = unsafe {
        with_state(&raw mut handle, null(), |_| {
            Err(Error::with_message_and_status("nope", Status::NotFound))
        })
    };
    assert_eq!(status, AdbcStatusCode::from(Status::NotFound));

    let status = unsafe {
        with_state(&raw mut handle, null(), |state| {
            *state = 5;
            Ok(())
        })
    };
    assert_eq!(status, ADBC_STATUS_OK);
}

#[test]
fn dispatching_on_a_released_handle_is_an_invalid_state() {
    let mut handle = Counter::new();
    assert_eq!(
        unsafe { release_handle(&raw mut handle, null()) },
        ADBC_STATUS_OK
    );
    assert!(handle.private_data.is_null());
    assert_eq!(
        unsafe { release_handle(&raw mut handle, null()) },
        AdbcStatusCode::from(Status::InvalidState)
    );
    assert_eq!(
        unsafe { with_state(&raw mut handle, null(), |_| Ok(())) },
        AdbcStatusCode::from(Status::InvalidState)
    );
}

/// The main `Cancel` use case in adbc.h: one thread blocks in a call while another cancels it.
#[test]
fn cancel_does_not_wait_for_a_held_dispatch_turn() {
    let cancelled = Arc::new(AtomicBool::new(false));
    let mut handle = Counter::with_cancel(RecordingCancel(cancelled.clone()));
    let (hold_sender, hold_receiver) = channel::<()>();
    let (started_sender, started_receiver) = channel::<()>();

    let address = (&raw mut handle) as usize;
    let worker = std::thread::spawn(move || unsafe {
        with_state(address as *mut Counter, null(), |_| {
            started_sender.send(()).expect("test channel");
            hold_receiver.recv().expect("test channel");
            Ok(())
        })
    });
    started_receiver.recv().unwrap();

    // The state lock is held; cancel must not wait for it.
    let status = unsafe { cancel(&raw mut handle, null()) };
    assert_eq!(status, ADBC_STATUS_OK);
    assert!(cancelled.load(Ordering::SeqCst));

    hold_sender.send(()).unwrap();
    assert_eq!(worker.join().unwrap(), ADBC_STATUS_OK);
}

#[test]
fn concurrent_dispatches_serialize_instead_of_racing() {
    const THREADS: usize = 8;
    const CALLS: u32 = 100;

    let mut handle = Counter::new();
    let address = (&raw mut handle) as usize;
    let workers: Vec<_> = (0..THREADS)
        .map(|_| {
            std::thread::spawn(move || {
                for _ in 0..CALLS {
                    let status = unsafe {
                        with_state(address as *mut Counter, null(), |state| {
                            *state += 1;
                            Ok(())
                        })
                    };
                    assert_eq!(status, ADBC_STATUS_OK);
                }
            })
        })
        .collect();
    for worker in workers {
        worker.join().unwrap();
    }

    let total = *unsafe { object(&raw mut handle) }.unwrap().lock().unwrap();
    assert_eq!(total, u32::try_from(THREADS).unwrap() * CALLS);
}

#[test]
fn cancel_still_works_after_a_panic_poisoned_the_object() {
    let cancelled = Arc::new(AtomicBool::new(false));
    let mut handle = Counter::with_cancel(RecordingCancel(cancelled.clone()));
    let status = unsafe { with_state(&raw mut handle, null(), |_| panic!("inside the driver")) };
    assert_eq!(status, AdbcStatusCode::from(Status::Internal));

    let status = unsafe { cancel(&raw mut handle, null()) };
    assert_eq!(status, ADBC_STATUS_OK);
    assert!(cancelled.load(Ordering::SeqCst));
}

#[test]
fn cancel_without_an_installed_handle_is_an_invalid_state() {
    assert_eq!(
        unsafe { cancel::<Counter>(null(), null()) },
        AdbcStatusCode::from(Status::InvalidState)
    );
    let mut empty = Counter::empty();
    assert_eq!(
        unsafe { cancel(&raw mut empty, null()) },
        AdbcStatusCode::from(Status::InvalidState)
    );
    // A live object whose `Init` has not installed a handle yet.
    let mut handle = Counter::new();
    assert_eq!(
        unsafe { cancel(&raw mut handle, null()) },
        AdbcStatusCode::from(Status::InvalidState)
    );
}

/// A Python worker forked while another thread was connecting hung on the database's lock.
#[cfg(unix)]
#[test]
fn a_forked_child_ignores_what_the_parents_threads_hold() {
    /// Fails a child that drops its copy of the parent's state.
    struct State(u32);
    impl Drop for State {
        fn drop(&mut self) {
            if std::process::id() != self.0 {
                unsafe { libc::_exit(1) };
            }
        }
    }
    struct Handle(*mut c_void);
    impl FfiHandle for Handle {
        type State = State;
        const KIND: &'static str = "database";

        fn private_data(handle: *mut Self) -> *mut *mut c_void {
            unsafe { &raw mut (*handle).0 }
        }
    }

    let mut handle = Handle(null());
    let exported = Exported::new(State(std::process::id()));
    unsafe { populate(&raw mut handle, exported) }.unwrap();
    let object = unsafe { object(&raw mut handle) }.unwrap();
    let state = object.lock().unwrap();
    for during_a_lookup in [false, true] {
        let slot = during_a_lookup.then(|| unsafe { Slot::lock(&raw mut handle) });
        let child = unsafe { libc::fork() };
        if child == 0 {
            unsafe {
                // Ends a child that hangs.
                libc::alarm(60);
                let refused = with_state(&raw mut handle, null(), |_| Ok(()))
                    == AdbcStatusCode::from(Status::InvalidState);
                let released = release_handle(&raw mut handle, null()) == ADBC_STATUS_OK;
                let empty = require_empty(&raw mut handle).is_ok();
                libc::_exit(if refused && released && empty { 0 } else { 2 });
            }
        }
        let mut status = 0;
        assert_eq!(unsafe { libc::waitpid(child, &raw mut status, 0) }, child);
        assert_eq!(status, 0, "during a lookup: {during_a_lookup}");
        drop(slot);
    }
    drop(state);
    unsafe { release_handle(&raw mut handle, null()) };
}
