use std::ffi::c_void;
use std::mem::offset_of;
use std::sync::atomic::AtomicBool;
use std::sync::mpsc::channel;
use std::time::Duration;

use super::super::abi::{ADBC_STATUS_INTERNAL, ADBC_STATUS_NOT_FOUND};
use super::*;
use crate::ffi::test_support::{Refusal, call, checked, null};

/// A handle over a plain counter, so these tests need no driver state.
struct Counter {
    private_data: *mut c_void,
}

impl FfiHandle for Counter {
    type State = u32;
    const KIND: &'static str = "counter";
    const PRIVATE_DATA: usize = offset_of!(Self, private_data);
}

impl Drop for Counter {
    fn drop(&mut self) {
        unsafe { release_handle(self, null()) };
    }
}

/// An object with a cancel handle that sets the flag. It owns the only other reference to that.
fn counter() -> (Exported<Counter>, Arc<AtomicBool>) {
    struct Flag(Arc<AtomicBool>);
    impl CancelHandle for Flag {
        fn try_cancel(&self) -> Result<()> {
            self.0.store(true, Ordering::Relaxed);
            Ok(())
        }
    }
    let cancelled = Arc::new(AtomicBool::new(false));
    let object = Exported::new(0);
    object.install_cancel_handle(Box::new(Flag(cancelled.clone())));
    (object, cancelled)
}

fn handle() -> (Counter, Arc<AtomicBool>) {
    let (object, cancelled) = counter();
    let private_data = null();
    let mut handle = Counter { private_data };
    unsafe { populate(&raw mut handle, object) }.unwrap();
    (handle, cancelled)
}

fn run(
    handle: *mut Counter,
    f: impl FnOnce(&mut u32) -> Result<()>,
) -> std::result::Result<(), Refusal> {
    checked(|error| unsafe { with_state(handle, error, f) })
}

/// `AdbcConnectionInit` holds the lock of its database, too.
#[test]
fn a_panic_makes_the_objects_of_its_call_unusable() {
    let [(mut first, cancelled), (mut borrowed, _), (mut other, _)] = [(); 3].map(|()| handle());
    let (first, borrowed) = (&raw mut first, &raw mut borrowed);
    let panicked = run(first, |_| {
        let borrowed = unsafe { object(borrowed) }?;
        let _state = borrowed.lock()?;
        panic!("while connecting")
    });
    assert_eq!(panicked.unwrap_err().0, ADBC_STATUS_INTERNAL);
    let unusable = "counter is unusable after an earlier panic in the driver".to_owned();
    for handle in [first, borrowed] {
        let refused = run(handle, |_| panic!("not called"));
        assert_eq!(refused, Err((ADBC_STATUS_INTERNAL, unusable.clone())));
    }
    call!(cancel, first).unwrap();
    assert!(cancelled.load(Ordering::Relaxed));

    // An error does no harm.
    let failed = run(&raw mut other, |_| Err(crate::error::not_found("failed")));
    assert_eq!(failed, Err((ADBC_STATUS_NOT_FOUND, "failed".to_owned())));
    run(&raw mut other, |_| Ok(())).unwrap();
}

#[test]
fn a_populated_handle_refuses_another_object_without_a_leak() {
    let (mut handle, kept) = handle();
    let (object, refused) = counter();
    let error = unsafe { populate(&raw mut handle, object) }.unwrap_err();
    assert_eq!(error.status, Status::InvalidState);
    assert_eq!([&kept, &refused].map(Arc::strong_count), [2, 1]);
}

/// adbc.h lets `Cancel` interrupt a call of another thread, and calls overlap a `Release`.
#[test]
fn a_running_call_can_be_cancelled_and_keeps_its_object() {
    let (mut handle, cancelled) = handle();
    let handle = &raw mut handle;
    let address = handle as usize;
    let (started, running) = channel();
    let (finish, finished) = channel();
    std::thread::scope(|scope| {
        let call = scope.spawn(move || {
            run(address as *mut Counter, |state| {
                started.send(()).unwrap();
                // Fails a cancel that waits for this call.
                finished.recv_timeout(Duration::from_secs(60)).unwrap();
                *state += 1;
                Ok(())
            })
        });
        running.recv().unwrap();
        call!(cancel, handle).unwrap();
        assert!(cancelled.load(Ordering::Relaxed));
        call!(release_handle, handle).unwrap();
        assert!(unsafe { (*handle).private_data }.is_null());
        assert_eq!(Arc::strong_count(&cancelled), 2, "freed during the call");
        finish.send(()).unwrap();
        call.join().unwrap().unwrap();
    });
    assert_eq!(Arc::strong_count(&cancelled), 1, "leaked");
}

#[test]
fn calls_racing_a_release_find_a_live_object_or_none() {
    const ROUNDS: usize = if cfg!(miri) { 100 } else { 20_000 };

    let mut handle = Counter {
        private_data: null(),
    };
    let address = (&raw mut handle) as usize;
    let done = AtomicBool::new(false);
    let recycled = std::thread::scope(|scope| {
        let repeat = |call: fn(*mut Counter)| {
            let done = &done;
            scope.spawn(move || {
                while !done.load(Ordering::Relaxed) {
                    call(address as *mut Counter);
                }
            });
        };
        repeat(|handle| {
            unsafe { cancel(handle, null()) };
        });
        repeat(|handle| {
            unsafe {
                with_state(handle, null(), |state| {
                    *state += 1;
                    Ok(())
                })
            };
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

/// A Python worker forked while another thread was connecting hung on the database's lock.
#[cfg(unix)]
#[test]
fn a_forked_child_ignores_what_the_parents_threads_hold() {
    use super::super::abi::ADBC_STATUS_INVALID_STATE;

    /// Fails a child that drops its copy of the parent's state.
    struct State(u32);
    impl Drop for State {
        fn drop(&mut self) {
            if std::process::id() != self.0 {
                unsafe { libc::_exit(1) };
            }
        }
    }
    struct Handle {
        private_data: *mut c_void,
    }
    impl FfiHandle for Handle {
        type State = State;
        const KIND: &'static str = "database";
        const PRIVATE_DATA: usize = offset_of!(Self, private_data);
    }

    let mut handle = Handle {
        private_data: null(),
    };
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
                let status = with_state(&raw mut handle, null(), |_| Ok(()));
                let refused = status == ADBC_STATUS_INVALID_STATE;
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
