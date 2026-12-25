//! Lets the C++ validation suite check that ASan sees what Rust code does to memory. A cfg rather
//! than a feature, which `--all-features` would enable.

/// Write past the end of a buffer that `adbc-validation/asan_canary.cc` allocated.
///
/// # Safety
///
/// Never sound: ASan must end the process at the write.
#[unsafe(no_mangle)]
#[allow(unsafe_code, unreachable_pub)]
pub unsafe extern "C" fn spanner_adbc_asan_canary(ptr: *mut u8, len: usize) {
    // Volatile, so that the unread store isn't optimized away.
    unsafe { ptr.add(len).write_volatile(0) };
}
