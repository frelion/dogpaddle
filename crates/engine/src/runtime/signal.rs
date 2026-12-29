//! POSIX signal-masking cage for spawning isolated DBSP worker threads.
//!
//! This is the **only** module in `dogpaddle-engine` containing `unsafe`.
//! Blocking all signals on the caller thread around `thread::spawn` ensures
//! the DBSP thread (and every storage/worker thread it spawns) inherits a full
//! signal mask and never intercepts PostgreSQL's `SIGTERM`/`SIGHUP`/`SIGUSR1`.

use std::thread::{self, JoinHandle};

use super::EngineError;

#[cfg(unix)]
pub(super) fn spawn_with_signals_blocked<F>(name: &str, f: F) -> Result<JoinHandle<()>, EngineError>
where
    F: FnOnce() + Send + 'static,
{
    struct SigMaskGuard {
        old_mask: libc::sigset_t,
    }

    impl Drop for SigMaskGuard {
        fn drop(&mut self) {
            // SAFETY: `old_mask` was initialized by `pthread_sigmask` below and is
            // restored on the exact same thread before returning from spawn.
            unsafe {
                let _ = libc::pthread_sigmask(
                    libc::SIG_SETMASK,
                    &self.old_mask,
                    std::ptr::null_mut(),
                );
            }
        }
    }

    // SAFETY: `full_mask` and `old_mask` are valid stack allocations passed to
    // `sigfillset` and `pthread_sigmask`; `old_mask` is only assumed initialized
    // after `pthread_sigmask` returns `0`.
    let _guard = unsafe {
        let mut full_mask = std::mem::MaybeUninit::<libc::sigset_t>::uninit();
        let mut old_mask = std::mem::MaybeUninit::<libc::sigset_t>::uninit();
        if libc::sigfillset(full_mask.as_mut_ptr()) != 0 {
            return Err(EngineError::SignalMask(
                std::io::Error::last_os_error().raw_os_error().unwrap_or(0),
            ));
        }
        let rc = libc::pthread_sigmask(
            libc::SIG_BLOCK,
            full_mask.as_ptr(),
            old_mask.as_mut_ptr(),
        );
        if rc != 0 {
            return Err(EngineError::SignalMask(rc));
        }
        SigMaskGuard {
            old_mask: old_mask.assume_init(),
        }
    };

    Ok(thread::Builder::new().name(name.to_string()).spawn(f)?)
}

#[cfg(not(unix))]
pub(super) fn spawn_with_signals_blocked<F>(name: &str, f: F) -> Result<JoinHandle<()>, EngineError>
where
    F: FnOnce() + Send + 'static,
{
    Ok(thread::Builder::new().name(name.to_string()).spawn(f)?)
}

/// Ask glibc to release free arena pages back to the OS after a large bulk step.
#[cfg(all(unix, target_env = "gnu"))]
pub(super) fn trim_heap_memory() {
    unsafe extern "C" {
        fn malloc_trim(pad: libc::size_t) -> libc::c_int;
    }
    // SAFETY: `malloc_trim(0)` is a thread-safe glibc hint with no pointer arguments.
    unsafe {
        // Return value is advisory (1 if pages were released, 0 otherwise).
        let _ = malloc_trim(0);
    }
}

#[cfg(not(all(unix, target_env = "gnu")))]
pub(super) fn trim_heap_memory() {}
