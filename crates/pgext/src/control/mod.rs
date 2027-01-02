//! Background worker composition roots (Supervisor, Shared Decoder,
//! Resident Pool Worker, One-Shot Bootstrap Worker) and filesystem storage.

mod bootstrap_worker;
mod decoder_worker;
mod pool_worker;
mod storage;
mod supervisor;

pub use bootstrap_worker::dogpaddle_bootstrap_worker_main;
pub use decoder_worker::dogpaddle_decoder_main;
pub use pool_worker::dogpaddle_pool_worker_main;
pub use storage::journal_dir_for;
pub use supervisor::{dogpaddle_launcher_main, dogpaddle_supervisor_main};

use dogpaddle_core::protocol::{SessionConfig, SessionObserver};
use pgrx::bgworkers::{BackgroundWorker, SignalWakeFlags};

use crate::kernel::config::{configured_database, snapshot_session_config};
use crate::kernel::latch::{process_procsignal_barrier, process_sighup_if_received};
use crate::kernel::shmem;
use crate::kernel::spi_tx::{LocalConnInfos, query_local_conninfos};

pub(super) struct PgSessionObserver;

impl SessionObserver for PgSessionObserver {
    fn should_shutdown(&self) -> bool {
        BackgroundWorker::sigterm_received()
    }

    fn poll_signals(&self) {
        process_sighup_if_received();
        process_procsignal_barrier();
    }

    fn config(&self) -> SessionConfig {
        snapshot_session_config()
    }

    fn catalog_epoch(&self) -> u64 {
        shmem::catalog_epoch()
    }

    fn on_bootstrap_progress(&self, view_id: i64, phase: &str, rows_done: u64) {
        shmem::update_bootstrap_progress(view_id, phase, rows_done);
    }

    fn process_rss_bytes(&self) -> Option<u64> {
        crate::kernel::process_rss_bytes()
    }

    fn trim_heap(&self) {
        crate::kernel::trim_heap();
    }

    fn coalesce_wait(&self, ms: u64) {
        crate::kernel::latch::wait_latch_timeout(ms as i64);
    }

    fn log(&self, msg: &str) {
        pgrx::log!("{msg}");
    }

    fn warn(&self, msg: &str) {
        pgrx::warning!("{msg}");
    }
}

pub(super) fn init_bgw_worker(label: &str) -> Option<(String, LocalConnInfos)> {
    BackgroundWorker::attach_signal_handlers(SignalWakeFlags::SIGHUP | SignalWakeFlags::SIGTERM);
    let dbname = configured_database();
    BackgroundWorker::connect_worker_to_spi(Some(&dbname), None);
    let pid = std::process::id() as i32;
    pgrx::log!("dogpaddle: {label} started (pid={pid}, database={dbname})");
    if let Err(err) = crate::kernel::session::SessionContract::pin_bgw_spi() {
        pgrx::warning!("dogpaddle[{label}]: failed to enforce session contract: {err}");
        return None;
    }
    match query_local_conninfos(&dbname) {
        Ok(info) => Some((dbname, info)),
        Err(err) => {
            pgrx::warning!("dogpaddle[{label}]: failed to query local PG settings: {err}");
            None
        }
    }
}
