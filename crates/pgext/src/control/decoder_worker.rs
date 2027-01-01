//! Dynamic shared Decoder BGW composition root calling
//! `dogpaddle_core::protocol::run_decoder_session`.
//!
//! One Decoder BGW runs per database whenever at least one streaming table is
//! active, decoding `pgoutput` once into the local segmented Change Journal and
//! immediately advancing PG's `confirmed_flush_lsn`.

use std::time::Duration;

use dogpaddle_core::ports::SupervisorCatalog;
use dogpaddle_core::protocol::{DecoderObserver, DecoderOutcome, Lsn, run_decoder_session};
use pgrx::bgworkers::BackgroundWorker;
use pgrx::prelude::*;

use crate::catalog::PgCatalogRepo;
use crate::journal::FsJournalWriter;
use crate::kernel::config::configured_journal_segment_bytes;
use crate::kernel::latch::{process_procsignal_barrier, process_sighup_if_received};
use crate::kernel::repl::LibpqWalFactory;
use crate::kernel::shmem;

use super::init_bgw_worker;
use super::storage::FsStateStore;

struct DecoderPidGuard(i32);

impl DecoderPidGuard {
    fn register() -> Self {
        let pid = std::process::id() as i32;
        shmem::set_decoder_pid(pid);
        Self(pid)
    }
}

impl Drop for DecoderPidGuard {
    fn drop(&mut self) {
        shmem::clear_decoder_pid(self.0);
    }
}

struct PgDecoderObserver;

impl DecoderObserver for PgDecoderObserver {
    fn should_shutdown(&self) -> bool {
        BackgroundWorker::sigterm_received()
    }

    fn poll_signals(&self) {
        process_sighup_if_received();
        process_procsignal_barrier();
    }

    fn wait_timeout_ms(&self) -> i64 {
        100
    }

    fn query_slot_exists(&self, slot_name: &str) -> Result<bool, String> {
        Ok(PgCatalogRepo
            .query_slot_confirmed_flush(slot_name)?
            .is_some())
    }

    fn on_safe_lsn(&self, lsn: Lsn) {
        shmem::record_decoder_safe_lsn(lsn.0);
    }

    fn log(&self, msg: &str) {
        pgrx::log!("{msg}");
    }

    fn warn(&self, msg: &str) {
        pgrx::warning!("{msg}");
    }
}

/// Entry point for the single shared Decoder Background Worker.
#[pg_guard]
#[unsafe(no_mangle)]
pub extern "C-unwind" fn dogpaddle_decoder_main(_arg: pg_sys::Datum) {
    let Some((_dbname, conn_infos)) = init_bgw_worker("decoder BGW") else {
        return;
    };
    let _pid_guard = DecoderPidGuard::register();

    if conn_infos.wal_level != "logical" {
        pgrx::warning!(
            "dogpaddle[decoder]: wal_level is '{}', requires 'logical'",
            conn_infos.wal_level
        );
        return;
    }

    let wal_factory = LibpqWalFactory {
        repl_conninfo: conn_infos.repl_conninfo.clone(),
    };
    let store = FsStateStore::for_db(
        &conn_infos.data_directory,
        conn_infos.db_oid,
        conn_infos.use_legacy_storage,
    );
    let mut journal =
        match FsJournalWriter::open(store.journal_dir(), configured_journal_segment_bytes()) {
            Ok(j) => j,
            Err(err) => {
                pgrx::warning!("dogpaddle[decoder]: failed to open local journal: {err}");
                return;
            }
        };
    let observer = PgDecoderObserver;

    while !BackgroundWorker::sigterm_received() {
        journal.set_segment_bytes(configured_journal_segment_bytes());
        match run_decoder_session(
            &wal_factory,
            &mut journal,
            &observer,
            &conn_infos.shared_slot_name,
        ) {
            Ok(DecoderOutcome::Shutdown) => {
                pgrx::log!("dogpaddle[decoder]: shutting down cleanly on SIGTERM");
                return;
            }
            Ok(DecoderOutcome::Reconnect) => {
                pgrx::log!("dogpaddle[decoder]: replication stream ended, reconnecting");
                if !BackgroundWorker::wait_latch(Some(Duration::from_millis(200))) {
                    return;
                }
            }
            Err(err) => {
                pgrx::warning!("dogpaddle[decoder]: session error (retrying): {err}");
                if !BackgroundWorker::wait_latch(Some(Duration::from_millis(500))) {
                    return;
                }
            }
        }
    }
}
