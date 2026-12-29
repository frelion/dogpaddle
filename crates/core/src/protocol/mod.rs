//! Pure-Rust Sans-I/O decoding, bootstrap, sharded pool worker, and supervision state machines.

pub mod bootstrap;
pub mod decoder;
pub mod pool_worker;
pub mod supervisor;

pub use bootstrap::{BootstrapDeps, run_bootstrap_view};
pub use crate::types::{Lsn, LsnWatermark};
pub use decoder::{DecoderObserver, DecoderOutcome, run_decoder_session};
pub use pool_worker::{PoolWorkerDeps, SessionConfig, SessionObserver, run_pool_worker};
pub use supervisor::{ResyncBackoffState, SupervisorDeps, SupervisorObserver, reconcile_once};
