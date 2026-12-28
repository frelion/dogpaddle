//! Pure-Rust Sans-I/O synchronization, decoding, recovery, and supervision state machines.

pub mod decoder;
mod lsn;
pub mod session;
pub mod supervisor;

pub use decoder::{DecoderObserver, DecoderOutcome, run_decoder_session};
pub use lsn::{Lsn, LsnWatermark};
pub use session::{SessionConfig, SessionDeps, SessionObserver, SessionOutcome, run_view_session};
pub use supervisor::{SupervisorDeps, SupervisorObserver, reconcile_once};
