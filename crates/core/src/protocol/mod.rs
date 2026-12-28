//! Pure-Rust synchronization, recovery, and supervision protocols (Sans-I/O
//! state machines driven over `crate::ports`).

mod lsn;
mod session;
mod supervisor;

pub use lsn::{Lsn, LsnWatermark};
pub use session::{
    SessionConfig, SessionDeps, SessionOutcome, SessionObserver, run_view_session,
};
pub use supervisor::{SupervisorDeps, SupervisorObserver, reconcile_once};
