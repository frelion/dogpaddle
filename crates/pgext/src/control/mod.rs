//! Control-plane composition root wiring PostgreSQL kernel adapters into
//! `dogpaddle-core` state machines (`Supervisor` + dynamic `View Worker`).

mod storage;
mod supervisor;
mod view_worker;

pub use supervisor::dogpaddle_supervisor_main;
pub use view_worker::dogpaddle_view_worker_main;
