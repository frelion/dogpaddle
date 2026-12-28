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
pub use supervisor::dogpaddle_supervisor_main;
