//! Background worker composition roots (Supervisor, Shared Decoder, View Worker)
//! and filesystem storage.

mod decoder_worker;
mod storage;
mod supervisor;
mod view_worker;

pub use decoder_worker::dogpaddle_decoder_main;
pub use supervisor::dogpaddle_supervisor_main;
pub use view_worker::dogpaddle_view_worker_main;
