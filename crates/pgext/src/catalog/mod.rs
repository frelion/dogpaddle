//! Catalog schema, shared publication sync, DDL guards, Event Trigger fuse, and SPI repository.

mod ops;
mod publication;
mod repo;
mod schema;
mod sync;

pub use crate::kernel::{quote_ident, quote_qualified};
pub use ops::{
    create_streaming_table, is_source_ddl_compatible, request_drop_view, request_pause_view,
    request_refresh_view, request_resume_view,
};
pub use repo::{PgCatalogRepo, load_view_record};
pub use sync::wait_for_sync_view;
