//! Catalog schema, shared publication sync, DDL guards, Event Trigger fuse, and SPI repository.

mod publication;
mod repo;
mod schema;

pub use repo::{
    PgCatalogRepo, create_streaming_table, load_view_record, request_drop_view,
    request_refresh_view, wait_for_sync_view,
};
pub use crate::kernel::{quote_ident, quote_qualified};
