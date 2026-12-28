//! Extension metadata catalog (`dogpaddle.views`, `dogpaddle.view_sources`),
//! direct-write protection triggers, Event Trigger DDL invalidation fuse, and
//! repository implementations for `dogpaddle-core` ports.

mod repo;
mod schema;

pub use repo::{
    PgCatalogRepo, create_streaming_table, load_view_record, request_drop_view,
    request_refresh_view,
};
pub use schema::{quote_ident, quote_qualified};
