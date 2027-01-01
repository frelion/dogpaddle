//! Pure-Rust `pgoutput` protocol decoding and `LogicalPlan` mutation mapping.

mod journal;
mod manifest;
mod mapper;
mod pgoutput;

pub use journal::{
    CHUNK_MAGIC, Crc32Hasher, FRAME_MAGIC, JOURNAL_VERSION, JournalFrame, JournalTxChunk,
    JournalTxRecord, JournalWireError, SEGMENT_MAGIC, SegmentHeader, crc32,
};
pub use manifest::{JournalManifest, MANIFEST_MAGIC, SegmentMeta};
pub use mapper::{DecodedPlanDml, MappedSourceRelation, RelationCache, decode_plan_dml};
pub use pgoutput::{
    OldTupleKind, PgOutputError, PgOutputHeader, PgOutputMessage, RelationColumn, RelationMsg,
    TupleField, decode_pgoutput, peek_pgoutput_header,
};
