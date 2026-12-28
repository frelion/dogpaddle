//! Pure-Rust `pgoutput` protocol decoding and `LogicalPlan` mutation mapping.

mod mapper;
mod pgoutput;

pub use mapper::{DecodedPlanDml, MappedSourceRelation, decode_plan_dml};
pub use pgoutput::{
    OldTupleKind, PgOutputError, PgOutputMessage, RelationColumn, RelationMsg, TupleField,
    decode_pgoutput,
};
