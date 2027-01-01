//! Safe SQL frontend (ZERO `unsafe`): validates and lowers the owned
//! [`crate::kernel::pg_ast::PgQuery`] tree into a pure-Rust [`LogicalPlan`].

mod catalog_meta;
mod lower;
mod lower_expr;
mod lower_helpers;
mod lower_ops;
mod lower_topk;
mod lower_win_plan;
mod lower_window;
mod scope;
mod validate;

pub(crate) use catalog_meta::{
    RawTableCol, RelationMeta, load_raw_table_columns, load_relation_meta,
};

use dogpaddle_core::plan::LogicalPlan;

use crate::kernel::pg_ast::parse_and_extract_query;

/// Parse, analyze, rewrite, validate fail-closed, and lower a SQL `SELECT`
/// query into a pure-Rust [`LogicalPlan`].
pub fn compile_sql_to_plan(query_sql: &str) -> Result<LogicalPlan, String> {
    let pg_query = parse_and_extract_query(query_sql)?;
    let plan = lower::lower_root_query(&pg_query)?;
    if plan.sources.is_empty() {
        return Err("streaming table query must reference at least one source table".to_string());
    }
    Ok(plan)
}
