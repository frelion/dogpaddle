//! Fail-closed semantic allowlist validation over safe `PgQuery` AST nodes.

use dogpaddle_core::plan::AggFunc;
use dogpaddle_core::types::PgType;

use crate::kernel::pg_ast::{
    C_COLLATION_OID, POSIX_COLLATION_OID, PROVOLATILE_IMMUTABLE, PgAggInfo, PgFuncInfo, PgOpInfo,
    PgQuery,
};

use super::catalog_meta::{RelationMeta, pg_oid_to_type};

/// Reject unsupported PostgreSQL query clauses fail-closed.
pub(super) fn validate_query_flags(q: &PgQuery) -> Result<(), String> {
    if !q.is_select {
        return Err("only SELECT queries are supported for streaming tables".to_string());
    }
    if q.has_window_funcs {
        return Err("window functions (OVER) are not supported".to_string());
    }
    if q.has_target_srfs {
        return Err("set-returning functions in SELECT list are not supported".to_string());
    }
    if q.has_sub_links {
        return Err(
            "subqueries (SubLinks / EXISTS / IN subquery / scalar subquery) are not supported"
                .to_string(),
        );
    }
    if q.has_distinct_on {
        return Err("SELECT DISTINCT ON is not supported (use SELECT DISTINCT)".to_string());
    }
    if q.has_recursive || q.has_modifying_cte || q.has_cte_list {
        return Err("CTEs (WITH / WITH RECURSIVE) are not supported".to_string());
    }
    if q.has_for_update || q.has_row_marks {
        return Err("FOR UPDATE / FOR SHARE locking clauses are not supported".to_string());
    }
    if q.has_row_security {
        return Err("row-level security policies are not supported".to_string());
    }
    if q.has_grouping_sets || q.group_distinct {
        return Err(
            "GROUPING SETS / ROLLUP / CUBE / GROUP BY DISTINCT are not supported".to_string(),
        );
    }
    if q.has_sort_clause {
        return Err(
            "ORDER BY is not supported on streaming tables (query the streaming table with ORDER BY instead)"
                .to_string(),
        );
    }
    if q.has_limit {
        return Err("LIMIT / OFFSET is not supported on streaming tables".to_string());
    }
    Ok(())
}

/// Reject non-regular, non-permanent, or non-PK tables missing `REPLICA IDENTITY FULL`.
pub(super) fn validate_source_relation(meta: &RelationMeta) -> Result<(), String> {
    if meta.relkind != "r" {
        return Err(format!(
            "source table {}.{} has unsupported relkind '{}' (only regular heap tables are supported; partitioned/foreign/views are rejected)",
            meta.schema, meta.table, meta.relkind
        ));
    }
    if meta.relpersistence != "p" {
        return Err(format!(
            "source table {}.{} is UNLOGGED or TEMPORARY (relpersistence='{}'); only permanent logged tables are supported",
            meta.schema, meta.table, meta.relpersistence
        ));
    }
    if meta.pk_attnums.is_empty() && meta.relreplident != "f" {
        return Err(format!(
            "source table {}.{} has no PRIMARY KEY and does not have REPLICA IDENTITY FULL (current='{}'); add a PRIMARY KEY or run `ALTER TABLE {}.{} REPLICA IDENTITY FULL`",
            meta.schema, meta.table, meta.relreplident, meta.schema, meta.table
        ));
    }
    Ok(())
}

pub(super) fn validate_operator(op: &PgOpInfo) -> Result<(), String> {
    if op.volatile != PROVOLATILE_IMMUTABLE {
        return Err(format!("operator '{}' is not IMMUTABLE", op.name));
    }
    if op.returns_set {
        return Err(format!("set-returning operator '{}' is not supported", op.name));
    }
    let _ = pg_oid_to_type(op.result_type_oid)?;

    if matches!(op.name.as_str(), "<" | "<=" | ">" | ">=") {
        let is_text_input = matches!(op.left_input_type_oid, 25 | 1042 | 1043);
        if is_text_input
            && op.input_collid != C_COLLATION_OID
            && op.input_collid != POSIX_COLLATION_OID
        {
            return Err(format!(
                "text ordering operator '{}' with non-C collation is rejected for deterministic IVM",
                op.name
            ));
        }
    }
    Ok(())
}

pub(super) fn validate_function(f: &PgFuncInfo) -> Result<(), String> {
    if f.volatile != PROVOLATILE_IMMUTABLE {
        return Err(format!(
            "function '{}' is not IMMUTABLE (volatility='{}'); only IMMUTABLE expressions are permitted in streaming tables",
            f.name, f.volatile as char
        ));
    }
    if f.returns_set {
        return Err(format!("set-returning function '{}' is not supported", f.name));
    }
    Ok(())
}

pub(super) fn validate_aggregate(agg: &PgAggInfo) -> Result<(AggFunc, PgType, Option<PgType>), String> {
    let fname = &agg.name;
    if agg.outer_level {
        return Err(format!("outer aggregate '{fname}' is not supported"));
    }
    if agg.has_filter {
        return Err(format!("aggregate FILTER (WHERE ...) on '{fname}' is not supported yet"));
    }
    if agg.has_order {
        return Err(format!("aggregate ORDER BY on '{fname}' is not supported"));
    }
    if agg.has_direct_args || agg.is_variadic {
        return Err(format!("ordered-set/variadic aggregate '{fname}' is not supported"));
    }

    let output_type = pg_oid_to_type(agg.result_type_oid)
        .map_err(|e| format!("aggregate '{fname}' has unsupported return type: {e}"))?;

    if agg.is_star {
        if fname != "count" {
            return Err(format!("unsupported '*' aggregate '{fname}'"));
        }
        return Ok((AggFunc::CountStar, PgType::Int8, None));
    }

    if agg.args.len() != 1 {
        return Err(format!(
            "aggregate '{fname}' with {} arguments is not supported",
            agg.args.len()
        ));
    }
    let arg_oid = agg.args[0].1;
    let input_type = pg_oid_to_type(arg_oid).map_err(|e| {
        format!("aggregate '{fname}' has unsupported argument type (float4/float8 aggregates are intentionally rejected for exact IVM): {e}")
    })?;

    let is_numeric = matches!(
        input_type,
        PgType::Int2 | PgType::Int4 | PgType::Int8 | PgType::Numeric
    );
    let is_ordered = is_numeric
        || matches!(
            input_type,
            PgType::Date | PgType::Timestamp | PgType::Timestamptz
        );
    let func = match fname.as_str() {
        "count" => AggFunc::Count,
        "sum" if is_numeric => AggFunc::Sum,
        "sum" => {
            return Err(format!(
                "SUM({input_type:?}) is not supported (only exact integer and NUMERIC types)"
            ));
        }
        "avg" if is_numeric => AggFunc::Avg,
        "avg" => {
            return Err(format!(
                "AVG({input_type:?}) is not supported (only exact integer and NUMERIC types)"
            ));
        }
        "min" if is_ordered => AggFunc::Min,
        "min" => {
            return Err(format!(
                "MIN({input_type:?}) is rejected (collation-dependent text MIN/MAX is disabled for exact semantics)"
            ));
        }
        "max" if is_ordered => AggFunc::Max,
        "max" => {
            return Err(format!(
                "MAX({input_type:?}) is rejected (collation-dependent text MIN/MAX is disabled for exact semantics)"
            ));
        }
        other => {
            return Err(format!(
                "unsupported aggregate function '{other}' (supported: COUNT, SUM, AVG, MIN, MAX)"
            ));
        }
    };

    Ok((func, output_type, Some(input_type)))
}
