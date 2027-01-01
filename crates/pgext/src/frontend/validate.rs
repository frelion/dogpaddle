//! Fail-closed semantic allowlist validation over safe `PgQuery` AST nodes.

use dogpaddle_core::plan::AggFunc;
use dogpaddle_core::types::PgType;

use crate::kernel::pg_ast::{
    PROVOLATILE_IMMUTABLE, PROVOLATILE_STABLE, PgAggInfo, PgFuncInfo, PgOpInfo, PgQuery,
};

use super::catalog_meta::{RelationMeta, pg_oid_to_type};

/// Reject unsupported PostgreSQL query clauses fail-closed.
pub(super) fn validate_query_flags(q: &PgQuery) -> Result<(), String> {
    if !q.is_select {
        return Err("only SELECT queries are supported for streaming tables".to_string());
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
    if q.has_recursive || q.has_modifying_cte {
        return Err("WITH RECURSIVE and data-modifying CTEs are not supported".to_string());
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
    if q.limit_with_ties {
        return Err("FETCH ... WITH TIES is not supported on streaming tables".to_string());
    }
    if !q.sort_clause.is_empty() && q.limit_count.is_none() {
        return Err(
            "ORDER BY without LIMIT is not supported on streaming tables (add LIMIT N for Top-K, or query the streaming table with ORDER BY)"
                .to_string(),
        );
    }
    if q.sort_clause.is_empty() && (q.limit_count.is_some() || q.limit_offset.is_some()) {
        return Err(
            "LIMIT / OFFSET without ORDER BY is not supported on streaming tables".to_string(),
        );
    }
    Ok(())
}

/// Reject non-regular, non-permanent, inheritance-parent, or invalid-replica-identity tables.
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
    if meta.has_inh_children {
        return Err(format!(
            "source table {}.{} has inheritance child table(s); PostgreSQL table inheritance is not supported",
            meta.schema, meta.table
        ));
    }
    if !meta.pk_attnums.is_empty() && meta.pk_is_deferrable && meta.relreplident != "f" {
        return Err(format!(
            "source table {}.{} has a DEFERRABLE PRIMARY KEY without REPLICA IDENTITY FULL (current='{}'); make the PRIMARY KEY NOT DEFERRABLE or run `ALTER TABLE {}.{} REPLICA IDENTITY FULL`",
            meta.schema, meta.table, meta.relreplident, meta.schema, meta.table
        ));
    }
    if let Some(st) = &meta.streaming_view_status {
        if matches!(st.as_str(), "dropping" | "invalid") {
            return Err(format!(
                "cannot create streaming table referencing {st} streaming table '{}.{}'",
                meta.schema, meta.table
            ));
        }
        return Ok(());
    }
    if meta.pk_attnums.is_empty() {
        if meta.relreplident != "f" {
            return Err(format!(
                "source table {}.{} has no PRIMARY KEY and does not have REPLICA IDENTITY FULL (current='{}'); add a PRIMARY KEY or run `ALTER TABLE {}.{} REPLICA IDENTITY FULL`",
                meta.schema, meta.table, meta.relreplident, meta.schema, meta.table
            ));
        }
    } else if !matches!(meta.relreplident.as_str(), "d" | "f") {
        return Err(format!(
            "source table {}.{} has unsupported REPLICA IDENTITY '{}' (requires DEFAULT or FULL)",
            meta.schema, meta.table, meta.relreplident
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
    pg_oid_to_type(op.result_type_oid)?;

    if matches!(op.name.as_str(), "<" | "<=" | ">" | ">=") {
        let is_text_input = matches!(op.left_input_type_oid, 25 | 1043);
        if is_text_input && !op.input_collation_is_c {
            return Err(format!(
                "text ordering operator '{}' with non-C collation is rejected for deterministic IVM",
                op.name
            ));
        }
    }
    Ok(())
}

pub(super) fn is_deterministic_to_jsonb_oid(oid: u32) -> bool {
    matches!(oid, 16 | 20 | 21 | 23 | 25 | 1043 | 1700 | 2950 | 3802)
}

pub(super) fn validate_function(f: &PgFuncInfo) -> Result<(), String> {
    // PG marks `concat_ws` and `to_jsonb` STABLE solely because some argument types format
    // via session GUCs; `lower_ops.rs` restricts arguments to strictly deterministic types.
    let allowed_stable = (f.name == "concat_ws" && f.volatile == PROVOLATILE_STABLE)
        || (f.name == "to_jsonb"
            && f.volatile == PROVOLATILE_STABLE
            && f.arg_type_oids.len() == 1
            && is_deterministic_to_jsonb_oid(f.arg_type_oids[0]));
    if f.volatile != PROVOLATILE_IMMUTABLE && !allowed_stable {
        return Err(format!(
            "function '{}' is not IMMUTABLE (volatility='{}'); only IMMUTABLE expressions are permitted in streaming tables",
            f.name, f.volatile as char
        ));
    }
    if f.returns_set {
        return Err(format!("set-returning function '{}' is not supported", f.name));
    }
    let allowed_variadic =
        matches!(f.name.as_str(), "jsonb_extract_path" | "jsonb_extract_path_text");
    if f.is_variadic && !allowed_variadic {
        return Err(format!(
            "VARIADIC array call on function '{}' is not supported",
            f.name
        ));
    }
    Ok(())
}

pub(super) fn validate_aggregate(
    agg: &PgAggInfo,
) -> Result<(AggFunc, PgType, Option<PgType>), String> {
    let fname = &agg.name;
    if agg.outer_level {
        return Err(format!("outer aggregate '{fname}' is not supported"));
    }
    if agg.has_order {
        return Err(format!("aggregate ORDER BY on '{fname}' is not supported"));
    }
    if agg.has_direct_args || agg.is_variadic {
        return Err(format!(
            "ordered-set/variadic aggregate '{fname}' is not supported"
        ));
    }

    validate_agg_core(
        fname,
        agg.is_star,
        agg.input_collation_is_c,
        agg.result_type_oid,
        &agg.args,
    )
}

pub(super) fn validate_agg_core(
    fname: &str,
    is_star: bool,
    input_collation_is_c: bool,
    result_type_oid: u32,
    args: &[(crate::kernel::pg_ast::PgExpr, u32)],
) -> Result<(AggFunc, PgType, Option<PgType>), String> {
    let output_type = pg_oid_to_type(result_type_oid)
        .map_err(|e| format!("aggregate '{fname}' has unsupported return type: {e}"))?;

    if is_star {
        if fname != "count" {
            return Err(format!("unsupported '*' aggregate '{fname}'"));
        }
        return Ok((AggFunc::CountStar, PgType::Int8, None));
    }

    if args.len() != 1 {
        return Err(format!(
            "aggregate '{fname}' with {} arguments is not supported",
            args.len()
        ));
    }
    let arg_oid = args[0].1;
    let input_type = pg_oid_to_type(arg_oid).map_err(|e| {
        format!(
            "aggregate '{fname}' has unsupported argument type (float4/float8 aggregates are intentionally rejected for exact IVM): {e}"
        )
    })?;

    let is_numeric = matches!(
        input_type,
        PgType::Int2 | PgType::Int4 | PgType::Int8 | PgType::Numeric
    );
    let is_non_text_ordered = is_numeric
        || matches!(
            input_type,
            PgType::Date | PgType::Timestamp | PgType::Timestamptz
        );
    let func = match fname {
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
        "bool_or" if input_type == PgType::Bool => AggFunc::BoolOr,
        "bool_and" | "every" if input_type == PgType::Bool => AggFunc::BoolAnd,
        "min" | "max" if input_type == PgType::Text => {
            if !input_collation_is_c {
                return Err(format!(
                    "{}({input_type:?}) with non-C collation is rejected for deterministic IVM",
                    fname.to_ascii_uppercase()
                ));
            }
            if fname == "min" {
                AggFunc::Min
            } else {
                AggFunc::Max
            }
        }
        "min" if is_non_text_ordered => AggFunc::Min,
        "max" if is_non_text_ordered => AggFunc::Max,
        "min" | "max" => {
            return Err(format!(
                "{}({input_type:?}) is not supported for deterministic IVM",
                fname.to_ascii_uppercase()
            ));
        }
        other => {
            return Err(format!(
                "unsupported aggregate function '{other}' (supported: COUNT, SUM, AVG, MIN, MAX, BOOL_OR, BOOL_AND, EVERY)"
            ));
        }
    };

    Ok((func, output_type, Some(input_type)))
}
