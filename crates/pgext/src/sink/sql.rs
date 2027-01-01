//! Parameterized SQL statement builders for batched `UNNEST` / keyed `UPSERT` writes.

use std::collections::HashSet;

use dogpaddle_core::plan::ColumnSpec;
use dogpaddle_core::types::PgType;

use crate::catalog::quote_ident;

fn unnest_param_expr(param_idx: usize, pg_type: PgType) -> String {
    match pg_type {
        PgType::Bool | PgType::Int2 | PgType::Int4 | PgType::Int8 | PgType::Text => {
            format!("${param_idx}::{}[]", pg_type.sql_name())
        }
        PgType::Numeric
        | PgType::Bytea
        | PgType::Date
        | PgType::Timestamp
        | PgType::Timestamptz
        | PgType::Uuid
        | PgType::Jsonb => {
            format!("${param_idx}::text[]::{}[]", pg_type.sql_name())
        }
    }
}

pub(super) fn build_batch_insert_sql(target_q: &str, cols: &[ColumnSpec]) -> String {
    let col_names: Vec<String> = cols.iter().map(|c| quote_ident(&c.name)).collect();
    let unnest_args: Vec<String> = cols
        .iter()
        .enumerate()
        .map(|(i, c)| unnest_param_expr(i + 1, c.pg_type))
        .collect();
    format!(
        "INSERT INTO {target_q} ({}) SELECT * FROM unnest({})",
        col_names.join(", "),
        unnest_args.join(", ")
    )
}

pub(super) fn build_bag_delete_sql(
    target_q: &str,
    cols: &[ColumnSpec],
    null_mask: &[bool],
    non_null_cols: &[usize],
) -> String {
    let mut req_cols: Vec<String> = non_null_cols
        .iter()
        .enumerate()
        .map(|(p, _)| format!("_dp_c{p}"))
        .collect();
    let mut unnest_args: Vec<String> = non_null_cols
        .iter()
        .enumerate()
        .map(|(p, &col_i)| unnest_param_expr(p + 1, cols[col_i].pg_type))
        .collect();
    unnest_args.push(format!("${}::int8[]", non_null_cols.len() + 1));

    let mut non_null_idx = 0usize;
    let mut join_preds: Vec<String> = Vec::with_capacity(cols.len());
    let mut part_cols: Vec<String> = Vec::with_capacity(non_null_cols.len());
    for (i, c) in cols.iter().enumerate() {
        let ident = quote_ident(&c.name);
        if null_mask[i] {
            join_preds.push(format!("t.{ident} IS NULL"));
        } else {
            let alias = format!("r._dp_c{non_null_idx}");
            if matches!(c.pg_type, PgType::Numeric | PgType::Jsonb) {
                join_preds.push(format!(
                    "t.{ident} = {alias} AND t.{ident}::text = {alias}::text"
                ));
                part_cols.push(format!("{alias}::text"));
            } else {
                join_preds.push(format!("t.{ident} = {alias}"));
                part_cols.push(alias);
            }
            non_null_idx += 1;
        }
    }
    req_cols.push("_dp_cnt".to_string());

    let window_order = if part_cols.is_empty() {
        "ORDER BY t.ctid".to_string()
    } else {
        format!("PARTITION BY {} ORDER BY t.ctid", part_cols.join(", "))
    };

    format!(
        "WITH req({}) AS (SELECT * FROM unnest({})), \
         matched AS ( \
             SELECT t.ctid, r._dp_cnt, \
                    row_number() OVER ({window_order}) AS _dp_rn \
             FROM {target_q} t \
             JOIN req r ON {} \
         ) \
         DELETE FROM {target_q} WHERE ctid IN (SELECT ctid FROM matched WHERE _dp_rn <= _dp_cnt)",
        req_cols.join(", "),
        unnest_args.join(", "),
        join_preds.join(" AND ")
    )
}

pub(super) fn build_keyed_delete_sql(
    target_q: &str,
    cols: &[ColumnSpec],
    key_cols: &[usize],
    null_mask: &[bool],
    non_null_pos: &[usize],
) -> String {
    let mut non_null_idx = 0usize;
    let mut preds: Vec<String> = Vec::with_capacity(key_cols.len());
    for (pos, &col_idx) in key_cols.iter().enumerate() {
        let ident = quote_ident(&cols[col_idx].name);
        if null_mask[pos] {
            preds.push(format!("t.{ident} IS NULL"));
        } else {
            preds.push(format!("t.{ident} = r._dp_k{non_null_idx}"));
            non_null_idx += 1;
        }
    }
    if non_null_pos.is_empty() {
        return format!("DELETE FROM {target_q} t WHERE {}", preds.join(" AND "));
    }
    let alias_cols: Vec<String> = (0..non_null_pos.len()).map(|i| format!("_dp_k{i}")).collect();
    let unnest_args: Vec<String> = non_null_pos
        .iter()
        .enumerate()
        .map(|(i, &pos)| unnest_param_expr(i + 1, cols[key_cols[pos]].pg_type))
        .collect();
    format!(
        "DELETE FROM {target_q} t USING unnest({}) AS r({}) WHERE {}",
        unnest_args.join(", "),
        alias_cols.join(", "),
        preds.join(" AND ")
    )
}

pub(super) fn build_keyed_upsert_sql(target_q: &str, cols: &[ColumnSpec], key_cols: &[usize]) -> String {
    let base = build_batch_insert_sql(target_q, cols);
    let key_idents: Vec<String> = key_cols
        .iter()
        .map(|&i| quote_ident(&cols[i].name))
        .collect();
    let key_set: HashSet<usize> = key_cols.iter().copied().collect();
    let update_sets: Vec<String> = cols
        .iter()
        .enumerate()
        .filter(|(i, c)| !key_set.contains(i) || matches!(c.pg_type, PgType::Numeric | PgType::Jsonb))
        .map(|(_, c)| {
            let ident = quote_ident(&c.name);
            format!("{ident} = EXCLUDED.{ident}")
        })
        .collect();
    if update_sets.is_empty() {
        format!("{base} ON CONFLICT ({}) DO NOTHING", key_idents.join(", "))
    } else {
        format!(
            "{base} ON CONFLICT ({}) DO UPDATE SET {}",
            key_idents.join(", "),
            update_sets.join(", ")
        )
    }
}

pub(super) fn build_keyed_update_sql(
    target_q: &str,
    cols: &[ColumnSpec],
    key_cols: &[usize],
    non_key_cols: &[usize],
) -> String {
    let mut unnest_args = Vec::with_capacity(key_cols.len() + non_key_cols.len());
    let mut alias_cols = Vec::with_capacity(key_cols.len() + non_key_cols.len());
    let mut where_preds = Vec::with_capacity(key_cols.len());
    for (j, &ci) in key_cols.iter().enumerate() {
        unnest_args.push(unnest_param_expr(j + 1, cols[ci].pg_type));
        alias_cols.push(format!("_dp_k{j}"));
        where_preds.push(format!("t.{} = u._dp_k{j}", quote_ident(&cols[ci].name)));
    }
    let mut set_clauses = Vec::with_capacity(non_key_cols.len());
    for (j, &ci) in non_key_cols.iter().enumerate() {
        let param_idx = key_cols.len() + j + 1;
        unnest_args.push(unnest_param_expr(param_idx, cols[ci].pg_type));
        alias_cols.push(format!("_dp_v{j}"));
        set_clauses.push(format!("{} = u._dp_v{j}", quote_ident(&cols[ci].name)));
    }
    format!(
        "UPDATE {target_q} t SET {} FROM unnest({}) AS u({}) WHERE {}",
        set_clauses.join(", "),
        unnest_args.join(", "),
        alias_cols.join(", "),
        where_preds.join(" AND ")
    )
}
