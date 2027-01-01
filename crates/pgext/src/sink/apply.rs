//! Batched keyed `UPSERT`/`DELETE` and universal bag `UNNEST` SPI executors.

use std::collections::HashMap;

use dogpaddle_core::plan::ColumnSpec;
use dogpaddle_core::types::{PgType, Row};
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

use super::bind::{KeyRef, array_oid_for_type, build_row_args, values_to_array_datum};
use super::spi_sink::{PlanCacheKey, SpiDeltaSink};
use super::sql::{
    build_bag_delete_sql, build_batch_insert_sql, build_keyed_delete_sql, build_keyed_update_sql,
    build_keyed_upsert_sql,
};

const SINK_BATCH_SIZE: usize = 4000;

pub(super) fn apply_deltas_with_client(
    sink: &SpiDeltaSink,
    client: &mut spi::SpiClient<'_>,
    view_id: i64,
    target_q: &str,
    cols: &[ColumnSpec],
    key_cols: Option<&[usize]>,
    deltas: &[(Row, i64)],
) -> Result<(), String> {
    if deltas.is_empty() {
        return Ok(());
    }
    if !deltas.iter().any(|(_, w)| *w < 0) {
        return exec_batch_insert(sink, client, view_id, target_q, cols, deltas);
    }
    if let Some(keys) = key_cols
        && try_apply_keyed_deltas(sink, client, view_id, target_q, cols, keys, deltas)?
    {
        return Ok(());
    }
    exec_batch_delete_bag(sink, client, view_id, target_q, cols, deltas)?;
    exec_batch_insert(sink, client, view_id, target_q, cols, deltas)?;
    Ok(())
}

/// Attempt the 2B keyed fast path (`DELETE ... USING unnest` + `INSERT ... ON CONFLICT`).
/// Returns `Ok(false)` to fall back to the 2A universal bag path if any entry has
/// non-unit weight or duplicate `+/-1` entries for the same key in this batch.
fn try_apply_keyed_deltas(
    sink: &SpiDeltaSink,
    client: &mut spi::SpiClient<'_>,
    view_id: i64,
    target_q: &str,
    cols: &[ColumnSpec],
    key_cols: &[usize],
    deltas: &[(Row, i64)],
) -> Result<bool, String> {
    let mut grouped: HashMap<KeyRef<'_>, (bool, Option<&Row>)> =
        HashMap::with_capacity(deltas.len());
    for (row, weight) in deltas {
        if *weight != 1 && *weight != -1 {
            return Ok(false);
        }
        let key = KeyRef::from_row(row, key_cols);
        let entry = grouped.entry(key).or_insert((false, None));
        if *weight == -1 {
            if entry.0 {
                return Ok(false);
            }
            entry.0 = true;
            continue;
        }
        if entry.1.is_some() {
            return Ok(false);
        }
        entry.1 = Some(row);
    }

    let non_key_cols: Vec<usize> = (0..cols.len()).filter(|i| !key_cols.contains(i)).collect();
    let keys_eq_safe = !non_key_cols.is_empty()
        && key_cols
            .iter()
            .all(|&i| !matches!(cols[i].pg_type, PgType::Numeric | PgType::Jsonb));
    let mut delete_keys: Vec<KeyRef<'_>> = Vec::new();
    let mut update_rows: Vec<&Row> = Vec::new();
    let mut upsert_rows: Vec<&Row> = Vec::new();
    for (key, (has_del, ins_row)) in grouped {
        match (has_del, ins_row) {
            (true, None) => delete_keys.push(key),
            (true, Some(row)) if keys_eq_safe && key_cols.iter().all(|&i| !row.get(i).is_null()) => {
                update_rows.push(row);
            }
            (_, Some(row)) => upsert_rows.push(row),
            (false, None) => {}
        }
    }

    if !delete_keys.is_empty() {
        exec_keyed_deletes(sink, client, view_id, target_q, cols, key_cols, delete_keys)?;
    }
    if !update_rows.is_empty() {
        exec_keyed_updates(sink, client, view_id, target_q, cols, key_cols, &non_key_cols, &update_rows)?;
    }
    if !upsert_rows.is_empty() {
        exec_keyed_upserts(sink, client, view_id, target_q, cols, key_cols, &upsert_rows)?;
    }
    Ok(true)
}

fn non_null_positions(mask: &[bool]) -> Vec<usize> {
    mask.iter()
        .enumerate()
        .filter_map(|(i, is_null)| (!*is_null).then_some(i))
        .collect()
}

fn exec_keyed_deletes(
    sink: &SpiDeltaSink,
    client: &mut spi::SpiClient<'_>,
    view_id: i64,
    target_q: &str,
    cols: &[ColumnSpec],
    key_cols: &[usize],
    delete_keys: Vec<KeyRef<'_>>,
) -> Result<(), String> {
    let mut by_mask: HashMap<Vec<bool>, Vec<KeyRef<'_>>> = HashMap::new();
    for key in delete_keys {
        by_mask.entry(key.null_mask()).or_default().push(key);
    }
    let ctx = format!("keyed batch delete on {target_q} failed");
    for (mask, group_keys) in by_mask {
        let non_null_pos = non_null_positions(&mask);
        if non_null_pos.is_empty() {
            let sql = build_keyed_delete_sql(target_q, cols, key_cols, &mask, &non_null_pos);
            client.update(&sql, None, &[]).map_err(|e| format!("{ctx}: {e}"))?;
            continue;
        }
        let plan_key = PlanCacheKey::KeyedDelete(view_id, mask.clone());
        sink.ensure_plan(
            client,
            PlanCacheKey::KeyedDelete(view_id, mask.clone()),
            || build_keyed_delete_sql(target_q, cols, key_cols, &mask, &non_null_pos),
            || {
                non_null_pos
                    .iter()
                    .map(|&pos| array_oid_for_type(cols[key_cols[pos]].pg_type))
                    .collect()
            },
            &ctx,
        )?;
        for chunk in group_keys.chunks(SINK_BATCH_SIZE) {
            let mut args = Vec::with_capacity(non_null_pos.len());
            for &pos in &non_null_pos {
                args.push(values_to_array_datum(
                    cols[key_cols[pos]].pg_type,
                    chunk.iter().map(|k| k.get(pos)),
                )?);
            }
            let deleted = sink.exec_cached(client, &plan_key, &args, &ctx)?;
            if deleted != chunk.len() {
                return Err(format!(
                    "retraction rowcount mismatch on {target_q}: expected {}, deleted {deleted}",
                    chunk.len()
                ));
            }
        }
    }
    Ok(())
}

fn exec_keyed_upserts(
    sink: &SpiDeltaSink,
    client: &mut spi::SpiClient<'_>,
    view_id: i64,
    target_q: &str,
    cols: &[ColumnSpec],
    key_cols: &[usize],
    upsert_rows: &[&Row],
) -> Result<(), String> {
    let ctx = format!("keyed batch upsert on {target_q} failed");
    let plan_key = PlanCacheKey::KeyedUpsert(view_id);
    sink.ensure_plan(
        client,
        PlanCacheKey::KeyedUpsert(view_id),
        || build_keyed_upsert_sql(target_q, cols, key_cols),
        || cols.iter().map(|c| array_oid_for_type(c.pg_type)).collect(),
        &ctx,
    )?;
    let all_cols: Vec<usize> = (0..cols.len()).collect();
    for chunk in upsert_rows.chunks(SINK_BATCH_SIZE) {
        let args = build_row_args(cols, &all_cols, chunk)?;
        sink.exec_cached(client, &plan_key, &args, &ctx)?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn exec_keyed_updates(
    sink: &SpiDeltaSink,
    client: &mut spi::SpiClient<'_>,
    view_id: i64,
    target_q: &str,
    cols: &[ColumnSpec],
    key_cols: &[usize],
    non_key_cols: &[usize],
    update_rows: &[&Row],
) -> Result<(), String> {
    let ctx = format!("keyed batch update on {target_q} failed");
    let plan_key = PlanCacheKey::KeyedUpdate(view_id);
    let mut ordered_cols = Vec::with_capacity(key_cols.len() + non_key_cols.len());
    ordered_cols.extend_from_slice(key_cols);
    ordered_cols.extend_from_slice(non_key_cols);
    sink.ensure_plan(
        client,
        PlanCacheKey::KeyedUpdate(view_id),
        || build_keyed_update_sql(target_q, cols, key_cols, non_key_cols),
        || ordered_cols.iter().map(|&i| array_oid_for_type(cols[i].pg_type)).collect(),
        &ctx,
    )?;
    for chunk in update_rows.chunks(SINK_BATCH_SIZE) {
        let args = build_row_args(cols, &ordered_cols, chunk)?;
        let updated = sink.exec_cached(client, &plan_key, &args, &ctx)?;
        if updated != chunk.len() {
            return Err(format!(
                "keyed update rowcount mismatch on {target_q}: expected {}, updated {updated}",
                chunk.len()
            ));
        }
    }
    Ok(())
}

fn exec_batch_delete_bag(
    sink: &SpiDeltaSink,
    client: &mut spi::SpiClient<'_>,
    view_id: i64,
    target_q: &str,
    cols: &[ColumnSpec],
    deltas: &[(Row, i64)],
) -> Result<(), String> {
    let mut by_mask: HashMap<Vec<bool>, Vec<(&Row, i64)>> = HashMap::new();
    for (r, w) in deltas {
        if *w < 0 {
            let mask: Vec<bool> = r.0.iter().map(|v| v.is_null()).collect();
            by_mask.entry(mask).or_default().push((r, -*w));
        }
    }
    if by_mask.is_empty() {
        return Ok(());
    }
    let ctx = format!("batch bag delete on {target_q} failed");
    for (mask, neg) in by_mask {
        let non_null_cols = non_null_positions(&mask);
        let plan_key = PlanCacheKey::BagDelete(view_id, mask.clone());
        sink.ensure_plan(
            client,
            PlanCacheKey::BagDelete(view_id, mask.clone()),
            || build_bag_delete_sql(target_q, cols, &mask, &non_null_cols),
            || {
                let mut oids: Vec<PgOid> = non_null_cols
                    .iter()
                    .map(|&col_i| array_oid_for_type(cols[col_i].pg_type))
                    .collect();
                oids.push(PgOid::BuiltIn(PgBuiltInOids::INT8ARRAYOID));
                oids
            },
            &ctx,
        )?;
        for chunk in neg.chunks(SINK_BATCH_SIZE) {
            let chunk_rows: Vec<&Row> = chunk.iter().map(|(r, _)| *r).collect();
            let mut args = build_row_args(cols, &non_null_cols, &chunk_rows)?;
            let cnt_vec: Vec<i64> = chunk.iter().map(|(_, c)| *c).collect();
            let expected: usize = cnt_vec.iter().map(|&c| c as usize).sum();
            args.push(DatumWithOid::from(cnt_vec));
            let deleted = sink.exec_cached(client, &plan_key, &args, &ctx)?;
            if deleted != expected {
                return Err(format!(
                    "retraction rowcount mismatch on {target_q}: expected {expected}, deleted {deleted}"
                ));
            }
        }
    }
    Ok(())
}

fn exec_batch_insert(
    sink: &SpiDeltaSink,
    client: &mut spi::SpiClient<'_>,
    view_id: i64,
    target_q: &str,
    cols: &[ColumnSpec],
    deltas: &[(Row, i64)],
) -> Result<(), String> {
    let ctx = format!("batch insert on {target_q} failed");
    let plan_key = PlanCacheKey::BatchInsert(view_id);
    sink.ensure_plan(
        client,
        PlanCacheKey::BatchInsert(view_id),
        || build_batch_insert_sql(target_q, cols),
        || cols.iter().map(|c| array_oid_for_type(c.pg_type)).collect(),
        &ctx,
    )?;
    let all_cols: Vec<usize> = (0..cols.len()).collect();
    let mut batch: Vec<&Row> = Vec::with_capacity(SINK_BATCH_SIZE);
    for (row, weight) in deltas {
        if *weight <= 0 {
            continue;
        }
        for _ in 0..*weight {
            batch.push(row);
            if batch.len() == SINK_BATCH_SIZE {
                let args = build_row_args(cols, &all_cols, &batch)?;
                sink.exec_cached(client, &plan_key, &args, &ctx)?;
                batch.clear();
            }
        }
    }
    if !batch.is_empty() {
        let args = build_row_args(cols, &all_cols, &batch)?;
        sink.exec_cached(client, &plan_key, &args, &ctx)?;
    }
    Ok(())
}

