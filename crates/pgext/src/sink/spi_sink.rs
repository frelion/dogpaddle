//! Batched `UNNEST` and keyed `UPSERT` SPI target-table writer implementing `DeltaSink`.
//!
//! - **2A (universal bag path)**: chunks inserts and weighted deletes into fixed
//!   `UNNEST($1::text[]::t1[], ...)` statements (preserving exact Bag multiplicities
//!   and `NULL` equivalence with strict deleted-rowcount verification).
//! - **2B (keyed fast path)**: for views with proven `UNIQUE NULLS NOT DISTINCT` keys
//!   (`GROUP BY` with all group keys in output, or `DISTINCT`), coalesces `(-1, +1)`
//!   updates into `INSERT ... ON CONFLICT (...) DO UPDATE` and deletes pure `-1`
//!   keys via `DELETE ... USING unnest(...)`.
//! - **Streaming cold-start**: `run_initial_tx` accepts chunks inside one atomic
//!   PG transaction alongside updating `dogpaddle.views`.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};

use dogpaddle_core::plan::ColumnSpec;
use dogpaddle_core::ports::{
    DeltaSink, DeltaStreamProducer, InitialLoadPopulate, ViewRecord, ViewStatus,
};
use dogpaddle_core::protocol::Lsn;
use dogpaddle_core::types::{PgType, Row, Value};
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

use crate::catalog::{quote_ident, quote_qualified};
use crate::kernel::shmem;
use crate::kernel::spi_tx::run_bgw_spi_mut;

const SINK_BATCH_SIZE: usize = 4000;
const MAX_CACHED_PLANS: usize = 256;

#[derive(Debug, Hash, PartialEq, Eq)]
enum PlanCacheKey {
    UpdateAppliedLsn,
    BatchInsert(i64),
    KeyedUpsert(i64),
    KeyedDelete(i64, Vec<bool>),
    BagDelete(i64, Vec<bool>),
}

impl PlanCacheKey {
    fn matches_view(&self, view_id: i64) -> bool {
        match self {
            Self::UpdateAppliedLsn => false,
            Self::BatchInsert(id)
            | Self::KeyedUpsert(id)
            | Self::KeyedDelete(id, _)
            | Self::BagDelete(id, _) => *id == view_id,
        }
    }
}

#[derive(Default)]
pub struct SpiDeltaSink {
    plans: RefCell<HashMap<PlanCacheKey, spi::OwnedPreparedStatement>>,
}

impl SpiDeltaSink {
    fn evict_view(&self, view_id: i64) {
        self.plans.borrow_mut().retain(|k, _| !k.matches_view(view_id));
    }

    fn ensure_plan(
        &self,
        client: &mut spi::SpiClient<'_>,
        key: PlanCacheKey,
        sql_fn: impl FnOnce() -> String,
        arg_oids_fn: impl FnOnce() -> Vec<PgOid>,
        err_ctx: &str,
    ) -> Result<(), String> {
        if self.plans.borrow().contains_key(&key) {
            return Ok(());
        }
        let sql = sql_fn();
        let oids = arg_oids_fn();
        let owned = client
            .prepare_mut(&sql, &oids)
            .map_err(|e| format!("{err_ctx}: {e}"))?
            .keep();
        let mut cache = self.plans.borrow_mut();
        if cache.len() >= MAX_CACHED_PLANS {
            cache.clear();
        }
        cache.insert(key, owned);
        Ok(())
    }

    fn exec_cached<'a>(
        &self,
        client: &mut spi::SpiClient<'a>,
        key: &PlanCacheKey,
        args: &[DatumWithOid<'_>],
        err_ctx: &str,
    ) -> Result<usize, String> {
        let cache = self.plans.borrow();
        let stmt = cache
            .get(key)
            .ok_or_else(|| format!("{err_ctx}: missing cached SPI plan"))?;
        let table = client
            .update(stmt, None, args)
            .map_err(|e| format!("{err_ctx}: {e}"))?;
        Ok(table.len())
    }
}

fn array_oid_for_type(pg_type: PgType) -> PgOid {
    let oid = match pg_type {
        PgType::Bool => PgBuiltInOids::BOOLARRAYOID,
        PgType::Int2 => PgBuiltInOids::INT2ARRAYOID,
        PgType::Int4 => PgBuiltInOids::INT4ARRAYOID,
        PgType::Int8 => PgBuiltInOids::INT8ARRAYOID,
        PgType::Text
        | PgType::Numeric
        | PgType::Bytea
        | PgType::Date
        | PgType::Timestamp
        | PgType::Timestamptz
        | PgType::Uuid => PgBuiltInOids::TEXTARRAYOID,
    };
    PgOid::BuiltIn(oid)
}

fn values_to_array_datum<'a>(
    pg_type: PgType,
    vals: impl Iterator<Item = &'a Value>,
) -> Result<DatumWithOid<'a>, String> {
    match pg_type {
        PgType::Bool => {
            let mut out = Vec::with_capacity(vals.size_hint().0);
            for v in vals {
                match v {
                    Value::Null => out.push(None),
                    Value::Bool(b) => out.push(Some(*b)),
                    other => return Err(format!("expected bool value, got {other:?}")),
                }
            }
            Ok(DatumWithOid::from(out))
        }
        PgType::Int2 => {
            let mut out = Vec::with_capacity(vals.size_hint().0);
            for v in vals {
                match v {
                    Value::Null => out.push(None),
                    Value::Int16(x) => out.push(Some(*x)),
                    other => return Err(format!("expected int2 value, got {other:?}")),
                }
            }
            Ok(DatumWithOid::from(out))
        }
        PgType::Int4 => {
            let mut out = Vec::with_capacity(vals.size_hint().0);
            for v in vals {
                match v {
                    Value::Null => out.push(None),
                    Value::Int32(x) => out.push(Some(*x)),
                    other => return Err(format!("expected int4 value, got {other:?}")),
                }
            }
            Ok(DatumWithOid::from(out))
        }
        PgType::Int8 => {
            let mut out = Vec::with_capacity(vals.size_hint().0);
            for v in vals {
                match v {
                    Value::Null => out.push(None),
                    Value::Int64(x) => out.push(Some(*x)),
                    other => return Err(format!("expected int8 value, got {other:?}")),
                }
            }
            Ok(DatumWithOid::from(out))
        }
        PgType::Text
        | PgType::Numeric
        | PgType::Bytea
        | PgType::Date
        | PgType::Timestamp
        | PgType::Timestamptz
        | PgType::Uuid => {
            let out: Vec<Option<String>> = vals.map(Value::to_pg_text).collect();
            Ok(DatumWithOid::from(out))
        }
    }
}

fn build_row_args<'a>(
    cols: &[ColumnSpec],
    col_indices: &[usize],
    rows: &[&'a Row],
) -> Result<Vec<DatumWithOid<'a>>, String> {
    let mut args = Vec::with_capacity(col_indices.len());
    for &col_i in col_indices {
        args.push(values_to_array_datum(
            cols[col_i].pg_type,
            rows.iter().map(|r| r.get(col_i)),
        )?);
    }
    Ok(args)
}

#[derive(Hash, PartialEq, Eq)]
enum KeyRef<'a> {
    One(&'a Value),
    Many(Vec<&'a Value>),
}

impl<'a> KeyRef<'a> {
    fn from_row(row: &'a Row, key_cols: &[usize]) -> Self {
        if key_cols.len() == 1 {
            Self::One(row.get(key_cols[0]))
        } else {
            Self::Many(key_cols.iter().map(|&i| row.get(i)).collect())
        }
    }

    fn get(&self, pos: usize) -> &'a Value {
        match self {
            Self::One(v) => v,
            Self::Many(vs) => vs[pos],
        }
    }

    fn null_mask(&self) -> Vec<bool> {
        match self {
            Self::One(v) => vec![v.is_null()],
            Self::Many(vs) => vs.iter().map(|v| v.is_null()).collect(),
        }
    }
}

impl DeltaSink for SpiDeltaSink {
    fn run_initial_tx(
        &self,
        view: &ViewRecord,
        consistent_point: Lsn,
        populate: &mut InitialLoadPopulate<'_>,
    ) -> Result<(), String> {
        self.evict_view(view.view_id);
        let target_q = quote_qualified(&view.target_schema, &view.target_table);
        let cols = &view.plan.output_columns;
        let key_cols = view.plan.unique_key_columns();
        let lsn_str = consistent_point.to_string();
        let ctx = format!("failed to commit initial snapshot for view {}", view.view_id);

        let res = run_bgw_spi_mut(&ctx, |client| {
            client
                .update("SET LOCAL dogpaddle.internal_apply = 'on'", None, &[])
                .map_err(|e| format!("{ctx}: {e}"))?;
            client
                .update(&format!("DELETE FROM {target_q}"), None, &[])
                .map_err(|e| format!("{ctx}: {e}"))?;

            let mut write_chunk = |deltas: &[(Row, i64)]| {
                apply_deltas_with_client(
                    self,
                    client,
                    view.view_id,
                    &target_q,
                    cols,
                    key_cols.as_deref(),
                    deltas,
                )
            };
            let checkpoint_uuid = populate(&mut write_chunk)?;

            let cp_uuid_str = checkpoint_uuid.map(|u| u.to_string());
            let cp_lsn_str = cp_uuid_str.as_ref().map(|_| lsn_str.as_str());
            client
                .update(
                    "UPDATE dogpaddle.views
                     SET status = $1,
                         applied_lsn = $2::pg_lsn,
                         checkpoint_lsn = $3::pg_lsn,
                         checkpoint_uuid = $4,
                         last_applied_at = now(),
                         last_checkpoint_at = CASE WHEN $4 IS NOT NULL THEN now() ELSE last_checkpoint_at END,
                         last_error = NULL,
                         updated_at = now()
                     WHERE view_id = $5",
                    None,
                    &[
                        DatumWithOid::from(ViewStatus::Active.as_str()),
                        DatumWithOid::from(lsn_str.as_str()),
                        DatumWithOid::from(cp_lsn_str),
                        DatumWithOid::from(cp_uuid_str.as_deref()),
                        DatumWithOid::from(view.view_id),
                    ],
                )
                .map_err(|e| format!("{ctx}: {e}"))?;
            Ok(())
        });
        if res.is_ok() {
            shmem::bump_catalog_epoch();
        } else {
            self.evict_view(view.view_id);
        }
        res
    }

    fn apply_deltas_tx(
        &self,
        view: &ViewRecord,
        deltas: &[(Row, i64)],
        end_lsn: Lsn,
    ) -> Result<(), String> {
        let tx_count = u64::from(!deltas.is_empty());
        let mut sent = false;
        self.apply_deltas_stream_tx(view, end_lsn, tx_count, &mut |write_chunk| {
            if !sent && !deltas.is_empty() {
                sent = true;
                write_chunk(deltas)?;
            }
            Ok(())
        })
    }

    fn apply_deltas_stream_tx(
        &self,
        view: &ViewRecord,
        end_lsn: Lsn,
        tx_count: u64,
        produce: &mut DeltaStreamProducer<'_>,
    ) -> Result<(), String> {
        let target_q = quote_qualified(&view.target_schema, &view.target_table);
        let cols = &view.plan.output_columns;
        let key_cols = view.plan.unique_key_columns();
        let lsn_str = end_lsn.to_string();
        let ctx = format!(
            "failed to apply incremental deltas at LSN {lsn_str} for view {}",
            view.view_id
        );
        let t0 = std::time::Instant::now();
        let tx_i64 = tx_count.min(i64::MAX as u64) as i64;

        let res = run_bgw_spi_mut(&ctx, |client| {
            client
                .update("SET LOCAL dogpaddle.internal_apply = 'on'", None, &[])
                .map_err(|e| format!("{ctx}: {e}"))?;
            let mut delta_rows: i64 = 0;
            let mut write_chunk = |deltas: &[(Row, i64)]| {
                delta_rows = delta_rows.saturating_add(deltas.len() as i64);
                apply_deltas_with_client(
                    self,
                    client,
                    view.view_id,
                    &target_q,
                    cols,
                    key_cols.as_deref(),
                    deltas,
                )
            };
            produce(&mut write_chunk)?;
            let apply_ms = t0.elapsed().as_millis().min(i32::MAX as u128) as i32;
            self.ensure_plan(
                client,
                PlanCacheKey::UpdateAppliedLsn,
                || {
                    "UPDATE dogpaddle.views
                     SET applied_lsn = $1::pg_lsn,
                         tx_applied_total = tx_applied_total + $2,
                         deltas_applied_total = deltas_applied_total + $3,
                         last_apply_ms = CASE WHEN $2 > 0 THEN $4 ELSE last_apply_ms END,
                         last_applied_at = now(),
                         updated_at = now()
                     WHERE view_id = $5"
                        .to_string()
                },
                || {
                    vec![
                        PgOid::BuiltIn(PgBuiltInOids::TEXTOID),
                        PgOid::BuiltIn(PgBuiltInOids::INT8OID),
                        PgOid::BuiltIn(PgBuiltInOids::INT8OID),
                        PgOid::BuiltIn(PgBuiltInOids::INT4OID),
                        PgOid::BuiltIn(PgBuiltInOids::INT8OID),
                    ]
                },
                &ctx,
            )?;
            self.exec_cached(
                client,
                &PlanCacheKey::UpdateAppliedLsn,
                &[
                    DatumWithOid::from(lsn_str.as_str()),
                    DatumWithOid::from(tx_i64),
                    DatumWithOid::from(delta_rows),
                    DatumWithOid::from(apply_ms),
                    DatumWithOid::from(view.view_id),
                ],
                &ctx,
            )?;
            Ok(())
        });
        if res.is_err() {
            self.evict_view(view.view_id);
        }
        res
    }
}

fn apply_deltas_with_client(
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

    let mut delete_keys: Vec<KeyRef<'_>> = Vec::new();
    let mut upsert_rows: Vec<&Row> = Vec::new();
    for (key, (has_del, ins_row)) in grouped {
        match (has_del, ins_row) {
            (true, None) => delete_keys.push(key),
            (_, Some(row)) => upsert_rows.push(row),
            (false, None) => {}
        }
    }

    if !delete_keys.is_empty() {
        exec_keyed_deletes(sink, client, view_id, target_q, cols, key_cols, delete_keys)?;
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
        | PgType::Uuid => {
            format!("${param_idx}::text[]::{}[]", pg_type.sql_name())
        }
    }
}

fn build_batch_insert_sql(target_q: &str, cols: &[ColumnSpec]) -> String {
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

fn build_bag_delete_sql(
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
            join_preds.push(format!("t.{ident} = {alias}"));
            part_cols.push(alias);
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

fn build_keyed_delete_sql(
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

fn build_keyed_upsert_sql(target_q: &str, cols: &[ColumnSpec], key_cols: &[usize]) -> String {
    let base = build_batch_insert_sql(target_q, cols);
    let key_idents: Vec<String> = key_cols
        .iter()
        .map(|&i| quote_ident(&cols[i].name))
        .collect();
    let key_set: HashSet<usize> = key_cols.iter().copied().collect();
    let update_sets: Vec<String> = cols
        .iter()
        .enumerate()
        .filter(|(i, _)| !key_set.contains(i))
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
