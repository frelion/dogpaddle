//! `SpiDeltaSink` prepared-statement cache and atomic `DeltaSink` transactions.

use std::cell::RefCell;
use std::collections::HashMap;

use dogpaddle_core::ports::{
    DeltaSink, DeltaStreamProducer, InitialLoadPopulate, ViewRecord, ViewStatus,
};
use dogpaddle_core::protocol::Lsn;
use dogpaddle_core::types::Row;
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

use crate::catalog::quote_qualified;
use crate::kernel::shmem;
use crate::kernel::spi_tx::run_bgw_spi_mut;

use super::apply::apply_deltas_with_client;

const MAX_CACHED_PLANS: usize = 256;

#[derive(Debug, Hash, PartialEq, Eq)]
pub(super) enum PlanCacheKey {
    UpdateAppliedLsn,
    BatchInsert(i64),
    KeyedUpdate(i64),
    KeyedUpsert(i64),
    KeyedDelete(i64, Vec<bool>),
    BagDelete(i64, Vec<bool>),
}

impl PlanCacheKey {
    fn matches_view(&self, view_id: i64) -> bool {
        match self {
            Self::UpdateAppliedLsn => false,
            Self::BatchInsert(id)
            | Self::KeyedUpdate(id)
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
    pub(super) fn evict_view(&self, view_id: i64) {
        self.plans.borrow_mut().retain(|k, _| !k.matches_view(view_id));
    }

    pub(super) fn ensure_plan(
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

    pub(super) fn exec_cached<'a>(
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
            let rows = client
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
                     WHERE view_id = $5 AND status NOT IN ('dropping', 'invalid', 'paused')",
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
            if rows.is_empty() {
                return Err(format!(
                    "view {} was dropped or invalidated during bootstrap",
                    view.view_id
                ));
            }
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
                     WHERE view_id = $5 AND status = 'active'"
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
            let updated = self.exec_cached(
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
            if updated == 0 {
                return Err(format!(
                    "view {} is no longer active; rolling back incremental apply",
                    view.view_id
                ));
            }
            Ok(())
        });
        if res.is_err() {
            self.evict_view(view.view_id);
        }
        res
    }
}

