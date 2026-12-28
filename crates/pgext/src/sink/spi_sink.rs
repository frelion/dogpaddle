//! Parameterized SPI target-table writer implementing `DeltaSink`.
//!
//! Swapping to batched `UNNEST` or PK `UPSERT` in the future requires adding a
//! new `DeltaSink` implementation without touching the protocol or DBSP engine.

use dogpaddle_core::Uuid;
use dogpaddle_core::plan::ColumnSpec;
use dogpaddle_core::ports::{DeltaSink, ViewRecord, ViewStatus};
use dogpaddle_core::protocol::Lsn;
use dogpaddle_core::types::Row;
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

use crate::catalog::{quote_ident, quote_qualified};
use crate::kernel::spi_tx::run_bgw_tx_fallible;

#[derive(Debug, Default, Clone, Copy)]
pub struct SpiDeltaSink;

impl DeltaSink for SpiDeltaSink {
    fn apply_initial_tx(
        &self,
        view: &ViewRecord,
        deltas: &[(Row, i64)],
        consistent_point: Lsn,
        checkpoint_uuid: Option<Uuid>,
    ) -> Result<(), String> {
        let target_q = quote_qualified(&view.target_schema, &view.target_table);
        let cols = &view.plan.output_columns;
        let lsn_str = consistent_point.to_string();
        let cp_uuid_str = checkpoint_uuid.map(|u| u.to_string());
        let cp_lsn_str = cp_uuid_str.as_ref().map(|_| lsn_str.as_str());
        let insert_sql = build_insert_sql(&target_q, cols);

        run_bgw_tx_fallible(|| {
            let outcome: Result<Result<(), String>, spi::Error> = Spi::connect_mut(|client| {
                client.update("SET LOCAL dogpaddle.internal_apply = 'on'", None, &[])?;
                client.update(&format!("DELETE FROM {target_q}"), None, &[])?;
                for (row, weight) in deltas {
                    if *weight < 0 {
                        return Ok(Err(format!(
                            "unexpected negative weight {weight} during cold-start snapshot"
                        )));
                    }
                    for _ in 0..*weight {
                        exec_insert_row(client, &insert_sql, row)?;
                    }
                }
                client.update(
                    "UPDATE dogpaddle.views
                     SET status = $1,
                         applied_lsn = $2::pg_lsn,
                         checkpoint_lsn = $3::pg_lsn,
                         checkpoint_uuid = $4,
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
                )?;
                Ok(Ok(()))
            });
            match outcome {
                Ok(Ok(())) => Ok(()),
                Ok(Err(msg)) => Err(msg),
                Err(e) => Err(format!(
                    "failed to commit initial snapshot for view {}: {e}",
                    view.view_id
                )),
            }
        })
    }

    fn apply_deltas_tx(
        &self,
        view: &ViewRecord,
        deltas: &[(Row, i64)],
        end_lsn: Lsn,
    ) -> Result<(), String> {
        let target_q = quote_qualified(&view.target_schema, &view.target_table);
        let cols = &view.plan.output_columns;
        let lsn_str = end_lsn.to_string();
        let insert_sql = build_insert_sql(&target_q, cols);
        let delete_sql = build_delete_sql(&target_q, cols);

        run_bgw_tx_fallible(|| {
            let outcome: Result<Result<(), String>, spi::Error> = Spi::connect_mut(|client| {
                client.update("SET LOCAL dogpaddle.internal_apply = 'on'", None, &[])?;

                for (row, weight) in deltas {
                    if *weight < 0 {
                        let to_delete = -*weight;
                        let deleted = exec_delete_rows(client, &delete_sql, row, to_delete)?;
                        if deleted != to_delete as usize {
                            return Ok(Err(format!(
                                "retraction rowcount mismatch on {target_q}: expected {to_delete}, deleted {deleted} for row {row:?}"
                            )));
                        }
                    }
                }
                for (row, weight) in deltas {
                    if *weight > 0 {
                        for _ in 0..*weight {
                            exec_insert_row(client, &insert_sql, row)?;
                        }
                    }
                }
                client.update(
                    "UPDATE dogpaddle.views
                     SET applied_lsn = $1::pg_lsn, updated_at = now()
                     WHERE view_id = $2",
                    None,
                    &[
                        DatumWithOid::from(lsn_str.as_str()),
                        DatumWithOid::from(view.view_id),
                    ],
                )?;
                Ok(Ok(()))
            });
            match outcome {
                Ok(Ok(())) => Ok(()),
                Ok(Err(msg)) => Err(msg),
                Err(e) => Err(format!(
                    "failed to apply incremental deltas at LSN {lsn_str} for view {}: {e}",
                    view.view_id
                )),
            }
        })
    }
}

fn build_insert_sql(target_q: &str, cols: &[ColumnSpec]) -> String {
    let col_names: Vec<String> = cols.iter().map(|c| quote_ident(&c.name)).collect();
    let placeholders: Vec<String> = cols
        .iter()
        .enumerate()
        .map(|(i, c)| format!("${}::{}", i + 1, c.pg_type.sql_name()))
        .collect();
    format!(
        "INSERT INTO {target_q} ({}) VALUES ({})",
        col_names.join(", "),
        placeholders.join(", ")
    )
}

fn build_delete_sql(target_q: &str, cols: &[ColumnSpec]) -> String {
    let preds: Vec<String> = cols
        .iter()
        .enumerate()
        .map(|(i, c)| {
            format!(
                "{} IS NOT DISTINCT FROM ${}::{}",
                quote_ident(&c.name),
                i + 1,
                c.pg_type.sql_name()
            )
        })
        .collect();
    let limit_param = cols.len() + 1;
    format!(
        "DELETE FROM {target_q} WHERE ctid IN (SELECT ctid FROM {target_q} WHERE {} LIMIT ${limit_param})",
        preds.join(" AND ")
    )
}

fn exec_insert_row(
    client: &mut spi::SpiClient<'_>,
    insert_sql: &str,
    row: &Row,
) -> Result<(), spi::Error> {
    let text_params: Vec<Option<String>> = row.0.iter().map(|v| v.to_pg_text()).collect();
    let args: Vec<DatumWithOid<'_>> = text_params
        .iter()
        .map(|opt| DatumWithOid::from(opt.as_deref()))
        .collect();
    client.update(insert_sql, None, &args)?;
    Ok(())
}

fn exec_delete_rows(
    client: &mut spi::SpiClient<'_>,
    delete_sql: &str,
    row: &Row,
    limit: i64,
) -> Result<usize, spi::Error> {
    let text_params: Vec<Option<String>> = row.0.iter().map(|v| v.to_pg_text()).collect();
    let mut args: Vec<DatumWithOid<'_>> = text_params
        .iter()
        .map(|opt| DatumWithOid::from(opt.as_deref()))
        .collect();
    args.push(DatumWithOid::from(limit));
    let table = client.update(delete_sql, None, &args)?;
    Ok(table.len())
}
