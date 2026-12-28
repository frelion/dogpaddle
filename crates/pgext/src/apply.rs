//! Cold-start exported snapshot scanning, `pgoutput` -> `TableMutation`
//! decoding, and atomic SPI delta application (`target_table` + `applied_lsn`).

use std::collections::HashMap;

use dogpaddle_engine::{
    MvpTable, OldTupleKind, PgOutputMessage, PgType, RelationMsg, Row, RowPatch, TableMutation,
    TupleField, Value,
};
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

use crate::catalog::{MvpViewDef, quote_qualified};
use crate::repl::{PgConn, format_lsn};

/// Scan both source tables at the exact exported logical replication snapshot
/// using a dedicated read-only `libpq` connection (`REPEATABLE READ READ ONLY`),
/// parsing all column values with the exact same text parser used for `pgoutput`.
pub fn scan_mvp_snapshot(
    sql_conninfo: &str,
    snapshot_name: &str,
    def: &MvpViewDef,
) -> Result<Vec<(MvpTable, TableMutation)>, String> {
    if snapshot_name.is_empty()
        || !snapshot_name
            .bytes()
            .all(|b| b.is_ascii_hexdigit() || b == b'-')
    {
        return Err(format!("invalid exported snapshot name '{snapshot_name}'"));
    }

    let conn = PgConn::connect(sql_conninfo)?;
    conn.exec_ok("BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")?;
    conn.exec_ok(&format!("SET TRANSACTION SNAPSHOT '{snapshot_name}'"))?;

    let mut mutations = Vec::new();

    // 1. Scan customers: (id: int8, name: text, tier: text)
    let cust_q = quote_qualified(&def.customers_schema, &def.customers_table);
    let cust_res = conn.exec_ok(&format!(
        "SELECT id::text, name::text, tier::text FROM {cust_q}"
    ))?;
    for row_idx in 0..cust_res.ntuples() {
        let id = match cust_res.get_str(row_idx, 0) {
            Some(s) => PgType::Int8.parse_text(&s).map_err(|e| e.to_string())?,
            None => return Err("customers.id cannot be NULL".to_string()),
        };
        let name = match cust_res.get_str(row_idx, 1) {
            Some(s) => Value::Text(s),
            None => Value::Null,
        };
        let tier = match cust_res.get_str(row_idx, 2) {
            Some(s) => Value::Text(s),
            None => Value::Null,
        };
        let pk = Row::new(vec![id.clone()]);
        let row = Row::new(vec![id, name, tier]);
        mutations.push((MvpTable::Customers, TableMutation::Insert { pk, row }));
    }

    // 2. Scan orders: (id: int8, customer_id: int8, status: text, amount: numeric)
    let ord_q = quote_qualified(&def.orders_schema, &def.orders_table);
    let ord_res = conn.exec_ok(&format!(
        "SELECT id::text, customer_id::text, status::text, amount::text FROM {ord_q}"
    ))?;
    for row_idx in 0..ord_res.ntuples() {
        let id = match ord_res.get_str(row_idx, 0) {
            Some(s) => PgType::Int8.parse_text(&s).map_err(|e| e.to_string())?,
            None => return Err("orders.id cannot be NULL".to_string()),
        };
        let customer_id = match ord_res.get_str(row_idx, 1) {
            Some(s) => PgType::Int8.parse_text(&s).map_err(|e| e.to_string())?,
            None => Value::Null,
        };
        let status = match ord_res.get_str(row_idx, 2) {
            Some(s) => Value::Text(s),
            None => Value::Null,
        };
        let amount = match ord_res.get_str(row_idx, 3) {
            Some(s) => PgType::Numeric.parse_text(&s).map_err(|e| e.to_string())?,
            None => Value::Null,
        };
        let pk = Row::new(vec![id.clone()]);
        let row = Row::new(vec![id, customer_id, status, amount]);
        mutations.push((MvpTable::Orders, TableMutation::Insert { pk, row }));
    }

    conn.exec_ok("COMMIT")?;
    Ok(mutations)
}

/// Column index mapping resolved from `pgoutput` `'R'` (`RelationMsg`).
#[derive(Debug, Clone)]
pub struct MappedRelation {
    pub table: MvpTable,
    /// Indices into `pgoutput` `TupleData` in canonical MVP column order:
    /// - Customers: `[id_idx, name_idx, tier_idx]`
    /// - Orders:    `[id_idx, customer_id_idx, status_idx, amount_idx]`
    pub col_indices: Vec<usize>,
    pub col_types: Vec<PgType>,
}

impl MappedRelation {
    pub fn from_relation_msg(rel: &RelationMsg, def: &MvpViewDef) -> Result<Option<Self>, String> {
        let (table, expected): (MvpTable, &[(&str, PgType)]) = if rel.rel_id == def.customers_relid
        {
            (
                MvpTable::Customers,
                &[
                    ("id", PgType::Int8),
                    ("name", PgType::Text),
                    ("tier", PgType::Text),
                ],
            )
        } else if rel.rel_id == def.orders_relid {
            (
                MvpTable::Orders,
                &[
                    ("id", PgType::Int8),
                    ("customer_id", PgType::Int8),
                    ("status", PgType::Text),
                    ("amount", PgType::Numeric),
                ],
            )
        } else {
            return Ok(None);
        };

        let mut col_indices = Vec::with_capacity(expected.len());
        let mut col_types = Vec::with_capacity(expected.len());
        for &(name, ty) in expected {
            let idx = rel
                .columns
                .iter()
                .position(|c| c.name == name)
                .ok_or_else(|| {
                    format!(
                        "schema drift detected on {}.{} (relid {}): missing column '{}'",
                        rel.namespace, rel.name, rel.rel_id, name
                    )
                })?;
            col_indices.push(idx);
            col_types.push(ty);
        }

        // Verify PK column (index 0 in expected) is marked as part of replica identity
        // unless REPLICA IDENTITY FULL ('f') is set.
        if rel.replica_identity != b'f' && !rel.columns[col_indices[0]].is_key() {
            return Err(format!(
                "source table {}.{} replica identity does not include primary key 'id'",
                rel.namespace, rel.name
            ));
        }

        Ok(Some(Self {
            table,
            col_indices,
            col_types,
        }))
    }

    fn parse_patch(&self, tuple: &[TupleField]) -> Result<RowPatch, String> {
        let mut cols = Vec::with_capacity(self.col_indices.len());
        for (&idx, &ty) in self.col_indices.iter().zip(self.col_types.iter()) {
            let field = tuple
                .get(idx)
                .ok_or_else(|| format!("pgoutput tuple missing column index {idx}"))?;
            match field {
                TupleField::Null => cols.push(Some(Value::Null)),
                TupleField::UnchangedToast => cols.push(None),
                TupleField::Text(s) => {
                    let v = ty.parse_text(s).map_err(|e| e.to_string())?;
                    cols.push(Some(v));
                }
                TupleField::Binary(_) => {
                    return Err("binary pgoutput tuple format is not supported".to_string());
                }
            }
        }
        Ok(RowPatch::new(cols))
    }

    fn parse_pk(&self, tuple: &[TupleField]) -> Result<Row, String> {
        let idx = self.col_indices[0];
        let field = tuple
            .get(idx)
            .ok_or_else(|| format!("pgoutput key tuple missing PK column index {idx}"))?;
        match field {
            TupleField::Text(s) => {
                let v = self.col_types[0].parse_text(s).map_err(|e| e.to_string())?;
                Ok(Row::new(vec![v]))
            }
            TupleField::Null => Err("primary key column cannot be NULL in pgoutput".to_string()),
            TupleField::UnchangedToast => {
                Err("primary key column unexpectedly marked as unchanged TOAST".to_string())
            }
            TupleField::Binary(_) => {
                Err("binary pgoutput key tuple format is not supported".to_string())
            }
        }
    }
}

/// Action decided after decoding a single `pgoutput` DML message inside a transaction.
pub enum DecodedDml {
    Mutation(MvpTable, TableMutation),
    TruncateSource,
    Ignore,
}

/// Translate one decoded `pgoutput` DML message into a [`TableMutation`] or resync signal.
pub fn decode_mvp_dml(
    msg: PgOutputMessage,
    relations: &mut HashMap<u32, MappedRelation>,
    def: &MvpViewDef,
) -> Result<DecodedDml, String> {
    match msg {
        PgOutputMessage::Relation(rel) => {
            if let Some(mapped) = MappedRelation::from_relation_msg(&rel, def)? {
                relations.insert(rel.rel_id, mapped);
            }
            Ok(DecodedDml::Ignore)
        }
        PgOutputMessage::Insert { rel_id, new_tuple } => {
            let Some(mapped) = relations.get(&rel_id) else {
                return Ok(DecodedDml::Ignore);
            };
            let patch = mapped.parse_patch(&new_tuple)?;
            let row = patch.into_full_row().ok_or_else(|| {
                "INSERT tuple unexpectedly contained unchanged TOAST placeholder".to_string()
            })?;
            let pk = Row::new(vec![row.get(0).clone()]);
            Ok(DecodedDml::Mutation(
                mapped.table,
                TableMutation::Insert { pk, row },
            ))
        }
        PgOutputMessage::Update {
            rel_id,
            old_tuple,
            new_tuple,
        } => {
            let Some(mapped) = relations.get(&rel_id) else {
                return Ok(DecodedDml::Ignore);
            };
            let new_patch = mapped.parse_patch(&new_tuple)?;
            let new_pk = match new_patch.0.first().and_then(Option::as_ref) {
                Some(v) if !v.is_null() => Row::new(vec![v.clone()]),
                _ => return Err("UPDATE new tuple missing non-null primary key".to_string()),
            };

            if let Some((_kind, old_fields)) = old_tuple {
                let old_pk = mapped.parse_pk(&old_fields)?;
                if old_pk != new_pk {
                    // Primary key changed. Fail-closed if an unchanged TOAST column
                    // was omitted (trigger resync rather than silently corrupting).
                    let Some(full_row) = new_patch.into_full_row() else {
                        return Ok(DecodedDml::TruncateSource);
                    };
                    return Ok(DecodedDml::Mutation(
                        mapped.table,
                        TableMutation::ReplaceKey {
                            old_pk,
                            new_pk,
                            row: full_row,
                        },
                    ));
                }
            }

            Ok(DecodedDml::Mutation(
                mapped.table,
                TableMutation::Update {
                    pk: new_pk,
                    patch: new_patch,
                },
            ))
        }
        PgOutputMessage::Delete {
            rel_id,
            old_kind: OldTupleKind::Key | OldTupleKind::Full,
            old_tuple,
        } => {
            let Some(mapped) = relations.get(&rel_id) else {
                return Ok(DecodedDml::Ignore);
            };
            let pk = mapped.parse_pk(&old_tuple)?;
            Ok(DecodedDml::Mutation(
                mapped.table,
                TableMutation::Delete { pk },
            ))
        }
        PgOutputMessage::Truncate { rel_ids, .. } => {
            if rel_ids
                .iter()
                .any(|&id| id == def.customers_relid || id == def.orders_relid)
            {
                Ok(DecodedDml::TruncateSource)
            } else {
                Ok(DecodedDml::Ignore)
            }
        }
        PgOutputMessage::Begin { .. }
        | PgOutputMessage::Commit { .. }
        | PgOutputMessage::Origin { .. }
        | PgOutputMessage::Type { .. }
        | PgOutputMessage::Message { .. } => Ok(DecodedDml::Ignore),
    }
}

/// Atomically replace the target table contents with the initial cold-start
/// snapshot output AND record `status = 'active', applied_lsn = consistent_point`
/// in the exact same PostgreSQL SPI transaction.
pub fn apply_initial_snapshot_tx(
    view_id: i64,
    target_schema: &str,
    target_table: &str,
    deltas: &[(Row, i64)],
    consistent_point: u64,
) -> Result<(), String> {
    let target_q = quote_qualified(target_schema, target_table);
    let lsn_str = format_lsn(consistent_point);

    Spi::connect_mut(|client| {
        client.update(&format!("DELETE FROM {target_q}"), None, &[])?;
        for (row, weight) in deltas {
            if *weight < 0 {
                return Err(spi::Error::InvalidPosition);
            }
            for _ in 0..*weight {
                insert_output_row(client, &target_q, row)?;
            }
        }
        client.update(
            "UPDATE dogpaddle.views
             SET status = 'active', applied_lsn = $1::pg_lsn, last_error = NULL, updated_at = now()
             WHERE view_id = $2",
            None,
            &[
                DatumWithOid::from(lsn_str.as_str()),
                DatumWithOid::from(view_id),
            ],
        )?;
        Ok::<_, spi::Error>(())
    })
    .map_err(|e| format!("failed to commit initial snapshot for view {view_id}: {e}"))
}

/// Atomically apply one source transaction's consolidated DBSP output deltas
/// to `target_table` AND advance `dogpaddle.views.applied_lsn = end_lsn` in
/// the exact same PostgreSQL SPI transaction.
pub fn apply_incremental_deltas_tx(
    view_id: i64,
    target_schema: &str,
    target_table: &str,
    deltas: &[(Row, i64)],
    end_lsn: u64,
) -> Result<(), String> {
    let target_q = quote_qualified(target_schema, target_table);
    let lsn_str = format_lsn(end_lsn);

    // Apply all retractions first, then insertions, verifying exact row counts.
    let result: Result<Result<(), String>, spi::Error> = Spi::connect_mut(|client| {
        for (row, weight) in deltas {
            if *weight < 0 {
                let to_delete = -*weight;
                let deleted = delete_output_rows(client, &target_q, row, to_delete)?;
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
                    insert_output_row(client, &target_q, row)?;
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
                DatumWithOid::from(view_id),
            ],
        )?;
        Ok(Ok(()))
    });

    match result {
        Ok(Ok(())) => Ok(()),
        Ok(Err(mismatch)) => Err(mismatch),
        Err(e) => Err(format!(
            "failed to apply incremental deltas at LSN {lsn_str} for view {view_id}: {e}"
        )),
    }
}

fn unpack_mvp_output_row(
    row: &Row,
) -> (i64, Option<&str>, Option<&str>, i64, i64, Option<String>) {
    let customer_id = row.get(0).as_i64().expect("output col 0 customer_id int8");
    let customer_name = row.get(1).as_str();
    let customer_tier = row.get(2).as_str();
    let order_count = row.get(3).as_i64().expect("output col 3 order_count int8");
    let non_null_amount_count = row
        .get(4)
        .as_i64()
        .expect("output col 4 non_null_amount_count int8");
    let total_amount = row.get(5).as_numeric().map(|n| n.to_pg_string());
    (
        customer_id,
        customer_name,
        customer_tier,
        order_count,
        non_null_amount_count,
        total_amount,
    )
}

fn insert_output_row(
    client: &mut spi::SpiClient<'_>,
    target_q: &str,
    row: &Row,
) -> Result<(), spi::Error> {
    let (cid, cname, ctier, cnt, nn_cnt, total_amt) = unpack_mvp_output_row(row);
    client.update(
        &format!(
            "INSERT INTO {target_q}
                (customer_id, customer_name, customer_tier, order_count, non_null_amount_count, total_amount)
             VALUES ($1, $2, $3, $4, $5, $6::numeric)"
        ),
        None,
        &[
            DatumWithOid::from(cid),
            DatumWithOid::from(cname),
            DatumWithOid::from(ctier),
            DatumWithOid::from(cnt),
            DatumWithOid::from(nn_cnt),
            DatumWithOid::from(total_amt.as_deref()),
        ],
    )?;
    Ok(())
}

fn delete_output_rows(
    client: &mut spi::SpiClient<'_>,
    target_q: &str,
    row: &Row,
    limit: i64,
) -> Result<usize, spi::Error> {
    let (cid, cname, ctier, cnt, nn_cnt, total_amt) = unpack_mvp_output_row(row);
    let table = client.update(
        &format!(
            "DELETE FROM {target_q}
             WHERE ctid IN (
                 SELECT ctid FROM {target_q}
                 WHERE customer_id IS NOT DISTINCT FROM $1
                   AND customer_name IS NOT DISTINCT FROM $2
                   AND customer_tier IS NOT DISTINCT FROM $3
                   AND order_count IS NOT DISTINCT FROM $4
                   AND non_null_amount_count IS NOT DISTINCT FROM $5
                   AND total_amount IS NOT DISTINCT FROM $6::numeric
                 LIMIT $7
             )"
        ),
        None,
        &[
            DatumWithOid::from(cid),
            DatumWithOid::from(cname),
            DatumWithOid::from(ctier),
            DatumWithOid::from(cnt),
            DatumWithOid::from(nn_cnt),
            DatumWithOid::from(total_amt.as_deref()),
            DatumWithOid::from(limit),
        ],
    )?;
    Ok(table.len())
}
