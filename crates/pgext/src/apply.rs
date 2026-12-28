//! Generic schema-driven snapshot scanning, `pgoutput` -> [`SourceMutation`]
//! translation (supporting both PK tables and non-PK `REPLICA IDENTITY FULL`
//! bag tables), and atomic SPI delta application for any [`LogicalPlan`].

use std::collections::HashMap;

use dogpaddle_engine::{
    ColumnSpec, LogicalPlan, OldTupleKind, PgOutputMessage, PgType, RelationMsg, Row, RowPatch,
    SourceMutation, SourceTableSpec, TupleField, Value,
};
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

use crate::catalog::{quote_ident, quote_qualified};
use crate::planner::{pg_oid_to_type, pg_type_to_sql};
use crate::repl::{PgConn, format_lsn};

/// Scan all source tables referenced by `plan` at the exact exported logical
/// replication snapshot using a dedicated `REPEATABLE READ READ ONLY` `libpq`
/// connection.
pub fn scan_plan_snapshot(
    sql_conninfo: &str,
    snapshot_name: &str,
    plan: &LogicalPlan,
) -> Result<Vec<(usize, SourceMutation)>, String> {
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

    for src in &plan.sources {
        let tbl_q = quote_qualified(&src.schema, &src.table);
        let select_cols: Vec<String> = src
            .columns
            .iter()
            .map(|c| format!("{}::text", quote_ident(&c.name)))
            .collect();
        let sql = format!("SELECT {} FROM {tbl_q}", select_cols.join(", "));
        let res = conn.exec_ok(&sql)?;

        for row_idx in 0..res.ntuples() {
            let mut vals = Vec::with_capacity(src.columns.len());
            for (col_idx, col) in src.columns.iter().enumerate() {
                let val = match res.get_str(row_idx, col_idx as i32) {
                    Some(s) => col.pg_type.parse_text(&s).map_err(|e| e.to_string())?,
                    None => Value::Null,
                };
                vals.push(val);
            }
            let row = Row::new(vals);

            if let Some(pk_indices) = &src.pk_col_indices {
                let mut pk_vals = Vec::with_capacity(pk_indices.len());
                for &pi in pk_indices {
                    let v = row.get(pi).clone();
                    if v.is_null() {
                        return Err(format!(
                            "PK column '{}' on {}.{} unexpectedly NULL",
                            src.columns[pi].name, src.schema, src.table
                        ));
                    }
                    pk_vals.push(v);
                }
                mutations.push((
                    src.source_id,
                    SourceMutation::MapInsert {
                        pk: Row::new(pk_vals),
                        row,
                    },
                ));
            } else {
                mutations.push((src.source_id, SourceMutation::BagDelta { row, weight: 1 }));
            }
        }
    }

    conn.exec_ok("COMMIT")?;
    Ok(mutations)
}

/// Column index mapping resolved from `pgoutput` `'R'` (`RelationMsg`) for one
/// physical source table.
#[derive(Debug, Clone)]
pub struct MappedSourceRelation {
    pub source_id: usize,
    pub col_indices: Vec<usize>,
    pub col_types: Vec<PgType>,
    pub pk_col_indices: Option<Vec<usize>>,
}

impl MappedSourceRelation {
    pub fn from_relation_msg(
        rel: &RelationMsg,
        plan: &LogicalPlan,
    ) -> Result<Option<Self>, String> {
        let Some(src) = plan.sources.iter().find(|s| s.relid == rel.rel_id) else {
            return Ok(None);
        };
        Self::bind_source(rel, src).map(Some)
    }

    fn bind_source(rel: &RelationMsg, src: &SourceTableSpec) -> Result<Self, String> {
        let mut col_indices = Vec::with_capacity(src.columns.len());
        let mut col_types = Vec::with_capacity(src.columns.len());

        for expected in &src.columns {
            let idx = rel
                .columns
                .iter()
                .position(|c| c.name == expected.name)
                .ok_or_else(|| {
                    format!(
                        "schema drift on {}.{} (relid {}): missing column '{}'",
                        rel.namespace, rel.name, rel.rel_id, expected.name
                    )
                })?;
            let wire_type = pg_oid_to_type(pg_sys::Oid::from(rel.columns[idx].type_oid))
                .map_err(|e| {
                    format!(
                        "schema drift on {}.{} column '{}': {e}",
                        rel.namespace, rel.name, expected.name
                    )
                })?;
            if wire_type != expected.pg_type {
                return Err(format!(
                    "schema drift on {}.{} column '{}': type changed from {:?} to {:?}",
                    rel.namespace, rel.name, expected.name, expected.pg_type, wire_type
                ));
            }
            col_indices.push(idx);
            col_types.push(expected.pg_type);
        }

        if let Some(pk_indices) = &src.pk_col_indices {
            if rel.replica_identity != b'f' {
                for &pi in pk_indices {
                    if !rel.columns[col_indices[pi]].is_key() {
                        return Err(format!(
                            "replica identity drift on {}.{}: primary key column '{}' is not in replica identity",
                            rel.namespace, rel.name, src.columns[pi].name
                        ));
                    }
                }
            }
        } else if rel.replica_identity != b'f' {
            return Err(format!(
                "replica identity drift on non-PK bag table {}.{}: requires REPLICA IDENTITY FULL ('f'), got '{}'",
                rel.namespace, rel.name, rel.replica_identity as char
            ));
        }

        Ok(Self {
            source_id: src.source_id,
            col_indices,
            col_types,
            pk_col_indices: src.pk_col_indices.clone(),
        })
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

    fn parse_pk_from_tuple(&self, tuple: &[TupleField], pk_indices: &[usize]) -> Result<Row, String> {
        let mut pk_vals = Vec::with_capacity(pk_indices.len());
        for &pi in pk_indices {
            let wire_idx = self.col_indices[pi];
            let field = tuple
                .get(wire_idx)
                .ok_or_else(|| format!("pgoutput key tuple missing PK column index {wire_idx}"))?;
            match field {
                TupleField::Text(s) => {
                    let v = self.col_types[pi].parse_text(s).map_err(|e| e.to_string())?;
                    pk_vals.push(v);
                }
                TupleField::Null => {
                    return Err("primary key column cannot be NULL in pgoutput".to_string());
                }
                TupleField::UnchangedToast => {
                    return Err(
                        "primary key column unexpectedly marked as unchanged TOAST".to_string()
                    );
                }
                TupleField::Binary(_) => {
                    return Err("binary pgoutput key tuple format is not supported".to_string());
                }
            }
        }
        Ok(Row::new(pk_vals))
    }

    fn extract_pk_from_patch(patch: &RowPatch, pk_indices: &[usize]) -> Result<Row, String> {
        let mut pk_vals = Vec::with_capacity(pk_indices.len());
        for &pi in pk_indices {
            match patch.0.get(pi).and_then(Option::as_ref) {
                Some(v) if !v.is_null() => pk_vals.push(v.clone()),
                _ => return Err("UPDATE new tuple missing non-null primary key".to_string()),
            }
        }
        Ok(Row::new(pk_vals))
    }
}

/// Outcome of decoding a single `pgoutput` message for a dynamic [`LogicalPlan`].
pub enum DecodedPlanDml {
    Mutations(Vec<(usize, SourceMutation)>),
    NeedsResync,
    SchemaDrift(String),
    Ignore,
}

/// Translate one decoded `pgoutput` message into zero, one, or two
/// `(source_id, SourceMutation)` items.
pub fn decode_plan_dml(
    msg: PgOutputMessage,
    relations: &mut HashMap<u32, MappedSourceRelation>,
    plan: &LogicalPlan,
) -> Result<DecodedPlanDml, String> {
    match msg {
        PgOutputMessage::Relation(rel) => match MappedSourceRelation::from_relation_msg(&rel, plan)
        {
            Ok(Some(mapped)) => {
                relations.insert(rel.rel_id, mapped);
                Ok(DecodedPlanDml::Ignore)
            }
            Ok(None) => Ok(DecodedPlanDml::Ignore),
            Err(drift) => Ok(DecodedPlanDml::SchemaDrift(drift)),
        },
        PgOutputMessage::Insert { rel_id, new_tuple } => {
            let Some(mapped) = relations.get(&rel_id) else {
                return Ok(DecodedPlanDml::Ignore);
            };
            let patch = mapped.parse_patch(&new_tuple)?;
            let row = patch.into_full_row().ok_or_else(|| {
                "INSERT tuple unexpectedly contained unchanged TOAST placeholder".to_string()
            })?;
            let mutation = if let Some(pk_indices) = &mapped.pk_col_indices {
                let pk = Row::new(pk_indices.iter().map(|&i| row.get(i).clone()).collect());
                SourceMutation::MapInsert { pk, row }
            } else {
                SourceMutation::BagDelta { row, weight: 1 }
            };
            Ok(DecodedPlanDml::Mutations(vec![(mapped.source_id, mutation)]))
        }
        PgOutputMessage::Update {
            rel_id,
            old_tuple,
            new_tuple,
        } => {
            let Some(mapped) = relations.get(&rel_id) else {
                return Ok(DecodedPlanDml::Ignore);
            };
            let new_patch = mapped.parse_patch(&new_tuple)?;

            if let Some(pk_indices) = &mapped.pk_col_indices {
                let new_pk = MappedSourceRelation::extract_pk_from_patch(&new_patch, pk_indices)?;
                if let Some((_kind, old_fields)) = old_tuple {
                    let old_pk = mapped.parse_pk_from_tuple(&old_fields, pk_indices)?;
                    if old_pk != new_pk {
                        // PK changed; fail-closed by resyncing if an unchanged TOAST column was omitted.
                        let Some(full_row) = new_patch.into_full_row() else {
                            return Ok(DecodedPlanDml::NeedsResync);
                        };
                        return Ok(DecodedPlanDml::Mutations(vec![(
                            mapped.source_id,
                            SourceMutation::MapReplaceKey {
                                old_pk,
                                new_pk,
                                row: full_row,
                            },
                        )]));
                    }
                }
                Ok(DecodedPlanDml::Mutations(vec![(
                    mapped.source_id,
                    SourceMutation::MapUpdate {
                        pk: new_pk,
                        patch: new_patch,
                    },
                )]))
            } else {
                // Non-PK Bag table (REPLICA IDENTITY FULL): old_tuple MUST be full ('O').
                let Some((OldTupleKind::Full, old_fields)) = old_tuple else {
                    return Ok(DecodedPlanDml::SchemaDrift(
                        "non-PK bag table UPDATE arrived without full old tuple (REPLICA IDENTITY FULL required)"
                            .to_string(),
                    ));
                };
                let old_row = mapped.parse_patch(&old_fields)?.into_full_row().ok_or_else(
                    || "REPLICA IDENTITY FULL old tuple unexpectedly had unchanged TOAST".to_string(),
                )?;
                let mut new_row = old_row.clone();
                new_patch.apply_to(&mut new_row);
                Ok(DecodedPlanDml::Mutations(vec![
                    (
                        mapped.source_id,
                        SourceMutation::BagDelta {
                            row: old_row,
                            weight: -1,
                        },
                    ),
                    (
                        mapped.source_id,
                        SourceMutation::BagDelta {
                            row: new_row,
                            weight: 1,
                        },
                    ),
                ]))
            }
        }
        PgOutputMessage::Delete {
            rel_id,
            old_kind,
            old_tuple,
        } => {
            let Some(mapped) = relations.get(&rel_id) else {
                return Ok(DecodedPlanDml::Ignore);
            };
            if let Some(pk_indices) = &mapped.pk_col_indices {
                let pk = mapped.parse_pk_from_tuple(&old_tuple, pk_indices)?;
                Ok(DecodedPlanDml::Mutations(vec![(
                    mapped.source_id,
                    SourceMutation::MapDelete { pk },
                )]))
            } else {
                if old_kind != OldTupleKind::Full {
                    return Ok(DecodedPlanDml::SchemaDrift(
                        "non-PK bag table DELETE arrived without full old tuple (REPLICA IDENTITY FULL required)"
                            .to_string(),
                    ));
                }
                let old_row = mapped.parse_patch(&old_tuple)?.into_full_row().ok_or_else(
                    || "REPLICA IDENTITY FULL DELETE tuple unexpectedly had unchanged TOAST".to_string(),
                )?;
                Ok(DecodedPlanDml::Mutations(vec![(
                    mapped.source_id,
                    SourceMutation::BagDelta {
                        row: old_row,
                        weight: -1,
                    },
                )]))
            }
        }
        PgOutputMessage::Truncate { rel_ids, .. } => {
            if rel_ids
                .iter()
                .any(|&id| plan.sources.iter().any(|s| s.relid == id))
            {
                Ok(DecodedPlanDml::NeedsResync)
            } else {
                Ok(DecodedPlanDml::Ignore)
            }
        }
        PgOutputMessage::Begin { .. }
        | PgOutputMessage::Commit { .. }
        | PgOutputMessage::Origin { .. }
        | PgOutputMessage::Type { .. }
        | PgOutputMessage::Message { .. } => Ok(DecodedPlanDml::Ignore),
    }
}

/// Atomically replace the target streaming table contents with the initial
/// cold-start snapshot output AND record `status = 'active'`,
/// `applied_lsn = consistent_point`, and optional initial checkpoint metadata
/// in the exact same PostgreSQL SPI transaction.
pub fn apply_plan_initial_tx(
    view_id: i64,
    target_schema: &str,
    target_table: &str,
    output_columns: &[ColumnSpec],
    deltas: &[(Row, i64)],
    consistent_point: u64,
    checkpoint_uuid: Option<&str>,
) -> Result<(), String> {
    let target_q = quote_qualified(target_schema, target_table);
    let lsn_str = format_lsn(consistent_point);
    let cp_lsn_str = checkpoint_uuid.map(|_| lsn_str.as_str());
    let insert_sql = build_insert_sql(&target_q, output_columns);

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
                exec_insert_row(client, &insert_sql, output_columns, row)?;
            }
        }
        client.update(
            "UPDATE dogpaddle.views
             SET status = 'active',
                 applied_lsn = $1::pg_lsn,
                 checkpoint_lsn = $2::pg_lsn,
                 checkpoint_uuid = $3,
                 last_error = NULL,
                 updated_at = now()
             WHERE view_id = $4",
            None,
            &[
                DatumWithOid::from(lsn_str.as_str()),
                DatumWithOid::from(cp_lsn_str),
                DatumWithOid::from(checkpoint_uuid),
                DatumWithOid::from(view_id),
            ],
        )?;
        Ok(Ok(()))
    });

    match outcome {
        Ok(Ok(())) => Ok(()),
        Ok(Err(msg)) => Err(msg),
        Err(e) => Err(format!(
            "failed to commit initial snapshot for view {view_id}: {e}"
        )),
    }
}

/// Atomically apply one source transaction's consolidated DBSP output deltas
/// to `target_table` AND advance `dogpaddle.views.applied_lsn = end_lsn` in
/// the exact same PostgreSQL SPI transaction.
pub fn apply_plan_deltas_tx(
    view_id: i64,
    target_schema: &str,
    target_table: &str,
    output_columns: &[ColumnSpec],
    deltas: &[(Row, i64)],
    end_lsn: u64,
) -> Result<(), String> {
    let target_q = quote_qualified(target_schema, target_table);
    let lsn_str = format_lsn(end_lsn);
    let insert_sql = build_insert_sql(&target_q, output_columns);
    let delete_sql = build_delete_sql(&target_q, output_columns);

    let outcome: Result<Result<(), String>, spi::Error> = Spi::connect_mut(|client| {
        client.update("SET LOCAL dogpaddle.internal_apply = 'on'", None, &[])?;

        // Retract all negative-weight rows first, verifying exact rowcounts.
        for (row, weight) in deltas {
            if *weight < 0 {
                let to_delete = -*weight;
                let deleted =
                    exec_delete_rows(client, &delete_sql, output_columns, row, to_delete)?;
                if deleted != to_delete as usize {
                    return Ok(Err(format!(
                        "retraction rowcount mismatch on {target_q}: expected {to_delete}, deleted {deleted} for row {row:?}"
                    )));
                }
            }
        }

        // Insert all positive-weight rows.
        for (row, weight) in deltas {
            if *weight > 0 {
                for _ in 0..*weight {
                    exec_insert_row(client, &insert_sql, output_columns, row)?;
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

    match outcome {
        Ok(Ok(())) => Ok(()),
        Ok(Err(mismatch)) => Err(mismatch),
        Err(e) => Err(format!(
            "failed to apply incremental deltas at LSN {lsn_str} for view {view_id}: {e}"
        )),
    }
}

fn build_insert_sql(target_q: &str, cols: &[ColumnSpec]) -> String {
    let col_names: Vec<String> = cols.iter().map(|c| quote_ident(&c.name)).collect();
    let placeholders: Vec<String> = cols
        .iter()
        .enumerate()
        .map(|(i, c)| format!("${}::{}", i + 1, pg_type_to_sql(c.pg_type)))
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
                pg_type_to_sql(c.pg_type)
            )
        })
        .collect();
    let limit_param = cols.len() + 1;
    format!(
        "DELETE FROM {target_q} WHERE ctid IN (SELECT ctid FROM {target_q} WHERE {} LIMIT ${limit_param})",
        preds.join(" AND ")
    )
}

fn value_to_pg_text(val: &Value) -> Option<String> {
    match val {
        Value::Null => None,
        Value::Bool(b) => Some(if *b { "true" } else { "false" }.to_string()),
        Value::Int16(x) => Some(x.to_string()),
        Value::Int32(x) => Some(x.to_string()),
        Value::Int64(x) => Some(x.to_string()),
        Value::Numeric(n) => Some(n.to_pg_string()),
        Value::Text(s) => Some(s.clone()),
        Value::Bytea(bytes) => {
            let mut s = String::with_capacity(2 + bytes.len() * 2);
            s.push_str("\\x");
            for b in bytes {
                use std::fmt::Write;
                let _ = write!(&mut s, "{b:02x}");
            }
            Some(s)
        }
    }
}

fn exec_insert_row(
    client: &mut spi::SpiClient<'_>,
    insert_sql: &str,
    cols: &[ColumnSpec],
    row: &Row,
) -> Result<(), spi::Error> {
    debug_assert_eq!(cols.len(), row.len());
    let text_params: Vec<Option<String>> = row.0.iter().map(value_to_pg_text).collect();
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
    cols: &[ColumnSpec],
    row: &Row,
    limit: i64,
) -> Result<usize, spi::Error> {
    debug_assert_eq!(cols.len(), row.len());
    let text_params: Vec<Option<String>> = row.0.iter().map(value_to_pg_text).collect();
    let mut args: Vec<DatumWithOid<'_>> = text_params
        .iter()
        .map(|opt| DatumWithOid::from(opt.as_deref()))
        .collect();
    args.push(DatumWithOid::from(limit));
    let table = client.update(delete_sql, None, &args)?;
    Ok(table.len())
}
