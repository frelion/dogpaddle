//! Pure-Rust mapping from decoded `pgoutput` messages to [`SourceMutation`]s,
//! including fail-closed schema-drift and replica-identity verification.

use std::collections::{HashMap, HashSet};

use crate::plan::{LogicalPlan, SourceMutation, SourceTableSpec};
use crate::types::{PgType, Row, RowPatch, Value};

use super::{OldTupleKind, PgOutputMessage, RelationMsg, TupleField};

/// Per-view cache mapping runtime `pgoutput` relation OIDs to either a bound
/// [`MappedSourceRelation`] or an ignored unrelated table.
#[derive(Debug, Default, Clone)]
pub struct RelationCache {
    mapped: HashMap<u32, MappedSourceRelation>,
    ignored: HashSet<u32>,
}

impl RelationCache {
    /// Return `false` only when every `rel_id` in the tx is already known unrelated.
    pub fn is_tx_relevant(&self, rel_ids: &[u32]) -> bool {
        rel_ids.iter().any(|id| !self.ignored.contains(id))
    }

    pub fn is_ignored(&self, rel_id: u32) -> bool {
        self.ignored.contains(&rel_id)
    }

    pub fn get(&self, rel_id: u32) -> Option<&MappedSourceRelation> {
        self.mapped.get(&rel_id)
    }

    pub fn contains_mapped(&self, rel_id: u32) -> bool {
        self.mapped.contains_key(&rel_id)
    }

    pub fn register(&mut self, rel: &RelationMsg, plan: &LogicalPlan) -> Result<(), String> {
        match MappedSourceRelation::from_relation_msg(rel, plan)? {
            Some(m) => {
                self.ignored.remove(&rel.rel_id);
                self.mapped.insert(rel.rel_id, m);
            }
            None => {
                self.mapped.remove(&rel.rel_id);
                self.ignored.insert(rel.rel_id);
            }
        }
        Ok(())
    }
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
        let Some(src) = plan
            .sources
            .iter()
            .find(|s| s.schema == rel.namespace && s.table == rel.name)
        else {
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
            let wire_oid = rel.columns[idx].type_oid;
            let wire_type = PgType::from_pg_oid(wire_oid).ok_or_else(|| {
                format!(
                    "schema drift on {}.{} column '{}': unsupported PostgreSQL type oid={wire_oid}",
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

    fn parse_patch(&self, tuple: &[TupleField<'_>]) -> Result<RowPatch, String> {
        let mut cols = Vec::with_capacity(self.col_indices.len());
        for (&idx, &ty) in self.col_indices.iter().zip(self.col_types.iter()) {
            let field = tuple
                .get(idx)
                .ok_or_else(|| format!("pgoutput tuple missing column index {idx}"))?;
            match field {
                TupleField::Null => cols.push(Some(Value::Null)),
                TupleField::UnchangedToast => cols.push(None),
                TupleField::Text(s) => cols.push(Some(ty.parse_text(s).map_err(|e| e.to_string())?)),
                TupleField::Binary(_) => {
                    return Err("binary pgoutput tuple format is not supported".to_string());
                }
            }
        }
        Ok(RowPatch::new(cols))
    }

    fn parse_pk_from_tuple(
        &self,
        tuple: &[TupleField<'_>],
        pk_indices: &[usize],
    ) -> Result<Row, String> {
        let mut pk_vals = Vec::with_capacity(pk_indices.len());
        for &pi in pk_indices {
            let wire_idx = self.col_indices[pi];
            let field = tuple
                .get(wire_idx)
                .ok_or_else(|| format!("pgoutput key tuple missing PK column index {wire_idx}"))?;
            match field {
                TupleField::Text(s) => pk_vals.push(
                    self.col_types[pi]
                        .parse_text(s)
                        .map_err(|e| e.to_string())?,
                ),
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

/// Outcome of decoding a single `pgoutput` message for a [`LogicalPlan`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DecodedPlanDml {
    Mutations(Vec<(usize, SourceMutation)>),
    NeedsResync,
    SchemaDrift(String),
    Ignore,
}

fn decode_pk_update(
    mapped: &MappedSourceRelation,
    pk_indices: &[usize],
    old_tuple: Option<(OldTupleKind, Vec<TupleField<'_>>)>,
    new_patch: RowPatch,
) -> Result<DecodedPlanDml, String> {
    let new_pk = MappedSourceRelation::extract_pk_from_patch(&new_patch, pk_indices)?;
    if let Some((_kind, old_fields)) = old_tuple {
        let old_pk = mapped.parse_pk_from_tuple(&old_fields, pk_indices)?;
        if old_pk != new_pk {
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
}

/// Translate one decoded `pgoutput` message into [`DecodedPlanDml`].
pub fn decode_plan_dml(
    msg: PgOutputMessage<'_>,
    relations: &mut RelationCache,
    plan: &LogicalPlan,
) -> Result<DecodedPlanDml, String> {
    match msg {
        PgOutputMessage::Relation(rel) => match relations.register(&rel, plan) {
            Ok(()) => Ok(DecodedPlanDml::Ignore),
            Err(drift) => Ok(DecodedPlanDml::SchemaDrift(drift)),
        },
        PgOutputMessage::Insert { rel_id, new_tuple } => {
            let Some(mapped) = relations.get(rel_id) else {
                return Ok(DecodedPlanDml::Ignore);
            };
            let row = mapped.parse_patch(&new_tuple)?.into_full_row().ok_or_else(|| {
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
            let Some(mapped) = relations.get(rel_id) else {
                return Ok(DecodedPlanDml::Ignore);
            };
            let new_patch = mapped.parse_patch(&new_tuple)?;

            if let Some(pk_indices) = &mapped.pk_col_indices {
                decode_pk_update(mapped, pk_indices, old_tuple, new_patch)
            } else {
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
            let Some(mapped) = relations.get(rel_id) else {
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
            if rel_ids.iter().any(|&id| relations.contains_mapped(id)) {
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::{ColumnSpec, PlanNode};
    use crate::wire::RelationColumn;

    fn sample_plan(pk: Option<Vec<usize>>) -> LogicalPlan {
        LogicalPlan {
            plan_version: crate::plan::CURRENT_PLAN_VERSION,
            sources: vec![SourceTableSpec {
                source_id: 0,
                schema: "public".to_string(),
                table: "items".to_string(),
                columns: vec![
                    ColumnSpec {
                        name: "id".to_string(),
                        pg_type: PgType::Int8,
                    },
                    ColumnSpec {
                        name: "note".to_string(),
                        pg_type: PgType::Text,
                    },
                ],
                pk_col_indices: pk,
                non_null_col_indices: Vec::new(),
            }],
            output_columns: vec![],
            root: PlanNode::Scan { source_id: 0 },
        }
    }

    fn rel_msg(ri: u8, note_oid: u32) -> RelationMsg {
        RelationMsg {
            rel_id: 100,
            namespace: "public".to_string(),
            name: "items".to_string(),
            replica_identity: ri,
            columns: vec![
                RelationColumn {
                    flags: 1,
                    name: "id".to_string(),
                    type_oid: 20,
                    type_mod: -1,
                },
                RelationColumn {
                    flags: 0,
                    name: "note".to_string(),
                    type_oid: note_oid,
                    type_mod: -1,
                },
            ],
        }
    }

    #[test]
    fn pk_update_toast_patch_and_pk_change() {
        let plan = sample_plan(Some(vec![0]));
        let mut rels = RelationCache::default();
        assert_eq!(
            decode_plan_dml(PgOutputMessage::Relation(rel_msg(b'd', 25)), &mut rels, &plan)
                .unwrap(),
            DecodedPlanDml::Ignore
        );

        let upd = decode_plan_dml(
            PgOutputMessage::Update {
                rel_id: 100,
                old_tuple: None,
                new_tuple: vec![TupleField::Text("7"), TupleField::UnchangedToast],
            },
            &mut rels,
            &plan,
        )
        .unwrap();
        assert_eq!(
            upd,
            DecodedPlanDml::Mutations(vec![(
                0,
                SourceMutation::MapUpdate {
                    pk: Row::new(vec![Value::Int64(7)]),
                    patch: RowPatch::new(vec![Some(Value::Int64(7)), None]),
                }
            )])
        );

        // Changing PK with unchanged TOAST must fail closed with NeedsResync.
        let pk_change_toast = decode_plan_dml(
            PgOutputMessage::Update {
                rel_id: 100,
                old_tuple: Some((
                    OldTupleKind::Key,
                    vec![TupleField::Text("7"), TupleField::Null],
                )),
                new_tuple: vec![TupleField::Text("8"), TupleField::UnchangedToast],
            },
            &mut rels,
            &plan,
        )
        .unwrap();
        assert_eq!(pk_change_toast, DecodedPlanDml::NeedsResync);
    }

    #[test]
    fn bag_table_update_and_schema_drift() {
        let bag_plan = sample_plan(None);
        let mut rels = RelationCache::default();

        // Missing REPLICA IDENTITY FULL -> SchemaDrift.
        let drift = decode_plan_dml(
            PgOutputMessage::Relation(rel_msg(b'd', 25)),
            &mut rels,
            &bag_plan,
        )
        .unwrap();
        assert!(matches!(drift, DecodedPlanDml::SchemaDrift(_)));

        // Type drift -> SchemaDrift.
        let type_drift = decode_plan_dml(
            PgOutputMessage::Relation(rel_msg(b'f', 23)),
            &mut rels,
            &bag_plan,
        )
        .unwrap();
        assert!(matches!(type_drift, DecodedPlanDml::SchemaDrift(_)));

        // Valid FULL relation + UPDATE patching unchanged TOAST from old full row.
        assert_eq!(
            decode_plan_dml(
                PgOutputMessage::Relation(rel_msg(b'f', 25)),
                &mut rels,
                &bag_plan
            )
            .unwrap(),
            DecodedPlanDml::Ignore
        );
        let upd = decode_plan_dml(
            PgOutputMessage::Update {
                rel_id: 100,
                old_tuple: Some((
                    OldTupleKind::Full,
                    vec![TupleField::Text("1"), TupleField::Text("big")],
                )),
                new_tuple: vec![TupleField::Text("2"), TupleField::UnchangedToast],
            },
            &mut rels,
            &bag_plan,
        )
        .unwrap();
        assert_eq!(
            upd,
            DecodedPlanDml::Mutations(vec![
                (
                    0,
                    SourceMutation::BagDelta {
                        row: Row::new(vec![Value::Int64(1), Value::Text("big".into())]),
                        weight: -1,
                    }
                ),
                (
                    0,
                    SourceMutation::BagDelta {
                        row: Row::new(vec![Value::Int64(2), Value::Text("big".into())]),
                        weight: 1,
                    }
                ),
            ])
        );
    }

    #[test]
    fn binds_by_name_across_shifted_oid_and_ignores_unrelated() {
        let plan = sample_plan(Some(vec![0]));
        let mut rels = RelationCache::default();
        let mut shifted = rel_msg(b'd', 25);
        shifted.rel_id = 77777;
        let unrelated = RelationMsg {
            rel_id: 88888,
            namespace: "public".to_string(),
            name: "other".to_string(),
            replica_identity: b'd',
            columns: vec![],
        };
        decode_plan_dml(PgOutputMessage::Relation(shifted), &mut rels, &plan).unwrap();
        decode_plan_dml(PgOutputMessage::Relation(unrelated), &mut rels, &plan).unwrap();
        assert!(!rels.is_tx_relevant(&[88888]));
        assert!(rels.is_tx_relevant(&[77777]));
        assert!(rels.is_tx_relevant(&[99999])); // unseen rel_id stays relevant
        assert_eq!(
            decode_plan_dml(
                PgOutputMessage::Truncate {
                    options: 0,
                    rel_ids: vec![88888],
                },
                &mut rels,
                &plan,
            )
            .unwrap(),
            DecodedPlanDml::Ignore
        );
        assert_eq!(
            decode_plan_dml(
                PgOutputMessage::Truncate {
                    options: 0,
                    rel_ids: vec![77777],
                },
                &mut rels,
                &plan,
            )
            .unwrap(),
            DecodedPlanDml::NeedsResync
        );
    }
}
