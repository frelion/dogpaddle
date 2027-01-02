//! Source input handles (`add_input_map` for PK tables, `add_input_zset` for
//! non-PK bag tables) and output delta draining.

use dbsp::operator::Update;
use dbsp::typed_batch::SpineSnapshot;
use dbsp::utils::Tup2;
use dbsp::{
    IndexedZSetReader, MapHandle, OrdZSet, OutputHandle, RootCircuit, Stream, ZSetHandle, ZWeight,
};
use dogpaddle_core::plan::{SourceMutation, SourceTableSpec};
use dogpaddle_core::types::Row;

use crate::types::{DbspPatch, DbspRow};

use super::repr::ConflictTracker;

/// Per-source DBSP input handle (either PK-indexed map or bag Z-set).
pub enum SourceHandle {
    Map(MapHandle<DbspRow, DbspRow, DbspPatch>),
    Bag(ZSetHandle<DbspRow>),
}

/// Handles returned after compiling a [`dogpaddle_core::plan::LogicalPlan`].
pub struct DynamicCircuitHandles {
    sources: Vec<SourceHandle>,
    output: OutputHandle<SpineSnapshot<OrdZSet<DbspRow>>>,
    conflict: ConflictTracker,
}

impl DynamicCircuitHandles {
    pub(crate) fn new(
        sources: Vec<SourceHandle>,
        output: OutputHandle<SpineSnapshot<OrdZSet<DbspRow>>>,
        conflict: ConflictTracker,
    ) -> Self {
        Self { sources, output, conflict }
    }

    pub fn clear_conflict(&self) {
        self.conflict.clear();
    }

    pub fn take_conflict(&self) -> Option<String> {
        self.conflict.take()
    }

    /// Push a batch of `(source_id, SourceMutation)` updates into the DBSP inputs.
    pub fn push_mutations(&mut self, mutations: Vec<(usize, SourceMutation)>) -> Result<(), String> {
        let n = self.sources.len();
        let mut map_batches: Vec<Vec<Tup2<DbspRow, Update<DbspRow, DbspPatch>>>> =
            (0..n).map(|_| Vec::new()).collect();
        let mut bag_batches: Vec<Vec<Tup2<DbspRow, ZWeight>>> =
            (0..n).map(|_| Vec::new()).collect();

        for (source_id, m) in mutations {
            let Some(handle) = self.sources.get(source_id) else {
                return Err(format!("unknown source_id {source_id}"));
            };
            match (handle, m) {
                (SourceHandle::Map(_), SourceMutation::MapInsert { pk, row }) => {
                    map_batches[source_id].push(Tup2(DbspRow(pk), Update::Insert(DbspRow(row))));
                }
                (SourceHandle::Map(_), SourceMutation::MapUpdate { pk, patch }) => {
                    map_batches[source_id]
                        .push(Tup2(DbspRow(pk), Update::Update(DbspPatch(patch))));
                }
                (
                    SourceHandle::Map(_),
                    SourceMutation::MapReplaceKey {
                        old_pk,
                        new_pk,
                        row,
                    },
                ) => {
                    map_batches[source_id].push(Tup2(DbspRow(old_pk), Update::Delete));
                    map_batches[source_id]
                        .push(Tup2(DbspRow(new_pk), Update::Insert(DbspRow(row))));
                }
                (SourceHandle::Map(_), SourceMutation::MapDelete { pk }) => {
                    map_batches[source_id].push(Tup2(DbspRow(pk), Update::Delete));
                }
                (SourceHandle::Bag(_), SourceMutation::BagDelta { row, weight }) => {
                    if weight != 0 {
                        bag_batches[source_id].push(Tup2(DbspRow(row), weight));
                    }
                }
                (_, other) => {
                    return Err(format!(
                        "mutation kind {other:?} does not match source {source_id} input mode"
                    ));
                }
            }
        }

        for (idx, handle) in self.sources.iter_mut().enumerate() {
            match handle {
                SourceHandle::Map(h) if !map_batches[idx].is_empty() => {
                    h.append(&mut map_batches[idx]);
                }
                SourceHandle::Bag(h) if !bag_batches[idx].is_empty() => {
                    h.append(&mut bag_batches[idx]);
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// Take the raw output Z-set snapshot produced by the last DBSP step.
    pub fn take_output_snapshot(&self) -> SpineSnapshot<OrdZSet<DbspRow>> {
        SpineSnapshot::<OrdZSet<DbspRow>>::concat(&self.output.take_from_all())
    }

    /// Drain the output Z-set deltas produced by the last DBSP step.
    pub fn take_output_deltas(&self) -> Vec<(Row, i64)> {
        self.take_output_snapshot()
            .iter()
            .filter(|(_, (), w)| *w != 0)
            .map(|(row, (), w)| (row.into_inner(), w))
            .collect()
    }
}

pub(super) type BuiltSources = (Vec<SourceHandle>, Vec<Stream<RootCircuit, OrdZSet<DbspRow>>>);

pub(super) fn build_sources(
    circuit: &mut RootCircuit,
    specs: &[SourceTableSpec],
) -> Result<BuiltSources, String> {
    let mut handles = Vec::with_capacity(specs.len());
    let mut streams = Vec::with_capacity(specs.len());

    for (expected_id, src) in specs.iter().enumerate() {
        if src.source_id != expected_id {
            return Err(format!(
                "source_id mismatch: expected {expected_id}, got {}",
                src.source_id
            ));
        }
        if src.pk_col_indices.is_some() {
            let (indexed, handle) =
                circuit.add_input_map::<DbspRow, DbspRow, DbspPatch, _>(|row, patch| {
                    patch.0.apply_to(&mut row.0);
                });
            let rows: Stream<RootCircuit, OrdZSet<DbspRow>> =
                indexed.map(|(_pk, row)| row.clone());
            handles.push(SourceHandle::Map(handle));
            streams.push(rows);
        } else {
            let (rows, handle) = circuit.add_input_zset::<DbspRow>();
            handles.push(SourceHandle::Bag(handle));
            streams.push(rows);
        }
    }

    Ok((handles, streams))
}
