//! Set operators (`DISTINCT`, `UNION ALL`).

use dbsp::algebra::Semigroup;
use dbsp::operator::Fold;
use dbsp::{OrdIndexedZSet, OrdZSet, RootCircuit, Stream, ZWeight};

use crate::types::{DbspKeyRow, DbspRow};

use super::repr::{ConflictTracker, RowReprSlot};

#[derive(Clone, Default)]
struct RowReprSemigroup;

impl Semigroup<RowReprSlot> for RowReprSemigroup {
    fn combine(left: &RowReprSlot, right: &RowReprSlot) -> RowReprSlot {
        left.merge(right)
    }
}

pub(super) fn build_distinct(
    stream: Stream<RootCircuit, OrdZSet<DbspRow>>,
    conflict: ConflictTracker,
) -> Stream<RootCircuit, OrdZSet<DbspRow>> {
    let indexed: Stream<RootCircuit, OrdIndexedZSet<DbspKeyRow, RowReprSlot>> =
        stream.map_index(|row| {
            (
                DbspKeyRow(row.0.to_sql_key_row()),
                RowReprSlot::Unique(row.clone()),
            )
        });
    let fold = Fold::<RowReprSlot, RowReprSlot, RowReprSemigroup, _, _>::with_output(
        RowReprSlot::Empty,
        |acc: &mut RowReprSlot, v: &RowReprSlot, w: ZWeight| {
            if w > 0 {
                acc.merge_in_place(v);
            }
        },
        move |acc: RowReprSlot| acc.resolve(&conflict, "SELECT DISTINCT"),
    );
    indexed.aggregate(fold).map(|(_k, row)| row.clone())
}

pub(super) fn build_union_all(
    mut streams: Vec<Stream<RootCircuit, OrdZSet<DbspRow>>>,
) -> Result<Stream<RootCircuit, OrdZSet<DbspRow>>, String> {
    let mut iter = streams.drain(..);
    let mut acc = iter
        .next()
        .ok_or_else(|| "UnionAll requires at least 1 input branch".to_string())?;
    for next in iter {
        acc = acc.plus(&next);
    }
    Ok(acc)
}
