//! First-class incremental `PlanNode::TopK` (`ORDER BY ... LIMIT K [OFFSET M]`)
//! compiled onto DBSP's native spillable `Stream::topk_asc`.

use std::cmp::Ordering;

use dbsp::algebra::Semigroup;
use dbsp::dynamic::OrdRepr;
use dbsp::operator::{Fold, IncrementalConstantGenerator};
use dbsp::{Circuit, OrdIndexedZSet, OrdZSet, RootCircuit, Stream, ZWeight};
use dogpaddle_core::eval::eval_expr;
use dogpaddle_core::plan::{Expr, SortKeySpec};
use dogpaddle_core::types::{ArchivedSqlKey, SqlKey, cmp_archived_sql_key};
use rkyv::{Archive, Deserialize, Serialize};
use size_of::SizeOf;

use crate::types::{DbspKeyRow, DbspRow};

fn compare_sort_flags(
    a_null: bool,
    b_null: bool,
    desc: bool,
    nulls_first: bool,
    cmp_non_null: impl FnOnce() -> Ordering,
) -> Ordering {
    match (a_null, b_null) {
        (true, true) => Ordering::Equal,
        (true, false) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (false, true) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (false, false) => {
            let ord = cmp_non_null();
            if desc { ord.reverse() } else { ord }
        }
    }
}

/// One-way single sort key carrying direction and NULL placement.
#[derive(
    Clone,
    Default,
    Debug,
    Eq,
    PartialEq,
    Hash,
    SizeOf,
    Archive,
    Serialize,
    Deserialize,
    feldera_macros::IsNone,
)]
pub struct SortValue {
    pub key: SqlKey,
    pub desc: bool,
    pub nulls_first: bool,
}

impl Ord for SortValue {
    fn cmp(&self, other: &Self) -> Ordering {
        compare_sort_flags(
            self.key.is_null(),
            other.key.is_null(),
            self.desc,
            self.nulls_first,
            || self.key.cmp(&other.key),
        )
    }
}

impl PartialOrd for SortValue {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for ArchivedSortValue {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
            && self.desc == other.desc
            && self.nulls_first == other.nulls_first
    }
}

impl Eq for ArchivedSortValue {}

impl Ord for ArchivedSortValue {
    fn cmp(&self, other: &Self) -> Ordering {
        let a_null = matches!(self.key, ArchivedSqlKey::Null);
        let b_null = matches!(other.key, ArchivedSqlKey::Null);
        compare_sort_flags(a_null, b_null, self.desc, self.nulls_first, || {
            self.key.cmp(&other.key)
        })
    }
}

impl PartialOrd for ArchivedSortValue {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl ArchivedSortValue {
    fn cmp_unarchived(&self, other: &SortValue) -> Ordering {
        let a_null = matches!(self.key, ArchivedSqlKey::Null);
        let b_null = other.key.is_null();
        compare_sort_flags(a_null, b_null, self.desc, self.nulls_first, || {
            cmp_archived_sql_key(&self.key, &other.key)
        })
    }
}

/// Ordered entry stored inside DBSP `topk_asc`: compares `keys` first, then `row`.
#[derive(
    Clone,
    Default,
    Debug,
    Eq,
    PartialEq,
    Hash,
    SizeOf,
    Archive,
    Serialize,
    Deserialize,
    feldera_macros::IsNone,
)]
pub struct TopKItem {
    pub keys: Vec<SortValue>,
    pub row: DbspRow,
}

impl Ord for TopKItem {
    fn cmp(&self, other: &Self) -> Ordering {
        for (a, b) in self.keys.iter().zip(other.keys.iter()) {
            let ord = a.cmp(b);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        self.keys
            .len()
            .cmp(&other.keys.len())
            .then_with(|| self.row.cmp(&other.row))
    }
}

impl PartialOrd for TopKItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for ArchivedTopKItem {
    fn eq(&self, other: &Self) -> bool {
        self.keys.as_slice() == other.keys.as_slice() && self.row == other.row
    }
}

impl Eq for ArchivedTopKItem {}

impl Ord for ArchivedTopKItem {
    fn cmp(&self, other: &Self) -> Ordering {
        for (a, b) in self.keys.as_slice().iter().zip(other.keys.as_slice().iter()) {
            let ord = a.cmp(b);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        self.keys
            .len()
            .cmp(&other.keys.len())
            .then_with(|| self.row.cmp(&other.row))
    }
}

impl PartialOrd for ArchivedTopKItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl OrdRepr<TopKItem> for ArchivedTopKItem {
    fn ord_cmp(&self, other: &TopKItem) -> Ordering {
        for (a, b) in self.keys.as_slice().iter().zip(other.keys.iter()) {
            let ord = a.cmp_unarchived(b);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        self.keys
            .len()
            .cmp(&other.keys.len())
            .then_with(|| self.row.ord_cmp(&other.row))
    }
}

#[derive(
    Clone,
    Default,
    Debug,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
    Hash,
    SizeOf,
    Archive,
    Serialize,
    Deserialize,
    feldera_macros::IsNone,
    feldera_macros::OrdRepr,
)]
#[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
struct TopKWindowAcc {
    cap: usize,
    items: Vec<(TopKItem, i64)>,
}

pub(super) fn insert_weighted_item(items: &mut Vec<(TopKItem, i64)>, item: TopKItem, w: i64) {
    if w <= 0 {
        return;
    }
    match items.binary_search_by(|(existing, _)| existing.cmp(&item)) {
        Ok(pos) => items[pos].1 = items[pos].1.saturating_add(w),
        Err(pos) => items.insert(pos, (item, w)),
    }
}

fn insert_weighted_capped(items: &mut Vec<(TopKItem, i64)>, item: TopKItem, w: i64, cap: usize) {
    if w <= 0 || cap == 0 {
        return;
    }
    insert_weighted_item(items, item, w);
    let mut seen = 0usize;
    let mut keep_len = items.len();
    for (idx, (_, cnt)) in items.iter_mut().enumerate() {
        let take = (*cnt as usize).min(cap.saturating_sub(seen));
        *cnt = take as i64;
        seen += take;
        if seen >= cap {
            keep_len = idx + 1;
            break;
        }
    }
    items.truncate(keep_len);
}

#[derive(Clone, Default)]
struct TopKWindowSemigroup;

impl Semigroup<TopKWindowAcc> for TopKWindowSemigroup {
    fn combine(left: &TopKWindowAcc, right: &TopKWindowAcc) -> TopKWindowAcc {
        let cap = left.cap.max(right.cap);
        let mut items = left.items.clone();
        for (item, w) in &right.items {
            insert_weighted_capped(&mut items, item.clone(), *w, cap);
        }
        TopKWindowAcc { cap, items }
    }
}

fn slice_window(
    items: &[(TopKItem, i64)],
    offset: usize,
    limit: usize,
    emit_rank: bool,
) -> Vec<DbspRow> {
    let mut out = Vec::with_capacity(limit.min(items.len().saturating_mul(2)));
    let mut skip = offset;
    let mut rem = limit;
    let mut next_rank = (offset as i64) + 1;
    for (item, cnt) in items {
        if rem == 0 {
            break;
        }
        let mut avail = (*cnt).max(0) as usize;
        if skip >= avail {
            skip -= avail;
            continue;
        }
        avail -= skip;
        skip = 0;
        let emit = avail.min(rem);
        for _ in 0..emit {
            if emit_rank {
                let mut cols = item.row.0.0.clone();
                cols.push(dogpaddle_core::types::Value::Int64(next_rank));
                next_rank += 1;
                out.push(DbspRow::new(cols));
            } else {
                out.push(item.row.clone());
            }
        }
        rem -= emit;
    }
    out
}

pub(super) fn index_partition_and_sort(
    stream: Stream<RootCircuit, OrdZSet<DbspRow>>,
    partition_by: &[Expr],
    order_by: &[SortKeySpec],
) -> Stream<RootCircuit, OrdIndexedZSet<DbspKeyRow, TopKItem>> {
    let part_exprs = partition_by.to_vec();
    let specs = order_by.to_vec();
    stream.map_index(move |row| {
        let mut pkeys = Vec::with_capacity(part_exprs.len());
        for pe in &part_exprs {
            let pv = eval_expr(pe, &row.0)
                .unwrap_or_else(|e| panic!("PARTITION BY eval error: {e}"));
            pkeys.push(pv.to_sql_key());
        }
        let mut keys = Vec::with_capacity(specs.len());
        for spec in &specs {
            let v = eval_expr(&spec.expr, &row.0)
                .unwrap_or_else(|e| panic!("ORDER BY eval error: {e}"));
            keys.push(SortValue {
                key: v.to_sql_key(),
                desc: spec.desc,
                nulls_first: spec.nulls_first,
            });
        }
        (
            DbspKeyRow(dogpaddle_core::types::SqlKeyRow(pkeys)),
            TopKItem { keys, row: row.clone() },
        )
    })
}

#[allow(clippy::too_many_arguments)]
pub(super) fn build_topk(
    circuit: &mut RootCircuit,
    stream: Stream<RootCircuit, OrdZSet<DbspRow>>,
    partition_by: &[Expr],
    order_by: &[SortKeySpec],
    limit: usize,
    offset: usize,
    emit_rank: bool,
    input_is_unique: bool,
) -> Result<Stream<RootCircuit, OrdZSet<DbspRow>>, String> {
    if limit == 0 {
        return Ok(circuit.add_source(IncrementalConstantGenerator::new(OrdZSet::empty())));
    }
    let cap = offset
        .checked_add(limit)
        .ok_or_else(|| "LIMIT + OFFSET overflow".to_string())?;
    let indexed = index_partition_and_sort(stream, partition_by, order_by);

    if input_is_unique && !emit_rank {
        let top_end = indexed.topk_asc(cap);
        let sliced = if offset == 0 {
            top_end
        } else {
            top_end.minus(&indexed.topk_asc(offset))
        };
        return Ok(sliced.map(|(_k, item)| item.row.clone()));
    }

    let top_cand = indexed.topk_asc(cap);
    let fold = Fold::<TopKItem, TopKWindowAcc, TopKWindowSemigroup, _, _>::new(
        TopKWindowAcc {
            cap,
            items: Vec::new(),
        },
        move |acc: &mut TopKWindowAcc, item: &TopKItem, weight: ZWeight| {
            insert_weighted_capped(&mut acc.items, item.clone(), weight, cap);
        },
    );
    Ok(top_cand
        .aggregate(fold)
        .flat_map(move |(_k, acc)| slice_window(&acc.items, offset, limit, emit_rank)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use dogpaddle_core::types::{PgNumeric, Value};

    #[test]
    fn topk_item_archived_ordering_matches_unarchived() {
        let mk = |v: Value, desc: bool, nulls_first: bool, id: i64| TopKItem {
            keys: vec![SortValue {
                key: v.to_sql_key(),
                desc,
                nulls_first,
            }],
            row: DbspRow::new(vec![Value::Int64(id)]),
        };
        let mut items = [
            mk(Value::Null, true, false, 1),
            mk(Value::Numeric(PgNumeric::parse("1.0").unwrap()), true, false, 2),
            mk(Value::Numeric(PgNumeric::parse("1.00").unwrap()), true, false, 3),
            mk(Value::Numeric(PgNumeric::parse("5.0").unwrap()), true, false, 4),
            mk(Value::Numeric(PgNumeric::parse("-2.0").unwrap()), true, false, 5),
        ];
        items.sort();
        let ids: Vec<_> = items.iter().map(|i| i.row.0.get(0).as_i64().unwrap()).collect();
        assert_eq!(ids, vec![4, 2, 3, 5, 1]);

        let bytes: Vec<_> = items
            .iter()
            .map(|i| rkyv::to_bytes::<_, 256>(i).unwrap())
            .collect();
        for i in 0..items.len() {
            for j in 0..items.len() {
                // SAFETY: bytes were just produced by `rkyv::to_bytes::<_, 256>` on `TopKItem`.
                let ai = unsafe { rkyv::archived_root::<TopKItem>(&bytes[i]) };
                let aj = unsafe { rkyv::archived_root::<TopKItem>(&bytes[j]) };
                assert_eq!(items[i].cmp(&items[j]), ai.cmp(aj));
                assert_eq!(items[i].cmp(&items[j]), ai.ord_cmp(&items[j]));
            }
        }
    }
}
