//! Set operators (`DISTINCT`, `UNION ALL`).

use dbsp::algebra::Semigroup;
use dbsp::operator::Fold;
use dbsp::{OrdIndexedZSet, OrdZSet, RootCircuit, Stream, ZWeight};
use rkyv::{Archive, Deserialize, Serialize};
use size_of::SizeOf;

use crate::types::DbspRow;

/// Element-wise max `dscale` monoid for canonicalized numeric columns.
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
pub(super) struct MaxDscales(pub Vec<i32>);

impl MaxDscales {
    pub(super) fn merge_in_place(&mut self, other: &[i32]) {
        if other.is_empty() {
            return;
        }
        if self.0.is_empty() {
            self.0.extend_from_slice(other);
            return;
        }
        for (dst, &src) in self.0.iter_mut().zip(other.iter()) {
            if src > *dst {
                *dst = src;
            }
        }
    }
}

#[derive(Clone, Default)]
struct MaxDscalesSemigroup;

impl Semigroup<MaxDscales> for MaxDscalesSemigroup {
    fn combine(left: &MaxDscales, right: &MaxDscales) -> MaxDscales {
        let mut out = left.clone();
        out.merge_in_place(&right.0);
        out
    }
}

pub(super) fn build_distinct(
    stream: Stream<RootCircuit, OrdZSet<DbspRow>>,
) -> Stream<RootCircuit, OrdZSet<DbspRow>> {
    let indexed: Stream<RootCircuit, OrdIndexedZSet<DbspRow, MaxDscales>> =
        stream.map_index(|row| {
            (
                DbspRow(row.0.canonicalize_keys()),
                MaxDscales(row.0.extract_numeric_dscales()),
            )
        });
    let fold = Fold::<MaxDscales, MaxDscales, MaxDscalesSemigroup, _, _>::new(
        MaxDscales::default(),
        |acc: &mut MaxDscales, v: &MaxDscales, w: ZWeight| {
            if w > 0 {
                acc.merge_in_place(&v.0);
            }
        },
    );
    indexed
        .aggregate(fold)
        .map(|(k, dscales)| DbspRow(k.0.restore_numeric_dscales(&dscales.0)))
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
