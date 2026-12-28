//! Set operators (`DISTINCT`, `UNION ALL`).

use dbsp::{OrdZSet, RootCircuit, Stream};

use crate::types::DbspRow;

pub(super) fn build_distinct(
    stream: Stream<RootCircuit, OrdZSet<DbspRow>>,
) -> Stream<RootCircuit, OrdZSet<DbspRow>> {
    stream.distinct()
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
