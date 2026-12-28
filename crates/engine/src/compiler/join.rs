//! `INNER JOIN` and `LEFT JOIN` DBSP operator compilation with strict SQL
//! three-valued `NULL` join-key semantics (`join` + `antijoin` + NULL partition).

use dbsp::{OrdIndexedZSet, OrdZSet, RootCircuit, Stream};
use dogpaddle_core::eval::eval_row;
use dogpaddle_core::plan::{Expr, JoinKind};
use dogpaddle_core::types::Value;

use crate::types::DbspRow;

pub(super) fn build_join(
    kind: JoinKind,
    left_stream: Stream<RootCircuit, OrdZSet<DbspRow>>,
    right_stream: Stream<RootCircuit, OrdZSet<DbspRow>>,
    left_keys: &[Expr],
    right_keys: &[Expr],
    right_arity: usize,
) -> Result<Stream<RootCircuit, OrdZSet<DbspRow>>, String> {
    if left_keys.is_empty() || left_keys.len() != right_keys.len() {
        return Err("Join requires non-empty equal-length left_keys and right_keys".into());
    }

    let lkeys_non_null = left_keys.to_vec();
    let left_indexed: Stream<RootCircuit, OrdIndexedZSet<DbspRow, DbspRow>> =
        left_stream.flat_map_index(move |row| {
            let k = eval_row(&lkeys_non_null, &row.0)
                .unwrap_or_else(|e| panic!("join left key eval error: {e}"));
            if k.0.iter().any(Value::is_null) {
                None
            } else {
                Some((DbspRow(k), row.clone()))
            }
        });

    let rkeys = right_keys.to_vec();
    let right_indexed: Stream<RootCircuit, OrdIndexedZSet<DbspRow, DbspRow>> =
        right_stream.flat_map_index(move |row| {
            let k = eval_row(&rkeys, &row.0)
                .unwrap_or_else(|e| panic!("join right key eval error: {e}"));
            if k.0.iter().any(Value::is_null) {
                None
            } else {
                Some((DbspRow(k), row.clone()))
            }
        });

    let matched: Stream<RootCircuit, OrdZSet<DbspRow>> =
        left_indexed.join(&right_indexed, |_k, l, r| {
            let mut out = Vec::with_capacity(l.0.len() + r.0.len());
            out.extend_from_slice(&l.0.0);
            out.extend_from_slice(&r.0.0);
            DbspRow::new(out)
        });

    match kind {
        JoinKind::Inner => Ok(matched),
        JoinKind::Left => {
            let unmatched_non_null: Stream<RootCircuit, OrdZSet<DbspRow>> = left_indexed
                .antijoin(&right_indexed)
                .map(move |(_k, l)| {
                    let mut out = Vec::with_capacity(l.0.len() + right_arity);
                    out.extend_from_slice(&l.0.0);
                    out.resize(l.0.len() + right_arity, Value::Null);
                    DbspRow::new(out)
                });

            let lkeys_null = left_keys.to_vec();
            let unmatched_null: Stream<RootCircuit, OrdZSet<DbspRow>> =
                left_stream.flat_map(move |row| {
                    let k = eval_row(&lkeys_null, &row.0)
                        .unwrap_or_else(|e| panic!("left join null key eval error: {e}"));
                    if k.0.iter().any(Value::is_null) {
                        let mut out = Vec::with_capacity(row.0.len() + right_arity);
                        out.extend_from_slice(&row.0.0);
                        out.resize(row.0.len() + right_arity, Value::Null);
                        Some(DbspRow::new(out))
                    } else {
                        None
                    }
                });

            Ok(matched.plus(&unmatched_non_null).plus(&unmatched_null))
        }
    }
}
