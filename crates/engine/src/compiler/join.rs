//! `INNER JOIN` and `LEFT JOIN` DBSP operator compilation with strict SQL
//! three-valued `NULL` join-key semantics (`join` + `antijoin` + NULL partition).

use dbsp::{OrdIndexedZSet, OrdZSet, RootCircuit, Stream};
use dogpaddle_core::eval::eval_row;
use dogpaddle_core::plan::{Expr, JoinKind};
use dogpaddle_core::types::Value;

use crate::types::{DbspKeyRow, DbspRow};

fn unmatched_side(
    stream: &Stream<RootCircuit, OrdZSet<DbspRow>>,
    indexed: &Stream<RootCircuit, OrdIndexedZSet<DbspKeyRow, DbspRow>>,
    other_indexed: &Stream<RootCircuit, OrdIndexedZSet<DbspKeyRow, DbspRow>>,
    keys: &[Expr],
    pad_arity: usize,
    pad_left: bool,
) -> Stream<RootCircuit, OrdZSet<DbspRow>> {
    let pad = move |row: &DbspRow| {
        let mut out = Vec::with_capacity(row.0.len() + pad_arity);
        if pad_left {
            out.resize(pad_arity, Value::Null);
            out.extend_from_slice(&row.0.0);
        } else {
            out.extend_from_slice(&row.0.0);
            out.resize(row.0.len() + pad_arity, Value::Null);
        }
        DbspRow::new(out)
    };
    let unmatched_non_null = indexed
        .antijoin(other_indexed)
        .map(move |(_k, row)| pad(row));
    let keys_null = keys.to_vec();
    let unmatched_null = stream.flat_map(move |row| {
        let k = eval_row(&keys_null, &row.0)
            .unwrap_or_else(|e| panic!("outer join null key eval error: {e}"));
        if k.0.iter().any(Value::is_null) {
            Some(pad(row))
        } else {
            None
        }
    });
    unmatched_non_null.plus(&unmatched_null)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn build_join(
    kind: JoinKind,
    left_stream: Stream<RootCircuit, OrdZSet<DbspRow>>,
    right_stream: Stream<RootCircuit, OrdZSet<DbspRow>>,
    left_keys: &[Expr],
    right_keys: &[Expr],
    left_arity: usize,
    right_arity: usize,
) -> Result<Stream<RootCircuit, OrdZSet<DbspRow>>, String> {
    if left_keys.is_empty() || left_keys.len() != right_keys.len() {
        return Err("Join requires non-empty equal-length left_keys and right_keys".into());
    }

    let lkeys_non_null = left_keys.to_vec();
    let left_indexed: Stream<RootCircuit, OrdIndexedZSet<DbspKeyRow, DbspRow>> =
        left_stream.flat_map_index(move |row| {
            let k = eval_row(&lkeys_non_null, &row.0)
                .unwrap_or_else(|e| panic!("join left key eval error: {e}"));
            if k.0.iter().any(Value::is_null) {
                None
            } else {
                Some((DbspKeyRow(k.to_sql_key_row()), row.clone()))
            }
        });

    let rkeys = right_keys.to_vec();
    let right_indexed: Stream<RootCircuit, OrdIndexedZSet<DbspKeyRow, DbspRow>> =
        right_stream.flat_map_index(move |row| {
            let k = eval_row(&rkeys, &row.0)
                .unwrap_or_else(|e| panic!("join right key eval error: {e}"));
            if k.0.iter().any(Value::is_null) {
                None
            } else {
                Some((DbspKeyRow(k.to_sql_key_row()), row.clone()))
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
        JoinKind::Left => Ok(matched.plus(&unmatched_side(
            &left_stream,
            &left_indexed,
            &right_indexed,
            left_keys,
            right_arity,
            false,
        ))),
        JoinKind::Right => Ok(matched.plus(&unmatched_side(
            &right_stream,
            &right_indexed,
            &left_indexed,
            right_keys,
            left_arity,
            true,
        ))),
        JoinKind::Full => {
            let left_only = unmatched_side(
                &left_stream,
                &left_indexed,
                &right_indexed,
                left_keys,
                right_arity,
                false,
            );
            let right_only = unmatched_side(
                &right_stream,
                &right_indexed,
                &left_indexed,
                right_keys,
                left_arity,
                true,
            );
            Ok(matched.plus(&left_only).plus(&right_only))
        }
    }
}
