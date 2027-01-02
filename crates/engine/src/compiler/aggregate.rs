//! `GROUP BY` and global ungrouped `Aggregate` DBSP operator compilation.

use dbsp::operator::{Fold, IncrementalConstantGenerator};
use dbsp::utils::Tup2;
use dbsp::{Circuit, OrdIndexedZSet, OrdZSet, RootCircuit, Stream, ZWeight};
use dogpaddle_core::eval::{eval_expr, eval_predicate, eval_row};
use dogpaddle_core::plan::{AggSpec, Expr};
use dogpaddle_core::types::{Row, SqlKeyRow, Value};

use crate::types::{DbspKeyRow, DbspRow};

use super::agg_state::{AggInput, AggOutput, GroupAggSemigroup, GroupAggState};
use super::repr::{ConflictTracker, RowReprSlot};

pub(super) fn build_aggregate(
    circuit: &mut RootCircuit,
    stream: Stream<RootCircuit, OrdZSet<DbspRow>>,
    group_by: &[Expr],
    aggs: &[AggSpec],
    output_exprs: &[Expr],
    having: Option<&Expr>,
    conflict: ConflictTracker,
) -> Result<Stream<RootCircuit, OrdZSet<DbspRow>>, String> {
    let gb_exprs = group_by.to_vec();
    let agg_specs_in: Vec<(Option<Expr>, Option<Expr>)> = aggs
        .iter()
        .map(|a| (a.arg.clone(), a.filter.clone()))
        .collect();
    let has_any_filter = aggs.iter().any(|a| a.filter.is_some());

    let indexed: Stream<RootCircuit, OrdIndexedZSet<DbspKeyRow, AggInput>> =
        stream.map_index(move |row| {
            let raw_gk = eval_row(&gb_exprs, &row.0)
                .unwrap_or_else(|e| panic!("group by eval error: {e}"));
            let mut args = Vec::with_capacity(agg_specs_in.len());
            let mut filter_mask = if has_any_filter {
                Vec::with_capacity(agg_specs_in.len())
            } else {
                Vec::new()
            };
            for (arg_opt, filt_opt) in &agg_specs_in {
                let pass = match filt_opt {
                    Some(f) => eval_predicate(f, &row.0)
                        .unwrap_or_else(|err| panic!("agg FILTER eval error: {err}")),
                    None => true,
                };
                if has_any_filter {
                    filter_mask.push(pass);
                }
                if !pass {
                    args.push(Value::Null);
                    continue;
                }
                match arg_opt {
                    Some(e) => args.push(
                        eval_expr(e, &row.0)
                            .unwrap_or_else(|err| panic!("agg arg eval error: {err}")),
                    ),
                    None => args.push(Value::Null),
                }
            }
            let key = DbspKeyRow(raw_gk.to_sql_key_row());
            let input = AggInput {
                key_repr: RowReprSlot::Unique(DbspRow(raw_gk)),
                filter_mask,
                args: DbspRow::new(args),
            };
            (key, input)
        });

    let init_state = GroupAggState::empty(aggs);
    let specs_step = aggs.to_vec();
    let specs_out = aggs.to_vec();
    let conflict_out = conflict.clone();

    let fold = Fold::<AggInput, GroupAggState, GroupAggSemigroup, _, _>::with_output(
        init_state,
        move |acc: &mut GroupAggState, input: &AggInput, weight: ZWeight| {
            acc.step(&specs_step, input, weight);
        },
        move |acc: GroupAggState| acc.finalize(&specs_out, &conflict_out),
    );

    let aggregated: Stream<RootCircuit, OrdIndexedZSet<DbspKeyRow, AggOutput>> =
        indexed.aggregate(fold);

    let out_exprs_non_empty = output_exprs.to_vec();
    let having_pred = having.cloned();
    let non_empty_rows: Stream<RootCircuit, OrdZSet<DbspRow>> =
        aggregated.flat_map(move |(_gk, agg_out)| {
            let mut synth = Vec::with_capacity(agg_out.group_row.0.len() + agg_out.vals.0.len());
            synth.extend_from_slice(&agg_out.group_row.0.0);
            synth.extend_from_slice(&agg_out.vals.0.0);
            let synth_row = Row::new(synth);
            if let Some(ref h) = having_pred
                && !eval_predicate(h, &synth_row)
                    .unwrap_or_else(|e| panic!("HAVING eval error: {e}"))
            {
                return None;
            }
            Some(DbspRow(
                eval_row(&out_exprs_non_empty, &synth_row)
                    .unwrap_or_else(|e| panic!("aggregate output eval error: {e}")),
            ))
        });

    if group_by.is_empty() {
        let empty_agg_row = GroupAggState::empty(aggs)
            .finalize(aggs, &ConflictTracker::default())
            .vals
            .0;
        let emit_empty = match having {
            Some(h) => eval_predicate(h, &empty_agg_row)
                .map_err(|e| format!("failed to evaluate empty global HAVING: {e}"))?,
            None => true,
        };
        if !emit_empty {
            return Ok(non_empty_rows);
        }
        let empty_output_row = DbspRow(
            eval_row(output_exprs, &empty_agg_row)
                .map_err(|e| format!("failed to compute empty global aggregate row: {e}"))?,
        );

        let unit_batch: OrdIndexedZSet<DbspKeyRow, DbspRow> = OrdIndexedZSet::from_tuples(
            (),
            vec![Tup2(
                Tup2(DbspKeyRow(SqlKeyRow(vec![])), DbspRow::new(vec![])),
                1,
            )],
        );
        let unit_stream: Stream<RootCircuit, OrdIndexedZSet<DbspKeyRow, DbspRow>> =
            circuit.add_source(IncrementalConstantGenerator::new(unit_batch));

        let empty_fallback: Stream<RootCircuit, OrdZSet<DbspRow>> = unit_stream
            .antijoin(&aggregated)
            .map(move |(_k, _v)| empty_output_row.clone());

        Ok(non_empty_rows.plus(&empty_fallback))
    } else {
        Ok(non_empty_rows)
    }
}
