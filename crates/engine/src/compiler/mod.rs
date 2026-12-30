//! Dynamic [`LogicalPlan`] -> `dbsp::RootCircuit` compiler split orthogonally
//! by operator family (`source`, `join`, `aggregate`, `setop`).

mod agg_state;
mod aggregate;
mod join;
mod setop;
mod source;

use dbsp::{OrdZSet, RootCircuit, Stream};
use dogpaddle_core::eval::{eval_predicate, eval_row};
use dogpaddle_core::plan::{LogicalPlan, PlanNode};

use crate::types::DbspRow;
pub use source::{DynamicCircuitHandles, SourceHandle};

/// Compile a validated [`LogicalPlan`] into a live `dbsp::RootCircuit`.
pub fn build_dynamic_circuit(
    circuit: &mut RootCircuit,
    plan: &LogicalPlan,
) -> Result<DynamicCircuitHandles, String> {
    let (source_handles, source_streams) = source::build_sources(circuit, &plan.sources)?;
    let root_stream = compile_node(circuit, &plan.root, &source_streams)?;
    let output = root_stream.accumulate_output();
    Ok(DynamicCircuitHandles::new(source_handles, output))
}

fn compile_node(
    circuit: &mut RootCircuit,
    node: &PlanNode,
    sources: &[Stream<RootCircuit, OrdZSet<DbspRow>>],
) -> Result<Stream<RootCircuit, OrdZSet<DbspRow>>, String> {
    match node {
        PlanNode::Scan { source_id } => sources
            .get(*source_id)
            .cloned()
            .ok_or_else(|| format!("PlanNode::Scan references missing source_id {source_id}")),

        PlanNode::Filter { input, predicate } => {
            let stream = compile_node(circuit, input, sources)?;
            let pred = predicate.clone();
            Ok(stream.filter(move |row| {
                eval_predicate(&pred, &row.0)
                    .unwrap_or_else(|e| panic!("runtime filter evaluation error: {e}"))
            }))
        }

        PlanNode::Project { input, exprs } => {
            let stream = compile_node(circuit, input, sources)?;
            let exprs = exprs.clone();
            Ok(stream.map(move |row| {
                DbspRow(
                    eval_row(&exprs, &row.0)
                        .unwrap_or_else(|e| panic!("runtime project evaluation error: {e}")),
                )
            }))
        }

        PlanNode::Join {
            kind,
            left,
            right,
            left_keys,
            right_keys,
            left_arity,
            right_arity,
        } => {
            let left_stream = compile_node(circuit, left, sources)?;
            let right_stream = compile_node(circuit, right, sources)?;
            join::build_join(
                *kind,
                left_stream,
                right_stream,
                left_keys,
                right_keys,
                *left_arity,
                *right_arity,
            )
        }

        PlanNode::Aggregate {
            input,
            group_by,
            aggs,
            output_exprs,
            having,
        } => {
            let stream = compile_node(circuit, input, sources)?;
            aggregate::build_aggregate(circuit, stream, group_by, aggs, output_exprs, having.as_ref())
        }

        PlanNode::Distinct { input } => Ok(setop::build_distinct(compile_node(
            circuit, input, sources,
        )?)),

        PlanNode::UnionAll { inputs } => {
            let mut branches = Vec::with_capacity(inputs.len());
            for branch in inputs {
                branches.push(compile_node(circuit, branch, sources)?);
            }
            setop::build_union_all(branches)
        }
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
