//! Dynamic [`LogicalPlan`] -> `dbsp::RootCircuit` compiler split orthogonally
//! by operator family (`source`, `join`, `aggregate`, `setop`).

mod agg_state;
mod aggregate;
mod join;
mod repr;
mod setop;
mod source;
mod topk;
mod window;

use dbsp::{OrdZSet, RootCircuit, Stream};
use dogpaddle_core::eval::{eval_predicate, eval_row};
use dogpaddle_core::plan::{LogicalPlan, PlanNode, SourceTableSpec, plan_node_is_unique};

use crate::types::DbspRow;
use repr::ConflictTracker;
pub use source::{DynamicCircuitHandles, SourceHandle};

/// Compile a validated [`LogicalPlan`] into a live `dbsp::RootCircuit`.
pub fn build_dynamic_circuit(
    circuit: &mut RootCircuit,
    plan: &LogicalPlan,
) -> Result<DynamicCircuitHandles, String> {
    let conflict = ConflictTracker::default();
    let (source_handles, source_streams) = source::build_sources(circuit, &plan.sources)?;
    let root_stream = compile_node(circuit, &plan.root, &source_streams, &plan.sources, &conflict)?;
    let output = root_stream.accumulate_output();
    Ok(DynamicCircuitHandles::new(source_handles, output, conflict))
}

fn compile_node(
    circuit: &mut RootCircuit,
    node: &PlanNode,
    sources: &[Stream<RootCircuit, OrdZSet<DbspRow>>],
    sources_spec: &[SourceTableSpec],
    conflict: &ConflictTracker,
) -> Result<Stream<RootCircuit, OrdZSet<DbspRow>>, String> {
    match node {
        PlanNode::Scan { source_id } => sources
            .get(*source_id)
            .cloned()
            .ok_or_else(|| format!("PlanNode::Scan references missing source_id {source_id}")),

        PlanNode::Filter { input, predicate } => {
            let stream = compile_node(circuit, input, sources, sources_spec, conflict)?;
            let pred = predicate.clone();
            Ok(stream.filter(move |row| {
                eval_predicate(&pred, &row.0)
                    .unwrap_or_else(|e| panic!("runtime filter evaluation error: {e}"))
            }))
        }

        PlanNode::Project { input, exprs } => {
            let stream = compile_node(circuit, input, sources, sources_spec, conflict)?;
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
            let left_stream = compile_node(circuit, left, sources, sources_spec, conflict)?;
            let right_stream = compile_node(circuit, right, sources, sources_spec, conflict)?;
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
            let stream = compile_node(circuit, input, sources, sources_spec, conflict)?;
            aggregate::build_aggregate(
                circuit,
                stream,
                group_by,
                aggs,
                output_exprs,
                having.as_ref(),
                conflict.clone(),
            )
        }

        PlanNode::Distinct { input } => Ok(setop::build_distinct(
            compile_node(circuit, input, sources, sources_spec, conflict)?,
            conflict.clone(),
        )),

        PlanNode::TopK {
            input,
            partition_by,
            order_by,
            limit,
            offset,
            emit_rank,
        } => {
            let stream = compile_node(circuit, input, sources, sources_spec, conflict)?;
            let unique = plan_node_is_unique(input, sources_spec);
            topk::build_topk(
                circuit,
                stream,
                partition_by,
                order_by,
                *limit,
                *offset,
                *emit_rank,
                unique,
            )
        }

        PlanNode::Window {
            input,
            partition_by,
            order_by,
            frame,
            funcs,
        } => {
            let stream = compile_node(circuit, input, sources, sources_spec, conflict)?;
            window::build_window(
                circuit,
                stream,
                partition_by,
                order_by,
                *frame,
                funcs,
                conflict.clone(),
            )
        }

        PlanNode::UnionAll { inputs } => {
            let mut branches = Vec::with_capacity(inputs.len());
            for branch in inputs {
                branches.push(compile_node(circuit, branch, sources, sources_spec, conflict)?);
            }
            setop::build_union_all(branches)
        }
    }
}

#[cfg(test)]
#[path = "tests.rs"]
mod tests;
