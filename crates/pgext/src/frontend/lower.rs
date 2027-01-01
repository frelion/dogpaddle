//! Safe Rust lowering from validated [`PgQuery`] AST to [`LogicalPlan`].

use std::collections::{HashMap, HashSet};

use dogpaddle_core::plan::{
    ColumnSpec, Expr, JoinKind, LogicalPlan, PlanNode, SourceTableSpec,
};

use crate::kernel::pg_ast::{
    PgExpr, PgFromNode, PgJoinKind, PgOutputColumn, PgQuery, PgQueryBody, PgSetOp, PgSortItem,
    PgTargetEntry,
};

use super::catalog_meta::{load_relation_meta, load_table_columns, pg_oid_to_type};
use super::lower_expr::{lower_expr, lower_post_agg_expr};
use super::lower_helpers::{
    build_output_col, flatten_and, lower_group_by_clause, try_extract_equi_pair,
};
use super::lower_topk::{apply_distinct_and_topk, parse_topk_bounds, setop_order_by, wrap_topk};
use super::lower_window::{
    collect_window_junk, extract_rank_bounds, inspect_windowed_subquery, wrap_window_topk,
};
use super::scope::{RowScope, collect_query_source_attnums};
use super::validate::{validate_query_flags, validate_source_relation};

/// Immutable Phase-2 lowering context holding frozen [`SourceTableSpec`] layouts.
pub(super) struct LowerCtx {
    sources: Vec<SourceTableSpec>,
    relid_to_source_id: HashMap<u32, usize>,
    source_attnum_to_idx: Vec<HashMap<i16, usize>>,
}

pub(super) fn lower_root_query(q: &PgQuery) -> Result<LogicalPlan, String> {
    let ctx = LowerCtx::freeze_for_root_query(q)?;
    let (root, output_columns) = ctx.lower_query(q)?;
    Ok(LogicalPlan::new(ctx.sources, output_columns, root))
}

impl LowerCtx {
    fn freeze_for_root_query(q: &PgQuery) -> Result<Self, String> {
        let mut order = Vec::new();
        let mut cols_by_relid = HashMap::new();
        collect_query_source_attnums(q, &mut order, &mut cols_by_relid)?;

        let mut sources = Vec::with_capacity(order.len());
        let mut relid_to_source_id = HashMap::with_capacity(order.len());
        let mut source_attnum_to_idx = Vec::with_capacity(order.len());

        for relid in order {
            let needed = cols_by_relid
                .get(&relid)
                .expect("ordered relid must exist in cols_by_relid");
            let meta = load_relation_meta(relid)?;
            validate_source_relation(&meta)?;

            let (selected, pk_col_indices) =
                if !meta.pk_attnums.is_empty() && !meta.pk_is_deferrable {
                    let mut want: Vec<i16> = meta
                        .pk_attnums
                        .iter()
                        .copied()
                        .chain(needed.iter().copied())
                        .collect();
                    want.sort_unstable();
                    want.dedup();
                    let loaded = load_table_columns(relid, Some(&want))?;
                    let pk_indices = meta
                        .pk_attnums
                        .iter()
                        .map(|pk_att| {
                            loaded
                                .iter()
                                .position(|(att, _, _)| att == pk_att)
                                .expect("PK attnum must be loaded")
                        })
                        .collect();
                    (loaded, Some(pk_indices))
                } else {
                    (load_table_columns(relid, None)?, None)
                };

            let source_id = sources.len();
            let mut attnum_map = HashMap::with_capacity(selected.len());
            let mut columns = Vec::with_capacity(selected.len());
            let mut non_null_col_indices = Vec::new();
            for (idx, (attnum, col, nn)) in selected.into_iter().enumerate() {
                attnum_map.insert(attnum, idx);
                if nn {
                    non_null_col_indices.push(idx);
                }
                columns.push(col);
            }
            sources.push(SourceTableSpec {
                source_id,
                schema: meta.schema,
                table: meta.table,
                columns,
                pk_col_indices,
                non_null_col_indices,
            });
            relid_to_source_id.insert(relid, source_id);
            source_attnum_to_idx.push(attnum_map);
        }

        Ok(Self {
            sources,
            relid_to_source_id,
            source_attnum_to_idx,
        })
    }

    fn lower_query(&self, q: &PgQuery) -> Result<(PlanNode, Vec<ColumnSpec>), String> {
        validate_query_flags(q)?;
        let topk_bounds = parse_topk_bounds(q)?;
        match &q.body {
            PgQueryBody::SetOp { op, output_columns } => {
                if q.has_window_funcs {
                    return Err(
                        "window functions on UNION/set-operation queries are not supported"
                            .to_string(),
                    );
                }
                self.lower_setop_query(q.has_distinct, op, output_columns, &q.sort_clause, topk_bounds)
            }
            PgQueryBody::Select { .. } => self.lower_simple_select(q, topk_bounds),
        }
    }

    fn lower_setop_query(
        &self,
        has_distinct: bool,
        setop: &PgSetOp,
        output_columns: &[PgOutputColumn],
        sort_clause: &[PgSortItem],
        topk_bounds: Option<(usize, usize)>,
    ) -> Result<(PlanNode, Vec<ColumnSpec>), String> {
        let mut top_cols = Vec::with_capacity(output_columns.len());
        for col in output_columns {
            let name = col
                .resname
                .clone()
                .unwrap_or_else(|| format!("col_{}", col.resno));
            top_cols.push(ColumnSpec {
                name,
                pg_type: pg_oid_to_type(col.expr_type_oid)?,
            });
        }
        let node = self.lower_setop_node(setop, &top_cols)?;
        let mut node = if has_distinct {
            PlanNode::Distinct {
                input: Box::new(node),
            }
        } else {
            node
        };
        if let Some((limit, offset)) = topk_bounds {
            let order_by = setop_order_by(sort_clause, output_columns)?;
            node = wrap_topk(node, order_by, limit, offset, top_cols.len(), false);
        }
        Ok((node, top_cols))
    }

    fn align_union_branch(
        branch_plan: PlanNode,
        branch_cols: &[ColumnSpec],
        expected: &[ColumnSpec],
    ) -> Result<PlanNode, String> {
        if branch_cols.len() != expected.len() {
            return Err(format!(
                "UNION branch column count mismatch: expected {}, got {}",
                expected.len(),
                branch_cols.len()
            ));
        }
        let needs_cast = branch_cols
            .iter()
            .zip(expected)
            .any(|(b, e)| b.pg_type != e.pg_type);
        if !needs_cast {
            return Ok(branch_plan);
        }
        let exprs = branch_cols
            .iter()
            .zip(expected)
            .enumerate()
            .map(|(i, (b, e))| {
                if b.pg_type == e.pg_type {
                    Expr::Column(i)
                } else {
                    Expr::Cast {
                        expr: Box::new(Expr::Column(i)),
                        target: e.pg_type,
                    }
                }
            })
            .collect();
        Ok(PlanNode::Project {
            input: Box::new(branch_plan),
            exprs,
        })
    }

    fn lower_setop_node(
        &self,
        node: &PgSetOp,
        expected: &[ColumnSpec],
    ) -> Result<PlanNode, String> {
        match node {
            PgSetOp::Leaf(subq) => {
                let (branch_plan, branch_cols) = self.lower_query(subq)?;
                Self::align_union_branch(branch_plan, &branch_cols, expected)
            }
            PgSetOp::Union { all, left, right } => {
                let l = self.lower_setop_node(left, expected)?;
                let r = self.lower_setop_node(right, expected)?;
                let union_all = match l {
                    PlanNode::UnionAll { mut inputs } => {
                        inputs.push(r);
                        PlanNode::UnionAll { inputs }
                    }
                    other => PlanNode::UnionAll {
                        inputs: vec![other, r],
                    },
                };
                if *all {
                    Ok(union_all)
                } else {
                    Ok(PlanNode::Distinct {
                        input: Box::new(union_all),
                    })
                }
            }
            PgSetOp::Unsupported(kind) => Err(format!(
                "only UNION / UNION ALL set operations are supported (got {kind}; INTERSECT/EXCEPT are rejected)"
            )),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn lower_select_core(
        &self,
        has_aggs: bool,
        from_list: &[PgFromNode],
        where_qual: Option<&PgExpr>,
        target_list: &[PgTargetEntry],
        visible_tles: &[&PgTargetEntry],
        junk_tles: &[&PgTargetEntry],
        group_clause: &[u32],
        having_qual: Option<&PgExpr>,
    ) -> Result<(PlanNode, Vec<ColumnSpec>), String> {
        if from_list.is_empty() {
            return Err("SELECT without FROM tables is not supported".to_string());
        }
        if from_list.len() > 1 {
            return Err(
                "implicit comma joins (`FROM a, b`) are not supported; use explicit `INNER JOIN ... ON` or `LEFT JOIN ... ON`"
                    .to_string(),
            );
        }

        let (mut plan, scope) = self.lower_from_with_where(&from_list[0], where_qual)?;

        let is_agg = has_aggs || !group_clause.is_empty() || having_qual.is_some();
        let mut output_columns = Vec::new();
        let mut seen_names = HashSet::new();
        let iter = visible_tles.iter().copied().chain(junk_tles.iter().copied());

        if is_agg {
            let (group_by, sgref_to_idx) = lower_group_by_clause(group_clause, target_list, &scope)?;
            let mut aggs = Vec::new();
            let mut output_exprs = Vec::new();
            for tle in iter {
                if !tle.resjunk {
                    output_columns.push(build_output_col(tle, &mut seen_names)?);
                }
                let out_expr = if tle.ressortgroupref != 0
                    && let Some(&g_idx) = sgref_to_idx.get(&tle.ressortgroupref)
                {
                    Expr::Column(g_idx)
                } else {
                    lower_post_agg_expr(&tle.expr, &scope, &group_by, &mut aggs)?
                };
                output_exprs.push(out_expr);
            }
            let having = having_qual
                .map(|hq| lower_post_agg_expr(hq, &scope, &group_by, &mut aggs))
                .transpose()?;
            plan = PlanNode::Aggregate { input: Box::new(plan), group_by, aggs, output_exprs, having };
        } else {
            let mut exprs = Vec::new();
            for tle in iter {
                if !tle.resjunk {
                    output_columns.push(build_output_col(tle, &mut seen_names)?);
                }
                exprs.push(lower_expr(&tle.expr, &scope, None)?);
            }
            plan = PlanNode::Project { input: Box::new(plan), exprs };
        }
        Ok((plan, output_columns))
    }

    pub(super) fn lower_from_with_where(
        &self,
        from: &PgFromNode,
        where_qual: Option<&PgExpr>,
    ) -> Result<(PlanNode, RowScope), String> {
        if let PgFromNode::Subquery { rtindex, query } = from
            && query.has_window_funcs
            && let Ok(spec) = inspect_windowed_subquery(query)
            && let Ok((limit, offset, residuals)) =
                extract_rank_bounds(where_qual, *rtindex, spec.rank_attnum)
        {
            let parts = collect_window_junk(&spec)?;
            let (pre_plan, _) = self.lower_select_core(
                spec.has_aggs, spec.from_list, spec.where_qual, spec.target_list,
                &spec.non_rank_visible, &parts.extra_junk, spec.group_clause, spec.having_qual,
            )?;
            let mut sub_plan = wrap_window_topk(pre_plan, &spec, parts, limit, offset);
            let scope = RowScope::single_subquery(*rtindex, spec.visible_len);
            for rq in residuals {
                sub_plan = PlanNode::Filter {
                    input: Box::new(sub_plan),
                    predicate: lower_expr(rq, &scope, None)?,
                };
            }
            return Ok((sub_plan, scope));
        }
        let (mut plan, scope) = self.lower_from(from)?;
        if let Some(wq) = where_qual {
            plan = PlanNode::Filter {
                input: Box::new(plan),
                predicate: lower_expr(wq, &scope, None)?,
            };
        }
        Ok((plan, scope))
    }

    fn lower_simple_select(
        &self,
        q: &PgQuery,
        topk_bounds: Option<(usize, usize)>,
    ) -> Result<(PlanNode, Vec<ColumnSpec>), String> {
        if q.has_window_funcs {
            return super::lower_win_plan::lower_windowed_select(self, q, topk_bounds);
        }
        let PgQueryBody::Select {
            from_list, where_qual, target_list, group_clause, having_qual,
        } = &q.body
        else {
            unreachable!("lower_simple_select called on non-Select body");
        };
        let (junk_tles, sort_refs) = if topk_bounds.is_some() {
            super::lower_topk::select_sort_entries(&q.sort_clause, target_list)?
        } else {
            (Vec::new(), Vec::new())
        };
        let visible_tles: Vec<&PgTargetEntry> = target_list.iter().filter(|t| !t.resjunk).collect();
        let (plan, output_columns) = self.lower_select_core(
            q.has_aggs, from_list, where_qual.as_ref(), target_list,
            &visible_tles, &junk_tles, group_clause, having_qual.as_ref(),
        )?;
        if output_columns.is_empty() {
            return Err("SELECT must project at least one output column".to_string());
        }
        let plan = apply_distinct_and_topk(
            plan,
            q.has_distinct,
            topk_bounds,
            sort_refs,
            output_columns.len(),
            !junk_tles.is_empty(),
        )?;
        Ok((plan, output_columns))
    }

    fn lower_from(&self, node: &PgFromNode) -> Result<(PlanNode, RowScope), String> {
        match node {
            PgFromNode::Relation {
                rtindex,
                relid,
                has_tablesample,
            } => {
                if *has_tablesample {
                    return Err("TABLESAMPLE is not supported".to_string());
                }
                let source_id = self
                    .relid_to_source_id
                    .get(relid)
                    .copied()
                    .ok_or_else(|| format!("internal planner error: unfrozen source relid={relid}"))?;
                let arity = self.sources[source_id].columns.len();
                let scope = RowScope::single_relation(
                    *rtindex,
                    &self.source_attnum_to_idx[source_id],
                    arity,
                );
                Ok((PlanNode::Scan { source_id }, scope))
            }
            PgFromNode::Subquery { rtindex, query } => {
                let (sub_plan, sub_cols) = self.lower_query(query)?;
                let scope = RowScope::single_subquery(*rtindex, sub_cols.len());
                Ok((sub_plan, scope))
            }
            PgFromNode::Join {
                kind,
                left,
                right,
                quals,
            } => {
                let join_kind = match kind {
                    PgJoinKind::Inner => JoinKind::Inner,
                    PgJoinKind::Left => JoinKind::Left,
                    PgJoinKind::Right => JoinKind::Right,
                    PgJoinKind::Full => JoinKind::Full,
                    PgJoinKind::Unsupported(other) => {
                        return Err(format!(
                            "unsupported JOIN type {other} (supported: INNER, LEFT, RIGHT, FULL)"
                        ));
                    }
                };
                let Some(quals) = quals else {
                    return Err(
                        "CROSS JOIN / JOIN without ON condition is not supported".to_string()
                    );
                };
                let (l_plan, l_scope) = self.lower_from(left)?;
                let (r_plan, r_scope) = self.lower_from(right)?;
                let combined = RowScope::concat(&l_scope, &r_scope);

                let mut conjuncts = Vec::new();
                flatten_and(quals, &mut conjuncts);

                let mut left_keys = Vec::new();
                let mut right_keys = Vec::new();
                let mut residuals = Vec::new();
                for q in conjuncts {
                    if let Some((lk, rk)) = try_extract_equi_pair(q, &l_scope, &r_scope)? {
                        left_keys.push(lk);
                        right_keys.push(rk);
                    } else {
                        residuals.push(q);
                    }
                }
                if left_keys.is_empty() {
                    return Err(
                        "JOIN ON clause must contain at least one equality predicate (`left_expr = right_expr`)"
                            .to_string(),
                    );
                }
                if !residuals.is_empty() && join_kind != JoinKind::Inner {
                    return Err(
                        "non-equi residual predicates inside outer JOIN ON are not supported (put filters in WHERE or use equi-join predicates)"
                            .to_string(),
                    );
                }

                let mut joined = PlanNode::Join {
                    kind: join_kind,
                    left: Box::new(l_plan),
                    right: Box::new(r_plan),
                    left_keys,
                    right_keys,
                    left_arity: l_scope.arity,
                    right_arity: r_scope.arity,
                };
                for res in residuals {
                    joined = PlanNode::Filter {
                        input: Box::new(joined),
                        predicate: lower_expr(res, &combined, None)?,
                    };
                }
                Ok((joined, combined))
            }
            PgFromNode::Unsupported(reason) => Err(format!("unsupported {reason}")),
        }
    }
}

