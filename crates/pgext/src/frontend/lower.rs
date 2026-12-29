//! Safe Rust lowering from validated [`PgQuery`] AST to [`LogicalPlan`].

use std::collections::{HashMap, HashSet};

use dogpaddle_core::plan::{
    ColumnSpec, Expr, JoinKind, LogicalPlan, PlanNode, SourceTableSpec,
};
use dogpaddle_core::types::PgType;

use crate::kernel::pg_ast::{
    PgBoolOp, PgExpr, PgFromNode, PgJoinKind, PgOpInfo, PgOutputColumn, PgQuery, PgQueryBody,
    PgSetOp, PgTargetEntry,
};

use super::catalog_meta::{load_relation_meta, load_table_columns, pg_oid_to_type};
use super::lower_expr::{lower_expr, lower_post_agg_expr};
use super::scope::{RowScope, collect_vars_expr, collect_vars_from};
use super::validate::{validate_query_flags, validate_source_relation};

#[derive(Default)]
struct LowerCtx {
    sources: Vec<SourceTableSpec>,
    relid_to_source_id: HashMap<u32, usize>,
    source_attnum_to_idx: Vec<HashMap<i16, usize>>,
}

pub(super) fn lower_root_query(q: &PgQuery) -> Result<LogicalPlan, String> {
    let mut ctx = LowerCtx::default();
    let (root, output_columns) = ctx.lower_query(q)?;
    Ok(LogicalPlan {
        sources: ctx.sources,
        output_columns,
        root,
    })
}

impl LowerCtx {
    fn register_source(&mut self, relid: u32, needed: &HashSet<i16>) -> Result<usize, String> {
        if let Some(&existing_id) = self.relid_to_source_id.get(&relid) {
            let missing: Vec<i16> = needed
                .iter()
                .copied()
                .filter(|a| !self.source_attnum_to_idx[existing_id].contains_key(a))
                .collect();
            if !missing.is_empty() {
                for (att, col) in load_table_columns(relid, Some(&missing))? {
                    let idx = self.sources[existing_id].columns.len();
                    self.sources[existing_id].columns.push(col);
                    self.source_attnum_to_idx[existing_id].insert(att, idx);
                }
            }
            return Ok(existing_id);
        }

        let meta = load_relation_meta(relid)?;
        validate_source_relation(&meta)?;

        let (selected, pk_col_indices) = if !meta.pk_attnums.is_empty() {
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
                        .position(|(att, _)| att == pk_att)
                        .expect("PK attnum must be loaded")
                })
                .collect();
            (loaded, Some(pk_indices))
        } else {
            (load_table_columns(relid, None)?, None)
        };

        let source_id = self.sources.len();
        let mut attnum_map = HashMap::with_capacity(selected.len());
        let mut columns = Vec::with_capacity(selected.len());
        for (idx, (attnum, col)) in selected.into_iter().enumerate() {
            attnum_map.insert(attnum, idx);
            columns.push(col);
        }
        self.sources.push(SourceTableSpec {
            source_id,
            relid,
            schema: meta.schema,
            table: meta.table,
            columns,
            pk_col_indices,
        });
        self.relid_to_source_id.insert(relid, source_id);
        self.source_attnum_to_idx.push(attnum_map);
        Ok(source_id)
    }

    fn lower_query(&mut self, q: &PgQuery) -> Result<(PlanNode, Vec<ColumnSpec>), String> {
        validate_query_flags(q)?;
        match &q.body {
            PgQueryBody::SetOp { op, output_columns } => {
                self.lower_setop_query(q.has_distinct, op, output_columns)
            }
            PgQueryBody::Select {
                from_list,
                where_qual,
                target_list,
                group_clause,
                having_qual,
            } => self.lower_simple_select(
                q.has_aggs,
                q.has_distinct,
                from_list,
                where_qual.as_ref(),
                target_list,
                group_clause,
                having_qual.as_ref(),
            ),
        }
    }

    fn lower_setop_query(
        &mut self,
        has_distinct: bool,
        setop: &PgSetOp,
        output_columns: &[PgOutputColumn],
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
        let node = if has_distinct {
            PlanNode::Distinct {
                input: Box::new(node),
            }
        } else {
            node
        };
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
        &mut self,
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
    fn lower_simple_select(
        &mut self,
        has_aggs: bool,
        has_distinct: bool,
        from_list: &[PgFromNode],
        where_qual: Option<&PgExpr>,
        target_list: &[PgTargetEntry],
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

        let mut needed: HashMap<i32, HashSet<i16>> = HashMap::new();
        collect_vars_from(&from_list[0], &mut needed);
        if let Some(wq) = where_qual {
            collect_vars_expr(wq, &mut needed);
        }
        if let Some(hq) = having_qual {
            collect_vars_expr(hq, &mut needed);
        }
        for tle in target_list {
            collect_vars_expr(&tle.expr, &mut needed);
        }

        let (mut plan, scope) = self.lower_from(&from_list[0], &needed)?;
        if let Some(wq) = where_qual {
            plan = PlanNode::Filter {
                input: Box::new(plan),
                predicate: lower_expr(wq, &scope, None)?,
            };
        }

        let is_agg = has_aggs || !group_clause.is_empty() || having_qual.is_some();
        let mut output_columns = Vec::new();
        let mut seen_names = HashSet::new();

        if is_agg {
            let mut group_by = Vec::new();
            let mut sgref_to_idx = HashMap::new();
            for &sgref in group_clause {
                let tle = target_list
                    .iter()
                    .find(|t| t.ressortgroupref == sgref)
                    .ok_or_else(|| {
                        format!("missing TargetEntry for GROUP BY ressortgroupref={sgref}")
                    })?;
                let idx = group_by.len();
                group_by.push(lower_expr(&tle.expr, &scope, None)?);
                sgref_to_idx.insert(sgref, idx);
            }

            let mut aggs = Vec::new();
            let mut output_exprs = Vec::new();
            for tle in target_list.iter().filter(|t| !t.resjunk) {
                output_columns.push(build_output_col(tle, &mut seen_names)?);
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
            plan = PlanNode::Aggregate {
                input: Box::new(plan),
                group_by,
                aggs,
                output_exprs,
                having,
            };
        } else {
            let mut exprs = Vec::new();
            for tle in target_list.iter().filter(|t| !t.resjunk) {
                output_columns.push(build_output_col(tle, &mut seen_names)?);
                exprs.push(lower_expr(&tle.expr, &scope, None)?);
            }
            plan = PlanNode::Project {
                input: Box::new(plan),
                exprs,
            };
        }

        if output_columns.is_empty() {
            return Err("SELECT must project at least one output column".to_string());
        }
        if has_distinct {
            plan = PlanNode::Distinct {
                input: Box::new(plan),
            };
        }
        Ok((plan, output_columns))
    }

    fn lower_from(
        &mut self,
        node: &PgFromNode,
        needed: &HashMap<i32, HashSet<i16>>,
    ) -> Result<(PlanNode, RowScope), String> {
        match node {
            PgFromNode::Relation {
                rtindex,
                relid,
                has_tablesample,
            } => {
                if *has_tablesample {
                    return Err("TABLESAMPLE is not supported".to_string());
                }
                let empty = HashSet::new();
                let source_id =
                    self.register_source(*relid, needed.get(rtindex).unwrap_or(&empty))?;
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
                let (l_plan, l_scope) = self.lower_from(left, needed)?;
                let (r_plan, r_scope) = self.lower_from(right, needed)?;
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

fn build_output_col(tle: &PgTargetEntry, seen: &mut HashSet<String>) -> Result<ColumnSpec, String> {
    let name = tle
        .resname
        .clone()
        .unwrap_or_else(|| format!("col_{}", tle.resno));
    if !seen.insert(name.clone()) {
        return Err(format!(
            "duplicate output column name '{name}' in SELECT list; add explicit column aliases"
        ));
    }
    Ok(ColumnSpec {
        name,
        pg_type: pg_oid_to_type(tle.expr_type_oid)?,
    })
}

fn flatten_and<'a>(expr: &'a PgExpr, out: &mut Vec<&'a PgExpr>) {
    if let PgExpr::Bool {
        op: PgBoolOp::And,
        args,
    } = expr
    {
        for a in args {
            flatten_and(a, out);
        }
    } else {
        out.push(expr);
    }
}

fn try_extract_equi_pair(
    qual: &PgExpr,
    left_scope: &RowScope,
    right_scope: &RowScope,
) -> Result<Option<(Expr, Expr)>, String> {
    let PgExpr::Op(op) = qual else {
        return Ok(None);
    };
    if op.is_distinct || op.name != "=" || op.args.len() != 2 {
        return Ok(None);
    }
    let (lhs, rhs) = (&op.args[0], &op.args[1]);
    let mut lhs_vars = HashMap::new();
    let mut rhs_vars = HashMap::new();
    collect_vars_expr(lhs, &mut lhs_vars);
    collect_vars_expr(rhs, &mut rhs_vars);
    let lhs_rts: HashSet<i32> = lhs_vars.keys().copied().collect();
    let rhs_rts: HashSet<i32> = rhs_vars.keys().copied().collect();

    let (l_node, r_node) = if !lhs_rts.is_empty()
        && lhs_rts.is_subset(&left_scope.rtindices)
        && !rhs_rts.is_empty()
        && rhs_rts.is_subset(&right_scope.rtindices)
    {
        (lhs, rhs)
    } else if !lhs_rts.is_empty()
        && lhs_rts.is_subset(&right_scope.rtindices)
        && !rhs_rts.is_empty()
        && rhs_rts.is_subset(&left_scope.rtindices)
    {
        (rhs, lhs)
    } else {
        return Ok(None);
    };

    let l_ty = pg_oid_to_type(expr_type_oid_of(l_node)?)?;
    let r_ty = pg_oid_to_type(expr_type_oid_of(r_node)?)?;
    let mut l_expr = lower_expr(l_node, left_scope, None)?;
    let mut r_expr = lower_expr(r_node, right_scope, None)?;
    if l_ty != r_ty {
        let common = PgType::common_numeric(l_ty, r_ty)
            .ok_or_else(|| format!("incompatible join key types {l_ty:?} and {r_ty:?}"))?;
        if l_ty != common {
            l_expr = Expr::Cast {
                expr: Box::new(l_expr),
                target: common,
            };
        }
        if r_ty != common {
            r_expr = Expr::Cast {
                expr: Box::new(r_expr),
                target: common,
            };
        }
    }
    Ok(Some((l_expr, r_expr)))
}

fn expr_type_oid_of(expr: &PgExpr) -> Result<u32, String> {
    match expr {
        PgExpr::Var { type_oid, .. }
        | PgExpr::Const { type_oid, .. }
        | PgExpr::Relabel {
            result_type_oid: type_oid,
            ..
        }
        | PgExpr::Op(PgOpInfo {
            result_type_oid: type_oid,
            ..
        })
        | PgExpr::Case {
            result_type_oid: type_oid,
            ..
        }
        | PgExpr::Coalesce {
            result_type_oid: type_oid,
            ..
        } => Ok(*type_oid),
        PgExpr::Func(f) => Ok(f.result_type_oid),
        PgExpr::Agg(a) => Ok(a.result_type_oid),
        PgExpr::Bool { .. }
        | PgExpr::NullTest { .. }
        | PgExpr::BoolTest { .. }
        | PgExpr::ScalarArrayOp { .. } => Ok(16),
        other => Err(format!("cannot infer type of expression {other:?}")),
    }
}
