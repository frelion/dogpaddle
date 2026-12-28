//! PostgreSQL 18 `Query` tree parser, validator, and translator into
//! [`dogpaddle_engine::LogicalPlan`].
//!
//! Uses PostgreSQL's own `raw_parser` and `pg_analyze_and_rewrite_fixedparams`
//! so table resolution, view expansion, type inference, and implicit casts
//! match PostgreSQL 18 100%. Every unsupported SQL construct, volatile/stable
//! function, float aggregate, collation-dependent ordering, or non-regular
//! source table is rejected fail-closed at creation time.

use std::collections::{HashMap, HashSet};
use std::ffi::{CStr, CString};

use dogpaddle_engine::{
    AggFunc, AggSpec, BinaryOp, ColumnSpec, Expr, JoinKind, LogicalPlan, PgType, PlanNode,
    SourceTableSpec, UnaryOp, Value,
};
use pgrx::datum::DatumWithOid;
use pgrx::prelude::*;

/// Parse, analyze, rewrite, validate, and lower a SQL `SELECT` query string
/// into a pure-Rust [`LogicalPlan`].
pub fn compile_sql_to_plan(query_sql: &str) -> Result<LogicalPlan, String> {
    let trimmed = query_sql.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return Err("query SQL must not be empty".to_string());
    }
    let c_sql =
        CString::new(trimmed).map_err(|_| "query SQL contains interior NUL byte".to_string())?;

    // Run PostgreSQL's parser + analyzer + rewriter inside PgTryBuilder so any
    // PG syntax/name-resolution ERROR is cleanly converted into Err(String).
    let query_ptr: *mut pg_sys::Query = PgTryBuilder::new(std::panic::AssertUnwindSafe(|| unsafe {
        let raw_list = pg_sys::raw_parser(c_sql.as_ptr(), pg_sys::RawParseMode::RAW_PARSE_DEFAULT);
        if list_len(raw_list) != 1 {
            return Err("query SQL must contain exactly one SELECT statement".to_string());
        }
        let raw_stmt = list_nth_ptr::<pg_sys::RawStmt>(raw_list, 0);
        if raw_stmt.is_null() {
            return Err("raw_parser returned null statement".to_string());
        }

        let query_list = pg_sys::pg_analyze_and_rewrite_fixedparams(
            raw_stmt,
            c_sql.as_ptr(),
            std::ptr::null(),
            0,
            std::ptr::null_mut(),
        );
        if list_len(query_list) != 1 {
            return Err(
                "rewritten query must produce exactly one SELECT Query (rules expanding to multiple queries are unsupported)"
                    .to_string(),
            );
        }
        let q = list_nth_ptr::<pg_sys::Query>(query_list, 0);
        if q.is_null() {
            return Err("pg_analyze_and_rewrite_fixedparams returned null Query".to_string());
        }
        Ok(q)
    }))
    .catch_others(|err| Err(format!("SQL parse/analyze error: {err:?}")))
    .execute()?;

    let mut ctx = PlannerCtx::default();
    let (root, output_columns) = ctx.lower_query(query_ptr)?;

    if ctx.sources.is_empty() {
        return Err("streaming table query must reference at least one source table".to_string());
    }

    Ok(LogicalPlan {
        sources: ctx.sources,
        output_columns,
        root,
    })
}

/// Maps PG type OID to our supported exact deterministic [`PgType`].
pub fn pg_oid_to_type(oid: pg_sys::Oid) -> Result<PgType, String> {
    match oid {
        pg_sys::BOOLOID => Ok(PgType::Bool),
        pg_sys::INT2OID => Ok(PgType::Int2),
        pg_sys::INT4OID => Ok(PgType::Int4),
        pg_sys::INT8OID => Ok(PgType::Int8),
        pg_sys::NUMERICOID => Ok(PgType::Numeric),
        pg_sys::TEXTOID | pg_sys::VARCHAROID | pg_sys::BPCHAROID => Ok(PgType::Text),
        pg_sys::BYTEAOID => Ok(PgType::Bytea),
        other => {
            let type_name = format_type_name(other);
            Err(format!(
                "unsupported PostgreSQL data type '{type_name}' (oid={})",
                other.to_u32()
            ))
        }
    }
}

/// SQL type DDL string corresponding to [`PgType`] for `CREATE TABLE`.
pub fn pg_type_to_sql(ty: PgType) -> &'static str {
    match ty {
        PgType::Bool => "BOOLEAN",
        PgType::Int2 => "SMALLINT",
        PgType::Int4 => "INTEGER",
        PgType::Int8 => "BIGINT",
        PgType::Numeric => "NUMERIC",
        PgType::Text => "TEXT",
        PgType::Bytea => "BYTEA",
    }
}

fn format_type_name(oid: pg_sys::Oid) -> String {
    Spi::connect(|client| {
        let mut rows = client.select(
            "SELECT pg_catalog.format_type($1::oid, -1)::text",
            Some(1),
            &[DatumWithOid::from(oid)],
        )?;
        Ok::<_, spi::Error>(
            rows.next()
                .and_then(|r| r.get::<String>(1).ok().flatten())
                .unwrap_or_else(|| format!("oid({})", oid.to_u32())),
        )
    })
    .unwrap_or_else(|_| format!("oid({})", oid.to_u32()))
}

#[derive(Default)]
struct PlannerCtx {
    /// Physical source tables deduplicated by `relid`.
    sources: Vec<SourceTableSpec>,
    relid_to_source_id: HashMap<u32, usize>,
    /// Per-source map from PG `attnum` (1-based) -> column index in `SourceTableSpec.columns`.
    source_attnum_to_idx: Vec<HashMap<i16, usize>>,
}

/// Column binding map for the current relational scope:
/// maps `(rtindex, attnum)` -> 0-based column index in the current stream's [`Row`].
struct RowScope {
    cols: HashMap<(i32, i16), usize>,
    arity: usize,
    rtindices: HashSet<i32>,
}

impl RowScope {
    fn single_relation(
        rtindex: i32,
        attnum_to_idx: &HashMap<i16, usize>,
        arity: usize,
    ) -> Self {
        let mut cols = HashMap::with_capacity(attnum_to_idx.len());
        for (&attnum, &col_idx) in attnum_to_idx {
            cols.insert((rtindex, attnum), col_idx);
        }
        let mut rtindices = HashSet::new();
        rtindices.insert(rtindex);
        Self {
            cols,
            arity,
            rtindices,
        }
    }

    fn concat(left: &RowScope, right: &RowScope) -> Self {
        let mut cols = left.cols.clone();
        for (&(rt, att), &idx) in &right.cols {
            cols.insert((rt, att), left.arity + idx);
        }
        let mut rtindices = left.rtindices.clone();
        rtindices.extend(right.rtindices.iter().copied());
        Self {
            cols,
            arity: left.arity + right.arity,
            rtindices,
        }
    }
}

impl PlannerCtx {
    /// Register (or reuse) a physical source table, validating fail-closed:
    /// - regular heap table (`relkind = 'r'`)
    /// - permanent logged table (`relpersistence = 'p'`)
    /// - either has a PRIMARY KEY (of supported types) OR has `REPLICA IDENTITY FULL` (`'f'`).
    ///
    /// For PK tables, only PK + referenced columns are validated and scanned;
    /// for non-PK FULL bag tables, all live columns are scanned so bag row
    /// equality matches PostgreSQL's full tuple.
    fn register_source_table(
        &mut self,
        relid: pg_sys::Oid,
        needed_attnums: &HashSet<i16>,
    ) -> Result<usize, String> {
        let relid_u32 = relid.to_u32();
        if let Some(&existing_id) = self.relid_to_source_id.get(&relid_u32) {
            // Ensure all newly needed attnums are present in the existing source spec.
            let missing: Vec<i16> = needed_attnums
                .iter()
                .copied()
                .filter(|a| !self.source_attnum_to_idx[existing_id].contains_key(a))
                .collect();
            if missing.is_empty() {
                return Ok(existing_id);
            }
            // Add the newly needed columns to the existing source spec.
            let extra = load_table_columns(relid, Some(&missing))?;
            for (attnum, col_spec) in extra {
                let idx = self.sources[existing_id].columns.len();
                self.sources[existing_id].columns.push(col_spec);
                self.source_attnum_to_idx[existing_id].insert(attnum, idx);
            }
            return Ok(existing_id);
        }

        let (schema, table, relkind, relpersistence, relreplident): (
            String,
            String,
            String,
            String,
            String,
        ) = Spi::connect(|client| {
            let mut rows = client.select(
                "SELECT n.nspname::text, c.relname::text, c.relkind::text,
                        c.relpersistence::text, c.relreplident::text
                 FROM pg_catalog.pg_class c
                 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
                 WHERE c.oid = $1::oid",
                Some(1),
                &[DatumWithOid::from(relid)],
            )?;
            let Some(row) = rows.next() else {
                return Ok(None);
            };
            Ok::<_, spi::Error>(Some((
                row.get(1)?.unwrap(),
                row.get(2)?.unwrap(),
                row.get(3)?.unwrap(),
                row.get(4)?.unwrap(),
                row.get(5)?.unwrap(),
            )))
        })
        .map_err(|e| format!("failed to inspect source relation oid={relid_u32}: {e}"))?
        .ok_or_else(|| format!("source relation oid={relid_u32} does not exist"))?;

        if relkind != "r" {
            return Err(format!(
                "source table {schema}.{table} has unsupported relkind '{relkind}' (only regular heap tables are supported; partitioned/foreign/views are rejected)"
            ));
        }
        if relpersistence != "p" {
            return Err(format!(
                "source table {schema}.{table} is UNLOGGED or TEMPORARY (relpersistence='{relpersistence}'); only permanent logged tables are supported"
            ));
        }

        // Check primary key attnums in key order.
        let pk_attnums: Vec<i16> = Spi::connect(|client| {
            let rows = client.select(
                "SELECT a.attnum::int2
                 FROM pg_catalog.pg_index i
                 JOIN pg_catalog.pg_attribute a
                   ON a.attrelid = i.indrelid AND a.attnum = ANY(i.indkey)
                 WHERE i.indrelid = $1::oid AND i.indisprimary
                 ORDER BY array_position(i.indkey, a.attnum)",
                None,
                &[DatumWithOid::from(relid)],
            )?;
            let mut out = Vec::new();
            for row in rows {
                out.push(row.get::<i16>(1)?.unwrap());
            }
            Ok::<_, spi::Error>(out)
        })
        .map_err(|e| format!("failed to inspect primary key of {schema}.{table}: {e}"))?;

        let (selected_cols, pk_col_indices) = if !pk_attnums.is_empty() {
            // PK table: include all PK attnums + all referenced attnums (sorted by attnum).
            let mut want: Vec<i16> = pk_attnums
                .iter()
                .copied()
                .chain(needed_attnums.iter().copied())
                .collect();
            want.sort_unstable();
            want.dedup();
            let loaded = load_table_columns(relid, Some(&want))?;
            let pk_indices: Vec<usize> = pk_attnums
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
            // Non-PK bag table: MUST have REPLICA IDENTITY FULL ('f')!
            if relreplident != "f" {
                return Err(format!(
                    "source table {schema}.{table} has no PRIMARY KEY and does not have REPLICA IDENTITY FULL (current='{relreplident}'); add a PRIMARY KEY or run `ALTER TABLE {schema}.{table} REPLICA IDENTITY FULL`"
                ));
            }
            // Load ALL live columns so bag row identity matches full PG tuples on UPDATE/DELETE!
            let loaded = load_table_columns(relid, None)?;
            (loaded, None)
        };

        let source_id = self.sources.len();
        let mut attnum_map = HashMap::with_capacity(selected_cols.len());
        let mut columns = Vec::with_capacity(selected_cols.len());
        for (idx, (attnum, col_spec)) in selected_cols.into_iter().enumerate() {
            attnum_map.insert(attnum, idx);
            columns.push(col_spec);
        }

        self.sources.push(SourceTableSpec {
            source_id,
            relid: relid_u32,
            schema,
            table,
            columns,
            pk_col_indices,
        });
        self.relid_to_source_id.insert(relid_u32, source_id);
        self.source_attnum_to_idx.push(attnum_map);
        Ok(source_id)
    }

    fn lower_query(
        &mut self,
        query: *mut pg_sys::Query,
    ) -> Result<(PlanNode, Vec<ColumnSpec>), String> {
        let q = unsafe { &*query };

        if q.commandType != pg_sys::CmdType::CMD_SELECT {
            return Err("only SELECT queries are supported for streaming tables".to_string());
        }
        if q.hasWindowFuncs || !q.windowClause.is_null() {
            return Err("window functions (OVER) are not supported".to_string());
        }
        if q.hasTargetSRFs {
            return Err("set-returning functions in SELECT list are not supported".to_string());
        }
        if q.hasSubLinks {
            return Err("subqueries (SubLinks / EXISTS / IN subquery / scalar subquery) are not supported".to_string());
        }
        if q.hasDistinctOn {
            return Err("SELECT DISTINCT ON is not supported (use SELECT DISTINCT)".to_string());
        }
        if q.hasRecursive || q.hasModifyingCTE || !q.cteList.is_null() {
            return Err("CTEs (WITH / WITH RECURSIVE) are not supported".to_string());
        }
        if q.hasForUpdate || !q.rowMarks.is_null() {
            return Err("FOR UPDATE / FOR SHARE locking clauses are not supported".to_string());
        }
        if q.hasRowSecurity {
            return Err("row-level security policies are not supported".to_string());
        }
        if !q.groupingSets.is_null() || q.groupDistinct {
            return Err("GROUPING SETS / ROLLUP / CUBE / GROUP BY DISTINCT are not supported".to_string());
        }
        if !q.havingQual.is_null() {
            return Err("HAVING clause is not supported yet".to_string());
        }
        if !q.sortClause.is_null() {
            return Err("ORDER BY is not supported on streaming tables (query the streaming table with ORDER BY instead)".to_string());
        }
        if !q.limitCount.is_null() || !q.limitOffset.is_null() {
            return Err("LIMIT / OFFSET is not supported on streaming tables".to_string());
        }

        // Branch 1: Set operations (`UNION ALL` / `UNION`)
        if !q.setOperations.is_null() {
            return self.lower_set_operation_query(q);
        }

        // Branch 2: Single SELECT block
        self.lower_simple_select(q)
    }

    fn lower_set_operation_query(
        &mut self,
        q: &pg_sys::Query,
    ) -> Result<(PlanNode, Vec<ColumnSpec>), String> {
        // Extract top-level output column names and types from `q.targetList`.
        let mut top_cols = Vec::new();
        for tle_ptr in list_iter_ptr::<pg_sys::TargetEntry>(q.targetList) {
            let tle = unsafe { &*tle_ptr };
            if tle.resjunk {
                continue;
            }
            let name = cstr_to_string(tle.resname)
                .unwrap_or_else(|| format!("col_{}", tle.resno));
            let expr_type = expr_type_oid(tle.expr)?;
            let pg_type = pg_oid_to_type(expr_type)?;
            top_cols.push(ColumnSpec { name, pg_type });
        }

        let node = self.lower_set_op_node(q.setOperations, q.rtable, &top_cols)?;
        let node = if !q.distinctClause.is_null() {
            PlanNode::Distinct {
                input: Box::new(node),
            }
        } else {
            node
        };
        Ok((node, top_cols))
    }

    fn lower_set_op_node(
        &mut self,
        node: *mut pg_sys::Node,
        rtable: *mut pg_sys::List,
        expected_cols: &[ColumnSpec],
    ) -> Result<PlanNode, String> {
        let tag = unsafe { (*node).type_ };
        match tag {
            pg_sys::NodeTag::T_RangeTblRef => {
                let rtr = unsafe { &*(node as *const pg_sys::RangeTblRef) };
                let rte = get_rte(rtable, rtr.rtindex)?;
                if rte.rtekind != pg_sys::RTEKind::RTE_SUBQUERY || rte.subquery.is_null() {
                    return Err("unexpected non-subquery leaf inside UNION ALL".to_string());
                }
                let (branch_plan, branch_cols) = self.lower_query(rte.subquery)?;
                if branch_cols.len() != expected_cols.len() {
                    return Err(format!(
                        "UNION branch column count mismatch: expected {}, got {}",
                        expected_cols.len(),
                        branch_cols.len()
                    ));
                }
                // Insert explicit casts if PG promoted a branch column (e.g. int4 -> int8/numeric).
                let needs_cast = branch_cols
                    .iter()
                    .zip(expected_cols.iter())
                    .any(|(b, e)| b.pg_type != e.pg_type);
                if needs_cast {
                    let cast_exprs = branch_cols
                        .iter()
                        .zip(expected_cols.iter())
                        .enumerate()
                        .map(|(idx, (b, e))| {
                            if b.pg_type == e.pg_type {
                                Expr::Column(idx)
                            } else {
                                Expr::Cast {
                                    expr: Box::new(Expr::Column(idx)),
                                    target: e.pg_type,
                                }
                            }
                        })
                        .collect();
                    Ok(PlanNode::Project {
                        input: Box::new(branch_plan),
                        exprs: cast_exprs,
                    })
                } else {
                    Ok(branch_plan)
                }
            }
            pg_sys::NodeTag::T_SetOperationStmt => {
                let setop = unsafe { &*(node as *const pg_sys::SetOperationStmt) };
                if setop.op != pg_sys::SetOperation::SETOP_UNION {
                    return Err(
                        "only UNION / UNION ALL set operations are supported (INTERSECT/EXCEPT are rejected)"
                            .to_string(),
                    );
                }
                let left = self.lower_set_op_node(setop.larg, rtable, expected_cols)?;
                let right = self.lower_set_op_node(setop.rarg, rtable, expected_cols)?;
                let union_all = match left {
                    PlanNode::UnionAll { mut inputs } => {
                        inputs.push(right);
                        PlanNode::UnionAll { inputs }
                    }
                    other => PlanNode::UnionAll {
                        inputs: vec![other, right],
                    },
                };
                if setop.all {
                    Ok(union_all)
                } else {
                    Ok(PlanNode::Distinct {
                        input: Box::new(union_all),
                    })
                }
            }
            other => Err(format!("unsupported set operation node tag: {other:?}")),
        }
    }

    fn lower_simple_select(
        &mut self,
        q: &pg_sys::Query,
    ) -> Result<(PlanNode, Vec<ColumnSpec>), String> {
        if q.jointree.is_null() {
            return Err("SELECT without FROM clause is not supported".to_string());
        }
        let jointree = unsafe { &*q.jointree };
        let from_len = list_len(jointree.fromlist);
        if from_len == 0 {
            return Err("SELECT without FROM tables is not supported".to_string());
        }
        if from_len > 1 {
            return Err(
                "implicit comma joins (`FROM a, b`) are not supported; use explicit `INNER JOIN ... ON` or `LEFT JOIN ... ON`"
                    .to_string(),
            );
        }

        // Pre-scan all referenced `(rtindex, attnum)` pairs across FROM quals, WHERE, and targetList
        // (resolving RTE_JOIN and RTE_GROUP aliases) so PK source tables load exactly needed columns.
        let mut needed_by_rt: HashMap<i32, HashSet<i16>> = HashMap::new();
        collect_referenced_vars_in_node(
            list_nth_ptr::<pg_sys::Node>(jointree.fromlist, 0),
            q.rtable,
            &mut needed_by_rt,
        )?;
        collect_referenced_vars_in_node(jointree.quals, q.rtable, &mut needed_by_rt)?;
        for tle_ptr in list_iter_ptr::<pg_sys::TargetEntry>(q.targetList) {
            let tle = unsafe { &*tle_ptr };
            collect_referenced_vars_in_node(tle.expr as *mut pg_sys::Node, q.rtable, &mut needed_by_rt)?;
        }

        // 1. Lower FROM / JOIN tree
        let from_root = list_nth_ptr::<pg_sys::Node>(jointree.fromlist, 0);
        let (mut plan, scope) = self.lower_from_node(from_root, q.rtable, &needed_by_rt)?;

        // 2. Lower WHERE filter
        if !jointree.quals.is_null() {
            let pred = lower_expr(jointree.quals, q.rtable, &scope, None)?;
            plan = PlanNode::Filter {
                input: Box::new(plan),
                predicate: pred,
            };
        }

        // 3. Lower SELECT targetList (+ optional GROUP BY / Aggregate)
        let is_agg = q.hasAggs || !q.groupClause.is_null();
        let mut output_columns = Vec::new();
        let mut seen_col_names = HashSet::new();

        if is_agg {
            // Collect GROUP BY expressions from SortGroupClause -> matching TargetEntry.
            let mut group_by_exprs = Vec::new();
            let mut sortgroupref_to_idx: HashMap<u32, usize> = HashMap::new();
            for sgc_ptr in list_iter_ptr::<pg_sys::SortGroupClause>(q.groupClause) {
                let sgc = unsafe { &*sgc_ptr };
                let tle = find_tle_by_sortgroupref(q.targetList, sgc.tleSortGroupRef)
                    .ok_or_else(|| {
                        format!(
                            "missing TargetEntry for GROUP BY ressortgroupref={}",
                            sgc.tleSortGroupRef
                        )
                    })?;
                let lowered = lower_expr(tle.expr as *mut pg_sys::Node, q.rtable, &scope, None)?;
                let g_idx = group_by_exprs.len();
                group_by_exprs.push(lowered);
                sortgroupref_to_idx.insert(sgc.tleSortGroupRef, g_idx);
            }

            let mut aggs: Vec<AggSpec> = Vec::new();
            let mut output_exprs: Vec<Expr> = Vec::new();

            for tle_ptr in list_iter_ptr::<pg_sys::TargetEntry>(q.targetList) {
                let tle = unsafe { &*tle_ptr };
                if tle.resjunk {
                    continue;
                }
                let col_name = unique_output_col_name(tle, &mut seen_col_names)?;
                let pg_type = pg_oid_to_type(expr_type_oid(tle.expr)?)?;
                output_columns.push(ColumnSpec {
                    name: col_name,
                    pg_type,
                });

                let out_expr = if tle.ressortgroupref != 0
                    && let Some(&g_idx) = sortgroupref_to_idx.get(&tle.ressortgroupref)
                {
                    Expr::Column(g_idx)
                } else {
                    lower_post_agg_expr(
                        tle.expr as *mut pg_sys::Node,
                        q.rtable,
                        &scope,
                        &group_by_exprs,
                        &mut aggs,
                    )?
                };
                output_exprs.push(out_expr);
            }

            plan = PlanNode::Aggregate {
                input: Box::new(plan),
                group_by: group_by_exprs,
                aggs,
                output_exprs,
            };
        } else {
            let mut proj_exprs = Vec::new();
            for tle_ptr in list_iter_ptr::<pg_sys::TargetEntry>(q.targetList) {
                let tle = unsafe { &*tle_ptr };
                if tle.resjunk {
                    continue;
                }
                let col_name = unique_output_col_name(tle, &mut seen_col_names)?;
                let pg_type = pg_oid_to_type(expr_type_oid(tle.expr)?)?;
                output_columns.push(ColumnSpec {
                    name: col_name,
                    pg_type,
                });
                proj_exprs.push(lower_expr(
                    tle.expr as *mut pg_sys::Node,
                    q.rtable,
                    &scope,
                    None,
                )?);
            }

            plan = PlanNode::Project {
                input: Box::new(plan),
                exprs: proj_exprs,
            };
        }

        if output_columns.is_empty() {
            return Err("SELECT must project at least one output column".to_string());
        }

        // 4. Optional SELECT DISTINCT
        if !q.distinctClause.is_null() {
            plan = PlanNode::Distinct {
                input: Box::new(plan),
            };
        }

        Ok((plan, output_columns))
    }

    fn lower_from_node(
        &mut self,
        node: *mut pg_sys::Node,
        rtable: *mut pg_sys::List,
        needed_by_rt: &HashMap<i32, HashSet<i16>>,
    ) -> Result<(PlanNode, RowScope), String> {
        if node.is_null() {
            return Err("unexpected null node in FROM clause".to_string());
        }
        let tag = unsafe { (*node).type_ };
        match tag {
            pg_sys::NodeTag::T_RangeTblRef => {
                let rtr = unsafe { &*(node as *const pg_sys::RangeTblRef) };
                let rte = get_rte(rtable, rtr.rtindex)?;
                if rte.rtekind != pg_sys::RTEKind::RTE_RELATION {
                    return Err(format!(
                        "unsupported FROM item kind {:?} (only base tables are supported; subqueries/functions/VALUES in FROM are rejected)",
                        rte.rtekind
                    ));
                }
                if !rte.tablesample.is_null() {
                    return Err("TABLESAMPLE is not supported".to_string());
                }
                let empty_set = HashSet::new();
                let needed = needed_by_rt.get(&rtr.rtindex).unwrap_or(&empty_set);
                let source_id = self.register_source_table(rte.relid, needed)?;
                let arity = self.sources[source_id].columns.len();
                let scope = RowScope::single_relation(
                    rtr.rtindex,
                    &self.source_attnum_to_idx[source_id],
                    arity,
                );
                Ok((PlanNode::Scan { source_id }, scope))
            }
            pg_sys::NodeTag::T_JoinExpr => {
                let j = unsafe { &*(node as *const pg_sys::JoinExpr) };
                let kind = match j.jointype {
                    pg_sys::JoinType::JOIN_INNER => JoinKind::Inner,
                    pg_sys::JoinType::JOIN_LEFT => JoinKind::Left,
                    other => {
                        return Err(format!(
                            "unsupported JOIN type {:?} (only INNER JOIN and LEFT JOIN are supported)",
                            other
                        ));
                    }
                };
                if j.quals.is_null() {
                    return Err(
                        "CROSS JOIN / JOIN without ON condition is not supported".to_string()
                    );
                }

                let (left_plan, left_scope) =
                    self.lower_from_node(j.larg, rtable, needed_by_rt)?;
                let (right_plan, right_scope) =
                    self.lower_from_node(j.rarg, rtable, needed_by_rt)?;
                let combined_scope = RowScope::concat(&left_scope, &right_scope);

                let mut conjuncts = Vec::new();
                flatten_and_quals(j.quals, &mut conjuncts);

                let mut left_keys = Vec::new();
                let mut right_keys = Vec::new();
                let mut residuals = Vec::new();

                for qual in conjuncts {
                    if let Some((lk, rk)) = try_extract_equi_join_pair(
                        qual,
                        rtable,
                        &left_scope,
                        &right_scope,
                    )? {
                        left_keys.push(lk);
                        right_keys.push(rk);
                    } else {
                        residuals.push(qual);
                    }
                }

                if left_keys.is_empty() {
                    return Err(
                        "JOIN ON clause must contain at least one equality predicate (`left_expr = right_expr`)"
                            .to_string(),
                    );
                }
                if !residuals.is_empty() && kind == JoinKind::Left {
                    return Err(
                        "non-equi residual predicates inside LEFT JOIN ON are not supported (put filters in WHERE or use equi-join predicates)"
                            .to_string(),
                    );
                }

                let mut joined = PlanNode::Join {
                    kind,
                    left: Box::new(left_plan),
                    right: Box::new(right_plan),
                    left_keys,
                    right_keys,
                    right_arity: right_scope.arity,
                };

                for res_qual in residuals {
                    let pred = lower_expr(res_qual, rtable, &combined_scope, None)?;
                    joined = PlanNode::Filter {
                        input: Box::new(joined),
                        predicate: pred,
                    };
                }

                Ok((joined, combined_scope))
            }
            other => Err(format!("unsupported FROM tree node tag: {other:?}")),
        }
    }
}

fn load_table_columns(
    relid: pg_sys::Oid,
    attnum_filter: Option<&[i16]>,
) -> Result<Vec<(i16, ColumnSpec)>, String> {
    let raw_cols: Vec<(i16, String, pg_sys::Oid)> = Spi::connect(|client| {
        let rows = client.select(
            "SELECT a.attnum::int2, a.attname::text, a.atttypid::oid
             FROM pg_catalog.pg_attribute a
             WHERE a.attrelid = $1::oid AND a.attnum > 0 AND NOT a.attisdropped
             ORDER BY a.attnum",
            None,
            &[DatumWithOid::from(relid)],
        )?;
        let mut out = Vec::new();
        for row in rows {
            out.push((
                row.get::<i16>(1)?.unwrap(),
                row.get::<String>(2)?.unwrap(),
                row.get::<pg_sys::Oid>(3)?.unwrap(),
            ));
        }
        Ok::<_, spi::Error>(out)
    })
    .map_err(|e| format!("failed to query columns for oid={}: {e}", relid.to_u32()))?;

    let mut out = Vec::new();
    for (attnum, name, typoid) in raw_cols {
        if let Some(wanted) = attnum_filter
            && !wanted.contains(&attnum)
        {
            continue;
        }
        let pg_type = pg_oid_to_type(typoid)
            .map_err(|e| format!("column '{name}' on relid {}: {e}", relid.to_u32()))?;
        out.push((attnum, ColumnSpec { name, pg_type }));
    }
    Ok(out)
}

fn unique_output_col_name(
    tle: &pg_sys::TargetEntry,
    seen: &mut HashSet<String>,
) -> Result<String, String> {
    let name = cstr_to_string(tle.resname).unwrap_or_else(|| format!("col_{}", tle.resno));
    if !seen.insert(name.clone()) {
        return Err(format!(
            "duplicate output column name '{name}' in SELECT list; add explicit column aliases"
        ));
    }
    Ok(name)
}

fn find_tle_by_sortgroupref(
    target_list: *mut pg_sys::List,
    sgref: u32,
) -> Option<&'static pg_sys::TargetEntry> {
    for tle_ptr in list_iter_ptr::<pg_sys::TargetEntry>(target_list) {
        let tle = unsafe { &*tle_ptr };
        if tle.ressortgroupref == sgref {
            return Some(tle);
        }
    }
    None
}

fn flatten_and_quals(node: *mut pg_sys::Node, out: &mut Vec<*mut pg_sys::Node>) {
    if node.is_null() {
        return;
    }
    let tag = unsafe { (*node).type_ };
    if tag == pg_sys::NodeTag::T_BoolExpr {
        let be = unsafe { &*(node as *const pg_sys::BoolExpr) };
        if be.boolop == pg_sys::BoolExprType::AND_EXPR {
            for arg in list_iter_ptr::<pg_sys::Node>(be.args) {
                flatten_and_quals(arg, out);
            }
            return;
        }
    }
    out.push(node);
}

fn try_extract_equi_join_pair(
    qual: *mut pg_sys::Node,
    rtable: *mut pg_sys::List,
    left_scope: &RowScope,
    right_scope: &RowScope,
) -> Result<Option<(Expr, Expr)>, String> {
    let tag = unsafe { (*qual).type_ };
    if tag != pg_sys::NodeTag::T_OpExpr {
        return Ok(None);
    }
    let op = unsafe { &*(qual as *const pg_sys::OpExpr) };
    let op_name = get_op_name(op.opno)?;
    if op_name != "=" || list_len(op.args) != 2 {
        return Ok(None);
    }
    let lhs = list_nth_ptr::<pg_sys::Node>(op.args, 0);
    let rhs = list_nth_ptr::<pg_sys::Node>(op.args, 1);

    let mut lhs_rts = HashSet::new();
    let mut rhs_rts = HashSet::new();
    collect_rtindices_in_node(lhs, rtable, &mut lhs_rts)?;
    collect_rtindices_in_node(rhs, rtable, &mut rhs_rts)?;

    let lhs_in_left = !lhs_rts.is_empty() && lhs_rts.is_subset(&left_scope.rtindices);
    let rhs_in_right = !rhs_rts.is_empty() && rhs_rts.is_subset(&right_scope.rtindices);
    let lhs_in_right = !lhs_rts.is_empty() && lhs_rts.is_subset(&right_scope.rtindices);
    let rhs_in_left = !rhs_rts.is_empty() && rhs_rts.is_subset(&left_scope.rtindices);

    let (l_node, r_node) = if lhs_in_left && rhs_in_right {
        (lhs, rhs)
    } else if lhs_in_right && rhs_in_left {
        (rhs, lhs)
    } else {
        return Ok(None);
    };

    // Align types if PG used a cross-type equality operator (e.g., int4 = int8 or int4 = numeric).
    let l_ty = pg_oid_to_type(expr_type_oid(l_node as *mut pg_sys::Expr)?)?;
    let r_ty = pg_oid_to_type(expr_type_oid(r_node as *mut pg_sys::Expr)?)?;
    let mut l_expr = lower_expr(l_node, rtable, left_scope, None)?;
    let mut r_expr = lower_expr(r_node, rtable, right_scope, None)?;

    if l_ty != r_ty {
        let common = common_numeric_key_type(l_ty, r_ty).ok_or_else(|| {
            format!("incompatible join key types {l_ty:?} and {r_ty:?}")
        })?;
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

fn common_numeric_key_type(a: PgType, b: PgType) -> Option<PgType> {
    use PgType::*;
    match (a, b) {
        (x, y) if x == y => Some(x),
        (Int2, Int4) | (Int4, Int2) => Some(Int4),
        (Int2 | Int4, Int8) | (Int8, Int2 | Int4) => Some(Int8),
        (Int2 | Int4 | Int8, Numeric) | (Numeric, Int2 | Int4 | Int8) => Some(Numeric),
        _ => None,
    }
}

/// Resolve a `Var` through `RTE_JOIN.joinaliasvars` / `RTE_GROUP.groupexprs`
/// if needed, returning either a base `Var` or an expanded `Node`.
fn resolve_var_node(
    var: &pg_sys::Var,
    rtable: *mut pg_sys::List,
) -> Result<Option<*mut pg_sys::Node>, String> {
    if var.varlevelsup != 0 {
        return Err("correlated outer Var references are not supported".to_string());
    }
    let rte = get_rte(rtable, var.varno)?;
    match rte.rtekind {
        pg_sys::RTEKind::RTE_RELATION => Ok(None),
        pg_sys::RTEKind::RTE_JOIN => {
            if var.varattno <= 0 {
                return Err("system columns on join RTE are not supported".to_string());
            }
            let idx = (var.varattno - 1) as usize;
            if idx >= list_len(rte.joinaliasvars) {
                return Err("joinaliasvars index out of bounds".to_string());
            }
            Ok(Some(list_nth_ptr::<pg_sys::Node>(rte.joinaliasvars, idx)))
        }
        pg_sys::RTEKind::RTE_GROUP => {
            if var.varattno <= 0 {
                return Err("invalid group RTE attnum".to_string());
            }
            let idx = (var.varattno - 1) as usize;
            if idx >= list_len(rte.groupexprs) {
                return Err("groupexprs index out of bounds".to_string());
            }
            Ok(Some(list_nth_ptr::<pg_sys::Node>(rte.groupexprs, idx)))
        }
        other => Err(format!("unsupported Var RTEKind {other:?}")),
    }
}

fn collect_referenced_vars_in_node(
    node: *mut pg_sys::Node,
    rtable: *mut pg_sys::List,
    out: &mut HashMap<i32, HashSet<i16>>,
) -> Result<(), String> {
    if node.is_null() {
        return Ok(());
    }
    let tag = unsafe { (*node).type_ };
    match tag {
        pg_sys::NodeTag::T_RangeTblRef => {}
        pg_sys::NodeTag::T_JoinExpr => {
            let j = unsafe { &*(node as *const pg_sys::JoinExpr) };
            collect_referenced_vars_in_node(j.larg, rtable, out)?;
            collect_referenced_vars_in_node(j.rarg, rtable, out)?;
            collect_referenced_vars_in_node(j.quals, rtable, out)?;
        }
        pg_sys::NodeTag::T_Var => {
            let v = unsafe { &*(node as *const pg_sys::Var) };
            if let Some(expanded) = resolve_var_node(v, rtable)? {
                collect_referenced_vars_in_node(expanded, rtable, out)?;
            } else {
                if v.varattno <= 0 {
                    return Err("system columns (ctid/xmin/xmax/etc.) are not supported".to_string());
                }
                out.entry(v.varno).or_default().insert(v.varattno);
            }
        }
        pg_sys::NodeTag::T_Const | pg_sys::NodeTag::T_CaseTestExpr => {}
        pg_sys::NodeTag::T_RelabelType => {
            let r = unsafe { &*(node as *const pg_sys::RelabelType) };
            collect_referenced_vars_in_node(r.arg as *mut pg_sys::Node, rtable, out)?;
        }
        pg_sys::NodeTag::T_OpExpr | pg_sys::NodeTag::T_DistinctExpr => {
            let op = unsafe { &*(node as *const pg_sys::OpExpr) };
            for arg in list_iter_ptr::<pg_sys::Node>(op.args) {
                collect_referenced_vars_in_node(arg, rtable, out)?;
            }
        }
        pg_sys::NodeTag::T_BoolExpr => {
            let b = unsafe { &*(node as *const pg_sys::BoolExpr) };
            for arg in list_iter_ptr::<pg_sys::Node>(b.args) {
                collect_referenced_vars_in_node(arg, rtable, out)?;
            }
        }
        pg_sys::NodeTag::T_NullTest => {
            let nt = unsafe { &*(node as *const pg_sys::NullTest) };
            collect_referenced_vars_in_node(nt.arg as *mut pg_sys::Node, rtable, out)?;
        }
        pg_sys::NodeTag::T_BooleanTest => {
            let bt = unsafe { &*(node as *const pg_sys::BooleanTest) };
            collect_referenced_vars_in_node(bt.arg as *mut pg_sys::Node, rtable, out)?;
        }
        pg_sys::NodeTag::T_FuncExpr => {
            let f = unsafe { &*(node as *const pg_sys::FuncExpr) };
            for arg in list_iter_ptr::<pg_sys::Node>(f.args) {
                collect_referenced_vars_in_node(arg, rtable, out)?;
            }
        }
        pg_sys::NodeTag::T_Aggref => {
            let agg = unsafe { &*(node as *const pg_sys::Aggref) };
            for tle_ptr in list_iter_ptr::<pg_sys::TargetEntry>(agg.args) {
                let tle = unsafe { &*tle_ptr };
                collect_referenced_vars_in_node(tle.expr as *mut pg_sys::Node, rtable, out)?;
            }
        }
        pg_sys::NodeTag::T_CaseExpr => {
            let ce = unsafe { &*(node as *const pg_sys::CaseExpr) };
            collect_referenced_vars_in_node(ce.arg as *mut pg_sys::Node, rtable, out)?;
            for when_ptr in list_iter_ptr::<pg_sys::CaseWhen>(ce.args) {
                let w = unsafe { &*when_ptr };
                collect_referenced_vars_in_node(w.expr as *mut pg_sys::Node, rtable, out)?;
                collect_referenced_vars_in_node(w.result as *mut pg_sys::Node, rtable, out)?;
            }
            collect_referenced_vars_in_node(ce.defresult as *mut pg_sys::Node, rtable, out)?;
        }
        pg_sys::NodeTag::T_CoalesceExpr => {
            let c = unsafe { &*(node as *const pg_sys::CoalesceExpr) };
            for arg in list_iter_ptr::<pg_sys::Node>(c.args) {
                collect_referenced_vars_in_node(arg, rtable, out)?;
            }
        }
        other => {
            return Err(format!("unsupported SQL expression node tag: {other:?}"));
        }
    }
    Ok(())
}

fn collect_rtindices_in_node(
    node: *mut pg_sys::Node,
    rtable: *mut pg_sys::List,
    out: &mut HashSet<i32>,
) -> Result<(), String> {
    let mut vars = HashMap::new();
    collect_referenced_vars_in_node(node, rtable, &mut vars)?;
    out.extend(vars.keys().copied());
    Ok(())
}

/// Lower a scalar PG expression node in a pre-aggregation scope.
fn lower_expr(
    node: *mut pg_sys::Node,
    rtable: *mut pg_sys::List,
    scope: &RowScope,
    case_arg: Option<&Expr>,
) -> Result<Expr, String> {
    if node.is_null() {
        return Err("unexpected null expression node".to_string());
    }
    let tag = unsafe { (*node).type_ };
    match tag {
        pg_sys::NodeTag::T_Var => {
            let v = unsafe { &*(node as *const pg_sys::Var) };
            if let Some(expanded) = resolve_var_node(v, rtable)? {
                return lower_expr(expanded, rtable, scope, case_arg);
            }
            let _ = pg_oid_to_type(v.vartype)?;
            let idx = scope.cols.get(&(v.varno, v.varattno)).copied().ok_or_else(|| {
                format!(
                    "internal planner error: Var(varno={}, varattno={}) not found in scope",
                    v.varno, v.varattno
                )
            })?;
            Ok(Expr::Column(idx))
        }
        pg_sys::NodeTag::T_Const => {
            let c = unsafe { &*(node as *const pg_sys::Const) };
            let ty = pg_oid_to_type(c.consttype)?;
            if c.constisnull {
                return Ok(Expr::Literal(Value::Null));
            }
            let val = const_datum_to_value(c.consttype, c.constvalue, ty)?;
            Ok(Expr::Literal(val))
        }
        pg_sys::NodeTag::T_RelabelType => {
            let r = unsafe { &*(node as *const pg_sys::RelabelType) };
            let target = pg_oid_to_type(r.resulttype)?;
            let inner = lower_expr(r.arg as *mut pg_sys::Node, rtable, scope, case_arg)?;
            let src = pg_oid_to_type(expr_type_oid(r.arg)?)?;
            if src == target {
                Ok(inner)
            } else {
                Ok(Expr::Cast {
                    expr: Box::new(inner),
                    target,
                })
            }
        }
        pg_sys::NodeTag::T_CaseTestExpr => case_arg
            .cloned()
            .ok_or_else(|| "unexpected CaseTestExpr outside CASE".to_string()),
        pg_sys::NodeTag::T_OpExpr => {
            let op = unsafe { &*(node as *const pg_sys::OpExpr) };
            lower_op_expr(op, false, rtable, scope, case_arg)
        }
        pg_sys::NodeTag::T_DistinctExpr => {
            let op = unsafe { &*(node as *const pg_sys::OpExpr) };
            lower_op_expr(op, true, rtable, scope, case_arg)
        }
        pg_sys::NodeTag::T_BoolExpr => {
            let b = unsafe { &*(node as *const pg_sys::BoolExpr) };
            let mut args = Vec::new();
            for arg in list_iter_ptr::<pg_sys::Node>(b.args) {
                args.push(lower_expr(arg, rtable, scope, case_arg)?);
            }
            match b.boolop {
                pg_sys::BoolExprType::NOT_EXPR => {
                    if args.len() != 1 {
                        return Err("NOT expects exactly 1 argument".to_string());
                    }
                    Ok(Expr::Unary {
                        op: UnaryOp::Not,
                        expr: Box::new(args.pop().unwrap()),
                    })
                }
                pg_sys::BoolExprType::AND_EXPR => fold_binary(BinaryOp::And, args),
                pg_sys::BoolExprType::OR_EXPR => fold_binary(BinaryOp::Or, args),
                other => Err(format!("unsupported BoolExprType: {other:?}")),
            }
        }
        pg_sys::NodeTag::T_NullTest => {
            let nt = unsafe { &*(node as *const pg_sys::NullTest) };
            if nt.argisrow {
                return Err("row-type IS [NOT] NULL is not supported".to_string());
            }
            let inner = lower_expr(nt.arg as *mut pg_sys::Node, rtable, scope, case_arg)?;
            let op = match nt.nulltesttype {
                pg_sys::NullTestType::IS_NULL => UnaryOp::IsNull,
                pg_sys::NullTestType::IS_NOT_NULL => UnaryOp::IsNotNull,
                other => return Err(format!("unsupported NullTestType: {other:?}")),
            };
            Ok(Expr::Unary {
                op,
                expr: Box::new(inner),
            })
        }
        pg_sys::NodeTag::T_BooleanTest => {
            let bt = unsafe { &*(node as *const pg_sys::BooleanTest) };
            let inner = lower_expr(bt.arg as *mut pg_sys::Node, rtable, scope, case_arg)?;
            let op = match bt.booltesttype {
                pg_sys::BoolTestType::IS_TRUE => UnaryOp::IsTrue,
                pg_sys::BoolTestType::IS_NOT_TRUE => UnaryOp::IsNotTrue,
                pg_sys::BoolTestType::IS_FALSE => UnaryOp::IsFalse,
                pg_sys::BoolTestType::IS_NOT_FALSE => UnaryOp::IsNotFalse,
                pg_sys::BoolTestType::IS_UNKNOWN => UnaryOp::IsNull,
                pg_sys::BoolTestType::IS_NOT_UNKNOWN => UnaryOp::IsNotNull,
                other => return Err(format!("unsupported BoolTestType: {other:?}")),
            };
            Ok(Expr::Unary {
                op,
                expr: Box::new(inner),
            })
        }
        pg_sys::NodeTag::T_CaseExpr => {
            let ce = unsafe { &*(node as *const pg_sys::CaseExpr) };
            let _ = pg_oid_to_type(ce.casetype)?;
            let arg_expr = if ce.arg.is_null() {
                None
            } else {
                Some(lower_expr(
                    ce.arg as *mut pg_sys::Node,
                    rtable,
                    scope,
                    case_arg,
                )?)
            };
            let mut when_then = Vec::new();
            for w_ptr in list_iter_ptr::<pg_sys::CaseWhen>(ce.args) {
                let w = unsafe { &*w_ptr };
                let cond = lower_expr(
                    w.expr as *mut pg_sys::Node,
                    rtable,
                    scope,
                    arg_expr.as_ref().or(case_arg),
                )?;
                let res = lower_expr(w.result as *mut pg_sys::Node, rtable, scope, case_arg)?;
                when_then.push((cond, res));
            }
            let else_expr = if ce.defresult.is_null() {
                None
            } else {
                Some(Box::new(lower_expr(
                    ce.defresult as *mut pg_sys::Node,
                    rtable,
                    scope,
                    case_arg,
                )?))
            };
            Ok(Expr::Case {
                when_then,
                else_expr,
            })
        }
        pg_sys::NodeTag::T_CoalesceExpr => {
            let c = unsafe { &*(node as *const pg_sys::CoalesceExpr) };
            let _ = pg_oid_to_type(c.coalescetype)?;
            let mut args = Vec::new();
            for arg in list_iter_ptr::<pg_sys::Node>(c.args) {
                args.push(lower_expr(arg, rtable, scope, case_arg)?);
            }
            Ok(Expr::Coalesce(args))
        }
        pg_sys::NodeTag::T_FuncExpr => {
            let f = unsafe { &*(node as *const pg_sys::FuncExpr) };
            let fname = get_func_name_str(f.funcid);
            let vol = unsafe { pg_sys::func_volatile(f.funcid) as u8 };
            if vol != pg_sys::PROVOLATILE_IMMUTABLE {
                return Err(format!(
                    "function '{fname}' is not IMMUTABLE (volatility='{}'); only IMMUTABLE expressions are permitted in streaming tables",
                    vol as char
                ));
            }
            if f.funcretset {
                return Err(format!("set-returning function '{fname}' is not supported"));
            }
            // Support PG implicit/explicit scalar casts between supported types.
            if (f.funcformat == pg_sys::CoercionForm::COERCE_IMPLICIT_CAST
                || f.funcformat == pg_sys::CoercionForm::COERCE_EXPLICIT_CAST)
                && list_len(f.args) == 1
            {
                let target = pg_oid_to_type(f.funcresulttype)?;
                let arg = lower_expr(
                    list_nth_ptr::<pg_sys::Node>(f.args, 0),
                    rtable,
                    scope,
                    case_arg,
                )?;
                return Ok(Expr::Cast {
                    expr: Box::new(arg),
                    target,
                });
            }
            Err(format!(
                "function '{fname}' is not supported in Phase 2 streaming tables"
            ))
        }
        pg_sys::NodeTag::T_Aggref => Err(
            "aggregate functions are not allowed in WHERE or JOIN ON clauses".to_string(),
        ),
        other => Err(format!("unsupported SQL expression node: {other:?}")),
    }
}

/// Lower a `SELECT` expression inside an aggregate / `GROUP BY` query against
/// `[group_0, ..., group_{g-1}, agg_0, ..., agg_{a-1}]`.
fn lower_post_agg_expr(
    node: *mut pg_sys::Node,
    rtable: *mut pg_sys::List,
    scope: &RowScope,
    group_by_exprs: &[Expr],
    aggs: &mut Vec<AggSpec>,
) -> Result<Expr, String> {
    if node.is_null() {
        return Err("unexpected null expression in SELECT list".to_string());
    }

    // Fast path: if this sub-expression has NO Aggref inside and matches a GROUP BY expression,
    // bind directly to that group key column!
    if !contains_aggref(node)
        && let Ok(pre_expr) = lower_expr(node, rtable, scope, None)
        && let Some(g_idx) = group_by_exprs.iter().position(|g| g == &pre_expr)
    {
        return Ok(Expr::Column(g_idx));
    }

    let tag = unsafe { (*node).type_ };
    match tag {
        pg_sys::NodeTag::T_Aggref => {
            let agg = unsafe { &*(node as *const pg_sys::Aggref) };
            let spec = lower_aggref(agg, rtable, scope)?;
            let agg_idx = if let Some(pos) = aggs.iter().position(|a| a == &spec) {
                pos
            } else {
                let pos = aggs.len();
                aggs.push(spec);
                pos
            };
            Ok(Expr::Column(group_by_exprs.len() + agg_idx))
        }
        pg_sys::NodeTag::T_Const => lower_expr(node, rtable, scope, None),
        pg_sys::NodeTag::T_Var => {
            let v = unsafe { &*(node as *const pg_sys::Var) };
            if let Some(expanded) = resolve_var_node(v, rtable)? {
                return lower_post_agg_expr(expanded, rtable, scope, group_by_exprs, aggs);
            }
            Err("unaggregated column must appear in GROUP BY clause".to_string())
        }
        pg_sys::NodeTag::T_RelabelType => {
            let r = unsafe { &*(node as *const pg_sys::RelabelType) };
            let target = pg_oid_to_type(r.resulttype)?;
            let inner =
                lower_post_agg_expr(r.arg as *mut pg_sys::Node, rtable, scope, group_by_exprs, aggs)?;
            let src = pg_oid_to_type(expr_type_oid(r.arg)?)?;
            if src == target {
                Ok(inner)
            } else {
                Ok(Expr::Cast {
                    expr: Box::new(inner),
                    target,
                })
            }
        }
        pg_sys::NodeTag::T_OpExpr | pg_sys::NodeTag::T_DistinctExpr => {
            let is_distinct = tag == pg_sys::NodeTag::T_DistinctExpr;
            let op = unsafe { &*(node as *const pg_sys::OpExpr) };
            let op_name = get_op_name(op.opno)?;
            let vol = unsafe { pg_sys::op_volatile(op.opno) as u8 };
            if vol != pg_sys::PROVOLATILE_IMMUTABLE {
                return Err(format!("operator '{op_name}' is not IMMUTABLE"));
            }
            let _ = pg_oid_to_type(op.opresulttype)?;
            let mut lowered_args = Vec::new();
            for arg in list_iter_ptr::<pg_sys::Node>(op.args) {
                lowered_args.push(lower_post_agg_expr(arg, rtable, scope, group_by_exprs, aggs)?);
            }
            build_op_expr(&op_name, is_distinct, op, lowered_args)
        }
        pg_sys::NodeTag::T_BoolExpr => {
            let b = unsafe { &*(node as *const pg_sys::BoolExpr) };
            let mut args = Vec::new();
            for arg in list_iter_ptr::<pg_sys::Node>(b.args) {
                args.push(lower_post_agg_expr(arg, rtable, scope, group_by_exprs, aggs)?);
            }
            match b.boolop {
                pg_sys::BoolExprType::NOT_EXPR => Ok(Expr::Unary {
                    op: UnaryOp::Not,
                    expr: Box::new(args.pop().unwrap()),
                }),
                pg_sys::BoolExprType::AND_EXPR => fold_binary(BinaryOp::And, args),
                pg_sys::BoolExprType::OR_EXPR => fold_binary(BinaryOp::Or, args),
                other => Err(format!("unsupported BoolExprType: {other:?}")),
            }
        }
        pg_sys::NodeTag::T_NullTest => {
            let nt = unsafe { &*(node as *const pg_sys::NullTest) };
            let inner =
                lower_post_agg_expr(nt.arg as *mut pg_sys::Node, rtable, scope, group_by_exprs, aggs)?;
            let op = match nt.nulltesttype {
                pg_sys::NullTestType::IS_NULL => UnaryOp::IsNull,
                pg_sys::NullTestType::IS_NOT_NULL => UnaryOp::IsNotNull,
                other => return Err(format!("unsupported NullTestType: {other:?}")),
            };
            Ok(Expr::Unary {
                op,
                expr: Box::new(inner),
            })
        }
        pg_sys::NodeTag::T_CoalesceExpr => {
            let c = unsafe { &*(node as *const pg_sys::CoalesceExpr) };
            let _ = pg_oid_to_type(c.coalescetype)?;
            let mut args = Vec::new();
            for arg in list_iter_ptr::<pg_sys::Node>(c.args) {
                args.push(lower_post_agg_expr(arg, rtable, scope, group_by_exprs, aggs)?);
            }
            Ok(Expr::Coalesce(args))
        }
        pg_sys::NodeTag::T_CaseExpr => {
            let ce = unsafe { &*(node as *const pg_sys::CaseExpr) };
            let _ = pg_oid_to_type(ce.casetype)?;
            if !ce.arg.is_null() {
                return Err(
                    "simple CASE over aggregates is not supported; use searched CASE WHEN"
                        .to_string(),
                );
            }
            let mut when_then = Vec::new();
            for w_ptr in list_iter_ptr::<pg_sys::CaseWhen>(ce.args) {
                let w = unsafe { &*w_ptr };
                let cond = lower_post_agg_expr(
                    w.expr as *mut pg_sys::Node,
                    rtable,
                    scope,
                    group_by_exprs,
                    aggs,
                )?;
                let res = lower_post_agg_expr(
                    w.result as *mut pg_sys::Node,
                    rtable,
                    scope,
                    group_by_exprs,
                    aggs,
                )?;
                when_then.push((cond, res));
            }
            let else_expr = if ce.defresult.is_null() {
                None
            } else {
                Some(Box::new(lower_post_agg_expr(
                    ce.defresult as *mut pg_sys::Node,
                    rtable,
                    scope,
                    group_by_exprs,
                    aggs,
                )?))
            };
            Ok(Expr::Case {
                when_then,
                else_expr,
            })
        }
        pg_sys::NodeTag::T_FuncExpr => {
            let f = unsafe { &*(node as *const pg_sys::FuncExpr) };
            let fname = get_func_name_str(f.funcid);
            let vol = unsafe { pg_sys::func_volatile(f.funcid) as u8 };
            if vol != pg_sys::PROVOLATILE_IMMUTABLE {
                return Err(format!("function '{fname}' is not IMMUTABLE"));
            }
            if (f.funcformat == pg_sys::CoercionForm::COERCE_IMPLICIT_CAST
                || f.funcformat == pg_sys::CoercionForm::COERCE_EXPLICIT_CAST)
                && list_len(f.args) == 1
            {
                let target = pg_oid_to_type(f.funcresulttype)?;
                let arg = lower_post_agg_expr(
                    list_nth_ptr::<pg_sys::Node>(f.args, 0),
                    rtable,
                    scope,
                    group_by_exprs,
                    aggs,
                )?;
                return Ok(Expr::Cast {
                    expr: Box::new(arg),
                    target,
                });
            }
            Err(format!(
                "function '{fname}' is not supported in aggregate SELECT list"
            ))
        }
        other => Err(format!(
            "unsupported expression node {other:?} in aggregate SELECT list"
        )),
    }
}

fn lower_aggref(
    agg: &pg_sys::Aggref,
    rtable: *mut pg_sys::List,
    scope: &RowScope,
) -> Result<AggSpec, String> {
    let fname = get_func_name_str(agg.aggfnoid);
    if agg.agglevelsup != 0 {
        return Err(format!("outer aggregate '{fname}' is not supported"));
    }
    if !agg.aggfilter.is_null() {
        return Err(format!("aggregate FILTER (WHERE ...) on '{fname}' is not supported yet"));
    }
    if !agg.aggorder.is_null() {
        return Err(format!("aggregate ORDER BY on '{fname}' is not supported"));
    }
    if !agg.aggdirectargs.is_null() || agg.aggvariadic {
        return Err(format!("ordered-set/variadic aggregate '{fname}' is not supported"));
    }

    let distinct = !agg.aggdistinct.is_null();
    let output_type = pg_oid_to_type(agg.aggtype).map_err(|e| {
        format!("aggregate '{fname}' has unsupported return type: {e}")
    })?;

    if agg.aggstar {
        if fname != "count" {
            return Err(format!("unsupported '*' aggregate '{fname}'"));
        }
        return Ok(AggSpec {
            func: AggFunc::CountStar,
            arg: None,
            input_type: None,
            output_type: PgType::Int8,
            distinct: false,
        });
    }

    if list_len(agg.args) != 1 {
        return Err(format!(
            "aggregate '{fname}' with {} arguments is not supported",
            list_len(agg.args)
        ));
    }
    let arg_tle = unsafe { &*list_nth_ptr::<pg_sys::TargetEntry>(agg.args, 0) };
    let arg_oid = expr_type_oid(arg_tle.expr)?;
    let input_type = pg_oid_to_type(arg_oid).map_err(|e| {
        format!("aggregate '{fname}' has unsupported argument type (float4/float8 aggregates are intentionally rejected for exact IVM): {e}")
    })?;
    let arg_expr = lower_expr(arg_tle.expr as *mut pg_sys::Node, rtable, scope, None)?;

    let func = match fname.as_str() {
        "count" => AggFunc::Count,
        "sum" => {
            if !matches!(
                input_type,
                PgType::Int2 | PgType::Int4 | PgType::Int8 | PgType::Numeric
            ) {
                return Err(format!(
                    "SUM({input_type:?}) is not supported (only exact integer and NUMERIC types)"
                ));
            }
            AggFunc::Sum
        }
        "avg" => {
            if !matches!(
                input_type,
                PgType::Int2 | PgType::Int4 | PgType::Int8 | PgType::Numeric
            ) {
                return Err(format!(
                    "AVG({input_type:?}) is not supported (only exact integer and NUMERIC types)"
                ));
            }
            AggFunc::Avg
        }
        "min" => {
            if !matches!(
                input_type,
                PgType::Int2 | PgType::Int4 | PgType::Int8 | PgType::Numeric
            ) {
                return Err(format!(
                    "MIN({input_type:?}) is rejected (collation-dependent text MIN/MAX is disabled for exact semantics)"
                ));
            }
            AggFunc::Min
        }
        "max" => {
            if !matches!(
                input_type,
                PgType::Int2 | PgType::Int4 | PgType::Int8 | PgType::Numeric
            ) {
                return Err(format!(
                    "MAX({input_type:?}) is rejected (collation-dependent text MIN/MAX is disabled for exact semantics)"
                ));
            }
            AggFunc::Max
        }
        other => {
            return Err(format!(
                "unsupported aggregate function '{other}' (supported: COUNT, SUM, AVG, MIN, MAX)"
            ));
        }
    };

    Ok(AggSpec {
        func,
        arg: Some(arg_expr),
        input_type: Some(input_type),
        output_type,
        distinct,
    })
}

fn contains_aggref(node: *mut pg_sys::Node) -> bool {
    if node.is_null() {
        return false;
    }
    let tag = unsafe { (*node).type_ };
    match tag {
        pg_sys::NodeTag::T_Aggref => true,
        pg_sys::NodeTag::T_Var | pg_sys::NodeTag::T_Const | pg_sys::NodeTag::T_CaseTestExpr => {
            false
        }
        pg_sys::NodeTag::T_RelabelType => {
            let r = unsafe { &*(node as *const pg_sys::RelabelType) };
            contains_aggref(r.arg as *mut pg_sys::Node)
        }
        pg_sys::NodeTag::T_OpExpr | pg_sys::NodeTag::T_DistinctExpr => {
            let op = unsafe { &*(node as *const pg_sys::OpExpr) };
            list_iter_ptr::<pg_sys::Node>(op.args).any(contains_aggref)
        }
        pg_sys::NodeTag::T_BoolExpr => {
            let b = unsafe { &*(node as *const pg_sys::BoolExpr) };
            list_iter_ptr::<pg_sys::Node>(b.args).any(contains_aggref)
        }
        pg_sys::NodeTag::T_NullTest => {
            let nt = unsafe { &*(node as *const pg_sys::NullTest) };
            contains_aggref(nt.arg as *mut pg_sys::Node)
        }
        pg_sys::NodeTag::T_BooleanTest => {
            let bt = unsafe { &*(node as *const pg_sys::BooleanTest) };
            contains_aggref(bt.arg as *mut pg_sys::Node)
        }
        pg_sys::NodeTag::T_FuncExpr => {
            let f = unsafe { &*(node as *const pg_sys::FuncExpr) };
            list_iter_ptr::<pg_sys::Node>(f.args).any(contains_aggref)
        }
        pg_sys::NodeTag::T_CaseExpr => {
            let ce = unsafe { &*(node as *const pg_sys::CaseExpr) };
            contains_aggref(ce.arg as *mut pg_sys::Node)
                || contains_aggref(ce.defresult as *mut pg_sys::Node)
                || list_iter_ptr::<pg_sys::CaseWhen>(ce.args).any(|w_ptr| {
                    let w = unsafe { &*w_ptr };
                    contains_aggref(w.expr as *mut pg_sys::Node)
                        || contains_aggref(w.result as *mut pg_sys::Node)
                })
        }
        pg_sys::NodeTag::T_CoalesceExpr => {
            let c = unsafe { &*(node as *const pg_sys::CoalesceExpr) };
            list_iter_ptr::<pg_sys::Node>(c.args).any(contains_aggref)
        }
        _ => false,
    }
}

fn lower_op_expr(
    op: &pg_sys::OpExpr,
    is_distinct: bool,
    rtable: *mut pg_sys::List,
    scope: &RowScope,
    case_arg: Option<&Expr>,
) -> Result<Expr, String> {
    let op_name = get_op_name(op.opno)?;
    let vol = unsafe { pg_sys::op_volatile(op.opno) as u8 };
    if vol != pg_sys::PROVOLATILE_IMMUTABLE {
        return Err(format!("operator '{op_name}' is not IMMUTABLE"));
    }
    if op.opretset {
        return Err(format!("set-returning operator '{op_name}' is not supported"));
    }
    let _ = pg_oid_to_type(op.opresulttype)?;

    let mut lowered_args = Vec::new();
    for arg in list_iter_ptr::<pg_sys::Node>(op.args) {
        lowered_args.push(lower_expr(arg, rtable, scope, case_arg)?);
    }
    build_op_expr(&op_name, is_distinct, op, lowered_args)
}

fn build_op_expr(
    op_name: &str,
    is_distinct: bool,
    op: &pg_sys::OpExpr,
    mut args: Vec<Expr>,
) -> Result<Expr, String> {
    if is_distinct {
        if op_name != "=" || args.len() != 2 {
            return Err(format!("unexpected DistinctExpr operator '{op_name}'"));
        }
        let right = args.pop().unwrap();
        let left = args.pop().unwrap();
        return Ok(Expr::Binary {
            op: BinaryOp::IsDistinctFrom,
            left: Box::new(left),
            right: Box::new(right),
        });
    }

    if args.len() == 1 && op_name == "-" {
        return Ok(Expr::Unary {
            op: UnaryOp::Neg,
            expr: Box::new(args.pop().unwrap()),
        });
    }

    if args.len() != 2 {
        return Err(format!(
            "unsupported operator '{op_name}' with {} arguments",
            args.len()
        ));
    }

    // Reject locale-dependent text ordering comparisons (`<`, `<=`, `>`, `>=`)
    // unless collation is C or POSIX (or non-text type).
    if matches!(op_name, "<" | "<=" | ">" | ">=") {
        let mut ltype = pg_sys::InvalidOid;
        let mut rtype = pg_sys::InvalidOid;
        unsafe { pg_sys::op_input_types(op.opno, &mut ltype, &mut rtype) };
        if matches!(
            ltype,
            pg_sys::TEXTOID | pg_sys::VARCHAROID | pg_sys::BPCHAROID
        ) && op.inputcollid != pg_sys::C_COLLATION_OID
            && op.inputcollid != pg_sys::Oid::from(951)
        {
            return Err(format!(
                "text ordering operator '{op_name}' with non-C collation is rejected for deterministic IVM"
            ));
        }
    }

    let bin_op = match op_name {
        "=" => BinaryOp::Eq,
        "<>" => BinaryOp::Neq,
        "<" => BinaryOp::Lt,
        "<=" => BinaryOp::Le,
        ">" => BinaryOp::Gt,
        ">=" => BinaryOp::Ge,
        "+" => BinaryOp::Add,
        "-" => BinaryOp::Sub,
        "*" => BinaryOp::Mul,
        "/" => BinaryOp::Div,
        "||" => {
            if op.opresulttype != pg_sys::TEXTOID {
                return Err("operator '||' is only supported for TEXT concatenation".to_string());
            }
            BinaryOp::Concat
        }
        other => {
            return Err(format!("unsupported SQL operator '{other}'"));
        }
    };

    let right = args.pop().unwrap();
    let left = args.pop().unwrap();
    Ok(Expr::Binary {
        op: bin_op,
        left: Box::new(left),
        right: Box::new(right),
    })
}

fn fold_binary(op: BinaryOp, args: Vec<Expr>) -> Result<Expr, String> {
    let mut iter = args.into_iter();
    let first = iter
        .next()
        .ok_or_else(|| format!("BoolExpr {op:?} has no arguments"))?;
    Ok(iter.fold(first, |acc, rhs| Expr::Binary {
        op,
        left: Box::new(acc),
        right: Box::new(rhs),
    }))
}

fn const_datum_to_value(
    typoid: pg_sys::Oid,
    datum: pg_sys::Datum,
    pg_type: PgType,
) -> Result<Value, String> {
    let text = unsafe {
        let mut out_fn = pg_sys::InvalidOid;
        let mut is_varlena = false;
        pg_sys::getTypeOutputInfo(typoid, &mut out_fn, &mut is_varlena);
        let cptr = pg_sys::OidOutputFunctionCall(out_fn, datum);
        if cptr.is_null() {
            return Err("OidOutputFunctionCall returned NULL".to_string());
        }
        CStr::from_ptr(cptr).to_string_lossy().into_owned()
    };
    pg_type
        .parse_text(&text)
        .map_err(|e| format!("failed to convert SQL constant '{text}' as {pg_type:?}: {e}"))
}

fn expr_type_oid(expr: *mut pg_sys::Expr) -> Result<pg_sys::Oid, String> {
    if expr.is_null() {
        return Err("null Expr passed to exprType".to_string());
    }
    let oid = unsafe { pg_sys::exprType(expr as *const pg_sys::Node) };
    if oid == pg_sys::InvalidOid {
        return Err("exprType returned InvalidOid".to_string());
    }
    Ok(oid)
}

fn get_op_name(opno: pg_sys::Oid) -> Result<String, String> {
    let ptr = unsafe { pg_sys::get_opname(opno) };
    cstr_to_string(ptr).ok_or_else(|| format!("unknown operator oid={}", opno.to_u32()))
}

fn get_func_name_str(funcid: pg_sys::Oid) -> String {
    let ptr = unsafe { pg_sys::get_func_name(funcid) };
    cstr_to_string(ptr).unwrap_or_else(|| format!("func_{}", funcid.to_u32()))
}

fn cstr_to_string(ptr: *const std::ffi::c_char) -> Option<String> {
    if ptr.is_null() {
        None
    } else {
        Some(unsafe { CStr::from_ptr(ptr) }.to_string_lossy().into_owned())
    }
}

fn get_rte(rtable: *mut pg_sys::List, rtindex: i32) -> Result<&'static pg_sys::RangeTblEntry, String> {
    if rtindex <= 0 || (rtindex as usize) > list_len(rtable) {
        return Err(format!("rtindex {rtindex} out of bounds"));
    }
    let ptr = list_nth_ptr::<pg_sys::RangeTblEntry>(rtable, (rtindex - 1) as usize);
    if ptr.is_null() {
        return Err(format!("null RangeTblEntry at rtindex {rtindex}"));
    }
    Ok(unsafe { &*ptr })
}

fn list_len(list: *mut pg_sys::List) -> usize {
    if list.is_null() {
        0
    } else {
        unsafe { (*list).length.max(0) as usize }
    }
}

fn list_nth_ptr<T>(list: *mut pg_sys::List, idx: usize) -> *mut T {
    debug_assert!(idx < list_len(list));
    unsafe { (*(*list).elements.add(idx)).ptr_value as *mut T }
}

fn list_iter_ptr<T>(list: *mut pg_sys::List) -> impl Iterator<Item = *mut T> {
    let len = list_len(list);
    (0..len).map(move |i| list_nth_ptr::<T>(list, i))
}
