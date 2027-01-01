//! Relational operator tree and source table mutation IR.

use crate::types::{PgType, Row, RowPatch};

use super::{AggSpec, Expr};

/// Current persisted JSON schema version for [`LogicalPlan`].
pub const CURRENT_PLAN_VERSION: u32 = 1;

const fn default_plan_version() -> u32 {
    CURRENT_PLAN_VERSION
}

/// Complete executable plan for a DogPaddle streaming table.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LogicalPlan {
    /// Persisted schema version; legacy JSON without this field defaults to `1`.
    #[serde(default = "default_plan_version")]
    pub plan_version: u32,
    /// Physical PostgreSQL source tables referenced by this streaming table.
    /// Indexed by `source_id = 0..sources.len()`.
    pub sources: Vec<SourceTableSpec>,
    /// Output columns (name and PG type) matching the target table schema.
    pub output_columns: Vec<ColumnSpec>,
    /// Root relational operator tree.
    pub root: PlanNode,
}

impl LogicalPlan {
    pub fn new(
        sources: Vec<SourceTableSpec>,
        output_columns: Vec<ColumnSpec>,
        root: PlanNode,
    ) -> Self {
        Self {
            plan_version: CURRENT_PLAN_VERSION,
            sources,
            output_columns,
            root,
        }
    }

    /// Deserialize a persisted plan JSON and fail closed on unknown versions.
    pub fn from_json(json: &str) -> Result<Self, String> {
        let plan: Self = serde_json::from_str(json).map_err(|e| e.to_string())?;
        if plan.plan_version != CURRENT_PLAN_VERSION {
            return Err(format!(
                "unsupported persisted LogicalPlan version {} (supported: {CURRENT_PLAN_VERSION}); upgrade DogPaddle or recreate the streaming table",
                plan.plan_version
            ));
        }
        Ok(plan)
    }

    /// Return output column indices forming a proven unique key under
    /// `NULLS NOT DISTINCT` semantics, or `None` when duplicates may exist.
    pub fn unique_key_columns(&self) -> Option<Vec<usize>> {
        if let PlanNode::Distinct { input } = &self.root {
            let n = node_arity(input, &self.sources).unwrap_or(self.output_columns.len());
            return (n > 0).then(|| (0..n).collect());
        }
        node_unique_key(&self.root, &self.sources, false)
    }

    /// Return output column indices forming a proven non-null unique key
    /// suitable for a PostgreSQL `PRIMARY KEY` (enabling `REPLICA IDENTITY DEFAULT`).
    pub fn non_null_unique_key_columns(&self) -> Option<Vec<usize>> {
        node_unique_key(&self.root, &self.sources, true)
    }

    /// Return output column indices proven to be non-null from source `NOT NULL`/PK
    /// constraints, literals, `ROW_NUMBER`, or `COALESCE`.
    pub fn non_null_output_columns(&self) -> std::collections::HashSet<usize> {
        node_non_null_cols(&self.root, &self.sources)
    }
}

/// Return `true` if `plan_json` contains any persisted `Expr::Literal(Value::Numeric { .. })`
/// lacking an explicit `dscale` field (written by DogPaddle `v0.1.1`).
pub fn json_has_legacy_numeric_literal(plan_json: &str) -> bool {
    fn walk(v: &serde_json::Value) -> bool {
        match v {
            serde_json::Value::Object(map) => {
                if let Some(serde_json::Value::Object(num)) = map.get("Numeric")
                    && num.contains_key("digits")
                    && num.contains_key("msb_exp")
                    && !num.contains_key("dscale")
                {
                    return true;
                }
                map.values().any(walk)
            }
            serde_json::Value::Array(arr) => arr.iter().any(walk),
            _ => false,
        }
    }
    serde_json::from_str::<serde_json::Value>(plan_json)
        .is_ok_and(|v| walk(&v))
}

/// Check whether `node` is guaranteed to emit rows with unique identity (`NULLS NOT DISTINCT`).
pub fn plan_node_is_unique(node: &PlanNode, sources: &[SourceTableSpec]) -> bool {
    node_unique_key(node, sources, false).is_some()
}

fn node_arity(node: &PlanNode, sources: &[SourceTableSpec]) -> Option<usize> {
    match node {
        PlanNode::Scan { source_id } => sources.get(*source_id).map(|s| s.columns.len()),
        PlanNode::Filter { input, .. }
        | PlanNode::Distinct { input } => node_arity(input, sources),
        PlanNode::TopK {
            input, emit_rank, ..
        } => Some(node_arity(input, sources)? + usize::from(*emit_rank)),
        PlanNode::Window { input, funcs, .. } => Some(node_arity(input, sources)? + funcs.len()),
        PlanNode::Project { exprs, .. }
        | PlanNode::Aggregate {
            output_exprs: exprs,
            ..
        } => Some(exprs.len()),
        PlanNode::Join {
            left, right_arity, ..
        } => Some(node_arity(left, sources)? + right_arity),
        PlanNode::UnionAll { inputs } => inputs.first().and_then(|n| node_arity(n, sources)),
    }
}

fn expr_is_non_null(expr: &Expr, nn_cols: &std::collections::HashSet<usize>) -> bool {
    match expr {
        Expr::Column(c) => nn_cols.contains(c),
        Expr::Literal(v) => !v.is_null(),
        Expr::Coalesce(args) => args.iter().any(|a| expr_is_non_null(a, nn_cols)),
        _ => false,
    }
}

fn non_null_expr_positions(
    exprs: &[Expr],
    nn_cols: &std::collections::HashSet<usize>,
) -> std::collections::HashSet<usize> {
    exprs
        .iter()
        .enumerate()
        .filter_map(|(i, e)| expr_is_non_null(e, nn_cols).then_some(i))
        .collect()
}

fn node_non_null_cols(node: &PlanNode, sources: &[SourceTableSpec]) -> std::collections::HashSet<usize> {
    use std::collections::HashSet;
    match node {
        PlanNode::Scan { source_id } => {
            let mut out = HashSet::new();
            if let Some(s) = sources.get(*source_id) {
                out.extend(s.non_null_col_indices.iter().copied());
                if let Some(pk) = &s.pk_col_indices {
                    out.extend(pk.iter().copied());
                }
            }
            out
        }
        PlanNode::Filter { input, .. } | PlanNode::Distinct { input } | PlanNode::Window { input, .. } => {
            node_non_null_cols(input, sources)
        }
        PlanNode::TopK { input, emit_rank, .. } => {
            let mut out = node_non_null_cols(input, sources);
            if *emit_rank && let Some(arity) = node_arity(input, sources) {
                out.insert(arity);
            }
            out
        }
        PlanNode::Project { input, exprs } => {
            non_null_expr_positions(exprs, &node_non_null_cols(input, sources))
        }
        PlanNode::Join { kind, left, right, left_arity, .. } => {
            let mut out = HashSet::new();
            if matches!(kind, JoinKind::Inner | JoinKind::Left) {
                out.extend(node_non_null_cols(left, sources));
            }
            if matches!(kind, JoinKind::Inner | JoinKind::Right) {
                out.extend(node_non_null_cols(right, sources).into_iter().map(|c| c + left_arity));
            }
            out
        }
        PlanNode::Aggregate { input, group_by, output_exprs, .. } => {
            let grp_nn = non_null_expr_positions(group_by, &node_non_null_cols(input, sources));
            non_null_expr_positions(output_exprs, &grp_nn)
        }
        PlanNode::UnionAll { .. } => HashSet::new(),
    }
}

fn all_equated(cols: &[usize], keys: &[Expr]) -> bool {
    cols.iter()
        .all(|c| keys.iter().any(|e| matches!(e, Expr::Column(kc) if kc == c)))
}

fn project_key_positions(in_key: &[usize], exprs: &[Expr]) -> Option<Vec<usize>> {
    let mut out = Vec::with_capacity(in_key.len());
    for &k in in_key {
        let pos = exprs
            .iter()
            .position(|e| matches!(e, Expr::Column(c) if *c == k))?;
        out.push(pos);
    }
    Some(out)
}

fn join_unique_key(
    kind: JoinKind,
    left: &PlanNode,
    right: &PlanNode,
    left_keys: &[Expr],
    right_keys: &[Expr],
    sources: &[SourceTableSpec],
    require_non_null: bool,
) -> Option<Vec<usize>> {
    if kind == JoinKind::Full {
        return None;
    }
    let left_arity = node_arity(left, sources)?;
    let l_pk = node_unique_key(left, sources, require_non_null)?;
    let r_pk = node_unique_key(right, sources, require_non_null)?;
    // N:1 (FK -> PK): left key stays unique for INNER and LEFT JOIN.
    if kind != JoinKind::Right && all_equated(&r_pk, right_keys) {
        return Some(l_pk);
    }
    // 1:N (PK -> FK): right key stays unique for INNER and RIGHT JOIN.
    if kind != JoinKind::Left && all_equated(&l_pk, left_keys) {
        return Some(r_pk.into_iter().map(|c| c + left_arity).collect());
    }
    // M:N (or unmatched outer side): composite key is unique under NULLS NOT DISTINCT.
    if require_non_null && kind != JoinKind::Inner {
        return None;
    }
    let mut composite = l_pk;
    composite.extend(r_pk.into_iter().map(|c| c + left_arity));
    Some(composite)
}

fn node_unique_key(
    node: &PlanNode,
    sources: &[SourceTableSpec],
    require_non_null: bool,
) -> Option<Vec<usize>> {
    match node {
        PlanNode::Scan { source_id } => sources
            .get(*source_id)?
            .pk_col_indices
            .as_ref()
            .filter(|pk| !pk.is_empty())
            .cloned(),
        PlanNode::Filter { input, .. } | PlanNode::Window { input, .. } => {
            node_unique_key(input, sources, require_non_null)
        }
        PlanNode::Project { input, exprs } => {
            let in_key = node_unique_key(input, sources, require_non_null)?;
            project_key_positions(&in_key, exprs)
        }
        PlanNode::Join {
            kind,
            left,
            right,
            left_keys,
            right_keys,
            ..
        } => join_unique_key(
            *kind,
            left,
            right,
            left_keys,
            right_keys,
            sources,
            require_non_null,
        ),
        PlanNode::Aggregate {
            input,
            group_by,
            output_exprs,
            ..
        } => {
            if group_by.is_empty() {
                return None;
            }
            if require_non_null {
                let in_nn = node_non_null_cols(input, sources);
                if !group_by.iter().all(|g| expr_is_non_null(g, &in_nn)) {
                    return None;
                }
            }
            let group_indices: Vec<usize> = (0..group_by.len()).collect();
            project_key_positions(&group_indices, output_exprs)
        }
        PlanNode::Distinct { input } => {
            if require_non_null {
                return None;
            }
            let n = node_arity(input, sources)?;
            (n > 0).then(|| (0..n).collect())
        }
        PlanNode::TopK {
            input,
            partition_by,
            emit_rank,
            ..
        } => {
            if let Some(k) = node_unique_key(input, sources, require_non_null) {
                return Some(k);
            }
            if *emit_rank && (!require_non_null || partition_by.is_empty()) {
                let input_arity = node_arity(input, sources)?;
                let mut key = Vec::with_capacity(partition_by.len() + 1);
                for e in partition_by {
                    let Expr::Column(c) = e else {
                        return None;
                    };
                    key.push(*c);
                }
                key.push(input_arity);
                return Some(key);
            }
            None
        }
        PlanNode::UnionAll { .. } => None,
    }
}

/// Column name + supported PostgreSQL type.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct ColumnSpec {
    pub name: String,
    pub pg_type: PgType,
}

/// Physical source table metadata used for snapshot scanning and `pgoutput` decoding.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SourceTableSpec {
    pub source_id: usize,
    pub schema: String,
    pub table: String,
    /// Columns projected out of this source table (in the exact order emitted by `Scan`).
    pub columns: Vec<ColumnSpec>,
    /// Primary key column indices into `columns`:
    /// - `Some(indices)`: PK-backed table (`add_input_map`, supports TOAST `'u'` patching).
    /// - `None`: non-PK bag table (`add_input_zset`, requires `REPLICA IDENTITY FULL`).
    pub pk_col_indices: Option<Vec<usize>>,
    /// Indices into `columns` known to be `NOT NULL` in PostgreSQL (`attnotnull = true`).
    #[serde(default)]
    pub non_null_col_indices: Vec<usize>,
}

/// Supported join flavors.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
}

/// Sort key specification inside [`PlanNode::TopK`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct SortKeySpec {
    pub expr: Expr,
    pub desc: bool,
    pub nulls_first: bool,
}

/// Relational operator tree compiled dynamically into a DBSP circuit.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum PlanNode {
    Scan {
        source_id: usize,
    },
    Filter {
        input: Box<PlanNode>,
        predicate: Expr,
    },
    Project {
        input: Box<PlanNode>,
        exprs: Vec<Expr>,
    },
    Join {
        kind: JoinKind,
        left: Box<PlanNode>,
        right: Box<PlanNode>,
        left_keys: Vec<Expr>,
        right_keys: Vec<Expr>,
        #[serde(default)]
        left_arity: usize,
        right_arity: usize,
    },
    Aggregate {
        input: Box<PlanNode>,
        group_by: Vec<Expr>,
        aggs: Vec<AggSpec>,
        output_exprs: Vec<Expr>,
        #[serde(default)]
        having: Option<Expr>,
    },
    Distinct {
        input: Box<PlanNode>,
    },
    TopK {
        input: Box<PlanNode>,
        #[serde(default)]
        partition_by: Vec<Expr>,
        order_by: Vec<SortKeySpec>,
        limit: usize,
        #[serde(default)]
        offset: usize,
        #[serde(default)]
        emit_rank: bool,
    },
    Window {
        input: Box<PlanNode>,
        partition_by: Vec<Expr>,
        order_by: Vec<SortKeySpec>,
        frame: WindowFrame,
        funcs: Vec<WindowFuncSpec>,
    },
    UnionAll {
        inputs: Vec<PlanNode>,
    },
}

/// Window frame unit (`ROWS` or `RANGE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum WindowFrameMode {
    Rows,
    Range,
}

/// Window frame start/end boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum WindowFrameBound {
    UnboundedPreceding,
    Preceding(usize),
    CurrentRow,
    Following(usize),
    UnboundedFollowing,
}

/// Complete validated window frame specification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct WindowFrame {
    pub mode: WindowFrameMode,
    pub start: WindowFrameBound,
    pub end: WindowFrameBound,
}

/// Single window function evaluated inside [`PlanNode::Window`].
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum WindowFuncSpec {
    RowNumber,
    Rank,
    DenseRank,
    Lag {
        expr: Expr,
        offset: Option<Expr>,
        default: Option<Expr>,
    },
    Lead {
        expr: Expr,
        offset: Option<Expr>,
        default: Option<Expr>,
    },
    FirstValue {
        expr: Expr,
    },
    LastValue {
        expr: Expr,
    },
    Agg(AggSpec),
}

/// Mutation for either a PK-backed source table or a non-PK bag source table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceMutation {
    MapInsert { pk: Row, row: Row },
    MapUpdate { pk: Row, patch: RowPatch },
    MapReplaceKey { old_pk: Row, new_pk: Row, row: Row },
    MapDelete { pk: Row },
    BagDelta { row: Row, weight: i64 },
}

#[cfg(test)]
#[path = "logical_tests.rs"]
mod tests;
