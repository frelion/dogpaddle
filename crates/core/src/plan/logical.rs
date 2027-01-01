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
        node_unique_key(&self.root, &self.sources)
    }
}

/// Check whether `node` is guaranteed to emit rows with unique identity (`NULLS NOT DISTINCT`).
pub fn plan_node_is_unique(node: &PlanNode, sources: &[SourceTableSpec]) -> bool {
    node_unique_key(node, sources).is_some()
}

fn node_arity(node: &PlanNode, sources: &[SourceTableSpec]) -> Option<usize> {
    match node {
        PlanNode::Scan { source_id } => sources.get(*source_id).map(|s| s.columns.len()),
        PlanNode::Filter { input, .. }
        | PlanNode::Distinct { input }
        | PlanNode::TopK { input, .. } => node_arity(input, sources),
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
) -> Option<Vec<usize>> {
    if kind == JoinKind::Full {
        return None;
    }
    let left_arity = node_arity(left, sources)?;
    let l_pk = node_unique_key(left, sources)?;
    let r_pk = node_unique_key(right, sources)?;
    // N:1 (FK -> PK): left key stays unique for INNER and LEFT JOIN.
    if kind != JoinKind::Right && all_equated(&r_pk, right_keys) {
        return Some(l_pk);
    }
    // 1:N (PK -> FK): right key stays unique for INNER and RIGHT JOIN.
    if kind != JoinKind::Left && all_equated(&l_pk, left_keys) {
        return Some(r_pk.into_iter().map(|c| c + left_arity).collect());
    }
    // M:N (or unmatched outer side): composite key is unique under NULLS NOT DISTINCT.
    let mut composite = l_pk;
    composite.extend(r_pk.into_iter().map(|c| c + left_arity));
    Some(composite)
}

fn node_unique_key(node: &PlanNode, sources: &[SourceTableSpec]) -> Option<Vec<usize>> {
    match node {
        PlanNode::Scan { source_id } => sources
            .get(*source_id)?
            .pk_col_indices
            .as_ref()
            .filter(|pk| !pk.is_empty())
            .cloned(),
        PlanNode::Filter { input, .. } => node_unique_key(input, sources),
        PlanNode::Project { input, exprs } => {
            let in_key = node_unique_key(input, sources)?;
            project_key_positions(&in_key, exprs)
        }
        PlanNode::Join {
            kind,
            left,
            right,
            left_keys,
            right_keys,
            ..
        } => join_unique_key(*kind, left, right, left_keys, right_keys, sources),
        PlanNode::Aggregate {
            group_by,
            output_exprs,
            ..
        } => {
            if group_by.is_empty() {
                return None;
            }
            let group_indices: Vec<usize> = (0..group_by.len()).collect();
            project_key_positions(&group_indices, output_exprs)
        }
        PlanNode::Distinct { input } => {
            let n = node_arity(input, sources)?;
            (n > 0).then(|| (0..n).collect())
        }
        PlanNode::TopK { input, .. } => node_unique_key(input, sources),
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
        order_by: Vec<SortKeySpec>,
        limit: usize,
        #[serde(default)]
        offset: usize,
    },
    UnionAll {
        inputs: Vec<PlanNode>,
    },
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
mod tests {
    use super::*;
    use crate::plan::{AggFunc, AggSpec};
    use crate::types::PgType;

    fn col(name: &str, ty: PgType) -> ColumnSpec {
        ColumnSpec {
            name: name.to_string(),
            pg_type: ty,
        }
    }

    #[test]
    fn unique_key_columns_identifies_group_by_and_distinct() {
        let group_plan = LogicalPlan::new(
            Vec::new(),
            vec![col("cnt", PgType::Int8), col("b", PgType::Text), col("a", PgType::Int4)],
            PlanNode::Aggregate {
                input: Box::new(PlanNode::Scan { source_id: 0 }),
                group_by: vec![Expr::Column(0), Expr::Column(1)],
                aggs: vec![AggSpec {
                    func: AggFunc::CountStar,
                    arg: None,
                    input_type: None,
                    output_type: PgType::Int8,
                    distinct: false,
                    filter: None,
                }],
                output_exprs: vec![Expr::Column(2), Expr::Column(1), Expr::Column(0)],
                having: None,
            },
        );
        assert_eq!(group_plan.unique_key_columns(), Some(vec![2, 1]));

        let global_agg = LogicalPlan::new(
            Vec::new(),
            vec![col("cnt", PgType::Int8)],
            PlanNode::Aggregate {
                input: Box::new(PlanNode::Scan { source_id: 0 }),
                group_by: Vec::new(),
                aggs: vec![AggSpec {
                    func: AggFunc::CountStar,
                    arg: None,
                    input_type: None,
                    output_type: PgType::Int8,
                    distinct: false,
                    filter: None,
                }],
                output_exprs: vec![Expr::Column(0)],
                having: None,
            },
        );
        assert_eq!(global_agg.unique_key_columns(), None);

        let missing_group_key = LogicalPlan::new(
            Vec::new(),
            vec![col("a", PgType::Int4), col("cnt", PgType::Int8)],
            PlanNode::Aggregate {
                input: Box::new(PlanNode::Scan { source_id: 0 }),
                group_by: vec![Expr::Column(0), Expr::Column(1)],
                aggs: Vec::new(),
                output_exprs: vec![Expr::Column(0), Expr::Column(2)],
                having: None,
            },
        );
        assert_eq!(missing_group_key.unique_key_columns(), None);

        let distinct_plan = LogicalPlan::new(
            Vec::new(),
            vec![col("a", PgType::Int4), col("b", PgType::Text)],
            PlanNode::Distinct {
                input: Box::new(PlanNode::Scan { source_id: 0 }),
            },
        );
        assert_eq!(distinct_plan.unique_key_columns(), Some(vec![0, 1]));

        let scan_plan = LogicalPlan::new(
            Vec::new(),
            vec![col("a", PgType::Int4)],
            PlanNode::Scan { source_id: 0 },
        );
        assert_eq!(scan_plan.unique_key_columns(), None);
    }

    fn src(id: usize, ncols: usize, pk: Option<Vec<usize>>) -> SourceTableSpec {
        SourceTableSpec {
            source_id: id,
            schema: "public".into(),
            table: format!("t{id}"),
            columns: (0..ncols).map(|i| col(&format!("c{i}"), PgType::Int8)).collect(),
            pk_col_indices: pk,
        }
    }

    #[test]
    fn unique_key_columns_inductive_scan_filter_project_join_union() {
        let sources = vec![
            src(0, 3, Some(vec![0])), // fact(id, k, v)
            src(1, 2, Some(vec![0])), // dim(k, name)
            src(2, 2, None),          // bag(a, b)
        ];
        let plan_of = |root: PlanNode| LogicalPlan::new(sources.clone(), Vec::new(), root);

        // PK Scan vs non-PK Scan vs Filter
        assert_eq!(plan_of(PlanNode::Scan { source_id: 0 }).unique_key_columns(), Some(vec![0]));
        assert_eq!(plan_of(PlanNode::Scan { source_id: 2 }).unique_key_columns(), None);
        let filt = PlanNode::Filter {
            input: Box::new(PlanNode::Scan { source_id: 0 }),
            predicate: Expr::Literal(crate::types::Value::Bool(true)),
        };
        assert_eq!(plan_of(filt.clone()).unique_key_columns(), Some(vec![0]));

        // Project preserving PK (reordered) vs dropping PK
        let proj_keep = PlanNode::Project {
            input: Box::new(filt.clone()),
            exprs: vec![Expr::Column(2), Expr::Column(0)],
        };
        assert_eq!(plan_of(proj_keep).unique_key_columns(), Some(vec![1]));
        let proj_drop = PlanNode::Project {
            input: Box::new(filt),
            exprs: vec![Expr::Column(1), Expr::Column(2)],
        };
        assert_eq!(plan_of(proj_drop).unique_key_columns(), None);

        // N:1 (FK -> PK): left key alone for INNER and LEFT, composite for RIGHT, None for FULL
        for (kind, expected) in [
            (JoinKind::Inner, Some(vec![0])),
            (JoinKind::Left, Some(vec![0])),
            (JoinKind::Right, Some(vec![0, 3])),
            (JoinKind::Full, None),
        ] {
            let j = PlanNode::Join {
                kind,
                left: Box::new(PlanNode::Scan { source_id: 0 }),
                right: Box::new(PlanNode::Scan { source_id: 1 }),
                left_keys: vec![Expr::Column(1)],
                right_keys: vec![Expr::Column(0)],
                left_arity: 3,
                right_arity: 2,
            };
            assert_eq!(plan_of(j).unique_key_columns(), expected);
        }

        // 1:N (PK -> FK): right key shifted for INNER and RIGHT, composite for LEFT, None for FULL
        let one_to_many = |kind| PlanNode::Join {
            kind,
            left: Box::new(PlanNode::Scan { source_id: 1 }),
            right: Box::new(PlanNode::Scan { source_id: 0 }),
            left_keys: vec![Expr::Column(0)],
            right_keys: vec![Expr::Column(1)],
            left_arity: 2,
            right_arity: 3,
        };
        assert_eq!(plan_of(one_to_many(JoinKind::Inner)).unique_key_columns(), Some(vec![2]));
        assert_eq!(plan_of(one_to_many(JoinKind::Left)).unique_key_columns(), Some(vec![0, 2]));
        assert_eq!(plan_of(one_to_many(JoinKind::Right)).unique_key_columns(), Some(vec![2]));
        assert_eq!(plan_of(one_to_many(JoinKind::Full)).unique_key_columns(), None);

        // M:N join -> composite key
        let mn = PlanNode::Join {
            kind: JoinKind::Inner,
            left: Box::new(PlanNode::Scan { source_id: 0 }),
            right: Box::new(PlanNode::Scan { source_id: 1 }),
            left_keys: vec![Expr::Column(2)],
            right_keys: vec![Expr::Column(1)],
            left_arity: 3,
            right_arity: 2,
        };
        assert_eq!(plan_of(mn).unique_key_columns(), Some(vec![0, 3]));

        // Join with non-PK source -> None
        let bag_join = PlanNode::Join {
            kind: JoinKind::Inner,
            left: Box::new(PlanNode::Scan { source_id: 0 }),
            right: Box::new(PlanNode::Scan { source_id: 2 }),
            left_keys: vec![Expr::Column(1)],
            right_keys: vec![Expr::Column(0)],
            left_arity: 3,
            right_arity: 2,
        };
        assert_eq!(plan_of(bag_join).unique_key_columns(), None);

        // UnionAll -> None
        let union = PlanNode::UnionAll {
            inputs: vec![PlanNode::Scan { source_id: 0 }, PlanNode::Scan { source_id: 0 }],
        };
        assert_eq!(plan_of(union).unique_key_columns(), None);
    }

    #[test]
    fn plan_version_compat_and_fail_closed() {
        let plan = LogicalPlan::new(
            vec![src(0, 1, Some(vec![0]))],
            vec![col("c0", PgType::Int8)],
            PlanNode::Scan { source_id: 0 },
        );
        let serialized = serde_json::to_string(&plan).unwrap();
        assert!(serialized.contains("\"plan_version\":1"), "{serialized}");
        assert_eq!(LogicalPlan::from_json(&serialized).unwrap(), plan);

        let legacy = serialized.replace("\"plan_version\":1,", "");
        assert!(!legacy.contains("plan_version"));
        assert_eq!(LogicalPlan::from_json(&legacy).unwrap().plan_version, 1);

        for bad in [0u32, 99u32] {
            let bad_json = serialized.replace("\"plan_version\":1", &format!("\"plan_version\":{bad}"));
            let err = LogicalPlan::from_json(&bad_json).unwrap_err();
            assert!(err.contains(&bad.to_string()), "expected version in error: {err}");
        }
    }
}
