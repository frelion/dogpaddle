//! Relational operator tree and source table mutation IR.

use crate::types::{PgType, Row, RowPatch};

use super::{AggSpec, Expr};

/// Complete executable plan for a DogPaddle streaming table.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct LogicalPlan {
    /// Physical PostgreSQL source tables referenced by this streaming table.
    /// Indexed by `source_id = 0..sources.len()`.
    pub sources: Vec<SourceTableSpec>,
    /// Output columns (name and PG type) matching the target table schema.
    pub output_columns: Vec<ColumnSpec>,
    /// Root relational operator tree.
    pub root: PlanNode,
}

impl LogicalPlan {
    /// Return output column indices forming a proven unique key under
    /// `NULLS NOT DISTINCT` semantics, or `None` when duplicates may exist.
    pub fn unique_key_columns(&self) -> Option<Vec<usize>> {
        match &self.root {
            PlanNode::Aggregate {
                group_by,
                output_exprs,
                ..
            } => {
                if group_by.is_empty() {
                    return None;
                }
                let mut key_cols = Vec::with_capacity(group_by.len());
                for g in 0..group_by.len() {
                    let out_idx = output_exprs
                        .iter()
                        .position(|e| matches!(e, Expr::Column(c) if *c == g))?;
                    key_cols.push(out_idx);
                }
                Some(key_cols)
            }
            PlanNode::Distinct { .. } => {
                if self.output_columns.is_empty() {
                    None
                } else {
                    Some((0..self.output_columns.len()).collect())
                }
            }
            _ => None,
        }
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
    pub relid: u32,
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
        right_arity: usize,
    },
    Aggregate {
        input: Box<PlanNode>,
        group_by: Vec<Expr>,
        aggs: Vec<AggSpec>,
        output_exprs: Vec<Expr>,
    },
    Distinct {
        input: Box<PlanNode>,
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
        let group_plan = LogicalPlan {
            sources: Vec::new(),
            output_columns: vec![col("cnt", PgType::Int8), col("b", PgType::Text), col("a", PgType::Int4)],
            root: PlanNode::Aggregate {
                input: Box::new(PlanNode::Scan { source_id: 0 }),
                group_by: vec![Expr::Column(0), Expr::Column(1)],
                aggs: vec![AggSpec {
                    func: AggFunc::CountStar,
                    arg: None,
                    input_type: None,
                    output_type: PgType::Int8,
                    distinct: false,
                }],
                output_exprs: vec![Expr::Column(2), Expr::Column(1), Expr::Column(0)],
            },
        };
        assert_eq!(group_plan.unique_key_columns(), Some(vec![2, 1]));

        let global_agg = LogicalPlan {
            sources: Vec::new(),
            output_columns: vec![col("cnt", PgType::Int8)],
            root: PlanNode::Aggregate {
                input: Box::new(PlanNode::Scan { source_id: 0 }),
                group_by: Vec::new(),
                aggs: vec![AggSpec {
                    func: AggFunc::CountStar,
                    arg: None,
                    input_type: None,
                    output_type: PgType::Int8,
                    distinct: false,
                }],
                output_exprs: vec![Expr::Column(0)],
            },
        };
        assert_eq!(global_agg.unique_key_columns(), None);

        let missing_group_key = LogicalPlan {
            sources: Vec::new(),
            output_columns: vec![col("a", PgType::Int4), col("cnt", PgType::Int8)],
            root: PlanNode::Aggregate {
                input: Box::new(PlanNode::Scan { source_id: 0 }),
                group_by: vec![Expr::Column(0), Expr::Column(1)],
                aggs: Vec::new(),
                output_exprs: vec![Expr::Column(0), Expr::Column(2)],
            },
        };
        assert_eq!(missing_group_key.unique_key_columns(), None);

        let distinct_plan = LogicalPlan {
            sources: Vec::new(),
            output_columns: vec![col("a", PgType::Int4), col("b", PgType::Text)],
            root: PlanNode::Distinct {
                input: Box::new(PlanNode::Scan { source_id: 0 }),
            },
        };
        assert_eq!(distinct_plan.unique_key_columns(), Some(vec![0, 1]));

        let scan_plan = LogicalPlan {
            sources: Vec::new(),
            output_columns: vec![col("a", PgType::Int4)],
            root: PlanNode::Scan { source_id: 0 },
        };
        assert_eq!(scan_plan.unique_key_columns(), None);
    }
}
