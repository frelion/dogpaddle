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
        non_null_col_indices: Vec::new(),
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

#[test]
fn topk_legacy_json_compat_and_partitioned_unique_key() {
    let legacy_json = r#"{
        "plan_version": 1,
        "sources": [{"source_id": 0, "schema": "public", "table": "t0", "columns": [{"name": "c0", "pg_type": "Int8"}, {"name": "c1", "pg_type": "Int8"}], "pk_col_indices": null}],
        "output_columns": [{"name": "c0", "pg_type": "Int8"}, {"name": "c1", "pg_type": "Int8"}],
        "root": {"TopK": {"input": {"Scan": {"source_id": 0}}, "order_by": [{"expr": {"Column": 1}, "desc": true, "nulls_first": false}], "limit": 3}}
    }"#;
    let plan = LogicalPlan::from_json(legacy_json).unwrap();
    match &plan.root {
        PlanNode::TopK {
            partition_by,
            emit_rank,
            offset,
            limit,
            ..
        } => {
            assert!(partition_by.is_empty());
            assert!(!emit_rank);
            assert_eq!(*offset, 0);
            assert_eq!(*limit, 3);
        }
        other => panic!("expected TopK, got {other:?}"),
    }

    let sources = vec![
        src(0, 3, Some(vec![0])),
        src(1, 2, None),
    ];
    let bag_ranked = LogicalPlan::new(
        sources.clone(),
        Vec::new(),
        PlanNode::TopK {
            input: Box::new(PlanNode::Scan { source_id: 1 }),
            partition_by: vec![Expr::Column(0)],
            order_by: vec![SortKeySpec {
                expr: Expr::Column(1),
                desc: true,
                nulls_first: false,
            }],
            limit: 2,
            offset: 0,
            emit_rank: true,
        },
    );
    assert_eq!(bag_ranked.unique_key_columns(), Some(vec![0, 2]));

    let pk_ranked = LogicalPlan::new(
        sources,
        Vec::new(),
        PlanNode::TopK {
            input: Box::new(PlanNode::Scan { source_id: 0 }),
            partition_by: vec![Expr::Column(1)],
            order_by: vec![SortKeySpec {
                expr: Expr::Column(2),
                desc: true,
                nulls_first: false,
            }],
            limit: 2,
            offset: 0,
            emit_rank: true,
        },
    );
    assert_eq!(pk_ranked.unique_key_columns(), Some(vec![0]));
}

#[test]
fn window_preserves_unique_key_and_extends_arity() {
    let sources = vec![src(0, 3, Some(vec![0])), src(1, 2, None)];
    let mk = |src_id| {
        LogicalPlan::new(
            sources.clone(),
            Vec::new(),
            PlanNode::Window {
                input: Box::new(PlanNode::Scan { source_id: src_id }),
                partition_by: vec![Expr::Column(0)],
                order_by: vec![SortKeySpec {
                    expr: Expr::Column(1),
                    desc: false,
                    nulls_first: false,
                }],
                frame: WindowFrame {
                    mode: WindowFrameMode::Range,
                    start: WindowFrameBound::UnboundedPreceding,
                    end: WindowFrameBound::CurrentRow,
                },
                funcs: vec![
                    WindowFuncSpec::RowNumber,
                    WindowFuncSpec::Lag {
                        expr: Expr::Column(1),
                        offset: None,
                        default: None,
                    },
                ],
            },
        )
    };
    assert_eq!(mk(0).unique_key_columns(), Some(vec![0]));
    assert_eq!(mk(1).unique_key_columns(), None);
    let win_root = mk(0).root;
    let proj = LogicalPlan::new(
        sources,
        Vec::new(),
        PlanNode::Project {
            input: Box::new(win_root),
            exprs: vec![Expr::Column(0), Expr::Column(3), Expr::Column(4)],
        },
    );
    assert_eq!(proj.unique_key_columns(), Some(vec![0]));
}

#[test]
fn non_null_unique_key_columns_checks_nullability() {
    let sources = vec![
        src(0, 3, Some(vec![0])), // fact(id, fk, v)
        src(1, 2, Some(vec![0])), // dim(k, name)
        src(2, 2, None),          // bag(a, b)
    ];
    let plan_of = |root: PlanNode| LogicalPlan::new(sources.clone(), Vec::new(), root);

    // Scan / Filter / Project / Window over PK source keep PK.
    let scan = PlanNode::Scan { source_id: 0 };
    let filt = PlanNode::Filter {
        input: Box::new(scan.clone()),
        predicate: Expr::Literal(crate::types::Value::Bool(true)),
    };
    let proj = PlanNode::Project {
        input: Box::new(filt),
        exprs: vec![Expr::Column(2), Expr::Column(0)],
    };
    assert_eq!(plan_of(scan.clone()).non_null_unique_key_columns(), Some(vec![0]));
    assert_eq!(plan_of(proj).non_null_unique_key_columns(), Some(vec![1]));
    let win = PlanNode::Window {
        input: Box::new(scan),
        partition_by: vec![Expr::Column(1)],
        order_by: vec![SortKeySpec { expr: Expr::Column(2), desc: false, nulls_first: false }],
        frame: WindowFrame {
            mode: WindowFrameMode::Rows,
            start: WindowFrameBound::UnboundedPreceding,
            end: WindowFrameBound::CurrentRow,
        },
        funcs: vec![WindowFuncSpec::RowNumber],
    };
    assert_eq!(plan_of(win).non_null_unique_key_columns(), Some(vec![0]));

    // N:1 INNER/LEFT join keeps left PK; M:N INNER keeps composite; M:N LEFT returns None.
    let mk_join = |kind, lk, rk| PlanNode::Join {
        kind,
        left: Box::new(PlanNode::Scan { source_id: 0 }),
        right: Box::new(PlanNode::Scan { source_id: 1 }),
        left_keys: vec![Expr::Column(lk)],
        right_keys: vec![Expr::Column(rk)],
        left_arity: 3,
        right_arity: 2,
    };
    assert_eq!(plan_of(mk_join(JoinKind::Inner, 1, 0)).non_null_unique_key_columns(), Some(vec![0]));
    assert_eq!(plan_of(mk_join(JoinKind::Left, 1, 0)).non_null_unique_key_columns(), Some(vec![0]));
    assert_eq!(plan_of(mk_join(JoinKind::Inner, 2, 1)).non_null_unique_key_columns(), Some(vec![0, 3]));
    assert_eq!(plan_of(mk_join(JoinKind::Left, 2, 1)).non_null_unique_key_columns(), None);

    // Aggregate & Distinct may contain NULL keys -> None.
    let agg = PlanNode::Aggregate {
        input: Box::new(PlanNode::Scan { source_id: 0 }),
        group_by: vec![Expr::Column(1)],
        aggs: Vec::new(),
        output_exprs: vec![Expr::Column(0)],
        having: None,
    };
    assert_eq!(plan_of(agg).non_null_unique_key_columns(), None);
    let dist = PlanNode::Distinct { input: Box::new(PlanNode::Scan { source_id: 0 }) };
    assert_eq!(plan_of(dist).non_null_unique_key_columns(), None);

    // TopK over bag with empty partition_by + emit_rank has non-null rank PK; partitioned returns None.
    let topk_global = PlanNode::TopK {
        input: Box::new(PlanNode::Scan { source_id: 2 }),
        partition_by: Vec::new(),
        order_by: vec![SortKeySpec { expr: Expr::Column(0), desc: true, nulls_first: false }],
        limit: 5,
        offset: 0,
        emit_rank: true,
    };
    assert_eq!(plan_of(topk_global).non_null_unique_key_columns(), Some(vec![2]));
    let topk_part = PlanNode::TopK {
        input: Box::new(PlanNode::Scan { source_id: 2 }),
        partition_by: vec![Expr::Column(0)],
        order_by: vec![SortKeySpec { expr: Expr::Column(1), desc: true, nulls_first: false }],
        limit: 5,
        offset: 0,
        emit_rank: true,
    };
    assert_eq!(plan_of(topk_part).non_null_unique_key_columns(), None);
}

#[test]
fn non_null_group_by_and_legacy_numeric_detector() {
    let mut s = src(0, 3, Some(vec![0]));
    s.non_null_col_indices = vec![0, 1]; // c0 (PK), c1 NOT NULL; c2 nullable
    let mk_agg = |g_col: usize| {
        LogicalPlan::new(
            vec![s.clone()],
            Vec::new(),
            PlanNode::Aggregate {
                input: Box::new(PlanNode::Scan { source_id: 0 }),
                group_by: vec![Expr::Column(g_col)],
                aggs: Vec::new(),
                output_exprs: vec![Expr::Column(0)],
                having: None,
            },
        )
    };
    assert_eq!(mk_agg(1).non_null_unique_key_columns(), Some(vec![0]));
    assert_eq!(mk_agg(2).non_null_unique_key_columns(), None);

    let old_num = r#"{"Literal":{"Numeric":{"sign":1,"msb_exp":1,"digits":[1,0,5]}}}"#;
    let new_num = r#"{"Literal":{"Numeric":{"sign":1,"msb_exp":1,"dscale":2,"digits":[1,0,5]}}}"#;
    assert!(json_has_legacy_numeric_literal(old_num));
    assert!(!json_has_legacy_numeric_literal(new_num));
    assert!(!json_has_legacy_numeric_literal("{}"));
}
