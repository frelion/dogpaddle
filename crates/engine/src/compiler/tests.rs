use std::collections::BTreeMap;

use dbsp::Runtime;
use dbsp::circuit::CircuitConfig;
use dogpaddle_core::plan::{
    AggFunc, AggSpec, BinaryOp, ColumnSpec, Expr, JoinKind, LogicalPlan, PlanNode, SourceMutation,
    SourceTableSpec,
};
use dogpaddle_core::types::{PgNumeric, PgType, Row, RowPatch, Value};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};

use super::build_dynamic_circuit;

fn apply_deltas(view: &mut BTreeMap<Row, i64>, deltas: Vec<(Row, i64)>) {
    for (row, w) in deltas {
        let e = view.entry(row.clone()).or_insert(0);
        *e += w;
        if *e == 0 {
            view.remove(&row);
        }
        assert!(
            *view.get(&row).unwrap_or(&0) >= 0,
            "negative multiplicity for {row:?}"
        );
    }
}

#[test]
fn randomized_differential_dynamic_inner_join_where_group_by() {
    // SELECT c.id, c.name, COUNT(*), SUM(o.amount)
    // FROM customers c INNER JOIN orders o ON c.id = o.customer_id
    // WHERE o.status = 'paid'
    // GROUP BY c.id, c.name
    let plan = LogicalPlan {
        plan_version: dogpaddle_core::plan::CURRENT_PLAN_VERSION,
        sources: vec![
            SourceTableSpec {
                source_id: 0,
                schema: "public".into(),
                table: "customers".into(),
                columns: vec![
                    ColumnSpec { name: "id".into(), pg_type: PgType::Int8 },
                    ColumnSpec { name: "name".into(), pg_type: PgType::Text },
                    ColumnSpec { name: "bio".into(), pg_type: PgType::Text },
                ],
                pk_col_indices: Some(vec![0]),
                non_null_col_indices: Vec::new(),
            },
            SourceTableSpec {
                source_id: 1,
                schema: "public".into(),
                table: "orders".into(),
                columns: vec![
                    ColumnSpec { name: "id".into(), pg_type: PgType::Int8 },
                    ColumnSpec { name: "customer_id".into(), pg_type: PgType::Int8 },
                    ColumnSpec { name: "status".into(), pg_type: PgType::Text },
                    ColumnSpec { name: "amount".into(), pg_type: PgType::Numeric },
                ],
                pk_col_indices: Some(vec![0]),
                non_null_col_indices: Vec::new(),
            },
        ],
        output_columns: vec![
            ColumnSpec { name: "customer_id".into(), pg_type: PgType::Int8 },
            ColumnSpec { name: "customer_name".into(), pg_type: PgType::Text },
            ColumnSpec { name: "cnt".into(), pg_type: PgType::Int8 },
            ColumnSpec { name: "total".into(), pg_type: PgType::Numeric },
        ],
        root: PlanNode::Aggregate {
            input: Box::new(PlanNode::Join {
                kind: JoinKind::Inner,
                left: Box::new(PlanNode::Scan { source_id: 0 }),
                right: Box::new(PlanNode::Filter {
                    input: Box::new(PlanNode::Scan { source_id: 1 }),
                    predicate: Expr::Binary {
                        op: BinaryOp::Eq,
                        left: Box::new(Expr::Column(2)),
                        right: Box::new(Expr::Literal(Value::Text("paid".into()))),
                    },
                }),
                left_keys: vec![Expr::Column(0)],
                right_keys: vec![Expr::Column(1)],
                left_arity: 3,
                right_arity: 4,
            }),
            group_by: vec![Expr::Column(0), Expr::Column(1)],
            aggs: vec![
                AggSpec {
                    func: AggFunc::CountStar,
                    arg: None,
                    input_type: None,
                    output_type: PgType::Int8,
                    distinct: false,
                    filter: None,
                },
                AggSpec {
                    func: AggFunc::Sum,
                    arg: Some(Expr::Column(6)),
                    input_type: Some(PgType::Numeric),
                    output_type: PgType::Numeric,
                    distinct: false,
                    filter: None,
                },
            ],
            output_exprs: vec![Expr::Column(0), Expr::Column(1), Expr::Column(2), Expr::Column(3)],
            having: None,
        },
    };

    let (mut dbsp, mut handles) =
        Runtime::init_circuit(CircuitConfig::with_workers(1), move |circuit| {
            Ok(build_dynamic_circuit(circuit, &plan).unwrap())
        })
        .unwrap();

    let mut rng = StdRng::seed_from_u64(0xD06A_ADD1);
    let mut customers: BTreeMap<i64, Row> = BTreeMap::new();
    let mut orders: BTreeMap<i64, Row> = BTreeMap::new();
    let mut mv: BTreeMap<Row, i64> = BTreeMap::new();

    for step in 0..400 {
        let mut batch = Vec::new();
        for _ in 0..rng.gen_range(1..=6) {
            match rng.gen_range(0..8) {
                0..=1 => {
                    let id = rng.gen_range(1..=8);
                    let name = if rng.gen_bool(0.2) {
                        Value::Null
                    } else {
                        Value::Text(format!("c{}", rng.gen_range(1..=3)))
                    };
                    if customers.contains_key(&id) && rng.gen_bool(0.5) {
                        let patch = RowPatch::new(vec![Some(Value::Int64(id)), Some(name), None]);
                        patch.apply_to(customers.get_mut(&id).unwrap());
                        batch.push((
                            0,
                            SourceMutation::MapUpdate {
                                pk: Row::new(vec![Value::Int64(id)]),
                                patch,
                            },
                        ));
                    } else {
                        let row = Row::new(vec![Value::Int64(id), name, Value::Text("bio".into())]);
                        customers.insert(id, row.clone());
                        batch.push((
                            0,
                            SourceMutation::MapInsert {
                                pk: Row::new(vec![Value::Int64(id)]),
                                row,
                            },
                        ));
                    }
                }
                2 => {
                    let id = rng.gen_range(1..=8);
                    if customers.remove(&id).is_some() {
                        batch.push((
                            0,
                            SourceMutation::MapDelete {
                                pk: Row::new(vec![Value::Int64(id)]),
                            },
                        ));
                    }
                }
                3..=6 => {
                    let id = rng.gen_range(1..=20);
                    let cid = if rng.gen_bool(0.15) {
                        Value::Null
                    } else {
                        Value::Int64(rng.gen_range(1..=9))
                    };
                    let status = if rng.gen_bool(0.65) { "paid" } else { "pending" };
                    let amt = if rng.gen_bool(0.15) {
                        Value::Null
                    } else {
                        Value::Numeric(
                            PgNumeric::parse(&format!(
                                "{}.{:02}",
                                rng.gen_range(-50..=200),
                                rng.gen_range(0..=99)
                            ))
                            .unwrap(),
                        )
                    };
                    let row = Row::new(vec![
                        Value::Int64(id),
                        cid,
                        Value::Text(status.into()),
                        amt,
                    ]);
                    orders.insert(id, row.clone());
                    batch.push((
                        1,
                        SourceMutation::MapInsert {
                            pk: Row::new(vec![Value::Int64(id)]),
                            row,
                        },
                    ));
                }
                _ => {
                    let id = rng.gen_range(1..=20);
                    if orders.remove(&id).is_some() {
                        batch.push((
                            1,
                            SourceMutation::MapDelete {
                                pk: Row::new(vec![Value::Int64(id)]),
                            },
                        ));
                    }
                }
            }
        }

        handles.push_mutations(batch).unwrap();
        dbsp.transaction().unwrap();
        apply_deltas(&mut mv, handles.take_output_deltas());

        // Reference computation
        let mut groups: BTreeMap<(Value, Value), (i64, Option<PgNumeric>)> = BTreeMap::new();
        for o in orders.values() {
            if o.get(2) != &Value::Text("paid".into()) || o.get(1).is_null() {
                continue;
            }
            if let Some(cid) = o.get(1).as_i64()
                && let Some(c) = customers.get(&cid)
            {
                let entry = groups
                    .entry((c.get(0).clone(), c.get(1).clone()))
                    .or_insert((0, None));
                entry.0 += 1;
                if let Some(n) = o.get(3).as_numeric() {
                    entry.1 = Some(match entry.1.take() {
                        Some(acc) => acc.checked_add(n),
                        None => n.clone(),
                    });
                }
            }
        }
        let expected: BTreeMap<Row, i64> = groups
            .into_iter()
            .map(|((cid, cname), (cnt, sum))| {
                (
                    Row::new(vec![
                        cid,
                        cname,
                        Value::Int64(cnt),
                        sum.map(Value::Numeric).unwrap_or(Value::Null),
                    ]),
                    1,
                )
            })
            .collect();
        assert_eq!(mv, expected, "mismatch at step {step}");
    }

    dbsp.kill().unwrap();
}

#[test]
fn dynamic_left_join_with_null_keys_and_retractions() {
    let plan = LogicalPlan {
        plan_version: dogpaddle_core::plan::CURRENT_PLAN_VERSION,
        sources: vec![
            SourceTableSpec {
                source_id: 0,
                schema: "public".into(),
                table: "left_t".into(),
                columns: vec![
                    ColumnSpec { name: "id".into(), pg_type: PgType::Int8 },
                    ColumnSpec { name: "k".into(), pg_type: PgType::Int8 },
                ],
                pk_col_indices: Some(vec![0]),
                non_null_col_indices: Vec::new(),
            },
            SourceTableSpec {
                source_id: 1,
                schema: "public".into(),
                table: "right_t".into(),
                columns: vec![
                    ColumnSpec { name: "id".into(), pg_type: PgType::Int8 },
                    ColumnSpec { name: "k".into(), pg_type: PgType::Int8 },
                    ColumnSpec { name: "val".into(), pg_type: PgType::Text },
                ],
                pk_col_indices: Some(vec![0]),
                non_null_col_indices: Vec::new(),
            },
        ],
        output_columns: vec![
            ColumnSpec { name: "id".into(), pg_type: PgType::Int8 },
            ColumnSpec { name: "k".into(), pg_type: PgType::Int8 },
            ColumnSpec { name: "val".into(), pg_type: PgType::Text },
        ],
        root: PlanNode::Project {
            input: Box::new(PlanNode::Join {
                kind: JoinKind::Left,
                left: Box::new(PlanNode::Scan { source_id: 0 }),
                right: Box::new(PlanNode::Scan { source_id: 1 }),
                left_keys: vec![Expr::Column(1)],
                right_keys: vec![Expr::Column(1)],
                left_arity: 2,
                right_arity: 3,
            }),
            exprs: vec![Expr::Column(0), Expr::Column(1), Expr::Column(4)],
        },
    };

    let (mut dbsp, mut handles) =
        Runtime::init_circuit(CircuitConfig::with_workers(1), move |circuit| {
            Ok(build_dynamic_circuit(circuit, &plan).unwrap())
        })
        .unwrap();

    let mut rng = StdRng::seed_from_u64(0x5EED_1EF7);
    let mut left_tbl: BTreeMap<i64, Row> = BTreeMap::new();
    let mut right_tbl: BTreeMap<i64, Row> = BTreeMap::new();
    let mut mv: BTreeMap<Row, i64> = BTreeMap::new();

    for step in 0..250 {
        let mut batch = Vec::new();
        for _ in 0..rng.gen_range(1..=5) {
            match rng.gen_range(0..6) {
                0..=1 => {
                    let id = rng.gen_range(1..=10);
                    let k = if rng.gen_bool(0.25) {
                        Value::Null
                    } else {
                        Value::Int64(rng.gen_range(1..=5))
                    };
                    let row = Row::new(vec![Value::Int64(id), k]);
                    left_tbl.insert(id, row.clone());
                    batch.push((
                        0,
                        SourceMutation::MapInsert {
                            pk: Row::new(vec![Value::Int64(id)]),
                            row,
                        },
                    ));
                }
                2 => {
                    let id = rng.gen_range(1..=10);
                    if left_tbl.remove(&id).is_some() {
                        batch.push((
                            0,
                            SourceMutation::MapDelete {
                                pk: Row::new(vec![Value::Int64(id)]),
                            },
                        ));
                    }
                }
                3..=4 => {
                    let id = rng.gen_range(1..=12);
                    let k = if rng.gen_bool(0.25) {
                        Value::Null
                    } else {
                        Value::Int64(rng.gen_range(1..=5))
                    };
                    let val = if rng.gen_bool(0.2) {
                        Value::Null
                    } else {
                        Value::Text(format!("v{}", rng.gen_range(1..=4)))
                    };
                    let row = Row::new(vec![Value::Int64(id), k, val]);
                    right_tbl.insert(id, row.clone());
                    batch.push((
                        1,
                        SourceMutation::MapInsert {
                            pk: Row::new(vec![Value::Int64(id)]),
                            row,
                        },
                    ));
                }
                _ => {
                    let id = rng.gen_range(1..=12);
                    if right_tbl.remove(&id).is_some() {
                        batch.push((
                            1,
                            SourceMutation::MapDelete {
                                pk: Row::new(vec![Value::Int64(id)]),
                            },
                        ));
                    }
                }
            }
        }

        handles.push_mutations(batch).unwrap();
        dbsp.transaction().unwrap();
        apply_deltas(&mut mv, handles.take_output_deltas());

        let mut expected: BTreeMap<Row, i64> = BTreeMap::new();
        for l in left_tbl.values() {
            let mut matched_any = false;
            if !l.get(1).is_null() {
                for r in right_tbl.values() {
                    if !r.get(1).is_null() && r.get(1) == l.get(1) {
                        matched_any = true;
                        let out = Row::new(vec![
                            l.get(0).clone(),
                            l.get(1).clone(),
                            r.get(2).clone(),
                        ]);
                        *expected.entry(out).or_insert(0) += 1;
                    }
                }
            }
            if !matched_any {
                let out = Row::new(vec![l.get(0).clone(), l.get(1).clone(), Value::Null]);
                *expected.entry(out).or_insert(0) += 1;
            }
        }
        assert_eq!(mv, expected, "LEFT JOIN mismatch at step {step}");
    }

    dbsp.kill().unwrap();
}

#[test]
fn dynamic_global_aggregate_and_bag_union_distinct() {
    let plan = LogicalPlan {
        plan_version: dogpaddle_core::plan::CURRENT_PLAN_VERSION,
        sources: vec![SourceTableSpec {
            source_id: 0,
            schema: "public".into(),
            table: "bag_t".into(),
            columns: vec![ColumnSpec { name: "v".into(), pg_type: PgType::Int4 }],
            pk_col_indices: None,
                non_null_col_indices: Vec::new(),
        }],
        output_columns: vec![
            ColumnSpec { name: "cnt".into(), pg_type: PgType::Int8 },
            ColumnSpec { name: "mn".into(), pg_type: PgType::Int4 },
            ColumnSpec { name: "mx".into(), pg_type: PgType::Int4 },
            ColumnSpec { name: "av".into(), pg_type: PgType::Numeric },
        ],
        root: PlanNode::Aggregate {
            input: Box::new(PlanNode::Scan { source_id: 0 }),
            group_by: vec![],
            aggs: vec![
                AggSpec {
                    func: AggFunc::CountStar,
                    arg: None,
                    input_type: None,
                    output_type: PgType::Int8,
                    distinct: false,
                    filter: None,
                },
                AggSpec {
                    func: AggFunc::Min,
                    arg: Some(Expr::Column(0)),
                    input_type: Some(PgType::Int4),
                    output_type: PgType::Int4,
                    distinct: false,
                    filter: None,
                },
                AggSpec {
                    func: AggFunc::Max,
                    arg: Some(Expr::Column(0)),
                    input_type: Some(PgType::Int4),
                    output_type: PgType::Int4,
                    distinct: false,
                    filter: None,
                },
                AggSpec {
                    func: AggFunc::Avg,
                    arg: Some(Expr::Column(0)),
                    input_type: Some(PgType::Int4),
                    output_type: PgType::Numeric,
                    distinct: false,
                    filter: None,
                },
            ],
            output_exprs: vec![Expr::Column(0), Expr::Column(1), Expr::Column(2), Expr::Column(3)],
            having: None,
        },
    };

    let (mut dbsp, mut handles) =
        Runtime::init_circuit(CircuitConfig::with_workers(1), move |circuit| {
            Ok(build_dynamic_circuit(circuit, &plan).unwrap())
        })
        .unwrap();

    let mut mv = BTreeMap::new();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(
        mv.keys().cloned().collect::<Vec<_>>(),
        vec![Row::new(vec![Value::Int64(0), Value::Null, Value::Null, Value::Null])]
    );

    handles
        .push_mutations(vec![
            (0, SourceMutation::BagDelta { row: Row::new(vec![Value::Int32(10)]), weight: 2 }),
            (0, SourceMutation::BagDelta { row: Row::new(vec![Value::Int32(20)]), weight: 1 }),
        ])
        .unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(
        mv.keys().cloned().collect::<Vec<_>>(),
        vec![Row::new(vec![
            Value::Int64(3),
            Value::Int32(10),
            Value::Int32(20),
            Value::Numeric(PgNumeric::parse("13.3333333333333333").unwrap()),
        ])]
    );

    handles
        .push_mutations(vec![
            (0, SourceMutation::BagDelta { row: Row::new(vec![Value::Int32(10)]), weight: -2 }),
            (0, SourceMutation::BagDelta { row: Row::new(vec![Value::Int32(20)]), weight: -1 }),
        ])
        .unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(
        mv.keys().cloned().collect::<Vec<_>>(),
        vec![Row::new(vec![Value::Int64(0), Value::Null, Value::Null, Value::Null])]
    );
    dbsp.kill().unwrap();
}

#[test]
fn having_grouped_and_global_aggregates() {
    let source = SourceTableSpec {
        source_id: 0,
        schema: "public".into(),
        table: "sales".into(),
        columns: vec![
            ColumnSpec { name: "g".into(), pg_type: PgType::Text },
            ColumnSpec { name: "v".into(), pg_type: PgType::Int4 },
        ],
        pk_col_indices: None,
                non_null_col_indices: Vec::new(),
    };
    let count_agg = AggSpec {
        func: AggFunc::CountStar,
        arg: None,
        input_type: None,
        output_type: PgType::Int8,
        distinct: false,
        filter: None,
    };

    // Grouped: SELECT g, COUNT(*) FROM sales GROUP BY g HAVING COUNT(*) >= 2
    let grouped_plan = LogicalPlan {
        plan_version: dogpaddle_core::plan::CURRENT_PLAN_VERSION,
        sources: vec![source.clone()],
        output_columns: vec![
            ColumnSpec { name: "g".into(), pg_type: PgType::Text },
            ColumnSpec { name: "cnt".into(), pg_type: PgType::Int8 },
        ],
        root: PlanNode::Aggregate {
            input: Box::new(PlanNode::Scan { source_id: 0 }),
            group_by: vec![Expr::Column(0)],
            aggs: vec![count_agg.clone()],
            output_exprs: vec![Expr::Column(0), Expr::Column(1)],
            having: Some(Expr::Binary {
                op: BinaryOp::Ge,
                left: Box::new(Expr::Column(1)),
                right: Box::new(Expr::Literal(Value::Int64(2))),
            }),
        },
    };
    let (mut dbsp, mut handles) =
        Runtime::init_circuit(CircuitConfig::with_workers(1), move |circuit| {
            Ok(build_dynamic_circuit(circuit, &grouped_plan).unwrap())
        })
        .unwrap();
    let mut mv = BTreeMap::new();
    handles
        .push_mutations(vec![
            (0, SourceMutation::BagDelta { row: Row::new(vec![Value::Text("a".into()), Value::Int32(1)]), weight: 1 }),
            (0, SourceMutation::BagDelta { row: Row::new(vec![Value::Text("b".into()), Value::Int32(1)]), weight: 1 }),
        ])
        .unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert!(mv.is_empty());

    handles
        .push_mutations(vec![
            (0, SourceMutation::BagDelta { row: Row::new(vec![Value::Text("a".into()), Value::Int32(2)]), weight: 1 }),
        ])
        .unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(
        mv.keys().cloned().collect::<Vec<_>>(),
        vec![Row::new(vec![Value::Text("a".into()), Value::Int64(2)])]
    );

    handles
        .push_mutations(vec![
            (0, SourceMutation::BagDelta { row: Row::new(vec![Value::Text("a".into()), Value::Int32(2)]), weight: -1 }),
        ])
        .unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert!(mv.is_empty());
    dbsp.kill().unwrap();

    // Global: SELECT COUNT(*) FROM sales HAVING COUNT(*) > 0
    let global_plan = LogicalPlan {
        plan_version: dogpaddle_core::plan::CURRENT_PLAN_VERSION,
        sources: vec![source],
        output_columns: vec![ColumnSpec { name: "cnt".into(), pg_type: PgType::Int8 }],
        root: PlanNode::Aggregate {
            input: Box::new(PlanNode::Scan { source_id: 0 }),
            group_by: vec![],
            aggs: vec![count_agg],
            output_exprs: vec![Expr::Column(0)],
            having: Some(Expr::Binary {
                op: BinaryOp::Gt,
                left: Box::new(Expr::Column(0)),
                right: Box::new(Expr::Literal(Value::Int64(0))),
            }),
        },
    };
    let (mut dbsp, mut handles) =
        Runtime::init_circuit(CircuitConfig::with_workers(1), move |circuit| {
            Ok(build_dynamic_circuit(circuit, &global_plan).unwrap())
        })
        .unwrap();
    let mut mv = BTreeMap::new();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert!(mv.is_empty());

    handles
        .push_mutations(vec![
            (0, SourceMutation::BagDelta { row: Row::new(vec![Value::Text("a".into()), Value::Int32(1)]), weight: 1 }),
        ])
        .unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(mv.keys().cloned().collect::<Vec<_>>(), vec![Row::new(vec![Value::Int64(1)])]);

    handles
        .push_mutations(vec![
            (0, SourceMutation::BagDelta { row: Row::new(vec![Value::Text("a".into()), Value::Int32(1)]), weight: -1 }),
        ])
        .unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert!(mv.is_empty());
    dbsp.kill().unwrap();
}

#[test]
fn right_and_full_outer_join_with_null_keys_and_retractions() {
    let sources = vec![
        SourceTableSpec {
            source_id: 0,
            schema: "public".into(),
            table: "l".into(),
            columns: vec![
                ColumnSpec { name: "lid".into(), pg_type: PgType::Int8 },
                ColumnSpec { name: "lk".into(), pg_type: PgType::Int8 },
            ],
            pk_col_indices: Some(vec![0]),
                non_null_col_indices: Vec::new(),
        },
        SourceTableSpec {
            source_id: 1,
            schema: "public".into(),
            table: "r".into(),
            columns: vec![
                ColumnSpec { name: "rid".into(), pg_type: PgType::Int8 },
                ColumnSpec { name: "rk".into(), pg_type: PgType::Int8 },
            ],
            pk_col_indices: Some(vec![0]),
                non_null_col_indices: Vec::new(),
        },
    ];
    let out_cols = vec![
        ColumnSpec { name: "lid".into(), pg_type: PgType::Int8 },
        ColumnSpec { name: "lk".into(), pg_type: PgType::Int8 },
        ColumnSpec { name: "rid".into(), pg_type: PgType::Int8 },
        ColumnSpec { name: "rk".into(), pg_type: PgType::Int8 },
    ];
    let run_case = |kind: JoinKind| {
        let plan = LogicalPlan {
            plan_version: dogpaddle_core::plan::CURRENT_PLAN_VERSION,
            sources: sources.clone(),
            output_columns: out_cols.clone(),
            root: PlanNode::Join {
                kind,
                left: Box::new(PlanNode::Scan { source_id: 0 }),
                right: Box::new(PlanNode::Scan { source_id: 1 }),
                left_keys: vec![Expr::Column(1)],
                right_keys: vec![Expr::Column(1)],
                left_arity: 2,
                right_arity: 2,
            },
        };
        let (mut dbsp, mut handles) =
            Runtime::init_circuit(CircuitConfig::with_workers(1), move |circuit| {
                Ok(build_dynamic_circuit(circuit, &plan).unwrap())
            })
            .unwrap();
        let mut mv = BTreeMap::new();
        handles
            .push_mutations(vec![
                (0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(1)]), row: Row::new(vec![Value::Int64(1), Value::Int64(10)]) }),
                (0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(2)]), row: Row::new(vec![Value::Int64(2), Value::Int64(20)]) }),
                (0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(3)]), row: Row::new(vec![Value::Int64(3), Value::Null]) }),
                (1, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(100)]), row: Row::new(vec![Value::Int64(100), Value::Int64(10)]) }),
                (1, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(200)]), row: Row::new(vec![Value::Int64(200), Value::Int64(30)]) }),
                (1, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(300)]), row: Row::new(vec![Value::Int64(300), Value::Null]) }),
            ])
            .unwrap();
        dbsp.transaction().unwrap();
        apply_deltas(&mut mv, handles.take_output_deltas());

        // Delete matching left row (1, 10) -> right row (100, 10) becomes unmatched.
        handles
            .push_mutations(vec![
                (0, SourceMutation::MapDelete { pk: Row::new(vec![Value::Int64(1)]) }),
            ])
            .unwrap();
        dbsp.transaction().unwrap();
        apply_deltas(&mut mv, handles.take_output_deltas());
        dbsp.kill().unwrap();
        mv.into_keys().collect::<Vec<_>>()
    };

    let right_rows = run_case(JoinKind::Right);
    assert_eq!(
        right_rows,
        vec![
            Row::new(vec![Value::Null, Value::Null, Value::Int64(100), Value::Int64(10)]),
            Row::new(vec![Value::Null, Value::Null, Value::Int64(200), Value::Int64(30)]),
            Row::new(vec![Value::Null, Value::Null, Value::Int64(300), Value::Null]),
        ]
    );
    let full_rows = run_case(JoinKind::Full);
    assert_eq!(full_rows.len(), 5);
    assert!(full_rows.contains(&Row::new(vec![Value::Int64(2), Value::Int64(20), Value::Null, Value::Null])));
    assert!(full_rows.contains(&Row::new(vec![Value::Int64(3), Value::Null, Value::Null, Value::Null])));
    assert!(full_rows.contains(&Row::new(vec![Value::Null, Value::Null, Value::Int64(100), Value::Int64(10)])));
}

#[test]
fn numeric_dscale_update_join_group_distinct_semantics() {
    let num = |s: &str| Value::Numeric(PgNumeric::parse(s).unwrap());
    let src_spec = |source_id: usize, table: &str, cols: Vec<(&str, PgType)>| SourceTableSpec {
        source_id,
        schema: "public".into(),
        table: table.into(),
        columns: cols
            .into_iter()
            .map(|(n, t)| ColumnSpec {
                name: n.into(),
                pg_type: t,
            })
            .collect(),
        pk_col_indices: Some(vec![0]),
                non_null_col_indices: Vec::new(),
    };

    // 1. UPDATE 1.0 -> 1.00 must NOT cancel in OrdZSet; v / 3 updates with dscale.
    let div_plan = LogicalPlan {
        plan_version: dogpaddle_core::plan::CURRENT_PLAN_VERSION,
        sources: vec![src_spec(
            0,
            "t_num",
            vec![("id", PgType::Int8), ("v", PgType::Numeric)],
        )],
        output_columns: vec![
            ColumnSpec { name: "id".into(), pg_type: PgType::Int8 },
            ColumnSpec { name: "v".into(), pg_type: PgType::Numeric },
            ColumnSpec { name: "q".into(), pg_type: PgType::Numeric },
        ],
        root: PlanNode::Project {
            input: Box::new(PlanNode::Scan { source_id: 0 }),
            exprs: vec![
                Expr::Column(0),
                Expr::Column(1),
                Expr::Binary {
                    op: BinaryOp::Div,
                    left: Box::new(Expr::Column(1)),
                    right: Box::new(Expr::Literal(num("3"))),
                },
            ],
        },
    };
    let (mut dbsp, mut handles) =
        Runtime::init_circuit(CircuitConfig::with_workers(1), move |c| {
            Ok(build_dynamic_circuit(c, &div_plan).unwrap())
        })
        .unwrap();
    let mut mv = BTreeMap::new();
    handles
        .push_mutations(vec![(
            0,
            SourceMutation::MapInsert {
                pk: Row::new(vec![Value::Int64(1)]),
                row: Row::new(vec![Value::Int64(1), num("4000000000000")]),
            },
        )])
        .unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    let row0 = mv.keys().next().unwrap();
    assert_eq!(row0.get(2).to_pg_text().as_deref(), Some("1333333333333.3333"));

    handles
        .push_mutations(vec![(
            0,
            SourceMutation::MapUpdate {
                pk: Row::new(vec![Value::Int64(1)]),
                patch: RowPatch::new(vec![None, Some(num("4000000000000.000000"))]),
            },
        )])
        .unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(mv.len(), 1);
    let row1 = mv.keys().next().unwrap();
    assert_eq!(row1.get(1).to_pg_text().as_deref(), Some("4000000000000.000000"));
    assert_eq!(row1.get(2).to_pg_text().as_deref(), Some("1333333333333.333333"));
    dbsp.kill().unwrap();

    // 2. GROUP BY preserves single-representation dscale, allows single-row scale updates,
    //    and reports a fail-closed conflict when distinct representations collide in a group.
    let agg_plan = LogicalPlan {
        plan_version: dogpaddle_core::plan::CURRENT_PLAN_VERSION,
        sources: vec![src_spec(
            0,
            "t_grp",
            vec![("id", PgType::Int8), ("g", PgType::Numeric)],
        )],
        output_columns: vec![
            ColumnSpec { name: "g".into(), pg_type: PgType::Numeric },
            ColumnSpec { name: "cnt".into(), pg_type: PgType::Int8 },
            ColumnSpec { name: "cd".into(), pg_type: PgType::Int8 },
            ColumnSpec { name: "sd".into(), pg_type: PgType::Numeric },
            ColumnSpec { name: "ad".into(), pg_type: PgType::Numeric },
        ],
        root: PlanNode::Aggregate {
            input: Box::new(PlanNode::Scan { source_id: 0 }),
            group_by: vec![Expr::Column(1)],
            aggs: vec![
                AggSpec {
                    func: AggFunc::CountStar,
                    arg: None,
                    input_type: None,
                    output_type: PgType::Int8,
                    distinct: false,
                    filter: None,
                },
                AggSpec {
                    func: AggFunc::Count,
                    arg: Some(Expr::Column(1)),
                    input_type: Some(PgType::Numeric),
                    output_type: PgType::Int8,
                    distinct: true,
                    filter: None,
                },
                AggSpec {
                    func: AggFunc::Sum,
                    arg: Some(Expr::Column(1)),
                    input_type: Some(PgType::Numeric),
                    output_type: PgType::Numeric,
                    distinct: true,
                    filter: None,
                },
                AggSpec {
                    func: AggFunc::Avg,
                    arg: Some(Expr::Column(1)),
                    input_type: Some(PgType::Numeric),
                    output_type: PgType::Numeric,
                    distinct: true,
                    filter: None,
                },
            ],
            output_exprs: vec![
                Expr::Column(0),
                Expr::Column(1),
                Expr::Column(2),
                Expr::Column(3),
                Expr::Column(4),
            ],
            having: None,
        },
    };
    let (mut dbsp, mut handles) =
        Runtime::init_circuit(CircuitConfig::with_workers(1), move |c| {
            Ok(build_dynamic_circuit(c, &agg_plan).unwrap())
        })
        .unwrap();
    let mut mv = BTreeMap::new();
    handles
        .push_mutations(vec![
            (0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(1)]), row: Row::new(vec![Value::Int64(1), num("1.00")]) }),
            (0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(2)]), row: Row::new(vec![Value::Int64(2), num("1.00")]) }),
        ])
        .unwrap();
    handles.clear_conflict();
    dbsp.transaction().unwrap();
    assert!(handles.take_conflict().is_none());
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(mv.len(), 1);
    let r = mv.keys().next().unwrap();
    assert_eq!(r.get(0).to_pg_text().as_deref(), Some("1.00"));
    assert_eq!(r.get(1), &Value::Int64(2));
    assert_eq!(r.get(2), &Value::Int64(1));
    assert_eq!(r.get(3).to_pg_text().as_deref(), Some("1.00"));
    assert_eq!(r.get(4).to_pg_text().as_deref(), Some("1.00000000000000000000"));

    // Replacing both rows with a uniform new scale in one transaction succeeds without conflict.
    handles
        .push_mutations(vec![
            (0, SourceMutation::MapUpdate { pk: Row::new(vec![Value::Int64(1)]), patch: RowPatch::new(vec![None, Some(num("1.0000"))]) }),
            (0, SourceMutation::MapUpdate { pk: Row::new(vec![Value::Int64(2)]), patch: RowPatch::new(vec![None, Some(num("1.0000"))]) }),
        ])
        .unwrap();
    handles.clear_conflict();
    dbsp.transaction().unwrap();
    assert!(handles.take_conflict().is_none());
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(mv.keys().next().unwrap().get(0).to_pg_text().as_deref(), Some("1.0000"));

    // Coexisting 1.0 and 1.0000 in the same group triggers a fail-closed conflict.
    handles
        .push_mutations(vec![(
            0,
            SourceMutation::MapUpdate { pk: Row::new(vec![Value::Int64(2)]), patch: RowPatch::new(vec![None, Some(num("1.0"))]) },
        )])
        .unwrap();
    handles.clear_conflict();
    dbsp.transaction().unwrap();
    assert!(
        handles
            .take_conflict()
            .as_deref()
            .is_some_and(|e| e.starts_with(dogpaddle_core::types::REPR_CONFLICT_PREFIX))
    );
    dbsp.kill().unwrap();

    // 3. DISTINCT preserves exact scale for identical representations and rejects conflicts.
    let dist_plan = LogicalPlan {
        plan_version: dogpaddle_core::plan::CURRENT_PLAN_VERSION,
        sources: vec![src_spec(
            0,
            "t_dist",
            vec![("id", PgType::Int8), ("v", PgType::Numeric)],
        )],
        output_columns: vec![ColumnSpec { name: "v".into(), pg_type: PgType::Numeric }],
        root: PlanNode::Distinct {
            input: Box::new(PlanNode::Project {
                input: Box::new(PlanNode::Scan { source_id: 0 }),
                exprs: vec![Expr::Column(1)],
            }),
        },
    };
    let (mut dbsp, mut handles) =
        Runtime::init_circuit(CircuitConfig::with_workers(1), move |c| {
            Ok(build_dynamic_circuit(c, &dist_plan).unwrap())
        })
        .unwrap();
    let mut mv = BTreeMap::new();
    handles
        .push_mutations(vec![
            (0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(1)]), row: Row::new(vec![Value::Int64(1), num("1.0000")]) }),
            (0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(2)]), row: Row::new(vec![Value::Int64(2), num("1.0000")]) }),
        ])
        .unwrap();
    handles.clear_conflict();
    dbsp.transaction().unwrap();
    assert!(handles.take_conflict().is_none());
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(mv.len(), 1);
    assert_eq!(mv.keys().next().unwrap().get(0).to_pg_text().as_deref(), Some("1.0000"));
    handles
        .push_mutations(vec![(
            0,
            SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(3)]), row: Row::new(vec![Value::Int64(3), num("1.0")]) },
        )])
        .unwrap();
    handles.clear_conflict();
    dbsp.transaction().unwrap();
    assert!(
        handles
            .take_conflict()
            .as_deref()
            .is_some_and(|e| e.starts_with(dogpaddle_core::types::REPR_CONFLICT_PREFIX))
    );
    dbsp.kill().unwrap();

    // 4. JOIN matches 1.0 with 1.00 while preserving both payload dscales.
    let join_plan = LogicalPlan {
        plan_version: dogpaddle_core::plan::CURRENT_PLAN_VERSION,
        sources: vec![
            src_spec(0, "jl", vec![("id", PgType::Int8), ("k", PgType::Numeric)]),
            src_spec(1, "jr", vec![("id", PgType::Int8), ("k", PgType::Numeric)]),
        ],
        output_columns: vec![
            ColumnSpec { name: "lk".into(), pg_type: PgType::Numeric },
            ColumnSpec { name: "rk".into(), pg_type: PgType::Numeric },
        ],
        root: PlanNode::Project {
            input: Box::new(PlanNode::Join {
                kind: JoinKind::Inner,
                left: Box::new(PlanNode::Scan { source_id: 0 }),
                right: Box::new(PlanNode::Scan { source_id: 1 }),
                left_keys: vec![Expr::Column(1)],
                right_keys: vec![Expr::Column(1)],
                left_arity: 2,
                right_arity: 2,
            }),
            exprs: vec![Expr::Column(1), Expr::Column(3)],
        },
    };
    let (mut dbsp, mut handles) =
        Runtime::init_circuit(CircuitConfig::with_workers(1), move |c| {
            Ok(build_dynamic_circuit(c, &join_plan).unwrap())
        })
        .unwrap();
    let mut mv = BTreeMap::new();
    handles
        .push_mutations(vec![
            (0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(1)]), row: Row::new(vec![Value::Int64(1), num("1.0")]) }),
            (1, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(1)]), row: Row::new(vec![Value::Int64(1), num("1.000")]) }),
        ])
        .unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(mv.len(), 1);
    let r = mv.keys().next().unwrap();
    assert_eq!(r.get(0).to_pg_text().as_deref(), Some("1.0"));
    assert_eq!(r.get(1).to_pg_text().as_deref(), Some("1.000"));
    dbsp.kill().unwrap();
}

#[test]
fn numeric_extrema_tie_and_count_distinct_semantics() {
    let num = |s: &str| Value::Numeric(PgNumeric::parse(s).unwrap());
    let src_spec = |source_id: usize, table: &str, cols: Vec<(&str, PgType)>| SourceTableSpec {
        source_id,
        schema: "public".into(),
        table: table.into(),
        columns: cols
            .into_iter()
            .map(|(n, ty)| ColumnSpec { name: n.into(), pg_type: ty })
            .collect(),
        pk_col_indices: Some(vec![0]),
        non_null_col_indices: Vec::new(),
    };
    let min_plan = LogicalPlan {
        plan_version: dogpaddle_core::plan::CURRENT_PLAN_VERSION,
        sources: vec![src_spec(0, "t_min", vec![("id", PgType::Int8), ("v", PgType::Numeric)])],
        output_columns: vec![
            ColumnSpec { name: "mn".into(), pg_type: PgType::Numeric },
            ColumnSpec { name: "cd".into(), pg_type: PgType::Int8 },
        ],
        root: PlanNode::Aggregate {
            input: Box::new(PlanNode::Scan { source_id: 0 }),
            group_by: vec![],
            aggs: vec![
                AggSpec { func: AggFunc::Min, arg: Some(Expr::Column(1)), input_type: Some(PgType::Numeric), output_type: PgType::Numeric, distinct: false, filter: None },
                AggSpec { func: AggFunc::Count, arg: Some(Expr::Column(1)), input_type: Some(PgType::Numeric), output_type: PgType::Int8, distinct: true, filter: None },
            ],
            output_exprs: vec![Expr::Column(0), Expr::Column(1)],
            having: None,
        },
    };
    let (mut dbsp, mut handles) =
        Runtime::init_circuit(CircuitConfig::with_workers(1), move |c| {
            Ok(build_dynamic_circuit(c, &min_plan).unwrap())
        })
        .unwrap();
    let mut mv = BTreeMap::new();
    handles
        .push_mutations(vec![
            (0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(1)]), row: Row::new(vec![Value::Int64(1), num("0.50")]) }),
            (0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(2)]), row: Row::new(vec![Value::Int64(2), num("1.0")]) }),
            (0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(3)]), row: Row::new(vec![Value::Int64(3), num("1.00")]) }),
        ])
        .unwrap();
    handles.clear_conflict();
    dbsp.transaction().unwrap();
    assert!(handles.take_conflict().is_none());
    apply_deltas(&mut mv, handles.take_output_deltas());
    let r = mv.keys().next().unwrap();
    assert_eq!(r.get(0).to_pg_text().as_deref(), Some("0.50"));
    assert_eq!(r.get(1), &Value::Int64(2));
    handles
        .push_mutations(vec![(0, SourceMutation::MapDelete { pk: Row::new(vec![Value::Int64(1)]) })])
        .unwrap();
    handles.clear_conflict();
    dbsp.transaction().unwrap();
    assert!(
        handles
            .take_conflict()
            .as_deref()
            .is_some_and(|e| e.starts_with(dogpaddle_core::types::REPR_CONFLICT_PREFIX))
    );
    dbsp.kill().unwrap();
}

#[test]
fn filter_bool_aggs_and_topk_semantics() {
    use dogpaddle_core::plan::SortKeySpec;

    let src = |source_id: usize, table: &str, cols: Vec<(&str, PgType)>, pk: Option<Vec<usize>>| {
        SourceTableSpec {
            source_id,
            schema: "public".into(),
            table: table.into(),
            columns: cols
                .into_iter()
                .map(|(n, t)| ColumnSpec {
                    name: n.into(),
                    pg_type: t,
                })
                .collect(),
            pk_col_indices: pk,
                non_null_col_indices: Vec::new(),
        }
    };

    // 1. FILTER short-circuit + BOOL_OR / BOOL_AND + retractions.
    let agg_plan = LogicalPlan {
        plan_version: dogpaddle_core::plan::CURRENT_PLAN_VERSION,
        sources: vec![src(
            0,
            "t_filt",
            vec![
                ("id", PgType::Int8),
                ("g", PgType::Text),
                ("x", PgType::Int4),
                ("b", PgType::Bool),
            ],
            Some(vec![0]),
        )],
        output_columns: vec![
            ColumnSpec { name: "g".into(), pg_type: PgType::Text },
            ColumnSpec { name: "fcnt".into(), pg_type: PgType::Int8 },
            ColumnSpec { name: "fsum".into(), pg_type: PgType::Int8 },
            ColumnSpec { name: "bor".into(), pg_type: PgType::Bool },
            ColumnSpec { name: "band".into(), pg_type: PgType::Bool },
        ],
        root: PlanNode::Aggregate {
            input: Box::new(PlanNode::Scan { source_id: 0 }),
            group_by: vec![Expr::Column(1)],
            aggs: vec![
                AggSpec {
                    func: AggFunc::CountStar,
                    arg: None,
                    input_type: None,
                    output_type: PgType::Int8,
                    distinct: false,
                    filter: Some(Expr::Binary {
                        op: BinaryOp::Neq,
                        left: Box::new(Expr::Column(2)),
                        right: Box::new(Expr::Literal(Value::Int32(0))),
                    }),
                },
                AggSpec {
                    func: AggFunc::Sum,
                    // Would panic with division by zero if FILTER didn't short-circuit!
                    arg: Some(Expr::Binary {
                        op: BinaryOp::Div,
                        left: Box::new(Expr::Literal(Value::Int32(100))),
                        right: Box::new(Expr::Column(2)),
                    }),
                    input_type: Some(PgType::Int4),
                    output_type: PgType::Int8,
                    distinct: false,
                    filter: Some(Expr::Binary {
                        op: BinaryOp::Neq,
                        left: Box::new(Expr::Column(2)),
                        right: Box::new(Expr::Literal(Value::Int32(0))),
                    }),
                },
                AggSpec {
                    func: AggFunc::BoolOr,
                    arg: Some(Expr::Column(3)),
                    input_type: Some(PgType::Bool),
                    output_type: PgType::Bool,
                    distinct: false,
                    filter: None,
                },
                AggSpec {
                    func: AggFunc::BoolAnd,
                    arg: Some(Expr::Column(3)),
                    input_type: Some(PgType::Bool),
                    output_type: PgType::Bool,
                    distinct: false,
                    filter: None,
                },
            ],
            output_exprs: vec![
                Expr::Column(0),
                Expr::Column(1),
                Expr::Column(2),
                Expr::Column(3),
                Expr::Column(4),
            ],
            having: None,
        },
    };
    let (mut dbsp, mut handles) =
        Runtime::init_circuit(CircuitConfig::with_workers(1), move |c| {
            Ok(build_dynamic_circuit(c, &agg_plan).unwrap())
        })
        .unwrap();
    let mut mv = BTreeMap::new();
    handles
        .push_mutations(vec![
            (0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(1)]), row: Row::new(vec![Value::Int64(1), Value::Text("a".into()), Value::Int32(0), Value::Null]) }),
            (0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(2)]), row: Row::new(vec![Value::Int64(2), Value::Text("a".into()), Value::Int32(4), Value::Bool(true)]) }),
            (0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(3)]), row: Row::new(vec![Value::Int64(3), Value::Text("a".into()), Value::Int32(5), Value::Bool(false)]) }),
            (0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(4)]), row: Row::new(vec![Value::Int64(4), Value::Text("b".into()), Value::Int32(0), Value::Null]) }),
        ])
        .unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    let rows: Vec<_> = mv.keys().cloned().collect();
    assert_eq!(
        rows,
        vec![
            Row::new(vec![Value::Text("a".into()), Value::Int64(2), Value::Int64(45), Value::Bool(true), Value::Bool(false)]),
            Row::new(vec![Value::Text("b".into()), Value::Int64(0), Value::Null, Value::Null, Value::Null]),
        ]
    );
    handles.push_mutations(vec![(0, SourceMutation::MapDelete { pk: Row::new(vec![Value::Int64(3)]) })]).unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(
        mv.keys().next().unwrap(),
        &Row::new(vec![Value::Text("a".into()), Value::Int64(1), Value::Int64(25), Value::Bool(true), Value::Bool(true)])
    );
    dbsp.kill().unwrap();

    // 2. Bag TopK with duplicate multiplicities (offset=1, limit=2) and retraction.
    let bag_topk_plan = LogicalPlan {
        plan_version: dogpaddle_core::plan::CURRENT_PLAN_VERSION,
        sources: vec![src(
            0,
            "t_bag",
            vec![("tag", PgType::Text), ("score", PgType::Int4)],
            None,
        )],
        output_columns: vec![
            ColumnSpec { name: "tag".into(), pg_type: PgType::Text },
            ColumnSpec { name: "score".into(), pg_type: PgType::Int4 },
        ],
        root: PlanNode::TopK {
            input: Box::new(PlanNode::Scan { source_id: 0 }),
            partition_by: Vec::new(),
            order_by: vec![
                SortKeySpec { expr: Expr::Column(1), desc: true, nulls_first: false },
                SortKeySpec { expr: Expr::Column(0), desc: false, nulls_first: false },
            ],
            limit: 2,
            offset: 1,
            emit_rank: false,
        },
    };
    let (mut dbsp, mut handles) =
        Runtime::init_circuit(CircuitConfig::with_workers(1), move |c| {
            Ok(build_dynamic_circuit(c, &bag_topk_plan).unwrap())
        })
        .unwrap();
    let mut mv = BTreeMap::new();
    let mk_bag = |t: &str, s: i32, w: i64| {
        (0, SourceMutation::BagDelta { row: Row::new(vec![Value::Text(t.into()), Value::Int32(s)]), weight: w })
    };
    handles
        .push_mutations(vec![
            mk_bag("a", 100, 2),
            mk_bag("b", 90, 2),
            mk_bag("c", 80, 1),
        ])
        .unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(mv.get(&Row::new(vec![Value::Text("a".into()), Value::Int32(100)])), Some(&1));
    assert_eq!(mv.get(&Row::new(vec![Value::Text("b".into()), Value::Int32(90)])), Some(&1));
    assert_eq!(mv.values().sum::<i64>(), 2);

    handles.push_mutations(vec![mk_bag("a", 100, -1)]).unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(mv.get(&Row::new(vec![Value::Text("b".into()), Value::Int32(90)])), Some(&2));
    assert_eq!(mv.len(), 1);
    dbsp.kill().unwrap();
}

#[test]
fn partitioned_topk_emit_rank_and_mutations() {
    use dogpaddle_core::plan::SortKeySpec;
    use dogpaddle_core::types::PgNumeric;

    let src = |source_id: usize, table: &str, cols: Vec<(&str, PgType)>, pk: Option<Vec<usize>>| {
        SourceTableSpec {
            source_id,
            schema: "public".into(),
            table: table.into(),
            columns: cols
                .into_iter()
                .map(|(n, t)| ColumnSpec { name: n.into(), pg_type: t })
                .collect(),
            pk_col_indices: pk,
                non_null_col_indices: Vec::new(),
        }
    };

    let plan = LogicalPlan::new(
        vec![src(
            0,
            "ev",
            vec![
                ("id", PgType::Int8),
                ("grp", PgType::Numeric),
                ("score", PgType::Int4),
            ],
            Some(vec![0]),
        )],
        vec![
            ColumnSpec { name: "id".into(), pg_type: PgType::Int8 },
            ColumnSpec { name: "grp".into(), pg_type: PgType::Numeric },
            ColumnSpec { name: "score".into(), pg_type: PgType::Int4 },
            ColumnSpec { name: "rn".into(), pg_type: PgType::Int8 },
        ],
        PlanNode::TopK {
            input: Box::new(PlanNode::Scan { source_id: 0 }),
            partition_by: vec![Expr::Column(1)],
            order_by: vec![
                SortKeySpec { expr: Expr::Column(2), desc: true, nulls_first: false },
                SortKeySpec { expr: Expr::Column(0), desc: false, nulls_first: false },
            ],
            limit: 2,
            offset: 1,
            emit_rank: true,
        },
    );
    let (mut dbsp, mut handles) =
        Runtime::init_circuit(CircuitConfig::with_workers(1), move |c| {
            Ok(build_dynamic_circuit(c, &plan).unwrap())
        })
        .unwrap();
    let num = |s: &str| Value::Numeric(PgNumeric::parse(s).unwrap());
    let ins = |id: i64, g: Option<&str>, s: i32| {
        let gv = g.map(num).unwrap_or(Value::Null);
        (0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(id)]), row: Row::new(vec![Value::Int64(id), gv, Value::Int32(s)]) })
    };
    let mut mv = BTreeMap::new();
    handles
        .push_mutations(vec![
            // Numeric 1.0 and 1.00 collapse into the same partition.
            ins(1, Some("1.0"), 10),
            ins(2, Some("1.00"), 30),
            ins(3, Some("1.0"), 20),
            ins(4, Some("1.00"), 5),
            // NULL partition
            ins(10, None, 100),
            ins(11, None, 90),
            ins(12, None, 80),
        ])
        .unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(mv.len(), 4);
    assert_eq!(mv.get(&Row::new(vec![Value::Int64(3), num("1.0"), Value::Int32(20), Value::Int64(2)])), Some(&1));
    assert_eq!(mv.get(&Row::new(vec![Value::Int64(1), num("1.0"), Value::Int32(10), Value::Int64(3)])), Some(&1));
    assert_eq!(mv.get(&Row::new(vec![Value::Int64(11), Value::Null, Value::Int32(90), Value::Int64(2)])), Some(&1));
    assert_eq!(mv.get(&Row::new(vec![Value::Int64(12), Value::Null, Value::Int32(80), Value::Int64(3)])), Some(&1));

    // Move id=4 from partition 1.0 to NULL with top score 200; delete id=3 from 1.0.
    handles
        .push_mutations(vec![
            (0, SourceMutation::MapUpdate {
                pk: Row::new(vec![Value::Int64(4)]),
                patch: dogpaddle_core::types::RowPatch::new(vec![None, Some(Value::Null), Some(Value::Int32(200))]),
            }),
            (0, SourceMutation::MapDelete { pk: Row::new(vec![Value::Int64(3)]) }),
        ])
        .unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(mv.len(), 3);
    assert_eq!(mv.get(&Row::new(vec![Value::Int64(1), num("1.0"), Value::Int32(10), Value::Int64(2)])), Some(&1));
    assert_eq!(mv.get(&Row::new(vec![Value::Int64(10), Value::Null, Value::Int32(100), Value::Int64(2)])), Some(&1));
    assert_eq!(mv.get(&Row::new(vec![Value::Int64(11), Value::Null, Value::Int32(90), Value::Int64(3)])), Some(&1));

    // Empty the entire NULL partition (zero leaked rows).
    handles
        .push_mutations(vec![
            (0, SourceMutation::MapDelete { pk: Row::new(vec![Value::Int64(4)]) }),
            (0, SourceMutation::MapDelete { pk: Row::new(vec![Value::Int64(10)]) }),
            (0, SourceMutation::MapDelete { pk: Row::new(vec![Value::Int64(11)]) }),
            (0, SourceMutation::MapDelete { pk: Row::new(vec![Value::Int64(12)]) }),
        ])
        .unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(mv.len(), 1);
    assert_eq!(mv.get(&Row::new(vec![Value::Int64(1), num("1.0"), Value::Int32(10), Value::Int64(2)])), Some(&1));
    dbsp.kill().unwrap();

    // Non-PK bag input with duplicate rows + emit_rank = true.
    let bag_plan = LogicalPlan::new(
        vec![src(0, "bag_ev", vec![("g", PgType::Text), ("s", PgType::Int4)], None)],
        vec![
            ColumnSpec { name: "g".into(), pg_type: PgType::Text },
            ColumnSpec { name: "s".into(), pg_type: PgType::Int4 },
            ColumnSpec { name: "rn".into(), pg_type: PgType::Int8 },
        ],
        PlanNode::TopK {
            input: Box::new(PlanNode::Scan { source_id: 0 }),
            partition_by: vec![Expr::Column(0)],
            order_by: vec![SortKeySpec { expr: Expr::Column(1), desc: true, nulls_first: false }],
            limit: 2,
            offset: 0,
            emit_rank: true,
        },
    );
    let (mut dbsp, mut handles) =
        Runtime::init_circuit(CircuitConfig::with_workers(1), move |c| {
            Ok(build_dynamic_circuit(c, &bag_plan).unwrap())
        })
        .unwrap();
    let mut mv = BTreeMap::new();
    handles
        .push_mutations(vec![
            (0, SourceMutation::BagDelta { row: Row::new(vec![Value::Text("x".into()), Value::Int32(50)]), weight: 2 }),
            (0, SourceMutation::BagDelta { row: Row::new(vec![Value::Text("x".into()), Value::Int32(40)]), weight: 1 }),
        ])
        .unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(mv.get(&Row::new(vec![Value::Text("x".into()), Value::Int32(50), Value::Int64(1)])), Some(&1));
    assert_eq!(mv.get(&Row::new(vec![Value::Text("x".into()), Value::Int32(50), Value::Int64(2)])), Some(&1));
    assert_eq!(mv.len(), 2);
    dbsp.kill().unwrap();
}

#[test]
fn jsonb_grouping_join_and_scale_semantics() {
    use dogpaddle_core::types::PgJsonb;

    let plan = LogicalPlan::new(
        vec![SourceTableSpec {
            source_id: 0,
            schema: "public".into(),
            table: "jb_src".into(),
            columns: vec![
                ColumnSpec { name: "id".into(), pg_type: PgType::Int8 },
                ColumnSpec { name: "k".into(), pg_type: PgType::Jsonb },
            ],
            pk_col_indices: Some(vec![0]),
                non_null_col_indices: Vec::new(),
        }],
        vec![
            ColumnSpec { name: "k".into(), pg_type: PgType::Jsonb },
            ColumnSpec { name: "cnt".into(), pg_type: PgType::Int8 },
        ],
        PlanNode::Aggregate {
            input: Box::new(PlanNode::Scan { source_id: 0 }),
            group_by: vec![Expr::Column(1)],
            aggs: vec![AggSpec {
                func: AggFunc::CountStar,
                arg: None,
                input_type: None,
                output_type: PgType::Int8,
                distinct: false,
                filter: None,
            }],
            output_exprs: vec![Expr::Column(0), Expr::Column(1)],
            having: None,
        },
    );
    let (mut dbsp, mut handles) =
        Runtime::init_circuit(CircuitConfig::with_workers(1), move |c| {
            Ok(build_dynamic_circuit(c, &plan).unwrap())
        })
        .unwrap();
    let jb = |s: &str| Value::Jsonb(PgJsonb::parse(s).unwrap());
    let mut mv = BTreeMap::new();
    handles
        .push_mutations(vec![
            (0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(1)]), row: Row::new(vec![Value::Int64(1), jb(r#"{"amount": 100000000000000000.00}"#)]) }),
            (0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(2)]), row: Row::new(vec![Value::Int64(2), jb(r#"{"amount": 100000000000000000.00}"#)]) }),
            (0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(3)]), row: Row::new(vec![Value::Int64(3), jb(r#"{"n": 2}"#)]) }),
        ])
        .unwrap();
    handles.clear_conflict();
    dbsp.transaction().unwrap();
    assert!(handles.take_conflict().is_none());
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(mv.len(), 2);
    assert_eq!(mv.get(&Row::new(vec![jb(r#"{"amount": 100000000000000000.00}"#), Value::Int64(2)])), Some(&1));
    assert_eq!(mv.get(&Row::new(vec![jb(r#"{"n": 2}"#), Value::Int64(1)])), Some(&1));

    // Inserting a numerically equal JSONB with a different embedded scale fails closed.
    handles
        .push_mutations(vec![
            (0, SourceMutation::MapInsert { pk: Row::new(vec![Value::Int64(4)]), row: Row::new(vec![Value::Int64(4), jb(r#"{"amount": 100000000000000000}"#)]) }),
        ])
        .unwrap();
    handles.clear_conflict();
    dbsp.transaction().unwrap();
    assert!(
        handles
            .take_conflict()
            .as_deref()
            .is_some_and(|e| e.starts_with(dogpaddle_core::types::REPR_CONFLICT_PREFIX))
    );
    dbsp.kill().unwrap();
}

#[test]
fn window_lag_lead_running_and_sliding_frames() {
    use dogpaddle_core::plan::{
        SortKeySpec, WindowFrame, WindowFrameBound, WindowFrameMode, WindowFuncSpec,
    };

    let sources = vec![SourceTableSpec {
        source_id: 0,
        schema: "public".into(),
        table: "w_ev".into(),
        columns: vec![
            ColumnSpec { name: "id".into(), pg_type: PgType::Int8 },
            ColumnSpec { name: "grp".into(), pg_type: PgType::Text },
            ColumnSpec { name: "ord".into(), pg_type: PgType::Int4 },
            ColumnSpec { name: "val".into(), pg_type: PgType::Int4 },
        ],
        pk_col_indices: Some(vec![0]),
                non_null_col_indices: Vec::new(),
    }];
    let ord_spec = vec![SortKeySpec { expr: Expr::Column(2), desc: false, nulls_first: false }];
    let sum_spec = AggSpec {
        func: AggFunc::Sum,
        arg: Some(Expr::Column(3)),
        input_type: Some(PgType::Int4),
        output_type: PgType::Int8,
        distinct: false,
        filter: None,
    };
    let cnt_spec = AggSpec {
        func: AggFunc::CountStar,
        arg: None,
        input_type: None,
        output_type: PgType::Int8,
        distinct: false,
        filter: None,
    };
    // Stack RANGE running sum/rank/lag/lead + ROWS sliding [1 PRECEDING, 1 FOLLOWING] + empty [2 PRECEDING, 1 PRECEDING].
    let range_win = PlanNode::Window {
        input: Box::new(PlanNode::Scan { source_id: 0 }),
        partition_by: vec![Expr::Column(1)],
        order_by: ord_spec.clone(),
        frame: WindowFrame {
            mode: WindowFrameMode::Range,
            start: WindowFrameBound::UnboundedPreceding,
            end: WindowFrameBound::CurrentRow,
        },
        funcs: vec![
            WindowFuncSpec::Rank,
            WindowFuncSpec::DenseRank,
            WindowFuncSpec::Lag {
                expr: Expr::Column(3),
                offset: Some(Expr::Literal(Value::Int32(1))),
                default: Some(Expr::Literal(Value::Int32(-1))),
            },
            WindowFuncSpec::Lead {
                expr: Expr::Column(3),
                offset: Some(Expr::Literal(Value::Int32(1))),
                default: Some(Expr::Literal(Value::Int32(0))),
            },
            WindowFuncSpec::Agg(sum_spec.clone()),
        ],
    };
    let slide_win = PlanNode::Window {
        input: Box::new(range_win),
        partition_by: vec![Expr::Column(1)],
        order_by: ord_spec.clone(),
        frame: WindowFrame {
            mode: WindowFrameMode::Rows,
            start: WindowFrameBound::Preceding(1),
            end: WindowFrameBound::Following(1),
        },
        funcs: vec![WindowFuncSpec::Agg(sum_spec.clone())],
    };
    let empty_frame_win = PlanNode::Window {
        input: Box::new(slide_win),
        partition_by: vec![Expr::Column(1)],
        order_by: ord_spec,
        frame: WindowFrame {
            mode: WindowFrameMode::Rows,
            start: WindowFrameBound::Preceding(2),
            end: WindowFrameBound::Preceding(1),
        },
        funcs: vec![WindowFuncSpec::Agg(cnt_spec), WindowFuncSpec::Agg(sum_spec)],
    };
    let plan = LogicalPlan::new(sources, Vec::new(), empty_frame_win);
    let (mut dbsp, mut handles) =
        Runtime::init_circuit(CircuitConfig::with_workers(1), move |c| {
            Ok(build_dynamic_circuit(c, &plan).unwrap())
        })
        .unwrap();
    let ins = |id: i64, g: &str, o: i32, v: i32| {
        (0, SourceMutation::MapInsert {
            pk: Row::new(vec![Value::Int64(id)]),
            row: Row::new(vec![Value::Int64(id), Value::Text(g.into()), Value::Int32(o), Value::Int32(v)]),
        })
    };
    let mut mv = BTreeMap::new();
    handles
        .push_mutations(vec![
            ins(1, "a", 1, 10),
            ins(2, "a", 2, 20),
            ins(3, "a", 2, 30), // peer with id=2 -> RANGE running sum for both = 60
            ins(4, "a", 3, 40),
        ])
        .unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(mv.len(), 4);
    let by_id = |mv: &BTreeMap<Row, i64>, id: i64| -> Vec<Value> {
        mv.keys().find(|r| r.get(0) == &Value::Int64(id)).unwrap().0.clone()
    };
    // id=1: rank=1, dense=1, lag=-1, lead=20, range_sum=10, slide=10+20=30, prev2_cnt=0, prev2_sum=NULL
    assert_eq!(&by_id(&mv, 1)[4..], &[
        Value::Int64(1), Value::Int64(1), Value::Int32(-1), Value::Int32(20),
        Value::Int64(10), Value::Int64(30), Value::Int64(0), Value::Null,
    ]);
    // id=2: rank=2, dense=2, lag=10, lead=30, range_sum=60, slide=10+20+30=60, prev2_cnt=1, prev2_sum=10
    assert_eq!(&by_id(&mv, 2)[4..], &[
        Value::Int64(2), Value::Int64(2), Value::Int32(10), Value::Int32(30),
        Value::Int64(60), Value::Int64(60), Value::Int64(1), Value::Int64(10),
    ]);
    // id=3: rank=2, dense=2, lag=20, lead=40, range_sum=60, slide=20+30+40=90, prev2_cnt=2, prev2_sum=30
    assert_eq!(&by_id(&mv, 3)[4..], &[
        Value::Int64(2), Value::Int64(2), Value::Int32(20), Value::Int32(40),
        Value::Int64(60), Value::Int64(90), Value::Int64(2), Value::Int64(30),
    ]);
    // id=4: rank=4, dense=3, lag=30, lead=0, range_sum=100, slide=30+40=70, prev2_cnt=2, prev2_sum=50
    assert_eq!(&by_id(&mv, 4)[4..], &[
        Value::Int64(4), Value::Int64(3), Value::Int32(30), Value::Int32(0),
        Value::Int64(100), Value::Int64(70), Value::Int64(2), Value::Int64(50),
    ]);

    // Move id=3 to partition "b" and delete id=1.
    handles
        .push_mutations(vec![
            (0, SourceMutation::MapUpdate {
                pk: Row::new(vec![Value::Int64(3)]),
                patch: dogpaddle_core::types::RowPatch::new(vec![None, Some(Value::Text("b".into())), None, None]),
            }),
            (0, SourceMutation::MapDelete { pk: Row::new(vec![Value::Int64(1)]) }),
        ])
        .unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(mv.len(), 3);
    assert_eq!(&by_id(&mv, 2)[4..], &[
        Value::Int64(1), Value::Int64(1), Value::Int32(-1), Value::Int32(40),
        Value::Int64(20), Value::Int64(60), Value::Int64(0), Value::Null,
    ]);
    assert_eq!(&by_id(&mv, 3)[4..], &[
        Value::Int64(1), Value::Int64(1), Value::Int32(-1), Value::Int32(0),
        Value::Int64(30), Value::Int64(30), Value::Int64(0), Value::Null,
    ]);
    dbsp.kill().unwrap();
}

#[test]
fn window_first_and_last_value_frames() {
    use dogpaddle_core::plan::{
        SortKeySpec, WindowFrame, WindowFrameBound, WindowFrameMode, WindowFuncSpec,
    };
    let sources = vec![SourceTableSpec {
        source_id: 0,
        schema: "public".into(),
        table: "fv".into(),
        columns: vec![
            ColumnSpec { name: "id".into(), pg_type: PgType::Int8 },
            ColumnSpec { name: "g".into(), pg_type: PgType::Text },
            ColumnSpec { name: "o".into(), pg_type: PgType::Int4 },
            ColumnSpec { name: "v".into(), pg_type: PgType::Int4 },
        ],
        pk_col_indices: Some(vec![0]),
                non_null_col_indices: Vec::new(),
    }];
    let ord = vec![SortKeySpec { expr: Expr::Column(2), desc: false, nulls_first: false }];
    let fv = WindowFuncSpec::FirstValue { expr: Expr::Column(3) };
    let lv = WindowFuncSpec::LastValue { expr: Expr::Column(3) };
    let mk_win = |input, mode, start, end, funcs| PlanNode::Window {
        input: Box::new(input),
        partition_by: vec![Expr::Column(1)],
        order_by: ord.clone(),
        frame: WindowFrame { mode, start, end },
        funcs,
    };
    let w1 = mk_win(
        PlanNode::Scan { source_id: 0 },
        WindowFrameMode::Range,
        WindowFrameBound::UnboundedPreceding,
        WindowFrameBound::CurrentRow,
        vec![fv.clone(), lv.clone()],
    );
    let w2 = mk_win(
        w1,
        WindowFrameMode::Rows,
        WindowFrameBound::UnboundedPreceding,
        WindowFrameBound::UnboundedFollowing,
        vec![lv.clone()],
    );
    let w3 = mk_win(
        w2,
        WindowFrameMode::Rows,
        WindowFrameBound::Preceding(2),
        WindowFrameBound::Preceding(1),
        vec![fv, lv],
    );
    let plan = LogicalPlan::new(sources, Vec::new(), w3);
    let (mut dbsp, mut handles) =
        Runtime::init_circuit(CircuitConfig::with_workers(1), move |c| {
            Ok(build_dynamic_circuit(c, &plan).unwrap())
        })
        .unwrap();
    let ins = |id: i64, g: &str, o: i32, v: i32| {
        (0, SourceMutation::MapInsert {
            pk: Row::new(vec![Value::Int64(id)]),
            row: Row::new(vec![Value::Int64(id), Value::Text(g.into()), Value::Int32(o), Value::Int32(v)]),
        })
    };
    let mut mv = BTreeMap::new();
    handles.push_mutations(vec![ins(1, "a", 1, 10), ins(2, "a", 2, 20), ins(3, "a", 2, 30)]).unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    let by_id = |mv: &BTreeMap<Row, i64>, id: i64| mv.keys().find(|r| r.get(0) == &Value::Int64(id)).unwrap().0.clone();
    // Columns 4..9: rng_fv, rng_lv, full_lv, prev2_fv, prev2_lv
    assert_eq!(&by_id(&mv, 1)[4..], &[Value::Int32(10), Value::Int32(10), Value::Int32(30), Value::Null, Value::Null]);
    assert_eq!(&by_id(&mv, 2)[4..], &[Value::Int32(10), Value::Int32(30), Value::Int32(30), Value::Int32(10), Value::Int32(10)]);
    assert_eq!(&by_id(&mv, 3)[4..], &[Value::Int32(10), Value::Int32(30), Value::Int32(30), Value::Int32(10), Value::Int32(20)]);

    // Update id=1 value and delete id=3; verify incremental recomputation.
    handles.push_mutations(vec![
        (0, SourceMutation::MapUpdate {
            pk: Row::new(vec![Value::Int64(1)]),
            patch: dogpaddle_core::types::RowPatch::new(vec![None, None, None, Some(Value::Int32(99))]),
        }),
        (0, SourceMutation::MapDelete { pk: Row::new(vec![Value::Int64(3)]) }),
    ]).unwrap();
    dbsp.transaction().unwrap();
    apply_deltas(&mut mv, handles.take_output_deltas());
    assert_eq!(&by_id(&mv, 1)[4..], &[Value::Int32(99), Value::Int32(99), Value::Int32(20), Value::Null, Value::Null]);
    assert_eq!(&by_id(&mv, 2)[4..], &[Value::Int32(99), Value::Int32(20), Value::Int32(20), Value::Int32(99), Value::Int32(99)]);
    dbsp.kill().unwrap();
}
