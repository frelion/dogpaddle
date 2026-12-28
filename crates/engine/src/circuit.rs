//! Phase 1 hardcoded MVP DBSP circuit:
//!
//! ```sql
//! SELECT
//!     c.id          AS customer_id,
//!     c.name        AS customer_name,
//!     c.tier        AS customer_tier,
//!     COUNT(*)      AS order_count,
//!     COUNT(o.amount) AS non_null_amount_count,
//!     SUM(o.amount) AS total_amount
//! FROM customers c
//! INNER JOIN orders o ON c.id = o.customer_id
//! WHERE o.status = 'paid'
//! GROUP BY c.id, c.name, c.tier
//! ```
//!
//! Both source tables use `dbsp::add_input_map` keyed by their primary key so
//! default `REPLICA IDENTITY` and unchanged TOAST columns (`'u'`) work without
//! requiring `REPLICA IDENTITY FULL`.

use std::ops::{Add, AddAssign, Neg};

use dbsp::algebra::{AddAssignByRef, AddByRef, HasZero, MulByRef, NegByRef};
use dbsp::operator::Update;
use dbsp::typed_batch::SpineSnapshot;
use dbsp::utils::Tup2;
use dbsp::{IndexedZSetReader, MapHandle, OrdZSet, OutputHandle, RootCircuit, ZWeight};
use rkyv::{Archive, Deserialize, Serialize};
use size_of::SizeOf;

use crate::value::{PgNumeric, Row, RowPatch, Value};

/// Source table identifier for the Phase 1 hardcoded MVP query.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MvpTable {
    /// Columns: `(id: int8 [PK], name: text, tier: text)`
    Customers,
    /// Columns: `(id: int8 [PK], customer_id: int8, status: text, amount: numeric)`
    Orders,
}

/// Primary-key-addressed source table mutation fed into `dbsp::add_input_map`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableMutation {
    /// Insert or overwrite a full row by primary key.
    Insert { pk: Row, row: Row },
    /// Partial/full update with unchanged primary key (preserves `'u'` TOAST).
    Update { pk: Row, patch: RowPatch },
    /// Primary-key-changing update (deletes `old_pk`, inserts full `row` at `new_pk`).
    ReplaceKey { old_pk: Row, new_pk: Row, row: Row },
    /// Delete row by primary key.
    Delete { pk: Row },
}

/// Exact abelian-group linear accumulator for `COUNT(*)`, `COUNT(amount)`, and
/// `SUM(amount)` over arbitrary-precision [`PgNumeric`].
#[derive(
    Clone,
    Default,
    Debug,
    Eq,
    PartialEq,
    Ord,
    PartialOrd,
    Hash,
    SizeOf,
    Archive,
    Serialize,
    Deserialize,
    feldera_macros::IsNone,
    feldera_macros::OrdRepr,
)]
#[archive_attr(derive(Ord, Eq, PartialEq, PartialOrd))]
pub struct MvpAggAccum {
    pub order_count: i64,
    pub non_null_amount_count: i64,
    pub amount_sum: PgNumeric,
}

impl HasZero for MvpAggAccum {
    fn zero() -> Self {
        Self::default()
    }

    fn is_zero(&self) -> bool {
        self.order_count == 0 && self.non_null_amount_count == 0 && self.amount_sum.is_zero()
    }
}

impl Add for MvpAggAccum {
    type Output = Self;

    fn add(self, rhs: Self) -> Self::Output {
        self.add_by_ref(&rhs)
    }
}

impl AddAssign for MvpAggAccum {
    fn add_assign(&mut self, rhs: Self) {
        self.add_assign_by_ref(&rhs);
    }
}

impl AddByRef for MvpAggAccum {
    fn add_by_ref(&self, other: &Self) -> Self {
        Self {
            order_count: self.order_count + other.order_count,
            non_null_amount_count: self.non_null_amount_count + other.non_null_amount_count,
            amount_sum: self.amount_sum.checked_add(&other.amount_sum),
        }
    }
}

impl AddAssignByRef for MvpAggAccum {
    fn add_assign_by_ref(&mut self, other: &Self) {
        self.order_count += other.order_count;
        self.non_null_amount_count += other.non_null_amount_count;
        self.amount_sum = self.amount_sum.checked_add(&other.amount_sum);
    }
}

impl Neg for MvpAggAccum {
    type Output = Self;

    fn neg(self) -> Self::Output {
        self.neg_by_ref()
    }
}

impl NegByRef for MvpAggAccum {
    fn neg_by_ref(&self) -> Self {
        Self {
            order_count: -self.order_count,
            non_null_amount_count: -self.non_null_amount_count,
            amount_sum: self.amount_sum.negate(),
        }
    }
}

impl MulByRef<ZWeight> for MvpAggAccum {
    type Output = Self;

    fn mul_by_ref(&self, weight: &ZWeight) -> Self::Output {
        Self {
            order_count: self.order_count * *weight,
            non_null_amount_count: self.non_null_amount_count * *weight,
            amount_sum: self.amount_sum.mul_i64(*weight),
        }
    }
}

/// Input and output handles for the Phase 1 hardcoded MVP DBSP circuit.
pub struct MvpCircuitHandles {
    customers: MapHandle<Row, Row, RowPatch>,
    orders: MapHandle<Row, Row, RowPatch>,
    output: OutputHandle<SpineSnapshot<OrdZSet<Row>>>,
}

impl MvpCircuitHandles {
    /// Push a sequence of table mutations into the DBSP input maps.
    pub fn push_mutations(&mut self, mutations: Vec<(MvpTable, TableMutation)>) {
        let mut cust_batch = Vec::new();
        let mut ord_batch = Vec::new();

        for (table, mutation) in mutations {
            let target = match table {
                MvpTable::Customers => &mut cust_batch,
                MvpTable::Orders => &mut ord_batch,
            };
            match mutation {
                TableMutation::Insert { pk, row } => {
                    target.push(Tup2(pk, Update::Insert(row)));
                }
                TableMutation::Update { pk, patch } => {
                    target.push(Tup2(pk, Update::Update(patch)));
                }
                TableMutation::ReplaceKey {
                    old_pk,
                    new_pk,
                    row,
                } => {
                    target.push(Tup2(old_pk, Update::Delete));
                    target.push(Tup2(new_pk, Update::Insert(row)));
                }
                TableMutation::Delete { pk } => {
                    target.push(Tup2(pk, Update::Delete));
                }
            }
        }

        if !cust_batch.is_empty() {
            self.customers.append(&mut cust_batch);
        }
        if !ord_batch.is_empty() {
            self.orders.append(&mut ord_batch);
        }
    }

    /// Drain and consolidate the output Z-set deltas produced by the last DBSP
    /// transaction step.
    pub fn take_output_deltas(&self) -> Vec<(Row, i64)> {
        let snapshot =
            SpineSnapshot::<OrdZSet<Row>>::concat(&self.output.take_from_all()).consolidate();
        snapshot.iter().map(|(row, (), w)| (row, w)).collect()
    }
}

/// Construct the Phase 1 hardcoded MVP circuit inside a `dbsp::RootCircuit`.
pub fn build_mvp_circuit(circuit: &mut RootCircuit) -> MvpCircuitHandles {
    let (customers_stream, customers_handle) =
        circuit.add_input_map::<Row, Row, RowPatch, _>(|row, patch| patch.apply_to(row));

    let (orders_stream, orders_handle) =
        circuit.add_input_map::<Row, Row, RowPatch, _>(|row, patch| patch.apply_to(row));

    // Re-index customers by non-NULL `c.id`.
    let customers_by_id = customers_stream.flat_map_index(|(_pk, row)| {
        let id = row.get(0);
        if id.is_null() {
            None
        } else {
            Some((Row::new(vec![id.clone()]), row.clone()))
        }
    });

    // Filter `WHERE o.status = 'paid'` and exclude `NULL` join keys (`o.customer_id IS NOT NULL`).
    let paid_orders_by_cust_id = orders_stream.flat_map_index(|(_pk, row)| {
        let customer_id = row.get(1);
        let status = row.get(2);
        if customer_id.is_null() || status.as_str() != Some("paid") {
            None
        } else {
            Some((Row::new(vec![customer_id.clone()]), row.clone()))
        }
    });

    // INNER JOIN on `c.id = o.customer_id`, projecting:
    //   key = group key `(c.id, c.name, c.tier)` (NULLs in name/tier preserved)
    //   val = `o.amount` (Value::Null or Value::Numeric)
    let joined = customers_by_id.join_index(&paid_orders_by_cust_id, |_jk, c_row, o_row| {
        let group_key = Row::new(vec![
            c_row.get(0).clone(),
            c_row.get(1).clone(),
            c_row.get(2).clone(),
        ]);
        let amount = o_row.get(3).clone();
        std::iter::once((group_key, amount))
    });

    // Incremental linear aggregation: COUNT(*), COUNT(o.amount), SUM(o.amount).
    let aggregated = joined.aggregate_linear_postprocess(
        |amount: &Value| match amount {
            Value::Numeric(n) => MvpAggAccum {
                order_count: 1,
                non_null_amount_count: 1,
                amount_sum: n.clone(),
            },
            Value::Null => MvpAggAccum {
                order_count: 1,
                non_null_amount_count: 0,
                amount_sum: PgNumeric::zero(),
            },
            other => {
                panic!("unexpected non-numeric/non-null amount value in MVP circuit: {other:?}")
            }
        },
        |acc: MvpAggAccum| {
            let sum_val = if acc.non_null_amount_count == 0 {
                Value::Null
            } else {
                Value::Numeric(acc.amount_sum)
            };
            Row::new(vec![
                Value::Int64(acc.order_count),
                Value::Int64(acc.non_null_amount_count),
                sum_val,
            ])
        },
    );

    // Flatten `(group_key, agg_row)` into 6-column output rows.
    let output_rows = aggregated.map(|(gk, agg)| {
        Row::new(vec![
            gk.get(0).clone(),
            gk.get(1).clone(),
            gk.get(2).clone(),
            agg.get(0).clone(),
            agg.get(1).clone(),
            agg.get(2).clone(),
        ])
    });

    let output = output_rows.accumulate_output();

    MvpCircuitHandles {
        customers: customers_handle,
        orders: orders_handle,
        output,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use dbsp::Runtime;
    use dbsp::circuit::CircuitConfig;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};

    use super::*;

    /// From-scratch SQL reference evaluator for the MVP query.
    fn eval_reference(
        customers: &BTreeMap<i64, Row>,
        orders: &BTreeMap<i64, Row>,
    ) -> BTreeMap<Row, i64> {
        let mut groups: BTreeMap<Row, (i64, i64, PgNumeric)> = BTreeMap::new();
        for o in orders.values() {
            if o.get(2).as_str() != Some("paid") {
                continue;
            }
            let Some(cid) = o.get(1).as_i64() else {
                continue;
            };
            let Some(c) = customers.get(&cid) else {
                continue;
            };
            let gk = Row::new(vec![
                c.get(0).clone(),
                c.get(1).clone(),
                c.get(2).clone(),
            ]);
            let entry = groups.entry(gk).or_insert((0, 0, PgNumeric::zero()));
            entry.0 += 1;
            if let Some(n) = o.get(3).as_numeric() {
                entry.1 += 1;
                entry.2 = entry.2.checked_add(n);
            }
        }

        let mut out = BTreeMap::new();
        for (gk, (cnt, nn_cnt, sum)) in groups {
            let row = Row::new(vec![
                gk.get(0).clone(),
                gk.get(1).clone(),
                gk.get(2).clone(),
                Value::Int64(cnt),
                Value::Int64(nn_cnt),
                if nn_cnt == 0 {
                    Value::Null
                } else {
                    Value::Numeric(sum)
                },
            ]);
            *out.entry(row).or_insert(0) += 1;
        }
        out
    }

    fn apply_deltas(view: &mut BTreeMap<Row, i64>, deltas: Vec<(Row, i64)>) {
        for (row, w) in deltas {
            let entry = view.entry(row.clone()).or_insert(0);
            *entry += w;
            if *entry == 0 {
                view.remove(&row);
            }
            assert!(
                *view.get(&row).unwrap_or(&0) >= 0,
                "negative multiplicity for row {row:?}"
            );
        }
    }

    #[test]
    fn randomized_differential_mvp_circuit_matches_reference() {
        let (mut dbsp, mut handles) =
            Runtime::init_circuit(CircuitConfig::with_workers(1), |circuit| {
                Ok(build_mvp_circuit(circuit))
            })
            .expect("init MVP circuit");

        let mut rng = StdRng::seed_from_u64(0xD069_ADDE_2026);
        let mut customers: BTreeMap<i64, Row> = BTreeMap::new();
        let mut orders: BTreeMap<i64, Row> = BTreeMap::new();
        let mut materialized: BTreeMap<Row, i64> = BTreeMap::new();

        let names = [None, Some("Alice"), Some("Bob"), Some("Charlie"), Some("LongToastName")];
        let tiers = [None, Some("free"), Some("gold"), Some("vip")];
        let statuses = [None, Some("paid"), Some("pending"), Some("cancelled")];
        let amounts = [
            None,
            Some("0"),
            Some("0.00"),
            Some("12.34"),
            Some("-12.34"),
            Some("999999999999999999999999999.000001"),
            Some("-999999999999999999999999999.000001"),
            Some("0.005"),
        ];

        for step in 0..400 {
            let mut batch: Vec<(MvpTable, TableMutation)> = Vec::new();
            let ops_in_tx = rng.gen_range(1..=6);

            for _ in 0..ops_in_tx {
                let kind = rng.gen_range(0..10);
                match kind {
                    // Upsert customer
                    0..=2 => {
                        let cid = rng.gen_range(1..=10);
                        let name = names[rng.gen_range(0..names.len())]
                            .map(|s| Value::Text(s.to_string()))
                            .unwrap_or(Value::Null);
                        let tier = tiers[rng.gen_range(0..tiers.len())]
                            .map(|s| Value::Text(s.to_string()))
                            .unwrap_or(Value::Null);
                        let row = Row::new(vec![Value::Int64(cid), name, tier]);
                        let pk = Row::new(vec![Value::Int64(cid)]);
                        if customers.contains_key(&cid) && rng.gen_bool(0.5) {
                            // Unchanged TOAST on `name` column (`None` in patch)
                            let patch = RowPatch::new(vec![
                                Some(Value::Int64(cid)),
                                None,
                                Some(row.get(2).clone()),
                            ]);
                            patch.apply_to(customers.get_mut(&cid).unwrap());
                            batch.push((MvpTable::Customers, TableMutation::Update { pk, patch }));
                        } else {
                            customers.insert(cid, row.clone());
                            batch.push((MvpTable::Customers, TableMutation::Insert { pk, row }));
                        }
                    }
                    // Delete customer
                    3 => {
                        let cid = rng.gen_range(1..=10);
                        if customers.remove(&cid).is_some() {
                            batch.push((
                                MvpTable::Customers,
                                TableMutation::Delete {
                                    pk: Row::new(vec![Value::Int64(cid)]),
                                },
                            ));
                        }
                    }
                    // Insert or update order
                    4..=7 => {
                        let oid = rng.gen_range(1..=40);
                        let cid_val = if rng.gen_bool(0.15) {
                            Value::Null
                        } else {
                            Value::Int64(rng.gen_range(1..=12))
                        };
                        let status_val = statuses[rng.gen_range(0..statuses.len())]
                            .map(|s| Value::Text(s.to_string()))
                            .unwrap_or(Value::Null);
                        let amt_val = amounts[rng.gen_range(0..amounts.len())]
                            .map(|s| Value::Numeric(PgNumeric::parse(s).unwrap()))
                            .unwrap_or(Value::Null);
                        let row = Row::new(vec![Value::Int64(oid), cid_val, status_val, amt_val]);
                        let pk = Row::new(vec![Value::Int64(oid)]);
                        orders.insert(oid, row.clone());
                        batch.push((MvpTable::Orders, TableMutation::Insert { pk, row }));
                    }
                    // PK-changing UPDATE on order
                    8 => {
                        let old_oid = rng.gen_range(1..=40);
                        let new_oid = rng.gen_range(41..=80);
                        if !orders.contains_key(&new_oid)
                            && let Some(mut old_row) = orders.remove(&old_oid)
                        {
                            old_row.0[0] = Value::Int64(new_oid);
                            orders.insert(new_oid, old_row.clone());
                            batch.push((
                                MvpTable::Orders,
                                TableMutation::ReplaceKey {
                                    old_pk: Row::new(vec![Value::Int64(old_oid)]),
                                    new_pk: Row::new(vec![Value::Int64(new_oid)]),
                                    row: old_row,
                                },
                            ));
                        }
                    }
                    // Delete order
                    _ => {
                        let oid = rng.gen_range(1..=80);
                        if orders.remove(&oid).is_some() {
                            batch.push((
                                MvpTable::Orders,
                                TableMutation::Delete {
                                    pk: Row::new(vec![Value::Int64(oid)]),
                                },
                            ));
                        }
                    }
                }
            }

            handles.push_mutations(batch);
            dbsp.transaction().expect("dbsp transaction");
            let deltas = handles.take_output_deltas();
            apply_deltas(&mut materialized, deltas);

            let expected = eval_reference(&customers, &orders);
            assert_eq!(
                materialized, expected,
                "differential mismatch at step {step}"
            );
        }

        dbsp.kill().expect("kill dbsp");
    }
}
