//! Thin `unsafe` walker converting PostgreSQL 18 `pg_sys::Query` pointers into
//! safe owned [`super::types::PgQuery`] values.

use std::ffi::CStr;

use pgrx::prelude::*;

use super::types::{
    PgAggInfo, PgBoolOp, PgBoolTest, PgExpr, PgFromNode, PgFuncInfo, PgJoinKind, PgNullTest,
    PgOpInfo, PgOutputColumn, PgQuery, PgQueryBody, PgSetOp, PgTargetEntry,
};

pub(super) fn extract_query(query: *mut pg_sys::Query) -> Result<PgQuery, String> {
    if query.is_null() {
        return Err("null pg_sys::Query pointer".to_string());
    }
    // SAFETY: `query` was returned by `pg_analyze_and_rewrite_fixedparams` and
    // stays alive for the duration of this synchronous extraction call.
    let q = unsafe { &*query };

    let body = if !q.setOperations.is_null() {
        if !q.havingQual.is_null() {
            return Err("HAVING on set operation is not supported".to_string());
        }
        let mut output_columns = Vec::with_capacity(list_len(q.targetList));
        for tle_ptr in list_iter_ptr::<pg_sys::TargetEntry>(q.targetList) {
            // SAFETY: `tle_ptr` is a `TargetEntry` element of `q.targetList`.
            let tle = unsafe { &*tle_ptr };
            if tle.resjunk {
                continue;
            }
            output_columns.push(PgOutputColumn {
                resno: tle.resno,
                resname: cstr_to_string(tle.resname),
                expr_type_oid: expr_type_oid(tle.expr)?.to_u32(),
            });
        }
        let op = extract_set_op(q.setOperations, q.rtable)?;
        PgQueryBody::SetOp { op, output_columns }
    } else {
        let (from_list, where_qual) = if q.jointree.is_null() {
            (Vec::new(), None)
        } else {
            // SAFETY: `q.jointree` is non-null.
            let jt = unsafe { &*q.jointree };
            let mut froms = Vec::with_capacity(list_len(jt.fromlist));
            for node in list_iter_ptr::<pg_sys::Node>(jt.fromlist) {
                froms.push(extract_from_node(node, q.rtable)?);
            }
            let quals = if jt.quals.is_null() {
                None
            } else {
                Some(extract_expr(jt.quals, q.rtable)?)
            };
            (froms, quals)
        };

        let mut target_list = Vec::with_capacity(list_len(q.targetList));
        for tle_ptr in list_iter_ptr::<pg_sys::TargetEntry>(q.targetList) {
            // SAFETY: `tle_ptr` is a `TargetEntry` element of `q.targetList`.
            let tle = unsafe { &*tle_ptr };
            let expr_type_oid = expr_type_oid(tle.expr)?.to_u32();
            let expr = extract_expr(tle.expr as *mut pg_sys::Node, q.rtable)?;
            target_list.push(PgTargetEntry {
                resno: tle.resno,
                resname: cstr_to_string(tle.resname),
                resjunk: tle.resjunk,
                ressortgroupref: tle.ressortgroupref,
                expr,
                expr_type_oid,
            });
        }

        let mut group_clause = Vec::with_capacity(list_len(q.groupClause));
        for sgc_ptr in list_iter_ptr::<pg_sys::SortGroupClause>(q.groupClause) {
            // SAFETY: `sgc_ptr` is a `SortGroupClause` element of `q.groupClause`.
            let sgc = unsafe { &*sgc_ptr };
            group_clause.push(sgc.tleSortGroupRef);
        }

        let having_qual = if q.havingQual.is_null() {
            None
        } else {
            Some(extract_expr(q.havingQual, q.rtable)?)
        };

        PgQueryBody::Select {
            from_list,
            where_qual,
            target_list,
            group_clause,
            having_qual,
        }
    };

    Ok(PgQuery {
        is_select: q.commandType == pg_sys::CmdType::CMD_SELECT,
        has_window_funcs: q.hasWindowFuncs || !q.windowClause.is_null(),
        has_target_srfs: q.hasTargetSRFs,
        has_sub_links: q.hasSubLinks,
        has_distinct_on: q.hasDistinctOn,
        has_recursive: q.hasRecursive,
        has_modifying_cte: q.hasModifyingCTE,
        has_cte_list: !q.cteList.is_null(),
        has_for_update: q.hasForUpdate,
        has_row_marks: !q.rowMarks.is_null(),
        has_row_security: q.hasRowSecurity,
        has_grouping_sets: !q.groupingSets.is_null(),
        group_distinct: q.groupDistinct,
        has_sort_clause: !q.sortClause.is_null(),
        has_limit: !q.limitCount.is_null() || !q.limitOffset.is_null(),
        has_aggs: q.hasAggs,
        has_distinct: !q.distinctClause.is_null(),
        body,
    })
}

fn extract_set_op(node: *mut pg_sys::Node, rtable: *mut pg_sys::List) -> Result<PgSetOp, String> {
    if node.is_null() {
        return Err("unexpected null node in setOperations".to_string());
    }
    // SAFETY: `node` is a live PG parse tree node.
    let tag = unsafe { (*node).type_ };
    match tag {
        pg_sys::NodeTag::T_RangeTblRef => {
            // SAFETY: tag verified as `T_RangeTblRef`.
            let rtr = unsafe { &*(node as *const pg_sys::RangeTblRef) };
            let rte = get_rte(rtable, rtr.rtindex)?;
            if rte.rtekind != pg_sys::RTEKind::RTE_SUBQUERY || rte.subquery.is_null() {
                return Err("unexpected non-subquery leaf inside UNION ALL".to_string());
            }
            Ok(PgSetOp::Leaf(Box::new(extract_query(rte.subquery)?)))
        }
        pg_sys::NodeTag::T_SetOperationStmt => {
            // SAFETY: tag verified as `T_SetOperationStmt`.
            let setop = unsafe { &*(node as *const pg_sys::SetOperationStmt) };
            if setop.op != pg_sys::SetOperation::SETOP_UNION {
                return Ok(PgSetOp::Unsupported(format!("{:?}", setop.op)));
            }
            Ok(PgSetOp::Union {
                all: setop.all,
                left: Box::new(extract_set_op(setop.larg, rtable)?),
                right: Box::new(extract_set_op(setop.rarg, rtable)?),
            })
        }
        other => Ok(PgSetOp::Unsupported(format!("{other:?}"))),
    }
}

fn extract_from_node(
    node: *mut pg_sys::Node,
    rtable: *mut pg_sys::List,
) -> Result<PgFromNode, String> {
    if node.is_null() {
        return Err("unexpected null node in FROM clause".to_string());
    }
    // SAFETY: `node` is a live PG parse tree node.
    let tag = unsafe { (*node).type_ };
    match tag {
        pg_sys::NodeTag::T_RangeTblRef => {
            // SAFETY: tag verified as `T_RangeTblRef`.
            let rtr = unsafe { &*(node as *const pg_sys::RangeTblRef) };
            let rte = get_rte(rtable, rtr.rtindex)?;
            if rte.rtekind != pg_sys::RTEKind::RTE_RELATION {
                return Ok(PgFromNode::Unsupported(format!(
                    "FROM item kind {:?} (only base tables are supported; subqueries/functions/VALUES in FROM are rejected)",
                    rte.rtekind
                )));
            }
            Ok(PgFromNode::Relation {
                rtindex: rtr.rtindex,
                relid: rte.relid.to_u32(),
                has_tablesample: !rte.tablesample.is_null(),
            })
        }
        pg_sys::NodeTag::T_JoinExpr => {
            // SAFETY: tag verified as `T_JoinExpr`.
            let j = unsafe { &*(node as *const pg_sys::JoinExpr) };
            let kind = match j.jointype {
                pg_sys::JoinType::JOIN_INNER => PgJoinKind::Inner,
                pg_sys::JoinType::JOIN_LEFT => PgJoinKind::Left,
                other => PgJoinKind::Unsupported(format!("{other:?}")),
            };
            let quals = if j.quals.is_null() {
                None
            } else {
                Some(extract_expr(j.quals, rtable)?)
            };
            Ok(PgFromNode::Join {
                kind,
                left: Box::new(extract_from_node(j.larg, rtable)?),
                right: Box::new(extract_from_node(j.rarg, rtable)?),
                quals,
            })
        }
        other => Ok(PgFromNode::Unsupported(format!("FROM tree node tag: {other:?}"))),
    }
}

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

fn extract_expr(node: *mut pg_sys::Node, rtable: *mut pg_sys::List) -> Result<PgExpr, String> {
    if node.is_null() {
        return Err("unexpected null expression node".to_string());
    }
    // SAFETY: `node` is a live PG parse tree node.
    let tag = unsafe { (*node).type_ };
    match tag {
        pg_sys::NodeTag::T_Var => {
            // SAFETY: tag verified as `T_Var`.
            let v = unsafe { &*(node as *const pg_sys::Var) };
            if let Some(expanded) = resolve_var_node(v, rtable)? {
                return extract_expr(expanded, rtable);
            }
            if v.varattno <= 0 {
                return Err("system columns (ctid/xmin/xmax/etc.) are not supported".to_string());
            }
            Ok(PgExpr::Var {
                rtindex: v.varno,
                attnum: v.varattno,
                type_oid: v.vartype.to_u32(),
            })
        }
        pg_sys::NodeTag::T_Const => {
            // SAFETY: tag verified as `T_Const`.
            let c = unsafe { &*(node as *const pg_sys::Const) };
            let text = if c.constisnull {
                None
            } else {
                Some(datum_to_text(c.consttype, c.constvalue)?)
            };
            Ok(PgExpr::Const {
                type_oid: c.consttype.to_u32(),
                text,
            })
        }
        pg_sys::NodeTag::T_RelabelType => {
            // SAFETY: tag verified as `T_RelabelType`.
            let r = unsafe { &*(node as *const pg_sys::RelabelType) };
            Ok(PgExpr::Relabel {
                arg: Box::new(extract_expr(r.arg as *mut pg_sys::Node, rtable)?),
                src_type_oid: expr_type_oid(r.arg)?.to_u32(),
                result_type_oid: r.resulttype.to_u32(),
            })
        }
        pg_sys::NodeTag::T_CaseTestExpr => Ok(PgExpr::CaseTest),
        pg_sys::NodeTag::T_OpExpr | pg_sys::NodeTag::T_DistinctExpr => {
            // SAFETY: `OpExpr` and `DistinctExpr` share the same layout in PG.
            let op = unsafe { &*(node as *const pg_sys::OpExpr) };
            let mut ltype = pg_sys::InvalidOid;
            let mut rtype = pg_sys::InvalidOid;
            // SAFETY: valid stack out-pointers passed to PG catalog lookup.
            unsafe { pg_sys::op_input_types(op.opno, &mut ltype, &mut rtype) };
            // SAFETY: `op.opno` is a valid operator OID.
            let volatile = unsafe { pg_sys::op_volatile(op.opno) as u8 };
            let mut args = Vec::with_capacity(list_len(op.args));
            for arg in list_iter_ptr::<pg_sys::Node>(op.args) {
                args.push(extract_expr(arg, rtable)?);
            }
            Ok(PgExpr::Op(PgOpInfo {
                name: get_op_name(op.opno)?,
                is_distinct: tag == pg_sys::NodeTag::T_DistinctExpr,
                volatile,
                returns_set: op.opretset,
                result_type_oid: op.opresulttype.to_u32(),
                left_input_type_oid: ltype.to_u32(),
                input_collid: op.inputcollid.to_u32(),
                args,
            }))
        }
        pg_sys::NodeTag::T_BoolExpr => {
            // SAFETY: tag verified as `T_BoolExpr`.
            let b = unsafe { &*(node as *const pg_sys::BoolExpr) };
            let op = match b.boolop {
                pg_sys::BoolExprType::NOT_EXPR => PgBoolOp::Not,
                pg_sys::BoolExprType::AND_EXPR => PgBoolOp::And,
                pg_sys::BoolExprType::OR_EXPR => PgBoolOp::Or,
                _ => PgBoolOp::Unsupported,
            };
            let mut args = Vec::with_capacity(list_len(b.args));
            for arg in list_iter_ptr::<pg_sys::Node>(b.args) {
                args.push(extract_expr(arg, rtable)?);
            }
            Ok(PgExpr::Bool { op, args })
        }
        pg_sys::NodeTag::T_NullTest => {
            // SAFETY: tag verified as `T_NullTest`.
            let nt = unsafe { &*(node as *const pg_sys::NullTest) };
            let kind = match nt.nulltesttype {
                pg_sys::NullTestType::IS_NULL => PgNullTest::IsNull,
                pg_sys::NullTestType::IS_NOT_NULL => PgNullTest::IsNotNull,
                _ => PgNullTest::Unsupported,
            };
            Ok(PgExpr::NullTest {
                kind,
                arg_is_row: nt.argisrow,
                arg: Box::new(extract_expr(nt.arg as *mut pg_sys::Node, rtable)?),
            })
        }
        pg_sys::NodeTag::T_BooleanTest => {
            // SAFETY: tag verified as `T_BooleanTest`.
            let bt = unsafe { &*(node as *const pg_sys::BooleanTest) };
            let kind = match bt.booltesttype {
                pg_sys::BoolTestType::IS_TRUE => PgBoolTest::IsTrue,
                pg_sys::BoolTestType::IS_NOT_TRUE => PgBoolTest::IsNotTrue,
                pg_sys::BoolTestType::IS_FALSE => PgBoolTest::IsFalse,
                pg_sys::BoolTestType::IS_NOT_FALSE => PgBoolTest::IsNotFalse,
                pg_sys::BoolTestType::IS_UNKNOWN => PgBoolTest::IsUnknown,
                pg_sys::BoolTestType::IS_NOT_UNKNOWN => PgBoolTest::IsNotUnknown,
                _ => PgBoolTest::Unsupported,
            };
            Ok(PgExpr::BoolTest {
                kind,
                arg: Box::new(extract_expr(bt.arg as *mut pg_sys::Node, rtable)?),
            })
        }
        pg_sys::NodeTag::T_CaseExpr => {
            // SAFETY: tag verified as `T_CaseExpr`.
            let ce = unsafe { &*(node as *const pg_sys::CaseExpr) };
            let arg = if ce.arg.is_null() {
                None
            } else {
                Some(Box::new(extract_expr(ce.arg as *mut pg_sys::Node, rtable)?))
            };
            let mut when_then = Vec::with_capacity(list_len(ce.args));
            for w_ptr in list_iter_ptr::<pg_sys::CaseWhen>(ce.args) {
                // SAFETY: `w_ptr` is a `CaseWhen` element of `ce.args`.
                let w = unsafe { &*w_ptr };
                when_then.push((
                    extract_expr(w.expr as *mut pg_sys::Node, rtable)?,
                    extract_expr(w.result as *mut pg_sys::Node, rtable)?,
                ));
            }
            let def_result = if ce.defresult.is_null() {
                None
            } else {
                Some(Box::new(extract_expr(
                    ce.defresult as *mut pg_sys::Node,
                    rtable,
                )?))
            };
            Ok(PgExpr::Case {
                result_type_oid: ce.casetype.to_u32(),
                arg,
                when_then,
                def_result,
            })
        }
        pg_sys::NodeTag::T_CoalesceExpr => {
            // SAFETY: tag verified as `T_CoalesceExpr`.
            let c = unsafe { &*(node as *const pg_sys::CoalesceExpr) };
            let mut args = Vec::with_capacity(list_len(c.args));
            for arg in list_iter_ptr::<pg_sys::Node>(c.args) {
                args.push(extract_expr(arg, rtable)?);
            }
            Ok(PgExpr::Coalesce {
                result_type_oid: c.coalescetype.to_u32(),
                args,
            })
        }
        pg_sys::NodeTag::T_FuncExpr => {
            // SAFETY: tag verified as `T_FuncExpr`.
            let f = unsafe { &*(node as *const pg_sys::FuncExpr) };
            // SAFETY: `f.funcid` is a valid PG function OID.
            let volatile = unsafe { pg_sys::func_volatile(f.funcid) as u8 };
            let mut args = Vec::with_capacity(list_len(f.args));
            for arg in list_iter_ptr::<pg_sys::Node>(f.args) {
                args.push(extract_expr(arg, rtable)?);
            }
            Ok(PgExpr::Func(PgFuncInfo {
                name: get_func_name_str(f.funcid),
                volatile,
                returns_set: f.funcretset,
                is_cast: f.funcformat == pg_sys::CoercionForm::COERCE_IMPLICIT_CAST
                    || f.funcformat == pg_sys::CoercionForm::COERCE_EXPLICIT_CAST,
                result_type_oid: f.funcresulttype.to_u32(),
                args,
            }))
        }
        pg_sys::NodeTag::T_Aggref => {
            // SAFETY: tag verified as `T_Aggref`.
            let agg = unsafe { &*(node as *const pg_sys::Aggref) };
            let mut args = Vec::with_capacity(list_len(agg.args));
            for tle_ptr in list_iter_ptr::<pg_sys::TargetEntry>(agg.args) {
                // SAFETY: `tle_ptr` is a `TargetEntry` element of `agg.args`.
                let tle = unsafe { &*tle_ptr };
                let arg_oid = expr_type_oid(tle.expr)?.to_u32();
                args.push((extract_expr(tle.expr as *mut pg_sys::Node, rtable)?, arg_oid));
            }
            Ok(PgExpr::Agg(PgAggInfo {
                name: get_func_name_str(agg.aggfnoid),
                outer_level: agg.agglevelsup != 0,
                has_filter: !agg.aggfilter.is_null(),
                has_order: !agg.aggorder.is_null(),
                has_direct_args: !agg.aggdirectargs.is_null(),
                is_variadic: agg.aggvariadic,
                is_distinct: !agg.aggdistinct.is_null(),
                is_star: agg.aggstar,
                result_type_oid: agg.aggtype.to_u32(),
                args,
            }))
        }
        other => Ok(PgExpr::Unsupported(format!("{other:?}"))),
    }
}

fn datum_to_text(typoid: pg_sys::Oid, datum: pg_sys::Datum) -> Result<String, String> {
    // SAFETY: valid PG type OID and non-null datum; `OidOutputFunctionCall`
    // returns a palloc'd NUL-terminated C string in the current memory context.
    unsafe {
        let mut out_fn = pg_sys::InvalidOid;
        let mut is_varlena = false;
        pg_sys::getTypeOutputInfo(typoid, &mut out_fn, &mut is_varlena);
        let cptr = pg_sys::OidOutputFunctionCall(out_fn, datum);
        if cptr.is_null() {
            return Err("OidOutputFunctionCall returned NULL".to_string());
        }
        Ok(CStr::from_ptr(cptr).to_string_lossy().into_owned())
    }
}

fn expr_type_oid(expr: *mut pg_sys::Expr) -> Result<pg_sys::Oid, String> {
    if expr.is_null() {
        return Err("null Expr passed to exprType".to_string());
    }
    // SAFETY: `expr` is non-null.
    let oid = unsafe { pg_sys::exprType(expr as *const pg_sys::Node) };
    if oid == pg_sys::InvalidOid {
        return Err("exprType returned InvalidOid".to_string());
    }
    Ok(oid)
}

fn get_op_name(opno: pg_sys::Oid) -> Result<String, String> {
    // SAFETY: `opno` is a valid PG operator OID.
    let ptr = unsafe { pg_sys::get_opname(opno) };
    cstr_to_string(ptr).ok_or_else(|| format!("unknown operator oid={}", opno.to_u32()))
}

fn get_func_name_str(funcid: pg_sys::Oid) -> String {
    // SAFETY: `funcid` is a valid PG function OID.
    let ptr = unsafe { pg_sys::get_func_name(funcid) };
    cstr_to_string(ptr).unwrap_or_else(|| format!("func_{}", funcid.to_u32()))
}

fn cstr_to_string(ptr: *const std::ffi::c_char) -> Option<String> {
    if ptr.is_null() {
        None
    } else {
        // SAFETY: PG catalog helpers return NUL-terminated C strings.
        Some(unsafe { CStr::from_ptr(ptr) }.to_string_lossy().into_owned())
    }
}

fn get_rte(
    rtable: *mut pg_sys::List,
    rtindex: i32,
) -> Result<&'static pg_sys::RangeTblEntry, String> {
    if rtindex <= 0 || (rtindex as usize) > list_len(rtable) {
        return Err(format!("rtindex {rtindex} out of bounds"));
    }
    let ptr = list_nth_ptr::<pg_sys::RangeTblEntry>(rtable, (rtindex - 1) as usize);
    if ptr.is_null() {
        return Err(format!("null RangeTblEntry at rtindex {rtindex}"));
    }
    // SAFETY: bounds checked and non-null verified above.
    Ok(unsafe { &*ptr })
}

pub(super) fn list_len(list: *mut pg_sys::List) -> usize {
    if list.is_null() {
        0
    } else {
        // SAFETY: `list` is non-null.
        unsafe { (*list).length.max(0) as usize }
    }
}

pub(super) fn list_nth_ptr<T>(list: *mut pg_sys::List, idx: usize) -> *mut T {
    debug_assert!(idx < list_len(list));
    // SAFETY: `idx < list.length` guarantees `elements.add(idx)` is in bounds.
    unsafe { (*(*list).elements.add(idx)).ptr_value as *mut T }
}

fn list_iter_ptr<T>(list: *mut pg_sys::List) -> impl Iterator<Item = *mut T> {
    let len = list_len(list);
    (0..len).map(move |i| list_nth_ptr::<T>(list, i))
}
