//! Thin `unsafe` walker converting PostgreSQL 18 expression `pg_sys::Node`
//! pointers into safe owned [`super::types::PgExpr`] values.

use pgrx::prelude::*;

use super::extract::{get_rte, list_iter_ptr, list_len, list_nth_ptr};
use super::extract_helpers::{
    collation_is_c, datum_to_text, ensure_deterministic_collation, expr_type_oid,
    extract_const_array_elements, extract_scalar_array_op, get_func_name_str, get_op_name,
};
use super::types::{
    PgAggInfo, PgBoolOp, PgBoolTest, PgExpr, PgFuncInfo, PgNullTest, PgOpInfo, PgWindowFuncInfo,
};

fn resolve_var_node(
    var: &pg_sys::Var,
    rtable: *mut pg_sys::List,
) -> Result<Option<*mut pg_sys::Node>, String> {
    if var.varlevelsup != 0 {
        return Err("correlated outer Var references are not supported".to_string());
    }
    let rte = get_rte(rtable, var.varno)?;
    match rte.rtekind {
        pg_sys::RTEKind::RTE_RELATION
        | pg_sys::RTEKind::RTE_SUBQUERY
        | pg_sys::RTEKind::RTE_CTE => Ok(None),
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

pub(super) fn extract_expr(node: *mut pg_sys::Node, rtable: *mut pg_sys::List) -> Result<PgExpr, String> {
    if node.is_null() {
        return Err("unexpected null expression node".to_string());
    }
    // SAFETY: `node` is a live PG parse tree node; `exprCollation` returns `InvalidOid`
    // for non-collatable expression types.
    let (tag, out_coll) = unsafe { ((*node).type_, pg_sys::exprCollation(node as *const pg_sys::Node)) };
    ensure_deterministic_collation(out_coll)?;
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
            if c.consttype.to_u32() == 1009 && !c.constisnull {
                let elements = extract_const_array_elements(c)?;
                return Ok(PgExpr::Array {
                    elem_type_oid: 25,
                    elements,
                });
            }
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
        pg_sys::NodeTag::T_ArrayExpr => {
            // SAFETY: tag verified as `T_ArrayExpr`.
            let arr = unsafe { &*(node as *const pg_sys::ArrayExpr) };
            if arr.multidims {
                return Err("multidimensional arrays are not supported".to_string());
            }
            let mut elements = Vec::with_capacity(list_len(arr.elements));
            for elem in list_iter_ptr::<pg_sys::Node>(arr.elements) {
                elements.push(extract_expr(elem, rtable)?);
            }
            Ok(PgExpr::Array {
                elem_type_oid: arr.element_typeid.to_u32(),
                elements,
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
        pg_sys::NodeTag::T_CoerceViaIO => {
            // SAFETY: tag verified as `T_CoerceViaIO`.
            let cv = unsafe { &*(node as *const pg_sys::CoerceViaIO) };
            let src_oid = expr_type_oid(cv.arg)?.to_u32();
            let dst_oid = cv.resulttype.to_u32();
            let deterministic = (matches!(src_oid, 25 | 1043)
                && matches!(dst_oid, 16 | 20 | 21 | 23 | 1700 | 2950 | 3802))
                || (src_oid == 3802 && dst_oid == 25)
                || (matches!(src_oid, 16 | 20 | 21 | 23 | 1700) && dst_oid == 25);
            Ok(PgExpr::Func(PgFuncInfo {
                name: "coerce_via_io".to_string(),
                volatile: if deterministic {
                    pg_sys::PROVOLATILE_IMMUTABLE
                } else {
                    pg_sys::PROVOLATILE_STABLE
                },
                returns_set: false,
                is_variadic: false,
                is_cast: true,
                input_collation_is_c: false,
                result_type_oid: dst_oid,
                arg_type_oids: vec![src_oid],
                args: vec![extract_expr(cv.arg as *mut pg_sys::Node, rtable)?],
            }))
        }
        pg_sys::NodeTag::T_CollateExpr => {
            // SAFETY: tag verified as `T_CollateExpr`.
            let ce = unsafe { &*(node as *const pg_sys::CollateExpr) };
            ensure_deterministic_collation(ce.collOid)?;
            extract_expr(ce.arg as *mut pg_sys::Node, rtable)
        }
        pg_sys::NodeTag::T_CaseTestExpr => Ok(PgExpr::CaseTest),
        pg_sys::NodeTag::T_OpExpr | pg_sys::NodeTag::T_DistinctExpr | pg_sys::NodeTag::T_NullIfExpr => {
            // SAFETY: `OpExpr`, `DistinctExpr`, and `NullIfExpr` share the exact same layout in PG.
            let op = unsafe { &*(node as *const pg_sys::OpExpr) };
            ensure_deterministic_collation(op.inputcollid)?;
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
                is_nullif: tag == pg_sys::NodeTag::T_NullIfExpr,
                volatile,
                returns_set: op.opretset,
                result_type_oid: op.opresulttype.to_u32(),
                left_input_type_oid: ltype.to_u32(),
                right_input_type_oid: rtype.to_u32(),
                input_collation_is_c: collation_is_c(op.inputcollid),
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
        pg_sys::NodeTag::T_MinMaxExpr => {
            // SAFETY: tag verified as `T_MinMaxExpr`.
            let mm = unsafe { &*(node as *const pg_sys::MinMaxExpr) };
            ensure_deterministic_collation(mm.inputcollid)?;
            let mut args = Vec::with_capacity(list_len(mm.args));
            for arg in list_iter_ptr::<pg_sys::Node>(mm.args) {
                args.push(extract_expr(arg, rtable)?);
            }
            Ok(PgExpr::MinMax {
                is_greatest: mm.op == pg_sys::MinMaxOp::IS_GREATEST,
                result_type_oid: mm.minmaxtype.to_u32(),
                input_collation_is_c: collation_is_c(mm.inputcollid),
                args,
            })
        }
        pg_sys::NodeTag::T_FuncExpr => {
            // SAFETY: tag verified as `T_FuncExpr`.
            let f = unsafe { &*(node as *const pg_sys::FuncExpr) };
            ensure_deterministic_collation(f.inputcollid)?;
            ensure_deterministic_collation(f.funccollid)?;
            // SAFETY: `f.funcid` is a valid PG function OID.
            let volatile = unsafe { pg_sys::func_volatile(f.funcid) as u8 };
            let mut args = Vec::with_capacity(list_len(f.args));
            let mut arg_type_oids = Vec::with_capacity(list_len(f.args));
            for arg in list_iter_ptr::<pg_sys::Node>(f.args) {
                args.push(extract_expr(arg, rtable)?);
                arg_type_oids.push(expr_type_oid(arg as *mut pg_sys::Expr)?.to_u32());
            }
            Ok(PgExpr::Func(PgFuncInfo {
                name: get_func_name_str(f.funcid),
                volatile,
                returns_set: f.funcretset,
                is_variadic: f.funcvariadic,
                is_cast: f.funcformat == pg_sys::CoercionForm::COERCE_IMPLICIT_CAST
                    || f.funcformat == pg_sys::CoercionForm::COERCE_EXPLICIT_CAST,
                input_collation_is_c: collation_is_c(f.inputcollid),
                result_type_oid: f.funcresulttype.to_u32(),
                arg_type_oids,
                args,
            }))
        }
        pg_sys::NodeTag::T_Aggref => {
            // SAFETY: tag verified as `T_Aggref`.
            let agg = unsafe { &*(node as *const pg_sys::Aggref) };
            ensure_deterministic_collation(agg.inputcollid)?;
            ensure_deterministic_collation(agg.aggcollid)?;
            let mut args = Vec::with_capacity(list_len(agg.args));
            for tle_ptr in list_iter_ptr::<pg_sys::TargetEntry>(agg.args) {
                // SAFETY: `tle_ptr` is a `TargetEntry` element of `agg.args`.
                let tle = unsafe { &*tle_ptr };
                let arg_oid = expr_type_oid(tle.expr)?.to_u32();
                args.push((extract_expr(tle.expr as *mut pg_sys::Node, rtable)?, arg_oid));
            }
            let filter = if agg.aggfilter.is_null() {
                None
            } else {
                Some(Box::new(extract_expr(
                    agg.aggfilter as *mut pg_sys::Node,
                    rtable,
                )?))
            };
            Ok(PgExpr::Agg(PgAggInfo {
                name: get_func_name_str(agg.aggfnoid),
                outer_level: agg.agglevelsup != 0,
                filter,
                has_order: !agg.aggorder.is_null(),
                has_direct_args: !agg.aggdirectargs.is_null(),
                is_variadic: agg.aggvariadic,
                is_distinct: !agg.aggdistinct.is_null(),
                is_star: agg.aggstar,
                input_collation_is_c: collation_is_c(agg.inputcollid),
                result_type_oid: agg.aggtype.to_u32(),
                args,
            }))
        }
        pg_sys::NodeTag::T_WindowFunc => {
            // SAFETY: tag verified as `T_WindowFunc`.
            let wf = unsafe { &*(node as *const pg_sys::WindowFunc) };
            ensure_deterministic_collation(wf.inputcollid)?;
            ensure_deterministic_collation(wf.wincollid)?;
            let mut args = Vec::with_capacity(list_len(wf.args));
            for arg_ptr in list_iter_ptr::<pg_sys::Node>(wf.args) {
                let arg_oid = expr_type_oid(arg_ptr as *mut pg_sys::Expr)?.to_u32();
                args.push((extract_expr(arg_ptr, rtable)?, arg_oid));
            }
            let filter = if wf.aggfilter.is_null() {
                None
            } else {
                Some(Box::new(extract_expr(
                    wf.aggfilter as *mut pg_sys::Node,
                    rtable,
                )?))
            };
            Ok(PgExpr::WindowFunc(PgWindowFuncInfo {
                name: get_func_name_str(wf.winfnoid),
                winref: wf.winref,
                result_type_oid: wf.wintype.to_u32(),
                input_collation_is_c: collation_is_c(wf.inputcollid),
                args,
                filter,
                is_star: wf.winstar,
                is_agg: wf.winagg,
            }))
        }
        pg_sys::NodeTag::T_ScalarArrayOpExpr => extract_scalar_array_op(node, rtable),
        other => Ok(PgExpr::Unsupported(format!("{other:?}"))),
    }
}
