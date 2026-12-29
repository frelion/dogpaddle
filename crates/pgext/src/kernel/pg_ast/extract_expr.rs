//! Thin `unsafe` walker converting PostgreSQL 18 expression `pg_sys::Node`
//! pointers into safe owned [`super::types::PgExpr`] values.

use std::ffi::CStr;

use pgrx::prelude::*;

use super::extract::{cstr_to_string, get_rte, list_iter_ptr, list_len, list_nth_ptr};
use super::types::{PgAggInfo, PgBoolOp, PgBoolTest, PgExpr, PgFuncInfo, PgNullTest, PgOpInfo};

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
        pg_sys::NodeTag::T_FuncExpr => {
            // SAFETY: tag verified as `T_FuncExpr`.
            let f = unsafe { &*(node as *const pg_sys::FuncExpr) };
            // SAFETY: `f.funcid` is a valid PG function OID.
            let volatile = unsafe { pg_sys::func_volatile(f.funcid) as u8 };
            let mut args = Vec::with_capacity(list_len(f.args));
            for arg in list_iter_ptr::<pg_sys::Node>(f.args) {
                args.push(extract_expr(arg, rtable)?);
            }
            let mut arg_type_oids = Vec::with_capacity(list_len(f.args));
            for arg in list_iter_ptr::<pg_sys::Node>(f.args) {
                arg_type_oids.push(expr_type_oid(arg as *mut pg_sys::Expr)?.to_u32());
            }
            Ok(PgExpr::Func(PgFuncInfo {
                name: get_func_name_str(f.funcid),
                volatile,
                returns_set: f.funcretset,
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
        pg_sys::NodeTag::T_ScalarArrayOpExpr => extract_scalar_array_op(node, rtable),
        other => Ok(PgExpr::Unsupported(format!("{other:?}"))),
    }
}

fn extract_const_array_elements(c: &pg_sys::Const) -> Result<Vec<PgExpr>, String> {
    // SAFETY: `c.consttype` is an array type OID from a `ScalarArrayOpExpr` RHS.
    let elem_type = unsafe { pg_sys::get_element_type(c.consttype) };
    if elem_type == pg_sys::InvalidOid {
        return Err("ScalarArrayOpExpr RHS Const is not an array type".to_string());
    }
    if c.constisnull {
        return Ok(vec![PgExpr::Const {
            type_oid: elem_type.to_u32(),
            text: None,
        }]);
    }
    let mut typlen = 0i16;
    let mut typbyval = false;
    let mut typalign = 0i8;
    let mut elems: *mut pg_sys::Datum = std::ptr::null_mut();
    let mut nulls: *mut bool = std::ptr::null_mut();
    let mut nelems = 0i32;
    // SAFETY: `c.constvalue` is a non-null array Datum; `deconstruct_array` allocates
    // `elems` and `nulls` in the current memory context, which we free via `pfree`.
    unsafe {
        let arr = pg_sys::pg_detoast_datum(c.constvalue.cast_mut_ptr::<pg_sys::varlena>())
            as *mut pg_sys::ArrayType;
        pg_sys::get_typlenbyvalalign(elem_type, &mut typlen, &mut typbyval, &mut typalign);
        pg_sys::deconstruct_array(
            arr,
            elem_type,
            typlen as i32,
            typbyval,
            typalign,
            &mut elems,
            &mut nulls,
            &mut nelems,
        );
    }
    let mut out = Vec::with_capacity(nelems.max(0) as usize);
    let mut err = None;
    for i in 0..(nelems.max(0) as usize) {
        // SAFETY: `0..nelems` are in bounds of the buffers allocated by `deconstruct_array`.
        let is_null = unsafe { *nulls.add(i) };
        if is_null {
            out.push(PgExpr::Const {
                type_oid: elem_type.to_u32(),
                text: None,
            });
            continue;
        }
        // SAFETY: element `i` is non-null and in bounds.
        let datum = unsafe { *elems.add(i) };
        match datum_to_text(elem_type, datum) {
            Ok(text) => out.push(PgExpr::Const {
                type_oid: elem_type.to_u32(),
                text: Some(text),
            }),
            Err(e) => {
                err = Some(e);
                break;
            }
        }
    }
    // SAFETY: `elems` and `nulls` were palloc'd by `deconstruct_array` (may be null if empty).
    unsafe {
        if !elems.is_null() {
            pg_sys::pfree(elems.cast());
        }
        if !nulls.is_null() {
            pg_sys::pfree(nulls.cast());
        }
    }
    if let Some(e) = err {
        return Err(e);
    }
    Ok(out)
}

fn extract_scalar_array_op(
    node: *mut pg_sys::Node,
    rtable: *mut pg_sys::List,
) -> Result<PgExpr, String> {
    // SAFETY: caller verified `(*node).type_ == T_ScalarArrayOpExpr`.
    let op = unsafe { &*(node as *const pg_sys::ScalarArrayOpExpr) };
    if list_len(op.args) != 2 {
        return Err("ScalarArrayOpExpr expects exactly 2 arguments".to_string());
    }
    let lhs_node = list_nth_ptr::<pg_sys::Node>(op.args, 0);
    let rhs_node = list_nth_ptr::<pg_sys::Node>(op.args, 1);
    let lhs = extract_expr(lhs_node, rtable)?;
    // SAFETY: `rhs_node` is a live PG parse tree node.
    let rhs_tag = unsafe { (*rhs_node).type_ };
    let elements = match rhs_tag {
        pg_sys::NodeTag::T_ArrayExpr => {
            // SAFETY: tag verified as `T_ArrayExpr`.
            let arr = unsafe { &*(rhs_node as *const pg_sys::ArrayExpr) };
            if arr.multidims {
                return Err("multidimensional arrays in IN / ANY / ALL are not supported".to_string());
            }
            let mut out = Vec::with_capacity(list_len(arr.elements));
            for elem in list_iter_ptr::<pg_sys::Node>(arr.elements) {
                out.push(extract_expr(elem, rtable)?);
            }
            out
        }
        pg_sys::NodeTag::T_Const => {
            // SAFETY: tag verified as `T_Const`.
            let c = unsafe { &*(rhs_node as *const pg_sys::Const) };
            extract_const_array_elements(c)?
        }
        _ => {
            return Ok(PgExpr::Unsupported(
                "ScalarArrayOpExpr with non-array RHS".to_string(),
            ));
        }
    };
    let mut ltype = pg_sys::InvalidOid;
    let mut rtype = pg_sys::InvalidOid;
    // SAFETY: valid stack out-pointers passed to PG catalog lookup.
    unsafe { pg_sys::op_input_types(op.opno, &mut ltype, &mut rtype) };
    // SAFETY: `op.opno` is a valid operator OID.
    let volatile = unsafe { pg_sys::op_volatile(op.opno) as u8 };
    Ok(PgExpr::ScalarArrayOp {
        op_name: get_op_name(op.opno)?,
        volatile,
        input_collation_is_c: collation_is_c(op.inputcollid),
        left_type_oid: ltype.to_u32(),
        use_or: op.useOr,
        lhs: Box::new(lhs),
        elements,
    })
}

fn collation_is_c(collid: pg_sys::Oid) -> bool {
    if collid == pg_sys::InvalidOid {
        return false;
    }
    if collid == pg_sys::C_COLLATION_OID || collid.to_u32() == 951 {
        return true;
    }
    // SAFETY: `collid` is a valid collation OID from an analyzed PG query node;
    // `pg_newlocale_from_collation` returns a cached `pg_locale_t` owned by PG.
    unsafe {
        let loc = pg_sys::pg_newlocale_from_collation(collid);
        !loc.is_null() && (*loc).collate_is_c && (*loc).ctype_is_c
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

pub(super) fn expr_type_oid(expr: *mut pg_sys::Expr) -> Result<pg_sys::Oid, String> {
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

