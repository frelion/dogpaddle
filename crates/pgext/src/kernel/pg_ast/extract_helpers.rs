//! Low-level `unsafe` helpers for array constants, collation checks, datum
//! formatting, and catalog name lookups inside `pg_ast`.

use std::ffi::CStr;

use pgrx::prelude::*;

use super::extract::{cstr_to_string, list_iter_ptr, list_len, list_nth_ptr};
use super::extract_expr::extract_expr;
use super::types::PgExpr;

pub(super) fn extract_const_array_elements(c: &pg_sys::Const) -> Result<Vec<PgExpr>, String> {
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

pub(super) fn extract_scalar_array_op(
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
    ensure_deterministic_collation(op.inputcollid)?;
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

pub(super) fn ensure_deterministic_collation(collid: pg_sys::Oid) -> Result<(), String> {
    if collid == pg_sys::InvalidOid
        || collid == pg_sys::C_COLLATION_OID
        || collid.to_u32() == 951
    {
        return Ok(());
    }
    // SAFETY: `collid` is a valid collation OID from an analyzed PG query node;
    // `pg_newlocale_from_collation` returns a cached `pg_locale_t` owned by PG.
    let deterministic = unsafe {
        let loc = pg_sys::pg_newlocale_from_collation(collid);
        !loc.is_null() && (*loc).deterministic
    };
    if !deterministic {
        return Err(
            "nondeterministic collation is not supported in streaming tables".to_string(),
        );
    }
    Ok(())
}

pub(super) fn collation_is_c(collid: pg_sys::Oid) -> bool {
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

pub(super) fn expr_collation_is_c(expr: *mut pg_sys::Expr) -> Result<bool, String> {
    if expr.is_null() {
        return Ok(false);
    }
    // SAFETY: `expr` is non-null.
    let collid = unsafe { pg_sys::exprCollation(expr as *const pg_sys::Node) };
    ensure_deterministic_collation(collid)?;
    Ok(collation_is_c(collid))
}

pub(super) fn datum_to_text(typoid: pg_sys::Oid, datum: pg_sys::Datum) -> Result<String, String> {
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

pub(super) fn get_op_name(opno: pg_sys::Oid) -> Result<String, String> {
    // SAFETY: `opno` is a valid PG operator OID.
    let ptr = unsafe { pg_sys::get_opname(opno) };
    cstr_to_string(ptr).ok_or_else(|| format!("unknown operator oid={}", opno.to_u32()))
}

pub(super) fn get_func_name_str(funcid: pg_sys::Oid) -> String {
    // SAFETY: `funcid` is a valid PG function OID.
    let ptr = unsafe { pg_sys::get_func_name(funcid) };
    cstr_to_string(ptr).unwrap_or_else(|| format!("func_{}", funcid.to_u32()))
}
