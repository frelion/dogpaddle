//! Thin `unsafe` walker converting PostgreSQL 18 `pg_sys::Query` pointers into
//! safe owned [`super::types::PgQuery`] values.

use std::collections::HashMap;
use std::ffi::CStr;

use pgrx::prelude::*;

use super::extract_expr::extract_expr;
use super::extract_helpers::{expr_collation_is_c, expr_type_oid, get_op_name};
use super::types::{
    PgFromNode, PgJoinKind, PgOutputColumn, PgQuery, PgQueryBody, PgSetOp, PgSortItem,
    PgTargetEntry, PgWindowClause,
};

fn extract_window_clauses(
    win_list: *mut pg_sys::List,
    target_list: *mut pg_sys::List,
    rtable: *mut pg_sys::List,
) -> Result<Vec<PgWindowClause>, String> {
    let mut out = Vec::with_capacity(list_len(win_list));
    for wc_ptr in list_iter_ptr::<pg_sys::WindowClause>(win_list) {
        // SAFETY: `wc_ptr` is a `WindowClause` element of `q.windowClause`.
        let wc = unsafe { &*wc_ptr };
        let mut partition_refs = Vec::with_capacity(list_len(wc.partitionClause));
        for sgc_ptr in list_iter_ptr::<pg_sys::SortGroupClause>(wc.partitionClause) {
            // SAFETY: `sgc_ptr` is a `SortGroupClause` element of `wc.partitionClause`.
            let sgc = unsafe { &*sgc_ptr };
            partition_refs.push(sgc.tleSortGroupRef);
        }
        let order_clause = extract_sort_clause(wc.orderClause, target_list)?;
        let start_offset = if wc.startOffset.is_null() {
            None
        } else {
            Some(extract_expr(wc.startOffset, rtable)?)
        };
        let end_offset = if wc.endOffset.is_null() {
            None
        } else {
            Some(extract_expr(wc.endOffset, rtable)?)
        };
        let has_custom_frame = (wc.frameOptions & (pg_sys::FRAMEOPTION_NONDEFAULT as i32)) != 0
            || start_offset.is_some()
            || end_offset.is_some();
        out.push(PgWindowClause {
            winref: wc.winref,
            partition_refs,
            order_clause,
            frame_options: wc.frameOptions,
            start_offset,
            end_offset,
            has_custom_frame,
        });
    }
    Ok(out)
}

fn extract_sort_clause(
    sort_list: *mut pg_sys::List,
    target_list: *mut pg_sys::List,
) -> Result<Vec<PgSortItem>, String> {
    let mut out = Vec::with_capacity(list_len(sort_list));
    for sgc_ptr in list_iter_ptr::<pg_sys::SortGroupClause>(sort_list) {
        // SAFETY: `sgc_ptr` is a `SortGroupClause` element of `q.sortClause`.
        let sgc = unsafe { &*sgc_ptr };
        let mut tle_expr: *mut pg_sys::Expr = std::ptr::null_mut();
        for tle_ptr in list_iter_ptr::<pg_sys::TargetEntry>(target_list) {
            // SAFETY: `tle_ptr` is a `TargetEntry` element of `q.targetList`.
            let tle = unsafe { &*tle_ptr };
            if tle.ressortgroupref == sgc.tleSortGroupRef {
                tle_expr = tle.expr;
                break;
            }
        }
        if tle_expr.is_null() {
            return Err(format!(
                "missing TargetEntry for ORDER BY ressortgroupref={}",
                sgc.tleSortGroupRef
            ));
        }
        // SAFETY: `sgc.sortop` is a valid operator OID checked by PG analyzer.
        let op_volatile = unsafe { pg_sys::op_volatile(sgc.sortop) as u8 };
        out.push(PgSortItem {
            ressortgroupref: sgc.tleSortGroupRef,
            desc: sgc.reverse_sort,
            nulls_first: sgc.nulls_first,
            op_name: get_op_name(sgc.sortop)?,
            op_volatile,
            expr_type_oid: expr_type_oid(tle_expr)?.to_u32(),
            collation_is_c: expr_collation_is_c(tle_expr),
        });
    }
    Ok(out)
}

pub(super) fn extract_query(query: *mut pg_sys::Query) -> Result<PgQuery, String> {
    let mut cte_stack = Vec::new();
    extract_query_with_ctes(query, &mut cte_stack)
}

fn extract_cte_list(
    cte_list: *mut pg_sys::List,
    cte_stack: &mut Vec<HashMap<String, PgQuery>>,
) -> Result<(), String> {
    for cte_ptr in list_iter_ptr::<pg_sys::CommonTableExpr>(cte_list) {
        // SAFETY: `cte_ptr` is a `CommonTableExpr` element of `q.cteList`.
        let cte = unsafe { &*cte_ptr };
        if !cte.search_clause.is_null() || !cte.cycle_clause.is_null() {
            return Err("CTE SEARCH / CYCLE clauses are not supported".to_string());
        }
        let name = cstr_to_string(cte.ctename)
            .ok_or_else(|| "CTE missing name".to_string())?;
        let extracted = extract_query_with_ctes(cte.ctequery as *mut pg_sys::Query, cte_stack)?;
        if let Some(frame) = cte_stack.last_mut() {
            frame.insert(name, extracted);
        }
    }
    Ok(())
}

fn extract_query_with_ctes(
    query: *mut pg_sys::Query,
    cte_stack: &mut Vec<HashMap<String, PgQuery>>,
) -> Result<PgQuery, String> {
    if query.is_null() {
        return Err("null pg_sys::Query pointer".to_string());
    }
    // SAFETY: `query` was returned by `pg_analyze_and_rewrite_fixedparams` and
    // stays alive for the duration of this synchronous extraction call.
    let q = unsafe { &*query };
    cte_stack.push(HashMap::new());
    let res = extract_query_body(q, cte_stack);
    cte_stack.pop();
    res
}

fn extract_query_body(
    q: &pg_sys::Query,
    cte_stack: &mut Vec<HashMap<String, PgQuery>>,
) -> Result<PgQuery, String> {
    if !q.cteList.is_null() && !q.hasRecursive && !q.hasModifyingCTE {
        extract_cte_list(q.cteList, cte_stack)?;
    }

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
                ressortgroupref: tle.ressortgroupref,
                expr_type_oid: expr_type_oid(tle.expr)?.to_u32(),
            });
        }
        let op = extract_set_op(q.setOperations, q.rtable, cte_stack)?;
        PgQueryBody::SetOp { op, output_columns }
    } else {
        let (from_list, where_qual) = if q.jointree.is_null() {
            (Vec::new(), None)
        } else {
            // SAFETY: `q.jointree` is non-null.
            let jt = unsafe { &*q.jointree };
            let mut froms = Vec::with_capacity(list_len(jt.fromlist));
            for node in list_iter_ptr::<pg_sys::Node>(jt.fromlist) {
                froms.push(extract_from_node(node, q.rtable, cte_stack)?);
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

    let window_clauses = extract_window_clauses(q.windowClause, q.targetList, q.rtable)?;
    let sort_clause = extract_sort_clause(q.sortClause, q.targetList)?;
    let limit_count = if q.limitCount.is_null() {
        None
    } else {
        Some(extract_expr(q.limitCount, q.rtable)?)
    };
    let limit_offset = if q.limitOffset.is_null() {
        None
    } else {
        Some(extract_expr(q.limitOffset, q.rtable)?)
    };

    Ok(PgQuery {
        is_select: q.commandType == pg_sys::CmdType::CMD_SELECT,
        has_window_funcs: q.hasWindowFuncs || !q.windowClause.is_null(),
        window_clauses,
        has_target_srfs: q.hasTargetSRFs,
        has_sub_links: q.hasSubLinks,
        has_distinct_on: q.hasDistinctOn,
        has_recursive: q.hasRecursive,
        has_modifying_cte: q.hasModifyingCTE,
        has_for_update: q.hasForUpdate,
        has_row_marks: !q.rowMarks.is_null(),
        has_row_security: q.hasRowSecurity,
        has_grouping_sets: !q.groupingSets.is_null(),
        group_distinct: q.groupDistinct,
        sort_clause,
        limit_count,
        limit_offset,
        limit_with_ties: q.limitOption == pg_sys::LimitOption::LIMIT_OPTION_WITH_TIES,
        has_aggs: q.hasAggs,
        has_distinct: !q.distinctClause.is_null(),
        body,
    })
}

fn extract_set_op(
    node: *mut pg_sys::Node,
    rtable: *mut pg_sys::List,
    cte_stack: &mut Vec<HashMap<String, PgQuery>>,
) -> Result<PgSetOp, String> {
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
                return Err("unexpected non-subquery leaf inside UNION".to_string());
            }
            Ok(PgSetOp::Leaf(Box::new(extract_query_with_ctes(
                rte.subquery,
                cte_stack,
            )?)))
        }
        pg_sys::NodeTag::T_SetOperationStmt => {
            // SAFETY: tag verified as `T_SetOperationStmt`.
            let setop = unsafe { &*(node as *const pg_sys::SetOperationStmt) };
            if setop.op != pg_sys::SetOperation::SETOP_UNION {
                return Ok(PgSetOp::Unsupported(format!("{:?}", setop.op)));
            }
            Ok(PgSetOp::Union {
                all: setop.all,
                left: Box::new(extract_set_op(setop.larg, rtable, cte_stack)?),
                right: Box::new(extract_set_op(setop.rarg, rtable, cte_stack)?),
            })
        }
        other => Ok(PgSetOp::Unsupported(format!("{other:?}"))),
    }
}

fn extract_rte_from(
    rtindex: i32,
    rte: &pg_sys::RangeTblEntry,
    cte_stack: &mut Vec<HashMap<String, PgQuery>>,
) -> Result<PgFromNode, String> {
    match rte.rtekind {
        pg_sys::RTEKind::RTE_RELATION => Ok(PgFromNode::Relation {
            rtindex,
            relid: rte.relid.to_u32(),
            has_tablesample: !rte.tablesample.is_null(),
        }),
        pg_sys::RTEKind::RTE_SUBQUERY => {
            if rte.lateral {
                return Err("LATERAL subqueries are not supported".to_string());
            }
            if rte.subquery.is_null() {
                return Err("unexpected null subquery in FROM clause".to_string());
            }
            Ok(PgFromNode::Subquery {
                rtindex,
                query: Box::new(extract_query_with_ctes(rte.subquery, cte_stack)?),
            })
        }
        pg_sys::RTEKind::RTE_CTE => {
            let name = cstr_to_string(rte.ctename)
                .ok_or_else(|| "CTE reference missing name".to_string())?;
            let level = cte_stack
                .len()
                .checked_sub(1 + rte.ctelevelsup as usize)
                .ok_or_else(|| format!("CTE '{name}' scope level out of range"))?;
            let query = cte_stack[level]
                .get(&name)
                .cloned()
                .ok_or_else(|| format!("unresolved CTE reference '{name}'"))?;
            Ok(PgFromNode::Subquery {
                rtindex,
                query: Box::new(query),
            })
        }
        other => Ok(PgFromNode::Unsupported(format!(
            "FROM item kind {other:?} (functions/VALUES in FROM are rejected)"
        ))),
    }
}

fn extract_from_node(
    node: *mut pg_sys::Node,
    rtable: *mut pg_sys::List,
    cte_stack: &mut Vec<HashMap<String, PgQuery>>,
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
            extract_rte_from(rtr.rtindex, rte, cte_stack)
        }
        pg_sys::NodeTag::T_JoinExpr => {
            // SAFETY: tag verified as `T_JoinExpr`.
            let j = unsafe { &*(node as *const pg_sys::JoinExpr) };
            let kind = match j.jointype {
                pg_sys::JoinType::JOIN_INNER => PgJoinKind::Inner,
                pg_sys::JoinType::JOIN_LEFT => PgJoinKind::Left,
                pg_sys::JoinType::JOIN_RIGHT => PgJoinKind::Right,
                pg_sys::JoinType::JOIN_FULL => PgJoinKind::Full,
                other => PgJoinKind::Unsupported(format!("{other:?}")),
            };
            let quals = if j.quals.is_null() {
                None
            } else {
                Some(extract_expr(j.quals, rtable)?)
            };
            Ok(PgFromNode::Join {
                kind,
                left: Box::new(extract_from_node(j.larg, rtable, cte_stack)?),
                right: Box::new(extract_from_node(j.rarg, rtable, cte_stack)?),
                quals,
            })
        }
        other => Ok(PgFromNode::Unsupported(format!("FROM tree node tag: {other:?}"))),
    }
}


pub(super) fn cstr_to_string(ptr: *const std::ffi::c_char) -> Option<String> {
    if ptr.is_null() {
        None
    } else {
        // SAFETY: PG catalog helpers return NUL-terminated C strings.
        Some(unsafe { CStr::from_ptr(ptr) }.to_string_lossy().into_owned())
    }
}

pub(super) fn get_rte(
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

pub(super) fn list_iter_ptr<T>(list: *mut pg_sys::List) -> impl Iterator<Item = *mut T> {
    let len = list_len(list);
    (0..len).map(move |i| list_nth_ptr::<T>(list, i))
}
