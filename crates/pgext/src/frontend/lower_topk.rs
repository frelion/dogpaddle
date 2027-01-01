//! Lowering helpers for first-class `PlanNode::TopK` (`ORDER BY ... LIMIT K [OFFSET M]`).

use dogpaddle_core::plan::{Expr, PlanNode, SortKeySpec};
use dogpaddle_core::types::PgType;

use crate::kernel::pg_ast::{
    PROVOLATILE_IMMUTABLE, PgExpr, PgOutputColumn, PgQuery, PgSortItem,
};

use super::catalog_meta::pg_oid_to_type;
use super::lower_ops::require_c_collation;

pub(super) fn unwrap_int_casts(mut expr: &PgExpr) -> &PgExpr {
    loop {
        match expr {
            PgExpr::Relabel { arg, .. } => expr = arg,
            PgExpr::Func(f)
                if f.is_cast
                    && f.args.len() == 1
                    && matches!(f.result_type_oid, 20 | 21 | 23) =>
            {
                expr = &f.args[0];
            }
            _ => return expr,
        }
    }
}

pub(super) fn parse_const_nonneg_usize(expr: &PgExpr, label: &str) -> Result<usize, String> {
    let expr = unwrap_int_casts(expr);
    let PgExpr::Const { type_oid, text } = expr else {
        return Err(format!("dynamic {label} expression is not supported in Top-K"));
    };
    let Some(raw) = text else {
        return Err(format!("{label} NULL is not supported in Top-K"));
    };
    let v = match *type_oid {
        20 | 21 | 23 => raw
            .parse::<i64>()
            .map_err(|_| format!("invalid {label} integer '{raw}'"))?,
        other => {
            return Err(format!(
                "unsupported {label} type oid={other} (expected integer constant)"
            ));
        }
    };
    if v < 0 {
        return Err(format!("{label} must not be negative (got {v})"));
    }
    usize::try_from(v).map_err(|_| format!("{label} value {v} overflows usize"))
}

pub(super) fn validate_sort_item(item: &PgSortItem) -> Result<(), String> {
    if item.op_volatile != PROVOLATILE_IMMUTABLE {
        return Err(format!(
            "ORDER BY operator '{}' is not IMMUTABLE",
            item.op_name
        ));
    }
    if !matches!(item.op_name.as_str(), "<" | ">") {
        return Err(format!(
            "ORDER BY operator '{}' is not supported (expected '<' or '>')",
            item.op_name
        ));
    }
    let ty = pg_oid_to_type(item.expr_type_oid)?;
    let ordered = matches!(
        ty,
        PgType::Bool
            | PgType::Int2
            | PgType::Int4
            | PgType::Int8
            | PgType::Numeric
            | PgType::Date
            | PgType::Timestamp
            | PgType::Timestamptz
            | PgType::Uuid
            | PgType::Text
            | PgType::Bytea
    );
    if !ordered {
        return Err(format!("ORDER BY type {ty:?} is not supported"));
    }
    if ty == PgType::Text {
        require_c_collation("ORDER BY", item.collation_is_c)?;
    }
    Ok(())
}

pub(super) fn parse_topk_bounds(q: &PgQuery) -> Result<Option<(usize, usize)>, String> {
    if q.sort_clause.is_empty() {
        return Ok(None);
    }
    let limit_expr = q
        .limit_count
        .as_ref()
        .ok_or_else(|| "ORDER BY without LIMIT is not supported".to_string())?;
    let limit = parse_const_nonneg_usize(limit_expr, "LIMIT")?;
    let offset = match q.limit_offset.as_ref() {
        Some(off) => parse_const_nonneg_usize(off, "OFFSET")?,
        None => 0,
    };
    offset
        .checked_add(limit)
        .ok_or_else(|| "LIMIT + OFFSET overflow".to_string())?;
    for item in &q.sort_clause {
        validate_sort_item(item)?;
    }
    Ok(Some((limit, offset)))
}

pub(super) fn wrap_topk(
    input: PlanNode,
    order_by: Vec<SortKeySpec>,
    limit: usize,
    offset: usize,
    visible_len: usize,
    has_junk_cols: bool,
) -> PlanNode {
    let topk = PlanNode::TopK {
        input: Box::new(input),
        partition_by: Vec::new(),
        order_by,
        limit,
        offset,
        emit_rank: false,
    };
    if !has_junk_cols {
        return topk;
    }
    PlanNode::Project {
        input: Box::new(topk),
        exprs: (0..visible_len).map(Expr::Column).collect(),
    }
}

pub(super) fn apply_distinct_and_topk(
    mut plan: PlanNode,
    has_distinct: bool,
    topk_bounds: Option<(usize, usize)>,
    sort_refs: Vec<(usize, bool, bool)>,
    output_len: usize,
    has_junk: bool,
) -> Result<PlanNode, String> {
    if has_distinct {
        if has_junk {
            return Err(
                "SELECT DISTINCT with ORDER BY expression not in SELECT list is not supported"
                    .to_string(),
            );
        }
        plan = PlanNode::Distinct {
            input: Box::new(plan),
        };
    }
    if let Some((limit, offset)) = topk_bounds {
        let order_by = sort_refs
            .into_iter()
            .map(|(idx, desc, nulls_first)| SortKeySpec {
                expr: Expr::Column(idx),
                desc,
                nulls_first,
            })
            .collect();
        plan = wrap_topk(plan, order_by, limit, offset, output_len, has_junk);
    }
    Ok(plan)
}

pub(super) fn setop_order_by(
    sort_clause: &[PgSortItem],
    output_columns: &[PgOutputColumn],
) -> Result<Vec<SortKeySpec>, String> {
    let mut order_by = Vec::with_capacity(sort_clause.len());
    for item in sort_clause {
        let pos = output_columns
            .iter()
            .position(|c| c.ressortgroupref == item.ressortgroupref)
            .ok_or_else(|| {
                format!(
                    "ORDER BY column (ressortgroupref={}) not found in UNION output",
                    item.ressortgroupref
                )
            })?;
        order_by.push(SortKeySpec {
            expr: Expr::Column(pos),
            desc: item.desc,
            nulls_first: item.nulls_first,
        });
    }
    Ok(order_by)
}

type SelectSortEntries<'a> = (
    Vec<&'a crate::kernel::pg_ast::PgTargetEntry>,
    Vec<(usize, bool, bool)>,
);

pub(super) fn select_sort_entries<'a>(
    sort_clause: &[PgSortItem],
    target_list: &'a [crate::kernel::pg_ast::PgTargetEntry],
) -> Result<SelectSortEntries<'a>, String> {
    let visible: Vec<_> = target_list.iter().filter(|t| !t.resjunk).collect();
    let mut junk: Vec<&crate::kernel::pg_ast::PgTargetEntry> = Vec::new();
    let mut sort_refs = Vec::with_capacity(sort_clause.len());
    for item in sort_clause {
        if let Some(pos) = visible
            .iter()
            .position(|t| t.ressortgroupref == item.ressortgroupref)
        {
            sort_refs.push((pos, item.desc, item.nulls_first));
            continue;
        }
        if let Some(jpos) = junk
            .iter()
            .position(|t| t.ressortgroupref == item.ressortgroupref)
        {
            sort_refs.push((visible.len() + jpos, item.desc, item.nulls_first));
            continue;
        }
        let tle = target_list
            .iter()
            .find(|t| t.ressortgroupref == item.ressortgroupref)
            .ok_or_else(|| {
                format!(
                    "missing TargetEntry for ORDER BY ressortgroupref={}",
                    item.ressortgroupref
                )
            })?;
        let idx = visible.len() + junk.len();
        junk.push(tle);
        sort_refs.push((idx, item.desc, item.nulls_first));
    }
    Ok((junk, sort_refs))
}
