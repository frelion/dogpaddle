//! Safe, owned Rust representation of the analyzed & rewritten PostgreSQL 18
//! `Query` tree. Contains **zero** `unsafe` or raw `pg_sys` pointers.

/// Sort item extracted from PostgreSQL `Query::sortClause`.
#[derive(Debug, Clone)]
pub struct PgSortItem {
    pub ressortgroupref: u32,
    pub desc: bool,
    pub nulls_first: bool,
    pub op_name: String,
    pub op_volatile: u8,
    pub expr_type_oid: u32,
    pub collation_is_c: bool,
}

/// Window clause extracted from PostgreSQL `Query::windowClause`.
#[derive(Debug, Clone)]
pub struct PgWindowClause {
    pub winref: u32,
    pub partition_refs: Vec<u32>,
    pub order_clause: Vec<PgSortItem>,
    pub frame_options: i32,
    pub start_offset: Option<PgExpr>,
    pub end_offset: Option<PgExpr>,
}

impl PgWindowClause {
    pub fn has_custom_frame(&self) -> bool {
        (self.frame_options & super::FRAMEOPTION_NONDEFAULT) != 0
            || self.start_offset.is_some()
            || self.end_offset.is_some()
    }
}

/// Window function call metadata extracted from `pg_sys::WindowFunc`.
#[derive(Debug, Clone)]
pub struct PgWindowFuncInfo {
    pub name: String,
    pub winref: u32,
    pub result_type_oid: u32,
    pub input_collation_is_c: bool,
    pub args: Vec<(PgExpr, u32)>,
    pub filter: Option<Box<PgExpr>>,
    pub is_star: bool,
    pub is_agg: bool,
}

/// Analyzed PostgreSQL `Query` snapshot extracted from `pg_sys::Query`.
#[derive(Debug, Clone)]
pub struct PgQuery {
    pub is_select: bool,
    pub has_window_funcs: bool,
    pub window_clauses: Vec<PgWindowClause>,
    pub has_target_srfs: bool,
    pub has_sub_links: bool,
    pub has_distinct_on: bool,
    pub has_recursive: bool,
    pub has_modifying_cte: bool,
    pub has_for_update: bool,
    pub has_row_marks: bool,
    pub has_row_security: bool,
    pub has_grouping_sets: bool,
    pub group_distinct: bool,
    pub sort_clause: Vec<PgSortItem>,
    pub limit_count: Option<PgExpr>,
    pub limit_offset: Option<PgExpr>,
    pub limit_with_ties: bool,
    pub has_aggs: bool,
    pub has_distinct: bool,
    pub body: PgQueryBody,
}

#[derive(Debug, Clone)]
pub enum PgQueryBody {
    SetOp {
        op: PgSetOp,
        output_columns: Vec<PgOutputColumn>,
    },
    Select {
        from_list: Vec<PgFromNode>,
        where_qual: Option<PgExpr>,
        target_list: Vec<PgTargetEntry>,
        group_clause: Vec<u32>,
        having_qual: Option<PgExpr>,
    },
}

#[derive(Debug, Clone)]
pub struct PgOutputColumn {
    pub resno: i16,
    pub resname: Option<String>,
    pub ressortgroupref: u32,
    pub expr_type_oid: u32,
}

#[derive(Debug, Clone)]
pub struct PgTargetEntry {
    pub resno: i16,
    pub resname: Option<String>,
    pub resjunk: bool,
    pub ressortgroupref: u32,
    pub expr: PgExpr,
    pub expr_type_oid: u32,
}

#[derive(Debug, Clone)]
pub enum PgSetOp {
    Leaf(Box<PgQuery>),
    Union {
        all: bool,
        left: Box<PgSetOp>,
        right: Box<PgSetOp>,
    },
    Unsupported(String),
}

#[derive(Debug, Clone)]
pub enum PgJoinKind {
    Inner,
    Left,
    Right,
    Full,
    Unsupported(String),
}

#[derive(Debug, Clone)]
pub enum PgFromNode {
    Relation {
        rtindex: i32,
        relid: u32,
        has_tablesample: bool,
    },
    Subquery {
        rtindex: i32,
        query: Box<PgQuery>,
    },
    Join {
        kind: PgJoinKind,
        left: Box<PgFromNode>,
        right: Box<PgFromNode>,
        quals: Option<PgExpr>,
    },
    Unsupported(String),
}

#[derive(Debug, Clone)]
pub struct PgOpInfo {
    pub name: String,
    pub is_distinct: bool,
    pub is_nullif: bool,
    pub volatile: u8,
    pub returns_set: bool,
    pub result_type_oid: u32,
    pub left_input_type_oid: u32,
    pub right_input_type_oid: u32,
    pub input_collation_is_c: bool,
    pub args: Vec<PgExpr>,
}

#[derive(Debug, Clone)]
pub struct PgFuncInfo {
    pub name: String,
    pub volatile: u8,
    pub returns_set: bool,
    pub is_variadic: bool,
    pub is_cast: bool,
    pub input_collation_is_c: bool,
    pub result_type_oid: u32,
    pub arg_type_oids: Vec<u32>,
    pub args: Vec<PgExpr>,
}

#[derive(Debug, Clone)]
pub struct PgAggInfo {
    pub name: String,
    pub outer_level: bool,
    pub filter: Option<Box<PgExpr>>,
    pub has_order: bool,
    pub has_direct_args: bool,
    pub is_variadic: bool,
    pub is_distinct: bool,
    pub is_star: bool,
    pub input_collation_is_c: bool,
    pub result_type_oid: u32,
    pub args: Vec<(PgExpr, u32)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgBoolOp {
    Not,
    And,
    Or,
    Unsupported,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgNullTest {
    IsNull,
    IsNotNull,
    Unsupported,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PgBoolTest {
    IsTrue,
    IsNotTrue,
    IsFalse,
    IsNotFalse,
    IsUnknown,
    IsNotUnknown,
    Unsupported,
}

#[derive(Debug, Clone)]
pub enum PgExpr {
    Var {
        rtindex: i32,
        attnum: i16,
        type_oid: u32,
    },
    Const {
        type_oid: u32,
        text: Option<String>,
    },
    Relabel {
        arg: Box<PgExpr>,
        src_type_oid: u32,
        result_type_oid: u32,
    },
    CaseTest,
    Op(PgOpInfo),
    Bool {
        op: PgBoolOp,
        args: Vec<PgExpr>,
    },
    NullTest {
        kind: PgNullTest,
        arg_is_row: bool,
        arg: Box<PgExpr>,
    },
    BoolTest {
        kind: PgBoolTest,
        arg: Box<PgExpr>,
    },
    Case {
        result_type_oid: u32,
        arg: Option<Box<PgExpr>>,
        when_then: Vec<(PgExpr, PgExpr)>,
        def_result: Option<Box<PgExpr>>,
    },
    Coalesce {
        result_type_oid: u32,
        args: Vec<PgExpr>,
    },
    MinMax {
        is_greatest: bool,
        result_type_oid: u32,
        input_collation_is_c: bool,
        args: Vec<PgExpr>,
    },
    Func(PgFuncInfo),
    Agg(PgAggInfo),
    WindowFunc(PgWindowFuncInfo),
    Array {
        elem_type_oid: u32,
        elements: Vec<PgExpr>,
    },
    ScalarArrayOp {
        op_name: String,
        volatile: u8,
        input_collation_is_c: bool,
        left_type_oid: u32,
        use_or: bool,
        lhs: Box<PgExpr>,
        elements: Vec<PgExpr>,
    },
    Unsupported(String),
}
