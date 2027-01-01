//! Exact PostgreSQL 18 `JSONB` value representation backed by [`PgNumeric`].
//!
//! Storage invariant: [`PgJsonb`] always holds valid canonical PG `jsonb_out`
//! UTF-8 text (object keys sorted by `(len, bytes)` with duplicates resolved
//! last-wins; numbers formatted with exact `PgNumeric` display scale).
//! SQL comparisons, `GROUP BY`, `DISTINCT`, and `JOIN` keys MUST use
//! [`PgJsonb::cmp_pg`] / [`PgJsonb::canonical_key`] so `1.0` equals `1.00`.

use std::cmp::Ordering;
use std::fmt::Write as _;

use rkyv::{Archive, Deserialize, Serialize};
use size_of::SizeOf;

use super::{PgNumeric, ValueError};

const MAX_JSONB_DEPTH: usize = 128;

/// Flat canonical PostgreSQL `JSONB` value stored as `jsonb_out` text.
#[derive(
    Clone, Default, Debug, Eq, PartialEq, Hash, SizeOf,
    Archive, Serialize, Deserialize, serde::Serialize, serde::Deserialize,
)]
#[archive_attr(derive(Eq, PartialEq))]
pub struct PgJsonb(String);

fn cmp_jsonb_text_total(a: &str, b: &str) -> Ordering {
    if a == b {
        return Ordering::Equal;
    }
    let va = JsonbVal::parse(a).expect("PgJsonb invariant guarantees valid JSON");
    let vb = JsonbVal::parse(b).expect("PgJsonb invariant guarantees valid JSON");
    va.cmp_pg_root(&vb).then_with(|| a.cmp(b))
}

impl PgJsonb {
    /// Parse arbitrary JSON text into canonical PG 18 `JSONB` text.
    pub fn parse(input: &str) -> Result<Self, ValueError> {
        Ok(JsonbVal::parse(input)?.to_pg_jsonb())
    }

    /// Canonical `jsonb_out` UTF-8 text.
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Parse back into the internal structured AST (guaranteed valid by invariant).
    pub(crate) fn to_val(&self) -> JsonbVal {
        JsonbVal::parse(&self.0).expect("PgJsonb invariant guarantees valid JSON")
    }

    /// Normalize all embedded numbers to canonical keys (`1.0` == `1.00`).
    pub fn canonical_key(&self) -> Self {
        let mut val = self.to_val();
        val.canonicalize_numbers();
        val.to_pg_jsonb()
    }

    /// Exact PostgreSQL 18 `compareJsonbContainers` B-tree ordering.
    pub fn cmp_pg(&self, other: &Self) -> Ordering {
        if self.0 == other.0 {
            return Ordering::Equal;
        }
        self.to_val().cmp_pg_root(&other.to_val())
    }
}

impl PartialOrd for PgJsonb {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}
impl Ord for PgJsonb {
    fn cmp(&self, other: &Self) -> Ordering { cmp_jsonb_text_total(&self.0, &other.0) }
}
impl PartialOrd for ArchivedPgJsonb {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}
impl Ord for ArchivedPgJsonb {
    fn cmp(&self, other: &Self) -> Ordering { cmp_jsonb_text_total(self.0.as_str(), other.0.as_str()) }
}
impl ArchivedPgJsonb {
    /// Compare archived `PgJsonb` against unarchived `PgJsonb` matching `PgJsonb::cmp`.
    pub fn cmp_unarchived(&self, other: &PgJsonb) -> Ordering {
        cmp_jsonb_text_total(self.0.as_str(), other.0.as_str())
    }
}

/// PostgreSQL internal `JsonbContainer` object-key storage order: `(len, bytes)`.
pub(crate) fn cmp_pg_str(a: &str, b: &str) -> Ordering {
    a.len().cmp(&b.len()).then_with(|| a.as_bytes().cmp(b.as_bytes()))
}

/// Internal structured AST for exact PG 18 JSONB manipulation.
#[derive(Clone, Debug)]
pub(crate) enum JsonbVal {
    Null,
    Bool(bool),
    Number(PgNumeric),
    String(String),
    Array(Vec<JsonbVal>),
    Object(Vec<(String, JsonbVal)>),
}

impl JsonbVal {
    pub(crate) fn parse(input: &str) -> Result<Self, ValueError> {
        let mut p = Parser { bytes: input.as_bytes(), pos: 0 };
        p.skip_ws();
        let val = p.parse_value(0)?;
        p.skip_ws();
        if p.pos != p.bytes.len() {
            return Err(jsonb_err("trailing characters after JSON value"));
        }
        Ok(val)
    }

    pub(crate) fn to_pg_jsonb(&self) -> PgJsonb {
        let mut out = String::new();
        self.write_to(&mut out);
        PgJsonb(out)
    }

    pub(crate) fn canonicalize_numbers(&mut self) {
        match self {
            Self::Number(n) => *n = n.canonical_key(),
            Self::Array(elems) => elems.iter_mut().for_each(Self::canonicalize_numbers),
            Self::Object(pairs) => pairs.iter_mut().for_each(|(_, v)| v.canonicalize_numbers()),
            Self::Null | Self::Bool(_) | Self::String(_) => {}
        }
    }

    /// Sort & deduplicate object pairs in place (last duplicate wins).
    pub(crate) fn normalize_object_pairs(pairs: &mut Vec<(String, JsonbVal)>) {
        if pairs.len() <= 1 {
            return;
        }
        pairs.sort_by(|a, b| cmp_pg_str(&a.0, &b.0));
        let mut write = 0usize;
        for read in 0..pairs.len() {
            let is_last = read + 1 == pairs.len() || pairs[read].0 != pairs[read + 1].0;
            if is_last {
                pairs.swap(write, read);
                write += 1;
            }
        }
        pairs.truncate(write);
    }

    fn root_rank(&self) -> u8 {
        match self {
            Self::Array(a) if a.is_empty() => 0,
            Self::Null | Self::String(_) | Self::Number(_) | Self::Bool(_) => 1,
            Self::Array(_) => 2,
            Self::Object(_) => 3,
        }
    }

    const fn nested_rank(&self) -> u8 {
        match self {
            Self::Null => 0,
            Self::String(_) => 1,
            Self::Number(_) => 2,
            Self::Bool(_) => 3,
            Self::Array(_) => 4,
            Self::Object(_) => 5,
        }
    }

    /// Root-level PostgreSQL 18 `compareJsonbContainers` B-tree ordering
    /// (where root scalars are wrapped in 1-element `rawScalar = true` arrays,
    /// placing empty `[]` (`nElems = 0`) strictly before all root scalars).
    pub(crate) fn cmp_pg_root(&self, other: &Self) -> Ordering {
        let ord = self.root_rank().cmp(&other.root_rank());
        if ord != Ordering::Equal {
            return ord;
        }
        match (self, other) {
            (Self::Array(a), Self::Array(b)) => cmp_pg_arrays(a, b),
            (Self::Object(a), Self::Object(b)) => cmp_pg_objects(a, b),
            _ => self.cmp_pg_nested(other),
        }
    }

    /// Nested-element PostgreSQL 18 `compareJsonbContainers` / `compareJsonbScalarValue` ordering.
    fn cmp_pg_nested(&self, other: &Self) -> Ordering {
        let ord = self.nested_rank().cmp(&other.nested_rank());
        if ord != Ordering::Equal {
            return ord;
        }
        match (self, other) {
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::String(a), Self::String(b)) => a.as_bytes().cmp(b.as_bytes()),
            (Self::Number(a), Self::Number(b)) => a.cmp_value(b),
            (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
            (Self::Array(a), Self::Array(b)) => cmp_pg_arrays(a, b),
            (Self::Object(a), Self::Object(b)) => cmp_pg_objects(a, b),
            _ => unreachable!("matched jsonb nested ranks must match variants"),
        }
    }

    fn write_to(&self, out: &mut String) {
        match self {
            Self::Null => out.push_str("null"),
            Self::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            Self::Number(n) => out.push_str(&n.to_pg_string()),
            Self::String(s) => write_json_string(s, out),
            Self::Array(elems) => {
                out.push('[');
                for (i, e) in elems.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    e.write_to(out);
                }
                out.push(']');
            }
            Self::Object(pairs) => {
                out.push('{');
                for (i, (k, v)) in pairs.iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    write_json_string(k, out);
                    out.push_str(": ");
                    v.write_to(out);
                }
                out.push('}');
            }
        }
    }
}

fn cmp_pg_arrays(a: &[JsonbVal], b: &[JsonbVal]) -> Ordering {
    a.len().cmp(&b.len()).then_with(|| {
        a.iter()
            .zip(b.iter())
            .map(|(ea, eb)| ea.cmp_pg_nested(eb))
            .find(|&ord| ord != Ordering::Equal)
            .unwrap_or(Ordering::Equal)
    })
}

fn cmp_pg_objects(a: &[(String, JsonbVal)], b: &[(String, JsonbVal)]) -> Ordering {
    a.len().cmp(&b.len()).then_with(|| {
        a.iter()
            .zip(b.iter())
            .map(|((ka, va), (kb, vb))| {
                ka.as_bytes().cmp(kb.as_bytes()).then_with(|| va.cmp_pg_nested(vb))
            })
            .find(|&ord| ord != Ordering::Equal)
            .unwrap_or(Ordering::Equal)
    })
}

fn jsonb_err(msg: impl Into<String>) -> ValueError {
    ValueError::InvalidValue { ty: "jsonb", detail: msg.into() }
}

fn write_json_string(s: &str, out: &mut String) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0C}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

struct Parser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Parser<'a> {
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn skip_ws(&mut self) {
        while let Some(b) = self.peek() {
            if !matches!(b, b' ' | b'\t' | b'\n' | b'\r') {
                break;
            }
            self.pos += 1;
        }
    }

    fn expect_bytes(&mut self, lit: &[u8]) -> Result<(), ValueError> {
        if self.bytes.get(self.pos..self.pos + lit.len()) == Some(lit) {
            self.pos += lit.len();
            Ok(())
        } else {
            Err(jsonb_err("invalid JSON token"))
        }
    }

    fn parse_value(&mut self, depth: usize) -> Result<JsonbVal, ValueError> {
        if depth > MAX_JSONB_DEPTH {
            return Err(jsonb_err("JSON nesting depth exceeds limit"));
        }
        self.skip_ws();
        match self.peek() {
            Some(b'n') => self.expect_bytes(b"null").map(|_| JsonbVal::Null),
            Some(b't') => self.expect_bytes(b"true").map(|_| JsonbVal::Bool(true)),
            Some(b'f') => self.expect_bytes(b"false").map(|_| JsonbVal::Bool(false)),
            Some(b'"') => self.parse_string().map(JsonbVal::String),
            Some(b'[') => self.parse_array(depth + 1),
            Some(b'{') => self.parse_object(depth + 1),
            Some(b'-' | b'0'..=b'9') => self.parse_number(),
            _ => Err(jsonb_err("unexpected token in JSON input")),
        }
    }

    fn parse_array(&mut self, depth: usize) -> Result<JsonbVal, ValueError> {
        self.pos += 1;
        self.skip_ws();
        let mut elems = Vec::new();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(JsonbVal::Array(elems));
        }
        loop {
            elems.push(self.parse_value(depth)?);
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b']') => {
                    self.pos += 1;
                    return Ok(JsonbVal::Array(elems));
                }
                _ => return Err(jsonb_err("expected ',' or ']' in JSON array")),
            }
        }
    }

    fn parse_object(&mut self, depth: usize) -> Result<JsonbVal, ValueError> {
        self.pos += 1;
        self.skip_ws();
        let mut pairs = Vec::new();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(JsonbVal::Object(pairs));
        }
        loop {
            self.skip_ws();
            if self.peek() != Some(b'"') {
                return Err(jsonb_err("expected string key in JSON object"));
            }
            let key = self.parse_string()?;
            self.skip_ws();
            self.expect_bytes(b":")?;
            let val = self.parse_value(depth)?;
            pairs.push((key, val));
            self.skip_ws();
            match self.peek() {
                Some(b',') => self.pos += 1,
                Some(b'}') => {
                    self.pos += 1;
                    JsonbVal::normalize_object_pairs(&mut pairs);
                    return Ok(JsonbVal::Object(pairs));
                }
                _ => return Err(jsonb_err("expected ',' or '}' in JSON object")),
            }
        }
    }

    fn parse_string(&mut self) -> Result<String, ValueError> {
        self.pos += 1;
        let mut out = String::new();
        let mut start = self.pos;
        while let Some(b) = self.peek() {
            if b == b'"' {
                out.push_str(self.slice_utf8(start, self.pos)?);
                self.pos += 1;
                return Ok(out);
            }
            if b < 0x20 {
                return Err(jsonb_err("unescaped control character in JSON string"));
            }
            if b == b'\\' {
                out.push_str(self.slice_utf8(start, self.pos)?);
                self.pos += 1;
                out.push(self.parse_escape()?);
                start = self.pos;
                continue;
            }
            self.pos += 1;
        }
        Err(jsonb_err("unterminated JSON string"))
    }

    fn slice_utf8(&self, start: usize, end: usize) -> Result<&'a str, ValueError> {
        std::str::from_utf8(&self.bytes[start..end])
            .map_err(|_| jsonb_err("invalid UTF-8 in JSON string"))
    }

    fn parse_escape(&mut self) -> Result<char, ValueError> {
        let esc = self.peek().ok_or_else(|| jsonb_err("unterminated escape"))?;
        self.pos += 1;
        match esc {
            b'"' => Ok('"'),
            b'\\' => Ok('\\'),
            b'/' => Ok('/'),
            b'b' => Ok('\u{08}'),
            b'f' => Ok('\u{0C}'),
            b'n' => Ok('\n'),
            b'r' => Ok('\r'),
            b't' => Ok('\t'),
            b'u' => self.parse_unicode_escape(),
            _ => Err(jsonb_err("invalid escape sequence in JSON string")),
        }
    }

    fn parse_hex4(&mut self) -> Result<u16, ValueError> {
        let slice = self
            .bytes
            .get(self.pos..self.pos + 4)
            .ok_or_else(|| jsonb_err("truncated \\uXXXX escape"))?;
        let s = std::str::from_utf8(slice).map_err(|_| jsonb_err("invalid \\uXXXX escape"))?;
        self.pos += 4;
        u16::from_str_radix(s, 16).map_err(|_| jsonb_err("invalid hex in \\uXXXX escape"))
    }

    fn parse_unicode_escape(&mut self) -> Result<char, ValueError> {
        let code = self.parse_hex4()?;
        if code == 0 {
            return Err(jsonb_err("\\u0000 cannot be converted to text in jsonb"));
        }
        if (0xD800..=0xDBFF).contains(&code) {
            self.expect_bytes(b"\\u")?;
            let low = self.parse_hex4()?;
            if !(0xDC00..=0xDFFF).contains(&low) {
                return Err(jsonb_err("invalid UTF-16 low surrogate"));
            }
            let cp = 0x10000 + (((code as u32 - 0xD800) << 10) | (low as u32 - 0xDC00));
            return char::from_u32(cp).ok_or_else(|| jsonb_err("invalid Unicode scalar"));
        }
        if (0xDC00..=0xDFFF).contains(&code) {
            return Err(jsonb_err("unpaired UTF-16 low surrogate"));
        }
        char::from_u32(code as u32).ok_or_else(|| jsonb_err("invalid Unicode scalar"))
    }

    fn eat_digits(&mut self) -> bool {
        let start = self.pos;
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.pos += 1;
        }
        self.pos > start
    }

    fn parse_number(&mut self) -> Result<JsonbVal, ValueError> {
        let start = self.pos;
        if self.peek() == Some(b'-') {
            self.pos += 1;
        }
        match self.peek() {
            Some(b'0') => self.pos += 1,
            Some(b'1'..=b'9') => {
                self.eat_digits();
            }
            _ => return Err(jsonb_err("invalid JSON number")),
        }
        if self.peek() == Some(b'.') {
            self.pos += 1;
            if !self.eat_digits() {
                return Err(jsonb_err("missing digits after decimal point"));
            }
        }
        if matches!(self.peek(), Some(b'e' | b'E')) {
            self.pos += 1;
            if matches!(self.peek(), Some(b'+' | b'-')) {
                self.pos += 1;
            }
            if !self.eat_digits() {
                return Err(jsonb_err("missing digits in JSON exponent"));
            }
        }
        let s = self.slice_utf8(start, self.pos)?;
        PgNumeric::parse(s).map(JsonbVal::Number)
    }
}

#[cfg(test)]
#[path = "jsonb_tests.rs"]
mod tests;
