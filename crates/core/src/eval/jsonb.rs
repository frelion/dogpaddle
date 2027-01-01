//! Exact PostgreSQL 18 `JSONB` operators, functions, and casts.

use std::cmp::Ordering;

use crate::types::jsonb::{JsonbVal, cmp_pg_str};
use crate::types::{PgJsonb, PgNumeric, PgType, Value};

use super::EvalError;

fn mismatch(op: &'static str, detail: String) -> EvalError {
    EvalError::TypeMismatch { op, detail }
}

fn resolve_array_idx(len: usize, idx: i32) -> Option<usize> {
    let pos = if idx < 0 {
        len as i64 + i64::from(idx)
    } else {
        i64::from(idx)
    };
    if pos < 0 || pos >= len as i64 {
        None
    } else {
        Some(pos as usize)
    }
}

fn obj_get<'a>(pairs: &'a [(String, JsonbVal)], key: &str) -> Option<&'a JsonbVal> {
    pairs
        .binary_search_by(|(k, _)| cmp_pg_str(k, key))
        .ok()
        .map(|i| &pairs[i].1)
}

fn extract_one(val: &JsonbVal, key: &Value) -> Option<JsonbVal> {
    match (val, key) {
        (JsonbVal::Object(pairs), Value::Text(k)) => obj_get(pairs, k).cloned(),
        (JsonbVal::Array(elems), Value::Int32(i)) => {
            resolve_array_idx(elems.len(), *i).map(|p| elems[p].clone())
        }
        _ => None,
    }
}

fn extract_one_path(val: &JsonbVal, step: &str) -> Option<JsonbVal> {
    match val {
        JsonbVal::Object(pairs) => obj_get(pairs, step).cloned(),
        JsonbVal::Array(elems) => {
            let idx = step.parse::<i32>().ok()?;
            resolve_array_idx(elems.len(), idx).map(|p| elems[p].clone())
        }
        _ => None,
    }
}

fn format_extracted(val: Option<JsonbVal>, as_text: bool) -> Value {
    let Some(v) = val else {
        return Value::Null;
    };
    if !as_text {
        return Value::Jsonb(v.to_pg_jsonb());
    }
    match v {
        JsonbVal::Null => Value::Null,
        JsonbVal::String(s) => Value::Text(s),
        other => Value::Text(other.to_pg_jsonb().as_str().to_string()),
    }
}

pub(super) fn eval_jsonb_get(lv: Value, rv: Value, as_text: bool) -> Result<Value, EvalError> {
    let Value::Jsonb(j) = lv else {
        return Err(mismatch("jsonb->", format!("expected jsonb lhs, got {lv:?}")));
    };
    if !matches!(rv, Value::Text(_) | Value::Int32(_)) {
        return Err(mismatch("jsonb->", format!("unsupported rhs {rv:?}")));
    }
    Ok(format_extracted(extract_one(&j.to_val(), &rv), as_text))
}

pub(super) fn eval_jsonb_path(args: Vec<Value>, as_text: bool) -> Result<Value, EvalError> {
    let Some((first, path)) = args.split_first() else {
        return Err(EvalError::InvalidArgument("jsonb path expects at least 1 arg".into()));
    };
    if first.is_null() || path.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    let Value::Jsonb(j) = first else {
        return Err(mismatch("jsonb#>", format!("expected jsonb lhs, got {first:?}")));
    };
    let mut cur = j.to_val();
    for step in path {
        let Value::Text(s) = step else {
            return Err(mismatch("jsonb#>", format!("path element must be text, got {step:?}")));
        };
        let Some(next) = extract_one_path(&cur, s) else {
            return Ok(Value::Null);
        };
        cur = next;
    }
    Ok(format_extracted(Some(cur), as_text))
}

fn is_primitive_scalar(v: &JsonbVal) -> bool {
    matches!(
        v,
        JsonbVal::Number(_) | JsonbVal::String(_) | JsonbVal::Bool(_) | JsonbVal::Null
    )
}

fn contains_val(a: &JsonbVal, b: &JsonbVal, top_level: bool) -> bool {
    match (a, b) {
        (JsonbVal::Object(ap), JsonbVal::Object(bp)) => bp
            .iter()
            .all(|(k, bv)| obj_get(ap, k).is_some_and(|av| contains_val(av, bv, false))),
        (JsonbVal::Array(ae), JsonbVal::Array(be)) => be
            .iter()
            .all(|bv| ae.iter().any(|av| contains_val(av, bv, false))),
        (JsonbVal::Array(ae), scalar) if top_level && is_primitive_scalar(scalar) => {
            ae.iter().any(|av| contains_val(av, scalar, false))
        }
        (JsonbVal::Number(an), JsonbVal::Number(bn)) => an.cmp_value(bn) == Ordering::Equal,
        (JsonbVal::String(as_), JsonbVal::String(bs)) => as_ == bs,
        (JsonbVal::Bool(ab), JsonbVal::Bool(bb)) => ab == bb,
        (JsonbVal::Null, JsonbVal::Null) => true,
        _ => false,
    }
}

pub(super) fn eval_jsonb_contains(lv: Value, rv: Value, swap: bool) -> Result<Value, EvalError> {
    let (Value::Jsonb(a), Value::Jsonb(b)) = (lv, rv) else {
        return Err(mismatch("jsonb@>", "both operands must be jsonb".into()));
    };
    let (av, bv) = (a.to_val(), b.to_val());
    let ok = if swap {
        contains_val(&bv, &av, true)
    } else {
        contains_val(&av, &bv, true)
    };
    Ok(Value::Bool(ok))
}

fn exists_key(val: &JsonbVal, key: &str) -> bool {
    match val {
        JsonbVal::Object(pairs) => obj_get(pairs, key).is_some(),
        JsonbVal::Array(elems) => elems.iter().any(|e| matches!(e, JsonbVal::String(s) if s == key)),
        JsonbVal::String(s) => s == key,
        _ => false,
    }
}

pub(super) fn eval_jsonb_exists(lv: Value, rv: Value) -> Result<Value, EvalError> {
    let (Value::Jsonb(j), Value::Text(k)) = (lv, rv) else {
        return Err(mismatch("jsonb?", "expected (jsonb, text)".into()));
    };
    Ok(Value::Bool(exists_key(&j.to_val(), &k)))
}

pub(super) fn eval_jsonb_exists_multi(args: Vec<Value>, all: bool) -> Result<Value, EvalError> {
    let Some((first, keys)) = args.split_first() else {
        return Err(EvalError::InvalidArgument("jsonb ?|/?& expects lhs".into()));
    };
    if first.is_null() {
        return Ok(Value::Null);
    }
    let Value::Jsonb(j) = first else {
        return Err(mismatch("jsonb?|", format!("expected jsonb lhs, got {first:?}")));
    };
    let val = j.to_val();
    for k in keys {
        if k.is_null() {
            if all {
                return Ok(Value::Bool(false));
            }
            continue;
        }
        let Value::Text(s) = k else {
            return Err(mismatch("jsonb?|", format!("expected text key, got {k:?}")));
        };
        let hit = exists_key(&val, s);
        if !all && hit {
            return Ok(Value::Bool(true));
        }
        if all && !hit {
            return Ok(Value::Bool(false));
        }
    }
    Ok(Value::Bool(all))
}

pub(super) fn eval_jsonb_concat(a: PgJsonb, b: PgJsonb) -> Value {
    let merged = match (a.to_val(), b.to_val()) {
        (JsonbVal::Object(mut ap), JsonbVal::Object(bp)) => {
            ap.extend(bp);
            JsonbVal::normalize_object_pairs(&mut ap);
            JsonbVal::Object(ap)
        }
        (JsonbVal::Array(mut ae), JsonbVal::Array(be)) => {
            ae.extend(be);
            JsonbVal::Array(ae)
        }
        (JsonbVal::Array(mut ae), other) => {
            ae.push(other);
            JsonbVal::Array(ae)
        }
        (other, JsonbVal::Array(mut be)) => {
            be.insert(0, other);
            JsonbVal::Array(be)
        }
        (lhs, rhs) => JsonbVal::Array(vec![lhs, rhs]),
    };
    Value::Jsonb(merged.to_pg_jsonb())
}

fn delete_one(val: &mut JsonbVal, key: &Value) -> Result<(), EvalError> {
    match (val, key) {
        (JsonbVal::Object(pairs), Value::Text(k)) => {
            if let Ok(pos) = pairs.binary_search_by(|(pk, _)| cmp_pg_str(pk, k)) {
                pairs.remove(pos);
            }
            Ok(())
        }
        (JsonbVal::Array(elems), Value::Text(k)) => {
            elems.retain(|e| !matches!(e, JsonbVal::String(s) if s == k));
            Ok(())
        }
        (JsonbVal::Array(elems), Value::Int32(i)) => {
            if let Some(pos) = resolve_array_idx(elems.len(), *i) {
                elems.remove(pos);
            }
            Ok(())
        }
        (JsonbVal::Object(_), Value::Int32(_)) => Err(EvalError::InvalidArgument(
            "cannot delete from object using integer index".into(),
        )),
        (_, Value::Text(_) | Value::Int32(_)) => {
            Err(EvalError::InvalidArgument("cannot delete from scalar".into()))
        }
        (_, other) => Err(mismatch("jsonb-", format!("unsupported key {other:?}"))),
    }
}

pub(super) fn eval_jsonb_delete(lv: Value, rv: Value) -> Result<Value, EvalError> {
    let Value::Jsonb(j) = lv else {
        return Err(mismatch("jsonb-", format!("expected jsonb lhs, got {lv:?}")));
    };
    let mut val = j.to_val();
    delete_one(&mut val, &rv)?;
    Ok(Value::Jsonb(val.to_pg_jsonb()))
}

pub(super) fn eval_jsonb_delete_keys(args: Vec<Value>) -> Result<Value, EvalError> {
    let Some((first, keys)) = args.split_first() else {
        return Err(EvalError::InvalidArgument("jsonb - text[] expects lhs".into()));
    };
    if first.is_null() {
        return Ok(Value::Null);
    }
    let Value::Jsonb(j) = first else {
        return Err(mismatch("jsonb-", format!("expected jsonb lhs, got {first:?}")));
    };
    let mut val = j.to_val();
    if !matches!(val, JsonbVal::Object(_) | JsonbVal::Array(_)) {
        return Err(EvalError::InvalidArgument("cannot delete from scalar".into()));
    }
    for k in keys {
        if !k.is_null() {
            delete_one(&mut val, k)?;
        }
    }
    Ok(Value::Jsonb(val.to_pg_jsonb()))
}

fn delete_path_rec(val: &mut JsonbVal, path: &[&str]) {
    let Some((head, tail)) = path.split_first() else {
        return;
    };
    match val {
        JsonbVal::Object(pairs) => {
            let Ok(pos) = pairs.binary_search_by(|(k, _)| cmp_pg_str(k, head)) else {
                return;
            };
            if tail.is_empty() {
                pairs.remove(pos);
            } else {
                delete_path_rec(&mut pairs[pos].1, tail);
            }
        }
        JsonbVal::Array(elems) => {
            let Ok(idx) = head.parse::<i32>() else {
                return;
            };
            let Some(pos) = resolve_array_idx(elems.len(), idx) else {
                return;
            };
            if tail.is_empty() {
                elems.remove(pos);
            } else {
                delete_path_rec(&mut elems[pos], tail);
            }
        }
        _ => {}
    }
}

pub(super) fn eval_jsonb_delete_path(args: Vec<Value>) -> Result<Value, EvalError> {
    let Some((first, raw_path)) = args.split_first() else {
        return Err(EvalError::InvalidArgument("jsonb#- expects lhs".into()));
    };
    if first.is_null() {
        return Ok(Value::Null);
    }
    let Value::Jsonb(j) = first else {
        return Err(mismatch("jsonb#-", format!("expected jsonb lhs, got {first:?}")));
    };
    let mut path = Vec::with_capacity(raw_path.len());
    for step in raw_path {
        if step.is_null() {
            return Ok(Value::Jsonb(j.clone()));
        }
        let Value::Text(s) = step else {
            return Err(mismatch("jsonb#-", format!("path element must be text, got {step:?}")));
        };
        path.push(s.as_str());
    }
    let mut val = j.to_val();
    delete_path_rec(&mut val, &path);
    Ok(Value::Jsonb(val.to_pg_jsonb()))
}

pub(super) fn eval_jsonb_typeof(j: &PgJsonb) -> Value {
    let t = match j.to_val() {
        JsonbVal::Null => "null",
        JsonbVal::Bool(_) => "boolean",
        JsonbVal::Number(_) => "number",
        JsonbVal::String(_) => "string",
        JsonbVal::Array(_) => "array",
        JsonbVal::Object(_) => "object",
    };
    Value::Text(t.to_string())
}

pub(super) fn eval_jsonb_array_length(j: &PgJsonb) -> Result<Value, EvalError> {
    match j.to_val() {
        JsonbVal::Array(elems) => Ok(Value::Int32(elems.len() as i32)),
        _ => Err(EvalError::InvalidArgument(
            "cannot get array length of a non-array".into(),
        )),
    }
}

fn strip_nulls_rec(val: JsonbVal) -> JsonbVal {
    match val {
        JsonbVal::Object(pairs) => JsonbVal::Object(
            pairs
                .into_iter()
                .filter(|(_, v)| !matches!(v, JsonbVal::Null))
                .map(|(k, v)| (k, strip_nulls_rec(v)))
                .collect(),
        ),
        JsonbVal::Array(elems) => JsonbVal::Array(elems.into_iter().map(strip_nulls_rec).collect()),
        other => other,
    }
}

pub(super) fn eval_jsonb_strip_nulls(j: &PgJsonb) -> Value {
    Value::Jsonb(strip_nulls_rec(j.to_val()).to_pg_jsonb())
}

pub(super) fn eval_to_jsonb(v: Value) -> Result<Value, EvalError> {
    let jv = match v {
        Value::Null => return Ok(Value::Null),
        Value::Bool(b) => JsonbVal::Bool(b),
        Value::Int16(x) => JsonbVal::Number(PgNumeric::from_i64(i64::from(x))),
        Value::Int32(x) => JsonbVal::Number(PgNumeric::from_i64(i64::from(x))),
        Value::Int64(x) => JsonbVal::Number(PgNumeric::from_i64(x)),
        Value::Numeric(n) => JsonbVal::Number(n),
        Value::Text(s) => JsonbVal::String(s),
        Value::Uuid(u) => JsonbVal::String(uuid::Uuid::from_bytes(u).to_string()),
        Value::Jsonb(j) => return Ok(Value::Jsonb(j)),
        other => {
            return Err(mismatch(
                "to_jsonb",
                format!("unsupported argument {other:?}"),
            ));
        }
    };
    Ok(Value::Jsonb(jv.to_pg_jsonb()))
}

pub(super) fn eval_jsonb_cast(j: PgJsonb, target: PgType) -> Result<Value, EvalError> {
    match target {
        PgType::Jsonb => Ok(Value::Jsonb(j)),
        PgType::Text => Ok(Value::Text(j.as_str().to_string())),
        PgType::Bool => match j.to_val() {
            JsonbVal::Bool(b) => Ok(Value::Bool(b)),
            _ => Err(mismatch("CAST", "cannot cast jsonb value to type boolean".into())),
        },
        PgType::Int2 | PgType::Int4 | PgType::Int8 | PgType::Numeric => match j.to_val() {
            JsonbVal::Number(n) => match target {
                PgType::Int2 => n.to_i16().map(Value::Int16).map_err(|_| EvalError::IntOverflow("jsonb::int2")),
                PgType::Int4 => n.to_i32().map(Value::Int32).map_err(|_| EvalError::IntOverflow("jsonb::int4")),
                PgType::Int8 => n.to_i64().map(Value::Int64).map_err(|_| EvalError::IntOverflow("jsonb::int8")),
                PgType::Numeric => Ok(Value::Numeric(n)),
                _ => unreachable!(),
            },
            _ => Err(mismatch("CAST", format!("cannot cast jsonb value to type {}", target.sql_name()))),
        },
        other => Err(mismatch("CAST", format!("unsupported cast from jsonb to {other:?}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn jb(s: &str) -> Value {
        Value::Jsonb(PgJsonb::parse(s).unwrap())
    }

    #[test]
    fn jsonb_ops_and_functions_match_pg18() {
        let doc = jb(r#"{"a": 1.0, "b": null, "c": [10, {"x": "hi"}, null], "d": "yes"}"#);
        assert_eq!(eval_jsonb_get(doc.clone(), Value::Text("b".into()), false).unwrap(), jb("null"));
        assert_eq!(eval_jsonb_get(doc.clone(), Value::Text("b".into()), true).unwrap(), Value::Null);
        assert_eq!(eval_jsonb_get(doc.clone(), Value::Text("missing".into()), false).unwrap(), Value::Null);
        assert_eq!(eval_jsonb_path(vec![doc.clone(), Value::Text("c".into()), Value::Text("-2".into()), Value::Text("x".into())], true).unwrap(), Value::Text("hi".into()));
        assert_eq!(eval_jsonb_contains(doc.clone(), jb(r#"{"a": 1.00, "c": [{"x": "hi"}]}"#), false).unwrap(), Value::Bool(true));
        assert_eq!(eval_jsonb_exists(doc.clone(), Value::Text("b".into())).unwrap(), Value::Bool(true));
        assert_eq!(eval_jsonb_exists_multi(vec![doc.clone(), Value::Null, Value::Text("d".into())], false).unwrap(), Value::Bool(true));
        assert_eq!(eval_jsonb_exists_multi(vec![doc.clone(), Value::Null, Value::Text("d".into())], true).unwrap(), Value::Bool(false));
        assert_eq!(eval_jsonb_strip_nulls(doc.clone().as_jsonb_ref()), jb(r#"{"a": 1.0, "c": [10, {"x": "hi"}, null], "d": "yes"}"#));
        assert_eq!(eval_jsonb_delete_path(vec![doc, Value::Text("c".into()), Value::Text("1".into()), Value::Text("x".into())]).unwrap(), jb(r#"{"a": 1.0, "b": null, "c": [10, {}, null], "d": "yes"}"#));
        assert_eq!(eval_jsonb_concat(PgJsonb::parse(r#"{"a":1}"#).unwrap(), PgJsonb::parse(r#"{"a":2,"b":3}"#).unwrap()), jb(r#"{"a":2,"b":3}"#));
        assert_eq!(eval_jsonb_array_length(&PgJsonb::parse("[1,2,3]").unwrap()).unwrap(), Value::Int32(3));
        assert_eq!(eval_jsonb_typeof(&PgJsonb::parse("true").unwrap()), Value::Text("boolean".into()));
        assert_eq!(eval_to_jsonb(Value::Text("a\"b".into())).unwrap(), jb(r#""a\"b""#));
        assert_eq!(eval_jsonb_cast(PgJsonb::parse("42").unwrap(), PgType::Int4).unwrap(), Value::Int32(42));
        assert!(eval_jsonb_delete(jb("1"), Value::Text("a".into())).is_err());
    }

    #[test]
    fn jsonb_nested_containment_matches_pg18() {
        // Nested containment must match PG 18 `JsonbDeepContains`.
        let cases = [
            (r#"[{"a":1}]"#, r#"{"a":1}"#, false, false),
            (r#"[{"a":1,"b":2}]"#, r#"[{"a":1}]"#, false, true),
            (r#"{"a":[1,2]}"#, r#"{"a":1}"#, false, false),
            (r#"{"a":[1,2]}"#, r#"{"a":[1]}"#, false, true),
            (r#"[[1,2]]"#, "1", false, false),
            (r#"[[1,2]]"#, "[1]", false, false),
            (r#"[[1,2]]"#, "[[1]]", false, true),
            (r#"[1,"x",true,null]"#, "1", false, true),
            (r#"[1,"x",true,null]"#, r#""x""#, false, true),
            (r#"[1,"x",true,null]"#, "true", false, true),
            (r#"[1,"x",true,null]"#, "null", false, true),
            ("[1.0]", "1.00", false, true),
            (r#"{"a":1}"#, r#"[{"a":1}]"#, true, false),
            ("1.00", "[1.0]", true, true),
        ];
        for (a, b, flip, exp) in cases {
            assert_eq!(eval_jsonb_contains(jb(a), jb(b), flip).unwrap(), Value::Bool(exp), "{a} {flip} {b}");
        }
    }

    trait AsJsonb {
        fn as_jsonb_ref(&self) -> &PgJsonb;
    }
    impl AsJsonb for Value {
        fn as_jsonb_ref(&self) -> &PgJsonb {
            match self {
                Value::Jsonb(j) => j,
                _ => panic!("expected jsonb"),
            }
        }
    }
}
