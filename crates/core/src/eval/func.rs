//! Deterministic immutable scalar function and `LIKE` pattern evaluation.

use std::cmp::Ordering;

use crate::plan::ScalarFunc;
use crate::types::datetime::{date_trunc_timestamp, extract_date, extract_timestamp};
use crate::types::{PgNumeric, Value};

use super::{EvalError, cmp_non_null};

#[derive(Clone, Copy)]
enum LikeTok {
    AnySeq,
    AnyOne,
    Lit(char),
}

fn parse_like_pattern(pattern: &str) -> Vec<LikeTok> {
    let mut toks = Vec::new();
    let mut chars = pattern.chars();
    while let Some(ch) = chars.next() {
        match ch {
            '\\' => match chars.next() {
                Some(esc) => toks.push(LikeTok::Lit(esc)),
                None => toks.push(LikeTok::Lit('\\')),
            },
            '%' => {
                if !matches!(toks.last(), Some(LikeTok::AnySeq)) {
                    toks.push(LikeTok::AnySeq);
                }
            }
            '_' => toks.push(LikeTok::AnyOne),
            other => toks.push(LikeTok::Lit(other)),
        }
    }
    toks
}

/// Exact PostgreSQL `LIKE` matching (`%`, `_`, `\` escape) using O(N*M) rolling DP.
pub(super) fn eval_like(text: &str, pattern: &str) -> bool {
    let toks = parse_like_pattern(pattern);
    let m = toks.len();
    let mut prev = vec![false; m + 1];
    prev[0] = true;
    for j in 0..m {
        if matches!(toks[j], LikeTok::AnySeq) {
            prev[j + 1] = prev[j];
        }
    }
    let mut cur = vec![false; m + 1];
    for ch in text.chars() {
        cur[0] = false;
        for j in 0..m {
            cur[j + 1] = match toks[j] {
                LikeTok::AnySeq => cur[j] || prev[j + 1],
                LikeTok::AnyOne => prev[j],
                LikeTok::Lit(p) => prev[j] && ch == p,
            };
        }
        std::mem::swap(&mut prev, &mut cur);
    }
    prev[m]
}

fn eval_substring(args: Vec<Value>) -> Result<Value, EvalError> {
    let (s, start, count) = match args.as_slice() {
        [Value::Text(s), Value::Int32(start)] => (s.as_str(), *start, None),
        [Value::Text(s), Value::Int32(start), Value::Int32(count)] => (s.as_str(), *start, Some(*count)),
        other => {
            return Err(EvalError::TypeMismatch {
                op: "substring",
                detail: format!("unexpected arguments {other:?}"),
            });
        }
    };
    if let Some(len) = count
        && len < 0
    {
        return Err(EvalError::InvalidArgument(
            "negative substring length not allowed".to_string(),
        ));
    }
    let start_i64 = i64::from(start);
    let skip = (start_i64 - 1).max(0) as usize;
    let take = match count {
        None => usize::MAX,
        Some(len) => {
            let end_excl = start_i64 + i64::from(len) - 1;
            if end_excl <= skip as i64 {
                return Ok(Value::Text(String::new()));
            }
            (end_excl - skip as i64) as usize
        }
    };
    Ok(Value::Text(s.chars().skip(skip).take(take).collect()))
}

fn eval_minmax(args: Vec<Value>, want: Ordering) -> Result<Value, EvalError> {
    let mut best: Option<Value> = None;
    for v in args {
        if v.is_null() {
            continue;
        }
        let replace = match &best {
            None => true,
            Some(cur) => cmp_non_null(&v, cur)? == want,
        };
        if replace {
            best = Some(v);
        }
    }
    Ok(best.unwrap_or(Value::Null))
}

fn format_concat_ws_arg(v: &Value) -> Result<String, EvalError> {
    match v {
        Value::Text(s) => Ok(s.clone()),
        Value::Bool(b) => Ok(if *b { "t" } else { "f" }.to_string()),
        Value::Int16(x) => Ok(x.to_string()),
        Value::Int32(x) => Ok(x.to_string()),
        Value::Int64(x) => Ok(x.to_string()),
        Value::Numeric(n) => Ok(n.to_pg_string()),
        Value::Uuid(u) => Ok(uuid::Uuid::from_bytes(*u).to_string()),
        other => Err(EvalError::TypeMismatch {
            op: "concat_ws",
            detail: format!("unsupported argument {other:?}"),
        }),
    }
}

fn eval_concat_ws(args: Vec<Value>) -> Result<Value, EvalError> {
    let Some((first, rest)) = args.split_first() else {
        return Err(EvalError::InvalidArgument(
            "concat_ws requires at least 1 argument".to_string(),
        ));
    };
    let sep = match first {
        Value::Null => return Ok(Value::Null),
        Value::Text(s) => s.as_str(),
        other => {
            return Err(EvalError::TypeMismatch {
                op: "concat_ws",
                detail: format!("expected text separator, got {other:?}"),
            });
        }
    };
    let mut parts = Vec::with_capacity(rest.len());
    for v in rest {
        if !v.is_null() {
            parts.push(format_concat_ws_arg(v)?);
        }
    }
    Ok(Value::Text(parts.join(sep)))
}

fn eval_trim(func: ScalarFunc, args: &[Value]) -> Result<Value, EvalError> {
    let (s, chars) = match args {
        [Value::Text(s)] => (s.as_str(), " "),
        [Value::Text(s), Value::Text(chars)] => (s.as_str(), chars.as_str()),
        other => {
            return Err(EvalError::TypeMismatch {
                op: "trim",
                detail: format!("{func:?}({other:?})"),
            });
        }
    };
    let out = match func {
        ScalarFunc::Btrim => s.trim_matches(|c| chars.contains(c)),
        ScalarFunc::Ltrim => s.trim_start_matches(|c| chars.contains(c)),
        ScalarFunc::Rtrim => s.trim_end_matches(|c| chars.contains(c)),
        _ => unreachable!(),
    };
    Ok(Value::Text(out.to_string()))
}

pub(super) fn eval_scalar_func(func: ScalarFunc, args: Vec<Value>) -> Result<Value, EvalError> {
    // Non-strict functions MUST be evaluated before the strict NULL short-circuit.
    match func {
        ScalarFunc::NullIf => {
            let mut it = args.into_iter();
            let (Some(a), Some(b), None) = (it.next(), it.next(), it.next()) else {
                return Err(EvalError::InvalidArgument("NULLIF expects 2 arguments".into()));
            };
            if a.is_null() {
                return Ok(Value::Null);
            }
            if b.is_null() {
                return Ok(a);
            }
            return if cmp_non_null(&a, &b)? == Ordering::Equal {
                Ok(Value::Null)
            } else {
                Ok(a)
            };
        }
        ScalarFunc::Greatest => return eval_minmax(args, Ordering::Greater),
        ScalarFunc::Least => return eval_minmax(args, Ordering::Less),
        ScalarFunc::ConcatWs => return eval_concat_ws(args),
        ScalarFunc::JsonbExtractPath => return super::jsonb::eval_jsonb_path(args, false),
        ScalarFunc::JsonbExtractPathText => return super::jsonb::eval_jsonb_path(args, true),
        ScalarFunc::JsonbExistsAny => return super::jsonb::eval_jsonb_exists_multi(args, false),
        ScalarFunc::JsonbExistsAll => return super::jsonb::eval_jsonb_exists_multi(args, true),
        ScalarFunc::JsonbDeleteKeys => return super::jsonb::eval_jsonb_delete_keys(args),
        ScalarFunc::JsonbDeletePath => return super::jsonb::eval_jsonb_delete_path(args),
        ScalarFunc::ToJsonb => {
            let Some(v) = args.into_iter().next() else {
                return Err(EvalError::InvalidArgument("to_jsonb expects 1 arg".into()));
            };
            return super::jsonb::eval_to_jsonb(v);
        }
        _ => {}
    }
    if args.iter().any(Value::is_null) {
        return Ok(Value::Null);
    }
    match (func, args.as_slice()) {
        (ScalarFunc::Lower, [Value::Text(s)]) => Ok(Value::Text(s.to_ascii_lowercase())),
        (ScalarFunc::Upper, [Value::Text(s)]) => Ok(Value::Text(s.to_ascii_uppercase())),
        (ScalarFunc::CharLength, [Value::Text(s)]) => {
            Ok(Value::Int32(s.chars().count() as i32))
        }
        (ScalarFunc::Substring, _) => eval_substring(args),
        (ScalarFunc::Btrim | ScalarFunc::Ltrim | ScalarFunc::Rtrim, a) => eval_trim(func, a),
        (ScalarFunc::Round, [Value::Numeric(n)]) => Ok(Value::Numeric(n.round_to_scale(0))),
        (ScalarFunc::Round, [Value::Numeric(n), Value::Int32(s)]) => {
            Ok(Value::Numeric(n.round_to_scale(*s)))
        }
        (ScalarFunc::Abs, [Value::Int16(x)]) => x
            .checked_abs()
            .map(Value::Int16)
            .ok_or(EvalError::IntOverflow("abs(int2)")),
        (ScalarFunc::Abs, [Value::Int32(x)]) => x
            .checked_abs()
            .map(Value::Int32)
            .ok_or(EvalError::IntOverflow("abs(int4)")),
        (ScalarFunc::Abs, [Value::Int64(x)]) => x
            .checked_abs()
            .map(Value::Int64)
            .ok_or(EvalError::IntOverflow("abs(int8)")),
        (ScalarFunc::Abs, [Value::Numeric(n)]) => {
            let out = if n.cmp_value(&PgNumeric::zero()) == Ordering::Less {
                n.negate()
            } else {
                n.clone()
            };
            Ok(Value::Numeric(out))
        }
        (ScalarFunc::DateTrunc, [Value::Text(field), Value::Timestamp(us)]) => {
            date_trunc_timestamp(field, *us)
                .map(Value::Timestamp)
                .map_err(EvalError::InvalidArgument)
        }
        (ScalarFunc::Extract, [Value::Text(field), Value::Date(d)]) => extract_date(field, *d)
            .map(Value::Numeric)
            .map_err(EvalError::InvalidArgument),
        (ScalarFunc::Extract, [Value::Text(field), Value::Timestamp(us)]) => {
            extract_timestamp(field, *us)
                .map(Value::Numeric)
                .map_err(EvalError::InvalidArgument)
        }
        (ScalarFunc::JsonbTypeof, [Value::Jsonb(j)]) => Ok(super::jsonb::eval_jsonb_typeof(j)),
        (ScalarFunc::JsonbArrayLength, [Value::Jsonb(j)]) => {
            super::jsonb::eval_jsonb_array_length(j)
        }
        (ScalarFunc::JsonbStripNulls, [Value::Jsonb(j)]) => {
            Ok(super::jsonb::eval_jsonb_strip_nulls(j))
        }
        (f, other) => Err(EvalError::TypeMismatch {
            op: "FUNC",
            detail: format!("{f:?}({other:?})"),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::datetime::parse_pg_timestamp;

    #[test]
    fn like_handles_wildcards_escapes_and_long_patterns() {
        assert!(eval_like("hello world", "h%d"));
        assert!(eval_like("abc", "a_c"));
        assert!(!eval_like("ac", "a_c"));
        assert!(eval_like("100%_ok", r"100\%\_ok"));
        assert!(!eval_like("100abok", r"100\%\_ok"));
        assert!(eval_like("", "%"));
        assert!(!eval_like("", "_"));
        assert!(!eval_like(&"a".repeat(60), "a%a%a%a%a%b"));
    }

    #[test]
    fn scalar_string_and_substring_semantics() {
        assert_eq!(
            eval_scalar_func(ScalarFunc::Lower, vec![Value::Text("AbC".into())]).unwrap(),
            Value::Text("abc".into())
        );
        assert_eq!(
            eval_scalar_func(ScalarFunc::Upper, vec![Value::Text("aBc".into())]).unwrap(),
            Value::Text("ABC".into())
        );
        assert_eq!(
            eval_scalar_func(ScalarFunc::CharLength, vec![Value::Text("你好a".into())]).unwrap(),
            Value::Int32(3)
        );
        assert_eq!(
            eval_scalar_func(
                ScalarFunc::Substring,
                vec![Value::Text("abcdef".into()), Value::Int32(2), Value::Int32(3)]
            )
            .unwrap(),
            Value::Text("bcd".into())
        );
        assert_eq!(
            eval_scalar_func(
                ScalarFunc::Substring,
                vec![Value::Text("abcdef".into()), Value::Int32(-1), Value::Int32(4)]
            )
            .unwrap(),
            Value::Text("ab".into())
        );
        assert_eq!(
            eval_scalar_func(
                ScalarFunc::Substring,
                vec![Value::Text("abcdef".into()), Value::Int32(4)]
            )
            .unwrap(),
            Value::Text("def".into())
        );
        assert_eq!(
            eval_scalar_func(
                ScalarFunc::Substring,
                vec![Value::Text("abc".into()), Value::Int32(1), Value::Null]
            )
            .unwrap(),
            Value::Null
        );
        assert!(
            eval_scalar_func(
                ScalarFunc::Substring,
                vec![Value::Text("abc".into()), Value::Int32(1), Value::Int32(-1)]
            )
            .is_err()
        );
    }

    #[test]
    fn scalar_date_trunc_and_extract() {
        let ts = parse_pg_timestamp("2026-05-17 14:35:42").unwrap();
        let truncated = eval_scalar_func(
            ScalarFunc::DateTrunc,
            vec![Value::Text("month".into()), Value::Timestamp(ts)],
        )
        .unwrap();
        assert_eq!(
            truncated,
            Value::Timestamp(parse_pg_timestamp("2026-05-01 00:00:00").unwrap())
        );
        assert_eq!(
            eval_scalar_func(ScalarFunc::Extract, vec![Value::Text("month".into()), Value::Null])
                .unwrap(),
            Value::Null
        );
    }

    #[test]
    fn scalar_financial_functions_match_pg18() {
        let num = |s: &str| Value::Numeric(PgNumeric::parse(s).unwrap());
        assert_eq!(
            eval_scalar_func(ScalarFunc::Round, vec![num("125"), Value::Int32(-1)])
                .unwrap()
                .to_pg_text()
                .as_deref(),
            Some("130")
        );
        assert_eq!(
            eval_scalar_func(ScalarFunc::Round, vec![num("-1.235"), Value::Int32(2)])
                .unwrap()
                .to_pg_text()
                .as_deref(),
            Some("-1.24")
        );
        assert_eq!(
            eval_scalar_func(ScalarFunc::Abs, vec![num("-0.00")])
                .unwrap()
                .to_pg_text()
                .as_deref(),
            Some("0.00")
        );
        assert!(eval_scalar_func(ScalarFunc::Abs, vec![Value::Int32(i32::MIN)]).is_err());

        // 1-arg btrim trims ONLY ASCII space, preserving tabs.
        assert_eq!(
            eval_scalar_func(ScalarFunc::Btrim, vec![Value::Text(" \t hi \t ".into())]).unwrap(),
            Value::Text("\t hi \t".into())
        );
        assert_eq!(
            eval_scalar_func(
                ScalarFunc::Btrim,
                vec![Value::Text("abhiab".into()), Value::Text("ba".into())]
            )
            .unwrap(),
            Value::Text("hi".into())
        );
        assert_eq!(
            eval_scalar_func(ScalarFunc::Ltrim, vec![Value::Text("  hi  ".into())]).unwrap(),
            Value::Text("hi  ".into())
        );
        assert_eq!(
            eval_scalar_func(ScalarFunc::Rtrim, vec![Value::Text("  hi  ".into())]).unwrap(),
            Value::Text("  hi".into())
        );

        // Non-strict NULLIF / GREATEST / LEAST / CONCAT_WS
        assert_eq!(
            eval_scalar_func(ScalarFunc::NullIf, vec![num("1.0"), num("1.00")]).unwrap(),
            Value::Null
        );
        assert_eq!(
            eval_scalar_func(ScalarFunc::NullIf, vec![Value::Int32(1), Value::Null]).unwrap(),
            Value::Int32(1)
        );
        assert_eq!(
            eval_scalar_func(ScalarFunc::Greatest, vec![num("1.0"), num("1.00")])
                .unwrap()
                .to_pg_text()
                .as_deref(),
            Some("1.0")
        );
        assert_eq!(
            eval_scalar_func(ScalarFunc::Greatest, vec![num("1.00"), num("1.0")])
                .unwrap()
                .to_pg_text()
                .as_deref(),
            Some("1.00")
        );
        assert_eq!(
            eval_scalar_func(ScalarFunc::Least, vec![Value::Null, Value::Null]).unwrap(),
            Value::Null
        );
        assert_eq!(
            eval_scalar_func(
                ScalarFunc::ConcatWs,
                vec![
                    Value::Text("-".into()),
                    Value::Int32(1),
                    num("2.50"),
                    Value::Bool(true),
                    Value::Null,
                    Value::Text("".into()),
                ]
            )
            .unwrap(),
            Value::Text("1-2.50-t-".into())
        );
        assert_eq!(
            eval_scalar_func(ScalarFunc::ConcatWs, vec![Value::Null, Value::Text("a".into())])
                .unwrap(),
            Value::Null
        );
    }
}
