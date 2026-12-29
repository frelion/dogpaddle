//! Deterministic immutable scalar function and `LIKE` pattern evaluation.

use crate::plan::ScalarFunc;
use crate::types::datetime::{date_trunc_timestamp, extract_date, extract_timestamp};
use crate::types::Value;

use super::EvalError;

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

pub(super) fn eval_scalar_func(func: ScalarFunc, args: Vec<Value>) -> Result<Value, EvalError> {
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
}
