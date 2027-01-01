use super::*;

#[test]
fn parse_format_key_order_and_dedup() {
    let j = PgJsonb::parse(r#"{"bb": 2, "a": 1, "aa": 3, "a": 10.00, "z": 0}"#).unwrap();
    // PG jsonb orders object keys by (length, bytes); duplicate "a" keeps last value with dscale.
    assert_eq!(j.as_str(), r#"{"a": 10.00, "z": 0, "aa": 3, "bb": 2}"#);
}

#[test]
fn surrogate_pair_and_nul_rejection() {
    let j = PgJsonb::parse(r#"{"e": "\uD83D\uDE00", "c": "\n\t\u0001"}"#).unwrap();
    assert_eq!(j.as_str(), "{\"c\": \"\\n\\t\\u0001\", \"e\": \"😀\"}");
    assert!(PgJsonb::parse(r#""\u0000""#).is_err());
    assert!(PgJsonb::parse(r#"{"a": "\u0000"}"#).is_err());
    assert!(PgJsonb::parse("\"\x01\"").is_err());
    assert!(PgJsonb::parse(r#"01"#).is_err());
    assert!(PgJsonb::parse(r#"1."#).is_err());
}

#[test]
fn numeric_precision_and_canonical_key() {
    let a = PgJsonb::parse(r#"{"n": 1.0, "big": 123456789012345678901234567890.00}"#).unwrap();
    let b = PgJsonb::parse(r#"{"big": 123456789012345678901234567890, "n": 1.00}"#).unwrap();
    assert_ne!(a, b);
    assert_eq!(a.canonical_key(), b.canonical_key());
    assert_eq!(a.cmp_pg(&b), Ordering::Equal);
}

#[test]
fn cmp_pg_matches_pg18_compare_jsonb_containers() {
    let samples = [
        "[]",
        "null",
        r#""""#,
        r#""a""#,
        r#""aa""#,
        r#""b""#,
        r#""z""#,
        "-10",
        "0",
        "2",
        "100",
        "false",
        "true",
        "[null]",
        r#"["aa"]"#,
        r#"["b"]"#,
        "[1]",
        "[[]]",
        "[{}]",
        "[0, 0]",
        "{}",
        r#"{"aa": 1}"#,
        r#"{"b": 1}"#,
        r#"{"a": 1, "z": 2}"#,
        r#"{"b": 2, "aa": 1}"#,
    ];
    let vals: Vec<PgJsonb> = samples.iter().map(|s| PgJsonb::parse(s).unwrap()).collect();
    for i in 0..vals.len() {
        for j in (i + 1)..vals.len() {
            assert_eq!(
                vals[i].cmp_pg(&vals[j]),
                Ordering::Less,
                "{} should sort before {} in PG 18 jsonb B-tree",
                vals[i].as_str(),
                vals[j].as_str()
            );
            assert_eq!(
                vals[i].cmp(&vals[j]),
                Ordering::Less,
                "Ord on {} vs {} must match cmp_pg",
                vals[i].as_str(),
                vals[j].as_str()
            );
        }
    }
}

#[test]
fn archived_pg_jsonb_ordering_matches_unarchived() {
    let mut vals = [
        PgJsonb::parse(r#"{"b": 2}"#).unwrap(),
        PgJsonb::parse(r#"{"aa": 9}"#).unwrap(),
        PgJsonb::parse(r#"{"a": 1.0}"#).unwrap(),
        PgJsonb::parse(r#"{"a": 1.00}"#).unwrap(),
        PgJsonb::parse("[[]]").unwrap(),
        PgJsonb::parse("[null]").unwrap(),
        PgJsonb::parse("null").unwrap(),
        PgJsonb::parse("[]").unwrap(),
    ];
    vals.sort();
    assert_eq!(vals[0].as_str(), "[]");
    assert_eq!(vals[1].as_str(), "null");
    let bytes: Vec<_> = vals
        .iter()
        .map(|v| rkyv::to_bytes::<_, 256>(v).unwrap())
        .collect();
    for i in 0..vals.len() {
        for j in 0..vals.len() {
            // SAFETY: bytes were just produced by `rkyv::to_bytes` on `PgJsonb`.
            let ai = unsafe { rkyv::archived_root::<PgJsonb>(&bytes[i]) };
            let aj = unsafe { rkyv::archived_root::<PgJsonb>(&bytes[j]) };
            assert_eq!(vals[i].cmp(&vals[j]), ai.cmp(aj));
            assert_eq!(vals[i].cmp(&vals[j]), ai.cmp_unarchived(&vals[j]));
        }
    }
}
