use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use super::*;

fn hash_of<T: Hash>(v: &T) -> u64 {
    let mut h = DefaultHasher::new();
    v.hash(&mut h);
    h.finish()
}

fn value_hash_of(v: &PgNumeric) -> u64 {
    let mut h = DefaultHasher::new();
    v.hash_value(&mut h);
    h.finish()
}

#[test]
fn numeric_parse_preserves_dscale() {
    let cases = [
        ("0", 0, "0"),
        ("0.00", 2, "0.00"),
        ("-0.00", 2, "0.00"),
        ("1.200", 3, "1.200"),
        ("1e-4", 4, "0.0001"),
        ("1.20e-2", 4, "0.0120"),
        ("1.20e2", 0, "120"),
        ("1.20e5", 0, "120000"),
    ];
    for (raw, expected_dscale, expected_str) in cases {
        let n = PgNumeric::parse(raw).unwrap();
        assert_eq!(n.dscale(), expected_dscale, "dscale mismatch for {raw}");
        assert_eq!(n.to_pg_string(), expected_str, "string mismatch for {raw}");
    }
}

#[test]
fn numeric_storage_identity_vs_sql_value_equality() {
    let z0 = PgNumeric::parse("0").unwrap();
    let z2 = PgNumeric::parse("-0.00").unwrap();
    assert_eq!(z0.cmp_value(&z2), Ordering::Equal);
    assert_eq!(value_hash_of(&z0), value_hash_of(&z2));
    assert_ne!(z0, z2);
    assert_eq!(z0.cmp(&z2), Ordering::Less);
    assert_ne!(hash_of(&z0), hash_of(&z2));

    let a = PgNumeric::parse("1.0").unwrap();
    let b = PgNumeric::parse("1.0000").unwrap();
    assert_eq!(a.cmp_value(&b), Ordering::Equal);
    assert_eq!(value_hash_of(&a), value_hash_of(&b));
    assert_ne!(a, b);
    assert_eq!(a.cmp(&b), Ordering::Less);
    assert_eq!(a.canonical_key(), b.canonical_key());

    let mut vals: Vec<PgNumeric> = [
        "100",
        "-100",
        "-10.5",
        "-10.50",
        "-10.05",
        "-0.001",
        "0",
        "0.00",
        "0.001",
        "0.01",
        "1.0",
        "1.00",
        "1.2",
        "1.23",
        "9.99",
        "10",
        "9999999999999999999999999999999999999999.1234567890123456789",
    ]
    .into_iter()
    .map(|s| PgNumeric::parse(s).unwrap())
    .collect();

    vals.sort();
    let archived_bytes: Vec<_> = vals
        .iter()
        .map(|v| rkyv::to_bytes::<_, 256>(v).unwrap())
        .collect();
    for i in 0..vals.len() {
        for j in 0..vals.len() {
            // SAFETY: bytes were just produced by `rkyv::to_bytes::<_, 256>` on `PgNumeric`.
            let ai = unsafe { rkyv::archived_root::<PgNumeric>(&archived_bytes[i]) };
            let aj = unsafe { rkyv::archived_root::<PgNumeric>(&archived_bytes[j]) };
            assert_eq!(vals[i].cmp(&vals[j]), ai.cmp(aj));
            assert_eq!(vals[i].cmp(&vals[j]), ai.cmp_unarchived(&vals[j]));
        }
    }
}

#[test]
fn numeric_exact_arithmetic_dscale_and_non_finite_rejected() {
    let a = PgNumeric::parse("123456789012345678901234567890.000123456789").unwrap();
    let b = PgNumeric::parse("-123456789012345678901234567890.000123456788").unwrap();
    assert_eq!(a.checked_add(&b).to_pg_string(), "0.000000000001");

    assert_eq!(
        PgNumeric::parse("1.20")
            .unwrap()
            .checked_sub(&PgNumeric::parse("1.20").unwrap())
            .to_pg_string(),
        "0.00"
    );
    assert_eq!(
        PgNumeric::parse("0.0000")
            .unwrap()
            .checked_add(&PgNumeric::parse("1.2").unwrap())
            .to_pg_string(),
        "1.2000"
    );
    assert_eq!(
        PgNumeric::parse("0.00")
            .unwrap()
            .checked_mul(&PgNumeric::parse("1.234").unwrap())
            .to_pg_string(),
        "0.00000"
    );

    let c = PgNumeric::parse("19.95").unwrap();
    assert_eq!(c.mul_i64(3).to_pg_string(), "59.85");
    assert_eq!(
        c.mul_i64(-3).checked_add(&c.mul_i64(3)).to_pg_string(),
        "0.00"
    );
    assert_eq!(c.mul_i64(0).to_pg_string(), "0.00");

    for bad in ["NaN", "nan", "Infinity", "-Infinity", "inf", "-inf"] {
        assert!(matches!(
            PgNumeric::parse(bad),
            Err(ValueError::NonFiniteNumeric(_))
        ));
    }
}

#[test]
fn numeric_pg18_division_scale_and_zero_numerator() {
    let cases = [
        ("4000000000000.000000", "3", "1333333333333.333333"),
        ("4000000000000", "3", "1333333333333.3333"),
        ("3", "2", "1.5000000000000000"),
        ("4", "2", "2.0000000000000000"),
        ("0", "3", "0.00000000000000000000"),
        (
            "0.00000",
            "10000000000000000",
            "0.000000000000000000000000000000000000",
        ),
        ("0.00000", "0.0000000001", "0.0000000000"),
        (
            "10000000000000000",
            "0.0001",
            "100000000000000000000.0000",
        ),
    ];
    for (num, den, expected) in cases {
        let got = PgNumeric::parse(num)
            .unwrap()
            .pg_div(&PgNumeric::parse(den).unwrap(), 0)
            .unwrap()
            .to_pg_string();
        assert_eq!(got, expected, "division mismatch for {num} / {den}");
    }
}

#[test]
fn numeric_typmod_and_int_casts() {
    assert_eq!(
        PgNumeric::parse("1.235")
            .unwrap()
            .apply_typmod(10, 2)
            .unwrap()
            .to_pg_string(),
        "1.24"
    );
    assert_eq!(
        PgNumeric::parse("-1.235")
            .unwrap()
            .apply_typmod(10, 2)
            .unwrap()
            .to_pg_string(),
        "-1.24"
    );
    assert_eq!(
        PgNumeric::parse("1")
            .unwrap()
            .apply_typmod(10, 2)
            .unwrap()
            .to_pg_string(),
        "1.00"
    );
    assert_eq!(
        PgNumeric::parse("125")
            .unwrap()
            .apply_typmod(5, -1)
            .unwrap()
            .to_pg_string(),
        "130"
    );
    assert_eq!(
        PgNumeric::parse("-125")
            .unwrap()
            .apply_typmod(5, -1)
            .unwrap()
            .to_pg_string(),
        "-130"
    );
    assert_eq!(
        PgNumeric::parse("124.9")
            .unwrap()
            .apply_typmod(5, -1)
            .unwrap()
            .to_pg_string(),
        "120"
    );
    assert_eq!(
        PgNumeric::parse("0")
            .unwrap()
            .apply_typmod(5, -1)
            .unwrap()
            .to_pg_string(),
        "0"
    );
    assert_eq!(
        PgNumeric::parse("0.00999")
            .unwrap()
            .apply_typmod(3, 5)
            .unwrap()
            .to_pg_string(),
        "0.00999"
    );
    assert!(PgNumeric::parse("0.01").unwrap().apply_typmod(3, 5).is_err());
    assert_eq!(
        PgNumeric::parse("999.994")
            .unwrap()
            .apply_typmod(5, 2)
            .unwrap()
            .to_pg_string(),
        "999.99"
    );
    assert!(PgNumeric::parse("999.995").unwrap().apply_typmod(5, 2).is_err());

    let int_cases = [
        ("0.5", 1i64),
        ("-0.5", -1),
        ("1.5", 2),
        ("-1.5", -2),
        ("2.5", 3),
        ("-2.5", -3),
        ("9223372036854775807.4", i64::MAX),
        ("-9223372036854775808.4", i64::MIN),
    ];
    for (raw, expected) in int_cases {
        assert_eq!(PgNumeric::parse(raw).unwrap().to_i64().unwrap(), expected);
    }
    assert_eq!(PgNumeric::parse("32767.4").unwrap().to_i16().unwrap(), i16::MAX);
    assert_eq!(PgNumeric::parse("-32768.4").unwrap().to_i16().unwrap(), i16::MIN);
    assert!(PgNumeric::parse("32767.5").unwrap().to_i16().is_err());
    assert!(
        PgNumeric::parse("9223372036854775807.5")
            .unwrap()
            .to_i64()
            .is_err()
    );
}

#[test]
fn numeric_legacy_v011_json_without_dscale() {
    let cases = [
        (r#"{"sign":1,"msb_exp":1,"digits":[1,0,5]}"#, "10.5"),
        (r#"{"sign":0,"msb_exp":0,"digits":[]}"#, "0"),
        (r#"{"sign":1,"msb_exp":1,"digits":[4,2]}"#, "42"),
        (r#"{"sign":-1,"msb_exp":-3,"digits":[2,5]}"#, "-0.0025"),
        (r#"{"sign":1,"msb_exp":1,"dscale":3,"digits":[1,0,5]}"#, "10.500"),
    ];
    for (raw, expected) in cases {
        let n: PgNumeric = serde_json::from_str(raw).unwrap();
        assert_eq!(n.to_pg_string(), expected, "legacy JSON mismatch for {raw}");
    }
}
