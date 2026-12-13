//! The engine against the frozen known-answer vectors of the Python reference generator
//! (packages/workload-planner/tests/vectors, written by scripts/build_vectors.py).

use std::path::PathBuf;

use serde_json::Value as J;
use sha2::{Digest, Sha256};
use wdg_core::prng::{bounded, chance, draw, mix, sm, stream_key, string_at};
use wdg_core::render::{push_f32, push_f64, push_text, ColType, Value};
use wdg_core::{csv_rows, Plan};

fn vectors(name: &str) -> J {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../packages/workload-planner/tests/vectors")
        .join(name);
    serde_json::from_str(
        &std::fs::read_to_string(&p).unwrap_or_else(|e| panic!("{}: {e}", p.display())),
    )
    .unwrap()
}

fn u(v: &J) -> u64 {
    v.as_u64().unwrap()
}

fn arr(v: &J) -> &Vec<J> {
    v.as_array().unwrap()
}

#[test]
fn primitives() {
    let v = vectors("primitives.json");
    for c in arr(&v["mix"]) {
        assert_eq!(mix(u(&c[0])), u(&c[1]));
    }
    for c in arr(&v["sm"]) {
        assert_eq!(sm(u(&c[0])), u(&c[1]));
    }
    for c in arr(&v["stream_key"]) {
        let parts: Vec<&str> = arr(&c[0]).iter().map(|p| p.as_str().unwrap()).collect();
        assert_eq!(stream_key(&parts), u(&c[1]), "{parts:?}");
    }
    for c in arr(&v["draw"]) {
        assert_eq!(draw(u(&c[0]), u(&c[1]), u(&c[2])), u(&c[3]));
    }
    for c in arr(&v["bounded"]) {
        // n = 2^128 does not fit u128: plans that need it are refused, so it is skipped here
        let Ok(n) = c[0].as_str().unwrap().parse::<u128>() else {
            continue;
        };
        let want: u128 = c[4].as_str().unwrap().parse().unwrap();
        assert_eq!(bounded(n, u(&c[1]), u(&c[2]), u(&c[3])), want, "n={n}");
    }
    for c in arr(&v["chance"]) {
        let p = c[0].as_str().unwrap();
        let (n, d) = p.split_once('/').unwrap_or((p, "1"));
        assert_eq!(
            chance(
                n.parse().unwrap(),
                d.parse().unwrap(),
                u(&c[1]),
                u(&c[2]),
                0
            ),
            c[3].as_bool().unwrap()
        );
    }
    for c in arr(&v["string_at"]) {
        let mut out = Vec::new();
        string_at(u(&c[0]), u(&c[1]), u(&c[2]), u(&c[3]), u(&c[4]), &mut out);
        assert_eq!(String::from_utf8(out).unwrap(), c[5].as_str().unwrap());
    }
    for c in arr(&v["float32_text"]) {
        let mut out = Vec::new();
        push_f32(&mut out, c[0].as_f64().unwrap() as f32);
        assert_eq!(String::from_utf8(out).unwrap(), c[1].as_str().unwrap());
    }
    for c in arr(&v["float64_text"]) {
        let mut out = Vec::new();
        push_f64(&mut out, c[0].as_f64().unwrap());
        assert_eq!(String::from_utf8(out).unwrap(), c[1].as_str().unwrap());
    }
    for c in arr(&v["decimal_text"]) {
        let x = c[0].as_str().unwrap();
        let s = u(&c[1]) as u32;
        let (n, d) = x.split_once('/').unwrap_or((x, "1"));
        let (n, d): (i128, i128) = (n.parse().unwrap(), d.parse().unwrap());
        let units = n * 10i128.pow(s) / d;
        let mut out = Vec::new();
        push_text(&mut out, &Value::Dec(units, s), ColType::Decimal(s));
        assert_eq!(String::from_utf8(out).unwrap(), c[2].as_str().unwrap());
    }
}

fn check_plan(name: &str) {
    let v = vectors(name);
    let plan = Plan::from_json(&v["plan"].to_string()).unwrap();
    for (t, want) in v["tables"].as_object().unwrap() {
        let ti = plan.table(t).unwrap();
        let mut whole = Vec::new();
        for (k, ch) in arr(&want["chunks"]).iter().enumerate() {
            let (start, end) = plan.tables[ti].chunk_range(k as u64);
            assert_eq!((start, end), (u(&ch["rows"][0]), u(&ch["rows"][1])));
            let data = csv_rows(&plan, ti, start, end);
            let got: String = Sha256::digest(&data)
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect();
            if got != ch["sha256"].as_str().unwrap() {
                if let Some(csv) = want.get("csv").and_then(|c| c.as_str()) {
                    let lines: Vec<&str> = csv.lines().collect();
                    for (i, line) in String::from_utf8(data.clone()).unwrap().lines().enumerate() {
                        assert_eq!(
                            line,
                            lines[start as usize + i],
                            "{t} row {}",
                            start as usize + i
                        );
                    }
                }
                panic!("{t} chunk {k} differs");
            }
            whole.extend_from_slice(&data);
        }
        assert_eq!(whole.len() as u64, u(&want["bytes"]), "{t}");
    }
}

#[test]
fn small_plan_matches_reference() {
    check_plan("small_plan.json");
}

#[test]
fn tpch_2mb_matches_reference() {
    check_plan("tpch_2mb.json");
}

#[test]
fn nested_plan_matches_reference() {
    check_plan("nested_plan.json");
}

#[test]
fn nested_literals_plan_matches_reference() {
    check_plan("nested_literals_plan.json");
}

#[test]
fn fk_skew_plan_matches_reference() {
    check_plan("fk_skew_plan.json");
}

#[test]
fn fk_corr_plan_matches_reference() {
    check_plan("fk_corr_plan.json");
}

#[test]
fn json_strings() {
    let v = vectors("nested_plan.json");
    for c in arr(&v["json_string"]) {
        let mut out = Vec::new();
        wdg_core::plan::push_json_string(&mut out, c[0].as_str().unwrap().as_bytes());
        assert_eq!(String::from_utf8(out).unwrap(), c[1].as_str().unwrap());
    }
}
