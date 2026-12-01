// Project:   dfe-fetcher
// File:      crates/core/tests/splice_equivalence.rs
// Purpose:   Added fields spliced into a row, against the pre-swap splice on cases and generated rows
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::pedantic)]

use bytes::Bytes;
use dfe_fetcher_core::rules::splice_fields;
use scalo::grippo::json::KeyIndex;
use serde_json::{Value, json};

/// The pre-swap splice, kept as the oracle for these tests.
mod pre_swap {
    use bytes::Bytes;
    use serde_json::{Map, Value};

    pub fn splice_fields(payload: Bytes, fields: &[(String, Value)]) -> Bytes {
        if fields.is_empty() {
            return payload;
        }
        let Some(open) = payload.iter().position(|b| !b.is_ascii_whitespace()) else {
            return payload;
        };
        let Some(close) = payload.iter().rposition(|b| !b.is_ascii_whitespace()) else {
            return payload;
        };
        if payload[open] != b'{' || payload[close] != b'}' || close <= open {
            return payload;
        }
        if fields.iter().any(|(key, _)| may_carry(&payload, key)) {
            if let Some(rebuilt) = add_without_duplicates(&payload, fields) {
                return rebuilt;
            }
            return payload;
        }
        let empty = payload[open + 1..close].iter().all(u8::is_ascii_whitespace);
        let mut out = Vec::with_capacity(payload.len() + fields.len() * 32);
        out.extend_from_slice(&payload[..close]);
        for (i, (key, value)) in fields.iter().enumerate() {
            if i > 0 || !empty {
                out.push(b',');
            }
            let _ = serde_json::to_writer(&mut out, key);
            out.push(b':');
            let _ = serde_json::to_writer(&mut out, value);
        }
        out.extend_from_slice(&payload[close..]);
        Bytes::from(out)
    }

    fn may_carry(payload: &[u8], key: &str) -> bool {
        let needle = format!("\"{key}\"");
        memchr::memmem::find(payload, needle.as_bytes()).is_some()
    }

    fn add_without_duplicates(payload: &[u8], fields: &[(String, Value)]) -> Option<Bytes> {
        let Value::Object(mut map) = serde_json::from_slice(payload).ok()? else {
            return None;
        };
        for (key, value) in fields {
            if let Some(existing) = map.remove(key) {
                park_original(&mut map, key, existing);
            }
            map.insert(key.clone(), value.clone());
        }
        serde_json::to_vec(&map).ok().map(Bytes::from)
    }

    fn park_original(map: &mut Map<String, Value>, key: &str, value: Value) {
        let preferred = format!("{key}_original");
        if !map.contains_key(&preferred) {
            map.insert(preferred, value);
            return;
        }
        let mut n = 2u32;
        loop {
            let parked = format!("{preferred}_{n}");
            if !map.contains_key(&parked) {
                map.insert(parked, value);
                return;
            }
            n += 1;
        }
    }
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }

    fn chance(&mut self, pct: usize) -> bool {
        self.below(100) < pct
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
}

const BIG: [&str; 2] = ["18446744073709551616", "123456789012345678901234567890"];

fn value(r: &mut Rng, depth: usize) -> String {
    match r.below(if depth > 2 { 3 } else { 5 }) {
        0 => (*r.pick(&["\"a\"", "\"\\u00e9\\/\"", "\"q\\\"}\"", "\"\""])).to_string(),
        1 => (*r.pick(&["0", "-0", "1.50", "1e2", BIG[0], BIG[1], "true", "null"])).to_string(),
        2 => "\"x\"".to_string(),
        3 => object(r, depth + 1),
        _ => {
            let items: Vec<String> = (0..r.below(3)).map(|_| value(r, depth + 1)).collect();
            format!("[{}]", items.join(","))
        }
    }
}

fn object(r: &mut Rng, depth: usize) -> String {
    let keys = [
        "a",
        "b",
        "x",
        "_source",
        "_source_original",
        "\\u005fsource",
        "pkg",
    ];
    let items: Vec<String> = (0..r.below(6))
        .map(|_| format!("\"{}\":{}", r.pick(&keys), value(r, depth)))
        .collect();
    let text = format!("{{{}}}", items.join(","));
    if depth == 0 && r.chance(10) {
        format!("  {text}\n")
    } else {
        text
    }
}

/// How many top-level members decode to `name`.
fn count(row: &[u8], name: &str) -> usize {
    KeyIndex::new()
        .read(row)
        .map_or(0, |members| members.count(name))
}

fn duplicates(row: &[u8]) -> bool {
    let mut index = KeyIndex::new();
    let Ok(members) = index.read(row) else {
        return false;
    };
    let names: Vec<String> = members.iter().map(|m| m.name().into_owned()).collect();
    let mut seen = std::collections::HashSet::new();
    !names.into_iter().all(|name| seen.insert(name))
}

/// 8,192 generated rows: with no key sent twice the row reads as the same
/// object as before, and its numbers keep their digits. With one sent twice,
/// the added key appears once and every value the row brought under it is
/// parked, where the pre-swap splice kept the last.
#[test]
fn splice_matches_the_pre_swap_splice_on_generated_rows() {
    let mut r = Rng(0x1234_5678_8765_4321);
    let fields_sets: [&[(&str, Value)]; 3] = [
        &[("_source", json!("dfe"))],
        &[("pkg", json!({"v": 1, "s": "q\"é"}))],
        &[("a", json!(7)), ("_source", json!(null))],
    ];
    let mut parked_more = 0;
    for case in 0..8_192 {
        let row = object(&mut r, 0).into_bytes();
        let fields: Vec<(String, Value)> = r
            .pick(&fields_sets)
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect();
        let old = pre_swap::splice_fields(Bytes::from(row.clone()), &fields);
        let new = splice_fields(Bytes::from(row.clone()), &fields);
        let shown = String::from_utf8_lossy(&row).into_owned();
        let read: Value = serde_json::from_slice(&new).unwrap();
        for big in BIG {
            if memchr::memmem::find(&row, big.as_bytes()).is_some() {
                assert!(
                    memchr::memmem::find(&new, big.as_bytes()).is_some(),
                    "case {case}: {shown}"
                );
            }
        }
        // The pre-swap splice appended a second copy of a key the row spelled
        // with an escape, a record the loader refuses.
        let old_doubled = fields.iter().any(|(key, _)| count(&old, key) > 1);
        if !duplicates(&row) && !old_doubled {
            assert_eq!(
                read,
                serde_json::from_slice::<Value>(&old).unwrap(),
                "case {case}: {shown}"
            );
            continue;
        }
        for (key, value) in &fields {
            assert_eq!(count(&new, key), 1, "case {case}: {shown}");
            assert_eq!(&read[key], value, "case {case}: {shown}");
            let brought = count(&row, key);
            let parked = (1..=brought)
                .filter(|n| {
                    let name = if *n == 1 {
                        format!("{key}_original")
                    } else {
                        format!("{key}_original_{n}")
                    };
                    count(&new, &name) > 0
                })
                .count();
            assert!(parked >= brought, "case {case}: {shown}");
            if brought > 1 {
                parked_more += 1;
            }
        }
    }
    assert!(parked_more > 0, "the generator reaches a key sent twice");
}

/// A key the row spells with an escape is the added key, so it takes the
/// added value once and its own value is parked.
#[test]
fn splice_reads_an_escaped_name_as_the_added_key() {
    let fields = [("_source".to_string(), json!("dfe"))];
    let row = Bytes::from_static(br#"{"\u005fsource":"theirs","id":1}"#);
    let spliced = splice_fields(row, &fields);
    assert_eq!(
        count(&spliced, "_source"),
        1,
        "{}",
        String::from_utf8_lossy(&spliced)
    );
    let read: Value = serde_json::from_slice(&spliced).unwrap();
    assert_eq!(read["_source"], "dfe");
    assert_eq!(read["_source_original"], "theirs");
    assert_eq!(read["id"], 1);
}

/// A row that is not an object `serde_json` reads keeps its bytes and takes
/// no field, as before.
#[test]
fn splice_leaves_what_it_cannot_read_as_before() {
    let fields = [("_source".to_string(), json!("dfe"))];
    for row in [
        &br#"{"_source":tru}"#[..],
        br#"{"_source":"a"} {"b":1}"#,
        br#"{"_source":"\ud800"}"#,
        b"[1,2]",
        b"not json",
        b"",
    ] {
        let old = pre_swap::splice_fields(Bytes::copy_from_slice(row), &fields);
        let new = splice_fields(Bytes::copy_from_slice(row), &fields);
        assert_eq!(new, old, "{}", String::from_utf8_lossy(row));
    }
}
