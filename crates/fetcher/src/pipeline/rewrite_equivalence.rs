// Project:   dfe-fetcher
// File:      crates/fetcher/src/pipeline/rewrite_equivalence.rs
// Purpose:   The reserved-key rewrite against the pre-swap rewrite on generated records
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

use super::{RESERVED_KEYS, Stamp, is_plain_object, stamp_object};
use scalo::grippo::json::KeyIndex;
use serde::de::IgnoredAny;
use serde_json::Value;

/// The pre-swap rewrite, kept as the oracle for these tests.
mod pre_swap {
    use super::super::{RESERVED_KEYS, Stamp};
    use serde_json::{Map, Value};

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

    pub(super) fn rewrite_reserved_keys(
        raw: &[u8],
        now_ms: u64,
        stamp: &Stamp<'_>,
    ) -> Option<Vec<u8>> {
        let Value::Object(mut map) = serde_json::from_slice(raw).ok()? else {
            return None;
        };
        for key in RESERVED_KEYS {
            if let Some(existing) = map.remove(key) {
                park_original(&mut map, key, existing);
            }
        }
        map.insert("_timestamp_fetcher".to_string(), now_ms.into());
        map.insert("_timestamp_received".to_string(), now_ms.into());
        map.insert("_source".to_string(), stamp.dfe_source.into());
        map.insert("_source_fetcher".to_string(), stamp.source.into());
        map.insert("_org_id".to_string(), stamp.org.into());
        serde_json::to_vec(&map).ok()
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
        "x",
        "_source",
        "_source_original",
        "\\u005fsource",
        "_org_id",
        "_timestamp_fetcher",
        "_source_fetcher",
    ];
    let items: Vec<String> = (0..r.below(6))
        .map(|_| format!("\"{}\":{}", r.pick(&keys), value(r, depth)))
        .collect();
    format!("{{{}}}", items.join(","))
}

fn corrupt(r: &mut Rng, text: &str) -> Vec<u8> {
    let mut b = text.as_bytes().to_vec();
    if b.is_empty() {
        return b;
    }
    let at = r.below(b.len());
    match r.below(3) {
        0 => b.truncate(at),
        1 => b.insert(at, *r.pick(b"{}[],:\"x")),
        _ => b.extend_from_slice(b" x"),
    }
    b
}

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

/// The parked names `<key>_original`, `<key>_original_2` and on that `row`
/// holds, up to `brought`.
fn parked(row: &[u8], key: &str, brought: usize) -> usize {
    (1..=brought)
        .filter(|n| {
            let name = if *n == 1 {
                format!("{key}_original")
            } else {
                format!("{key}_original_{n}")
            };
            count(row, &name) > 0
        })
        .count()
}

/// 8,192 generated records: what the pre-swap rewrite refused is refused,
/// and the rest read as the same object when no key is sent twice. With a key
/// sent twice, each reserved key appears once and every value the record
/// brought under it is parked, where the pre-swap rewrite kept the last. A
/// number keeps its digits.
#[test]
fn rewrite_matches_the_pre_swap_rewrite_on_generated_records() {
    let stamp = Stamp::new("ingest", "ingest.\"source\"", "org-1");
    let mut r = Rng(0x0f0f_0f0f_1234_5678);
    let mut parked_more = 0;
    for case in 0..8_192 {
        let text = object(&mut r, 0);
        let row = if r.chance(15) {
            corrupt(&mut r, &text)
        } else {
            text.into_bytes()
        };
        let shown = String::from_utf8_lossy(&row).into_owned();
        let old = pre_swap::rewrite_reserved_keys(&row, 1_764_460_800_000, &stamp);
        let new = stamp_object(&row, 1_764_460_800_000, &stamp, true);
        let (Some(old), Some(new)) = (old.as_ref(), new.as_ref()) else {
            assert_eq!(old.is_none(), new.is_none(), "case {case}: {shown}");
            continue;
        };
        for big in BIG {
            if memchr::memmem::find(&row, big.as_bytes()).is_some() {
                assert!(
                    memchr::memmem::find(new, big.as_bytes()).is_some(),
                    "case {case}: {shown}"
                );
            }
        }
        let read: Value = serde_json::from_slice(new).unwrap();
        if !duplicates(&row) {
            let before: Value = serde_json::from_slice(old).unwrap();
            assert_eq!(read, before, "case {case}: {shown}");
            continue;
        }
        for key in RESERVED_KEYS {
            assert_eq!(count(new, key), 1, "case {case}: {shown}");
            let brought = count(&row, key);
            assert!(parked(new, key, brought) >= brought, "case {case}: {shown}");
            if brought > 1 {
                parked_more += 1;
            }
        }
    }
    assert!(parked_more > 0, "the generator reaches a key sent twice");
}

/// Bodies built from these are often a value or two, or close to one.
const PIECES: [&str; 14] = [
    "{",
    "}",
    "[",
    "]",
    "\"",
    "\"a\":",
    ",",
    ":",
    " ",
    "1",
    "\\",
    "\n",
    "{\"b\":2}",
    "\"}{\"",
];

/// A body read as a plain object holds one value to its last byte, and is
/// stamped as the full read stamps it.
#[test]
fn a_plain_object_stamps_as_the_full_read_does() {
    let stamp = Stamp::new("ingest", "ingest.source", "org-1");
    let mut r = Rng(0x1357_9bdf_0246_8ace);
    let (mut plain, mut whole) = (0, 0);
    for case in 0..200_000 {
        let row = if case % 4 == 0 {
            object(&mut r, 0)
        } else {
            let inner: String = (0..r.below(12)).map(|_| *r.pick(&PIECES)).collect();
            format!("{{\"a\":{inner}}}")
        };
        if !is_plain_object(row.as_bytes()) {
            continue;
        }
        plain += 1;
        let mut values = serde_json::Deserializer::from_str(&row).into_iter::<IgnoredAny>();
        if values.next().is_some_and(|first| first.is_ok()) {
            assert_eq!(values.byte_offset(), row.len(), "case {case}: {row}");
        }
        if let Some(full) = stamp_object(row.as_bytes(), 1_764_460_800_000, &stamp, true) {
            whole += 1;
            let quick = stamp_object(row.as_bytes(), 1_764_460_800_000, &stamp, false);
            assert_eq!(quick, Some(full), "case {case}: {row}");
        }
    }
    assert!(
        plain > 1_000 && whole > 1_000,
        "{plain} plain, {whole} whole"
    );
}
