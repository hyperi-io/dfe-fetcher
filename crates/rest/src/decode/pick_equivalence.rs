// Project:   dfe-fetcher
// File:      crates/rest/src/decode/pick_equivalence.rs
// Purpose:   The parts read of a page body against the whole tree of it
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Every body here is read twice, as a whole tree and through [`Wanted`]. Each
//! pointer, predicate and pager must answer the same from both, or the body
//! must fail both with the same text.

use std::collections::HashMap;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue};
use serde_json::Value;
use serde_json::value::RawValue;

use super::pick::{Wanted, child};
use crate::page::{PageMeta, Pager};
use crate::profile::template::{Predicate, TemplateCtx};
use crate::profile::{PagerStrategy, PaginateSpec};

/// What the pagers and error texts of the shipped profiles read, and the
/// edges of the pointer grammar.
const POINTERS: &[&str] = &[
    "/next_key",
    "/cursor",
    "/next",
    "/nextToken",
    "/nextRecordsUrl",
    "/@odata.nextLink",
    "/d/__next",
    "/response_metadata/next_cursor",
    "/response/metadata/next_offset",
    "/meta/pagination/total",
    "/result_info/total_pages",
    "/error/message",
    "/error/message/value",
    "/0/message",
    "/items/1/id",
    "/items/01/id",
    "/items",
    "/a~1b/c~0d",
    "/a.b",
    "/a/b/c",
    "/a",
    "/",
    "/missing/path",
    "no-slash",
    "",
];

const PREDICATES: &[&str] = &[
    // The shipped profiles' own.
    "body.stat != 'OK'",
    "body.ok == false",
    "body.success == false",
    "has(body.error)",
    "body.has_more == false",
    // Paths, dotted keys and indexes.
    "has(body.error.message)",
    "has(body.error.code)",
    "body['error.code'] == 1",
    "body.a.b.c == 1",
    "body['a.b'].c == 1",
    "body.items[0].id == 0",
    "size(body.items) > 1",
    "body.a == body.items",
    // The whole body.
    "size(body) > 1",
    "'next' in body",
    // No part of the body.
    "headers.next == 'n'",
];

/// Bodies in the shapes the REST fixture server and the providers answer with.
const PAGES: &[&str] = &[
    r#"{"assets":[{"id":0},{"id":1}],"next_key":"key-5"}"#,
    r#"{"result":[{"id":100}],"result_info":{"total_pages":3}}"#,
    r#"{"resources":[{"id":0}],"meta":{"pagination":{"total":250}}}"#,
    r#"{"items":[{"id":0},{"id":1}],"cursor":"r1","has_more":true}"#,
    r#"{"findingIds":["f1","f2"],"nextToken":"from-2"}"#,
    r#"{"totalSize":3,"done":false,"nextRecordsUrl":"/instance/query/c1","records":[{"id":0}]}"#,
    r#"{"records":[{"id":0}],"next":"http://127.0.0.1:1/offhost/next"}"#,
    r#"{"ok":false,"error":"invalid_auth"}"#,
    r#"{"error":{"code":"AF20051","message":"Content requested has already expired."}}"#,
    r#"[{"message":"no valid session"}]"#,
    r#"{"value":[{"id":1}],"@odata.nextLink":"https://graph.example/v1.0/x?$skiptoken=7"}"#,
    r#"{"stat":"OK","response":{"authlogs":[{"n":1}],"metadata":{"next_offset":["1532951895000","af0ba235"]}}}"#,
    r#"{"ok":true,"entries":[],"response_metadata":{"next_cursor":""}}"#,
    include_str!("../../../fetcher/tests/fixtures/s4hana_odata_v2_page1.json"),
    include_str!("../../../fetcher/tests/fixtures/s4hana_odata_v2_page2.json"),
];

const EDGES: &[&str] = &[
    // Repeated keys: the last stands, whatever it holds.
    r#"{"next":"a","next":"b"}"#,
    r#"{"a":{"b":{"c":1}},"a":{"x":2}}"#,
    r#"{"a":{"b":{"c":1}},"a":7,"next":null,"next":"n"}"#,
    // Numbers past 64 bits, and the edges of them.
    r#"{"next":18446744073709551615,"cursor":18446744073709551616,"a":-9223372036854775809}"#,
    r#"{"next":123456789012345678901234567890,"x":-0,"a":1.0,"cursor":1e2}"#,
    r#"{"next":0.1,"cursor":1E-400,"a":-0.0}"#,
    r#"{"next":"n","x":1e400}"#,
    r#"{"x":[1,{"y":-1e999}],"next":"n"}"#,
    r#"{"next":01}"#,
    r#"{"x":1.,"next":"n"}"#,
    // Nulls, and bodies that are no object.
    r#"{"next":null,"a":null,"error":null,"items":null,"ok":true}"#,
    "null",
    "true",
    r#""text""#,
    "7",
    "[]",
    "{}",
    // Escaped keys and text.
    r#"{"n\u0065xt":"n","a\/b":{"c~d":"tilde"},"\u0061":{"b":1}}"#,
    r#"{"next":"\ud83d\ude00\n\"","\u00e9":1}"#,
    // Keys holding a dot.
    r#"{"error.code":1,"a.b":{"c":1}}"#,
    r#"{"error":{"code":2},"error.code":1,"a":{"b.c":1}}"#,
    r#"{"a":{"b":{"c":1}},"a.b":2,"a.b.c":3}"#,
    // A list or scalar in the middle of a path.
    r#"{"a":[{"b":{"c":1}}],"error":["message"],"items":{"0":{"id":0},"1":{"id":1}}}"#,
    r#"{"a":5,"error":"text","response":[1],"d":"x","items":"y","meta":true}"#,
    r#"{"a":{"b":[1,2]},"items":[{"id":0},{"id":1},{"id":2}],"":"empty key"}"#,
    // Cut short, and bytes after the end.
    "",
    " ",
    r#"{"next":"n""#,
    r#"{"x":[1,2,"next":"n"}"#,
    r#"{"next":"n"} "#,
    r#"{"next":"n"} x"#,
    r#"{"next":"n"}{"next":"m"}"#,
    r#"{"next":"n",}"#,
    r#"{"x":[1,],"next":"n"}"#,
    r#"{next:"n"}"#,
    // Lone surrogates and a control character, in text and in a key.
    r#"{"next":"n","x":"\ud800"}"#,
    r#"{"next":"\udc00"}"#,
    r#"{"\ud800x":1,"next":"n"}"#,
    "{\"x\":\"a\u{1}b\",\"next\":\"n\"}",
    // The key serde_json reads as JSON held in a string.
    r#"{"$serde_json::private::RawValue":"{\"next\":\"n\"}"}"#,
    r#"{"x":{"$serde_json::private::RawValue":"[1,"},"next":"n"}"#,
    r#"{"x":{"$serde_json::private::RawValue":"1e400"},"next":"n"}"#,
    r#"{"x":{"$serde_json::private::RawValue":7},"next":"n"}"#,
    r#"{"x":{"$serde_json::private::RawValue":"1","y":2},"next":"n"}"#,
    r#"{"next":"n","$serde_json::private::RawValue":"1e400"}"#,
];

struct Readers {
    predicates: Vec<Predicate>,
    pagers: Vec<Pager>,
    headers: HeaderMap,
}

impl Readers {
    fn new() -> Self {
        let mut pagers = Vec::new();
        for pointer in POINTERS {
            let from = Some(format!("body:{pointer}"));
            let cursor = |stop_when: Option<&str>| PaginateSpec {
                strategy: PagerStrategy::Cursor,
                from: from.clone(),
                into: Some("query:cursor".into()),
                stop_when: stop_when.map(str::to_owned),
                ..PaginateSpec::default()
            };
            for spec in [
                cursor(None),
                cursor(Some("body.has_more == false")),
                PaginateSpec {
                    strategy: PagerStrategy::RequestPath,
                    from: from.clone(),
                    base: Some("https://api.example.com".into()),
                    ..PaginateSpec::default()
                },
                PaginateSpec {
                    strategy: PagerStrategy::PageNumber,
                    param: Some("page".into()),
                    total_pages_at: Some((*pointer).into()),
                    ..PaginateSpec::default()
                },
                PaginateSpec {
                    strategy: PagerStrategy::Offset,
                    param: Some("offset".into()),
                    total_at: Some((*pointer).into()),
                    ..PaginateSpec::default()
                },
            ] {
                pagers.push(Pager::build(&spec).unwrap());
            }
        }
        Self {
            predicates: PREDICATES
                .iter()
                .map(|text| Predicate::compile(text).unwrap())
                .collect(),
            pagers,
            headers: HeaderMap::from_iter([(
                HeaderName::from_static("next"),
                HeaderValue::from_static("n"),
            )]),
        }
    }

    /// Read `body` both ways for every reader. Returns whether it is well formed.
    fn compare(&self, body: &[u8]) -> bool {
        let text: String = String::from_utf8_lossy(body).chars().take(300).collect();
        let tree = serde_json::from_slice::<Value>(body);
        let read = |wanted: &Wanted| match (wanted.read(body), &tree) {
            (Ok(new), Ok(old)) => Some((new, old)),
            (Err(new), Err(old)) => {
                assert_eq!(new.to_string(), old.to_string(), "{wanted:?} of {text}");
                None
            }
            (new, old) => panic!("{wanted:?} of {text}: {new:?} against {old:?}"),
        };
        for pointer in POINTERS {
            let mut wanted = Wanted::nothing();
            wanted.pointer(pointer);
            if let Some((new, old)) = read(&wanted) {
                let show = |v: &Value| v.pointer(pointer).map(ToString::to_string);
                assert_eq!(show(&new), show(old), "{pointer:?} of {text}");
            }
        }
        for (predicate, source) in self.predicates.iter().zip(PREDICATES) {
            let mut wanted = Wanted::nothing();
            wanted.predicate(predicate);
            if let Some((new, old)) = read(&wanted) {
                let eval = |v: &Value| {
                    let mut ctx = TemplateCtx::new();
                    ctx.set("body", v.clone());
                    ctx.set("headers", PageMeta::new(&self.headers, None).headers_json());
                    predicate.eval(&ctx).map_err(|e| e.to_string())
                };
                assert_eq!(eval(&new), eval(old), "{source} of {text}");
            }
        }
        for pager in &self.pagers {
            let mut wanted = Wanted::nothing();
            pager.want(&mut wanted);
            if let Some((new, old)) = read(&wanted) {
                let advance = |v: &Value| {
                    let meta = PageMeta::new(&self.headers, Some(2));
                    let next = pager.advance(&pager.first(), &meta, Some(v));
                    next.map_err(|e| e.to_string())
                };
                assert_eq!(advance(&new), advance(old), "{pager:?} of {text}");
            }
        }
        tree.is_ok()
    }
}

#[test]
fn the_parts_read_of_a_body_answer_as_its_whole_tree_does() {
    let readers = Readers::new();
    for page in PAGES {
        assert!(readers.compare(page.as_bytes()), "{page}");
    }
    for body in EDGES {
        readers.compare(body.as_bytes());
    }
    for body in [
        &b"{\"next\":\"n\",\"x\":\"\xff\"}"[..],
        b"{\"next\":\"\xc3\x28\"}",
        b"{\"\xff\":1,\"next\":\"n\"}",
        b"{\"next\":\"n\"}\xff",
        b"\xef\xbb\xbf{\"next\":\"n\"}",
    ] {
        assert!(!readers.compare(body), "{body:?}");
    }
    // The parser takes 127 levels, the body's own object among them.
    for (depth, reads) in [(125, true), (126, true), (127, false), (4096, false)] {
        for (open, close) in [("[", "]"), (r#"{"k":"#, "}")] {
            let nest = format!("{}1{}", open.repeat(depth), close.repeat(depth));
            for key in ["x", "next", "a"] {
                let body = format!(r#"{{"{key}":{nest},"cursor":"c"}}"#);
                assert_eq!(readers.compare(body.as_bytes()), reads, "{key} at {depth}");
            }
        }
    }
}

#[test]
fn a_page_cut_short_or_damaged_reads_as_its_whole_tree_does() {
    let readers = Readers::new();
    for page in PAGES.iter().chain(EDGES) {
        for end in 0..page.len().min(120) {
            readers.compare(&page.as_bytes()[..end]);
        }
    }
    let mut state = 0x9E37_79B9_7F4A_7C15_u64;
    let mut below = |n: usize| {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        (state % n as u64) as usize
    };
    let bytes = b"{}[]\",:\\ue0129.-tfn \xff";
    let mut well_formed = 0;
    for _ in 0..2000 {
        let mut body = PAGES[below(PAGES.len())].as_bytes().to_vec();
        for _ in 0..=below(3) {
            let at = below(body.len());
            body[at] = bytes[below(bytes.len())];
        }
        well_formed += usize::from(readers.compare(&body));
    }
    assert!((200..1800).contains(&well_formed), "{well_formed}");
}

/// Each shipped predicate reads one member of the body.
#[test]
fn a_predicate_wants_the_paths_it_reads_and_the_whole_body_when_it_reads_the_body_itself() {
    let keys = |path: &[&str]| {
        path.iter().rev().fold(Wanted::All, |inner, key| {
            Wanted::Keys(vec![((*key).to_owned(), inner)])
        })
    };
    for (source, want) in [
        ("body.stat != 'OK'", keys(&["stat"])),
        ("body.ok == false", keys(&["ok"])),
        ("body.success == false", keys(&["success"])),
        ("has(body.error)", keys(&["error"])),
        ("body.has_more == false", keys(&["has_more"])),
        ("body['error.code'] == 1", keys(&["error.code"])),
        ("body.a.b.c == 1", keys(&["a", "b", "c"])),
        ("body.items[0].id == 0", keys(&["items"])),
        ("size(body) > 1", Wanted::All),
        ("'next' in body", Wanted::All),
        ("headers.next == 'n'", Wanted::nothing()),
    ] {
        let mut wanted = Wanted::nothing();
        wanted.predicate(&Predicate::compile(source).unwrap());
        assert_eq!(wanted, want, "{source}");
    }
}

/// [`child`] against a map or list of every member of the object or list.
#[test]
fn the_child_at_a_segment_is_the_one_a_map_or_list_of_them_all_holds() {
    fn listed(json: &[u8], segment: &str) -> Result<Option<String>, String> {
        let text = |raw: &&RawValue| raw.get().to_owned();
        if json.first() == Some(&b'{') {
            let map: HashMap<String, &RawValue> =
                serde_json::from_slice(json).map_err(|e| e.to_string())?;
            return Ok(map.get(segment).map(text));
        }
        let list: Vec<&RawValue> = serde_json::from_slice(json).map_err(|e| e.to_string())?;
        let index = segment.parse::<usize>().ok();
        Ok(index.and_then(|i| list.get(i)).map(text))
    }
    let segments = [
        "next", "a", "a/b", "items", "d", "0", "1", "01", "+1", "-1", "",
    ];
    let damaged: &[&[u8]] = &[
        b"{\"x\":\"\xff\",\"next\":1}",
        b"[\"\xff\",1]",
        b"[1,2",
        b"[1,2,3]",
    ];
    let bodies = PAGES.iter().chain(EDGES).map(|body| body.as_bytes());
    for body in bodies.chain(damaged.iter().copied()) {
        if !matches!(body.first(), Some(b'{' | b'[')) {
            continue;
        }
        for segment in segments {
            let new = child(body, segment)
                .map(|raw| raw.map(|raw| raw.get().to_owned()))
                .map_err(|e| e.to_string());
            let text = String::from_utf8_lossy(body);
            assert_eq!(new, listed(body, segment), "{segment:?} of {text}");
        }
    }
}
