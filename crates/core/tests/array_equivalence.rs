// Project:   dfe-fetcher
// File:      crates/core/tests/array_equivalence.rs
// Purpose:   The JSON array framer against a reference framer on cases and generated bodies
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::pedantic)]

use bytes::Bytes;
use dfe_fetcher_core::frame::{ArrayFramer, Framer, split_array};
use serde_json::Value;

/// A hand-written array framer, which these tests compare against.
#[allow(dead_code, reason = "the tests call a part of the reference")]
mod reference {
    use bytes::{Bytes, BytesMut};
    use dfe_fetcher_core::error::{Error, Result};
    use dfe_fetcher_core::frame::Framer;
    use dfe_fetcher_core::frame::scan::trim_line;

    /// Outcome of one scan over the caller's buffer.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum Scan {
        /// A complete element occupies `start..end` of the buffer handed in.
        Element {
            /// First byte of the element.
            start: usize,
            /// One past its last byte.
            end: usize,
        },
        /// No complete element yet; bytes before `keep_from` can be discarded.
        NeedMore {
            /// Offset the next scan must start from (the open element's start, or
            /// the end of the consumed separators).
            keep_from: usize,
        },
        /// The array closed; `consumed` bytes were used and only whitespace may follow.
        Done {
            /// Bytes consumed by the closing bracket and everything before it.
            consumed: usize,
        },
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Kind {
        Container,
        Str,
        Scalar,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum State {
        Start,
        BeforeElement { after_comma: bool },
        InElement,
        AfterElement,
        Done,
    }

    /// Finds element boundaries in a top-level JSON array, resumable across chunks.
    #[derive(Debug)]
    pub struct ArrayScanner {
        state: State,
        kind: Kind,
        depth: u32,
        in_string: bool,
        escape: bool,
        /// Bytes of the open element already scanned, relative to its start, so a
        /// resumed scan does not walk them again.
        scanned: usize,
    }

    impl Default for ArrayScanner {
        fn default() -> Self {
            Self::new()
        }
    }

    impl ArrayScanner {
        /// A scanner at the start of a body.
        #[must_use]
        pub fn new() -> Self {
            Self {
                state: State::Start,
                kind: Kind::Scalar,
                depth: 0,
                in_string: false,
                escape: false,
                scanned: 0,
            }
        }

        /// Whether the closing bracket has been seen.
        #[must_use]
        pub fn is_done(&self) -> bool {
            self.state == State::Done
        }

        /// Scan `bytes` from offset 0. After an `Element`, call again with the
        /// buffer advanced past `end`; after `NeedMore`, with the buffer advanced to
        /// `keep_from` plus whatever arrived since.
        ///
        /// # Errors
        ///
        /// Returns [`Error::Decode`] when the bytes are not a JSON array: no opening
        /// bracket, a stray comma, a missing separator, or content after the close.
        pub fn scan(&mut self, bytes: &[u8]) -> Result<Scan> {
            let mut i = 0usize;
            loop {
                match self.state {
                    State::Start => {
                        i = skip_ws(bytes, i);
                        let Some(&b) = bytes.get(i) else {
                            return Ok(Scan::NeedMore { keep_from: i });
                        };
                        if b != b'[' {
                            return Err(Error::Decode(format!(
                                "json_array: body starts with {:?}, not `[`",
                                char::from(b)
                            )));
                        }
                        i += 1;
                        self.state = State::BeforeElement { after_comma: false };
                    }
                    State::BeforeElement { after_comma } => {
                        i = skip_ws(bytes, i);
                        let Some(&b) = bytes.get(i) else {
                            return Ok(Scan::NeedMore { keep_from: i });
                        };
                        if b == b']' {
                            if after_comma {
                                return Err(Error::Decode(format!(
                                    "json_array: stray comma before `]` at byte {i}"
                                )));
                            }
                            self.state = State::Done;
                            return Ok(Scan::Done { consumed: i + 1 });
                        }
                        if b == b',' {
                            return Err(Error::Decode(format!(
                                "json_array: empty element at byte {i}"
                            )));
                        }
                        self.kind = match b {
                            b'{' | b'[' => Kind::Container,
                            b'"' => Kind::Str,
                            _ => Kind::Scalar,
                        };
                        self.depth = 0;
                        self.in_string = false;
                        self.escape = false;
                        self.scanned = 0;
                        self.state = State::InElement;
                        // The element starts at `i`; the caller's buffer may begin
                        // here on the next call, so the element scan is relative.
                        return Ok(self.scan_element(bytes, i));
                    }
                    State::InElement => return Ok(self.scan_element(bytes, 0)),
                    State::AfterElement => {
                        i = skip_ws(bytes, i);
                        let Some(&b) = bytes.get(i) else {
                            return Ok(Scan::NeedMore { keep_from: i });
                        };
                        match b {
                            b',' => {
                                i += 1;
                                self.state = State::BeforeElement { after_comma: true };
                            }
                            b']' => {
                                self.state = State::Done;
                                return Ok(Scan::Done { consumed: i + 1 });
                            }
                            other => {
                                return Err(Error::Decode(format!(
                                    "json_array: expected `,` or `]` after element, found {:?} at byte {i}",
                                    char::from(other)
                                )));
                            }
                        }
                    }
                    State::Done => {
                        i = skip_ws(bytes, i);
                        if i < bytes.len() {
                            return Err(Error::Decode(format!(
                                "json_array: trailing content after `]` at byte {i}"
                            )));
                        }
                        return Ok(Scan::Done { consumed: i });
                    }
                }
            }
        }

        /// Scan the open element starting at `start`, resuming past bytes already seen.
        fn scan_element(&mut self, bytes: &[u8], start: usize) -> Scan {
            let mut i = start + self.scanned;
            while let Some(&b) = bytes.get(i) {
                match self.kind {
                    Kind::Container => {
                        if self.in_string {
                            if self.escape {
                                self.escape = false;
                            } else if b == b'\\' {
                                self.escape = true;
                            } else if b == b'"' {
                                self.in_string = false;
                            }
                        } else {
                            match b {
                                b'"' => self.in_string = true,
                                b'{' | b'[' => self.depth += 1,
                                b'}' | b']' => {
                                    self.depth -= 1;
                                    if self.depth == 0 {
                                        self.state = State::AfterElement;
                                        return Scan::Element { start, end: i + 1 };
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                    Kind::Str => {
                        // The opening quote is byte `start`; the string ends at the
                        // first unescaped quote after it.
                        if i > start {
                            if self.escape {
                                self.escape = false;
                            } else if b == b'\\' {
                                self.escape = true;
                            } else if b == b'"' {
                                self.state = State::AfterElement;
                                return Scan::Element { start, end: i + 1 };
                            }
                        }
                    }
                    Kind::Scalar => {
                        if matches!(b, b',' | b']') || b.is_ascii_whitespace() {
                            self.state = State::AfterElement;
                            return Scan::Element { start, end: i };
                        }
                    }
                }
                i += 1;
            }
            self.scanned = i - start;
            Scan::NeedMore { keep_from: start }
        }
    }

    fn skip_ws(bytes: &[u8], mut i: usize) -> usize {
        while bytes.get(i).is_some_and(u8::is_ascii_whitespace) {
            i += 1;
        }
        i
    }

    /// Streams the elements of a top-level array, holding at most one open
    /// element, which [`ArrayFramer::bounded`] caps: an element longer than the
    /// bound fails once the block that crosses it has been scanned.
    #[derive(Debug)]
    pub struct ArrayFramer {
        buf: BytesMut,
        scanner: ArrayScanner,
        max: usize,
    }

    impl Default for ArrayFramer {
        fn default() -> Self {
            Self {
                buf: BytesMut::new(),
                scanner: ArrayScanner::default(),
                max: usize::MAX,
            }
        }
    }

    impl ArrayFramer {
        /// Refuse an open element longer than `max` bytes.
        #[must_use]
        pub fn bounded(mut self, max: usize) -> Self {
            self.max = max;
            self
        }

        /// Bytes of the open element held right now.
        #[must_use]
        pub fn carried(&self) -> usize {
            self.buf.len()
        }

        fn drain(&mut self, out: &mut Vec<Bytes>) -> Result<()> {
            loop {
                match self.scanner.scan(&self.buf)? {
                    Scan::Element { start, end } => {
                        let element = self.buf.split_to(end).freeze().slice(start..);
                        out.push(element);
                    }
                    Scan::NeedMore { keep_from } => {
                        let _ = self.buf.split_to(keep_from);
                        return Ok(());
                    }
                    Scan::Done { consumed } => {
                        let _ = self.buf.split_to(consumed);
                        return Ok(());
                    }
                }
            }
        }
    }

    impl Framer for ArrayFramer {
        fn feed(&mut self, chunk: &Bytes, out: &mut Vec<Bytes>) -> Result<()> {
            self.buf.extend_from_slice(chunk);
            self.drain(out)?;
            // What the scan could not close is one open element; a block that
            // carries it past the bound fails here rather than growing the buffer.
            if self.buf.len() > self.max {
                return Err(Error::OversizePage { max: self.max });
            }
            Ok(())
        }

        fn finish(&mut self, out: &mut Vec<Bytes>) -> Result<()> {
            self.drain(out)?;
            if !self.scanner.is_done() {
                return Err(Error::Decode(
                    "json_array: body ended before the closing `]`".into(),
                ));
            }
            if !trim_line(&self.buf).is_empty() {
                return Err(Error::Decode(
                    "json_array: trailing content after `]`".into(),
                ));
            }
            Ok(())
        }
    }

    /// The elements of the array occupying `page[start..end]`, as slices of `page`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Decode`] when the range is not a complete JSON array.
    pub fn split_array(page: &Bytes, start: usize, end: usize) -> Result<Vec<Bytes>> {
        let mut scanner = ArrayScanner::new();
        let mut rows = Vec::new();
        let mut pos = start;
        loop {
            match scanner.scan(&page[pos..end])? {
                Scan::Element { start: s, end: e } => {
                    rows.push(page.slice(pos + s..pos + e));
                    pos += e;
                }
                Scan::NeedMore { .. } => {
                    return Err(Error::Decode(
                        "json_array: body ended before the closing `]`".into(),
                    ));
                }
                Scan::Done { consumed } => {
                    pos += consumed;
                    if pos < end {
                        scanner.scan(&page[pos..end])?;
                    }
                    return Ok(rows);
                }
            }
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

fn string(r: &mut Rng) -> String {
    let parts = [
        "a", " ", "\\\"", "\\\\", "\\n", "\\u00e9", "é", "}", "{", "]", ",", "[", "\\/",
    ];
    let mut s = String::from("\"");
    for _ in 0..r.below(5) {
        s.push_str(r.pick(&parts));
    }
    s.push('"');
    s
}

fn value(r: &mut Rng, depth: usize) -> String {
    match r.below(if depth > 2 { 3 } else { 5 }) {
        0 => string(r),
        1 => (*r.pick(&[
            "0",
            "-1",
            "1.50",
            "1e2",
            "18446744073709551616",
            "true",
            "null",
        ]))
        .to_string(),
        2 => string(r),
        3 => object(r, depth + 1),
        _ => {
            let items: Vec<String> = (0..r.below(4)).map(|_| value(r, depth + 1)).collect();
            format!("[{}]", items.join(","))
        }
    }
}

fn object(r: &mut Rng, depth: usize) -> String {
    let spaced = r.chance(30);
    let items: Vec<String> = (0..r.below(5))
        .map(|_| {
            let key = r.pick(&["a", "b", "k\\u0061", "_source"]);
            let v = value(r, depth);
            if spaced {
                format!(" \"{key}\" : {v} ")
            } else {
                format!("\"{key}\":{v}")
            }
        })
        .collect();
    format!("{{{}}}", items.join(","))
}

fn corrupt(r: &mut Rng, text: &str) -> Vec<u8> {
    let mut b = text.as_bytes().to_vec();
    if b.is_empty() {
        return b;
    }
    let at = r.below(b.len());
    match r.below(4) {
        0 => b.truncate(at),
        1 => b.insert(at, *r.pick(b"{}[],:\"\\x \n")),
        2 => {
            b.remove(at);
        }
        _ => b.extend_from_slice(r.pick(&[&b" x"[..], b"}", b",", b" {\"z\":1}"])),
    }
    b
}

fn array_body(r: &mut Rng) -> Vec<u8> {
    let sep = *r.pick(&[",", ", ", " ,\n"]);
    let items: Vec<String> = (0..r.below(5))
        .map(|_| {
            if r.chance(20) {
                value(r, 1)
            } else {
                object(r, 0)
            }
        })
        .collect();
    let text = format!(
        "{}[{}]{}",
        r.pick(&["", " ", "\n"]),
        items.join(sep),
        r.pick(&["", " ", "\n"])
    );
    if r.chance(25) {
        corrupt(r, &text)
    } else {
        text.into_bytes()
    }
}

fn chunks(r: &mut Rng, body: &[u8]) -> Vec<Bytes> {
    let mut out = Vec::new();
    let mut at = 0;
    while at < body.len() {
        let n = 1 + r.below(24.min(body.len() - at));
        out.push(Bytes::copy_from_slice(&body[at..at + n]));
        at += n;
    }
    out
}

/// The rows a framer gives over `parts`, and whether it failed.
fn run(framer: &mut dyn Framer, parts: &[Bytes]) -> (Vec<Bytes>, bool) {
    let mut rows = Vec::new();
    for part in parts {
        let mut out = Vec::new();
        let fed = framer.feed(part, &mut out);
        rows.extend(out);
        if fed.is_err() {
            return (rows, true);
        }
    }
    let failed = framer.finish(&mut rows).is_err();
    (rows, failed)
}

fn valid(bytes: &[u8]) -> bool {
    serde_json::from_slice::<Value>(bytes).is_ok()
}

/// 8,192 generated arrays cut into random blocks: on JSON `serde_json` reads,
/// every element and every failure the reference gives, streamed and as a page. On
/// anything else, every array the reference framer refuses is refused too,
/// and the rest differ only where it handed on an element that is not JSON.
#[test]
fn arrays_match_the_reference_framer_on_generated_bodies() {
    let mut r = Rng(0xdead_beef_cafe_f00d);
    let mut refused_garbage = 0;
    for case in 0..8_192 {
        let body = array_body(&mut r);
        let parts = chunks(&mut r, &body);
        let old = run(&mut reference::ArrayFramer::default(), &parts);
        let new = run(&mut ArrayFramer::default(), &parts);
        let page = Bytes::from(body.clone());
        let old_page = reference::split_array(&page, 0, page.len()).ok();
        let new_page = split_array(&page, 0, page.len()).ok();
        let shown = String::from_utf8_lossy(&body).into_owned();
        if valid(&body) {
            assert_eq!(new, old, "case {case}: {shown}");
            assert_eq!(new_page, old_page, "case {case}: {shown}");
            continue;
        }
        if old.1 {
            assert!(
                new.1,
                "case {case}: the reference refuses, the framer does not: {shown}"
            );
        }
        if new != old {
            assert!(new.1, "case {case}: {shown}");
            assert!(
                old.1 || old.0.iter().any(|row| !valid(row)),
                "case {case}: differs where every reference element is JSON: {shown}"
            );
            refused_garbage += 1;
        }
        if old_page.is_none() {
            assert!(new_page.is_none(), "case {case}: {shown}");
        }
    }
    assert!(
        refused_garbage > 0,
        "the generator reaches the refused class"
    );
}

/// The cases the framer tests pin, against the reference framer.
#[test]
fn named_cases_match_the_reference_framers() {
    let arrays: [&[&[u8]]; 7] = [
        &[b"[{\"a\":1},", b" {\"a\":", b"2}]"],
        &[b"[", b"]"],
        &[b"[{\"a\":1}"],
        &[b"[{\"a\":1}] x"],
        &[b""],
        &[b"[{\"a\":1},]"],
        &[br#"[ {"a":[1,2]} , "x]" , 12 ,true]"#],
    ];
    for parts in arrays {
        let parts: Vec<Bytes> = parts.iter().map(|p| Bytes::copy_from_slice(p)).collect();
        assert_eq!(
            run(&mut ArrayFramer::default(), &parts),
            run(&mut reference::ArrayFramer::default(), &parts)
        );
    }
}
