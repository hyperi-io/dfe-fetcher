// Project:   dfe-fetcher
// File:      crates/core/src/autoparse.rs
// Purpose:   Opt-in grippo format detection over each framed text line
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Autoparse: grippo's format detection over each line a line framer yields.
//!
//! An instance with autoparse on has its plans compiled when its shape is
//! built, never per row. A line a candidate format takes leaves as that
//! format's fields as JSON, the line itself dropped. Any other line leaves as
//! it would with autoparse off, and parsing it allocates nothing.
//!
//! ```yaml
//! sources:
//!   file:
//!     fw:
//!       topic: fw
//!       autoparse:
//!         enabled: true
//!         candidates: [syslog, cef, leef, xml]
//! ```
//!
//! `autowash` reads as `autoparse` in a config file. A block that sets both
//! fails to load.

use std::cell::RefCell;
use std::fmt;
use std::sync::Arc;

use bytes::Bytes;
use metrics::Counter;
use scalo::grippo::format::Formats;
use scalo::grippo::number::NumberReading;
use scalo::grippo::parse::{FieldBuffers, ParseConfig, ParsePlan, ParseStatus, Resolve};
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::metric_names;

/// The formats a text line is tried against when `candidates` is unset.
pub const TEXT_CANDIDATES: &[&str] = &["syslog", "cef", "leef", "xml"];

/// The formats an NDJSON line is tried against when `candidates` is unset.
/// `ndjson` is never one: it would re-write every JSON row with its nested
/// keys flattened.
pub const NDJSON_CANDIDATES: &[&str] = &["gelf"];

/// The candidates that read a JSON document. A line that opens one skips
/// detection unless a candidate is one of these.
pub const JSON_FORMATS: &[&str] = &["gelf"];

thread_local! {
    /// The field buffers this thread parses into, kept between lines.
    static BUFFERS: RefCell<FieldBuffers> = RefCell::new(FieldBuffers::new());
    /// The JSON of the line this thread is writing, kept between lines.
    static SCRATCH: RefCell<String> = const { RefCell::new(String::new()) };
}

/// One instance's `autoparse` block.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct AutoparseConfig {
    /// Detect each line's format and send the fields it holds. Off by default.
    pub enabled: bool,

    /// The grippo formats tried, in order. Unset takes `[syslog, cef, leef,
    /// xml]` for a text line and `[gelf]` for an NDJSON line.
    pub candidates: Option<Vec<String>>,
}

/// What a framer's lines are, which picks the default candidates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lines {
    /// Text lines, wrapped as `{"line": ...}` when no format takes them.
    Text,
    /// NDJSON lines, passed through when no format takes them.
    Ndjson,
}

impl Lines {
    fn defaults(self) -> &'static [&'static str] {
        match self {
            Lines::Text => TEXT_CANDIDATES,
            Lines::Ndjson => NDJSON_CANDIDATES,
        }
    }
}

impl AutoparseConfig {
    /// The problem with this block as `(field, problem)`, `None` when it
    /// compiles or is off.
    #[must_use]
    pub fn problem(&self) -> Option<(&'static str, String)> {
        let names = match &self.candidates {
            Some(names) if self.enabled => names,
            _ => return None,
        };
        if names.is_empty() {
            return Some((
                "autoparse.candidates",
                "is empty: list the formats to detect, or leave it unset".to_owned(),
            ));
        }
        compile(names.clone(), "fetcher.check")
            .err()
            .map(|e| ("autoparse.candidates", e))
    }

    fn candidates(&self, lines: Lines) -> Vec<String> {
        self.candidates.clone().unwrap_or_else(|| {
            lines
                .defaults()
                .iter()
                .map(|name| (*name).to_owned())
                .collect()
        })
    }
}

/// A plan over `candidates` named `name`, or why it does not compile with the
/// formats this build has.
fn compile(candidates: Vec<String>, name: &str) -> std::result::Result<ParsePlan, String> {
    let formats = Formats::stock();
    let mut config = ParseConfig::from_chain("auto").map_err(|e| e.to_string())?;
    config.name = Some(name.to_owned());
    config.candidates = Some(candidates);
    ParsePlan::compile(&config, &formats).map_err(|e| {
        let known: Vec<String> = formats
            .candidates()
            .iter()
            .map(|p| p.name().to_owned())
            .collect();
        format!("{e} (this build has: {})", known.join(", "))
    })
}

/// One source's compiled plan and its counters.
pub struct Autoparser {
    plan: ParsePlan,
    /// A line that opens JSON goes to the plan only when a candidate reads JSON.
    reads_json: bool,
    /// A hit counter per candidate, built once.
    hits: Vec<(String, Counter)>,
    misses: Counter,
    source: Arc<str>,
}

impl fmt::Debug for Autoparser {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Autoparser")
            .field("source", &self.source)
            .field("reads_json", &self.reads_json)
            .finish_non_exhaustive()
    }
}

impl Autoparser {
    fn build(config: &AutoparseConfig, source: &str, lines: Lines) -> Result<Self> {
        let candidates = config.candidates(lines);
        let reads_json = candidates
            .iter()
            .any(|name| JSON_FORMATS.contains(&name.as_str()));
        let plan = compile(candidates.clone(), &format!("fetcher.{source}"))
            .map_err(|e| Error::Config(format!("autoparse.candidates: {e}")))?;
        let hits = candidates
            .into_iter()
            .map(|format| {
                let counter = metrics::counter!(
                    metric_names::AUTOPARSE_HITS_TOTAL,
                    "source" => source.to_owned(),
                    "format" => format.clone()
                );
                (format, counter)
            })
            .collect();
        Ok(Self {
            plan,
            reads_json,
            hits,
            misses: metrics::counter!(metric_names::AUTOPARSE_MISSES_TOTAL, "source" => source.to_owned()),
            source: Arc::from(source),
        })
    }

    /// The row `line` parses to: its fields as JSON when a format takes it,
    /// `None` when none does or its fields can't be written as JSON.
    #[must_use]
    pub fn parse(&self, line: &[u8]) -> Option<Bytes> {
        if !self.reads_json && opens_json(line) {
            self.misses.increment(1);
            return None;
        }
        let hit = BUFFERS.with_borrow_mut(|buffers| {
            SCRATCH.with_borrow_mut(|json| {
                let mut fields = std::mem::take(buffers).open(line);
                let outcome = self.plan.parse(line, &mut fields);
                let format = outcome
                    .format()
                    .filter(|_| outcome.layers() > 0 && outcome.status() != ParseStatus::Rejected)
                    .filter(|_| {
                        json.clear();
                        fields.write_json(NumberReading::Exact, json).is_ok()
                    });
                *buffers = fields.close();
                // An exact-size copy, so the row's length is what it holds.
                format.map(|format| (format, Bytes::copy_from_slice(json.as_bytes())))
            })
        });
        let Some((format, row)) = hit else {
            self.misses.increment(1);
            return None;
        };
        self.count_hit(format);
        Some(row)
    }

    fn count_hit(&self, format: &'static str) {
        match self.hits.iter().find(|(name, _)| name == format) {
            Some((_, counter)) => counter.increment(1),
            None => metrics::counter!(
                metric_names::AUTOPARSE_HITS_TOTAL,
                "source" => self.source.to_string(),
                "format" => format
            )
            .increment(1),
        }
    }
}

/// One instance's autoparsers: one for its text lines and one for its NDJSON
/// lines, none when autoparse is off.
#[derive(Debug, Clone, Default)]
pub struct Autoparsers {
    text: Option<Arc<Autoparser>>,
    ndjson: Option<Arc<Autoparser>>,
}

/// Autoparse off, for a stage whose rows are never parsed.
pub static OFF: Autoparsers = Autoparsers {
    text: None,
    ndjson: None,
};

impl Autoparsers {
    /// The autoparsers `config` asks for on connection `source`.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] for an empty `candidates` or a name this build does
    /// not detect.
    pub fn build(config: &AutoparseConfig, source: &str) -> Result<Self> {
        if !config.enabled {
            return Ok(Self::default());
        }
        if config.candidates.as_ref().is_some_and(Vec::is_empty) {
            return Err(Error::Config(
                "autoparse.candidates is empty: list the formats to detect, or leave it unset"
                    .into(),
            ));
        }
        let text = Arc::new(Autoparser::build(config, source, Lines::Text)?);
        // A named list is the same plan for both kinds of line.
        let ndjson = if config.candidates.is_some() {
            Arc::clone(&text)
        } else {
            Arc::new(Autoparser::build(config, source, Lines::Ndjson)?)
        };
        Ok(Self {
            text: Some(text),
            ndjson: Some(ndjson),
        })
    }

    /// The autoparser for `lines`, `None` when autoparse is off.
    #[must_use]
    pub fn of(&self, lines: Lines) -> Option<&Arc<Autoparser>> {
        match lines {
            Lines::Text => self.text.as_ref(),
            Lines::Ndjson => self.ndjson.as_ref(),
        }
    }
}

/// Whether `input` opens a JSON object or array, past any leading whitespace.
fn opens_json(input: &[u8]) -> bool {
    matches!(
        input.iter().find(|b| !b.is_ascii_whitespace()),
        Some(b'{' | b'[')
    )
}

/// `message` from a config load, with a line naming both spellings when the
/// load failed on `autoparse` set twice.
#[must_use]
pub fn explain_duplicate(message: String) -> String {
    if message.contains("duplicate field `autoparse`") {
        format!(
            "{message} (`autowash` is `autoparse` spelt for the config file: set one of them, \
             and spell an environment override AUTOPARSE)"
        )
    } else {
        message
    }
}

#[cfg(test)]
mod tests {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    use super::*;

    const CEF: &str = "CEF:0|Acme|Firewall|1.0|100|blocked|5|src=10.0.0.1 act=deny";
    const GELF: &str =
        r#"{"version":"1.1","host":"web-1","short_message":"disk full","_marker":"m1"}"#;
    const PLAIN_JSON: &str = r#"{"id":1,"data_stream":{"dataset":"x"}}"#;
    const WINDOWS: &str = "<Event><EventData><Data Name=\"a\">1</Data><Data Name=\"b\">2</Data>\
                           </EventData></Event>";

    /// A line under a kind, the format that takes it, and a field path and
    /// value the row then holds.
    type LineCase<'a> = (
        &'a Autoparsers,
        Lines,
        &'a str,
        Option<&'a str>,
        Option<(&'a [&'a str], &'a str)>,
    );

    /// A counter's name, labels and value.
    type Counted = (String, Vec<(String, String)>, u64);

    fn block(enabled: bool, candidates: Option<&[&str]>) -> AutoparseConfig {
        AutoparseConfig {
            enabled,
            candidates: candidates.map(|names| names.iter().map(ToString::to_string).collect()),
        }
    }

    /// A field of the row, `None` when the row is not JSON or lacks it.
    fn field(row: &[u8], path: &[&str]) -> Option<serde_json::Value> {
        let value: serde_json::Value = serde_json::from_slice(row).ok()?;
        path.iter().try_fold(&value, |v, key| v.get(key)).cloned()
    }

    /// Off builds nothing, the defaults and a named list build, and every list
    /// that can't detect names the field and the formats on offer.
    #[test]
    fn a_block_builds_its_autoparsers_or_names_what_is_wrong() {
        // (block, text the problem holds, or None when it builds)
        let cases: [(AutoparseConfig, Option<&str>); 7] = [
            (block(true, None), None),
            (block(true, Some(&["cef"])), None),
            (block(true, Some(&["gelf", "syslog"])), None),
            (block(true, Some(&[])), Some("is empty")),
            (
                block(true, Some(&["cef", "nope"])),
                Some("this build has: "),
            ),
            (block(true, Some(&["kv"])), Some("this build has: ")),
            (block(true, Some(&["CEF"])), Some("this build has: ")),
        ];
        for (config, want) in cases {
            let built = Autoparsers::build(&config, "fw");
            match (config.problem(), want) {
                (None, None) => assert!(built.is_ok(), "{config:?}"),
                (Some((field, problem)), Some(text)) => {
                    assert_eq!(field, "autoparse.candidates");
                    assert!(problem.contains(text), "{config:?}: {problem}");
                    let error = built.expect_err("a block with a problem does not build");
                    assert!(error.to_string().contains(text), "{error}");
                }
                (got, want) => panic!("{config:?}: got {got:?}, want {want:?}"),
            }
        }
        let off = Autoparsers::build(&block(false, Some(&[])), "fw").unwrap();
        assert!(
            off.of(Lines::Text).is_none() && off.of(Lines::Ndjson).is_none(),
            "off builds nothing and checks nothing"
        );
        assert_eq!(block(false, Some(&[])).problem(), None);
    }

    /// Each line under each kind, what it leaves as, and what is counted.
    #[test]
    fn a_line_leaves_as_its_fields_or_as_it_came() {
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let _guard = metrics::set_default_local_recorder(&recorder);
        let defaults = Autoparsers::build(&block(true, None), "fw").unwrap();
        let cef_only = Autoparsers::build(&block(true, Some(&["cef"])), "fw").unwrap();
        let syslog_cef = format!("<134>1 2026-12-12T10:00:00Z fw01 app - - - {CEF}");
        let cases: [LineCase; 10] = [
            (
                &defaults,
                Lines::Text,
                CEF,
                Some("cef"),
                Some((&["device_vendor"], "Acme")),
            ),
            // grippo reports syslog and nests the CEF body it detected under `cef`.
            (
                &defaults,
                Lines::Text,
                &syslog_cef,
                Some("syslog"),
                Some((&["cef", "device_vendor"], "Acme")),
            ),
            (&defaults, Lines::Text, "a plain message", None, None),
            (&defaults, Lines::Text, PLAIN_JSON, None, None),
            (&defaults, Lines::Text, GELF, None, None),
            // A repeated `Data` is written as a list.
            (&defaults, Lines::Text, WINDOWS, Some("xml"), None),
            (
                &defaults,
                Lines::Ndjson,
                GELF,
                Some("gelf"),
                Some((&["marker"], "m1")),
            ),
            (&defaults, Lines::Ndjson, PLAIN_JSON, None, None),
            (&defaults, Lines::Ndjson, CEF, None, None),
            (
                &cef_only,
                Lines::Ndjson,
                CEF,
                Some("cef"),
                Some((&["src"], "10.0.0.1")),
            ),
        ];
        for (parsers, kind, line, format, holds) in cases {
            let row = parsers.of(kind).unwrap().parse(line.as_bytes());
            assert_eq!(row.is_some(), format.is_some(), "{kind:?}: {line}");
            if let (Some(row), Some((path, value))) = (row, holds) {
                assert_eq!(field(&row, path), Some(value.into()), "{line}");
                // The row holds exactly its JSON, so a byte count of it holds.
                let len = row.len();
                let owned = row.try_into_mut().expect("the row is its own buffer");
                assert_eq!(owned.capacity(), len, "{line}");
            }
        }
        let counted: Vec<Counted> = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter_map(|(key, _, _, value)| match value {
                DebugValue::Counter(n) if n > 0 => Some((
                    key.key().name().to_owned(),
                    key.key()
                        .labels()
                        .map(|l| (l.key().to_owned(), l.value().to_owned()))
                        .collect(),
                    n,
                )),
                _ => None,
            })
            .collect();
        let count = |name: &str, format: Option<&str>| -> u64 {
            counted
                .iter()
                .filter(|(n, labels, _)| {
                    n == name
                        && labels.iter().any(|(k, v)| k == "source" && v == "fw")
                        && format
                            .is_none_or(|f| labels.iter().any(|(k, v)| k == "format" && v == f))
                })
                .map(|(_, _, n)| n)
                .sum()
        };
        assert_eq!(count(metric_names::AUTOPARSE_HITS_TOTAL, Some("cef")), 2);
        assert_eq!(count(metric_names::AUTOPARSE_HITS_TOTAL, Some("syslog")), 1);
        assert_eq!(count(metric_names::AUTOPARSE_HITS_TOTAL, Some("gelf")), 1);
        assert_eq!(count(metric_names::AUTOPARSE_HITS_TOTAL, Some("xml")), 1);
        assert_eq!(count(metric_names::AUTOPARSE_MISSES_TOTAL, None), 5);
    }

    #[test]
    fn a_duplicate_autoparse_error_names_both_spellings() {
        let explained = explain_duplicate("sources.file.fw: duplicate field `autoparse`".into());
        assert!(explained.contains("`autowash`"), "{explained}");
        assert!(explained.contains("AUTOPARSE"), "{explained}");
        assert_eq!(explain_duplicate("other".into()), "other");
    }

    /// The alias reads in a file, and a block that sets both spellings fails
    /// with serde's duplicate error, which the loader explains.
    #[test]
    fn autowash_is_autoparse_in_a_file_and_both_is_an_error() {
        #[derive(Debug, Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Holder {
            #[serde(default, alias = "autowash")]
            autoparse: AutoparseConfig,
        }
        let read = |text: &str| serde_json::from_str::<Holder>(text);
        assert!(
            read(r#"{"autowash":{"enabled":true}}"#)
                .unwrap()
                .autoparse
                .enabled
        );
        assert!(
            read(r#"{"autoparse":{"enabled":true}}"#)
                .unwrap()
                .autoparse
                .enabled
        );
        let both = read(r#"{"autoparse":{},"autowash":{}}"#)
            .unwrap_err()
            .to_string();
        assert!(both.contains("duplicate field `autoparse`"), "{both}");
    }
}
