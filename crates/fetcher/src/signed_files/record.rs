// Project:   dfe-fetcher
// File:      crates/fetcher/src/signed_files/record.rs
// Purpose:   Check, route and stamp a site's record
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A site's record: held to the site's pairs of org and source, routed by its
//! own `_source` and stamped with when it reached here.

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::fmt::NumBuffer;
use std::sync::Arc;

use bytes::Bytes;
use scalo::grippo::json::{Edit, KeyError, Member, Members, Park, Spliced, Text, read_keys};
use scalo::parse_guard::{MAX_PARSE_DEPTH, json_depth_within};
use serde::de::IgnoredAny;

use crate::config::MAX_RECORD;
use crate::pipeline::DeadLetter;

/// The org a record belongs to.
pub const ORG_FIELD: &str = "_org_id";
/// The DFE source a record is routed by.
pub const SOURCE_FIELD: &str = "_source";
/// When the site took a record, in epoch milliseconds.
pub const RECEIVED_FIELD: &str = "_timestamp_received";
/// When a record reached this fetcher, in epoch milliseconds.
pub const RELAYED_FIELD: &str = "_timestamp_relayed";
/// Why a site dead-lettered a record, on the record it sends in its place.
pub const DEAD_LETTER_FIELD: &str = "_dead_letter";

/// The fields a site's record may hold once each.
const RESERVED: [&str; 5] = [
    ORG_FIELD,
    SOURCE_FIELD,
    RECEIVED_FIELD,
    RELAYED_FIELD,
    DEAD_LETTER_FIELD,
];

/// What a replaced value's key ends in.
const PARK: &str = "_original";

/// The most bytes stamping adds to a record: both times, and the key a replaced
/// `_timestamp_received` is kept under.
pub const MAX_STAMP: usize = member(RECEIVED_FIELD.len(), U64_DIGITS)
    + member(RECEIVED_FIELD.len() + PARK.len(), U64_DIGITS)
    + member(RELAYED_FIELD.len(), U64_DIGITS);
const U64_DIGITS: usize = 20;

/// A member's quotes, colon and comma, beside its name and value.
const fn member(name: usize, value: usize) -> usize {
    name + value + 4
}

/// Most characters of a site's own reason a dead letter's `reason` takes. The
/// payload keeps all of it.
const MAX_REASON: usize = 256;

/// Why a site's record is dead-lettered.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Fault {
    /// Over the most a site relays.
    TooLarge,
    /// Not one JSON object, or nested too deep.
    Invalid,
    /// A reserved field is in the record twice.
    RepeatedKey,
    /// `_org_id` is missing, empty or not a string.
    NoOrg,
    /// `_source` is missing, empty or not a string.
    NoSource,
    /// The site may not write this pair of org and source.
    NotAllowed,
    /// A destination refused it for good.
    Destination,
    /// The site itself dead-lettered it.
    Site,
}

impl Fault {
    pub const ALL: [Self; Self::Site as usize + 1] = [
        Self::TooLarge,
        Self::Invalid,
        Self::RepeatedKey,
        Self::NoOrg,
        Self::NoSource,
        Self::NotAllowed,
        Self::Destination,
        Self::Site,
    ];

    /// The `reason` it is counted under.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::TooLarge => "too_large",
            Self::Invalid => "invalid",
            Self::RepeatedKey => "repeated_key",
            Self::NoOrg => "org_missing",
            Self::NoSource => "source_missing",
            Self::NotAllowed => "not_allowed",
            Self::Destination => "destination",
            Self::Site => "site",
        }
    }

    /// What the dead letter says of it.
    #[must_use]
    pub const fn reason(self) -> &'static str {
        match self {
            Self::TooLarge => "relayed record is over 900 KiB",
            Self::Invalid => "relayed record is not a valid JSON object",
            Self::RepeatedKey => "relayed record holds a reserved field twice",
            Self::NoOrg => "relayed record has no _org_id",
            Self::NoSource => "relayed record has no _source",
            Self::NotAllowed => "relayed record's _org_id and _source are not on its site's list",
            Self::Destination => "a destination refused the relayed record",
            Self::Site => "the site dead-lettered the record",
        }
    }
}

/// A record to send.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Checked<'s> {
    /// The topic its `_source` names.
    pub topic: String,
    /// The org it lands in.
    pub org: &'s str,
    /// The record stamped, on one line.
    pub payload: Bytes,
}

/// A record to dead-letter.
#[derive(Debug, Clone)]
pub struct Refused {
    /// What is wrong with it.
    pub fault: Fault,
    /// The record for the dead-letter queue, its reason naming the site.
    pub letter: DeadLetter,
}

/// A fault and what its dead letter says.
struct Why {
    fault: Fault,
    reason: Cow<'static, str>,
}

impl From<Fault> for Why {
    fn from(fault: Fault) -> Self {
        Self {
            fault,
            reason: Cow::Borrowed(fault.reason()),
        }
    }
}

/// A site and the pairs of org and source it may write.
#[derive(Debug, Clone)]
pub struct Site {
    name: Arc<str>,
    pairs: HashMap<Box<str>, HashSet<Box<str>>>,
}

impl Site {
    /// The site `name`, which may write each `(org, source)` of `pairs`.
    #[must_use]
    pub fn new<'p>(name: &str, pairs: impl IntoIterator<Item = (&'p str, &'p str)>) -> Self {
        let mut orgs: HashMap<Box<str>, HashSet<Box<str>>> = HashMap::new();
        for (org, source) in pairs {
            orgs.entry(org.into()).or_default().insert(source.into());
        }
        Self {
            name: name.into(),
            pairs: orgs,
        }
    }

    /// The site's name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.name
    }

    /// `org` and `source` as the config spells them, where the site may write
    /// that pair.
    fn pair(&self, org: &str, source: &str) -> Option<(&str, &str)> {
        let (org, sources) = self.pairs.get_key_value(org)?;
        Some((org, sources.get(source)?))
    }

    /// Check `record`, which reached here at `now_ms`, and stamp it for the
    /// topic its `_source` and `topic_suffix` name.
    ///
    /// # Errors
    ///
    /// The dead letter to write in its place, and its [`Fault`].
    pub fn check(
        &self,
        record: &Bytes,
        now_ms: u64,
        topic_suffix: &str,
    ) -> Result<Checked<'_>, Refused> {
        self.routed(record, now_ms, topic_suffix)
            .map_err(|why| Refused {
                fault: why.fault,
                letter: DeadLetter {
                    topic: Arc::default(),
                    source: Arc::clone(&self.name),
                    stamped: false,
                    payload: org_aside(record),
                    reason: format!("site {}: {}", self.name, why.reason),
                },
            })
    }

    /// The dead letter of a [`Checked`] record that a destination refused with
    /// `why`.
    #[must_use]
    pub fn refused(&self, topic: Arc<str>, payload: Bytes, why: &str) -> DeadLetter {
        let reason = Fault::Destination.reason();
        DeadLetter {
            topic,
            source: Arc::clone(&self.name),
            stamped: false,
            payload,
            reason: format!("site {}: {reason}: {why}", self.name),
        }
    }

    fn routed(&self, record: &Bytes, now_ms: u64, topic_suffix: &str) -> Result<Checked<'_>, Why> {
        if record.len() > MAX_RECORD {
            return Err(Fault::TooLarge.into());
        }
        if !json_depth_within(record, MAX_PARSE_DEPTH) || !is_json(record) {
            return Err(Fault::Invalid.into());
        }
        let read: Result<Result<Checked<'_>, Why>, KeyError> = read_keys(record, |mut members| {
            if RESERVED.iter().any(|name| members.count(name) > 1) {
                return Err(Fault::RepeatedKey.into());
            }
            if let Some(said) = text(&members, DEAD_LETTER_FIELD) {
                let said: String = said.chars().take(MAX_REASON).collect();
                return Err(Why {
                    fault: Fault::Site,
                    reason: said.into(),
                });
            }
            let org = text(&members, ORG_FIELD).ok_or(Fault::NoOrg)?;
            let source = text(&members, SOURCE_FIELD).ok_or(Fault::NoSource)?;
            let (org, source) = self.pair(&org, &source).ok_or(Fault::NotAllowed)?;
            Ok(Checked {
                topic: format!("{source}{topic_suffix}"),
                org,
                payload: stamped(record, &mut members, now_ms).map_err(|_| Fault::Invalid)?,
            })
        });
        read.unwrap_or_else(|_| Err(Fault::Invalid.into()))
    }
}

/// Whether `record` is one JSON value whose every string is text.
fn is_json(record: &[u8]) -> bool {
    std::str::from_utf8(record).is_ok_and(|text| serde_json::from_str::<IgnoredAny>(text).is_ok())
        && !has_half_pair(record)
}

/// Whether a string of `json`, which is valid, has half of a surrogate pair.
/// `IgnoredAny` takes one, and a parser that builds the string doesn't.
fn has_half_pair(json: &[u8]) -> bool {
    let unit = |at: usize| {
        let digits = json.get(at..at + 6)?.strip_prefix(br"\u")?;
        u16::from_str_radix(std::str::from_utf8(digits).ok()?, 16).ok()
    };
    let mut at = 0;
    while let Some(next) = memchr::memchr(b'\\', &json[at..]) {
        at += next;
        at += match unit(at) {
            Some(0xD800..=0xDBFF) if matches!(unit(at + 6), Some(0xDC00..=0xDFFF)) => 12,
            Some(0xD800..=0xDFFF) => return true,
            Some(_) => 6,
            None => 2,
        };
    }
    false
}

/// The text of the field `name`, where it holds a string with something in it.
fn text<'a>(members: &Members<'_, 'a>, name: &str) -> Option<Cow<'a, str>> {
    members
        .first(name)?
        .value()?
        .to_str()
        .filter(|text| !text.is_empty())
}

/// Whether `field` of `record` is a time in epoch milliseconds, from 2001 to
/// 2286.
fn is_time(record: &[u8], field: &Member<'_>) -> bool {
    let raw = &record[field.value_span()];
    raw.len() == 13 && raw[0] != b'0' && raw.iter().all(u8::is_ascii_digit)
}

/// `record`, whose fields are `members`, with `now_ms` as `_timestamp_relayed`,
/// and as `_timestamp_received` where that holds no time. A value it replaces
/// there is kept beside it.
fn stamped(record: &Bytes, members: &mut Members<'_, '_>, now_ms: u64) -> Result<Bytes, KeyError> {
    let timed = members
        .first(RECEIVED_FIELD)
        .is_some_and(|field| is_time(record, &field));
    let mut digits = NumBuffer::new();
    let now = Text::json(now_ms.format_into(&mut digits))?;
    let edits = [
        Edit::set(RECEIVED_FIELD, now, Park::IfChanged(PARK)),
        Edit::set(RELAYED_FIELD, now, Park::Never),
    ];
    let mut out = Vec::new();
    let unchanged = match members.splice(if timed { &edits[1..] } else { &edits }, &mut out)? {
        Spliced::Written(_) => None,
        Spliced::Unchanged(same) => Some(same),
    };
    let mut line = unchanged.map_or(out, <[u8]>::to_vec);
    // A raw break in valid JSON only ever stands between tokens.
    for byte in &mut line {
        if matches!(byte, b'\n' | b'\r') {
            *byte = b' ';
        }
    }
    Ok(Bytes::from(line))
}

/// `record` for the dead-letter queue, which takes the `_org_id` of an object as
/// checked. It's kept as `_org_id_original`. A record that has two, or is too
/// large to read, is put in an array, as the queue reads no org there.
fn org_aside(record: &Bytes) -> Bytes {
    let orgs = if record.len() <= MAX_RECORD {
        read_keys(record, |members| members.count(ORG_FIELD)).unwrap_or(0)
    } else if record.trim_ascii_start().starts_with(b"{") {
        usize::MAX
    } else {
        0
    };
    match orgs {
        0 => record.clone(),
        1 => org_parked(record).map_or_else(|| in_array(record), Bytes::from),
        _ => in_array(record),
    }
}

/// `record` with its `_org_id` under the key a replaced value is kept in.
fn org_parked(record: &[u8]) -> Option<Vec<u8>> {
    let edited = |json: &[u8], edit: Edit<'_>| {
        let mut out = Vec::new();
        let written = read_keys(json, |mut members| {
            matches!(members.splice(&[edit], &mut out), Ok(Spliced::Written(_)))
        });
        matches!(written, Ok(true)).then_some(out)
    };
    let none = Text::json("null").ok()?;
    let parked = edited(record, Edit::set(ORG_FIELD, none, Park::Always(PARK)))?;
    edited(&parked, Edit::strip(ORG_FIELD))
}

fn in_array(record: &[u8]) -> Bytes {
    [b"[", record, b"]"].concat().into()
}

#[cfg(test)]
mod tests {
    use scalo::dlq::DlqEntry;
    use serde_json::{Value, json};

    use super::*;

    const NOW: u64 = 1_800_000_000_000;
    /// The most a site's dfe-receiver puts in one record.
    const LARGEST: usize = 900 * 1024;

    /// `record` checked for a site that may write `web` of `acme`.
    fn check(record: impl Into<Bytes>) -> Result<(String, Bytes), Refused> {
        let site = Site::new("north-1", [("acme", "web")]);
        let sent = site.check(&record.into(), NOW, "_land")?;
        assert_eq!(sent.org, "acme");
        Ok((sent.topic, sent.payload))
    }

    #[test]
    fn stamping_adds_no_more_than_its_most() {
        for (received, added) in [("", 71), (r#","_timestamp_received":"x""#, 80)] {
            let record = format!(r#"{{"_org_id":"acme","_source":"web"{received}}}"#);
            let length = record.len();
            let (_, sent) = check(record).unwrap();
            assert_eq!(sent.len() - length, added);
            assert!(added <= MAX_STAMP);
        }
        // As docs/reference/configuration.md has it.
        assert_eq!(MAX_STAMP, 137);
    }

    /// The org of a line in the dead-letter queue.
    #[derive(serde::Deserialize)]
    struct Line {
        #[serde(rename = "_org_id")]
        org: Option<IgnoredAny>,
    }

    /// Whether the line the dead-letter queue writes for `letter` names an org.
    fn names_org(letter: &DeadLetter) -> bool {
        let entry = DlqEntry::new("dfe-fetcher", &letter.reason, letter.payload.to_vec());
        let line = serde_json::to_vec(&entry).expect("a dead letter serializes");
        // `Value` can't read back half a surrogate pair.
        let line: Line = serde_json::from_slice(&line).expect("JSON");
        line.org.is_some()
    }

    #[test]
    fn a_site_writes_the_pairs_on_its_own_list_alone() {
        let north = Site::new(
            "north-1",
            [("acme", "web"), ("beta", "dns"), ("acme", "mail")],
        );
        let south = Site::new("south-1", [("acme", "dns")]);
        for (site, org, source, allowed) in [
            (&north, "acme", "web", true),
            (&north, "acme", "mail", true),
            (&north, "beta", "dns", true),
            (&north, "acme", "dns", false),
            (&south, "acme", "dns", true),
            (&south, "acme", "web", false),
            (&north, "beta", "web", false),
            (&north, "other", "web", false),
            (&north, "ACME", "web", false),
        ] {
            let case = format!("{org}/{source} from {}", site.name());
            let record = json!({"_org_id": org, "_source": source}).to_string();
            match site.check(&Bytes::from(record), NOW, "_land") {
                Ok(sent) => {
                    assert!(allowed, "{case}");
                    assert_eq!((sent.org, &*sent.topic), (org, &*format!("{source}_land")));
                }
                Err(refused) => {
                    assert!(!allowed, "{case}");
                    assert_eq!(refused.fault, Fault::NotAllowed, "{case}");
                    assert_eq!(&*refused.letter.source, site.name());
                    let named = format!("site {}: ", site.name());
                    assert!(refused.letter.reason.starts_with(&named), "{case}");
                }
            }
        }
    }

    #[test]
    fn a_record_is_held_to_its_sites_pairs_and_one_of_each_field() {
        for (head, expected) in [
            (r#""_org_id":"acme","_source":"web""#, None),
            // The same names and values, spelled with escapes.
            (r#""\u005forg_id":"acme","_s\u006furce":"web""#, None),
            (r#""_org_id":"\u0061cme","_source":"we\u0062""#, None),
            // Nested or in a value, a reserved name is the record's own data.
            (
                r#""_org_id":"acme","_source":"web","in":{"_org_id":"beta"},"key":"_source""#,
                None,
            ),
            // Only a reason makes a record the site's own dead letter.
            (
                r#""_org_id":"acme","_source":"web","_dead_letter":"""#,
                None,
            ),
            (r#""_org_id":"acme","_source":"web","_dead_letter":7"#, None),
            (
                r#""in":{"_org_id":"acme"},"_source":"web""#,
                Some(Fault::NoOrg),
            ),
            (r#""_source":"web""#, Some(Fault::NoOrg)),
            (r#""_org_id":7,"_source":"web""#, Some(Fault::NoOrg)),
            (r#""_org_id":"","_source":"web""#, Some(Fault::NoOrg)),
            (r#""_org_id":"acme""#, Some(Fault::NoSource)),
            (r#""_org_id":"acme","_source":null"#, Some(Fault::NoSource)),
            (
                r#""_org_id":"beta","_source":"web""#,
                Some(Fault::NotAllowed),
            ),
            (
                r#""_org_id":"acme","_source":"dns""#,
                Some(Fault::NotAllowed),
            ),
            (
                r#""_org_id":"\u0062eta","_source":"web""#,
                Some(Fault::NotAllowed),
            ),
            (
                r#""_org_id":"acme","_org_id":"acme","_source":"web""#,
                Some(Fault::RepeatedKey),
            ),
            (
                r#""_org_id":"acme","\u005Forg_id":"beta","_source":"web""#,
                Some(Fault::RepeatedKey),
            ),
            (
                r#""_org_id":"acme","_source":"web","_\u0073ource":"dns""#,
                Some(Fault::RepeatedKey),
            ),
            (
                r#""_org_id":"acme","_source":"web","_timestamp_received":1"#,
                Some(Fault::RepeatedKey),
            ),
            (
                r#""_timestamp_relayed":1,"_org_id":"acme","_source":"web","_timestamp_relayed":1"#,
                Some(Fault::RepeatedKey),
            ),
            (
                r#""_dead_letter":"invalid","_dead\u005fletter":"invalid","_source":"web""#,
                Some(Fault::RepeatedKey),
            ),
        ] {
            let record = format!(r#"{{{head},"_timestamp_received":1700000000000,"a":1}}"#);
            match (check(record.clone()), expected) {
                (Ok((topic, sent)), None) => {
                    assert_eq!(topic, "web_land", "{record}");
                    let sent: Value = serde_json::from_slice(&sent).expect("JSON");
                    assert_eq!(sent["_org_id"], "acme", "{record}");
                    assert_eq!(sent["_source"], "web", "{record}");
                    assert_eq!(sent["a"], 1, "{record}");
                }
                (found, expected) => {
                    let refused = found.err();
                    assert_eq!(refused.as_ref().map(|r| r.fault), expected, "{record}");
                    let letter = refused.expect("refused").letter;
                    let reason = expected.map_or("", Fault::reason);
                    assert_eq!(letter.reason, format!("site north-1: {reason}"));
                    assert!(!names_org(&letter), "{record}");
                    let kept: Value = serde_json::from_slice(&letter.payload).expect("JSON");
                    let Value::Object(mut sent) = serde_json::from_str(&record).expect("JSON")
                    else {
                        panic!("{record} is an object");
                    };
                    if kept.is_array() {
                        assert_eq!(letter.payload, format!("[{record}]"));
                        assert_eq!(expected, Some(Fault::RepeatedKey), "{record}");
                        continue;
                    }
                    if let Some(org) = sent.remove(ORG_FIELD) {
                        sent.insert("_org_id_original".into(), org);
                    }
                    assert_eq!(kept, Value::Object(sent), "{record}");
                }
            }
        }
    }

    #[test]
    fn a_record_keeps_its_own_receive_time_where_it_is_one() {
        let then = 1_700_000_000_000_u64;
        for (fields, received, original) in [
            (r#","_timestamp_received":1700000000000"#, then, None),
            ("", NOW, None),
            (r#","_timestamp_received":"soon""#, NOW, Some(json!("soon"))),
            (r#","_timestamp_received":17"#, NOW, Some(json!(17))),
            (r#","_timestamp_received":null"#, NOW, Some(json!(null))),
            (
                r#","_timestamp_received":1700000000000,"_timestamp_relayed":5"#,
                then,
                None,
            ),
            (r#","_timestamp_relayed":5"#, NOW, None),
            // Every stamp is there already, so only the line changes.
            (
                r#","_timestamp_received":1700000000000,"_timestamp_relayed":1800000000000"#,
                then,
                None,
            ),
        ] {
            let record = format!("{{\"_org_id\":\"acme\",\r\n\"_source\":\"web\"{fields} }}");
            let (_, sent) = check(record.clone()).expect("routed");
            let broken = sent.iter().any(|byte| matches!(byte, b'\r' | b'\n'));
            assert!(!broken, "{record:?} is not on one line");
            let sent: Value = serde_json::from_slice(&sent).expect("JSON");
            assert_eq!(sent["_timestamp_received"], received, "{record}");
            assert_eq!(sent["_timestamp_relayed"], NOW, "{record}");
            let kept = sent.get("_timestamp_received_original");
            assert_eq!(kept, original.as_ref(), "{record}");
        }
    }

    /// Only the check gives a record its org, so none that failed it carries one.
    #[test]
    fn a_body_that_is_not_one_object_is_kept_whole_and_names_no_org() {
        let nested = |depth: usize| {
            let (open, close) = ("[".repeat(depth - 1), "]".repeat(depth - 1));
            format!(r#"{{"_org_id":"acme","_source":"web","in":{open}{close}}}"#)
        };
        check(nested(MAX_PARSE_DEPTH)).expect("the deepest record taken");
        let aside = |record: &str| {
            let rest = record.replace(r#""_org_id":"acme","#, "");
            let rest = rest.strip_suffix('}').expect("an object");
            format!(r#"{rest},"_org_id_original":"acme"}}"#)
        };

        let two = r#"{"_org_id":"acme","_source":"web"}{"_org_id":"beta"}"#;
        for (case, record, kept) in [
            ("nothing", Vec::new(), None),
            ("text", b"plain text".to_vec(), None),
            ("an array", br#"[{"_org_id":"acme"}]"#.to_vec(), None),
            ("a cut object", br#"{"_org_id":"acme","_sou"#.to_vec(), None),
            ("two objects", two.into(), None),
            (
                "not UTF-8",
                b"{\"_source\":\"web\",\"a\":\"\xff\"}".to_vec(),
                None,
            ),
            (
                "one level too deep",
                nested(MAX_PARSE_DEPTH + 1).into(),
                Some(aside(&nested(MAX_PARSE_DEPTH + 1))),
            ),
            (
                "too deep for serde_json",
                nested(500).into(),
                Some(aside(&nested(500))),
            ),
        ] {
            let refused = check(record.clone()).expect_err(case);
            assert_eq!(refused.fault, Fault::Invalid, "{case}");
            let kept = kept.map_or(record, String::into_bytes);
            assert_eq!(refused.letter.payload, kept, "{case}");
            assert!(!names_org(&refused.letter), "{case}");
        }

        for (text, is_text) in [
            (r"\ud83d\ude00", true),
            (r"\\ud800", true),
            (r"\n\u0041", true),
            (r"\ud800", false),
            (r"\uDFFF", false),
            (r"\ude00\ud83d", false),
            (r"\ud83d\u0041", false),
            (r"\ud83dude00", false),
            (r"\ud83d\ud83d\ude00", false),
        ] {
            for (key, value) in [("a", text), (text, "a")] {
                let record =
                    format!(r#"{{"_org_id":"acme","_source":"web","in":{{"{key}":"{value}"}}}}"#);
                let is_read = serde_json::from_str::<Value>(&record).is_ok();
                assert_eq!(is_read, is_text, "{record}");
                match check(record.clone()) {
                    Ok(_) => assert!(is_text, "{record}"),
                    Err(refused) => {
                        assert!(!is_text, "{record}");
                        assert_eq!(refused.fault, Fault::Invalid, "{record}");
                        assert_eq!(refused.letter.payload, aside(&record));
                        assert!(!names_org(&refused.letter), "{record}");
                    }
                }
            }
        }
    }

    #[test]
    fn a_record_the_site_dead_lettered_keeps_the_sites_reason() {
        let long = "r".repeat(MAX_REASON + 1);
        for (record, reason, kept) in [
            (
                json!({"_dead_letter": "too_large", "_raw": "x", "_source": "web"}),
                "too_large",
                json!({"_dead_letter": "too_large", "_raw": "x", "_source": "web"}),
            ),
            (
                json!({"_dead_letter": "invalid", "_raw": "x"}),
                "invalid",
                json!({"_dead_letter": "invalid", "_raw": "x"}),
            ),
            (
                json!({"_dead_letter": "invalid", "_raw": "x", "_org_id": "acme", "_source": "web"}),
                "invalid",
                json!({"_dead_letter": "invalid", "_raw": "x", "_source": "web", "_org_id_original": "acme"}),
            ),
            (
                json!({"_dead_letter": long, "_raw": "x"}),
                &long[1..],
                json!({"_dead_letter": long, "_raw": "x"}),
            ),
        ] {
            let refused = check(record.to_string()).expect_err("a dead letter");
            assert_eq!(refused.fault, Fault::Site, "{record}");
            assert_eq!(refused.letter.reason, format!("site north-1: {reason}"));
            let letter: Value = serde_json::from_slice(&refused.letter.payload).expect("JSON");
            assert_eq!(letter, kept);
        }
    }

    #[test]
    fn the_largest_record_is_sent_or_dead_lettered_whole() {
        for (org, len, fault) in [
            ("acme", LARGEST, None),
            ("beta", LARGEST, Some(Fault::NotAllowed)),
            ("acme", LARGEST + 1, Some(Fault::TooLarge)),
        ] {
            let head = format!(r#"{{"_org_id":"{org}","_source":"web","pad":""#);
            let pad = "x".repeat(len - head.len() - 2);
            let record = format!("{head}{pad}\"}}");
            assert_eq!(record.len(), len);
            let (found, payload) = match check(record) {
                Ok((_, payload)) => (None, payload),
                Err(refused) => (Some(refused.fault), refused.letter.payload),
            };
            assert_eq!(found, fault);
            let mut payload: Value = serde_json::from_slice(&payload).expect("JSON");
            if fault == Some(Fault::TooLarge) {
                payload = payload[0].take();
                assert_eq!(payload["_org_id"], org);
            }
            assert!(payload["pad"] == *pad, "{org}: the record was cut");
        }
    }

    #[test]
    fn a_record_a_destination_refused_keeps_its_org_and_topic() {
        let north = Site::new("north-1", [("acme", "web")]);
        let payload = Bytes::from_static(br#"{"_org_id":"acme"}"#);
        let letter = north.refused("web_land".into(), payload.clone(), "too big");
        assert_eq!((&*letter.topic, &*letter.source), ("web_land", "north-1"));
        assert_eq!(letter.payload, payload);
        assert_eq!(
            letter.reason,
            "site north-1: a destination refused the relayed record: too big"
        );
    }

    /// The faults the site's dfe-receiver has too read the same in both apps.
    #[test]
    fn each_fault_has_its_own_label_and_reason() {
        for (fault, label, reason) in [
            (
                Fault::TooLarge,
                "too_large",
                "relayed record is over 900 KiB",
            ),
            (
                Fault::Invalid,
                "invalid",
                "relayed record is not a valid JSON object",
            ),
            (
                Fault::RepeatedKey,
                "repeated_key",
                "relayed record holds a reserved field twice",
            ),
            (Fault::NoOrg, "org_missing", "relayed record has no _org_id"),
            (
                Fault::NoSource,
                "source_missing",
                "relayed record has no _source",
            ),
            (
                Fault::NotAllowed,
                "not_allowed",
                "relayed record's _org_id and _source are not on its site's list",
            ),
            (
                Fault::Destination,
                "destination",
                "a destination refused the relayed record",
            ),
            (Fault::Site, "site", "the site dead-lettered the record"),
        ] {
            assert_eq!((fault.label(), fault.reason()), (label, reason));
        }
    }
}
