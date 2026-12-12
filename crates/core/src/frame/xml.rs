// Project:   dfe-fetcher
// File:      crates/core/src/frame/xml.rs
// Purpose:   XML documents framed into JSON rows, streaming, on grippo's XML reader
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! XML into JSON rows.
//!
//! [`XmlSettings`] is the one config block every intake takes for
//! `decoder: xml`, and the block dfe-receiver takes for `/ingest`. With no
//! config a document splits into records on its own, SOAP envelopes are
//! unwrapped and a SOAP Fault fails the read as [`Error::SoapFault`]. The
//! reader refuses a `<!DOCTYPE>`, so no entity is ever expanded, and caps
//! element depth, attributes per element and the bytes one record may hold.

use std::sync::Arc;

use bytes::Bytes;
use scalo::grippo::xml::{
    Arrays, Envelopes, Namespaces, RecordSpec, XmlConfig, XmlError, XmlRecords,
};
use serde::{Deserialize, Serialize};

use super::Framer;
use crate::error::{Error, Result};

/// Which elements are records: `auto`, or a slash path of local names.
///
/// Parsed on load, so a path without a leading `/` or with an empty step
/// fails there.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct XmlRecord {
    text: String,
    spec: RecordSpec,
}

impl Default for XmlRecord {
    fn default() -> Self {
        Self {
            text: "auto".into(),
            spec: RecordSpec::Auto,
        }
    }
}

impl TryFrom<String> for XmlRecord {
    type Error = String;

    fn try_from(text: String) -> std::result::Result<Self, Self::Error> {
        let spec = RecordSpec::try_from(text.clone())?;
        Ok(Self { text, spec })
    }
}

impl Serialize for XmlRecord {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.serialize_str(&self.text)
    }
}

impl<'de> Deserialize<'de> for XmlRecord {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let text = String::deserialize(d)?;
        Self::try_from(text).map_err(serde::de::Error::custom)
    }
}

impl schemars::JsonSchema for XmlRecord {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        "XmlRecord".into()
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "description": "`auto`, or a slash path of local element names such as /feed/entry",
            "type": "string",
            "pattern": "^(auto|(/[^/]+)+)$"
        })
    }
}

/// When a child element is written as an array.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum XmlArrays {
    /// Always, so a key's JSON type never changes between one child and two.
    #[default]
    Always,
    /// Only when the name repeats. Readable, but a key's type can change.
    Auto,
}

/// How a namespaced name is written.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum XmlNamespaces {
    /// The local name, with `xmlns` declarations dropped.
    #[default]
    Strip,
    /// The name as sent, prefix and all.
    Keep,
    /// `{uri}local`.
    Expand,
}

/// How an XML document becomes JSON rows. Every key is optional.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct XmlSettings {
    /// Which elements are records. `auto` takes the children of the first
    /// element down the document that repeats a child name.
    pub record: XmlRecord,
    /// When a child element is an array.
    pub arrays: XmlArrays,
    /// How namespaced names are written.
    pub namespaces: XmlNamespaces,
    /// Whether SOAP 1.1 and 1.2 envelopes are unwrapped, so the rows come
    /// from inside `Body` and a Fault fails the read as `soap_fault`.
    pub soap: bool,
    /// The deepest element nesting a document may have.
    #[schemars(range(min = 1))]
    pub max_depth: usize,
}

impl Default for XmlSettings {
    fn default() -> Self {
        Self {
            record: XmlRecord::default(),
            arrays: XmlArrays::default(),
            namespaces: XmlNamespaces::default(),
            soap: true,
            max_depth: 64,
        }
    }
}

impl XmlSettings {
    /// Reject a depth cap of zero.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] naming the field.
    pub fn validate(&self) -> Result<()> {
        if self.max_depth == 0 {
            return Err(Error::Config("xml `max_depth` must be > 0".into()));
        }
        Ok(())
    }

    /// The reader's config, one record held to at most `max_record_bytes`.
    fn config(&self, max_record_bytes: usize) -> XmlConfig {
        let mut config = XmlConfig::default();
        config.record = self.record.spec.clone();
        config.arrays = match self.arrays {
            XmlArrays::Always => Arrays::Always,
            XmlArrays::Auto => Arrays::Auto,
        };
        config.namespaces = match self.namespaces {
            XmlNamespaces::Strip => Namespaces::Strip,
            XmlNamespaces::Keep => Namespaces::Keep,
            XmlNamespaces::Expand => Namespaces::Expand,
        };
        config.dialects = if self.soap {
            Envelopes::Auto
        } else {
            Envelopes::Off
        };
        let held = max_record_bytes.max(1);
        config.limits.max_depth = self.max_depth;
        config.limits.max_record_bytes = held;
        config.limits.detect_bytes = held;
        config
    }
}

/// Streams the records of an XML document as JSON objects, holding at most
/// one open record. A record, or the bytes read ahead to find where records
/// start, longer than the bound fails as [`Error::OversizePage`].
pub struct XmlFramer {
    records: XmlRecords,
    max: usize,
}

impl std::fmt::Debug for XmlFramer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("XmlFramer")
            .field("max", &self.max)
            .finish_non_exhaustive()
    }
}

impl XmlFramer {
    /// A framer over `settings`, its open record bounded by `max_record_bytes`.
    #[must_use]
    pub fn new(settings: &XmlSettings, max_record_bytes: usize) -> Self {
        Self {
            records: XmlRecords::new(Arc::new(settings.config(max_record_bytes))),
            max: max_record_bytes,
        }
    }

    /// The framework's error for a document the reader refused.
    fn refused(&self, error: XmlError) -> Error {
        match error {
            XmlError::SoapFault(fault) => Error::SoapFault(format!(
                "{} {}: {}",
                fault.version, fault.code, fault.reason
            )),
            XmlError::RecordTooLarge { .. } => Error::OversizePage { max: self.max },
            other => Error::Decode(other.to_string()),
        }
    }
}

impl Framer for XmlFramer {
    fn feed(&mut self, chunk: &Bytes, out: &mut Vec<Bytes>) -> Result<()> {
        let mut records = Vec::new();
        let read = self.records.feed(chunk, &mut records);
        out.extend(records.into_iter().map(Bytes::from));
        read.map_err(|e| self.refused(e))
    }

    fn finish(&mut self, out: &mut Vec<Bytes>) -> Result<()> {
        let mut records = Vec::new();
        let read = self.records.finish(&mut records);
        out.extend(records.into_iter().map(Bytes::from));
        read.map_err(|e| self.refused(e))
    }
}

/// The bytes one record may hold when a page is already in memory whole: the
/// page itself or this, whichever is larger.
const PAGE_RECORD_BYTES: usize = 16 << 20;

/// The records of a complete XML document as JSON object rows.
///
/// # Errors
///
/// Returns [`Error::Decode`] for a document that is not well-formed, has a
/// `<!DOCTYPE>`, nests past `max_depth` or declares an encoding it cannot
/// decode, [`Error::OversizePage`] when a record holds more than the page or
/// 16 MiB, and [`Error::SoapFault`] for a SOAP Fault.
pub fn xml_rows(page: &Bytes, settings: &XmlSettings) -> Result<Vec<Bytes>> {
    let mut framer = XmlFramer::new(settings, page.len().max(PAGE_RECORD_BYTES));
    let mut rows = Vec::new();
    framer.feed(page, &mut rows)?;
    framer.finish(&mut rows)?;
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    const MIB: usize = 1 << 20;

    const FEED: &str = r#"<feed><title>t</title><entry id="1"><a>x</a></entry><entry id="2"><a>y</a><a>z</a></entry></feed>"#;

    const METERS: &str = r#"<m><d><i><v o="1"><r p="1">234</r></v><v o="2"><r p="1">890</r><s>true</s></v></i></d></m>"#;

    const INVENTORY: &str = r#"<inv:inventory xmlns:inv="urn:example:inv" xmlns:h="urn:example:host"><h:host h:id="a1"><h:name>web01</h:name></h:host><h:host h:id="a2"><h:name>web02</h:name></h:host></inv:inventory>"#;

    const SOAP_OK: &str = r#"<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/"><soap:Header><s>1</s></soap:Header><soap:Body><r><alarm id="1"/><alarm id="2"/></r></soap:Body></soap:Envelope>"#;

    const FAULT_11: &str = r#"<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/"><soap:Body><soap:Fault><faultcode>soap:Server</faultcode><faultstring>no such order</faultstring></soap:Fault></soap:Body></soap:Envelope>"#;

    const FAULT_12: &str = r#"<env:Envelope xmlns:env="http://www.w3.org/2003/05/soap-envelope"><env:Body><env:Fault><env:Code><env:Value>env:Receiver</env:Value></env:Code><env:Reason><env:Text xml:lang="en">backend down</env:Text></env:Reason></env:Fault></env:Body></env:Envelope>"#;

    fn with(edit: impl FnOnce(&mut XmlSettings)) -> XmlSettings {
        let mut settings = XmlSettings::default();
        edit(&mut settings);
        settings
    }

    fn record(path: &str) -> XmlRecord {
        XmlRecord::try_from(path.to_owned()).unwrap()
    }

    /// Frame `blocks` one at a time and return the rows as JSON, or the error.
    fn frame(settings: &XmlSettings, max: usize, blocks: &[&[u8]]) -> Result<Vec<Value>> {
        let mut framer = XmlFramer::new(settings, max);
        let mut out = Vec::new();
        for block in blocks {
            framer.feed(&Bytes::copy_from_slice(block), &mut out)?;
        }
        framer.finish(&mut out)?;
        Ok(out
            .iter()
            .map(|row| serde_json::from_slice(row).unwrap())
            .collect())
    }

    /// The rows without their `_xml` metadata, so a case names only the data
    /// it checks.
    fn data(mut rows: Vec<Value>) -> Vec<Value> {
        for row in &mut rows {
            if let Some(map) = row.as_object_mut() {
                map.remove("_xml");
            }
        }
        rows
    }

    #[test]
    fn well_formed_xml_becomes_json_rows_by_its_settings() {
        let cases: Vec<(&str, XmlSettings, &str, Vec<Value>)> = vec![
            (
                "no config splits on the repeated element",
                XmlSettings::default(),
                FEED,
                vec![
                    json!({"@id": "1", "a": ["x"]}),
                    json!({"@id": "2", "a": ["y", "z"]}),
                ],
            ),
            (
                "a record path overrides the split",
                with(|s| s.record = record("/m/d/i/v/r")),
                METERS,
                vec![
                    json!({"@p": "1", "#text": "234"}),
                    json!({"@p": "1", "#text": "890"}),
                ],
            ),
            (
                "arrays auto writes a single child as a value",
                with(|s| s.arrays = XmlArrays::Auto),
                FEED,
                vec![
                    json!({"@id": "1", "a": "x"}),
                    json!({"@id": "2", "a": ["y", "z"]}),
                ],
            ),
            (
                "namespaces strip",
                XmlSettings::default(),
                INVENTORY,
                vec![
                    json!({"@id": "a1", "name": ["web01"]}),
                    json!({"@id": "a2", "name": ["web02"]}),
                ],
            ),
            (
                "namespaces keep",
                with(|s| s.namespaces = XmlNamespaces::Keep),
                INVENTORY,
                vec![
                    json!({"@h:id": "a1", "h:name": ["web01"]}),
                    json!({"@h:id": "a2", "h:name": ["web02"]}),
                ],
            ),
            (
                "namespaces expand",
                with(|s| s.namespaces = XmlNamespaces::Expand),
                INVENTORY,
                vec![
                    json!({"@{urn:example:host}id": "a1", "{urn:example:host}name": ["web01"]}),
                    json!({"@{urn:example:host}id": "a2", "{urn:example:host}name": ["web02"]}),
                ],
            ),
            (
                "a SOAP envelope is unwrapped to the records in its body",
                XmlSettings::default(),
                SOAP_OK,
                vec![json!({"@id": "1"}), json!({"@id": "2"})],
            ),
            (
                "soap off reads the envelope as one document",
                with(|s| s.soap = false),
                SOAP_OK,
                vec![json!({
                    "Header": [{"s": ["1"]}],
                    "Body": [{"r": [{"alarm": [{"@id": "1"}, {"@id": "2"}]}]}]
                })],
            ),
            (
                "a SOAP Fault is plain data with soap off",
                with(|s| s.soap = false),
                FAULT_11,
                vec![json!({"Body": [{"Fault": [{
                    "faultcode": ["soap:Server"],
                    "faultstring": ["no such order"]
                }]}]})],
            ),
        ];
        let mut bad = Vec::new();
        for (case, settings, doc, want) in cases {
            match frame(&settings, 16 * MIB, &[doc.as_bytes()]) {
                Ok(got) if data(got.clone()) == want => {}
                Ok(got) => bad.push(format!("{case}: got {got:?}")),
                Err(e) => bad.push(format!("{case}: {e}")),
            }
        }
        assert!(bad.is_empty(), "{bad:#?}");
    }

    #[test]
    fn every_chunk_boundary_gives_the_same_rows() {
        let settings = XmlSettings::default();
        let whole = frame(&settings, 16 * MIB, &[FEED.as_bytes()]).unwrap();
        assert_eq!(whole.len(), 2);
        let bytes = FEED.as_bytes();
        for cut in 0..=bytes.len() {
            let got = frame(&settings, 16 * MIB, &[&bytes[..cut], &bytes[cut..]]).unwrap();
            assert_eq!(got, whole, "cut at {cut}");
        }
        let singles: Vec<&[u8]> = bytes.chunks(1).collect();
        assert_eq!(frame(&settings, 16 * MIB, &singles).unwrap(), whole);
    }

    /// The label a failure is counted under: the metrics `code`, or `decode`
    /// for the framing errors that count as a network failure.
    fn kind(error: &Error) -> &'static str {
        match error {
            Error::Decode(_) => "decode",
            other => other.api_error_code(),
        }
    }

    #[test]
    fn hostile_and_broken_documents_fail_with_their_own_error() {
        let billion_laughs = concat!(
            r#"<?xml version="1.0"?><!DOCTYPE lolz [<!ENTITY lol "lol">"#,
            r#"<!ENTITY lol2 "&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;&lol;">"#,
            r#"<!ENTITY lol3 "&lol2;&lol2;&lol2;&lol2;&lol2;&lol2;&lol2;&lol2;&lol2;&lol2;">]>"#,
            "<lolz>&lol3;</lolz>"
        );
        let external = r#"<!DOCTYPE d [<!ENTITY x SYSTEM "file:///etc/passwd">]><d>&x;</d>"#;
        let deep = format!("{}{}", "<a>".repeat(10_000), "</a>".repeat(10_000));
        let attrs = (0..300)
            .map(|i| format!(r#" k{i}="1""#))
            .collect::<Vec<_>>()
            .concat();
        let many_attributes = format!("<r><a{attrs}/></r>");
        let unknown_encoding = r#"<?xml version="1.0" encoding="klingon"?><r><a/></r>"#;
        let cases: Vec<(&str, &str, &str, &str)> = vec![
            ("billion laughs", billion_laughs, "decode", "<!DOCTYPE"),
            ("external entity", external, "decode", "<!DOCTYPE"),
            ("a deep nest", &deep, "decode", "nest deeper than 64"),
            (
                "too many attributes",
                &many_attributes,
                "decode",
                "more than 256 attributes",
            ),
            ("an unknown encoding", unknown_encoding, "decode", "klingon"),
            (
                "a truncated document",
                "<feed><entry><a>x</a></entry><entry><a>y",
                "decode",
                "ends inside",
            ),
            ("an empty body", "", "decode", "no element"),
            ("text only", "not xml", "decode", "malformed"),
            (
                "a SOAP 1.1 Fault",
                FAULT_11,
                "soap_fault",
                "1.1 Server: no such order",
            ),
            (
                "a SOAP 1.2 Fault",
                FAULT_12,
                "soap_fault",
                "1.2 Receiver: backend down",
            ),
        ];
        let mut bad = Vec::new();
        for (case, doc, want_kind, needle) in cases {
            match frame(&XmlSettings::default(), 16 * MIB, &[doc.as_bytes()]) {
                Ok(rows) => bad.push(format!("{case}: {} rows, want a failure", rows.len())),
                Err(e) if kind(&e) == want_kind && e.to_string().contains(needle) => {}
                Err(e) => bad.push(format!(
                    "{case}: {} {e} (want {want_kind}, {needle})",
                    kind(&e)
                )),
            }
        }
        assert!(bad.is_empty(), "{bad:#?}");
    }

    #[test]
    fn a_declared_encoding_is_decoded_to_utf8() {
        let latin1 = [
            br#"<?xml version="1.0" encoding="ISO-8859-1"?><r><a>caf"#.as_slice(),
            &[0xE9],
            b"</a></r>",
        ]
        .concat();
        let rows = frame(&XmlSettings::default(), 16 * MIB, &[&latin1]).unwrap();
        assert_eq!(data(rows), vec![json!({"a": ["caf\u{e9}"]})]);
    }

    #[test]
    fn a_record_past_the_bound_fails_as_oversize_and_a_lower_depth_cap_applies() {
        let big = format!("<r><a>{}</a><a>1</a></r>", "x".repeat(4096));
        let err = frame(&XmlSettings::default(), 1024, &[big.as_bytes()])
            .expect_err("a 4 KiB record under a 1 KiB bound");
        assert!(matches!(err, Error::OversizePage { max: 1024 }), "{err:?}");
        assert_eq!(err.api_error_code(), "oversize_page");

        let held = [b"<r><a>".as_slice(), &[b'x'; 2048], b"</a></r>"];
        let err = frame(&XmlSettings::default(), 1024, &held)
            .expect_err("a record that never ends inside the bound");
        assert!(matches!(err, Error::OversizePage { max: 1024 }), "{err:?}");

        let shallow = with(|s| s.max_depth = 2);
        let err = frame(&shallow, 16 * MIB, &[b"<a><b><c/></b></a>"]).expect_err("depth 3");
        assert!(
            matches!(&err, Error::Decode(t) if t.contains("nest deeper than 2")),
            "{err:?}"
        );
        assert!(frame(&shallow, 16 * MIB, &[b"<a><b/><b/></a>"]).is_ok());
    }

    #[test]
    fn settings_load_with_every_key_optional_and_reject_what_they_do_not_know() {
        let none: XmlSettings = serde_json::from_value(json!({})).unwrap();
        assert_eq!(none, XmlSettings::default());
        assert!(none.soap);
        let full: XmlSettings = serde_json::from_value(json!({
            "record": "/feed/entry",
            "arrays": "auto",
            "namespaces": "expand",
            "soap": false,
            "max_depth": 8
        }))
        .unwrap();
        assert_eq!(full.record, record("/feed/entry"));
        assert_eq!(full.max_depth, 8);
        assert_eq!(
            serde_json::to_value(&full).unwrap()["record"],
            "/feed/entry",
            "a record path round trips as written"
        );
        for (case, bad) in [
            (
                "a path without a leading slash",
                json!({"record": "feed/entry"}),
            ),
            ("an empty step", json!({"record": "/feed//entry"})),
            ("an unknown key", json!({"explode": true})),
            ("an unknown namespaces mode", json!({"namespaces": "fold"})),
        ] {
            assert!(
                serde_json::from_value::<XmlSettings>(bad).is_err(),
                "{case}"
            );
        }
        assert!(with(|s| s.max_depth = 0).validate().is_err());
        assert!(XmlSettings::default().validate().is_ok());
    }

    #[test]
    fn a_complete_page_frames_the_same_rows_as_the_stream() {
        let settings = XmlSettings::default();
        let rows = xml_rows(&Bytes::from_static(FEED.as_bytes()), &settings).unwrap();
        assert_eq!(rows.len(), 2);
        let fault = xml_rows(&Bytes::from_static(FAULT_11.as_bytes()), &settings);
        assert!(matches!(fault, Err(Error::SoapFault(_))), "{fault:?}");
    }
}
