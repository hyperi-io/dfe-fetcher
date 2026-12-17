// Project:   dfe-fetcher
// File:      crates/core/src/frame/xml.rs
// Purpose:   XML documents framed into JSON rows, streaming, on grippo's XML reader
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! XML into JSON rows.
//!
//! grippo's [`XmlConfig`] is the one config block every intake takes for
//! `decoder: xml`, and the block dfe-receiver takes for `/ingest`. With no
//! config a document splits into records on its own, SOAP envelopes are
//! unwrapped and a SOAP Fault fails the read as [`Error::SoapFault`]. The
//! reader refuses a `<!DOCTYPE>`, so no entity is ever expanded, and caps
//! element depth, attributes per element and the bytes one record may hold.

use std::sync::Arc;

use bytes::Bytes;
pub use scalo::grippo::xml::XmlConfig;
use scalo::grippo::xml::{XmlError, XmlRecords};

use super::Framer;
use crate::error::{Error, Result};

/// Refuse an `xml` block whose depth cap is zero, or that grippo's own checks
/// refuse.
///
/// # Errors
///
/// Returns [`Error::Config`] naming the key.
pub fn validate(config: &XmlConfig) -> Result<()> {
    if config.limits.max_depth == 0 {
        return Err(Error::Config("xml `limits.max_depth` must be > 0".into()));
    }
    config
        .check()
        .map_err(|e| Error::Config(format!("xml: {e}")))
}

/// `config` with one record, and the bytes read ahead to find one, held to at
/// most `max_record_bytes`.
fn reader(config: &XmlConfig, max_record_bytes: usize) -> XmlConfig {
    let held = max_record_bytes.max(1);
    let mut reader = config.clone();
    reader.limits.max_record_bytes = reader.limits.max_record_bytes.clamp(1, held);
    reader.limits.detect_bytes = reader.limits.detect_bytes.clamp(1, held);
    reader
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
    /// A framer over `config`, its open record bounded by `max_record_bytes`
    /// or the config's own `limits.max_record_bytes`, whichever is smaller.
    #[must_use]
    pub fn new(config: &XmlConfig, max_record_bytes: usize) -> Self {
        let reader = reader(config, max_record_bytes);
        let max = reader.limits.max_record_bytes;
        Self {
            records: XmlRecords::new(Arc::new(reader)),
            max,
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
/// page itself or this, whichever is larger, within `limits.max_record_bytes`.
const PAGE_RECORD_BYTES: usize = 16 << 20;

/// The records of a complete XML document as JSON object rows.
///
/// # Errors
///
/// Returns [`Error::Decode`] for a document that is not well-formed, has a
/// `<!DOCTYPE>`, nests past `limits.max_depth` or declares an encoding it
/// cannot decode, [`Error::OversizePage`] when a record holds more than the
/// record bound, and [`Error::SoapFault`] for a SOAP Fault.
pub fn xml_rows(page: &Bytes, config: &XmlConfig) -> Result<Vec<Bytes>> {
    let mut framer = XmlFramer::new(config, page.len().max(PAGE_RECORD_BYTES));
    let mut rows = Vec::new();
    framer.feed(page, &mut rows)?;
    framer.finish(&mut rows)?;
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use scalo::grippo::xml::{Arrays, Envelopes, Namespaces, RecordSpec};
    use serde_json::{Value, json};

    const MIB: usize = 1 << 20;

    const FEED: &str = r#"<feed><title>t</title><entry id="1"><a>x</a></entry><entry id="2"><a>y</a><a>z</a></entry></feed>"#;

    const METERS: &str = r#"<m><d><i><v o="1"><r p="1">234</r></v><v o="2"><r p="1">890</r><s>true</s></v></i></d></m>"#;

    const INVENTORY: &str = r#"<inv:inventory xmlns:inv="urn:example:inv" xmlns:h="urn:example:host"><h:host h:id="a1"><h:name>web01</h:name></h:host><h:host h:id="a2"><h:name>web02</h:name></h:host></inv:inventory>"#;

    const SOAP_OK: &str = r#"<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/"><soap:Header><s>1</s></soap:Header><soap:Body><r><alarm id="1"/><alarm id="2"/></r></soap:Body></soap:Envelope>"#;

    const FAULT_11: &str = r#"<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/"><soap:Body><soap:Fault><faultcode>soap:Server</faultcode><faultstring>no such order</faultstring></soap:Fault></soap:Body></soap:Envelope>"#;

    const FAULT_12: &str = r#"<env:Envelope xmlns:env="http://www.w3.org/2003/05/soap-envelope"><env:Body><env:Fault><env:Code><env:Value>env:Receiver</env:Value></env:Code><env:Reason><env:Text xml:lang="en">backend down</env:Text></env:Reason></env:Fault></env:Body></env:Envelope>"#;

    fn with(edit: impl FnOnce(&mut XmlConfig)) -> XmlConfig {
        let mut config = XmlConfig::default();
        edit(&mut config);
        config
    }

    fn record(path: &str) -> RecordSpec {
        RecordSpec::try_from(path.to_owned()).unwrap()
    }

    /// Frame `blocks` one at a time and return the rows as JSON, or the error.
    fn frame(config: &XmlConfig, max: usize, blocks: &[&[u8]]) -> Result<Vec<Value>> {
        let mut framer = XmlFramer::new(config, max);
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
        let cases: Vec<(&str, XmlConfig, &str, Vec<Value>)> = vec![
            (
                "no config splits on the repeated element",
                XmlConfig::default(),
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
                with(|s| s.arrays = Arrays::Auto),
                FEED,
                vec![
                    json!({"@id": "1", "a": "x"}),
                    json!({"@id": "2", "a": ["y", "z"]}),
                ],
            ),
            (
                "namespaces strip",
                XmlConfig::default(),
                INVENTORY,
                vec![
                    json!({"@id": "a1", "name": ["web01"]}),
                    json!({"@id": "a2", "name": ["web02"]}),
                ],
            ),
            (
                "namespaces keep",
                with(|s| s.namespaces = Namespaces::Keep),
                INVENTORY,
                vec![
                    json!({"@h:id": "a1", "h:name": ["web01"]}),
                    json!({"@h:id": "a2", "h:name": ["web02"]}),
                ],
            ),
            (
                "namespaces expand",
                with(|s| s.namespaces = Namespaces::Expand),
                INVENTORY,
                vec![
                    json!({"@{urn:example:host}id": "a1", "{urn:example:host}name": ["web01"]}),
                    json!({"@{urn:example:host}id": "a2", "{urn:example:host}name": ["web02"]}),
                ],
            ),
            (
                "a SOAP envelope is unwrapped to the records in its body",
                XmlConfig::default(),
                SOAP_OK,
                vec![json!({"@id": "1"}), json!({"@id": "2"})],
            ),
            (
                "dialects off reads the envelope as one document",
                with(|s| s.dialects = Envelopes::Off),
                SOAP_OK,
                vec![json!({
                    "Header": [{"s": ["1"]}],
                    "Body": [{"r": [{"alarm": [{"@id": "1"}, {"@id": "2"}]}]}]
                })],
            ),
            (
                "a SOAP Fault is plain data with dialects off",
                with(|s| s.dialects = Envelopes::Off),
                FAULT_11,
                vec![json!({"Body": [{"Fault": [{
                    "faultcode": ["soap:Server"],
                    "faultstring": ["no such order"]
                }]}]})],
            ),
        ];
        let mut bad = Vec::new();
        for (case, config, doc, want) in cases {
            match frame(&config, 16 * MIB, &[doc.as_bytes()]) {
                Ok(got) if data(got.clone()) == want => {}
                Ok(got) => bad.push(format!("{case}: got {got:?}")),
                Err(e) => bad.push(format!("{case}: {e}")),
            }
        }
        assert!(bad.is_empty(), "{bad:#?}");
    }

    #[test]
    fn every_chunk_boundary_gives_the_same_rows() {
        let config = XmlConfig::default();
        let whole = frame(&config, 16 * MIB, &[FEED.as_bytes()]).unwrap();
        assert_eq!(whole.len(), 2);
        let bytes = FEED.as_bytes();
        for cut in 0..=bytes.len() {
            let got = frame(&config, 16 * MIB, &[&bytes[..cut], &bytes[cut..]]).unwrap();
            assert_eq!(got, whole, "cut at {cut}");
        }
        let singles: Vec<&[u8]> = bytes.chunks(1).collect();
        assert_eq!(frame(&config, 16 * MIB, &singles).unwrap(), whole);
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
            match frame(&XmlConfig::default(), 16 * MIB, &[doc.as_bytes()]) {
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
        let rows = frame(&XmlConfig::default(), 16 * MIB, &[&latin1]).unwrap();
        assert_eq!(data(rows), vec![json!({"a": ["caf\u{e9}"]})]);
    }

    #[test]
    fn a_record_past_the_bound_fails_as_oversize_and_a_lower_depth_cap_applies() {
        let big = format!("<r><a>{}</a><a>1</a></r>", "x".repeat(4096));
        let err = frame(&XmlConfig::default(), 1024, &[big.as_bytes()])
            .expect_err("a 4 KiB record under a 1 KiB bound");
        assert!(matches!(err, Error::OversizePage { max: 1024 }), "{err:?}");
        assert_eq!(err.api_error_code(), "oversize_page");

        let held = [b"<r><a>".as_slice(), &[b'x'; 2048], b"</a></r>"];
        let err = frame(&XmlConfig::default(), 1024, &held)
            .expect_err("a record that never ends inside the bound");
        assert!(matches!(err, Error::OversizePage { max: 1024 }), "{err:?}");

        let shallow = with(|s| s.limits.max_depth = 2);
        let err = frame(&shallow, 16 * MIB, &[b"<a><b><c/></b></a>"]).expect_err("depth 3");
        assert!(
            matches!(&err, Error::Decode(t) if t.contains("nest deeper than 2")),
            "{err:?}"
        );
        assert!(frame(&shallow, 16 * MIB, &[b"<a><b/><b/></a>"]).is_ok());
    }

    /// The block reads with grippo's key names, an unknown or old key is
    /// refused, a zero depth cap fails validation, and the record bound is the
    /// smaller of the caller's and the config's.
    #[test]
    fn the_block_reads_grippos_keys_and_the_record_bound_is_the_smaller() {
        let none: XmlConfig = serde_json::from_value(json!({})).unwrap();
        assert_eq!(none, XmlConfig::default());
        let full: XmlConfig = serde_json::from_value(json!({
            "record": "/feed/entry",
            "arrays": "auto",
            "namespaces": "expand",
            "dialects": "off",
            "limits": {"max_depth": 8}
        }))
        .unwrap();
        assert_eq!(full.record, record("/feed/entry"));
        assert_eq!(full.limits.max_depth, 8);
        assert!(validate(&full).is_ok());
        for (case, bad) in [
            (
                "a path without a leading slash",
                json!({"record": "feed/entry"}),
            ),
            ("an empty step", json!({"record": "/feed//entry"})),
            ("an unknown key", json!({"explode": true})),
            ("the old soap key", json!({"soap": false})),
            ("the old max_depth key", json!({"max_depth": 8})),
            ("an unknown namespaces mode", json!({"namespaces": "fold"})),
        ] {
            assert!(serde_json::from_value::<XmlConfig>(bad).is_err(), "{case}");
        }
        assert!(validate(&with(|s| s.limits.max_depth = 0)).is_err());
        assert!(validate(&XmlConfig::default()).is_ok());

        // (caller's bound, record bound held)
        for (bound, held) in [(1024, 1024), (0, 1), (usize::MAX, 16 * MIB)] {
            let limits = reader(&XmlConfig::default(), bound).limits;
            assert_eq!(
                (limits.max_record_bytes, limits.detect_bytes),
                (held, held),
                "{bound}"
            );
        }
    }

    #[test]
    fn a_complete_page_frames_the_same_rows_as_the_stream() {
        let config = XmlConfig::default();
        let rows = xml_rows(&Bytes::from_static(FEED.as_bytes()), &config).unwrap();
        assert_eq!(rows.len(), 2);
        let fault = xml_rows(&Bytes::from_static(FAULT_11.as_bytes()), &config);
        assert!(matches!(fault, Err(Error::SoapFault(_))), "{fault:?}");
    }
}
