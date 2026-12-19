// Project:   dfe-fetcher
// File:      crates/rest/src/hooks/cloudwatch_logs.rs
// Purpose:   The CloudWatch Logs row builder: the log group, account and region of the call stamped on each event
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A `FilterLogEvents` event carries `eventId`, `logStreamName`, `timestamp`,
//! `ingestionTime` and `message`. The log group, the account and the region
//! belong to the call, so a row read without them cannot say which group it
//! came from, and a deployment polling several groups or accounts from one
//! source cannot tell them apart.
//!
//! The row gets `logGroupName` from the unit's `log_group_name` var,
//! `awsAccountId` from its `account_id` var (the account of the role the
//! instance assumes) and `awsRegion` from its `region` var. A var that is unset
//! stamps nothing, a key the event already carries is left alone, and a row
//! that is not a JSON object lands unchanged.

use bytes::Bytes;
use scalo::grippo::json::{Edit, KeyIndex, Park, Spliced, Text};
use serde_json::Value;

use dfe_fetcher_core::error::{Error, Result};

use crate::profile::template::TemplateCtx;

/// (row key, unit var) pairs stamped onto each event.
const STAMPS: [(&str, &str); 3] = [
    ("logGroupName", "log_group_name"),
    ("awsAccountId", "account_id"),
    ("awsRegion", "region"),
];

/// The event with the call's log group, account and region on it.
pub(super) fn expand(row: &[u8], ctx: &TemplateCtx) -> Result<Vec<Bytes>> {
    let unchanged = || Ok(vec![Bytes::copy_from_slice(row)]);
    if row.trim_ascii_start().first() != Some(&b'{') {
        return unchanged();
    }
    let mut index = KeyIndex::new();
    let Ok(mut members) = index.read(row) else {
        return unchanged();
    };
    if members.check().is_err() {
        return unchanged();
    }
    let mut edits = Vec::with_capacity(STAMPS.len());
    for (key, var) in STAMPS {
        let value = ctx
            .get("vars")
            .and_then(|vars| vars.get(var))
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty());
        if let Some(value) = value
            && members.count(key) == 0
        {
            edits.push(Edit::set(key, Text::string(value), Park::Never));
        }
    }
    if edits.is_empty() {
        return unchanged();
    }
    let mut out = Vec::with_capacity(row.len() + 128);
    let written = matches!(
        members
            .splice(&edits, &mut out)
            .map_err(|e| Error::Decode(format!("cloudwatch_logs: {e}")))?,
        Spliced::Written(_)
    );
    if written {
        Ok(vec![Bytes::from(out)])
    } else {
        unchanged()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ctx(vars: Value) -> TemplateCtx {
        let mut ctx = TemplateCtx::new();
        ctx.set("vars", vars);
        ctx
    }

    fn event() -> Value {
        json!({
            "eventId": "ev-1",
            "logStreamName": "stream-1",
            "timestamp": 1_700_000_000_000_u64,
            "ingestionTime": 1_700_000_000_500_u64,
            "message": "INFO hello"
        })
    }

    fn expanded(row: &str, vars: Value) -> Vec<u8> {
        let out = expand(row.as_bytes(), &ctx(vars)).expect("expands");
        assert_eq!(out.len(), 1);
        out[0].to_vec()
    }

    #[test]
    fn the_log_group_account_and_region_are_stamped_and_the_event_kept() {
        let vars = json!({
            "log_group_name": "/aws/lambda/test",
            "account_id": "123456789012",
            "region": "ap-southeast-2"
        });
        let out: Value =
            serde_json::from_slice(&expanded(&event().to_string(), vars)).expect("a JSON row");
        assert_eq!(out["logGroupName"], "/aws/lambda/test");
        assert_eq!(out["awsAccountId"], "123456789012");
        assert_eq!(out["awsRegion"], "ap-southeast-2");
        for (key, value) in event().as_object().expect("an object") {
            assert_eq!(&out[key], value, "{key} must survive the stamp");
        }
    }

    #[test]
    fn a_row_with_nothing_to_stamp_lands_byte_for_byte() {
        let carried = json!({"eventId": "x", "logGroupName": "theirs", "awsRegion": "theirs"});
        let cases = [
            ("not an object", "[1, 2]".to_owned(), json!({"region": "r"})),
            ("not json", "{not json".to_owned(), json!({"region": "r"})),
            ("no vars", event().to_string(), json!({})),
            ("empty vars", event().to_string(), json!({"region": ""})),
            (
                "keys already on the event",
                carried.to_string(),
                json!({"log_group_name": "mine", "region": "mine"}),
            ),
        ];
        for (name, row, vars) in cases {
            assert_eq!(expanded(&row, vars), row.as_bytes(), "{name}");
        }
    }

    /// The members the stamp does not name keep their bytes: an integer past
    /// `u64` and a number's trailing zero survive a `serde_json` round trip
    /// only as other digits.
    #[test]
    fn a_stamped_row_keeps_every_other_member_byte_for_byte() {
        let row = r#"{"eventId":"x","big":12345678901234567890123,"ratio":1.50}"#;
        let out = expanded(row, json!({"region": "ap-southeast-2"}));
        assert_eq!(
            String::from_utf8(out).unwrap(),
            r#"{"eventId":"x","big":12345678901234567890123,"ratio":1.50,"awsRegion":"ap-southeast-2"}"#
        );
    }

    #[test]
    fn only_the_missing_key_is_stamped() {
        let row = json!({"eventId": "x", "awsRegion": "theirs"}).to_string();
        let vars = json!({"log_group_name": "g", "region": "mine"});
        let out: Value = serde_json::from_slice(&expanded(&row, vars)).expect("a JSON row");
        assert_eq!(out["logGroupName"], "g");
        assert_eq!(out["awsRegion"], "theirs");
        assert!(
            out.get("awsAccountId").is_none(),
            "no role, no account var: nothing stamped"
        );
    }
}
