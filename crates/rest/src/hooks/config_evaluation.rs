// Project:   dfe-fetcher
// File:      crates/rest/src/hooks/config_evaluation.rs
// Purpose:   The AWS Config row builders: the rules to ask about, and each evaluation with its rule on it
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! An evaluation of `GetComplianceDetailsByConfigRule` names its rule and
//! nothing more about it. Elastic's `aws.config` pipeline reads the rule as
//! `DescribeConfigRules` describes it from `ConfigRuleInfo`, so [`evaluation`]
//! puts it there. The evaluation's bytes are otherwise as they came.
//!
//! [`rule`] drops a rule whose `CreatedBy` is set: a service made it, and AWS
//! refuses to give its evaluations to anyone else.

use bytes::Bytes;
use futures::StreamExt;
use scalo::grippo::json::{Edit, KeyIndex, Park, Spliced, Text};
use serde::Deserialize;
use serde_json::Value;

use dfe_fetcher_core::error::{Error, Result};

use crate::decode::RowBytes;
use crate::profile::template::TemplateCtx;

/// Where the rule goes on an evaluation.
const RULE_KEY: &str = "ConfigRuleInfo";

/// The one field of a rule the listing is filtered on.
#[derive(Deserialize)]
struct Rule {
    #[serde(rename = "CreatedBy")]
    created_by: Option<String>,
}

fn failed(problem: impl std::fmt::Display) -> Error {
    Error::Decode(format!("config_evaluation: {problem}"))
}

/// The rule as it came, or nothing for a service's own.
pub(super) fn rule(row: &Bytes) -> Result<Vec<Bytes>> {
    let rule: Rule = serde_json::from_slice(row).map_err(failed)?;
    if rule.created_by.is_some_and(|by| !by.is_empty()) {
        return Ok(Vec::new());
    }
    Ok(vec![row.clone()])
}

/// The one rule the lookup asked about, as JSON.
fn asked(ctx: &TemplateCtx) -> Result<String> {
    ctx.get("ids")
        .and_then(Value::as_array)
        .and_then(|ids| ids.first())
        .map(Value::to_string)
        .ok_or_else(|| failed("the lookup names no rule"))
}

/// One evaluation with `rule` under `ConfigRuleInfo`.
fn with_rule(index: &mut KeyIndex, row: &Bytes, rule: &str) -> Result<Bytes> {
    let mut members = index.read(row).map_err(failed)?;
    let edits = [Edit::set(
        RULE_KEY,
        Text::json(rule).map_err(failed)?,
        Park::Never,
    )];
    let mut out = Vec::with_capacity(row.len() + rule.len() + RULE_KEY.len() + 4);
    match members.splice(&edits, &mut out).map_err(failed)? {
        Spliced::Written(_) => {}
        Spliced::Unchanged(_) => return Ok(row.clone()),
    }
    Ok(Bytes::from(out))
}

/// The evaluation with the rule the lookup asked about under `ConfigRuleInfo`.
pub(super) fn evaluation(row: &Bytes, ctx: &TemplateCtx) -> Result<Vec<Bytes>> {
    Ok(vec![with_rule(&mut KeyIndex::new(), row, &asked(ctx)?)?])
}

/// Each evaluation of a page as [`evaluation`] makes it, the rule written out
/// once for them all.
pub(super) fn evaluations<'a>(rows: RowBytes<'a>, ctx: &TemplateCtx) -> RowBytes<'a> {
    let rule = match asked(ctx) {
        Ok(rule) => rule,
        Err(e) => return futures::stream::once(async move { Err(e) }).boxed(),
    };
    let mut index = KeyIndex::new();
    rows.map(move |row| with_rule(&mut index, &row?, &rule))
        .boxed()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn an_evaluation_keeps_its_bytes_and_gets_its_rule() {
        let mut ctx = TemplateCtx::new();
        let rule = json!({"ConfigRuleName": "a", "InputParameters": "{\"days\":\"90\"}"});
        ctx.set("ids", json!([rule]));
        let page = ["COMPLIANT", "NON_COMPLIANT"].map(|kind| {
            format!(r#"{{"ComplianceType":"{kind}",  "ResultRecordedTime":1742799480.0610}}"#)
        });
        let expected = page.clone().map(|row| {
            let row = row.trim_end_matches('}');
            Bytes::from(format!(
                r#"{row},"ConfigRuleInfo":{{"ConfigRuleName":"a","InputParameters":"{{\"days\":\"90\"}}"}}}}"#
            ))
        });
        for (row, expected) in page.iter().zip(&expected) {
            let rows = evaluation(&row.clone().into(), &ctx).unwrap();
            assert_eq!(rows, std::slice::from_ref(expected));
        }
        assert_eq!(streamed(&page, &ctx).unwrap(), expected);
        for (row, ids) in [("7", json!([rule])), ("{}", json!([]))] {
            ctx.set("ids", ids);
            assert!(evaluation(&row.into(), &ctx).is_err(), "{row}");
            assert!(streamed(&[row.to_owned()], &ctx).is_err(), "{row}");
        }
    }

    /// A page of evaluations as the shape streams it.
    fn streamed(page: &[String], ctx: &TemplateCtx) -> Result<Vec<Bytes>> {
        let rows = page.iter().map(|row| Ok(Bytes::from(row.clone())));
        let rows = futures::stream::iter(rows.collect::<Vec<_>>()).boxed();
        futures::executor::block_on_stream(evaluations(rows, ctx)).collect()
    }

    #[test]
    fn a_rule_a_service_made_is_dropped() {
        for (row, kept) in [
            (r#"{"ConfigRuleName":"a",  "Threshold":1.50}"#, true),
            (r#"{"ConfigRuleName":"a","CreatedBy":""}"#, true),
            (
                r#"{"ConfigRuleName":"a","CreatedBy":"securityhub.amazonaws.com"}"#,
                false,
            ),
        ] {
            let row = Bytes::from(row);
            let expected: &[Bytes] = if kept {
                std::slice::from_ref(&row)
            } else {
                &[]
            };
            assert_eq!(rule(&row).unwrap(), expected, "{row:?}");
        }
        assert!(rule(&Bytes::from("7")).is_err());
    }
}
