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
//! refuses to give its evaluations to anyone else, which would fail the unit.

use bytes::Bytes;
use scalo::grippo::json::{Edit, KeyIndex, Park, Spliced, Text};
use serde::Deserialize;
use serde_json::Value;

use dfe_fetcher_core::error::{Error, Result};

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
pub(super) fn rule(row: &[u8]) -> Result<Vec<Bytes>> {
    let rule: Rule = serde_json::from_slice(row).map_err(failed)?;
    if rule.created_by.is_some_and(|by| !by.is_empty()) {
        return Ok(Vec::new());
    }
    Ok(vec![Bytes::copy_from_slice(row)])
}

/// The evaluation with the rule the lookup asked about under `ConfigRuleInfo`.
pub(super) fn evaluation(row: &[u8], ctx: &TemplateCtx) -> Result<Vec<Bytes>> {
    let rule = ctx
        .get("ids")
        .and_then(Value::as_array)
        .and_then(|ids| ids.first())
        .ok_or_else(|| failed("the lookup names no rule"))?
        .to_string();
    let mut index = KeyIndex::new();
    let mut members = index.read(row).map_err(failed)?;
    let edits = [Edit::set(
        RULE_KEY,
        Text::json(&rule).map_err(failed)?,
        Park::Never,
    )];
    let mut out = Vec::with_capacity(row.len() + rule.len() + RULE_KEY.len() + 4);
    let unchanged = match members.splice(&edits, &mut out).map_err(failed)? {
        Spliced::Written(_) => None,
        Spliced::Unchanged(row) => Some(Bytes::copy_from_slice(row)),
    };
    Ok(vec![unchanged.unwrap_or_else(|| Bytes::from(out))])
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
        let row = r#"{"ComplianceType":"COMPLIANT",  "ResultRecordedTime":1742799480.0610}"#;
        let rows = evaluation(row.as_bytes(), &ctx).unwrap();
        assert_eq!(
            std::str::from_utf8(&rows[0]).unwrap(),
            r#"{"ComplianceType":"COMPLIANT",  "ResultRecordedTime":1742799480.0610,"ConfigRuleInfo":{"ConfigRuleName":"a","InputParameters":"{\"days\":\"90\"}"}}"#
        );
        for (row, ids) in [("7", json!([rule])), ("{}", json!([]))] {
            ctx.set("ids", ids);
            assert!(evaluation(row.as_bytes(), &ctx).is_err(), "{row}");
        }
    }

    #[test]
    fn a_rule_a_service_made_is_dropped() {
        for (row, kept) in [
            (r#"{"ConfigRuleName":"a"}"#, 1),
            (r#"{"ConfigRuleName":"a","CreatedBy":""}"#, 1),
            (
                r#"{"ConfigRuleName":"a","CreatedBy":"securityhub.amazonaws.com"}"#,
                0,
            ),
        ] {
            assert_eq!(rule(row.as_bytes()).unwrap().len(), kept, "{row}");
        }
        assert!(rule(b"7").is_err());
    }
}
