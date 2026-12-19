// Project:   dfe-fetcher
// File:      crates/core/src/validate.rs
// Purpose:   Load-time checks every source kind's instance applies to its unit names and row keys
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Checks shared by the instances of every source kind.
//!
//! A database instance names its stores and a file instance its units, and
//! both are keyed in the cursor store by `<connection>.<unit>`. Each check
//! returns the problem as `field: problem`, the shape every instance's
//! `validate` collects.

use std::collections::BTreeSet;

/// What is wrong with the unit name `unit` at the field path `at`, or `None`
/// when it is usable. `seen` holds the lower-cased names of the units checked
/// so far, so a repeat is found.
#[must_use]
pub fn unit_name_issue(at: &str, unit: &str, seen: &mut BTreeSet<String>) -> Option<String> {
    if unit.trim().is_empty() {
        Some(format!("{at}: is required"))
    } else if !seen.insert(unit.to_lowercase()) {
        Some(format!(
            "{at}: `{unit}` is declared twice (unit names compare without case, like cursor keys)"
        ))
    } else if unit.contains('.') {
        Some(format!(
            "{at}: `{unit}` cannot contain `.`, which separates the connection from the unit"
        ))
    } else {
        None
    }
}

/// What is wrong with the row key `pointer` at the field path `at`, or `None`
/// when it is a JSON pointer.
#[must_use]
pub fn row_key_issue(at: &str, pointer: &str) -> Option<String> {
    (!pointer.starts_with('/'))
        .then(|| format!("{at}: `{pointer}` is not a JSON pointer (must start with `/`)"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_unit_name_is_refused_when_empty_repeated_or_dotted() {
        let mut seen = BTreeSet::new();
        let cases = [
            ("a", None),
            ("  ", Some("units[1].unit: is required")),
            ("A", Some("`A` is declared twice")),
            ("b.c", Some("`b.c` cannot contain `.`")),
            ("b", None),
        ];
        for (i, (unit, wanted)) in cases.into_iter().enumerate() {
            let issue = unit_name_issue(&format!("units[{i}].unit"), unit, &mut seen);
            match (issue, wanted) {
                (None, None) => {}
                (Some(got), Some(text)) => assert!(got.contains(text), "{unit}: {got}"),
                (got, wanted) => panic!("{unit}: got {got:?}, wanted {wanted:?}"),
            }
        }
    }

    #[test]
    fn a_row_key_must_be_a_json_pointer() {
        assert_eq!(row_key_issue("row_key", "/id"), None);
        for bad in ["", "id"] {
            let issue = row_key_issue("row_key", bad).expect("refused");
            assert!(
                issue.starts_with("row_key: ") && issue.contains("is not a JSON pointer"),
                "{bad}: {issue}"
            );
        }
    }
}
