# benches/instr fixtures

The records the `instr` bench feeds the fetcher, and the records each arm must make from them.

| File | What it holds |
|---|---|
| `w1/events.ndjson` | 4 Azure Activity Log style events, one a line: the fields the platform's activity feed carries, with generic callers, resource ids and documentation addresses. |
| `w1/stamped.ndjson` | Each W1 event as the fetcher stamps it: `_timestamp_fetcher` and `_timestamp_received` as 13 zeros, `_source` `azure_activity`, `_source_fetcher` `azure.activity` and `_org_id` `acme`. |
| `w2/rows.csv` | A header and 8 audit rows, two with quoted fields. |
| `w2/framed.ndjson` | Each W2 row as the CSV decoder writes it: a JSON object of strings keyed by the header. |
| `w2/stamped.ndjson` | Each W2 object as the fetcher stamps it, with `_source` `file_audit` and `_source_fetcher` `file.audit`. |
| `w3/events.ndjson` | 4 events that each carry a key the fetcher writes: `_source` and `_org_id`, both timestamps, a `_source` beside a `_source_original` already there, and a `_source_fetcher` beside a quote in a text field. |
| `w3/stamped.ndjson` | Each W3 event as the fetcher rebuilds it: the provider's value parked as `<key>_original` (then `_2`), and the timestamps, `_source` `feed_audit`, `_source_fetcher` `feed.audit` and `_org_id` `acme` written. Key order isn't checked, because the rewrite keeps each key in place. |

The stamp writes the clock as 13 digits, so a stamped record's length never moves with the date. Setup masks those digits to zeros before it compares a record with the expected file.

The expected files are written by hand from the decoder's and the stamp's rules, never from bench output, so a run that changes the result fails rather than resetting what it is checked against.
