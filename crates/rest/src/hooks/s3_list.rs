// Project:   dfe-fetcher
// File:      crates/rest/src/hooks/s3_list.rs
// Purpose:   The S3 lister: ListObjectsV2 XML pages walked into one sorted page of items
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The S3 lister.
//!
//! `ListObjectsV2` answers XML in key order, paged by `NextContinuationToken`,
//! and an object-store unit reads objects once in `last_modified` order so
//! the newest one it has read is its checkpoint. Neither fits the JSON
//! pagers, so the lister stands where the page fetch would: it walks the
//! pages through the [`ListingPages`] the shape hands it (each request
//! signed like every other), keeps the keys modified after the cutoff,
//! sorts them, and yields the listing as ONE page of items for the unit's
//! manifest, each `{key, path, last_modified, size}` with `path` the key
//! encoded for a URL path. Nothing here sends: the shape renders and signs
//! the listing request, the lister only decides what to ask for next and
//! what the pages hold.
//!
//! A multipart upload's object is listed with the time the upload BEGAN, so
//! one still in progress lands behind objects written while it ran, and
//! behind a checkpoint they moved. Before each listing the lister asks
//! `ListMultipartUploads` for the oldest upload in progress and reads
//! nothing modified at or after its start: the
//! [`Horizon`](super::s3_uploads::Horizon).

use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use scalo::grippo::xml::{Paths, RecordSpec, Slot, Slots, XmlConfig, XmlPath, to_records};
use serde_json::Value;

use dfe_fetcher_core::error::{Error, Result, quoted};

use crate::profile::ListerKind;

/// RFC 3986 with only the unreserved set bare: what S3 signs and decodes a
/// query value or a key segment as (a space is `%20`, never `+`).
pub(crate) const RFC3986: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

/// The query parameter the lister injects to continue a listing.
pub const CONTINUATION_PARAM: &str = "continuation-token";

/// A listing protocol standing in for a unit's page fetch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Lister {
    /// S3 `ListObjectsV2`.
    S3,
}

/// What a lister asks the shape for: one listing page per continuation
/// token, `None` when the provider answered a status the request ignores.
pub trait ListingPages: Send {
    /// The page for `token` (the first page for `None`).
    fn page(&mut self, token: Option<String>) -> BoxFuture<'_, Result<Option<Bytes>>>;

    /// The `ListMultipartUploads` page at `marker` (the first for `None`),
    /// under the listing's prefix.
    fn uploads(
        &mut self,
        marker: Option<super::s3_uploads::UploadsMarker>,
    ) -> BoxFuture<'_, Result<super::s3_uploads::UploadsAnswer>>;
}

/// One object of a listing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listed {
    /// The object key as the bucket names it.
    pub key: String,
    /// When the object was last written.
    pub last_modified: DateTime<Utc>,
    /// Object size in bytes, 0 when the listing did not say.
    pub size: u64,
}

impl Listed {
    /// The item a manifest reads, framed as one JSON row: the key, its
    /// URL-path form, the timestamp as RFC 3339 and the size.
    #[must_use]
    pub fn item(&self) -> Bytes {
        let path = self
            .key
            .split('/')
            .map(|segment| utf8_percent_encode(segment, RFC3986).to_string())
            .collect::<Vec<_>>()
            .join("/");
        let item = serde_json::json!({
            "key": self.key,
            "path": path,
            "last_modified": self.last_modified.to_rfc3339(),
            "size": self.size,
        });
        Bytes::from(item.to_string())
    }
}

/// What one complete listing produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Listing {
    /// The items, oldest first, ready for the unit's manifest.
    pub items: Vec<Bytes>,
    /// How many keys were left out for a `.` or `..` segment.
    pub refused: u64,
    /// The first of them.
    pub first_refused: Option<String>,
    /// Whether the item cap left objects for the next tick.
    pub capped: bool,
}

/// Whether `key` has a `.` or `..` segment, which a URL resolves away: its
/// request would read another object, outside the prefix or the bucket.
fn climbs(key: &str) -> bool {
    key.split('/').any(|segment| matches!(segment, "." | ".."))
}

/// Whether an object sits past the checkpoint: later than its position, or at
/// the same position under a key sorted after it.
///
/// `LastModified` is second-resolution, so a run of objects shares one
/// position and only the key orders them.
fn before_horizon(object: &Listed, horizon: Option<DateTime<Utc>>) -> bool {
    horizon.is_none_or(|at| object.last_modified < at)
}

fn past_cutoff(object: &Listed, cutoff: Option<&(DateTime<Utc>, String)>) -> bool {
    match cutoff {
        None => true,
        Some((position, key)) => {
            object.last_modified > *position
                || (object.last_modified == *position && object.key > *key)
        }
    }
}

/// The first `max_items` objects, extended through any run that shares the
/// last one's `last_modified`.
///
/// A cut inside such a run commits a position the objects left behind also
/// carry, and the next tick skips them.
fn cut_at_a_position_boundary(mut objects: Vec<Listed>, max_items: Option<u32>) -> Vec<Listed> {
    let Some(max) = max_items.map(|m| m as usize) else {
        return objects;
    };
    if max == 0 || objects.len() <= max {
        return objects;
    }
    let boundary = objects[max - 1].last_modified;
    let tie = objects[max..]
        .iter()
        .take_while(|o| o.last_modified == boundary)
        .count();
    objects.truncate(max + tie);
    objects
}

impl Lister {
    /// The lister an endpoint names, if any.
    #[must_use]
    pub fn build(kind: Option<ListerKind>) -> Option<Self> {
        kind.map(|kind| match kind {
            ListerKind::S3 => Lister::S3,
        })
    }

    /// The listing as item rows: `pages` fetches one listing page per
    /// continuation token until the listing ends; the keys past `cutoff`
    /// and before `horizon` come back sorted by `last_modified` then key,
    /// oldest first, cut to `max_items` at a position boundary.
    ///
    /// The listing is in key order, not time order, so every page has to be
    /// seen before the oldest objects are known. The cut is applied after
    /// each page, which holds memory to `max_items` plus one page and gives
    /// the same items as one cut over the whole listing.
    ///
    /// # Errors
    ///
    /// Returns the page fetch's error, [`Error::Decode`] for a page that is
    /// not the XML the protocol documents, or [`Error::PageCeiling`] naming
    /// `unit` when a continuation token is still pending after `max_pages`
    /// pages: a checkpoint taken from part of a listing could pass objects
    /// on the pages not read.
    pub async fn list<P: ListingPages>(
        self,
        unit: &str,
        cutoff: Option<(DateTime<Utc>, String)>,
        horizon: Option<DateTime<Utc>>,
        max_items: Option<u32>,
        max_pages: u32,
        pages: &mut P,
    ) -> Result<Listing> {
        let Lister::S3 = self;
        let mut out: Vec<Listed> = Vec::new();
        let mut continuation: Option<String> = None;
        let (mut refused, mut first_refused) = (0, None);
        let mut capped = false;
        for page in 0..max_pages {
            let Some(body) = pages.page(continuation.take()).await? else {
                break;
            };
            let (objects, next) = parse_list_objects_v2(&body)?;
            for object in objects {
                if !past_cutoff(&object, cutoff.as_ref()) || !before_horizon(&object, horizon) {
                    continue;
                }
                if climbs(&object.key) {
                    refused += 1;
                    first_refused.get_or_insert(object.key);
                } else {
                    out.push(object);
                }
            }
            out.sort_by(|a, b| (a.last_modified, &a.key).cmp(&(b.last_modified, &b.key)));
            let listed = out.len();
            out = cut_at_a_position_boundary(out, max_items);
            capped |= out.len() < listed;
            match next {
                Some(_) if page + 1 == max_pages => {
                    return Err(Error::PageCeiling {
                        unit: unit.to_owned(),
                        ceiling: "max_pages",
                        limit: max_pages,
                        windowed: false,
                    });
                }
                Some(token) => continuation = Some(token),
                None => break,
            }
        }
        Ok(Listing {
            items: out.iter().map(Listed::item).collect(),
            refused,
            first_refused,
            capped,
        })
    }
}

/// What an S3 XML answer holds: its records as the JSON objects grippo reads
/// them into, and the text of each single element asked for, `None` for one
/// the page lacks.
pub(super) struct Page {
    /// The elements at the record path, in document order.
    pub(super) records: Vec<Value>,
    /// One entry for each of the `singles` asked for, in that order.
    pub(super) singles: Vec<Option<String>>,
}

/// Read an S3 XML answer: the elements at the slash path `record`, and the text
/// of each dotted path in `singles` from the root. `protocol` names the call in
/// errors.
///
/// Text is kept as it is spelled, so a key with a space at either end keeps it,
/// and `&amp;` and the other entities read as the characters they stand for.
///
/// # Errors
///
/// Returns [`Error::Decode`] when the body is not the XML the protocol documents.
pub(super) fn read_page(
    xml: &[u8],
    protocol: &str,
    record: &str,
    singles: &[&str],
) -> Result<Page> {
    let decode = |e: &dyn std::fmt::Display| {
        Error::Decode(format!(
            "{protocol} page is not the XML the protocol documents: {e}"
        ))
    };
    let mut config = XmlConfig::default();
    config.record = RecordSpec::try_from(record.to_owned()).map_err(|e| decode(&e))?;
    config.trim_text = false;
    config.meta_key = None;
    let records = to_records(xml, &config)
        .map_err(|e| decode(&e))?
        .iter()
        .map(|record| serde_json::from_slice::<Value>(record).map_err(|e| decode(&e)))
        .collect::<Result<Vec<_>>>()?;
    let paths = Paths::new(
        singles
            .iter()
            .map(|path| XmlPath::parse(path))
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| decode(&e))?,
    );
    let mut slots = Slots::new();
    let values = paths.read_with(xml, &mut slots);
    let singles = (0..singles.len())
        .map(|i| match values.get(i) {
            Some(Slot::Found(raw)) => raw.to_str().map(std::borrow::Cow::into_owned),
            _ => None,
        })
        .collect();
    Ok(Page { records, singles })
}

/// The text of the child `name` of one record: its first value, when that is
/// plain text.
pub(super) fn child_text<'a>(record: &'a Value, name: &str) -> Option<&'a str> {
    record.get(name)?.get(0)?.as_str()
}

/// The objects of a `ListObjectsV2` page and its `NextContinuationToken`:
/// only `Key`, `LastModified`, `Size`, `IsTruncated` and the token are read, so
/// an element the schema grows is ignored.
///
/// # Errors
///
/// Returns [`Error::Decode`] when the body is not well-formed XML, an entry has
/// no `Key`, no readable `LastModified` or a `Size` that is no number, or a
/// truncated page has no token.
pub fn parse_list_objects_v2(xml: &[u8]) -> Result<(Vec<Listed>, Option<String>)> {
    let page = read_page(
        xml,
        "ListObjectsV2",
        "/ListBucketResult/Contents",
        &[
            "ListBucketResult.IsTruncated",
            "ListBucketResult.NextContinuationToken",
        ],
    )?;
    let objects = page
        .records
        .iter()
        .map(listed)
        .collect::<Result<Vec<_>>>()?;
    let [truncated, token] = <[Option<String>; 2]>::try_from(page.singles)
        .unwrap_or_else(|_| unreachable!("invariant: one entry for each of the two paths asked"));
    let token = token.filter(|token| !token.is_empty());
    if token.is_none() && truncated.as_deref().map(str::trim) == Some("true") {
        return Err(Error::Decode(
            "ListObjectsV2 page is truncated and has no NextContinuationToken".into(),
        ));
    }
    Ok((objects, token))
}

/// One `Contents` entry. A missing `Size` is 0.
fn listed(record: &Value) -> Result<Listed> {
    let Some(key) = child_text(record, "Key") else {
        return Err(Error::Decode(
            "ListObjectsV2 lists an object with no Key".into(),
        ));
    };
    let bad = |field: &str, text: &str, why: &dyn std::fmt::Display| {
        Error::Decode(format!(
            "ListObjectsV2 {field} `{}` of `{}`: {why}",
            quoted(text),
            quoted(key)
        ))
    };
    let modified = child_text(record, "LastModified").unwrap_or_default();
    Ok(Listed {
        key: key.to_owned(),
        last_modified: modified
            .trim()
            .parse()
            .map_err(|e: chrono::ParseError| bad("LastModified", modified, &e))?,
        size: match child_text(record, "Size") {
            Some(size) => size
                .trim()
                .parse()
                .map_err(|e: std::num::ParseIntError| bad("Size", size, &e))?,
            None => 0,
        },
    })
}

#[cfg(test)]
mod tests {
    use super::super::s3_uploads::{
        Horizon, UploadsAnswer, UploadsMarker, horizon, parse_list_multipart_uploads,
    };
    use super::*;
    use chrono::TimeZone;
    use futures::FutureExt;
    use serde_json::Value;

    /// Scripted pages: the token asked for is recorded, the body answered
    /// comes from the script.
    struct Scripted {
        asked: Vec<Option<String>>,
        answer: fn(Option<&str>) -> Option<&'static [u8]>,
    }

    impl ListingPages for Scripted {
        fn page(&mut self, token: Option<String>) -> BoxFuture<'_, Result<Option<Bytes>>> {
            self.asked.push(token.clone());
            let body = (self.answer)(token.as_deref()).map(Bytes::from_static);
            async move { Ok(body) }.boxed()
        }

        /// The script's answer for the token `uploads`, `None` a refusal.
        fn uploads(
            &mut self,
            marker: Option<UploadsMarker>,
        ) -> BoxFuture<'_, Result<UploadsAnswer>> {
            self.asked.push(marker.map(|(key, _)| key));
            let answer = match (self.answer)(Some("uploads")) {
                Some(body) => UploadsAnswer::Page {
                    body: Bytes::from_static(body),
                    date: None,
                },
                None => UploadsAnswer::Unavailable,
            };
            async move { Ok(answer) }.boxed()
        }
    }

    const PAGE_ONE: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
    <Name>my-bucket</Name>
    <Prefix>logs/</Prefix>
    <KeyCount>2</KeyCount>
    <MaxKeys>1000</MaxKeys>
    <IsTruncated>true</IsTruncated>
    <NextContinuationToken>abc123</NextContinuationToken>
    <Contents>
        <Key>logs/2026/05/21/file-002.json.gz</Key>
        <LastModified>2026-05-21T11:30:45.500Z</LastModified>
        <ETag>"cafebabe"</ETag>
        <Size>9999</Size>
        <StorageClass>STANDARD</StorageClass>
    </Contents>
    <Contents>
        <Key>logs/2026/05/21/file 001.json.gz</Key>
        <LastModified>2026-05-21T10:00:00.000Z</LastModified>
        <ETag>"deadbeef"</ETag>
        <Size>4321</Size>
        <StorageClass>STANDARD</StorageClass>
    </Contents>
</ListBucketResult>"#;

    const PAGE_TWO: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
    <Name>my-bucket</Name>
    <IsTruncated>false</IsTruncated>
    <Contents>
        <Key>logs/2026/05/20/old.json.gz</Key>
        <LastModified>2026-05-20T10:00:00.000Z</LastModified>
        <Size>1</Size>
    </Contents>
</ListBucketResult>"#;

    #[test]
    fn a_page_yields_its_keys_and_its_continuation_token() {
        let (objects, token) = parse_list_objects_v2(PAGE_ONE.as_bytes()).unwrap();
        assert_eq!(objects.len(), 2);
        assert_eq!(objects[0].key, "logs/2026/05/21/file-002.json.gz");
        assert_eq!(objects[0].size, 9999);
        assert_eq!(objects[1].key, "logs/2026/05/21/file 001.json.gz");
        assert_eq!(token.as_deref(), Some("abc123"));
        let (objects, token) = parse_list_objects_v2(PAGE_TWO.as_bytes()).unwrap();
        assert_eq!(objects.len(), 1);
        assert!(token.is_none());
        assert!(
            parse_list_objects_v2(b"<ListBucketResult></Contents>").is_err(),
            "an end tag that closes nothing"
        );
        let given = "<NextContinuationToken>abc123</NextContinuationToken>";
        for token in ["", "<NextContinuationToken></NextContinuationToken>"] {
            let cut = PAGE_ONE.replace(given, token);
            let err = parse_list_objects_v2(cut.as_bytes()).expect_err("truncated, no token");
            assert!(err.to_string().contains("NextContinuationToken"), "{err}");
        }
    }

    #[tokio::test]
    async fn the_listing_walks_the_tokens_filters_by_the_cutoff_and_sorts_by_time() {
        let mut pages = Scripted {
            asked: Vec::new(),
            answer: |token| {
                Some(match token {
                    None => PAGE_ONE.as_bytes(),
                    Some("abc123") => PAGE_TWO.as_bytes(),
                    Some(_) => b"",
                })
            },
        };
        let items: Vec<Value> = Lister::S3
            .list(
                "json_gz",
                Some((
                    Utc.with_ymd_and_hms(2026, 5, 20, 12, 0, 0).unwrap(),
                    String::new(),
                )),
                None,
                None,
                10,
                &mut pages,
            )
            .await
            .unwrap()
            .items
            .iter()
            .map(|row| serde_json::from_slice(row).unwrap())
            .collect();
        assert_eq!(pages.asked, [None, Some("abc123".to_owned())]);
        let keys: Vec<&str> = items.iter().map(|i| i["key"].as_str().unwrap()).collect();
        assert_eq!(
            keys,
            [
                "logs/2026/05/21/file 001.json.gz",
                "logs/2026/05/21/file-002.json.gz"
            ],
            "the old object is before the cutoff; the rest oldest first"
        );
        assert_eq!(
            items[0]["path"], "logs/2026/05/21/file%20001.json.gz",
            "the key encoded for a URL path, slashes kept"
        );
        assert_eq!(items[0]["last_modified"], "2026-05-21T10:00:00+00:00");
        assert_eq!(items[1]["last_modified"], "2026-05-21T11:30:45.500+00:00");
        assert_eq!(items[0]["size"], 4321);
    }

    /// A listing still continuing at the page ceiling is refused rather than
    /// cut: the keys past the ceiling may be older than the ones read, and a
    /// checkpoint taken from part of a listing would pass them for good. An
    /// ignored status ends the listing with nothing.
    #[tokio::test]
    async fn the_page_ceiling_refuses_a_cut_listing_and_an_ignored_status_ends_it() {
        for max_pages in [1, 3] {
            let mut endless = Scripted {
                asked: Vec::new(),
                answer: |_| Some(PAGE_ONE.as_bytes()),
            };
            let err = Lister::S3
                .list("json_gz", None, None, None, max_pages, &mut endless)
                .await
                .expect_err("a listing cut at the ceiling is refused");
            assert!(
                matches!(&err, Error::PageCeiling { unit, ceiling: "max_pages", limit, .. } if unit == "json_gz" && *limit == max_pages),
                "{err:?}"
            );
            assert_eq!(
                endless.asked.len(),
                max_pages as usize,
                "the walk stops at the ceiling"
            );
        }
        let mut ignored = Scripted {
            asked: Vec::new(),
            answer: |_| None,
        };
        let listing = Lister::S3
            .list("json_gz", None, None, None, 5, &mut ignored)
            .await
            .unwrap();
        assert_eq!(listing.items, [] as [bytes::Bytes; 0]);
        assert!(!listing.capped);
    }

    /// The item cut is applied to the whole listing, so an object on a later
    /// page that is older than every object on the first is still the one read
    /// first.
    #[tokio::test]
    async fn the_item_cut_sees_every_page_of_the_listing() {
        let mut pages = Scripted {
            asked: Vec::new(),
            answer: |token| {
                Some(match token {
                    None => PAGE_ONE.as_bytes(),
                    Some(_) => PAGE_TWO.as_bytes(),
                })
            },
        };
        let listing = Lister::S3
            .list("json_gz", None, None, Some(1), 10, &mut pages)
            .await
            .unwrap();
        let first: Value = serde_json::from_slice(&listing.items[0]).unwrap();
        assert_eq!(listing.items.len(), 1);
        assert!(listing.capped, "the rest wait for the next tick");
        assert_eq!(first["key"], "logs/2026/05/20/old.json.gz");
    }

    /// A key carrying XML entities is unescaped to what the bucket really
    /// calls the object, and percent-encoded from THAT for the GET path. A
    /// space at either end of a key is part of its name.
    #[test]
    fn a_key_with_xml_entities_is_unescaped_to_the_objects_real_name() {
        const ESCAPED: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult>
    <IsTruncated>false</IsTruncated>
    <Contents>
        <Key>logs/a&amp;b &lt;1&gt;.json</Key>
        <LastModified>2026-05-21T10:00:00.000Z</LastModified>
        <Size>1</Size>
    </Contents>
    <Contents>
        <Key> logs/padded </Key>
        <LastModified>2026-05-21T10:00:01.000Z</LastModified>
        <Size>2</Size>
    </Contents>
</ListBucketResult>"#;
        let (objects, _) = parse_list_objects_v2(ESCAPED.as_bytes()).unwrap();
        assert_eq!(objects[0].key, "logs/a&b <1>.json");
        assert_eq!(objects[1].key, " logs/padded ", "the spaces are kept");
        let item: Value = serde_json::from_slice(&objects[0].item()).unwrap();
        assert_eq!(item["key"], "logs/a&b <1>.json");
        assert_eq!(
            item["path"], "logs/a%26b%20%3C1%3E.json",
            "the path is encoded from the real key, not from the escaped one"
        );
    }

    /// An entry whose key, time or size can't be read fails the page, naming
    /// the element. A page that states no size reads as size 0.
    #[test]
    fn an_entry_that_cannot_be_read_fails_the_listing() {
        let page = |entry: &str| {
            let xml = format!(
                "<ListBucketResult><Contents><Key>a</Key>\
                 <LastModified>2026-05-21T10:00:00Z</LastModified><Size>1</Size></Contents>\
                 <Contents>{entry}</Contents></ListBucketResult>"
            );
            parse_list_objects_v2(xml.as_bytes())
        };
        let time = "<LastModified>2026-05-21T10:00:00Z</LastModified>";
        for (entry, named) in [
            (format!("{time}<Size>1</Size>"), "Key"),
            (
                "<Key>b</Key><Size>1</Size>".to_owned(),
                "LastModified `` of `b`",
            ),
            (
                "<Key>b</Key><LastModified>yesterday</LastModified>".to_owned(),
                "LastModified `yesterday` of `b`",
            ),
            (format!("<Key>b</Key>{time}<Size>big</Size>"), "big"),
        ] {
            let err = page(&entry).expect_err(&entry);
            assert!(matches!(err, Error::Decode(_)), "{err:?}");
            assert!(err.to_string().contains(named), "{entry}: {err}");
        }
        let (objects, _) = page(&format!("<Key>b</Key>{time}")).unwrap();
        assert_eq!((objects.len(), objects[1].size), (2, 0));
    }

    /// Objects sharing one `LastModified` are never split by the item cut:
    /// the checkpoint is a position plus a key, and a cut inside a run would
    /// commit a position the objects left behind also carry.
    #[test]
    fn the_item_cut_never_splits_a_run_of_equal_timestamps() {
        let at = |secs: i64| Utc.timestamp_opt(secs, 0).single().unwrap();
        let listed = |key: &str, secs: i64| Listed {
            key: key.to_owned(),
            last_modified: at(secs),
            size: 1,
        };
        // Three objects at the same second, one later.
        let objects = vec![
            listed("a", 100),
            listed("b", 100),
            listed("c", 100),
            listed("d", 200),
        ];
        let cut = cut_at_a_position_boundary(objects.clone(), Some(2));
        assert_eq!(
            cut.iter().map(|o| o.key.as_str()).collect::<Vec<_>>(),
            ["a", "b", "c"],
            "the cut extends through the tie rather than stopping inside it"
        );
        assert_eq!(
            cut_at_a_position_boundary(objects.clone(), Some(4)).len(),
            4,
            "a cut at or past the end keeps everything"
        );
        assert_eq!(cut_at_a_position_boundary(objects, None).len(), 4);
    }

    /// The cutoff is a position AND a key: an object at the committed second
    /// whose key sorts after the committed one is still unread, while the
    /// committed object itself is not read twice.
    #[test]
    fn the_cutoff_breaks_a_same_second_tie_by_key() {
        let at = |secs: i64| Utc.timestamp_opt(secs, 0).single().unwrap();
        let object = |key: &str, secs: i64| Listed {
            key: key.to_owned(),
            last_modified: at(secs),
            size: 1,
        };
        let cutoff = Some((at(100), "b".to_owned()));
        assert!(
            !past_cutoff(&object("a", 100), cutoff.as_ref()),
            "sorted before the committed key at the same second: already read"
        );
        assert!(
            !past_cutoff(&object("b", 100), cutoff.as_ref()),
            "the committed object itself is not read again"
        );
        assert!(
            past_cutoff(&object("c", 100), cutoff.as_ref()),
            "the same second, a later key: never read"
        );
        assert!(past_cutoff(&object("a", 200), cutoff.as_ref()));
        assert!(past_cutoff(&object("a", 100), None), "no cutoff, read it");
    }

    const UPLOADS: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListMultipartUploadsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
    <Bucket>my-bucket</Bucket>
    <IsTruncated>false</IsTruncated>
    <Upload>
        <Key>logs/b.json</Key>
        <UploadId>u-2</UploadId>
        <Initiator><ID>arn</ID></Initiator>
        <Initiated>2026-05-21T10:30:00.000Z</Initiated>
    </Upload>
    <Upload>
        <Key>logs/a.json</Key>
        <UploadId>u-1</UploadId>
        <Initiated>2026-05-21T10:00:00.000Z</Initiated>
    </Upload>
</ListMultipartUploadsResult>"#;

    /// The horizon is the oldest upload in progress, or when the store was
    /// asked if none is older; a refusal says the store will not list them;
    /// the listing then reads nothing at or after the horizon.
    #[tokio::test]
    async fn the_horizon_holds_the_listing_behind_the_oldest_upload_in_progress() {
        let at = |h: u32, m: u32| Utc.with_ymd_and_hms(2026, 5, 21, h, m, 0).unwrap();
        let page = parse_list_multipart_uploads(UPLOADS.as_bytes()).unwrap();
        assert_eq!(page.oldest, Some((at(10, 0), "logs/a.json".to_owned())));
        assert_eq!(page.next, None);
        let truncated = UPLOADS.replace(
            "<IsTruncated>false</IsTruncated>",
            "<IsTruncated>true</IsTruncated><NextKeyMarker>logs/b.json</NextKeyMarker><NextUploadIdMarker>u-2</NextUploadIdMarker>",
        );
        assert_eq!(
            parse_list_multipart_uploads(truncated.as_bytes())
                .unwrap()
                .next,
            Some(("logs/b.json".to_owned(), "u-2".to_owned()))
        );
        assert!(
            parse_list_multipart_uploads(
                b"<ListMultipartUploadsResult><Upload><Key>k</Key></Upload></ListMultipartUploadsResult>"
            )
            .is_err(),
            "an upload with no start cannot be held behind"
        );

        let mut held = Scripted {
            asked: Vec::new(),
            answer: |token| {
                Some(match token {
                    Some("uploads") => UPLOADS.as_bytes(),
                    _ => PAGE_ONE.as_bytes(),
                })
            },
        };
        assert_eq!(
            horizon("u", 5, at(12, 0), &mut held).await.unwrap(),
            Horizon::Held {
                at: at(10, 0),
                upload: Some("logs/a.json".to_owned())
            }
        );
        let mut idle = Scripted {
            asked: Vec::new(),
            answer: |_| Some(PAGE_TWO.as_bytes()),
        };
        assert_eq!(
            horizon("u", 5, at(9, 0), &mut idle).await.unwrap(),
            Horizon::Held {
                at: at(9, 0),
                upload: None
            },
            "no upload in progress: the bound is when the store was asked"
        );
        let mut refused = Scripted {
            asked: Vec::new(),
            answer: |_| None,
        };
        assert_eq!(
            horizon("u", 5, at(9, 0), &mut refused).await.unwrap(),
            Horizon::Unavailable
        );

        let mut pages = Scripted {
            asked: Vec::new(),
            answer: |token| {
                Some(if token.is_none() {
                    PAGE_ONE.as_bytes()
                } else {
                    PAGE_TWO.as_bytes()
                })
            },
        };
        let items: Vec<Value> = Lister::S3
            .list("u", None, Some(at(11, 30)), None, 10, &mut pages)
            .await
            .unwrap()
            .items
            .iter()
            .map(|row| serde_json::from_slice(row).unwrap())
            .collect();
        let keys: Vec<&str> = items.iter().map(|i| i["key"].as_str().unwrap()).collect();
        assert_eq!(
            keys,
            [
                "logs/2026/05/20/old.json.gz",
                "logs/2026/05/21/file 001.json.gz"
            ],
            "the object at 11:30:45 is past the horizon"
        );
    }
}
