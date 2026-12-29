// Project:   dfe-fetcher
// File:      crates/file/src/dump.rs
// Purpose:   The file dump shape: every file a glob matches, read once, streamed by chunk into rows
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The file dump shape.
//!
//! A tick lists the files the globs match, drops the ones already read, and
//! streams the rest oldest first: each file is read in chunks of
//! `chunk_bytes` (inflated first when it starts with the gzip magic, member
//! after member), framed by the decoder its extension or the spec names, and
//! every row carries `Mark::Item { key: path, position: ctime }`. The driver
//! wraps each file as its own snapshot (`begin`, rows, `end`), folds the
//! file's marks into the unit's checkpoint once its last batch is
//! acknowledged, and the next tick skips every file at or before the committed
//! marker in the listing's `(change time, path)` order. A tick with no new file
//! publishes nothing.
//!
//! The change time (`ctime`), not the modification time, is the done marker:
//! a file published by write-to-temp-then-rename keeps its old `mtime` but
//! gets a fresh `ctime` at the rename, so it is never older than a file
//! already read. A file rewritten in place gets a new `ctime` too and is read
//! again as a new snapshot. A folder renamed into place restamps none of the
//! files in it.

use std::borrow::Cow;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use chrono::{DateTime, TimeZone, Utc};
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::{FutureExt, StreamExt, TryStreamExt};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, BufReader};
use tracing::{debug, warn};

use dfe_fetcher_core::autoparse::Autoparsers;
use dfe_fetcher_core::batch::Lease;
use dfe_fetcher_core::checkpoint::CheckpointValue;
use dfe_fetcher_core::error::{Error, Result};
use dfe_fetcher_core::frame::xml::{self, XmlConfig, XmlFramer};
use dfe_fetcher_core::frame::{ArrayFramer, CsvFramer, Framer, LeasedBlock, LineFramer, framed};
use dfe_fetcher_core::{Mark, Row, RowStream};

use crate::FileSource;

/// The gzip member magic; a file starting with it is inflated whatever its name.
const GZIP_MAGIC: &[u8] = &[0x1f, 0x8b];

/// How a dump frames each file.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum DumpDecoder {
    /// By extension: `.jsonl` / `.ndjson` NDJSON, `.json` array, `.csv` CSV
    /// or `.xml` XML. A gzip file is inflated by its magic.
    #[default]
    Auto,
    /// One JSON object per line.
    Ndjson,
    /// A top-level JSON array.
    JsonArray,
    /// CSV with a header row.
    Csv,
    /// XML, one row per record as the `xml` block sets them.
    Xml,
}

impl DumpDecoder {
    /// The decoder for `path`: this one, or for `Auto` the one its extension
    /// (after a trailing `.gz`) names.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] when `Auto` cannot tell from the extension.
    pub fn for_path(self, path: &Path) -> Result<Self> {
        if self != DumpDecoder::Auto {
            return Ok(self);
        }
        let name = path.file_name().unwrap_or_default().to_string_lossy();
        let stem = name.strip_suffix(".gz").unwrap_or(&name);
        let ext = stem.rsplit_once('.').map(|(_, e)| e.to_ascii_lowercase());
        match ext.as_deref() {
            Some("jsonl" | "ndjson") => Ok(DumpDecoder::Ndjson),
            Some("json") => Ok(DumpDecoder::JsonArray),
            Some("csv") => Ok(DumpDecoder::Csv),
            Some("xml") => Ok(DumpDecoder::Xml),
            _ => Err(Error::Config(format!(
                "{}: cannot pick a decoder from the extension; set `decoder`",
                path.display()
            ))),
        }
    }

    /// The framer for this decoder, its open row bounded by `max_row_bytes`
    /// and each NDJSON line parsed by `autoparse`.
    fn framer(
        self,
        max_row_bytes: usize,
        xml: &XmlConfig,
        autoparse: &Autoparsers,
    ) -> Box<dyn Framer + Unpin> {
        match self {
            DumpDecoder::Auto | DumpDecoder::Ndjson => Box::new(
                LineFramer::new(false)
                    .bounded(max_row_bytes)
                    .autoparsed(autoparse),
            ),
            DumpDecoder::JsonArray => Box::new(ArrayFramer::default().bounded(max_row_bytes)),
            DumpDecoder::Csv => Box::new(CsvFramer::new(true).bounded(max_row_bytes)),
            DumpDecoder::Xml => Box::new(XmlFramer::new(xml, max_row_bytes)),
        }
    }
}

/// A directory dump: every file the globs match, once each.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct DumpSpec {
    /// Globs of the files to read. A symbolic link that leads to nothing or out
    /// of the directory a glob starts in is skipped, and `**` enters no linked
    /// folder. A `lost+found` at the root of a volume is skipped while it can't
    /// be read. Anything else a glob reaches and can't read fails the tick, and
    /// so does an absent folder a glob starts in. A tick reads only files
    /// changed before its listing started, by this host's clock. Move files
    /// into these folders one at a time: a folder moved in keeps its files'
    /// change times, so those older than the last file read are never read.
    /// A file that lands after the listing started is missed when it has the
    /// change time of the last file read and a path that sorts before it.
    pub paths: Vec<String>,
    /// How each file is framed.
    pub decoder: DumpDecoder,
    /// Bytes read from a file per chunk; one chunk plus the open row is what
    /// a reader holds ahead of the driver.
    pub chunk_bytes: usize,
    /// Longest one row may run before its boundary; a file with no boundary
    /// at all (a `.json` document declared `ndjson`) fails here instead of
    /// being read whole into memory.
    pub max_row_bytes: usize,
    /// How an XML file becomes rows. Read only when the decoder is `xml`,
    /// or `auto` and the file ends `.xml`.
    pub xml: XmlConfig,
}

impl Default for DumpSpec {
    fn default() -> Self {
        Self {
            paths: Vec::new(),
            decoder: DumpDecoder::Auto,
            chunk_bytes: 64 * 1024,
            max_row_bytes: 16 * 1024 * 1024,
            xml: XmlConfig::default(),
        }
    }
}

impl DumpSpec {
    /// Reject a dump with nothing to read, a glob that does not parse, or no
    /// room to read.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Config`] naming the field.
    pub fn validate(&self) -> Result<()> {
        if self.paths.iter().all(|p| p.trim().is_empty()) {
            return Err(Error::Config(
                "file dump `paths` must name at least one glob".into(),
            ));
        }
        for pattern in &self.paths {
            components(pattern)?;
        }
        if self.chunk_bytes == 0 {
            return Err(Error::Config("file dump `chunk_bytes` must be > 0".into()));
        }
        if self.max_row_bytes == 0 {
            return Err(Error::Config(
                "file dump `max_row_bytes` must be > 0".into(),
            ));
        }
        xml::validate(&self.xml)
    }
}

/// One file the globs matched, with the change time that is its done marker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Candidate {
    /// The path as the glob produced it.
    pub path: PathBuf,
    /// Inode change time (last write or rename into place).
    pub changed_at: DateTime<Utc>,
    /// The watched directory it was listed in, with every link resolved.
    watched: Arc<Path>,
}

impl Candidate {
    /// The file's `Mark::Item` key, which is also what the listing orders by
    /// and what the committed marker is compared against.
    #[must_use]
    pub fn key(&self) -> Cow<'_, str> {
        self.path.to_string_lossy()
    }
}

/// Whether a file sits past the committed marker: changed later than the
/// marker's position, or at that position under a key sorted after it.
///
/// A filesystem whose change times are coarse gives a run of files one
/// position, and then only the key orders them. A file at the marker's position
/// whose key sorts BEFORE the marker's reads as already listed, because telling
/// it from a file that tick did list needs the set of keys seen at the
/// position, which the marker does not carry.
fn past_marker(candidate: &Candidate, marker: Option<&(DateTime<Utc>, String)>) -> bool {
    match marker {
        None => true,
        Some((position, key)) => {
            (candidate.changed_at, candidate.key()) > (*position, Cow::Borrowed(key.as_str()))
        }
    }
}

/// The inode change time of `meta`, falling back to the modification time
/// where the platform has no `ctime`.
fn change_time(meta: &std::fs::Metadata) -> DateTime<Utc> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if let Some(at) = Utc
            .timestamp_opt(meta.ctime(), u32::try_from(meta.ctime_nsec()).unwrap_or(0))
            .single()
        {
            return at;
        }
    }
    meta.modified()
        .map(DateTime::<Utc>::from)
        .unwrap_or_else(|_| Utc::now())
}

/// Whether a glob component has a wildcard in it.
fn is_wild(part: &str) -> bool {
    part.contains(['*', '?', '['])
}

/// The directory `pattern` watches, with every link resolved: the path up to
/// its first wildcard component, or a plain file's own directory.
fn watched_dir(pattern: &str) -> std::io::Result<PathBuf> {
    let base = glob_base(pattern);
    let dir = if base == Path::new(pattern) {
        base.parent().unwrap_or(&base)
    } else {
        &base
    };
    if dir.as_os_str().is_empty() {
        Path::new(".").canonicalize()
    } else {
        dir.canonicalize()
    }
}

/// The entries of one folder.
type Entries = Vec<std::fs::DirEntry>;

/// What a walk comes to.
enum Found {
    /// A path the whole pattern matches.
    Match(PathBuf),
    /// A path the walk could not look into.
    Unread(PathBuf, std::io::Error),
    /// A link to a folder, which the `**` that started in `searched` did not
    /// enter.
    LinkedFolder { link: PathBuf, searched: PathBuf },
}

/// The folder `fsck` keeps at the root of an ext4 volume, which only root can
/// enter.
const LOST_AND_FOUND: &str = "lost+found";

/// `at` as a path to open: an empty one is the working directory.
fn or_here(at: &Path) -> &Path {
    if at.as_os_str().is_empty() {
        Path::new(".")
    } else {
        at
    }
}

/// Whether the folder `at` is the root of a mounted volume.
fn is_volume_root(at: &Path) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let at = or_here(at);
        let (Ok(here), Ok(up)) = (std::fs::metadata(at), std::fs::metadata(at.join(".."))) else {
            return false;
        };
        here.dev() != up.dev() || here.ino() == up.ino()
    }
    #[cfg(not(unix))]
    {
        let _ = at;
        false
    }
}

/// A walk of the paths one pattern matches, each handed to `visit` as it is
/// found. The glob crate's own walk says nothing of a folder it can't enter to
/// look for a plain name, and follows a loop of links.
struct Walk<'a> {
    visit: &'a mut dyn FnMut(Found) -> Result<()>,
    /// [`is_volume_root`], but for a test, which can't mount a volume.
    volume_root: fn(&Path) -> bool,
}

impl Walk<'_> {
    /// Visit each path under `at` that `parts` match.
    fn walk(&mut self, at: &Path, parts: &[glob::Pattern]) -> Result<()> {
        let Some((part, rest)) = parts.split_first() else {
            return (self.visit)(Found::Match(at.to_owned()));
        };
        if !is_wild(part.as_str()) {
            return self.walk(&at.join(part.as_str()), rest);
        }
        if part.as_str() == "**" {
            // On its own it matches folders alone.
            return if rest.is_empty() {
                Ok(())
            } else {
                self.descend(at, at, rest)
            };
        }
        let mut below = Vec::new();
        for entry in self.entries(at)? {
            let name = entry.file_name();
            if !part.matches(&name.to_string_lossy()) {
                continue;
            }
            let path = at.join(name);
            if rest.is_empty() {
                (self.visit)(Found::Match(path))?;
            } else if !entry.file_type().is_ok_and(|kind| kind.is_file()) {
                below.push(path);
            }
        }
        for path in below {
            if !self.is_lost_and_found(at, &path) {
                self.walk(&path, rest)?;
            }
        }
        Ok(())
    }

    /// Visit each path `rest` matches in `at` and in every folder under it.
    ///
    /// A linked folder is not entered. One inside `searched` is read where it
    /// really is, and links that lead to each other would never end.
    fn descend(&mut self, searched: &Path, at: &Path, rest: &[glob::Pattern]) -> Result<()> {
        self.walk(at, rest)?;
        let mut below = Vec::new();
        for entry in self.entries(at)? {
            let path = at.join(entry.file_name());
            match entry.file_type() {
                Ok(kind) if kind.is_dir() => below.push(path),
                Ok(kind) if kind.is_symlink() && path.is_dir() => {
                    let searched = or_here(searched).to_owned();
                    (self.visit)(Found::LinkedFolder {
                        link: path,
                        searched,
                    })?;
                }
                Ok(_) => {}
                Err(e) => (self.visit)(Found::Unread(path, e))?,
            }
        }
        for path in below {
            if !self.is_lost_and_found(at, &path) {
                self.descend(searched, &path, rest)?;
            }
        }
        Ok(())
    }

    /// The entries of the folder `at`, none when it can't be read, which is
    /// visited.
    fn entries(&mut self, at: &Path) -> Result<Entries> {
        let at = or_here(at);
        match std::fs::read_dir(at).and_then(Iterator::collect) {
            Ok(entries) => Ok(entries),
            Err(e) => {
                (self.visit)(Found::Unread(at.to_owned(), e))?;
                Ok(Entries::new())
            }
        }
    }

    /// Whether `path` is the [`LOST_AND_FOUND`] of a volume mounted at `at`,
    /// and this process may not read it.
    fn is_lost_and_found(&self, at: &Path, path: &Path) -> bool {
        path.file_name().is_some_and(|name| name == LOST_AND_FOUND)
            && path.symlink_metadata().is_ok_and(|meta| meta.is_dir())
            && std::fs::read_dir(path)
                .is_err_and(|e| e.kind() == std::io::ErrorKind::PermissionDenied)
            && (self.volume_root)(at)
    }
}

/// The folder a pattern starts from and its components after that.
fn components(pattern: &str) -> Result<(PathBuf, Vec<glob::Pattern>)> {
    let bad = |e| Error::Config(format!("file dump glob `{pattern}`: {e}"));
    let mut at = PathBuf::new();
    let mut parts: Vec<glob::Pattern> = Vec::new();
    for part in Path::new(pattern).components() {
        match part {
            Component::Prefix(_) | Component::RootDir => at.push(part),
            _ => parts.push(glob::Pattern::new(&part.as_os_str().to_string_lossy()).map_err(bad)?),
        }
    }
    // A second `**` in a row matches nothing the first does not.
    parts.dedup_by(|a, b| a.as_str() == "**" && b.as_str() == "**");
    Ok((at, parts))
}

/// Links followed on one path before it counts as a loop, as Linux has it.
const MAX_LINKS: usize = 40;

/// Where `path` leads, by the links that can be read and the names past them.
/// `None` for a loop.
///
/// # Errors
///
/// The path is empty, or relative to a working directory that can't be read.
fn leads_to(path: &Path) -> std::io::Result<Option<PathBuf>> {
    let mut real = PathBuf::new();
    let mut ahead: Vec<PathBuf> = vec![std::path::absolute(path)?];
    let mut links = 0;
    while let Some(next) = ahead.pop() {
        let mut parts = next.components();
        let Some(part) = parts.next() else { continue };
        ahead.push(parts.as_path().to_owned());
        match part {
            Component::CurDir => {}
            Component::ParentDir => {
                real.pop();
            }
            Component::Prefix(_) | Component::RootDir => real.push(part),
            Component::Normal(name) => {
                real.push(name);
                if let Ok(target) = real.read_link() {
                    links += 1;
                    if links > MAX_LINKS {
                        return Ok(None);
                    }
                    real.pop();
                    ahead.push(target);
                }
            }
        }
    }
    Ok(Some(real))
}

/// Whether nothing is at `path`, by the `error` reading it gave.
fn is_absent(path: &Path, error: &std::io::Error) -> bool {
    use std::io::ErrorKind::{NotADirectory, NotFound};
    matches!(error.kind(), NotFound | NotADirectory)
        || leads_to(path).is_ok_and(|real| real.is_none())
}

/// Where `path` leads with every link resolved, or `None` when that is out of
/// `watched`.
fn inside(path: &Path, watched: &Path) -> std::io::Result<Option<PathBuf>> {
    let real = path.canonicalize()?;
    Ok(real.starts_with(watched).then_some(real))
}

/// Whether two readings are of one file. A platform with no inode number to
/// compare answers yes.
fn same_file(a: &std::fs::Metadata, b: &std::fs::Metadata) -> bool {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        (a.dev(), a.ino()) == (b.dev(), b.ino())
    }
    #[cfg(not(unix))]
    {
        let _ = (a, b);
        true
    }
}

/// The links a listing passed over for one reason: how many, and the first.
#[derive(Default)]
struct PassedOver {
    skipped: usize,
    first: Option<(PathBuf, String)>,
}

impl PassedOver {
    fn add(&mut self, link: PathBuf, why: impl std::fmt::Display) {
        self.skipped += 1;
        self.first.get_or_insert_with(|| (link, why.to_string()));
    }

    fn warn(&self, pattern: &str) {
        if let Some((first, why)) = &self.first {
            warn!(
                pattern,
                skipped = self.skipped,
                first = %first.display(),
                "file dump: a symbolic link {why}"
            );
        }
    }
}

/// What the log says of a link the watched directory does not hold.
const LEADS_OUT: &str = "leads out of the watched directory and is not read";

/// One pattern's files past the marker, taken as the walk finds them so what is
/// already read is never held.
struct Listing<'a> {
    watched: Arc<Path>,
    marker: Option<&'a (DateTime<Utc>, String)>,
    horizon: DateTime<Utc>,
    found: &'a mut Vec<Candidate>,
    outside: PassedOver,
    unread: PassedOver,
    not_entered: PassedOver,
}

impl Listing<'_> {
    fn take(&mut self, found: Found) -> Result<()> {
        match found {
            Found::Match(path) => self.take_match(path),
            Found::Unread(path, e) => self.pass_over(path, &e),
            Found::LinkedFolder { link, searched } => {
                self.take_linked_folder(link, &searched);
                Ok(())
            }
        }
    }

    fn take_match(&mut self, path: PathBuf) -> Result<()> {
        let meta = match std::fs::metadata(&path) {
            Ok(meta) if meta.is_file() => meta,
            Ok(_) => return Ok(()),
            Err(e) => return self.pass_over(path, &e),
        };
        let candidate = Candidate {
            changed_at: change_time(&meta),
            path,
            watched: Arc::clone(&self.watched),
        };
        // A later file in the walk could carry the marker past one that lands behind it.
        if candidate.changed_at >= self.horizon || !past_marker(&candidate, self.marker) {
            return Ok(());
        }
        // A link planted in the directory must not name a file outside it.
        match inside(&candidate.path, &self.watched) {
            Ok(Some(_)) => self.found.push(candidate),
            Ok(None) => self.outside.add(candidate.path, LEADS_OUT),
            Err(e) => return self.pass_over(candidate.path, &e),
        }
        Ok(())
    }

    /// Say which linked folder holds files the walk reads nowhere else.
    fn take_linked_folder(&mut self, link: PathBuf, searched: &Path) {
        let (Ok(real), Ok(searched)) = (link.canonicalize(), searched.canonicalize()) else {
            return;
        };
        if !real.starts_with(&self.watched) {
            self.outside.add(link, LEADS_OUT);
        } else if !real.starts_with(searched) {
            self.not_entered.add(
                link,
                "leads to a folder `**` does not enter, so give that folder its own entry in `paths`",
            );
        }
    }

    /// Pass over a link to nothing or out of the directory. Any other failure
    /// ends the listing: the files past it would carry the marker over one that
    /// was not read.
    fn pass_over(&mut self, path: PathBuf, e: &std::io::Error) -> Result<()> {
        let elsewhere = leads_to(&path)
            .is_ok_and(|real| real.is_some_and(|real| !real.starts_with(&self.watched)));
        if !is_absent(&path, e) && !elsewhere {
            let at = path.display();
            return Err(Error::Source(format!("file dump: cannot read {at}: {e}")));
        }
        if path.is_symlink() {
            self.unread.add(
                path,
                format_args!("cannot be followed and is not read: {e}"),
            );
        }
        Ok(())
    }
}

/// The files `patterns` match in `(change time, key)` order, without the ones
/// at or before `marker` in that same order and the ones changed once the walk
/// had started.
///
/// The ordering and the exclusion read the one key [`Candidate::key`] defines,
/// so the marker folded from a tick is the last file that tick listed. A link
/// to nothing, to itself or out of the watched directory is skipped, and `**`
/// enters no linked folder.
///
/// # Errors
///
/// Returns [`Error::Config`] for a glob that does not parse and
/// [`Error::Source`] for a folder a glob starts in that is absent, and for a
/// file, link or folder of the watched directory that is there and cannot be
/// read.
pub fn list(
    patterns: &[String],
    marker: Option<&(DateTime<Utc>, String)>,
) -> Result<Vec<Candidate>> {
    list_by(patterns, marker, is_volume_root, &mut |_| {})
}

fn list_by(
    patterns: &[String],
    marker: Option<&(DateTime<Utc>, String)>,
    volume_root: fn(&Path) -> bool,
    matched: &mut dyn FnMut(&Path),
) -> Result<Vec<Candidate>> {
    let horizon = Utc::now();
    let mut found = Vec::new();
    for pattern in patterns {
        let watched: Arc<Path> = match watched_dir(pattern) {
            Ok(watched) => watched.into(),
            // Skipping an absent folder would move the marker past the files it brings.
            Err(e) => {
                return Err(Error::Source(format!(
                    "file dump: cannot read the directory of `{pattern}`: {e}"
                )));
            }
        };
        let mut listing = Listing {
            watched,
            marker,
            horizon,
            found: &mut found,
            outside: PassedOver::default(),
            unread: PassedOver::default(),
            not_entered: PassedOver::default(),
        };
        let (at, parts) = components(pattern)?;
        Walk {
            visit: &mut |found| {
                if let Found::Match(path) = &found {
                    matched(path);
                }
                listing.take(found)
            },
            volume_root,
        }
        .walk(&at, &parts)?;
        for passed_over in [&listing.outside, &listing.unread, &listing.not_entered] {
            passed_over.warn(pattern);
        }
    }
    found.sort_by(|a, b| (a.changed_at, a.key()).cmp(&(b.changed_at, b.key())));
    found.dedup_by(|a, b| a.path == b.path);
    Ok(found)
}

/// The bytes of one open file, inflated when it is gzip.
type Reader = Box<dyn AsyncRead + Send + Unpin>;

/// Open `candidate` for reading, inflating it when it starts with the gzip
/// magic. `None` when its path has come to lead out of the watched directory
/// since the listing.
///
/// The check reads the file already open, because one made on the path before
/// opening it can be raced. A named pipe with no writer opens at once here and
/// is then refused.
async fn open(candidate: &Candidate) -> Result<Option<Reader>> {
    let path = &candidate.path;
    let failed = |e: std::io::Error| {
        Error::Source(format!("file dump: cannot open {}: {e}", path.display()))
    };
    let mut options = tokio::fs::OpenOptions::new();
    #[cfg(unix)]
    options.custom_flags(libc::O_NONBLOCK);
    let file = options.read(true).open(path).await.map_err(failed)?;
    let opened = file.metadata().await.map_err(failed)?;
    let (at, watched) = (path.clone(), Arc::clone(&candidate.watched));
    let named = tokio::task::spawn_blocking(move || {
        inside(&at, &watched)?
            .map(std::fs::symlink_metadata)
            .transpose()
    })
    .await
    .map_err(|e| Error::Source(format!("file dump: open task failed: {e}")))?
    .map_err(failed)?;
    match named {
        Some(named) if opened.is_file() && same_file(&opened, &named) => {}
        Some(_) => {
            return Err(Error::Source(format!(
                "file dump: {} was replaced as it was opened, so it is read next tick",
                path.display()
            )));
        }
        None => {
            warn!(
                path = %path.display(),
                "file dump: a file has become a link out of the watched directory and is not read"
            );
            return Ok(None);
        }
    }
    let mut reader = BufReader::new(file);
    let head = reader
        .fill_buf()
        .await
        .map_err(|e| Error::Source(format!("file dump: cannot read {}: {e}", path.display())))?;
    if head.starts_with(GZIP_MAGIC) {
        Ok(Some(Box::new(dfe_fetcher_core::frame::gunzip_reader(
            reader,
        ))))
    } else {
        Ok(Some(Box::new(reader)))
    }
}

/// The bytes of one open file as leased chunks of at most `chunk_bytes`.
fn chunks(
    reader: Reader,
    path: PathBuf,
    chunk_bytes: usize,
    lease: Arc<dyn Lease>,
) -> BoxStream<'static, Result<LeasedBlock>> {
    futures::stream::unfold(
        (reader, path, lease, false),
        move |(mut reader, path, lease, done)| async move {
            if done {
                return None;
            }
            let mut buf = BytesMut::with_capacity(chunk_bytes);
            let read = match reader.read_buf(&mut buf).await {
                Ok(n) => n,
                Err(e) => {
                    let problem = Error::Decode(format!("{}: {e}", path.display()));
                    return Some((Err(problem), (reader, path, lease, true)));
                }
            };
            if read == 0 {
                return None;
            }
            let block = LeasedBlock::new(buf.freeze(), Arc::clone(&lease));
            Some((Ok(block), (reader, path, lease, false)))
        },
    )
    .boxed()
}

/// The rows of one file, each marked with the file's path and change time;
/// every failure inside the file, before its first row or after, names the
/// file as its item so the driver knows which snapshot it belongs to.
fn file_rows(
    candidate: Candidate,
    decoder: DumpDecoder,
    chunk_bytes: usize,
    max_row_bytes: usize,
    xml: &XmlConfig,
    lease: Arc<dyn Lease>,
    autoparse: &Autoparsers,
) -> RowStream<'static> {
    let key: Box<str> = candidate.key().into();
    let framer = match decoder.for_path(&candidate.path) {
        Ok(d) => d.framer(max_row_bytes, xml, autoparse),
        Err(e) => {
            let e = e.in_item(&key);
            return futures::stream::once(async move { Err(e) }).boxed();
        }
    };
    let position = candidate.changed_at;
    let shown = candidate.path.display().to_string();
    debug!(path = %shown, "file dump: reading");
    let read = async move {
        Ok::<_, Error>(match open(&candidate).await? {
            Some(reader) => {
                framed(chunks(reader, candidate.path, chunk_bytes, lease), framer).boxed()
            }
            None => futures::stream::empty().boxed(),
        })
    };
    futures::stream::once(read)
        .try_flatten()
        .map(move |row| {
            let payload: Bytes = row.map_err(|e| {
                match e {
                    Error::Decode(text) if !text.starts_with(&shown) => {
                        Error::Decode(format!("{shown}: {text}"))
                    }
                    Error::SoapFault(text) => Error::SoapFault(format!("{shown}: {text}")),
                    other => other,
                }
                .in_item(&key)
            })?;
            Ok(Row {
                payload,
                mark: Some(Mark::Item {
                    key: key.clone(),
                    position,
                }),
            })
        })
        .boxed()
}

/// One dump unit: its globs, decoder and chunk size.
pub struct FileDump {
    spec: DumpSpec,
    lease: Arc<dyn Lease>,
    unit: Arc<str>,
    autoparse: Autoparsers,
}

impl std::fmt::Debug for FileDump {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FileDump")
            .field("unit", &self.unit)
            .field("spec", &self.spec)
            .finish_non_exhaustive()
    }
}

impl FileDump {
    /// A dump over `spec`, leasing every chunk it holds on `lease`.
    #[must_use]
    pub fn new(unit: &str, spec: DumpSpec, lease: Arc<dyn Lease>) -> Self {
        Self {
            spec,
            lease,
            unit: Arc::from(unit),
            autoparse: Autoparsers::default(),
        }
    }

    /// Parse each NDJSON line with `autoparse`.
    #[must_use]
    pub fn autoparsed(mut self, autoparse: &Autoparsers) -> Self {
        self.autoparse = autoparse.clone();
        self
    }

    /// The committed marker, change time and key both, if the checkpoint is a
    /// file dump's.
    fn marker(checkpoint: Option<&CheckpointValue>) -> Result<Option<(DateTime<Utc>, String)>> {
        match checkpoint {
            None => Ok(None),
            Some(CheckpointValue::Item { position, key }) => Ok(Some((*position, key.clone()))),
            Some(other) => Err(Error::Cursor(format!(
                "file dump has a {} checkpoint where a file marker was expected",
                match other {
                    CheckpointValue::Keyset(_) => "keyset",
                    CheckpointValue::Lines(_) => "file tail",
                    CheckpointValue::Item { .. } => "file marker",
                }
            ))),
        }
    }
}

impl FileSource for FileDump {
    /// SHORTCUT: files are read one at a time per unit, in change-time order,
    /// and units of an instance run sequentially in the driver. Lift (read
    /// files concurrently with `buffer_unordered(n)`) when a unit's file
    /// count x per-file read time exceeds its interval; row order inside one
    /// snapshot is not a contract, so nothing else changes.
    fn rows<'a>(&'a self, checkpoint: Option<&'a CheckpointValue>) -> RowStream<'a> {
        let marker = match Self::marker(checkpoint) {
            Ok(marker) => marker,
            Err(e) => return futures::stream::once(async move { Err(e) }).boxed(),
        };
        // The glob walk and its stats block, so they run on the blocking pool.
        let patterns = self.spec.paths.clone();
        let listed = async move {
            tokio::task::spawn_blocking(move || list(&patterns, marker.as_ref()))
                .await
                .map_err(|e| Error::Source(format!("file dump: listing task failed: {e}")))?
        };
        let unit = Arc::clone(&self.unit);
        let decoder = self.spec.decoder;
        let chunk_bytes = self.spec.chunk_bytes;
        let max_row_bytes = self.spec.max_row_bytes;
        let xml = self.spec.xml.clone();
        let lease = Arc::clone(&self.lease);
        let autoparse = self.autoparse.clone();
        futures::stream::once(listed)
            .flat_map(move |listing| match listing {
                Ok(files) => {
                    debug!(unit = %unit, files = files.len(), "file dump: tick");
                    let lease = Arc::clone(&lease);
                    let xml = xml.clone();
                    let autoparse = autoparse.clone();
                    futures::stream::iter(files)
                        .flat_map(move |candidate| {
                            file_rows(
                                candidate,
                                decoder,
                                chunk_bytes,
                                max_row_bytes,
                                &xml,
                                Arc::clone(&lease),
                                &autoparse,
                            )
                        })
                        .boxed()
                }
                Err(e) => futures::stream::once(async move { Err(e) }).boxed(),
            })
            .boxed()
    }

    fn probe(&self) -> BoxFuture<'_, Result<()>> {
        async move {
            for pattern in &self.spec.paths {
                let base = glob_base(pattern);
                let is_dir = tokio::fs::metadata(&base).await.is_ok_and(|m| m.is_dir());
                if !is_dir {
                    warn!(unit = %self.unit, pattern, base = %base.display(), "file dump: base directory absent");
                    return Err(Error::Source(format!(
                        "file dump: base directory of `{pattern}` does not exist"
                    )));
                }
            }
            Ok(())
        }
        .boxed()
    }
}

/// The literal directory prefix of a glob: everything before the first
/// component that carries a wildcard.
#[must_use]
pub fn glob_base(pattern: &str) -> PathBuf {
    let mut base = PathBuf::new();
    for component in Path::new(pattern).components() {
        let text = component.as_os_str().to_string_lossy();
        if is_wild(&text) {
            break;
        }
        base.push(component);
    }
    if base.is_empty() {
        base.push(".");
    }
    base
}

#[cfg(test)]
mod tests {
    use super::*;
    use dfe_fetcher_core::batch::NoLease;
    use std::io::Write as _;

    fn no_lease() -> Arc<dyn Lease> {
        Arc::new(NoLease)
    }

    fn gz(data: &[u8]) -> Vec<u8> {
        let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        enc.write_all(data).unwrap();
        enc.finish().unwrap()
    }

    async fn collect(dump: &FileDump, cp: Option<&CheckpointValue>) -> Result<Vec<Row>> {
        dump.rows(cp).try_collect().await
    }

    /// The glob walk and the stats are blocking filesystem calls, so they
    /// run when the stream is first polled, on the blocking pool, never in
    /// the call that builds the stream on a runtime worker: a file landing
    /// between the two is still listed.
    #[tokio::test]
    async fn files_are_listed_when_the_stream_is_polled() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join("a.jsonl"), "{\"id\":\"a\"}\n").unwrap();
        let dump = FileDump::new(
            "u",
            DumpSpec {
                paths: vec![format!("{}/*.jsonl", dir.path().display())],
                ..DumpSpec::default()
            },
            no_lease(),
        );
        let rows = dump.rows(None);
        std::fs::write(dir.path().join("b.jsonl"), "{\"id\":\"b\"}\n").unwrap();
        let rows: Vec<Row> = rows.try_collect().await.unwrap();
        assert_eq!(rows.len(), 2, "both files, listed at the first poll");
    }

    #[test]
    fn a_dump_needs_a_parseable_glob_and_a_chunk_size() {
        assert!(DumpSpec::default().validate().is_err());
        let spec: DumpSpec = serde_json::from_str(r#"{"paths": ["/data/*.jsonl.gz"]}"#).unwrap();
        spec.validate().unwrap();
        assert_eq!(spec.decoder, DumpDecoder::Auto);
        assert_eq!(spec.chunk_bytes, 64 * 1024);
        assert_eq!(spec.max_row_bytes, 16 * 1024 * 1024);
        let zero: DumpSpec = serde_json::from_str(r#"{"paths": ["x"], "chunk_bytes": 0}"#).unwrap();
        assert!(zero.validate().is_err());
        let unbounded: DumpSpec =
            serde_json::from_str(r#"{"paths": ["x"], "max_row_bytes": 0}"#).unwrap();
        assert!(unbounded.validate().is_err());
        for refused in ["/data/[.jsonl", "/data/[a/b]/*.jsonl"] {
            let bad = DumpSpec {
                paths: vec!["/data/*.jsonl".to_owned(), refused.to_owned()],
                ..DumpSpec::default()
            };
            let error = bad.validate().unwrap_err().to_string();
            assert!(error.contains(refused), "{error}");
        }
        assert!(
            serde_json::from_str::<DumpSpec>(r#"{"path": "x"}"#).is_err(),
            "unknown key"
        );
        let shallow: DumpSpec =
            serde_json::from_str(r#"{"paths": ["x"], "xml": {"limits": {"max_depth": 0}}}"#)
                .unwrap();
        assert!(
            shallow
                .validate()
                .unwrap_err()
                .to_string()
                .contains("max_depth")
        );
        assert!(
            serde_json::from_str::<DumpSpec>(r#"{"paths": ["x"], "xml": {"record": "feed"}}"#)
                .is_err(),
            "a record path starts with `/`"
        );
    }

    #[test]
    fn auto_picks_the_decoder_from_the_extension_under_a_gz_suffix() {
        let auto = DumpDecoder::Auto;
        assert_eq!(
            auto.for_path(Path::new("a.jsonl")).unwrap(),
            DumpDecoder::Ndjson
        );
        assert_eq!(
            auto.for_path(Path::new("a.NDJSON.gz")).unwrap(),
            DumpDecoder::Ndjson
        );
        assert_eq!(
            auto.for_path(Path::new("a.json.gz")).unwrap(),
            DumpDecoder::JsonArray
        );
        assert_eq!(auto.for_path(Path::new("a.csv")).unwrap(), DumpDecoder::Csv);
        assert_eq!(
            auto.for_path(Path::new("a.XML.gz")).unwrap(),
            DumpDecoder::Xml
        );
        assert!(auto.for_path(Path::new("a.txt")).is_err());
        assert!(auto.for_path(Path::new("noext")).is_err());
        assert_eq!(
            DumpDecoder::Csv.for_path(Path::new("a.json")).unwrap(),
            DumpDecoder::Csv,
            "an explicit decoder wins"
        );
    }

    #[test]
    fn the_glob_base_is_the_literal_prefix() {
        assert_eq!(
            glob_base("/data/exports/**/*.jsonl"),
            Path::new("/data/exports")
        );
        assert_eq!(
            glob_base("/data/exports/a.jsonl"),
            Path::new("/data/exports/a.jsonl")
        );
        assert_eq!(glob_base("*.csv"), Path::new("."));
    }

    #[tokio::test]
    async fn every_format_and_gzip_variant_frames_one_row_per_record() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join("a.jsonl"), "{\"id\":1}\n{\"id\":2}\n").unwrap();
        std::fs::write(dir.path().join("b.json"), "[{\"id\":3},\n {\"id\":4}]").unwrap();
        std::fs::write(dir.path().join("c.csv"), "id,name\n5,\"x\ny\"\n6,z\n").unwrap();
        let mut two_members = gz(b"{\"id\":7}\n");
        two_members.extend(gz(b"{\"id\":8}\n"));
        std::fs::write(dir.path().join("d.jsonl.gz"), two_members).unwrap();
        std::fs::write(dir.path().join("e.json.gz"), gz(b"[{\"id\":9}]")).unwrap();
        std::fs::create_dir(dir.path().join("sub")).unwrap();
        std::fs::write(dir.path().join("sub").join("f.csv.gz"), gz(b"id\n10\n")).unwrap();
        std::fs::write(dir.path().join("ignored.txt"), "nope").unwrap();

        let spec = DumpSpec {
            paths: vec![
                format!("{}/*.jsonl*", dir.path().display()),
                format!("{}/*.json*", dir.path().display()),
                format!("{}/**/*.csv*", dir.path().display()),
            ],
            decoder: DumpDecoder::Auto,
            chunk_bytes: 7,
            ..DumpSpec::default()
        };
        let dump = FileDump::new("u", spec, no_lease());
        let rows = collect(&dump, None).await.unwrap();
        let mut ids: Vec<i64> = rows
            .iter()
            .map(|r| {
                let v: serde_json::Value = serde_json::from_slice(&r.payload).unwrap();
                match &v["id"] {
                    serde_json::Value::Number(n) => n.as_i64().unwrap(),
                    serde_json::Value::String(s) => s.parse().unwrap(),
                    other => panic!("{other}"),
                }
            })
            .collect();
        ids.sort_unstable();
        assert_eq!(ids, [1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
        let csv_row: serde_json::Value = serde_json::from_slice(
            &rows
                .iter()
                .find(|r| r.payload.starts_with(b"{\"id\":\"5\""))
                .unwrap()
                .payload,
        )
        .unwrap();
        assert_eq!(csv_row["name"], "x\ny");
        for row in &rows {
            match &row.mark {
                Some(Mark::Item { key, .. }) => {
                    assert!(key.starts_with(dir.path().to_str().unwrap()));
                }
                other => panic!("every row carries its file marker, got {other:?}"),
            }
        }
    }

    /// XML files frame into one row per record, a gzipped one inflates first,
    /// and a Fault, a DOCTYPE, a deep nest or a truncated file fails as that
    /// file with its own reason. Chunks of 7 bytes cut every tag open.
    #[tokio::test]
    async fn xml_files_frame_into_records_and_a_bad_file_fails_as_that_file() {
        let dir = tempfile::TempDir::new().unwrap();
        let feed = br#"<feed><entry id="1"/><entry id="2"/></feed>"#;
        let fault = br#"<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/"><soap:Body><soap:Fault><faultcode>soap:Server</faultcode><faultstring>down</faultstring></soap:Fault></soap:Body></soap:Envelope>"#;
        let laughs = br#"<!DOCTYPE l [<!ENTITY a "aaaa"><!ENTITY b "&a;&a;&a;&a;">]><l>&b;</l>"#;
        let deep = format!("{}{}", "<a>".repeat(200), "</a>".repeat(200));
        let cases: Vec<(&str, Vec<u8>, std::result::Result<usize, &str>)> = vec![
            ("feed.xml", feed.to_vec(), Ok(2)),
            ("zipped.xml.gz", gz(feed), Ok(2)),
            ("other.dat", feed.to_vec(), Ok(2)),
            ("fault.xml", fault.to_vec(), Err("soap fault")),
            ("laughs.xml", laughs.to_vec(), Err("DOCTYPE")),
            ("deep.xml", deep.into_bytes(), Err("nest deeper than 64")),
            ("cut.xml", feed[..21].to_vec(), Err("ends inside")),
            (
                "cut_in_a_tag.xml",
                feed[..30].to_vec(),
                Err("tag not closed"),
            ),
            ("empty.xml", Vec::new(), Err("no element")),
        ];
        let mut bad = Vec::new();
        for (name, body, want) in cases {
            std::fs::write(dir.path().join(name), body).unwrap();
            let dump = FileDump::new(
                "u",
                DumpSpec {
                    paths: vec![format!("{}/{name}", dir.path().display())],
                    decoder: DumpDecoder::Xml,
                    chunk_bytes: 7,
                    ..DumpSpec::default()
                },
                no_lease(),
            );
            match (collect(&dump, None).await, want) {
                (Ok(rows), Ok(n)) if rows.len() == n => {}
                (Err(Error::Item { key, source }), Err(needle))
                    if key.ends_with(name) && source.to_string().contains(needle) => {}
                (got, want) => bad.push(format!("{name}: got {got:?}, want {want:?}")),
            }
        }
        assert!(bad.is_empty(), "{bad:#?}");

        let fault_error = FileDump::new(
            "u",
            DumpSpec {
                paths: vec![format!("{}/fault.xml", dir.path().display())],
                ..DumpSpec::default()
            },
            no_lease(),
        );
        let err = collect(&fault_error, None).await.unwrap_err();
        assert_eq!(err.api_error_code(), "soap_fault", "{err:?}");
        assert!(err.to_string().contains("fault.xml"), "{err}");
    }

    /// Block until the clock's second advances.
    ///
    /// A file sharing the committed marker's change time under a key that sorts
    /// before the marker's is skipped (see [`past_marker`]), so a test needing
    /// such a file read crosses a second boundary rather than sleeping a fixed
    /// span and hoping it straddled one.
    async fn wait_for_the_next_second() {
        let second = || {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("the clock is after the epoch")
                .as_secs()
        };
        let start = second();
        while second() == start {
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    #[tokio::test]
    async fn a_committed_marker_skips_files_changed_at_or_before_it_and_reads_the_rest() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join("old.jsonl"), "{\"id\":1}\n").unwrap();
        let spec = DumpSpec {
            paths: vec![format!("{}/*.jsonl", dir.path().display())],
            ..DumpSpec::default()
        };
        let dump = FileDump::new("u", spec, no_lease());
        let first = collect(&dump, None).await.unwrap();
        assert_eq!(first.len(), 1);
        let Some(Mark::Item { key, position }) = first[0].mark.clone() else {
            panic!("marker");
        };
        let committed = CheckpointValue::Item {
            key: key.into_string(),
            position,
        };
        assert!(
            collect(&dump, Some(&committed)).await.unwrap().is_empty(),
            "the file is never re-read"
        );

        // A file published after the commit, even with an older mtime
        // (write-to-temp then rename keeps the temp file's mtime).
        wait_for_the_next_second().await;
        let tmp = dir.path().join("new.tmp");
        std::fs::write(&tmp, "{\"id\":2}\n").unwrap();
        let old = std::time::SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000);
        std::fs::File::open(&tmp)
            .unwrap()
            .set_modified(old)
            .unwrap();
        std::fs::rename(&tmp, dir.path().join("new.jsonl")).unwrap();
        let second = collect(&dump, Some(&committed)).await.unwrap();
        assert_eq!(second.len(), 1, "the renamed-in file is new by ctime");
        assert_eq!(&second[0].payload[..], b"{\"id\":2}");
    }

    /// A symlink is read when what it points at is in the watched directory,
    /// and skipped when it is not. The watched directory can be a link itself.
    #[cfg(unix)]
    #[test]
    fn a_symlink_is_followed_only_inside_the_watched_directory() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::TempDir::new().unwrap();
        let (watched, outside) = (dir.path().join("watched"), dir.path().join("outside"));
        for at in [&watched, &outside, &watched.join("sub")] {
            std::fs::create_dir_all(at).unwrap();
        }
        std::fs::write(outside.join("secret.json"), "[]").unwrap();
        std::fs::write(watched.join("sub/real.json"), "[]").unwrap();
        symlink(outside.join("secret.json"), watched.join("out.json")).unwrap();
        symlink("sub/real.json", watched.join("in.json")).unwrap();
        symlink(&outside, watched.join("dir")).unwrap();
        symlink(&watched, dir.path().join("link")).unwrap();

        for (pattern, names) in [
            ("watched/*.json", &["in.json"][..]),
            ("watched/*/*.json", &["real.json"]),
            ("link/*.json", &["in.json"]),
            ("watched/out.json", &[]),
            ("watched/in.json", &["in.json"]),
        ] {
            let listed = list(&[dir.path().join(pattern).display().to_string()], None).unwrap();
            let found: Vec<_> = listed
                .iter()
                .map(|c| c.path.file_name().unwrap().to_str().unwrap())
                .collect();
            assert_eq!(found, names, "{pattern}");
        }
    }

    /// Whether this user reads what its mode forbids, as root does.
    #[cfg(unix)]
    fn ignores_modes() -> bool {
        let dir = tempfile::TempDir::new().unwrap();
        let shut = dir.path().join("shut");
        std::fs::create_dir(&shut).unwrap();
        set_mode(&shut, 0o000);
        let ignores = std::fs::read_dir(&shut).is_ok();
        set_mode(&shut, 0o755);
        if ignores {
            eprintln!("skipping: this user reads a folder its mode forbids (root)");
        }
        ignores
    }

    #[cfg(unix)]
    fn set_mode(path: &Path, mode: u32) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    /// A link to nothing, to itself or out of the watched directory is passed
    /// over, whether or not what it names can be reached, and the files beside
    /// it are read.
    #[cfg(unix)]
    #[test]
    fn a_link_that_leads_nowhere_or_outside_does_not_fail_the_listing() {
        use std::os::unix::fs::symlink;

        for (case, target) in [
            ("dangling", "gone.json"),
            ("looping", "bad.json"),
            ("out of reach outside", "../locked/secret.json"),
            ("outside through a link", "door/secret.json"),
        ] {
            let dir = tempfile::TempDir::new().unwrap();
            let (watched, locked) = (dir.path().join("watched"), dir.path().join("locked"));
            std::fs::create_dir(&watched).unwrap();
            std::fs::create_dir(&locked).unwrap();
            std::fs::write(locked.join("secret.json"), "[]").unwrap();
            std::fs::write(watched.join("good.json"), "[]").unwrap();
            symlink(&locked, watched.join("door")).unwrap();
            symlink(target, watched.join("bad.json")).unwrap();
            set_mode(&locked, 0o000);
            let listed = list(&[format!("{}/*.json", watched.display())], None);
            set_mode(&locked, 0o755);
            let listed = listed.unwrap_or_else(|e| panic!("{case}: {e}"));
            assert_eq!(listed.len(), 1, "{case}");
            assert!(listed[0].path.ends_with("good.json"), "{case}");
        }
    }

    /// A file that can't be reached holds the marker where it is, so a newer
    /// file never carries it past the older one.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_out_of_reach_is_read_once_it_is_back() {
        use std::os::unix::fs::symlink;

        if ignores_modes() {
            return;
        }
        for (case, old, link, locked, patterns) in [
            (
                "behind a link",
                "w/sub/old",
                Some("w/in.jsonl"),
                "w/sub",
                &["w/*.jsonl"][..],
            ),
            (
                "in one of two directories",
                "locked/a/old.jsonl",
                None,
                "locked",
                &["locked/a/*.jsonl", "w/*.jsonl"],
            ),
            (
                "under a wildcard",
                "w/app/logs/old.jsonl",
                None,
                "w/app",
                &["w/*/logs/*.jsonl"],
            ),
            (
                "at any depth",
                "w/app/old.jsonl",
                None,
                "w/app",
                &["w/**/*.jsonl"],
            ),
        ] {
            let dir = tempfile::TempDir::new().unwrap();
            let at = |name: &str| dir.path().join(name);
            for folder in ["w/new/logs", old.rsplit_once('/').unwrap().0] {
                std::fs::create_dir_all(at(folder)).unwrap();
            }
            std::fs::write(at(old), "{\"id\":\"old\"}\n").unwrap();
            if let Some(link) = link {
                symlink(at(old), at(link)).unwrap();
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            for new in ["w/new.jsonl", "w/new/logs/new.jsonl"] {
                std::fs::write(at(new), "{\"id\":\"new\"}\n").unwrap();
            }
            let dump = FileDump::new(
                "u",
                DumpSpec {
                    paths: patterns
                        .iter()
                        .map(|p| at(p).display().to_string())
                        .collect(),
                    ..DumpSpec::default()
                },
                no_lease(),
            );

            let (mut marker, mut read) = (None, Vec::new());
            for mode in [0o000, 0o755] {
                set_mode(&at(locked), mode);
                let mut rows = dump.rows(marker.as_ref());
                let mut last = None;
                let mut failed = false;
                while let Some(row) = rows.next().await {
                    let Ok(row) = row else {
                        failed = true;
                        break;
                    };
                    if let Some(Mark::Item { key, position }) = row.mark {
                        let key = key.into();
                        last = Some(CheckpointValue::Item { key, position });
                    }
                    read.push(String::from_utf8(row.payload.to_vec()).unwrap());
                }
                drop(rows);
                assert_eq!(failed, mode == 0o000, "{case}: at {mode:o}, read {read:?}");
                marker = last.or(marker);
            }
            for id in ["old", "new"] {
                let row = format!("{{\"id\":\"{id}\"}}");
                assert!(read.contains(&row), "{case}: {id} in {read:?}");
            }
        }
    }

    /// The `lost+found` of a volume is passed over where it can't be entered and
    /// read where it can. Any other folder a wildcard can't enter fails the
    /// listing, one of that name an app made and a link to one included.
    #[cfg(unix)]
    #[test]
    fn only_the_locked_lost_and_found_of_a_volume_is_passed_over() {
        if ignores_modes() {
            return;
        }
        let of_a_volume: fn(&Path) -> bool = |_| true;
        for pattern in ["*/*.json", "*/a.json", "**/*.json"] {
            for (folder, linked, volume_root, mode, listed) in [
                ("lost+found", false, of_a_volume, 0o000, Some(1)),
                ("lost+found", false, of_a_volume, 0o755, Some(2)),
                ("lost+found", false, is_volume_root, 0o000, None),
                ("lost+found", true, of_a_volume, 0o000, None),
                ("lost", false, of_a_volume, 0o000, None),
            ] {
                let dir = tempfile::TempDir::new().unwrap();
                let at = |name: &str| dir.path().join(name);
                let real = if linked { "shut" } else { folder };
                for name in ["app", real] {
                    std::fs::create_dir(at(name)).unwrap();
                    std::fs::write(at(name).join("a.json"), "[]").unwrap();
                }
                if linked {
                    std::os::unix::fs::symlink(real, at(folder)).unwrap();
                }
                set_mode(&at(real), mode);
                let pattern = format!("{}/{pattern}", dir.path().display());
                let found = list_by(
                    std::slice::from_ref(&pattern),
                    None,
                    volume_root,
                    &mut |_| {},
                );
                set_mode(&at(real), 0o755);
                let found = found.ok().map(|found| found.len());
                assert_eq!(found, listed, "{pattern}, {folder} at {mode:o}, {linked}");
            }
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn a_volume_root_is_the_folder_a_filesystem_is_mounted_on() {
        let dir = tempfile::TempDir::new().unwrap();
        let inner = dir.path().join("inner");
        std::fs::create_dir(&inner).unwrap();
        for (at, root) in [
            (Path::new("/"), true),
            (Path::new("/proc"), true),
            (Path::new("/proc/self"), false),
            (&inner, false),
        ] {
            assert_eq!(is_volume_root(at), root, "{}", at.display());
        }
    }

    /// `**` enters no linked folder, so links that lead to each other end, and a
    /// file is listed once. A linked folder the pattern reads nowhere else is
    /// counted for the warning, as one out of the directory is.
    #[cfg(unix)]
    #[test]
    fn any_depth_reads_each_file_once_and_follows_no_loop_of_links() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::TempDir::new().unwrap();
        let at = |name: &str| dir.path().join(name);
        for folder in ["w/logs/deep", "w/other", "out"] {
            std::fs::create_dir_all(at(folder)).unwrap();
        }
        for file in ["w/logs/deep/a.json", "w/other/b.json", "out/c.json"] {
            std::fs::write(at(file), "[]").unwrap();
        }
        for (target, link) in [
            (".", "w/logs/one"),
            (".", "w/logs/two"),
            ("deep", "w/logs/current"),
            ("../other", "w/logs/other"),
            ("../../out", "w/logs/out"),
            ("gone", "w/logs/gone.txt"),
            ("gone", "w/logs/gone.json"),
        ] {
            symlink(target, at(link)).unwrap();
        }
        // The files, then the links warned of: out of the directory, to nothing,
        // and to a folder of it the walk does not reach.
        for (pattern, files, warned) in [
            ("w/**/*.json", &["a.json", "b.json"][..], [1, 1, 0]),
            ("w/l*/**/*.json", &["a.json"], [1, 1, 1]),
            ("w/**/**/*.json", &["a.json", "b.json"], [1, 1, 0]),
            ("w/**/current/*.json", &["a.json"], [1, 0, 0]),
        ] {
            let pattern = at(pattern).display().to_string();
            let mut found = Vec::new();
            let mut listing = Listing {
                watched: at("w").canonicalize().unwrap().into(),
                marker: None,
                horizon: Utc::now(),
                found: &mut found,
                outside: PassedOver::default(),
                unread: PassedOver::default(),
                not_entered: PassedOver::default(),
            };
            let (from, parts) = components(&pattern).unwrap();
            let mut visit = |found| listing.take(found);
            Walk {
                visit: &mut visit,
                volume_root: is_volume_root,
            }
            .walk(&from, &parts)
            .unwrap();
            let skipped = [&listing.outside, &listing.unread, &listing.not_entered];
            assert_eq!(skipped.map(|links| links.skipped), warned, "{pattern}");
            let mut names: Vec<_> = found
                .iter()
                .map(|c| c.path.file_name().unwrap().to_str().unwrap())
                .collect();
            names.sort_unstable();
            assert_eq!(names, files, "{pattern}");
        }
    }

    /// A folder that can't be read is told from a loop of links when the pattern
    /// is relative, where the walk starts from an empty path.
    #[test]
    fn a_relative_folder_that_cannot_be_read_is_not_taken_for_absent() {
        let denied = std::io::Error::from(std::io::ErrorKind::PermissionDenied);
        for at in ["", "."] {
            assert!(!is_absent(Path::new(at), &denied), "`{at}`");
        }
        assert_eq!(or_here(Path::new("")), Path::new("."));
    }

    /// A name that isn't UTF-8 is read like any other.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_file_whose_name_is_not_utf8_is_read() {
        use std::os::unix::ffi::OsStrExt;

        let dir = tempfile::TempDir::new().unwrap();
        let name = std::ffi::OsStr::from_bytes(b"caf\xe9.jsonl");
        std::fs::write(dir.path().join(name), "{\"id\":1}\n").unwrap();
        for pattern in ["*.jsonl", "**/*.jsonl"] {
            let dump = FileDump::new(
                "u",
                DumpSpec {
                    paths: vec![format!("{}/{pattern}", dir.path().display())],
                    ..DumpSpec::default()
                },
                no_lease(),
            );
            let rows = collect(&dump, None).await.unwrap();
            assert_eq!(rows.len(), 1, "{pattern}");
        }
    }

    /// Opening a named pipe waits for its writer, so a file swapped for one
    /// after the listing fails the read at once.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_swapped_for_a_named_pipe_does_not_hold_the_read() {
        let dir = tempfile::TempDir::new().unwrap();
        for name in ["a.jsonl", "b.jsonl"] {
            std::fs::write(dir.path().join(name), "{\"id\":1}\n").unwrap();
        }
        let made = std::process::Command::new("mkfifo")
            .arg(dir.path().join("pipe"))
            .status()
            .unwrap();
        assert!(made.success());
        let dump = FileDump::new(
            "u",
            DumpSpec {
                paths: vec![format!("{}/*.jsonl", dir.path().display())],
                ..DumpSpec::default()
            },
            no_lease(),
        );
        let mut rows = dump.rows(None);
        rows.next().await.unwrap().unwrap();
        std::fs::rename(dir.path().join("pipe"), dir.path().join("b.jsonl")).unwrap();
        let next = tokio::time::timeout(std::time::Duration::from_secs(5), rows.next()).await;
        let error = next.expect("the read is held").unwrap().unwrap_err();
        assert!(error.to_string().contains("b.jsonl"), "{error}");
    }

    /// A file swapped after the listing for a link out of the directory isn't
    /// read, and one replaced by another file of the directory is.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_file_swapped_after_the_listing_is_read_only_inside_the_directory() {
        use std::os::unix::fs::symlink;

        for (swap, wanted) in [
            ("outside", &["{\"id\":1}", "{\"id\":3}"][..]),
            ("inside", &["{\"id\":1}", "{\"id\":4}", "{\"id\":3}"]),
        ] {
            let dir = tempfile::TempDir::new().unwrap();
            let watched = dir.path().join("watched");
            std::fs::create_dir(&watched).unwrap();
            for (name, line) in [
                ("a.jsonl", "{\"id\":1}\n"),
                ("b.jsonl", "{\"id\":2}\n"),
                ("c.jsonl", "{\"id\":3}\n"),
                ("inside", "{\"id\":4}\n"),
            ] {
                std::fs::write(watched.join(name), line).unwrap();
            }
            std::fs::write(dir.path().join("secret"), "{\"id\":5}\n").unwrap();
            symlink(dir.path().join("secret"), watched.join("outside")).unwrap();
            let dump = FileDump::new(
                "u",
                DumpSpec {
                    paths: vec![format!("{}/*.jsonl", watched.display())],
                    ..DumpSpec::default()
                },
                no_lease(),
            );

            let mut rows = dump.rows(None);
            let mut read = vec![rows.next().await.unwrap().unwrap().payload];
            std::fs::rename(watched.join(swap), watched.join("b.jsonl")).unwrap();
            while let Some(row) = rows.next().await {
                read.push(row.unwrap_or_else(|e| panic!("{swap}: {e}")).payload);
            }
            assert_eq!(read, wanted, "{swap}");
        }
    }

    /// The change time a file shares with the committed marker is built from
    /// the listing's own reading of it, so the tie is exact on a filesystem of
    /// any timestamp granularity and no sleep is involved.
    #[tokio::test]
    async fn a_file_tying_the_marker_position_is_read_when_its_path_sorts_after_the_key() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join("a.jsonl"), "{\"id\":1}\n").unwrap();
        std::fs::write(dir.path().join("b.jsonl"), "{\"id\":2}\n").unwrap();
        let paths = vec![format!("{}/*.jsonl", dir.path().display())];
        let listed = list(&paths, None).unwrap();
        assert_eq!(listed.len(), 2, "both files are candidates");
        let a = listed.iter().find(|c| c.path.ends_with("a.jsonl")).unwrap();
        let b = listed.iter().find(|c| c.path.ends_with("b.jsonl")).unwrap();

        // The marker a tick leaves when it emits a.jsonl and b.jsonl lands at
        // the same change time after that tick's listing.
        let committed = CheckpointValue::Item {
            key: a.key().into_owned(),
            position: b.changed_at,
        };
        let dump = FileDump::new(
            "u",
            DumpSpec {
                paths,
                ..DumpSpec::default()
            },
            no_lease(),
        );
        let rows = collect(&dump, Some(&committed)).await.unwrap();
        assert_eq!(rows.len(), 1, "the tied file past the marker key is read");
        assert_eq!(&rows[0].payload[..], b"{\"id\":2}");
    }

    /// The bound the marker does not lift: a file at the marker's position
    /// whose path sorts BEFORE the marker's key reads as already listed, and
    /// telling it from one written after that listing needs the set of keys
    /// seen at the position rather than a single marker.
    #[tokio::test]
    async fn a_tied_file_sorting_before_the_marker_key_stays_skipped() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join("b.jsonl"), "{\"id\":2}\n").unwrap();
        let paths = vec![format!("{}/*.jsonl", dir.path().display())];
        let b = list(&paths, None).unwrap().remove(0);
        let committed = CheckpointValue::Item {
            key: dir.path().join("z.jsonl").to_string_lossy().into_owned(),
            position: b.changed_at,
        };
        let dump = FileDump::new(
            "u",
            DumpSpec {
                paths,
                ..DumpSpec::default()
            },
            no_lease(),
        );
        assert!(
            collect(&dump, Some(&committed)).await.unwrap().is_empty(),
            "a known limit, not a fix: the marker cannot say this file is unread"
        );
    }

    #[test]
    fn a_file_landing_in_a_folder_already_walked_waits_for_the_next_tick() {
        let dir = tempfile::TempDir::new().unwrap();
        let write = |file: &str| std::fs::write(dir.path().join(file), "{}\n").unwrap();
        for folder in ["a", "b", "c"] {
            std::fs::create_dir(dir.path().join(folder)).unwrap();
        }
        write("a/first.jsonl");
        write("b/second.jsonl");
        let patterns: Vec<String> = ["a", "b", "c"]
            .map(|folder| format!("{}/{folder}/*.jsonl", dir.path().display()))
            .to_vec();
        let names = |listed: &[Candidate]| -> Vec<String> {
            listed
                .iter()
                .filter_map(|c| c.path.file_name())
                .map(|name| name.to_string_lossy().into_owned())
                .collect()
        };
        // Longer than a tick of the kernel's coarse clock, which stamps files.
        let pause = || std::thread::sleep(std::time::Duration::from_millis(20));

        let listed = list_by(&patterns, None, is_volume_root, &mut |matched| {
            if matched.ends_with("b/second.jsonl") {
                pause();
                write("a/late.jsonl");
                pause();
                write("c/later.jsonl");
            }
        })
        .unwrap();
        assert_eq!(names(&listed), ["first.jsonl", "second.jsonl"]);

        let last = listed.last().unwrap();
        let marker = (last.changed_at, last.key().into_owned());
        let next = list(&patterns, Some(&marker)).unwrap();
        assert_eq!(names(&next), ["late.jsonl", "later.jsonl"]);
    }

    #[tokio::test]
    async fn files_stream_oldest_change_first_and_a_file_appearing_mid_tick_waits_for_the_next() {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join("b.jsonl"), "{\"id\":\"b\"}\n").unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        std::fs::write(dir.path().join("a.jsonl"), "{\"id\":\"a\"}\n").unwrap();
        // The seed files belong in an earlier second than the one written
        // mid-tick, so the checkpoint folded from them cannot tie with it.
        wait_for_the_next_second().await;
        let spec = DumpSpec {
            paths: vec![format!("{}/*.jsonl", dir.path().display())],
            ..DumpSpec::default()
        };
        let dump = FileDump::new("u", spec, no_lease());
        let mut stream = dump.rows(None);
        let first = stream.next().await.unwrap().unwrap();
        assert_eq!(&first.payload[..], b"{\"id\":\"b\"}", "oldest change first");
        // Appears while the tick is streaming: not in this tick's listing.
        std::fs::write(dir.path().join("c.jsonl"), "{\"id\":\"c\"}\n").unwrap();
        let second = stream.next().await.unwrap().unwrap();
        assert_eq!(&second.payload[..], b"{\"id\":\"a\"}");
        assert!(stream.next().await.is_none(), "c.jsonl was not listed");
        let mut cp = dfe_fetcher_core::checkpoint::Checkpoint::new("k");
        cp.fold(first.mark.unwrap());
        cp.fold(second.mark.unwrap());
        let committed = cp.value().cloned().unwrap();
        // c.jsonl was written a second after the seeds, so the very next
        // listing sees it.
        let next = collect(&dump, Some(&committed)).await.unwrap();
        assert_eq!(next.len(), 1, "c.jsonl is picked up once, after the tick");
        assert_eq!(&next[0].payload[..], b"{\"id\":\"c\"}");
    }

    #[tokio::test]
    async fn a_truncated_gzip_is_a_decode_error_naming_the_file_after_the_rows_before_it() {
        let dir = tempfile::TempDir::new().unwrap();
        let whole = gz(b"{\"id\":1}\n{\"id\":2}\n{\"id\":3}\n");
        std::fs::write(dir.path().join("cut.jsonl.gz"), &whole[..whole.len() - 6]).unwrap();
        let spec = DumpSpec {
            paths: vec![format!("{}/*.gz", dir.path().display())],
            ..DumpSpec::default()
        };
        let dump = FileDump::new("u", spec, no_lease());
        let err = collect(&dump, None).await.unwrap_err();
        assert!(
            matches!(err, Error::Item { ref key, ref source } if key.ends_with("cut.jsonl.gz") && matches!(**source, Error::Decode(_))),
            "{err:?}"
        );
        assert!(err.to_string().contains("cut.jsonl.gz"), "{err}");
    }

    /// A row longer than `max_row_bytes` (a `.json` document renamed
    /// `.jsonl`, a log line that never ends, a CSV field whose quote never
    /// closes) fails the file at the bound, named as that file's failure,
    /// rather than being read whole.
    #[tokio::test]
    async fn a_row_longer_than_max_row_bytes_fails_the_file_at_the_bound() {
        let dir = tempfile::TempDir::new().unwrap();
        for (name, head) in [
            ("long.jsonl", &b"{\"id\":1}\n{\"blob\":\""[..]),
            ("open.csv", &b"id,blob\n1,\"never closed "[..]),
        ] {
            let mut long = head.to_vec();
            long.extend(vec![b'x'; 1024 * 1024]);
            std::fs::write(dir.path().join(name), long).unwrap();
            let dump = FileDump::new(
                "u",
                DumpSpec {
                    paths: vec![format!("{}/{name}", dir.path().display())],
                    max_row_bytes: 64,
                    ..DumpSpec::default()
                },
                no_lease(),
            );
            let err = collect(&dump, None).await.unwrap_err();
            assert!(
                matches!(err, Error::Item { ref key, ref source } if key.ends_with(name) && matches!(**source, Error::OversizePage { max: 64 })),
                "{name}: {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_malformed_array_and_an_unknown_extension_are_errors_and_a_wrong_checkpoint_kind_is_refused()
     {
        let dir = tempfile::TempDir::new().unwrap();
        std::fs::write(dir.path().join("bad.json"), "{\"id\":1}").unwrap();
        let dump = FileDump::new(
            "u",
            DumpSpec {
                paths: vec![format!("{}/*.json", dir.path().display())],
                ..DumpSpec::default()
            },
            no_lease(),
        );
        let err = collect(&dump, None).await.unwrap_err();
        assert!(err.to_string().contains("bad.json"), "{err}");

        std::fs::write(dir.path().join("x.dat"), "1\n").unwrap();
        let dump = FileDump::new(
            "u",
            DumpSpec {
                paths: vec![format!("{}/*.dat", dir.path().display())],
                ..DumpSpec::default()
            },
            no_lease(),
        );
        assert!(matches!(
            collect(&dump, None).await.unwrap_err(),
            Error::Item { ref source, .. } if matches!(**source, Error::Config(_))
        ));
        let wrong = CheckpointValue::Keyset(vec![serde_json::json!(1)]);
        assert!(matches!(
            collect(&dump, Some(&wrong)).await.unwrap_err(),
            Error::Cursor(_)
        ));
    }

    #[tokio::test]
    async fn chunks_are_leased_while_held_and_released_by_the_end() {
        use std::sync::atomic::{AtomicI64, Ordering};
        struct Counting {
            current: AtomicI64,
            peak: AtomicI64,
        }
        impl Lease for Counting {
            fn add(&self, bytes: u64) {
                let now = self
                    .current
                    .fetch_add(bytes.cast_signed(), Ordering::SeqCst)
                    + bytes.cast_signed();
                self.peak.fetch_max(now, Ordering::SeqCst);
            }
            fn release(&self, bytes: u64) {
                self.current
                    .fetch_sub(bytes.cast_signed(), Ordering::SeqCst);
            }
        }
        let dir = tempfile::TempDir::new().unwrap();
        let mut body = String::new();
        for i in 0..200 {
            body.push_str(&format!("{{\"id\":{i}}}\n"));
        }
        std::fs::write(dir.path().join("big.jsonl"), &body).unwrap();
        let counting = Arc::new(Counting {
            current: AtomicI64::new(0),
            peak: AtomicI64::new(0),
        });
        let lease: Arc<dyn Lease> = counting.clone();
        let dump = FileDump::new(
            "u",
            DumpSpec {
                paths: vec![format!("{}/*.jsonl", dir.path().display())],
                chunk_bytes: 100,
                ..DumpSpec::default()
            },
            lease,
        );
        let rows = collect(&dump, None).await.unwrap();
        assert_eq!(rows.len(), 200);
        assert_eq!(counting.current.load(Ordering::SeqCst), 0, "all released");
        let peak = counting.peak.load(Ordering::SeqCst);
        assert!(peak > 0 && peak <= 200, "one chunk at a time, peak {peak}");
    }

    #[test]
    fn a_pattern_whose_folder_is_absent_fails_the_listing_until_it_appears() {
        let dir = tempfile::TempDir::new().unwrap();
        let at = |name: &str| dir.path().join(name);
        for folder in ["staged", "present"] {
            std::fs::create_dir(at(folder)).unwrap();
        }
        std::fs::write(at("staged/older.jsonl"), "{}\n").unwrap();
        // Longer than a tick of the kernel's coarse clock, which stamps files.
        let pause = || std::thread::sleep(std::time::Duration::from_millis(20));
        pause();
        std::fs::write(at("present/newer.jsonl"), "{}\n").unwrap();
        pause();
        let patterns: Vec<String> = ["present", "late"]
            .map(|folder| format!("{}/{folder}/*.jsonl", dir.path().display()))
            .to_vec();

        let error = list(&patterns, None).unwrap_err().to_string();
        assert!(error.contains(&patterns[1]), "{error}");

        std::fs::rename(at("staged"), at("late")).unwrap();
        let names: Vec<_> = list(&patterns, None)
            .unwrap()
            .iter()
            .filter_map(|c| c.path.file_name().map(ToOwned::to_owned))
            .collect();
        assert_eq!(names, ["older.jsonl", "newer.jsonl"]);
    }

    #[tokio::test]
    async fn probe_needs_the_glob_base_directory() {
        let dir = tempfile::TempDir::new().unwrap();
        let ok = FileDump::new(
            "u",
            DumpSpec {
                paths: vec![format!("{}/*.jsonl", dir.path().display())],
                ..DumpSpec::default()
            },
            no_lease(),
        );
        ok.probe().await.unwrap();
        let missing = FileDump::new(
            "u",
            DumpSpec {
                paths: vec![format!("{}/absent/*.jsonl", dir.path().display())],
                ..DumpSpec::default()
            },
            no_lease(),
        );
        assert!(missing.probe().await.is_err());
    }
}
