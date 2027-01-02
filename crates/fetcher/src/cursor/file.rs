// Project:   dfe-fetcher
// File:      crates/fetcher/src/cursor/file.rs
// Purpose:   File-based cursor store with one file per cursor key
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! File-based cursor store -- one JSON file per cursor key.
//!
//! The scheduler keys cursors as `{instance_id}.{connection_id}`, one per
//! connection (the connection id is the source type name for a single implicit
//! connection), so the directory holds one file per connection:
//! ```text
//! /var/lib/dfe-fetcher/cursors/
//! |-- contoso-m365.m365.cursor.json
//! |-- prod-aws.aws-acct-123.cursor.json
//! `-- prod-aws.aws-acct-456.cursor.json
//! ```
//!
//! A key in the in-memory cache is read without file I/O. Any other key is read
//! from its file, so a file that cannot be read is an error and never a missing
//! cursor, and nothing is written over it. A write persists the file with
//! scalo's `write_durable` on the blocking pool, one write per key at a time in
//! call order, and caches the value only once the file holds it. If the
//! directory is not writable, the store operates in degraded mode -- the cache
//! works for the current process but state is lost on restart.

use std::collections::HashMap;
use std::io::{ErrorKind, Read as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures::future::BoxFuture;
use parking_lot::RwLock;
use tracing::{debug, info, warn};

use super::{CursorStore, CursorValue, normalize_cursor_key};
use dfe_fetcher_core::error::{Error, Result};

/// File extension for cursor files.
const CURSOR_EXTENSION: &str = "cursor.json";

/// Largest cursor file read or written. A cursor is one key and its mark.
const MAX_CURSOR_FILE_BYTES: u64 = 1024 * 1024;

/// Least time between two warnings that a write was not persisted: a
/// read-only store stays so for the life of the process.
const READ_ONLY_WARN_EVERY_MS: u64 = 60_000;

/// The write lock of one key, holding whether its file may be written over:
/// true once it has loaded, or was found readable or absent.
type Writer = Arc<tokio::sync::Mutex<bool>>;

/// File-based cursor store -- one `.cursor.json` file per key in a directory.
pub struct FileCursorStore {
    directory: PathBuf,
    cache: Arc<RwLock<HashMap<String, CursorValue>>>,
    /// One disk write per key at a time, held until the blocking write ends.
    writers: parking_lot::Mutex<HashMap<String, Writer>>,
    /// Reads and writes started and not yet done.
    pending: Arc<std::sync::atomic::AtomicUsize>,
    read_only: bool,
    /// When a write the read-only store could not persist was last warned of.
    read_only_warned_at: std::sync::atomic::AtomicU64,
}

impl FileCursorStore {
    /// Create a new file cursor store in the given directory.
    ///
    /// Creates the directory if it does not exist. Loads any existing
    /// `.cursor.json` files into the in-memory cache. If the directory
    /// cannot be created or written, falls back to read-only mode.
    #[must_use]
    pub fn new(directory: &str) -> Self {
        let dir_path = PathBuf::from(directory);

        // Create directory if needed
        if let Err(e) = std::fs::create_dir_all(&dir_path) {
            warn!(
                directory,
                error = %e,
                "Cursor directory not writable, operating in read-only mode"
            );
            return Self {
                directory: dir_path,
                cache: Arc::default(),
                writers: parking_lot::Mutex::new(HashMap::new()),
                pending: Arc::default(),
                read_only: true,
                read_only_warned_at: std::sync::atomic::AtomicU64::new(0),
            };
        }

        // Load existing cursor files
        let mut cache = HashMap::new();
        if let Ok(entries) = std::fs::read_dir(&dir_path) {
            for entry in entries.flatten() {
                let path = entry.path();
                let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
                    continue;
                };
                if !name.ends_with(CURSOR_EXTENSION) {
                    continue;
                }
                match read_cursor_file(&path) {
                    Ok(Some(cursor)) => {
                        let key = normalize_cursor_key(&cursor.cursor_key);
                        debug!(key, path = %path.display(), "Loaded cursor");
                        cache.insert(key, cursor);
                    }
                    Ok(None) => {}
                    Err(e) => warn!(error = %e, "Cursor not loaded"),
                }
            }
        }

        // Probe writability
        let read_only = {
            let probe = dir_path.join(".cursor_probe");
            if std::fs::write(&probe, b"ok").is_ok() {
                let _ = std::fs::remove_file(&probe);
                false
            } else {
                warn!(
                    directory,
                    "Cursor directory is not writable, operating in read-only mode"
                );
                true
            }
        };

        info!(
            directory,
            cursors = cache.len(),
            read_only,
            "File cursor store initialised"
        );

        let writers = cache
            .keys()
            .map(|key| (key.clone(), Arc::new(tokio::sync::Mutex::new(true))))
            .collect();
        Self {
            directory: dir_path,
            cache: Arc::new(RwLock::new(cache)),
            writers: parking_lot::Mutex::new(writers),
            pending: Arc::default(),
            read_only,
            read_only_warned_at: std::sync::atomic::AtomicU64::new(0),
        }
    }

    /// Build the file path for a cursor key.
    ///
    /// Key `contoso-m365.m365` -> `contoso-m365.m365.cursor.json`
    fn cursor_path(&self, normalised_key: &str) -> PathBuf {
        self.directory
            .join(format!("{normalised_key}.{CURSOR_EXTENSION}"))
    }

    /// Cursor reads and writes started and not yet done, for a caller that must
    /// know every commit has landed before it reads the files.
    #[must_use]
    pub fn pending_io(&self) -> usize {
        self.pending.load(std::sync::atomic::Ordering::Acquire)
    }

    /// The write lock of one key.
    fn writer(&self, normalised_key: &str) -> Writer {
        let mut writers = self.writers.lock();
        Arc::clone(writers.entry(normalised_key.to_owned()).or_default())
    }

    /// The cursor in the file of a key that is not cached, or `None` when there
    /// is no such file.
    async fn read_one(&self, normalised_key: &str) -> Result<Option<CursorValue>> {
        let _pending = Pending::start(&self.pending);
        let path = self.cursor_path(normalised_key);
        tokio::task::spawn_blocking(move || read_cursor_file(&path))
            .await
            .map_err(|e| Error::Cursor(format!("cursor read task failed: {e}")))?
    }

    /// The key's turn to write, once its file is known to hold nothing that
    /// cannot be read.
    async fn turn(&self, normalised_key: &str) -> Result<tokio::sync::OwnedMutexGuard<bool>> {
        let mut turn = self.writer(normalised_key).lock_owned().await;
        if !*turn {
            self.read_one(normalised_key).await?;
            *turn = true;
        }
        Ok(turn)
    }

    /// Write `value` to the key's file atomically and durably on the blocking
    /// pool, so a crash leaves either the old cursor or the new one and never an
    /// empty file that reads as a cold start, then cache it.
    ///
    /// `turn` and a pending count move into the blocking task, so a caller that
    /// is cancelled mid-write still leaves the write counted and the next waiting.
    async fn persist_one(
        &self,
        normalised_key: String,
        value: CursorValue,
        turn: tokio::sync::OwnedMutexGuard<bool>,
    ) -> Result<()> {
        let json = serde_json::to_string_pretty(&value)
            .map_err(|e| Error::Cursor(format!("failed to serialise cursor: {e}")))?;
        let path = self.cursor_path(&normalised_key);
        if json.len() as u64 > MAX_CURSOR_FILE_BYTES {
            return Err(Error::Cursor(format!(
                "cursor '{}' not written: {} bytes is larger than the {MAX_CURSOR_FILE_BYTES} \
                 a cursor file may hold",
                path.display(),
                json.len()
            )));
        }
        let cache = Arc::clone(&self.cache);
        let pending = Pending::start(&self.pending);
        tokio::task::spawn_blocking(move || {
            let _held = (turn, pending);
            scalo::io::write_durable(&path, json.as_bytes()).map_err(|e| {
                Error::Cursor(format!("failed to write cursor '{}': {e}", path.display()))
            })?;
            cache.write().insert(normalised_key, value);
            Ok(())
        })
        .await
        .map_err(|e| Error::Cursor(format!("cursor write task failed: {e}")))?
    }

    /// Remove a key's cursor file on the blocking pool and then its cached value,
    /// under the key's write lock so a write in flight cannot put either back.
    async fn remove_file(&self, normalised_key: &str) {
        let turn = self.writer(normalised_key).lock_owned().await;
        let path = self.cursor_path(normalised_key);
        let (cache, key) = (Arc::clone(&self.cache), normalised_key.to_owned());
        let removed = tokio::task::spawn_blocking(move || {
            let _turn = turn;
            let removed = std::fs::remove_file(&path);
            cache.write().remove(&key);
            removed.map_err(|e| (path, e))
        })
        .await;
        match removed {
            Ok(Ok(())) => {}
            Ok(Err((_, e))) if e.kind() == std::io::ErrorKind::NotFound => {}
            Ok(Err((path, e))) => warn!(
                path = %path.display(),
                error = %e,
                "Failed to remove cursor file"
            ),
            Err(e) => warn!(error = %e, "cursor remove task failed"),
        }
    }
}

/// The cursor in the file at `path`, or `None` when no file is there.
///
/// # Errors
///
/// Returns [`Error::Cursor`], naming the file and why, when a file is there and
/// does not read as a cursor.
fn read_cursor_file(path: &Path) -> Result<Option<CursorValue>> {
    let unreadable = |why: &dyn std::fmt::Display| {
        Error::Cursor(format!(
            "cursor file '{}' cannot be read: {why}. Put a good copy back, or delete it to \
             start cold",
            path.display()
        ))
    };
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        // A name too long to exist is as absent as one that does not.
        Err(e)
            if matches!(
                e.kind(),
                ErrorKind::NotFound | ErrorKind::NotADirectory | ErrorKind::InvalidFilename
            ) =>
        {
            return Ok(None);
        }
        Err(e) => return Err(unreadable(&e)),
    };
    let mut content = Vec::new();
    file.take(MAX_CURSOR_FILE_BYTES + 1)
        .read_to_end(&mut content)
        .map_err(|e| unreadable(&e))?;
    if content.len() as u64 > MAX_CURSOR_FILE_BYTES {
        return Err(unreadable(&format_args!(
            "it is larger than {MAX_CURSOR_FILE_BYTES} bytes"
        )));
    }
    serde_json::from_slice(&content)
        .map(Some)
        .map_err(|e| unreadable(&e))
}

/// Counts one read or write as pending until it is dropped.
struct Pending(Arc<std::sync::atomic::AtomicUsize>);

impl Pending {
    fn start(count: &Arc<std::sync::atomic::AtomicUsize>) -> Self {
        count.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        Self(Arc::clone(count))
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

impl CursorStore for FileCursorStore {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<CursorValue>>> {
        Box::pin(async move {
            let normalised = normalize_cursor_key(key);
            let cached = self.cache.read().get(&normalised).cloned();
            match cached {
                Some(cursor) => Ok(Some(cursor)),
                None => self.read_one(&normalised).await,
            }
        })
    }

    fn set<'a>(&'a self, key: &'a str, value: &'a CursorValue) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let normalised = normalize_cursor_key(key);
            // Held until the caller resumes, not only until the disk write ends.
            let _pending = Pending::start(&self.pending);
            let turn = self.turn(&normalised).await?;

            if self.read_only {
                if scalo::logger::log_debounced(&self.read_only_warned_at, READ_ONLY_WARN_EVERY_MS)
                {
                    warn!(
                        key,
                        "Cursor store is read-only, cache updated but not persisted to disk \
                         (logged at most once a minute)"
                    );
                }
                self.cache.write().insert(normalised, value.clone());
                return Ok(());
            }

            self.persist_one(normalised.clone(), value.clone(), turn)
                .await?;
            debug!(
                key = normalised,
                path = %self.cursor_path(&normalised).display(),
                "Cursor persisted"
            );
            Ok(())
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let normalised = normalize_cursor_key(key);

            if self.read_only {
                self.cache.write().remove(&normalised);
            } else {
                self.remove_file(&normalised).await;
            }

            debug!(key = normalised, "Cursor deleted");
            Ok(())
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use chrono::Utc;
    use tempfile::TempDir;

    fn make_cursor(key: &str) -> CursorValue {
        CursorValue {
            cursor_key: key.to_string(),
            last_fetch_end: Utc::now(),
            last_fetch_records: 10,
            updated_at: Utc::now(),
            api_cursor: None,
            units: std::collections::BTreeMap::new(),
            version: 1,
        }
    }

    #[tokio::test]
    async fn test_set_and_get() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap());

        let cursor = make_cursor("aws.cloudtrail");
        store.set("aws.cloudtrail", &cursor).await.unwrap();

        let loaded = store.get("aws.cloudtrail").await.unwrap();
        assert!(loaded.is_some());
        assert_eq!(loaded.unwrap().cursor_key, "aws.cloudtrail");
    }

    #[tokio::test]
    async fn test_get_nonexistent() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap());
        assert!(store.get("nonexistent").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_delete() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap());

        store
            .set("azure.sentinel", &make_cursor("azure.sentinel"))
            .await
            .unwrap();
        assert!(store.get("azure.sentinel").await.unwrap().is_some());

        store.delete("azure.sentinel").await.unwrap();
        assert!(store.get("azure.sentinel").await.unwrap().is_none());

        // File should be gone too
        let path = tmp.path().join("azure.sentinel.cursor.json");
        assert!(!path.exists());
    }

    #[tokio::test]
    async fn test_meaningful_filenames() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap());

        store
            .set(
                "contoso-m365.m365.audit_log",
                &make_cursor("contoso-m365.m365.audit_log"),
            )
            .await
            .unwrap();
        store
            .set(
                "prod-aws.aws.cloudtrail",
                &make_cursor("prod-aws.aws.cloudtrail"),
            )
            .await
            .unwrap();

        // Verify filenames are human-readable
        let f1 = tmp.path().join("contoso-m365.m365.audit_log.cursor.json");
        let f2 = tmp.path().join("prod-aws.aws.cloudtrail.cursor.json");
        assert!(f1.exists(), "Expected {}", f1.display());
        assert!(f2.exists(), "Expected {}", f2.display());

        // Verify contents are valid JSON with the right key
        let content: CursorValue =
            serde_json::from_str(&std::fs::read_to_string(&f1).unwrap()).unwrap();
        assert_eq!(content.cursor_key, "contoso-m365.m365.audit_log");
    }

    #[tokio::test]
    async fn test_persistence_across_instances() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        // First instance writes
        {
            let store = FileCursorStore::new(dir);
            store
                .set("aws.cloudtrail", &make_cursor("aws.cloudtrail"))
                .await
                .unwrap();
            store
                .set("azure.sentinel", &make_cursor("azure.sentinel"))
                .await
                .unwrap();
        }

        // Second instance loads from same directory
        {
            let store = FileCursorStore::new(dir);
            assert!(store.get("aws.cloudtrail").await.unwrap().is_some());
            assert!(store.get("azure.sentinel").await.unwrap().is_some());
            assert!(store.get("nonexistent").await.unwrap().is_none());
        }
    }

    /// A stored cursor that cannot be read is an error naming its file, for its
    /// own key alone, and the file is left as it was until someone replaces or
    /// deletes it.
    #[tokio::test]
    async fn an_unreadable_cursor_file_is_an_error_and_is_never_written_over() {
        let oversized = " ".repeat(usize::try_from(MAX_CURSOR_FILE_BYTES).unwrap() + 1);
        for (content, why) in [
            ("{\"cursor_key\":", "EOF"),
            ("", "EOF"),
            (oversized.as_str(), "larger"),
        ] {
            let tmp = TempDir::new().unwrap();
            let path = tmp.path().join("inst.lost.cursor.json");
            std::fs::write(&path, content).unwrap();
            let store = FileCursorStore::new(tmp.path().to_str().unwrap());

            let refused = store.get("inst.Lost").await.unwrap_err().to_string();
            assert!(refused.contains(path.to_str().unwrap()), "{refused}");
            assert!(refused.contains(why), "{refused}");
            store
                .set("inst.lost", &make_cursor("inst.lost"))
                .await
                .unwrap_err();
            assert_eq!(std::fs::read_to_string(&path).unwrap(), content);

            store
                .set("inst.other", &make_cursor("inst.other"))
                .await
                .unwrap();
            assert!(store.get("inst.other").await.unwrap().is_some());

            let saved = make_cursor("inst.lost");
            std::fs::write(&path, serde_json::to_string(&saved).unwrap()).unwrap();
            assert_eq!(store.get("inst.lost").await.unwrap(), Some(saved));
        }
    }

    /// Deleting the unreadable file is a cold start, and a path that is no
    /// file is unreadable too.
    #[tokio::test]
    async fn deleting_an_unreadable_cursor_file_starts_its_key_cold() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("inst.lost.cursor.json");
        std::fs::create_dir(&path).unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap());
        store.get("inst.lost").await.unwrap_err();

        std::fs::remove_dir(&path).unwrap();
        assert!(store.get("inst.lost").await.unwrap().is_none());
        store
            .set("inst.lost", &make_cursor("inst.lost"))
            .await
            .unwrap();
        assert!(path.is_file());
    }

    /// A cursor too large to load back is refused when it is written.
    #[tokio::test]
    async fn a_cursor_too_large_to_load_is_not_written() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap());
        let mut cursor = make_cursor("inst.big");
        store.set("inst.big", &cursor).await.unwrap();
        let path = tmp.path().join("inst.big.cursor.json");
        let before = std::fs::read(&path).unwrap();

        cursor.api_cursor = Some("x".repeat(usize::try_from(MAX_CURSOR_FILE_BYTES).unwrap()));
        store.set("inst.big", &cursor).await.unwrap_err();
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }

    /// A write that fails or is cancelled leaves the key reading as its file,
    /// and the next write lands.
    #[tokio::test]
    async fn a_write_that_does_not_land_leaves_the_stored_cursor() {
        use futures::FutureExt as _;

        enum Stop {
            TooLarge,
            RenameFails,
            Cancelled,
        }
        let key = "inst.stays";
        for stop in [Stop::TooLarge, Stop::RenameFails, Stop::Cancelled] {
            let tmp = TempDir::new().unwrap();
            let store = FileCursorStore::new(tmp.path().to_str().unwrap());
            let path = tmp.path().join("inst.stays.cursor.json");
            let stored = make_cursor(key);
            store.set(key, &stored).await.unwrap();

            let mut next = stored.clone();
            next.last_fetch_records += 1;
            match stop {
                Stop::TooLarge => {
                    let mut large = next.clone();
                    large.api_cursor =
                        Some("x".repeat(usize::try_from(MAX_CURSOR_FILE_BYTES).unwrap()));
                    store.set(key, &large).await.unwrap_err();
                }
                Stop::RenameFails => {
                    // A rename onto a directory that holds a file fails.
                    std::fs::remove_file(&path).unwrap();
                    std::fs::create_dir(&path).unwrap();
                    std::fs::write(path.join("held"), b"x").unwrap();
                    store.set(key, &next).await.unwrap_err();
                    std::fs::remove_dir_all(&path).unwrap();
                }
                Stop::Cancelled => {
                    let turn = store.writer(key).lock_owned().await;
                    assert!(store.set(key, &next).now_or_never().is_none());
                    drop(turn);
                }
            }
            assert_eq!(store.get(key).await.unwrap(), Some(stored));

            store.set(key, &next).await.unwrap();
            assert_eq!(store.get(key).await.unwrap(), Some(next.clone()));
            assert_eq!(read_cursor_file(&path).unwrap(), Some(next));
        }
    }

    #[tokio::test]
    async fn test_key_normalisation() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap());

        store
            .set("AWS.CloudTrail", &make_cursor("AWS.CloudTrail"))
            .await
            .unwrap();

        // Retrievable with original and lowercase
        assert!(store.get("AWS.CloudTrail").await.unwrap().is_some());
        assert!(store.get("aws.cloudtrail").await.unwrap().is_some());

        // File uses normalised name
        assert!(tmp.path().join("aws.cloudtrail.cursor.json").exists());
    }

    /// A read-only store warns that a write was not persisted once in its
    /// window, not on every write.
    #[tokio::test]
    async fn a_read_only_store_warns_of_unpersisted_writes_once_in_its_window() {
        let warnings = crate::logged::Events::at(tracing::Level::WARN, "dfe_fetcher::cursor::file");
        let _guard = tracing::subscriber::set_default(warnings.clone());
        let store = FileCursorStore::new("/proc/nonexistent/cursors");
        let construction = warnings.count();

        for i in 0..3 {
            let key = format!("test.key{i}");
            store.set(&key, &make_cursor(&key)).await.unwrap();
        }

        assert_eq!(
            warnings.count() - construction,
            1,
            "one WARN for three writes"
        );
    }

    #[tokio::test]
    async fn test_readonly_fallback() {
        let store = FileCursorStore::new("/proc/nonexistent/cursors");

        // set() doesn't panic -- updates cache only
        let cursor = make_cursor("test.key");
        store.set("test.key", &cursor).await.unwrap();

        // get() returns from cache even in read-only mode
        assert!(store.get("test.key").await.unwrap().is_some());
    }

    /// After the rename, the write opens and syncs the cursor directory, and a
    /// sync it cannot make fails the write rather than reporting a cursor
    /// durable that a crash could still lose. A directory the store can write
    /// and enter but not read is the one way to fail only that step.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_cursor_directory_that_cannot_be_synced_fails_the_write() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap());
        let mode = |bits| std::fs::Permissions::from_mode(bits);
        std::fs::set_permissions(tmp.path(), mode(0o300)).unwrap();
        if std::fs::File::open(tmp.path()).is_ok() {
            std::fs::set_permissions(tmp.path(), mode(0o700)).unwrap();
            eprintln!("skipping: this user opens an unreadable directory (root)");
            return;
        }

        let outcome = store.set("gcp.audit", &make_cursor("gcp.audit")).await;
        std::fs::set_permissions(tmp.path(), mode(0o700)).unwrap();

        let err = outcome
            .expect_err("a directory that cannot be synced fails the write")
            .to_string();
        assert!(err.contains("gcp.audit.cursor.json"), "{err}");
        assert!(
            tmp.path().join("gcp.audit.cursor.json").exists(),
            "the synced temp file was renamed into place before the directory sync"
        );
    }

    /// A successful `set` leaves exactly the cursor file behind: the temp file
    /// was renamed over it, not left beside it, and the file holds the cursor.
    #[tokio::test]
    async fn test_set_leaves_only_the_cursor_file() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap());

        store
            .set("gcp.audit", &make_cursor("gcp.audit"))
            .await
            .unwrap();

        let mut names: Vec<String> = std::fs::read_dir(tmp.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        assert_eq!(
            names,
            vec!["gcp.audit.cursor.json".to_string()],
            "expected only the renamed cursor file in the directory"
        );

        let content: CursorValue = serde_json::from_str(
            &std::fs::read_to_string(tmp.path().join("gcp.audit.cursor.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(content.cursor_key, "gcp.audit");
    }

    #[tokio::test]
    async fn test_overwrite() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap());

        let mut c = make_cursor("m365.audit");
        c.last_fetch_records = 5;
        store.set("m365.audit", &c).await.unwrap();

        c.last_fetch_records = 99;
        c.api_cursor = Some("page2".to_string());
        store.set("m365.audit", &c).await.unwrap();

        let loaded = store.get("m365.audit").await.unwrap().unwrap();
        assert_eq!(loaded.last_fetch_records, 99);
        assert_eq!(loaded.api_cursor.as_deref(), Some("page2"));
    }

    #[tokio::test]
    async fn test_corrupted_file_does_not_stop_the_others_loading() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        // Write a valid cursor
        {
            let store = FileCursorStore::new(dir);
            store
                .set("good.key", &make_cursor("good.key"))
                .await
                .unwrap();
        }

        // Corrupt one file, add another corrupt one
        std::fs::write(
            tmp.path().join("bad.key.cursor.json"),
            b"NOT VALID JSON {{{",
        )
        .unwrap();

        // Load again: the corrupt file is refused and the good one resumes.
        let store = FileCursorStore::new(dir);
        assert!(
            store.get("good.key").await.unwrap().is_some(),
            "valid cursor should survive"
        );
        assert!(store.get("bad.key").await.is_err());
    }

    #[tokio::test]
    async fn test_cursor_file_deleted_mid_operation() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap());

        store
            .set("aws.cloudtrail", &make_cursor("aws.cloudtrail"))
            .await
            .unwrap();

        // Externally delete the file (simulates file loss)
        let path = tmp.path().join("aws.cloudtrail.cursor.json");
        std::fs::remove_file(&path).unwrap();

        // get() still returns from cache (no panic)
        assert!(store.get("aws.cloudtrail").await.unwrap().is_some());

        // set() should recreate the file (no panic)
        store
            .set("aws.cloudtrail", &make_cursor("aws.cloudtrail"))
            .await
            .unwrap();
        assert!(path.exists(), "file should be recreated after set()");
    }

    #[tokio::test]
    async fn test_empty_directory_deleted_mid_operation() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().join("cursors");
        std::fs::create_dir_all(&dir).unwrap();
        let store = FileCursorStore::new(dir.to_str().unwrap());

        // Delete the directory (simulates PVC unmount or accidental rm)
        std::fs::remove_dir_all(&dir).unwrap();

        // get() returns from cache (no panic)
        assert!(store.get("any.key").await.unwrap().is_none());

        // set() fails gracefully (returns error, doesn't panic)
        let result = store.set("any.key", &make_cursor("any.key")).await;
        // May error (directory gone) but must not panic
        if result.is_err() {
            // Expected -- directory is gone
        }
    }

    // ==========================================================================
    // Round-trip equality: a value written must come back exactly the same
    // ==========================================================================

    #[tokio::test]
    async fn test_write_then_read_cycle_returns_equal_value() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap());

        let mut cursor = make_cursor("aws.guardduty");
        cursor.last_fetch_records = 4_242;
        cursor.api_cursor = Some("opaque-token-xyz".to_string());
        cursor.version = 3;

        store.set("aws.guardduty", &cursor).await.unwrap();
        let loaded = store.get("aws.guardduty").await.unwrap().unwrap();

        // CursorValue derives PartialEq -- full-value comparison
        assert_eq!(loaded, cursor);
    }

    // ==========================================================================
    // delete() clears the key so subsequent get() returns None
    // ==========================================================================

    #[tokio::test]
    async fn test_delete_removes_key_from_store() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap());

        store
            .set("gcp.logging", &make_cursor("gcp.logging"))
            .await
            .unwrap();
        assert!(store.get("gcp.logging").await.unwrap().is_some());

        store.delete("gcp.logging").await.unwrap();
        assert!(
            store.get("gcp.logging").await.unwrap().is_none(),
            "expected None after delete"
        );
    }

    // ==========================================================================
    // get() on a fresh store (no prior writes) returns Ok(None)
    // ==========================================================================

    #[tokio::test]
    async fn test_get_on_fresh_store_returns_none() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap());
        let result = store.get("never.written").await;
        assert!(result.is_ok(), "get() must return Ok on fresh store");
        assert!(result.unwrap().is_none(), "fresh store has no cursors");
    }

    // ==========================================================================
    // Many keys written and read back
    // ==========================================================================

    #[tokio::test]
    async fn test_write_and_read_many_keys() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap());

        let mut keys = Vec::new();
        for i in 0..20 {
            let key = format!("source-{i}.stream-{i}");
            store.set(&key, &make_cursor(&key)).await.unwrap();
            keys.push(key);
        }

        // Read each one back and verify the cursor_key matches (normalised)
        for key in &keys {
            let loaded = store.get(key).await.unwrap();
            assert!(loaded.is_some(), "missing cursor for key {key}");
            assert_eq!(loaded.unwrap().cursor_key, *key);
        }
    }

    // ==========================================================================
    // Persistence across instances -- values survive a fresh constructor
    // ==========================================================================

    #[tokio::test]
    async fn test_persistence_new_instance_sees_prior_writes() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap().to_string();

        // Write with first instance, then drop it
        {
            let store = FileCursorStore::new(&dir);
            let mut cursor = make_cursor("aws.config");
            cursor.last_fetch_records = 999;
            cursor.api_cursor = Some("persist-me".to_string());
            store.set("aws.config", &cursor).await.unwrap();
        }

        // Second instance reads from the same directory
        {
            let store = FileCursorStore::new(&dir);
            let loaded = store.get("aws.config").await.unwrap().unwrap();
            assert_eq!(loaded.cursor_key, "aws.config");
            assert_eq!(loaded.last_fetch_records, 999);
            assert_eq!(loaded.api_cursor.as_deref(), Some("persist-me"));
        }
    }

    // ==========================================================================
    // Nested directory creation -- FileCursorStore::new() calls create_dir_all
    // ==========================================================================

    #[tokio::test]
    async fn test_new_creates_nested_parent_directories() {
        let tmp = TempDir::new().unwrap();
        let nested = tmp
            .path()
            .join("deeply")
            .join("nested")
            .join("cursor-store");
        assert!(
            !nested.exists(),
            "pre-condition: nested path does not exist"
        );

        let store = FileCursorStore::new(nested.to_str().unwrap());
        assert!(nested.exists(), "new() must create the nested directory");
        assert!(nested.is_dir(), "created path must be a directory");

        // Store must be usable for writes
        store
            .set("nested.source", &make_cursor("nested.source"))
            .await
            .unwrap();
        assert!(
            nested.join("nested.source.cursor.json").exists(),
            "cursor file must be written under the created directory"
        );
    }

    // ==========================================================================
    // Special characters in keys: dots, hyphens, underscores
    // ==========================================================================

    #[tokio::test]
    async fn test_keys_with_dots_hyphens_underscores() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap());

        let keys = [
            "simple",
            "with.dots.in.key",
            "with-hyphens-in-key",
            "with_underscores_in_key",
            "mix.of-all_three.chars",
            "contoso-m365.m365.audit_log",
        ];

        for key in &keys {
            store.set(key, &make_cursor(key)).await.unwrap();
        }

        for key in &keys {
            let loaded = store.get(key).await.unwrap();
            assert!(
                loaded.is_some(),
                "cursor with key '{key}' should be retrievable"
            );
            // Filename must have been created for each
            let expected_file = tmp.path().join(format!("{key}.cursor.json"));
            assert!(
                expected_file.exists(),
                "expected cursor file {} to exist",
                expected_file.display()
            );
        }
    }

    /// A write's disk work runs on the blocking pool, so a slow disk never holds
    /// the runtime thread: with the pool's only thread taken, the write waits.
    #[test]
    fn a_write_does_not_block_the_runtime_thread() {
        let tmp = TempDir::new().unwrap();
        let file = tmp.path().join("k.cursor.json");
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        runtime.block_on(async {
            let store = FileCursorStore::new(tmp.path().to_str().unwrap());
            let (release, held) = std::sync::mpsc::channel::<()>();
            let busy = tokio::task::spawn_blocking(move || held.recv());
            let cursor = make_cursor("k");
            let mut write = std::pin::pin!(store.set("k", &cursor));
            // Polled here, so disk work on this thread would show at once.
            for _ in 0..100 {
                assert!(futures::poll!(&mut write).is_pending());
                assert!(!file.exists());
                tokio::task::yield_now().await;
            }
            release.send(()).unwrap();
            busy.await.unwrap().unwrap();
            write.await.unwrap();
        });
        assert!(file.exists());
    }

    /// Writes of one key racing each other leave the file on the newest
    /// value the cache took, whichever write reaches the disk last.
    #[tokio::test]
    async fn racing_writes_of_one_key_leave_the_newest_value_on_disk() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap());
        let writes = (0..20_u64).map(|n| {
            let mut cursor = make_cursor("k");
            cursor.last_fetch_records = n;
            let store = &store;
            async move { store.set("k", &cursor).await }
        });
        for written in futures::future::join_all(writes).await {
            written.unwrap();
        }
        let on_disk: CursorValue = serde_json::from_str(
            &std::fs::read_to_string(tmp.path().join("k.cursor.json")).unwrap(),
        )
        .unwrap();
        assert_eq!(on_disk.last_fetch_records, 19);
    }
}
