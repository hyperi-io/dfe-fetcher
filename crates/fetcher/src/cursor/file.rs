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
//! In-memory cache serves reads without file I/O. Writes update the
//! cache then atomically and durably persist the individual file (write
//! and sync `.tmp`, rename, sync the directory) on the blocking pool, one
//! write per key at a time, each writing the key's newest cached value so
//! the file never ends on an older one. If the directory is not
//! writable, the store operates in
//! degraded mode -- cache works for the current process but state is
//! lost on restart.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use futures::future::BoxFuture;
use parking_lot::RwLock;
use tracing::{debug, info, warn};

use super::{CursorStore, CursorValue, normalize_cursor_key};
use dfe_fetcher_core::error::{Error, Result};

/// File extension for cursor files.
const CURSOR_EXTENSION: &str = "cursor.json";

/// Largest cursor file loaded at start. A cursor is one key and its mark.
const MAX_CURSOR_FILE_BYTES: u64 = 1024 * 1024;

/// Least time between two warnings that a write was not persisted: a
/// read-only store stays so for the life of the process.
const READ_ONLY_WARN_EVERY_MS: u64 = 60_000;

/// File-based cursor store -- one `.cursor.json` file per key in a directory.
pub struct FileCursorStore {
    directory: PathBuf,
    cache: RwLock<HashMap<String, CursorValue>>,
    /// One disk write per key at a time, held until the blocking write ends.
    writers: parking_lot::Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>,
    /// Writes started and not yet on disk.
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
    /// is not writable, falls back to read-only mode.
    ///
    /// # Errors
    ///
    /// Returns an error when the directory cannot be created.
    pub fn new(directory: &str) -> Result<Self> {
        let dir_path = PathBuf::from(directory);

        // Create directory if needed
        if let Err(e) = std::fs::create_dir_all(&dir_path) {
            warn!(
                directory,
                error = %e,
                "Cursor directory not writable, operating in read-only mode"
            );
            return Ok(Self {
                directory: dir_path,
                cache: RwLock::new(HashMap::new()),
                writers: parking_lot::Mutex::new(HashMap::new()),
                pending: Arc::default(),
                read_only: true,
                read_only_warned_at: std::sync::atomic::AtomicU64::new(0),
            });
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
                if let Ok(meta) = entry.metadata()
                    && meta.len() > MAX_CURSOR_FILE_BYTES
                {
                    warn!(
                        path = %path.display(),
                        bytes = meta.len(),
                        "Skipping oversized cursor file"
                    );
                    continue;
                }

                match std::fs::read_to_string(&path) {
                    Ok(content) => match serde_json::from_str::<CursorValue>(&content) {
                        Ok(cursor) => {
                            let key = normalize_cursor_key(&cursor.cursor_key);
                            debug!(key, path = %path.display(), "Loaded cursor");
                            cache.insert(key, cursor);
                        }
                        Err(e) => {
                            warn!(
                                path = %path.display(),
                                error = %e,
                                "Skipping malformed cursor file"
                            );
                        }
                    },
                    Err(e) => {
                        warn!(
                            path = %path.display(),
                            error = %e,
                            "Failed to read cursor file"
                        );
                    }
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

        Ok(Self {
            directory: dir_path,
            cache: RwLock::new(cache),
            writers: parking_lot::Mutex::new(HashMap::new()),
            pending: Arc::default(),
            read_only,
            read_only_warned_at: std::sync::atomic::AtomicU64::new(0),
        })
    }

    /// Build the file path for a cursor key.
    ///
    /// Key `contoso-m365.m365` -> `contoso-m365.m365.cursor.json`
    fn cursor_path(&self, normalised_key: &str) -> PathBuf {
        self.directory
            .join(format!("{normalised_key}.{CURSOR_EXTENSION}"))
    }

    /// The temp file a cursor is written to before the rename: the cursor path
    /// with `.tmp` appended. Appending, not `with_extension`, because keys carry
    /// dots and `with_extension` would swap only the trailing `json`.
    fn tmp_path(&self, normalised_key: &str) -> PathBuf {
        self.directory
            .join(format!("{normalised_key}.{CURSOR_EXTENSION}.tmp"))
    }

    /// Cursor writes started and not yet on disk, for a caller that must know
    /// every commit has landed before it reads the files.
    #[must_use]
    pub fn pending_writes(&self) -> usize {
        self.pending.load(std::sync::atomic::Ordering::Acquire)
    }

    /// The write lock of one key.
    fn writer(&self, normalised_key: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut writers = self.writers.lock();
        Arc::clone(writers.entry(normalised_key.to_owned()).or_default())
    }

    /// Persist the key's newest cached value atomically and durably on the
    /// blocking pool: write `.tmp` and sync it, rename it over the cursor
    /// file, then sync the directory, so a crash leaves either the old cursor
    /// or the new one and never an empty file that reads as a cold start.
    ///
    /// The key's write lock moves into the blocking task, so a caller that is
    /// cancelled mid-write still leaves the next writer waiting for this one.
    async fn persist_one(&self, normalised_key: &str) -> Result<()> {
        let _pending = Pending::start(&self.pending);
        let turn = self.writer(normalised_key).lock_owned().await;
        let Some(value) = self.cache.read().get(normalised_key).cloned() else {
            return Ok(());
        };
        let json = serde_json::to_string_pretty(&value)
            .map_err(|e| Error::Cursor(format!("failed to serialise cursor: {e}")))?;
        let path = self.cursor_path(normalised_key);
        let tmp_path = self.tmp_path(normalised_key);
        let directory = self.directory.clone();
        tokio::task::spawn_blocking(move || {
            let _turn = turn;
            persist_durably(&tmp_path, &path, &directory, &json)
        })
        .await
        .map_err(|e| Error::Cursor(format!("cursor write task failed: {e}")))?
    }

    /// Remove a cursor file from disk on the blocking pool, under the key's
    /// write lock so a write in flight cannot put it back after.
    async fn remove_file(&self, normalised_key: &str) {
        let turn = self.writer(normalised_key).lock_owned().await;
        let path = self.cursor_path(normalised_key);
        let removed = tokio::task::spawn_blocking(move || {
            let _turn = turn;
            std::fs::remove_file(&path).map_err(|e| (path, e))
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

/// Counts one write as pending until it is dropped.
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

/// Write `json` to `tmp` and sync it, rename `tmp` over `path`, then sync
/// `directory` so the rename itself survives a crash.
fn persist_durably(tmp: &Path, path: &Path, directory: &Path, json: &str) -> Result<()> {
    write_synced(tmp, json.as_bytes()).map_err(|e| {
        let _ = std::fs::remove_file(tmp);
        Error::Cursor(format!(
            "failed to write cursor temp file '{}': {e}",
            tmp.display()
        ))
    })?;

    std::fs::rename(tmp, path).map_err(|e| {
        let _ = std::fs::remove_file(tmp);
        Error::Cursor(format!(
            "failed to rename '{}' -> '{}': {e}",
            tmp.display(),
            path.display()
        ))
    })?;

    sync_directory(directory).map_err(|e| {
        Error::Cursor(format!(
            "failed to sync cursor directory '{}': {e}",
            directory.display()
        ))
    })
}

/// Create `path`, write `bytes` and sync them to disk before returning.
fn write_synced(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;

    let mut file = std::fs::File::create(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

/// Sync a directory's entries, so a rename inside it is durable.
#[cfg(unix)]
fn sync_directory(directory: &Path) -> std::io::Result<()> {
    std::fs::File::open(directory)?.sync_all()
}

/// `File::open` refuses a directory on Windows, which is not a deployment target.
#[cfg(not(unix))]
fn sync_directory(_directory: &Path) -> std::io::Result<()> {
    Ok(())
}

impl CursorStore for FileCursorStore {
    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<CursorValue>>> {
        Box::pin(async move {
            let normalised = normalize_cursor_key(key);
            let cache = self.cache.read();
            Ok(cache.get(&normalised).cloned())
        })
    }

    fn set<'a>(&'a self, key: &'a str, value: &'a CursorValue) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let normalised = normalize_cursor_key(key);

            {
                let mut cache = self.cache.write();
                cache.insert(normalised.clone(), value.clone());
            }

            if self.read_only {
                if scalo::logger::log_debounced(&self.read_only_warned_at, READ_ONLY_WARN_EVERY_MS)
                {
                    warn!(
                        key,
                        "Cursor store is read-only, cache updated but not persisted to disk \
                         (logged at most once a minute)"
                    );
                }
                return Ok(());
            }

            self.persist_one(&normalised).await?;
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

            {
                let mut cache = self.cache.write();
                cache.remove(&normalised);
            }

            if !self.read_only {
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
        let store = FileCursorStore::new(tmp.path().to_str().unwrap()).unwrap();

        let cursor = make_cursor("aws.cloudtrail");
        store.set("aws.cloudtrail", &cursor).await.unwrap();

        let loaded = store.get("aws.cloudtrail").await.unwrap();
        assert!(loaded.is_some());
        assert_eq!(loaded.unwrap().cursor_key, "aws.cloudtrail");
    }

    #[tokio::test]
    async fn test_get_nonexistent() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap()).unwrap();
        assert!(store.get("nonexistent").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn test_delete() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap()).unwrap();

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
        let store = FileCursorStore::new(tmp.path().to_str().unwrap()).unwrap();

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
            let store = FileCursorStore::new(dir).unwrap();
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
            let store = FileCursorStore::new(dir).unwrap();
            assert!(store.get("aws.cloudtrail").await.unwrap().is_some());
            assert!(store.get("azure.sentinel").await.unwrap().is_some());
            assert!(store.get("nonexistent").await.unwrap().is_none());
        }
    }

    #[tokio::test]
    async fn test_key_normalisation() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap()).unwrap();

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
        let store = FileCursorStore::new("/proc/nonexistent/cursors").unwrap();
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
        let store = FileCursorStore::new("/proc/nonexistent/cursors").unwrap();

        // set() doesn't panic -- updates cache only
        let cursor = make_cursor("test.key");
        store.set("test.key", &cursor).await.unwrap();

        // get() returns from cache even in read-only mode
        assert!(store.get("test.key").await.unwrap().is_some());
    }

    /// The temp file is the cursor file's own path with `.tmp` appended. A
    /// directory squatting on that exact path makes the write fail, which is the
    /// only way to observe where the store writes before it renames.
    #[tokio::test]
    async fn test_temp_file_is_the_cursor_path_plus_tmp() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap()).unwrap();
        let blocked = tmp.path().join("gcp.audit.cursor.json.tmp");
        std::fs::create_dir(&blocked).unwrap();

        let err = store
            .set("gcp.audit", &make_cursor("gcp.audit"))
            .await
            .expect_err("set() must write its temp file at gcp.audit.cursor.json.tmp")
            .to_string();

        assert!(
            err.contains("gcp.audit.cursor.json.tmp"),
            "error must name the temp path it could not write: {err}"
        );
        assert!(
            !tmp.path().join("gcp.audit.cursor.json").exists(),
            "a failed temp write must not produce a cursor file"
        );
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
        let store = FileCursorStore::new(tmp.path().to_str().unwrap()).unwrap();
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
        assert!(err.contains("failed to sync cursor directory"), "{err}");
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
        let store = FileCursorStore::new(tmp.path().to_str().unwrap()).unwrap();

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
        let store = FileCursorStore::new(tmp.path().to_str().unwrap()).unwrap();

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
    async fn test_corrupted_file_skipped_on_load() {
        let tmp = TempDir::new().unwrap();
        let dir = tmp.path().to_str().unwrap();

        // Write a valid cursor
        {
            let store = FileCursorStore::new(dir).unwrap();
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

        // Load again -- should not panic, should skip corrupt file
        let store = FileCursorStore::new(dir).unwrap();
        assert!(
            store.get("good.key").await.unwrap().is_some(),
            "valid cursor should survive"
        );
        assert!(
            store.get("bad.key").await.unwrap().is_none(),
            "corrupt cursor should be skipped"
        );
    }

    #[tokio::test]
    async fn test_cursor_file_deleted_mid_operation() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap()).unwrap();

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
        let store = FileCursorStore::new(dir.to_str().unwrap()).unwrap();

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
        let store = FileCursorStore::new(tmp.path().to_str().unwrap()).unwrap();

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
        let store = FileCursorStore::new(tmp.path().to_str().unwrap()).unwrap();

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
        let store = FileCursorStore::new(tmp.path().to_str().unwrap()).unwrap();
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
        let store = FileCursorStore::new(tmp.path().to_str().unwrap()).unwrap();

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
            let store = FileCursorStore::new(&dir).unwrap();
            let mut cursor = make_cursor("aws.config");
            cursor.last_fetch_records = 999;
            cursor.api_cursor = Some("persist-me".to_string());
            store.set("aws.config", &cursor).await.unwrap();
        }

        // Second instance reads from the same directory
        {
            let store = FileCursorStore::new(&dir).unwrap();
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

        let store = FileCursorStore::new(nested.to_str().unwrap()).unwrap();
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
        let store = FileCursorStore::new(tmp.path().to_str().unwrap()).unwrap();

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

    /// A write's disk work runs off the runtime thread: its temp file is a
    /// FIFO with no reader, which blocks the open until one arrives, and a
    /// second task on the same single-threaded runtime still runs meanwhile.
    #[cfg(unix)]
    #[test]
    fn a_write_does_not_block_the_runtime_thread() {
        use std::io::Read as _;

        let tmp = TempDir::new().unwrap();
        let fifo = tmp.path().join("k.cursor.json.tmp");
        let made = std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap();
        assert!(made.success());
        let store =
            std::sync::Arc::new(FileCursorStore::new(tmp.path().to_str().unwrap()).unwrap());
        let (ran, ran_rx) = std::sync::mpsc::channel();
        let runtime = std::thread::spawn({
            let store = std::sync::Arc::clone(&store);
            move || {
                let rt = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async move {
                    let write = tokio::spawn({
                        let store = std::sync::Arc::clone(&store);
                        async move { store.set("k", &make_cursor("k")).await }
                    });
                    tokio::task::yield_now().await;
                    ran.send(()).unwrap();
                    write.await.unwrap()
                })
            }
        });

        // Bounded so a blocked runtime fails the test rather than hanging it.
        let other_task_ran = ran_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .is_ok();
        let mut written = String::new();
        std::fs::File::open(&fifo)
            .unwrap()
            .read_to_string(&mut written)
            .unwrap();
        // A FIFO refuses the sync (EINVAL), so the write's own result says
        // nothing here; the bytes reaching the reader do.
        let _ = runtime.join().unwrap();

        assert!(
            other_task_ran,
            "the runtime thread was free while the write waited on disk"
        );
        assert!(written.contains("\"cursor_key\": \"k\""), "{written}");
    }

    /// Writes of one key racing each other leave the file on the newest
    /// value the cache took, whichever write reaches the disk last.
    #[tokio::test]
    async fn racing_writes_of_one_key_leave_the_newest_value_on_disk() {
        let tmp = TempDir::new().unwrap();
        let store = FileCursorStore::new(tmp.path().to_str().unwrap()).unwrap();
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
