// Project:   dfe-fetcher
// File:      crates/fetcher/src/config/signed_files.rs
// Purpose:   Settings for reading remote sites' signed files
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The `signed_files` section: the folder remote sites' signed files arrive in.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Read;
use std::path::{Component, Path, PathBuf};

use rustls::pki_types::SubjectPublicKeyInfoDer;
use rustls::pki_types::pem::PemObject;
use scalo::dlq::{DlqConfig, DlqMode};
use scalo::transport::signed_files::SignedFilesListenConfig;
use serde::{Deserialize, Serialize};

use crate::error::{Error, Result};
use crate::signed_files::record::MAX_STAMP;

const GENERATION: &str =
    "must be the generation as the site's file names have it, a lowercase UUID";

/// The most bytes in a record a site relays, as dfe-receiver has it.
pub const MAX_RECORD: usize = 900 * 1024;

/// The folder under the state for the key files written from `public_keys`.
const KEYS: &str = "keys";
/// The folder under the state with a folder for each site's reader.
const SITES: &str = "sites";

/// The most bytes read of a site's key file, room for 17 keys.
const MAX_KEY_FILE: u64 = 64 * 1024;
/// How the DER of an ML-DSA-87 public key starts. Any 2592 bytes after it are a
/// key.
const KEY_START: [u8; 22] = [
    0x30, 0x82, 0x0a, 0x32, 0x30, 0x0b, 0x06, 0x09, 0x60, 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x03,
    0x13, 0x03, 0x82, 0x0a, 0x21, 0x00,
];
const KEY_BYTES: usize = KEY_START.len() + 2592;

/// The public keys of each site in PEM, read once.
pub type SiteKeys = BTreeMap<String, Vec<u8>>;

/// Reads the numbered, signed files a dfe-receiver at a remote site writes.
#[derive(Debug, Clone, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct SignedFilesConfig {
    /// Read the folder. Off by default.
    pub enabled: bool,

    /// The folder the files arrive in, never written to.
    pub path: PathBuf,

    /// Where the reader keeps what it has read, and a copy of each file being
    /// read. One reader to a directory, on a volume that outlives the pod.
    /// Unset, `signed-files` under `cursor.directory`.
    pub state_path: Option<PathBuf>,

    /// The sites whose files are read, by name: 1 to 64 of `a-z`, `0-9` and `-`.
    pub sites: BTreeMap<String, SignedSite>,

    /// How long after the reader hears of a file it counts as missing, in
    /// milliseconds.
    #[schemars(range(min = 1))]
    pub settle_ms: u64,

    /// How old a site's newest list can be before the site counts as quiet, in
    /// milliseconds.
    #[schemars(range(min = 1))]
    pub quiet_ms: u64,

    /// Files of one site read at once. The state's volume needs room for a copy
    /// of that many files a site.
    #[schemars(range(min = 1, max = 512))]
    pub max_open_files: usize,

    /// The largest record, as a line of its file. Never below the site's own.
    #[schemars(range(min = 1024, max = 1_073_741_824))]
    pub max_record_bytes: usize,
}

/// One remote site: its keys and what it may write.
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct SignedSite {
    /// The file of the site's ML-DSA-87 public keys in PEM, more than one while
    /// a key is replaced. Exactly one of this and `public_keys` is set.
    pub public_keys_file: PathBuf,

    /// The keys themselves, one PEM text each.
    pub public_keys: Vec<String>,

    /// The orgs the site may write to, each listed once.
    pub writes: Vec<SignedSiteWrites>,

    /// Missing files the reader stops reporting.
    pub closed_gaps: Vec<ClosedGap>,

    /// The generation to accept once the site's sender has started again.
    pub accept_generation: Option<String>,
}

/// One org a site may write to.
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct SignedSiteWrites {
    /// The org, as the record's `_org_id` has it.
    pub org: String,

    /// The sources allowed for the org, as the record's `_source` has them.
    pub sources: Vec<String>,
}

/// A run of missing files the site no longer has.
#[derive(Debug, Clone, Default, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(default, deny_unknown_fields)]
pub struct ClosedGap {
    /// The generation in the files' names.
    pub generation: String,

    /// The first number missing.
    pub first: u64,

    /// The last number missing.
    pub last: u64,

    /// The reason, kept with the gap.
    pub why: String,
}

impl Default for SignedFilesConfig {
    fn default() -> Self {
        let scalo = SignedFilesListenConfig::default();
        Self {
            enabled: false,
            path: PathBuf::new(),
            state_path: None,
            sites: BTreeMap::new(),
            settle_ms: scalo.settle_ms,
            quiet_ms: scalo.quiet_ms,
            max_open_files: 2,
            max_record_bytes: scalo.max_record_bytes,
        }
    }
}

impl SignedFilesConfig {
    /// scalo's settings for the reader of the site `name`, which reads no other
    /// site. `cursor_directory` holds the state where `state_path` is unset.
    ///
    /// # Errors
    ///
    /// Names `state_path` when neither says where the state goes.
    pub fn listen(&self, cursor_directory: &str, name: &str) -> Result<SignedFilesListenConfig> {
        let state = self.state_directory(cursor_directory)?;
        let keys = keys_file(&state, name);
        let mut listen = SignedFilesListenConfig::default();
        listen.path.clone_from(&self.path);
        listen.state_path = state.join(SITES).join(name);
        listen.sites = [(name.to_owned(), keys)].into();
        listen.settle_ms = self.settle_ms;
        listen.quiet_ms = self.quiet_ms;
        // scalo lets one site have half of a reader's files open.
        listen.max_open_files = self.max_open_files.saturating_mul(2);
        listen.max_record_bytes = self.max_record_bytes;
        Ok(listen)
    }

    /// Write each site's keys to the file [`Self::listen`] names for it.
    ///
    /// # Errors
    ///
    /// Names the file that can't be written.
    pub fn write_keys(&self, cursor_directory: &str, keys: &SiteKeys) -> Result<()> {
        let state = self.state_directory(cursor_directory)?;
        for (name, pem) in keys {
            let file = keys_file(&state, name);
            std::fs::create_dir_all(state.join(KEYS))
                .and_then(|()| std::fs::write(&file, pem))
                .map_err(|e| {
                    let file = file.display();
                    Error::Config(format!("signed_files: `{file}` can't be written: {e}"))
                })?;
        }
        Ok(())
    }

    /// The keys of every site.
    ///
    /// # Errors
    ///
    /// Names the setting that holds no ML-DSA-87 public key or can't be read, or
    /// the two sites that hold the same one.
    pub fn read_keys(&self) -> Result<SiteKeys> {
        let mut owners: HashMap<Vec<u8>, &str> = HashMap::new();
        let mut all = SiteKeys::new();
        for (name, site) in &self.sites {
            let (pem, keys) = site.read_keys(name)?;
            for key in keys {
                if let Some(other) = owners.insert(key, name)
                    && other != name
                {
                    let why = format!("`{other}` and `{name}` hold the same public key");
                    return refuse("sites", &why);
                }
            }
            all.insert(name.clone(), pem);
        }
        Ok(all)
    }

    /// The digest that moves with any setting here and with `keys`.
    ///
    /// # Errors
    ///
    /// Returns an error when a setting can't be written out.
    pub fn fingerprint(&self, keys: &SiteKeys) -> Result<u64> {
        crate::scheduler::fingerprint(&(self, keys))
            .map_err(|e| Error::Config(format!("signed_files cannot be read: {e}")))
    }

    /// Refuse an enabled section the reader can't run on.
    pub(super) fn validate(&self, cursor_directory: &str, dlq: &DlqConfig) -> Result<()> {
        if !self.enabled {
            return Ok(());
        }
        if self.path.as_os_str().is_empty() {
            return refuse("path", "is required: the folder the files arrive in");
        }
        let state = self.state_directory(cursor_directory)?;
        let (real_state, incoming) = (real_path(&state)?, real_path(&self.path)?);
        if real_state.starts_with(&incoming) || incoming.starts_with(&real_state) {
            let (state, path) = (state.display(), self.path.display());
            let why = format!("`{state}` is, holds or is inside signed_files.path `{path}`");
            return refuse("state_path", &why);
        }
        // scalo has the same limits, and its check isn't public.
        for (key, value) in [("settle_ms", self.settle_ms), ("quiet_ms", self.quiet_ms)] {
            if value == 0 {
                return refuse(key, "must be above 0");
            }
        }
        if !(1..=512).contains(&self.max_open_files) {
            return refuse("max_open_files", "must be 1 to 512");
        }
        if !(1024..=1 << 30).contains(&self.max_record_bytes) {
            return refuse("max_record_bytes", "must be 1024 to 1073741824");
        }
        if self.sites.is_empty() {
            return refuse("sites", "is required: name each site whose files are read");
        }
        self.sites
            .iter()
            .try_for_each(|(name, site)| site.validate(name))?;
        self.read_keys()?;
        validate_dlq(dlq, self.largest_letter())
    }

    /// The largest dead letter: a record as long as scalo delivers, stamped.
    pub(crate) fn largest_letter(&self) -> usize {
        self.max_record_bytes.saturating_add(MAX_STAMP)
    }

    fn state_directory(&self, cursor_directory: &str) -> Result<PathBuf> {
        match &self.state_path {
            Some(path) if !path.as_os_str().is_empty() => Ok(path.clone()),
            _ if !cursor_directory.is_empty() => {
                Ok(Path::new(cursor_directory).join("signed-files"))
            }
            _ => refuse(
                "state_path",
                "is required while cursor.directory is unset: a directory on a volume that \
                 outlives the pod",
            ),
        }
    }
}

impl SignedSite {
    fn validate(&self, name: &str) -> Result<()> {
        let is_site = (1..=64).contains(&name.len())
            && name
                .bytes()
                .all(|b| matches!(b, b'a'..=b'z' | b'0'..=b'9' | b'-'));
        if !is_site {
            let why = format!("`{name}` must be 1 to 64 of a-z, 0-9 and -");
            return refuse("sites", &why);
        }
        let refuse = |key: &str, why: &str| refuse(&format!("sites.{name}.{key}"), why);

        match (
            self.public_keys_file.as_os_str().is_empty(),
            self.public_keys.is_empty(),
        ) {
            (true, true) => {
                return refuse(
                    "public_keys_file",
                    "is required, or the keys in public_keys",
                );
            }
            (false, false) => {
                return refuse("public_keys", "can't be set beside public_keys_file");
            }
            _ => {}
        }
        if let Some(at) = self.public_keys.iter().position(|key| !is_one_key(key)) {
            let why = "must be one ML-DSA-87 public key in PEM";
            return refuse(&format!("public_keys[{at}]"), why);
        }

        if self.writes.is_empty() {
            return refuse(
                "writes",
                "is required: the orgs and sources the site may write",
            );
        }
        let mut orgs = HashSet::new();
        for (at, SignedSiteWrites { org, sources }) in self.writes.iter().enumerate() {
            if org.is_empty() {
                return refuse(&format!("writes[{at}].org"), "is required");
            }
            if !orgs.insert(org) {
                let why = format!("`{org}` is listed twice, so put its sources in one entry");
                return refuse(&format!("writes[{at}].org"), &why);
            }
            if sources.is_empty() || sources.iter().any(String::is_empty) {
                let key = format!("writes[{at}].sources");
                return refuse(&key, "must name at least one source, and none can be empty");
            }
        }

        for (at, gap) in self.closed_gaps.iter().enumerate() {
            let key = |field: &str| format!("closed_gaps[{at}].{field}");
            if !is_generation(&gap.generation) {
                return refuse(&key("generation"), GENERATION);
            }
            if gap.first == 0 || gap.first > gap.last {
                return refuse(&key("first"), "must be 1 or more, and not over `last`");
            }
            if gap.why.trim().is_empty() {
                return refuse(&key("why"), "is required: the reason the files won't come");
            }
        }
        if let Some(generation) = &self.accept_generation
            && !is_generation(generation)
        {
            return refuse("accept_generation", GENERATION);
        }
        Ok(())
    }

    /// The site's keys in PEM and each in DER. The path stays out of an error, as
    /// a key can be pasted there.
    fn read_keys(&self, name: &str) -> Result<(Vec<u8>, Vec<Vec<u8>>)> {
        let refuse = |key: &str, why: &str| refuse(&format!("sites.{name}.{key}"), why);
        let (key, pem) = if self.public_keys_file.as_os_str().is_empty() {
            ("public_keys", self.public_keys.join("\n").into_bytes())
        } else {
            match off_the_runtime(|| read_key_file(&self.public_keys_file)) {
                Ok(pem) => ("public_keys_file", pem),
                Err(e) => return refuse("public_keys_file", &format!("can't be read: {e}")),
            }
        };
        match public_keys(&pem) {
            Some(keys) => Ok((pem, keys)),
            None => refuse(key, "must hold ML-DSA-87 public keys in PEM, and no other"),
        }
    }
}

/// Run `read`, which can block, with this thread's other tasks moved off it.
fn off_the_runtime<T>(read: impl FnOnce() -> T) -> T {
    match tokio::runtime::Handle::try_current().map(|on| on.runtime_flavor()) {
        Ok(tokio::runtime::RuntimeFlavor::MultiThread) => tokio::task::block_in_place(read),
        _ => read(),
    }
}

fn read_key_file(path: &Path) -> std::io::Result<Vec<u8>> {
    // An open of a pipe waits for its writer.
    if !std::fs::metadata(path)?.is_file() {
        return Err(std::io::Error::other("it's not a file"));
    }
    let mut pem = Vec::new();
    let file = std::fs::File::open(path)?;
    file.take(MAX_KEY_FILE + 1).read_to_end(&mut pem)?;
    if pem.len() as u64 > MAX_KEY_FILE {
        return Err(std::io::Error::other("it's over 64 KiB"));
    }
    Ok(pem)
}

/// Each public key of `pem` in DER, `None` where one isn't ML-DSA-87 or there is
/// none. The parser's error can quote the text, so it's dropped.
fn public_keys(pem: &[u8]) -> Option<Vec<Vec<u8>>> {
    let keys = SubjectPublicKeyInfoDer::pem_slice_iter(pem)
        .map(|key| {
            let key = key.ok()?.to_vec();
            (key.len() == KEY_BYTES && key.starts_with(&KEY_START)).then_some(key)
        })
        .collect::<Option<Vec<Vec<u8>>>>()?;
    (!keys.is_empty()).then_some(keys)
}

/// Refuse a dead-letter queue that would cut or lose a letter of `largest` bytes.
fn validate_dlq(dlq: &DlqConfig, largest: usize) -> Result<()> {
    let refuse = |key: &str, why: &str| {
        Err(Error::Config(format!(
            "dlq.{key} {why} while signed_files is enabled, so that a dead letter keeps a site's \
             record whole"
        )))
    };
    if !dlq.enabled {
        return refuse("enabled", "has to be true");
    }
    if !dlq.file.enabled {
        return refuse("file.enabled", "has to be true");
    }
    if !dlq.file.write.durable {
        return refuse("file.durable", "has to be true");
    }
    if dlq.mode == DlqMode::KafkaOnly {
        return refuse("mode", "can't be kafka_only");
    }
    if dlq.max_payload_bytes.is_some_and(|most| most < largest) {
        let why = format!(
            "has to be {largest} or more, signed_files.max_record_bytes and {MAX_STAMP} for the \
             stamps,"
        );
        return refuse("max_payload_bytes", &why);
    }
    Ok(())
}

/// The largest letter a queue built on `dlq` keeps whole, 0 for none. With no
/// cap set, Kafka can take the start of one beside a file that fails.
pub(crate) fn largest_kept_whole(dlq: &DlqConfig) -> usize {
    let files_alone = !dlq.kafka.enabled || dlq.mode == DlqMode::FileOnly;
    if validate_dlq(dlq, 0).is_err() {
        return 0;
    }
    match dlq.max_payload_bytes {
        Some(most) => most,
        None if files_alone => usize::MAX,
        None => 0,
    }
}

fn keys_file(state: &Path, site: &str) -> PathBuf {
    state.join(KEYS).join(format!("{site}.pub"))
}

/// Whether `text` is one public key in PEM and nothing else.
fn is_one_key(text: &str) -> bool {
    let is_alone = text
        .trim()
        .strip_prefix("-----BEGIN PUBLIC KEY-----")
        .and_then(|rest| rest.strip_suffix("-----END PUBLIC KEY-----"))
        .is_some_and(|body| !body.contains("-----"));
    is_alone && public_keys(text.as_bytes()).is_some_and(|keys| keys.len() == 1)
}

fn is_generation(text: &str) -> bool {
    text.len() == 36
        && text.bytes().enumerate().all(|(at, b)| match at {
            8 | 13 | 18 | 23 => b == b'-',
            _ => matches!(b, b'0'..=b'9' | b'a'..=b'f'),
        })
}

/// `path` with every link in it followed, whether or not its end exists yet.
fn real_path(path: &Path) -> Result<PathBuf> {
    let absolute = std::path::absolute(path).map_err(|e| {
        let path = path.display();
        Error::Config(format!("signed_files: `{path}` can't be read: {e}"))
    })?;
    let mut real = PathBuf::new();
    for part in absolute.components() {
        if part == Component::ParentDir {
            real.pop();
        } else {
            real.push(part);
        }
        if let Ok(target) = real.canonicalize() {
            real = target;
        }
    }
    Ok(real)
}

fn refuse<T>(key: &str, why: &str) -> Result<T> {
    Err(Error::Config(format!("signed_files.{key} {why}")))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use scalo::transport::{SignedFileReceiver, TransportBase};
    use serde_json::{Value, json};

    use super::*;
    use crate::config::Config;

    const START: &str = "0198c0de-0000-7000-8000-00000000000a";

    /// A key that `fill` tells from another.
    fn key(fill: u8) -> String {
        let der = [&KEY_START[..], &[fill; 2592]].concat();
        let body = base64::Engine::encode(&base64::prelude::BASE64_STANDARD, der);
        format!("-----BEGIN PUBLIC KEY-----\n{body}\n-----END PUBLIC KEY-----\n")
    }

    /// A config `validate` takes, over a folder and a key file in `dir`.
    fn good(dir: &Path) -> Value {
        std::fs::create_dir_all(dir.join("incoming")).unwrap();
        std::fs::write(dir.join("north-1.pub"), key(1)).unwrap();
        json!({
            "kafka": {"brokers": ["localhost:9092"]},
            "dlq": {"max_payload_bytes": 17 * 1024 * 1024, "file": {"durable": true}},
            "signed_files": {
                "enabled": true,
                "path": dir.join("incoming"),
                "state_path": dir.join("state"),
                "sites": {"north-1": {
                    "public_keys_file": dir.join("north-1.pub"),
                    "writes": [{"org": "acme", "sources": ["web", "dns"]}],
                    "closed_gaps": [
                        {"generation": START, "first": 3, "last": 3, "why": "disk lost"},
                    ],
                    "accept_generation": START,
                }},
            },
        })
    }

    fn load(config: Value) -> std::result::Result<Config, String> {
        let config: Config = serde_json::from_value(config).map_err(|e| e.to_string())?;
        config.validate().map_err(|e| e.to_string())?;
        Ok(config)
    }

    fn section(config: Value) -> SignedFilesConfig {
        load(config).expect("a good config").signed_files
    }

    /// The settings of each site's reader.
    fn listen(
        section: &SignedFilesConfig,
        cursors: &str,
    ) -> BTreeMap<String, SignedFilesListenConfig> {
        let of = |name: &String| (name.clone(), section.listen(cursors, name).unwrap());
        section.sites.keys().map(of).collect()
    }

    #[test]
    fn a_section_the_reader_cannot_run_on_is_refused_by_key() {
        type Change = fn(&mut Value, &Path);
        let section: &[(&str, Change)] = &[
            ("signed_files.path is required", |s, _| {
                s["path"] = json!("");
            }),
            ("signed_files.state_path is required", |s, _| {
                s["state_path"] = json!(null);
            }),
            ("signed_files.state_path is required", |s, _| {
                s["state_path"] = json!("");
            }),
            ("signed_files.state_path `", |s, dir| {
                s["state_path"] = json!(dir.join("incoming"));
            }),
            ("signed_files.state_path `", |s, dir| {
                s["state_path"] = json!(dir.join("incoming/new/state"));
            }),
            ("signed_files.state_path `", |s, dir| {
                s["state_path"] = json!(dir.join("new/../incoming/state"));
            }),
            ("signed_files.state_path `", |s, dir| {
                std::os::unix::fs::symlink(dir.join("incoming"), dir.join("link")).unwrap();
                s["state_path"] = json!(dir.join("link/state"));
            }),
            ("signed_files.state_path `", |s, dir| {
                s["state_path"] = json!(dir);
            }),
            ("signed_files.state_path `", |s, dir| {
                std::os::unix::fs::symlink(dir, dir.join("up")).unwrap();
                s["state_path"] = json!(dir.join("up"));
            }),
            ("signed_files.settle_ms ", |s, _| s["settle_ms"] = json!(0)),
            ("signed_files.quiet_ms ", |s, _| s["quiet_ms"] = json!(0)),
            ("signed_files.max_open_files ", |s, _| {
                s["max_open_files"] = json!(0);
            }),
            ("signed_files.max_open_files ", |s, _| {
                s["max_open_files"] = json!(513);
            }),
            ("signed_files.max_record_bytes ", |s, _| {
                s["max_record_bytes"] = json!(1023);
            }),
            ("signed_files.max_record_bytes ", |s, _| {
                s["max_record_bytes"] = json!((1 << 30) + 1);
            }),
            (
                "`north-1` and `south-1` hold the same public key",
                |s, _| {
                    s["sites"]["south-1"] = s["sites"]["north-1"].clone();
                },
            ),
            (
                "`north-1` and `south-1` hold the same public key",
                |s, _| {
                    let mut south = s["sites"]["north-1"].clone();
                    south["public_keys_file"] = json!("");
                    south["public_keys"] = json!([key(2), key(1).replace('\n', "\r\n")]);
                    s["sites"]["south-1"] = south;
                },
            ),
            ("signed_files.sites is required", |s, _| {
                s["sites"] = json!({});
            }),
            ("signed_files.sites `North_1`", |s, _| {
                s["sites"]["North_1"] = s["sites"]["north-1"].clone();
            }),
            ("signed_files.sites ``", |s, _| {
                s["sites"][""] = s["sites"]["north-1"].clone();
            }),
            ("signed_files.sites `nnnn", |s, _| {
                s["sites"]["n".repeat(65)] = s["sites"]["north-1"].clone();
            }),
            ("unknown field `setle_ms`", |s, _| {
                s["setle_ms"] = json!(1);
            }),
        ];
        let site: &[(&str, Change)] = &[
            ("north-1.public_keys_file is required", |n, _| {
                n["public_keys_file"] = json!("");
            }),
            ("north-1.public_keys can't be set beside", |n, _| {
                n["public_keys"] = json!([key(1)]);
            }),
            ("north-1.public_keys[1] must be one ML-DSA-87", |n, _| {
                n["public_keys_file"] = json!("");
                n["public_keys"] = json!([key(1), "a key"]);
            }),
            ("north-1.public_keys[0] must be one ML-DSA-87", |n, _| {
                n["public_keys_file"] = json!("");
                n["public_keys"] = json!([key(1).replace("PUBLIC", "PRIVATE")]);
            }),
            ("north-1.public_keys[0] must be one ML-DSA-87", |n, _| {
                n["public_keys_file"] = json!("");
                n["public_keys"] = json!([key(1) + &key(2)]);
            }),
            ("north-1.public_keys[0] must be one ML-DSA-87", |n, _| {
                n["public_keys_file"] = json!("");
                n["public_keys"] = json!([key(1).replacen("MIIK", "MIIB", 1)]);
            }),
            ("north-1.public_keys_file can't be read", |n, dir| {
                n["public_keys_file"] = json!(dir.join("absent.pub"));
            }),
            (
                "north-1.public_keys_file can't be read: it's not",
                |n, dir| {
                    n["public_keys_file"] = json!(dir);
                },
            ),
            (
                "north-1.public_keys_file can't be read: it's over",
                |n, dir| {
                    std::fs::write(dir.join("long.pub"), key(1).repeat(20)).unwrap();
                    n["public_keys_file"] = json!(dir.join("long.pub"));
                },
            ),
            ("north-1.public_keys_file must hold", |n, dir| {
                std::fs::write(dir.join("other.pub"), "a key").unwrap();
                n["public_keys_file"] = json!(dir.join("other.pub"));
            }),
            ("north-1.writes is required", |n, _| {
                n["writes"] = json!([]);
            }),
            ("north-1.writes[0].org is required", |n, _| {
                n["writes"][0]["org"] = json!("");
            }),
            ("north-1.writes[1].org `acme` is listed twice", |n, _| {
                n["writes"] = json!([
                    {"org": "acme", "sources": ["web"]},
                    {"org": "acme", "sources": ["dns"]},
                ]);
            }),
            ("north-1.writes[0].sources", |n, _| {
                n["writes"][0]["sources"] = json!([]);
            }),
            ("north-1.writes[0].sources", |n, _| {
                n["writes"][0]["sources"] = json!(["web", ""]);
            }),
            ("north-1.closed_gaps[0].first", |n, _| {
                n["closed_gaps"][0]["first"] = json!(4);
            }),
            ("north-1.closed_gaps[0].first", |n, _| {
                n["closed_gaps"][0]["first"] = json!(0);
            }),
            ("north-1.closed_gaps[0].why", |n, _| {
                n["closed_gaps"] = json!([{"generation": START, "first": 3, "last": 3}]);
            }),
            ("north-1.closed_gaps[0].generation", |n, _| {
                n["closed_gaps"][0]["generation"] = json!("first");
            }),
            ("north-1.accept_generation", |n, _| {
                n["accept_generation"] = json!(START.to_uppercase());
            }),
        ];

        let dlq: &[(&str, Change)] = &[
            ("dlq.enabled ", |d, _| {
                d["enabled"] = json!(false);
            }),
            ("dlq.file.enabled ", |d, _| {
                d["file"]["enabled"] = json!(false);
            }),
            ("dlq.file.durable ", |d, _| {
                d["file"]["durable"] = json!(false);
            }),
            ("dlq.mode ", |d, _| {
                d["mode"] = json!("kafka_only");
            }),
            ("dlq.max_payload_bytes ", |d, _| {
                d["max_payload_bytes"] = json!(16 * 1024 * 1024 + MAX_STAMP - 1);
            }),
            ("dlq.max_payload_bytes ", |d, _| {
                *d = json!({"mode": "file_only", "max_payload_bytes": 1024, "file": {"durable": true}});
            }),
        ];

        let kafka: &[(&str, Change)] = &[("producer's acks is 0", |k, _| {
            k["producer"] = json!({"acks": "0"});
        })];

        let kafka = kafka.iter().map(|case| ("/kafka", case));
        let dlq = dlq.iter().map(|case| ("/dlq", case));
        let section = section.iter().map(|case| ("/signed_files", case));
        let site = site
            .iter()
            .map(|case| ("/signed_files/sites/north-1", case));
        let mut wrong: Vec<String> = Vec::new();
        for (at, (named, change)) in section.chain(site).chain(dlq).chain(kafka) {
            let dir = tempfile::tempdir().unwrap();
            let mut config = good(dir.path());
            load(config.clone()).expect("the config is good before the change");
            change(config.pointer_mut(at).unwrap(), dir.path());
            match load(config) {
                Ok(_) => wrong.push(format!("{named}: not refused")),
                Err(refused) if refused.contains(named) => {}
                Err(refused) => wrong.push(format!("{named}: {refused}")),
            }
        }
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    }

    #[test]
    fn a_dead_letter_queue_that_keeps_a_record_whole_is_taken() {
        for dlq in [
            json!({"max_payload_bytes": 16 * 1024 * 1024 + MAX_STAMP}),
            json!({"max_payload_bytes": null}),
            json!({"mode": "cascade"}),
            json!({"mode": "fan_out"}),
            json!({"mode": "file_only"}),
            json!({"kafka": {"enabled": false}}),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut config = good(dir.path());
            config["dlq"] = dlq.clone();
            config["dlq"]["file"] = json!({"durable": true});
            let config = load(config).unwrap_or_else(|refused| panic!("{dlq}: {refused}"));
            let most = config.runnable_dlq().max_payload_bytes;
            assert!(
                most.is_some_and(|most| most >= config.signed_files.largest_letter()),
                "{dlq}: {most:?}"
            );
        }
    }

    #[test]
    fn the_state_goes_under_the_cursor_directory_when_unset() {
        let dir = tempfile::tempdir().unwrap();
        let cursors = dir.path().join("cursors");
        let mut config = good(dir.path());
        config["signed_files"]["state_path"] = json!(null);
        config["cursor"] = json!({"directory": cursors});
        let listen = listen(&section(config.clone()), cursors.to_str().unwrap());
        assert_eq!(
            listen["north-1"].state_path,
            cursors.join("signed-files/sites/north-1")
        );

        config["cursor"] = json!({"directory": dir.path().join("incoming")});
        let refused = load(config).expect_err("the state would be in the folder");
        assert!(refused.contains("signed_files.state_path `"), "{refused}");
    }

    #[test]
    fn the_section_is_registered_off_by_default_and_unchecked_while_off() {
        let config = load(json!({})).expect("the default config");
        assert!(!config.signed_files.enabled);
        config.register_in_registry();
        assert!(scalo::config::registry::is_registered("signed_files"));
        load(json!({"signed_files": {"sites": {"Bad": {}}}})).expect("a section that is off");
    }

    #[test]
    fn listen_carries_every_setting_to_scalo() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = good(dir.path());
        for (key, value) in [
            ("settle_ms", 11),
            ("quiet_ms", 12),
            ("max_open_files", 13),
            ("max_record_bytes", 14_000),
        ] {
            config["signed_files"][key] = json!(value);
        }

        let mut expected = SignedFilesListenConfig::default();
        expected.path = dir.path().join("incoming");
        expected.state_path = dir.path().join("state/sites/north-1");
        expected.sites = [(
            "north-1".to_owned(),
            dir.path().join("state/keys/north-1.pub"),
        )]
        .into();
        expected.settle_ms = 11;
        expected.quiet_ms = 12;
        expected.max_open_files = 26;
        expected.max_record_bytes = 14_000;
        assert_eq!(
            listen(&section(config), "/elsewhere"),
            BTreeMap::from([("north-1".to_owned(), expected)])
        );
    }

    #[tokio::test]
    async fn scalo_takes_the_least_and_the_most_of_each_limit() {
        for (files, given, record) in [(1, 2, 1024), (512, 1024, 1 << 30)] {
            let dir = tempfile::tempdir().unwrap();
            let mut config = good(dir.path());
            config["dlq"]["max_payload_bytes"] = json!(null);
            for (key, value) in [
                ("max_open_files", files),
                ("max_record_bytes", record),
                ("settle_ms", 1),
                ("quiet_ms", 1),
            ] {
                config["signed_files"][key] = json!(value);
            }
            let section = section(config);
            section
                .write_keys("", &section.read_keys().unwrap())
                .unwrap();
            let listen = &listen(&section, "")["north-1"];
            assert_eq!(listen.max_open_files, given);
            let receiver = SignedFileReceiver::open(listen).await.unwrap();
            receiver.close().await.unwrap();
        }
    }

    #[test]
    fn no_key_is_in_an_error() {
        let secret = "MIIsecret";
        let pasted = format!("-----BEGIN PRIVATE KEY-----\n{secret}\n-----END PRIVATE KEY-----");
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("wrong.pub"), &pasted).unwrap();
        for (key, value) in [
            ("public_keys_file", json!(pasted)),
            ("public_keys_file", json!(dir.path().join("wrong.pub"))),
            ("public_keys", json!([pasted])),
        ] {
            let mut config = good(dir.path());
            let site = &mut config["signed_files"]["sites"]["north-1"];
            site["public_keys_file"] = json!("");
            site[key] = value;
            let refused = load(config).expect_err("no public key");
            assert!(!refused.contains(secret), "{refused}");
        }
    }

    #[test]
    fn keys_in_the_config_are_written_where_scalo_reads_them() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = good(dir.path());
        let site = &mut config["signed_files"]["sites"]["north-1"];
        site["public_keys_file"] = json!("");
        let site = site.clone();
        // Two are named as folders of the state are.
        let names = ["keys", "north-1", "sites"];
        for (fill, name) in (1_u8..).zip(names) {
            let mut site = site.clone();
            site["public_keys"] = json!([key(fill), key(fill + 100).trim_end()]);
            config["signed_files"]["sites"][name] = site;
        }
        let section = section(config);

        section
            .write_keys("", &section.read_keys().unwrap())
            .unwrap();
        let state = dir.path().join("state");
        let listen = listen(&section, "");
        assert!(listen.keys().eq(&names));
        for (name, listen) in listen {
            assert_eq!(listen.state_path, state.join("sites").join(&name));
            let file = state.join("keys").join(format!("{name}.pub"));
            assert_eq!(listen.sites, BTreeMap::from([(name, file.clone())]));
            let written = std::fs::read_to_string(file).unwrap();
            assert_eq!(written.matches("BEGIN PUBLIC KEY").count(), 2);
            assert!(!written.contains("----------"), "{written}");
        }
    }

    #[test]
    fn the_fingerprint_moves_with_a_setting_and_with_a_key_file() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = good(dir.path());
        let digest = |config: &Value| {
            let section = section(config.clone());
            section.fingerprint(&section.read_keys().unwrap()).unwrap()
        };
        let first = digest(&config);
        assert_eq!(digest(&config), first);

        std::fs::write(dir.path().join("north-1.pub"), key(2)).unwrap();
        let rekeyed = digest(&config);
        assert_ne!(rekeyed, first);

        config["signed_files"]["sites"]["north-1"]["writes"][0]["sources"] = json!(["web"]);
        assert_ne!(digest(&config), rekeyed);
    }
}
