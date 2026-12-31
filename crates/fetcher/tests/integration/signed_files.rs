// Project:   dfe-fetcher
// File:      crates/fetcher/tests/integration/signed_files.rs
// Purpose:   The binary reads sites' signed files into a real Kafka
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Each test runs the built binary on a folder of signed files, and reads what
//! it delivers back from Kafka.

use std::collections::BTreeMap;
use std::fs::File;
#[cfg(target_os = "linux")]
use std::ops::RangeInclusive;
use std::path::Path;
use std::process::{Child, Command};
use std::time::Duration;

use scalo::deployment::test_support::shared_service::SharedContainer;
#[cfg(target_os = "linux")]
use scalo::dlq::DlqEntry;
use scalo::transport::kafka::KafkaAdmin;
use scalo::transport::{
    PayloadFormat, Record, RecordMeta, SendResult, SignedFileSender, SignedFilesConfig,
    TransportSender as _,
};
#[cfg(target_os = "linux")]
use scalo::transport::{SignedFileReceiver, SignedFilesListenConfig, TransportBase as _};
use serde_json::{Value, json};
use tempfile::TempDir;

use crate::common::{self, ConsumeCeilings, KafkaTestConfig};

/// The receive time of record 0. Each record's own is later by its number.
const RECEIVED: u64 = 1_760_000_000_000;

fn record(row: &Value) -> Record {
    Record {
        payload: row.to_string().into(),
        key: None,
        headers: Vec::new(),
        metadata: RecordMeta {
            timestamp_ms: None,
            format: PayloadFormat::Auto,
        },
    }
}

/// A remote site: what writes its files and what the fetcher lets it write.
struct Site {
    name: &'static str,
    org: &'static str,
    sources: Vec<String>,
    sender: SignedFileSender,
    config: SignedFilesConfig,
}

impl Site {
    async fn new(dir: &Path, name: &'static str, org: &'static str, sources: &[&str]) -> Self {
        let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ML_DSA_87).expect("a key pair");
        let key_file = dir.join(format!("{name}.key"));
        std::fs::write(&key_file, key.serialize_pem()).expect("write the private key");
        std::fs::write(dir.join(format!("{name}.pub")), key.public_key_pem())
            .expect("write the public key");

        let mut config = SignedFilesConfig::default();
        config.path = dir.join(name);
        config.site = name.into();
        config.signing_key_file = key_file;
        config.pickup_path = Some(dir.join("incoming"));
        config.max_unpacked_bytes = 16 * 1024 * 1024;
        Self {
            name,
            org,
            sources: sources.iter().map(|s| common::test_topic(s)).collect(),
            sender: SignedFileSender::open(&config).await.expect("a sender"),
            config,
        }
    }

    /// Start the sender on an empty disk, so its files are of a new generation.
    #[cfg(target_os = "linux")]
    async fn start_again(&mut self) {
        self.config.path.set_extension("again");
        self.sender = SignedFileSender::open(&self.config)
            .await
            .expect("a sender");
    }

    fn topic(&self, source: usize) -> String {
        format!("{}_land", self.sources[source])
    }

    /// Record `n` of this site, for its source `source`.
    fn row(&self, n: u64, source: usize) -> Record {
        record(&json!({
            "_org_id": self.org,
            "_source": self.sources[source],
            "_timestamp_received": RECEIVED + n,
            "n": n,
        }))
    }

    /// Send the records `numbers` as one file, each to the next source in turn.
    async fn send(&self, numbers: std::ops::Range<u64>) {
        let sources = (0..self.sources.len()).cycle();
        let records: Vec<Record> = numbers
            .zip(sources)
            .map(|(n, source)| self.row(n, source))
            .collect();
        self.send_records(&records).await;
    }

    /// `rows` are the records `numbers` this site sent to `source`, and no others.
    fn assert_own(&self, source: usize, rows: &BTreeMap<u64, Value>, numbers: &[u64]) {
        let found: Vec<u64> = rows.keys().copied().collect();
        assert_eq!(found, numbers, "{}: only its own records", self.name);
        for (n, row) in rows {
            assert_eq!(row["_org_id"], self.org, "{row}");
            assert_eq!(row["_source"], self.sources[source], "{row}");
            assert_eq!(row["_timestamp_received"], RECEIVED + n, "{row}");
        }
    }

    /// Send `records` as one file.
    async fn send_records(&self, records: &[Record]) {
        let sent = self.sender.send_batch(records).await;
        assert!(matches!(sent, SendResult::Ok), "{}: {sent:?}", self.name);
    }
}

/// The binary while it runs, killed when dropped.
struct Running(Child);

impl Running {
    /// SIGKILL it, so nothing it holds is finished first.
    fn kill(&mut self) {
        self.0.kill().expect("kill the fetcher");
        self.0.wait().expect("the killed fetcher ends");
    }

    #[cfg(target_os = "linux")]
    fn signal(&self, signal: &str) {
        let pid = self.0.id().to_string();
        let sent = Command::new("kill").args([signal, &pid]).status();
        assert!(sent.expect("run kill").success(), "send {signal}");
    }

    /// Run `work` with every thread stopped, so no file it has open changes.
    #[cfg(target_os = "linux")]
    fn while_stopped<T>(&self, work: impl FnOnce() -> T) -> T {
        self.signal("-STOP");
        let tasks = format!("/proc/{}/task", self.0.id());
        let is_stopped = || {
            let tasks = std::fs::read_dir(&tasks).expect("the threads");
            tasks.flatten().all(|task| {
                // A thread that has ended has no file left to read.
                let stat = std::fs::read_to_string(task.path().join("stat"));
                stat.map_or(true, |stat| {
                    let state = stat.rsplit_once(") ").map(|(_, rest)| rest);
                    state.is_some_and(|state| state.starts_with('T'))
                })
            })
        };
        let began = std::time::Instant::now();
        while !is_stopped() {
            assert!(began.elapsed() < Duration::from_secs(30), "never stopped");
            std::thread::sleep(Duration::from_millis(10));
        }
        let done = work();
        self.signal("-CONT");
        done
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// The fetcher's config, state and log, and the folder the files arrive in.
struct Fetcher {
    dir: TempDir,
    kafka: KafkaTestConfig,
    _broker: Option<SharedContainer>,
    /// Deleted when the test ends, since a live broker would keep them.
    topics: Vec<String>,
}

impl Drop for Fetcher {
    fn drop(&mut self) {
        let topics = std::mem::take(&mut self.topics);
        if topics.is_empty() {
            return;
        }
        let kafka = self.kafka.to_scalo_config();
        // The test's own runtime can't be blocked on from inside it.
        let deleted = std::thread::spawn(move || {
            let topics: Vec<&str> = topics.iter().map(String::as_str).collect();
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?;
            runtime.block_on(async {
                let admin = KafkaAdmin::new(&kafka).map_err(|e| e.to_string())?;
                admin
                    .delete_topics(&topics)
                    .await
                    .map_err(|e| e.to_string())
            })
        });
        if let Ok(Err(e)) = deleted.join() {
            eprintln!("the test's topics stay on the broker: {e}");
        }
    }
}

impl Fetcher {
    /// `None` where there is no broker to test against.
    async fn new() -> Option<Self> {
        let Some((kafka, broker)) = common::acquire_kafka("signed-files").await else {
            eprintln!("Skipping: no live Kafka and Docker unavailable for testcontainer");
            return None;
        };
        Some(Self::on(kafka, broker))
    }

    fn on(kafka: KafkaTestConfig, broker: Option<SharedContainer>) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        std::fs::create_dir(dir.path().join("incoming")).expect("the folder files arrive in");
        Self {
            dir,
            kafka,
            _broker: broker,
            topics: Vec::new(),
        }
    }

    async fn create_topic(&mut self, topic: &str) {
        self.kafka.create_topic(topic).await;
        self.topics.push(topic.to_owned());
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    fn configure(&self, sites: &[&Site]) {
        let brokers: Vec<&str> = self.kafka.brokers.split(',').map(str::trim).collect();
        let entries: BTreeMap<&str, Value> = sites
            .iter()
            .map(|site| {
                let entry = json!({
                    "public_keys_file": self.path().join(format!("{}.pub", site.name)),
                    "writes": [{"org": site.org, "sources": site.sources}],
                });
                (site.name, entry)
            })
            .collect();
        let config = json!({
            "kafka": {
                "brokers": brokers,
                "sasl": {
                    "enabled": self.kafka.has_sasl(),
                    "mechanism": self.kafka.sasl_mechanism.as_deref().unwrap_or_default(),
                    "username": self.kafka.sasl_user.as_deref().unwrap_or_default(),
                    "password": self.kafka.sasl_password.as_deref().unwrap_or_default(),
                },
                "tls": {"enabled": self.kafka.security_protocol.to_uppercase().ends_with("SSL")},
                "allow_insecure_transport": true,
            },
            "cursor": {"directory": self.path().join("cursors")},
            "dlq": {
                "enabled": true,
                "mode": "file_only",
                "file": {"enabled": true, "durable": true, "path": self.path().join("dlq")},
            },
            "signed_files": {
                "enabled": true,
                "path": self.path().join("incoming"),
                "sites": entries,
            },
        });
        self.write_config(&config);
    }

    /// Put `config` in place whole, so a running binary never reads part of it.
    fn write_config(&self, config: &Value) {
        let part = self.path().join("fetcher.yaml.new");
        std::fs::write(&part, config.to_string()).expect("write the config");
        std::fs::rename(&part, self.path().join("fetcher.yaml")).expect("put the config in place");
    }

    /// Change the config [`Self::configure`] wrote.
    #[cfg(target_os = "linux")]
    fn reconfigure(&self, change: impl FnOnce(&mut Value)) {
        let file = self.path().join("fetcher.yaml");
        let text = std::fs::read_to_string(file).expect("read the config");
        let mut config = serde_json::from_str(&text).expect("the config is JSON");
        change(&mut config);
        self.write_config(&config);
    }

    /// The names in the folder the files arrive in, without those still being
    /// written.
    #[cfg(target_os = "linux")]
    fn arrivals(&self) -> Vec<String> {
        std::fs::read_dir(self.path().join("incoming"))
            .expect("the folder")
            .map(|entry| entry.expect("a file").file_name())
            .filter_map(|name| name.into_string().ok())
            .filter(|name| !name.starts_with('.'))
            .collect()
    }

    /// Wait until the files `numbers` are in the folder, which the sender copies
    /// there after [`Site::send`] returns.
    #[cfg(target_os = "linux")]
    async fn copied(&self, numbers: RangeInclusive<u64>) {
        let has_all = || {
            let names = self.arrivals();
            numbers.clone().all(|number| {
                ["ndjson.zst", "manifest"].iter().all(|ending| {
                    let tail = format!(".{number:020}.{ending}");
                    names.iter().any(|name| name.ends_with(&tail))
                })
            })
        };
        let copying = tokio::time::timeout(Duration::from_secs(60), async {
            while !has_all() {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        });
        let is_copied = copying.await.is_ok();
        assert!(is_copied, "files {numbers:?}: {:?}", self.arrivals());
    }

    /// The runs of `site`'s files that are finished, read from a copy of the
    /// state since the fetcher has it locked. A fetcher that is `running` is
    /// stopped for the copy.
    #[cfg(target_os = "linux")]
    async fn finished(&self, site: &Site, running: Option<&Running>) -> Vec<(u64, u64)> {
        let copy = tempfile::tempdir().expect("tempdir");
        let state = copy.path().join("state");
        let mut cp = Command::new("cp");
        cp.arg("-r")
            .arg(
                self.path()
                    .join("cursors/signed-files/sites")
                    .join(site.name),
            )
            .arg(&state);
        let copied = match running {
            Some(running) => running.while_stopped(|| cp.status()),
            None => cp.status(),
        };
        assert!(copied.expect("run cp").success(), "copy the state");
        let mut config = SignedFilesListenConfig::default();
        config.path = copy.path().join("incoming");
        std::fs::create_dir(&config.path).expect("an empty folder");
        config.state_path = state;
        let key_file = self.path().join(format!("{}.pub", site.name));
        config.sites = [(site.name.to_owned(), key_file)].into();
        let receiver = SignedFileReceiver::open(&config).await.expect("the state");
        let mut finished = Vec::new();
        for start in receiver.sites().await.expect("the sites") {
            let runs = receiver.finished(&start.site, start.generation).await;
            finished.extend(runs.expect("the finished runs"));
        }
        receiver.close().await.expect("close");
        finished
    }

    fn start(&self) -> Running {
        self.start_on("127.0.0.1:0")
    }

    /// Start the binary with its metrics port at `metrics`.
    fn start_on(&self, metrics: &str) -> Running {
        self.start_by(Command::new(env!("CARGO_BIN_EXE_dfe-fetcher")), metrics)
    }

    /// Start the binary with none of its files let past `bytes`, as if its disk
    /// were full.
    #[cfg(target_os = "linux")]
    fn start_with_files_under(&self, bytes: u64) -> Running {
        let mut command = Command::new("sh");
        // With SIGXFSZ ignored, a write past the limit is an error.
        command
            .args(["-c", r#"trap "" XFSZ; exec prlimit "$@""#, "sh"])
            .arg(format!("--fsize={bytes}:"))
            .arg(env!("CARGO_BIN_EXE_dfe-fetcher"));
        self.start_by(command, "127.0.0.1:0")
    }

    fn start_by(&self, mut command: Command, metrics: &str) -> Running {
        let log = File::options()
            .create(true)
            .append(true)
            .open(self.path().join("log"))
            .expect("open the log");
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("DFE_FETCHER") {
                command.env_remove(name);
            }
        }
        // The tests wait for log lines, so the shell's own settings can't hide them.
        command
            .env("LOG_LEVEL", "info")
            .env("NO_COLOR", "1")
            .env_remove("LOG_COLOR")
            .env_remove("RUST_LOG");
        let child = command
            .arg("--config")
            .arg(self.path().join("fetcher.yaml"))
            .args(["--metrics-addr", metrics])
            .args(["--log-format", "text", "run"])
            // The test machine is not a deployment: no release check phones home.
            .env("DFE_FETCHER_VERSION_CHECK__ENABLED", "false")
            .stdout(log.try_clone().expect("share the log"))
            .stderr(log)
            .spawn()
            .expect("start the fetcher");
        Running(child)
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.path().join("log")).unwrap_or_default()
    }

    /// Wait for a log line that has each of `parts` in it.
    async fn logged(&self, parts: &[&str]) {
        let has_line = || {
            self.log()
                .lines()
                .any(|line| parts.iter().all(|part| line.contains(part)))
        };
        let found = tokio::time::timeout(Duration::from_secs(120), async {
            while !has_line() {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        });
        let is_found = found.await.is_ok();
        assert!(is_found, "no line with {parts:?} in:\n{}", self.log());
    }

    /// Read `topic` from its start until `done` holds of its frames.
    async fn read_until(
        &self,
        topic: &str,
        wanted: &str,
        done: impl Fn(&[Vec<u8>]) -> bool,
    ) -> Vec<Vec<u8>> {
        let group = format!("{topic}-{}", uuid::Uuid::new_v4());
        let ceilings = ConsumeCeilings::default();
        common::consume_until(&self.kafka, topic, &group, ceilings, wanted, done).await
    }

    /// Read `topic` until it holds each of `numbers`, and answer its records by
    /// their number.
    async fn arrived(&self, topic: &str, numbers: &[u64]) -> BTreeMap<u64, Value> {
        let by_number = |frames: &[Vec<u8>]| -> BTreeMap<u64, Value> {
            frames
                .iter()
                .map(|frame| {
                    let row: Value = serde_json::from_slice(frame).expect("a JSON record");
                    (row["n"].as_u64().expect("a number"), row)
                })
                .collect()
        };
        let wanted = format!("{} records", numbers.len());
        let has_all = |frames: &[Vec<u8>]| {
            frames.len() >= numbers.len() && {
                let seen = by_number(frames);
                numbers.iter().all(|n| seen.contains_key(n))
            }
        };
        by_number(&self.read_until(topic, &wanted, has_all).await)
    }
}

#[tokio::test]
async fn every_record_of_two_sites_reaches_its_topic_as_the_site_received_it() {
    let Some(mut fetcher) = Fetcher::new().await else {
        return;
    };
    let north = Site::new(fetcher.path(), "north-1", "acme", &["signed-north"]).await;
    let south = Site::new(fetcher.path(), "south-1", "globex", &["signed-south"]).await;
    fetcher.configure(&[&north, &south]);
    for site in [&north, &south] {
        fetcher.create_topic(&site.topic(0)).await;
    }
    for numbers in [0..1500, 1500..2400, 2400..2500] {
        north.send(numbers).await;
    }
    for numbers in [10_000..10_100, 10_100..12_500] {
        south.send(numbers).await;
    }

    let _running = fetcher.start();
    for (site, numbers) in [(&north, 0..2500), (&south, 10_000..12_500)] {
        let numbers: Vec<u64> = numbers.collect();
        let rows = fetcher.arrived(&site.topic(0), &numbers).await;
        site.assert_own(0, &rows, &numbers);
    }
}

#[tokio::test]
async fn a_file_part_delivered_at_a_kill_is_read_again_whole() {
    let Some(mut fetcher) = Fetcher::new().await else {
        return;
    };
    let sources = ["signed-early", "signed-late"];
    let north = Site::new(fetcher.path(), "north-1", "acme", &sources).await;
    fetcher.configure(&[&north]);
    let (early, late) = (north.topic(0), north.topic(1));
    fetcher.create_topic(&early).await;
    // More than one group for the first topic, so the file's last group is the
    // one that waits for the second.
    let records: Vec<Record> = (0..1500)
        .map(|n| north.row(n, usize::from(n >= 1200)))
        .collect();
    north.send_records(&records).await;

    let mut running = fetcher.start();
    let first: Vec<u64> = (0..1200).collect();
    north.assert_own(0, &fetcher.arrived(&early, &first).await, &first);
    fetcher.logged(&[north.name, "the site waits"]).await;
    running.kill();
    #[cfg(target_os = "linux")]
    {
        let finished = fetcher.finished(&north, None).await;
        assert!(finished.is_empty(), "records not yet sent: {finished:?}");
    }
    fetcher.create_topic(&late).await;

    let _running = fetcher.start();
    let rest: Vec<u64> = (1200..1500).collect();
    north.assert_own(1, &fetcher.arrived(&late, &rest).await, &rest);
    let has_first_twice = |frames: &[Vec<u8>]| {
        let is_first = |frame: &&Vec<u8>| {
            serde_json::from_slice::<Value>(frame).is_ok_and(|row| row["n"] == 0)
        };
        frames.iter().filter(is_first).count() >= 2
    };
    fetcher
        .read_until(&early, "record 0 a second time", has_first_twice)
        .await;
}

#[tokio::test]
async fn two_sites_whose_topics_are_missing_wait_and_a_third_goes_on() {
    let Some(mut fetcher) = Fetcher::new().await else {
        return;
    };
    let north = Site::new(fetcher.path(), "north-1", "acme", &["signed-missing-n"]).await;
    let west = Site::new(fetcher.path(), "west-1", "acme", &["signed-missing-w"]).await;
    let south = Site::new(fetcher.path(), "south-1", "globex", &["signed-present"]).await;
    fetcher.configure(&[&north, &west, &south]);
    fetcher.create_topic(&south.topic(0)).await;
    for (site, start) in [(&north, 0), (&west, 1000)] {
        // More files than one site has open.
        for file in 0..5 {
            let first = start + file * 100;
            site.send(first..first + 100).await;
        }
    }

    let _running = fetcher.start();
    for site in [&north, &west] {
        fetcher.logged(&[site.name, "the site waits"]).await;
    }
    south.send(2000..2500).await;
    let numbers: Vec<u64> = (2000..2500).collect();
    let rows = fetcher.arrived(&south.topic(0), &numbers).await;
    south.assert_own(0, &rows, &numbers);

    for (site, numbers) in [(&north, 0..500), (&west, 1000..1500)] {
        let numbers: Vec<u64> = numbers.collect();
        fetcher.create_topic(&site.topic(0)).await;
        let rows = fetcher.arrived(&site.topic(0), &numbers).await;
        site.assert_own(0, &rows, &numbers);
    }
}

/// A missing file is reported and then closed from the config, and a second
/// generation is read while the log asks for it to be accepted, which a reload
/// does.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn the_config_closes_a_gap_and_a_reload_accepts_a_second_generation() {
    let Some(mut fetcher) = Fetcher::new().await else {
        return;
    };
    let mut north = Site::new(fetcher.path(), "north-1", "acme", &["signed-gap"]).await;
    fetcher.configure(&[&north]);
    fetcher.create_topic(&north.topic(0)).await;
    for numbers in [0..100, 100..200, 200..300] {
        north.send(numbers).await;
    }
    fetcher.copied(1..=3).await;
    let generations = |known: &[String]| -> Vec<String> {
        let mut found: Vec<String> = fetcher
            .arrivals()
            .iter()
            .filter_map(|name| Some(name.split('.').nth(1)?.to_owned()))
            .filter(|generation| !known.contains(generation))
            .collect();
        found.sort();
        found.dedup();
        found
    };
    let first = generations(&[]);
    assert_eq!(first.len(), 1, "{first:?}");
    for name in fetcher.arrivals() {
        if name.contains(".00000000000000000002.") {
            std::fs::remove_file(fetcher.path().join("incoming").join(name))
                .expect("lose the second file");
        }
    }
    fetcher.reconfigure(|config| config["signed_files"]["settle_ms"] = json!(2000));

    let running = fetcher.start();
    let read: Vec<u64> = (0..100).chain(200..300).collect();
    let rows = fetcher.arrived(&north.topic(0), &read).await;
    north.assert_own(0, &rows, &read);
    let missing = "files the site signed for have not been read";
    fetcher
        .logged(&[missing, &first[0], "first=2", "last=2"])
        .await;
    let closed = "is closed by the config";
    assert!(!fetcher.log().contains(closed), "{}", fetcher.log());
    fetcher.reconfigure(|config| {
        config["signed_files"]["sites"]["north-1"]["closed_gaps"] = json!([
            {"generation": first[0], "first": 2, "last": 2, "why": "the disk was lost"},
        ]);
    });
    running.signal("-HUP");
    fetcher
        .logged(&[closed, &first[0], "the disk was lost"])
        .await;

    north.start_again().await;
    north.send(300..400).await;
    let read: Vec<u64> = read.into_iter().chain(300..400).collect();
    fetcher.arrived(&north.topic(0), &read).await;
    let second = generations(&first);
    assert_eq!(second.len(), 1, "{second:?}");
    let waits = [&second[0], "sender started again"];
    fetcher.logged(&waits).await;
    let accepted = "A new generation of a site's signed files is accepted";
    assert!(!fetcher.log().contains(accepted), "{}", fetcher.log());

    fetcher.reconfigure(|config| {
        config["signed_files"]["sites"]["north-1"]["accept_generation"] = json!(second[0]);
    });
    running.signal("-HUP");
    fetcher.logged(&[accepted, &second[0]]).await;
    let log = fetcher.log();
    let count = |parts: &[&str]| {
        let has_all = |line: &&str| parts.iter().all(|part| line.contains(part));
        log.lines().filter(has_all).count()
    };
    assert_eq!(count(&waits), 1, "{log}");
    assert_eq!(count(&[closed]), 1, "{log}");
}

/// Two addresses nothing listens on.
#[cfg(target_os = "linux")]
fn closed_ports() -> [String; 2] {
    let bind = || std::net::TcpListener::bind("127.0.0.1:0").expect("a free port");
    [bind(), bind()].map(|port| port.local_addr().expect("its address").to_string())
}

/// With ingest off no port names the component that fails, so the log does.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn with_no_broker_the_pod_is_live_and_not_ready_and_the_log_names_kafka() {
    let [brokers, metrics] = closed_ports();
    let kafka = KafkaTestConfig {
        brokers,
        security_protocol: "PLAINTEXT".into(),
        sasl_mechanism: None,
        sasl_user: None,
        sasl_password: None,
    };
    let fetcher = Fetcher::on(kafka, None);
    let north = Site::new(fetcher.path(), "north-1", "acme", &["signed-no-broker"]).await;
    fetcher.configure(&[&north]);
    let _running = fetcher.start_on(&metrics);

    let named = ["health changed", "transport:kafka", "unhealthy"];
    fetcher.logged(&named).await;
    for _ in 0..7 {
        for (path, status, body) in [("livez", 200, "alive"), ("readyz", 503, "not_ready")] {
            let answer = reqwest::get(format!("http://{metrics}/{path}")).await;
            let answer = answer.expect("an answer");
            assert_eq!(
                answer.status().as_u16(),
                status,
                "{path}\n{}",
                fetcher.log()
            );
            let text = answer.text().await.expect("a body");
            assert!(text.contains(body), "{path}: {text}");
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let log = fetcher.log();
    let has_all = |line: &&str| named.iter().all(|part| line.contains(part));
    assert_eq!(log.lines().filter(has_all).count(), 1, "{log}");
}

/// The components of signed files that aren't healthy, by name.
#[cfg(target_os = "linux")]
async fn faults(ingest: &str) -> Option<Vec<String>> {
    let answer = reqwest::get(format!("http://{ingest}/health/detailed")).await;
    let body: Value = answer.ok()?.json().await.ok()?;
    let mut names: Vec<String> = body["components"]
        .as_array()?
        .iter()
        .filter(|component| component["status"] != "healthy")
        .filter_map(|component| Some(component["name"].as_str()?.to_owned()))
        .filter(|name| name.contains("signed"))
        .collect();
    names.sort();
    Some(names)
}

/// `/readyz` answers ready on the metrics port and on the ingest port.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_folder_that_goes_shows_in_health_and_the_pod_stays_ready() {
    let Some(fetcher) = Fetcher::new().await else {
        return;
    };
    let north = Site::new(fetcher.path(), "north-1", "acme", &["signed-health"]).await;
    fetcher.configure(&[&north]);
    let addresses = closed_ports();
    let [metrics, ingest] = &addresses;
    fetcher.reconfigure(|config| {
        config["ingest"] =
            json!({"enabled": true, "bind_address": ingest, "allow_unauthenticated": true});
    });
    let _running = fetcher.start_on(metrics);

    let is_ready = async || {
        for address in &addresses {
            let answer = reqwest::get(format!("http://{address}/readyz")).await;
            if !answer.is_ok_and(|answer| answer.status().is_success()) {
                return false;
            }
        }
        true
    };
    let starting = tokio::time::timeout(Duration::from_secs(60), async {
        while !is_ready().await {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    });
    assert!(starting.await.is_ok(), "never ready:\n{}", fetcher.log());

    let folder = fetcher.path().join("incoming");
    let aside = fetcher.path().join("aside");
    let both: &[&str] = &["signed_files:north-1", "transport:signed-files"];
    for (step, moved, wanted) in [
        ("as started", None, &[][..]),
        ("taken away", Some((&folder, &aside)), both),
        ("put back", Some((&aside, &folder)), &[]),
    ] {
        if let Some((from, to)) = moved {
            std::fs::rename(from, to).expect("move the folder");
        }
        let mut last = None;
        let showing = tokio::time::timeout(Duration::from_secs(60), async {
            while last.as_deref().is_none_or(|names| names != wanted) {
                tokio::time::sleep(Duration::from_millis(200)).await;
                last = faults(ingest).await;
            }
        });
        let is_shown = showing.await.is_ok();
        assert!(is_shown, "{step}: {last:?}\n{}", fetcher.log());
        assert!(is_ready().await, "{step}: not ready\n{}", fetcher.log());
    }
}

/// Kafka takes 500 KB here, so the dead-letter file is the only place for the
/// whole of a larger record.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_file_waits_while_the_disk_is_full_and_its_dead_letter_is_kept_whole() {
    let Some(mut fetcher) = Fetcher::new().await else {
        return;
    };
    let north = Site::new(fetcher.path(), "north-1", "acme", &["signed-full"]).await;
    fetcher.configure(&[&north]);
    let letters = common::test_topic("signed-letters");
    fetcher.create_topic(&letters).await;
    fetcher.reconfigure(|config| {
        config["dlq"]["mode"] = json!("cascade");
        config["dlq"]["kafka"] = json!({"routing": "common", "common_topic": letters});
        config["kafka"]["librdkafka_overrides"] = json!({"message.max.bytes": "500000"});
    });
    let mut refused = json!({
        "_org_id": "globex",
        "_source": north.sources[0],
        "_timestamp_received": RECEIVED,
        "text": "x".repeat(600 * 1024),
    });
    north.send_records(&[record(&refused)]).await;

    let running = fetcher.start_with_files_under(256 * 1024);
    let file_failed = ["DLQ backend failed in cascade", r#""file""#];
    fetcher.logged(&file_failed).await;
    tokio::time::sleep(Duration::from_secs(5)).await;
    let finished = fetcher.finished(&north, Some(&running)).await;
    assert!(finished.is_empty(), "{finished:?}\n{}", fetcher.log());

    // As far up as this process may go, which the fetcher inherited.
    let limits = std::fs::read_to_string("/proc/self/limits").expect("the limits");
    let hard = limits
        .lines()
        .find_map(|line| line.strip_prefix("Max file size"))
        .and_then(|values| values.split_whitespace().nth(1))
        .expect("the file size limit");
    let freed = Command::new("prlimit")
        .arg(format!("--fsize={hard}:"))
        .arg("--pid")
        .arg(running.0.id().to_string())
        .status()
        .expect("run prlimit");
    assert!(freed.success(), "raise the limit");
    let finishing = tokio::time::timeout(Duration::from_secs(60), async {
        while fetcher.finished(&north, Some(&running)).await.is_empty() {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    });
    let is_finished = finishing.await.is_ok();
    assert!(is_finished, "{}", fetcher.log());
    let filed = std::fs::read_to_string(fetcher.path().join("dlq/dfe-fetcher/dlq.ndjson"))
        .expect("the dead-letter file");
    let held: Vec<DlqEntry> = filed
        .lines()
        .map(|line| serde_json::from_str(line).expect("a whole entry"))
        .collect();
    assert!(!held.is_empty(), "{}", fetcher.log());
    let fields = refused.as_object_mut().expect("an object");
    let org = fields.remove("_org_id").expect("the sender's org");
    fields.insert("_org_id_original".into(), org);
    for (line, entry) in filed.lines().zip(held) {
        let line: Value = serde_json::from_str(line).expect("JSON");
        assert_eq!(line.get("_org_id"), None, "no org is checked");
        assert!(!entry.truncated, "{} bytes", entry.payload.len());
        let row: Value = serde_json::from_slice(&entry.payload).expect("a JSON record");
        assert!(row == refused, "every field of the record");
    }
}
