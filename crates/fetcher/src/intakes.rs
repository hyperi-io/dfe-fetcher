// Project:   dfe-fetcher
// File:      crates/fetcher/src/intakes.rs
// Purpose:   The ingest listener, signed files and extractors, kept on the live config
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The ingest listener, the signed files reader, the container extractors and
//! the Vector extractor, each started, stopped or rebuilt when a reload changes
//! its section.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use scalo::governor::UnifiedPressure;
use tokio::sync::{Mutex, watch};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use crate::config::resolve::resolve_ingest_specs;
use crate::config::{
    Config, ContainerExtractorConfig, IngestConfig, SharedConfig, VectorExtractorConfig,
};
use crate::extractor::container::ContainerExtractor;
use crate::extractor::vector::VectorManager;
use crate::ingest;
use crate::metrics::Metrics;
use crate::pipeline::PipelineState;
use crate::scheduler::fingerprint;
use crate::signed_files;
use crate::signed_files::gaps::Reported;

/// The pause before a reload is tried again when its `ingest.auth_token` did not
/// resolve, or when it left an intake stopped.
const RELOAD_RETRY: Duration = Duration::from_secs(30);

/// One running piece: the digest of the config it was built from, the token
/// that stops it, and what is awaited or stopped afterwards.
struct Running<T> {
    fingerprint: u64,
    cancel: CancellationToken,
    task: T,
}

/// A task that ends only when it's stopped or fails.
type Server = JoinHandle<anyhow::Result<()>>;

/// The extractors of one container name: the running one, and behind it any it
/// replaced that still holds a line.
struct ContainerSlot {
    /// `None` once the config no longer names it.
    fingerprint: Option<u64>,
    cancel: CancellationToken,
    /// Where all of them deliver, so a line held for a topic a reload corrects
    /// goes to the corrected one.
    topic: watch::Sender<String>,
    /// Ends once every one of them has.
    task: JoinHandle<()>,
}

/// The listeners and extractors running now.
pub struct Intakes {
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    pressure: Option<Arc<UnifiedPressure>>,
    shutdown: CancellationToken,
    /// `None` in `task` while the listener is disabled.
    ingest: Option<Running<Option<Server>>>,
    signed_files: Option<Running<Option<Server>>>,
    signed_files_reported: Arc<Mutex<Reported>>,
    containers: BTreeMap<String, ContainerSlot>,
    vector: Option<Running<VectorManager>>,
    /// The sections that last started, for a reload that cannot to go back to.
    last_ingest: Option<IngestConfig>,
    last_vector: Option<VectorExtractorConfig>,
    /// The settings a reload brought that did not start, by fingerprint, while
    /// the intake runs on its last ones. A timed retry leaves it running.
    refused_ingest: Option<u64>,
    refused_vector: Option<u64>,
}

impl Intakes {
    /// Nothing runs until [`Intakes::apply`].
    #[must_use]
    pub fn new(
        pipeline: Arc<PipelineState>,
        metrics: Arc<Metrics>,
        pressure: Option<Arc<UnifiedPressure>>,
        shutdown: CancellationToken,
    ) -> Self {
        Self {
            pipeline,
            metrics,
            pressure,
            shutdown,
            ingest: None,
            signed_files: None,
            signed_files_reported: Arc::default(),
            containers: BTreeMap::new(),
            vector: None,
            last_ingest: None,
            last_vector: None,
            refused_ingest: None,
            refused_vector: None,
        }
    }

    /// Bring the running set to `config`, whose specs are resolved. What the
    /// config left unchanged keeps running.
    ///
    /// # Errors
    ///
    /// Returns an error when the ingest listener, the signed files reader or
    /// the Vector extractor cannot start, which leaves an intake dead.
    pub async fn apply(&mut self, config: &Config) -> anyhow::Result<()> {
        self.apply_ingest(&config.ingest).await?;
        self.apply_signed_files(config).await?;
        self.apply_containers(&config.extractors.containers)?;
        self.apply_vector(&config.extractors.vector).await
    }

    /// [`Intakes::apply`] for a reload, whose specs are not resolved yet: an
    /// intake whose new settings cannot start goes back to the ones it last ran
    /// on, and holds up no other. One whose credential or TLS changed is left
    /// stopped, so what the reload replaced is never served again. An ingest
    /// listener whose new token does not resolve keeps its last token, and one
    /// that asked for none is stopped. A signed files reader that cannot start
    /// is left stopped, as its files wait in their folder. Returns `false` when
    /// one is held back or left stopped, which a later try may start.
    async fn reload(&mut self, config: &Config) -> bool {
        let mut serving = self.reload_ingest(config.ingest.clone()).await;
        if let Err(e) = self.apply_containers(&config.extractors.containers) {
            error!(error = %e, "the reloaded container extractors cannot be read, so they are unchanged");
        }
        serving &= self.reload_vector(&config.extractors.vector).await;
        if let Err(e) = self.apply_signed_files(config).await {
            let back = Err(anyhow::anyhow!("its files wait in their folder"));
            serving &= gone_back("signed files reader", &e, back);
        }
        serving
    }

    async fn reload_vector(&mut self, config: &VectorExtractorConfig) -> bool {
        let digest = fingerprint(config).ok();
        if digest.is_some() && self.refused_vector == digest {
            return true;
        }
        let Err(e) = self.apply_vector(config).await else {
            self.refused_vector = None;
            return true;
        };
        let access = |c: &VectorExtractorConfig| {
            fingerprint(&(&c.listen_tls, c.allow_insecure_transport)).ok()
        };
        let back = match self.last_vector.clone() {
            Some(last) if !last.enabled => Err(anyhow::anyhow!("it was off")),
            Some(last) if access(&last) == access(config) => self.apply_vector(&last).await,
            Some(_) => Err(anyhow::anyhow!("the reload changed its TLS")),
            None => Err(anyhow::anyhow!("it has not run yet")),
        };
        let serving = gone_back("Vector extractor", &e, back);
        self.refused_vector = digest.filter(|_| serving);
        serving
    }

    async fn reload_ingest(&mut self, mut config: IngestConfig) -> bool {
        if let Err(e) = resolve_ingest_specs(&mut config).await {
            let kept = self.last_ingest.as_ref().is_some_and(asks_for_a_token);
            if !kept && let Err(e) = retire(&mut self.ingest).await {
                warn!(error = %e, "the ingest listener did not stop cleanly");
            }
            let listener = if kept {
                "keeps its last token"
            } else {
                "stays stopped, because it ran without one"
            };
            error!(
                error = %e,
                retry_secs = RELOAD_RETRY.as_secs(),
                "the reloaded ingest.auth_token does not resolve, so the ingest listener {listener}"
            );
            return false;
        }
        let digest = fingerprint(&config).ok();
        if digest.is_some() && self.refused_ingest == digest {
            return true;
        }
        let Err(e) = self.apply_ingest(&config).await else {
            self.refused_ingest = None;
            return true;
        };
        let access = |c: &IngestConfig| {
            let token = c.auth_token.as_ref().map(|t| t.expose().to_owned());
            (token, c.allow_unauthenticated)
        };
        let back = match self.last_ingest.clone() {
            Some(last) if !last.enabled => Err(anyhow::anyhow!("it was off")),
            Some(last) if access(&last) == access(&config) => self.apply_ingest(&last).await,
            Some(_) => Err(anyhow::anyhow!("the reload changed who may send")),
            None => Err(anyhow::anyhow!("it has not run yet")),
        };
        let serving = gone_back("ingest listener", &e, back);
        self.refused_ingest = digest.filter(|_| serving);
        serving
    }

    async fn apply_ingest(&mut self, config: &IngestConfig) -> anyhow::Result<()> {
        let digest = fingerprint(config)?;
        if self
            .ingest
            .as_ref()
            .is_some_and(|r| r.fingerprint == digest)
        {
            return Ok(());
        }
        if let Err(e) = retire(&mut self.ingest).await {
            warn!(error = %e, "the replaced ingest listener did not stop cleanly");
        }
        let cancel = self.shutdown.child_token();
        let task = ingest::spawn_ingest_server(
            config,
            Arc::clone(&self.pipeline),
            Arc::clone(&self.metrics),
            cancel.clone(),
        )
        .await?;
        self.ingest = Some(Running {
            fingerprint: digest,
            cancel,
            task,
        });
        self.last_ingest = Some(config.clone());
        Ok(())
    }

    /// Open, close or reopen the signed files reader. Settings or keys that
    /// can't be read close it.
    async fn apply_signed_files(&mut self, config: &Config) -> anyhow::Result<()> {
        let section = &config.signed_files;
        let cursors = &config.cursor.directory;
        let digest = section
            .enabled
            .then(|| -> anyhow::Result<_> {
                // A held record's topic is already built, so the suffix is part of it.
                let suffix = self.pipeline.topic_suffix();
                let keys = section.read_keys()?;
                let digest = section.fingerprint(&keys)?;
                Ok((fingerprint(&(digest, cursors, suffix))?, keys))
            })
            .transpose();
        if let Ok(Some((digest, _))) = &digest
            && self
                .signed_files
                .as_ref()
                .is_some_and(|r| r.fingerprint == *digest)
        {
            return Ok(());
        }
        if let Err(e) = retire(&mut self.signed_files).await {
            warn!(error = %e, "the replaced signed files reader did not stop cleanly");
        }
        self.signed_files_reported.lock().await.serve(section);
        let Some((digest, keys)) = digest? else {
            return Ok(());
        };
        let cancel = self.shutdown.child_token();
        let task = signed_files::intake::spawn(
            section,
            keys,
            cursors,
            Arc::clone(&self.pipeline),
            Arc::clone(&self.metrics),
            self.pressure.clone(),
            Arc::clone(&self.signed_files_reported),
            cancel.clone(),
        )
        .await?;
        self.signed_files = Some(Running {
            fingerprint: digest,
            cancel,
            task: Some(task),
        });
        Ok(())
    }

    /// Stop, start or replace each container extractor the config changed.
    ///
    /// Nothing is waited for: a replaced extractor can hold a line for as long
    /// as its output refuses it, and only its own replacement waits on that.
    fn apply_containers(&mut self, configs: &[ContainerExtractorConfig]) -> anyhow::Result<()> {
        for (name, slot) in &mut self.containers {
            if slot.fingerprint.is_some() && !configs.iter().any(|c| c.name == *name) {
                info!(name = %name, "Stopping container extractor");
                slot.fingerprint = None;
                slot.cancel.cancel();
            }
        }
        self.containers
            .retain(|_, slot| slot.fingerprint.is_some() || !slot.task.is_finished());

        for config in configs {
            let digest = Some(fingerprint(config)?);
            let old = self.containers.remove(&config.name);
            let (topic, before) = match old {
                Some(slot) if slot.fingerprint == digest => {
                    self.containers.insert(config.name.clone(), slot);
                    continue;
                }
                Some(slot) => {
                    slot.cancel.cancel();
                    slot.topic.send_if_modified(|topic| {
                        let renamed = *topic != config.topic;
                        topic.clone_from(&config.topic);
                        renamed
                    });
                    (slot.topic, Some(slot.task))
                }
                None => (watch::Sender::new(config.topic.clone()), None),
            };
            info!(
                name = %config.name,
                image = %config.image,
                mode = ?config.mode,
                communication = ?config.communication,
                replaces = before.is_some(),
                "Starting container extractor"
            );
            let cancel = self.shutdown.child_token();
            let extractor = ContainerExtractor::new(
                config.clone(),
                Arc::clone(&self.pipeline),
                Arc::clone(&self.metrics),
                cancel.clone(),
            )
            .with_topic(topic.subscribe());
            self.containers.insert(
                config.name.clone(),
                ContainerSlot {
                    fingerprint: digest,
                    cancel,
                    topic,
                    task: Arc::new(extractor).spawn_after(before),
                },
            );
        }
        Ok(())
    }

    async fn apply_vector(&mut self, config: &VectorExtractorConfig) -> anyhow::Result<()> {
        // Its topics are built once at start, so the suffix is part of it.
        let digest = fingerprint(&(config, self.pipeline.topic_suffix()))?;
        if self
            .vector
            .as_ref()
            .is_some_and(|r| r.fingerprint == digest)
        {
            return Ok(());
        }
        self.retire_vector().await?;
        let cancel = self.shutdown.child_token();
        let manager = VectorManager::new(
            config.clone(),
            Arc::clone(&self.pipeline),
            Arc::clone(&self.metrics),
            cancel.clone(),
        )
        .with_pressure(self.pressure.clone());
        if manager.is_enabled() {
            manager
                .start()
                .await
                .map_err(|e| anyhow::anyhow!("the Vector extractor failed to start: {e}"))?;
        }
        self.last_vector = Some(config.clone());
        self.vector = Some(Running {
            fingerprint: digest,
            cancel,
            task: manager,
        });
        Ok(())
    }

    async fn retire_vector(&mut self) -> anyhow::Result<()> {
        if let Some(running) = self.vector.take() {
            running.cancel.cancel();
            running.task.stop().await?;
            // Its listeners and containers are gone before a rebuild binds the
            // same ports and names. What the listeners queued is still delivered.
            running.task.join().await;
        }
        Ok(())
    }

    /// Stop everything, once shutdown is cancelled.
    ///
    /// # Errors
    ///
    /// Returns the own failure of the ingest server or the signed files reader.
    pub async fn close(mut self) -> anyhow::Result<()> {
        let signed_files = retire(&mut self.signed_files).await;
        let vector = self.retire_vector().await;
        for slot in self.containers.values() {
            slot.cancel.cancel();
        }
        for (_, slot) in std::mem::take(&mut self.containers) {
            slot.task.await?;
        }
        retire(&mut self.ingest).await?;
        signed_files?;
        vector
    }

    /// Apply every reload until shutdown, then close. A reload that cannot start
    /// leaves what was running and never stops the process, whose sources go on.
    /// An ingest server or signed files reader that ends by itself cancels
    /// shutdown, so the process exits non-zero to be restarted.
    ///
    /// # Errors
    ///
    /// Returns what ended it.
    pub async fn watch(mut self, shared: SharedConfig) -> anyhow::Result<()> {
        let mut versions = shared.subscribe();
        let mut reloads = true;
        let mut retry = false;
        let failed = loop {
            tokio::select! {
                biased;
                () = self.shutdown.cancelled() => break None,
                e = ended("ingest server", &mut self.ingest) => break Some(e),
                e = ended("signed files reader", &mut self.signed_files) => break Some(e),
                changed = versions.changed(), if reloads => {
                    reloads = changed.is_ok();
                    if !reloads {
                        continue;
                    }
                    self.refused_ingest = None;
                    self.refused_vector = None;
                }
                () = tokio::time::sleep(RELOAD_RETRY), if retry => {}
            }
            let live = shared.get();
            retry = !self.reload(&live).await;
        };
        if failed.is_some() {
            self.shutdown.cancel();
        }
        let closed = self.close().await;
        match failed {
            Some(e) => Err(e),
            None => closed,
        }
    }
}

/// Whether a listener run on `config` turns away a sender with no token.
fn asks_for_a_token(config: &IngestConfig) -> bool {
    config
        .auth_token
        .as_ref()
        .is_some_and(|token| !token.expose().is_empty())
}

/// Log a reload `intake` could not start on, and whether going `back` to its last
/// settings left it serving.
fn gone_back(intake: &str, refused: &anyhow::Error, back: anyhow::Result<()>) -> bool {
    match back {
        Ok(()) => error!(
            error = %refused,
            "the reloaded {intake} cannot start, so it runs on its previous settings"
        ),
        Err(e) => {
            error!(
                error = %refused,
                previous = %e,
                retry_secs = RELOAD_RETRY.as_secs(),
                "the reloaded {intake} cannot start and its previous settings are not used, so it is stopped"
            );
            return false;
        }
    }
    true
}

/// Stop the server in `slot` and wait for it to end.
async fn retire(slot: &mut Option<Running<Option<Server>>>) -> anyhow::Result<()> {
    let Some(running) = slot.take() else {
        return Ok(());
    };
    running.cancel.cancel();
    match running.task {
        Some(server) => server.await.map_err(|e| anyhow::anyhow!("its task: {e}"))?,
        None => Ok(()),
    }
}

/// Resolve when the server in `slot` ends while nothing asked it to, and never
/// while there is none.
async fn ended(name: &str, slot: &mut Option<Running<Option<Server>>>) -> anyhow::Error {
    let Some(server) = slot.as_mut().and_then(|r| r.task.as_mut()) else {
        return std::future::pending().await;
    };
    let ended = server.await;
    if let Some(running) = slot.as_mut() {
        running.task = None;
    }
    match ended {
        Ok(Ok(())) => anyhow::anyhow!("{name} stopped"),
        Ok(Err(e)) => e.context(format!("{name} ended")),
        Err(e) => anyhow::anyhow!("{name} task: {e}"),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpStream;
    use std::path::Path;

    use scalo::config::sensitive::SensitiveString;
    use scalo::dlq::DlqMode;
    use scalo::transport::{
        MemoryConfig, MemoryTransport, SendResult, TransportReceiver, TransportSender,
        VectorCompatClient,
    };

    use super::*;
    use crate::config::{SignedSite, SignedSiteWrites};
    use crate::extractor::fake_runtime;
    use crate::metrics::recorded::Recorder;
    use crate::output::OutputManager;
    use crate::signed_files::record::Fault;
    use crate::signed_files::series;

    /// `run` records the image and holds stdout until `stop` kills it, after
    /// writing a line when the image is `line`. A second stop of the same
    /// container records nothing, and pulling the image `slow` takes a minute.
    fn runtime(dir: &Path) -> String {
        fake_runtime::write(
            dir,
            &format!(
                r#"cd '{dir}'
case "$1" in
  pull) echo "pull $2" >> log; [ "$2" != slow ] || exec sleep 60 ;;
  run)
    for image; do :; done
    echo $$ > "pid.$4"
    echo "run $4 $image" >> log
    [ "$image" != line ] || echo '{{"n":1}}'
    exec sleep 60 ;;
  stop) if [ -f "pid.$4" ]; then echo "stop $4" >> log; kill "$(cat "pid.$4")"; rm "pid.$4"; fi ;;
esac
exit 0
"#,
                dir = dir.display()
            ),
        )
    }

    fn container(name: &str, image: &str, runtime: &str) -> ContainerExtractorConfig {
        serde_json::from_value(serde_json::json!({
            "name": name,
            "image": image,
            "topic": name,
            "mode": "continuous",
            "pull_policy": "never",
            "runtime": runtime,
            "env": {"A": "1", "B": "2", "C": "3", "D": "4", "E": "5"},
        }))
        .expect("a container extractor")
    }

    /// The log once it holds `lines` lines.
    async fn log(dir: &Path, lines: usize) -> Vec<String> {
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let text = std::fs::read_to_string(dir.join("log")).unwrap_or_default();
                if text.lines().count() >= lines {
                    return text.lines().map(str::to_owned).collect();
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the runtime was not called enough times")
    }

    fn intakes(config: &Config) -> (Intakes, CancellationToken) {
        intakes_over(config, None)
    }

    fn intakes_over(
        config: &Config,
        output: Option<&Arc<MemoryTransport>>,
    ) -> (Intakes, CancellationToken) {
        let metrics = Arc::new(Metrics::new());
        let pipeline = Arc::new(PipelineState::for_tests(
            SharedConfig::new(config.clone()),
            Arc::clone(&metrics),
            output.map(|o| OutputManager::memory(Arc::clone(o))),
        ));
        let shutdown = CancellationToken::new();
        (
            Intakes::new(pipeline, metrics, None, shutdown.clone()),
            shutdown,
        )
    }

    /// Intakes over the dead-letter queue that `config` asks for.
    fn intakes_with_queue(config: &Config) -> (Intakes, CancellationToken) {
        let (metrics, shutdown) = (Arc::new(Metrics::new()), CancellationToken::new());
        let pipeline = PipelineState::new(
            SharedConfig::new(config.clone()),
            Arc::clone(&metrics),
            None,
            shutdown.clone(),
        )
        .expect("pipeline state");
        (
            Intakes::new(Arc::new(pipeline), metrics, None, shutdown.clone()),
            shutdown,
        )
    }

    /// An output that refuses every record until its one slot is read.
    async fn stalled_output() -> Arc<MemoryTransport> {
        let output = MemoryTransport::new(&MemoryConfig {
            buffer_size: 1,
            ..MemoryConfig::default()
        })
        .expect("memory transport");
        let filled = output
            .send("filler", bytes::Bytes::from_static(b"{}"))
            .await;
        assert!(matches!(filled, SendResult::Ok));
        Arc::new(output)
    }

    /// The topic of each of the next `count` records `output` takes.
    async fn topics(output: &MemoryTransport, count: usize) -> Vec<String> {
        let mut seen = Vec::new();
        tokio::time::timeout(Duration::from_secs(20), async {
            while seen.len() < count {
                let batch = output.recv(10).await.expect("recv");
                seen.extend(
                    batch
                        .records
                        .iter()
                        .map(|r| r.key.as_deref().unwrap_or_default().to_owned()),
                );
            }
        })
        .await
        .expect("the output did not take enough records");
        seen
    }

    fn free_address() -> String {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().to_string()
    }

    fn listening(address: &str) -> bool {
        TcpStream::connect(address).is_ok()
    }

    #[tokio::test]
    async fn a_reload_starts_stops_and_rebuilds_container_extractors() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = runtime(dir.path());
        let mut config = Config::default();
        config.extractors.containers = vec![container("a", "img:1", &runtime)];
        let (mut intakes, shutdown) = intakes(&config);

        intakes.apply(&config).await.unwrap();
        assert_eq!(log(dir.path(), 1).await, ["run dfe-fetcher-a img:1"]);

        // A reload reads the file again, so an unchanged extractor is a new value.
        config.extractors.containers = vec![container("a", "img:1", &runtime)];
        intakes.apply(&config).await.unwrap();

        config.extractors.containers = vec![
            container("a", "img:2", &runtime),
            container("b", "img:1", &runtime),
        ];
        intakes.apply(&config).await.unwrap();
        let mut seen = log(dir.path(), 4).await;
        let at = |line| seen.iter().position(|l| l == line);
        assert!(
            at("stop dfe-fetcher-a") < at("run dfe-fetcher-a img:2"),
            "the old one goes first: {seen:?}"
        );
        seen.sort();
        assert_eq!(
            seen,
            [
                "run dfe-fetcher-a img:1",
                "run dfe-fetcher-a img:2",
                "run dfe-fetcher-b img:1",
                "stop dfe-fetcher-a"
            ]
        );

        config.extractors.containers = vec![container("b", "img:1", &runtime)];
        intakes.apply(&config).await.unwrap();
        assert_eq!(log(dir.path(), 5).await[4], "stop dfe-fetcher-a");

        shutdown.cancel();
        intakes.close().await.unwrap();
        assert_eq!(log(dir.path(), 6).await[5], "stop dfe-fetcher-b");
    }

    /// A reload during a pull is applied without waiting the pull out, and the
    /// container it pulled for never runs.
    #[tokio::test]
    async fn a_reload_during_a_pull_replaces_the_extractor_at_once() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = runtime(dir.path());
        let pulled = |image: &str| {
            let mut pulled = container("a", image, &runtime);
            pulled.pull_policy = crate::config::PullPolicy::Always;
            vec![pulled]
        };
        let mut config = Config::default();
        config.extractors.containers = pulled("slow");
        let (mut intakes, shutdown) = intakes(&config);
        intakes.apply(&config).await.unwrap();
        log(dir.path(), 1).await;

        config.extractors.containers = pulled("img:2");
        intakes.apply(&config).await.unwrap();
        assert_eq!(
            log(dir.path(), 3).await,
            ["pull slow", "pull img:2", "run dfe-fetcher-a img:2"]
        );

        shutdown.cancel();
        intakes.close().await.unwrap();
    }

    /// A line held when a reload corrects its topic goes to the corrected topic,
    /// and nothing but its own replacement waits for it.
    #[tokio::test]
    async fn a_held_line_survives_the_reload_that_corrects_its_topic() {
        let dir = tempfile::tempdir().unwrap();
        let runtime = runtime(dir.path());
        let output = stalled_output().await;
        let mut config = Config::default();
        config.extractors.containers = vec![container("a", "line", &runtime)];
        let (mut intakes, shutdown) = intakes_over(&config, Some(&output));
        intakes.apply(&config).await.unwrap();
        log(dir.path(), 1).await;

        let mut corrected = container("a", "img:2", &runtime);
        corrected.topic = "corrected".to_owned();
        config.extractors.containers = vec![corrected, container("b", "img:1", &runtime)];
        intakes.apply(&config).await.unwrap();
        let mut seen = log(dir.path(), 3).await;
        seen.sort();
        assert_eq!(
            seen,
            [
                "run dfe-fetcher-a line",
                "run dfe-fetcher-b img:1",
                "stop dfe-fetcher-a"
            ],
            "the other extractor starts and the old container stops while the line is held"
        );

        assert_eq!(topics(&output, 2).await, ["filler", "corrected_land"]);
        assert_eq!(log(dir.path(), 4).await[3], "run dfe-fetcher-a img:2");

        shutdown.cancel();
        intakes.close().await.unwrap();
    }

    /// Vector is rebuilt on its own port while an output refuses what the old
    /// listener took, and that record is still delivered.
    #[tokio::test]
    async fn a_vector_rebuild_during_an_output_outage_keeps_its_port_and_records() {
        let address = free_address();
        let output = stalled_output().await;
        let mut config = Config::default();
        config.extractors.vector.enabled = true;
        config.extractors.vector.grpc_bind_address = address.clone();
        // Answered at enqueue, so no hold budget ends the held delivery.
        config.extractors.vector.acknowledgements =
            scalo::transport::AcknowledgementsConfig::new(false);
        let (mut intakes, shutdown) = intakes_over(&config, Some(&output));
        intakes.apply(&config).await.unwrap();
        let push = async || {
            VectorCompatClient::connect_lazy(&format!("http://{address}"))
                .expect("client")
                .send_events(&[serde_json::json!({"n": 1})])
                .await
                .expect("answered at enqueue");
        };
        push().await;
        tokio::time::sleep(Duration::from_millis(500)).await;

        config.extractors.vector.image = Some("changed".to_owned());
        tokio::time::timeout(Duration::from_secs(10), intakes.apply(&config))
            .await
            .expect("the rebuild does not wait for the output")
            .expect("the port is free");
        push().await;

        assert_eq!(
            topics(&output, 3).await,
            ["filler", "vector_land", "vector_land"]
        );
        shutdown.cancel();
        intakes.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_reload_enables_moves_and_disables_the_ingest_listener() {
        let (first, second) = (free_address(), free_address());
        let mut config = Config::default();
        let (mut intakes, shutdown) = intakes(&config);
        intakes.apply(&config).await.unwrap();

        config.ingest.enabled = true;
        config.ingest.allow_unauthenticated = true;
        config.ingest.bind_address.clone_from(&first);
        intakes.apply(&config).await.unwrap();
        assert!(listening(&first));

        config.ingest.bind_address.clone_from(&second);
        intakes.apply(&config).await.unwrap();
        assert!(!listening(&first), "the old listener is closed");
        assert!(listening(&second));

        config.ingest.enabled = false;
        intakes.apply(&config).await.unwrap();
        assert!(!listening(&second));

        assert!(!shutdown.is_cancelled(), "a reload is not a shutdown");
        shutdown.cancel();
        intakes.close().await.unwrap();
    }

    #[tokio::test]
    async fn a_reload_enables_moves_and_disables_the_vector_listener() {
        let (first, second) = (free_address(), free_address());
        let mut config = Config::default();
        let (mut intakes, shutdown) = intakes(&config);
        intakes.apply(&config).await.unwrap();

        config.extractors.vector.enabled = true;
        config
            .extractors
            .vector
            .grpc_bind_address
            .clone_from(&first);
        intakes.apply(&config).await.unwrap();
        assert!(listening(&first));

        config
            .extractors
            .vector
            .grpc_bind_address
            .clone_from(&second);
        intakes.apply(&config).await.unwrap();
        assert!(!listening(&first), "the old listener is closed");
        assert!(listening(&second));

        config.extractors.vector.enabled = false;
        intakes.apply(&config).await.unwrap();
        assert!(!listening(&second));

        shutdown.cancel();
        intakes.close().await.unwrap();
    }

    /// The status line answering a POST to `address` bearing `token`.
    fn post_status(address: &str, token: &str) -> String {
        let mut stream = TcpStream::connect(address).unwrap();
        write!(
            stream,
            "POST /ingest/probe HTTP/1.1\r\nhost: {address}\r\nauthorization: Bearer {token}\r\n\
             content-length: 2\r\nconnection: close\r\n\r\n{{}}"
        )
        .unwrap();
        let mut answer = String::new();
        BufReader::new(stream).read_line(&mut answer).unwrap();
        answer
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_changed_auth_token_restarts_the_listener_and_the_old_one_is_refused() {
        let address = free_address();
        let mut config = Config::default();
        config.ingest.enabled = true;
        config.ingest.bind_address.clone_from(&address);
        config.ingest.auth_token = Some(SensitiveString::from("first"));
        let (mut intakes, shutdown) = intakes(&config);
        intakes.apply(&config).await.unwrap();
        assert!(!post_status(&address, "first").contains("401"));

        config.ingest.auth_token = Some(SensitiveString::from("second"));
        intakes.apply(&config).await.unwrap();
        assert!(post_status(&address, "first").contains("401"));
        assert!(!post_status(&address, "second").contains("401"));

        shutdown.cancel();
        intakes.close().await.unwrap();
    }

    /// However many requests come, the accepted and the refused each log one
    /// line in 10 s, and the line says where from.
    #[tokio::test(flavor = "current_thread")]
    async fn a_flood_of_ingest_requests_logs_one_line_with_its_address() {
        let address = free_address();
        let mut config = Config::default();
        config.ingest.enabled = true;
        config.ingest.bind_address.clone_from(&address);
        config.ingest.auth_token = Some(SensitiveString::from("right"));
        for (token, level) in [
            ("right", tracing::Level::INFO),
            ("wrong", tracing::Level::WARN),
        ] {
            let logged = crate::logged::Events::at(level, "security");
            let _guard = tracing::subscriber::set_default(logged.clone());
            let (mut intakes, shutdown) = intakes(&config);
            intakes.apply(&config).await.unwrap();
            for _ in 0..5 {
                let (address, token) = (address.clone(), token.to_owned());
                tokio::task::spawn_blocking(move || post_status(&address, &token))
                    .await
                    .unwrap();
            }
            assert_eq!(logged.count(), 1, "{token}");
            assert!(logged.last().contains("127.0.0.1"), "{}", logged.last());
            shutdown.cancel();
            intakes.close().await.unwrap();
        }
    }

    /// A reload that lands after the startup apply and before the watch starts
    /// is still applied.
    #[tokio::test]
    async fn a_reload_before_the_watch_starts_is_applied() {
        let address = free_address();
        let mut config = Config::default();
        config.ingest.allow_unauthenticated = true;
        let shared = SharedConfig::new(config.clone());
        let (mut intakes, shutdown) = intakes(&config);
        intakes.apply(&config).await.unwrap();

        config.ingest.enabled = true;
        config.ingest.bind_address.clone_from(&address);
        shared.update(config);
        let watch = tokio::spawn(intakes.watch(shared));

        tokio::time::timeout(Duration::from_secs(10), async {
            while !listening(&address) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the earlier reload started the listener");
        shutdown.cancel();
        watch.await.unwrap().unwrap();
    }

    /// A reload whose listener cannot start leaves the one that was running, and
    /// stops nothing else. The next reload that can start is applied.
    #[tokio::test]
    async fn a_reload_that_cannot_start_keeps_what_was_running() {
        let holder = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let held = holder.local_addr().unwrap().to_string();
        for case in ["ingest", "vector"] {
            let (first, second) = (free_address(), free_address());
            let on = |address: &str| {
                let mut config = Config::default();
                if case == "ingest" {
                    config.ingest.enabled = true;
                    config.ingest.allow_unauthenticated = true;
                    config.ingest.bind_address = address.to_owned();
                } else {
                    config.extractors.vector.enabled = true;
                    config.extractors.vector.grpc_bind_address = address.to_owned();
                }
                config
            };
            let becomes = async |address: &str, up: bool| {
                tokio::time::timeout(Duration::from_secs(10), async {
                    while listening(address) != up {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("{case}: {address} never listening = {up}"));
            };
            let errors = crate::logged::Events::at(tracing::Level::ERROR, "dfe_fetcher::intakes");
            let _guard = tracing::subscriber::set_default(errors.clone());
            let shared = SharedConfig::new(on(&first));
            let (mut intakes, shutdown) = intakes(&shared.get());
            intakes.apply(&shared.get()).await.unwrap();
            let watch = tokio::spawn(intakes.watch(shared.clone()));

            shared.update(on(&held));
            tokio::time::timeout(Duration::from_secs(10), async {
                while errors.count() == 0 {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{case}: the refusal is logged"));
            becomes(&first, true).await;
            assert!(!shutdown.is_cancelled(), "{case}: the process goes on");
            assert_eq!(errors.count(), 1, "{case}: said once");

            shared.update(on(&second));
            becomes(&second, true).await;
            becomes(&first, false).await;

            shutdown.cancel();
            watch.await.unwrap().unwrap();
        }
    }

    /// A site a reload takes out has a gauge that no alert matches.
    #[tokio::test]
    async fn every_series_of_a_configured_site_is_served_at_0_before_its_first_file() {
        let recorder = Recorder::new();
        let _recording = recorder.install();
        let dir = tempfile::tempdir().unwrap();
        let incoming = dir.path().join("incoming");
        std::fs::create_dir(&incoming).unwrap();
        let on = |names: &[&str]| {
            let mut config = Config::default();
            config.cursor.directory = dir.path().join("cursors").to_str().unwrap().into();
            config.dlq.enabled = true;
            config.dlq.file.path = dir.path().join("dlq");
            config.dlq.file.write.durable = true;
            config.signed_files.enabled = true;
            config.signed_files.path.clone_from(&incoming);
            for name in names {
                let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ML_DSA_87).unwrap();
                let site = SignedSite {
                    public_keys: vec![key.public_key_pem()],
                    writes: vec![SignedSiteWrites {
                        org: "acme".into(),
                        sources: vec!["web".into()],
                    }],
                    ..SignedSite::default()
                };
                config.signed_files.sites.insert((*name).into(), site);
            }
            config
        };
        let served = |name: &str| {
            let site = [("site", name)];
            let labels = Fault::ALL.map(|fault| [("site", name), ("reason", fault.label())]);
            let mut wanted: Vec<(&str, &[(&str, &str)])> = vec![(series::DELIVERED, &site)];
            wanted.extend(labels.iter().map(|l| (series::DEAD_LETTERED, &l[..])));
            let last = recorder.gauges(&[(series::LAST_FINISHED, &site)])[0];
            (recorder.counters(&wanted), last)
        };
        let zeros = (vec![Some(0); 1 + Fault::ALL.len()], Some(0.0));

        let config = on(&["north-1", "south-1"]);
        let (mut intakes, _shutdown) = intakes_with_queue(&config);
        intakes.apply(&config).await.unwrap();
        for name in ["north-1", "south-1"] {
            assert_eq!(served(name), zeros, "{name}");
        }

        assert!(intakes.reload(&on(&["south-1", "west-1"])).await);
        // First, as a read sets every gauge to 0.
        let (_, last) = served("north-1");
        assert!(last.is_some_and(f64::is_nan), "{last:?}");
        for name in ["south-1", "west-1"] {
            assert_eq!(served(name), zeros, "{name} after the reload");
        }
        intakes.close().await.unwrap();
    }

    /// A reload that changes who may send, or whether the traffic is encrypted,
    /// and cannot start leaves the intake stopped until one can.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_reload_that_changes_access_and_cannot_start_stays_stopped() {
        type Change = fn(&mut Config);
        let holder = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let held = holder.local_addr().unwrap().to_string();
        let cases: [(&str, bool, Change); 4] = [
            ("token", true, |c| {
                c.ingest.auth_token = Some(SensitiveString::from("rotated"));
            }),
            ("closed to a caller with no token", true, |c| {
                c.ingest.allow_unauthenticated = false;
            }),
            ("TLS", false, |c| {
                c.extractors.vector.listen_tls = serde_json::from_value(serde_json::json!({
                    "cert_file": "/none.crt", "key_file": "/none.key"
                }))
                .ok();
            }),
            ("cleartext", false, |c| {
                c.extractors.vector.allow_insecure_transport = false;
            }),
        ];
        for (case, ingest, change) in cases {
            let mut config = Config::default();
            config.ingest.enabled = ingest;
            config.ingest.auth_token = Some(SensitiveString::from("first"));
            config.ingest.allow_unauthenticated = true;
            let vector = &mut config.extractors.vector;
            vector.enabled = !ingest;
            vector.allow_insecure_transport = true;
            let (mut intakes, shutdown) = intakes(&config);
            reload_on_a_free_port(&mut intakes, &mut config).await;

            let mut next = config.clone();
            change(&mut next);
            let moved = next.clone();
            next.ingest.bind_address.clone_from(&held);
            next.extractors.vector.grpc_bind_address.clone_from(&held);
            let served = if ingest {
                &config.ingest.bind_address
            } else {
                &config.extractors.vector.grpc_bind_address
            };
            for attempt in ["reload", "retry"] {
                assert!(!intakes.reload(&next).await, "{case}: {attempt}");
                assert!(!listening(served), "{case}: {attempt}");
                let stopped = if ingest {
                    intakes.ingest.is_none()
                } else {
                    intakes.vector.is_none()
                };
                assert!(stopped, "{case}: {attempt}");
            }

            // TLS has no certificate to start on, so there the old config is
            // what a later reload brings.
            let mut good = if case == "TLS" { config } else { moved };
            reload_on_a_free_port(&mut intakes, &mut good).await;
            shutdown.cancel();
            intakes.close().await.unwrap();
        }
    }

    /// Reload to `config` with its one listener on a free port, and return the
    /// address. Another process can take the port before the listener does.
    async fn reload_on_a_free_port(intakes: &mut Intakes, config: &mut Config) -> String {
        for _ in 0..5 {
            let address = free_address();
            config.ingest.bind_address.clone_from(&address);
            config
                .extractors
                .vector
                .grpc_bind_address
                .clone_from(&address);
            if intakes.reload(config).await {
                assert!(listening(&address), "{address}");
                return address;
            }
        }
        panic!("no free port took the listener");
    }

    /// A token that does not resolve holds back the ingest listener alone, which
    /// takes the reload once the token is there.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_token_that_does_not_resolve_holds_back_the_ingest_listener_alone() {
        let dir = tempfile::TempDir::new().unwrap();
        let token = dir.path().join("token");
        let mut config = Config::default();
        config.ingest.enabled = true;
        config.ingest.auth_token = Some(SensitiveString::from("first"));
        let (mut intakes, shutdown) = intakes(&config);
        let address = reload_on_a_free_port(&mut intakes, &mut config).await;

        config.ingest.auth_token = Some(format!("file:{}", token.display()).into());
        config.extractors.vector.enabled = true;
        config.extractors.vector.allow_insecure_transport = true;
        for _ in 0..5 {
            config.extractors.vector.grpc_bind_address = free_address();
            assert!(!intakes.reload(&config).await, "the token is missing");
            if listening(&config.extractors.vector.grpc_bind_address) {
                break;
            }
        }
        let vector_address = config.extractors.vector.grpc_bind_address.clone();
        assert!(listening(&vector_address), "the Vector extractor started");
        assert!(!post_status(&address, "first").contains("401"));

        std::fs::write(&token, "second").unwrap();
        assert!(intakes.reload(&config).await, "the token is there");
        assert!(!post_status(&address, "second").contains("401"));
        assert!(post_status(&address, "first").contains("401"));
        shutdown.cancel();
        intakes.close().await.unwrap();
    }

    /// A listener that asked for no token stops when the reload that gives it
    /// one can't read the token, and serves again once it can.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_open_listener_stops_until_its_new_token_resolves() {
        let dir = tempfile::TempDir::new().unwrap();
        let token = dir.path().join("token");
        let mut config = Config::default();
        config.ingest.enabled = true;
        config.ingest.allow_unauthenticated = true;
        let (mut intakes, shutdown) = intakes(&config);
        let address = reload_on_a_free_port(&mut intakes, &mut config).await;

        config.ingest.auth_token = Some(format!("file:{}", token.display()).into());
        config.ingest.allow_unauthenticated = false;
        for attempt in ["reload", "retry"] {
            assert!(!intakes.reload(&config).await, "{attempt}");
            assert!(!listening(&address), "{attempt}");
        }

        std::fs::write(&token, "second").unwrap();
        let address = reload_on_a_free_port(&mut intakes, &mut config).await;
        assert!(!post_status(&address, "second").contains("401"));
        assert!(post_status(&address, "none").contains("401"));
        shutdown.cancel();
        intakes.close().await.unwrap();
    }

    /// An intake a reload turned on that can't open has nothing to go back to,
    /// so it is not serving and each retry tries it until it opens.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_intake_turned_on_by_a_reload_is_tried_until_it_opens() {
        for case in ["ingest", "vector"] {
            let mut config = Config::default();
            let (mut intakes, shutdown) = intakes(&config);
            intakes.apply(&config).await.unwrap();

            let holder = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let held = holder.local_addr().unwrap().to_string();
            if case == "ingest" {
                config.ingest.enabled = true;
                config.ingest.allow_unauthenticated = true;
                config.ingest.bind_address.clone_from(&held);
            } else {
                config.extractors.vector.enabled = true;
                config.extractors.vector.grpc_bind_address.clone_from(&held);
            }
            for attempt in ["reload", "retry"] {
                assert!(!intakes.reload(&config).await, "{case}: {attempt}");
            }

            drop(holder);
            assert!(intakes.reload(&config).await, "{case}: the port is free");
            assert!(listening(&held), "{case}");
            shutdown.cancel();
            intakes.close().await.unwrap();
        }
    }

    /// The dead-letter queue is built once, so a reload that turns on signed
    /// files needs one that keeps their records whole already.
    #[tokio::test(flavor = "multi_thread")]
    async fn signed_files_run_on_a_queue_built_to_keep_their_records_whole() {
        for (case, enabled_at_start, mode, is_run) in [
            ("on at the start", true, DlqMode::Cascade, true),
            ("a file for a folder", true, DlqMode::Cascade, false),
            ("on by a reload", false, DlqMode::Cascade, false),
            (
                "on by a reload, files alone",
                false,
                DlqMode::FileOnly,
                true,
            ),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let incoming = dir.path().join("incoming");
            std::fs::create_dir(&incoming).unwrap();
            let key = rcgen::KeyPair::generate_for(&rcgen::PKCS_ML_DSA_87).unwrap();
            let site = SignedSite {
                public_keys: vec![key.public_key_pem()],
                ..SignedSite::default()
            };
            let mut config = Config::default();
            config.cursor.directory = dir.path().join("cursors").display().to_string();
            config.dlq.enabled = true;
            config.dlq.mode = mode;
            config.dlq.file.path = dir.path().join("dlq");
            if case == "a file for a folder" {
                std::fs::write(&config.dlq.file.path, "").unwrap();
            }
            config.dlq.file.write.durable = true;
            config.signed_files.enabled = enabled_at_start;
            config.signed_files.path = incoming;
            config.signed_files.sites = BTreeMap::from([("north-1".to_owned(), site)]);
            let (mut intakes, shutdown) = intakes_with_queue(&config);

            config.signed_files.enabled = true;
            let applied = intakes.apply_signed_files(&config).await;
            assert_eq!(applied.is_ok(), is_run, "{case}: {applied:?}");
            if let Err(refused) = applied {
                let refused = refused.to_string();
                assert!(refused.contains("restart dfe-fetcher"), "{refused}");
            }
            shutdown.cancel();
            intakes.close().await.unwrap();
        }
    }

    /// While one intake waits to be tried again, the other stays up on the
    /// settings it went back to.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_retry_leaves_an_intake_running_on_its_last_settings() {
        let holder = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let held = holder.local_addr().unwrap().to_string();
        let mut config = Config::default();
        config.extractors.vector.enabled = true;
        config.extractors.vector.allow_insecure_transport = true;
        let (mut intakes, shutdown) = intakes(&config);
        reload_on_a_free_port(&mut intakes, &mut config).await;

        config.extractors.vector.grpc_bind_address = held;
        config.ingest.enabled = true;
        config.ingest.auth_token = Some("file:/none/token".to_owned().into());
        let mut running = Vec::new();
        for attempt in ["reload", "retry"] {
            assert!(!intakes.reload(&config).await, "{attempt}");
            let vector = intakes.vector.as_ref().expect("on its last settings");
            running.push(vector.cancel.clone());
        }
        assert!(!running[0].is_cancelled(), "the retry left it alone");
        shutdown.cancel();
        intakes.close().await.unwrap();
    }
}
