// Project:   dfe-fetcher
// File:      crates/fetcher/src/intakes.rs
// Purpose:   The ingest listener and extractors, kept on the live config
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The ingest listener, the container extractors and the Vector extractor,
//! each started, stopped or rebuilt when a reload changes its section.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use scalo::governor::UnifiedPressure;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

use crate::config::resolve::resolve_ingest_specs;
use crate::config::{Config, ContainerExtractorConfig, SharedConfig};
use crate::extractor::container::ContainerExtractor;
use crate::extractor::vector::VectorManager;
use crate::ingest;
use crate::metrics::Metrics;
use crate::pipeline::PipelineState;
use crate::scheduler::fingerprint;

/// The pause before a reload whose `ingest.auth_token` did not resolve is
/// tried again.
const RESOLVE_RETRY: Duration = Duration::from_secs(30);

/// One running piece: the digest of the config it was built from, the token
/// that stops it, and what is awaited or stopped afterwards.
struct Running<T> {
    fingerprint: u64,
    cancel: CancellationToken,
    task: T,
}

type IngestServer = JoinHandle<anyhow::Result<()>>;

/// The listeners and extractors running now.
pub struct Intakes {
    pipeline: Arc<PipelineState>,
    metrics: Arc<Metrics>,
    pressure: Option<Arc<UnifiedPressure>>,
    shutdown: CancellationToken,
    /// `None` in `task` while the listener is disabled.
    ingest: Option<Running<Option<IngestServer>>>,
    containers: BTreeMap<String, Running<JoinHandle<()>>>,
    vector: Option<Running<VectorManager>>,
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
            containers: BTreeMap::new(),
            vector: None,
        }
    }

    /// Bring the running set to `config`, whose specs are resolved. What the
    /// config left unchanged keeps running.
    ///
    /// # Errors
    ///
    /// Returns an error when the ingest listener or the Vector extractor
    /// cannot start, which leaves an intake dead.
    pub async fn apply(&mut self, config: &Config) -> anyhow::Result<()> {
        self.apply_ingest(config).await?;
        self.apply_containers(&config.extractors.containers).await?;
        self.apply_vector(config).await
    }

    async fn apply_ingest(&mut self, config: &Config) -> anyhow::Result<()> {
        let digest = fingerprint(&config.ingest)?;
        if self
            .ingest
            .as_ref()
            .is_some_and(|r| r.fingerprint == digest)
        {
            return Ok(());
        }
        self.retire_ingest().await?;
        let cancel = self.shutdown.child_token();
        let task = ingest::spawn_ingest_server(
            &config.ingest,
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
        Ok(())
    }

    async fn apply_containers(
        &mut self,
        configs: &[ContainerExtractorConfig],
    ) -> anyhow::Result<()> {
        let mut desired = Vec::with_capacity(configs.len());
        for config in configs {
            desired.push((config, fingerprint(config)?));
        }
        let kept: BTreeSet<&str> = desired
            .iter()
            .filter(|(config, digest)| {
                self.containers
                    .get(&config.name)
                    .is_some_and(|r| r.fingerprint == *digest)
            })
            .map(|(config, _)| config.name.as_str())
            .collect();
        let stale: Vec<String> = self
            .containers
            .keys()
            .filter(|name| !kept.contains(name.as_str()))
            .cloned()
            .collect();
        // Every old one is gone before a new one starts: they share the
        // container name.
        for name in stale {
            if let Some(running) = self.containers.remove(&name) {
                info!(name = %name, "Stopping container extractor");
                running.cancel.cancel();
                running.task.await?;
            }
        }
        for (config, digest) in desired {
            if self.containers.contains_key(&config.name) {
                continue;
            }
            info!(
                name = %config.name,
                image = %config.image,
                mode = %config.mode,
                communication = %config.communication,
                "Starting container extractor"
            );
            let cancel = self.shutdown.child_token();
            let task = Arc::new(ContainerExtractor::new(
                config.clone(),
                Arc::clone(&self.pipeline),
                Arc::clone(&self.metrics),
                cancel.clone(),
            ))
            .spawn();
            self.containers.insert(
                config.name.clone(),
                Running {
                    fingerprint: digest,
                    cancel,
                    task,
                },
            );
        }
        Ok(())
    }

    async fn apply_vector(&mut self, config: &Config) -> anyhow::Result<()> {
        let vector = &config.extractors.vector;
        // Its topics are built once at start, so the suffix is part of it.
        let digest = fingerprint(&(vector, config.topic_suffix()))?;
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
            vector.clone(),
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
        self.vector = Some(Running {
            fingerprint: digest,
            cancel,
            task: manager,
        });
        Ok(())
    }

    async fn retire_ingest(&mut self) -> anyhow::Result<()> {
        let Some(running) = self.ingest.take() else {
            return Ok(());
        };
        running.cancel.cancel();
        match running.task {
            Some(server) => server
                .await
                .map_err(|e| anyhow::anyhow!("ingest server task: {e}"))?,
            None => Ok(()),
        }
    }

    async fn retire_vector(&mut self) -> anyhow::Result<()> {
        if let Some(running) = self.vector.take() {
            running.cancel.cancel();
            running.task.stop().await?;
            // Its listeners and containers are gone before a rebuild binds the
            // same ports and names.
            running.task.join().await;
        }
        Ok(())
    }

    /// Stop everything, once shutdown is cancelled.
    ///
    /// # Errors
    ///
    /// Returns the ingest server's own failure.
    pub async fn close(mut self) -> anyhow::Result<()> {
        let vector = self.retire_vector().await;
        for (_, running) in std::mem::take(&mut self.containers) {
            running.cancel.cancel();
            running.task.await?;
        }
        self.retire_ingest().await?;
        vector
    }

    /// Apply every reload until shutdown, then close. An intake that cannot
    /// start, or an ingest server that ends by itself, cancels shutdown so the
    /// process exits non-zero, as it would at startup.
    ///
    /// # Errors
    ///
    /// Returns what made an intake fail.
    pub async fn watch(mut self, shared: SharedConfig) -> anyhow::Result<()> {
        let mut versions = shared.subscribe();
        let mut reloads = true;
        let mut retry = false;
        let failed = loop {
            tokio::select! {
                biased;
                () = self.shutdown.cancelled() => break None,
                ended = ingest_ended(&mut self.ingest) => break Some(ended),
                changed = versions.changed(), if reloads => {
                    reloads = changed.is_ok();
                    if !reloads {
                        continue;
                    }
                }
                () = tokio::time::sleep(RESOLVE_RETRY), if retry => {}
            }
            let mut live = shared.get();
            if let Err(e) = resolve_ingest_specs(&mut live.ingest).await {
                error!(
                    error = %e,
                    retry_secs = RESOLVE_RETRY.as_secs(),
                    "the reloaded ingest.auth_token does not resolve, so the intakes are unchanged"
                );
                retry = true;
                continue;
            }
            retry = false;
            if let Err(e) = self.apply(&live).await {
                break Some(e);
            }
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

/// Resolve when the ingest server ends while nothing asked it to, and never
/// while there is no server.
async fn ingest_ended(ingest: &mut Option<Running<Option<IngestServer>>>) -> anyhow::Error {
    let Some(server) = ingest.as_mut().and_then(|r| r.task.as_mut()) else {
        return std::future::pending().await;
    };
    let ended = server.await;
    if let Some(running) = ingest.as_mut() {
        running.task = None;
    }
    match ended {
        Ok(Ok(())) => anyhow::anyhow!("ingest server stopped"),
        Ok(Err(e)) => e,
        Err(e) => anyhow::anyhow!("ingest server task: {e}"),
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpStream;
    use std::path::Path;

    use scalo::config::sensitive::SensitiveString;

    use super::*;
    use crate::extractor::fake_runtime;

    /// `run` records the image and holds stdout until `stop` kills it. A
    /// second stop of the same container records nothing.
    fn runtime(dir: &Path) -> String {
        fake_runtime::write(
            dir,
            &format!(
                r#"cd '{dir}'
case "$1" in
  run) for image; do :; done; echo $$ > "pid.$4"; echo "run $4 $image" >> log; exec sleep 60 ;;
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
        let metrics = Arc::new(Metrics::new());
        let pipeline = Arc::new(PipelineState::for_tests(
            SharedConfig::new(config.clone()),
            Arc::clone(&metrics),
            None,
        ));
        let shutdown = CancellationToken::new();
        (
            Intakes::new(pipeline, metrics, None, shutdown.clone()),
            shutdown,
        )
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

        intakes.apply(&config).await.unwrap();

        config.extractors.containers = vec![
            container("a", "img:2", &runtime),
            container("b", "img:1", &runtime),
        ];
        intakes.apply(&config).await.unwrap();
        let mut seen = log(dir.path(), 4).await;
        assert_eq!(seen[1], "stop dfe-fetcher-a", "the old one goes first");
        seen.drain(..2);
        seen.sort();
        assert_eq!(seen, ["run dfe-fetcher-a img:2", "run dfe-fetcher-b img:1"]);

        config.extractors.containers = vec![container("b", "img:1", &runtime)];
        intakes.apply(&config).await.unwrap();
        assert_eq!(log(dir.path(), 5).await[4], "stop dfe-fetcher-a");

        shutdown.cancel();
        intakes.close().await.unwrap();
        assert_eq!(log(dir.path(), 6).await[5], "stop dfe-fetcher-b");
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

    /// The reload reaches the running set through the watch, and a listener
    /// that cannot bind ends the process as it does at startup.
    #[tokio::test]
    async fn the_watch_applies_a_reload_and_stops_on_a_listener_that_cannot_bind() {
        let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = free_address();
        let mut config = Config::default();
        config.ingest.allow_unauthenticated = true;
        let shared = SharedConfig::new(config.clone());
        let (intakes, shutdown) = intakes(&config);
        let watch = tokio::spawn(intakes.watch(shared.clone()));

        config.ingest.enabled = true;
        config.ingest.bind_address.clone_from(&address);
        shared.update(config.clone());
        tokio::time::timeout(Duration::from_secs(10), async {
            while !listening(&address) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the reload started the listener");

        config.ingest.bind_address = held.local_addr().unwrap().to_string();
        shared.update(config);
        let error = tokio::time::timeout(Duration::from_secs(10), watch)
            .await
            .expect("the watch ends")
            .unwrap()
            .expect_err("the port is taken");
        assert!(error.to_string().contains("cannot bind"), "{error}");
        assert!(shutdown.is_cancelled());
    }
}
