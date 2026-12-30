// Project:   dfe-fetcher
// File:      crates/fetcher/src/signed_files/gaps.rs
// Purpose:   Close the gaps and accept the generations the config names
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Applies `closed_gaps` and `accept_generation` to a site's reader, and counts
//! the files it finishes. scalo logs and serves what is missing.

use std::collections::{BTreeMap, BTreeSet};
use std::convert::Infallible;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Duration;

use scalo::transport::{SignedFileReceiver, TransportResult};
use tokio::sync::Mutex;
use tokio::time::{Instant, MissedTickBehavior};
use tracing::{error, info, warn};

use crate::config::{SignedFilesConfig, SignedSite};
use crate::pipeline::unix_now_ms;
use crate::signed_files::series;

const LOOK_EVERY: Duration = Duration::from_secs(5);
const FAIL_WARN_EVERY_MS: u64 = 60_000;
/// The most runs of files a log line names of one generation.
const RUNS_SAID: usize = 16;

/// What has been logged and counted of each site served, kept over a reload.
/// Each site has its own lock, as a look at one can take a while.
#[derive(Debug, Default)]
pub struct Reported(BTreeMap<String, Arc<Mutex<Known>>>);

#[derive(Debug, Default)]
struct Known {
    /// How many files were finished at the last look, by generation.
    finished: BTreeMap<String, u64>,
    /// Each `closed_gaps` entry that closed a gap or was warned of.
    entries: BTreeSet<(String, u64, u64)>,
    /// Each `accept_generation` that was warned of.
    unknown: BTreeSet<String>,
}

impl Reported {
    /// Serve the series of each site in `config`, and forget the other sites.
    pub fn serve(&mut self, config: &SignedFilesConfig) {
        self.0.retain(|site, _| {
            let is_kept = config.enabled && config.sites.contains_key(site);
            if !is_kept {
                series::stop(site);
            }
            is_kept
        });
        if config.enabled {
            for site in config.sites.keys() {
                self.0.entry(site.clone()).or_insert_with(|| {
                    series::start(site);
                    Arc::default()
                });
            }
        }
    }

    fn of(&mut self, site: &str) -> Arc<Mutex<Known>> {
        Arc::clone(self.0.entry(site.to_owned()).or_default())
    }
}

/// Holds one site's reader to the site's entry in the config.
pub struct Gaps {
    receiver: Arc<SignedFileReceiver>,
    site: String,
    entry: SignedSite,
    known: Arc<Mutex<Known>>,
    fail_warned_at: AtomicU64,
}

impl Gaps {
    /// Watch `site`, the one site `receiver` reads. A file finished before now
    /// doesn't move the time of the last one.
    ///
    /// # Errors
    ///
    /// Returns an error when the reader is closed.
    pub async fn new(
        receiver: Arc<SignedFileReceiver>,
        site: &str,
        entry: &SignedSite,
        reported: &Mutex<Reported>,
    ) -> TransportResult<Self> {
        let gaps = Self {
            receiver,
            site: site.to_owned(),
            entry: entry.clone(),
            known: reported.lock().await.of(site),
            fail_warned_at: AtomicU64::new(0),
        };
        let finished = gaps.finished().await?;
        let mut known = gaps.known.lock().await;
        for (generation, count) in finished {
            known.finished.entry(generation).or_insert(count);
        }
        drop(known);
        Ok(gaps)
    }

    /// Look every few seconds. A look that fails is made again.
    pub async fn watch(&self) -> Infallible {
        let mut due = tokio::time::interval_at(Instant::now() + LOOK_EVERY, LOOK_EVERY);
        due.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            due.tick().await;
            if let Err(e) = self.look().await
                && scalo::logger::log_debounced(&self.fail_warned_at, FAIL_WARN_EVERY_MS)
            {
                error!(
                    site = %self.site,
                    error = %e,
                    "What a site's signed files are missing can't be read, so it's tried again"
                );
            }
        }
    }

    async fn look(&self) -> TransportResult<()> {
        let mut known = self.known.lock().await;
        self.time_finished(&mut known).await?;
        self.accept(&mut known).await?;
        self.close(&mut known).await
    }

    /// How many files of each generation are finished.
    async fn finished(&self) -> TransportResult<BTreeMap<String, u64>> {
        let mut finished = BTreeMap::new();
        for start in self.receiver.sites().await? {
            let runs = self
                .receiver
                .finished(&start.site, start.generation)
                .await?;
            let count = runs.iter().map(|(first, last)| last - first + 1).sum();
            finished.insert(start.generation.to_string(), count);
        }
        Ok(finished)
    }

    /// The numbers of the files that are neither finished nor in a gap, by
    /// generation.
    ///
    /// # Errors
    ///
    /// Returns an error when the reader is closed.
    pub async fn waiting(&self) -> TransportResult<String> {
        let gaps = self.receiver.gaps().await?;
        let mut all = Vec::new();
        for start in self.receiver.sites().await? {
            let generation = start.generation;
            let mut done = self.receiver.finished(&start.site, generation).await?;
            let missing = gaps.iter().filter(|gap| gap.generation == generation);
            done.extend(missing.map(|gap| (gap.first, gap.last)));
            let left = left_of(start.highest, done);
            if left.is_empty() {
                continue;
            }
            let more = if left.len() > RUNS_SAID {
                " and more"
            } else {
                ""
            };
            let runs: Vec<String> = left
                .iter()
                .take(RUNS_SAID)
                .map(|(first, last)| match last - first {
                    0 => first.to_string(),
                    _ => format!("{first}-{last}"),
                })
                .collect();
            all.push(format!("{} of {generation}{more}", runs.join(", ")));
        }
        Ok(all.join(" and "))
    }

    /// Set the time of the last finished file when there are more of them.
    async fn time_finished(&self, known: &mut Known) -> TransportResult<()> {
        for (generation, count) in self.finished().await? {
            let counted = known.finished.entry(generation).or_default();
            // The count falls while a finished number has another file to read.
            if count > *counted {
                series::last_finished(&self.site).set(unix_now_ms() as f64 / 1_000.0);
                *counted = count;
            }
        }
        Ok(())
    }

    async fn accept(&self, known: &mut Known) -> TransportResult<()> {
        let Some(named) = &self.entry.accept_generation else {
            return Ok(());
        };
        let site = &self.site;
        let starts = self.receiver.sites().await?;
        let start = starts
            .into_iter()
            .find(|start| start.generation.to_string() == *named);
        match start {
            Some(start) if start.is_unaccepted => {
                self.receiver
                    .accept_generation(site, start.generation)
                    .await?;
                info!(%site, generation = %named, "A new generation of a site's signed files is accepted");
            }
            Some(_) => {}
            None => {
                if known.unknown.insert(named.clone()) {
                    warn!(
                        %site,
                        generation = %named,
                        "accept_generation names a generation no signed file of the site has"
                    );
                }
            }
        }
        Ok(())
    }

    async fn close(&self, known: &mut Known) -> TransportResult<()> {
        let site = &self.site;
        for closed in &self.entry.closed_gaps {
            let generation = &closed.generation;
            let mut open = self.receiver.gaps().await?;
            open.retain(|gap| {
                gap.generation.to_string() == *generation
                    && gap.first <= closed.last
                    && gap.last >= closed.first
            });
            let is_first = known
                .entries
                .insert((generation.clone(), closed.first, closed.last));
            if open.is_empty() && is_first {
                warn!(
                    %site,
                    %generation,
                    first = closed.first,
                    last = closed.last,
                    "closed_gaps names no open gap: the files are read, closed already or not due \
                     yet"
                );
            }
            for mut gap in open {
                gap.first = gap.first.max(closed.first);
                gap.last = gap.last.min(closed.last);
                self.receiver.close_gap(&gap, &closed.why).await?;
                info!(
                    %site,
                    %generation,
                    first = gap.first,
                    last = gap.last,
                    why = %closed.why,
                    "A gap in a site's signed files is closed by the config"
                );
            }
        }
        Ok(())
    }
}

/// The runs of 1 to `highest` that are in none of `done`.
fn left_of(highest: u64, mut done: Vec<(u64, u64)>) -> Vec<(u64, u64)> {
    done.sort_unstable();
    let (mut left, mut next) = (Vec::new(), 1);
    for (first, last) in done {
        if first > next {
            left.push((next, first - 1));
        }
        next = next.max(last.saturating_add(1));
    }
    if next <= highest {
        left.push((next, highest));
    }
    left
}

#[cfg(test)]
mod tests {
    use super::left_of;

    #[test]
    fn the_files_left_are_those_in_no_run() {
        for (highest, done, left) in [
            (0, vec![], vec![]),
            (3, vec![], vec![(1, 3)]),
            (
                9,
                vec![(7, 7), (2, 3), (3, 5)],
                vec![(1, 1), (6, 6), (8, 9)],
            ),
            (4, vec![(1, 4)], vec![]),
        ] {
            assert_eq!(left_of(highest, done.clone()), left, "{highest}: {done:?}");
        }
    }
}
