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

use crate::config::{ClosedGap, SignedFilesConfig, SignedSite};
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
    /// Whether the site's state was read before in this process.
    is_opened: bool,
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

impl Known {
    /// Go on from a state just opened, in which `finished` files are finished.
    fn open(
        &mut self,
        site: &str,
        entry: &SignedSite,
        finished: BTreeMap<String, u64>,
        has_no_state: bool,
    ) {
        if has_no_state && !self.is_opened {
            warn!(
                %site,
                "A site has files in the folder and no state, because it's new or its state is \
                 lost: every file there is read, missing numbers before them show as gaps, and \
                 a generation with no file there shows none"
            );
        }
        for generation in self.finished.keys() {
            if !finished.contains_key(generation) {
                warn!(
                    %site,
                    %generation,
                    "A site's state has lost a generation: files still in the folder are read \
                     again, and older ones that are missing no longer show"
                );
            }
        }
        let last = std::mem::take(&mut self.finished);
        for (generation, count) in finished {
            // A file finished since the last look has yet to be timed.
            let timed = match last.get(&generation) {
                Some(timed) => count.min(*timed),
                None if self.is_opened => 0,
                None => count,
            };
            self.finished.insert(generation, timed);
        }
        self.is_opened = true;
        self.entries.retain(|(generation, first, last)| {
            let is_same = |gap: &ClosedGap| {
                (&gap.generation, gap.first, gap.last) == (generation, *first, *last)
            };
            entry.closed_gaps.iter().any(is_same)
        });
        self.unknown
            .retain(|generation| entry.accept_generation.as_ref() == Some(generation));
    }

    /// Take the `count` files finished of `generation` now. Answers whether one
    /// was finished since the last look.
    fn is_moved(&mut self, generation: String, count: u64) -> bool {
        // The count falls while a finished number has another file to read.
        let last = self.finished.insert(generation, count);
        count > last.unwrap_or(0)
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
    /// Watch `site`, the one site `receiver` reads. A file finished before this
    /// process started doesn't move the time of the last one. `has_no_state` says
    /// the site had files in the folder and no state before `receiver` opened.
    ///
    /// # Errors
    ///
    /// Returns an error when the reader is closed.
    pub async fn new(
        receiver: Arc<SignedFileReceiver>,
        site: &str,
        entry: &SignedSite,
        reported: &Mutex<Reported>,
        has_no_state: bool,
    ) -> TransportResult<Self> {
        let gaps = Self {
            receiver,
            site: site.to_owned(),
            entry: entry.clone(),
            known: reported.lock().await.of(site),
            fail_warned_at: AtomicU64::new(0),
        };
        let finished = gaps.finished().await?;
        gaps.known
            .lock()
            .await
            .open(site, entry, finished, has_no_state);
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
            if known.is_moved(generation, count) {
                series::last_finished(&self.site).set(unix_now_ms() as f64 / 1_000.0);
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
    use super::{BTreeMap, ClosedGap, Known, SignedSite, left_of};

    /// Each step opens the site's state or looks at it, with the files finished.
    #[test]
    fn a_file_finished_since_the_last_look_is_timed_once() {
        let looks = |known: &mut Known, count| known.is_moved("a".into(), count);
        for (case, steps, timed) in [
            ("done before the start", vec![(true, 5), (false, 5)], 0),
            ("one more", vec![(true, 5), (false, 6), (false, 6)], 1),
            (
                "done as a reload began",
                vec![(true, 5), (true, 6), (false, 6)],
                1,
            ),
            (
                "a first file, then a reload",
                vec![(true, 0), (true, 1), (false, 1)],
                1,
            ),
            (
                "state lost",
                vec![(true, 9), (true, 0), (false, 1), (false, 2)],
                2,
            ),
            (
                "state from a copy",
                vec![(true, 9), (true, 4), (false, 5)],
                1,
            ),
            (
                "a second file of a number",
                vec![(true, 5), (false, 4), (false, 5)],
                1,
            ),
        ] {
            let mut known = Known::default();
            let mut moved = 0;
            for (is_open, count) in steps {
                if is_open {
                    let finished = (count > 0).then(|| ("a".to_owned(), count));
                    known.open(
                        "north-1",
                        &SignedSite::default(),
                        finished.into_iter().collect(),
                        false,
                    );
                } else {
                    moved += u32::from(looks(&mut known, count));
                }
            }
            assert_eq!(moved, timed, "{case}");
        }
    }

    #[test]
    fn a_generation_the_state_has_lost_is_logged_and_old_entries_are_dropped() {
        let target = "dfe_fetcher::signed_files::gaps";
        let warned = crate::logged::Events::at(tracing::Level::WARN, target);
        let _logging = tracing::subscriber::set_default(warned.clone());
        let mut known = Known::default();
        let state = |names: &[&str]| -> BTreeMap<String, u64> {
            names.iter().map(|name| ((*name).to_owned(), 3)).collect()
        };
        let gap = |first| ClosedGap {
            generation: "a".into(),
            first,
            last: 9,
            why: "lost".into(),
        };
        let entry = SignedSite {
            closed_gaps: vec![gap(2)],
            accept_generation: Some("b".into()),
            ..SignedSite::default()
        };
        known.open("north-1", &entry, state(&["a", "b"]), false);
        known.entries = [("a".into(), 1, 9), ("a".into(), 2, 9)].into();
        known.unknown = ["a".into(), "b".into()].into();
        known.open("north-1", &entry, state(&["b", "c"]), true);
        assert_eq!(warned.count(), 1);
        assert!(known.entries.iter().eq(&[("a".to_owned(), 2, 9)]));
        assert!(known.unknown.iter().eq(["b"]));
    }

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
