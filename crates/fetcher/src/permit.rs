// Project:   dfe-fetcher
// File:      crates/fetcher/src/permit.rs
// Purpose:   The concurrency permit a scheduled tick runs under
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! A tick's place under `scheduler.max_concurrent_fetches`.
//!
//! A tick whose flush is held by an output gives its place up, so the sources
//! whose outputs still take records keep fetching, and takes one again before
//! it asks its provider for more.

use std::future::Future;
use std::sync::Arc;

use parking_lot::Mutex;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::metrics::Metrics;

tokio::task_local! {
    static TICK: Arc<TickPermit>;
}

/// One tick's permit, counted in the active-fetch gauge while it is held.
pub(crate) struct TickPermit {
    slots: Arc<Semaphore>,
    metrics: Arc<Metrics>,
    held: Mutex<Option<OwnedSemaphorePermit>>,
}

impl TickPermit {
    /// Wait for a permit of `slots`, or `None` once `slots` is closed.
    pub(crate) async fn acquire(slots: Arc<Semaphore>, metrics: Arc<Metrics>) -> Option<Arc<Self>> {
        let tick = Self {
            slots,
            metrics,
            held: Mutex::new(None),
        };
        tick.take().await.then(|| Arc::new(tick))
    }

    /// Run `work` as this permit's tick.
    pub(crate) async fn run<F: Future>(self: &Arc<Self>, work: F) -> F::Output {
        TICK.scope(Arc::clone(self), work).await
    }

    async fn take(&self) -> bool {
        if self.held.lock().is_some() {
            return true;
        }
        let Ok(permit) = Arc::clone(&self.slots).acquire_owned().await else {
            return false;
        };
        *self.held.lock() = Some(permit);
        self.metrics.inc_active_fetches();
        true
    }

    fn give_up(&self) {
        if self.held.lock().take().is_some() {
            self.metrics.dec_active_fetches();
        }
    }
}

impl Drop for TickPermit {
    fn drop(&mut self) {
        self.give_up();
    }
}

/// Give up the permit of the tick this task runs, if it runs one.
pub(crate) fn give_up() {
    // Outside a scheduled tick there is no permit to give up.
    let _ = TICK.try_with(|tick| tick.give_up());
}

/// Whether this task runs a tick that has given its permit up.
pub(crate) fn given_up() -> bool {
    TICK.try_with(|tick| tick.held.lock().is_none())
        .unwrap_or(false)
}

/// Take a permit again for the tick this task runs, if it runs one and gave its
/// permit up.
pub(crate) async fn take_back() {
    if let Ok(tick) = TICK.try_with(Arc::clone) {
        tick.take().await;
    }
}
