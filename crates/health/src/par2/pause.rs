use std::{future::Future, time::Duration};

use tokio::{sync::watch, time::Instant};
use tokio_util::sync::CancellationToken;

use super::Error;

/// Gate for one in-memory PAR2 attempt. Read callers wait before admitting
/// another BODY so requests already holding a lease can finish and release it.
#[derive(Clone)]
pub struct Pause(watch::Sender<Clock>);

#[derive(Clone, Copy, Default)]
struct Clock {
    paused_at: Option<Instant>,
    paused_for: Duration,
}

impl Clock {
    fn total_pause(self, now: Instant) -> Duration {
        self.paused_for + self.paused_at.map_or(Duration::ZERO, |at| now - at)
    }
}

impl Default for Pause {
    fn default() -> Self {
        Self(watch::channel(Clock::default()).0)
    }
}

impl Pause {
    /// Update foreground pressure for all stages of this attempt.
    pub fn set_paused(&self, paused: bool) {
        self.0
            .send_if_modified(|clock| match (paused, clock.paused_at) {
                (true, None) => {
                    clock.paused_at = Some(Instant::now());
                    true
                }
                (false, Some(at)) => {
                    clock.paused_for += Instant::now() - at;
                    clock.paused_at = None;
                    true
                }
                _ => false,
            });
    }

    pub(super) async fn ready(&self, cancel: &CancellationToken) -> Result<(), Error> {
        if cancel.is_cancelled() {
            return Err(Error::Cancelled);
        }
        if self.0.borrow().paused_at.is_none() {
            return Ok(());
        }
        let mut clock = self.0.subscribe();
        tokio::select! {
            biased;
            () = cancel.cancelled() => Err(Error::Cancelled),
            result = clock.wait_for(|clock| clock.paused_at.is_none()) => {
                result.map(|_| ()).map_err(|_| Error::Cancelled)
            }
        }
    }

    /// Expire a stage after its active allowance. The pinned operation continues
    /// to drain already-admitted work while the wall clock for the stage is held.
    pub async fn timeout<F: Future>(&self, budget: Duration, work: F) -> Option<F::Output> {
        let mut updates = self.0.subscribe();
        let (started, initial_pause) = {
            let clock = updates.borrow_and_update();
            let now = Instant::now();
            (now, clock.total_pause(now))
        };
        tokio::pin!(work);
        loop {
            let (paused, remaining) = {
                let clock = updates.borrow_and_update();
                let now = Instant::now();
                let pause = clock.total_pause(now).saturating_sub(initial_pause);
                let active = (now - started).saturating_sub(pause);
                (clock.paused_at.is_some(), budget.checked_sub(active)?)
            };
            if remaining.is_zero() {
                return None;
            }
            tokio::select! {
                result = &mut work => return Some(result),
                _ = updates.changed() => {}
                () = tokio::time::sleep(remaining), if !paused => {}
            }
        }
    }
}
