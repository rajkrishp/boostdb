//! Coordinates the threads that flush and compact with the ones that write.
//!
//! What there is to do follows from the database's state, so nothing is queued: a thread is
//! woken when that changed, and looks. Whoever changes it calls [`Background::notify`]
//! *after* the change, which can't slip between another thread's look and its going to sleep,
//! as both happen under the same lock.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard};

use crate::error::{Error, Result};

#[derive(Default)]
pub struct Background {
    state: Mutex<State>,
    changed: Condvar,
    /// Set for good once writing to disk has failed.
    failed: AtomicBool,
    closing: AtomicBool,
}

#[derive(Default)]
struct State {
    /// Jobs being worked on.
    busy: usize,
    /// Why a job failed, until a write has reported it.
    error: Option<Error>,
}

impl Background {
    /// Does the jobs that `next_job` finds, one at a time, until one fails or the database is
    /// closed. The body of a background thread.
    pub fn run<J>(&self, next_job: impl Fn() -> Option<J>, work: impl Fn(J) -> Result<()>) {
        while let Some(job) = self.wait_for_job(&next_job) {
            // Without this, a panic would leave writers waiting for a thread that is gone.
            let result = catch_unwind(AssertUnwindSafe(|| work(job)));
            self.state().busy -= 1;
            match result {
                Ok(Ok(())) => self.notify(),
                Ok(Err(e)) => self.fail(Some(e)),
                Err(_) => self.fail(None),
            }
        }
    }

    fn wait_for_job<J>(&self, next_job: impl Fn() -> Option<J>) -> Option<J> {
        let mut state = self.state();
        loop {
            if self.has_failed() || self.closing.load(Ordering::Relaxed) {
                return None;
            }
            if let Some(job) = next_job() {
                state.busy += 1;
                return Some(job);
            }
            state = self.wait(state);
        }
    }

    /// Wakes the threads waiting for something that may now be the case.
    pub fn notify(&self) {
        drop(self.state());
        self.changed.notify_all();
    }

    /// Stops background work and writes, until the database is reopened. The next write
    /// reports `error`, unless the caller will.
    pub fn fail(&self, error: Option<Error>) {
        let mut state = self.state();
        self.failed.store(true, Ordering::Relaxed);
        if state.error.is_none() {
            state.error = error;
        }
        drop(state);
        self.changed.notify_all();
    }

    pub fn has_failed(&self) -> bool {
        self.failed.load(Ordering::Relaxed)
    }

    /// Returns an error if [`fail`](Self::fail) was called: the first time the reason, if
    /// nobody has seen it yet.
    pub fn check(&self) -> Result<()> {
        if self.has_failed() {
            return Err(self.state().error.take().unwrap_or(Error::WalPoisoned));
        }
        Ok(())
    }

    /// Blocks until `condition` holds, or returns why it never will.
    pub fn wait_until(&self, condition: impl Fn() -> bool) -> Result<()> {
        self.wait_while(|_| !condition())
    }

    /// Like [`wait_until`](Self::wait_until), and also until no job is being worked on.
    pub fn wait_until_idle(&self, condition: impl Fn() -> bool) -> Result<()> {
        self.wait_while(|state| state.busy > 0 || !condition())
    }

    fn wait_while(&self, condition: impl Fn(&State) -> bool) -> Result<()> {
        let mut state = self.state();
        while !self.has_failed() {
            if !condition(&state) {
                return Ok(());
            }
            state = self.wait(state);
        }
        drop(state);
        self.check()
    }

    /// Tells background threads to stop at the next opportunity.
    pub fn close(&self) {
        self.closing.store(true, Ordering::Relaxed);
        self.notify();
    }

    /// Set once [`close`](Self::close) has been called, for long jobs to check.
    pub fn closing(&self) -> &AtomicBool {
        &self.closing
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn wait<'a>(&self, state: MutexGuard<'a, State>) -> MutexGuard<'a, State> {
        self.changed.wait(state).unwrap_or_else(|e| e.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;
    use std::thread;
    use std::time::Duration;

    use super::*;

    const A_MOMENT: Duration = Duration::from_millis(50);

    #[test]
    fn jobs_run_when_notified_and_waiting_sees_them_done() {
        let background = Background::default();
        let (requested, done) = (AtomicUsize::new(0), AtomicUsize::new(0));
        thread::scope(|s| {
            s.spawn(|| {
                background.run(
                    || {
                        (done.load(Ordering::SeqCst) < requested.load(Ordering::SeqCst))
                            .then_some(())
                    },
                    |()| {
                        done.fetch_add(1, Ordering::SeqCst);
                        Ok(())
                    },
                );
            });
            for n in 1..=100 {
                requested.store(n, Ordering::SeqCst);
                background.notify();
                background
                    .wait_until(|| done.load(Ordering::SeqCst) == n)
                    .unwrap();
            }
            background.close();
        });
    }

    #[test]
    fn idle_means_the_last_job_has_returned() {
        let background = Background::default();
        let (started, returned) = (AtomicBool::new(false), AtomicBool::new(false));
        let has_started = || started.load(Ordering::SeqCst);
        thread::scope(|s| {
            s.spawn(|| {
                background.run(
                    || (!has_started()).then_some(()),
                    |()| {
                        started.store(true, Ordering::SeqCst);
                        background.notify();
                        thread::sleep(A_MOMENT);
                        returned.store(true, Ordering::SeqCst);
                        Ok(())
                    },
                );
            });
            background.wait_until(has_started).unwrap();
            assert!(!returned.load(Ordering::SeqCst));
            background.wait_until_idle(has_started).unwrap();
            assert!(returned.load(Ordering::SeqCst));
            background.close();
        });
    }

    #[test]
    fn a_failure_ends_waiting() {
        let background = Background::default();
        thread::scope(|s| {
            let waiting = s.spawn(|| background.wait_until(|| false));
            thread::sleep(A_MOMENT);
            background.fail(Some(Error::Locked));
            assert!(matches!(waiting.join().unwrap(), Err(Error::Locked)));
        });
        assert!(matches!(background.check(), Err(Error::WalPoisoned)));
        // Even for something that is the case.
        assert!(background.wait_until(|| true).is_err());
        // And no more jobs are done.
        background.run(|| Some(()), |()| unreachable!());
    }

    #[test]
    fn a_panicking_job_counts_as_a_failure() {
        let background = Background::default();
        background.run(|| Some(()), |()| panic!("on purpose, for a test"));
        assert!(matches!(background.check(), Err(Error::WalPoisoned)));
    }
}
