use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, RecvTimeoutError, Sender, SyncSender, channel, sync_channel};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use fireweed_dsl::{Error, Result as DslResult};

const IDLE: Duration = Duration::from_secs(30);

type Job = Box<dyn FnOnce() + Send + 'static>;

pub(crate) struct Reply<T> {
    tx: Option<SyncSender<Result<T, Box<dyn Any + Send>>>>,
}

impl<T> Reply<T> {
    pub(crate) fn send(&mut self, value: T) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(Ok(value));
        }
    }
}

pub(crate) struct Pending<T> {
    done: Receiver<Result<T, Box<dyn Any + Send>>>,
}

pub(crate) struct Turn {
    deadline: Instant,
    decided: Arc<AtomicBool>,
    ready: SyncSender<()>,
}

impl Turn {
    pub(crate) fn remaining(&self) -> Duration {
        self.deadline.saturating_duration_since(Instant::now())
    }

    pub(crate) fn claim(self) -> bool {
        !self.remaining().is_zero()
            && !self.decided.swap(true, Ordering::AcqRel)
            && self.ready.send(()).is_ok()
    }
}

impl<T> Pending<T> {
    pub(crate) fn wait(self) -> T {
        match self.done.recv() {
            Ok(Ok(v)) => v,
            Ok(Err(p)) => resume_unwind(p),
            Err(_) => panic!("the space thread ended with a transaction queued"),
        }
    }
}

type Queue = Arc<Mutex<Option<Sender<Job>>>>;

#[derive(Default)]
pub(crate) struct Lane {
    tx: Queue,
}

impl Lane {
    pub(crate) fn start_waiting<T: Send + 'static>(
        &self,
        limit: Duration,
        expired: Error,
        f: impl FnOnce(&mut Reply<DslResult<T>>, Turn) + Send + 'static,
    ) -> DslResult<Pending<DslResult<T>>> {
        let (ready, admitted) = sync_channel(1);
        let decided = Arc::new(AtomicBool::new(false));
        let deadline = Instant::now() + limit;
        let turn = Turn {
            deadline,
            decided: decided.clone(),
            ready,
        };
        let pending = self.start(move |reply| f(reply, turn));
        if admitted.recv_timeout(deadline.saturating_duration_since(Instant::now()))
            == Err(RecvTimeoutError::Timeout)
            && !decided.swap(true, Ordering::AcqRel)
        {
            return Err(expired);
        }
        Ok(pending)
    }

    #[cfg(test)]
    pub(crate) fn run<T: Send + 'static>(&self, f: impl FnOnce() -> T + Send + 'static) -> T {
        self.run_reply(move |reply| {
            let v = f();
            reply.send(v);
        })
    }

    #[cfg(test)]
    pub(crate) fn run_reply<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Reply<T>) + Send + 'static,
    ) -> T {
        self.start(f).wait()
    }

    pub(crate) fn start<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Reply<T>) + Send + 'static,
    ) -> Pending<T> {
        let (done_tx, done_rx) = sync_channel::<Result<T, Box<dyn Any + Send>>>(1);
        let fallback_tx = done_tx.clone();
        let job: Job = Box::new(move || {
            let mut reply = Reply { tx: Some(done_tx) };
            let r = catch_unwind(AssertUnwindSafe(|| f(&mut reply)));
            if let Err(p) = r
                && reply.tx.is_some()
            {
                let _ = fallback_tx.send(Err(p));
            }
        });
        self.send(job);
        Pending { done: done_rx }
    }

    fn send(&self, job: Job) {
        let mut g = self.tx.lock().unwrap_or_else(|p| p.into_inner());
        let job = match &*g {
            Some(tx) => match tx.send(job) {
                Ok(()) => return,
                Err(e) => e.0,
            },
            None => job,
        };
        let (tx, rx) = channel::<Job>();
        tx.send(job).expect("the receiver is alive");
        *g = Some(tx);
        let queue = self.tx.clone();
        std::thread::Builder::new()
            .name("fireweed-space".into())
            .spawn(move || serve(&queue, rx))
            .expect("spawn the space thread");
    }
}

fn serve(queue: &Queue, rx: Receiver<Job>) {
    loop {
        match rx.recv_timeout(IDLE) {
            Ok(job) => job(),
            Err(_) => {
                let mut g = queue.lock().unwrap_or_else(|p| p.into_inner());
                match rx.try_recv() {
                    Ok(job) => {
                        drop(g);
                        job();
                    }
                    Err(_) => {
                        *g = None;
                        return;
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jobs_run_on_one_thread() {
        let lane = Arc::new(Lane::default());
        let log = Arc::new(Mutex::new(vec![]));
        let main = std::thread::current().id();
        std::thread::scope(|s| {
            for i in 0..16 {
                let (lane, log) = (&lane, log.clone());
                s.spawn(move || {
                    let t = lane.run(move || {
                        log.lock().unwrap().push(i);
                        std::thread::current().id()
                    });
                    assert_ne!(t, main);
                });
            }
        });
        assert_eq!(log.lock().unwrap().len(), 16);
        let a = lane.run(|| std::thread::current().id());
        let b = lane.run(|| std::thread::current().id());
        assert_eq!(a, b);
    }

    #[test]
    fn a_panic_reaches_the_caller_and_the_lane_survives() {
        let lane = Lane::default();
        let r = std::panic::catch_unwind(AssertUnwindSafe(|| lane.run(|| panic!("boom"))));
        assert!(r.is_err());
        assert_eq!(lane.run(|| 7), 7);
    }
}
