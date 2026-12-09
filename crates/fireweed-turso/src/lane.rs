//! One thread per busy space: every transaction on a space runs on that
//! space's thread, so its MVCC structures stay hot in one core's caches
//! instead of moving between the threads of the blocking pool. Measured: the
//! same single-connection work costs 1.8x the CPU when 16 concurrent workers
//! run it on 16 threads rather than on one.
//!
//! A caller still blocks until its own transaction commits and gets its own
//! result: this changes where the work runs, not what it does. The thread
//! exits after [`IDLE`] without work and is started again by the next job.

use std::any::Any;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::mpsc::{Receiver, Sender, SyncSender, channel, sync_channel};
use std::sync::{Arc, Mutex};
use std::time::Duration;

const IDLE: Duration = Duration::from_secs(30);

type Job = Box<dyn FnOnce() + Send + 'static>;

/// Sends the result back to the waiting caller of [`Lane::run_reply`] before
/// optional post-reply maintenance runs on the lane thread.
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

/// The running thread's queue. Sending, and the thread's decision to exit
/// when idle, both happen under this lock, so a job is never sent to a
/// thread that has decided to exit.
type Queue = Arc<Mutex<Option<Sender<Job>>>>;

#[derive(Default)]
pub(crate) struct Lane {
    tx: Queue,
}

impl Lane {
    /// Runs `f` on the lane's thread and returns its result. A panic in `f`
    /// is raised again in the caller.
    #[cfg(test)]
    pub(crate) fn run<T: Send + 'static>(&self, f: impl FnOnce() -> T + Send + 'static) -> T {
        self.run_reply(move |reply| {
            let v = f();
            reply.send(v);
        })
    }

    /// Runs `f` on the lane's thread. `f` calls [`Reply::send`] once its
    /// caller-visible result is ready, allowing follow-up maintenance (such
    /// as a checkpoint) to run after the caller wakes up. A panic before
    /// `send` is raised in the caller.
    pub(crate) fn run_reply<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut Reply<T>) + Send + 'static,
    ) -> T {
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
        match done_rx.recv() {
            Ok(Ok(v)) => v,
            Ok(Err(p)) => resume_unwind(p),
            Err(_) => panic!("the space thread ended with a transaction queued"),
        }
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
