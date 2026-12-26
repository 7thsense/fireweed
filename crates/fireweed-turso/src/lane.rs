use std::any::Any;
use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::mpsc::{Receiver, Sender, SyncSender, channel, sync_channel};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use fireweed_dsl::{Error, Result as DslResult};

const IDLE: Duration = Duration::from_secs(30);
const MAINTENANCE_WAIT: Duration = Duration::from_secs(60);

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

#[derive(Default)]
struct Gate {
    maintenance: bool,
    next_ticket: u64,
    tickets: HashMap<u64, bool>,
}

struct MaintenanceGuard<'a>(&'a (Mutex<Gate>, Condvar));

impl<'a> MaintenanceGuard<'a> {
    fn enter(gate: &'a (Mutex<Gate>, Condvar)) -> Self {
        let mut g = gate.0.lock().unwrap_or_else(|p| p.into_inner());
        g.maintenance = true;
        gate.1.notify_all();
        Self(gate)
    }
}

impl Drop for MaintenanceGuard<'_> {
    fn drop(&mut self) {
        let mut g = self.0.0.lock().unwrap_or_else(|p| p.into_inner());
        g.maintenance = false;
        self.0.1.notify_all();
    }
}

pub(crate) struct Turn {
    gate: Arc<(Mutex<Gate>, Condvar)>,
    id: u64,
    settled: bool,
}

impl Turn {
    pub(crate) fn claim(mut self) -> bool {
        let mut g = self.gate.0.lock().unwrap_or_else(|p| p.into_inner());
        self.settled = true;
        let Some(admitted) = g.tickets.get_mut(&self.id) else {
            return false;
        };
        *admitted = true;
        self.gate.1.notify_all();
        true
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        let mut g = self.gate.0.lock().unwrap_or_else(|p| p.into_inner());
        g.tickets.remove(&self.id);
        self.gate.1.notify_all();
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
    gate: Arc<(Mutex<Gate>, Condvar)>,
}

impl Lane {
    pub(crate) fn in_maintenance<R>(&self, f: impl FnOnce() -> R) -> R {
        let _guard = MaintenanceGuard::enter(&self.gate);
        f()
    }

    pub(crate) fn start_waiting<T: Send + 'static>(
        &self,
        limit: Duration,
        expired: Error,
        f: impl FnOnce(&mut Reply<DslResult<T>>, Turn) + Send + 'static,
    ) -> DslResult<Pending<DslResult<T>>> {
        let id = {
            let mut g = self.gate.0.lock().unwrap_or_else(|p| p.into_inner());
            let id = g.next_ticket;
            g.next_ticket = g.next_ticket.wrapping_add(1);
            g.tickets.insert(id, false);
            id
        };
        let turn = Turn {
            gate: self.gate.clone(),
            id,
            settled: false,
        };
        let pending = self.start(move |reply| f(reply, turn));
        let mut remaining_wait = limit;
        let mut remaining_maintenance = MAINTENANCE_WAIT;
        let mut g = self.gate.0.lock().unwrap_or_else(|p| p.into_inner());
        loop {
            match g.tickets.get(&id).copied() {
                Some(true) => {
                    g.tickets.remove(&id);
                    return Ok(pending);
                }
                None => return Err(expired),
                Some(false) => {}
            }
            let in_maintenance = g.maintenance;
            let budget = if in_maintenance {
                remaining_maintenance
            } else {
                remaining_wait
            };
            if budget.is_zero() {
                g.tickets.remove(&id);
                return Err(expired);
            }
            let started = Instant::now();
            g = self
                .gate
                .1
                .wait_timeout(g, budget)
                .unwrap_or_else(|p| p.into_inner())
                .0;
            let elapsed = started.elapsed();
            if in_maintenance {
                remaining_maintenance = remaining_maintenance.saturating_sub(elapsed);
            } else {
                remaining_wait = remaining_wait.saturating_sub(elapsed);
            }
        }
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
