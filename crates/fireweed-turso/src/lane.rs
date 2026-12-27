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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Expiry {
    Normal,
    Maintenance,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TicketState {
    Waiting,
    Admitted,
    Expired(Expiry),
    Dropped,
}

struct Ticket {
    state: TicketState,
    start_normal: Duration,
    start_maintenance: Duration,
    normal_limit: Option<Duration>,
    maintenance_limit: Duration,
}

impl Ticket {
    fn expiry(&self, normal_elapsed: Duration, maintenance_elapsed: Duration) -> Option<Expiry> {
        if maintenance_elapsed.saturating_sub(self.start_maintenance) >= self.maintenance_limit {
            return Some(Expiry::Maintenance);
        }
        if let Some(limit) = self.normal_limit
            && normal_elapsed.saturating_sub(self.start_normal) >= limit
        {
            return Some(Expiry::Normal);
        }
        None
    }

    fn current_budget(
        &self,
        in_maintenance: bool,
        normal_elapsed: Duration,
        maintenance_elapsed: Duration,
    ) -> Option<Duration> {
        if in_maintenance {
            Some(
                self.maintenance_limit
                    .saturating_sub(maintenance_elapsed.saturating_sub(self.start_maintenance)),
            )
        } else {
            self.normal_limit
                .map(|limit| limit.saturating_sub(normal_elapsed.saturating_sub(self.start_normal)))
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum WaitPoll {
    Admitted,
    Expired(Expiry),
    Dropped,
    Wait(Option<Duration>),
}

struct Gate {
    maintenance_depth: usize,
    phase_since: Instant,
    normal_elapsed: Duration,
    maintenance_elapsed: Duration,
    next_ticket: u64,
    tickets: HashMap<u64, Ticket>,
}

impl Default for Gate {
    fn default() -> Self {
        Self::new(Instant::now())
    }
}

impl Gate {
    fn new(now: Instant) -> Self {
        Self {
            maintenance_depth: 0,
            phase_since: now,
            normal_elapsed: Duration::ZERO,
            maintenance_elapsed: Duration::ZERO,
            next_ticket: 0,
            tickets: HashMap::new(),
        }
    }

    fn in_maintenance(&self) -> bool {
        self.maintenance_depth > 0
    }

    fn advance(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.phase_since);
        if self.in_maintenance() {
            self.maintenance_elapsed = self.maintenance_elapsed.saturating_add(elapsed);
        } else {
            self.normal_elapsed = self.normal_elapsed.saturating_add(elapsed);
        }
        if now > self.phase_since {
            self.phase_since = now;
        }
    }

    fn enter_maintenance(&mut self, now: Instant) -> bool {
        self.advance(now);
        self.maintenance_depth += 1;
        self.maintenance_depth == 1
    }

    fn exit_maintenance(&mut self, now: Instant) -> bool {
        self.advance(now);
        self.maintenance_depth = self.maintenance_depth.saturating_sub(1);
        self.maintenance_depth == 0
    }

    fn register(
        &mut self,
        normal_limit: Option<Duration>,
        maintenance_limit: Duration,
        now: Instant,
    ) -> u64 {
        self.advance(now);
        let id = self.next_ticket;
        self.next_ticket = self.next_ticket.wrapping_add(1);
        self.tickets.insert(
            id,
            Ticket {
                state: TicketState::Waiting,
                start_normal: self.normal_elapsed,
                start_maintenance: self.maintenance_elapsed,
                normal_limit,
                maintenance_limit,
            },
        );
        id
    }

    fn claim(&mut self, id: u64, now: Instant) -> bool {
        self.advance(now);
        let (normal_elapsed, maintenance_elapsed) = (self.normal_elapsed, self.maintenance_elapsed);
        let Some(ticket) = self.tickets.get_mut(&id) else {
            return false;
        };
        if ticket.state != TicketState::Waiting {
            return false;
        }
        if let Some(reason) = ticket.expiry(normal_elapsed, maintenance_elapsed) {
            ticket.state = TicketState::Expired(reason);
            return false;
        }
        ticket.state = TicketState::Admitted;
        true
    }

    fn poll_waiter(&mut self, id: u64, now: Instant) -> WaitPoll {
        self.advance(now);
        let Some(ticket) = self.tickets.get(&id) else {
            return WaitPoll::Dropped;
        };
        match ticket.state {
            TicketState::Admitted => {
                self.tickets.remove(&id);
                WaitPoll::Admitted
            }
            TicketState::Expired(reason) => {
                self.tickets.remove(&id);
                WaitPoll::Expired(reason)
            }
            TicketState::Dropped => {
                self.tickets.remove(&id);
                WaitPoll::Dropped
            }
            TicketState::Waiting => {
                if let Some(reason) = ticket.expiry(self.normal_elapsed, self.maintenance_elapsed) {
                    self.tickets.remove(&id);
                    WaitPoll::Expired(reason)
                } else {
                    WaitPoll::Wait(ticket.current_budget(
                        self.in_maintenance(),
                        self.normal_elapsed,
                        self.maintenance_elapsed,
                    ))
                }
            }
        }
    }

    fn drop_turn(&mut self, id: u64) {
        if let Some(ticket) = self.tickets.get_mut(&id)
            && ticket.state == TicketState::Waiting
        {
            ticket.state = TicketState::Dropped;
        }
    }
}

struct MaintenanceGuard<'a>(&'a (Mutex<Gate>, Condvar));

impl<'a> MaintenanceGuard<'a> {
    fn enter(gate: &'a (Mutex<Gate>, Condvar)) -> Self {
        let mut g = gate.0.lock().unwrap_or_else(|p| p.into_inner());
        if g.enter_maintenance(Instant::now()) {
            gate.1.notify_all();
        }
        Self(gate)
    }
}

impl Drop for MaintenanceGuard<'_> {
    fn drop(&mut self) {
        let mut g = self.0.0.lock().unwrap_or_else(|p| p.into_inner());
        if g.exit_maintenance(Instant::now()) {
            self.0.1.notify_all();
        }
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
        let ok = g.claim(self.id, Instant::now());
        self.gate.1.notify_all();
        ok
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        let mut g = self.gate.0.lock().unwrap_or_else(|p| p.into_inner());
        g.drop_turn(self.id);
        self.gate.1.notify_all();
    }
}

struct WaiterTicketGuard<'a> {
    gate: &'a (Mutex<Gate>, Condvar),
    id: u64,
    active: bool,
}

impl Drop for WaiterTicketGuard<'_> {
    fn drop(&mut self) {
        if self.active {
            let mut g = self.gate.0.lock().unwrap_or_else(|p| p.into_inner());
            g.tickets.remove(&self.id);
        }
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
        normal_limit: Option<Duration>,
        normal_expired: Error,
        maintenance_expired: Error,
        f: impl FnOnce(&mut Reply<DslResult<T>>, Turn) + Send + 'static,
    ) -> DslResult<Pending<DslResult<T>>> {
        self.start_waiting_with_limits(
            normal_limit,
            MAINTENANCE_WAIT,
            normal_expired,
            maintenance_expired,
            f,
        )
    }

    fn start_waiting_with_limits<T: Send + 'static>(
        &self,
        normal_limit: Option<Duration>,
        maintenance_limit: Duration,
        normal_expired: Error,
        maintenance_expired: Error,
        f: impl FnOnce(&mut Reply<DslResult<T>>, Turn) + Send + 'static,
    ) -> DslResult<Pending<DslResult<T>>> {
        let id = {
            let mut g = self.gate.0.lock().unwrap_or_else(|p| p.into_inner());
            g.register(normal_limit, maintenance_limit, Instant::now())
        };
        let mut guard = WaiterTicketGuard {
            gate: &self.gate,
            id,
            active: true,
        };
        let turn = Turn {
            gate: self.gate.clone(),
            id,
            settled: false,
        };
        let pending = self.start(move |reply| f(reply, turn));
        let mut g = self.gate.0.lock().unwrap_or_else(|p| p.into_inner());
        loop {
            match g.poll_waiter(id, Instant::now()) {
                WaitPoll::Admitted => {
                    guard.active = false;
                    return Ok(pending);
                }
                WaitPoll::Expired(Expiry::Normal) => {
                    guard.active = false;
                    return Err(normal_expired);
                }
                WaitPoll::Expired(Expiry::Maintenance) | WaitPoll::Dropped => {
                    guard.active = false;
                    return Err(maintenance_expired);
                }
                WaitPoll::Wait(Some(budget)) => {
                    g = self
                        .gate
                        .1
                        .wait_timeout(g, budget)
                        .unwrap_or_else(|p| p.into_inner())
                        .0;
                }
                WaitPoll::Wait(None) => {
                    g = self.gate.1.wait(g).unwrap_or_else(|p| p.into_inner());
                }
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

    #[test]
    fn phase_transitions_charge_each_budget_even_with_delayed_wakeup() {
        let t0 = Instant::now();
        let mut gate = Gate::new(t0);
        let id = gate.register(
            Some(Duration::from_millis(100)),
            Duration::from_millis(500),
            t0,
        );
        assert!(gate.enter_maintenance(t0 + Duration::from_millis(30)));
        assert!(gate.exit_maintenance(t0 + Duration::from_millis(430)));
        assert_eq!(
            gate.poll_waiter(id, t0 + Duration::from_millis(450)),
            WaitPoll::Wait(Some(Duration::from_millis(50)))
        );

        let id2 = gate.register(
            Some(Duration::from_millis(100)),
            Duration::from_millis(500),
            t0 + Duration::from_millis(450),
        );
        assert!(gate.enter_maintenance(t0 + Duration::from_millis(450)));
        assert!(gate.exit_maintenance(t0 + Duration::from_millis(750)));
        assert_eq!(
            gate.poll_waiter(id2, t0 + Duration::from_millis(780)),
            WaitPoll::Wait(Some(Duration::from_millis(70)))
        );
        assert_eq!(
            gate.poll_waiter(id, t0 + Duration::from_millis(780)),
            WaitPoll::Expired(Expiry::Maintenance)
        );
    }

    #[test]
    fn claim_validates_budgets_before_admitting() {
        let t0 = Instant::now();
        let mut gate = Gate::new(t0);
        let normal = gate.register(
            Some(Duration::from_millis(100)),
            Duration::from_millis(500),
            t0,
        );
        assert!(!gate.claim(normal, t0 + Duration::from_millis(100)));
        assert_eq!(
            gate.poll_waiter(normal, t0 + Duration::from_millis(100)),
            WaitPoll::Expired(Expiry::Normal)
        );

        let t1 = t0 + Duration::from_millis(200);
        let maint = gate.register(
            Some(Duration::from_millis(100)),
            Duration::from_millis(250),
            t1,
        );
        assert!(gate.enter_maintenance(t1));
        assert!(!gate.claim(maint, t1 + Duration::from_millis(250)));
        assert_eq!(
            gate.poll_waiter(maint, t1 + Duration::from_millis(250)),
            WaitPoll::Expired(Expiry::Maintenance)
        );

        let t2 = t1 + Duration::from_millis(300);
        assert!(gate.exit_maintenance(t2));
        let ok = gate.register(
            Some(Duration::from_millis(100)),
            Duration::from_millis(500),
            t2,
        );
        assert!(gate.enter_maintenance(t2 + Duration::from_millis(40)));
        assert!(gate.exit_maintenance(t2 + Duration::from_millis(340)));
        assert!(gate.claim(ok, t2 + Duration::from_millis(380)));
        assert_eq!(
            gate.poll_waiter(ok, t2 + Duration::from_millis(380)),
            WaitPoll::Admitted
        );
    }

    #[test]
    fn unbounded_normal_wait_still_enforces_maintenance_limit() {
        let t0 = Instant::now();
        let mut gate = Gate::new(t0);
        let id = gate.register(None, Duration::from_secs(60), t0);
        assert_eq!(
            gate.poll_waiter(id, t0 + Duration::from_secs(600)),
            WaitPoll::Wait(None)
        );
        assert!(gate.enter_maintenance(t0 + Duration::from_secs(600)));
        assert_eq!(
            gate.poll_waiter(id, t0 + Duration::from_secs(620)),
            WaitPoll::Wait(Some(Duration::from_secs(40)))
        );
        assert!(gate.exit_maintenance(t0 + Duration::from_secs(640)));
        assert_eq!(
            gate.poll_waiter(id, t0 + Duration::from_secs(900)),
            WaitPoll::Wait(None)
        );
        assert!(gate.enter_maintenance(t0 + Duration::from_secs(900)));
        assert_eq!(
            gate.poll_waiter(id, t0 + Duration::from_secs(920)),
            WaitPoll::Expired(Expiry::Maintenance)
        );
    }

    #[test]
    fn lane_waits_through_maintenance_and_expires_on_normal_or_maintenance_limit() {
        let lane = Arc::new(Lane::default());
        let (started_tx, started_rx) = sync_channel(1);
        let (release_tx, release_rx) = sync_channel(1);
        let maint = lane.clone();
        let blocker = lane.start(move |reply| {
            maint.in_maintenance(|| {
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
            });
            reply.send(());
        });
        started_rx.recv().unwrap();
        let waiter_lane = lane.clone();
        let survived = std::thread::spawn(move || {
            waiter_lane.start_waiting_with_limits(
                Some(Duration::from_millis(40)),
                Duration::from_secs(5),
                Error::Busy,
                Error::Unavailable("maintenance".into()),
                |reply, turn| {
                    assert!(turn.claim());
                    reply.send(Ok(11));
                },
            )
        });
        std::thread::sleep(Duration::from_millis(100));
        release_tx.send(()).unwrap();
        blocker.wait();
        assert_eq!(survived.join().unwrap().unwrap().wait().unwrap(), 11);

        let (b_tx, b_rx) = sync_channel(1);
        let (r_tx, r_rx) = sync_channel(1);
        let blocker = lane.start(move |reply| {
            b_tx.send(()).unwrap();
            r_rx.recv().unwrap();
            reply.send(());
        });
        b_rx.recv().unwrap();
        let ran = Arc::new(Mutex::new(false));
        let ran_w = ran.clone();
        let err = lane
            .start_waiting_with_limits(
                Some(Duration::from_millis(40)),
                Duration::from_secs(5),
                Error::Busy,
                Error::Unavailable("maintenance".into()),
                move |reply, turn| {
                    assert!(!turn.claim());
                    *ran_w.lock().unwrap() = true;
                    reply.send(Ok(()));
                },
            )
            .err()
            .unwrap();
        assert_eq!(err, Error::Busy);
        let waiter_lane = lane.clone();
        let unbounded = std::thread::spawn(move || {
            waiter_lane.start_waiting_with_limits(
                None,
                Duration::from_secs(5),
                Error::Busy,
                Error::Unavailable("maintenance".into()),
                |reply, turn| {
                    assert!(turn.claim());
                    reply.send(Ok(99));
                },
            )
        });
        std::thread::sleep(Duration::from_millis(100));
        r_tx.send(()).unwrap();
        blocker.wait();
        assert_eq!(unbounded.join().unwrap().unwrap().wait().unwrap(), 99);
        assert!(*ran.lock().unwrap());

        let (m_tx, m_rx) = sync_channel(1);
        let (mr_tx, mr_rx) = sync_channel(1);
        let maint = lane.clone();
        let blocker = lane.start(move |reply| {
            maint.in_maintenance(|| {
                m_tx.send(()).unwrap();
                mr_rx.recv().unwrap();
            });
            reply.send(());
        });
        m_rx.recv().unwrap();
        let err = lane
            .start_waiting_with_limits(
                None,
                Duration::from_millis(40),
                Error::Busy,
                Error::Unavailable("maintenance".into()),
                |reply, turn| {
                    assert!(!turn.claim());
                    reply.send(Ok(()));
                },
            )
            .err()
            .unwrap();
        assert_eq!(err, Error::Unavailable("maintenance".into()));
        mr_tx.send(()).unwrap();
        blocker.wait();
    }
}
