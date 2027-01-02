//! A host lends PostgreSQL connections. Fireweed opens none of its own when
//! it was given a pool.

use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use fireweed_dsl::BoxFuture;
use tokio_postgres::Client;

type Connect = Arc<
    dyn Fn() -> BoxFuture<'static, std::result::Result<Client, tokio_postgres::Error>>
        + Send
        + Sync,
>;

/// A host that lends PostgreSQL connections.
///
/// The host owes connections with no open transaction and no session setting
/// that changes how names or values are read. Fireweed gives the loan back
/// when the call has ended and no transaction is open. A loan that is dropped
/// is not reused: the host closes that connection and frees its place.
pub trait PgPool: Send + Sync {
    fn borrow(&self) -> BoxFuture<'static, std::result::Result<PgLoan, BorrowError>>;
}

/// Why a connection could not be borrowed. The text has no address and no password.
#[derive(Debug)]
pub struct BorrowError;

impl BorrowError {
    /// Creates a borrow failure without retaining the pool's diagnostic text.
    pub fn new(_: impl AsRef<str>) -> Self {
        Self
    }
}

impl std::fmt::Display for BorrowError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("connection unavailable")
    }
}

impl std::error::Error for BorrowError {}

struct LoanCallbacks {
    on_return: Option<Box<dyn FnOnce(Client) + Send>>,
    on_lost: Option<Box<dyn FnOnce(Client) + Send>>,
}

/// One borrowed [`Client`].
///
/// [`PgLoan::return_to_pool`] gives it back for reuse. Dropping the loan loses
/// it: the host closes that connection and frees its place.
pub struct PgLoan {
    client: Option<Client>,
    callbacks: Mutex<LoanCallbacks>,
}

impl PgLoan {
    pub fn new(
        client: Client,
        on_return: impl FnOnce(Client) + Send + 'static,
        on_lost: impl FnOnce(Client) + Send + 'static,
    ) -> Self {
        Self {
            client: Some(client),
            callbacks: Mutex::new(LoanCallbacks {
                on_return: Some(Box::new(on_return)),
                on_lost: Some(Box::new(on_lost)),
            }),
        }
    }

    pub fn client(&mut self) -> &mut Client {
        self.client
            .as_mut()
            .expect("the loan still holds its connection")
    }

    pub fn is_closed(&self) -> bool {
        self.client.as_ref().is_none_or(|c| c.is_closed())
    }

    /// Gives the connection back for reuse.
    pub fn return_to_pool(mut self) {
        let client = self.client.take();
        let on_return = {
            let mut callbacks = lock(&self.callbacks);
            callbacks.on_lost.take();
            callbacks.on_return.take()
        };
        if let (Some(client), Some(on_return)) = (client, on_return) {
            on_return(client);
        }
    }
}

impl Drop for PgLoan {
    fn drop(&mut self) {
        let client = self.client.take();
        let on_lost = {
            let mut callbacks = lock(&self.callbacks);
            callbacks.on_return.take();
            callbacks.on_lost.take()
        };
        if let (Some(client), Some(on_lost)) = (client, on_lost) {
            on_lost(client);
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub(crate) async fn hand_back(mut loan: PgLoan, committed: bool) {
    if loan.is_closed() {
        return;
    }
    if !committed {
        let rolled = loan.client().batch_execute("ROLLBACK").await.is_ok();
        if !rolled || loan.is_closed() {
            return;
        }
    }
    loan.return_to_pool();
}

pub(crate) struct AddressPool {
    connect: Connect,
    idle: Arc<Mutex<Vec<Client>>>,
    max_idle: Arc<AtomicUsize>,
}

impl AddressPool {
    pub(crate) fn from_config(
        config: tokio_postgres::Config,
    ) -> (Arc<dyn PgPool>, Arc<AtomicUsize>) {
        Self::from_fn(move || {
            let config = config.clone();
            async move {
                let (client, conn) = config.connect(tokio_postgres::NoTls).await?;
                tokio::spawn(conn);
                Ok(client)
            }
        })
    }

    pub(crate) fn from_fn<F, Fut>(connect: F) -> (Arc<dyn PgPool>, Arc<AtomicUsize>)
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<Client, tokio_postgres::Error>> + Send + 'static,
    {
        let max_idle = Arc::new(AtomicUsize::new(16));
        let pool = Arc::new(AddressPool {
            connect: Arc::new(move || Box::pin(connect())),
            idle: Arc::new(Mutex::new(Vec::new())),
            max_idle: max_idle.clone(),
        });
        (pool, max_idle)
    }
}

impl PgPool for AddressPool {
    fn borrow(&self) -> BoxFuture<'static, std::result::Result<PgLoan, BorrowError>> {
        let connect = Arc::clone(&self.connect);
        let idle = Arc::clone(&self.idle);
        let max_idle = Arc::clone(&self.max_idle);
        Box::pin(async move {
            let client = match take_idle(&idle) {
                Some(c) => c,
                None => connect().await.map_err(|_| BorrowError)?,
            };
            let back_idle = Arc::clone(&idle);
            let back_max = Arc::clone(&max_idle);
            Ok(PgLoan::new(
                client,
                move |c| put_idle(&back_idle, &back_max, c),
                |_c| {},
            ))
        })
    }
}

fn take_idle(idle: &Mutex<Vec<Client>>) -> Option<Client> {
    let mut clients = idle.lock().unwrap_or_else(|p| p.into_inner());
    while let Some(c) = clients.pop() {
        if !c.is_closed() {
            return Some(c);
        }
    }
    None
}

fn put_idle(idle: &Mutex<Vec<Client>>, max_idle: &AtomicUsize, c: Client) {
    if c.is_closed() {
        return;
    }
    let mut clients = idle.lock().unwrap_or_else(|p| p.into_inner());
    if clients.len() < max_idle.load(Ordering::Relaxed) {
        clients.push(c);
    }
}
