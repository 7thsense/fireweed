#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::sync::Arc;

pub use fireweed_dsl;
use fireweed_dsl::Executor;
pub use fireweed_dsl::time::Clock;
#[cfg(feature = "postgres")]
pub use fireweed_postgres::{BorrowError, PgLoan, PgPool, ScopeSql, scope_sql};
use serde::Deserialize;
#[cfg(feature = "postgres")]
pub use tokio_postgres;

/// Which backend to open, and its settings.
#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "backend", rename_all = "lowercase")]
pub enum Config {
    Turso(Box<TursoConfig>),
    Postgres(PostgresConfig),
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TursoConfig {
    pub dir: PathBuf,
    #[serde(default)]
    pub ship: Option<ShipConfig>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShipConfig {
    #[serde(default)]
    pub dir: Option<PathBuf>,
    #[serde(default)]
    pub s3: Option<S3Config>,
    #[serde(default = "default_prefix")]
    pub prefix: String,
    #[serde(default)]
    pub epoch: Option<u64>,
    #[serde(default)]
    pub interval_ms: Option<u64>,
    #[serde(default)]
    pub durable_wait_ms: Option<u64>,
    #[serde(default)]
    pub checkpoint_bytes: Option<u64>,
    #[serde(default)]
    pub upload_threads: Option<usize>,
    #[serde(default)]
    pub put_delay_ms: u64,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3Config {
    pub bucket: String,
    #[serde(default = "default_region")]
    pub region: String,
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub access_key_id: Option<String>,
    #[serde(default)]
    pub secret_access_key: Option<String>,
    #[serde(default)]
    pub path_style: bool,
}

/// TLS mode for PostgreSQL connections.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PostgresTlsMode {
    #[default]
    Disable,
    Require,
    Verify,
}

fn default_tls_mode() -> PostgresTlsMode {
    PostgresTlsMode::Verify
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostgresTlsConfig {
    #[serde(default = "default_tls_mode")]
    pub mode: PostgresTlsMode,
    #[serde(default)]
    pub ca_cert: Option<PathBuf>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostgresConfig {
    pub url: String,
    #[serde(default)]
    pub max_idle: Option<usize>,
    /// The most spaces the database may hold; 512 when absent or larger.
    #[serde(default)]
    pub max_spaces: Option<u32>,
    #[serde(default)]
    pub tls: Option<PostgresTlsConfig>,
}

fn default_prefix() -> String {
    "fireweed".into()
}

fn default_region() -> String {
    "us-east-1".into()
}

impl Config {
    pub fn from_yaml(text: &str) -> Result<Self, Error> {
        fireweed_dsl::from_yaml(text).map_err(|e| Error(e.to_string()))
    }
}

/// Why a config did not open.
#[derive(Clone, Debug)]
pub struct Error(String);

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for Error {}

fn err(e: impl std::fmt::Display) -> Error {
    Error(e.to_string())
}

/// An open executor. Clone [`Backend::executor`] for each user; call
/// [`Backend::close`] at shutdown so a Turso executor ships what it holds.
pub struct Backend {
    executor: Arc<dyn Executor>,
    #[cfg(feature = "turso")]
    turso: Option<fireweed_turso::TursoExecutor>,
}

impl Backend {
    pub fn executor(&self) -> Arc<dyn Executor> {
        self.executor.clone()
    }

    pub fn acquire(&self, tenant: &str, space: &str, epoch: u64) -> Result<(), Error> {
        fireweed_dsl::check::space_ids(tenant, space).map_err(err)?;
        #[cfg(feature = "turso")]
        if let Some(t) = &self.turso {
            let key = fireweed_turso::SpaceKey::new(tenant, space);
            return t.acquire(&key, epoch).map(drop).map_err(err);
        }
        let _ = (tenant, space, epoch);
        Ok(())
    }

    pub fn release(&self, tenant: &str, space: &str) -> Result<(), Error> {
        fireweed_dsl::check::space_ids(tenant, space).map_err(err)?;
        #[cfg(feature = "turso")]
        if let Some(t) = &self.turso {
            let key = fireweed_turso::SpaceKey::new(tenant, space);
            return t.release(&key).map_err(err);
        }
        let _ = (tenant, space);
        Ok(())
    }

    pub fn close(self) -> Result<(), Error> {
        #[cfg(feature = "turso")]
        if let Some(t) = self.turso {
            t.close().map_err(err)?;
        }
        Ok(())
    }
}

/// Opens the backend `config` names. PostgreSQL connects on first use, so
/// a bad host shows up then, not here.
pub fn open(config: &Config) -> Result<Backend, Error> {
    open_backend(config, None)
}

/// Opens either backend with a custom executor clock.
pub fn open_with_clock(config: &Config, clock: Clock) -> Result<Backend, Error> {
    open_backend(config, Some(clock))
}

fn open_backend(config: &Config, clock: Option<Clock>) -> Result<Backend, Error> {
    match config {
        Config::Turso(c) => open_turso(c, clock),
        Config::Postgres(c) => open_postgres(c, clock),
    }
}

#[cfg(feature = "postgres")]
fn postgres_connector(
    c: &PostgresConfig,
    cfg: &mut tokio_postgres::Config,
) -> Result<Option<tokio_postgres_rustls::MakeRustlsConnect>, Error> {
    match &c.tls {
        None
        | Some(PostgresTlsConfig {
            mode: PostgresTlsMode::Disable,
            ca_cert: None,
        }) => Ok(None),
        Some(PostgresTlsConfig {
            mode: PostgresTlsMode::Disable,
            ca_cert: Some(_),
        }) => Err(err("postgres.tls: ca_cert requires mode: verify")),
        Some(tls) => {
            if cfg.get_ssl_mode() == tokio_postgres::config::SslMode::Disable {
                return Err(err(
                    "postgres.tls: url sets sslmode=disable, which conflicts with tls",
                ));
            }
            cfg.ssl_mode(tokio_postgres::config::SslMode::Require);
            let client_cfg = pg_tls::client_config(tls)?;
            Ok(Some(tokio_postgres_rustls::MakeRustlsConnect::new(
                client_cfg,
            )))
        }
    }
}

#[cfg(feature = "postgres")]
fn open_postgres(c: &PostgresConfig, clock: Option<Clock>) -> Result<Backend, Error> {
    Ok(backend_of(postgres_executor(c, clock)?))
}

/// Opens PostgreSQL on a pool the host lends. Fireweed opens no connection.
///
/// `clock` is the clock [`open_with_clock`] takes, or none for the database
/// clock. `max_spaces` lowers the limit of spaces, as on [`PostgresConfig`];
/// none keeps 512. [`Backend::release`] and [`Backend::close`] leave the pool
/// open: it belongs to the host.
///
/// The host owes connections with no open transaction and no session setting
/// that changes how names or values are read.
#[cfg(feature = "postgres")]
pub fn open_postgres_pool(
    pool: std::sync::Arc<dyn PgPool>,
    clock: Option<Clock>,
    max_spaces: Option<u32>,
) -> Backend {
    let mut pg = fireweed_postgres::PgExecutor::with_pool(pool);
    if let Some(n) = max_spaces {
        pg = pg.max_spaces(n);
    }
    if let Some(clock) = clock {
        pg = pg.with_clock(clock);
    }
    backend_of(pg)
}

#[cfg(feature = "postgres")]
fn backend_of(pg: fireweed_postgres::PgExecutor) -> Backend {
    Backend {
        executor: Arc::new(pg),
        #[cfg(feature = "turso")]
        turso: None,
    }
}

#[cfg(feature = "postgres")]
fn postgres_executor(
    c: &PostgresConfig,
    clock: Option<Clock>,
) -> Result<fireweed_postgres::PgExecutor, Error> {
    let mut cfg: tokio_postgres::Config = c.url.parse().map_err(err)?;
    let mut pg = match postgres_connector(c, &mut cfg)? {
        None => fireweed_postgres::PgExecutor::new(cfg),
        Some(connector) => fireweed_postgres::PgExecutor::with_connector(move || {
            let cfg = cfg.clone();
            let connector = connector.clone();
            async move {
                let (client, conn) = cfg.connect(connector).await?;
                tokio::spawn(conn);
                Ok(client)
            }
        }),
    };
    if let Some(n) = c.max_idle {
        pg = pg.max_idle(n);
    }
    if let Some(n) = c.max_spaces {
        pg = pg.max_spaces(n);
    }
    if let Some(clock) = clock {
        pg = pg.with_clock(clock);
    }
    Ok(pg)
}

/// What [`upgrade_postgres_revision`] did.
#[cfg(feature = "postgres")]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PostgresRevisionUpgrade {
    /// Spaces looked at.
    pub spaces: u64,
    /// Per-object revision counters that were missing and got created.
    pub created: u64,
    /// The catalog revision now installed: this build's, or a newer one that was already there.
    pub catalog_revision: i64,
    pub removed: u64,
}

/// Installs this build's catalog where missing or older, then gives one existing PostgreSQL space, named by `tenant` and `space`, the per-object revision
/// counters a `page` reads, takes them from the tables `schema` declares `no_revision`, stores
/// `schema` as the space's schema, and gives `runtime_roles` the access they need, once, as the
/// schema owner the config connects as. `schema` may differ from the stored one only in a higher
/// version and in tables that gain `no_revision`.
/// Connects with the same `url`, `sslmode` and `tls` rules as [`open`], and closes the
/// connection when done. Idempotent: a second call creates nothing. Run it before the new
/// build takes traffic, with every writer of the old build drained.
/// Fails with [`Error`] on a bad `url` or `tls`, an unreachable server, an unknown role, a role
/// that may not replace the catalog, or a database fault, and then changes nothing.
#[cfg(feature = "postgres")]
pub async fn upgrade_postgres_revision(
    config: &PostgresConfig,
    tenant: &str,
    space: &str,
    schema: &fireweed_dsl::Schema,
    runtime_roles: &[&str],
) -> Result<PostgresRevisionUpgrade, Error> {
    let exec = postgres_executor(config, None)?;
    upgrade_with_executor(&exec, tenant, space, schema, runtime_roles).await
}

/// The same upgrade as [`upgrade_postgres_revision`], on a pool the host lends.
/// Fireweed opens no connection. [`Backend::close`] is not involved: the pool
/// stays the host's.
#[cfg(feature = "postgres")]
pub async fn upgrade_postgres_revision_with_pool(
    pool: &std::sync::Arc<dyn PgPool>,
    tenant: &str,
    space: &str,
    schema: &fireweed_dsl::Schema,
    runtime_roles: &[&str],
) -> Result<PostgresRevisionUpgrade, Error> {
    let exec = fireweed_postgres::PgExecutor::with_pool(Arc::clone(pool));
    upgrade_with_executor(&exec, tenant, space, schema, runtime_roles).await
}

#[cfg(feature = "postgres")]
async fn upgrade_with_executor(
    exec: &fireweed_postgres::PgExecutor,
    tenant: &str,
    space: &str,
    schema: &fireweed_dsl::Schema,
    runtime_roles: &[&str],
) -> Result<PostgresRevisionUpgrade, Error> {
    let done = exec
        .upgrade_revision(tenant, space, schema, runtime_roles)
        .await
        .map_err(err)?;
    Ok(PostgresRevisionUpgrade {
        spaces: done.spaces,
        created: done.created,
        catalog_revision: done.catalog_revision,
        removed: done.removed,
    })
}

#[cfg(feature = "postgres")]
mod pg_tls {
    use std::sync::Arc;

    use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
    use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
    use rustls::pki_types::pem::PemObject;
    use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
    use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};

    use crate::{Error, PostgresTlsConfig, PostgresTlsMode, err};

    pub(crate) fn client_config(tls: &PostgresTlsConfig) -> Result<ClientConfig, Error> {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        match tls.mode {
            PostgresTlsMode::Disable => unreachable!("handled by caller"),
            PostgresTlsMode::Require => {
                if tls.ca_cert.is_some() {
                    return Err(err("postgres.tls: ca_cert is only used with mode: verify"));
                }
                let verifier = Arc::new(AcceptAnyServerCert(provider.clone()));
                ClientConfig::builder_with_provider(provider)
                    .with_safe_default_protocol_versions()
                    .map_err(err)?
                    .dangerous()
                    .with_custom_certificate_verifier(verifier)
                    .with_no_client_auth()
                    .pipe(Ok)
            }
            PostgresTlsMode::Verify => {
                let mut roots = RootCertStore::empty();
                match &tls.ca_cert {
                    Some(path) => {
                        let certs = CertificateDer::pem_file_iter(path)
                            .map_err(|e| err(format!("postgres.tls.ca_cert: {e}")))?
                            .collect::<Result<Vec<_>, _>>()
                            .map_err(|e| err(format!("postgres.tls.ca_cert: {e}")))?;
                        if certs.is_empty() {
                            return Err(err("postgres.tls.ca_cert: file contains no certificates"));
                        }
                        let (added, _) = roots.add_parsable_certificates(certs);
                        if added == 0 {
                            return Err(err("postgres.tls.ca_cert: no valid certificates loaded"));
                        }
                    }
                    None => {
                        let native = rustls_native_certs::load_native_certs();
                        let (added, _) = roots.add_parsable_certificates(native.certs);
                        if added == 0 {
                            let detail = native
                                .errors
                                .into_iter()
                                .map(|e| e.to_string())
                                .collect::<Vec<_>>()
                                .join("; ");
                            return Err(err(format!(
                                "postgres.tls: no system root certificates loaded ({detail})"
                            )));
                        }
                    }
                }
                ClientConfig::builder_with_provider(provider)
                    .with_safe_default_protocol_versions()
                    .map_err(err)?
                    .with_root_certificates(roots)
                    .with_no_client_auth()
                    .pipe(Ok)
            }
        }
    }

    trait Pipe: Sized {
        fn pipe<T>(self, f: impl FnOnce(Self) -> T) -> T {
            f(self)
        }
    }
    impl<T> Pipe for T {}

    #[derive(Debug)]
    struct AcceptAnyServerCert(Arc<CryptoProvider>);

    impl ServerCertVerifier for AcceptAnyServerCert {
        fn verify_server_cert(
            &self,
            _end_entity: &CertificateDer<'_>,
            _intermediates: &[CertificateDer<'_>],
            _server_name: &ServerName<'_>,
            _ocsp_response: &[u8],
            _now: UnixTime,
        ) -> Result<ServerCertVerified, rustls::Error> {
            Ok(ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            verify_tls12_signature(
                message,
                cert,
                dss,
                &self.0.signature_verification_algorithms,
            )
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, rustls::Error> {
            verify_tls13_signature(
                message,
                cert,
                dss,
                &self.0.signature_verification_algorithms,
            )
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            self.0.signature_verification_algorithms.supported_schemes()
        }
    }
}

#[cfg(not(feature = "postgres"))]
fn open_postgres(_: &PostgresConfig, _: Option<Clock>) -> Result<Backend, Error> {
    Err(err(
        "backend postgres: built without the `postgres` feature",
    ))
}

#[cfg(not(feature = "turso"))]
fn open_turso(_: &TursoConfig, _: Option<Clock>) -> Result<Backend, Error> {
    Err(err("backend turso: built without the `turso` feature"))
}

#[cfg(feature = "turso")]
fn open_turso(c: &TursoConfig, clock: Option<Clock>) -> Result<Backend, Error> {
    use fireweed_turso::ship::{DirLogStore, LogStore, Ownership, Shipping};
    use std::time::Duration;

    let mut tc = fireweed_turso::Config::new(&c.dir);
    if let Some(s) = &c.ship {
        let store: Arc<dyn LogStore> = match (&s.dir, &s.s3) {
            (Some(dir), None) => Arc::new(DirLogStore::new(dir)),
            (None, Some(s3)) => s3_store(s3)?,
            _ => return Err(err("ship: give exactly one of `dir` and `s3`")),
        };
        let store = if s.put_delay_ms > 0 {
            Arc::new(turso::Delayed(store, Duration::from_millis(s.put_delay_ms)))
        } else {
            store
        };
        let ownership = match s.epoch {
            Some(e) => Ownership::All(e),
            None => Ownership::Granted,
        };
        let mut sh = Shipping::new(store, s.prefix.clone(), ownership);
        if let Some(ms) = s.interval_ms {
            sh.interval = Duration::from_millis(ms);
        }
        if let Some(ms) = s.durable_wait_ms {
            sh.durable_wait = Duration::from_millis(ms);
        }
        if let Some(n) = s.checkpoint_bytes {
            sh.checkpoint_bytes = n;
        }
        if let Some(n) = s.upload_threads {
            sh.upload_threads = n;
        }
        tc.shipping = Some(sh);
    }
    let mut t = fireweed_turso::TursoExecutor::open(tc).map_err(err)?;
    if let Some(clock) = clock {
        t = t.with_clock(clock);
    }
    Ok(Backend {
        executor: Arc::new(t.clone()),
        turso: Some(t),
    })
}

#[cfg(all(feature = "turso", not(feature = "s3")))]
fn s3_store(_: &S3Config) -> Result<Arc<dyn fireweed_turso::ship::LogStore>, Error> {
    Err(err("ship.s3: built without the `s3` feature"))
}

#[cfg(feature = "s3")]
fn s3_store(c: &S3Config) -> Result<Arc<dyn fireweed_turso::ship::LogStore>, Error> {
    let credentials = match (&c.access_key_id, &c.secret_access_key) {
        (Some(id), Some(secret)) => Some((id.clone(), secret.clone())),
        (None, None) => None,
        _ => {
            return Err(err(
                "ship.s3: give both or neither of access_key_id and secret_access_key",
            ));
        }
    };
    let cfg = fireweed_turso::s3::S3Config {
        bucket: c.bucket.clone(),
        region: c.region.clone(),
        endpoint: c.endpoint.clone(),
        credentials,
        force_path_style: c.path_style,
    };
    let store = std::thread::spawn(move || fireweed_turso::s3::S3LogStore::new(cfg))
        .join()
        .map_err(|_| err("ship.s3: opening the store panicked"))?
        .map_err(err)?;
    Ok(Arc::new(turso::OffRuntime(Some(store))))
}

#[cfg(feature = "turso")]
mod turso {
    use std::sync::Arc;
    use std::time::Duration;

    use fireweed_turso::ship::LogStore;

    pub(crate) struct Delayed(pub Arc<dyn LogStore>, pub Duration);

    impl LogStore for Delayed {
        fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<bool, String> {
            std::thread::sleep(self.1);
            self.0.put_if_absent(key, body)
        }
        fn put_if_absent_body(
            &self,
            key: &str,
            body: &fireweed_turso::ship::Body,
        ) -> Result<bool, String> {
            std::thread::sleep(self.1);
            self.0.put_if_absent_body(key, body)
        }
        fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
            self.0.get(key)
        }
        fn list(&self, prefix: &str) -> Result<Vec<String>, String> {
            self.0.list(prefix)
        }
    }

    #[cfg(feature = "s3")]
    pub(crate) struct OffRuntime<S: LogStore + 'static>(pub Option<S>);

    #[cfg(feature = "s3")]
    impl<S: LogStore + 'static> LogStore for OffRuntime<S> {
        fn put_if_absent(&self, key: &str, body: &[u8]) -> Result<bool, String> {
            self.0.as_ref().expect("live").put_if_absent(key, body)
        }
        fn put_if_absent_body(
            &self,
            key: &str,
            body: &fireweed_turso::ship::Body,
        ) -> Result<bool, String> {
            self.0.as_ref().expect("live").put_if_absent_body(key, body)
        }
        fn get(&self, key: &str) -> Result<Option<Vec<u8>>, String> {
            self.0.as_ref().expect("live").get(key)
        }
        fn list(&self, prefix: &str) -> Result<Vec<String>, String> {
            self.0.as_ref().expect("live").list(prefix)
        }
    }

    #[cfg(feature = "s3")]
    impl<S: LogStore + 'static> Drop for OffRuntime<S> {
        fn drop(&mut self) {
            if let Some(s) = self.0.take() {
                let _ = std::thread::spawn(move || drop(s)).join();
            }
        }
    }
}
