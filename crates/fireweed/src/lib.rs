//! Opens a Fireweed executor from a config: PostgreSQL, or Turso with its
//! log optionally shipped to S3 (ADR-027 D67, D70). Application code takes
//! an `Arc<dyn fireweed_dsl::Executor>` and names no backend; the binary
//! that starts it, such as a CLI or a server, reads a [`Config`] and calls
//! [`open`].
//!
//! ```yaml
//! backend: turso            # turso | postgres
//! dir: /var/lib/fireweed    # turso: where each space's database goes
//! ship:                     # turso, optional: ship the log
//!   dir: /var/lib/fw-log    # a directory standing in for object storage,
//!   s3:                     # or S3 (feature `s3`)
//!     bucket: fireweed-log
//!     region: us-east-1     # the default
//!     endpoint: http://…    # optional: MinIO or another S3 API
//!     access_key_id: …      # optional, with secret_access_key; otherwise
//!     secret_access_key: …  #   the default AWS credential chain
//!     path_style: false     # the default
//!   prefix: fireweed        # the default: key prefix for every space
//!   epoch: 1                # optional: own every space at this epoch;
//!                           #   without it, call `Backend::acquire` for
//!                           #   each space the control plane grants
//!   interval_ms: 10         # the default: how long commits gather per put
//!   durable_wait_ms: 10000  # the default: how long `durable` waits
//!   checkpoint_bytes: 16777216  # the default (16 MiB): log size that starts a
//!                           #   shipped checkpoint generation
//!   upload_threads: 8       # default: max(8, CPU count); threads storing logs
//!   put_delay_ms: 0         # the default: added before each put, to model
//!                           #   object-storage latency in tests
//! ```
//!
//! ```yaml
//! backend: postgres
//! url: postgres://user:pass@host/db
//! max_idle: 16              # the default: idle connections kept
//! tls:                      # optional; omit or mode: disable for plaintext
//!   mode: verify            # disable | require | verify (default: verify)
//!   ca_cert: /etc/ssl/ca.pem  # optional PEM CA bundle (verify mode); defaults to system roots
//! ```
//!
//! ```no_run
//! # async fn f() -> Result<(), Box<dyn std::error::Error>> {
//! let config = fireweed::Config::from_yaml(&std::fs::read_to_string("fireweed.yaml")?)?;
//! let backend = fireweed::open(&config)?;
//! let exec = backend.executor();
//! let schema = exec.get_schema("tenant", "space").await?;
//! backend.close()?;
//! # Ok(())
//! # }
//! ```
//!
//! Features: `turso` and `postgres` (both default) enable those backends;
//! `s3` enables `ship.s3`. A config naming a backend or store whose feature
//! is off fails to open.

#![forbid(unsafe_code)]

use std::path::PathBuf;
use std::sync::Arc;

pub use fireweed_dsl;
use fireweed_dsl::Executor;
pub use fireweed_dsl::time::Clock;
use serde::Deserialize;

/// Which backend to open, and its settings.
#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "backend", rename_all = "lowercase")]
#[expect(
    clippy::large_enum_variant,
    reason = "read once at startup; unboxed variants match plainly"
)]
pub enum Config {
    Turso(TursoConfig),
    Postgres(PostgresConfig),
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TursoConfig {
    /// Where each space's database goes.
    pub dir: PathBuf,
    /// Ships the log; without it `durable` programs reach `tracked`.
    #[serde(default)]
    pub ship: Option<ShipConfig>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ShipConfig {
    /// A directory standing in for object storage. Exactly one of `dir`
    /// and `s3`.
    #[serde(default)]
    pub dir: Option<PathBuf>,
    #[serde(default)]
    pub s3: Option<S3Config>,
    #[serde(default = "default_prefix")]
    pub prefix: String,
    /// Own every space at this epoch, for a single engine with no control
    /// plane. Without it, the engine serves only the spaces granted with
    /// [`Backend::acquire`] (ADR-027 §10);
    /// a request for any other space fails with `NotOwner`.
    #[serde(default)]
    pub epoch: Option<u64>,
    #[serde(default)]
    pub interval_ms: Option<u64>,
    #[serde(default)]
    pub durable_wait_ms: Option<u64>,
    /// The local log size that starts a shipped checkpoint generation
    /// (default 16 MiB). Background passive checkpoints keep MVCC memory
    /// flushed every 4 MiB without blocking commits.
    #[serde(default)]
    pub checkpoint_bytes: Option<u64>,
    /// Threads storing the spaces' logs (default: max(8, CPU count)).
    #[serde(default)]
    pub upload_threads: Option<usize>,
    /// Added before each put, to model object-storage latency in tests.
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
    /// Plaintext connections (`NoTls`).
    #[default]
    Disable,
    /// Require encrypted TLS without verifying the server certificate (libpq `require`).
    Require,
    /// Require TLS and verify the server certificate and hostname against `ca_cert`
    /// or the system root store (libpq `verify-full`).
    Verify,
}

fn default_tls_mode() -> PostgresTlsMode {
    PostgresTlsMode::Verify
}

/// TLS settings for [`PostgresConfig`].
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostgresTlsConfig {
    /// Defaults to `verify` when a `tls` block is present.
    #[serde(default = "default_tls_mode")]
    pub mode: PostgresTlsMode,
    /// Optional PEM file of trusted root CA certificates (valid only with `mode: verify`).
    /// When omitted, the operating system's root certificate store is loaded.
    #[serde(default)]
    pub ca_cert: Option<PathBuf>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PostgresConfig {
    /// A libpq-style URL or key=value string.
    pub url: String,
    #[serde(default)]
    pub max_idle: Option<usize>,
    /// Optional TLS configuration. Omit (or set `mode: disable`) for plaintext.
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
    /// Reads a config from YAML (or JSON).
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

    /// Grants this engine `tenant`/`space` at `epoch`, as the control
    /// plane decided, and opens the space if it exists, restoring it from
    /// the log and taking it over. A space that doesn't exist yet is
    /// created at this epoch by its first `apply_schema`. Only a Turso
    /// executor whose log ships has grants; PostgreSQL has nothing to do.
    /// Every backend refuses an empty `tenant` or `space` id (API-008
    /// §Names) before any backend work. Blocks on object storage; call it
    /// from a blocking thread.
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

    /// Ends this engine's grant of `tenant`/`space`: ships what it
    /// committed, then closes the space so later requests fail with
    /// `NotOwner`. Other spaces keep serving. PostgreSQL has nothing to do.
    /// Every backend refuses an empty `tenant` or `space` id (API-008
    /// §Names) before any backend work. Blocks on object storage; call it
    /// from a blocking thread.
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

    /// Ships every open space's unshipped log (Turso) and closes them.
    /// PostgreSQL has nothing to do.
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
///
/// Pass an `Arc` wrapping a thread-safe callback that returns an RFC 3339
/// timestamp. Program and sweep transactions use one sample for claim
/// eligibility, default timestamps, lease timing, and request age checks.
/// Stamp program `issued_at` values from the same clock.
///
/// ```
/// # fn example(config: &fireweed::Config) -> Result<(), fireweed::Error> {
/// use std::sync::{Arc, atomic::{AtomicI64, Ordering}};
///
/// let now = Arc::new(AtomicI64::new(1_893_456_000_000_000));
/// let clock = {
///     let now = now.clone();
///     Arc::new(move || fireweed::fireweed_dsl::time::format(now.load(Ordering::Relaxed)))
/// };
/// let backend = fireweed::open_with_clock(config, clock)?;
/// let executor = backend.executor();
/// // Submit a program, advance one hour, then submit the next program.
/// now.fetch_add(3_600_000_000, Ordering::Relaxed);
/// # Ok(())
/// # }
/// ```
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
fn open_postgres(c: &PostgresConfig, clock: Option<Clock>) -> Result<Backend, Error> {
    let mut cfg: tokio_postgres::Config = c.url.parse().map_err(err)?;
    let mut pg = match &c.tls {
        None
        | Some(PostgresTlsConfig {
            mode: PostgresTlsMode::Disable,
            ca_cert: None,
        }) => fireweed_postgres::PgExecutor::new(cfg),
        Some(PostgresTlsConfig {
            mode: PostgresTlsMode::Disable,
            ca_cert: Some(_),
        }) => {
            return Err(err("postgres.tls: ca_cert requires mode: verify"));
        }
        Some(tls) => {
            if cfg.get_ssl_mode() == tokio_postgres::config::SslMode::Disable {
                return Err(err(
                    "postgres.tls: url sets sslmode=disable, which conflicts with tls",
                ));
            }
            cfg.ssl_mode(tokio_postgres::config::SslMode::Require);
            let client_cfg = pg_tls::client_config(tls)?;
            let connector = tokio_postgres_rustls::MakeRustlsConnect::new(client_cfg);
            fireweed_postgres::PgExecutor::with_connector(move || {
                let cfg = cfg.clone();
                let connector = connector.clone();
                async move {
                    let (client, conn) = cfg.connect(connector).await?;
                    tokio::spawn(conn);
                    Ok(client)
                }
            })
        }
    };
    if let Some(n) = c.max_idle {
        pg = pg.max_idle(n);
    }
    if let Some(clock) = clock {
        pg = pg.with_clock(clock);
    }
    Ok(Backend {
        executor: Arc::new(pg),
        #[cfg(feature = "turso")]
        turso: None,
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

    /// Accepts any server certificate for libpq `sslmode=require` (encryption
    /// without CA/hostname verification), while still verifying TLS handshake
    /// signatures.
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
    // The store runs its own Tokio runtime, which can be neither built nor
    // dropped inside another's async context: build it on a plain thread,
    // and drop it on one (`turso::OffRuntime`).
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

    /// A log store with a delay before each put.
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

    /// A log store dropped on a plain thread.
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
