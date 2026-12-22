use anyhow::{Context, Result};
use std::fs;
use std::path::Path;
use std::time::Duration;
use tokio::task::JoinHandle;
use uuid::Uuid;

use crate::catalog::{Catalog, Ingester};
use crate::config::Configuration;

/// Split a `host:port` address into its host and numeric port.
///
/// Returns `None` if the address has no `:port` suffix or the suffix isn't a
/// valid `u16` (e.g. an IPv6 address without brackets). Callers that want a
/// default port on `None` should check `addr.contains(':')` to distinguish
/// "no port given" from "malformed port".
/// Split `addr` into its host and the text after the last colon, treating a
/// bracketed IPv6 literal (`[::1]:4317`) as one host token. Returns `None`
/// if the host itself contains an un-bracketed colon — an IPv6 address
/// without brackets, which is ambiguous to split at a single `:`.
fn split_host_and_tail(addr: &str) -> Option<(&str, &str)> {
    let (host, tail) = addr.rsplit_once(':')?;
    let is_bracketed = host.starts_with('[') && host.ends_with(']');
    if host.contains(':') && !is_bracketed {
        return None;
    }
    Some((host, tail))
}

pub(crate) fn split_host_port(addr: &str) -> Option<(&str, u16)> {
    let (host, port) = split_host_and_tail(addr)?;
    let port = port.parse::<u16>().ok()?;
    Some((host, port))
}

fn resolve_advertise_addr(advertise: Option<String>, bind: impl std::fmt::Display) -> String {
    advertise
        .filter(|addr| !addr.is_empty())
        .unwrap_or_else(|| bind.to_string())
}

/// Strip the `[...]` brackets from an IPv6 host literal, if present.
fn strip_brackets(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host)
}

/// Service types that can be bootstrapped
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ServiceType {
    Acceptor,
    Writer,
    Router,
    Querier,
    Compactor,
}

impl ServiceType {
    /// Every variant, so round-trip coverage stays exhaustive as variants are
    /// added.
    pub const ALL: &'static [ServiceType] = &[
        ServiceType::Acceptor,
        ServiceType::Writer,
        ServiceType::Router,
        ServiceType::Querier,
        ServiceType::Compactor,
    ];

    /// Name used to persist this service type in the catalog.
    ///
    /// Distinct from [`Display`](std::fmt::Display), which is lowercase and
    /// meant for humans: this is a stored encoding, so it must stay stable.
    pub fn catalog_name(&self) -> &'static str {
        match self {
            ServiceType::Acceptor => "Acceptor",
            ServiceType::Writer => "Writer",
            ServiceType::Router => "Router",
            ServiceType::Querier => "Querier",
            ServiceType::Compactor => "Compactor",
        }
    }

    /// Environment variable that overrides the address this service registers
    /// in discovery.
    pub fn advertise_env_var(&self) -> &'static str {
        match self {
            ServiceType::Acceptor => "ACCEPTOR_ADVERTISE_ADDR",
            ServiceType::Writer => "WRITER_ADVERTISE_ADDR",
            ServiceType::Router => "ROUTER_ADVERTISE_ADDR",
            ServiceType::Querier => "QUERIER_ADVERTISE_ADDR",
            ServiceType::Compactor => "COMPACTOR_ADVERTISE_ADDR",
        }
    }

    /// Address to register in discovery: the [`Self::advertise_env_var`]
    /// override if set and non-empty, else `bind`.
    pub fn advertise_addr(&self, bind: impl std::fmt::Display) -> String {
        resolve_advertise_addr(std::env::var(self.advertise_env_var()).ok(), bind)
    }

    /// Parse a service type persisted by [`Self::catalog_name`].
    pub fn from_catalog_name(s: &str) -> Option<ServiceType> {
        ServiceType::ALL
            .iter()
            .find(|t| t.catalog_name() == s)
            .copied()
    }
}

impl std::fmt::Display for ServiceType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let s = match self {
            ServiceType::Acceptor => "acceptor",
            ServiceType::Writer => "writer",
            ServiceType::Router => "router",
            ServiceType::Querier => "querier",
            ServiceType::Compactor => "compactor",
        };
        write!(f, "{s}")
    }
}

/// One routing identity per writer WAL root, independent of the per-stream
/// WAL commit markers. Keep the lock until the writer stops using this root.
pub struct WriterIdentity {
    id: Uuid,
    _lock: fs::File,
}

impl WriterIdentity {
    pub fn open(root: &Path) -> Result<Self> {
        use std::io::{Read, Write};
        fs::create_dir_all(root)?;
        let path = root.join("routing.id");
        let mut file = fs::File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)?;
        file.try_lock().with_context(|| {
            format!(
                "Cannot claim writer WAL root {} exclusively",
                root.display()
            )
        })?;
        let id = if file.metadata()?.len() == 0 {
            let id = Uuid::new_v4();
            file.write_all(id.to_string().as_bytes())?;
            file.sync_all()?;
            #[cfg(unix)]
            fs::File::open(root)?.sync_all()?;
            id
        } else {
            let mut contents = String::new();
            file.read_to_string(&mut contents)?;
            Uuid::parse_str(contents.trim())
                .with_context(|| format!("Invalid writer routing identity in {}", path.display()))?
        };
        Ok(Self { id, _lock: file })
    }
}

/// Shared service bootstrap that handles catalog registration and discovery
pub struct ServiceBootstrap {
    _writer_identity: Option<WriterIdentity>,
    catalog: Catalog,
    service_id: Uuid,
    service_type: ServiceType,
    address: String,
    config: Configuration,
    heartbeat_handle: Option<JoinHandle<()>>,
    reaper_handle: Option<JoinHandle<()>>,
}

impl ServiceBootstrap {
    /// Register a service bound to `bind` under its advertised address
    /// ([`ServiceType::advertise_addr`]), which peers in other containers dial.
    pub async fn from_bind_addr(
        config: Configuration,
        service_type: ServiceType,
        bind: std::net::SocketAddr,
    ) -> Result<Self> {
        let address = service_type.advertise_addr(bind);
        Self::new(config, service_type, address).await
    }

    /// Create a new service bootstrap instance and register `address` with the
    /// catalog verbatim. Services use [`Self::from_bind_addr`] so the
    /// advertise override applies.
    #[tracing::instrument(
        level = "debug",
        skip_all,
        fields(signaldb.service.type = ?service_type, signaldb.service.address = %address)
    )]
    pub async fn new(
        config: Configuration,
        service_type: ServiceType,
        address: String,
    ) -> Result<Self> {
        let catalog = Self::open_catalog(&config).await?;
        Self::register(config, service_type, address, catalog, None).await
    }

    async fn open_catalog(config: &Configuration) -> Result<Catalog> {
        // Use discovery config DSN if available, fallback to database DSN
        let dsn = if let Some(discovery_config) = &config.discovery {
            &discovery_config.dsn
        } else {
            &config.database.dsn
        };

        tracing::info!(signaldb.catalog.dsn = %crate::config::redact_dsn(dsn), "Using DSN for service bootstrap");
        tracing::info!(signaldb.catalog.dsn = %crate::config::redact_dsn(&config.database.dsn), "Database config DSN");
        if let Some(discovery_config) = &config.discovery {
            tracing::info!(signaldb.catalog.dsn = %crate::config::redact_dsn(&discovery_config.dsn), "Discovery config DSN");
        } else {
            tracing::info!("No discovery config found");
        }

        // Ensure data directory exists for SQLite databases
        Self::ensure_data_directory(dsn)?;

        Ok(Catalog::new(dsn).await?)
    }

    /// Register a standalone writer with the identity of its WAL root.
    pub async fn writer(
        config: Configuration,
        bind: std::net::SocketAddr,
        identity: WriterIdentity,
    ) -> Result<Self> {
        let catalog = Self::open_catalog(&config).await?;
        Self::register(
            config,
            ServiceType::Writer,
            ServiceType::Writer.advertise_addr(bind),
            catalog,
            Some(identity),
        )
        .await
    }

    /// Register a writer in the monolith's shared catalog.
    pub async fn register_writer_peer(
        &self,
        bind: std::net::SocketAddr,
        identity: WriterIdentity,
    ) -> Result<Self> {
        Self::register(
            self.config.clone(),
            ServiceType::Writer,
            ServiceType::Writer.advertise_addr(bind),
            self.catalog.clone(),
            Some(identity),
        )
        .await
    }

    /// Register a co-located service with its own identity and heartbeat.
    /// Reopening an in-memory SQLite DSN would create an isolated registry.
    pub async fn register_peer(
        &self,
        service_type: ServiceType,
        bind: std::net::SocketAddr,
    ) -> Result<Self> {
        let address = service_type.advertise_addr(bind);
        Self::register(
            self.config.clone(),
            service_type,
            address,
            self.catalog.clone(),
            None,
        )
        .await
    }

    async fn register(
        config: Configuration,
        service_type: ServiceType,
        address: String,
        catalog: Catalog,
        writer_identity: Option<WriterIdentity>,
    ) -> Result<Self> {
        let service_id = Uuid::new_v4();

        tracing::info!(signaldb.service.type = %service_type, service.instance.id = %service_id, signaldb.service.address = %address, "Registering service with catalog");

        // Get default capabilities for this service type
        let capabilities = Self::get_default_capabilities(&service_type);

        // Register as ingester with service type and capabilities
        if let Some(identity) = &writer_identity {
            catalog
                .register_writer(service_id, identity.id, &address, &capabilities)
                .await?;
        } else {
            catalog
                .register_ingester(service_id, &address, service_type, &capabilities)
                .await?;
        }

        // Start heartbeat, using the configured interval or a default.
        let heartbeat_interval = config
            .discovery
            .as_ref()
            .map(|d| d.heartbeat_interval)
            .unwrap_or(Duration::from_secs(30));
        // A heartbeat only matters once it has missed the registration TTL
        // (that's when a peer can reap this service as stale), so that TTL
        // is also the threshold for escalating a failing heartbeat to ERROR.
        let ttl = Self::discovery_ttl(&config);
        let heartbeat_handle =
            Some(catalog.spawn_ingester_heartbeat(service_id, heartbeat_interval, ttl));

        // Reap registrations whose heartbeat stopped: crashed services
        // never deregister, so without this the catalog leaks a row per
        // crash and routers keep handing out dead addresses (issue #555).
        // Rows are deleted once they are 2x TTL stale — well past the
        // staleness filter consumers apply at TTL.
        let reaper_handle = Some(catalog.spawn_ingester_reaper(ttl, ttl * 2));

        Ok(ServiceBootstrap {
            _writer_identity: writer_identity,
            catalog,
            service_id,
            service_type,
            address,
            config,
            heartbeat_handle,
            reaper_handle,
        })
    }

    /// The staleness TTL for service discovery from config (default 300s).
    fn discovery_ttl(config: &Configuration) -> Duration {
        config
            .discovery
            .as_ref()
            .map(|d| d.ttl)
            .unwrap_or_else(|| Duration::from_secs(300))
    }

    /// Ensure the data directory exists for SQLite databases
    fn ensure_data_directory(dsn: &str) -> Result<()> {
        tracing::info!(signaldb.catalog.dsn = %crate::config::redact_dsn(dsn), "Ensuring data directory exists");

        // Only handle SQLite databases
        if !dsn.starts_with("sqlite:") {
            tracing::info!("Not a SQLite DSN, skipping directory creation");
            return Ok(());
        }

        // Only the path belongs in filesystem operations and path diagnostics.
        // The catalog still receives the original DSN with its connection options.
        let dsn = dsn.split_once('?').map_or(dsn, |(path, _)| path);
        // Extract the file path from the SQLite DSN
        // Handle different SQLite DSN formats:
        // - sqlite::memory: (in-memory)
        // - sqlite:relative/path/file.db (relative path)
        // - sqlite://path/file.db (relative path with //)
        // - sqlite:///absolute/path/file.db (absolute path with ///)
        let file_path = if let Some(path) = dsn.strip_prefix("sqlite:") {
            if path == ":memory:" {
                tracing::info!("In-memory database, skipping directory creation");
                return Ok(());
            }

            // Handle different slash patterns
            if path.starts_with("///") {
                // Absolute path: sqlite:///absolute/path/file.db -> /absolute/path/file.db
                &path[2..] // Remove only 2 slashes to keep the leading /
            } else if let Some(stripped) = path.strip_prefix("//") {
                // Relative path with //: sqlite://relative/path/file.db -> relative/path/file.db
                stripped // Remove both slashes
            } else if path.starts_with('/') {
                // Single slash: sqlite:/path/file.db -> /path/file.db
                path // Keep as is
            } else {
                // No slashes: sqlite:relative/path/file.db -> relative/path/file.db
                path // Keep as is
            }
        } else {
            tracing::info!(dsn = %crate::config::redact_dsn(dsn), "Failed to extract file path from DSN");
            return Ok(());
        };

        tracing::info!(path = %file_path, "Extracted file path");

        // Get the directory part of the path
        if let Some(parent) = Path::new(file_path).parent() {
            tracing::debug!(file.directory = %parent.display(), "Parent directory");
            if !parent.exists() {
                tracing::info!(path = %parent.display(), "Creating directory");
                fs::create_dir_all(parent).map_err(|e| {
                    tracing::error!(path = %parent.display(), error = %e, "Failed to create directory");
                    e
                })?;
                tracing::info!(path = %parent.display(), "Created data directory");
            } else {
                tracing::info!(path = %parent.display(), "Directory already exists");
            }
        } else {
            tracing::info!(path = %file_path, "No parent directory found");
        }

        tracing::info!("Directory setup completed successfully");
        Ok(())
    }

    /// Get the service ID
    pub fn service_id(&self) -> Uuid {
        self.service_id
    }

    /// Get the service type
    pub fn service_type(&self) -> &ServiceType {
        &self.service_type
    }

    /// Get the service address
    pub fn address(&self) -> &str {
        &self.address
    }

    /// Get access to the catalog for service-specific operations
    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    /// Get access to the configuration
    pub fn config(&self) -> &Configuration {
        &self.config
    }

    /// Discover other services of the specified type
    #[tracing::instrument(level = "debug", skip_all)]
    pub async fn discover_ingesters(&self) -> Result<Vec<Ingester>> {
        // Stale rows belong to crashed services; never hand them out.
        let ttl = Self::discovery_ttl(&self.config);
        let ingesters = self.catalog.list_active_ingesters(ttl).await?;
        Ok(ingesters)
    }

    /// Discover services by capability
    #[tracing::instrument(level = "debug", skip_all, fields(capability = ?capability))]
    pub async fn discover_services_by_capability(
        &self,
        capability: crate::flight::transport::ServiceCapability,
    ) -> Result<Vec<Ingester>> {
        let ttl = Self::discovery_ttl(&self.config);
        let services = self
            .catalog
            .discover_services_by_capability(capability)
            .await?;
        // Stale rows belong to crashed services; never hand them out.
        let now = chrono::Utc::now();
        let ttl = chrono::Duration::from_std(ttl).unwrap_or(chrono::Duration::MAX);
        Ok(services
            .into_iter()
            .filter(|s| now.signed_duration_since(s.last_seen) <= ttl)
            .collect())
    }

    /// Discover all registered services (returns ingesters for now, extensible for other types)
    pub async fn discover_services(&self, _service_type: ServiceType) -> Result<Vec<Ingester>> {
        // For now, return ingesters since that's what the catalog supports
        // This can be extended when we add a services table to the catalog
        self.discover_ingesters().await
    }

    /// Manually send a heartbeat (useful for testing or manual health checks)
    #[tracing::instrument(level = "debug", skip_all, fields(service_id = %self.service_id))]
    pub async fn heartbeat(&self) -> Result<()> {
        self.catalog.heartbeat(self.service_id).await?;
        Ok(())
    }

    /// Create and register a Flight transport integrated with this bootstrap
    pub fn create_flight_transport(self) -> crate::flight::transport::InMemoryFlightTransport {
        crate::flight::transport::InMemoryFlightTransport::new(self)
    }

    /// Create and register a Flight transport with custom pool configuration
    pub fn create_flight_transport_with_config(
        self,
        max_pool_size: usize,
        connect_timeout: std::time::Duration,
    ) -> crate::flight::transport::InMemoryFlightTransport {
        crate::flight::transport::InMemoryFlightTransport::with_pool_config(
            self,
            max_pool_size,
            connect_timeout,
        )
    }

    /// Static method to get default capabilities for a service type
    fn get_default_capabilities(
        service_type: &ServiceType,
    ) -> Vec<crate::flight::transport::ServiceCapability> {
        use crate::flight::transport::ServiceCapability;

        match service_type {
            ServiceType::Acceptor => vec![ServiceCapability::TraceIngestion],
            ServiceType::Writer => vec![
                ServiceCapability::TraceIngestion,
                ServiceCapability::Storage,
            ],
            ServiceType::Router => vec![ServiceCapability::Routing],
            ServiceType::Querier => vec![ServiceCapability::QueryExecution],
            ServiceType::Compactor => vec![ServiceCapability::StorageMaintenance],
        }
    }

    /// Helper method to derive Flight capabilities from service type
    pub fn default_flight_capabilities(&self) -> Vec<crate::flight::transport::ServiceCapability> {
        Self::get_default_capabilities(&self.service_type)
    }

    /// Get Flight endpoint from service address
    pub fn flight_endpoint(&self) -> String {
        // If address contains a port, use it directly, otherwise assume it's a Flight endpoint
        if self.address.contains(':') {
            format!("http://{}", self.address)
        } else {
            // Default Flight port if no port specified
            format!("http://{}:50051", self.address)
        }
    }

    /// Extract port from service address
    pub fn extract_port(&self) -> Result<u16> {
        match split_host_port(&self.address) {
            Some((_, port)) => Ok(port),
            // Default to Flight port if no port specified
            None if !self.address.contains(':') => Ok(50051),
            None => Err(anyhow::anyhow!(
                "Invalid port in address '{}'",
                self.address
            )),
        }
    }

    /// Extract hostname from service address
    pub fn extract_hostname(&self) -> String {
        let host = split_host_and_tail(&self.address)
            .map(|(host, _)| host)
            .unwrap_or(self.address.as_str());
        strip_brackets(host).to_string()
    }

    /// Create a lightweight service bootstrap for tests.
    ///
    /// Unlike `new()`, this constructor:
    /// - Uses in-memory SQLite (no filesystem dependencies)
    /// - Skips the heartbeat task (avoids background timers in tests)
    /// - Registers the service in the catalog for discovery
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// use common::service_bootstrap::{ServiceBootstrap, ServiceType};
    ///
    /// let bootstrap = ServiceBootstrap::new_for_test(
    ///     ServiceType::Writer,
    ///     "127.0.0.1:0",
    /// ).await.unwrap();
    /// ```
    pub async fn new_for_test(service_type: ServiceType, address: &str) -> Result<Self> {
        let catalog = Catalog::new_in_memory().await?;
        Self::new_for_test_with_catalog(catalog, service_type, address).await
    }

    /// Create a test bootstrap with a shared catalog for cross-service discovery.
    ///
    /// Multiple services created with the same `Catalog` instance can discover
    /// each other, which is required for testing service-to-service communication.
    ///
    /// # Example
    ///
    /// ```rust,ignore
    /// use common::catalog::Catalog;
    /// use common::service_bootstrap::{ServiceBootstrap, ServiceType};
    ///
    /// let catalog = Catalog::new_in_memory().await.unwrap();
    /// let writer = ServiceBootstrap::new_for_test_with_catalog(
    ///     catalog.clone(), ServiceType::Writer, "127.0.0.1:50051",
    /// ).await.unwrap();
    /// let querier = ServiceBootstrap::new_for_test_with_catalog(
    ///     catalog.clone(), ServiceType::Querier, "127.0.0.1:50052",
    /// ).await.unwrap();
    /// // writer and querier can now discover each other
    /// ```
    pub async fn new_for_test_with_catalog(
        catalog: Catalog,
        service_type: ServiceType,
        address: &str,
    ) -> Result<Self> {
        let config = Configuration::default();
        let service_id = Uuid::new_v4();
        let capabilities = Self::get_default_capabilities(&service_type);

        catalog
            .register_ingester(service_id, address, service_type, &capabilities)
            .await?;

        Ok(ServiceBootstrap {
            _writer_identity: None,
            catalog,
            service_id,
            service_type,
            address: address.to_string(),
            config,
            heartbeat_handle: None,
            reaper_handle: None,
        })
    }

    /// Gracefully shutdown the service and deregister from catalog
    pub async fn shutdown(self) -> Result<()> {
        self.stop_registration().await
    }

    pub(crate) async fn stop_registration(&self) -> Result<()> {
        tracing::info!(
            signaldb.service.type = %self.service_type,
            service.instance.id = %self.service_id,
            "Shutting down service and deregistering from catalog"
        );

        // Stop heartbeat and reaper tasks
        if let Some(handle) = self.heartbeat_handle.as_ref() {
            handle.abort();
        }
        if let Some(handle) = self.reaper_handle.as_ref() {
            handle.abort();
        }

        // Deregister from catalog
        tokio::time::timeout(
            DEREGISTER_TIMEOUT,
            self.catalog.deregister_ingester(self.service_id),
        )
        .await
        .context("Timed out deregistering from the catalog")??;

        tracing::info!(service.instance.id = %self.service_id, "Service deregistered successfully");
        Ok(())
    }
}

/// How long shutdown waits for the catalog, so an unreachable database cannot
/// use up the container's grace period. Peers drop the row once its TTL expires.
const DEREGISTER_TIMEOUT: Duration = Duration::from_secs(1);

impl Drop for ServiceBootstrap {
    fn drop(&mut self) {
        // Stop heartbeat and reaper tasks on drop
        if let Some(handle) = self.heartbeat_handle.take() {
            handle.abort();
        }
        if let Some(handle) = self.reaper_handle.take() {
            handle.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{DatabaseConfig, DiscoveryConfig};
    use std::time::Duration;

    #[tokio::test]
    async fn a_blocked_catalog_does_not_hold_up_deregistration() {
        use sqlx::Connection;
        let dir = tempfile::tempdir().unwrap();
        let dsn = format!("sqlite://{}", dir.path().join("registry.db").display());
        let bootstrap = ServiceBootstrap::new_for_test_with_catalog(
            Catalog::new(&dsn).await.unwrap(),
            ServiceType::Acceptor,
            "127.0.0.1:4317",
        )
        .await
        .unwrap();
        let mut writer = sqlx::SqliteConnection::connect(&dsn).await.unwrap();
        sqlx::query("BEGIN IMMEDIATE")
            .execute(&mut writer)
            .await
            .unwrap();
        let started = std::time::Instant::now();
        assert!(bootstrap.shutdown().await.is_err());
        assert!(started.elapsed() < DEREGISTER_TIMEOUT * 2);
    }

    #[test]
    fn writer_identity_requires_exclusive_access_and_rejects_corruption() {
        let root = tempfile::tempdir().unwrap();
        let owner = WriterIdentity::open(root.path()).unwrap();
        assert!(WriterIdentity::open(root.path()).is_err());
        drop(owner);
        let path = root.path().join("routing.id");
        fs::write(&path, "broken").unwrap();
        assert!(WriterIdentity::open(root.path()).is_err());
        assert_eq!(fs::read_to_string(path).unwrap(), "broken");
    }

    #[test]
    fn every_service_type_has_its_own_advertise_env_var() {
        let vars: std::collections::HashSet<_> = ServiceType::ALL
            .iter()
            .map(|t| t.advertise_env_var())
            .collect();
        assert_eq!(vars.len(), ServiceType::ALL.len());
    }

    #[test]
    fn advertise_addr_prefers_the_override() {
        assert_eq!(
            resolve_advertise_addr(Some("compactor-1:50055".to_string()), "0.0.0.0:50055"),
            "compactor-1:50055"
        );
    }

    #[test]
    fn advertise_addr_falls_back_to_the_bind_address() {
        assert_eq!(
            resolve_advertise_addr(None, "0.0.0.0:50055"),
            "0.0.0.0:50055"
        );
        assert_eq!(
            resolve_advertise_addr(Some(String::new()), "0.0.0.0:50055"),
            "0.0.0.0:50055"
        );
    }

    #[test]
    fn split_host_port_parses_valid_address() {
        assert_eq!(split_host_port("localhost:4317"), Some(("localhost", 4317)));
        assert_eq!(split_host_port("10.0.0.1:50051"), Some(("10.0.0.1", 50051)));
    }

    #[test]
    fn split_host_port_rejects_missing_or_invalid_port() {
        assert_eq!(split_host_port("localhost"), None);
        assert_eq!(split_host_port("localhost:not-a-port"), None);
    }

    #[test]
    fn split_host_port_handles_bracketed_ipv6() {
        assert_eq!(split_host_port("[::1]:4317"), Some(("[::1]", 4317)));
    }

    #[test]
    fn split_host_port_rejects_unbracketed_ipv6() {
        // An IPv6 address without brackets is ambiguous to split at a
        // single ':' — reject rather than silently truncating the host.
        assert_eq!(split_host_port("2001:db8::1:4317"), None);
    }

    #[test]
    fn strip_brackets_removes_ipv6_brackets_only_when_present() {
        assert_eq!(strip_brackets("[::1]"), "::1");
        assert_eq!(strip_brackets("localhost"), "localhost");
    }

    #[test]
    fn split_host_and_tail_isolates_bracketed_ipv6_host() {
        assert_eq!(split_host_and_tail("[::1]:4317"), Some(("[::1]", "4317")));
        assert_eq!(
            split_host_and_tail("localhost:4317"),
            Some(("localhost", "4317"))
        );
    }

    #[test]
    fn bootstrap_accepts_dsns_without_a_local_parent() {
        for dsn in [
            "sqlite::memory:",
            "postgresql://user:pass@localhost/db",
            "sqlite:test.db",
            "sqlite:",
        ] {
            ServiceBootstrap::ensure_data_directory(dsn).unwrap();
        }
    }

    #[test]
    fn bootstrap_creates_nested_relative_sqlite_directories() {
        let root = tempfile::tempdir_in(".").unwrap();
        let parent = Path::new(root.path().file_name().unwrap()).join("nested/data");
        let dsn = format!("sqlite:{}/test.db", parent.display());

        ServiceBootstrap::ensure_data_directory(&dsn).unwrap();

        assert!(parent.is_dir());
    }

    #[tokio::test]
    async fn test_new_for_test() {
        let bootstrap = ServiceBootstrap::new_for_test(ServiceType::Writer, "127.0.0.1:50051")
            .await
            .unwrap();

        assert_eq!(bootstrap.service_type, ServiceType::Writer);
        assert_eq!(bootstrap.address, "127.0.0.1:50051");
        // No heartbeat handle should be set
        assert!(bootstrap.heartbeat_handle.is_none());

        // Service should be discoverable via catalog
        let ingesters = bootstrap.discover_ingesters().await.unwrap();
        assert_eq!(ingesters.len(), 1);
        assert_eq!(ingesters[0].id, bootstrap.service_id());
    }

    #[tokio::test]
    async fn test_new_for_test_with_shared_catalog() {
        use crate::flight::transport::ServiceCapability;

        let catalog = Catalog::new_in_memory().await.unwrap();

        let writer = ServiceBootstrap::new_for_test_with_catalog(
            catalog.clone(),
            ServiceType::Writer,
            "127.0.0.1:50051",
        )
        .await
        .unwrap();

        let querier = ServiceBootstrap::new_for_test_with_catalog(
            catalog.clone(),
            ServiceType::Querier,
            "127.0.0.1:50052",
        )
        .await
        .unwrap();

        // Both services should be discoverable from either bootstrap
        let from_writer = writer.discover_ingesters().await.unwrap();
        assert_eq!(from_writer.len(), 2);

        let from_querier = querier.discover_ingesters().await.unwrap();
        assert_eq!(from_querier.len(), 2);

        // Capability-based discovery should work
        let writers = writer
            .discover_services_by_capability(ServiceCapability::Storage)
            .await
            .unwrap();
        assert_eq!(writers.len(), 1);
        assert_eq!(writers[0].id, writer.service_id());

        let queriers = querier
            .discover_services_by_capability(ServiceCapability::QueryExecution)
            .await
            .unwrap();
        assert_eq!(queriers.len(), 1);
        assert_eq!(queriers[0].id, querier.service_id());
    }

    #[tokio::test]
    async fn test_service_bootstrap_creation() {
        let config = Configuration {
            database: DatabaseConfig {
                dsn: "sqlite::memory:".to_string(),
            },
            discovery: Some(DiscoveryConfig {
                dsn: "sqlite::memory:".to_string(),
                heartbeat_interval: Duration::from_secs(5),
                poll_interval: Duration::from_secs(10),
                ttl: Duration::from_secs(60),
            }),
            ..Default::default()
        };

        // Create a service bootstrap with in-memory SQLite
        let result =
            ServiceBootstrap::new(config, ServiceType::Writer, "localhost:50051".to_string()).await;

        // The operation should succeed with in-memory SQLite
        assert!(result.is_ok());

        // Verify the service was created with correct properties
        let bootstrap = result.unwrap();
        assert_eq!(bootstrap.service_type, ServiceType::Writer);
        assert_eq!(bootstrap.address, "localhost:50051");
    }
}
