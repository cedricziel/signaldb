//! # Signal-table reconciler
//!
//! Converges every registered tenant/dataset on the set of signal tables
//! enabled for its tenant, so a dataset is queryable from the moment it exists
//! rather than only after telemetry arrives for each signal.
//!
//! Convergence, not a one-shot creation hook: a pass runs at writer startup and
//! then periodically, so datasets created while the writer was down, datasets
//! predating this capability, and datasets added at runtime all converge
//! without operator action or a restart.
//!
//! Failures are never fatal. A table that cannot be provisioned is logged with
//! its tenant/dataset/table and retried next pass; because the ingest path
//! independently creates any table it needs, a persistently failing reconciler
//! degrades to the prior create-on-first-write behavior.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use common::CatalogManager;
use common::self_monitoring::app_metrics;
use opentelemetry::KeyValue;
use tokio::sync::Mutex;

/// What one reconcile pass did.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct ReconcilePassSummary {
    /// Datasets whose tables were checked against the catalog.
    pub datasets_checked: usize,
    /// Datasets skipped because every enabled table was already confirmed by
    /// an earlier pass in this process — these cost no catalog traffic.
    pub datasets_skipped: usize,
    /// Tables created by this pass.
    pub tables_created: usize,
    /// Tables that could not be provisioned; retried on the next pass.
    pub tables_failed: usize,
    /// Legacy per-type metric tables dropped this pass (otel-native-schema
    /// layer 7, D10 cutover).
    pub legacy_metric_tables_dropped: usize,
}

/// Converges datasets on their enabled signal tables.
///
/// Keeps a process-local set of `(tenant, dataset, table)` triples it has
/// confirmed, so a converged deployment issues no catalog traffic per pass.
/// The set is rebuilt on restart, making the startup pass always a real check.
/// Staleness is benign: the worst case is skipping a table deleted
/// out-of-band, which the write path recreates and a restart re-checks.
pub struct TableReconciler {
    catalog_manager: Arc<CatalogManager>,
    ensured: Mutex<HashSet<(String, String, String)>>,
    /// `(tenant, dataset)` pairs whose legacy metric purge fully succeeded,
    /// so later passes skip its per-table catalog loads.
    legacy_purged: Mutex<HashSet<(String, String)>>,
    /// Retention for the dormant-table marker sweep (see
    /// [`Self::retire_stale_markers`]). Zero disables it, same
    /// convention as the writer's own commit-path sweep.
    wal_marker_retention: Duration,
    started_at: Instant,
}

impl TableReconciler {
    pub fn new(catalog_manager: Arc<CatalogManager>) -> Self {
        Self {
            catalog_manager,
            ensured: Mutex::new(HashSet::new()),
            legacy_purged: Mutex::new(HashSet::new()),
            wal_marker_retention: Duration::ZERO,
            started_at: Instant::now(),
        }
    }

    /// Enable the dormant-table marker sweep (#1345): every registered
    /// tenant/dataset table is walked here regardless of whether any cached
    /// [`crate::storage::IcebergTableWriter`] still commits to it, so a table
    /// that has gone dormant still has its stale WAL idempotency markers
    /// retired. Cadence comes from the reconcile pass itself
    /// (`[writer].table_reconcile_interval`); there is no separate sweep
    /// interval to throttle.
    pub fn with_marker_retention(mut self, retention: Duration) -> Self {
        self.wal_marker_retention = retention;
        self
    }

    /// Run one pass over the tenant registry.
    ///
    /// Returns an error only when the registry itself cannot be enumerated —
    /// per-dataset and per-table failures are counted in the summary so one
    /// tenant's failure never aborts the rest of the pass.
    pub async fn run_pass(&self) -> Result<ReconcilePassSummary> {
        let tenants = self
            .catalog_manager
            .list_active_tenants()
            .await
            .context("Failed to enumerate tenants for table reconciliation")?;

        let mut summary = ReconcilePassSummary::default();
        let mut sweep_targets: Vec<(String, String, Vec<String>)> = Vec::new();
        for tenant in tenants {
            let expected = self.catalog_manager.enabled_table_names(&tenant.id);

            for dataset in datasets_of(&tenant) {
                sweep_targets.push((tenant.id.clone(), dataset.clone(), expected.clone()));

                if self.is_converged(&tenant.id, &dataset, &expected).await {
                    summary.datasets_skipped += 1;
                } else {
                    summary.datasets_checked += 1;
                    let report = self
                        .catalog_manager
                        .ensure_dataset_tables(&tenant.id, &dataset)
                        .await;

                    summary.tables_created += report.created.len();
                    summary.tables_failed += report.failed.len();
                    record_provisioning_metrics(&tenant.id, &dataset, &report);

                    let mut ensured = self.ensured.lock().await;
                    for table in report.created.iter().chain(report.already_present.iter()) {
                        ensured.insert((tenant.id.clone(), dataset.clone(), table.clone()));
                    }
                }

                summary.legacy_metric_tables_dropped +=
                    self.purge_legacy_metric_tables(&tenant.id, &dataset).await;
            }
        }

        self.retire_stale_markers(&sweep_targets).await;

        Ok(summary)
    }

    /// Retire stale WAL idempotency markers on every table named in
    /// `targets`.
    ///
    /// This is the dormant-table counterpart to
    /// `WalProcessor::retire_stale_markers_if_due`, which only sweeps tables
    /// this process still has a cached [`crate::storage::IcebergTableWriter`]
    /// for. A table nothing writes to anymore never gets a cached writer, so
    /// it is only ever reachable here, by walking the tenant/dataset registry
    /// directly (#1345).
    ///
    /// The reconciler holds no WAL writer id of its own to protect, so
    /// nothing is exempted by id — only the retention/undated-marker rules in
    /// `stale_marker_keys` decide what is safe to remove. Failures are
    /// logged and never abort the pass; an unretired marker just stays until
    /// the next one.
    async fn retire_stale_markers(&self, targets: &[(String, String, Vec<String>)]) {
        if self.wal_marker_retention.is_zero() {
            return;
        }

        let process_outlived_retention = self.started_at.elapsed() >= self.wal_marker_retention;
        let own_writer_ids = HashSet::new();
        let mut retired = 0usize;

        for (tenant_id, dataset_id, tables) in targets {
            for table_name in tables {
                let table = match self
                    .catalog_manager
                    .ensure_table(tenant_id, dataset_id, table_name)
                    .await
                {
                    Ok(table) => table,
                    Err(e) => {
                        tracing::debug!(
                            tenant_id = %tenant_id,
                            dataset_id = %dataset_id,
                            table = %table_name,
                            error = %e,
                            "Could not load table to sweep its WAL markers this pass"
                        );
                        continue;
                    }
                };

                match crate::storage::retire_stale_markers_on(
                    self.catalog_manager.catalog(),
                    &table,
                    &own_writer_ids,
                    self.wal_marker_retention,
                    process_outlived_retention,
                )
                .await
                {
                    Ok(count) => retired += count,
                    Err(e) => tracing::debug!(
                        tenant_id = %tenant_id,
                        dataset_id = %dataset_id,
                        table = %table_name,
                        error = %e,
                        "Could not retire stale WAL markers this pass; they stay until the next one"
                    ),
                }
            }
        }

        if retired > 0 {
            tracing::info!(
                retired,
                "Retired WAL idempotency markers from dormant tables during a reconcile pass"
            );
        }
    }

    /// Drop this dataset's legacy metric tables unless an earlier pass already
    /// did so without a failure. Returns how many were dropped.
    async fn purge_legacy_metric_tables(&self, tenant_id: &str, dataset_id: &str) -> usize {
        let key = (tenant_id.to_string(), dataset_id.to_string());
        if self.legacy_purged.lock().await.contains(&key) {
            return 0;
        }
        let report = self
            .catalog_manager
            .purge_legacy_metric_tables(tenant_id, dataset_id)
            .await;
        if report.failed.is_empty() {
            self.legacy_purged.lock().await.insert(key);
        }
        report.dropped.len()
    }

    /// Whether every enabled table for this dataset was already confirmed.
    async fn is_converged(&self, tenant_id: &str, dataset_id: &str, expected: &[String]) -> bool {
        if expected.is_empty() {
            return true;
        }
        let ensured = self.ensured.lock().await;
        expected.iter().all(|table| {
            ensured.contains(&(tenant_id.to_string(), dataset_id.to_string(), table.clone()))
        })
    }
}

/// The datasets to provision for a tenant.
///
/// The registry guarantees a tenant's `default_dataset` is among its resolved
/// datasets even when no dataset row names it — the state admin-API tenant
/// creation leaves behind — so this is a plain projection.
fn datasets_of(tenant: &common::catalog_manager::ResolvedTenant) -> Vec<String> {
    tenant.datasets.iter().map(|d| d.id.clone()).collect()
}

/// Builds the tenant/dataset `KeyValue` pair for provisioning metrics, using
/// the namespaced attribute names declared in the `registry.signaldb.tenancy`
/// semconv group (`otel/registry/signaldb.yaml`) rather than bare `tenant`/
/// `dataset` keys.
fn provisioning_attrs(tenant_id: &str, dataset_id: &str) -> [KeyValue; 2] {
    [
        KeyValue::new("signaldb.tenant.id", tenant_id.to_string()),
        KeyValue::new("signaldb.dataset.id", dataset_id.to_string()),
    ]
}

fn record_provisioning_metrics(
    tenant_id: &str,
    dataset_id: &str,
    report: &common::catalog_manager::DatasetProvisioningReport,
) {
    let attrs = provisioning_attrs(tenant_id, dataset_id);
    if !report.created.is_empty() {
        app_metrics()
            .writer_tables_provisioned
            .add(report.created.len() as u64, &attrs);
    }
    if !report.failed.is_empty() {
        app_metrics()
            .writer_table_provisioning_failures
            .add(report.failed.len() as u64, &attrs);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use common::catalog::Catalog;
    use common::config::{Configuration, DatasetConfig, TenantConfig};

    fn config_with(tenants: Vec<TenantConfig>) -> Configuration {
        let mut config = Configuration::default();
        config.schema.catalog_uri = format!(
            "sqlite:file:signaldb_reconcile_{}?mode=memory&cache=shared",
            uuid::Uuid::new_v4()
        );
        config.auth.tenants = tenants;
        config
    }

    fn config_tenant(id: &str, datasets: &[&str]) -> TenantConfig {
        TenantConfig {
            id: id.to_string(),
            slug: id.to_string(),
            name: id.to_string(),
            default_dataset: datasets.first().map(|d| (*d).to_string()),
            datasets: datasets
                .iter()
                .enumerate()
                .map(|(i, d)| DatasetConfig {
                    id: (*d).to_string(),
                    slug: (*d).to_string(),
                    is_default: i == 0,
                    storage: None,
                })
                .collect(),
            api_keys: vec![],
            schema_config: None,
            limits: None,
        }
    }

    async fn tables_in(manager: &CatalogManager, tenant_id: &str, dataset_id: &str) -> Vec<String> {
        let Ok(namespace) = manager.build_namespace(tenant_id, dataset_id) else {
            return Vec::new();
        };
        let mut names: Vec<String> = manager
            .catalog()
            .list_tabulars(&namespace)
            .await
            .unwrap_or_default()
            .iter()
            .map(|identifier| identifier.name().to_string())
            .collect();
        names.sort();
        names
    }

    fn all_signal_tables() -> usize {
        common::iceberg::schemas::TableSchema::all().len()
    }

    // Task 4.1 — the reconciler must see database-created tenants, not only
    // config-defined ones. Without a tenant source attached to the writer's
    // CatalogManager, `list_active_tenants` returns config tenants only —
    // i.e. exactly not the population this change is for.
    #[tokio::test]
    async fn sees_database_created_tenants() {
        let source = Arc::new(Catalog::new_in_memory().await.unwrap());
        let manager = Arc::new(
            CatalogManager::new(config_with(vec![]))
                .await
                .unwrap()
                .with_tenant_source(source.clone()),
        );

        source
            .upsert_tenant(
                "matter-survey",
                "Matter Survey",
                Some("production"),
                "database",
            )
            .await
            .unwrap();
        source
            .create_dataset("matter-survey", "production")
            .await
            .unwrap();

        let summary = TableReconciler::new(manager.clone())
            .run_pass()
            .await
            .unwrap();

        assert_eq!(summary.tables_failed, 0);
        assert_eq!(summary.tables_created, all_signal_tables());
        assert_eq!(
            tables_in(&manager, "matter-survey", "production")
                .await
                .len(),
            all_signal_tables()
        );
    }

    // Task 4.3 — admin-API tenant creation writes `default_dataset` as a
    // column on the tenant row and no dataset row at all.
    #[tokio::test]
    async fn provisions_a_default_dataset_with_no_dataset_row() {
        let source = Arc::new(Catalog::new_in_memory().await.unwrap());
        let manager = Arc::new(
            CatalogManager::new(config_with(vec![]))
                .await
                .unwrap()
                .with_tenant_source(source.clone()),
        );

        // Tenant only — deliberately no `create_dataset`.
        source
            .upsert_tenant("fresh", "Fresh", Some("production"), "database")
            .await
            .unwrap();

        TableReconciler::new(manager.clone())
            .run_pass()
            .await
            .unwrap();

        assert_eq!(
            tables_in(&manager, "fresh", "production").await.len(),
            all_signal_tables()
        );
    }

    #[tokio::test]
    async fn recorded_datasets_are_provisioned_without_duplicating_the_default() {
        let source = Arc::new(Catalog::new_in_memory().await.unwrap());
        let manager = Arc::new(
            CatalogManager::new(config_with(vec![]))
                .await
                .unwrap()
                .with_tenant_source(source.clone()),
        );
        source
            .upsert_tenant("both", "Both", Some("production"), "database")
            .await
            .unwrap();
        source.create_dataset("both", "production").await.unwrap();
        source.create_dataset("both", "staging").await.unwrap();

        let summary = TableReconciler::new(manager.clone())
            .run_pass()
            .await
            .unwrap();

        // Two datasets, each checked exactly once.
        assert_eq!(summary.datasets_checked, 2);
        assert_eq!(summary.tables_created, 2 * all_signal_tables());
    }

    // Task 4.4 — a dataset that appears after the first pass converges on a
    // later pass, with no restart.
    #[tokio::test]
    async fn dataset_added_after_startup_converges_on_a_later_pass() {
        let source = Arc::new(Catalog::new_in_memory().await.unwrap());
        let manager = Arc::new(
            CatalogManager::new(config_with(vec![]))
                .await
                .unwrap()
                .with_tenant_source(source.clone()),
        );
        source
            .upsert_tenant("growing", "Growing", Some("production"), "database")
            .await
            .unwrap();
        source
            .create_dataset("growing", "production")
            .await
            .unwrap();

        let reconciler = TableReconciler::new(manager.clone());
        reconciler.run_pass().await.unwrap();
        assert!(tables_in(&manager, "growing", "staging").await.is_empty());

        source.create_dataset("growing", "staging").await.unwrap();

        let summary = reconciler.run_pass().await.unwrap();
        assert_eq!(summary.datasets_checked, 1, "only the new dataset");
        assert_eq!(summary.tables_created, all_signal_tables());
        assert_eq!(
            tables_in(&manager, "growing", "staging").await.len(),
            all_signal_tables()
        );
    }

    // Task 4.5 — an unenumerable registry surfaces as an error the caller
    // logs, never a panic; and a per-dataset failure does not abort the
    // remaining tenants, which are retried next pass.
    #[tokio::test]
    async fn one_datasets_failure_does_not_abort_the_rest_of_the_pass() {
        // An empty dataset name cannot form an Iceberg namespace, so every
        // table of that dataset fails — deterministically, per table.
        let manager = Arc::new(
            CatalogManager::new(config_with(vec![
                config_tenant("broken", &[""]),
                config_tenant("healthy", &["production"]),
            ]))
            .await
            .unwrap(),
        );

        let reconciler = TableReconciler::new(manager.clone());
        let summary = reconciler.run_pass().await.expect("pass must not fail");

        assert_eq!(summary.tables_failed, all_signal_tables());
        assert_eq!(summary.tables_created, all_signal_tables());
        assert_eq!(
            tables_in(&manager, "healthy", "production").await.len(),
            all_signal_tables(),
            "a sibling tenant must still be provisioned"
        );

        // The failed dataset is not marked converged, so the next pass retries it.
        let retry = reconciler.run_pass().await.expect("retry must not fail");
        assert_eq!(retry.datasets_checked, 1, "the failed dataset is retried");
        assert_eq!(retry.tables_failed, all_signal_tables());
    }

    #[tokio::test]
    async fn trace_index_reconciles_with_each_enabled_dataset() {
        let mut config = config_with(vec![config_tenant("acme", &["production", "staging"])]);
        config.trace_index.enabled = true;
        let manager = Arc::new(CatalogManager::new(config).await.unwrap());
        let reconciler = TableReconciler::new(manager.clone());
        assert_eq!(reconciler.run_pass().await.unwrap().tables_failed, 0);
        for dataset in ["production", "staging"] {
            let names = tables_in(&manager, "acme", dataset).await;
            assert!(names.iter().any(|name| name == "trace_index"));
        }
    }

    // Task 4.8 — once converged, a pass issues no catalog traffic.
    #[tokio::test]
    async fn a_converged_deployment_checks_nothing() {
        let manager = Arc::new(
            CatalogManager::new(config_with(vec![config_tenant("acme", &["production"])]))
                .await
                .unwrap(),
        );
        let reconciler = TableReconciler::new(manager.clone());

        let first = reconciler.run_pass().await.unwrap();
        assert_eq!(first.datasets_checked, 1);
        assert_eq!(first.tables_created, all_signal_tables());

        let second = reconciler.run_pass().await.unwrap();
        assert_eq!(
            second,
            ReconcilePassSummary {
                datasets_checked: 0,
                datasets_skipped: 1,
                tables_created: 0,
                tables_failed: 0,
                legacy_metric_tables_dropped: 0,
            },
            "a converged dataset must not be re-checked against the catalog"
        );
    }

    // A dataset converged by an earlier pass whose legacy purge failed still
    // has that purge retried, and only until one purge succeeds.
    #[tokio::test]
    async fn a_converged_dataset_retries_its_legacy_metric_purge_until_it_succeeds() {
        let manager = Arc::new(
            CatalogManager::new(config_with(vec![config_tenant("acme", &["production"])]))
                .await
                .unwrap(),
        );
        let reconciler = TableReconciler::new(manager.clone());
        manager.ensure_dataset_tables("acme", "production").await;
        {
            let mut ensured = reconciler.ensured.lock().await;
            for table in manager.enabled_table_names("acme") {
                ensured.insert(("acme".to_string(), "production".to_string(), table));
            }
        }
        common::testing::create_legacy_metric_table(
            &manager,
            "acme",
            "production",
            "metrics_gauge",
        )
        .await
        .unwrap();

        let retry = reconciler.run_pass().await.unwrap();
        assert_eq!(retry.datasets_skipped, 1);
        assert_eq!(retry.legacy_metric_tables_dropped, 1);
        assert!(
            !tables_in(&manager, "acme", "production")
                .await
                .contains(&"metrics_gauge".to_string())
        );

        common::testing::create_legacy_metric_table(&manager, "acme", "production", "metrics_sum")
            .await
            .unwrap();
        let later = reconciler.run_pass().await.unwrap();
        assert_eq!(
            later.legacy_metric_tables_dropped, 0,
            "a dataset whose purge succeeded is not purged again"
        );
    }

    // Issue #1345 — a table that no live `IcebergTableWriter` commits to
    // anymore (a dormant tenant/dataset) is still walked by the reconciler,
    // so its stale markers are retired even though nothing ever writes to it
    // again.
    #[tokio::test]
    async fn retires_stale_markers_on_a_table_no_writer_commits_to_anymore() {
        use crate::storage::WAL_MARKER_PREFIX;
        use iceberg_rust::catalog::commit::{CommitTable, TableUpdate};

        let manager = Arc::new(
            CatalogManager::new(config_with(vec![config_tenant("dormant", &["production"])]))
                .await
                .unwrap(),
        );

        let retention = Duration::from_secs(30 * 24 * 3600);
        let reconciler = TableReconciler::new(manager.clone()).with_marker_retention(retention);
        reconciler.run_pass().await.unwrap();

        let identifier = manager.build_table_identifier("dormant", "production", "traces");
        let now = common::wal::unix_now_secs();
        let ancient = now - 60 * 24 * 3600;
        manager
            .catalog()
            .update_table(CommitTable {
                identifier: identifier.clone(),
                requirements: Vec::new(),
                updates: vec![TableUpdate::SetProperties {
                    updates: std::collections::HashMap::from([
                        (format!("{WAL_MARKER_PREFIX}gone"), format!("t={ancient}:")),
                        (format!("{WAL_MARKER_PREFIX}live"), format!("t={now}:")),
                    ]),
                }],
            })
            .await
            .unwrap();

        reconciler.run_pass().await.unwrap();

        let tabular = manager.catalog().load_tabular(&identifier).await.unwrap();
        let iceberg_rust::catalog::tabular::Tabular::Table(table) = tabular else {
            panic!("expected a table");
        };
        let properties = &table.metadata().properties;
        assert!(
            !properties.contains_key(&format!("{WAL_MARKER_PREFIX}gone")),
            "a stale marker on a dormant table must be retired by the reconciler"
        );
        assert!(
            properties.contains_key(&format!("{WAL_MARKER_PREFIX}live")),
            "a marker committed within the window is still idempotency evidence"
        );
    }

    // Issue #1078 — provisioning counters must use the namespaced attribute
    // names declared in the `registry.signaldb.tenancy` semconv group
    // (`signaldb.tenant.id` / `signaldb.dataset.id`), not bare `tenant` /
    // `dataset`, or `weaver registry live-check` flags them as unregistered.
    // The purge itself is exercised in `common::catalog_manager`'s
    // `purge_legacy_metric_tables` tests; this proves the reconciler's pass
    // reports zero drops when a dataset holds no legacy tables.
    #[tokio::test]
    async fn run_pass_drops_no_legacy_metric_tables_when_none_exist() {
        let manager = Arc::new(
            CatalogManager::new(config_with(vec![config_tenant("acme", &["production"])]))
                .await
                .unwrap(),
        );

        let summary = TableReconciler::new(manager).run_pass().await.unwrap();

        assert_eq!(summary.legacy_metric_tables_dropped, 0);
    }

    #[test]
    fn provisioning_attrs_uses_registry_attribute_names() {
        let attrs = provisioning_attrs("acme", "production");

        assert_eq!(attrs[0].key.as_str(), "signaldb.tenant.id");
        assert_eq!(attrs[0].value.to_string(), "acme");
        assert_eq!(attrs[1].key.as_str(), "signaldb.dataset.id");
        assert_eq!(attrs[1].value.to_string(), "production");
    }
}
