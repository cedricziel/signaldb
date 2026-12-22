pub mod api_error;
pub mod authz;
pub mod discovery;
pub mod eval_sets;
pub mod evals;
pub mod flight;
mod flight_decode;
pub mod github;
pub mod links;
pub mod logql;
pub mod management;
pub mod oauth;
pub mod oidc;
pub mod ops;
pub mod processors;
pub mod promql;
pub mod pyroscope;
pub mod query;
pub(crate) mod query_oldest_data;
mod query_paging;
mod query_shared;
mod query_tail;
pub mod schema;
pub mod session;
pub mod source_context;
pub mod sourcemaps;
pub mod tempo;
pub mod tenant;
pub mod tenants;
#[cfg(test)]
mod test_querier;

/// Current time as unix-epoch nanoseconds.
pub(crate) fn now_ns() -> i64 {
    chrono::Utc::now()
        .timestamp_nanos_opt()
        .unwrap_or_else(|| chrono::Utc::now().timestamp_millis() * 1_000_000)
}

/// Provision a newly created dataset's enabled signal tables synchronously,
/// best-effort.
///
/// Dataset creation must succeed regardless of the outcome here: on any
/// failure this only logs a warning and returns. The writer's periodic table
/// reconciler (`[writer].table_reconcile_interval`) is the convergence
/// backstop, and the ingest path still load-or-creates tables on first write,
/// so a failure here just means the dataset is not immediately queryable
/// rather than broken.
pub(crate) async fn provision_dataset_tables(
    config: &common::config::Configuration,
    tenant_source: &common::catalog::Catalog,
    tenant_id: &str,
    dataset_id: &str,
) {
    let manager = match common::CatalogManager::new(config.clone()).await {
        Ok(manager) => manager.with_tenant_source(std::sync::Arc::new(tenant_source.clone())),
        Err(error) => {
            tracing::warn!(
                %error, tenant_id, dataset_id,
                "failed to build catalog manager to provision tables for new dataset; \
                 the writer's reconciler will retry"
            );
            return;
        }
    };
    let report = manager.ensure_dataset_tables(tenant_id, dataset_id).await;
    if !report.failed.is_empty() {
        let failures: Vec<String> = report
            .failed
            .iter()
            .map(|(table, reason)| format!("{table}: {reason}"))
            .collect();
        tracing::warn!(
            tenant_id,
            dataset_id,
            failures = %failures.join("; "),
            "failed to provision some tables for new dataset; the writer's reconciler will retry"
        );
    }
}

/// Drop only the derived table, before removing the registry entry needed
/// to retry a failed cleanup. A disabled index can still exist on disk.
async fn drop_trace_indexes(
    state: &crate::RouterAppState,
    tenant_id: &str,
    dataset: Option<&str>,
) -> anyhow::Result<()> {
    let config = state.config();
    let slug = config.get_tenant_slug(tenant_id);
    // A database ID can shadow a configured slug. The configured owner wins.
    if config.get_tenant_id_by_slug(&slug) != tenant_id {
        return Ok(());
    }
    let manager = crate::catalog_manager(state).await?;
    let datasets = match dataset {
        Some(name) => vec![name.to_owned()],
        None => {
            let Some(tenant) = manager.resolve_tenant_by_slug(&slug).await? else {
                return Ok(());
            };
            tenant.datasets.into_iter().map(|d| d.id).collect()
        }
    };
    let catalog = manager.catalog();
    for name in datasets {
        let dataset_slug = config.get_dataset_slug(tenant_id, &name);
        if config.get_dataset_id_by_slug(tenant_id, &dataset_slug) != name {
            continue;
        }
        let id =
            manager.build_table_identifier(tenant_id, &name, common::iceberg::trace_index::TABLE);
        if catalog.tabular_exists(&id).await? {
            catalog.drop_table(&id).await?;
        }
    }
    Ok(())
}

/// The names of the tables actually registered for a tenant/dataset
/// namespace, read straight from the Iceberg catalog.
///
/// Test-only: shared by the `management` and `admin` dataset-provisioning
/// tests so both assert against the same query rather than each
/// reimplementing it.
#[cfg(test)]
pub(crate) async fn tabular_names_in(
    manager: &common::CatalogManager,
    tenant_id: &str,
    dataset_id: &str,
) -> Vec<String> {
    let namespace = manager
        .build_namespace(tenant_id, dataset_id)
        .expect("valid tenant/dataset namespace");
    manager
        .catalog()
        .list_tabulars(&namespace)
        .await
        .expect("catalog must list tabulars")
        .iter()
        .map(|identifier| identifier.name().to_string())
        .collect()
}
