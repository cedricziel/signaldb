//! Services starting together against an empty PostgreSQL database must all
//! come up (#2501). `CREATE TABLE IF NOT EXISTS` alone does not guarantee
//! that: two sessions can both miss the table, and the loser fails on a
//! system catalog's unique index.

use std::future::Future;
use std::sync::Arc;

use common::catalog::Catalog;
use common::iceberg::create_sql_catalog;
use common::testing::{docker_available, start_container_with_retry};
use iceberg_rust::catalog::namespace::Namespace;
use sqlx::{Connection, Executor, PgConnection};
use testcontainers_modules::postgres::Postgres;
use tokio::sync::Barrier;

const ROUNDS: usize = 20;
const STARTERS: usize = 6;

/// Runs `start` from `STARTERS` tasks at once, against a fresh database per
/// round, and asserts that every one succeeds.
async fn assert_concurrent_starts_succeed<F, Fut>(start: F)
where
    F: Fn(String, usize) -> Fut,
    Fut: Future<Output = Result<(), String>> + Send + 'static,
{
    if !docker_available().await {
        return;
    }
    let container = start_container_with_retry(Postgres::default).await;
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    let server = format!("postgres://postgres:postgres@{host}:{port}");

    let mut admin = PgConnection::connect(&format!("{server}/postgres"))
        .await
        .expect("connect to the maintenance database");
    let mut failures = Vec::new();
    for round in 0..ROUNDS {
        let database = format!("start_{round}");
        admin
            .execute(sqlx::AssertSqlSafe(format!("CREATE DATABASE {database}")))
            .await
            .expect("create an empty database");

        let barrier = Arc::new(Barrier::new(STARTERS));
        let starters: Vec<_> = (0..STARTERS)
            .map(|starter| {
                let barrier = barrier.clone();
                let start = start(format!("{server}/{database}"), starter);
                tokio::spawn(async move {
                    barrier.wait().await;
                    start.await
                })
            })
            .collect();
        for starter in starters {
            if let Err(error) = starter.await.expect("starter must not panic") {
                failures.push(format!("round {round}: {error}"));
            }
        }
    }

    assert!(
        failures.is_empty(),
        "{} of {} starts failed: {failures:#?}",
        failures.len(),
        ROUNDS * STARTERS
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn service_catalogs_start_concurrently_on_an_empty_postgres_database() {
    assert_concurrent_starts_succeed(|dsn, _| async move {
        Catalog::new(&dsn)
            .await
            .map(drop)
            .map_err(|e| e.to_string())
    })
    .await;
}

/// The Iceberg pool connects lazily, so its tables appear on first use, not
/// when the catalog is created. Nothing here locks: the pool reconnecting
/// after a lost race is what makes every start succeed.
#[tokio::test(flavor = "multi_thread")]
async fn iceberg_catalogs_start_concurrently_on_an_empty_postgres_database() {
    assert_concurrent_starts_succeed(|dsn, starter| async move {
        let catalog = create_sql_catalog(&dsn, "signaldb")
            .await
            .map_err(|e| e.to_string())?;
        let namespace = Namespace::try_new(&[format!("ns_{starter}")]).expect("valid namespace");
        catalog
            .create_namespace(&namespace, None)
            .await
            .map(drop)
            .map_err(|e| e.to_string())
    })
    .await;
}
