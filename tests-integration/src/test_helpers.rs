use anyhow::Result;
use common::testing::start_container_with_retry;
use object_store::signer::Signer;
use testcontainers_modules::minio::MinIO;
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::ContainerAsync;
use testcontainers_modules::testcontainers::ImageExt;
use url::Url;

pub struct MinioTestContext {
    pub container: ContainerAsync<MinIO>,
    pub dsn: Url,
}

impl MinioTestContext {
    pub async fn new() -> Result<Self> {
        // Start MinIO container
        let container = start_container_with_retry(MinIO::default).await;

        // Get connection details
        let host_port = container.get_host_port_ipv4(9000).await?;

        let host = container.get_host().await?;
        let dsn = Url::parse(&format!(
            "s3://minioadmin:minioadmin@{host}:{host_port}/signaldb-test"
        ))?;
        // Sign a bucket-level PUT. The distroless MinIO image has neither sh nor mc.
        let store = common::storage::create_s3_builder_from_dsn(&dsn)?.build()?;
        let url = store
            .signed_url(
                reqwest::Method::PUT,
                &object_store::path::Path::default(),
                std::time::Duration::from_secs(60),
            )
            .await?;
        reqwest::Client::new()
            .put(url)
            .header(reqwest::header::CONTENT_LENGTH, 0)
            .timeout(std::time::Duration::from_secs(30))
            .send()
            .await?
            .error_for_status()?;
        Ok(Self { container, dsn })
    }
}

pub(crate) fn selected_backends() -> Result<(bool, bool)> {
    match std::env::var("SIGNALDB_TEST_BACKEND").as_deref() {
        Err(std::env::VarError::NotPresent) | Ok("local") => Ok((false, false)),
        Ok("postgres") => Ok((true, false)),
        Ok("minio") => Ok((false, true)),
        Ok("both") => Ok((true, true)),
        _ => anyhow::bail!("SIGNALDB_TEST_BACKEND must be local, postgres, minio or both"),
    }
}

/// Each test owns its containers, even when run concurrently in one binary.
pub struct TestBackends {
    pub minio: Option<MinioTestContext>,
    pub postgres: Option<ContainerAsync<Postgres>>,
    pub storage_dsn: String,
    pub catalog_dsn: String,
}

impl TestBackends {
    pub async fn new(local: Option<&tempfile::TempDir>) -> Result<Self> {
        let (mut storage_dsn, mut catalog_dsn) = match local {
            Some(dir) => (
                format!("file://{}", dir.path().join("storage").display()),
                format!("sqlite://{}", dir.path().join("catalog.db").display()),
            ),
            None => (
                "memory://".into(),
                format!(
                    "sqlite:file:{}?mode=memory&cache=shared",
                    uuid::Uuid::new_v4()
                ),
            ),
        };
        let mut minio = None;
        let mut postgres = None;
        let (use_postgres, use_minio) = selected_backends()?;
        if use_minio {
            let ctx = MinioTestContext::new().await?;
            storage_dsn = ctx.dsn.to_string();
            minio = Some(ctx);
        }
        if use_postgres {
            let tag =
                std::env::var("SIGNALDB_TEST_POSTGRES_VERSION").unwrap_or_else(|_| "16".into());
            let container =
                start_container_with_retry(|| Postgres::default().with_tag(tag.clone())).await;
            let host = container.get_host().await?;
            let port = container.get_host_port_ipv4(5432).await?;
            catalog_dsn = format!("postgres://postgres:postgres@{host}:{port}/postgres");
            common::testing::connect_catalog_with_retry(&catalog_dsn).await;
            postgres = Some(container);
        }
        Ok(Self {
            minio,
            postgres,
            storage_dsn,
            catalog_dsn,
        })
    }
}

/// The writer's WAL configuration, derived from the acceptor's.
///
/// Both services lay out a `{tenant}/{dataset}/{signal}` tree under their WAL
/// directory, so they must not share one: pointed at the same base directory,
/// the writer's processor drains the acceptor's entries as well as its own and
/// commits every batch twice. In production they are separated by
/// `WalConfig::wal_dir_for_service` (`{wal_dir}/acceptor` vs `{wal_dir}/writer`);
/// tests build one config and derive the writer's from it the same way.
pub fn writer_wal_config(acceptor_wal: &common::wal::WalConfig) -> common::wal::WalConfig {
    common::wal::WalConfig {
        wal_dir: acceptor_wal.wal_dir.join("writer"),
        ..acceptor_wal.clone()
    }
}
