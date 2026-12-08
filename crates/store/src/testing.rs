//! Disposable Postgres for integration tests (feature `testing`).

use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::runners::AsyncRunner;
use testcontainers_modules::testcontainers::{ContainerAsync, ImageExt};

use crate::{Result, Store, StoreError};

/// A migrated database that lives as long as this value.
pub struct TestDb {
    pub store: Store,
    pub url: String,
    _container: ContainerAsync<Postgres>,
}

impl TestDb {
    pub async fn start() -> Result<Self> {
        let container = Postgres::default()
            .with_tag("17-alpine")
            .start()
            .await
            .map_err(|e| StoreError::Corrupt(format!("start postgres container: {e}")))?;
        let host = container
            .get_host()
            .await
            .map_err(|e| StoreError::Corrupt(format!("container host: {e}")))?;
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .map_err(|e| StoreError::Corrupt(format!("container port: {e}")))?;
        let url = format!("postgres://postgres:postgres@{host}:{port}/postgres");
        let store = Store::connect(&url, 5).await?;
        store.migrate().await?;
        Ok(Self {
            store,
            url,
            _container: container,
        })
    }
}
