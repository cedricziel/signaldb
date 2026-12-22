//! Dataset-scoped entity history. Store one projection per signal so a read
//! grant or retention cutoff on one source never exposes another's data.

use crate::catalog::Catalog;
use crate::schema::resource_identity::resource_identity;
use crate::schema_registry::SchemaResolver;
use schema_model::EntityDef;
use serde_json::{Map, Value};
use sqlx::Row;
use std::collections::BTreeMap;
use tracing::Instrument;

#[derive(Clone, Debug, PartialEq, serde::Serialize, utoipa::ToSchema)]
pub struct Observation {
    pub entity_type: String,
    pub identity: Value,
    pub descriptive: Value,
    pub resource_identity: String,
    /// Inclusive event times in Unix microseconds, as stored by Iceberg.
    pub first_seen: i64,
    pub last_seen: i64,
}

impl Observation {
    fn extract(
        def: &EntityDef,
        attrs: &Map<String, Value>,
        digest: &str,
        first_seen: i64,
        last_seen: i64,
    ) -> Option<Self> {
        if def.identifying.is_empty() {
            return None;
        }
        let mut identity = Map::new();
        for attr in &def.identifying {
            let value = attrs.get(&attr.key)?;
            if value.is_null() || value.as_str().is_some_and(str::is_empty) {
                return None;
            }
            identity.insert(attr.key.clone(), value.clone());
        }
        let descriptive = def
            .descriptive
            .iter()
            .filter_map(|attr| attrs.get(&attr.key).map(|v| (attr.key.clone(), v.clone())))
            .collect();
        Some(Self {
            entity_type: def.name.clone(),
            identity: Value::Object(identity),
            descriptive: Value::Object(descriptive),
            resource_identity: digest.to_owned(),
            first_seen,
            last_seen,
        })
    }

    fn key(&self) -> String {
        resource_identity(&Map::from_iter([(
            self.entity_type.clone(),
            self.identity.clone(),
        )]))
    }
}

/// Reduce a commit group by full resource digest before resolving entity
/// definitions. A resource may describe several independent entities.
#[derive(Default)]
pub struct Resources(BTreeMap<String, (Map<String, Value>, i64, i64)>);

impl Resources {
    pub fn observe(&mut self, digest: &str, attrs: &Map<String, Value>, time: i64) {
        if let Some((_, first, last)) = self.0.get_mut(digest) {
            *first = (*first).min(time);
            *last = (*last).max(time);
        } else {
            self.0
                .insert(digest.to_owned(), (attrs.clone(), time, time));
        }
    }

    pub async fn resolve(
        self,
        catalog: &Catalog,
        tenant: &str,
    ) -> Result<Vec<Observation>, crate::schema_registry::StoreError> {
        if self.0.is_empty() {
            return Ok(vec![]);
        }
        let defs = SchemaResolver::new(catalog.clone())
            .entity_definitions(tenant)
            .await?;
        let mut rows = BTreeMap::<String, Observation>::new();
        for (digest, (attrs, first, last)) in self.0 {
            for def in defs.values() {
                if let Some(row) = Observation::extract(def, &attrs, &digest, first, last) {
                    let current = rows.entry(row.key()).or_insert_with(|| row.clone());
                    let earliest = current.first_seen.min(first);
                    if (last, &digest) > (current.last_seen, &current.resource_identity) {
                        *current = row;
                    }
                    current.first_seen = earliest;
                }
            }
        }
        Ok(rows.into_values().collect())
    }
}

const CREATE: &str = "CREATE TABLE IF NOT EXISTS entity_instances (
    tenant_id TEXT NOT NULL, dataset_id TEXT NOT NULL, source TEXT NOT NULL,
    entity_type TEXT NOT NULL, tuple_id TEXT NOT NULL, identity_json TEXT NOT NULL,
    descriptive_json TEXT NOT NULL, resource_identity TEXT NOT NULL,
    first_seen BIGINT NOT NULL, last_seen BIGINT NOT NULL,
    PRIMARY KEY (tenant_id,dataset_id,source,entity_type,tuple_id)
)";
const EXPIRY_INDEX: &str = "CREATE INDEX IF NOT EXISTS entity_expiry ON entity_instances (tenant_id,dataset_id,source,last_seen)";

// The digest breaks ties between different resources with identical event
// times. Arrival order (including WAL replay) cannot change the winner.
const INSERT: &str = "INSERT INTO entity_instances
    (tenant_id,dataset_id,source,entity_type,tuple_id,identity_json,descriptive_json,resource_identity,first_seen,last_seen)
    ";
const MERGE: &str = " ON CONFLICT (tenant_id,dataset_id,source,entity_type,tuple_id) DO UPDATE SET
    first_seen = CASE WHEN excluded.first_seen < entity_instances.first_seen THEN excluded.first_seen ELSE entity_instances.first_seen END,
    last_seen = CASE WHEN excluded.last_seen > entity_instances.last_seen THEN excluded.last_seen ELSE entity_instances.last_seen END,
    (descriptive_json,resource_identity) = (
        CASE WHEN (excluded.last_seen,excluded.resource_identity) > (entity_instances.last_seen,entity_instances.resource_identity)
             THEN excluded.descriptive_json ELSE entity_instances.descriptive_json END,
        CASE WHEN (excluded.last_seen,excluded.resource_identity) > (entity_instances.last_seen,entity_instances.resource_identity)
             THEN excluded.resource_identity ELSE entity_instances.resource_identity END
    )";
const DELETE: &str = "DELETE FROM entity_instances WHERE tenant_id=$1 AND dataset_id=$2 AND source=$3 AND last_seen < $4";

macro_rules! with_pool {
    ($catalog:expr, $pool:ident, $body:block) => {
        match $catalog {
            Catalog::Sqlite($pool) => $body,
            Catalog::Postgres($pool) => $body,
        }
    };
}

impl Catalog {
    pub(crate) async fn init_entities(&self) -> Result<(), sqlx::Error> {
        with_pool!(self, pool, {
            sqlx::query(CREATE).execute(pool).await?;
            sqlx::query(EXPIRY_INDEX).execute(pool).await?;
            Ok(())
        })
    }

    /// Persist the distinct instances from a single Resources::resolve call.
    pub async fn record_entities(
        &self,
        tenant: &str,
        dataset: &str,
        source: &str,
        rows: &[Observation],
    ) -> Result<(), sqlx::Error> {
        if rows.is_empty() {
            return Ok(());
        }
        async {
            with_pool!(self, pool, {
                let mut tx = pool.begin().await?;
                // Ten binds per row. Stay below even SQLite's older 999
                // parameter limit while amortizing PostgreSQL round trips.
                for chunk in rows.chunks(90) {
                    let mut query = sqlx::QueryBuilder::new(INSERT);
                    query.push_values(chunk, |mut binds, row| {
                        binds
                            .push_bind(tenant)
                            .push_bind(dataset)
                            .push_bind(source)
                            .push_bind(&row.entity_type)
                            .push_bind(row.key())
                            .push_bind(row.identity.to_string())
                            .push_bind(row.descriptive.to_string())
                            .push_bind(&row.resource_identity)
                            .push_bind(row.first_seen)
                            .push_bind(row.last_seen);
                    });
                    query.push(MERGE).build().execute(&mut *tx).await?;
                }
                tx.commit().await
            })
        }
        .instrument(self.db_span("INSERT"))
        .await
    }

    pub async fn list_entities(
        &self,
        tenant: &str,
        dataset: &str,
        source: &str,
        entity_type: Option<&str>,
        limit: i64,
    ) -> Result<Vec<Observation>, sqlx::Error> {
        const LIST: &str = "SELECT entity_type,identity_json,descriptive_json,resource_identity,first_seen,last_seen
            FROM entity_instances WHERE tenant_id=$1 AND dataset_id=$2 AND source=$3
            AND (CAST($4 AS TEXT) IS NULL OR entity_type=$4)
            ORDER BY entity_type,tuple_id LIMIT $5";
        async {
            with_pool!(self, pool, {
                sqlx::query(LIST)
                    .bind(tenant)
                    .bind(dataset)
                    .bind(source)
                    .bind(entity_type)
                    .bind(limit.max(0))
                    .fetch_all(pool)
                    .await?
                    .into_iter()
                    .map(|row| {
                        let json = |name: &str| {
                            serde_json::from_str::<Value>(row.try_get(name)?)
                                .map_err(|e| sqlx::Error::Decode(Box::new(e)))
                        };
                        Ok(Observation {
                            entity_type: row.try_get("entity_type")?,
                            identity: json("identity_json")?,
                            descriptive: json("descriptive_json")?,
                            resource_identity: row.try_get("resource_identity")?,
                            first_seen: row.try_get("first_seen")?,
                            last_seen: row.try_get("last_seen")?,
                        })
                    })
                    .collect()
            })
        }
        .instrument(self.db_span("SELECT"))
        .await
    }

    pub async fn expire_entities(
        &self,
        tenant: &str,
        dataset: &str,
        source: &str,
        before: i64,
    ) -> Result<u64, sqlx::Error> {
        async {
            with_pool!(self, pool, {
                Ok(sqlx::query(DELETE)
                    .bind(tenant)
                    .bind(dataset)
                    .bind(source)
                    .bind(before)
                    .execute(pool)
                    .await?
                    .rows_affected())
            })
        }
        .instrument(self.db_span("DELETE"))
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn materializes_distinct_resources_into_one_history_per_tuple() {
        let catalog = Catalog::new_in_memory().await.unwrap();
        let mut batch = Resources::default();
        for (time, version) in [(7, "v1"), (10, "v2"), (3, "v1")] {
            let resource =
                json!({"service.name":"checkout","service.version":version,"process.pid":42});
            let attrs = resource.as_object().unwrap();
            batch.observe(&resource_identity(attrs), attrs, time);
        }
        let rows = batch.resolve(&catalog, "tenant").await.unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].entity_type, "service");
        assert_eq!((rows[0].first_seen, rows[0].last_seen), (3, 10));
        assert_eq!(rows[0].descriptive, json!({"service.version":"v2"}));
    }

    async fn process(catalog: &Catalog) -> EntityDef {
        SchemaResolver::new(catalog.clone())
            .resolve_entity("tenant", "process")
            .await
            .unwrap()
            .hits
            .into_iter()
            .next()
            .unwrap()
            .def
    }

    #[tokio::test]
    async fn only_complete_typed_tuples_identify_processes() {
        let catalog = Catalog::new_in_memory().await.unwrap();
        let def = process(&catalog).await;
        for attrs in [
            json!({"process.pid":42}),
            json!({"process.creation.time":"a"}),
            json!({"process.pid":42,"process.creation.time":null}),
        ] {
            assert!(
                Observation::extract(
                    &def,
                    attrs.as_object().unwrap(),
                    &resource_identity(attrs.as_object().unwrap()),
                    1,
                    1
                )
                .is_none()
            );
        }
        let extract = |pid: Value, time: &str, title: &str| {
            let attrs = json!({"process.pid":pid,"process.creation.time":time,"process.title":title,"unrelated":true});
            Observation::extract(
                &def,
                attrs.as_object().unwrap(),
                &resource_identity(attrs.as_object().unwrap()),
                1,
                1,
            )
            .unwrap()
        };
        let row = extract(json!(42), "a", "old");
        assert_eq!(row.descriptive, json!({"process.title":"old"}));
        assert_ne!(row.key(), extract(json!("42"), "a", "old").key());
        assert_ne!(row.key(), extract(json!(42), "b", "old").key());
        let updated = extract(json!(42), "a", "new");
        assert_eq!(row.key(), updated.key());
        assert_ne!(row.resource_identity, updated.resource_identity);
    }

    #[tokio::test]
    async fn deleting_a_dataset_or_tenant_clears_only_its_history() {
        let catalog = Catalog::new_in_memory().await.unwrap();
        catalog
            .upsert_tenant("t", "tenant", None, "database")
            .await
            .unwrap();
        let dataset = catalog.create_dataset("t", "dataset").await.unwrap();
        let mut batch = Resources::default();
        let attrs = json!({"service.name":"checkout"});
        batch.observe("digest", attrs.as_object().unwrap(), 10);
        let rows = batch.resolve(&catalog, "t").await.unwrap();
        for d in [dataset.as_str(), "default"] {
            catalog
                .record_entities("t", d, "logs", &rows)
                .await
                .unwrap();
        }
        assert!(
            !catalog
                .delete_dataset_for_tenant("other", &dataset)
                .await
                .unwrap()
        );
        assert_eq!(
            catalog
                .list_entities("t", &dataset, "logs", None, 1)
                .await
                .unwrap(),
            rows
        );
        assert!(
            catalog
                .delete_dataset_for_tenant("t", &dataset)
                .await
                .unwrap()
        );
        assert!(
            catalog
                .list_entities("t", &dataset, "logs", None, 1)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            catalog
                .list_entities("t", "default", "logs", None, 1)
                .await
                .unwrap(),
            rows
        );
        assert!(catalog.delete_tenant("t").await.unwrap());
        assert!(
            catalog
                .list_entities("t", "default", "logs", None, 1)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn multi_chunk_upserts_keep_distinct_tuples_and_limit_reads() {
        let catalog = Catalog::new_in_memory().await.unwrap();
        let mut batch = Resources::default();
        for n in 0..100 {
            let attrs = json!({"service.name":format!("service-{n}")});
            let attrs = attrs.as_object().unwrap();
            batch.observe(&resource_identity(attrs), attrs, 10);
        }
        let rows = batch.resolve(&catalog, "t").await.unwrap();
        for _ in 0..2 {
            catalog
                .record_entities("t", "d", "logs", &rows)
                .await
                .unwrap();
        }
        assert_eq!(
            catalog
                .list_entities("t", "d", "logs", Some("service"), 101)
                .await
                .unwrap()
                .len(),
            100
        );
        assert_eq!(
            catalog
                .list_entities("t", "d", "logs", None, 5)
                .await
                .unwrap()
                .len(),
            5
        );
    }

    #[tokio::test]
    async fn equal_time_resources_have_the_same_winner_in_either_order() {
        let catalog = Catalog::new_in_memory().await.unwrap();
        for (dataset, versions) in [("forward", ["a", "b"]), ("reverse", ["b", "a"])] {
            for version in versions {
                let mut batch = Resources::default();
                let attrs = json!({"service.name":"checkout","service.version":version});
                let attrs = attrs.as_object().unwrap();
                batch.observe(&resource_identity(attrs), attrs, 10);
                let rows = batch.resolve(&catalog, "t").await.unwrap();
                catalog
                    .record_entities("t", dataset, "logs", &rows)
                    .await
                    .unwrap();
            }
        }
        let forward = catalog
            .list_entities("t", "forward", "logs", None, 2)
            .await
            .unwrap();
        assert_eq!(forward.len(), 1);
        assert_eq!(
            forward,
            catalog
                .list_entities("t", "reverse", "logs", None, 2)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn replay_late_arrivals_and_retention_are_source_and_dataset_scoped() {
        let catalog = Catalog::new_in_memory().await.unwrap();
        let def = process(&catalog).await;
        for (tenant, dataset, source, time) in [
            ("t", "d", "logs", 20),
            ("t", "d", "logs", 20),
            ("t", "d", "logs", 10),
            ("t", "d", "traces", 11),
            ("other", "d", "logs", 12),
            ("t", "other", "logs", 13),
        ] {
            let attrs = json!({"process.pid":1,"process.creation.time":"a","process.title":time.to_string()});
            let row = Observation::extract(
                &def,
                attrs.as_object().unwrap(),
                &resource_identity(attrs.as_object().unwrap()),
                time,
                time,
            )
            .unwrap();
            catalog
                .record_entities(tenant, dataset, source, &[row])
                .await
                .unwrap();
        }
        let rows = catalog
            .list_entities("t", "d", "logs", Some("process"), 10)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].first_seen, rows[0].last_seen), (10, 20));
        assert_eq!(rows[0].descriptive, json!({"process.title":"20"}));
        assert!(
            catalog
                .list_entities("t", "d", "logs", Some("service"), 10)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            catalog.expire_entities("t", "d", "logs", 20).await.unwrap(),
            0
        );
        assert_eq!(
            catalog.expire_entities("t", "d", "logs", 21).await.unwrap(),
            1
        );
        for (tenant, dataset, source) in [
            ("t", "d", "traces"),
            ("other", "d", "logs"),
            ("t", "other", "logs"),
        ] {
            assert_eq!(
                catalog
                    .list_entities(tenant, dataset, source, None, 1)
                    .await
                    .unwrap()
                    .len(),
                1
            );
        }
    }
}
