//! # Iceberg schema evolution helpers
//!
//! Production schema-evolution path for attribute auto-promotion (epic
//! #737, #734): adding materialized `label_<key>` columns to an existing
//! table through the catalog's metadata commit path — `AddSchema` +
//! `SetCurrentSchema` via [`Catalog::update_table`] — without touching any
//! data files. Old files null-fill the new columns on read; the
//! rewrite-coupled promotion backfills them at the next compaction.
//!
//! Requires iceberg-rust rev >= 96f28c18: earlier revisions resolved
//! `current_schema` through the current snapshot's pinned schema id, so
//! the flip never took effect (JanKaul/iceberg-rust#378).

use anyhow::{Context, Result};
use iceberg_rust::catalog::Catalog;
use iceberg_rust::catalog::commit::{CommitTable, TableUpdate};
use iceberg_rust::catalog::identifier::Identifier;
use iceberg_rust::catalog::tabular::Tabular;
use iceberg_rust::spec::schema::Schema;
use iceberg_rust::spec::types::{PrimitiveType, StructField, StructType, Type};
use iceberg_rust::table::Table;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::attrs::promotion::completeness_column;
use crate::schema::logical::AttributeLevel;
use crate::schema::schema_parser::{
    ResolvedField, SchemaDefinitions, TableSchemaDefinition, version_chain,
};
use crate::schema::type_authority::CanonicalType;
use crate::schema::{materialized_column_name, promoted_attr_column};

/// The `doc` prefix [`label_doc`] stamps on every materialized label
/// column, recording the attribute key it was created for. Authoritative
/// over the column *name*: two keys can sanitize to the same
/// [`materialized_column_name`] candidate (#814), but never to the same
/// recorded origin key.
const LABEL_DOC_PREFIX: &str = "Materialized attribute label '";

/// Formats the field `doc` recording `key` as a materialized label
/// column's authoritative origin key. [`add_label_columns`] stamps every
/// new label column's `doc` with this; [`origin_key_of`] inverts it.
pub fn label_doc(key: &str) -> String {
    format!("{LABEL_DOC_PREFIX}{key}'")
}

/// Extracts the origin key from a materialized label column's field
/// `doc`. Returns `None` for a base column (no doc, or a doc not in this
/// format).
pub fn origin_key_of(doc: Option<&str>) -> Option<&str> {
    doc?.strip_prefix(LABEL_DOC_PREFIX)?.strip_suffix('\'')
}

/// The column already materializing `key` in `schema`, found by its
/// recorded origin-key `doc` -- immune to a sanitization collision with a
/// different key (#814), and stable across calls because it is looked up
/// from the schema already committed, never recomputed from scratch.
pub fn column_for_key<'a>(schema: &'a Schema, key: &str) -> Option<&'a str> {
    schema
        .fields()
        .iter()
        .find(|f| origin_key_of(f.doc.as_deref()) == Some(key))
        .map(|f| f.name.as_str())
}

/// Resolves the physical column each of `keys` should use against
/// `current`: a key that already has a column (found via
/// [`column_for_key`]) keeps it; a brand-new key gets
/// [`materialized_column_name`], or the next free deterministic suffix
/// (`_2`, `_3`, ...) when that candidate is already taken by a *different*
/// key or a base column. Two keys that sanitize identically therefore
/// always resolve to distinct columns (#814), whether passed in the same
/// call or resolved across separate calls on the same table (the second
/// call's `current` already carries the first key's column and `doc`). A
/// key repeated within one call resolves once, to its first assignment.
pub fn resolve_label_columns(current: &Schema, keys: &[String]) -> Vec<(String, String)> {
    let mut taken: HashSet<String> = current.fields().iter().map(|f| f.name.clone()).collect();
    let mut resolved: Vec<(String, String)> = Vec::new();

    for key in keys {
        if resolved.iter().any(|(k, _)| k == key) {
            continue;
        }
        if let Some(column) = column_for_key(current, key) {
            resolved.push((key.clone(), column.to_string()));
            continue;
        }
        let base = materialized_column_name(key);
        let mut candidate = base.clone();
        let mut suffix = 2;
        while taken.contains(&candidate) {
            candidate = format!("{base}_{suffix}");
            suffix += 1;
        }
        taken.insert(candidate.clone());
        resolved.push((key.clone(), candidate));
    }

    resolved
}

/// [`resolve_label_columns`], but with `keys` sorted into a canonical order
/// (by key string) first, so two callers resolving the same *set* of keys
/// against schemas that don't yet carry any of them -- a brand-new table
/// being built, or no live schema to consult at all -- agree on the same
/// columns regardless of the order that set happens to be iterated in
/// (config file order, `Vec` construction order, ...).
///
/// This is what makes reordering `[schema.materialized_labels]` -- a no-op
/// edit under any reasonable reading of that config surface -- unable to
/// silently reassign an already-colliding key to a different physical
/// column (#1448). It does not protect a *set* change: a newly added or
/// removed key can still shift assignments among the keys it collides
/// with. Guarding against that needs the table's actual committed schema,
/// which [`resolve_label_columns`] consults directly (via each column's
/// origin-key `doc`) when a caller already holds one -- prefer calling it
/// directly over this canonical variant whenever a live schema is
/// available.
pub fn resolve_label_columns_canonical(current: &Schema, keys: &[String]) -> Vec<(String, String)> {
    let mut sorted = keys.to_vec();
    sorted.sort();
    resolve_label_columns(current, &sorted)
}

/// [`resolve_label_columns_canonical`] against an empty schema, for a
/// caller with no table to consult at all: the writer's Flight ingest hot
/// path resolves and materializes label columns before a batch is even
/// written to WAL, deliberately decoupled from any catalog round trip (see
/// `flight_iceberg.rs`'s module doc) -- so table creation
/// (`ResolvedSchema::build_iceberg_schema`) and this hot path are the two
/// canonical-resolution callers that agree with each other as long as the
/// configured key *set* hasn't changed since the table was created; an
/// existing table gains a genuinely new key's column only through
/// [`add_label_columns`], which resolves against that table's real schema.
pub fn resolve_label_columns_fresh(keys: &[String]) -> Vec<(String, String)> {
    let empty = Schema::from_struct_type(StructType::new(Vec::new()), 0, None);
    resolve_label_columns_canonical(&empty, keys)
}

/// The highest field id used anywhere in the schema tree: top-level
/// fields plus nested struct fields, list element ids, and map key/value
/// ids. New columns must continue from this id — nested ids are allocated
/// after the top-level ones (see `schema_parser`), so the top-level
/// maximum alone would collide with a map column's key/value ids.
fn max_field_id(schema: &Schema) -> i32 {
    fn walk(field_type: &Type, max: &mut i32) {
        match field_type {
            Type::Primitive(_) => {}
            Type::Struct(fields) => {
                for field in fields.iter() {
                    *max = (*max).max(field.id);
                    walk(&field.field_type, max);
                }
            }
            Type::List(list) => {
                *max = (*max).max(list.element_id);
                walk(&list.element, max);
            }
            Type::Map(map) => {
                *max = (*max).max(map.key_id).max(map.value_id);
                walk(&map.key, max);
                walk(&map.value, max);
            }
        }
    }
    let mut max = 0;
    for field in schema.fields().iter() {
        max = max.max(field.id);
        walk(&field.field_type, &mut max);
    }
    max
}

/// The schema id for a newly-added schema version: one past the highest id
/// already known to `metadata` (falling back to `current`'s id for a table
/// with only its original schema). Shared by [`add_label_columns`],
/// [`remove_label_columns`], and [`apply_schema_migration`], which each
/// commit their change as a new schema version via `AddSchema` +
/// `SetCurrentSchema`.
fn next_schema_id(
    metadata: &iceberg_rust::spec::table_metadata::TableMetadata,
    current: &Schema,
) -> i32 {
    metadata
        .schemas
        .keys()
        .max()
        .copied()
        .unwrap_or(*current.schema_id())
        + 1
}

/// Reload `identifier` and resolve its current schema, for the post-commit
/// verification every schema-change function below performs. `what` names
/// the change in the error context (e.g. "evolution", "demotion",
/// "migration").
async fn reload_current_schema(
    catalog: &Arc<dyn Catalog>,
    identifier: &Identifier,
    what: &str,
) -> Result<Schema> {
    let reloaded = load_table(catalog, identifier)
        .await
        .with_context(|| format!("Failed to reload table for post-{what} verification"))?;
    let schema = reloaded.current_schema().map_err(|e| {
        anyhow::anyhow!("Failed to resolve current schema after {what} of {identifier}: {e}")
    })?;
    Ok(schema.clone())
}

/// Shared commit + post-commit verification for [`add_label_columns`] and
/// [`remove_label_columns`]: commits `evolved` as the new current schema
/// (`AddSchema` + `SetCurrentSchema`, `last_column_id` forwarded as-is --
/// `None` for a removal, so dropped ids are never reused), then reloads and
/// confirms `must_be_present` all landed and `must_be_absent` all
/// disappeared. `what` names the change for the commit/verification error
/// context (e.g. "evolution", "demotion").
async fn commit_and_verify_schema(
    catalog: Arc<dyn Catalog>,
    identifier: &Identifier,
    evolved: Schema,
    last_column_id: Option<i32>,
    what: &str,
    must_be_present: &[String],
    must_be_absent: &[String],
) -> Result<Schema> {
    let new_schema_id = *evolved.schema_id();
    use iceberg_rust::spec::table_metadata::WRITE_METADATA_METRICS_COLUMN_PREFIX as METRICS;
    use iceberg_rust::spec::table_metadata::WRITE_PARQUET_BLOOM_FILTER_ENABLED_COLUMN_PREFIX as BLOOM;
    let mut properties = HashMap::new();
    for (_, _, name, canonical) in
        promoted_attrs_of(&evolved)
            .into_iter()
            .filter(|(_, _, name, _)| {
                must_be_present.contains(name)
                    || must_be_present.contains(&completeness_column(name))
            })
    {
        properties.insert(format!("{BLOOM}{name}"), "true".to_owned());
        // iceberg-rust 297fd36 only widens numeric and temporal bounds
        // across row groups. Its first-group string/bool bounds can hide
        // later matches. Keep null counts and Parquet statistics.
        if matches!(canonical, CanonicalType::String | CanonicalType::Bool) {
            properties.insert(format!("{METRICS}{name}"), "counts".to_owned());
        }
    }
    let removals: Vec<_> = must_be_absent
        .iter()
        .filter(|name| name.starts_with("attr_"))
        .flat_map(|name| [format!("{BLOOM}{name}"), format!("{METRICS}{name}")])
        .collect();
    let mut updates = vec![
        TableUpdate::AddSchema {
            schema: evolved,
            last_column_id,
        },
        TableUpdate::SetCurrentSchema {
            schema_id: new_schema_id,
        },
    ];
    if !properties.is_empty() {
        updates.push(TableUpdate::SetProperties {
            updates: properties,
        });
    }
    if !removals.is_empty() {
        updates.push(TableUpdate::RemoveProperties { removals });
    }
    catalog
        .clone()
        .update_table(CommitTable {
            identifier: identifier.clone(),
            requirements: vec![],
            updates,
        })
        .await
        .map_err(|e| anyhow::anyhow!("Failed to commit schema {what} for {identifier}: {e}"))?;

    let verified = reload_current_schema(&catalog, identifier, what).await?;
    for column in must_be_present {
        anyhow::ensure!(
            verified.fields().iter().any(|f| &f.name == column),
            "Schema {what} of {identifier} did not take effect: column {column} missing from \
             current schema; a concurrent commit likely won the race"
        );
    }
    for column in must_be_absent {
        anyhow::ensure!(
            !verified.fields().iter().any(|f| &f.name == column),
            "Schema {what} of {identifier} did not take effect: column {column} still present \
             in current schema; a concurrent commit likely won the race"
        );
    }
    Ok(verified)
}

/// Load a table (never a view) from the catalog.
async fn load_table(catalog: &Arc<dyn Catalog>, identifier: &Identifier) -> Result<Table> {
    let tabular = catalog
        .clone()
        .load_tabular(identifier)
        .await
        .map_err(|e| anyhow::anyhow!("Failed to load table {identifier}: {e}"))?;
    match tabular {
        Tabular::Table(table) => Ok(table),
        _ => Err(anyhow::anyhow!("Expected table but got view: {identifier}")),
    }
}

/// Add one optional string `label_<key>` column per attribute key to the
/// table's current schema and make the evolved schema current.
///
/// Idempotent: a key whose column already exists (resolved via
/// [`resolve_label_columns`], keyed off the column's origin-key `doc` --
/// see [`column_for_key`]) is skipped, and when no new columns remain the
/// current schema is returned without a commit. Two keys that sanitize to
/// the same [`materialized_column_name`] candidate (#814) are resolved to
/// distinct columns rather than merged. Field ids continue after the
/// maximum id across the whole existing schema tree (nested map/list ids
/// included), and the new schema id is one past the highest existing
/// schema id.
///
/// The change is committed as `AddSchema` + `SetCurrentSchema` through
/// [`Catalog::update_table`], then the table is reloaded and the evolved
/// schema verified — the SQL catalog's compare-and-swap can silently lose
/// races, so a post-commit verification guards against dropped commits.
///
/// Returns the verified current schema (with the new columns).
pub async fn add_label_columns(
    catalog: Arc<dyn Catalog>,
    identifier: &Identifier,
    keys: &[String],
) -> Result<Schema> {
    let table = load_table(&catalog, identifier).await?;
    let current = table
        .current_schema()
        .map_err(|e| anyhow::anyhow!("Failed to resolve current schema of {identifier}: {e}"))?;

    // Resolve every key to its column: an already-materialized key keeps
    // its existing column (found via its origin-key `doc`), and a new key
    // gets a collision-proof candidate name (#814) -- two keys that
    // sanitize identically never share a column.
    let existing: HashSet<&str> = current.fields().iter().map(|f| f.name.as_str()).collect();
    let new_columns: Vec<(String, String)> = resolve_label_columns(current, keys)
        .into_iter()
        .filter(|(_, column)| !existing.contains(column.as_str()))
        .collect();
    if new_columns.is_empty() {
        return Ok(current.clone());
    }

    // Build the evolved schema: current fields plus one optional string
    // field per new key, ids continuing after the true maximum across the
    // whole schema tree AND the metadata's `last_column_id` — a column
    // dropped by [`remove_label_columns`] no longer appears in the current
    // schema, but its id must never be reused (old data files still map
    // it to the old column's values).
    let metadata = table.metadata();
    let mut fields: Vec<StructField> = current.fields().iter().cloned().collect();
    let mut next_id = max_field_id(current).max(metadata.last_column_id) + 1;
    for (key, column) in &new_columns {
        fields.push(StructField {
            id: next_id,
            name: column.clone(),
            required: false,
            field_type: Type::Primitive(PrimitiveType::String),
            doc: Some(label_doc(key)),
            initial_default: None,
            write_default: None,
        });
        next_id += 1;
    }
    let last_column_id = next_id - 1;

    let new_schema_id = next_schema_id(metadata, current);
    let evolved = Schema::from_struct_type(StructType::new(fields), new_schema_id, None);
    let present: Vec<String> = new_columns.iter().map(|(_, c)| c.clone()).collect();

    let verified = commit_and_verify_schema(
        catalog,
        identifier,
        evolved,
        Some(last_column_id),
        "evolution",
        &present,
        &[],
    )
    .await?;

    tracing::info!(
        table = %identifier,
        schema_id = *verified.schema_id(),
        columns = ?new_columns.iter().map(|(_, c)| c.as_str()).collect::<Vec<_>>(),
        "Added materialized label columns via schema evolution"
    );

    Ok(verified.clone())
}

/// Remove the materialized `label_<key>` columns of the given attribute
/// keys from the table's current schema and make the pruned schema
/// current (the demotion half of #734).
///
/// Idempotent: a key with no column (resolved via [`column_for_key`],
/// keyed off the column's origin-key `doc` -- #814) is skipped, and when
/// nothing remains to drop the current schema is returned without a
/// commit. Only a genuine `label_<key>` column carries an origin-key
/// `doc`, so a base column is unreachable by construction. Field ids of
/// dropped columns are never reused: the metadata's `last_column_id` is
/// left untouched (`AddSchema` with `last_column_id: None`) and
/// [`add_label_columns`] allocates past it.
///
/// The change is committed as `AddSchema` + `SetCurrentSchema` through
/// [`Catalog::update_table`], then the table is reloaded and the pruned
/// schema verified, mirroring [`add_label_columns`]. The attribute values
/// themselves stay in the map-typed attributes column — dropping the
/// label column loses nothing; queries fall back to map matching.
///
/// Returns the verified current schema (without the dropped columns).
pub async fn remove_label_columns(
    catalog: Arc<dyn Catalog>,
    identifier: &Identifier,
    keys: &[String],
) -> Result<Schema> {
    let table = load_table(&catalog, identifier).await?;
    let current = table
        .current_schema()
        .map_err(|e| anyhow::anyhow!("Failed to resolve current schema of {identifier}: {e}"))?;

    // Resolve each key to its actual column via the schema's recorded
    // origin-key `doc` (#814) -- not by recomputing the candidate name,
    // which could point at a different key's column after a collision.
    let mut drop_columns: Vec<String> = Vec::new();
    for key in keys {
        if let Some(column) = column_for_key(current, key)
            && !drop_columns.iter().any(|c| c == column)
        {
            drop_columns.push(column.to_string());
        }
    }
    if drop_columns.is_empty() {
        return Ok(current.clone());
    }

    // Build the pruned schema: current fields minus the dropped columns,
    // ids untouched, new schema id one past the highest existing one.
    let fields: Vec<StructField> = current
        .fields()
        .iter()
        .filter(|f| !drop_columns.contains(&f.name))
        .cloned()
        .collect();
    let metadata = table.metadata();
    let new_schema_id = next_schema_id(metadata, current);
    let pruned = Schema::from_struct_type(StructType::new(fields), new_schema_id, None);

    // Keep `last_column_id` as is: dropped ids must never be handed out
    // again.
    let verified = commit_and_verify_schema(
        catalog,
        identifier,
        pruned,
        None,
        "demotion",
        &[],
        &drop_columns,
    )
    .await?;

    tracing::info!(
        table = %identifier,
        schema_id = *verified.schema_id(),
        columns = ?drop_columns,
        "Removed materialized label columns via schema evolution"
    );

    Ok(verified.clone())
}

/// The `doc` prefix [`promoted_attr_doc`] stamps on every typed promoted
/// attribute column (`otel-native-schema` layer 6), recording the
/// `(level, key)` it was created for. Deliberately distinct from
/// [`LABEL_DOC_PREFIX`] so [`origin_key_of`] never matches a promoted-attr
/// column's doc (and [`promoted_attr_origin`] never matches a label
/// column's), even though both mechanisms can materialize the same key.
const PROMOTED_ATTR_DOC_PREFIX: &str = "Materialized promoted attribute (level=";

/// The origin `doc` of a typed promoted attribute column; inverted by [`promoted_attr_origin`].
pub fn promoted_attr_doc(level: AttributeLevel, key: &str) -> String {
    format!("{PROMOTED_ATTR_DOC_PREFIX}{}, key='{key}')", level.as_str())
}

/// Extracts the `(level, key)` origin from a promoted attribute column's
/// field `doc`. Returns `None` for a base column or a `label_<key>` column
/// (no doc, or a doc not in this format).
pub fn promoted_attr_origin(doc: Option<&str>) -> Option<(AttributeLevel, &str)> {
    let rest = doc?.strip_prefix(PROMOTED_ATTR_DOC_PREFIX)?;
    let rest = rest.strip_suffix(')')?;
    let (level_str, key_part) = rest.split_once(", key='")?;
    let key = key_part.strip_suffix('\'')?;
    let level = AttributeLevel::parse(level_str)?;
    Some((level, key))
}

/// The Iceberg primitive type backing a promoted column of canonical type
/// `canonical` (see `common::schema::type_authority::CanonicalType`).
fn iceberg_primitive_for_canonical(canonical: CanonicalType) -> Type {
    match canonical {
        CanonicalType::String => Type::Primitive(PrimitiveType::String),
        CanonicalType::Int64 => Type::Primitive(PrimitiveType::Long),
        CanonicalType::Float64 => Type::Primitive(PrimitiveType::Double),
        CanonicalType::Bool => Type::Primitive(PrimitiveType::Boolean),
    }
}

/// The inverse of [`iceberg_primitive_for_canonical`]; `None` for a type promotion never uses.
fn canonical_type_of(field_type: &Type) -> Option<CanonicalType> {
    match field_type {
        Type::Primitive(PrimitiveType::String) => Some(CanonicalType::String),
        Type::Primitive(PrimitiveType::Long) => Some(CanonicalType::Int64),
        Type::Primitive(PrimitiveType::Double) => Some(CanonicalType::Float64),
        Type::Primitive(PrimitiveType::Boolean) => Some(CanonicalType::Bool),
        _ => None,
    }
}

/// Every typed promoted attribute column in `schema`, found by its origin doc:
/// `(level, key, column, canonical type)`.
pub fn promoted_attrs_of(schema: &Schema) -> Vec<(AttributeLevel, String, String, CanonicalType)> {
    schema
        .fields()
        .iter()
        .filter_map(|f| {
            let (level, key) = promoted_attr_origin(f.doc.as_deref())?;
            let canonical = canonical_type_of(&f.field_type)?;
            Some((level, key.to_string(), f.name.clone(), canonical))
        })
        .collect()
}

/// Add one optional typed `attr_<level>_<key>` column per `(level, key,
/// canonical type)` entry to the table's current schema and make the
/// evolved schema current -- the promotion half of `otel-native-schema`
/// layer 6 (D4/D5), mirroring [`add_label_columns`] but keyed by `(level,
/// key)` rather than by key alone, and typed per [`CanonicalType`] rather
/// than always `String`.
///
/// Also adds missing completeness flags for previously promoted columns.
/// Existing files read these flags as null until rewritten.
///
/// Idempotent: an entry whose column already exists with the exact same
/// origin doc (found via [`promoted_attr_origin`]) is skipped, and when no
/// new columns remain the current schema is returned without a commit. An
/// entry whose target name is already taken by a field with a *different*
/// origin doc (or no doc at all) is a collision this function refuses to
/// touch -- it is skipped with a `tracing::warn!` rather than retyped or
/// renamed, since some other mechanism owns that field. Field ids continue
/// after the maximum id across the whole existing schema tree, and the new
/// schema id is one past the highest existing schema id, exactly as
/// [`add_label_columns`].
///
/// Returns the verified current schema (with the new columns).
pub async fn add_promoted_attr_columns(
    catalog: Arc<dyn Catalog>,
    identifier: &Identifier,
    attrs: &[(AttributeLevel, String, CanonicalType)],
) -> Result<Schema> {
    let table = load_table(&catalog, identifier).await?;
    let current = table
        .current_schema()
        .map_err(|e| anyhow::anyhow!("Failed to resolve current schema of {identifier}: {e}"))?;

    let existing_by_name: HashMap<&str, &StructField> = current
        .fields()
        .iter()
        .map(|f| (f.name.as_str(), f))
        .collect();

    let mut new_columns: Vec<(AttributeLevel, String, String, CanonicalType)> = Vec::new();
    for (level, key, canonical) in attrs {
        let column = promoted_attr_column(*level, key);
        let doc = promoted_attr_doc(*level, key);
        match existing_by_name.get(column.as_str()) {
            Some(field) if field.doc.as_deref() == Some(doc.as_str()) => {}
            Some(field) => {
                tracing::warn!(
                    table = %identifier,
                    column = %column,
                    level = level.as_str(),
                    key = %key,
                    existing_doc = ?field.doc,
                    "Skipping promoted attribute column: name already taken by a field of a \
                     different origin"
                );
            }
            None if new_columns.iter().any(|(_, _, c, _)| c == &column) => {}
            None => new_columns.push((*level, key.clone(), column, *canonical)),
        }
    }
    let metadata = table.metadata();
    let mut fields: Vec<StructField> = current.fields().iter().cloned().collect();
    let mut next_id = max_field_id(current).max(metadata.last_column_id) + 1;
    for (level, key, column, canonical) in &new_columns {
        fields.push(StructField {
            id: next_id,
            name: column.clone(),
            required: false,
            field_type: iceberg_primitive_for_canonical(*canonical),
            doc: Some(promoted_attr_doc(*level, key)),
            initial_default: None,
            write_default: None,
        });
        next_id += 1;
    }
    // A prior writer may have physically emitted an all-null placeholder.
    // Add flags for those existing promotions too, without marking old rows.
    let flags: Vec<_> = fields
        .iter()
        .filter(|f| promoted_attr_origin(f.doc.as_deref()).is_some())
        .map(|f| completeness_column(&f.name))
        .filter(|flag| !existing_by_name.contains_key(flag.as_str()))
        .collect();
    for name in flags {
        fields.push(StructField {
            id: next_id,
            name,
            required: false,
            field_type: Type::Primitive(PrimitiveType::Boolean),
            doc: None,
            initial_default: None,
            write_default: None,
        });
        next_id += 1;
    }
    let present: Vec<_> = fields
        .iter()
        .skip(existing_by_name.len())
        .map(|f| f.name.clone())
        .collect();
    if present.is_empty() {
        return Ok(current.clone());
    }
    let last_column_id = next_id - 1;

    let new_schema_id = next_schema_id(metadata, current);
    let evolved = Schema::from_struct_type(StructType::new(fields), new_schema_id, None);

    let verified = commit_and_verify_schema(
        catalog,
        identifier,
        evolved,
        Some(last_column_id),
        "promoted-attribute evolution",
        &present,
        &[],
    )
    .await?;

    tracing::info!(
        table = %identifier,
        schema_id = *verified.schema_id(),
        columns = ?present,
        "Added typed promoted attribute columns via schema evolution"
    );

    Ok(verified)
}

/// Remove the typed promoted attribute columns of the given `(level, key)`
/// pairs from the table's current schema and make the pruned schema
/// current -- the demotion half of `otel-native-schema` layer 6, mirroring
/// [`remove_label_columns`] but keyed by `(level, key)` rather than by key
/// alone.
///
/// Idempotent: a pair with no matching column (resolved via
/// [`promoted_attr_origin`]) is skipped, and when nothing remains to drop
/// the current schema is returned without a commit. Field ids of dropped
/// columns are never reused: the metadata's `last_column_id` is left
/// untouched and [`add_promoted_attr_columns`] allocates past it.
///
/// Returns the verified current schema (without the dropped columns).
pub async fn remove_promoted_attr_columns(
    catalog: Arc<dyn Catalog>,
    identifier: &Identifier,
    attrs: &[(AttributeLevel, String)],
) -> Result<Schema> {
    let table = load_table(&catalog, identifier).await?;
    let current = table
        .current_schema()
        .map_err(|e| anyhow::anyhow!("Failed to resolve current schema of {identifier}: {e}"))?;

    let mut drop_columns: Vec<String> = Vec::new();
    for (level, key) in attrs {
        let doc = promoted_attr_doc(*level, key);
        if let Some(field) = current
            .fields()
            .iter()
            .find(|f| f.doc.as_deref() == Some(doc.as_str()))
            && !drop_columns.iter().any(|c| c == &field.name)
        {
            let flag = completeness_column(&field.name);
            if current.fields().iter().any(|f| f.name == flag) {
                drop_columns.push(flag);
            }
            drop_columns.push(field.name.clone());
        }
    }
    if drop_columns.is_empty() {
        return Ok(current.clone());
    }

    let fields: Vec<StructField> = current
        .fields()
        .iter()
        .filter(|f| !drop_columns.contains(&f.name))
        .cloned()
        .collect();
    let metadata = table.metadata();
    let new_schema_id = next_schema_id(metadata, current);
    let pruned = Schema::from_struct_type(StructType::new(fields), new_schema_id, None);

    let verified = commit_and_verify_schema(
        catalog,
        identifier,
        pruned,
        None,
        "promoted-attribute demotion",
        &[],
        &drop_columns,
    )
    .await?;

    tracing::info!(
        table = %identifier,
        schema_id = *verified.schema_id(),
        columns = ?drop_columns,
        "Removed typed promoted attribute columns via schema evolution"
    );

    Ok(verified)
}

/// The table property carrying the `schemas.toml` version label a table
/// was last reconciled to. Lives on the table itself (not a separate
/// migrations store) so the recorded version and the table's actual
/// columns can never diverge independently of the table's own commit
/// history. See `openspec/changes/iceberg-schema-evolution/design.md`.
pub const SCHEMA_VERSION_PROPERTY: &str = "signaldb.schema.version";

/// Maps a `schemas.toml` field type string to its Iceberg primitive type.
/// `map<string,string>`/`list<struct>` are schemas.toml constructs used at
/// table *creation* (see `schema_parser::build_iceberg_schema`) but are not
/// yet supported as live-table add/remove operations -- nothing in the
/// traces/logs version chain needs that today.
fn iceberg_type_for(field_type: &str) -> Result<Type> {
    Ok(match field_type {
        "string" => Type::Primitive(PrimitiveType::String),
        "int32" => Type::Primitive(PrimitiveType::Int),
        "int64" | "uint64" => Type::Primitive(PrimitiveType::Long),
        "double" => Type::Primitive(PrimitiveType::Double),
        "boolean" => Type::Primitive(PrimitiveType::Boolean),
        "timestamp_ns" => Type::Primitive(PrimitiveType::Timestamp),
        "date" => Type::Primitive(PrimitiveType::Date),
        other => anyhow::bail!(
            "schema evolution: unsupported field type '{other}' for a live-table add/remove \
             (map<string,string>/list<struct> are not supported as evolution operations yet)"
        ),
    })
}

/// One version hop's additive/removal diff between a table's live schema
/// and a target field set, computed by NAME. `ResolvedSchema::to_iceberg_schema`
/// assigns field ids by position on every call, which is only safe for a
/// table being created fresh -- diffing against a live table must never
/// use it, only the field name/type set (see its doc comment).
#[derive(Debug, Default, PartialEq)]
pub struct SchemaDiff {
    pub additions: Vec<StructField>,
    pub removed_field_ids: Vec<i32>,
    /// Live fields being renamed in place: same field id, new name, so the
    /// existing Parquet data (written under that id) stays reachable
    /// through the renamed column instead of going invisible under a
    /// removed id while a same-typed field with a fresh id takes its place.
    pub renamed: Vec<StructField>,
}

impl SchemaDiff {
    pub fn is_empty(&self) -> bool {
        self.additions.is_empty() && self.removed_field_ids.is_empty() && self.renamed.is_empty()
    }
}

/// Computes the additive/removal diff between `live` and `target`. New
/// fields get fresh ids starting at `next_id` (the caller computes this
/// the same way [`add_label_columns`] does: past both [`max_field_id`] and
/// the metadata's `last_column_id`, so a dropped column's id is never
/// reused); every untouched field keeps its existing id; removed fields
/// are identified by their existing id in `live`, never recomputed.
/// Additions are always nullable regardless of the target's declared
/// `required`, so historical rows never need a rewrite.
///
/// `allow_removals: false` skips the removal half entirely (returns only
/// additions) -- used when the live schema's relationship to `target` is
/// not actually known (see [`ensure_schema_current`]'s handling of a table
/// with no recorded version): a field present in `live` but absent from an
/// inferred `target` might be a field the table legitimately has that the
/// inferred baseline simply doesn't mention, not a field that needs
/// dropping. Removal is only safe when the caller trusts `live` really
/// matches a known prior version's exact field set.
///
/// `renames` is this hop's own `field_renames` (the version being migrated
/// *to* -- see `schema_parser::resolve_table_schema`, which applies a
/// version's renames to its parent's inherited fields). A rename whose
/// `from` name is actually present in `live` is resolved as a rename in
/// place (same field id, new name) rather than as a removal of `from` plus
/// a fresh-id addition of `to` -- the latter would orphan every historical
/// value written under `from`'s id, since Iceberg readers resolve columns
/// by id, not name. Only used for known-baseline hops; pass `&[]` when
/// `target` is an inferred baseline (`allow_removals: false`).
pub fn diff_schema(
    live: &Schema,
    next_id: i32,
    target: &[ResolvedField],
    renames: &[crate::schema::schema_parser::FieldRename],
    allow_removals: bool,
) -> Result<SchemaDiff> {
    let live_by_name: HashMap<&str, &StructField> =
        live.fields().iter().map(|f| (f.name.as_str(), f)).collect();
    let target_names: HashSet<&str> = target.iter().map(|f| f.name.as_str()).collect();

    // Only trust a rename whose source field actually exists live -- a hop
    // replayed on a table that already carries the renamed name (e.g. an
    // idempotent retry) must not touch it again.
    let renamed_from: HashMap<&str, &str> = renames
        .iter()
        .filter(|r| live_by_name.contains_key(r.from.as_str()))
        .map(|r| (r.from.as_str(), r.to.as_str()))
        .collect();
    let renamed_to: HashSet<&str> = renamed_from.values().copied().collect();

    let mut id = next_id;
    let mut additions = Vec::new();
    for field in target {
        if renamed_to.contains(field.name.as_str())
            || live_by_name.contains_key(field.name.as_str())
        {
            continue;
        }
        additions.push(StructField {
            id,
            name: field.name.clone(),
            required: false,
            field_type: iceberg_type_for(&field.field_type)?,
            doc: None,
            initial_default: None,
            write_default: None,
        });
        id += 1;
    }

    let renamed: Vec<StructField> = renamed_from
        .iter()
        .filter_map(|(from, to)| {
            live_by_name.get(from).map(|live_field| StructField {
                id: live_field.id,
                name: (*to).to_string(),
                required: live_field.required,
                field_type: live_field.field_type.clone(),
                doc: live_field.doc.clone(),
                initial_default: live_field.initial_default.clone(),
                write_default: live_field.write_default.clone(),
            })
        })
        .collect();

    let removed_field_ids = if allow_removals {
        live.fields()
            .iter()
            .filter(|f| {
                !target_names.contains(f.name.as_str())
                    && !renamed_from.contains_key(f.name.as_str())
            })
            .map(|f| f.id)
            .collect()
    } else {
        Vec::new()
    };

    Ok(SchemaDiff {
        additions,
        removed_field_ids,
        renamed,
    })
}

/// Brings `identifier`'s current schema to include exactly `target_fields`
/// (adding missing columns, dropping columns not in the target set) and
/// stamps [`SCHEMA_VERSION_PROPERTY`] to `target_version`, all in one
/// commit. Mirrors [`add_label_columns`]/[`remove_label_columns`]:
/// `AddSchema` + `SetCurrentSchema` + `SetProperties` through
/// [`Catalog::update_table`], then reload-and-verify. Idempotent: if the
/// table is already at `target_version` with no diff, no commit happens.
///
/// A lost race (another writer evolving the same table concurrently)
/// surfaces as a verification failure, logged and returned as an error --
/// the caller is expected to be a periodic reconciler that retries on its
/// next pass, the same pattern [`IcebergTableManager::backfill_metadata_pruning_properties`]
/// already uses for a failed commit.
///
/// [`IcebergTableManager::backfill_metadata_pruning_properties`]: crate::iceberg::table_manager::IcebergTableManager
///
/// `allow_removals` is forwarded to [`diff_schema`] -- pass `false` when
/// `target_fields` is an inferred baseline rather than a version the table
/// is known to have actually passed through (see
/// [`ensure_schema_current`]). `renames` is also forwarded to
/// [`diff_schema`] -- pass `&[]` alongside `allow_removals: false`.
pub async fn apply_schema_migration(
    catalog: Arc<dyn Catalog>,
    identifier: &Identifier,
    target_fields: &[ResolvedField],
    renames: &[crate::schema::schema_parser::FieldRename],
    target_version: &str,
    allow_removals: bool,
) -> Result<Schema> {
    let table = load_table(&catalog, identifier).await?;
    let current = table
        .current_schema()
        .map_err(|e| anyhow::anyhow!("Failed to resolve current schema of {identifier}: {e}"))?;
    let metadata = table.metadata();

    let next_id = max_field_id(current).max(metadata.last_column_id) + 1;
    let diff = diff_schema(current, next_id, target_fields, renames, allow_removals)?;
    let already_current = metadata
        .properties
        .get(SCHEMA_VERSION_PROPERTY)
        .map(|v| v == target_version)
        .unwrap_or(false);
    if diff.is_empty() && already_current {
        return Ok(current.clone());
    }

    let mut fields: Vec<StructField> = current
        .fields()
        .iter()
        .filter(|f| !diff.removed_field_ids.contains(&f.id))
        .map(|f| {
            diff.renamed
                .iter()
                .find(|r| r.id == f.id)
                .cloned()
                .unwrap_or_else(|| f.clone())
        })
        .collect();
    fields.extend(diff.additions.iter().cloned());
    let last_column_id = if diff.additions.is_empty() {
        None
    } else {
        Some(next_id + diff.additions.len() as i32 - 1)
    };

    let new_schema_id = next_schema_id(metadata, current);
    let evolved = Schema::from_struct_type(StructType::new(fields), new_schema_id, None);

    let mut properties = HashMap::new();
    properties.insert(
        SCHEMA_VERSION_PROPERTY.to_string(),
        target_version.to_string(),
    );

    catalog
        .clone()
        .update_table(CommitTable {
            identifier: identifier.clone(),
            requirements: vec![],
            updates: vec![
                TableUpdate::AddSchema {
                    schema: evolved,
                    last_column_id,
                },
                TableUpdate::SetCurrentSchema {
                    schema_id: new_schema_id,
                },
                TableUpdate::SetProperties {
                    updates: properties,
                },
            ],
        })
        .await
        .map_err(|e| {
            anyhow::anyhow!(
                "Failed to commit schema migration for {identifier} to {target_version}: {e}"
            )
        })?;

    // This verification also checks `SCHEMA_VERSION_PROPERTY` below, so it
    // needs the reloaded `Table` itself, not just its schema (unlike
    // `add_label_columns`/`remove_label_columns`, which only need the schema
    // and so share [`reload_current_schema`]).
    let reloaded = load_table(&catalog, identifier)
        .await
        .context("Failed to reload table for post-migration verification")?;
    let verified = reloaded.current_schema().map_err(|e| {
        anyhow::anyhow!("Failed to resolve current schema after migration of {identifier}: {e}")
    })?;
    for addition in &diff.additions {
        anyhow::ensure!(
            verified.fields().iter().any(|f| f.name == addition.name),
            "Schema migration of {identifier} to {target_version} did not take effect: column \
             {} missing from current schema; a concurrent commit likely won the race",
            addition.name
        );
    }
    anyhow::ensure!(
        reloaded.metadata().properties.get(SCHEMA_VERSION_PROPERTY)
            == Some(&target_version.to_string()),
        "Schema migration of {identifier} committed but {SCHEMA_VERSION_PROPERTY} was not \
         updated to {target_version}; a concurrent commit likely won the race"
    );

    tracing::info!(
        table = %identifier,
        schema_id = *verified.schema_id(),
        version = target_version,
        additions = diff.additions.len(),
        removals = diff.removed_field_ids.len(),
        "Applied schema migration"
    );

    Ok(verified.clone())
}

/// Brings `identifier`'s schema forward to `current_version`.
///
/// When the table has a recorded [`SCHEMA_VERSION_PROPERTY`], this walks
/// every intervening hop one at a time via [`version_chain`], removals
/// included -- a recorded version is trusted to be the table's true prior
/// shape, so a hop's removals are safe to apply.
///
/// When the table has **no** recorded version (it predates this
/// mechanism), its true prior shape relative to any given hop is unknown:
/// hop-by-hop removal could destroy fields the table legitimately already
/// has but an early hop simply doesn't mention (see [`diff_schema`]'s
/// `allow_removals` doc). So this case skips hop-walking and instead
/// migrates directly to `current_version` in one step, additions only --
/// safe regardless of the table's real history, at the cost of never
/// removing a field for a table whose baseline was never recorded.
///
/// A table already at `current_version` is a no-op either way.
pub async fn ensure_schema_current(
    catalog: Arc<dyn Catalog>,
    identifier: &Identifier,
    defs: &SchemaDefinitions,
    schemas_map: &HashMap<String, TableSchemaDefinition>,
    current_version: &str,
) -> Result<Schema> {
    let table = load_table(&catalog, identifier).await?;
    let recorded = table
        .metadata()
        .properties
        .get(SCHEMA_VERSION_PROPERTY)
        .cloned();
    let mut last = table
        .current_schema()
        .map_err(|e| anyhow::anyhow!("Failed to resolve current schema of {identifier}: {e}"))?
        .clone();

    // Untrusted baseline: jump straight to current, additions only, never
    // renaming or removing -- used both for a table with no recorded
    // version at all and for one whose recorded version isn't actually on
    // this chain (see `version_chain`'s doc comment).
    let untrusted_baseline_migration = || async {
        let resolved = defs.resolve_table_schema(schemas_map, current_version)?;
        apply_schema_migration(
            catalog.clone(),
            identifier,
            &resolved.fields,
            &[],
            current_version,
            false,
        )
        .await
    };

    match recorded {
        None => {
            last = untrusted_baseline_migration().await?;
        }
        Some(from) => match version_chain(schemas_map, Some(from.as_str()), current_version)? {
            Some(hops) => {
                for version in hops {
                    let schema_def = schemas_map
                        .get(&version)
                        .ok_or_else(|| anyhow::anyhow!("Schema version {version} not found"))?;
                    let resolved = defs.resolve_table_schema(schemas_map, &version)?;
                    last = apply_schema_migration(
                        catalog.clone(),
                        identifier,
                        &resolved.fields,
                        &schema_def.field_renames,
                        &version,
                        true, // recorded baseline: trusted, safe to rename/remove
                    )
                    .await?;
                }
            }
            None => {
                last = untrusted_baseline_migration().await?;
            }
        },
    }
    Ok(last)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CatalogManager;
    use crate::schema::SCHEMA_DEFINITIONS;
    use iceberg_rust::catalog::create::CreateTableBuilder;
    use iceberg_rust::spec::partition::PartitionSpec;
    use iceberg_rust::spec::types::MapType;

    fn string_field(id: i32, name: &str, required: bool) -> StructField {
        StructField {
            id,
            name: name.to_string(),
            required,
            field_type: Type::Primitive(PrimitiveType::String),
            doc: None,
            initial_default: None,
            write_default: None,
        }
    }

    /// Base schema mirroring the real tables' shape: top-level ids 1..=3
    /// with a map-typed attributes column whose key/value ids (4, 5) are
    /// allocated AFTER the top-level ids, as `schema_parser` does.
    fn base_schema_with_map() -> Schema {
        let timestamp = StructField {
            id: 1,
            name: "timestamp".to_string(),
            required: true,
            field_type: Type::Primitive(PrimitiveType::Timestamp),
            doc: None,
            initial_default: None,
            write_default: None,
        };
        let attributes = StructField {
            id: 3,
            name: "attributes".to_string(),
            required: false,
            field_type: Type::Map(MapType {
                key_id: 4,
                key: Box::new(Type::Primitive(PrimitiveType::String)),
                value_id: 5,
                value_required: false,
                value: Box::new(Type::Primitive(PrimitiveType::String)),
            }),
            doc: None,
            initial_default: None,
            write_default: None,
        };
        Schema::from_struct_type(
            StructType::new(vec![timestamp, string_field(2, "body", false), attributes]),
            0,
            None,
        )
    }

    async fn create_test_table(
        catalog: &Arc<dyn Catalog>,
        table_name: &str,
    ) -> anyhow::Result<Identifier> {
        let namespace = crate::iceberg::names::build_namespace("evo", "test")?;
        // Namespace may already exist when several tables share it.
        let _ = catalog.clone().create_namespace(&namespace, None).await;
        let identifier = crate::iceberg::names::build_table_identifier("evo", "test", table_name);
        let create = CreateTableBuilder::default()
            .with_name(table_name.to_string())
            .with_schema(base_schema_with_map())
            .with_partition_spec(PartitionSpec::default())
            .with_location(crate::iceberg::names::build_table_location(
                "evo", "test", table_name,
            ))
            .create()
            .map_err(|e| anyhow::anyhow!("create table build: {e}"))?;
        catalog
            .clone()
            .create_table(identifier.clone(), create)
            .await?;
        Ok(identifier)
    }

    fn field<'a>(schema: &'a Schema, name: &str) -> Option<&'a StructField> {
        schema.fields().iter().find(|f| f.name == name)
    }

    #[tokio::test]
    async fn adds_label_columns_with_ids_after_nested_map_ids() -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_test_table(&catalog, "events").await?;

        let schema = add_label_columns(
            catalog.clone(),
            &identifier,
            &["env".to_string(), "http.method".to_string()],
        )
        .await?;

        // Both columns present, optional strings.
        let env = field(&schema, "label_env").expect("label_env missing");
        let method = field(&schema, "label_http_method").expect("label_http_method missing");
        assert!(!env.required);
        assert_eq!(env.field_type, Type::Primitive(PrimitiveType::String));

        // Field ids continue after the map's nested key/value ids (4, 5),
        // not after the top-level maximum (3).
        assert_eq!(env.id, 6);
        assert_eq!(method.id, 7);

        // The evolved schema is current in the catalog.
        let table = load_table(&catalog, &identifier).await?;
        assert_eq!(table.metadata().current_schema_id, 1);
        assert_eq!(table.metadata().schemas.len(), 2);
        assert_eq!(table.metadata().last_column_id, 7);
        assert!(field(table.current_schema()?, "label_env").is_some());
        Ok(())
    }

    #[tokio::test]
    async fn rerun_is_idempotent_and_commits_nothing() -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_test_table(&catalog, "events").await?;

        let first = add_label_columns(catalog.clone(), &identifier, &["env".to_string()]).await?;
        let second = add_label_columns(catalog.clone(), &identifier, &["env".to_string()]).await?;
        assert_eq!(first, second, "re-run must return the same schema");

        let table = load_table(&catalog, &identifier).await?;
        assert_eq!(
            table.metadata().schemas.len(),
            2,
            "idempotent re-run must not add another schema"
        );
        assert_eq!(
            table
                .current_schema()?
                .fields()
                .iter()
                .filter(|f| f.name == "label_env")
                .count(),
            1
        );
        Ok(())
    }

    #[tokio::test]
    async fn partial_overlap_adds_only_missing_columns() -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_test_table(&catalog, "events").await?;

        add_label_columns(catalog.clone(), &identifier, &["env".to_string()]).await?;
        let schema = add_label_columns(
            catalog.clone(),
            &identifier,
            &["env".to_string(), "region".to_string()],
        )
        .await?;

        let env = field(&schema, "label_env").expect("label_env missing");
        let region = field(&schema, "label_region").expect("label_region missing");
        assert_eq!(env.id, 6, "existing column keeps its id");
        assert_eq!(region.id, 7, "new column continues the id sequence");

        let table = load_table(&catalog, &identifier).await?;
        assert_eq!(table.metadata().current_schema_id, 2);
        assert_eq!(table.metadata().schemas.len(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn collision_proof_naming_assigns_distinct_columns_to_colliding_keys()
    -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_test_table(&catalog, "events").await?;

        // `http.method` and `http_method` sanitize to the same candidate
        // column name -- each key must still get its own column (#814).
        let schema = add_label_columns(
            catalog.clone(),
            &identifier,
            &["http.method".to_string(), "http_method".to_string()],
        )
        .await?;

        let first = field(&schema, "label_http_method").expect("label_http_method missing");
        let second = field(&schema, "label_http_method_2").expect("label_http_method_2 missing");
        assert_eq!(origin_key_of(first.doc.as_deref()), Some("http.method"));
        assert_eq!(origin_key_of(second.doc.as_deref()), Some("http_method"));
        assert_eq!(
            schema
                .fields()
                .iter()
                .filter(|f| f.name.starts_with("label_http_method"))
                .count(),
            2,
            "colliding keys must get distinct columns, not merge into one"
        );
        Ok(())
    }

    #[tokio::test]
    async fn collision_proof_naming_is_stable_across_separate_calls() -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_test_table(&catalog, "events").await?;

        // Promote `http.method` first, in its own call...
        let first_schema =
            add_label_columns(catalog.clone(), &identifier, &["http.method".to_string()]).await?;
        assert!(field(&first_schema, "label_http_method").is_some());

        // ...then `http_method` later, in a separate call. It sanitizes to
        // the same candidate name but must land on a fresh column rather
        // than merging into (or displacing) `http.method`'s column (#814).
        let second_schema =
            add_label_columns(catalog.clone(), &identifier, &["http_method".to_string()]).await?;

        let http_method_column = field(&second_schema, "label_http_method")
            .expect("http.method's column must still exist");
        assert_eq!(
            origin_key_of(http_method_column.doc.as_deref()),
            Some("http.method"),
            "http.method must keep its original column across the second call"
        );
        let http_underscore_method_column = field(&second_schema, "label_http_method_2")
            .expect("http_method must get a fresh, distinct column");
        assert_eq!(
            origin_key_of(http_underscore_method_column.doc.as_deref()),
            Some("http_method")
        );

        // Per-key routing resolves each key to its correct column.
        assert_eq!(
            column_for_key(&second_schema, "http.method"),
            Some("label_http_method")
        );
        assert_eq!(
            column_for_key(&second_schema, "http_method"),
            Some("label_http_method_2")
        );

        Ok(())
    }

    #[test]
    fn resolve_label_columns_fresh_is_independent_of_input_order() {
        // Reordering the configured list (a no-op edit under any reasonable
        // reading of `[schema.materialized_labels]`) must never reassign an
        // already-colliding key to a different physical column (#1448
        // Critical #1).
        let forward = vec!["http.method".to_string(), "http_method".to_string()];
        let reversed = vec!["http_method".to_string(), "http.method".to_string()];

        let mut resolved_forward = resolve_label_columns_fresh(&forward);
        let mut resolved_reversed = resolve_label_columns_fresh(&reversed);
        resolved_forward.sort();
        resolved_reversed.sort();

        assert_eq!(resolved_forward, resolved_reversed);
        assert_eq!(
            resolved_forward,
            vec![
                ("http.method".to_string(), "label_http_method".to_string()),
                ("http_method".to_string(), "label_http_method_2".to_string()),
            ]
        );
    }

    #[test]
    fn resolve_label_columns_fresh_handles_a_three_way_collision() {
        // Three distinct keys sanitizing to the same candidate name each get
        // their own distinct column, assigned in canonical (sorted) order
        // regardless of input order -- '-' < '.' < '_' in ASCII, so
        // `http-method` claims the unsuffixed candidate.
        let keys = vec![
            "http_method".to_string(),
            "http.method".to_string(),
            "http-method".to_string(),
        ];
        assert_eq!(
            resolve_label_columns_fresh(&keys),
            vec![
                ("http-method".to_string(), "label_http_method".to_string()),
                ("http.method".to_string(), "label_http_method_2".to_string()),
                ("http_method".to_string(), "label_http_method_3".to_string()),
            ]
        );
    }

    #[tokio::test]
    async fn removes_label_columns_and_flips_current_schema() -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_test_table(&catalog, "events").await?;

        add_label_columns(
            catalog.clone(),
            &identifier,
            &["env".to_string(), "pod".to_string()],
        )
        .await?;
        let schema =
            remove_label_columns(catalog.clone(), &identifier, &["env".to_string()]).await?;

        assert!(field(&schema, "label_env").is_none(), "label_env dropped");
        assert!(field(&schema, "label_pod").is_some(), "label_pod kept");
        assert!(field(&schema, "attributes").is_some(), "map column kept");

        // The pruned schema is current in the catalog and the column id
        // budget did not regress.
        let table = load_table(&catalog, &identifier).await?;
        assert_eq!(table.metadata().current_schema_id, 2);
        assert_eq!(table.metadata().schemas.len(), 3);
        assert_eq!(table.metadata().last_column_id, 7);
        assert!(field(table.current_schema()?, "label_env").is_none());
        Ok(())
    }

    #[tokio::test]
    async fn remove_rerun_is_idempotent_and_commits_nothing() -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_test_table(&catalog, "events").await?;

        add_label_columns(catalog.clone(), &identifier, &["env".to_string()]).await?;
        let first =
            remove_label_columns(catalog.clone(), &identifier, &["env".to_string()]).await?;
        let second =
            remove_label_columns(catalog.clone(), &identifier, &["env".to_string()]).await?;
        assert_eq!(first, second, "re-run must return the same schema");

        let table = load_table(&catalog, &identifier).await?;
        assert_eq!(
            table.metadata().schemas.len(),
            3,
            "idempotent re-run must not add another schema"
        );
        Ok(())
    }

    #[tokio::test]
    async fn remove_of_absent_columns_is_a_no_op() -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_test_table(&catalog, "events").await?;

        // No label columns exist yet: nothing to remove, no commit. The
        // key -> column encoding also means base columns can never be
        // named for removal ("body" maps to "label_body").
        let schema = remove_label_columns(
            catalog.clone(),
            &identifier,
            &["env".to_string(), "body".to_string()],
        )
        .await?;
        assert!(field(&schema, "body").is_some());

        let table = load_table(&catalog, &identifier).await?;
        assert_eq!(table.metadata().schemas.len(), 1, "no commit happened");
        Ok(())
    }

    #[tokio::test]
    async fn readd_after_remove_assigns_a_fresh_field_id() -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_test_table(&catalog, "events").await?;

        add_label_columns(catalog.clone(), &identifier, &["env".to_string()]).await?;
        remove_label_columns(catalog.clone(), &identifier, &["env".to_string()]).await?;
        let schema = add_label_columns(catalog.clone(), &identifier, &["env".to_string()]).await?;

        // Iceberg field ids must never be reused: the re-added column gets
        // a new id past the previous maximum (6 was the original).
        let env = field(&schema, "label_env").expect("label_env re-added");
        assert_eq!(env.id, 7);
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_double_call_leaves_consistent_schema() -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_test_table(&catalog, "events").await?;

        let keys = vec!["env".to_string()];
        let (a, b) = tokio::join!(
            add_label_columns(catalog.clone(), &identifier, &keys),
            add_label_columns(catalog.clone(), &identifier, &keys),
        );
        assert!(
            a.is_ok() || b.is_ok(),
            "at least one concurrent evolution must succeed: {a:?} / {b:?}"
        );

        let table = load_table(&catalog, &identifier).await?;
        let current = table.current_schema()?;
        assert_eq!(
            current
                .fields()
                .iter()
                .filter(|f| f.name == "label_env")
                .count(),
            1,
            "concurrent evolution must not duplicate the column"
        );
        // No duplicate field ids anywhere in the final schema.
        let mut ids: Vec<i32> = current.fields().iter().map(|f| f.id).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), current.fields().iter().count());
        Ok(())
    }

    fn resolved_field(name: &str, field_type: &str) -> ResolvedField {
        ResolvedField {
            name: name.to_string(),
            field_type: field_type.to_string(),
            required: true, // must be forced nullable by the diff regardless
            computed: None,
            physical_only: false,
            field_id: 0, // never trusted by diff_schema -- see its doc comment
        }
    }

    #[test]
    fn diff_schema_adds_one_field_with_id_past_the_given_next_id() {
        let live = base_schema_with_map(); // ids 1..=5 (map key/value at 4,5)
        let target = vec![
            resolved_field("timestamp", "timestamp_ns"),
            resolved_field("body", "string"),
            resolved_field("attributes", "map<string,string>"), // unaffected: already present
            resolved_field("new_column", "int32"),
        ];

        let diff = diff_schema(&live, 6, &target, &[], true).unwrap();

        assert_eq!(diff.additions.len(), 1);
        assert_eq!(diff.additions[0].name, "new_column");
        assert_eq!(diff.additions[0].id, 6);
        assert!(!diff.additions[0].required, "additions are always nullable");
        assert_eq!(
            diff.additions[0].field_type,
            Type::Primitive(PrimitiveType::Int)
        );
        assert!(diff.removed_field_ids.is_empty());
    }

    #[test]
    fn diff_schema_removes_a_field_missing_from_the_target_by_its_existing_id() {
        let live = base_schema_with_map();
        let attributes_id = field(&live, "attributes").unwrap().id;
        let target = vec![
            resolved_field("timestamp", "timestamp_ns"),
            resolved_field("body", "string"),
            // "attributes" intentionally absent from the target.
        ];

        let diff = diff_schema(&live, 6, &target, &[], true).unwrap();

        assert!(diff.additions.is_empty());
        assert_eq!(diff.removed_field_ids, vec![attributes_id]);

        // Every remaining field's id is untouched.
        for name in ["timestamp", "body"] {
            let before = field(&live, name).unwrap().id;
            assert!(!diff.removed_field_ids.contains(&before));
        }
    }

    #[test]
    fn diff_schema_with_removals_disallowed_never_reports_a_removal() {
        let live = base_schema_with_map();
        // Same target as the removal test above, but with removals
        // disallowed -- as `ensure_schema_current` does for a table with no
        // recorded baseline, since "attributes" might be a field the table
        // legitimately has that the inferred target just doesn't mention.
        let target = vec![
            resolved_field("timestamp", "timestamp_ns"),
            resolved_field("body", "string"),
        ];

        let diff = diff_schema(&live, 6, &target, &[], false).unwrap();

        assert!(diff.additions.is_empty());
        assert!(
            diff.removed_field_ids.is_empty(),
            "removals must be skipped entirely when allow_removals is false"
        );
    }

    #[test]
    fn diff_schema_renames_a_live_field_in_place_preserving_its_id() {
        // "body" -> "message": a target field by a new name, resolved via
        // this hop's own field_renames. Must NOT be reported as a removal
        // of "body" plus a fresh-id addition of "message" -- that would
        // orphan every historical value written under "body"'s id, since
        // Iceberg readers resolve columns by id, not name.
        let live = base_schema_with_map();
        let body_id = field(&live, "body").unwrap().id;
        let target = vec![
            resolved_field("timestamp", "timestamp_ns"),
            resolved_field("message", "string"),
            resolved_field("attributes", "map<string,string>"),
        ];
        let renames = vec![crate::schema::schema_parser::FieldRename {
            from: "body".to_string(),
            to: "message".to_string(),
        }];

        let diff = diff_schema(&live, 6, &target, &renames, true).unwrap();

        assert!(
            diff.additions.is_empty(),
            "the renamed field must not also show up as an addition: {:?}",
            diff.additions
        );
        assert!(
            !diff.removed_field_ids.contains(&body_id),
            "the renamed field's original id must not be removed"
        );
        assert_eq!(diff.renamed.len(), 1);
        assert_eq!(diff.renamed[0].id, body_id, "rename must preserve the id");
        assert_eq!(diff.renamed[0].name, "message");
    }

    #[test]
    fn diff_schema_ignores_a_rename_whose_source_field_is_not_actually_live() {
        // Idempotent replay: a hop already applied (live already has
        // "message", not "body") must not try to rename again or drop
        // anything.
        let live = Schema::from_struct_type(
            StructType::new(vec![
                string_field(1, "timestamp", true),
                string_field(2, "message", false),
            ]),
            0,
            None,
        );
        let target = vec![
            resolved_field("timestamp", "timestamp_ns"),
            resolved_field("message", "string"),
        ];
        let renames = vec![crate::schema::schema_parser::FieldRename {
            from: "body".to_string(),
            to: "message".to_string(),
        }];

        let diff = diff_schema(&live, 3, &target, &renames, true).unwrap();

        assert!(
            diff.is_empty(),
            "already-migrated hop must be a no-op: {diff:?}"
        );
    }

    async fn create_generic_test_table(
        catalog: &Arc<dyn Catalog>,
        table_name: &str,
    ) -> anyhow::Result<Identifier> {
        // Reuses the same fixture shape as the label-column tests -- a
        // generic evolution engine has no opinion on what a table's base
        // shape looks like.
        create_test_table(catalog, table_name).await
    }

    #[tokio::test]
    async fn apply_schema_migration_adds_columns_and_stamps_the_version_property()
    -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_generic_test_table(&catalog, "traces").await?;

        let target = vec![
            resolved_field("timestamp", "timestamp_ns"),
            resolved_field("body", "string"),
            resolved_field("attributes", "map<string,string>"),
            resolved_field("span_kind_number", "int32"),
        ];
        let schema = apply_schema_migration(
            catalog.clone(),
            &identifier,
            &target,
            &[],
            "physical-v3",
            true,
        )
        .await?;

        let added = field(&schema, "span_kind_number").expect("span_kind_number added");
        assert!(!added.required);
        assert_eq!(added.field_type, Type::Primitive(PrimitiveType::Int));

        let table = load_table(&catalog, &identifier).await?;
        assert_eq!(
            table.metadata().properties.get(SCHEMA_VERSION_PROPERTY),
            Some(&"physical-v3".to_string())
        );
        Ok(())
    }

    /// End-to-end against the real `schemas.toml` (not a hand-built
    /// fixture): a traces table created at physical-v3 -- the shape every
    /// table predating #1340 actually has -- gains a nullable
    /// `resource_identity` column and its recorded version property moves
    /// to physical-v4 when `TableManager::ensure_schema_evolved`'s
    /// underlying `ensure_schema_current` brings it forward. Logs'
    /// physical-v1 -> physical-v2 hop is the same one-field-addition
    /// shape, so this one signal stands for both; covering it too would
    /// just re-assert the identical mechanism.
    ///
    /// Targets physical-v4, not `current_trace_version()`: v4 -> v5 is the
    /// typed-attribute-layout cutover, which replaces
    /// `map<string,string>` columns with typed maps -- `diff_schema`
    /// cannot add or remove those (see `iceberg_type_for`), so a live
    /// table is never evolved across that hop. `IcebergTableManager`
    /// intercepts a legacy table there and drops+recreates it instead
    /// (`recreate_as_typed`); this test only exercises the
    /// `resource_identity` addition evolution still handles.
    ///
    /// The table is created directly at the full v3 shape (rather than via
    /// `apply_schema_migration` onto a smaller base, as other tests here
    /// do) because the real traces schema declares `attributes_json`,
    /// `resource_json`, and `scope_attributes` as `map<string,string>` --
    /// live-table evolution's `diff_schema` doesn't support *adding* a
    /// map/list column (only `resource_identity`'s plain `string` addition
    /// exercises that path), so creating fresh is the only way to land a
    /// v3-shaped table for this test.
    #[tokio::test]
    async fn ensure_schema_current_adds_resource_identity_to_a_real_traces_v3_table()
    -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();

        let namespace = crate::iceberg::names::build_namespace("evo", "test")?;
        let _ = catalog.clone().create_namespace(&namespace, None).await;
        let identifier = crate::iceberg::names::build_table_identifier("evo", "test", "traces_v3");
        let v3_schema = SCHEMA_DEFINITIONS
            .resolve_trace_schema("physical-v3")?
            .to_iceberg_schema()?;
        let create = CreateTableBuilder::default()
            .with_name("traces_v3".to_string())
            .with_schema(v3_schema)
            .with_partition_spec(PartitionSpec::default())
            .with_location(crate::iceberg::names::build_table_location(
                "evo",
                "test",
                "traces_v3",
            ))
            .with_properties(HashMap::from([(
                SCHEMA_VERSION_PROPERTY.to_string(),
                "physical-v3".to_string(),
            )]))
            .create()
            .map_err(|e| anyhow::anyhow!("create table build: {e}"))?;
        catalog
            .clone()
            .create_table(identifier.clone(), create)
            .await?;

        ensure_schema_current(
            catalog.clone(),
            &identifier,
            &SCHEMA_DEFINITIONS,
            &SCHEMA_DEFINITIONS.traces,
            "physical-v4",
        )
        .await?;

        let table = load_table(&catalog, &identifier).await?;
        assert_eq!(
            table.metadata().properties.get(SCHEMA_VERSION_PROPERTY),
            Some(&"physical-v4".to_string())
        );
        let current = table.current_schema()?;
        let added = field(current, "resource_identity").expect("resource_identity added");
        assert!(!added.required, "resource_identity must be nullable");
        assert_eq!(added.field_type, Type::Primitive(PrimitiveType::String));
        Ok(())
    }

    /// Same shape as the traces test above: creates `table_name` directly at
    /// its real `physical-v1` shape (declaring `map<string,string>`
    /// attribute columns the way every live pre-#1340 table has -- live-table
    /// evolution can't add a map column, so a fresh create is the only way to
    /// land that shape), evolves it to `target_version` (the last pre-typed
    /// version, not the typed `current_*_version()` -- see the traces test
    /// above for why that hop is off-limits to live evolution), and asserts
    /// the version property and the new nullable `resource_identity` column
    /// both land. Used by the `profiles` test below.
    async fn assert_v1_table_evolves_in_resource_identity(
        schemas_map: &HashMap<String, TableSchemaDefinition>,
        table_name: &str,
        target_version: &str,
    ) -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();

        let namespace = crate::iceberg::names::build_namespace("evo", "test")?;
        let _ = catalog.clone().create_namespace(&namespace, None).await;
        let identifier = crate::iceberg::names::build_table_identifier("evo", "test", table_name);
        let v1_schema = SCHEMA_DEFINITIONS
            .resolve_table_schema(schemas_map, "physical-v1")?
            .to_iceberg_schema()?;
        let create = CreateTableBuilder::default()
            .with_name(table_name.to_string())
            .with_schema(v1_schema)
            .with_partition_spec(PartitionSpec::default())
            .with_location(crate::iceberg::names::build_table_location(
                "evo", "test", table_name,
            ))
            .with_properties(HashMap::from([(
                SCHEMA_VERSION_PROPERTY.to_string(),
                "physical-v1".to_string(),
            )]))
            .create()
            .map_err(|e| anyhow::anyhow!("create table build: {e}"))?;
        catalog
            .clone()
            .create_table(identifier.clone(), create)
            .await?;

        ensure_schema_current(
            catalog.clone(),
            &identifier,
            &SCHEMA_DEFINITIONS,
            schemas_map,
            target_version,
        )
        .await?;

        let table = load_table(&catalog, &identifier).await?;
        assert_eq!(
            table.metadata().properties.get(SCHEMA_VERSION_PROPERTY),
            Some(&target_version.to_string())
        );
        let current = table.current_schema()?;
        let added = field(current, "resource_identity").expect("resource_identity added");
        assert!(!added.required, "resource_identity must be nullable");
        assert_eq!(added.field_type, Type::Primitive(PrimitiveType::String));
        Ok(())
    }

    #[tokio::test]
    async fn ensure_schema_current_adds_resource_identity_to_a_real_profiles_v1_table()
    -> anyhow::Result<()> {
        assert_v1_table_evolves_in_resource_identity(
            &SCHEMA_DEFINITIONS.profiles,
            "profiles_v1",
            "physical-v2",
        )
        .await
    }

    #[tokio::test]
    async fn apply_schema_migration_is_idempotent_when_already_at_target() -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_generic_test_table(&catalog, "traces").await?;

        let target = vec![
            resolved_field("timestamp", "timestamp_ns"),
            resolved_field("body", "string"),
            resolved_field("attributes", "map<string,string>"),
        ];
        apply_schema_migration(
            catalog.clone(),
            &identifier,
            &target,
            &[],
            "physical-v1",
            true,
        )
        .await?;
        let table_after_first = load_table(&catalog, &identifier).await?;
        let schema_count_after_first = table_after_first.metadata().schemas.len();

        // Same target, same version: no diff and already stamped -> no commit.
        apply_schema_migration(
            catalog.clone(),
            &identifier,
            &target,
            &[],
            "physical-v1",
            true,
        )
        .await?;
        let table_after_second = load_table(&catalog, &identifier).await?;
        assert_eq!(
            table_after_second.metadata().schemas.len(),
            schema_count_after_first,
            "idempotent re-run must not add another schema"
        );
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_apply_schema_migration_leaves_a_consistent_schema() -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_generic_test_table(&catalog, "traces").await?;

        let target = vec![
            resolved_field("timestamp", "timestamp_ns"),
            resolved_field("body", "string"),
            resolved_field("attributes", "map<string,string>"),
            resolved_field("span_kind_number", "int32"),
        ];
        let (a, b) = tokio::join!(
            apply_schema_migration(
                catalog.clone(),
                &identifier,
                &target,
                &[],
                "physical-v3",
                true
            ),
            apply_schema_migration(
                catalog.clone(),
                &identifier,
                &target,
                &[],
                "physical-v3",
                true
            ),
        );
        assert!(
            a.is_ok() || b.is_ok(),
            "at least one concurrent migration must succeed: {a:?} / {b:?}"
        );

        let table = load_table(&catalog, &identifier).await?;
        let current = table.current_schema()?;
        assert_eq!(
            current
                .fields()
                .iter()
                .filter(|f| f.name == "span_kind_number")
                .count(),
            1,
            "concurrent migration must not duplicate the column"
        );
        let mut ids: Vec<i32> = current.fields().iter().map(|f| f.id).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), current.fields().iter().count());
        Ok(())
    }

    fn version_chain_fixture() -> HashMap<String, TableSchemaDefinition> {
        let mut schemas = HashMap::new();
        schemas.insert(
            "physical-v1".to_string(),
            TableSchemaDefinition {
                description: "root".to_string(),
                inherits: None,
                fields: vec![
                    crate::schema::schema_parser::FieldDefinition {
                        name: "timestamp".to_string(),
                        field_type: "timestamp_ns".to_string(),
                        required: true,
                        computed: None,
                        physical_only: false,
                    },
                    crate::schema::schema_parser::FieldDefinition {
                        name: "body".to_string(),
                        field_type: "string".to_string(),
                        required: false,
                        computed: None,
                        physical_only: false,
                    },
                    crate::schema::schema_parser::FieldDefinition {
                        name: "attributes".to_string(),
                        field_type: "map<string,string>".to_string(),
                        required: false,
                        computed: None,
                        physical_only: false,
                    },
                ],
                field_renames: vec![],
                field_additions: vec![],
                field_removals: vec![],
                partition_by: vec![],
            },
        );
        schemas.insert(
            "physical-v2".to_string(),
            TableSchemaDefinition {
                description: "adds span_kind_number".to_string(),
                inherits: Some("physical-v1".to_string()),
                fields: vec![],
                field_renames: vec![],
                field_additions: vec![crate::schema::schema_parser::FieldDefinition {
                    name: "span_kind_number".to_string(),
                    field_type: "int32".to_string(),
                    required: false,
                    computed: None,
                    physical_only: false,
                }],
                field_removals: vec![],
                partition_by: vec![],
            },
        );
        schemas.insert(
            "physical-v3".to_string(),
            TableSchemaDefinition {
                description: "adds status_code_number".to_string(),
                inherits: Some("physical-v2".to_string()),
                fields: vec![],
                field_renames: vec![],
                field_additions: vec![crate::schema::schema_parser::FieldDefinition {
                    name: "status_code_number".to_string(),
                    field_type: "int32".to_string(),
                    required: false,
                    computed: None,
                    physical_only: false,
                }],
                field_removals: vec![],
                partition_by: vec![],
            },
        );
        schemas
    }

    fn defs_for(schemas_map: HashMap<String, TableSchemaDefinition>) -> SchemaDefinitions {
        // `SchemaDefinitions::resolve_table_schema` only needs `&self` to
        // recurse through `inherits` on the SAME map passed in, so which
        // named field it lives under here doesn't matter for these tests.
        SchemaDefinitions {
            metadata: crate::schema::schema_parser::SchemaMetadata {
                description: "test".to_string(),
                current_trace_version: "physical-v3".to_string(),
                current_log_version: "physical-v1".to_string(),
                current_metric_version: "physical-v1".to_string(),
                current_profile_version: "physical-v1".to_string(),
                logical_schema_version: "test".to_string(),
            },
            traces: schemas_map,
            trace_index: HashMap::new(),
            logs: HashMap::new(),
            metrics: HashMap::new(),
            metric_exemplars: HashMap::new(),
            profiles: HashMap::new(),
        }
    }

    #[tokio::test]
    async fn ensure_schema_current_walks_two_hops_one_at_a_time() -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_generic_test_table(&catalog, "traces").await?;
        let schemas_map = version_chain_fixture();
        let defs = defs_for(schemas_map.clone());

        // Land the table at v1 first (as if created there), then ask to
        // reach v3 -- two hops away.
        let v1 = defs.resolve_table_schema(&schemas_map, "physical-v1")?;
        apply_schema_migration(
            catalog.clone(),
            &identifier,
            &v1.fields,
            &[],
            "physical-v1",
            true,
        )
        .await?;

        ensure_schema_current(
            catalog.clone(),
            &identifier,
            &defs,
            &schemas_map,
            "physical-v3",
        )
        .await?;

        let table = load_table(&catalog, &identifier).await?;
        assert_eq!(
            table.metadata().properties.get(SCHEMA_VERSION_PROPERTY),
            Some(&"physical-v3".to_string())
        );
        let current = table.current_schema()?;
        assert!(field(current, "span_kind_number").is_some());
        assert!(field(current, "status_code_number").is_some());

        // Both intermediate hops actually happened as distinct schema
        // versions (root create + v1 stamp + v2 hop + v3 hop = 4 schemas).
        assert_eq!(table.metadata().schemas.len(), 4);
        Ok(())
    }

    #[tokio::test]
    async fn ensure_schema_current_on_a_table_with_no_recorded_version_jumps_straight_to_current()
    -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_generic_test_table(&catalog, "traces").await?;
        let schemas_map = version_chain_fixture();
        let defs = defs_for(schemas_map.clone());

        // No prior `apply_schema_migration` call: the table has never
        // recorded a schema version, exactly like a pre-existing table
        // from before this mechanism.
        ensure_schema_current(
            catalog.clone(),
            &identifier,
            &defs,
            &schemas_map,
            "physical-v3",
        )
        .await?;

        let table = load_table(&catalog, &identifier).await?;
        assert_eq!(
            table.metadata().properties.get(SCHEMA_VERSION_PROPERTY),
            Some(&"physical-v3".to_string())
        );
        let current = table.current_schema()?;
        assert!(field(current, "span_kind_number").is_some());
        assert!(field(current, "status_code_number").is_some());

        // One direct commit to v3, not a root->v2->v3 walk: create(1) +
        // one migration(1) = 2 schemas.
        assert_eq!(table.metadata().schemas.len(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn ensure_schema_current_with_no_recorded_version_never_removes_extra_fields()
    -> anyhow::Result<()> {
        // Regression test: a table that already has MORE fields than an
        // early hop declares (e.g. created at v2 shape but never stamped)
        // must not have those fields stripped by naively walking the chain
        // from root. This is exactly the bug `allow_removals` fixes.
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_generic_test_table(&catalog, "traces").await?;
        let schemas_map = version_chain_fixture();
        let defs = defs_for(schemas_map.clone());

        // Table already has span_kind_number (v2-shaped) but was never
        // stamped with a schema version.
        let v2 = defs.resolve_table_schema(&schemas_map, "physical-v2")?;
        apply_schema_migration(
            catalog.clone(),
            &identifier,
            &v2.fields,
            &[],
            "__setup_only__",
            false,
        )
        .await?;
        // Erase the setup stamp so the table looks exactly like an
        // untracked pre-existing table again.
        catalog
            .clone()
            .update_table(CommitTable {
                identifier: identifier.clone(),
                requirements: vec![],
                updates: vec![TableUpdate::RemoveProperties {
                    removals: vec![SCHEMA_VERSION_PROPERTY.to_string()],
                }],
            })
            .await?;

        ensure_schema_current(
            catalog.clone(),
            &identifier,
            &defs,
            &schemas_map,
            "physical-v3",
        )
        .await?;

        let table = load_table(&catalog, &identifier).await?;
        let current = table.current_schema()?;
        assert!(
            field(current, "span_kind_number").is_some(),
            "field the table already had must survive an unknown-baseline migration"
        );
        assert!(field(current, "status_code_number").is_some());
        Ok(())
    }

    #[tokio::test]
    async fn ensure_schema_current_with_an_unrecognized_recorded_version_never_removes_extra_fields()
    -> anyhow::Result<()> {
        // Same hazard as the unknown-baseline regression test above, but
        // for a recorded `signaldb.schema.version` that isn't actually on
        // this chain (corrupted property, or a retired version name) rather
        // than an entirely absent one -- `version_chain` returns `None` for
        // this case, and `ensure_schema_current` must fall back to the same
        // untrusted, additions-only path instead of trusting a fabricated
        // "full chain from root" with removals enabled.
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_generic_test_table(&catalog, "traces").await?;
        let schemas_map = version_chain_fixture();
        let defs = defs_for(schemas_map.clone());

        // Table already has span_kind_number (v2-shaped) but is stamped
        // with a version name that doesn't exist in `schemas_map` at all.
        let v2 = defs.resolve_table_schema(&schemas_map, "physical-v2")?;
        apply_schema_migration(
            catalog.clone(),
            &identifier,
            &v2.fields,
            &[],
            "physical-v0-retired",
            false,
        )
        .await?;

        ensure_schema_current(
            catalog.clone(),
            &identifier,
            &defs,
            &schemas_map,
            "physical-v3",
        )
        .await?;

        let table = load_table(&catalog, &identifier).await?;
        let current = table.current_schema()?;
        assert!(
            field(current, "span_kind_number").is_some(),
            "field the table already had must survive an unrecognized-baseline migration"
        );
        assert!(field(current, "status_code_number").is_some());
        assert_eq!(
            table.metadata().properties.get(SCHEMA_VERSION_PROPERTY),
            Some(&"physical-v3".to_string())
        );
        Ok(())
    }

    /// Shorthand for an `add_promoted_attr_columns` entry.
    fn pa(
        level: AttributeLevel,
        key: &str,
        canonical: CanonicalType,
    ) -> (AttributeLevel, String, CanonicalType) {
        (level, key.to_string(), canonical)
    }

    /// Shorthand for a `remove_promoted_attr_columns` entry.
    fn pk(level: AttributeLevel, key: &str) -> (AttributeLevel, String) {
        (level, key.to_string())
    }

    #[test]
    fn promoted_attr_doc_round_trips_level_and_key() {
        let doc = promoted_attr_doc(AttributeLevel::Record, "http.method");
        assert_eq!(
            promoted_attr_origin(Some(&doc)),
            Some((AttributeLevel::Record, "http.method"))
        );
    }

    #[test]
    fn promoted_attr_origin_never_matches_a_label_doc_and_vice_versa() {
        let label = label_doc("env");
        assert_eq!(promoted_attr_origin(Some(&label)), None);

        let promoted = promoted_attr_doc(AttributeLevel::Resource, "env");
        assert_eq!(origin_key_of(Some(&promoted)), None);
    }

    #[tokio::test]
    async fn adds_typed_promoted_attr_columns_with_ids_after_nested_map_ids() -> anyhow::Result<()>
    {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_test_table(&catalog, "events").await?;

        let schema = add_promoted_attr_columns(
            catalog.clone(),
            &identifier,
            &[
                pa(AttributeLevel::Record, "count", CanonicalType::Int64),
                pa(AttributeLevel::Record, "ratio", CanonicalType::Float64),
                pa(AttributeLevel::Resource, "ready", CanonicalType::Bool),
                pa(AttributeLevel::Scope, "name", CanonicalType::String),
            ],
        )
        .await?;

        let count = field(&schema, "attr_record_count").expect("attr_record_count missing");
        assert_eq!(count.field_type, Type::Primitive(PrimitiveType::Long));
        assert!(!count.required);
        assert_eq!(
            promoted_attr_origin(count.doc.as_deref()),
            Some((AttributeLevel::Record, "count"))
        );
        assert_eq!(
            field(&schema, "attr_record_ratio").unwrap().field_type,
            Type::Primitive(PrimitiveType::Double)
        );
        assert_eq!(
            field(&schema, "attr_resource_ready").unwrap().field_type,
            Type::Primitive(PrimitiveType::Boolean)
        );
        assert_eq!(
            field(&schema, "attr_scope_name").unwrap().field_type,
            Type::Primitive(PrimitiveType::String)
        );

        // Ids continue after the map's nested key/value ids (4, 5), not
        // after the top-level maximum (3), and `last_column_id` matches.
        assert_eq!(count.id, 6);
        let table = load_table(&catalog, &identifier).await?;
        assert_eq!(table.metadata().last_column_id, 13);
        Ok(())
    }

    #[tokio::test]
    async fn promoted_attr_rerun_is_idempotent_and_commits_nothing() -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_test_table(&catalog, "events").await?;

        let attrs = [
            pa(AttributeLevel::Record, "count", CanonicalType::Int64),
            pa(AttributeLevel::Record, "count", CanonicalType::Int64),
        ];
        let first = add_promoted_attr_columns(catalog.clone(), &identifier, &attrs).await?;
        assert_eq!(
            first
                .fields()
                .iter()
                .filter(|f| f.name == "attr_record_count")
                .count(),
            1,
            "a key repeated within one call is added once"
        );
        let second = add_promoted_attr_columns(catalog.clone(), &identifier, &attrs).await?;
        assert_eq!(first, second, "re-run must return the same schema");

        let table = load_table(&catalog, &identifier).await?;
        assert_eq!(
            table.metadata().schemas.len(),
            2,
            "idempotent re-run must not add another schema"
        );
        Ok(())
    }

    #[tokio::test]
    async fn upgrades_existing_promotion_without_replacing_the_value_column() -> anyhow::Result<()>
    {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_test_table(&catalog, "events").await?;
        let mut fields: Vec<_> = base_schema_with_map().fields().iter().cloned().collect();
        let mut value = string_field(6, "attr_record_env", false);
        value.doc = Some(promoted_attr_doc(AttributeLevel::Record, "env"));
        fields.push(value.clone());
        commit_and_verify_schema(
            catalog.clone(),
            &identifier,
            Schema::from_struct_type(StructType::new(fields), 1, None),
            Some(6),
            "legacy promotion",
            &[],
            &[],
        )
        .await?;
        let upgraded = add_promoted_attr_columns(catalog.clone(), &identifier, &[]).await?;
        assert_eq!(field(&upgraded, "attr_record_env"), Some(&value));
        let flag = field(&upgraded, "__complete_attr_record_env").unwrap();
        assert_eq!(flag.field_type, Type::Primitive(PrimitiveType::Boolean));
        assert!(!flag.required);
        let table = load_table(&catalog, &identifier).await?;
        assert_eq!(
            table.metadata().properties["write.parquet.bloom-filter-enabled.column.attr_record_env"],
            "true"
        );
        Ok(())
    }

    #[tokio::test]
    async fn preexisting_field_with_a_different_origin_is_left_alone() -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_test_table(&catalog, "events").await?;

        // A field already occupies `attr_record_count`'s name, but carries
        // no promoted-attr origin doc at all -- collision guard territory.
        let table = load_table(&catalog, &identifier).await?;
        let current = table.current_schema()?;
        let mut fields: Vec<StructField> = current.fields().iter().cloned().collect();
        fields.push(string_field(10, "attr_record_count", false));
        let evolved = Schema::from_struct_type(StructType::new(fields), 1, None);
        catalog
            .clone()
            .update_table(CommitTable {
                identifier: identifier.clone(),
                requirements: vec![],
                updates: vec![
                    TableUpdate::AddSchema {
                        schema: evolved,
                        last_column_id: Some(10),
                    },
                    TableUpdate::SetCurrentSchema { schema_id: 1 },
                ],
            })
            .await?;

        let schema = add_promoted_attr_columns(
            catalog.clone(),
            &identifier,
            &[pa(AttributeLevel::Record, "count", CanonicalType::Int64)],
        )
        .await?;

        let untouched = field(&schema, "attr_record_count").expect("field must still exist");
        assert_eq!(
            untouched.field_type,
            Type::Primitive(PrimitiveType::String),
            "colliding field must not be retyped"
        );
        assert_eq!(untouched.doc, None, "colliding field's doc left alone");

        let table = load_table(&catalog, &identifier).await?;
        assert_eq!(
            table.metadata().schemas.len(),
            2,
            "no commit happens when every requested column collides"
        );
        Ok(())
    }

    #[tokio::test]
    async fn removes_promoted_attr_column_by_level_and_key_and_keeps_last_column_id()
    -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_test_table(&catalog, "events").await?;

        add_promoted_attr_columns(
            catalog.clone(),
            &identifier,
            &[
                pa(AttributeLevel::Record, "count", CanonicalType::Int64),
                pa(AttributeLevel::Resource, "count", CanonicalType::Int64),
            ],
        )
        .await?;

        let schema = remove_promoted_attr_columns(
            catalog.clone(),
            &identifier,
            &[pk(AttributeLevel::Record, "count")],
        )
        .await?;

        assert!(
            field(&schema, "attr_record_count").is_none(),
            "record-level column dropped"
        );
        assert!(
            field(&schema, "attr_resource_count").is_some(),
            "resource-level column for the same key kept"
        );

        let table = load_table(&catalog, &identifier).await?;
        assert_eq!(table.metadata().last_column_id, 9);
        assert!(field(&schema, "__complete_attr_record_count").is_none());
        assert!(
            !table
                .metadata()
                .properties
                .contains_key("write.parquet.bloom-filter-enabled.column.attr_record_count")
        );

        let re_added = add_promoted_attr_columns(
            catalog.clone(),
            &identifier,
            &[pa(AttributeLevel::Record, "count", CanonicalType::Int64)],
        )
        .await?;
        let readded = field(&re_added, "attr_record_count").expect("column re-added");
        assert_eq!(readded.id, 10, "re-added column must get a fresh id");
        Ok(())
    }

    #[tokio::test]
    async fn label_and_promoted_columns_for_the_same_key_coexist() -> anyhow::Result<()> {
        let manager = CatalogManager::new_in_memory().await?;
        let catalog = manager.catalog();
        let identifier = create_test_table(&catalog, "events").await?;

        add_label_columns(catalog.clone(), &identifier, &["env".to_string()]).await?;
        let schema = add_promoted_attr_columns(
            catalog.clone(),
            &identifier,
            &[pa(AttributeLevel::Resource, "env", CanonicalType::String)],
        )
        .await?;

        let label = field(&schema, "label_env").expect("label_env kept");
        let promoted = field(&schema, "attr_resource_env").expect("attr_resource_env added");
        assert_eq!(origin_key_of(label.doc.as_deref()), Some("env"));
        assert_eq!(
            origin_key_of(promoted.doc.as_deref()),
            None,
            "promoted-attr doc must never resolve as a label origin"
        );
        assert_eq!(
            promoted_attr_origin(label.doc.as_deref()),
            None,
            "label doc must never resolve as a promoted-attr origin"
        );
        assert_eq!(
            promoted_attr_origin(promoted.doc.as_deref()),
            Some((AttributeLevel::Resource, "env"))
        );

        let removed = remove_promoted_attr_columns(
            catalog.clone(),
            &identifier,
            &[pk(AttributeLevel::Resource, "env")],
        )
        .await?;
        assert!(
            field(&removed, "label_env").is_some(),
            "label column unaffected"
        );
        assert!(field(&removed, "attr_resource_env").is_none());
        Ok(())
    }
}
