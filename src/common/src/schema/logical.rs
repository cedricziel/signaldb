//! Canonical client-visible schema independent of physical Iceberg layout.

use std::collections::{HashMap, HashSet};

/// The level at which an attribute is attached to an OTel record.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    PartialOrd,
    Ord,
    serde::Serialize,
    serde::Deserialize,
    utoipa::ToSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum AttributeLevel {
    Resource,
    Scope,
    Record,
}

impl AttributeLevel {
    pub fn as_str(self) -> &'static str {
        match self {
            AttributeLevel::Resource => "resource",
            AttributeLevel::Scope => "scope",
            AttributeLevel::Record => "record",
        }
    }

    /// The inverse of [`as_str`](Self::as_str), for decoding a stored level
    /// column. `None` for anything else (callers map that to their own
    /// corruption error).
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "resource" => Some(AttributeLevel::Resource),
            "scope" => Some(AttributeLevel::Scope),
            "record" => Some(AttributeLevel::Record),
            _ => None,
        }
    }
}

/// The prefix a query uses to address attributes of `level` on `source`, or
/// `None` when the source has no such prefix. Mirrors the querier's
/// `SourcePlan::attr_prefixes` (a test there asserts they agree): the record
/// level carries the source's own qualifier (`log.`, `span.`, `profile.`,
/// `point.`), scope and resource are `scope.`/`resource.`. The prefix is
/// returned without its dot.
pub fn attribute_qualifier(source: &str, level: AttributeLevel) -> Option<&'static str> {
    let record = match source {
        "logs" => Some("log"),
        "traces" => Some("span"),
        "profiles" => Some("profile"),
        name if name == "metrics" || name.starts_with("metrics_") => Some("point"),
        _ => None,
    };
    let has_scope = matches!(source, "logs" | "traces" | "profiles");
    let has_resource = has_scope || source == "metrics" || source.starts_with("metrics_");
    match level {
        AttributeLevel::Record => record,
        AttributeLevel::Scope => has_scope.then_some("scope"),
        AttributeLevel::Resource => has_resource.then_some("resource"),
    }
}

/// Whether a query can address attributes of `level` on `source` at all.
/// Exemplars have one attribute container, read by its bare key.
pub fn level_is_addressable(source: &str, level: AttributeLevel) -> bool {
    attribute_qualifier(source, level).is_some()
        || (source == "exemplars" && level == AttributeLevel::Record)
}

/// The client-visible type of a logical field.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum LogicalType {
    String,
    Bool,
    Int64,
    Float64,
    TimestampNs,
    DurationNs,
    Bytes,
    AnyValue,
}

/// Whether predicates may address a field.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Filterability {
    Filterable,
    RetrievalOnly,
}

/// The semantic role of a logical field.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum LogicalFieldKind {
    Attribute,
    RecordMetadata,
    JoinKey,
    SignalDbDefined,
}

/// Stable identity for a logical field.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LogicalFieldId {
    pub source: String,
    pub level: Option<AttributeLevel>,
    pub name: String,
}

/// One client-visible field in the canonical schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogicalField {
    pub id: LogicalFieldId,
    pub value_type: LogicalType,
    pub filterability: Filterability,
    pub kind: LogicalFieldKind,
    pub non_native: bool,
}

impl LogicalField {
    pub fn attribute(
        source: &str,
        level: AttributeLevel,
        name: &str,
        value_type: LogicalType,
    ) -> Self {
        Self {
            id: LogicalFieldId {
                source: source.to_string(),
                level: Some(level),
                name: name.to_string(),
            },
            value_type,
            filterability: Filterability::Filterable,
            kind: LogicalFieldKind::Attribute,
            non_native: false,
        }
    }

    pub fn signaldb_resource_identity(source: &str) -> Self {
        Self {
            id: LogicalFieldId {
                source: source.to_string(),
                level: None,
                name: "resource.identity".to_string(),
            },
            value_type: LogicalType::String,
            filterability: Filterability::Filterable,
            kind: LogicalFieldKind::SignalDbDefined,
            non_native: true,
        }
    }

    pub fn record_metadata(source: &str, name: &str, value_type: LogicalType) -> Self {
        Self {
            id: LogicalFieldId {
                source: source.to_string(),
                level: None,
                name: name.to_string(),
            },
            value_type,
            filterability: Filterability::Filterable,
            kind: LogicalFieldKind::RecordMetadata,
            non_native: false,
        }
    }

    pub fn join_key(source: &str, name: &str) -> Self {
        Self {
            kind: LogicalFieldKind::JoinKey,
            ..Self::record_metadata(source, name, LogicalType::String)
        }
    }

    pub fn retrieval_only(mut self) -> Self {
        self.filterability = Filterability::RetrievalOnly;
        self
    }
}

/// Resolves logical fields without exposing physical storage names.
#[derive(Debug, Clone, Default)]
pub struct LogicalSchema {
    fields: HashMap<LogicalFieldId, LogicalField>,
    physical_names: HashSet<String>,
}

impl LogicalSchema {
    pub fn new(fields: impl IntoIterator<Item = LogicalField>) -> Self {
        Self {
            fields: fields
                .into_iter()
                .map(|field| (field.id.clone(), field))
                .collect(),
            physical_names: HashSet::new(),
        }
    }

    pub fn with_physical_names(
        mut self,
        names: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.physical_names = names.into_iter().map(Into::into).collect();
        self
    }

    /// Every registered logical field, in no particular order. Admin
    /// tooling iterates this to render the schema; query resolution goes
    /// through [`Self::resolve`] instead.
    pub fn fields(&self) -> impl Iterator<Item = &LogicalField> + '_ {
        self.fields.values()
    }

    pub fn is_physical_name(&self, name: &str) -> bool {
        self.physical_names.contains(name)
    }

    pub fn resolve(&self, source: &str, name: &str) -> Option<&LogicalField> {
        // A SignalDB-defined field (e.g. `resource.identity`) is registered
        // verbatim with `level: None`, including any dot it contains. Try
        // that exact identity first so the prefix-stripping rules below
        // never shadow it — those rules exist for OTel's own
        // `resource.`/`scope.`/`record.` qualifiers, not for names SignalDB
        // itself chose to dot.
        if let Some(field) = self.fields.get(&LogicalFieldId {
            source: source.to_string(),
            level: None,
            name: name.to_string(),
        }) {
            return Some(field);
        }

        let (level, name) = match name {
            value if let Some(name) = value.strip_prefix("resource.") => {
                (Some(AttributeLevel::Resource), name)
            }
            value if let Some(name) = value.strip_prefix("scope.") => {
                (Some(AttributeLevel::Scope), name)
            }
            value if let Some(name) = value.strip_prefix("record.") => {
                (Some(AttributeLevel::Record), name)
            }
            _ => (None, name),
        };

        if let Some(level) = level {
            return self.fields.get(&LogicalFieldId {
                source: source.to_string(),
                level: Some(level),
                name: name.to_string(),
            });
        }

        [
            AttributeLevel::Record,
            AttributeLevel::Scope,
            AttributeLevel::Resource,
        ]
        .into_iter()
        .find_map(|level| {
            self.fields.get(&LogicalFieldId {
                source: source.to_string(),
                level: Some(level),
                name: name.to_string(),
            })
        })
        .or_else(|| {
            self.fields.get(&LogicalFieldId {
                source: source.to_string(),
                level: None,
                name: name.to_string(),
            })
        })
    }

    /// The initial OTel-native surface shared by query and ingest. Physical
    /// realization is deliberately absent from this declaration.
    pub fn core() -> Self {
        let mut fields = vec![
            LogicalField::record_metadata("logs", "timestamp", LogicalType::TimestampNs),
            LogicalField::record_metadata("logs", "observed_timestamp", LogicalType::TimestampNs),
            LogicalField::record_metadata("logs", "severity_number", LogicalType::Int64),
            LogicalField::record_metadata("logs", "severity_text", LogicalType::String),
            LogicalField::record_metadata("logs", "trace_flags", LogicalType::Int64),
            LogicalField::record_metadata("logs", "event_name", LogicalType::String),
            LogicalField::record_metadata("logs", "dropped_attributes_count", LogicalType::Int64),
            // Filterable for string operators (`contains`/`regex`/`eq`/`ne`/
            // `exists`) since `ir-single-lowering` D6: every LogQL line
            // filter lowers to a predicate on `body`, and the IR is our own
            // query surface, not a fallback to a compat endpoint. Ordered/
            // numeric operators get no special allowance — `body` resolves
            // to `ValueType::String` like any other string field.
            LogicalField::record_metadata("logs", "body", LogicalType::AnyValue),
            LogicalField::record_metadata("traces", "dropped_attributes_count", LogicalType::Int64),
            LogicalField::record_metadata("traces", "dropped_events_count", LogicalType::Int64),
            LogicalField::record_metadata("traces", "dropped_links_count", LogicalType::Int64),
            LogicalField::record_metadata("traces", "parent_span_id", LogicalType::String),
            LogicalField::record_metadata(
                "traces",
                "start_time_unix_nano",
                LogicalType::TimestampNs,
            ),
            LogicalField::record_metadata("traces", "end_time_unix_nano", LogicalType::TimestampNs),
            LogicalField::record_metadata("traces", "span_kind", LogicalType::String),
            // Numeric OTel source of truth (issue #1208): span_kind/
            // status.code above remain derived display strings for query
            // ergonomics, computed at write time from these, never the
            // reverse.
            LogicalField::record_metadata("traces", "span_kind_number", LogicalType::Int64),
            LogicalField::record_metadata("traces", "status_code_number", LogicalType::Int64),
            LogicalField::record_metadata("traces", "status_message", LogicalType::String),
            LogicalField::record_metadata("traces", "is_root", LogicalType::Bool),
            LogicalField::record_metadata("traces", "trace_state", LogicalType::String),
            LogicalField::record_metadata("traces", "name", LogicalType::String),
            // The span's events list (name, timestamp, attributes per event),
            // as a JSON array. Retrieval-only like `body`: exception fields
            // are addressed via `exception.*`, not by filtering on the list.
            LogicalField::record_metadata("traces", "span_events", LogicalType::AnyValue)
                .retrieval_only(),
            // The span's links (trace_id, span_id, attributes per link), as a
            // JSON array. Retrieval-only: filter with `links.trace_id`,
            // `links.span_id` and `links.attributes.*` instead.
            LogicalField::record_metadata("traces", "span_links", LogicalType::AnyValue)
                .retrieval_only(),
            LogicalField::record_metadata("traces", "span.name", LogicalType::String),
            LogicalField::record_metadata("traces", "duration", LogicalType::DurationNs),
            LogicalField::record_metadata("traces", "duration_nano", LogicalType::DurationNs),
            LogicalField::record_metadata("traces", "status.code", LogicalType::String),
            LogicalField::record_metadata("metrics", "timestamp", LogicalType::TimestampNs),
            LogicalField::record_metadata("metrics", "metric.description", LogicalType::String),
            LogicalField::record_metadata("metrics", "metric.unit", LogicalType::String),
            LogicalField::attribute(
                "metrics",
                AttributeLevel::Scope,
                "name",
                LogicalType::String,
            ),
            LogicalField::record_metadata("metrics", "metric.name", LogicalType::String),
            LogicalField::record_metadata("metrics", "metric.value", LogicalType::Float64),
            LogicalField::record_metadata("metrics", "metric.type", LogicalType::String),
            LogicalField::record_metadata("metrics", "metric.temporality", LogicalType::Int64),
            LogicalField::record_metadata("metrics", "metric.monotonic", LogicalType::Bool),
            LogicalField::record_metadata("metrics", "metric.count", LogicalType::Int64),
            LogicalField::record_metadata("metrics", "metric.sum", LogicalType::Float64),
            LogicalField::record_metadata("metrics", "metric.min", LogicalType::Float64),
            LogicalField::record_metadata("metrics", "metric.max", LogicalType::Float64),
            LogicalField::record_metadata(
                "metrics",
                "metric.explicit_bounds",
                LogicalType::AnyValue,
            )
            .retrieval_only(),
            LogicalField::record_metadata("metrics", "metric.bucket_counts", LogicalType::AnyValue)
                .retrieval_only(),
            LogicalField::record_metadata("metrics", "metric.quantiles", LogicalType::AnyValue)
                .retrieval_only(),
            LogicalField::record_metadata(
                "metrics",
                "metric.quantile_values",
                LogicalType::AnyValue,
            )
            .retrieval_only(),
            LogicalField::record_metadata("exemplars", "timestamp", LogicalType::TimestampNs),
            LogicalField::join_key("exemplars", "trace.id"),
            LogicalField::join_key("exemplars", "span.id"),
            LogicalField::record_metadata("exemplars", "metric.name", LogicalType::String),
            LogicalField::record_metadata("exemplars", "metric.type", LogicalType::String),
            LogicalField::record_metadata("exemplars", "series.id", LogicalType::String),
            LogicalField::record_metadata("exemplars", "exemplar.value", LogicalType::Float64),
            LogicalField::record_metadata(
                "exemplars",
                "exemplar.filtered_attributes",
                LogicalType::AnyValue,
            )
            .retrieval_only(),
            // Profiles: the summary row's own time column. Every scalar
            // source registers its primary timestamp (logs `timestamp`,
            // traces `start_time_unix_nano`) so a cross-signal "last seen"
            // aggregate — `max(timestamp)` — has the same shape everywhere
            // (#1205); the remaining profile scalars still resolve through
            // the planner's alias table.
            LogicalField::record_metadata("profiles", "timestamp", LogicalType::TimestampNs),
        ];
        fields.push(LogicalField::attribute(
            "metrics",
            AttributeLevel::Resource,
            "service.name",
            LogicalType::String,
        ));
        fields.push(LogicalField::signaldb_resource_identity("metrics"));
        fields.push(LogicalField::signaldb_resource_identity("profiles"));
        fields.push(LogicalField::signaldb_resource_identity("exemplars"));
        fields.push(LogicalField::attribute(
            "exemplars",
            AttributeLevel::Resource,
            "service.name",
            LogicalType::String,
        ));
        // A record's whole attribute bag per OTel scope, as one map value.
        // Retrieval-only: individual attributes are addressed by name (with
        // an optional scope qualifier); the bag itself is not a predicate
        // operand.
        for (source, record_scope) in [
            ("logs", "log"),
            ("traces", "span"),
            ("profiles", "profile"),
            ("metrics", "point"),
        ] {
            // The record-level bag keeps the source's own qualifier
            // (`log.`/`span.`/`profile.`); `scope.`/`resource.` are the
            // schema's attribute levels, so those two are level attributes
            // named `attributes`.
            fields.push(
                LogicalField::record_metadata(
                    source,
                    &format!("{record_scope}.attributes"),
                    LogicalType::AnyValue,
                )
                .retrieval_only(),
            );
            for level in [AttributeLevel::Scope, AttributeLevel::Resource] {
                fields.push(
                    LogicalField::attribute(source, level, "attributes", LogicalType::AnyValue)
                        .retrieval_only(),
                );
            }
        }
        for source in ["logs", "traces"] {
            fields.push(LogicalField::join_key(source, "trace_id"));
            fields.push(LogicalField::join_key(source, "span_id"));
            fields.push(LogicalField::signaldb_resource_identity(source));
            fields.push(LogicalField::attribute(
                source,
                AttributeLevel::Resource,
                "service.name",
                LogicalType::String,
            ));
            fields.push(LogicalField::attribute(
                source,
                AttributeLevel::Resource,
                "schema_url",
                LogicalType::String,
            ));
            fields.push(LogicalField::attribute(
                source,
                AttributeLevel::Scope,
                "name",
                LogicalType::String,
            ));
            fields.push(LogicalField::attribute(
                source,
                AttributeLevel::Scope,
                "version",
                LogicalType::String,
            ));
            fields.push(LogicalField::attribute(
                source,
                AttributeLevel::Scope,
                "schema_url",
                LogicalType::String,
            ));
        }
        Self::new(fields)
    }

    /// Version of the client-visible logical schema. Bump this and
    /// `logical_schema_version` in `schemas.toml` together whenever
    /// `core()`'s field set changes; `tests::FIELD_SET_FINGERPRINT` fails
    /// until you do.
    pub const VERSION: &'static str = "otel-2026-10";
}

#[cfg(test)]
mod tests {

    #[test]
    fn qualifiers_are_source_aware() {
        use AttributeLevel::{Record, Resource, Scope};
        assert_eq!(attribute_qualifier("logs", Record), Some("log"));
        assert_eq!(attribute_qualifier("traces", Record), Some("span"));
        assert_eq!(attribute_qualifier("profiles", Record), Some("profile"));
        assert_eq!(attribute_qualifier("metrics", Record), Some("point"));
        assert_eq!(attribute_qualifier("logs", Scope), Some("scope"));
        assert_eq!(attribute_qualifier("metrics", Scope), None);
        assert_eq!(attribute_qualifier("metrics", Resource), Some("resource"));
        assert_eq!(attribute_qualifier("exemplars", Record), None);
        assert!(level_is_addressable("exemplars", Record));
        assert!(!level_is_addressable("exemplars", Resource));
        assert!(!level_is_addressable("metrics", Scope));
    }
    use super::*;

    #[test]
    fn unqualified_attributes_shadow_scope_then_resource() {
        let schema = LogicalSchema::new([
            LogicalField::attribute(
                "logs",
                AttributeLevel::Resource,
                "service.name",
                LogicalType::String,
            ),
            LogicalField::attribute(
                "logs",
                AttributeLevel::Scope,
                "service.name",
                LogicalType::Int64,
            ),
            LogicalField::attribute(
                "logs",
                AttributeLevel::Record,
                "service.name",
                LogicalType::Bool,
            ),
        ]);

        assert_eq!(
            schema.resolve("logs", "service.name").unwrap().value_type,
            LogicalType::Bool
        );
        assert_eq!(
            schema
                .resolve("logs", "scope.service.name")
                .unwrap()
                .value_type,
            LogicalType::Int64
        );
        assert_eq!(
            schema
                .resolve("logs", "resource.service.name")
                .unwrap()
                .value_type,
            LogicalType::String
        );
    }

    #[test]
    fn structured_values_are_retrievable_but_not_filterable() {
        let field = LogicalField::attribute(
            "logs",
            AttributeLevel::Record,
            "http.request.header",
            LogicalType::AnyValue,
        )
        .retrieval_only();

        assert_eq!(field.filterability, Filterability::RetrievalOnly);
    }

    #[test]
    fn resource_identity_is_explicitly_non_native() {
        let field = LogicalField::signaldb_resource_identity("logs");

        assert_eq!(field.kind, LogicalFieldKind::SignalDbDefined);
        assert!(field.non_native);
    }

    /// #1340: `resource.identity` is declared with `level: None` and a dot
    /// in its own name. The generic `resource.`/`scope.`/`record.`
    /// prefix-stripping in `resolve` must not shadow that exact identity —
    /// it used to strip `resource.` and look for a Resource-level attribute
    /// named `identity`, which doesn't exist, so a field discovery
    /// advertised could never actually be resolved.
    #[test]
    fn resource_identity_resolves_on_every_source_that_declares_it() {
        let schema = LogicalSchema::core();

        for source in ["logs", "traces", "metrics", "profiles"] {
            let field = schema
                .resolve(source, "resource.identity")
                .unwrap_or_else(|| panic!("{source}.resource.identity should resolve"));
            assert_eq!(field.kind, LogicalFieldKind::SignalDbDefined, "{source}");
            assert_eq!(field.id.name, "resource.identity", "{source}");
        }
    }

    #[test]
    fn resource_service_name_still_resolves_after_resource_identity_fix() {
        let schema = LogicalSchema::core();

        for source in ["logs", "traces"] {
            let field = schema
                .resolve(source, "resource.service.name")
                .unwrap_or_else(|| panic!("{source}.resource.service.name should resolve"));
            assert_eq!(field.value_type, LogicalType::String, "{source}");
            assert_eq!(field.kind, LogicalFieldKind::Attribute, "{source}");
        }
    }

    #[test]
    fn core_schema_exposes_log_metadata_and_trace_join_keys() {
        let schema = LogicalSchema::core();

        assert_eq!(
            schema
                .resolve("logs", "dropped_attributes_count")
                .unwrap()
                .kind,
            LogicalFieldKind::RecordMetadata
        );
        assert_eq!(
            schema.resolve("logs", "body").unwrap().filterability,
            Filterability::Filterable,
            "body is filterable for string operators (ir-single-lowering D6)"
        );
        assert_eq!(
            schema
                .resolve("traces", "span_events")
                .unwrap()
                .filterability,
            Filterability::RetrievalOnly,
            "span_events (the whole events list) stays retrieval-only"
        );
        assert_eq!(
            schema.resolve("traces", "trace_id").unwrap().kind,
            LogicalFieldKind::JoinKey
        );
        assert_eq!(
            schema
                .resolve("traces", "span_kind_number")
                .unwrap()
                .value_type,
            LogicalType::Int64
        );
        assert_eq!(
            schema
                .resolve("traces", "status_code_number")
                .unwrap()
                .value_type,
            LogicalType::Int64
        );
        assert_eq!(
            schema.resolve("logs", "service.name").unwrap().value_type,
            LogicalType::String
        );
    }

    /// Every scalar source has a logical `timestamp` (#1205): metrics and
    /// profiles used to leave theirs unregistered, so it was only reachable
    /// as a (rejected) physical column name.
    #[test]
    fn core_schema_registers_timestamp_for_every_source() {
        let schema = LogicalSchema::core();
        for (source, name) in [
            ("logs", "timestamp"),
            ("traces", "start_time_unix_nano"),
            ("metrics", "timestamp"),
            ("profiles", "timestamp"),
        ] {
            let field = schema
                .resolve(source, name)
                .unwrap_or_else(|| panic!("{source}.{name} is registered"));
            assert_eq!(field.value_type, LogicalType::TimestampNs, "{source}");
            assert_eq!(field.kind, LogicalFieldKind::RecordMetadata, "{source}");
        }
    }

    #[test]
    fn metrics_is_one_model_with_type_temporality_and_monotonicity_as_fields() {
        let schema = LogicalSchema::core();
        let expect = |name: &str, value_type, filterability| {
            let field = schema
                .resolve("metrics", name)
                .unwrap_or_else(|| panic!("metrics.{name} is registered"));
            assert_eq!(field.value_type, value_type, "{name}");
            assert_eq!(field.filterability, filterability, "{name}");
            assert_eq!(field.kind, LogicalFieldKind::RecordMetadata, "{name}");
        };
        for (name, value_type) in [
            ("metric.type", LogicalType::String),
            ("metric.temporality", LogicalType::Int64),
            ("metric.monotonic", LogicalType::Bool),
            ("metric.count", LogicalType::Int64),
            ("metric.sum", LogicalType::Float64),
            ("metric.min", LogicalType::Float64),
            ("metric.max", LogicalType::Float64),
        ] {
            expect(name, value_type, Filterability::Filterable);
        }
        for name in [
            "metric.explicit_bounds",
            "metric.bucket_counts",
            "metric.quantiles",
            "metric.quantile_values",
        ] {
            expect(name, LogicalType::AnyValue, Filterability::RetrievalOnly);
        }
    }

    #[test]
    fn exemplars_expose_trace_correlation_keys_and_the_owning_metric() {
        let schema = LogicalSchema::core();
        let field = |name: &str| {
            schema
                .resolve("exemplars", name)
                .unwrap_or_else(|| panic!("exemplars.{name} is registered"))
        };
        for name in ["trace.id", "span.id"] {
            assert_eq!(field(name).kind, LogicalFieldKind::JoinKey, "{name}");
        }
        for (name, value_type) in [
            ("timestamp", LogicalType::TimestampNs),
            ("metric.name", LogicalType::String),
            ("metric.type", LogicalType::String),
            ("series.id", LogicalType::String),
            ("exemplar.value", LogicalType::Float64),
        ] {
            assert_eq!(field(name).value_type, value_type, "{name}");
        }
        assert_eq!(
            field("exemplar.filtered_attributes").filterability,
            Filterability::RetrievalOnly
        );
        assert_eq!(
            field("resource.identity").kind,
            LogicalFieldKind::SignalDbDefined
        );
    }

    #[test]
    fn fields_iterates_every_registered_field_and_agrees_with_resolve() {
        let schema = LogicalSchema::core();
        let all: Vec<_> = schema.fields().collect();

        assert!(
            all.len() > 10,
            "expected many registered fields, got {}",
            all.len()
        );
        // A level-prefixed field must resolve back to itself via its own
        // qualified name — the iterator and the resolver read the same map,
        // and a prefix pins the lookup unambiguously.
        //
        // An unprefixed (`level: None`) field has no such guarantee: bare
        // lookup falls back through Record/Scope/Resource attributes first
        // (see `resolve`), so a same-named attribute at one of those levels
        // shadows it. That's a real ambiguity in the registered schema, not
        // a bug in `fields()` or `resolve()` — e.g. traces registers both a
        // `RecordMetadata` "name" (the span's own name) and a `Scope`-level
        // "name" attribute (the instrumentation scope's name); bare `name`
        // resolves to the latter.
        for field in all {
            let Some(level) = field.id.level else {
                continue;
            };
            let name = format!("{}.{}", level.as_str(), field.id.name);
            assert_eq!(schema.resolve(&field.id.source, &name), Some(field));
        }
    }

    const FIELD_SET_FINGERPRINT: &str =
        "d0553a79f01a2be14888ad04899f083f3cf368af992f2f129b2b00bfcfddef16";

    fn fingerprint() -> String {
        use sha2::{Digest, Sha256};

        let mut rendered: Vec<String> = LogicalSchema::core()
            .fields
            .values()
            .map(|field| {
                format!(
                    "{}|{:?}|{}|{:?}|{:?}|{:?}",
                    field.id.source,
                    field.id.level,
                    field.id.name,
                    field.value_type,
                    field.filterability,
                    field.kind
                )
            })
            .collect();
        rendered.sort();
        hex::encode(Sha256::digest(rendered.join("\n").as_bytes()))
    }

    #[test]
    fn logical_schema_version_matches_schemas_toml() {
        let defs = crate::schema::schema_parser::SchemaDefinitions::from_toml(
            crate::schema::SCHEMA_DEFINITIONS_TOML,
        )
        .unwrap();

        assert_eq!(LogicalSchema::VERSION, defs.logical_schema_version());
    }

    #[test]
    fn logical_schema_fingerprint_is_pinned() {
        assert_eq!(
            fingerprint(),
            FIELD_SET_FINGERPRINT,
            "LogicalSchema::core()'s field set changed. Bump LogicalSchema::VERSION and \
             logical_schema_version in schemas.toml, then update \
             FIELD_SET_FINGERPRINT to the value this assertion reports."
        );
    }

    #[test]
    fn physical_realization_names_are_not_logical_fields() {
        let schema =
            LogicalSchema::core().with_physical_names(["log_attributes", "label_service_name"]);

        assert!(schema.resolve("logs", "log_attributes").is_none());
        assert!(schema.is_physical_name("log_attributes"));
        assert!(schema.is_physical_name("label_service_name"));
    }

    /// The logical schema carries no physical encoding, so one join key means
    /// the same kind, type and filterability on both sources.
    #[test]
    fn trace_id_and_span_id_are_the_same_join_key_across_traces_and_logs() {
        let schema = LogicalSchema::core();

        for name in ["trace_id", "span_id"] {
            let traces_field = schema
                .resolve("traces", name)
                .unwrap_or_else(|| panic!("traces.{name} should resolve"));
            let logs_field = schema
                .resolve("logs", name)
                .unwrap_or_else(|| panic!("logs.{name} should resolve"));
            assert_eq!(
                traces_field.kind,
                LogicalFieldKind::JoinKey,
                "traces.{name}"
            );
            assert_eq!(logs_field.kind, LogicalFieldKind::JoinKey, "logs.{name}");
            assert_eq!(
                traces_field.value_type, logs_field.value_type,
                "{name} must carry the same logical type on both sources"
            );
            assert_eq!(
                traces_field.filterability, logs_field.filterability,
                "{name} must be equally filterable on both sources"
            );
        }
    }

    #[test]
    fn otlp_record_metadata_is_registered_with_its_declared_type() {
        let schema = LogicalSchema::core();

        for (source, name, expected_type) in [
            ("logs", "dropped_attributes_count", LogicalType::Int64),
            ("traces", "dropped_attributes_count", LogicalType::Int64),
            ("logs", "severity_number", LogicalType::Int64),
            ("logs", "observed_timestamp", LogicalType::TimestampNs),
            ("logs", "trace_flags", LogicalType::Int64),
            ("logs", "event_name", LogicalType::String),
            ("logs", "body", LogicalType::AnyValue),
        ] {
            let field = schema
                .resolve(source, name)
                .unwrap_or_else(|| panic!("{source}.{name} should be registered"));
            assert_eq!(field.value_type, expected_type, "{source}.{name}");
            assert_eq!(
                field.kind,
                LogicalFieldKind::RecordMetadata,
                "{source}.{name}"
            );
        }
    }
}
