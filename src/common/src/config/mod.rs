use std::collections::HashMap;
use std::time::Duration;
use std::{error::Error, fmt};

use serde::{Deserialize, Serialize};

use figment::{
    Figment,
    providers::{Env, Format, Serialized, Toml},
};

use crate::schema::logical::{AttributeLevel, LogicalFieldId};
use crate::schema::type_authority::CanonicalType;
use crate::storage::is_in_memory_storage_dsn;

use once_cell::sync::OnceCell;

pub static CONFIG: OnceCell<Configuration> = OnceCell::new();

/// Redact credentials in a DSN for safe logging:
/// `scheme://user:pass@host/db` becomes `scheme://***@host/db`.
/// Drop the entire query and fragment, since driver-specific parameters
/// can contain credentials even when there is no userinfo.
pub fn redact_dsn(dsn: &str) -> String {
    let (base, options) = dsn.split_once(['?', '#']).unwrap_or((dsn, ""));
    let Some((scheme, rest)) = base.split_once("://") else {
        return base.to_string();
    };
    // An unescaped delimiter in a password and an @ in a query value
    // are ambiguous. Either side could contain part of the credential.
    if options.contains('@') {
        return format!("{scheme}://***");
    }
    if let Some((_, tail)) = rest.rsplit_once('@') {
        return format!("{scheme}://***@{tail}");
    }
    base.to_string()
}

pub use crate::retention::RetentionConfig;

/// Attribute auto-promotion at compaction rewrite (epic #737, #734).
///
/// The compactor's analyzer already computes per-key presence and
/// approximate cardinality and persists them (with the querier's
/// query-demand counters) to the catalog's `attribute_stats` table. This
/// config drives the promotion/demotion decision on top of those stats.
/// With `dry_run = true` (default) decisions are only logged.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AttrPromotionConfig {
    /// Enable the promotion decision pass (dry-run by default).
    #[serde(default)]
    pub enabled: bool,

    /// Log decisions without changing any schema (safe default).
    #[serde(default = "default_true")]
    pub dry_run: bool,

    /// Per-table width shared by promoted attributes and labels, including pins.
    #[serde(default = "default_attr_promotion_max_labels")]
    pub max_labels_per_table: usize,

    /// Minimum fraction of rows a key must appear in to be promotable.
    #[serde(default = "default_attr_promotion_min_presence")]
    pub min_presence: f64,

    /// Minimum accumulated query-demand hits for a key to be promotable.
    #[serde(default = "default_attr_promotion_min_query_hits")]
    pub min_query_hits: i64,

    /// Consecutive over-threshold analyzer cycles required before a key is
    /// promoted (hysteresis).
    #[serde(default = "default_attr_promotion_streak")]
    pub promote_streak: i64,

    /// Consecutive query-free rewrites before dropping an unpinned legacy label.
    #[serde(default = "default_attr_promotion_streak")]
    pub demote_streak: i64,

    /// Maximum promotions per rewrite cycle.
    #[serde(default = "default_attr_promotion_max_per_cycle")]
    pub max_promotions_per_cycle: usize,

    /// How long a promoted `attr_<level>_<key>` column may go unqueried
    /// before it's demoted (folded back into the typed map on the next
    /// compaction). `0s` disables idle demotion; over-budget demotion still
    /// applies regardless of this setting.
    #[serde(
        with = "humantime_serde",
        default = "default_attr_promotion_demote_after_idle"
    )]
    pub demote_after_idle: Duration,

    /// Per-tenant budgets keyed by tenant ID.
    #[serde(default)]
    pub tenant_overrides: HashMap<String, TenantAttrPromotionConfig>,
}

/// A tenant's budget and any dataset-specific exceptions.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TenantAttrPromotionConfig {
    #[serde(flatten)]
    pub budget: AttrPromotionOverrides,
    #[serde(default)]
    pub dataset_overrides: HashMap<String, AttrPromotionOverrides>,
}

/// Each omitted setting inherits independently from the enclosing scope.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AttrPromotionOverrides {
    pub max_labels_per_table: Option<usize>,
    pub max_promotions_per_cycle: Option<usize>,
    pub promote_streak: Option<i64>,
    pub demote_streak: Option<i64>,
}

impl AttrPromotionConfig {
    /// Resolve the policy for one rewrite without copying the override maps.
    pub fn for_dataset(&self, tenant_id: &str, dataset_id: &str) -> Self {
        let mut policy = Self {
            tenant_overrides: HashMap::new(),
            ..*self
        };
        if let Some(tenant) = self.tenant_overrides.get(tenant_id) {
            policy.apply_budget(&tenant.budget);
            if let Some(dataset) = tenant.dataset_overrides.get(dataset_id) {
                policy.apply_budget(dataset);
            }
        }
        policy
    }

    fn apply_budget(&mut self, budget: &AttrPromotionOverrides) {
        self.max_labels_per_table = budget
            .max_labels_per_table
            .unwrap_or(self.max_labels_per_table);
        self.max_promotions_per_cycle = budget
            .max_promotions_per_cycle
            .unwrap_or(self.max_promotions_per_cycle);
        self.demote_streak = budget.demote_streak.unwrap_or(self.demote_streak);
        self.promote_streak = budget.promote_streak.unwrap_or(self.promote_streak);
    }
}

impl Default for AttrPromotionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            dry_run: true,
            max_labels_per_table: default_attr_promotion_max_labels(),
            min_presence: default_attr_promotion_min_presence(),
            min_query_hits: default_attr_promotion_min_query_hits(),
            promote_streak: default_attr_promotion_streak(),
            demote_streak: default_attr_promotion_streak(),
            max_promotions_per_cycle: default_attr_promotion_max_per_cycle(),
            demote_after_idle: default_attr_promotion_demote_after_idle(),
            tenant_overrides: HashMap::new(),
        }
    }
}

fn default_attr_promotion_max_labels() -> usize {
    32
}

fn default_attr_promotion_min_presence() -> f64 {
    0.005
}

fn default_attr_promotion_min_query_hits() -> i64 {
    1
}

fn default_attr_promotion_streak() -> i64 {
    3
}

fn default_attr_promotion_max_per_cycle() -> usize {
    4
}

fn default_attr_promotion_demote_after_idle() -> Duration {
    Duration::from_secs(7 * 24 * 3600) // 7 days
}

/// Orphan file cleanup configuration for compactor (Phase 3).
/// This is a lightweight config-only version that matches the full OrphanCleanupConfig
/// in the compactor crate but lives in common for TOML/env deserialization.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OrphanCleanupConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_grace_period_hours")]
    pub grace_period_hours: u64,
    #[serde(default = "default_cleanup_interval_hours")]
    pub cleanup_interval_hours: u64,
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    #[serde(default = "default_orphan_dry_run")]
    pub dry_run: bool,

    /// Maximum estimated live file count before orphan cleanup is skipped.
    ///
    /// If the manifest list metadata indicates more than this many live files,
    /// orphan cleanup is skipped with a warning to avoid excessive memory use.
    /// Set to 0 to disable the cap (not recommended for production).
    ///
    /// Default: 500_000
    ///
    /// Env: SIGNALDB__COMPACTOR__ORPHAN_CLEANUP__MAX_LIVE_FILES_THRESHOLD
    #[serde(default = "default_max_live_files_threshold")]
    pub max_live_files_threshold: usize,
}

fn default_grace_period_hours() -> u64 {
    24
}

fn default_cleanup_interval_hours() -> u64 {
    24
}

fn default_batch_size() -> usize {
    1000
}

fn default_orphan_dry_run() -> bool {
    false
}

fn default_max_live_files_threshold() -> usize {
    500_000
}

fn default_max_candidates_per_cycle() -> usize {
    20
}

fn default_partition_lateness() -> Duration {
    Duration::from_secs(600)
}

fn default_compactor_memory_limit_mb() -> usize {
    512
}

fn default_compactor_target_partitions() -> usize {
    1
}

fn default_value_sketch_size() -> usize {
    100
}

fn default_max_partition_input_mb() -> u64 {
    2048
}

fn default_compactor_scan_batch_size() -> usize {
    1024
}

fn default_sort_spill_reservation_mb() -> u64 {
    10
}

fn default_max_per_tenant() -> usize {
    5
}

fn default_lease_ttl_seconds() -> u64 {
    300 // 5 minutes
}

impl Default for OrphanCleanupConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            grace_period_hours: default_grace_period_hours(),
            cleanup_interval_hours: default_cleanup_interval_hours(),
            batch_size: default_batch_size(),
            dry_run: default_orphan_dry_run(),
            max_live_files_threshold: default_max_live_files_threshold(),
        }
    }
}

impl OrphanCleanupConfig {
    /// Get the cleanup interval as a Duration.
    pub fn cleanup_interval(&self) -> Duration {
        Duration::from_secs(self.cleanup_interval_hours * 3600)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StorageConfig {
    /// DSN for the storage backend (e.g., file:///path/to/storage, memory://, s3://bucket/prefix)
    pub dsn: String,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            dsn: "memory://".to_string(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DatabaseConfig {
    pub dsn: String,
}

impl Default for DatabaseConfig {
    fn default() -> Self {
        Self {
            dsn: String::from("sqlite://.data/signaldb.db"),
        }
    }
}

impl DatabaseConfig {
    /// Create an in-memory database configuration for monolithic mode
    pub fn in_memory() -> Self {
        Self {
            dsn: String::from("sqlite::memory:"),
        }
    }
}

/// Configuration for service discovery (Catalog)
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DiscoveryConfig {
    /// Data source name for the Catalog (PostgreSQL or SQLite DSN)
    pub dsn: String,
    /// Interval at which to send heartbeats to the Catalog
    #[serde(with = "humantime_serde")]
    pub heartbeat_interval: Duration,
    /// Interval at which to poll the Catalog for updates
    #[serde(with = "humantime_serde")]
    pub poll_interval: Duration,
    /// Time-to-live for service entries before they are considered stale
    #[serde(with = "humantime_serde")]
    pub ttl: Duration,
}

impl Default for DiscoveryConfig {
    fn default() -> Self {
        Self {
            dsn: String::from("sqlite::memory:"),
            heartbeat_interval: Duration::from_secs(30),
            poll_interval: Duration::from_secs(60),
            ttl: Duration::from_secs(300),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WalConfig {
    /// Directory where WAL files are stored
    pub wal_dir: String,
    /// Maximum size of a single WAL segment in bytes
    pub max_segment_size: u64,
    /// Maximum number of entries in memory buffer before forcing flush
    pub max_buffer_entries: usize,
    /// Maximum time to wait before forcing flush
    #[serde(with = "humantime_serde")]
    pub flush_interval: Duration,
    /// Maximum size in bytes to buffer before flushing to object store
    pub max_buffer_size_bytes: usize,
    /// Soft cap on WAL instances the [`crate::wal::manager::WalManager`]
    /// cache holds at once, per service. On a cache miss the manager tries
    /// to evict its least-recently-appended, fully drained, unreferenced WAL
    /// to make room; if nothing qualifies the write proceeds over the cap
    /// rather than failing. `0` disables the cap (unbounded).
    ///
    /// Sized against descriptor cost: each open WAL holds 3 file
    /// descriptors, so the default of 256 implies 256 × 3 + 128 (reserved
    /// for listeners, the object store, the catalog, Flight connections) =
    /// 896, comfortably under the common 1024 `RLIMIT_NOFILE` soft limit. On
    /// a raised limit, a reasonable cap is `(soft_limit − 128) / 3`.
    ///
    /// Environment: `SIGNALDB__WAL__MAX_INSTANCES`.
    #[serde(default = "default_wal_max_instances")]
    pub max_instances: usize,
    /// How long a dead-lettered entry (`<wal_dir>/.../dead-letter/`) is kept
    /// before the retention sweep deletes its marker and payload. `0s`
    /// disables the sweep.
    ///
    /// A dead-letter pair is not a live-data retention concern — those are
    /// governed by `[compactor.retention]` once a batch actually lands in a
    /// table — it is an unclaimed backlog that grows without bound until an
    /// operator notices (#1494: 45k rejected entries, 493 MB, sat for a month
    /// with nothing reporting or expiring them). The default matches the
    /// signal retention default so a schema-rejection burst does not outlive
    /// the data it would have produced.
    ///
    /// Environment: `SIGNALDB__WAL__DEAD_LETTER_RETENTION`.
    #[serde(with = "humantime_serde", default = "default_dead_letter_retention")]
    pub dead_letter_retention: Duration,
}

fn default_wal_max_instances() -> usize {
    crate::wal::manager::WalManager::DEFAULT_MAX_INSTANCES
}

/// Default for [`WalConfig::dead_letter_retention`] and the fallback used by
/// callers that read `[wal]` off the process-global `CONFIG` (which may be
/// unset in a test or an early-startup code path).
pub fn default_dead_letter_retention() -> Duration {
    Duration::from_secs(30 * 24 * 3600) // 30 days
}

impl WalConfig {
    /// Resolve the effective WAL directory for a service.
    ///
    /// Precedence:
    /// 1. `override_dir` — a service-specific override pointing at the full
    ///    service directory (from `ACCEPTOR_WAL_DIR` / `WRITER_WAL_DIR` or a
    ///    `--wal-dir` CLI flag) wins outright.
    /// 2. Otherwise `[wal].wal_dir` with the service name appended, e.g.
    ///    `.data/wal/acceptor`. Tenant/dataset/signal subdirectories are
    ///    created below this path at runtime.
    pub fn wal_dir_for_service(
        &self,
        service: &str,
        override_dir: Option<std::path::PathBuf>,
    ) -> std::path::PathBuf {
        override_dir.unwrap_or_else(|| std::path::Path::new(&self.wal_dir).join(service))
    }
}

impl Default for WalConfig {
    fn default() -> Self {
        Self {
            wal_dir: ".data/wal".to_string(),
            max_segment_size: 64 * 1024 * 1024, // 64MB
            max_buffer_entries: 1000,
            flush_interval: Duration::from_secs(30),
            max_buffer_size_bytes: 128 * 1024 * 1024, // 128MB
            max_instances: default_wal_max_instances(),
            dead_letter_retention: default_dead_letter_retention(),
        }
    }
}

/// Acceptor transport limits (change: acceptor-transport-hardening).
///
/// Both the OTLP/HTTP body limit and the OTLP/gRPC decode limit are driven
/// from this single value, so raising it for large payloads (e.g. profiles)
/// is one decision rather than two limits that can drift apart. Axum's
/// undocumented 2 MiB default and tonic's 4 MiB default are both too small
/// for the WAL's own segment tuning (`[wal]`), which expects up to 256 MiB
/// profile segments; this makes the ceiling explicit instead of inherited.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct AcceptorConfig {
    /// Maximum decoded request body size, in bytes, accepted on any OTLP/HTTP
    /// or Prometheus remote_write ingest route, and the equivalent
    /// `max_decoding_message_size` applied to every OTLP/gRPC service. This
    /// limit applies to the *decoded* body — see the gzip/zstd decompression
    /// note on the OTLP/HTTP routers for why.
    /// Env: SIGNALDB__ACCEPTOR__MAX_REQUEST_BODY_BYTES
    pub max_request_body_bytes: u64,
    /// How long this acceptor remembers a durably accepted batch so a
    /// client's byte-identical resend (an exporter retrying after its own
    /// timeout) returning to it is retired without forwarding it; see the
    /// acceptor's `retry_dedup` module. A cheap first line only: the writer
    /// dedups resends across acceptors and restarts
    /// (`[writer].ingest_dedup_window`). Default 5m, the OpenTelemetry
    /// Collector's retry horizon. `0s` disables this cache.
    /// Env: SIGNALDB__ACCEPTOR__RETRY_DEDUP_WINDOW
    #[serde(with = "humantime_serde")]
    pub retry_dedup_window: Duration,
    /// Per-record attribute guardrails applied at ingest to every signal on
    /// both OTLP transports. TOML section: `[acceptor.attribute_limits]`.
    pub attribute_limits: AttributeLimits,
}

impl Default for AcceptorConfig {
    fn default() -> Self {
        Self {
            max_request_body_bytes: 64 * 1024 * 1024, // 64MB
            retry_dedup_window: Duration::from_secs(300),
            attribute_limits: AttributeLimits::default(),
        }
    }
}

/// Limits on one OTLP attribute list (resource, scope, or record). An
/// attribute past a limit is dropped and counted in the owning message's
/// `dropped_attributes_count`.
#[derive(Deserialize, Serialize, Clone, Debug, PartialEq, Eq)]
#[serde(default)]
pub struct AttributeLimits {
    /// Maximum attributes kept per list; later ones are dropped.
    /// Env: SIGNALDB__ACCEPTOR__ATTRIBUTE_LIMITS__MAX_ATTRIBUTES
    pub max_attributes: usize,
    /// Attributes whose key is longer than this many bytes are dropped.
    /// Env: SIGNALDB__ACCEPTOR__ATTRIBUTE_LIMITS__MAX_KEY_BYTES
    pub max_key_bytes: usize,
    /// Attributes whose value is longer than this many bytes are dropped
    /// (strings and bytes by length, arrays and kvlists by encoded size).
    /// Env: SIGNALDB__ACCEPTOR__ATTRIBUTE_LIMITS__MAX_VALUE_BYTES
    pub max_value_bytes: usize,
}

impl Default for AttributeLimits {
    fn default() -> Self {
        Self {
            max_attributes: 512,
            max_key_bytes: 256,
            max_value_bytes: 4096,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CompactorConfig {
    /// Enable compactor service (enabled by default)
    /// Env: SIGNALDB__COMPACTOR__ENABLED
    #[serde(default = "default_true")]
    pub enabled: bool,

    /// Interval between compaction planning cycles
    /// Env: SIGNALDB__COMPACTOR__TICK_INTERVAL
    #[serde(with = "humantime_serde")]
    pub tick_interval: Duration,

    /// Target file size in MB after compaction
    /// Env: SIGNALDB__COMPACTOR__TARGET_FILE_SIZE_MB
    pub target_file_size_mb: u64,

    /// Minimum number of files to trigger compaction for a partition
    /// Env: SIGNALDB__COMPACTOR__FILE_COUNT_THRESHOLD
    pub file_count_threshold: usize,

    /// Maximum input file size in KB to consider for compaction.
    ///
    /// Files at or above this size are treated as already compacted and are
    /// left alone; only smaller files count toward `file_count_threshold`.
    /// Defaults to 65536 (64 MB) — half of the default 128 MB target output
    /// size — so small ingest files are always eligible.
    /// Env: SIGNALDB__COMPACTOR__MAX_INPUT_FILE_SIZE_KB
    pub max_input_file_size_kb: u64,

    /// How long an hour partition stays "open" after its hour ends before
    /// compaction will touch it.
    ///
    /// Compaction is scoped to closed partitions only (issue #933): the
    /// partition still receiving writes is the one whose manifests keep
    /// changing under a running rewrite, which is what made the previous
    /// whole-table design lose its commit race against ingest. This is the
    /// allowance for late-arriving data, not a commit-cadence knob.
    ///
    /// Default: 10 minutes.
    /// Env: SIGNALDB__COMPACTOR__PARTITION_LATENESS
    #[serde(default = "default_partition_lateness", with = "humantime_serde")]
    pub partition_lateness: Duration,

    /// Memory budget in MB for a single compaction rewrite.
    ///
    /// The rewrite runs in a DataFusion runtime with a spill pool of this
    /// size, so a large partition spills to disk instead of growing the
    /// process heap without bound. Sorting is the dominant consumer.
    ///
    /// Default: 512 MB.
    /// Env: SIGNALDB__COMPACTOR__MEMORY_LIMIT_MB
    #[serde(default = "default_compactor_memory_limit_mb")]
    pub memory_limit_mb: usize,

    /// DataFusion partition fan-out for the compaction rewrite.
    ///
    /// Left unset, DataFusion fans out to the core count, and each partition
    /// gets its own `ExternalSorter` plus an *unspillable* merge reservation.
    /// Those N sorters divide the single `memory_limit_mb` pool between them,
    /// so the rewrite can exhaust its budget on concurrency alone rather than
    /// on any one oversized partition — the failure mode in issue #1064,
    /// observed with six sorters against a 512 MB pool.
    ///
    /// Compaction is a background job whose latency does not matter much, so
    /// the default trades fan-out for a predictable, core-count-independent
    /// ceiling: one sorter owning the whole budget, spilling within it.
    ///
    /// `0` restores DataFusion's default (available parallelism).
    ///
    /// Default: 1.
    /// Env: SIGNALDB__COMPACTOR__TARGET_PARTITIONS
    #[serde(default = "default_compactor_target_partitions")]
    pub target_partitions: usize,

    /// Ceiling on the row count of the batches the compaction scan feeds
    /// to the sort. Each job derives a smaller count from its widest input
    /// file's compressed bytes per row when the rows are wide, so a profiles
    /// partition of ~120 rows at ~2 MB each gets a batch that fits the
    /// pool without this being tuned (#1358).
    ///
    /// `ExternalSorter` reserves roughly twice a batch's bytes the moment
    /// the batch arrives, and that reservation cannot spill: with nothing
    /// accumulated yet there is nothing to write out, so a batch too big
    /// for the pool fails the job instead of degrading to disk. The
    /// reservation is bounded in *bytes*, but DataFusion's batch size is
    /// counted in *rows*, so the default of 8192 is only safe for narrow
    /// rows. On a profiles table — pprof payloads, tens of KB per row —
    /// 8192 rows asked for 506 MB against a 512 MB pool and every
    /// compaction of that partition failed terminally.
    ///
    /// A smaller batch trades per-batch overhead, which a background job
    /// can afford, for a per-batch reservation that fits the pool with
    /// room to accumulate and spill.
    ///
    /// `0` makes DataFusion's default (8192 rows) the ceiling.
    ///
    /// Default: 1024.
    /// Env: SIGNALDB__COMPACTOR__SCAN_BATCH_SIZE
    #[serde(default = "default_compactor_scan_batch_size")]
    pub scan_batch_size: usize,

    /// Memory in MB each spilling sort holds back so its spill merge can
    /// run (`datafusion.execution.sort_spill_reservation_bytes`).
    ///
    /// This is headroom taken out of `memory_limit_mb`, not added to it:
    /// raise it when a sort fails *while* merging its spilled runs, lower
    /// it to give the sort more room to accumulate before spilling.
    /// DataFusion's own out-of-memory message names this knob, so the
    /// compactor exposes it rather than leaving the advice unactionable.
    ///
    /// `0` means no headroom at all, which DataFusion permits.
    ///
    /// Default: 10 MB (DataFusion's default).
    /// Env: SIGNALDB__COMPACTOR__SORT_SPILL_RESERVATION_MB
    #[serde(default = "default_sort_spill_reservation_mb")]
    pub sort_spill_reservation_mb: u64,

    /// Upper bound, in MB, on the compaction inputs a single job will take
    /// on — the summed size of the partition's *eligible* (small) files.
    ///
    /// The planner otherwise has no size bound at all: it gates on file
    /// count and per-file size, never on the total. A partition too large
    /// to rewrite within `memory_limit_mb` is therefore selected every
    /// cycle, fails after a full read-and-sort, and is selected again
    /// (#1053, #1064) — compaction capacity spent entirely on work that
    /// cannot currently succeed.
    ///
    /// Partitions over the cap are skipped with a warning and counted in
    /// `compactor_oversized_partitions_skipped_total`, so they are visible
    /// rather than silently dropped. This is a backstop for the
    /// pathological case, not a tuning knob — the real fix is a rewrite
    /// that streams instead of collecting.
    ///
    /// `0` disables the guard, restoring the old always-attempt behavior.
    ///
    /// Default: 2048 MB.
    /// Env: SIGNALDB__COMPACTOR__MAX_PARTITION_INPUT_MB
    #[serde(default = "default_max_partition_input_mb")]
    pub max_partition_input_mb: u64,

    /// How many values per attribute key the analyzer keeps as a suggestion
    /// sketch, for query discovery to serve without reading data.
    ///
    /// The analyzer already walks every attribute value to compute presence
    /// and cardinality, so counting them costs the pass nothing extra; this
    /// bounds only what is *persisted* — the top N values by frequency per
    /// key. A key whose distinct values exceed the analyzer's cardinality cap
    /// keeps no sketch at all: a partial list of a runaway key would be a
    /// misleading suggestion, and discovery says "nothing covers this" instead.
    ///
    /// `0` disables value sketches entirely.
    ///
    /// Default: 100.
    /// Env: SIGNALDB__COMPACTOR__VALUE_SKETCH_SIZE
    #[serde(default = "default_value_sketch_size")]
    pub value_sketch_size: usize,

    /// Retention enforcement configuration (Phase 3)
    /// Env: SIGNALDB__COMPACTOR__RETENTION__*
    #[serde(default)]
    pub retention: RetentionConfig,

    /// Orphan file cleanup configuration (Phase 3)
    /// Env: SIGNALDB__COMPACTOR__ORPHAN_CLEANUP__*
    #[serde(default)]
    pub orphan_cleanup: OrphanCleanupConfig,

    /// Attribute auto-promotion configuration (epic #737, #734)
    /// Env: SIGNALDB__COMPACTOR__ATTR_PROMOTION__*
    #[serde(default)]
    pub attr_promotion: AttrPromotionConfig,

    /// Maximum compaction candidates to process per scheduling cycle (Phase 4).
    ///
    /// Limits total work per tick across all tenants.
    /// Set to 0 to disable the cap (process all candidates).
    ///
    /// Default: 20
    /// Env: SIGNALDB__COMPACTOR__MAX_CANDIDATES_PER_CYCLE
    #[serde(default = "default_max_candidates_per_cycle")]
    pub max_candidates_per_cycle: usize,

    /// Maximum candidates per tenant per scheduling cycle (Phase 4).
    ///
    /// Ensures no single tenant monopolises a compaction tick.
    /// Set to 0 to disable per-tenant cap.
    ///
    /// Default: 5
    /// Env: SIGNALDB__COMPACTOR__MAX_PER_TENANT
    #[serde(default = "default_max_per_tenant")]
    pub max_per_tenant: usize,

    /// Lease TTL in seconds (Phase 4).
    ///
    /// How long a compaction lease remains valid without renewal.
    /// Should be longer than the expected duration of a single compaction job.
    ///
    /// Default: 300 (5 minutes)
    /// Env: SIGNALDB__COMPACTOR__LEASE_TTL_SECONDS
    #[serde(default = "default_lease_ttl_seconds")]
    pub lease_ttl_seconds: u64,

    /// Listen address for the observability HTTP endpoint (Phase 6).
    ///
    /// Serves Prometheus metrics at `/metrics`, a JSON status document at
    /// `/status`, and a liveness probe at `/health`. Set to an empty string
    /// to disable the endpoint.
    ///
    /// Default: "0.0.0.0:9091"
    /// Env: SIGNALDB__COMPACTOR__METRICS_ADDR (or COMPACTOR_METRICS_ADDR)
    #[serde(default = "default_compactor_metrics_addr")]
    pub metrics_addr: String,
}

fn default_compactor_metrics_addr() -> String {
    "0.0.0.0:9091".to_string()
}

impl Default for CompactorConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            tick_interval: Duration::from_secs(300), // 5 minutes
            target_file_size_mb: 128,
            file_count_threshold: 10,
            max_input_file_size_kb: 65536, // 64MB (half the default target size)
            partition_lateness: default_partition_lateness(),
            memory_limit_mb: default_compactor_memory_limit_mb(),
            target_partitions: default_compactor_target_partitions(),
            max_partition_input_mb: default_max_partition_input_mb(),
            scan_batch_size: default_compactor_scan_batch_size(),
            sort_spill_reservation_mb: default_sort_spill_reservation_mb(),
            value_sketch_size: default_value_sketch_size(),
            retention: RetentionConfig::default(),
            orphan_cleanup: OrphanCleanupConfig::default(),
            attr_promotion: AttrPromotionConfig::default(),
            max_candidates_per_cycle: default_max_candidates_per_cycle(),
            max_per_tenant: default_max_per_tenant(),
            lease_ttl_seconds: default_lease_ttl_seconds(),
            metrics_addr: default_compactor_metrics_addr(),
        }
    }
}

/// Default schemas configuration for OpenTelemetry signal types
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DefaultSchemas {
    /// Enable creation of traces table
    #[serde(default = "default_true")]
    pub traces_enabled: bool,
    /// Enable creation of logs table
    #[serde(default = "default_true")]
    pub logs_enabled: bool,
    /// Enable creation of metrics tables
    #[serde(default = "default_true")]
    pub metrics_enabled: bool,
    /// Enable creation of profiles table
    #[serde(default = "default_true")]
    pub profiles_enabled: bool,
    /// Custom schema definitions (table_name -> schema_json)
    #[serde(default)]
    pub custom_schemas: HashMap<String, serde_json::Value>,
}

impl Default for DefaultSchemas {
    fn default() -> Self {
        Self {
            traces_enabled: true,
            logs_enabled: true,
            metrics_enabled: true,
            profiles_enabled: true,
            custom_schemas: HashMap::new(),
        }
    }
}

fn default_true() -> bool {
    true
}

/// Per-signal allowlists of attribute keys to materialize into dedicated,
/// queryable columns (instead of only matching them inside the attribute
/// JSON). Keeping the set explicit bounds the column cardinality, mirroring
/// Loki's "labels are declared, not inferred" model.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct MaterializedLabels {
    #[serde(default)]
    pub logs: Vec<String>,
    #[serde(default)]
    pub traces: Vec<String>,
    #[serde(default)]
    pub metrics: Vec<String>,
    #[serde(default)]
    pub profiles: Vec<String>,
}

/// A signal type an attribute-type override may target. Kept distinct from
/// `LogicalFieldId::source` (a free string) so an unknown signal in
/// `[[schema.attribute_types]]` fails config parsing rather than silently
/// never matching a field.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AttributeTypeSignal {
    Logs,
    Traces,
    Metrics,
    Profiles,
}

impl AttributeTypeSignal {
    pub fn as_str(self) -> &'static str {
        match self {
            AttributeTypeSignal::Logs => "logs",
            AttributeTypeSignal::Traces => "traces",
            AttributeTypeSignal::Metrics => "metrics",
            AttributeTypeSignal::Profiles => "profiles",
        }
    }
}

/// An operator-pinned canonical type for one attribute key, optionally
/// scoped to a single dataset. See `[[schema.attribute_types]]` in
/// `signaldb.dist.toml`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttributeTypeOverride {
    pub signal: AttributeTypeSignal,
    pub level: AttributeLevel,
    pub key: String,
    #[serde(rename = "type")]
    pub canonical_type: CanonicalType,
    /// Restricts the override to one dataset; omitted applies it to every
    /// dataset of the tenant.
    #[serde(default)]
    pub dataset: Option<String>,
}

/// Opt-in per-table warm derived containment index config (epic task 4.3,
/// `spike/warm-index.md`): a bloom-filtered `List<Binary>` column over the
/// typed attribute layout's home columns, for "does this file contain
/// `key=value`" checks without one bloom filter per key. Off by default
/// (`signals` empty) -- a table only gets the column when its signal is
/// listed here, its dataset (if `datasets` is set) matches, and its
/// resolved schema version is the typed attribute layout. A tenant's schema
/// block overrides it per field ([`WarmIndexOverride`]).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WarmIndexConfig {
    /// Signals to build the warm index for. Empty disables it everywhere.
    #[serde(default)]
    pub signals: Vec<AttributeTypeSignal>,
    /// Restricts the index to these datasets; `None` applies it to every
    /// dataset of an opted-in signal.
    #[serde(default)]
    pub datasets: Option<Vec<String>>,
    /// False-positive probability for the index's bloom filter.
    #[serde(default = "default_warm_index_fpp")]
    pub fpp: f64,
    /// Rows written per Parquet row group -- one factor (with
    /// `attrs_per_row`) in the bloom filter's expected distinct-value count.
    /// `spike/results.md`: NDV must be set explicitly, never inferred from
    /// row count alone.
    #[serde(default = "default_warm_index_rows_per_row_group")]
    pub rows_per_row_group: u64,
    /// Typed attributes carried per row, the other NDV factor.
    #[serde(default = "default_warm_index_attrs_per_row")]
    pub attrs_per_row: u64,
    /// Upper bound on the computed NDV, so a misconfigured row-group size
    /// cannot blow the filter past a sane byte budget.
    #[serde(default = "default_warm_index_max_bloom_ndv")]
    pub max_bloom_ndv: u64,
}

fn default_warm_index_fpp() -> f64 {
    0.01
}

fn default_warm_index_rows_per_row_group() -> u64 {
    10_000
}

fn default_warm_index_attrs_per_row() -> u64 {
    16
}

fn default_warm_index_max_bloom_ndv() -> u64 {
    2_000_000
}

impl Default for WarmIndexConfig {
    fn default() -> Self {
        Self {
            signals: Vec::new(),
            datasets: None,
            fpp: default_warm_index_fpp(),
            rows_per_row_group: default_warm_index_rows_per_row_group(),
            attrs_per_row: default_warm_index_attrs_per_row(),
            max_bloom_ndv: default_warm_index_max_bloom_ndv(),
        }
    }
}

impl WarmIndexConfig {
    /// Whether `signal`'s tables in `dataset_id` should carry the warm
    /// index, per this (already tenant-resolved) config.
    pub fn applies_to(&self, signal: AttributeTypeSignal, dataset_id: &str) -> bool {
        self.signals.contains(&signal)
            && self
                .datasets
                .as_ref()
                .is_none_or(|datasets| datasets.iter().any(|d| d == dataset_id))
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SchemaConfig {
    /// Type of catalog backend (sql, memory)
    pub catalog_type: String,
    /// URI for the catalog backend (e.g., sqlite://.data/catalog.db)
    pub catalog_uri: String,
    /// Default schemas to create for new tenants
    #[serde(default)]
    pub default_schemas: DefaultSchemas,
    /// Attribute keys promoted to dedicated columns per signal type.
    #[serde(default)]
    pub materialized_labels: MaterializedLabels,
    /// Operator-pinned canonical types for individual attribute keys. See
    /// `[[schema.attribute_types]]` in `signaldb.dist.toml`.
    #[serde(default)]
    pub attribute_types: Vec<AttributeTypeOverride>,
    /// Opt-in warm derived containment index. See [`WarmIndexConfig`].
    #[serde(default)]
    pub warm_index: WarmIndexConfig,
}

impl Default for SchemaConfig {
    fn default() -> Self {
        Self {
            catalog_type: "sql".to_string(),
            catalog_uri: "sqlite::memory:".to_string(),
            default_schemas: DefaultSchemas::default(),
            materialized_labels: MaterializedLabels::default(),
            attribute_types: Vec::new(),
            warm_index: WarmIndexConfig::default(),
        }
    }
}

impl SchemaConfig {
    /// The config-pinned canonical type for `field` in `dataset_id`, if any.
    /// A dataset-specific override wins over one with no `dataset` (applies
    /// tenant-wide); ties keep the first match.
    pub fn attribute_type_override(
        &self,
        dataset_id: &str,
        field: &LogicalFieldId,
    ) -> Option<CanonicalType> {
        let level = field.level?;
        let matches = |o: &&AttributeTypeOverride| {
            o.signal.as_str() == field.source && o.level == level && o.key == field.name
        };

        self.attribute_types
            .iter()
            .find(|o| matches(o) && o.dataset.as_deref() == Some(dataset_id))
            .or_else(|| {
                self.attribute_types
                    .iter()
                    .find(|o| matches(o) && o.dataset.is_none())
            })
            .map(|o| o.canonical_type)
    }
}

/// A tenant's `[tenants.tenants.<id>.schema]` block, merged field by field
/// over the global [`SchemaConfig`] by [`Self::merged_over`]: anything the
/// block leaves unset keeps the global value.
///
/// - Scalars and booleans replace the global value when set.
/// - `materialized_labels.<signal>` replaces that signal's global list when
///   set; `[]` clears it. Unset signals keep the global list.
/// - `default_schemas.custom_schemas` merges per table name, tenant wins.
/// - `attribute_types`: a tenant pin replaces the global pins on the same
///   (signal, level, key) that it covers: all of them when the tenant pin has
///   no `dataset`, otherwise only the one for that dataset. Other global pins
///   still apply.
/// - Unknown keys are rejected, so a misspelt field cannot silently fall back
///   to the global value.
/// - `warm_index` merges per field. `datasets` can narrow the global
///   allowlist but not reset it to "every dataset".
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TenantSchemaOverride {
    pub catalog_type: Option<String>,
    pub catalog_uri: Option<String>,
    pub default_schemas: DefaultSchemasOverride,
    pub materialized_labels: MaterializedLabelsOverride,
    pub attribute_types: Vec<AttributeTypeOverride>,
    pub warm_index: WarmIndexOverride,
}

/// The [`DefaultSchemas`] fields a tenant block may override.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct DefaultSchemasOverride {
    pub traces_enabled: Option<bool>,
    pub logs_enabled: Option<bool>,
    pub metrics_enabled: Option<bool>,
    pub profiles_enabled: Option<bool>,
    pub custom_schemas: HashMap<String, serde_json::Value>,
}

/// The [`MaterializedLabels`] lists a tenant block may override.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MaterializedLabelsOverride {
    pub logs: Option<Vec<String>>,
    pub traces: Option<Vec<String>>,
    pub metrics: Option<Vec<String>>,
    pub profiles: Option<Vec<String>>,
}

/// The [`WarmIndexConfig`] fields a tenant block may override.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct WarmIndexOverride {
    pub signals: Option<Vec<AttributeTypeSignal>>,
    pub datasets: Option<Vec<String>>,
    pub fpp: Option<f64>,
    pub rows_per_row_group: Option<u64>,
    pub attrs_per_row: Option<u64>,
    pub max_bloom_ndv: Option<u64>,
}

fn override_with<T: Clone>(target: &mut T, value: &Option<T>) {
    if let Some(value) = value {
        *target = value.clone();
    }
}

impl TenantSchemaOverride {
    /// `global` with every field this block sets applied over it.
    pub fn merged_over(&self, global: &SchemaConfig) -> SchemaConfig {
        let mut merged = global.clone();
        override_with(&mut merged.catalog_type, &self.catalog_type);
        override_with(&mut merged.catalog_uri, &self.catalog_uri);

        let schemas = &self.default_schemas;
        let target = &mut merged.default_schemas;
        override_with(&mut target.traces_enabled, &schemas.traces_enabled);
        override_with(&mut target.logs_enabled, &schemas.logs_enabled);
        override_with(&mut target.metrics_enabled, &schemas.metrics_enabled);
        override_with(&mut target.profiles_enabled, &schemas.profiles_enabled);
        target.custom_schemas.extend(schemas.custom_schemas.clone());

        let labels = &self.materialized_labels;
        let target = &mut merged.materialized_labels;
        override_with(&mut target.logs, &labels.logs);
        override_with(&mut target.traces, &labels.traces);
        override_with(&mut target.metrics, &labels.metrics);
        override_with(&mut target.profiles, &labels.profiles);

        let pinned_by_tenant = |global_pin: &AttributeTypeOverride| {
            self.attribute_types.iter().any(|pin| {
                pin.signal == global_pin.signal
                    && pin.level == global_pin.level
                    && pin.key == global_pin.key
                    && (pin.dataset.is_none() || pin.dataset == global_pin.dataset)
            })
        };
        merged.attribute_types = self
            .attribute_types
            .iter()
            .chain(
                global
                    .attribute_types
                    .iter()
                    .filter(|pin| !pinned_by_tenant(pin)),
            )
            .cloned()
            .collect();

        let warm = &self.warm_index;
        let target = &mut merged.warm_index;
        override_with(&mut target.signals, &warm.signals);
        if warm.datasets.is_some() {
            target.datasets.clone_from(&warm.datasets);
        }
        override_with(&mut target.fpp, &warm.fpp);
        override_with(&mut target.rows_per_row_group, &warm.rows_per_row_group);
        override_with(&mut target.attrs_per_row, &warm.attrs_per_row);
        override_with(&mut target.max_bloom_ndv, &warm.max_bloom_ndv);

        merged
    }
}

/// Configuration for tenant-specific schema overrides
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TenantSchemaConfig {
    /// Fields that override the global `[schema]`, merged over it by
    /// [`Configuration::get_tenant_schema_config`].
    pub schema: Option<TenantSchemaOverride>,
    /// Custom schema definitions for this tenant
    pub custom_schemas: Option<HashMap<String, String>>,
    /// Whether this tenant is enabled
    #[serde(default = "default_true")]
    pub enabled: bool,
}

impl Default for TenantSchemaConfig {
    fn default() -> Self {
        Self {
            schema: None,
            custom_schemas: None,
            enabled: true,
        }
    }
}

/// Configuration for multi-tenant schema management
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TenantsConfig {
    /// Default tenant ID when none is specified
    pub default_tenant: String,
    /// Per-tenant configuration overrides
    pub tenants: HashMap<String, TenantSchemaConfig>,
}

impl Default for TenantsConfig {
    fn default() -> Self {
        Self {
            default_tenant: "default".to_string(),
            tenants: HashMap::new(),
        }
    }
}

/// API Key configuration for a tenant
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ApiKeyConfig {
    /// The actual API key (e.g., "sk_acme_prod_1234567890abcdef")
    pub key: String,
    /// Optional name for this API key (e.g., "production-key")
    pub name: Option<String>,
}

/// Dataset configuration
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DatasetConfig {
    /// Dataset ID/name (e.g., "production", "staging")
    pub id: String,
    /// URL-friendly slug for Iceberg namespace paths
    pub slug: String,
    /// Whether this dataset is the default for the tenant
    #[serde(default)]
    pub is_default: bool,
    /// Optional storage configuration for this dataset.
    /// If not specified, uses tenant or global storage config.
    #[serde(default)]
    pub storage: Option<StorageConfig>,
}

/// Tenant configuration for multi-tenancy authentication
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TenantConfig {
    /// Unique tenant identifier
    pub id: String,
    /// URL-friendly slug for Iceberg namespace paths
    pub slug: String,
    /// Human-readable tenant name
    pub name: String,
    /// Default dataset ID when X-Dataset-ID header is missing
    pub default_dataset: Option<String>,
    /// List of datasets for this tenant
    #[serde(default)]
    pub datasets: Vec<DatasetConfig>,
    /// API keys for this tenant
    #[serde(default)]
    pub api_keys: Vec<ApiKeyConfig>,
    /// Optional schema configuration override
    #[serde(default)]
    pub schema_config: Option<TenantSchemaConfig>,
    /// Optional rate-limit override for this tenant; falls back to
    /// `[auth].default_limits` when unset.
    #[serde(default)]
    pub limits: Option<TenantLimits>,
}

/// Per-tenant rate limits and quotas.
///
/// Unset fields mean unlimited. `burst_seconds` controls how many
/// seconds' worth of budget a tenant may consume in a burst; it defaults to
/// 10.0 so an interactive client's fan-out (an Explore page load, an MCP
/// investigation) is admitted without tripping a freshly configured
/// deployment, while the sustained rate still protects capacity.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct TenantLimits {
    /// Maximum ingest requests per second.
    pub max_ingest_requests_per_sec: Option<u32>,
    /// Maximum ingest payload bytes per second.
    pub max_ingest_bytes_per_sec: Option<u64>,
    /// Maximum query API requests per second (router HTTP endpoints).
    pub max_query_requests_per_sec: Option<u32>,
    /// Maximum number of active (non-revoked) API keys.
    pub max_api_keys: Option<u32>,
    /// Maximum number of datasets.
    pub max_datasets: Option<u32>,
    /// Maximum total storage (live Iceberg data-file bytes) the tenant may
    /// hold. Ingest is rejected while usage is at or above this cap.
    /// Enforcement is eventually consistent: usage is refreshed
    /// periodically from table metadata, not on the hot path.
    pub max_storage_bytes: Option<u64>,
    /// Burst allowance in seconds of budget (minimum 1.0).
    pub burst_seconds: f64,
    /// Ingest attribute caps for this tenant, replacing
    /// `[acceptor.attribute_limits]` wholesale. Fields left out of the table
    /// take the [`AttributeLimits`] defaults, not the acceptor's values.
    /// TOML section: `[auth.tenants.limits.attribute_limits]`.
    pub attribute_limits: Option<AttributeLimits>,
}

impl Default for TenantLimits {
    fn default() -> Self {
        Self {
            max_ingest_requests_per_sec: None,
            max_ingest_bytes_per_sec: None,
            max_query_requests_per_sec: None,
            max_api_keys: None,
            max_datasets: None,
            max_storage_bytes: None,
            burst_seconds: 10.0,
            attribute_limits: None,
        }
    }
}

/// Authentication configuration
///
/// Authentication is always enforced on the tenant-facing ingest and
/// query surfaces; there is no off switch (the former `enabled` flag was
/// dead config that never gated anything, issue #553). The internal
/// Flight mesh is separately controlled by `internal_service_key`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AuthConfig {
    /// Default rate limits and quotas applied to every tenant without an
    /// explicit `limits` override. Unset fields mean unlimited.
    #[serde(default)]
    pub default_limits: TenantLimits,
    /// How often per-tenant storage usage is recomputed from Iceberg table
    /// metadata when any `max_storage_bytes` quota is configured.
    #[serde(
        default = "default_storage_usage_refresh_interval",
        with = "humantime_serde"
    )]
    pub storage_usage_refresh_interval: Duration,
    /// List of configured tenants
    #[serde(default)]
    pub tenants: Vec<TenantConfig>,
    /// Admin API key for management endpoints
    #[serde(default)]
    pub admin_api_key: Option<String>,
    /// Shared secret for service-to-service Flight calls.
    ///
    /// When set, the router and querier Flight servers require every call
    /// to present either this key (trusted internal caller) or a valid
    /// tenant API key (scoped to that tenant). When unset, the Flight ports
    /// accept unauthenticated calls and MUST be restricted to a trusted
    /// network.
    #[serde(default)]
    pub internal_service_key: Option<String>,
    /// OIDC relying-party configuration (change: oidc-login,
    /// oidc-multiple-providers). Absent by default: no OIDC surface is exposed and
    /// password login is the only door.
    #[serde(default)]
    pub oidc: Option<OidcConfig>,
    /// Operational gate for the multi-dataset-key-restriction rollout (D2).
    ///
    /// While `false` (the default, safe-by-default for a fresh deploy and
    /// every existing deployment upgrading into this feature), the server
    /// rejects at the request boundary any API-key create/update naming two
    /// or more datasets in `dataset_ids`, and any OAuth consent decision
    /// naming a non-empty `dataset_ids`. Single-element and unrestricted API
    /// keys, and "all datasets" OAuth consent, are unaffected either way.
    ///
    /// Set to `true` only once every node that will authenticate that
    /// credential type is confirmed running a binary new enough to enforce a
    /// multi-element dataset restriction — this is an operational
    /// attestation the server cannot verify automatically. See
    /// `docs/users/authentication.md` for the full mixed-version rollout
    /// constraint.
    #[serde(default)]
    pub dataset_restriction_rollout_complete: bool,
}

fn default_storage_usage_refresh_interval() -> Duration {
    Duration::from_secs(60)
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            default_limits: TenantLimits::default(),
            storage_usage_refresh_interval: default_storage_usage_refresh_interval(),
            tenants: Vec::new(),
            admin_api_key: None,
            internal_service_key: None,
            oidc: None,
            dataset_restriction_rollout_complete: false,
        }
    }
}

/// One IdP-group-to-membership mapping rule (change: oidc-login).
///
/// Applied at every SSO login (design decision 6): a user whose token
/// carries `group` is granted `role` in `tenant` via
/// `Catalog::sync_oidc_memberships`, as a `granted_by = 'oidc_mapping'`
/// row that never overwrites a locally-granted membership for the same
/// tenant.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct GroupMapping {
    /// The IdP group name as it appears in the configured `group_claim`.
    pub group: String,
    /// The tenant the mapped membership is granted in.
    pub tenant: String,
    /// The role granted. An unknown role name fails config loading with a
    /// serde error naming the value.
    pub role: crate::catalog::MembershipRole,
}

/// An OIDC `prompt` value (OpenID Connect Core 1.0, section 3.1.2.1) for
/// `[auth.oidc].prompt`. `none` is deliberately absent: the SSO button always
/// starts an interactive login, so it fails to parse like any unknown value.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OidcPrompt {
    Login,
    Consent,
    SelectAccount,
}

/// Id of the provider a legacy single `[auth.oidc]` block resolves to.
pub const DEFAULT_OIDC_PROVIDER_ID: &str = "default";

/// Settings of one OIDC provider (change: oidc-login). Used both as the
/// per-provider fields of the legacy `[auth.oidc]` block and, via
/// [`OidcProvider`], inside each `[[auth.oidc.providers]]` entry.
///
/// `issuer_url`/`client_id`/`client_secret` are plain (not `Option`)
/// strings that default to empty so a section that sets only
/// `disable_password_login` still parses — [`OidcConfig::validate`] turns
/// the resulting empty provider fields into a startup error naming the
/// setting, rather than a generic missing-field error.
#[derive(Clone, Default, PartialEq, Serialize)]
pub struct OidcProviderConfig {
    /// The OIDC issuer URL; provider endpoints are resolved from its
    /// `.well-known/openid-configuration` document, never configured
    /// endpoint-by-endpoint.
    pub issuer_url: String,
    /// OAuth client ID registered with the IdP.
    pub client_id: String,
    /// OAuth client secret registered with the IdP.
    pub client_secret: String,
    /// Overrides the callback URL the start endpoint otherwise derives from
    /// `[public].api_url` (`{api_url}/ui/session/oidc/callback`). Needed
    /// when SignalDB sits behind a reverse proxy that changes the
    /// externally-visible scheme/host from what `[public].api_url` states.
    /// Request headers (`Host`, `X-Forwarded-*`) are never used to build the
    /// callback, whether or not this is set.
    pub redirect_url: Option<String>,
    /// Label shown on the login page's SSO button. Defaults to the issuer
    /// host when unset (cosmetic, resolved at the RP layer).
    pub display_name: Option<String>,
    /// Just-in-time provisioning allowlist: a verified email whose domain
    /// is not in this list is refused rather than creating a user. Unset
    /// means every verified identity may be provisioned.
    pub allowed_email_domains: Option<Vec<String>>,
    /// Also applies `allowed_email_domains` when linking an existing user by
    /// verified email. Users already linked to the `(issuer, subject)` are
    /// unaffected. Requires `allowed_email_domains`.
    pub allowlist_applies_to_linking: bool,
    /// Name of the ID-token/userinfo claim carrying the user's IdP groups.
    /// Required for `group_mappings` to have any effect.
    pub group_claim: Option<String>,
    /// IdP-group-to-tenant-role mapping rules, applied at every login.
    pub group_mappings: Vec<GroupMapping>,
    /// `prompt` values sent on every authorization request, e.g. `["login"]`
    /// to force re-authentication. Empty sends no `prompt`.
    pub prompt: Vec<OidcPrompt>,
    /// Sent as `max_age`. When set, the ID token must carry an `auth_time`
    /// no older than this (plus clock-skew leeway) or the login is refused.
    pub max_age_secs: Option<u64>,
    /// Sent as `acr_values`. When non-empty, the ID token's `acr` must be one
    /// of these or the login is refused: the request is only a hint.
    pub acr_values: Vec<String>,
    /// Ends the IdP session on sign-out of an SSO session via OpenID Connect
    /// RP-Initiated Logout. Opt-in because providers reject a
    /// `post_logout_redirect_uri` they have not registered.
    pub logout_at_provider: bool,
    /// Where the IdP sends the browser after provider logout. Defaults to
    /// `{[public].api_url}/login`; must be registered with the IdP.
    pub post_logout_redirect_url: Option<String>,
}

/// Manual `Debug`: redacts `client_secret` so it can never leak via `{:?}`
/// logging (e.g. a config dump at startup); every other field is plain
/// config, not a secret.
impl std::fmt::Debug for OidcProviderConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OidcProviderConfig")
            .field("issuer_url", &self.issuer_url)
            .field("client_id", &self.client_id)
            .field("client_secret", &"[redacted]")
            .field("redirect_url", &self.redirect_url)
            .field("display_name", &self.display_name)
            .field("allowed_email_domains", &self.allowed_email_domains)
            .field(
                "allowlist_applies_to_linking",
                &self.allowlist_applies_to_linking,
            )
            .field("group_claim", &self.group_claim)
            .field("group_mappings", &self.group_mappings)
            .field("prompt", &self.prompt)
            .field("max_age_secs", &self.max_age_secs)
            .field("acr_values", &self.acr_values)
            .field("logout_at_provider", &self.logout_at_provider)
            .field("post_logout_redirect_url", &self.post_logout_redirect_url)
            .finish()
    }
}

impl OidcProviderConfig {
    /// Validates one provider's settings. `section` names it in errors
    /// (`[auth.oidc]` or `[auth.oidc.providers.<id>]`).
    pub fn validate(&self, section: &str) -> Result<(), String> {
        if self.issuer_url.trim().is_empty() {
            return Err(format!("{section}.issuer_url must not be empty"));
        }
        url::Url::parse(&self.issuer_url)
            .map_err(|e| format!("{section}.issuer_url is not a valid URL: {e}"))?;
        if self.client_id.trim().is_empty() {
            return Err(format!("{section}.client_id must not be empty"));
        }
        if self.client_secret.trim().is_empty() {
            return Err(format!("{section}.client_secret must not be empty"));
        }
        if let Some(redirect_url) = &self.redirect_url {
            url::Url::parse(redirect_url)
                .map_err(|e| format!("{section}.redirect_url is not a valid URL: {e}"))?;
        }
        if let Some(url) = &self.post_logout_redirect_url {
            url::Url::parse(url).map_err(|e| {
                format!("{section}.post_logout_redirect_url is not a valid URL: {e}")
            })?;
        }
        if !self.group_mappings.is_empty() && self.group_claim.is_none() {
            return Err(format!(
                "{section}.group_mappings is set but group_claim is empty: group mapping \
                 requires group_claim to name the ID-token/userinfo claim carrying groups"
            ));
        }
        if self.acr_values.iter().any(|v| v.trim().is_empty()) {
            return Err(format!(
                "{section}.acr_values must not contain an empty value"
            ));
        }
        if self.allowlist_applies_to_linking && self.allowed_email_domains.is_none() {
            return Err(format!(
                "{section}.allowlist_applies_to_linking is set but allowed_email_domains is \
                 unset: gating linking on the allowlist requires allowed_email_domains"
            ));
        }
        Ok(())
    }
}

/// Implements `Deserialize` for a type built by offering every map key to
/// `$read` (which yields `true` once it consumed the value) and
/// skipping the rest. Used instead of `#[serde(flatten)]`, which buffers
/// values and drops the key path figment puts in its errors
/// (`auth.oidc.prompt`), so a bad setting would no longer be named.
macro_rules! deserialize_oidc_map {
    ($ty:ty, $expecting:literal, |$this:ident, $key:ident, $map:ident| $read:expr) => {
        impl<'de> Deserialize<'de> for $ty {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                struct MapVisitor;
                impl<'de> serde::de::Visitor<'de> for MapVisitor {
                    type Value = $ty;

                    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                        f.write_str($expecting)
                    }

                    fn visit_map<A: serde::de::MapAccess<'de>>(
                        self,
                        mut $map: A,
                    ) -> Result<Self::Value, A::Error> {
                        let mut $this = <$ty>::default();
                        while let Some($key) = $map.next_key::<String>()? {
                            let handled: bool = $read;
                            if !handled {
                                $map.next_value::<serde::de::IgnoredAny>()?;
                            }
                        }
                        Ok($this)
                    }
                }
                deserializer.deserialize_map(MapVisitor)
            }
        }
    };
}

impl OidcProviderConfig {
    /// Reads the value for `key` into the matching field. Returns `false`,
    /// leaving the value unread, when `key` is not a provider setting.
    fn read_field<'de, A: serde::de::MapAccess<'de>>(
        &mut self,
        key: &str,
        map: &mut A,
    ) -> Result<bool, A::Error> {
        match key {
            "issuer_url" => self.issuer_url = map.next_value()?,
            "client_id" => self.client_id = map.next_value()?,
            "client_secret" => self.client_secret = map.next_value()?,
            "redirect_url" => self.redirect_url = map.next_value()?,
            "display_name" => self.display_name = map.next_value()?,
            "allowed_email_domains" => self.allowed_email_domains = map.next_value()?,
            "allowlist_applies_to_linking" => {
                self.allowlist_applies_to_linking = map.next_value()?
            }
            "group_claim" => self.group_claim = map.next_value()?,
            "group_mappings" => self.group_mappings = map.next_value()?,
            "prompt" => self.prompt = map.next_value()?,
            "max_age_secs" => self.max_age_secs = map.next_value()?,
            "acr_values" => self.acr_values = map.next_value()?,
            "logout_at_provider" => self.logout_at_provider = map.next_value()?,
            "post_logout_redirect_url" => self.post_logout_redirect_url = map.next_value()?,
            _ => return Ok(false),
        }
        Ok(true)
    }
}

deserialize_oidc_map!(
    OidcProviderConfig,
    "an OIDC provider table",
    |this, key, map| this.read_field(&key, &mut map)?
);

const OIDC_PROVIDER_FIELDS: &[&str] = &[
    "id",
    "issuer_url",
    "client_id",
    "client_secret",
    "redirect_url",
    "display_name",
    "allowed_email_domains",
    "group_claim",
    "group_mappings",
    "prompt",
    "max_age_secs",
    "acr_values",
    "logout_at_provider",
    "post_logout_redirect_url",
];

deserialize_oidc_map!(
    OidcProvider,
    "an [[auth.oidc.providers]] entry",
    |this, key, map| {
        if key == "id" {
            this.id = map.next_value()?;
            true
        } else if this.config.read_field(&key, &mut map)? {
            true
        } else {
            return Err(serde::de::Error::unknown_field(&key, OIDC_PROVIDER_FIELDS));
        }
    }
);

deserialize_oidc_map!(OidcConfig, "the [auth.oidc] table", |this, key, map| {
    match key.as_str() {
        "providers" => {
            this.providers = map.next_value()?;
            true
        }
        "disable_password_login" => {
            this.disable_password_login = map.next_value()?;
            true
        }
        _ => {
            let handled = this.provider.read_field(&key, &mut map)?;
            if handled {
                this.legacy_keys.push(key.clone());
            }
            handled
        }
    }
});

/// One `[[auth.oidc.providers]]` entry, and the resolved form the router
/// consumes for the legacy single block too.
#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct OidcProvider {
    /// URL-safe slug, unique across providers; see [`OidcConfig::validate`].
    pub id: String,
    #[serde(flatten)]
    pub config: OidcProviderConfig,
}

/// OIDC relying-party configuration, parsed from `[auth.oidc]` (change:
/// oidc-login, oidc-multiple-providers).
///
/// Two mutually exclusive forms: the legacy single block, whose
/// per-provider fields sit directly in `[auth.oidc]` (held in `provider`),
/// or a `[[auth.oidc.providers]]` list. `disable_password_login` is
/// deployment-wide and valid in both.
#[derive(Clone, Debug, Default, Serialize)]
pub struct OidcConfig {
    /// Settings of the legacy single block; must stay at its defaults when
    /// `providers` is set.
    #[serde(flatten)]
    pub provider: OidcProviderConfig,
    /// The `[[auth.oidc.providers]]` entries, in configuration order.
    pub providers: Vec<OidcProvider>,
    /// Disables password login for every user when `true`. Only honoured
    /// when this section also configures a valid provider (design decision
    /// 7) — see [`OidcConfig::validate`].
    pub disable_password_login: bool,
    /// Per-provider keys the deserializer read at block level, so the
    /// mixing error can name them.
    #[serde(skip)]
    #[doc(hidden)]
    pub legacy_keys: Vec<String>,
}

/// Whether two issuer URLs name the same issuer: equal after stripping one
/// trailing `/` from each.
pub fn oidc_issuers_match(a: &str, b: &str) -> bool {
    a.strip_suffix('/').unwrap_or(a) == b.strip_suffix('/').unwrap_or(b)
}

/// Whether `id` matches `^[a-z0-9]([a-z0-9-]{0,30}[a-z0-9])?$`.
fn is_valid_oidc_provider_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    let alnum = |b: &u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    let (Some(first), Some(last)) = (bytes.first(), bytes.last()) else {
        return false;
    };
    bytes.len() <= 32 && alnum(first) && alnum(last) && bytes.iter().all(|b| alnum(b) || *b == b'-')
}

impl OidcConfig {
    /// The providers to run: the list entries in configuration order, or the
    /// legacy single block as one provider with id
    /// [`DEFAULT_OIDC_PROVIDER_ID`].
    pub fn resolved_providers(&self) -> Vec<OidcProvider> {
        if self.providers.is_empty() {
            vec![OidcProvider {
                id: DEFAULT_OIDC_PROVIDER_ID.to_string(),
                config: self.provider.clone(),
            }]
        } else {
            self.providers.clone()
        }
    }

    /// Validate a configured `[auth.oidc]` section.
    ///
    /// Called whenever the section is present; an absent section (`auth.oidc
    /// = None`) needs no validation since it exposes no OIDC surface at all.
    /// Returns a message naming the offending setting on failure, per the
    /// "Invalid configuration fails hard" scenario.
    pub fn validate(&self) -> Result<(), String> {
        if self.providers.is_empty() {
            if self.provider.issuer_url.trim().is_empty() && self.disable_password_login {
                return Err(
                    "[auth.oidc].disable_password_login is set but issuer_url is empty: \
                     disabling password login requires a configured OIDC provider"
                        .to_string(),
                );
            }
            return self.provider.validate("[auth.oidc]");
        }

        if self.provider != OidcProviderConfig::default() {
            let keys = if self.legacy_keys.is_empty() {
                "[auth.oidc] per-provider settings such as issuer_url".to_string()
            } else {
                self.legacy_keys
                    .iter()
                    .map(|key| format!("[auth.oidc].{key}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            };
            return Err(format!(
                "{keys} is set alongside [[auth.oidc.providers]]: move per-provider settings \
                 into a providers entry"
            ));
        }
        for (index, entry) in self.providers.iter().enumerate() {
            if !is_valid_oidc_provider_id(&entry.id) {
                return Err(format!(
                    "[[auth.oidc.providers]] entry {} has a missing or malformed id {:?}: \
                     ids are 1-32 characters of lowercase letters, digits and '-', \
                     starting and ending with a letter or digit",
                    index + 1,
                    entry.id
                ));
            }
            let seen = &self.providers[..index];
            if seen.iter().any(|p| p.id == entry.id) {
                return Err(format!(
                    "[[auth.oidc.providers]] id \"{}\" is used more than once",
                    entry.id
                ));
            }
            entry
                .config
                .validate(&format!("[auth.oidc.providers.{}]", entry.id))?;
            if let Some(other) = seen
                .iter()
                .find(|p| oidc_issuers_match(&p.config.issuer_url, &entry.config.issuer_url))
            {
                return Err(format!(
                    "[auth.oidc.providers.{}] and [auth.oidc.providers.{}] share issuer_url \
                     \"{}\": each provider needs its own issuer",
                    other.id, entry.id, entry.config.issuer_url
                ));
            }
            if let Some(redirect_url) = &entry.config.redirect_url
                && let Some(other) = seen
                    .iter()
                    .find(|p| p.config.redirect_url.as_ref() == Some(redirect_url))
            {
                return Err(format!(
                    "[auth.oidc.providers.{}] and [auth.oidc.providers.{}] share redirect_url \
                     \"{}\": the callback must tell providers apart",
                    other.id, entry.id, redirect_url
                ));
            }
        }
        Ok(())
    }
}

/// GitHub App integration, parsed from `[github]` (change:
/// github-app-source-context). Absent by default: no GitHub surface is
/// exposed, `GET /ui/github/callback` and the tenant-management
/// installation endpoints answer 404.
///
/// One GitHub App identity serves the whole deployment (design decision
/// "one shared GitHub App identity, many tenant-scoped installations"); what
/// is tenant-scoped — the installation ids and their covered repos — lives
/// in the catalog. The private key and OAuth client secret are the two
/// deploy-time secrets: SignalDB never persists a GitHub access token.
///
/// `app_id`/`app_slug`/`client_id`/`client_secret` default to empty so a
/// partially filled section still parses — [`GitHubAppConfig::validate`]
/// turns the gaps into a startup error naming the setting.
#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct GitHubAppConfig {
    /// The App's numeric id (GitHub → Settings → Developer settings →
    /// GitHub Apps → *App ID*). Signs the app-level JWT.
    pub app_id: u64,
    /// The App's URL slug (the `<slug>` in `https://github.com/apps/<slug>`).
    /// Builds the install URL a tenant admin is sent to.
    pub app_slug: String,
    /// The App's private key, PEM-encoded (the `.pem` GitHub generates).
    /// Alternatively point `private_key_path` at the file; exactly one of
    /// the two must be set.
    pub private_key: String,
    /// Path to the PEM private key file, read once at startup. Convenient
    /// for a mounted secret; mutually exclusive with `private_key`.
    pub private_key_path: Option<String>,
    /// The App's OAuth client id (*Client ID* on the App's settings page).
    /// Exchanges the callback `code` for a user-to-server token so the
    /// returned installation can be verified against the authorizing
    /// GitHub user.
    pub client_id: String,
    /// The App's OAuth client secret (generate one on the App's settings
    /// page). Keep it out of the TOML file in production and pass
    /// `SIGNALDB__GITHUB__CLIENT_SECRET` instead.
    pub client_secret: String,
    /// GitHub REST API base URL. Override for GitHub Enterprise Server
    /// (`https://ghe.example.com/api/v3`).
    pub api_url: String,
    /// GitHub web base URL: the install page and the OAuth token endpoint
    /// hang off it. Override for GitHub Enterprise Server
    /// (`https://ghe.example.com`).
    pub web_url: String,
    /// How long a link-flow state token stays valid between "Connect" and
    /// GitHub's redirect back to the callback.
    #[serde(with = "humantime_serde")]
    pub link_state_ttl: Duration,
    /// How long a fetched source-context snippet (change:
    /// github-app-source-context) stays cached before it is re-fetched from
    /// GitHub. Applies uniformly to ref- and SHA-keyed lookups (see the
    /// design's "Snippet cache" decision).
    #[serde(with = "humantime_serde")]
    pub snippet_cache_ttl: Duration,
    /// Maximum number of distinct *files* (not line-windows — the cache
    /// keys on `(installation, repo, ref, path)` and slices whatever window
    /// a request asks for out of the cached file) cached at once,
    /// independent of `snippet_cache_ttl`. Exceeding this evicts the
    /// least-recently-used entry. Each entry is at most `MAX_FILE_BYTES`
    /// (512 KiB) of source text.
    pub snippet_cache_capacity: usize,
}

impl Default for GitHubAppConfig {
    fn default() -> Self {
        Self {
            app_id: 0,
            app_slug: String::new(),
            private_key: String::new(),
            private_key_path: None,
            client_id: String::new(),
            client_secret: String::new(),
            api_url: "https://api.github.com".to_string(),
            web_url: "https://github.com".to_string(),
            link_state_ttl: Duration::from_secs(10 * 60),
            snippet_cache_ttl: Duration::from_secs(10 * 60),
            snippet_cache_capacity: 1_000,
        }
    }
}

/// Manual `Debug`: redacts the private key and client secret so neither can
/// leak via `{:?}` logging (e.g. a config dump at startup).
impl std::fmt::Debug for GitHubAppConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GitHubAppConfig")
            .field("app_id", &self.app_id)
            .field("app_slug", &self.app_slug)
            .field("private_key", &"[redacted]")
            .field("private_key_path", &self.private_key_path)
            .field("client_id", &self.client_id)
            .field("client_secret", &"[redacted]")
            .field("api_url", &self.api_url)
            .field("web_url", &self.web_url)
            .field("link_state_ttl", &self.link_state_ttl)
            .field("snippet_cache_ttl", &self.snippet_cache_ttl)
            .field("snippet_cache_capacity", &self.snippet_cache_capacity)
            .finish()
    }
}

impl GitHubAppConfig {
    /// Validate a configured `[github]` section. Called whenever the section
    /// is present; an absent section needs no validation since it exposes
    /// no GitHub surface at all. Returns a message naming the offending
    /// setting on failure (bad configuration fails startup; only the
    /// reachability of GitHub itself is deferred to request time).
    pub fn validate(&self) -> Result<(), String> {
        if self.app_id == 0 {
            return Err("[github].app_id must be set to the GitHub App's numeric id".to_string());
        }
        if self.app_slug.is_empty()
            || !self
                .app_slug
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_' || b == b'.')
        {
            return Err(
                "[github].app_slug must be the App's URL slug (letters, digits, '-', '_', '.')"
                    .to_string(),
            );
        }
        let has_inline = !self.private_key.trim().is_empty();
        let has_path = self
            .private_key_path
            .as_deref()
            .is_some_and(|p| !p.trim().is_empty());
        match (has_inline, has_path) {
            (false, false) => {
                return Err(
                    "[github].private_key or [github].private_key_path must be set".to_string(),
                );
            }
            (true, true) => {
                return Err(
                    "[github].private_key and [github].private_key_path are mutually exclusive"
                        .to_string(),
                );
            }
            _ => {}
        }
        if has_inline && !self.private_key.contains("-----BEGIN") {
            return Err("[github].private_key must be a PEM-encoded private key".to_string());
        }
        {
            use rsa::pkcs1::DecodeRsaPrivateKey;
            use rsa::pkcs8::DecodePrivateKey;
            let pem = self.private_key_pem()?;
            rsa::PrivateKey::from_pkcs1_pem(&pem)
                .or_else(|_| rsa::PrivateKey::from_pkcs8_pem(&pem))
                .map_err(|e| format!("[github].private_key is not a valid RSA private key: {e}"))?;
        }
        if self.client_id.trim().is_empty() {
            return Err("[github].client_id must not be empty".to_string());
        }
        if self.client_secret.trim().is_empty() {
            return Err("[github].client_secret must not be empty".to_string());
        }
        for (name, value) in [("api_url", &self.api_url), ("web_url", &self.web_url)] {
            url::Url::parse(value)
                .map_err(|e| format!("[github].{name} is not a valid URL: {e}"))?;
        }
        if self.link_state_ttl.is_zero() {
            return Err("[github].link_state_ttl must be greater than zero".to_string());
        }
        if self.snippet_cache_ttl.is_zero() {
            return Err("[github].snippet_cache_ttl must be greater than zero".to_string());
        }
        if self.snippet_cache_capacity == 0 {
            return Err("[github].snippet_cache_capacity must be greater than zero".to_string());
        }
        Ok(())
    }

    /// The PEM private key: the inline value, else the contents of
    /// `private_key_path`. Only meaningful after [`Self::validate`].
    pub fn private_key_pem(&self) -> Result<String, String> {
        if !self.private_key.trim().is_empty() {
            return Ok(self.private_key.clone());
        }
        let path = self
            .private_key_path
            .as_deref()
            .ok_or_else(|| "[github].private_key_path is not set".to_string())?;
        std::fs::read_to_string(path)
            .map_err(|e| format!("[github].private_key_path: cannot read {path}: {e}"))
    }

    /// `api_url` without a trailing slash, ready for path joining.
    pub fn api_base(&self) -> &str {
        self.api_url.trim_end_matches('/')
    }

    /// `web_url` without a trailing slash, ready for path joining.
    pub fn web_base(&self) -> &str {
        self.web_url.trim_end_matches('/')
    }

    /// The GitHub page that installs the App, carrying `state` so the
    /// callback can tie the returned installation to the admin and tenant
    /// that started the flow.
    pub fn install_url(&self, state: &str) -> String {
        let state: String = url::form_urlencoded::byte_serialize(state.as_bytes()).collect();
        format!(
            "{}/apps/{}/installations/new?state={state}",
            self.web_base(),
            self.app_slug
        )
    }
}

impl AuthConfig {
    /// Effective limits for `tenant_id`: the tenant's `limits` override
    /// when configured, otherwise `default_limits`. Tenants provisioned
    /// at runtime (DB-backed) have no config entry and get the defaults.
    pub fn limits_for(&self, tenant_id: &str) -> &TenantLimits {
        self.tenants
            .iter()
            .find(|t| t.id == tenant_id)
            .and_then(|t| t.limits.as_ref())
            .unwrap_or(&self.default_limits)
    }
}

fn default_self_monitoring_endpoint() -> String {
    "http://localhost:4317".to_string()
}

fn default_self_monitoring_interval() -> Duration {
    Duration::from_secs(60)
}

fn default_self_monitoring_tenant() -> String {
    "_system".to_string()
}

fn default_self_monitoring_dataset() -> String {
    "_monitoring".to_string()
}

fn default_trace_sample_ratio() -> f64 {
    0.1
}

fn default_deployment_environment() -> String {
    "production".to_string()
}

fn default_frontend_service_name() -> String {
    "signaldb-ui".to_string()
}

/// Browser (Explore UI) telemetry export.
///
/// The UI is always instrumented with OpenTelemetry so same-origin API calls
/// carry a W3C `traceparent`; this section controls whether the browser also
/// *exports* its spans, and where. The router serves these values to the
/// browser at runtime (`GET /ui/runtime-config.js`), so a single container
/// image can be pointed at any endpoint via config alone — no UI rebuild.
///
/// # Security
///
/// `api_key` is delivered to the browser and is therefore world-readable to
/// anyone who can load the UI. Use an **ingest-only** key scoped to
/// `tenant_id`, never an admin key. The browser posts cross-origin to the
/// acceptor; CORS for that key's origin is controlled per-key via
/// `allowed_origins` on the API key itself (see
/// `docs/users/authentication.md#origin-restriction-browsercors-ingestion`),
/// not by a setting here.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FrontendMonitoringConfig {
    /// Export browser spans to `endpoint`. When false the UI still runs its
    /// instrumentation (so `traceparent` propagation keeps working) but
    /// exports nothing.
    #[serde(default)]
    pub enabled: bool,
    /// OTLP/HTTP base URL the browser posts spans to. Must be reachable from
    /// the user's browser (not `localhost`), typically the acceptor's HTTP
    /// port, e.g. `http://signaldb.example:4318`. `/v1/traces` is appended if
    /// absent.
    #[serde(default)]
    pub endpoint: String,
    /// Ingest API key sent as `Authorization: Bearer` on browser exports.
    /// World-readable — use an ingest-only key (see the security note above).
    #[serde(default)]
    pub api_key: Option<String>,
    /// Tenant the browser telemetry is ingested under.
    #[serde(default = "default_self_monitoring_tenant")]
    pub tenant_id: String,
    /// Dataset the browser telemetry is ingested under.
    #[serde(default = "default_self_monitoring_dataset")]
    pub dataset_id: String,
    /// `service.name` on exported browser spans.
    #[serde(default = "default_frontend_service_name")]
    pub service_name: String,
}

impl Default for FrontendMonitoringConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            endpoint: String::new(),
            api_key: None,
            tenant_id: default_self_monitoring_tenant(),
            dataset_id: default_self_monitoring_dataset(),
            service_name: default_frontend_service_name(),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SelfMonitoringConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_self_monitoring_endpoint")]
    pub endpoint: String,
    #[serde(default = "default_self_monitoring_interval", with = "humantime_serde")]
    pub interval: Duration,
    #[serde(default = "default_self_monitoring_tenant")]
    pub tenant_id: String,
    #[serde(default = "default_self_monitoring_dataset")]
    pub dataset_id: String,
    /// Fraction of self-monitoring traces to sample (0.0 to 1.0).
    ///
    /// Overridden by the standard OTel env vars `OTEL_TRACES_SAMPLER` /
    /// `OTEL_TRACES_SAMPLER_ARG` when set.
    #[serde(default = "default_trace_sample_ratio")]
    pub trace_sample_ratio: f64,
    /// Value of the `deployment.environment.name` resource attribute on
    /// self-monitoring telemetry. Use the semconv well-known values where
    /// they apply: `production`, `staging`, `development`, `test`.
    #[serde(default = "default_deployment_environment")]
    pub environment: String,
    /// Profile this process's CPU and export OTLP profiles to `endpoint`
    /// under the self-monitoring tenant/dataset. Mutually exclusive with
    /// `[profiling]` (both use the SIGPROF-based sampler): when both are
    /// enabled the external `[profiling]` agent wins and this is skipped.
    #[serde(default)]
    pub profiles_enabled: bool,
    /// CPU sampling frequency for self-profiling, in Hz.
    #[serde(default = "default_profile_sample_rate_hz")]
    pub profile_sample_rate_hz: u32,
    /// How often a profile window is exported.
    #[serde(default = "default_profile_interval", with = "humantime_serde")]
    pub profile_interval: Duration,
    /// Also export a heap (`inuse_space`/bytes) profile each window. Requires
    /// the `jemalloc-profiling` build feature and jemalloc profiling active at
    /// runtime (`MALLOC_CONF=prof:true`); logs a warning and does nothing
    /// otherwise. Independent of CPU profiling (jemalloc does not use SIGPROF),
    /// so it can run alongside `profiles_enabled` or the external `[profiling]`
    /// agent. Uses the same `profile_interval`.
    #[serde(default)]
    pub heap_profiles_enabled: bool,
    /// Browser (Explore UI) telemetry export. Independent of the service-side
    /// self-monitoring above: the UI exports over HTTP to a browser-reachable
    /// endpoint, whereas `endpoint` here is the services' internal collector.
    #[serde(default)]
    pub frontend: FrontendMonitoringConfig,
}

impl Default for SelfMonitoringConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            endpoint: default_self_monitoring_endpoint(),
            interval: default_self_monitoring_interval(),
            tenant_id: default_self_monitoring_tenant(),
            dataset_id: default_self_monitoring_dataset(),
            trace_sample_ratio: default_trace_sample_ratio(),
            environment: default_deployment_environment(),
            profiles_enabled: false,
            profile_sample_rate_hz: default_profile_sample_rate_hz(),
            profile_interval: default_profile_interval(),
            heap_profiles_enabled: false,
            frontend: FrontendMonitoringConfig::default(),
        }
    }
}

/// 99 Hz rather than a round 100 so sampling does not run in lockstep with
/// periodic work and systematically over- or under-represent it.
fn default_profile_sample_rate_hz() -> u32 {
    99
}

fn default_profile_interval() -> Duration {
    Duration::from_secs(60)
}

fn default_pyroscope_url() -> String {
    "http://localhost:4040".to_string()
}

fn default_cpu_sample_rate() -> u32 {
    100
}

/// Continuous profiling configuration (CPU via Pyroscope, memory via
/// jemalloc when built with the `jemalloc-profiling` feature).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ProfilingConfig {
    /// Enable continuous profiling (default: false)
    #[serde(default)]
    pub enabled: bool,
    /// Pyroscope server URL profiles are pushed to
    #[serde(default = "default_pyroscope_url")]
    pub pyroscope_url: String,
    /// CPU profiling sample rate in Hz
    #[serde(default = "default_cpu_sample_rate")]
    pub cpu_sample_rate: u32,
    /// Enable memory (heap) profiling via jemalloc; requires binaries built
    /// with the `jemalloc-profiling` feature
    #[serde(default)]
    pub memory_profiling: bool,
}

impl Default for ProfilingConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            pyroscope_url: default_pyroscope_url(),
            cpu_sample_rate: default_cpu_sample_rate(),
            memory_profiling: false,
        }
    }
}

// Keep IcebergConfig for backward compatibility
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct IcebergConfig {
    /// Type of catalog backend (postgresql, sqlite)
    pub catalog_type: String,
    /// URI for the catalog backend (e.g., postgres://..., sqlite://...)
    pub catalog_uri: String,
    /// Path to the warehouse directory for storing table data
    pub warehouse_path: String,
}

impl Default for IcebergConfig {
    fn default() -> Self {
        Self {
            catalog_type: "memory".to_string(),
            catalog_uri: "memory://".to_string(),
            warehouse_path: ".data/warehouse".to_string(),
        }
    }
}

impl From<IcebergConfig> for SchemaConfig {
    fn from(iceberg_config: IcebergConfig) -> Self {
        Self {
            catalog_type: iceberg_config.catalog_type, // Preserve original catalog_type
            catalog_uri: iceberg_config.catalog_uri,
            ..Default::default()
        }
    }
}

/// Optional trace-ID posting lists. Shard count belongs to the table spec.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TraceIndexConfig {
    pub enabled: bool,
    #[serde(with = "humantime_serde")]
    pub hot_window: Duration,
    #[serde(with = "humantime_serde")]
    pub refresh_interval: Duration,
}

impl Default for TraceIndexConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            hot_window: Duration::from_secs(7200),
            refresh_interval: Duration::from_secs(60),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Configuration {
    /// Database configuration (used for internal storage)
    pub database: DatabaseConfig,
    /// Object storage configuration
    pub storage: StorageConfig,
    /// Service discovery configuration (enabled by default with SQLite)
    pub discovery: Option<DiscoveryConfig>,
    /// WAL configuration (includes buffering policies)
    pub wal: WalConfig,
    /// Schema configuration (defaults to in-memory provider)
    pub schema: SchemaConfig,
    /// Multi-tenant configuration
    pub tenants: TenantsConfig,
    /// Iceberg configuration (deprecated, use schema instead)
    pub iceberg: Option<IcebergConfig>,
    /// Authentication and multi-tenancy configuration
    #[serde(default)]
    pub auth: AuthConfig,
    #[serde(default)]
    pub self_monitoring: SelfMonitoringConfig,
    /// Continuous profiling configuration
    #[serde(default)]
    pub profiling: ProfilingConfig,
    /// Compactor configuration
    #[serde(default)]
    pub compactor: CompactorConfig,
    /// Querier resource limits
    #[serde(default)]
    pub querier: QuerierConfig,
    #[serde(default)]
    pub trace_index: TraceIndexConfig,
    /// Writer commit-coalescing policy
    #[serde(default)]
    pub writer: WriterConfig,
    /// Acceptor transport limits (request body / gRPC decode size)
    #[serde(default)]
    pub acceptor: AcceptorConfig,
    /// MCP (Model Context Protocol) server configuration
    #[serde(default)]
    pub mcp: McpConfig,
    /// Public-facing endpoints for this deployment, as reached from outside
    /// (used to answer `GET /api/v1/connection` and the MCP `connection_info`
    /// tool). All fields are optional; unset ones fall back to localhost
    /// defaults suitable only for local development.
    #[serde(default)]
    pub public: PublicEndpointsConfig,
    /// GitHub App integration (change: github-app-source-context). Absent
    /// by default: no GitHub surface is exposed.
    #[serde(default)]
    pub github: Option<GitHubAppConfig>,
    /// Tenant OTTL processor limits and reload cadence (change:
    /// tenant-ottl-processors).
    #[serde(default)]
    pub processors: ProcessorsConfig,
    /// Public read-only demo account (change: demo-mode). Disabled by
    /// default; when enabled, the router provisions a Viewer-only user and
    /// an HTTP middleware refuses every non-read request from it.
    #[serde(default)]
    pub demo: DemoConfig,
}

/// Public read-only demo account (change: demo-mode).
///
/// When `enabled`, the router provisions (at startup, and idempotently on
/// every restart) a local user with email `username` whose password is
/// re-hashed from `password` and whose only tenant membership is a `local`
/// Viewer row on `tenant_id`. An HTTP middleware then refuses every
/// non-read request the demo session sends, on top of the ordinary
/// `MembershipRole::Viewer` write denial — see `docs/operations/demo-mode.md`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct DemoConfig {
    pub enabled: bool,
    /// Tenant the demo user is a Viewer of. Required when `enabled`.
    pub tenant_id: String,
    /// Dataset the Explore UI pre-selects for the demo user, if any.
    pub dataset_id: Option<String>,
    pub username: String,
    pub password: String,
}

impl Default for DemoConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            tenant_id: String::new(),
            dataset_id: None,
            username: "demo@example.com".to_string(),
            password: "demo".to_string(),
        }
    }
}

impl DemoConfig {
    /// `enabled` without a `tenant_id` is a startup error: the middleware
    /// and provisioning both need a tenant to scope the account to.
    pub fn validate(&self) -> Result<(), String> {
        if self.enabled && self.tenant_id.trim().is_empty() {
            return Err("[demo].tenant_id is required when [demo].enabled is true".to_string());
        }
        Ok(())
    }
}

/// Tenant OTTL processor limits and the `ProcessorRegistry` reload cadence
/// (change: tenant-ottl-processors, design D5/D3).
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct ProcessorsConfig {
    /// How often a stale per-tenant `ProcessorRegistry` cache entry is
    /// refreshed from the catalog. Also the cross-process propagation bound
    /// for a processor write, surfaced to callers as
    /// `applies_within_seconds`.
    #[serde(with = "humantime_serde")]
    pub reload_interval: Duration,
    /// Maximum payload size accepted by `POST /api/v1/processors:test`.
    pub test_payload_max_bytes: usize,
    /// Maximum number of OTTL statements a single processor may carry.
    pub max_statements: usize,
    /// Maximum length of a regex literal in an OTTL statement, enforced at
    /// compile time.
    pub max_regex_len: usize,
}

impl Default for ProcessorsConfig {
    fn default() -> Self {
        Self {
            reload_interval: Duration::from_secs(30),
            test_payload_max_bytes: 1024 * 1024,
            max_statements: 200,
            max_regex_len: 2048,
        }
    }
}

/// Public-facing endpoint URLs for this deployment, as reached from outside
/// the cluster (e.g. through a load balancer or reverse proxy). Distinct from
/// the bind addresses in `[acceptor]`/`[router]`/`[mcp]`, which describe what
/// a service listens on locally.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct PublicEndpointsConfig {
    /// Public OTLP/gRPC endpoint, e.g. `https://otlp.example.com:4317`.
    /// Env: SIGNALDB__PUBLIC__OTLP_GRPC_URL
    pub otlp_grpc_url: Option<String>,
    /// Public OTLP/HTTP endpoint base URL, e.g. `https://otlp.example.com:4318`.
    /// Signal paths (`/v1/traces`, etc.) are appended by consumers.
    /// Env: SIGNALDB__PUBLIC__OTLP_HTTP_URL
    pub otlp_http_url: Option<String>,
    /// Public base URL of the router's HTTP API, e.g.
    /// `https://signaldb.example.com`.
    /// Env: SIGNALDB__PUBLIC__API_URL
    pub api_url: Option<String>,
    /// Public URL of the MCP Streamable HTTP endpoint, e.g.
    /// `https://signaldb.example.com/mcp`. Falls back to
    /// `[mcp.oauth].resource_url` when unset.
    /// Env: SIGNALDB__PUBLIC__MCP_URL
    pub mcp_url: Option<String>,
}

/// `configured`, trailing-slash-trimmed, else `default` verbatim.
fn resolved(configured: &Option<String>, default: &str) -> String {
    configured
        .as_deref()
        .map(|v| v.trim_end_matches('/'))
        .unwrap_or(default)
        .to_string()
}

/// The local-development fallback URL for a `[public]` field bound to `port`.
fn localhost_default(port: u16) -> String {
    format!("http://localhost:{port}")
}

/// This deployment's public endpoints as resolved, effective values: parsed
/// URLs for the two OTLP endpoints (rejecting a malformed `[public]` entry up
/// front, rather than at every consumer), and the plain strings/`Option` the
/// router API URL and MCP URL need. Built by [`PublicEndpointsConfig::resolve`].
#[derive(Clone, Debug)]
pub struct PublicEndpoints {
    pub otlp_grpc: url::Url,
    pub otlp_http: url::Url,
    pub api_url: String,
    pub mcp_url: Option<String>,
    /// Whether every required `[public]` field (`otlp_grpc_url`,
    /// `otlp_http_url`, `api_url`) has been explicitly set. `mcp_url` is
    /// optional and does not count. `false` means at least one of the
    /// required URLs above is a localhost fallback, unlikely to be reachable
    /// from outside this machine — see `notes` for which.
    pub configured: bool,
    /// One entry per unset required `[public]` field, naming the field and
    /// the localhost default it falls back to. Empty when `configured` is
    /// true.
    pub notes: Vec<String>,
}

/// Why a `[public]` URL was rejected.
#[derive(Debug, thiserror::Error)]
pub enum PublicEndpointsErrorReason {
    #[error("{0}")]
    Parse(#[from] url::ParseError),
    #[error("scheme must be http or https, got {0:?}")]
    UnsupportedScheme(String),
    #[error("URL has no host")]
    MissingHost,
}

/// A `[public]` URL failed validation. Carries the offending field name so
/// the message is actionable without the caller re-deriving it.
#[derive(Debug, thiserror::Error)]
#[error("invalid public.{field} URL {value:?}: {reason}")]
pub struct PublicEndpointsError {
    field: &'static str,
    value: String,
    #[source]
    reason: PublicEndpointsErrorReason,
}

/// Parses `value` and requires an `http`/`https` scheme and a host, so every
/// `[public]` URL fails startup with a clear, field-named message instead of
/// misbehaving at a random consumer (a host-less `file:///…` or a
/// non-network scheme like `ftp://`).
fn validate_public_url(
    value: String,
    field: &'static str,
) -> Result<url::Url, PublicEndpointsError> {
    let err = |reason: PublicEndpointsErrorReason| PublicEndpointsError {
        field,
        value: value.clone(),
        reason,
    };
    let url = url::Url::parse(&value).map_err(|source| err(source.into()))?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return Err(err(PublicEndpointsErrorReason::UnsupportedScheme(
            url.scheme().to_string(),
        )));
    }
    if url.host_str().is_none() {
        return Err(err(PublicEndpointsErrorReason::MissingHost));
    }
    Ok(url)
}

/// The getters below (`otlp_grpc_url`, `otlp_http_url`, `api_url`, `mcp_url`)
/// each return the effective value for one `[public]` field: the configured
/// value (trailing slash trimmed), or a `localhost` fallback suitable only
/// for local development. Prefer [`PublicEndpointsConfig::resolve`], which
/// parses and validates all of them together.
impl PublicEndpointsConfig {
    /// True when every required public endpoint (`otlp_grpc_url`,
    /// `otlp_http_url`, `api_url`) has been explicitly configured. `mcp_url`
    /// is optional and does not count: it has no localhost fallback to warn
    /// about, only a `None` absence.
    pub fn is_configured(&self) -> bool {
        self.otlp_grpc_url.is_some() && self.otlp_http_url.is_some() && self.api_url.is_some()
    }

    pub fn otlp_grpc_url(&self) -> String {
        resolved(
            &self.otlp_grpc_url,
            &localhost_default(crate::endpoints::DEFAULT_OTLP_GRPC_PORT),
        )
    }

    pub fn otlp_http_url(&self) -> String {
        resolved(
            &self.otlp_http_url,
            &localhost_default(crate::endpoints::DEFAULT_OTLP_HTTP_PORT),
        )
    }

    pub fn api_url(&self) -> String {
        resolved(
            &self.api_url,
            &localhost_default(crate::endpoints::DEFAULT_ROUTER_HTTP_PORT),
        )
    }

    /// This section's `mcp_url`, else the OAuth resource URL the MCP surface
    /// is bound to, else `None` (no MCP endpoint is known).
    pub fn mcp_url(&self, oauth: &OAuthConfig) -> Option<String> {
        self.mcp_url
            .as_deref()
            .or(oauth.resource_url.as_deref())
            .map(|v| v.trim_end_matches('/').to_string())
    }

    /// Parses and validates every `[public]` URL — requiring an `http`/`https`
    /// scheme and a host on all four fields — and returns the effective
    /// values consumers need. Called once at config load so a malformed URL
    /// fails startup with a clear message instead of a 500 on first request.
    pub fn resolve(&self, oauth: &OAuthConfig) -> Result<PublicEndpoints, PublicEndpointsError> {
        let otlp_grpc_value = self.otlp_grpc_url();
        let otlp_http_value = self.otlp_http_url();
        let api_url_value = self.api_url();
        let otlp_grpc = validate_public_url(otlp_grpc_value.clone(), "otlp_grpc_url")?;
        let otlp_http = validate_public_url(otlp_http_value.clone(), "otlp_http_url")?;
        validate_public_url(api_url_value.clone(), "api_url")?;
        let mcp_url = self.mcp_url(oauth);
        if let Some(url) = mcp_url.as_ref() {
            validate_public_url(url.clone(), "mcp_url")?;
        }

        let mut notes = Vec::new();
        if self.otlp_grpc_url.is_none() {
            notes.push(format!(
                "public.otlp_grpc_url is not set; falling back to {otlp_grpc_value}"
            ));
        }
        if self.otlp_http_url.is_none() {
            notes.push(format!(
                "public.otlp_http_url is not set; falling back to {otlp_http_value}"
            ));
        }
        if self.api_url.is_none() {
            notes.push(format!(
                "public.api_url is not set; falling back to {api_url_value}"
            ));
        }

        Ok(PublicEndpoints {
            otlp_grpc,
            otlp_http,
            api_url: api_url_value,
            mcp_url,
            configured: self.is_configured(),
            notes,
        })
    }
}

/// Configuration for the standalone `signaldb-mcp` server.
///
/// The MCP server is a thin, credential-forwarding client: it forwards the
/// caller's bearer token to the router's HTTP API via `signaldb-sdk` and holds
/// no privileged credential of its own.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct McpConfig {
    /// Whether the MCP server runs. Off by default so a plain deployment does
    /// not open an extra port until explicitly enabled.
    #[serde(default)]
    pub enabled: bool,
    /// Address the Streamable HTTP transport binds to (serves MCP at `/mcp`).
    /// Defaults to loopback (`127.0.0.1:8228`); a non-loopback bind forwards
    /// live bearer credentials and must sit behind TLS.
    #[serde(default = "McpConfig::default_bind")]
    pub bind_address: String,
    /// Base URL of the router HTTP API the MCP server forwards to. When unset,
    /// it is resolved via service discovery like any other downstream call.
    #[serde(default)]
    pub router_url: Option<String>,
    /// Base URL of the SignalDB UI (e.g. `https://signaldb.example.com`). When
    /// set, tool results that map to a UI view carry a `_links.ui` deep link;
    /// unset, no such link is added.
    #[serde(default)]
    pub ui_base_url: Option<String>,
    /// Overall timeout, in seconds, for HTTP requests the MCP server forwards
    /// to the router. Guards MCP tool calls against a hung router.
    /// Env: SIGNALDB__MCP__ROUTER_TIMEOUT
    #[serde(default = "McpConfig::default_router_timeout")]
    pub router_timeout: u64,
    /// Maximum number of tool calls one MCP session may have in flight at
    /// once. A call arriving at the limit waits briefly for a permit and then
    /// fails with a distinct "too many concurrent tool calls" error.
    /// Env: SIGNALDB__MCP__MAX_CONCURRENT_TOOL_CALLS
    #[serde(default = "McpConfig::default_max_concurrent_tool_calls")]
    pub max_concurrent_tool_calls: usize,
    /// OAuth 2.1 authorization-server settings for the MCP surface. The router
    /// serves the authorization server; the sidecar ignores this section.
    #[serde(default)]
    pub oauth: OAuthConfig,
}

/// OAuth 2.1 authorization-server configuration for the MCP surface
/// (change: mcp-oauth-dcr). Consumed by the router, which hosts the
/// authorization server; the standalone sidecar ignores it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct OAuthConfig {
    /// Whether the router serves the OAuth authorization-server surface
    /// (discovery, dynamic client registration, `/authorize`, `/token`). Off by
    /// default so a plain deployment exposes no OAuth endpoints.
    #[serde(default)]
    pub enabled: bool,
    /// Absolute base URL of this authorization server as reached by external
    /// OAuth clients (e.g. `https://signaldb.example.com`). Used to build the
    /// absolute URLs in the discovery documents. Required when `enabled`.
    #[serde(default)]
    pub issuer_url: Option<String>,
    /// Absolute URL of the MCP resource the issued tokens are bound to — their
    /// audience (e.g. `https://signaldb.example.com/mcp`). A token presented to
    /// a different resource is rejected. Required when `enabled`.
    #[serde(default)]
    pub resource_url: Option<String>,
    /// Lifetime of issued access tokens.
    #[serde(with = "humantime_serde", default = "default_access_token_ttl")]
    pub access_token_ttl: Duration,
    /// Lifetime of issued refresh tokens.
    #[serde(with = "humantime_serde", default = "default_refresh_token_ttl")]
    pub refresh_token_ttl: Duration,
    /// Lifetime of authorization codes; kept short to limit replay.
    #[serde(with = "humantime_serde", default = "default_authorization_code_ttl")]
    pub authorization_code_ttl: Duration,
}

fn default_access_token_ttl() -> Duration {
    Duration::from_secs(60 * 60) // 1 hour
}

fn default_refresh_token_ttl() -> Duration {
    Duration::from_secs(60 * 60 * 24 * 30) // 30 days
}

fn default_authorization_code_ttl() -> Duration {
    Duration::from_secs(60) // 60 seconds
}

impl Default for OAuthConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            issuer_url: None,
            resource_url: None,
            access_token_ttl: default_access_token_ttl(),
            refresh_token_ttl: default_refresh_token_ttl(),
            authorization_code_ttl: default_authorization_code_ttl(),
        }
    }
}

impl McpConfig {
    fn default_bind() -> String {
        // Loopback by default: the server forwards live bearer credentials, so
        // it must not accept off-host connections in plaintext. Binding a
        // non-loopback address is an explicit opt-in that should sit behind TLS.
        "127.0.0.1:8228".to_string()
    }

    fn default_router_timeout() -> u64 {
        // Generous enough for slow analytical queries through the router,
        // small enough that a hung router cannot hang MCP tool calls forever.
        30
    }

    fn default_max_concurrent_tool_calls() -> usize {
        // Enough for an agent fanning out a handful of parallel lookups; small
        // enough that one runaway session cannot monopolise the sidecar.
        8
    }
}

impl Default for McpConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            bind_address: Self::default_bind(),
            router_url: None,
            ui_base_url: None,
            router_timeout: Self::default_router_timeout(),
            max_concurrent_tool_calls: Self::default_max_concurrent_tool_calls(),
            oauth: OAuthConfig::default(),
        }
    }
}

impl Default for Configuration {
    fn default() -> Self {
        Self {
            database: DatabaseConfig::default(),
            storage: StorageConfig::default(),
            // Enable discovery by default for configless operation
            discovery: Some(DiscoveryConfig::default()),
            wal: WalConfig::default(),
            // Schema defaults to in-memory provider
            schema: SchemaConfig::default(),
            // Tenants disabled by default
            tenants: TenantsConfig::default(),
            // Iceberg is optional and not enabled by default
            iceberg: None,
            // Auth disabled by default
            auth: AuthConfig::default(),
            self_monitoring: SelfMonitoringConfig::default(),
            profiling: ProfilingConfig::default(),
            compactor: CompactorConfig::default(),
            querier: QuerierConfig::default(),
            trace_index: TraceIndexConfig::default(),
            writer: WriterConfig::default(),
            acceptor: AcceptorConfig::default(),
            mcp: McpConfig::default(),
            public: PublicEndpointsConfig::default(),
            github: None,
            processors: ProcessorsConfig::default(),
            demo: DemoConfig::default(),
        }
    }
}

/// Writer commit-coalescing policy.
///
/// The writer commits ingested data to Iceberg asynchronously via its
/// background processing loop, coalescing pending entries per
/// `(tenant, dataset, table)` so a high-frequency producer does not force one
/// Iceberg snapshot (and one catalog metadata write) per request. A group is
/// committed when `commit_interval` has elapsed since its last commit OR its
/// pending rows reach `max_uncommitted_rows`, whichever comes first. The row
/// bound is a burst safety valve that triggers an *earlier* commit; it is never
/// a minimum that delays a low-volume group. See `[writer]` in
/// `signaldb.dist.toml`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct WriterConfig {
    /// Pack repeated typed resources into Parquet dictionaries. Upgrade all
    /// readers and compactors before enabling this storage format.
    #[serde(default)]
    pub resource_dictionary: bool,
    /// Maximum time a group's rows may wait before being committed. Guarantees
    /// liveness for low-volume tables (a single row commits after this
    /// elapses). Set to `0s` to commit on every processing tick (near the
    /// legacy synchronous cadence).
    #[serde(with = "humantime_serde")]
    pub commit_interval: Duration,
    /// Row count at which a group is committed early, before `commit_interval`
    /// elapses, so a burst does not accumulate an unbounded in-memory batch or
    /// one oversized commit.
    pub max_uncommitted_rows: usize,
    /// Number of previous Iceberg `metadata.json` versions to retain per table
    /// (`write.metadata.previous-versions-max`). Older metadata files are
    /// deleted on commit (`write.metadata.delete-after-commit.enabled`),
    /// bounding on-disk metadata growth under continuous ingestion. Applied at
    /// table creation.
    pub metadata_previous_versions_max: usize,
    /// How often the writer re-runs the signal-table reconciler over the
    /// tenant registry, so datasets created while it was down and datasets
    /// added at runtime converge without a restart.
    ///
    /// A pass always runs at startup; this governs only the periodic re-run.
    /// Set to `0s` to disable periodic passes.
    ///
    /// Lives under `[writer]` rather than `[schema]` on purpose: a schema
    /// field could be overridden per tenant, and a per-tenant reconcile
    /// interval is meaningless.
    #[serde(with = "humantime_serde")]
    pub table_reconcile_interval: Duration,
    /// How long a WAL idempotency marker left by *another* writer id is kept
    /// on a table before it is deleted. `0s` disables retirement.
    ///
    /// Each marker is a permanent table property, and a new writer id appears
    /// whenever a WAL directory is created or wiped, so without retirement the
    /// property set grows forever and every entry is paid for in
    /// `metadata.json` on every read and commit (#1307).
    ///
    /// A marker is live evidence that its writer committed rows it may not
    /// have marked processed yet, so this must comfortably exceed the longest
    /// a writer could be down while still holding undrained WAL entries.
    /// Retiring one too early makes that writer re-insert those rows as
    /// duplicates when it returns.
    #[serde(with = "humantime_serde")]
    pub wal_marker_retention: Duration,
    /// Byte budget for how much WAL backlog one drain cycle decodes from a
    /// single WAL, oldest entries first. `0` disables the budget (decode
    /// everything pending, the legacy behavior).
    ///
    /// Without a budget, replaying a multi-GB backlog after an outage
    /// deserializes the entire thing to Arrow in one tick — 2-3x the
    /// on-disk size once transform and Parquet encode buffers are counted —
    /// which OOM-kills the writer and restarts into the same backlog
    /// (crash loop). Entries left out by the budget stay durable and
    /// unprocessed in the WAL; later cycles pick up where this one stopped.
    /// A `Flush` marker is always included regardless of the budget, so a
    /// scoped flush request is never starved by an unrelated backlog.
    pub max_drain_bytes_per_cycle: u64,
    /// Wall-clock budget for one group's commit attempt (table-writer
    /// creation, idempotency-marker load, and the Iceberg/catalog append),
    /// applied per group via `tokio::time::timeout`.
    ///
    /// Without this, a stalled catalog or object-store call on one group
    /// hangs that group's future forever, which stalls the whole cycle's
    /// drain and — because `do_action("flush")` waits on the processor lock
    /// as part of its own budget — every other tenant's forced flush too.
    /// Expiry is classified as a transient commit failure (same handling as
    /// #1399's catalog/object-store outages): the group's entries stay
    /// pending and are retried next cycle, never dead-lettered.
    #[serde(with = "humantime_serde")]
    pub group_commit_timeout: Duration,
    /// How long an ingest id (the batch content fingerprint carried in
    /// `do_put`'s `app_metadata`) is remembered so a copy of a batch that
    /// reaches this writer again -- an acceptor retry, or a client's resend
    /// through any acceptor -- is deduped instead of re-inserted (issue
    /// #1734 step 2). Sized for roughly one writer restart plus the
    /// clients' and acceptor's retry horizon, not for long-term storage:
    /// the cache is in-memory only, rebuilt at startup from ingest ids
    /// still present in this writer's own WAL entries within the window.
    #[serde(with = "humantime_serde")]
    pub ingest_dedup_window: Duration,
}

impl WriterConfig {
    /// Whether the writer should run periodic reconcile passes after the
    /// startup one.
    pub fn periodic_table_reconcile_enabled(&self) -> bool {
        !self.table_reconcile_interval.is_zero()
    }
}

impl Default for WriterConfig {
    fn default() -> Self {
        Self {
            resource_dictionary: false,
            commit_interval: Duration::from_secs(5),
            max_uncommitted_rows: 100_000,
            metadata_previous_versions_max: 100,
            table_reconcile_interval: Duration::from_secs(300),
            // 30 days: long enough that a writer down that long with undrained
            // entries is an operational incident rather than a retention
            // question, short enough that a fleet recreating WAL directories
            // does not carry an unbounded marker set.
            wal_marker_retention: Duration::from_secs(30 * 24 * 3600),
            // 256 MiB: generous for a homelab-scale writer while still
            // keeping a multi-GB post-outage backlog from being decoded to
            // Arrow in one tick.
            max_drain_bytes_per_cycle: 256 * 1024 * 1024,
            // 120s: generous for a slow catalog/object-store round trip
            // under normal contention, short enough that a genuinely stalled
            // dependency does not hold up a whole drain cycle indefinitely.
            group_commit_timeout: Duration::from_secs(120),
            // 1h: roughly 43k ids / a few MB at hive's rate (see #1734's
            // design comment), comfortably longer than a writer restart.
            ingest_dedup_window: Duration::from_secs(3600),
        }
    }
}

/// Resource limits for the querier service.
///
/// The querier executes client-controlled queries in a shared process;
/// without limits a single query can exhaust process memory or run
/// unbounded. See `[querier]` in `signaldb.dist.toml`.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct QuerierConfig {
    /// Maximum memory the query engine may use, in MiB. Three cases:
    ///
    /// - `Some(n)` with `n > 0`: bounded to `n` MiB.
    /// - `Some(0)`: explicitly unbounded (an operator opt-out).
    /// - `None`: a bounded default sized from host RAM
    ///   (`QuerierConfig::effective_memory_limit_mb`, #1359, #941).
    pub memory_limit_mb: Option<u64>,
    /// Fraction of `memory_limit_mb` usable by query operators before
    /// they spill or fail (0.0–1.0).
    pub memory_pool_fraction: f64,
    /// Memory budget for the Parquet file-metadata (footer) cache, in MiB.
    ///
    /// A point lookup is dominated by opening candidate Parquet files, not by
    /// scanning them; the footers are immutable, so caching them makes a
    /// repeated lookup skip the reads entirely. `0` disables footer caching.
    /// This budget is separate from `memory_limit_mb`, which bounds query
    /// operators.
    pub parquet_metadata_cache_mb: u64,
    /// How long a resolved Iceberg table is reused before the querier loads
    /// it from the catalog again.
    ///
    /// Each load is a catalog query plus a metadata read from object store,
    /// paid once per table per query without the cache. A table's newly
    /// committed snapshot becomes visible within this delay; a newly
    /// created table is visible immediately, since a missing table is never
    /// cached. `0s` disables the cache.
    #[serde(with = "humantime_serde")]
    pub table_cache_ttl: Duration,
    /// Wall-clock timeout applied to each Flight query.
    #[serde(with = "humantime_serde")]
    pub query_timeout: Duration,
    /// Row cap applied to raw SQL queries received over Flight.
    pub max_sql_rows: usize,
    /// Upper bound for the client-supplied `limit` on trace search.
    pub max_search_limit: usize,
    /// Maximum queries a single tenant may run concurrently. Excess
    /// queries are rejected with RESOURCE_EXHAUSTED. `0` means unlimited.
    pub max_concurrent_queries_per_tenant: usize,
    /// DataFusion scan/pushdown tuning for the query engine. See
    /// `[querier.datafusion]` in `signaldb.dist.toml`.
    pub datafusion: QuerierDataFusionConfig,
    /// Row cap on a Query IR `correlate` stage's joined output (`irVersion`
    /// 8's span-to-parent join). A span has at most one parent, so the join
    /// itself can't fan out beyond the child side except for duplicate
    /// `span_id`s; this bounds that pathological case. Reaching the cap
    /// truncates the result rather than failing the query, reported through
    /// the response's warnings.
    pub correlate_max_rows: usize,
    /// Row cap on the source relation a signal-target `correlate` stage
    /// materializes before scanning its target (`irVersion` 11). A larger
    /// source fails the query with a resource error instead of running
    /// unbounded; narrow the source (`topk`/`limit`/`where`) to fit. Must be
    /// greater than zero.
    pub correlate_max_source_rows: usize,
    /// Span cap on one trace a Query IR `match` stage evaluates
    /// (`irVersion` 12). A larger trace fails the query naming the trace;
    /// it is never truncated. Must be greater than zero.
    pub match_max_trace_spans: usize,
    /// Byte budget on one trace a `match` stage buffers (the value bytes of
    /// its rows). A larger trace fails the query naming the trace. Must be
    /// greater than zero.
    pub match_max_trace_bytes: usize,
    /// Node cap on a Query IR `graph` result. Past it the graph keeps the
    /// `focus` node, then the highest-traffic nodes, and reports how many
    /// it dropped in a warning.
    pub graph_max_nodes: usize,
    /// Rows (or traces) per Query IR page when a document's `page.size` is
    /// omitted.
    pub page_default_size: u32,
    /// Largest `page.size` a document may request; above it is a 400.
    pub page_max_size: u32,
    /// Byte budget of one page: past it the page ends early at a sort-key
    /// boundary and still carries a cursor.
    pub page_max_bytes: usize,
    /// Rows that may share one full sort key at a page boundary; a larger
    /// tie group fails the page (add an `order` key).
    pub page_max_tie_rows: usize,
    /// Rows (or traces) one cursor chain may walk; the page past it fails.
    pub page_max_walk_rows: u64,
    /// Lifetime of a page cursor from issue; an older one is a 410.
    #[serde(with = "humantime_serde")]
    pub page_cursor_ttl: Duration,
    /// Smallest live-tail settle delay: at least the ingest-to-queryable lag
    /// (the writer's commit interval plus its loop tick). A requested settle
    /// is clamped to `[tail_min_settle, tail_max_settle]`.
    #[serde(with = "humantime_serde")]
    pub tail_min_settle: Duration,
    #[serde(with = "humantime_serde")]
    pub tail_max_settle: Duration,
    /// A tail cursor further behind than this skips forward, with a
    /// `tail_lagged` warning.
    #[serde(with = "humantime_serde")]
    pub tail_max_lag: Duration,
    /// Longest span a traces tail delivers (it tails by span end time).
    #[serde(with = "humantime_serde")]
    pub tail_max_span_duration: Duration,
    /// Warm-tier containment-index prefilter tuning. See
    /// `[querier.warm_index]` in `signaldb.dist.toml`.
    pub warm_index: WarmIndexQuerierConfig,
}

impl QuerierConfig {
    /// The memory limit the query engine runs with, in MiB; `0` means
    /// unbounded.
    ///
    /// An unset `memory_limit_mb` resolves to a bounded default, so a
    /// querier left at its defaults cannot let one heavy query exhaust
    /// process memory (#1359, #941) — in the monolith, taking ingest down
    /// with it. `Some(_)`, including the explicit `Some(0)` unbounded
    /// opt-out, is an operator choice and is returned as is.
    ///
    /// The default is `min(50% of total_ram_bytes, 4096 MiB)`, floored at
    /// 256 MiB so a small host still gets a working pool. Takes the host's
    /// total RAM as a parameter (rather than reading it via `sysinfo`
    /// itself) so the resolution is unit-testable without mocking the OS.
    pub fn effective_memory_limit_mb(&self, total_ram_bytes: u64) -> u64 {
        if let Some(mb) = self.memory_limit_mb {
            return mb;
        }
        const MIB: u64 = 1024 * 1024;
        const MAX_DEFAULT_MB: u64 = 4096;
        const FLOOR_MB: u64 = 256;
        let half_ram_mb = (total_ram_bytes / MIB) / 2;
        half_ram_mb.clamp(FLOOR_MB, MAX_DEFAULT_MB)
    }
}

/// Above observed Grafana panel parallelism, low enough that one tenant
/// cannot occupy every query slot of a shared querier (#941).
const DEFAULT_MAX_CONCURRENT_QUERIES_PER_TENANT: usize = 8;

impl Default for QuerierConfig {
    fn default() -> Self {
        Self {
            memory_limit_mb: None,
            memory_pool_fraction: 0.8,
            parquet_metadata_cache_mb: 128,
            table_cache_ttl: Duration::from_secs(1),
            query_timeout: Duration::from_secs(60),
            max_sql_rows: 1_000_000,
            max_search_limit: 1_000,
            max_concurrent_queries_per_tenant: DEFAULT_MAX_CONCURRENT_QUERIES_PER_TENANT,
            datafusion: QuerierDataFusionConfig::default(),
            correlate_max_rows: 5_000_000,
            correlate_max_source_rows: 10_000,
            match_max_trace_spans: 100_000,
            match_max_trace_bytes: 64 * 1024 * 1024,
            graph_max_nodes: 200,
            page_default_size: 1_000,
            page_max_size: 10_000,
            page_max_bytes: 16 * 1024 * 1024,
            page_max_tie_rows: 10_000,
            page_max_walk_rows: 1_000_000,
            page_cursor_ttl: Duration::from_secs(15 * 60),
            tail_min_settle: Duration::from_secs(10),
            tail_max_settle: Duration::from_secs(5 * 60),
            tail_max_lag: Duration::from_secs(5 * 60),
            tail_max_span_duration: Duration::from_secs(60 * 60),
            warm_index: WarmIndexQuerierConfig::default(),
        }
    }
}

/// Selectivity/cost knobs for the warm containment-index scan prefilter (see
/// `openspec/changes/archive/2026-09-30-otel-native-schema`, spec `typed-attribute-storage`,
/// "Warm tier"). Has no effect on a table that wasn't written with the warm
/// index (`[schema].warm_index` on the writer); this only tunes whether and
/// how aggressively an opted-in table's scans are pruned by it.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct WarmIndexQuerierConfig {
    /// Whether the querier probes the warm containment index at all.
    pub enabled: bool,
    /// Fewer candidate files than this and probing isn't worth the I/O.
    pub min_files: usize,
    /// Files to sample before committing to a full probe.
    pub sample_files: usize,
    /// Sample keep ratio above which the predicate isn't selective enough
    /// to be worth a full probe.
    pub max_keep_ratio: f64,
    /// Bound on in-flight per-file probes.
    pub probe_concurrency: usize,
}

impl Default for WarmIndexQuerierConfig {
    fn default() -> Self {
        // Mirrors querier::query::warm_index::WarmIndexGate::default(); kept
        // here as plain values since the gate type itself lives in the
        // querier crate, downstream of this one.
        Self {
            enabled: true,
            min_files: 4,
            sample_files: 16,
            max_keep_ratio: 0.5,
            probe_concurrency: 16,
        }
    }
}

/// DataFusion session options the querier sets away from DataFusion's own
/// defaults.
///
/// All three default to `true` here (DataFusion defaults them to `false`):
/// SignalDB's predicates are typically highly selective (trace-id lookups,
/// label filters), which is the regime where statistics-based file grouping
/// and Parquet late materialization pay off. The knobs exist to switch the
/// behavior off for workloads dominated by unselective scans, where row-level
/// filter pushdown can regress.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct QuerierDataFusionConfig {
    /// Pack files with non-overlapping statistics into the same file group,
    /// eliminating sorts when per-file min/max statistics (attached by the
    /// Iceberg provider) already order the files.
    pub split_file_groups_by_statistics: bool,
    /// Apply filter predicates during Parquet decoding (late
    /// materialization) so non-matching rows never decode the remaining
    /// columns.
    pub pushdown_filters: bool,
    /// Reorder pushed-down filters so cheap, selective predicates are
    /// evaluated first. Only meaningful when `pushdown_filters` is enabled.
    pub reorder_filters: bool,

    /// Row count of the batches a query scan feeds downstream (e.g. into a
    /// sort).
    ///
    /// The querier sorts over the same wide-row tables the compactor
    /// compacts — see [`CompactorConfig::scan_batch_size`] for why an
    /// unbounded row count turns a wide-row batch into a multi-gigabyte,
    /// unspillable `ExternalSorter` reservation (issue #1359, the querier
    /// analogue of #1064).
    ///
    /// `0` restores DataFusion's default (8192 rows).
    ///
    /// Default: 1024.
    /// Env: SIGNALDB__QUERIER__DATAFUSION__BATCH_SIZE
    pub batch_size: usize,

    /// DataFusion partition fan-out for the query scan.
    ///
    /// Unlike the compactor, queries are latency-sensitive interactive
    /// requests, so the default leaves DataFusion's own fan-out
    /// (available parallelism) in place rather than trading it away for a
    /// smaller memory ceiling. Lower it to bound how many concurrent
    /// `ExternalSorter`s divide a single query's share of `memory_limit_mb`,
    /// mirroring `[compactor].target_partitions`.
    ///
    /// `0` restores DataFusion's default (available parallelism).
    ///
    /// Default: 0.
    /// Env: SIGNALDB__QUERIER__DATAFUSION__TARGET_PARTITIONS
    pub target_partitions: usize,

    /// Memory in MB each spilling sort holds back so its spill merge can run
    /// (`datafusion.execution.sort_spill_reservation_bytes`).
    ///
    /// This is headroom taken out of `memory_limit_mb`, not added to it; see
    /// [`CompactorConfig::sort_spill_reservation_mb`] for the same knob on
    /// the compaction side.
    ///
    /// `0` means no headroom at all, which DataFusion permits.
    ///
    /// Default: 10 MB (DataFusion's default).
    /// Env: SIGNALDB__QUERIER__DATAFUSION__SORT_SPILL_RESERVATION_MB
    pub sort_spill_reservation_mb: u64,
}

impl Default for QuerierDataFusionConfig {
    fn default() -> Self {
        Self {
            split_file_groups_by_statistics: true,
            pushdown_filters: true,
            reorder_filters: true,
            batch_size: 1024,
            target_partitions: 0,
            sort_spill_reservation_mb: default_sort_spill_reservation_mb(),
        }
    }
}

impl fmt::Display for Configuration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Configuration error")
    }
}

impl Error for Configuration {}

impl Configuration {
    pub fn load() -> Result<Self, Box<figment::Error>> {
        Self::load_from_path(std::path::Path::new("signaldb.toml"))
    }

    pub fn load_from_path(path: &std::path::Path) -> Result<Self, Box<figment::Error>> {
        let figment = Figment::from(Serialized::defaults(Configuration::default()))
            .merge(Toml::file(path))
            // Support both single-underscore (legacy) and double-underscore (new) env vars
            // Single underscore for simple configs: SIGNALDB_DATABASE_DSN
            .merge(Env::prefixed("SIGNALDB_").split("_"))
            .merge(
                Env::prefixed("SIGNALDB_TRACE_INDEX_")
                    .map(|key| format!("trace_index.{key}").into()),
            )
            // Double underscore for fields with underscores: SIGNALDB__COMPACTOR__TICK_INTERVAL
            .merge(Env::prefixed("SIGNALDB__").split("__"));

        // `[self_monitoring.frontend].allowed_origins` used to drive the
        // acceptor's (instance-wide) CORS layer; that layer is now per-API-key
        // (`allowed_origins` on the key itself). `FrontendMonitoringConfig` no
        // longer has this field, so Figment would otherwise silently drop it —
        // and a key with no restriction of its own becomes reachable from any
        // browser origin, the opposite of what this setting used to guarantee.
        // Reject startup instead, the same way a legacy `dataset_id` field is
        // rejected rather than silently ignored.
        if figment
            .find_value("self_monitoring.frontend.allowed_origins")
            .is_ok()
        {
            return Err(Box::new(figment::Error::from(
                "[self_monitoring.frontend].allowed_origins is no longer supported: CORS for \
                 browser ingest is now enforced per API key, via that key's own \
                 `allowed_origins` restriction, not by one instance-wide list. Remove this field; \
                 if you relied on it to restrict which origins the frontend's ingest key could be \
                 used from, set `allowed_origins` on that key instead (see \
                 docs/users/authentication.md#origin-restriction-browsercors-ingestion)."
                    .to_string(),
            )));
        }

        let mut config: Configuration = figment.extract().map_err(Box::new)?;

        config.ensure_self_monitoring_tenant();
        config
            .validate()
            .map_err(|e| Box::new(figment::Error::from(e)))?;
        // Fail fast on a malformed `[public]` URL rather than 500ing the
        // first `GET /api/v1/connection` call after startup.
        config
            .public
            .resolve(&config.mcp.oauth)
            .map_err(|error| Box::new(figment::Error::from(error.to_string())))?;
        Ok(config)
    }

    /// Configuration-wide invariants that must hold before a service starts,
    /// beyond what serde's field-level deserialization already checks.
    /// `[auth.oidc]` (change: oidc-login, see [`OidcConfig::validate`]) and
    /// `[github]` (change: github-app-source-context, see
    /// [`GitHubAppConfig::validate`]), and the `[querier]` bounds a zero
    /// value would turn into "reject every query".
    pub fn validate(&self) -> Result<(), String> {
        if let Some(oidc) = &self.auth.oidc {
            oidc.validate()?;
        }
        if let Some(github) = &self.github {
            github.validate()?;
        }
        self.demo.validate()?;
        if self.demo.enabled
            && self
                .auth
                .oidc
                .as_ref()
                .is_some_and(|oidc| oidc.disable_password_login)
        {
            return Err(
                "[demo].enabled cannot be combined with [auth.oidc].disable_password_login: \
                 the demo account signs in with a password"
                    .to_string(),
            );
        }
        if self.querier.correlate_max_source_rows == 0 {
            return Err(
                "[querier].correlate_max_source_rows must be greater than zero".to_string(),
            );
        }
        if self.querier.match_max_trace_spans == 0 {
            return Err("[querier].match_max_trace_spans must be greater than zero".to_string());
        }
        if self.querier.match_max_trace_bytes == 0 {
            return Err("[querier].match_max_trace_bytes must be greater than zero".to_string());
        }
        let q = &self.querier;
        if q.page_default_size == 0 || q.page_default_size > q.page_max_size {
            return Err(
                "[querier].page_default_size must be between 1 and page_max_size".to_string(),
            );
        }
        if q.tail_min_settle > q.tail_max_settle {
            return Err("[querier].tail_min_settle must not exceed tail_max_settle".to_string());
        }
        if q.page_max_bytes == 0 || q.page_max_tie_rows == 0 || q.page_max_walk_rows == 0 {
            return Err(
                "[querier].page_max_bytes, page_max_tie_rows and page_max_walk_rows must be greater than zero"
                    .to_string(),
            );
        }
        Ok(())
    }

    /// Validate this configuration for a standalone (distributed) service.
    ///
    /// The defaults use `sqlite::memory:` for service discovery and the
    /// Iceberg catalog, which is coherent only in monolithic mode: each
    /// standalone binary would get its own private in-memory registry and
    /// catalog, so services could never discover each other or see each
    /// other's tables. Fail fast instead of starting a silently broken
    /// deployment (issue #554). The same goes for the default `memory://`
    /// object storage, globally and in per-dataset overrides (issue #2499).
    ///
    /// File-based SQLite is allowed with a prominent warning: it works for
    /// single-host development (all services sharing one file, as
    /// `scripts/run-dev.sh` sets up) but has no multi-node story —
    /// PostgreSQL is required for production distributed deployments.
    ///
    /// Monolithic mode (`signaldb-bin`) intentionally does not call this.
    pub fn validate_for_distributed(&self, service_name: &str) -> anyhow::Result<()> {
        fn is_in_memory(dsn: &str) -> bool {
            dsn.starts_with("sqlite::memory:") || dsn == "memory://" || dsn == "memory"
        }
        fn is_file_sqlite(dsn: &str) -> bool {
            dsn.starts_with("sqlite:") && !is_in_memory(dsn)
        }

        // Discovery registry: bootstrap falls back to [database] when no
        // [discovery] section is configured.
        let (discovery_dsn, discovery_source) = match &self.discovery {
            Some(discovery) => (discovery.dsn.as_str(), "[discovery] dsn"),
            None => (self.database.dsn.as_str(), "[database] dsn"),
        };
        if is_in_memory(discovery_dsn) {
            anyhow::bail!(
                "{service_name} cannot run as a standalone service with {discovery_source} = \
                 \"sqlite::memory:\": every process would get its own private service registry \
                 and services could never discover each other. Point {discovery_source} at a \
                 database shared by all services (PostgreSQL for production, a shared \
                 sqlite:// file for single-host development), or run the monolithic \
                 `signaldb` binary instead."
            );
        }

        // Iceberg catalog: same failure mode for table metadata.
        if self.schema.catalog_type == "memory" || is_in_memory(&self.schema.catalog_uri) {
            anyhow::bail!(
                "{service_name} cannot run as a standalone service with an in-memory Iceberg \
                 catalog ([schema] catalog_type = \"{}\", catalog_uri = \"{}\"): every process \
                 would get its own private catalog and services could never see each other's \
                 tables. Point [schema] catalog_uri at a database shared by all services \
                 (PostgreSQL for production), or run the monolithic `signaldb` binary instead.",
                self.schema.catalog_type,
                self.schema.catalog_uri
            );
        }

        // Object storage. The global DSN always matters: datasets created at
        // runtime have no override and fall back to it.
        let global = is_in_memory_storage_dsn(&self.storage.dsn)
            .then(|| "[storage] dsn (SIGNALDB_STORAGE_DSN)".to_string());
        let in_memory_storage = global.or_else(|| {
            self.auth
                .tenants
                .iter()
                .flat_map(|tenant| tenant.datasets.iter().map(move |dataset| (tenant, dataset)))
                .find(|(_, dataset)| {
                    dataset
                        .storage
                        .as_ref()
                        .is_some_and(|storage| is_in_memory_storage_dsn(&storage.dsn))
                })
                .map(|(tenant, dataset)| {
                    format!(
                        "[auth.tenants.datasets.storage] dsn of tenant \"{}\", dataset \"{}\"",
                        tenant.id, dataset.id
                    )
                })
        });
        if let Some(setting) = in_memory_storage {
            anyhow::bail!(
                "{service_name} cannot run as a standalone service with in-memory object \
                 storage: every process would get its own private store and services could never \
                 read each other's data. Point {setting} at storage shared by all \
                 services (s3://host:port/bucket, or a shared file:///path for single-host \
                 development), or run the monolithic `signaldb` binary instead."
            );
        }

        if is_file_sqlite(discovery_dsn) || is_file_sqlite(&self.schema.catalog_uri) {
            tracing::warn!(
                service = %service_name,
                discovery_dsn = %redact_dsn(discovery_dsn),
                catalog_uri = %redact_dsn(&self.schema.catalog_uri),
                "SQLite-backed discovery/catalog only works when every service shares the same \
                 file on one host (single-writer lock, no multi-node support); use PostgreSQL \
                 for production distributed deployments"
            );
        }

        Ok(())
    }

    /// Auto-provision the self-monitoring tenant when self-monitoring is
    /// enabled together with authentication but no matching tenant is
    /// configured.
    ///
    /// The tenant is keyed by `self_monitoring.tenant_id` (default `_system`)
    /// and authenticates with `auth.admin_api_key`, so self-monitoring OTLP
    /// exports are accepted without requiring explicit tenant configuration.
    /// Without an admin API key the tenant cannot be provisioned; a warning is
    /// logged and the config is left untouched.
    pub fn ensure_self_monitoring_tenant(&mut self) {
        // Self-profiling (CPU or heap) exports into the same tenant, so any
        // of these switches needs the tenant provisioned.
        if !self.self_monitoring.enabled
            && !self.self_monitoring.profiles_enabled
            && !self.self_monitoring.heap_profiles_enabled
        {
            return;
        }
        let tenant_id = self.self_monitoring.tenant_id.clone();
        if self.auth.tenants.iter().any(|t| t.id == tenant_id) {
            return;
        }
        let Some(admin_key) = self.auth.admin_api_key.clone() else {
            tracing::warn!(
                tenant_id = %tenant_id,
                "Self-monitoring enabled but the tenant is not configured and no \
                 auth.admin_api_key is set; cannot auto-provision — exports will be rejected"
            );
            return;
        };
        let dataset_id = self.self_monitoring.dataset_id.clone();
        tracing::info!(
            tenant_id = %tenant_id,
            dataset_id = %dataset_id,
            "Auto-provisioning self-monitoring tenant"
        );
        self.auth.tenants.push(TenantConfig {
            id: tenant_id.clone(),
            slug: tenant_id,
            name: "System (Self-Monitoring)".to_string(),
            default_dataset: Some(dataset_id.clone()),
            datasets: vec![DatasetConfig {
                id: dataset_id.clone(),
                slug: dataset_id,
                is_default: true,
                storage: None,
            }],
            api_keys: vec![ApiKeyConfig {
                key: admin_key,
                name: Some("Self-Monitoring Key".to_string()),
            }],
            schema_config: None,
            limits: None,
        });
    }

    /// The effective schema configuration for a tenant: the global
    /// `[schema]` with the tenant's own schema block, if any, merged over it
    /// (see [`TenantSchemaOverride`]).
    pub fn get_tenant_schema_config(&self, tenant_id: &str) -> SchemaConfig {
        match self
            .tenants
            .tenants
            .get(tenant_id)
            .and_then(|tenant| tenant.schema.as_ref())
        {
            Some(tenant_schema) => tenant_schema.merged_over(&self.schema),
            None => self.schema.clone(),
        }
    }

    /// Check if a tenant is enabled
    pub fn is_tenant_enabled(&self, tenant_id: &str) -> bool {
        self.tenants
            .tenants
            .get(tenant_id)
            .map(|config| config.enabled)
            .unwrap_or_else(|| tenant_id == self.tenants.default_tenant)
    }

    /// Get the default tenant ID
    pub fn get_default_tenant(&self) -> &str {
        &self.tenants.default_tenant
    }

    /// Get custom schemas for a tenant
    pub fn get_tenant_custom_schemas(&self, tenant_id: &str) -> Option<&HashMap<String, String>> {
        self.tenants
            .tenants
            .get(tenant_id)
            .and_then(|config| config.custom_schemas.as_ref())
    }

    /// Get effective storage config for a dataset (dataset -> tenant -> global fallback).
    ///
    /// This allows each dataset to optionally specify its own storage backend,
    /// falling back to the global storage configuration if not specified.
    pub fn get_dataset_storage_config(&self, tenant_id: &str, dataset_id: &str) -> &StorageConfig {
        // Check dataset-level storage
        if let Some(tenant) = self.auth.tenants.iter().find(|t| t.id == tenant_id)
            && let Some(dataset) = tenant.datasets.iter().find(|d| d.id == dataset_id)
            && let Some(ref storage) = dataset.storage
        {
            return storage;
        }
        // Future: Check tenant-level storage here if we add it
        // Fall back to global storage
        &self.storage
    }

    /// Get the tenant slug for a given tenant ID.
    ///
    /// Returns the tenant's slug if found, otherwise returns the tenant_id as-is.
    pub fn get_tenant_slug(&self, tenant_id: &str) -> String {
        self.auth
            .tenants
            .iter()
            .find(|t| t.id == tenant_id)
            .map(|t| t.slug.clone())
            .unwrap_or_else(|| tenant_id.to_string())
    }

    /// Get the tenant ID for a given tenant slug.
    ///
    /// Returns the tenant's id if a config tenant has that slug, otherwise
    /// returns the slug as-is (database tenants use their id as their slug).
    pub fn get_tenant_id_by_slug(&self, tenant_slug: &str) -> String {
        self.auth
            .tenants
            .iter()
            .find(|t| t.slug == tenant_slug)
            .map(|t| t.id.clone())
            .unwrap_or_else(|| tenant_slug.to_string())
    }

    /// Get the dataset slug for a given tenant and dataset ID.
    ///
    /// Returns the dataset's slug if found, otherwise returns the dataset_id as-is.
    pub fn get_dataset_slug(&self, tenant_id: &str, dataset_id: &str) -> String {
        self.auth
            .tenants
            .iter()
            .find(|t| t.id == tenant_id)
            .and_then(|t| t.datasets.iter().find(|d| d.id == dataset_id))
            .map(|d| d.slug.clone())
            .unwrap_or_else(|| dataset_id.to_string())
    }

    /// Get the dataset ID for a given tenant and dataset slug.
    ///
    /// Returns the dataset's id if a config tenant has that slug, otherwise
    /// returns the slug as-is (database datasets use their id as their slug).
    pub fn get_dataset_id_by_slug(&self, tenant_id: &str, dataset_slug: &str) -> String {
        self.auth
            .tenants
            .iter()
            .find(|t| t.id == tenant_id)
            .and_then(|t| t.datasets.iter().find(|d| d.slug == dataset_slug))
            .map(|d| d.id.clone())
            .unwrap_or_else(|| dataset_slug.to_string())
    }
}

#[cfg(test)]
// figment::Error is >200 bytes but Jail::expect_with's closure signature is figment's API
#[allow(clippy::result_large_err)]
mod tests {
    use super::*;
    use figment::Jail;
    use std::time::Duration;

    #[test]
    fn attr_promotion_inherits_each_budget_setting_by_id() {
        let config: Configuration = Figment::from(Serialized::defaults(Configuration::default()))
            .merge(Toml::string(
                r#"
            [compactor.attr_promotion]
            max_labels_per_table = 24
            max_promotions_per_cycle = 2
            promote_streak = 5

            [compactor.attr_promotion.tenant_overrides.acme]
            max_labels_per_table = 64
            max_promotions_per_cycle = 8
            demote_streak = 4

            [compactor.attr_promotion.tenant_overrides.acme.dataset_overrides."wide.events"]
            max_labels_per_table = 500
            promote_streak = 1
            demote_streak = 2

            [compactor.attr_promotion.tenant_overrides.acme.dataset_overrides.archive]
            max_promotions_per_cycle = 0
            "#,
            ))
            .extract()
            .unwrap();
        let budget = |tenant, dataset| {
            let resolved = config.compactor.attr_promotion.for_dataset(tenant, dataset);
            (
                resolved.max_labels_per_table,
                resolved.max_promotions_per_cycle,
                resolved.promote_streak,
                resolved.demote_streak,
            )
        };
        assert_eq!(budget("acme", "wide.events"), (500, 8, 1, 2));
        assert_eq!(budget("acme", "archive"), (64, 0, 5, 4));
        assert_eq!(budget("acme", "other"), (64, 8, 5, 4));
        assert_eq!(budget("other", "wide.events"), (24, 2, 5, 3));
    }

    #[test]
    fn test_default_configuration_enables_sqlite() {
        let config = Configuration::default();

        // Database should default to SQLite in .data directory
        assert_eq!(config.database.dsn, "sqlite://.data/signaldb.db");

        // Discovery should be enabled by default with in-memory SQLite
        assert!(config.discovery.is_some());
        let discovery = config.discovery.unwrap();
        assert_eq!(discovery.dsn, "sqlite::memory:");
        assert_eq!(discovery.heartbeat_interval, Duration::from_secs(30));
        assert_eq!(discovery.poll_interval, Duration::from_secs(60));
        assert_eq!(discovery.ttl, Duration::from_secs(300));
    }

    #[test]
    fn tenant_limits_default_burst_seconds_is_generous() {
        // Generous by default: a burst allowance tight enough to trip on an
        // Explore page's fan-out punishes bursty interactive clients even
        // when the sustained rate is perfectly reasonable.
        assert_eq!(TenantLimits::default().burst_seconds, 10.0);
    }

    #[test]
    fn querier_limits_default_and_parse_from_toml() {
        // Defaults: memory unset (resolved from host RAM at startup),
        // bounded timeout/rows/limit/concurrency.
        let config = Configuration::default();
        assert_eq!(config.querier.memory_limit_mb, None);
        assert_eq!(config.querier.max_concurrent_queries_per_tenant, 8);
        assert_eq!(config.querier.query_timeout, Duration::from_secs(60));
        assert_eq!(config.querier.table_cache_ttl, Duration::from_secs(1));
        assert_eq!(config.querier.max_sql_rows, 1_000_000);
        assert_eq!(config.querier.max_search_limit, 1_000);
        assert_eq!(config.querier.correlate_max_rows, 5_000_000);
        assert_eq!(config.querier.correlate_max_source_rows, 10_000);
        assert_eq!(config.querier.match_max_trace_spans, 100_000);
        assert_eq!(config.querier.match_max_trace_bytes, 67_108_864);
        assert_eq!(config.querier.graph_max_nodes, 200);
        assert_eq!(config.querier.tail_min_settle, Duration::from_secs(10));
        assert_eq!(config.querier.tail_max_lag, Duration::from_secs(300));

        Jail::expect_with(|jail| {
            jail.create_file(
                "signaldb.toml",
                r#"
                [querier]
                memory_limit_mb = 512
                memory_pool_fraction = 0.5
                query_timeout = "5s"
                table_cache_ttl = "0s"
                max_sql_rows = 1000
                max_search_limit = 50
                max_concurrent_queries_per_tenant = 0
                correlate_max_rows = 2000
                correlate_max_source_rows = 300
                match_max_trace_spans = 70
                match_max_trace_bytes = 4096
                graph_max_nodes = 50
                page_max_size = 500
                page_cursor_ttl = "2m"
                "#,
            )?;
            let config: Configuration = Figment::new()
                .merge(Serialized::defaults(Configuration::default()))
                .merge(figment::providers::Toml::file("signaldb.toml"))
                .extract()?;
            assert_eq!(config.querier.memory_limit_mb, Some(512));
            assert_eq!(config.querier.memory_pool_fraction, 0.5);
            assert_eq!(config.querier.query_timeout, Duration::from_secs(5));
            assert_eq!(config.querier.table_cache_ttl, Duration::ZERO);
            assert_eq!(config.querier.max_sql_rows, 1000);
            assert_eq!(config.querier.max_search_limit, 50);
            assert_eq!(config.querier.max_concurrent_queries_per_tenant, 0);
            assert_eq!(config.querier.correlate_max_rows, 2000);
            assert_eq!(config.querier.correlate_max_source_rows, 300);
            assert_eq!(config.querier.match_max_trace_spans, 70);
            assert_eq!(config.querier.match_max_trace_bytes, 4096);
            assert_eq!(config.querier.graph_max_nodes, 50);
            assert_eq!(config.querier.page_max_size, 500);
            assert_eq!(config.querier.page_cursor_ttl, Duration::from_secs(120));
            Ok(())
        });
    }

    #[test]
    fn querier_datafusion_options_default_on() {
        // Defaults ON: SignalDB predicates are typically selective, so
        // statistics-based grouping and Parquet filter pushdown are the
        // right default; the knobs exist to opt out.
        let config = Configuration::default();
        assert!(config.querier.datafusion.split_file_groups_by_statistics);
        assert!(config.querier.datafusion.pushdown_filters);
        assert!(config.querier.datafusion.reorder_filters);
    }

    #[test]
    fn querier_datafusion_scan_shape_defaults() {
        // batch_size mirrors the compactor's own default (1024, below
        // DataFusion's 8192) since the querier sorts the same wide-row
        // tables; target_partitions stays at DataFusion's own default (0)
        // because queries are latency-sensitive, unlike background
        // compaction.
        let config = Configuration::default();
        assert_eq!(config.querier.datafusion.batch_size, 1024);
        assert_eq!(config.querier.datafusion.target_partitions, 0);
        assert_eq!(config.querier.datafusion.sort_spill_reservation_mb, 10);
    }

    #[test]
    fn querier_datafusion_options_parse_from_toml() {
        Jail::expect_with(|jail| {
            jail.create_file(
                "signaldb.toml",
                r#"
                [querier.datafusion]
                split_file_groups_by_statistics = false
                pushdown_filters = false
                reorder_filters = false
                batch_size = 256
                target_partitions = 4
                sort_spill_reservation_mb = 32
                "#,
            )?;
            let config: Configuration = Figment::new()
                .merge(Serialized::defaults(Configuration::default()))
                .merge(figment::providers::Toml::file("signaldb.toml"))
                .extract()?;
            assert!(!config.querier.datafusion.split_file_groups_by_statistics);
            assert!(!config.querier.datafusion.pushdown_filters);
            assert!(!config.querier.datafusion.reorder_filters);
            assert_eq!(config.querier.datafusion.batch_size, 256);
            assert_eq!(config.querier.datafusion.target_partitions, 4);
            assert_eq!(config.querier.datafusion.sort_spill_reservation_mb, 32);
            Ok(())
        });
    }

    #[test]
    fn querier_datafusion_options_env_overrides_flow_through_figment() {
        Jail::expect_with(|jail| {
            jail.set_env(
                "SIGNALDB__QUERIER__DATAFUSION__SPLIT_FILE_GROUPS_BY_STATISTICS",
                "false",
            );
            jail.set_env("SIGNALDB__QUERIER__DATAFUSION__PUSHDOWN_FILTERS", "false");
            jail.set_env("SIGNALDB__QUERIER__DATAFUSION__REORDER_FILTERS", "false");
            jail.set_env("SIGNALDB__QUERIER__DATAFUSION__BATCH_SIZE", "256");
            let config: Configuration = Figment::new()
                .merge(Serialized::defaults(Configuration::default()))
                .merge(Env::prefixed("SIGNALDB__").split("__"))
                .extract()?;
            assert!(!config.querier.datafusion.split_file_groups_by_statistics);
            assert!(!config.querier.datafusion.pushdown_filters);
            assert!(!config.querier.datafusion.reorder_filters);
            assert_eq!(config.querier.datafusion.batch_size, 256);
            Ok(())
        });
    }

    /// Table-driven over the three bands `effective_memory_limit_mb`
    /// treats differently: below the floor, in range (half RAM), and above
    /// the cap.
    #[test]
    fn querier_default_memory_limit_bands() {
        let cases: &[(u64, u64)] = &[
            // A tiny 256 MiB host: half (128 MiB) is below the floor.
            (256 * 1024 * 1024, 256),
            // An 8 GiB host: half is 4096 MiB, exactly the cap.
            (8 * 1024 * 1024 * 1024, 4096),
            // A 64 GiB host: half (32768 MiB) is well past the cap.
            (64 * 1024 * 1024 * 1024, 4096),
        ];
        let config = QuerierConfig::default();
        assert_eq!(config.memory_limit_mb, None);
        for &(total_ram_bytes, expected_mb) in cases {
            assert_eq!(
                config.effective_memory_limit_mb(total_ram_bytes),
                expected_mb,
                "total_ram_bytes={total_ram_bytes} should resolve to {expected_mb} MiB"
            );
        }
    }

    #[test]
    fn querier_explicit_memory_limit_wins_over_the_default() {
        let ram = 64 * 1024 * 1024 * 1024;
        let config = QuerierConfig {
            memory_limit_mb: Some(777),
            ..QuerierConfig::default()
        };
        assert_eq!(config.effective_memory_limit_mb(ram), 777);

        let config = QuerierConfig {
            memory_limit_mb: Some(0),
            ..QuerierConfig::default()
        };
        assert_eq!(
            config.effective_memory_limit_mb(ram),
            0,
            "the explicit unbounded opt-out must not be overridden"
        );
    }

    #[test]
    fn wal_dir_for_service_appends_service_suffix_to_default() {
        let config = Configuration::default();
        assert_eq!(
            config.wal.wal_dir_for_service("acceptor", None),
            std::path::PathBuf::from(".data/wal/acceptor")
        );
        assert_eq!(
            config.wal.wal_dir_for_service("writer", None),
            std::path::PathBuf::from(".data/wal/writer")
        );
    }

    #[test]
    fn wal_dir_for_service_honors_toml_wal_dir() {
        Jail::expect_with(|jail| {
            jail.create_file(
                "signaldb.toml",
                r#"
                [wal]
                wal_dir = "/data/wal"
                "#,
            )?;
            let config: Configuration = Figment::new()
                .merge(Serialized::defaults(Configuration::default()))
                .merge(figment::providers::Toml::file("signaldb.toml"))
                .extract()?;
            assert_eq!(
                config.wal.wal_dir_for_service("acceptor", None),
                std::path::PathBuf::from("/data/wal/acceptor")
            );
            assert_eq!(
                config.wal.wal_dir_for_service("writer", None),
                std::path::PathBuf::from("/data/wal/writer")
            );
            Ok(())
        });
    }

    #[test]
    fn wal_dir_for_service_env_wal_dir_flows_through_figment() {
        Jail::expect_with(|jail| {
            jail.set_env("SIGNALDB__WAL__WAL_DIR", "/env/wal");
            let config: Configuration = Figment::new()
                .merge(Serialized::defaults(Configuration::default()))
                .merge(Env::prefixed("SIGNALDB__").split("__"))
                .extract()?;
            assert_eq!(
                config.wal.wal_dir_for_service("acceptor", None),
                std::path::PathBuf::from("/env/wal/acceptor")
            );
            Ok(())
        });
    }

    #[test]
    fn public_endpoints_default_to_localhost_and_are_not_configured() {
        let config = Configuration::default();
        assert!(!config.public.is_configured());
        assert_eq!(config.public.otlp_grpc_url(), "http://localhost:4317");
        assert_eq!(config.public.otlp_http_url(), "http://localhost:4318");
        assert_eq!(config.public.api_url(), "http://localhost:3000");
        assert_eq!(config.public.mcp_url(&config.mcp.oauth), None);
    }

    #[test]
    fn public_endpoints_parse_from_toml_and_trim_trailing_slashes() {
        let toml = r#"
            [public]
            otlp_grpc_url = "https://otlp.example.com:4317"
            otlp_http_url = "https://otlp.example.com:4318/"
            api_url = "https://signaldb.example.com/"
            mcp_url = "https://signaldb.example.com/mcp"
        "#;
        Jail::expect_with(|jail| {
            jail.create_file("signaldb.toml", toml)?;
            let config: Configuration = Figment::new()
                .merge(Serialized::defaults(Configuration::default()))
                .merge(figment::providers::Toml::file("signaldb.toml"))
                .extract()?;
            assert!(config.public.is_configured());
            assert_eq!(
                config.public.otlp_grpc_url(),
                "https://otlp.example.com:4317"
            );
            assert_eq!(
                config.public.otlp_http_url(),
                "https://otlp.example.com:4318"
            );
            assert_eq!(config.public.api_url(), "https://signaldb.example.com");
            assert_eq!(
                config.public.mcp_url(&config.mcp.oauth),
                Some("https://signaldb.example.com/mcp".to_string())
            );
            Ok(())
        });
    }

    #[test]
    fn public_endpoints_env_override_flows_through_figment() {
        Jail::expect_with(|jail| {
            jail.set_env(
                "SIGNALDB__PUBLIC__OTLP_GRPC_URL",
                "https://otlp.example.com:4317",
            );
            let config: Configuration = Figment::new()
                .merge(Serialized::defaults(Configuration::default()))
                .merge(Env::prefixed("SIGNALDB__").split("__"))
                .extract()?;
            // Only one of the three required fields is set via env, so this
            // is still a partial (not fully "configured") deployment.
            assert!(!config.public.is_configured());
            assert_eq!(
                config.public.otlp_grpc_url(),
                "https://otlp.example.com:4317"
            );
            Ok(())
        });
    }

    #[test]
    fn public_endpoints_mcp_url_falls_back_to_oauth_resource_url() {
        let mut config = Configuration::default();
        config.mcp.oauth.resource_url = Some("https://signaldb.example.com/mcp/".to_string());
        assert_eq!(
            config.public.mcp_url(&config.mcp.oauth),
            Some("https://signaldb.example.com/mcp".to_string())
        );
    }

    #[test]
    fn public_endpoints_resolve_succeeds_with_the_localhost_defaults() {
        let config = Configuration::default();
        let resolved = config.public.resolve(&config.mcp.oauth).unwrap();
        assert!(!resolved.configured);
        assert_eq!(resolved.otlp_grpc.as_str(), "http://localhost:4317/");
        assert_eq!(resolved.otlp_http.as_str(), "http://localhost:4318/");
        assert_eq!(resolved.api_url, "http://localhost:3000");
        assert_eq!(resolved.mcp_url, None);
    }

    #[test]
    fn public_endpoints_resolve_rejects_a_malformed_url() {
        let mut config = Configuration::default();
        config.public.otlp_grpc_url = Some("not a url".to_string());
        let error = config
            .public
            .resolve(&config.mcp.oauth)
            .expect_err("malformed URL must be rejected");
        assert!(error.to_string().contains("otlp_grpc_url"));
    }

    #[test]
    fn public_endpoints_resolve_rejects_a_non_http_scheme() {
        let mut config = Configuration::default();
        config.public.api_url = Some("ftp://files.example.com".to_string());
        let error = config
            .public
            .resolve(&config.mcp.oauth)
            .expect_err("non-http(s) scheme must be rejected");
        let message = error.to_string();
        assert!(message.contains("api_url"), "{message}");
        assert!(message.contains("scheme"), "{message}");
    }

    // Exercises `validate_public_url` directly rather than through
    // `resolve`: `resolved()` trims every trailing `/`, and the WHATWG URL
    // spec makes `http`/`https` "special" schemes that already fail to parse
    // with an empty host (`http://` alone), so there is no config value that
    // reaches this check via the public API. Kept as a direct defense
    // against a future URL crate or scheme-list change.
    #[test]
    fn validate_public_url_rejects_a_host_less_url() {
        let error = validate_public_url("http://".to_string(), "otlp_http_url")
            .expect_err("host-less URL must be rejected");
        let message = error.to_string();
        assert!(message.contains("otlp_http_url"), "{message}");
        assert!(message.contains("host"), "{message}");
    }

    #[test]
    fn public_endpoints_resolve_partial_config_reports_unset_fields_as_notes() {
        let mut config = Configuration::default();
        config.public.api_url = Some("https://signaldb.example.com".to_string());
        let resolved = config.public.resolve(&config.mcp.oauth).unwrap();
        assert!(!resolved.configured);
        assert_eq!(resolved.notes.len(), 2);
        assert!(
            resolved.notes[0].contains("public.otlp_grpc_url")
                && resolved.notes[0].contains("http://localhost:4317")
        );
        assert!(
            resolved.notes[1].contains("public.otlp_http_url")
                && resolved.notes[1].contains("http://localhost:4318")
        );
    }

    #[test]
    fn load_from_path_fails_startup_on_a_malformed_public_url() {
        Jail::expect_with(|jail| {
            jail.create_file(
                "signaldb.toml",
                r#"
                    [public]
                    otlp_grpc_url = "not a url"
                "#,
            )?;
            let error = Configuration::load_from_path(std::path::Path::new("signaldb.toml"))
                .expect_err("malformed public.otlp_grpc_url must fail startup");
            assert!(error.to_string().contains("otlp_grpc_url"));
            Ok(())
        });
    }

    #[test]
    fn load_from_path_rejects_the_legacy_frontend_allowed_origins_field() {
        Jail::expect_with(|jail| {
            jail.create_file(
                "signaldb.toml",
                r#"
                    [self_monitoring.frontend]
                    enabled = true
                    allowed_origins = ["http://signaldb.example:3000"]
                "#,
            )?;
            let error = Configuration::load_from_path(std::path::Path::new("signaldb.toml"))
                .expect_err("the removed self_monitoring.frontend.allowed_origins field must fail startup, not be silently dropped");
            assert!(error.to_string().contains("self_monitoring.frontend"));
            assert!(error.to_string().contains("allowed_origins"));
            Ok(())
        });
    }

    #[test]
    fn wal_config_toml_without_max_instances_uses_the_default() {
        // `WalConfig` has no struct-level `#[serde(default)]` (see the
        // comment above `max_instances`'s field-level one), so this proves
        // that annotation, not Figment's defaults-first merge, is what keeps
        // a `[wal]` block written before this field existed parseable.
        let toml = r#"
            wal_dir = ".data/wal"
            max_segment_size = 67108864
            max_buffer_entries = 1000
            flush_interval = "30s"
            max_buffer_size_bytes = 134217728
        "#;
        let wal: WalConfig =
            toml::from_str(toml).expect("a [wal] block without max_instances must still parse");
        assert_eq!(
            wal.max_instances,
            crate::wal::manager::WalManager::DEFAULT_MAX_INSTANCES
        );
    }

    #[test]
    fn wal_config_toml_without_dead_letter_retention_uses_the_thirty_day_default() {
        // Same forward-compatibility guarantee as the `max_instances` test
        // above: a `[wal]` block written before this key existed must still
        // parse, defaulting to 30 days.
        let toml = r#"
            wal_dir = ".data/wal"
            max_segment_size = 67108864
            max_buffer_entries = 1000
            flush_interval = "30s"
            max_buffer_size_bytes = 134217728
        "#;
        let wal: WalConfig = toml::from_str(toml)
            .expect("a [wal] block without dead_letter_retention must still parse");
        assert_eq!(
            wal.dead_letter_retention,
            std::time::Duration::from_secs(30 * 24 * 3600)
        );
    }

    #[test]
    fn wal_config_toml_parses_go_style_dead_letter_retention() {
        let toml = r#"
            wal_dir = ".data/wal"
            max_segment_size = 67108864
            max_buffer_entries = 1000
            flush_interval = "30s"
            max_buffer_size_bytes = 134217728
            dead_letter_retention = "14d"
        "#;
        let wal: WalConfig = toml::from_str(toml).expect("14d must parse as a duration");
        assert_eq!(
            wal.dead_letter_retention,
            std::time::Duration::from_secs(14 * 24 * 3600)
        );
    }

    #[test]
    fn wal_dir_for_service_override_wins_over_configured_dir() {
        let config = Configuration {
            wal: WalConfig {
                wal_dir: "/data/wal".to_string(),
                ..WalConfig::default()
            },
            ..Configuration::default()
        };
        // Service-specific override (ACCEPTOR_WAL_DIR / WRITER_WAL_DIR or
        // --wal-dir) points at the full service directory and wins outright.
        assert_eq!(
            config
                .wal
                .wal_dir_for_service("acceptor", Some("/custom/acceptor-wal".into())),
            std::path::PathBuf::from("/custom/acceptor-wal")
        );
    }

    #[test]
    fn distributed_validation_rejects_in_memory_backends() {
        // The defaults are in-memory: standalone services must refuse them.
        let config = Configuration::default();
        let error = config
            .validate_for_distributed("querier")
            .expect_err("in-memory discovery must be rejected");
        assert!(error.to_string().contains("service registry"), "{error}");

        // Shared discovery but in-memory catalog: still rejected.
        let config = Configuration {
            discovery: Some(DiscoveryConfig {
                dsn: "postgres://db/signaldb".to_string(),
                ..DiscoveryConfig::default()
            }),
            ..Configuration::default()
        };
        let error = config
            .validate_for_distributed("querier")
            .expect_err("in-memory catalog must be rejected");
        assert!(error.to_string().contains("catalog"), "{error}");

        // No [discovery] section: the [database] fallback is checked.
        let config = Configuration {
            discovery: None,
            database: DatabaseConfig {
                dsn: "sqlite::memory:".to_string(),
            },
            ..Configuration::default()
        };
        assert!(config.validate_for_distributed("router").is_err());
    }

    fn distributed_config(storage_dsn: &str) -> Configuration {
        Configuration {
            discovery: Some(DiscoveryConfig {
                dsn: "postgres://db/signaldb".to_string(),
                ..DiscoveryConfig::default()
            }),
            schema: SchemaConfig {
                catalog_uri: "postgres://db/iceberg".to_string(),
                ..SchemaConfig::default()
            },
            storage: StorageConfig {
                dsn: storage_dsn.to_string(),
            },
            ..Configuration::default()
        }
    }

    #[test]
    fn distributed_validation_rejects_in_memory_storage() {
        // Every spelling the object store factory resolves to `InMemory`.
        for dsn in [
            StorageConfig::default().dsn.as_str(),
            "memory:",
            "memory:///signals",
            "MEMORY://",
        ] {
            let error = distributed_config(dsn)
                .validate_for_distributed("router")
                .expect_err(dsn)
                .to_string();
            assert!(error.contains("[storage] dsn"), "{dsn}: {error}");
            assert!(error.contains("SIGNALDB_STORAGE_DSN"), "{dsn}: {error}");
        }
    }

    #[test]
    fn distributed_validation_rejects_in_memory_dataset_storage() {
        let mut config = distributed_config("s3://minio:9000/signaldb");
        let dataset = |id: &str, dsn: Option<&str>| DatasetConfig {
            id: id.to_string(),
            slug: id.to_string(),
            is_default: false,
            storage: dsn.map(|dsn| StorageConfig {
                dsn: dsn.to_string(),
            }),
        };
        config.auth.tenants.push(TenantConfig {
            id: "acme".to_string(),
            datasets: vec![
                dataset("production", None),
                dataset("archive", Some("file:///data/archive")),
            ],
            ..TenantConfig::default()
        });
        config.validate_for_distributed("writer").unwrap();

        config.auth.tenants[0]
            .datasets
            .push(dataset("scratch", Some("memory://")));
        let error = config
            .validate_for_distributed("writer")
            .expect_err("in-memory dataset storage must be rejected")
            .to_string();
        assert!(error.contains("\"acme\""), "{error}");
        assert!(error.contains("\"scratch\""), "{error}");
    }

    #[test]
    fn distributed_validation_accepts_shared_backends() {
        // PostgreSQL and S3: fine.
        let mut config = distributed_config("s3://minio:9000/signaldb");
        config.validate_for_distributed("writer").unwrap();

        // File-based SQLite and storage: allowed (single-host dev) with a warning.
        config.discovery = Some(DiscoveryConfig {
            dsn: "sqlite://.data/signaldb.db".to_string(),
            ..DiscoveryConfig::default()
        });
        config.schema.catalog_uri = "sqlite://.data/catalog.db".to_string();
        config.storage.dsn = "file:///.data/storage".to_string();
        config.validate_for_distributed("writer").unwrap();
    }

    #[test]
    fn legacy_auth_enabled_key_is_tolerated() {
        // Configs written before the dead `[auth] enabled` flag was
        // removed must still load; the unknown key is ignored.
        Jail::expect_with(|jail| {
            jail.create_file(
                "signaldb.toml",
                r#"
                [auth]
                enabled = true
                admin_api_key = "sk-admin"
                "#,
            )?;
            let config: Configuration = Figment::new()
                .merge(Serialized::defaults(Configuration::default()))
                .merge(figment::providers::Toml::file("signaldb.toml"))
                .extract()?;
            assert_eq!(config.auth.admin_api_key.as_deref(), Some("sk-admin"));
            Ok(())
        });
    }

    #[test]
    fn test_configless_operation() {
        // Test that we can load defaults without any config file
        let config = Figment::from(Serialized::defaults(Configuration::default()))
            .extract::<Configuration>()
            .unwrap();

        // Should work completely configless with SQLite defaults
        assert_eq!(config.database.dsn, "sqlite://.data/signaldb.db");
        assert!(config.discovery.is_some());
        assert_eq!(config.discovery.unwrap().dsn, "sqlite::memory:");
    }

    #[test]
    fn trace_index_stays_opt_in_until_ingest_gate_passes() {
        let config = Configuration::default();
        assert!(!config.trace_index.enabled);
        assert_eq!(config.trace_index.hot_window.as_secs(), 7200);
        assert_eq!(config.trace_index.refresh_interval.as_secs(), 60);
        figment::Jail::expect_with(|_| {
            let file = tempfile::NamedTempFile::new().unwrap();
            std::fs::write(
                file.path(),
                "[trace_index]\nenabled = true\nhot_window = '3h'\nrefresh_interval = '20s'",
            )
            .unwrap();
            let config = Configuration::load_from_path(file.path()).unwrap();
            assert!(config.trace_index.enabled);
            assert_eq!(config.trace_index.hot_window.as_secs(), 10800);
            assert_eq!(config.trace_index.refresh_interval.as_secs(), 20);
            Ok(())
        });
    }

    #[test]
    fn trace_index_environment_overrides() {
        figment::Jail::expect_with(|jail| {
            jail.set_env("SIGNALDB_TRACE_INDEX_ENABLED", "true");
            jail.set_env("SIGNALDB_TRACE_INDEX_HOT_WINDOW", "5h");
            jail.set_env("SIGNALDB_TRACE_INDEX_REFRESH_INTERVAL", "30s");
            let config = Configuration::load().unwrap();
            assert!(config.trace_index.enabled);
            assert_eq!(config.trace_index.hot_window.as_secs(), 18_000);
            assert_eq!(config.trace_index.refresh_interval.as_secs(), 30);
            Ok(())
        });
    }

    #[test]
    fn test_env_var_override() {
        // Test environment variable parsing with single underscore separator
        Jail::expect_with(|jail| {
            jail.set_env("SIGNALDB_DATABASE_DSN", "sqlite://./test.db");
            jail.set_env("SIGNALDB_DISCOVERY_DSN", "sqlite://./discovery.db");

            let config = Figment::from(Serialized::defaults(Configuration::default()))
                .merge(Env::prefixed("SIGNALDB_").split("_"))
                .extract::<Configuration>()
                .unwrap();

            assert_eq!(config.database.dsn, "sqlite://./test.db");

            if let Some(discovery) = config.discovery {
                assert_eq!(discovery.dsn, "sqlite://./discovery.db");
            }

            Ok(())
        });
    }

    #[test]
    fn test_env_var_single_underscore_format() {
        // Test that single underscore format works for nested configuration
        // This is now the standard format for environment variables
        Jail::expect_with(|jail| {
            jail.set_env("SIGNALDB_DATABASE_DSN", "sqlite://./test.db");

            let config = Figment::from(Serialized::defaults(Configuration::default()))
                .merge(Env::prefixed("SIGNALDB_").split("_"))
                .extract::<Configuration>()
                .unwrap();

            // Should work with single underscore format
            assert_eq!(config.database.dsn, "sqlite://./test.db");

            Ok(())
        });
    }

    #[test]
    fn test_storage_config_env_vars() {
        // Test storage DSN configuration
        Jail::expect_with(|jail| {
            jail.set_env("SIGNALDB_STORAGE_DSN", "file:///tmp/test");

            let config = Figment::from(Serialized::defaults(Configuration::default()))
                .merge(Env::prefixed("SIGNALDB_").split("_"))
                .extract::<Configuration>()
                .unwrap();

            assert_eq!(config.storage.dsn, "file:///tmp/test");

            Ok(())
        });
    }

    #[test]
    fn compactor_defaults_enable_compaction_and_30d_retention() {
        let config = Configuration::default();

        // Compaction runs by default
        assert!(config.compactor.enabled, "compactor enabled by default");

        // Retention enforcement is on by default and actually deletes
        let retention = &config.compactor.retention;
        assert!(
            retention.enabled,
            "retention enforcement enabled by default"
        );
        assert!(
            !retention.dry_run,
            "retention enforces (not dry-run) by default"
        );

        // All three signal defaults are 30 days
        let thirty_days = Duration::from_secs(30 * 24 * 3600);
        assert_eq!(retention.traces, thirty_days);
        assert_eq!(retention.logs, thirty_days);
        assert_eq!(retention.metrics, thirty_days);

        // Unchanged defaults
        assert_eq!(
            retention.retention_check_interval,
            Duration::from_secs(3600)
        );
        assert_eq!(retention.grace_period, Duration::from_secs(3600));
        assert_eq!(retention.snapshots_to_keep, Some(10));

        // Orphan cleanup stays opt-in
        assert!(config.compactor.orphan_cleanup.enabled);
        assert!(!config.compactor.orphan_cleanup.dry_run);
    }

    #[test]
    fn test_compactor_config_env_vars() {
        // Test compactor configuration via environment variables
        // Uses double-underscore separator to support field names with underscores
        Jail::expect_with(|jail| {
            jail.set_env("SIGNALDB__COMPACTOR__ENABLED", "true");
            jail.set_env("SIGNALDB__COMPACTOR__TICK_INTERVAL", "10m");
            jail.set_env("SIGNALDB__COMPACTOR__TARGET_FILE_SIZE_MB", "256");
            jail.set_env("SIGNALDB__COMPACTOR__FILE_COUNT_THRESHOLD", "20");
            jail.set_env("SIGNALDB__COMPACTOR__MAX_INPUT_FILE_SIZE_KB", "2048");
            jail.set_env("SIGNALDB__COMPACTOR__TARGET_PARTITIONS", "4");

            let config = Figment::from(Serialized::defaults(Configuration::default()))
                .merge(Env::prefixed("SIGNALDB_").split("_"))
                .merge(Env::prefixed("SIGNALDB__").split("__"))
                .extract::<Configuration>()
                .unwrap();

            assert!(config.compactor.enabled);
            assert_eq!(config.compactor.tick_interval, Duration::from_secs(600)); // 10 minutes
            assert_eq!(config.compactor.target_file_size_mb, 256);
            assert_eq!(config.compactor.file_count_threshold, 20);
            assert_eq!(config.compactor.max_input_file_size_kb, 2048);
            assert_eq!(config.compactor.target_partitions, 4);

            Ok(())
        });
    }

    /// Compaction must not inherit DataFusion's core-count fan-out: N
    /// sorters dividing one `memory_limit_mb` pool is what exhausts the
    /// budget on concurrency alone (#1064).
    #[test]
    fn compactor_target_partitions_defaults_to_one() {
        let config = CompactorConfig::default();
        assert_eq!(config.target_partitions, 1);
    }

    #[test]
    fn mcp_router_timeout_defaults_to_30_seconds() {
        let config = McpConfig::default();
        assert_eq!(config.router_timeout, 30);
    }

    #[test]
    fn mcp_max_concurrent_tool_calls_defaults_to_eight() {
        let config = McpConfig::default();
        assert_eq!(config.max_concurrent_tool_calls, 8);
    }

    #[test]
    fn mcp_max_concurrent_tool_calls_env_var_overrides_default() {
        Jail::expect_with(|jail| {
            jail.set_env("SIGNALDB__MCP__MAX_CONCURRENT_TOOL_CALLS", "3");

            let config = Figment::from(Serialized::defaults(Configuration::default()))
                .merge(Env::prefixed("SIGNALDB_").split("_"))
                .merge(Env::prefixed("SIGNALDB__").split("__"))
                .extract::<Configuration>()
                .unwrap();

            assert_eq!(config.mcp.max_concurrent_tool_calls, 3);

            Ok(())
        });
    }

    #[test]
    fn mcp_ui_base_url_defaults_to_none() {
        let config = McpConfig::default();
        assert_eq!(config.ui_base_url, None);
    }

    #[test]
    fn mcp_ui_base_url_round_trips_through_toml() {
        let toml = r#"
            router_url = "http://localhost:3000"
            ui_base_url = "https://signaldb.example.com"
        "#;
        let config: McpConfig =
            toml::from_str(toml).expect("ui_base_url must parse as a plain string");
        assert_eq!(
            config.ui_base_url,
            Some("https://signaldb.example.com".to_string())
        );
    }

    #[test]
    fn mcp_router_timeout_env_var_overrides_default() {
        Jail::expect_with(|jail| {
            jail.set_env("SIGNALDB__MCP__ROUTER_TIMEOUT", "45");

            let config = Figment::from(Serialized::defaults(Configuration::default()))
                .merge(Env::prefixed("SIGNALDB_").split("_"))
                .merge(Env::prefixed("SIGNALDB__").split("__"))
                .extract::<Configuration>()
                .unwrap();

            assert_eq!(config.mcp.router_timeout, 45);

            Ok(())
        });
    }

    #[test]
    fn test_tenant_attribute_limits_parse() {
        let auth: AuthConfig = toml::from_str(
            r#"
            [default_limits.attribute_limits]
            max_attributes = 100

            [[tenants]]
            id = "acme"
            slug = "acme"
            name = "Acme"

            [tenants.limits.attribute_limits]
            max_value_bytes = 64
            "#,
        )
        .expect("tenant attribute_limits must parse");
        let default = auth.default_limits.attribute_limits.as_ref().unwrap();
        assert_eq!(default.max_attributes, 100);
        assert_eq!(default.max_key_bytes, 256);
        let tenant = auth.tenants[0]
            .limits
            .as_ref()
            .and_then(|l| l.attribute_limits.as_ref())
            .unwrap();
        assert_eq!(tenant.max_value_bytes, 64);
        assert_eq!(tenant.max_attributes, 512);

        let absent: AuthConfig = toml::from_str("").expect("empty auth block");
        assert_eq!(absent.default_limits.attribute_limits, None);
    }

    #[test]
    fn test_acceptor_attribute_limits_parse_and_default() {
        let parsed: AcceptorConfig =
            toml::from_str("[attribute_limits]\nmax_attributes = 8\nmax_key_bytes = 16\n")
                .expect("attribute_limits must parse");
        assert_eq!(parsed.attribute_limits.max_attributes, 8);
        assert_eq!(parsed.attribute_limits.max_key_bytes, 16);
        assert_eq!(parsed.attribute_limits.max_value_bytes, 4096);

        let absent: AcceptorConfig = toml::from_str("").expect("empty acceptor block");
        assert_eq!(absent.attribute_limits, AttributeLimits::default());
    }

    #[test]
    fn test_writer_config_defaults() {
        let writer = WriterConfig::default();
        assert_eq!(writer.commit_interval, Duration::from_secs(5));
        assert_eq!(writer.max_uncommitted_rows, 100_000);
        assert_eq!(writer.metadata_previous_versions_max, 100);
        assert_eq!(writer.max_drain_bytes_per_cycle, 256 * 1024 * 1024);

        // Present on the top-level Configuration with the same defaults.
        let config = Configuration::default();
        assert_eq!(config.writer.commit_interval, Duration::from_secs(5));
        assert_eq!(config.writer.max_uncommitted_rows, 100_000);
        assert_eq!(config.writer.metadata_previous_versions_max, 100);
        assert_eq!(config.writer.max_drain_bytes_per_cycle, 256 * 1024 * 1024);
    }

    #[test]
    fn test_writer_config_env_vars() {
        Jail::expect_with(|jail| {
            jail.set_env("SIGNALDB__WRITER__COMMIT_INTERVAL", "30s");
            jail.set_env("SIGNALDB__WRITER__MAX_UNCOMMITTED_ROWS", "250000");

            let config = Figment::from(Serialized::defaults(Configuration::default()))
                .merge(Env::prefixed("SIGNALDB_").split("_"))
                .merge(Env::prefixed("SIGNALDB__").split("__"))
                .extract::<Configuration>()
                .unwrap();

            assert_eq!(config.writer.commit_interval, Duration::from_secs(30));
            assert_eq!(config.writer.max_uncommitted_rows, 250_000);

            Ok(())
        });
    }

    #[test]
    fn test_processors_config_defaults() {
        let processors = ProcessorsConfig::default();
        assert_eq!(processors.reload_interval, Duration::from_secs(30));
        assert_eq!(processors.test_payload_max_bytes, 1024 * 1024);
        assert_eq!(processors.max_statements, 200);
        assert_eq!(processors.max_regex_len, 2048);

        // Present on the top-level Configuration with the same defaults.
        let config = Configuration::default();
        assert_eq!(config.processors.reload_interval, Duration::from_secs(30));
        assert_eq!(config.processors.test_payload_max_bytes, 1024 * 1024);
        assert_eq!(config.processors.max_statements, 200);
        assert_eq!(config.processors.max_regex_len, 2048);
    }

    #[test]
    fn test_processors_config_env_vars() {
        Jail::expect_with(|jail| {
            jail.set_env("SIGNALDB__PROCESSORS__RELOAD_INTERVAL", "10s");
            jail.set_env("SIGNALDB__PROCESSORS__MAX_STATEMENTS", "50");

            let config = Figment::from(Serialized::defaults(Configuration::default()))
                .merge(Env::prefixed("SIGNALDB_").split("_"))
                .merge(Env::prefixed("SIGNALDB__").split("__"))
                .extract::<Configuration>()
                .unwrap();

            assert_eq!(config.processors.reload_interval, Duration::from_secs(10));
            assert_eq!(config.processors.max_statements, 50);

            Ok(())
        });
    }

    #[test]
    fn table_reconcile_interval_defaults_overrides_and_disables() {
        // Default: a periodic pass every 5 minutes.
        assert_eq!(
            WriterConfig::default().table_reconcile_interval,
            Duration::from_secs(300)
        );
        assert_eq!(
            Configuration::default().writer.table_reconcile_interval,
            Duration::from_secs(300)
        );
        assert!(
            Configuration::default()
                .writer
                .periodic_table_reconcile_enabled()
        );

        // Explicit override.
        Jail::expect_with(|jail| {
            jail.set_env("SIGNALDB__WRITER__TABLE_RECONCILE_INTERVAL", "90s");
            let config = Figment::from(Serialized::defaults(Configuration::default()))
                .merge(Env::prefixed("SIGNALDB_").split("_"))
                .merge(Env::prefixed("SIGNALDB__").split("__"))
                .extract::<Configuration>()
                .unwrap();
            assert_eq!(
                config.writer.table_reconcile_interval,
                Duration::from_secs(90)
            );
            assert!(config.writer.periodic_table_reconcile_enabled());
            Ok(())
        });

        // Zero disables the periodic pass (the startup pass still runs).
        Jail::expect_with(|jail| {
            jail.set_env("SIGNALDB__WRITER__TABLE_RECONCILE_INTERVAL", "0s");
            let config = Figment::from(Serialized::defaults(Configuration::default()))
                .merge(Env::prefixed("SIGNALDB_").split("_"))
                .merge(Env::prefixed("SIGNALDB__").split("__"))
                .extract::<Configuration>()
                .unwrap();
            assert_eq!(config.writer.table_reconcile_interval, Duration::ZERO);
            assert!(!config.writer.periodic_table_reconcile_enabled());
            Ok(())
        });
    }

    #[test]
    fn test_iceberg_config_to_schema_config_conversion() {
        // Test that catalog_type is preserved in From conversion
        let iceberg_config = IcebergConfig {
            catalog_type: "memory".to_string(),
            catalog_uri: "memory://".to_string(),
            warehouse_path: "/tmp/warehouse".to_string(),
        };

        let schema_config: SchemaConfig = iceberg_config.into();

        assert_eq!(schema_config.catalog_type, "memory");
        assert_eq!(schema_config.catalog_uri, "memory://");

        // Test with different catalog_type
        let iceberg_config_sql = IcebergConfig {
            catalog_type: "postgresql".to_string(),
            catalog_uri: "postgres://localhost:5432/catalog".to_string(),
            warehouse_path: "/data/warehouse".to_string(),
        };

        let schema_config_sql: SchemaConfig = iceberg_config_sql.into();

        assert_eq!(schema_config_sql.catalog_type, "postgresql");
        assert_eq!(
            schema_config_sql.catalog_uri,
            "postgres://localhost:5432/catalog"
        );
    }

    #[test]
    fn test_tenant_configuration_default() {
        let config = Configuration::default();

        // Default tenant should be "default"
        assert_eq!(config.get_default_tenant(), "default");

        // Should return global schema config for unknown tenants
        let tenant_schema = config.get_tenant_schema_config("unknown-tenant");
        assert_eq!(tenant_schema.catalog_type, config.schema.catalog_type);
        assert_eq!(tenant_schema.catalog_uri, config.schema.catalog_uri);

        // Default tenant should be enabled
        assert!(config.is_tenant_enabled("default"));
        // Unknown tenants should be disabled
        assert!(!config.is_tenant_enabled("unknown-tenant"));

        // No custom schemas for unknown tenants
        assert!(config.get_tenant_custom_schemas("unknown-tenant").is_none());
    }

    #[test]
    fn test_tenant_configuration_with_custom_tenant() {
        let tenant_config = TenantSchemaConfig {
            schema: Some(TenantSchemaOverride {
                catalog_type: Some("memory".to_string()),
                catalog_uri: Some("memory://tenant".to_string()),
                ..Default::default()
            }),
            custom_schemas: Some({
                let mut schemas = HashMap::new();
                schemas.insert("traces".to_string(), "custom_traces_schema".to_string());
                schemas
            }),
            ..TenantSchemaConfig::default()
        };

        let mut tenants = HashMap::new();
        tenants.insert("tenant1".to_string(), tenant_config);

        let config = Configuration {
            tenants: TenantsConfig {
                default_tenant: "tenant1".to_string(),
                tenants,
            },
            ..Configuration::default()
        };

        assert_eq!(config.get_default_tenant(), "tenant1");

        // Should return tenant-specific schema config
        let tenant_schema = config.get_tenant_schema_config("tenant1");
        assert_eq!(tenant_schema.catalog_type, "memory");
        assert_eq!(tenant_schema.catalog_uri, "memory://tenant");

        // Should fall back to global config for unknown tenant
        let unknown_schema = config.get_tenant_schema_config("unknown");
        assert_eq!(unknown_schema.catalog_type, config.schema.catalog_type);

        // Configured tenant should be enabled
        assert!(config.is_tenant_enabled("tenant1"));
        // Unknown tenant should be disabled
        assert!(!config.is_tenant_enabled("unknown"));

        // Should return custom schemas for tenant
        let custom_schemas = config.get_tenant_custom_schemas("tenant1");
        assert!(custom_schemas.is_some());
        assert_eq!(
            custom_schemas.unwrap().get("traces"),
            Some(&"custom_traces_schema".to_string())
        );
    }

    #[test]
    fn warm_index_applies_to_checks_signal_and_optional_dataset_allowlist() {
        let unrestricted = WarmIndexConfig {
            signals: vec![AttributeTypeSignal::Logs],
            datasets: None,
            ..WarmIndexConfig::default()
        };
        assert!(unrestricted.applies_to(AttributeTypeSignal::Logs, "any-dataset"));
        assert!(!unrestricted.applies_to(AttributeTypeSignal::Traces, "any-dataset"));

        let dataset_scoped = WarmIndexConfig {
            signals: vec![AttributeTypeSignal::Logs],
            datasets: Some(vec!["prod".to_string()]),
            ..WarmIndexConfig::default()
        };
        assert!(dataset_scoped.applies_to(AttributeTypeSignal::Logs, "prod"));
        assert!(!dataset_scoped.applies_to(AttributeTypeSignal::Logs, "staging"));
    }

    fn config_with_tenant(schema: Option<TenantSchemaOverride>) -> Configuration {
        let mut config = Configuration::default();
        config.tenants.tenants.insert(
            "tenant1".to_string(),
            TenantSchemaConfig {
                schema,
                ..TenantSchemaConfig::default()
            },
        );
        config
    }

    fn pin(
        key: &str,
        canonical_type: CanonicalType,
        dataset: Option<&str>,
    ) -> AttributeTypeOverride {
        AttributeTypeOverride {
            signal: AttributeTypeSignal::Logs,
            level: AttributeLevel::Record,
            key: key.to_string(),
            canonical_type,
            dataset: dataset.map(str::to_string),
        }
    }

    #[test]
    fn tenant_schema_block_overrides_only_the_fields_it_sets() {
        let mut config = config_with_tenant(Some(TenantSchemaOverride {
            materialized_labels: MaterializedLabelsOverride {
                traces: Some(vec!["http.route".to_string()]),
                ..MaterializedLabelsOverride::default()
            },
            ..TenantSchemaOverride::default()
        }));
        config.schema.catalog_uri = "sqlite://global.db".to_string();
        config.schema.materialized_labels.logs = vec!["service.name".to_string()];
        config.schema.default_schemas.profiles_enabled = false;
        config.schema.attribute_types = vec![pin("retry.count", CanonicalType::Int64, None)];
        config.schema.warm_index.signals = vec![AttributeTypeSignal::Logs];

        let effective = config.get_tenant_schema_config("tenant1");

        assert_eq!(effective.materialized_labels.traces, vec!["http.route"]);
        assert_eq!(effective.materialized_labels.logs, vec!["service.name"]);
        assert_eq!(effective.catalog_uri, "sqlite://global.db");
        assert_eq!(effective.catalog_type, config.schema.catalog_type);
        assert!(!effective.default_schemas.profiles_enabled);
        assert_eq!(effective.attribute_types, config.schema.attribute_types);
        assert_eq!(
            effective.warm_index.signals,
            vec![AttributeTypeSignal::Logs]
        );
    }

    #[test]
    fn tenant_schema_block_merges_lists_and_maps() {
        let mut config = config_with_tenant(Some(TenantSchemaOverride {
            default_schemas: DefaultSchemasOverride {
                metrics_enabled: Some(false),
                custom_schemas: HashMap::from([
                    ("shared".to_string(), serde_json::json!("tenant")),
                    ("mine".to_string(), serde_json::json!("tenant")),
                ]),
                ..DefaultSchemasOverride::default()
            },
            // An empty list is set, not unset: it clears the global labels.
            materialized_labels: MaterializedLabelsOverride {
                logs: Some(Vec::new()),
                ..MaterializedLabelsOverride::default()
            },
            attribute_types: vec![pin("retry.count", CanonicalType::String, None)],
            warm_index: WarmIndexOverride {
                datasets: Some(vec!["prod".to_string()]),
                ..WarmIndexOverride::default()
            },
            ..TenantSchemaOverride::default()
        }));
        config.schema.default_schemas.custom_schemas = HashMap::from([
            ("shared".to_string(), serde_json::json!("global")),
            ("theirs".to_string(), serde_json::json!("global")),
        ]);
        config.schema.materialized_labels.logs = vec!["service.name".to_string()];
        config.schema.materialized_labels.metrics = vec!["host.name".to_string()];
        config.schema.attribute_types = vec![
            pin("retry.count", CanonicalType::Int64, None),
            pin("retry.count", CanonicalType::Int64, Some("prod")),
            pin("http.status", CanonicalType::Int64, None),
        ];
        config.schema.warm_index.signals = vec![AttributeTypeSignal::Traces];
        config.schema.warm_index.fpp = 0.05;

        let effective = config.get_tenant_schema_config("tenant1");

        assert!(!effective.default_schemas.metrics_enabled);
        assert!(effective.default_schemas.traces_enabled);
        assert_eq!(
            effective.default_schemas.custom_schemas,
            HashMap::from([
                ("shared".to_string(), serde_json::json!("tenant")),
                ("mine".to_string(), serde_json::json!("tenant")),
                ("theirs".to_string(), serde_json::json!("global")),
            ])
        );
        assert!(effective.materialized_labels.logs.is_empty());
        assert_eq!(effective.materialized_labels.metrics, vec!["host.name"]);
        // A tenant pin replaces every global pin on the same
        // (signal, level, key), dataset-scoped ones included; other global
        // pins stay.
        assert_eq!(
            effective.attribute_types,
            vec![
                pin("retry.count", CanonicalType::String, None),
                pin("http.status", CanonicalType::Int64, None),
            ]
        );
        assert_eq!(
            effective.warm_index.signals,
            vec![AttributeTypeSignal::Traces]
        );
        assert_eq!(
            effective.warm_index.datasets,
            Some(vec!["prod".to_string()])
        );
        assert_eq!(effective.warm_index.fpp, 0.05);
    }

    #[test]
    fn tenant_without_a_schema_block_gets_the_global_config() {
        let mut config = config_with_tenant(None);
        config.schema.materialized_labels.logs = vec!["service.name".to_string()];

        let effective = config.get_tenant_schema_config("tenant1");

        assert_eq!(effective.materialized_labels.logs, vec!["service.name"]);
        assert_eq!(effective.catalog_uri, config.schema.catalog_uri);
    }

    #[test]
    fn partial_tenant_schema_block_loads_from_toml_and_env() {
        Jail::expect_with(|jail| {
            jail.create_file(
                "signaldb.toml",
                r#"
                [schema.materialized_labels]
                logs = ["service.name"]

                [tenants.tenants.acme]
                enabled = true

                [tenants.tenants.acme.schema.materialized_labels]
                traces = ["http.route"]

                [[tenants.tenants.acme.schema.attribute_types]]
                signal = "logs"
                level = "record"
                key = "retry.count"
                type = "int64"
                "#,
            )?;
            jail.set_env(
                "SIGNALDB__TENANTS__TENANTS__ACME__SCHEMA__CATALOG_URI",
                "sqlite://acme.db",
            );
            let config = Configuration::load_from_path(std::path::Path::new("signaldb.toml"))
                .map_err(|e| *e)?;

            let effective = config.get_tenant_schema_config("acme");
            assert_eq!(effective.materialized_labels.traces, vec!["http.route"]);
            assert_eq!(effective.materialized_labels.logs, vec!["service.name"]);
            assert_eq!(effective.catalog_uri, "sqlite://acme.db");
            assert_eq!(effective.catalog_type, config.schema.catalog_type);
            assert_eq!(
                effective.attribute_types,
                vec![pin("retry.count", CanonicalType::Int64, None)]
            );
            Ok(())
        });
    }

    #[test]
    fn dataset_scoped_tenant_pin_keeps_the_global_pin_for_other_datasets() {
        let mut config = config_with_tenant(Some(TenantSchemaOverride {
            attribute_types: vec![pin("retry.count", CanonicalType::String, Some("prod"))],
            ..TenantSchemaOverride::default()
        }));
        config.schema.attribute_types = vec![
            pin("retry.count", CanonicalType::Int64, None),
            pin("retry.count", CanonicalType::Float64, Some("prod")),
        ];

        let effective = config.get_tenant_schema_config("tenant1");

        assert_eq!(
            effective.attribute_types,
            vec![
                pin("retry.count", CanonicalType::String, Some("prod")),
                pin("retry.count", CanonicalType::Int64, None),
            ]
        );
        let field = LogicalFieldId {
            source: "logs".to_string(),
            level: Some(AttributeLevel::Record),
            name: "retry.count".to_string(),
        };
        assert_eq!(
            effective.attribute_type_override("prod", &field),
            Some(CanonicalType::String)
        );
        assert_eq!(
            effective.attribute_type_override("staging", &field),
            Some(CanonicalType::Int64)
        );
    }

    #[test]
    fn tenant_schema_block_without_custom_schemas_keeps_the_global_ones() {
        let mut config = config_with_tenant(Some(TenantSchemaOverride::default()));
        config.schema.default_schemas.custom_schemas =
            HashMap::from([("mine".to_string(), serde_json::json!("global"))]);

        let effective = config.get_tenant_schema_config("tenant1");

        assert_eq!(
            effective.default_schemas.custom_schemas,
            config.schema.default_schemas.custom_schemas
        );
    }

    #[test]
    fn tenant_schema_block_overrides_a_warm_index_number() {
        let config = config_with_tenant(Some(TenantSchemaOverride {
            warm_index: WarmIndexOverride {
                fpp: Some(0.001),
                ..WarmIndexOverride::default()
            },
            ..TenantSchemaOverride::default()
        }));

        let effective = config.get_tenant_schema_config("tenant1");

        assert_eq!(effective.warm_index.fpp, 0.001);
        assert_eq!(
            effective.warm_index.rows_per_row_group,
            config.schema.warm_index.rows_per_row_group
        );
    }

    #[test]
    fn env_only_tenant_schema_block_loads_without_enabled() {
        Jail::expect_with(|jail| {
            jail.set_env(
                "SIGNALDB__TENANTS__TENANTS__ACME__SCHEMA__CATALOG_URI",
                "sqlite://acme.db",
            );
            let config = Configuration::load_from_path(std::path::Path::new("signaldb.toml"))
                .map_err(|e| *e)?;

            assert!(config.is_tenant_enabled("acme"));
            assert_eq!(
                config.get_tenant_schema_config("acme").catalog_uri,
                "sqlite://acme.db"
            );
            Ok(())
        });
    }

    /// A misspelt key must fail loudly; ignored, the tenant would silently
    /// inherit the global value it meant to override.
    #[test]
    fn misspelt_tenant_schema_key_is_rejected() {
        for block in [
            "[tenants.tenants.acme.schema]\nmaterialised_labels = {}",
            "[tenants.tenants.acme.schema.materialized_labels]\nlog = [\"team\"]",
            "[tenants.tenants.acme.schema.default_schemas]\nmetric_enabled = false",
            "[tenants.tenants.acme.schema.warm_index]\nsignal = [\"logs\"]",
        ] {
            Jail::expect_with(|jail| {
                jail.create_file(
                    "signaldb.toml",
                    &format!("[tenants.tenants.acme]\nenabled = true\n{block}"),
                )?;
                assert!(
                    Configuration::load_from_path(std::path::Path::new("signaldb.toml")).is_err(),
                    "{block}"
                );
                Ok(())
            });
        }
    }

    #[test]
    fn test_tenant_disabled_individual() {
        let tenant_config = TenantSchemaConfig {
            enabled: false,
            ..TenantSchemaConfig::default()
        };

        let mut tenants = HashMap::new();
        tenants.insert("disabled-tenant".to_string(), tenant_config);

        let config = Configuration {
            tenants: TenantsConfig {
                default_tenant: "default".to_string(),
                tenants,
            },
            ..Configuration::default()
        };

        // Tenant should be disabled
        assert!(!config.is_tenant_enabled("disabled-tenant"));
        // Default tenant should still be enabled
        assert!(config.is_tenant_enabled("default"));
    }

    #[test]
    fn redact_dsn_strips_credentials() {
        assert_eq!(
            redact_dsn("postgres://user:secret@db:5432/signaldb"),
            "postgres://***@db:5432/signaldb"
        );
        assert_eq!(
            redact_dsn("sqlite://.data/signaldb.db"),
            "sqlite://.data/signaldb.db"
        );
        assert_eq!(redact_dsn("sqlite::memory:"), "sqlite::memory:");
        assert_eq!(
            redact_dsn("postgres://user:p@ss@db/app?password=secret#fragment"),
            "postgres://***@db/app"
        );
        assert_eq!(
            redact_dsn("sqlite:file:test.db?key=secret"),
            "sqlite:file:test.db"
        );
        assert_eq!(redact_dsn("postgres://db/app#secret"), "postgres://db/app");
    }

    #[test]
    fn redact_dsn_hides_both_sides_of_ambiguous_credentials() {
        for dsn in [
            "postgres://user:pa?ss@db/app",
            "postgres://user:pa#ss@db/app",
            "postgres://user:p@a?ss@db/app",
            "postgres://db/app?token=secret@example.org",
            "postgres://db?token=secret@tail",
            "postgres://user:pass@db/app#secret@tail",
        ] {
            assert_eq!(redact_dsn(dsn), "postgres://***");
        }
    }

    #[test]
    fn trace_sample_ratio_env_override() {
        Jail::expect_with(|jail| {
            jail.set_env("SIGNALDB__SELF_MONITORING__TRACE_SAMPLE_RATIO", "0.5");
            let config = Configuration::load().expect("load config");
            assert_eq!(config.self_monitoring.trace_sample_ratio, 0.5);
            Ok(())
        });
    }

    #[test]
    fn frontend_monitoring_defaults_when_absent() {
        let sm: SelfMonitoringConfig = toml::from_str("").expect("parse empty");
        assert!(!sm.frontend.enabled);
        assert!(sm.frontend.endpoint.is_empty());
        assert!(sm.frontend.api_key.is_none());
        assert_eq!(sm.frontend.tenant_id, "_system");
        assert_eq!(sm.frontend.dataset_id, "_monitoring");
        assert_eq!(sm.frontend.service_name, "signaldb-ui");
    }

    #[test]
    fn frontend_monitoring_parses_from_toml() {
        let toml = r#"
            [frontend]
            enabled = true
            endpoint = "http://signaldb.example:4318"
            api_key = "sk-ingest-key"
        "#;
        let sm: SelfMonitoringConfig = toml::from_str(toml).expect("parse");
        assert!(sm.frontend.enabled);
        assert_eq!(sm.frontend.endpoint, "http://signaldb.example:4318");
        assert_eq!(sm.frontend.api_key.as_deref(), Some("sk-ingest-key"));
        // Unset fields keep their defaults.
        assert_eq!(sm.frontend.tenant_id, "_system");
        assert_eq!(sm.frontend.service_name, "signaldb-ui");
    }

    #[test]
    fn self_monitoring_tenant_auto_provisioned_with_admin_key() {
        let mut config = Configuration::default();
        config.self_monitoring.enabled = true;
        config.auth.admin_api_key = Some("admin-key".to_string());

        config.ensure_self_monitoring_tenant();

        let tenant = config
            .auth
            .tenants
            .iter()
            .find(|t| t.id == "_system")
            .expect("auto-provisioned _system tenant");
        assert_eq!(tenant.default_dataset.as_deref(), Some("_monitoring"));
        assert_eq!(tenant.datasets.len(), 1);
        assert!(tenant.datasets[0].is_default);
        assert_eq!(tenant.api_keys[0].key, "admin-key");
    }

    #[test]
    fn self_monitoring_tenant_provisioned_for_profiles_only_mode() {
        let mut config = Configuration::default();
        config.self_monitoring.profiles_enabled = true;
        config.auth.admin_api_key = Some("admin-key".to_string());
        assert!(!config.self_monitoring.enabled);

        config.ensure_self_monitoring_tenant();

        assert!(config.auth.tenants.iter().any(|t| t.id == "_system"));
    }

    #[test]
    fn self_profiling_config_defaults() {
        let sm = SelfMonitoringConfig::default();
        assert!(!sm.profiles_enabled);
        assert_eq!(sm.profile_sample_rate_hz, 99);
        assert_eq!(sm.profile_interval, Duration::from_secs(60));
    }

    #[test]
    fn self_monitoring_tenant_not_provisioned_without_admin_key() {
        let mut config = Configuration::default();
        config.self_monitoring.enabled = true;
        config.auth.admin_api_key = None;

        config.ensure_self_monitoring_tenant();
        assert!(config.auth.tenants.is_empty());
    }

    #[test]
    fn self_monitoring_tenant_not_duplicated_when_configured() {
        let mut config = Configuration::default();
        config.self_monitoring.enabled = true;
        config.auth.admin_api_key = Some("admin-key".to_string());
        config.auth.tenants.push(TenantConfig {
            id: "_system".to_string(),
            slug: "_system".to_string(),
            name: "Existing".to_string(),
            default_dataset: Some("_monitoring".to_string()),
            datasets: vec![],
            api_keys: vec![],
            schema_config: None,
            limits: None,
        });

        config.ensure_self_monitoring_tenant();
        assert_eq!(
            config
                .auth
                .tenants
                .iter()
                .filter(|t| t.id == "_system")
                .count(),
            1
        );
        assert_eq!(config.auth.tenants[0].name, "Existing");
    }

    #[test]
    fn get_dataset_id_by_slug_resolves_a_config_datasets_slug_and_falls_back_to_the_slug_as_is() {
        let mut config = Configuration::default();
        config.auth.tenants.push(TenantConfig {
            id: "acme".to_string(),
            slug: "acme".to_string(),
            name: "Acme".to_string(),
            default_dataset: None,
            datasets: vec![DatasetConfig {
                id: "production".to_string(),
                slug: "prod".to_string(),
                is_default: false,
                storage: None,
            }],
            api_keys: vec![],
            schema_config: None,
            limits: None,
        });

        assert_eq!(config.get_dataset_id_by_slug("acme", "prod"), "production");
        // A database dataset (or an unmatched slug) uses its slug as its id.
        assert_eq!(config.get_dataset_id_by_slug("acme", "archive"), "archive");
        assert_eq!(config.get_dataset_id_by_slug("unknown", "prod"), "prod");
    }

    #[test]
    fn self_monitoring_tenant_not_provisioned_when_disabled() {
        let mut config = Configuration::default();
        config.auth.admin_api_key = Some("admin-key".to_string());

        config.ensure_self_monitoring_tenant();
        assert!(config.auth.tenants.is_empty());
    }

    #[test]
    fn oidc_config_absent_by_default() {
        let config = Configuration::default();
        assert!(config.auth.oidc.is_none());
        assert!(config.validate().is_ok());
    }

    #[test]
    fn a_zero_correlate_source_row_cap_is_rejected() {
        let mut config = Configuration::default();
        config.querier.correlate_max_source_rows = 0;
        let error = config.validate().expect_err("must be rejected");
        assert!(error.contains("correlate_max_source_rows"), "{error}");
    }

    #[test]
    fn zero_match_trace_bounds_are_rejected() {
        let mut config = Configuration::default();
        config.querier.match_max_trace_spans = 0;
        let error = config.validate().expect_err("must be rejected");
        assert!(error.contains("match_max_trace_spans"), "{error}");
        let mut config = Configuration::default();
        config.querier.match_max_trace_bytes = 0;
        let error = config.validate().expect_err("must be rejected");
        assert!(error.contains("match_max_trace_bytes"), "{error}");
    }

    #[test]
    fn github_config_absent_by_default() {
        let config = Configuration::default();
        assert!(config.github.is_none());
        assert!(config.validate().is_ok());
    }

    #[test]
    fn github_config_parses_from_toml_and_builds_install_url() {
        Jail::expect_with(|jail| {
            jail.create_file(
                "signaldb.toml",
                &format!(
                    r#"
                [github]
                app_id = 12345
                app_slug = "signaldb-dev"
                private_key = '''{TEST_PEM}'''
                client_id = "Iv1.abc"
                client_secret = "s3cret"
                web_url = "https://ghe.example.com/"
                api_url = "https://ghe.example.com/api/v3"
                link_state_ttl = "5m"
                snippet_cache_ttl = "15m"
                snippet_cache_capacity = 500
                "#
                ),
            )?;
            let config: Configuration = Figment::new()
                .merge(Serialized::defaults(Configuration::default()))
                .merge(figment::providers::Toml::file("signaldb.toml"))
                .extract()?;

            let github = config.github.clone().expect("[github] parsed");
            assert_eq!(github.app_id, 12345);
            assert_eq!(github.app_slug, "signaldb-dev");
            assert_eq!(github.client_id, "Iv1.abc");
            assert_eq!(github.link_state_ttl, Duration::from_secs(300));
            assert_eq!(github.snippet_cache_ttl, Duration::from_secs(15 * 60));
            assert_eq!(github.snippet_cache_capacity, 500);
            assert_eq!(github.api_base(), "https://ghe.example.com/api/v3");
            assert_eq!(
                github.install_url("st-1"),
                "https://ghe.example.com/apps/signaldb-dev/installations/new?state=st-1"
            );
            assert_eq!(config.validate(), Ok(()));
            let dump = format!("{github:?}");
            assert!(dump.contains("[redacted]"));
            assert!(!dump.contains("s3cret"));
            assert!(!dump.contains("BEGIN RSA"));
            Ok(())
        });
    }

    #[test]
    fn github_config_defaults_point_at_github_com() {
        let github = GitHubAppConfig::default();
        assert_eq!(github.api_url, "https://api.github.com");
        assert_eq!(github.web_url, "https://github.com");
        assert_eq!(github.link_state_ttl, Duration::from_secs(600));
        assert_eq!(github.snippet_cache_ttl, Duration::from_secs(600));
        assert_eq!(github.snippet_cache_capacity, 1_000);
    }

    use crate::testing::GITHUB_TEST_PEM as TEST_PEM;

    #[test]
    fn github_config_validation_names_the_offending_setting() {
        let valid = GitHubAppConfig {
            app_id: 1,
            app_slug: "signaldb".to_string(),
            private_key: TEST_PEM.to_string(),
            client_id: "Iv1.abc".to_string(),
            client_secret: "secret".to_string(),
            ..GitHubAppConfig::default()
        };
        assert_eq!(valid.validate(), Ok(()));

        let cases: Vec<(GitHubAppConfig, &str)> = vec![
            (
                GitHubAppConfig {
                    app_id: 0,
                    ..valid.clone()
                },
                "[github].app_id",
            ),
            (
                GitHubAppConfig {
                    app_slug: String::new(),
                    ..valid.clone()
                },
                "[github].app_slug",
            ),
            (
                GitHubAppConfig {
                    app_slug: "my app/../x".to_string(),
                    ..valid.clone()
                },
                "[github].app_slug",
            ),
            (
                GitHubAppConfig {
                    private_key: String::new(),
                    ..valid.clone()
                },
                "[github].private_key or [github].private_key_path",
            ),
            (
                GitHubAppConfig {
                    private_key_path: Some("/run/secrets/key.pem".to_string()),
                    ..valid.clone()
                },
                "mutually exclusive",
            ),
            (
                GitHubAppConfig {
                    private_key: "not a pem".to_string(),
                    ..valid.clone()
                },
                "PEM-encoded",
            ),
            (
                GitHubAppConfig {
                    private_key:
                        "-----BEGIN RSA PRIVATE KEY-----\nabc\n-----END RSA PRIVATE KEY-----"
                            .to_string(),
                    ..valid.clone()
                },
                "not a valid RSA private key",
            ),
            (
                GitHubAppConfig {
                    client_id: String::new(),
                    ..valid.clone()
                },
                "[github].client_id",
            ),
            (
                GitHubAppConfig {
                    client_secret: String::new(),
                    ..valid.clone()
                },
                "[github].client_secret",
            ),
            (
                GitHubAppConfig {
                    api_url: "not a url".to_string(),
                    ..valid.clone()
                },
                "[github].api_url",
            ),
            (
                GitHubAppConfig {
                    link_state_ttl: Duration::ZERO,
                    ..valid.clone()
                },
                "[github].link_state_ttl",
            ),
            (
                GitHubAppConfig {
                    snippet_cache_ttl: Duration::ZERO,
                    ..valid.clone()
                },
                "[github].snippet_cache_ttl",
            ),
            (
                GitHubAppConfig {
                    snippet_cache_capacity: 0,
                    ..valid.clone()
                },
                "[github].snippet_cache_capacity",
            ),
        ];
        for (config, expected) in cases {
            let error = config.validate().expect_err("must be rejected");
            assert!(
                error.contains(expected),
                "expected {expected:?} in {error:?}"
            );
        }

        // A configured `[github]` section is validated as part of the whole
        // configuration, so a bad one fails startup.
        let config = Configuration {
            github: Some(GitHubAppConfig { app_id: 0, ..valid }),
            ..Configuration::default()
        };
        assert!(config.validate().is_err());
    }

    #[test]
    fn oidc_config_parses_from_toml() {
        Jail::expect_with(|jail| {
            jail.create_file(
                "signaldb.toml",
                r#"
                [auth.oidc]
                issuer_url = "https://idp.example.com"
                client_id = "signaldb"
                client_secret = "s3cret"
                redirect_url = "https://signaldb.example.com/ui/session/oidc/callback"
                display_name = "Acme SSO"
                allowed_email_domains = ["example.com"]
                allowlist_applies_to_linking = true
                group_claim = "groups"
                disable_password_login = true

                [[auth.oidc.group_mappings]]
                group = "observability-admins"
                tenant = "acme"
                role = "admin"
                "#,
            )?;
            let config: Configuration = Figment::new()
                .merge(Serialized::defaults(Configuration::default()))
                .merge(figment::providers::Toml::file("signaldb.toml"))
                .extract()?;

            let oidc = config.auth.oidc.expect("[auth.oidc] parsed");
            assert_eq!(oidc.provider.issuer_url, "https://idp.example.com");
            assert_eq!(oidc.provider.client_id, "signaldb");
            assert_eq!(oidc.provider.client_secret, "s3cret");
            assert_eq!(
                oidc.provider.redirect_url.as_deref(),
                Some("https://signaldb.example.com/ui/session/oidc/callback")
            );
            assert_eq!(oidc.provider.display_name.as_deref(), Some("Acme SSO"));
            assert_eq!(
                oidc.provider.allowed_email_domains,
                Some(vec!["example.com".to_string()])
            );
            assert!(oidc.provider.allowlist_applies_to_linking);
            assert_eq!(oidc.provider.group_claim.as_deref(), Some("groups"));
            assert!(oidc.disable_password_login);
            assert_eq!(oidc.provider.group_mappings.len(), 1);
            assert_eq!(
                oidc.provider.group_mappings[0].group,
                "observability-admins"
            );
            assert_eq!(oidc.provider.group_mappings[0].tenant, "acme");
            assert_eq!(
                oidc.provider.group_mappings[0].role,
                crate::catalog::MembershipRole::Admin
            );
            assert!(oidc.validate().is_ok());

            Ok(())
        });
    }

    #[test]
    fn oidc_config_env_var_overrides() {
        Jail::expect_with(|jail| {
            jail.set_env(
                "SIGNALDB__AUTH__OIDC__ISSUER_URL",
                "https://idp.example.com",
            );
            jail.set_env("SIGNALDB__AUTH__OIDC__CLIENT_ID", "signaldb");
            jail.set_env("SIGNALDB__AUTH__OIDC__CLIENT_SECRET", "s3cret");

            let config = Figment::from(Serialized::defaults(Configuration::default()))
                .merge(Env::prefixed("SIGNALDB_").split("_"))
                .merge(Env::prefixed("SIGNALDB__").split("__"))
                .extract::<Configuration>()
                .unwrap();

            let oidc = config.auth.oidc.expect("[auth.oidc] set via env vars");
            assert_eq!(oidc.provider.issuer_url, "https://idp.example.com");
            assert_eq!(oidc.provider.client_id, "signaldb");
            assert_eq!(oidc.provider.client_secret, "s3cret");
            assert!(oidc.validate().is_ok());

            Ok(())
        });
    }

    #[test]
    fn oidc_auth_request_settings_parse_from_toml() {
        Jail::expect_with(|jail| {
            jail.create_file(
                "signaldb.toml",
                r#"
                [auth.oidc]
                issuer_url = "https://idp.example.com"
                client_id = "signaldb"
                client_secret = "s3cret"
                prompt = ["login", "select_account"]
                max_age_secs = 600
                acr_values = ["mfa", "phr"]
                "#,
            )?;
            let config: Configuration = Figment::new()
                .merge(Serialized::defaults(Configuration::default()))
                .merge(figment::providers::Toml::file("signaldb.toml"))
                .extract()?;
            let oidc = config.auth.oidc.expect("[auth.oidc] parsed");
            assert_eq!(
                oidc.provider.prompt,
                vec![OidcPrompt::Login, OidcPrompt::SelectAccount]
            );
            assert_eq!(oidc.provider.max_age_secs, Some(600));
            assert_eq!(oidc.provider.acr_values, vec!["mfa", "phr"]);
            assert!(oidc.validate().is_ok());

            Ok(())
        });
    }

    #[test]
    fn oidc_auth_request_settings_env_var_overrides() {
        Jail::expect_with(|jail| {
            jail.set_env(
                "SIGNALDB__AUTH__OIDC__ISSUER_URL",
                "https://idp.example.com",
            );
            jail.set_env("SIGNALDB__AUTH__OIDC__CLIENT_ID", "signaldb");
            jail.set_env("SIGNALDB__AUTH__OIDC__CLIENT_SECRET", "s3cret");
            jail.set_env("SIGNALDB__AUTH__OIDC__PROMPT", "[login, consent]");
            jail.set_env("SIGNALDB__AUTH__OIDC__MAX_AGE_SECS", "300");
            jail.set_env("SIGNALDB__AUTH__OIDC__ACR_VALUES", "[mfa]");

            let config = Figment::from(Serialized::defaults(Configuration::default()))
                .merge(Env::prefixed("SIGNALDB__").split("__"))
                .extract::<Configuration>()?;
            let oidc = config.auth.oidc.expect("[auth.oidc] set via env vars");
            assert_eq!(
                oidc.provider.prompt,
                vec![OidcPrompt::Login, OidcPrompt::Consent]
            );
            assert_eq!(oidc.provider.max_age_secs, Some(300));
            assert_eq!(oidc.provider.acr_values, vec!["mfa"]);

            Ok(())
        });
    }

    #[test]
    fn oidc_unknown_prompt_value_fails_to_load_naming_the_setting() {
        for value in ["none", "sometimes"] {
            Jail::expect_with(|jail| {
                jail.create_file(
                    "signaldb.toml",
                    &format!(
                        r#"
                        [auth.oidc]
                        issuer_url = "https://idp.example.com"
                        client_id = "signaldb"
                        client_secret = "s3cret"
                        prompt = ["{value}"]
                        "#
                    ),
                )?;
                let err = Configuration::load_from_path(std::path::Path::new("signaldb.toml"))
                    .expect_err("an unsupported prompt value must fail startup");
                assert!(err.to_string().contains("auth.oidc.prompt"), "{err}");

                Ok(())
            });
        }
    }

    #[test]
    fn oidc_blank_acr_value_is_a_config_error() {
        let config = OidcConfig {
            provider: OidcProviderConfig {
                issuer_url: "https://idp.example.com".to_string(),
                client_id: "signaldb".to_string(),
                client_secret: "s3cret".to_string(),
                acr_values: vec![" ".to_string()],
                ..OidcProviderConfig::default()
            },
            ..OidcConfig::default()
        };
        assert!(config.validate().unwrap_err().contains("acr_values"));
    }

    #[test]
    fn oidc_disable_password_login_without_provider_is_a_config_error() {
        let config = OidcConfig {
            disable_password_login: true,
            ..OidcConfig::default()
        };
        let err = config.validate().unwrap_err();
        assert!(
            err.contains("disable_password_login"),
            "error should name the offending setting: {err}"
        );
    }

    #[test]
    fn oidc_allowlist_applies_to_linking_defaults_to_false() {
        assert!(!OidcConfig::default().provider.allowlist_applies_to_linking);
    }

    #[test]
    fn oidc_allowlist_applies_to_linking_without_allowlist_is_a_config_error() {
        let config = OidcConfig {
            provider: OidcProviderConfig {
                issuer_url: "https://idp.example.com".to_string(),
                client_id: "signaldb".to_string(),
                client_secret: "s3cret".to_string(),
                allowlist_applies_to_linking: true,
                ..OidcProviderConfig::default()
            },
            ..OidcConfig::default()
        };
        let err = config.validate().unwrap_err();
        assert!(
            err.contains("allowlist_applies_to_linking"),
            "error should name the offending setting: {err}"
        );
    }

    #[test]
    fn oidc_allowlist_applies_to_linking_with_allowlist_is_valid() {
        let config = OidcConfig {
            provider: OidcProviderConfig {
                issuer_url: "https://idp.example.com".to_string(),
                client_id: "signaldb".to_string(),
                client_secret: "s3cret".to_string(),
                allowed_email_domains: Some(vec!["example.com".to_string()]),
                allowlist_applies_to_linking: true,
                ..OidcProviderConfig::default()
            },
            ..OidcConfig::default()
        };
        assert!(config.validate().is_ok());
    }

    #[test]
    fn oidc_group_mappings_without_group_claim_is_a_config_error() {
        let config = OidcConfig {
            provider: OidcProviderConfig {
                issuer_url: "https://idp.example.com".to_string(),
                client_id: "signaldb".to_string(),
                client_secret: "s3cret".to_string(),
                group_mappings: vec![GroupMapping {
                    group: "observability-admins".to_string(),
                    tenant: "acme".to_string(),
                    role: crate::catalog::MembershipRole::Admin,
                }],
                ..OidcProviderConfig::default()
            },
            ..OidcConfig::default()
        };
        let err = config.validate().unwrap_err();
        assert!(
            err.contains("group_claim") && err.contains("group_mappings"),
            "error should name both offending settings: {err}"
        );
    }

    #[test]
    fn oidc_missing_client_id_or_secret_is_a_config_error() {
        let missing_client_id = OidcConfig {
            provider: OidcProviderConfig {
                issuer_url: "https://idp.example.com".to_string(),
                client_secret: "s3cret".to_string(),
                ..OidcProviderConfig::default()
            },
            ..OidcConfig::default()
        };
        assert!(
            missing_client_id
                .validate()
                .unwrap_err()
                .contains("client_id")
        );

        let missing_secret = OidcConfig {
            provider: OidcProviderConfig {
                issuer_url: "https://idp.example.com".to_string(),
                client_id: "signaldb".to_string(),
                ..OidcProviderConfig::default()
            },
            ..OidcConfig::default()
        };
        assert!(
            missing_secret
                .validate()
                .unwrap_err()
                .contains("client_secret")
        );
    }

    #[test]
    fn oidc_malformed_redirect_url_is_a_config_error() {
        let config = OidcConfig {
            provider: OidcProviderConfig {
                issuer_url: "https://idp.example.com".to_string(),
                client_id: "signaldb".to_string(),
                client_secret: "s3cret".to_string(),
                redirect_url: Some("not a url".to_string()),
                ..OidcProviderConfig::default()
            },
            ..OidcConfig::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.contains("redirect_url"), "{err}");
    }

    #[test]
    fn oidc_malformed_post_logout_redirect_url_is_a_config_error() {
        let config = OidcConfig {
            provider: OidcProviderConfig {
                issuer_url: "https://idp.example.com".to_string(),
                client_id: "signaldb".to_string(),
                client_secret: "s3cret".to_string(),
                logout_at_provider: true,
                post_logout_redirect_url: Some("not a url".to_string()),
                ..OidcProviderConfig::default()
            },
            ..OidcConfig::default()
        };
        let err = config.validate().unwrap_err();
        assert!(err.contains("post_logout_redirect_url"), "{err}");

        let ok = OidcConfig {
            provider: OidcProviderConfig {
                post_logout_redirect_url: Some("https://signaldb.example.com/login".to_string()),
                ..config.provider
            },
            ..config
        };
        assert!(ok.validate().is_ok());
    }

    #[test]
    fn oidc_config_debug_redacts_client_secret() {
        let config = OidcConfig {
            provider: OidcProviderConfig {
                issuer_url: "https://idp.example.com".to_string(),
                client_id: "signaldb".to_string(),
                client_secret: "super-secret-value".to_string(),
                ..OidcProviderConfig::default()
            },
            ..OidcConfig::default()
        };
        let debug = format!("{config:?}");
        assert!(
            !debug.contains("super-secret-value"),
            "Debug output leaked the client secret: {debug}"
        );
        assert!(debug.contains("[redacted]"));
        // Non-secret fields stay visible for debugging.
        assert!(debug.contains("https://idp.example.com"));
        assert!(debug.contains("signaldb"));
    }

    #[test]
    fn oidc_malformed_issuer_url_is_a_config_error() {
        let config = OidcConfig {
            provider: OidcProviderConfig {
                issuer_url: "not a url".to_string(),
                client_id: "signaldb".to_string(),
                client_secret: "s3cret".to_string(),
                ..OidcProviderConfig::default()
            },
            ..OidcConfig::default()
        };
        assert!(config.validate().unwrap_err().contains("issuer_url"));
    }

    #[test]
    fn oidc_unknown_role_in_group_mapping_fails_to_load() {
        Jail::expect_with(|jail| {
            jail.create_file(
                "signaldb.toml",
                r#"
                [auth.oidc]
                issuer_url = "https://idp.example.com"
                client_id = "signaldb"
                client_secret = "s3cret"

                [[auth.oidc.group_mappings]]
                group = "owners"
                tenant = "acme"
                role = "owner"
                "#,
            )?;
            let result: Result<Configuration, _> = Figment::new()
                .merge(Serialized::defaults(Configuration::default()))
                .merge(figment::providers::Toml::file("signaldb.toml"))
                .extract();
            assert!(result.is_err(), "an unknown role must fail to parse");

            Ok(())
        });
    }

    #[test]
    fn load_from_path_fails_hard_when_password_login_disabled_without_provider() {
        Jail::expect_with(|jail| {
            jail.create_file(
                "signaldb.toml",
                r#"
                [auth.oidc]
                disable_password_login = true
                "#,
            )?;
            let result = Configuration::load_from_path(std::path::Path::new("signaldb.toml"));
            let err = result.expect_err("a flag without a provider must fail startup");
            assert!(err.to_string().contains("disable_password_login"));

            Ok(())
        });
    }

    #[test]
    fn configuration_validate_surfaces_invalid_oidc_section() {
        let mut config = Configuration::default();
        config.auth.oidc = Some(OidcConfig {
            disable_password_login: true,
            ..OidcConfig::default()
        });
        let err = config.validate().unwrap_err();
        assert!(err.contains("disable_password_login"));
    }

    fn oidc_entry(id: &str, issuer_url: &str) -> OidcProvider {
        OidcProvider {
            id: id.to_string(),
            config: OidcProviderConfig {
                issuer_url: issuer_url.to_string(),
                client_id: "signaldb".to_string(),
                client_secret: "s3cret".to_string(),
                ..OidcProviderConfig::default()
            },
        }
    }

    fn oidc_list(providers: Vec<OidcProvider>) -> OidcConfig {
        OidcConfig {
            providers,
            ..OidcConfig::default()
        }
    }

    /// The hand-written `Deserialize` lists every field by name; an
    /// exhaustive literal (no `..Default`) makes a new field fail to compile
    /// here until it is set, and the round trip then fails until
    /// `read_field` reads it: an entry rejects any key it does not read, so a
    /// serialized field that is not read fails to deserialize at all.
    #[test]
    fn oidc_provider_config_round_trips_every_field() {
        let config = OidcProvider {
            id: "corp".to_string(),
            config: OidcProviderConfig {
                issuer_url: "https://idp.example.com".to_string(),
                client_id: "signaldb".to_string(),
                client_secret: "s3cret".to_string(),
                redirect_url: Some("https://signaldb.example.com/cb".to_string()),
                display_name: Some("Corp".to_string()),
                allowed_email_domains: Some(vec!["example.com".to_string()]),
                allowlist_applies_to_linking: true,
                group_claim: Some("groups".to_string()),
                group_mappings: vec![GroupMapping {
                    group: "ops".to_string(),
                    tenant: "acme".to_string(),
                    role: crate::catalog::MembershipRole::Admin,
                }],
                prompt: vec![OidcPrompt::Login],
                max_age_secs: Some(300),
                acr_values: vec!["mfa".to_string()],
                logout_at_provider: true,
                post_logout_redirect_url: Some("https://signaldb.example.com/login".to_string()),
            },
        };
        let parsed: OidcProvider = Figment::from(Serialized::defaults(&config))
            .extract()
            .expect("provider round-trips");
        assert_eq!(parsed, config);
    }

    #[test]
    fn oidc_providers_list_parses_from_toml() {
        Jail::expect_with(|jail| {
            jail.create_file(
                "signaldb.toml",
                r#"
                [auth.oidc]
                disable_password_login = true

                [[auth.oidc.providers]]
                id = "corp"
                issuer_url = "https://corp.example.com"
                client_id = "corp-client"
                client_secret = "corp-secret"
                group_claim = "groups"
                group_mappings = [{ group = "admins", tenant = "acme", role = "admin" }]

                [[auth.oidc.providers]]
                id = "partner"
                issuer_url = "https://partner.example.com"
                client_id = "partner-client"
                client_secret = "partner-secret"
                max_age_secs = 600
                "#,
            )?;
            let config = Configuration::load_from_path(std::path::Path::new("signaldb.toml"))
                .expect("a valid providers list must load");
            let oidc = config.auth.oidc.expect("[auth.oidc] parsed");
            assert!(oidc.disable_password_login);
            assert_eq!(oidc.provider, OidcProviderConfig::default());

            let providers = oidc.resolved_providers();
            let ids: Vec<_> = providers.iter().map(|p| p.id.as_str()).collect();
            assert_eq!(ids, ["corp", "partner"]);
            assert_eq!(providers[0].config.issuer_url, "https://corp.example.com");
            assert_eq!(
                providers[1].config.issuer_url,
                "https://partner.example.com"
            );
            assert_eq!(providers[0].config.group_mappings.len(), 1);
            assert_eq!(providers[0].config.group_mappings[0].tenant, "acme");
            assert!(providers[1].config.group_mappings.is_empty());
            assert_eq!(providers[1].config.max_age_secs, Some(600));

            Ok(())
        });
    }

    #[test]
    fn oidc_single_block_resolves_to_the_default_provider() {
        let oidc = OidcConfig {
            provider: OidcProviderConfig {
                issuer_url: "https://idp.example.com".to_string(),
                client_id: "signaldb".to_string(),
                client_secret: "s3cret".to_string(),
                ..OidcProviderConfig::default()
            },
            ..OidcConfig::default()
        };
        let providers = oidc.resolved_providers();
        assert_eq!(providers.len(), 1);
        assert_eq!(providers[0].id, DEFAULT_OIDC_PROVIDER_ID);
        assert_eq!(providers[0].config, oidc.provider);
    }

    #[test]
    fn oidc_single_block_env_vars_resolve_through_the_flattened_provider() {
        Jail::expect_with(|jail| {
            jail.set_env(
                "SIGNALDB__AUTH__OIDC__ISSUER_URL",
                "https://idp.example.com",
            );
            jail.set_env("SIGNALDB__AUTH__OIDC__CLIENT_ID", "signaldb");
            jail.set_env("SIGNALDB__AUTH__OIDC__CLIENT_SECRET", "s3cret");
            jail.set_env("SIGNALDB__AUTH__OIDC__MAX_AGE_SECS", "300");
            jail.set_env("SIGNALDB__AUTH__OIDC__DISABLE_PASSWORD_LOGIN", "true");

            let config = Figment::from(Serialized::defaults(Configuration::default()))
                .merge(Env::prefixed("SIGNALDB__").split("__"))
                .extract::<Configuration>()?;
            let oidc = config.auth.oidc.expect("[auth.oidc] set via env vars");
            assert!(oidc.validate().is_ok());
            let providers = oidc.resolved_providers();
            assert_eq!(providers.len(), 1);
            assert_eq!(providers[0].id, DEFAULT_OIDC_PROVIDER_ID);
            assert_eq!(providers[0].config.issuer_url, "https://idp.example.com");
            assert_eq!(providers[0].config.client_secret, "s3cret");
            assert_eq!(providers[0].config.max_age_secs, Some(300));
            assert!(oidc.disable_password_login);

            Ok(())
        });
    }

    #[test]
    fn oidc_valid_providers_list_validates() {
        let config = oidc_list(vec![
            oidc_entry("corp", "https://corp.example.com"),
            oidc_entry("a", "https://partner.example.com"),
        ]);
        assert!(config.validate().is_ok());
    }

    #[test]
    fn oidc_mixing_single_block_and_providers_list_is_a_config_error() {
        let config = OidcConfig {
            provider: OidcProviderConfig {
                issuer_url: "https://idp.example.com".to_string(),
                ..OidcProviderConfig::default()
            },
            providers: vec![oidc_entry("corp", "https://corp.example.com")],
            ..OidcConfig::default()
        };
        let err = config.validate().unwrap_err();
        assert!(
            err.contains("[auth.oidc]") && err.contains("[[auth.oidc.providers]]"),
            "{err}"
        );
    }

    fn load_oidc_toml(toml: &str) -> Result<Configuration, String> {
        let mut result = None;
        Jail::expect_with(|jail| {
            jail.create_file("signaldb.toml", toml)?;
            result = Some(
                Configuration::load_from_path(std::path::Path::new("signaldb.toml"))
                    .map_err(|e| e.to_string()),
            );
            Ok(())
        });
        result.expect("jail ran")
    }

    #[test]
    fn oidc_unknown_key_in_a_providers_entry_fails_to_load_naming_the_key() {
        for key in ["alowed_email_domains", "disable_password_login"] {
            let err = load_oidc_toml(&format!(
                r#"
                [[auth.oidc.providers]]
                id = "corp"
                issuer_url = "https://corp.example.com"
                client_id = "c"
                client_secret = "s"
                {key} = true
                "#
            ))
            .map(|_| ())
            .unwrap_err();
            assert!(err.contains(key), "{key}: {err}");
        }
    }

    #[test]
    fn oidc_unknown_key_at_the_legacy_block_level_is_still_ignored() {
        let config = load_oidc_toml(
            r#"
            [auth.oidc]
            issuer_url = "https://idp.example.com"
            client_id = "c"
            client_secret = "s"
            some_future_setting = true
            "#,
        )
        .expect("legacy block keeps ignoring unknown keys");
        assert!(config.auth.oidc.is_some());
    }

    #[test]
    fn oidc_mixing_error_names_the_legacy_key_from_toml() {
        let err = load_oidc_toml(
            r#"
            [auth.oidc]
            client_secret = "s3cret"

            [[auth.oidc.providers]]
            id = "corp"
            issuer_url = "https://corp.example.com"
            client_id = "c"
            client_secret = "s"
            "#,
        )
        .map(|_| ())
        .unwrap_err();
        assert!(err.contains("client_secret"), "{err}");
        assert!(err.contains("[[auth.oidc.providers]]"), "{err}");
    }

    #[test]
    fn oidc_mixing_error_names_the_legacy_key_from_env() {
        Jail::expect_with(|jail| {
            jail.create_file(
                "signaldb.toml",
                r#"
                [[auth.oidc.providers]]
                id = "corp"
                issuer_url = "https://corp.example.com"
                client_id = "c"
                client_secret = "s"
                "#,
            )?;
            jail.set_env("SIGNALDB__AUTH__OIDC__CLIENT_SECRET", "s3cret");
            let err = Configuration::load_from_path(std::path::Path::new("signaldb.toml"))
                .map(|_| ())
                .unwrap_err()
                .to_string();
            assert!(err.contains("client_secret"), "{err}");
            Ok(())
        });
    }

    #[test]
    fn oidc_duplicate_redirect_url_is_a_config_error_naming_both_ids() {
        let mut first = oidc_entry("first", "https://a.example.com");
        let mut second = oidc_entry("second", "https://b.example.com");
        first.config.redirect_url = Some("https://signaldb.example.com/cb".to_string());
        second.config.redirect_url = Some("https://signaldb.example.com/cb".to_string());
        let err = oidc_list(vec![first, second]).validate().unwrap_err();
        assert!(err.contains("first") && err.contains("second"), "{err}");
        assert!(err.contains("redirect_url"), "{err}");
    }

    #[test]
    fn oidc_issuers_match_ignores_exactly_one_trailing_slash() {
        assert!(oidc_issuers_match(
            "https://a.example",
            "https://a.example/"
        ));
        assert!(oidc_issuers_match(
            "https://a.example/",
            "https://a.example/"
        ));
        assert!(!oidc_issuers_match(
            "https://a.example//",
            "https://a.example"
        ));
        assert!(!oidc_issuers_match(
            "https://a.example",
            "https://b.example"
        ));
    }

    #[test]
    fn oidc_malformed_provider_id_is_a_config_error_naming_the_entry() {
        let long = "a".repeat(33);
        for bad in ["Corp_SSO", "", "-corp", "corp-", long.as_str()] {
            let config = oidc_list(vec![
                oidc_entry("ok", "https://ok.example.com"),
                oidc_entry(bad, "https://corp.example.com"),
            ]);
            let err = config.validate().unwrap_err();
            assert!(
                err.contains("[[auth.oidc.providers]] entry 2"),
                "id {bad:?}: {err}"
            );
        }
        let longest_valid = "a".repeat(32);
        assert!(
            oidc_list(vec![oidc_entry(&longest_valid, "https://a.example.com")])
                .validate()
                .is_ok()
        );
    }

    #[test]
    fn oidc_duplicate_provider_id_is_a_config_error_naming_the_id() {
        let config = oidc_list(vec![
            oidc_entry("corp", "https://a.example.com"),
            oidc_entry("corp", "https://b.example.com"),
        ]);
        assert!(config.validate().unwrap_err().contains("\"corp\""));
    }

    #[test]
    fn oidc_duplicate_issuer_ignoring_trailing_slash_is_a_config_error_naming_both_ids() {
        let config = oidc_list(vec![
            oidc_entry("first", "https://a.example"),
            oidc_entry("second", "https://a.example/"),
        ]);
        let err = config.validate().unwrap_err();
        assert!(err.contains("first") && err.contains("second"), "{err}");
    }

    #[test]
    fn oidc_invalid_field_in_a_list_entry_names_its_section() {
        let mut entry = oidc_entry("corp", "https://corp.example.com");
        entry.config.client_id = String::new();
        let err = oidc_list(vec![entry]).validate().unwrap_err();
        assert!(
            err.contains("[auth.oidc.providers.corp].client_id"),
            "{err}"
        );
    }

    #[test]
    fn oidc_config_debug_redacts_secrets_of_list_entries() {
        let mut entry = oidc_entry("corp", "https://corp.example.com");
        entry.config.client_secret = "super-secret-value".to_string();
        let debug = format!("{:?}", oidc_list(vec![entry]));
        assert!(!debug.contains("super-secret-value"), "{debug}");
        assert!(debug.contains("[redacted]"));
        assert!(debug.contains("https://corp.example.com"));
    }

    #[test]
    fn demo_disabled_by_default() {
        assert!(!DemoConfig::default().enabled);
        assert!(Configuration::default().validate().is_ok());
    }

    #[test]
    fn demo_enabled_without_tenant_id_fails_validation() {
        let mut config = Configuration::default();
        config.demo.enabled = true;
        let err = config.validate().unwrap_err();
        assert!(err.contains("tenant_id"));
    }

    #[test]
    fn demo_enabled_with_tenant_id_validates() {
        let mut config = Configuration::default();
        config.demo.enabled = true;
        config.demo.tenant_id = "demo".to_string();
        assert!(config.validate().is_ok());
        assert_eq!(config.demo.username, "demo@example.com");
        assert_eq!(config.demo.password, "demo");
    }

    fn valid_oidc(disable_password_login: bool) -> OidcConfig {
        OidcConfig {
            provider: OidcProviderConfig {
                issuer_url: "https://idp.example.com".to_string(),
                client_id: "signaldb".to_string(),
                client_secret: "s3cret".to_string(),
                ..OidcProviderConfig::default()
            },
            disable_password_login,
            ..OidcConfig::default()
        }
    }

    fn demo_with_oidc(disable_password_login: bool) -> Configuration {
        let mut config = Configuration::default();
        config.demo.enabled = true;
        config.demo.tenant_id = "demo".to_string();
        config.auth.oidc = Some(valid_oidc(disable_password_login));
        config
    }

    #[test]
    fn demo_with_password_login_disabled_fails_validation() {
        let err = demo_with_oidc(true).validate().unwrap_err();
        assert!(err.contains("[demo].enabled"), "{err}");
        assert!(err.contains("[auth.oidc].disable_password_login"), "{err}");
    }

    #[test]
    fn demo_with_password_login_enabled_validates() {
        assert!(demo_with_oidc(false).validate().is_ok());
    }

    #[test]
    fn password_login_disabled_without_demo_validates() {
        let mut config = Configuration::default();
        config.auth.oidc = Some(valid_oidc(true));
        assert!(config.validate().is_ok());
    }

    #[test]
    fn demo_config_parses_from_toml() {
        Jail::expect_with(|jail| {
            jail.create_file(
                "signaldb.toml",
                r#"
                [demo]
                enabled = true
                tenant_id = "demo"
                dataset_id = "otel-demo"
                username = "visitor"
                password = "letmein"
                "#,
            )?;
            let config = Configuration::load_from_path(std::path::Path::new("signaldb.toml"))
                .expect("valid demo config must load");
            assert!(config.demo.enabled);
            assert_eq!(config.demo.tenant_id, "demo");
            assert_eq!(config.demo.dataset_id.as_deref(), Some("otel-demo"));
            assert_eq!(config.demo.username, "visitor");
            assert_eq!(config.demo.password, "letmein");
            Ok(())
        });
    }
}
