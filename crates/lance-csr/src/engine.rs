// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! A Cypher engine that registers its datasets once and serves many queries.
//!
//! [`CypherEngine`] holds a snapshot of every input: the DataFusion context, the
//! catalog, join-key statistics and, with `use_csr`, the CSR adjacencies and node
//! indexes. Queries share the snapshot read-only; [`CypherEngine::checkout_latest`] builds a
//! complete replacement and swaps it in.
//!
//! ```no_run
//! use std::collections::HashMap;
//! use lance_csr::engine::{CypherEngine, EngineSource};
//! use lance_csr::GraphConfig;
//!
//! # async fn example() -> lance_csr::Result<()> {
//! let config = GraphConfig::builder()
//!     .node_table("Person", "id")
//!     .rel_table("KNOWS", "Person", "Person", "src_id", "dst_id")
//!     .build()?;
//! let sources = HashMap::from([
//!     ("Person".to_string(), EngineSource::open_lance("data/person.lance", None, HashMap::new()).await?),
//!     ("KNOWS".to_string(), EngineSource::open_lance("data/knows.lance", None, HashMap::new()).await?),
//! ]);
//! let engine = CypherEngine::new(config, sources, true).await?;
//! let batch = engine
//!     .execute("MATCH (a:Person)-[:KNOWS]->(b) RETURN a.name, b.name", HashMap::new())
//!     .await?;
//! # Ok(())
//! # }
//! ```

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex, PoisonError, RwLock};

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::datasource::{DefaultTableSource, MemTable, TableProvider};
use datafusion::execution::context::{SessionConfig, SessionContext};
use datafusion::execution::session_state::SessionStateBuilder;
use datafusion::execution::SendableRecordBatchStream;
use futures::{StreamExt, TryStreamExt};
use lance::datafusion::LanceTableProvider;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::Dataset;
use serde_json::Value as JsonValue;

use crate::case_insensitive::EqIgnoreCase;
use crate::config::{GraphConfig, RelationshipMapping};
use crate::csr_expand::{
    edge_changes, edge_changes_since, is_supported_id_type, Adjacency, AdjacencyCatalog,
    AdjacencyScratch, CsrQueryPlanner, EdgeChanges, EdgeRows, NodeRows, PruneCsrTargetColumns,
    PushCsrTargetFilters, ScanFilteredEdges,
};
use crate::csr_store;
use crate::error::{GraphError, Result};
use crate::key_statistics::KeyStatisticsProvider;
use crate::lance_vector_search::VectorSearch;
use crate::logical_plan::FanOut;
use crate::query::CypherQuery;
use crate::{GraphSourceCatalog, InMemoryCatalog};

/// Reference to a table inside a Lance namespace, kept so `checkout_latest()` re-resolves
/// the table location and credentials instead of reusing stale URI/storage options.
#[derive(Clone)]
pub struct NamespaceTableRef {
    pub namespace: Arc<dyn lance_namespace::LanceNamespace>,
    pub table_id: Vec<String>,
}

/// One input dataset as registered with a [`CypherEngine`].
#[derive(Clone)]
pub enum EngineSource {
    /// On-disk Lance dataset, read lazily through `LanceTableProvider`.
    ///
    /// `dataset` is pinned to one version; only `checkout_latest()` replaces it. `uri` and
    /// `storage_options` are kept so `checkout_latest()` can reopen the same location with the
    /// same credentials. When `namespace` is set, `checkout_latest()` re-describes the table
    /// through the namespace to pick up refreshed credentials and location.
    Lance {
        uri: String,
        storage_options: HashMap<String, String>,
        dataset: Arc<Dataset>,
        namespace: Option<NamespaceTableRef>,
    },
    /// In-memory Arrow data supplied by the caller. Treated as immutable: replacing
    /// it requires a new engine.
    Arrow(RecordBatch),
    /// In-memory Arrow table split across batches, kept zero-copy without concatenating.
    ArrowBatches {
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
    },
}

impl EngineSource {
    /// Build an in-memory source from zero or more Arrow batches without concatenating.
    pub fn from_batches(schema: SchemaRef, mut batches: Vec<RecordBatch>) -> Self {
        batches.retain(|b| b.num_rows() > 0);
        if batches.len() == 1 {
            Self::Arrow(batches.pop().expect("len == 1"))
        } else {
            Self::ArrowBatches { schema, batches }
        }
    }
    /// Open a Lance dataset at `uri`, pinned to `version` (`None` means the latest).
    ///
    /// `storage_options` are kept so [`CypherEngine::checkout_latest`] can reopen the same
    /// location with the same credentials.
    pub async fn open_lance(
        uri: impl Into<String>,
        version: Option<u64>,
        storage_options: HashMap<String, String>,
    ) -> Result<Self> {
        let uri = uri.into();
        let dataset = open_lance_dataset(&uri, version, &storage_options).await?;
        Ok(Self::Lance {
            uri,
            storage_options,
            dataset: Arc::new(dataset),
            namespace: None,
        })
    }

    /// Open a single table `table_id` through `namespace`, pinned to `version` (`None` uses
    /// the version returned by `describe_table`, or the latest version when it returns none).
    ///
    /// Uses Lance's native namespace builder so expiring vended credentials refresh through
    /// `namespace` during scans and `managed_versioning = true` resolves manifests through the
    /// catalogue. Each open uses an isolated `namespace_id()` so distinct callers never share a
    /// cached `ObjectStore`, and retains the namespace reference so
    /// [`CypherEngine::checkout_latest`] re-describes the table.
    ///
    /// # Errors
    /// [`GraphError::ConfigError`] if the namespace denies access, fails to resolve the
    /// table, or the dataset can't be opened.
    pub async fn open_namespace_table(
        namespace: Arc<dyn lance_namespace::LanceNamespace>,
        table_id: Vec<String>,
        version: Option<u64>,
    ) -> Result<Self> {
        let (uri, storage_options, dataset) =
            crate::namespace::open_namespace_dataset(namespace.clone(), &table_id, version).await?;
        Ok(Self::Lance {
            uri,
            storage_options,
            dataset: Arc::new(dataset),
            namespace: Some(NamespaceTableRef {
                namespace,
                table_id,
            }),
        })
    }

    /// Open every node label and relationship table of `config` through an owned `namespace`,
    /// keyed by the name as written in the config.
    ///
    /// Unlike [`Self::open_namespace`], this retains `namespace` on every returned source so
    /// `managed_versioning = true`, expiring vended credentials, caller isolation and
    /// [`CypherEngine::checkout_latest`] work end to end.
    ///
    /// # Errors
    /// [`GraphError::ConfigError`] if the namespace denies access, can't resolve a table, or
    /// its dataset can't be opened.
    pub async fn open_namespace_arc(
        namespace: Arc<dyn lance_namespace::LanceNamespace>,
        config: &GraphConfig,
    ) -> Result<HashMap<String, Self>> {
        let names: HashSet<String> = config
            .iter_node_mappings()
            .map(|(_, mapping)| mapping.label.clone())
            .chain(
                config
                    .iter_relationship_mappings()
                    .map(|(_, mapping)| mapping.table_name().to_string()),
            )
            .collect();
        futures::future::try_join_all(names.into_iter().map(|name| {
            let namespace = namespace.clone();
            async move {
                let source =
                    Self::open_namespace_table(namespace, vec![name.clone()], None).await?;
                Ok((name, source))
            }
        }))
        .await
        .map(|sources| sources.into_iter().collect())
    }

    /// Open every node label and relationship table of `config` through a borrowed `namespace`,
    /// keyed by the name as written in the config, at the version and with the storage options
    /// `describe_table` returns (the latest version when it returns none).
    ///
    /// Because a borrowed reference cannot be retained for catalogue-managed versioning or
    /// credential renewal, this returns [`GraphError::ConfigError`] if a table uses
    /// `managed_versioning = true` or expiring vended credentials (`expires_at_millis`). Use
    /// [`Self::open_namespace_arc`] or [`Self::open_namespace_table`] for those namespaces.
    ///
    /// # Errors
    /// [`GraphError::ConfigError`] if the namespace can't resolve a table, requires retained
    /// namespace ownership, or its dataset can't be opened.
    pub async fn open_namespace(
        namespace: &dyn lance_namespace::LanceNamespace,
        config: &GraphConfig,
    ) -> Result<HashMap<String, Self>> {
        let names: HashSet<&str> = config
            .iter_node_mappings()
            .map(|(_, mapping)| mapping.label.as_str())
            .chain(
                config
                    .iter_relationship_mappings()
                    .map(|(_, mapping)| mapping.table_name()),
            )
            .collect();
        // Opened concurrently: each open is a few object-store round trips.
        futures::future::try_join_all(names.into_iter().map(|name| async move {
            let (uri, storage_options, dataset) =
                crate::namespace::open_borrowed_namespace_table(namespace, name).await?;
            let source = Self::Lance {
                uri,
                storage_options,
                dataset: Arc::new(dataset),
                namespace: None,
            };
            Ok((name.to_string(), source))
        }))
        .await
        .map(|sources| sources.into_iter().collect())
    }

    /// True when this source was opened through a retained Lance namespace client.
    pub(crate) fn is_namespace_backed(&self) -> bool {
        matches!(
            self,
            Self::Lance {
                namespace: Some(_),
                ..
            }
        )
    }

    /// A DataFusion table over this source. Lance is scanned lazily, with projection and
    /// filter pushdown; Arrow is sliced into one partition per core.
    pub fn table_provider(&self, name: &str) -> Result<Arc<dyn TableProvider>> {
        Ok(match self {
            // No _rowid/_rowaddr columns, so Lance and Arrow inputs expose the same schema.
            Self::Lance { dataset, .. } => {
                Arc::new(LanceTableProvider::new(dataset.clone(), false, false))
            }
            Self::Arrow(batch) => Arc::new(
                MemTable::try_new(batch.schema(), memtable_partitions(batch)).map_err(|e| {
                    exec_error(format!("Failed to create MemTable for {}: {}", name, e))
                })?,
            ),
            Self::ArrowBatches { schema, batches } => Arc::new(
                MemTable::try_new(
                    schema.clone(),
                    memtable_partitions_from_batches(schema, batches),
                )
                .map_err(|e| {
                    exec_error(format!("Failed to create MemTable for {}: {}", name, e))
                })?,
            ),
        })
    }

    /// Like [`Self::table_provider`], plus one `UInt64` column identifying each stored row,
    /// returned with its name. Built only on request.
    ///
    /// Lance: the physical `_rowaddr` (unique per live row, fixed for the pinned version).
    /// Arrow: the original row ordinal, assigned before `memtable_partitions` slices the
    /// batch, under a hidden name that no user column uses.
    pub(crate) fn occurrence_table_provider(
        &self,
        name: &str,
    ) -> Result<(Arc<dyn TableProvider>, String)> {
        match self {
            Self::Lance { dataset, .. } => Ok((
                Arc::new(LanceTableProvider::new(dataset.clone(), false, true)),
                "_rowaddr".to_string(),
            )),
            Self::Arrow(batch) => {
                occurrence_memtable(name, &batch.schema(), std::slice::from_ref(batch))
            }
            Self::ArrowBatches { schema, batches } => occurrence_memtable(name, schema, batches),
        }
    }

    /// Pinned Lance version, or `None` for Arrow input.
    pub fn lance_version(&self) -> Option<u64> {
        match self {
            Self::Lance { dataset, .. } => Some(dataset.manifest().version),
            Self::Arrow(_) | Self::ArrowBatches { .. } => None,
        }
    }

    /// True when both refer to the same immutable data (same pinned Lance handle or
    /// same Arrow batch), so anything derived from one is valid for the other.
    fn same_data(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Lance { dataset: a, .. }, Self::Lance { dataset: b, .. }) => Arc::ptr_eq(a, b),
            (Self::Arrow(a), Self::Arrow(b)) => same_batch_data(a, b),
            (
                Self::ArrowBatches {
                    batches: a_batches, ..
                },
                Self::ArrowBatches {
                    batches: b_batches, ..
                },
            ) => {
                a_batches.len() == b_batches.len()
                    && a_batches
                        .iter()
                        .zip(b_batches)
                        .all(|(a, b)| same_batch_data(a, b))
            }
            _ => false,
        }
    }

    /// Rows addressable by the edge rows of an adjacency built from this source.
    fn edge_rows(&self) -> Arc<EdgeRows> {
        Arc::new(match self {
            Self::Lance { dataset, .. } => EdgeRows::from_lance(dataset.clone()),
            Self::Arrow(batch) => EdgeRows::from_batch(batch.clone()),
            Self::ArrowBatches { schema, batches } => {
                EdgeRows::from_batches(schema.clone(), batches.clone())
            }
        })
    }

    /// `from` and `to` of every row, with row addresses for Lance; Arrow rows are
    /// numbered by position, so the batch is read as is, in order.
    async fn edge_stream(
        &self,
        from: &str,
        to: &str,
    ) -> Result<futures::stream::BoxStream<'static, Result<RecordBatch>>> {
        let scan_error =
            |e: lance::Error| exec_error(format!("Failed to scan edges for CSR: {}", e));
        Ok(match self {
            Self::Lance { dataset, .. } => {
                let mut scanner = dataset.scan();
                scanner.project(&[from, to]).map_err(scan_error)?;
                scanner.with_row_address();
                let stream = scanner.try_into_stream().await.map_err(scan_error)?;
                stream.map(move |b| b.map_err(scan_error)).boxed()
            }
            Self::Arrow(batch) => futures::stream::iter([Ok(batch.clone())]).boxed(),
            Self::ArrowBatches { batches, .. } => {
                futures::stream::iter(batches.clone().into_iter().map(Ok)).boxed()
            }
        })
    }

    /// The source's Arrow schema.
    pub(crate) fn schema(&self) -> SchemaRef {
        match self {
            Self::Lance { dataset, .. } => Arc::new(dataset.schema().into()),
            Self::Arrow(batch) => batch.schema(),
            Self::ArrowBatches { schema, .. } => schema.clone(),
        }
    }

    /// Batches holding only `columns` (matched case-insensitively), in that order.
    /// Lance is a projected scan; Arrow is the one batch, projected.
    pub(crate) async fn scan_columns(
        &self,
        columns: &[&str],
    ) -> Result<futures::stream::BoxStream<'static, Result<RecordBatch>>> {
        let schema = self.schema();
        let names = columns
            .iter()
            .map(|c| {
                schema
                    .fields()
                    .iter()
                    .find(|f| f.name().eq_ignore_ascii_case(c))
                    .map(|f| f.name().clone())
                    .ok_or_else(|| config_error(format!("Column '{c}' not found")))
            })
            .collect::<Result<Vec<_>>>()?;
        let project = move |batch: RecordBatch| -> Result<RecordBatch> {
            let indices = names
                .iter()
                .map(|n| batch.schema().index_of(n))
                .collect::<std::result::Result<Vec<_>, _>>()
                .and_then(|i| batch.project(&i))
                .map_err(|e| exec_error(format!("Failed to project columns: {e}")))?;
            Ok(indices)
        };
        Ok(match self {
            Self::Lance { dataset, .. } => {
                let scan_error = |e: lance::Error| exec_error(format!("Failed to scan: {}", e));
                let mut scanner = dataset.scan();
                let fields: Vec<&str> = columns.to_vec();
                scanner.project(&fields).map_err(scan_error)?;
                let stream = scanner.try_into_stream().await.map_err(scan_error)?;
                stream
                    .map(move |b| b.map_err(scan_error).and_then(&project))
                    .boxed()
            }
            Self::Arrow(batch) => futures::stream::iter([project(batch.clone())]).boxed(),
            Self::ArrowBatches { batches, .. } => {
                let projected: Vec<Result<RecordBatch>> =
                    batches.iter().cloned().map(&project).collect();
                futures::stream::iter(projected).boxed()
            }
        })
    }

    /// Row count: free for Arrow input, from Lance metadata otherwise.
    pub(crate) async fn num_rows(&self, name: &str) -> Result<usize> {
        Ok(match self {
            Self::Arrow(batch) => batch.num_rows(),
            Self::ArrowBatches { batches, .. } => batches.iter().map(RecordBatch::num_rows).sum(),
            Self::Lance { dataset, .. } => dataset
                .count_rows(None)
                .await
                .map_err(|e| exec_error(format!("Failed to count rows of {}: {}", name, e)))?,
        })
    }
}

/// CSR adjacency statistics for one relationship dataset; see [`CypherEngine::csr_stats`].
#[derive(Debug, Clone, PartialEq)]
pub struct CsrStats {
    /// Live indexed edges (null endpoints are skipped).
    pub edges: u64,
    /// Appended edges held outside the base CSR since its last full build.
    pub delta_edges: u64,
    /// Removed edges held outside the base CSR since its last full build.
    pub tombstones: u64,
    /// Live edges outside the base CSR: appended since its last full build and not
    /// since removed. Lance's `num_unindexed_rows`, counted in edges.
    pub unindexed_edges: u64,
    /// How the last build, `checkout_latest()` or `optimize_csr()` produced it: `build` (first), `rebuild`
    /// (full), `loaded` (from a stored file, with any changes since applied as a
    /// delta), `delta` (changes applied) or `reused` (no edge change).
    pub update: &'static str,
    /// Relationship dataset version it reflects (`None` for Arrow input).
    pub version: Option<u64>,
    /// Relationship dataset version of the last full build (`None` for Arrow input).
    pub base_version: Option<u64>,
    /// Wall time of that build or delta, both directions.
    pub build_ms: f64,
    /// Why the base CSR couldn't be stored (see [`PersistCsr::LoadAndStore`]), or `None`.
    /// It stays set while the engine keeps that base, through deltas and reuse.
    pub store_error: Option<String>,
}

/// What [`CypherEngine::optimize_datasets`] did to one Lance dataset.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct DatasetOptimizeStats {
    /// Small fragments compaction rewrote.
    pub fragments_removed: u64,
    /// Fragments compaction wrote in their place.
    pub fragments_added: u64,
    /// Old versions cleanup deleted.
    pub old_versions: u64,
    /// Bytes of files cleanup deleted.
    pub bytes_removed: u64,
}

/// Node id -> row index statistics for one node label; see [`CypherEngine::node_index_stats`].
#[derive(Debug, Clone, PartialEq)]
pub struct NodeIndexStats {
    /// Indexed node rows.
    pub rows: usize,
    /// Node dataset version it reflects (`None` for Arrow input).
    pub version: Option<u64>,
    /// Wall time of the build.
    pub build_ms: f64,
}

/// Everything a query needs, built once and shared read-only by concurrent queries.
///
/// `checkout_latest()` builds a complete replacement and swaps it in; queries already running
/// keep the `Arc` they started with, so they finish on their original snapshot.
struct EngineState {
    sources: HashMap<String, EngineSource>,
    /// Unoptimized plan templates for this snapshot; `checkout_latest()` starts an empty cache.
    plans: PlanCache<CypherQuery>,
    /// At most one physical plan per text and type signature, with its bound scalar values.
    physical_plans: PlanCache<(
        Arc<dyn datafusion::physical_plan::ExecutionPlan>,
        crate::path_value::EntityColumns,
        Arc<crate::query::PhysicalBindings>,
    )>,
    /// SQL plan templates for this snapshot, under the same rules.
    sql_plans: PlanCache<(datafusion::logical_expr::LogicalPlan, bool)>,
    catalog: Arc<dyn GraphSourceCatalog>,
    context: SessionContext,
    /// CSR adjacencies by relationship table name, as written in the config; empty unless the
    /// engine uses CSR.
    csr: HashMap<String, CsrEntry>,
    /// Node id -> row indexes by node label, for the fused target lookup; same lifecycle.
    node_index: HashMap<String, NodeIndexEntry>,
    /// Join-key distinct counts by dataset name, reported to DataFusion's join planner.
    key_stats: HashMap<String, KeyStatsEntry>,
}

/// Plan templates kept per snapshot.
const PLAN_CACHE_ENTRIES: usize = 128;

type ParameterTypes = Vec<(String, u8)>;
type PlanCacheEntry<T> = (String, ParameterTypes, T);

/// A small bounded LRU of unoptimized plan templates keyed by `(query_text, parameter_types)`.
/// Values are bound after lookup, before optimization.
/// The mutex only guards cache edits, so a poisoned guard is still safe to use.
struct PlanCache<T>(Mutex<VecDeque<PlanCacheEntry<T>>>);

impl<T> Default for PlanCache<T> {
    fn default() -> Self {
        Self(Mutex::new(VecDeque::new()))
    }
}

impl<T: Clone> PlanCache<T> {
    fn get(&self, text: &str, key: &[(String, u8)]) -> Option<T> {
        let mut plans = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        let index = plans
            .iter()
            .position(|(t, k, _)| t == text && k.as_slice() == key)?;
        let entry = plans.remove(index).expect("index from position");
        let value = entry.2.clone();
        plans.push_back(entry);
        Some(value)
    }

    fn insert(&self, text: &str, key: Vec<(String, u8)>, value: T) {
        let mut plans = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        plans.retain(|(t, k, _)| t != text || *k != key);
        if plans.len() == PLAN_CACHE_ENTRIES {
            plans.pop_front();
        }
        plans.push_back((text.to_string(), key, value));
    }
}

// Containers change expression shape; keep them on the uncached path.
fn parameter_types(parameters: &HashMap<String, JsonValue>) -> Option<Vec<(String, u8)>> {
    let mut types = parameters
        .iter()
        .map(|(name, value)| {
            let kind = match value {
                JsonValue::Null => 0,
                JsonValue::Bool(_) => 1,
                JsonValue::String(_) => 2,
                JsonValue::Number(value) if value.is_i64() => 3,
                JsonValue::Number(value) if value.is_f64() => 4,
                _ => return None,
            };
            Some((name.clone(), kind))
        })
        .collect::<Option<Vec<_>>>()?;
    types.sort_unstable();
    Some(types)
}

/// `text` configured for `state`: its graph, fan-out and, with `use_csr`, its CSR.
fn configured_query(
    config: &GraphConfig,
    use_csr: bool,
    state: &EngineState,
    text: &str,
) -> Result<CypherQuery> {
    let query = CypherQuery::new(text)?
        .with_config(config.clone())
        .with_fan_out(state.fan_out())
        .with_coverage(state.coverage())
        .with_node_rows(state.node_rows())
        .with_checked_sources();
    Ok(if use_csr {
        query.with_adjacency(state.adjacency_catalog())
    } else {
        query
    })
}

/// Relationship metadata and endpoint distinct counts used to compute source coverage.
#[derive(Clone)]
struct CoverageInputs {
    rel_type: String,
    source_label: Option<String>,
    distinct_src: Option<usize>,
    target_label: Option<String>,
    distinct_dst: Option<usize>,
}

/// Distinct counts for one dataset's node-id and edge-endpoint columns.
#[derive(Clone)]
struct KeyStatsEntry {
    /// Dataset the counts describe; reused while it is the same snapshot.
    source: EngineSource,
    /// Actual column name -> distinct non-null values.
    distinct: HashMap<String, usize>,
    /// For a relationship dataset: mean fan-out by direction (outgoing, incoming).
    fan_out: Option<(String, f64, f64)>,
    /// For a node dataset: total row count, used as the coverage denominator.
    node_rows: Option<usize>,
    /// For a relationship dataset: labels and distinct endpoint counts for coverage.
    coverage_inputs: Option<CoverageInputs>,
}

/// Id -> row index for one node table, plus the source it came from.
#[derive(Clone)]
struct NodeIndexEntry {
    source: EngineSource,
    rows: Arc<NodeRows>,
    build_ms: f64,
}

/// Both-direction adjacencies for one relationship dataset, plus the source they came from.
#[derive(Clone)]
struct CsrEntry {
    /// Dataset the adjacencies reflect; reused while it is the same snapshot.
    source: EngineSource,
    outgoing: Arc<Adjacency>,
    incoming: Arc<Adjacency>,
    /// Rows of `source`, for relationship columns the adjacencies don't hold.
    edges: Arc<EdgeRows>,
    /// Version of the snapshot the base was fully built from.
    base_version: Option<u64>,
    /// Wall time of the last build or delta application.
    build_ms: f64,
    /// How the last build, `checkout_latest()` or optimize produced this entry: build, rebuild, loaded, delta or reused.
    update: &'static str,
    /// Why the full build of the base couldn't be stored, if storing was on and failed.
    store_error: Option<String>,
}

/// Rebuild instead of applying a delta once pending changes (appended edges +
/// tombstones, accumulated since the last full build) would exceed this fraction
/// of the base. Lookups read the delta on every query, and a rebuild clears it.
///
/// This threshold also bounds the cost of `checkout_latest()`: each delta it applies
/// copies the whole accumulated delta (see the design note on
/// `crate::csr_expand::Adjacency`).
/// Raising it makes `checkout_latest()` slower as well as lookups.
// shortcut: fixed threshold, chosen from python/benchmarks/csr_delta_accumulated.py; tune per workload if deltas grow large.
const CSR_REBUILD_FRACTION: f64 = 0.25;

/// Upper bound for `target_partitions`: far above any core count, below values whose
/// per-partition setup would exhaust memory instead of returning an error.
pub const MAX_TARGET_PARTITIONS: usize = 1024;

/// Apply the edge changes between `old`'s snapshot and `source` as a delta.
///
/// `None` means rebuild: not both Lance snapshots, the diff is not meaningful
/// or failed (e.g. old files already cleaned up), or the delta would be too large.
async fn try_apply_csr_delta(
    old: &CsrEntry,
    source: &EngineSource,
    src: &str,
    dst: &str,
) -> Option<CsrEntry> {
    let (
        EngineSource::Lance {
            dataset: old_ds, ..
        },
        EngineSource::Lance {
            dataset: new_ds, ..
        },
    ) = (&old.source, source)
    else {
        return None;
    };
    let started = std::time::Instant::now();
    let Ok(Some(changes)) = edge_changes(old_ds, new_ds, src, dst).await else {
        return None;
    };
    let elapsed = || started.elapsed().as_secs_f64() * 1e3;
    if changes.is_empty() {
        return Some(CsrEntry {
            source: source.clone(),
            edges: source.edge_rows(),
            build_ms: elapsed(),
            update: "reused",
            ..old.clone()
        });
    }
    let (outgoing, incoming) = apply_csr_changes(&old.outgoing, &old.incoming, &changes)?;
    Some(CsrEntry {
        source: source.clone(),
        outgoing: Arc::new(outgoing),
        incoming: Arc::new(incoming),
        edges: source.edge_rows(),
        base_version: old.base_version,
        build_ms: elapsed(),
        update: "delta",
        store_error: old.store_error.clone(),
    })
}

/// `changes` applied to both directions, or `None` when the accumulated delta would
/// pass `CSR_REBUILD_FRACTION` of the base.
fn apply_csr_changes(
    outgoing: &Adjacency,
    incoming: &Adjacency,
    changes: &EdgeChanges,
) -> Option<(Adjacency, Adjacency)> {
    let too_large =
        |pending: u64| pending as f64 > CSR_REBUILD_FRACTION * outgoing.base_edges() as f64;
    if too_large(outgoing.delta_edges() + outgoing.tombstones() + changes.added.len() as u64) {
        return None;
    }
    // Removed rows are only counted by applying them; one direction is enough to decide.
    let new_outgoing = outgoing.with_changes(&changes.added, &changes.removed);
    if too_large(new_outgoing.delta_edges() + new_outgoing.tombstones()) {
        return None;
    }
    let flipped: Vec<_> = changes
        .added
        .iter()
        .map(|&(a, b, row)| (b, a, row))
        .collect();
    let new_incoming = incoming.with_changes(&flipped, &changes.removed);
    Some((new_outgoing, new_incoming))
}

/// The CSR stored for `source`, brought up to date with the changes since.
///
/// `None` when nothing usable is stored, the changes can't be computed, or they would
/// pass the rebuild threshold.
async fn load_stored_csr(source: &EngineSource, src: &str, dst: &str) -> Option<CsrEntry> {
    let EngineSource::Lance { dataset, .. } = source else {
        return None;
    };
    let started = std::time::Instant::now();
    let stored = csr_store::load(dataset, src, dst).await?;
    let changes = edge_changes_since(&stored.fragments, &stored.fields, dataset, src, dst)
        .await
        .ok()??;
    let (outgoing, incoming) = if changes.is_empty() {
        (stored.outgoing, stored.incoming)
    } else {
        apply_csr_changes(&stored.outgoing, &stored.incoming, &changes)?
    };
    Some(CsrEntry {
        source: source.clone(),
        outgoing: Arc::new(outgoing),
        incoming: Arc::new(incoming),
        edges: source.edge_rows(),
        base_version: Some(stored.version),
        build_ms: started.elapsed().as_secs_f64() * 1e3,
        update: "loaded",
        store_error: None,
    })
}

impl EngineState {
    /// Mean fan-out of every relationship type with key statistics, both directions.
    fn fan_out(&self) -> FanOut {
        self.key_stats
            .values()
            .filter_map(|entry| entry.fan_out.as_ref())
            .flat_map(|(rel_type, outgoing, incoming)| {
                [
                    ((rel_type.clone(), true), *outgoing),
                    ((rel_type.clone(), false), *incoming),
                ]
            })
            .collect()
    }

    /// Total row count per node label (lowercased), for cost-based ordering of unfiltered patterns.
    fn node_rows(&self) -> HashMap<String, usize> {
        self.key_stats
            .iter()
            .filter_map(|(name, entry)| entry.node_rows.map(|rows| (name.to_lowercase(), rows)))
            .collect()
    }

    /// Fraction of each endpoint label's nodes participating in a relationship type, both directions.
    fn coverage(&self) -> FanOut {
        let node_rows = self.node_rows();
        compute_coverage(
            &node_rows,
            self.key_stats
                .values()
                .filter_map(|entry| entry.coverage_inputs.as_ref()),
        )
    }

    fn adjacency_catalog(&self) -> AdjacencyCatalog {
        let mut catalog = AdjacencyCatalog::default();
        for (table, entry) in &self.csr {
            catalog.insert(table, true, entry.outgoing.clone());
            catalog.insert(table, false, entry.incoming.clone());
            catalog.insert_edges(table, entry.edges.clone());
        }
        for (label, entry) in &self.node_index {
            catalog.insert_nodes(label, entry.rows.clone());
        }
        catalog
    }
}

fn exec_error(message: String) -> GraphError {
    GraphError::ExecutionError {
        message,
        location: snafu::Location::new(file!(), line!(), column!()),
    }
}

/// Plan `sql` in `ctx` after rewriting its `GRAPH_TABLE` clauses; DDL, DML and statements
/// such as `SET` are rejected.
async fn plan_read_only_sql(
    ctx: &SessionContext,
    sql: &str,
) -> Result<datafusion::logical_expr::LogicalPlan> {
    let sql = crate::graph_table::rewrite_graph_table(sql)?;
    let plan = ctx
        .state()
        .create_logical_plan(&sql)
        .await
        .map_err(|e| plan_error(format!("SQL planning error: {e}")))?;
    crate::sql_query::read_only_options()
        .verify_plan(&plan)
        .map_err(|e| plan_error(e.to_string()))?;
    lowercase_placeholders(plan)
}

/// `$minAge` becomes `$minage`: parameter names are case-insensitive, as in Cypher, and the
/// engine lowercases the names it binds.
fn lowercase_placeholders(
    plan: datafusion::logical_expr::LogicalPlan,
) -> Result<datafusion::logical_expr::LogicalPlan> {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    use datafusion::logical_expr::{expr::Placeholder, Expr};

    plan.transform_up_with_subqueries(|node| {
        node.map_expressions(|expr| {
            expr.transform_up(|expr| match expr {
                Expr::Placeholder(Placeholder { id, field })
                    if id.chars().any(char::is_uppercase) =>
                {
                    Ok(Transformed::yes(Expr::Placeholder(Placeholder {
                        id: id.to_lowercase(),
                        field,
                    })))
                }
                expr => Ok(Transformed::no(expr)),
            })
        })
    })
    .map(|transformed| transformed.data)
    .map_err(|e| plan_error(format!("SQL planning error: {e}")))
}

fn plan_error(message: String) -> GraphError {
    GraphError::PlanError {
        message,
        location: snafu::Location::new(file!(), line!(), column!()),
    }
}

fn config_error(message: String) -> GraphError {
    GraphError::ConfigError {
        message,
        location: snafu::Location::new(file!(), line!(), column!()),
    }
}

/// Open the Lance dataset at `uri`, pinned to `version`, or at its latest version when
/// `version` is `None`. Storage options go to the object store, as in Lance itself.
pub async fn open_lance_dataset(
    uri: &str,
    version: Option<u64>,
    storage_options: &HashMap<String, String>,
) -> Result<Dataset> {
    let mut builder = DatasetBuilder::from_uri(uri).with_storage_options(storage_options.clone());
    if let Some(version) = version {
        builder = builder.with_version(version);
    }
    let safe_uri = crate::namespace::redact_uri(uri);
    builder.load().await.map_err(|e| {
        exec_error(format!(
            "Failed to open Lance dataset {safe_uri}: {}",
            crate::namespace::redact_error_message(&e.to_string())
        ))
    })
}

/// Same location, version, commit identity and fragments means the same snapshot.
///
/// Checking location, commit timestamp, transaction file, manifest path and fragment layout
/// distinguishes a moved location with the same version or a table deleted and recreated at
/// the same location (which restarts version numbering at 1).
fn same_lance_snapshot(a: &Dataset, b: &Dataset) -> bool {
    let ma = a.manifest();
    let mb = b.manifest();
    a.uri() == b.uri()
        && ma.version == mb.version
        && ma.timestamp_nanos == mb.timestamp_nanos
        && ma.branch == mb.branch
        && ma.transaction_file == mb.transaction_file
        && a.manifest_location().path == b.manifest_location().path
        && ma.fragments.len() == mb.fragments.len()
        && ma
            .fragments
            .iter()
            .zip(mb.fragments.iter())
            .all(|(fa, fb)| {
                fa.id == fb.id
                    && fa.files.len() == fb.files.len()
                    && fa
                        .files
                        .iter()
                        .zip(fb.files.iter())
                        .all(|(da, db)| da.path == db.path)
            })
}

/// Check that every configured id/endpoint column exists in its dataset, and that the
/// datasets of one relationship type have the same property columns.
///
/// Labels and columns compare case-insensitively, matching the planner. Mappings
/// without a dataset are left for query time, as before, so unused labels stay legal.
fn validate_sources(config: &GraphConfig, schemas: &HashMap<String, SchemaRef>) -> Result<()> {
    let schema_for = |label: &str| {
        schemas
            .iter()
            .find(|(name, _)| name.eq_ignore_case(label))
            .map(|(_, schema)| schema)
    };
    let check = |label: &str, column: &str| -> Result<()> {
        if let Some(schema) = schema_for(label) {
            if !schema
                .fields()
                .iter()
                .any(|f| f.name().eq_ignore_ascii_case(column))
            {
                return Err(config_error(format!(
                    "Dataset for '{}' has no column '{}' required by the graph configuration",
                    label, column
                )));
            }
        }
        Ok(())
    };
    for (_, mapping) in config.iter_node_mappings() {
        check(&mapping.label, &mapping.id_field)?;
    }
    for (_, mapping) in config.iter_relationship_mappings() {
        check(mapping.table_name(), &mapping.source_id_field)?;
        check(mapping.table_name(), &mapping.target_id_field)?;
    }
    check_pair_properties(config, |table| schema_for(table).cloned())
}

/// Check that the datasets of each relationship type with several pairs have the same
/// property columns. Datasets `schema_for` has no schema for are not checked. Costs
/// nothing when no type has several pairs.
fn check_pair_properties(
    config: &GraphConfig,
    schema_for: impl Fn(&str) -> Option<SchemaRef>,
) -> Result<()> {
    if !config.has_multi_pair_relationships() {
        return Ok(());
    }
    for rel_type in config.iter_relationship_types() {
        let mappings = config.relationship_mappings_for_type(rel_type);
        if mappings.len() < 2 {
            continue;
        }
        let mut first: Option<(&RelationshipMapping, SchemaRef)> = None;
        for mapping in mappings {
            let Some(schema) = schema_for(mapping.table_name()) else {
                continue;
            };
            match &first {
                None => first = Some((mapping, schema)),
                Some((other, other_schema)) => {
                    check_same_properties((*other, other_schema), (mapping, &schema))?
                }
            }
        }
    }
    Ok(())
}

/// [`check_pair_properties`] for a query that runs without an engine. A dataset the catalog
/// has no source for, or gives no columns for, is not checked: its schema is unknown.
pub(crate) fn check_catalog_pair_properties(
    config: &GraphConfig,
    catalog: &dyn GraphSourceCatalog,
) -> Result<()> {
    check_pair_properties(config, |table| {
        let schema = catalog.relationship_source(table)?.schema();
        (!schema.fields().is_empty()).then_some(schema)
    })
}

/// Check that two datasets of one relationship type have the same property columns: every
/// column but each one's own endpoints, in any order, with the same names
/// (case-insensitive) and Arrow types. Nullability may differ.
fn check_same_properties(
    (a, a_schema): (&RelationshipMapping, &SchemaRef),
    (b, b_schema): (&RelationshipMapping, &SchemaRef),
) -> Result<()> {
    let properties = |mapping: &RelationshipMapping, schema: &SchemaRef| {
        let mut columns: Vec<_> = schema
            .fields()
            .iter()
            .filter(|f| {
                !f.name().eq_ignore_case(&mapping.source_id_field)
                    && !f.name().eq_ignore_case(&mapping.target_id_field)
            })
            // Unicode lowercase, as plans name columns; see `qualify_column`.
            .map(|f| (f.name().to_lowercase(), f.data_type().clone()))
            .collect();
        columns.sort_by(|x, y| x.0.cmp(&y.0));
        columns
    };
    let (left, right) = (properties(a, a_schema), properties(b, b_schema));
    let same = left.len() == right.len()
        && left
            .iter()
            .zip(&right)
            .all(|(x, y)| x.0 == y.0 && x.1.equals_datatype(&y.1));
    if same {
        return Ok(());
    }
    let describe = |columns: &[(String, arrow_schema::DataType)]| {
        let columns: Vec<_> = columns.iter().map(|(n, t)| format!("{n}: {t}")).collect();
        columns.join(", ")
    };
    Err(config_error(format!(
        "All datasets of relationship type '{}' must have the same property columns, but '{}' \
         has [{}] and '{}' has [{}]",
        a.relationship_type,
        a.table_name(),
        describe(&left),
        b.table_name(),
        describe(&right),
    )))
}

async fn reopen_latest_lance(
    uri: &mut String,
    storage_options: &mut HashMap<String, String>,
    namespace: Option<&NamespaceTableRef>,
) -> Result<Dataset> {
    if let Some(ns_ref) = namespace {
        let (new_uri, new_options, dataset) = crate::namespace::open_namespace_dataset(
            ns_ref.namespace.clone(),
            &ns_ref.table_id,
            None,
        )
        .await?;
        *uri = new_uri;
        *storage_options = new_options;
        Ok(dataset)
    } else {
        open_lance_dataset(uri, None, storage_options).await
    }
}

/// Build a DataFusion [`SessionContext`] configured with the CSR query planner,
/// logical optimizer rules (`PushCsrTargetFilters`, `PruneCsrTargetColumns`,
/// `ScanFilteredEdges`), physical optimizer rules (`CrossJoinBuildRows`,
/// `SpreadExpandInput`), and Lance's `contains_tokens` scalar UDF.
pub(crate) fn build_session_context(target_partitions: Option<usize>) -> SessionContext {
    let mut session_config = SessionConfig::new();
    if let Some(partitions) = target_partitions {
        session_config = session_config.with_target_partitions(partitions);
    }
    // The CSR planner only changes plans that contain CSR nodes, so install it always.
    let ctx = SessionContext::new_with_state(crate::spread_expand_input::install(
        crate::cross_join_order::install(
            SessionStateBuilder::new()
                .with_default_features()
                .with_config(session_config)
                .with_query_planner(Arc::new(CsrQueryPlanner))
                // Move target-only filters into CSR nodes first, so pruning can then drop
                // the filter columns from the take.
                .with_optimizer_rule(Arc::new(PushCsrTargetFilters))
                .with_optimizer_rule(Arc::new(PruneCsrTargetColumns))
                .with_optimizer_rule(Arc::new(ScanFilteredEdges))
                .build(),
        ),
    ));
    ctx.register_udf(lance_datafusion::udf::CONTAINS_TOKENS_UDF.clone());
    ctx
}

/// Validate sources and register them in a fresh catalog and session context.
/// `rebuild_deltas` rebuilds every CSR of `previous` that carries a delta.
async fn build_engine_state(
    config: &GraphConfig,
    sources: HashMap<String, EngineSource>,
    options: &EngineOptions,
    previous: Option<&EngineState>,
    rebuild_deltas: bool,
) -> Result<EngineState> {
    let ctx = build_session_context(options.target_partitions);
    let mut schemas = HashMap::new();
    let mut providers: HashMap<String, Arc<dyn TableProvider>> = HashMap::new();

    for (name, source) in &sources {
        let provider = source.table_provider(name)?;
        schemas.insert(name.clone(), provider.schema());
        // Registered unwrapped first: the CSR and key-statistics builds below scan it.
        ctx.register_table(
            config.dataset_reference(&name.to_lowercase()),
            provider.clone(),
        )
        .map_err(|e| exec_error(format!("Failed to register table {}: {}", name, e)))?;
        providers.insert(name.clone(), provider);
    }

    validate_sources(config, &schemas)?;
    let (csr, node_index) = if options.use_csr {
        if options.persist_csr == PersistCsr::Off {
            // Without stored CSRs decoding on the blocking pool, running sequentially
            // avoids overlapping node-index and CSR transient build buffers.
            let node_index = build_node_index(config, &sources, previous).await?;
            let csr = build_csr_entries(
                config,
                &sources,
                &schemas,
                previous,
                rebuild_deltas,
                options.persist_csr,
            )
            .await?;
            (csr, node_index)
        } else {
            // Node indexes scan while stored CSRs decode on the blocking pool.
            futures::try_join!(
                build_csr_entries(
                    config,
                    &sources,
                    &schemas,
                    previous,
                    rebuild_deltas,
                    options.persist_csr,
                ),
                build_node_index(config, &sources, previous),
            )?
        }
    } else {
        (HashMap::new(), HashMap::new())
    };
    let key_stats = build_key_statistics(config, &sources, &schemas, &ctx, &csr, previous).await?;

    let mut catalog = InMemoryCatalog::new();
    for (name, provider) in providers {
        let engine_source = config
            .relationship_mapping_of_table(&name)
            .and_then(|_| sources.get(&name))
            .cloned();
        // Re-register with join-key statistics, so plans see them; see `key_statistics`.
        let provider: Arc<dyn TableProvider> = match key_stats.get(&name) {
            Some(entry) => Arc::new(KeyStatisticsProvider::new(provider, entry.distinct.clone())),
            None => provider,
        };
        let table = config.dataset_reference(&name.to_lowercase());
        ctx.deregister_table(table.clone())
            .and_then(|_| ctx.register_table(table, provider.clone()))
            .map_err(|e| exec_error(format!("Failed to register table {}: {}", name, e)))?;

        // Every dataset is registered as both a node and a relationship source; the
        // GraphConfig and query pattern decide which interpretation the planner uses.
        let table_source = Arc::new(DefaultTableSource::new(provider));
        catalog = catalog
            .with_node_source(&name, table_source.clone())
            .with_relationship_source(&name, table_source);
        if let Some(source) = engine_source {
            catalog = catalog.with_relationship_engine_source(
                &name,
                source,
                key_stats.get(&name).map(|entry| entry.distinct.clone()),
            );
        }
    }
    Ok(EngineState {
        sources,
        plans: PlanCache::default(),
        physical_plans: PlanCache::default(),
        sql_plans: PlanCache::default(),
        catalog: Arc::new(catalog),
        context: ctx,
        csr,
        node_index,
        key_stats,
    })
}

/// Build (or reuse) an id -> row index for every node label with unique integer ids.
///
/// Reused while the node dataset is the same snapshot; edge changes never touch it.
/// Labels whose ids are not integers or not unique get no entry, so their targets
/// keep the hash join.
async fn build_node_index(
    config: &GraphConfig,
    sources: &HashMap<String, EngineSource>,
    previous: Option<&EngineState>,
) -> Result<HashMap<String, NodeIndexEntry>> {
    let mut entries = HashMap::new();
    let mut pairs = Vec::new();
    for (_, mapping) in config.iter_node_mappings() {
        let label = &mapping.label;
        let Some(source) = sources
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(label))
            .map(|(_, source)| source)
        else {
            continue;
        };
        if let Some(old) = previous.and_then(|p| p.node_index.get(label)) {
            if old.source.same_data(source) {
                entries.insert(label.clone(), old.clone());
                continue;
            }
        }
        let started = std::time::Instant::now();
        let rows = match source {
            EngineSource::Lance { dataset, .. } => {
                NodeRows::from_lance_with_scratch(dataset.clone(), &mapping.id_field, &mut pairs)
                    .await?
            }
            EngineSource::Arrow(batch) => NodeRows::from_batch(batch.clone(), &mapping.id_field)?,
            EngineSource::ArrowBatches { schema, batches } => {
                NodeRows::from_batches(schema.clone(), batches.clone(), &mapping.id_field)?
            }
        };
        if let Some(rows) = rows {
            entries.insert(
                label.clone(),
                NodeIndexEntry {
                    source: source.clone(),
                    rows: Arc::new(rows),
                    build_ms: started.elapsed().as_secs_f64() * 1e3,
                },
            );
        }
    }
    Ok(entries)
}

/// Rows per in-memory batch, DataFusion's default `batch_size`.
const MEMTABLE_BATCH_ROWS: usize = 8192;

/// Split one in-memory table into zero-copy slices spread over one partition per core.
///
/// A `MemTable` holding a single large batch is one partition with one batch, and
/// `RoundRobinBatch` repartitioning moves whole batches, so every operator that does
/// not hash-repartition (such as `CsrExpandExec`) would run on one thread over all of
/// it. Slicing shares the input's buffers; nothing is copied.
fn same_batch_data(a: &RecordBatch, b: &RecordBatch) -> bool {
    a.num_columns() == b.num_columns()
        && a.columns()
            .iter()
            .zip(b.columns())
            .all(|(x, y)| x.to_data().ptr_eq(&y.to_data()))
}

fn occurrence_memtable(
    name: &str,
    schema: &SchemaRef,
    batches: &[RecordBatch],
) -> Result<(Arc<dyn TableProvider>, String)> {
    let mut column = "__lance_csr_edge_ordinal".to_string();
    while schema
        .fields()
        .iter()
        .any(|f| f.name().eq_ignore_ascii_case(&column))
    {
        column.push('_');
    }
    let mut fields: Vec<arrow_schema::FieldRef> = schema.fields().iter().cloned().collect();
    fields.push(Arc::new(arrow_schema::Field::new(
        &column,
        arrow_schema::DataType::UInt64,
        false,
    )));
    let out_schema = Arc::new(arrow_schema::Schema::new_with_metadata(
        fields,
        schema.metadata().clone(),
    ));
    let mut numbered = Vec::with_capacity(batches.len());
    let mut offset = 0u64;
    for batch in batches {
        let len = batch.num_rows() as u64;
        let mut columns = batch.columns().to_vec();
        columns.push(Arc::new(arrow_array::UInt64Array::from_iter_values(
            offset..offset + len,
        )));
        numbered.push(
            RecordBatch::try_new(out_schema.clone(), columns)
                .map_err(|e| exec_error(format!("Failed to number edges of {}: {}", name, e)))?,
        );
        offset += len;
    }
    let table = MemTable::try_new(
        out_schema.clone(),
        memtable_partitions_from_batches(&out_schema, &numbered),
    )
    .map_err(|e| exec_error(format!("Failed to create MemTable for {}: {}", name, e)))?;
    Ok((Arc::new(table), column))
}

fn memtable_partitions(batch: &RecordBatch) -> Vec<Vec<RecordBatch>> {
    memtable_partitions_from_batches(&batch.schema(), std::slice::from_ref(batch))
}

fn memtable_partitions_from_batches(
    schema: &SchemaRef,
    batches: &[RecordBatch],
) -> Vec<Vec<RecordBatch>> {
    let partitions = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    let mut out = vec![Vec::new(); partitions];
    let mut chunk_idx = 0usize;
    for batch in batches {
        let rows = batch.num_rows();
        if rows == 0 {
            continue;
        }
        for offset in (0..rows).step_by(MEMTABLE_BATCH_ROWS) {
            let len = MEMTABLE_BATCH_ROWS.min(rows - offset);
            out[chunk_idx % partitions].push(batch.slice(offset, len));
            chunk_idx += 1;
        }
    }
    if chunk_idx == 0 {
        return vec![vec![RecordBatch::new_empty(schema.clone())]];
    }
    out.retain(|p| !p.is_empty());
    out
}

/// Distinct counts for every dataset's node-id and edge-endpoint columns.
///
/// DataFusion 54 sizes hash joins from these (see `crate::key_statistics`).
/// Node ids count as unique (the row count). Edge endpoints use the CSR's distinct
/// source and target counts when the CSR is built, and otherwise one scan of the two
/// endpoint columns; only integer endpoints are counted. Reused while a dataset is
/// the same snapshot, so an unchanged `checkout_latest()` costs nothing.
// shortcut: the fallback scan reads every edge endpoint at construction and on each `checkout_latest()` that finds changes (about one CSR build's scan); switch to an approximate counter (HyperLogLog) or Lance column statistics if that shows up in startup time.
async fn build_key_statistics(
    config: &GraphConfig,
    sources: &HashMap<String, EngineSource>,
    schemas: &HashMap<String, SchemaRef>,
    ctx: &SessionContext,
    csr: &HashMap<String, CsrEntry>,
    previous: Option<&EngineState>,
) -> Result<HashMap<String, KeyStatsEntry>> {
    let mut entries = HashMap::new();
    for (name, source) in sources {
        if let Some(old) = previous.and_then(|p| p.key_stats.get(name)) {
            if old.source.same_data(source) {
                entries.insert(name.clone(), old.clone());
                continue;
            }
        }
        let column = |wanted: &str| {
            schemas[name]
                .fields()
                .iter()
                .find(|f| f.name().eq_ignore_ascii_case(wanted))
                .cloned()
        };
        let mut distinct = HashMap::new();
        let mut to_count = Vec::new();
        let mut node_rows = None;
        // Relationship type, endpoint columns, and endpoint labels for fan-out and coverage.
        let mut endpoints = None;
        for (_, mapping) in config.iter_node_mappings() {
            if !mapping.label.eq_ignore_ascii_case(name) {
                continue;
            }
            if let Some(id) = column(&mapping.id_field) {
                let rows = source.num_rows(name).await?;
                distinct.insert(id.name().clone(), rows);
                node_rows = Some(rows);
            }
        }
        for (_, mapping) in config.iter_relationship_mappings() {
            if !mapping.table_name().eq_ignore_case(name) {
                continue;
            }
            let (Some(src), Some(dst)) = (
                column(&mapping.source_id_field),
                column(&mapping.target_id_field),
            ) else {
                continue;
            };
            endpoints = Some((
                config.relationship_plan_type(mapping).to_lowercase(),
                src.name().clone(),
                dst.name().clone(),
                mapping.source_label.clone(),
                mapping.target_label.clone(),
            ));
            match csr.get(mapping.table_name()) {
                // Built from this same snapshot in this `checkout_latest()`, so its counts are current.
                Some(entry) => {
                    distinct.insert(src.name().clone(), entry.outgoing.num_sources());
                    distinct.insert(dst.name().clone(), entry.incoming.num_sources());
                }
                // Namespace-backed lazy sources skip the full endpoint scan when CSR is off so
                // engine construction reads zero data rows; local URI and Arrow keep exact stats.
                None if !source.is_namespace_backed() => to_count.extend(
                    [src, dst]
                        .into_iter()
                        .filter(|f| is_supported_id_type(f.data_type()))
                        .map(|f| f.name().clone()),
                ),
                None => {}
            }
        }
        to_count.retain(|c| !distinct.contains_key(c));
        if !to_count.is_empty() {
            let table = config.dataset_reference(&name.to_lowercase());
            let counts = async {
                let df = ctx.table(table).await?;
                let names: Vec<&str> = to_count.iter().map(String::as_str).collect();
                let mut stream = df.select_columns(&names)?.execute_stream().await?;
                let mut seen: Vec<HashSet<i64>> = vec![Default::default(); names.len()];
                while let Some(batch) = stream.next().await {
                    let batch = batch?;
                    for (i, values) in seen.iter_mut().enumerate() {
                        let column =
                            arrow::compute::cast(batch.column(i), &arrow_schema::DataType::Int64)?;
                        let column = column
                            .as_any()
                            .downcast_ref::<arrow_array::Int64Array>()
                            .expect("cast to Int64");
                        values.extend(column.iter().flatten());
                    }
                }
                Ok::<_, datafusion::error::DataFusionError>(
                    seen.into_iter().map(|s| s.len()).collect::<Vec<_>>(),
                )
            }
            .await
            .map_err(|e| exec_error(format!("Failed to count join keys of {}: {}", name, e)))?;
            distinct.extend(to_count.into_iter().zip(counts));
        }
        let (fan_out, coverage_inputs) = match endpoints {
            Some((rel_type, src, dst, source_label, target_label)) => {
                let fan_out = if distinct.contains_key(&src) {
                    let edges = source.num_rows(name).await? as f64;
                    let per = |c: &str| edges / distinct.get(c).copied().unwrap_or(1).max(1) as f64;
                    Some((rel_type.clone(), per(&src), per(&dst)))
                } else {
                    None
                };
                let distinct_src = distinct.get(&src).copied();
                let distinct_dst = distinct.get(&dst).copied();
                let coverage_inputs =
                    (distinct_src.is_some() || distinct_dst.is_some()).then_some(CoverageInputs {
                        rel_type,
                        source_label,
                        distinct_src,
                        target_label,
                        distinct_dst,
                    });
                (fan_out, coverage_inputs)
            }
            None => (None, None),
        };
        if !distinct.is_empty() {
            entries.insert(
                name.clone(),
                KeyStatsEntry {
                    source: source.clone(),
                    distinct,
                    fan_out,
                    node_rows,
                    coverage_inputs,
                },
            );
        }
    }
    Ok(entries)
}

/// Compute per-`(rel_type, outgoing)` endpoint coverage clamped to `[0.0, 1.0]`.
///
/// Unlabeled mappings, missing node counts, and zero-row endpoint labels are omitted
/// so callers default them to `1.0`.
fn compute_coverage<'a>(
    node_rows: &HashMap<String, usize>,
    inputs: impl Iterator<Item = &'a CoverageInputs>,
) -> FanOut {
    inputs
        .flat_map(|item| {
            let ratio = |distinct: Option<usize>, label: Option<&String>| {
                let distinct = distinct?;
                let rows = *node_rows.get(&label?.to_lowercase())?;
                if rows == 0 {
                    return None;
                }
                Some((distinct as f64 / rows as f64).clamp(0.0, 1.0))
            };
            [
                ratio(item.distinct_src, item.source_label.as_ref())
                    .map(|c| ((item.rel_type.clone(), true), c)),
                ratio(item.distinct_dst, item.target_label.as_ref())
                    .map(|c| ((item.rel_type.clone(), false), c)),
            ]
            .into_iter()
            .flatten()
        })
        .collect()
}

/// Most stored CSRs decoding at once; below this, one per core.
///
/// Why a cap: the decoded CSRs are kept either way, but each load in flight also holds its
/// compressed file and decode buffers until it finishes. Uncapped, peak memory would grow with the
/// core count, so a many-core machine loading a large graph with little memory to spare could run
/// out where a smaller one would not.
///
/// Why 10: on GDC SF1 (23 types, Apple M5 with 10 cores), 10 at once cut the start that loads
/// every stored CSR from 0.46 s to 0.11 s for about 0.15 GiB more peak memory, with the 10 largest
/// files holding most of the 134 MiB stored. Higher caps were not measured. With the cap, the extra
/// memory stays within about 10 times the largest file plus its decode buffers.
const MAX_CONCURRENT_CSR_LOADS: usize = 10;

/// Build (or reuse) CSR adjacencies for every relationship type with integer endpoints.
///
/// An entry from `previous` is reused when its relationship dataset is the same
/// snapshot; node-table changes never invalidate it, since the CSR stores raw
/// target ids. Relationship types with non-integer endpoints get no entry and
/// queries over them use the join path.
///
/// Unless `persist` is [`PersistCsr::Off`], a Lance relationship dataset's stored CSR is
/// loaded instead of the first build when it can be brought up to date. With
/// [`PersistCsr::LoadAndStore`], every full build is stored too.
/// Later rebuilds don't look for a file: the stored base is the one the engine already
/// had, whose delta just grew too large.
async fn build_csr_entries(
    config: &GraphConfig,
    sources: &HashMap<String, EngineSource>,
    schemas: &HashMap<String, SchemaRef>,
    previous: Option<&EngineState>,
    rebuild_deltas: bool,
    persist: PersistCsr,
) -> Result<HashMap<String, CsrEntry>> {
    // Types run concurrently so stored loads, which decode on the blocking pool, overlap.
    // Deltas and builds run on this task, where overlapping gains nothing and would blur
    // each one's `build_ms`, so they take turns and reuse one scratch workspace.
    let one_at_a_time = futures::lock::Mutex::new(AdjacencyScratch::default());
    let one_at_a_time = &one_at_a_time;
    // Collected first: a lazy `map` closure over borrows makes `checkout_latest()` lose `Send`.
    let entries: Vec<_> = config
        .iter_relationship_mappings()
        .map(|(_, mapping)| async move {
            let table = mapping.table_name();
            let Some((name, source)) = sources.iter().find(|(name, _)| name.eq_ignore_case(table))
            else {
                return Ok(None);
            };
            if let Some(old) = previous.and_then(|p| p.csr.get(table)) {
                let delta = old.outgoing.delta_edges() + old.outgoing.tombstones() > 0;
                if old.source.same_data(source) && !(rebuild_deltas && delta) {
                    return Ok(Some((table.to_string(), old.clone())));
                }
            }
            let field = |column: &str| {
                schemas[name]
                    .fields()
                    .iter()
                    .find(|f| f.name().eq_ignore_ascii_case(column))
                    .cloned()
            };
            let (Some(src), Some(dst)) = (
                field(&mapping.source_id_field),
                field(&mapping.target_id_field),
            ) else {
                return Ok(None);
            };
            if !is_supported_id_type(src.data_type()) || !is_supported_id_type(dst.data_type()) {
                return Ok(None);
            }

            let previous_entry = previous.and_then(|p| p.csr.get(table));
            if persist != PersistCsr::Off && previous_entry.is_none() {
                if let Some(entry) = load_stored_csr(source, src.name(), dst.name()).await {
                    return Ok(Some((table.to_string(), entry)));
                }
            }

            let mut scratch = one_at_a_time.lock().await;
            if let Some(old) = previous_entry.filter(|_| !rebuild_deltas) {
                if let Some(entry) = try_apply_csr_delta(old, source, src.name(), dst.name()).await
                {
                    return Ok(Some((table.to_string(), entry)));
                }
            }

            // The one full build: the first, a `checkout_latest()` whose delta would pass the threshold,
            // and optimize_csr() (`rebuild_deltas`) all end here.
            let started = std::time::Instant::now();
            // Single projected scan of the endpoint columns for both directions.
            let stream = source.edge_stream(src.name(), dst.name()).await?;
            let address_column = match source {
                EngineSource::Lance { .. } => Some("_rowaddr"),
                EngineSource::Arrow(_) | EngineSource::ArrowBatches { .. } => None,
            };
            let expected_edges = source.num_rows(name).await.ok();
            let (outgoing, incoming) = Adjacency::build_pair_with_scratch(
                stream,
                src.name(),
                dst.name(),
                address_column,
                expected_edges,
                &mut scratch,
            )
            .await?;
            let build_ms = started.elapsed().as_secs_f64() * 1e3;
            let mut store_error = None;
            if let (PersistCsr::LoadAndStore, EngineSource::Lance { dataset, .. }) =
                (persist, source)
            {
                // A failed write (read-only dataset or credentials) only costs the next start a build.
                if let Err(e) =
                    csr_store::save(dataset, src.name(), dst.name(), &outgoing, &incoming).await
                {
                    log::warn!("Could not store the CSR of {table}: {e}");
                    store_error = Some(e.to_string());
                }
            }
            Ok::<_, GraphError>(Some((
                table.to_string(),
                CsrEntry {
                    source: source.clone(),
                    outgoing: Arc::new(outgoing),
                    incoming: Arc::new(incoming),
                    edges: source.edge_rows(),
                    base_version: source.lance_version(),
                    build_ms,
                    update: if previous_entry.is_some() {
                        "rebuild"
                    } else {
                        "build"
                    },
                    store_error,
                },
            )))
        })
        .collect();
    let parallelism =
        std::thread::available_parallelism().map_or(1, |n| n.get().min(MAX_CONCURRENT_CSR_LOADS));
    let entries: Vec<_> = futures::stream::iter(entries)
        .buffer_unordered(parallelism)
        .try_collect()
        .await?;
    Ok(entries.into_iter().flatten().collect())
}

/// How an engine over Lance datasets uses CSR files stored at
/// `_lance_csr/<version>.arrow` inside each relationship dataset. Ignored without
/// `use_csr` and for Arrow input.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PersistCsr {
    /// Build every CSR in memory; never read or write stored files.
    #[default]
    Off,
    /// Load a stored CSR when one can be brought up to date, and otherwise build in
    /// memory. Never writes to the dataset, and [`CypherEngine::delete_stored_csr`] refuses.
    Load,
    /// Load as [`Load`](Self::Load) does, and store every full build, including those
    /// from `checkout_latest()` and `optimize_csr()`. A failed write doesn't fail the
    /// engine: it is logged and reported in [`CsrStats::store_error`].
    LoadAndStore,
}

/// Options for [`CypherEngine::with_options`].
#[derive(Debug, Clone, Default, PartialEq)]
pub struct EngineOptions {
    /// Build CSR adjacencies and node indexes; see [`CypherEngine::new`].
    pub use_csr: bool,
    /// DataFusion `target_partitions`; see [`CypherEngine::with_target_partitions`].
    pub target_partitions: Option<usize>,
    /// Whether to load stored CSR files instead of building, and whether to store full
    /// builds; see [`PersistCsr`]. Changes since a stored version apply as a delta, under
    /// the same 25% threshold as `checkout_latest()`.
    pub persist_csr: PersistCsr,
}

/// Cypher query engine with a cached catalog for efficient multi-query execution.
///
/// The engine registers each dataset once and reuses the catalog and DataFusion
/// context across queries.
///
/// Lance datasets are read lazily from storage, pinned to the version they were
/// opened at: writes made later (by this or another process) are not visible until
/// [`checkout_latest`](Self::checkout_latest). Each dataset is pinned separately; versions across
/// tables are not a transactional multi-table snapshot. Arrow batches are held in
/// memory and never change; build a new engine to replace them.
///
/// Building the CSR (`use_csr`) is CPU-bound work inside an async function: in an
/// application with its own async runtime, construct the engine and call `checkout_latest()` on a
/// blocking thread (for example `tokio::task::spawn_blocking` plus `block_on`).
pub struct CypherEngine {
    config: GraphConfig,
    state: RwLock<Arc<EngineState>>,
    options: EngineOptions,
    /// Held for a whole update of the snapshot, so a slower `checkout_latest()` can't swap in older
    /// data over a newer one.
    update_lock: futures::lock::Mutex<()>,
}

impl CypherEngine {
    /// Register `sources` (dataset name -> data) and build the snapshot.
    ///
    /// Lance datasets are not read here, except for the CSR, node-index and
    /// join-key statistics builds. With `use_csr`, relationship types with integer
    /// endpoints get CSR adjacencies and node labels with unique integer ids get a
    /// node index.
    ///
    /// # Errors
    /// [`GraphError::ConfigError`] if `sources` is empty, a configured id/endpoint column is
    /// missing, or the datasets of one relationship type have different property columns;
    /// [`GraphError::ExecutionError`] if a dataset cannot be registered or scanned.
    pub async fn new(
        config: GraphConfig,
        sources: HashMap<String, EngineSource>,
        use_csr: bool,
    ) -> Result<Self> {
        Self::with_target_partitions(config, sources, use_csr, None).await
    }

    /// Like [`new`](Self::new), with a target for DataFusion query partitioning.
    ///
    /// `Some(n)` sets DataFusion's `target_partitions` for every query, kept across
    /// [`checkout_latest`](Self::checkout_latest); `None` keeps DataFusion's default (the number of
    /// cores). It is not a thread or memory limit. In-memory Arrow inputs are still
    /// sliced into one partition per core.
    ///
    /// # Errors
    /// As [`new`](Self::new), plus [`GraphError::ConfigError`] if `target_partitions`
    /// is outside `1..=1024`.
    pub async fn with_target_partitions(
        config: GraphConfig,
        sources: HashMap<String, EngineSource>,
        use_csr: bool,
        target_partitions: Option<usize>,
    ) -> Result<Self> {
        let options = EngineOptions {
            use_csr,
            target_partitions,
            ..Default::default()
        };
        Self::with_options(config, sources, options).await
    }

    /// Like [`new`](Self::new), with every [`EngineOptions`] setting.
    ///
    /// # Errors
    /// As [`with_target_partitions`](Self::with_target_partitions).
    pub async fn with_options(
        config: GraphConfig,
        sources: HashMap<String, EngineSource>,
        options: EngineOptions,
    ) -> Result<Self> {
        if sources.is_empty() {
            return Err(config_error("No input datasets provided".to_string()));
        }
        if let Some(partitions) = options.target_partitions {
            if !(1..=MAX_TARGET_PARTITIONS).contains(&partitions) {
                return Err(config_error(format!(
                    "target_partitions must be between 1 and {MAX_TARGET_PARTITIONS}"
                )));
            }
        }
        let state = build_engine_state(&config, sources, &options, None, false).await?;
        Ok(Self {
            config,
            state: RwLock::new(Arc::new(state)),
            options,
            update_lock: Default::default(),
        })
    }

    /// The current snapshot. Cloning the `Arc` lets a query outlive a concurrent `checkout_latest()`.
    fn snapshot(&self) -> Arc<EngineState> {
        self.state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Parse and configure a query, reusing this snapshot's plan template when
    /// `use_cache` is set and every parameter is a scalar.
    fn parse(
        &self,
        text: &str,
        params: HashMap<String, JsonValue>,
        state: &EngineState,
        use_cache: bool,
    ) -> Result<CypherQuery> {
        let parameters: HashMap<String, JsonValue> = params
            .into_iter()
            .map(|(name, value)| (name.to_lowercase(), value))
            .collect();
        let key = use_cache.then(|| parameter_types(&parameters)).flatten();
        if let Some(cached) = key.as_ref().and_then(|k| state.plans.get(text, k)) {
            return Ok(cached.with_parameters(parameters));
        }
        let mut query = configured_query(&self.config, self.options.use_csr, state, text)?
            .with_parameters(parameters);
        if let Some(parameter_types) = key {
            // Some operators require literal values during planning. If a template
            // cannot be built, ordinary planning preserves their existing behavior.
            if query
                .prepare_cached_plan(state.catalog.clone())
                .unwrap_or(false)
            {
                state.plans.insert(text, parameter_types, query.clone());
            }
        }
        Ok(query)
    }

    /// Execute a Cypher query and return the whole result as one batch.
    ///
    /// `params` gives values for `$name` parameters in the query. Use
    /// [`execute_stream`](Self::execute_stream) for large outputs.
    pub async fn execute(
        &self,
        query: &str,
        params: HashMap<String, JsonValue>,
    ) -> Result<RecordBatch> {
        let state = self.snapshot();
        let parameters: HashMap<String, JsonValue> = params
            .into_iter()
            .map(|(name, value)| (name.to_lowercase(), value))
            .collect();
        let key = parameter_types(&parameters);
        if let Some((physical, entity_columns, _)) = key
            .as_ref()
            .and_then(|k| state.physical_plans.get(query, k))
            .filter(|(_, _, bindings)| {
                bindings.iter().all(|(name, value)| {
                    parameters
                        .get(name)
                        .and_then(crate::query::scalar_value)
                        .as_ref()
                        == Some(value)
                })
            })
        {
            let physical = crate::query::reset_physical_plan(physical)?;
            let task_ctx =
                crate::query::task_context_with_params(state.context.task_ctx(), &parameters);
            return crate::query::collect_physical(physical, task_ctx, &entity_columns).await;
        }
        let parsed = self.parse(query, parameters.clone(), &state, true)?;
        if let Some(parameter_types) = key {
            if let Ok(Some((physical, entity_columns, bindings))) = parsed
                .compile_for_cache(state.catalog.clone(), state.context.clone(), true)
                .await
            {
                if let Some(bindings) = bindings {
                    // Executing the stored instance can retain masks and fetched columns.
                    state.physical_plans.insert(
                        query,
                        parameter_types,
                        (
                            crate::query::reset_physical_plan(physical.clone())?,
                            entity_columns.clone(),
                            Arc::new(bindings),
                        ),
                    );
                }
                let task_ctx =
                    crate::query::task_context_with_params(state.context.task_ctx(), &parameters);
                return crate::query::collect_physical(physical, task_ctx, &entity_columns).await;
            }
        }
        parsed
            .execute_with_catalog_and_context(state.catalog.clone(), state.context.clone())
            .await
    }

    /// Execute a Cypher query and stream the result.
    ///
    /// Batches are computed as the stream is polled. Scans, filters and projections
    /// stream with bounded memory; joins, sorts and aggregations may still buffer.
    /// The stream keeps what it reads alive, so a concurrent `checkout_latest()` does not
    /// affect it. Planning errors return here; execution errors arrive in the stream.
    /// Dropping the stream cancels the remaining work.
    pub async fn execute_stream(
        &self,
        query: &str,
        params: HashMap<String, JsonValue>,
    ) -> Result<SendableRecordBatchStream> {
        let state = self.snapshot();
        self.parse(query, params, &state, true)?
            .execute_stream_with_catalog_and_context(state.catalog.clone(), state.context.clone())
            .await
    }

    /// Return the query plan, including the physical plan with pushed-down scans.
    pub async fn explain(&self, query: &str, params: HashMap<String, JsonValue>) -> Result<String> {
        let state = self.snapshot();
        self.parse(query, params, &state, false)?
            .explain_with_catalog_and_context(state.catalog.clone(), state.context.clone())
            .await
    }

    /// Run the query and return its plans with DataFusion's per-operator metrics in place of
    /// the plain physical plan, like SQL's `EXPLAIN ANALYZE`. The rows are discarded.
    pub async fn explain_analyze(
        &self,
        query: &str,
        params: HashMap<String, JsonValue>,
    ) -> Result<String> {
        let state = self.snapshot();
        // Plan as `execute` does, template cache included, so the metrics describe its plan.
        self.parse(query, params, &state, true)?
            .explain_analyze_with_catalog_and_context(state.catalog.clone(), state.context.clone())
            .await
    }

    /// Run `sql` on this snapshot; see [`SqlEngine::execute`].
    async fn sql(&self, sql: &str, params: HashMap<String, JsonValue>) -> Result<RecordBatch> {
        crate::query::collect_batch(self.sql_dataframe(sql, params, true).await?).await
    }

    /// Run `sql` on this snapshot and stream the result; see [`SqlEngine::execute_stream`].
    async fn sql_stream(
        &self,
        sql: &str,
        params: HashMap<String, JsonValue>,
    ) -> Result<SendableRecordBatchStream> {
        self.sql_dataframe(sql, params, true)
            .await?
            .execute_stream()
            .await
            .map_err(|e| exec_error(format!("Failed to start SQL query stream: {e}")))
    }

    /// See [`SqlEngine::explain`] and [`SqlEngine::explain_analyze`].
    async fn explain_sql(
        &self,
        sql: &str,
        params: HashMap<String, JsonValue>,
        analyze: bool,
    ) -> Result<String> {
        // Analyze plans as `execute` does, template cache included.
        let df = self.sql_dataframe(sql, params, analyze).await?;
        let logical = df
            .clone()
            .into_optimized_plan()
            .map_err(|e| plan_error(format!("Failed to optimize SQL plan: {e}")))?;
        if analyze {
            return Ok(format!(
                "== Logical Plan ==\n{}\n\n== Physical Plan with Metrics ==\n{}",
                logical.display_indent(),
                crate::query::analyze_dataframe(df).await?,
            ));
        }
        let physical = df
            .create_physical_plan()
            .await
            .map_err(|e| plan_error(format!("Failed to create physical plan: {e}")))?;
        Ok(format!(
            "== Logical Plan ==\n{}\n\n== Physical Plan ==\n{}",
            logical.display_indent(),
            datafusion::physical_plan::displayable(physical.as_ref()).indent(true),
        ))
    }

    /// Plan `sql`, or reuse this snapshot's template for it, then bind `params`.
    ///
    /// A template is the unoptimized plan with every `$name` still a placeholder: SQL's own,
    /// and those of `GRAPH_TABLE` patterns, which are planned as Cypher templates. It is
    /// keyed like the Cypher cache, and skipped when any pattern can't be a template.
    async fn sql_dataframe(
        &self,
        sql: &str,
        params: HashMap<String, JsonValue>,
        use_cache: bool,
    ) -> Result<datafusion::dataframe::DataFrame> {
        use std::sync::atomic::{AtomicBool, Ordering};

        let state = self.snapshot();
        let params: HashMap<String, JsonValue> = params
            .into_iter()
            .map(|(name, value)| (name.to_lowercase(), value))
            .collect();
        let key = use_cache.then(|| parameter_types(&params)).flatten();
        // A copy, so the function (which holds the snapshot) isn't registered in it.
        let ctx = SessionContext::new_with_state(state.context.state());
        let cached = key.as_ref().and_then(|k| state.sql_plans.get(sql, k));
        let (plan, refresh_sources) = match cached {
            Some(template) => template,
            None => {
                let templated = Arc::new(AtomicBool::new(key.is_some()));
                self.register_graph_table(&ctx, &state, &params, templated.clone());
                let plan = plan_read_only_sql(&ctx, sql).await?;
                let mut refresh_sources = false;
                if let Some(parameter_types) = key.filter(|_| templated.load(Ordering::Relaxed)) {
                    refresh_sources = crate::path_match::has_path_match(&plan).map_err(|e| {
                        plan_error(format!("Failed to inspect cached SQL plan: {e}"))
                    })?;
                    state
                        .sql_plans
                        .insert(sql, parameter_types, (plan.clone(), refresh_sources));
                }
                (plan, refresh_sources)
            }
        };
        // Every scalar binds, even beside a container: a template never sees a container (its
        // key is None), so the only placeholders left are SQL's own.
        let values = params
            .iter()
            .filter_map(|(name, value)| Some((name.clone(), crate::query::scalar_value(value)?)))
            .collect();
        let plan = crate::query::bind_plan_parameters(plan, values, refresh_sources)?;
        let ctx = crate::query::session_context_with_params(ctx, &params);
        Ok(crate::query::planned_dataframe(ctx, plan))
    }

    /// Register `graph_table` in `ctx`. While `templated` is set, patterns are planned as
    /// templates; one that can't be clears it and is planned with `params` as values.
    fn register_graph_table(
        &self,
        ctx: &SessionContext,
        state: &Arc<EngineState>,
        params: &HashMap<String, JsonValue>,
        templated: Arc<std::sync::atomic::AtomicBool>,
    ) {
        use crate::graph_table::{GraphTableFunction, GRAPH_TABLE_FUNCTION};
        use std::sync::atomic::Ordering;

        let (config, use_csr) = (self.config.clone(), self.options.use_csr);
        let (state, params) = (state.clone(), params.clone());
        ctx.register_udtf(
            GRAPH_TABLE_FUNCTION,
            Arc::new(GraphTableFunction::new(move |text| {
                if config.iter_node_mappings().len() == 0
                    && config.iter_relationship_mappings().len() == 0
                {
                    return Err(config_error(
                        "GRAPH_TABLE needs a graph: create the SqlEngine with a GraphConfig"
                            .to_string(),
                    ));
                }
                let mut query = configured_query(&config, use_csr, &state, text)?
                    .with_parameters(params.clone());
                if templated.load(Ordering::Relaxed)
                    && query
                        .prepare_cached_plan(state.catalog.clone())
                        .unwrap_or(false)
                {
                    if let Some(plan) = query.template_plan() {
                        return Ok(plan);
                    }
                }
                templated.store(false, Ordering::Relaxed);
                query.datafusion_plan(state.catalog.clone())
            })),
        );
    }

    /// Execute a Cypher query, then rerank its rows by vector similarity.
    pub async fn execute_with_vector_rerank(
        &self,
        query: &str,
        vector_search: &VectorSearch,
    ) -> Result<RecordBatch> {
        let state = self.snapshot();
        let candidates = self
            .parse(query, HashMap::new(), &state, false)?
            .execute_with_catalog_and_context(state.catalog.clone(), state.context.clone())
            .await?;
        vector_search.search(&candidates).await
    }

    /// Build a replacement snapshot from `sources` and swap it in atomically.
    /// Caller must hold `self.update_lock`.
    async fn replace_state(
        &self,
        current: &EngineState,
        sources: HashMap<String, EngineSource>,
        rebuild_deltas: bool,
    ) -> Result<Arc<EngineState>> {
        let state = Arc::new(
            build_engine_state(
                &self.config,
                sources,
                &self.options,
                Some(current),
                rebuild_deltas,
            )
            .await?,
        );
        *self.state.write().unwrap_or_else(PoisonError::into_inner) = state.clone();
        Ok(state)
    }

    /// Move every Lance dataset to its latest version: the engine's counterpart of
    /// Lance's `Dataset::checkout_latest()`.
    ///
    /// Datasets whose version and commit time are unchanged keep their open handle.
    /// The replacement is validated in full before it is swapped in; on error nothing
    /// changes and the previous snapshot stays usable. Queries already running finish
    /// on the snapshot they started with. Arrow inputs are unchanged. Concurrent calls
    /// run one at a time.
    pub async fn checkout_latest(&self) -> Result<()> {
        let _updating = self.update_lock.lock().await;
        let current = self.snapshot();
        let mut sources = current.sources.clone();
        for source in sources.values_mut() {
            if let EngineSource::Lance {
                uri,
                storage_options,
                dataset,
                namespace,
            } = source
            {
                let prev_options = storage_options.clone();
                let latest = reopen_latest_lance(uri, storage_options, namespace.as_ref()).await?;
                let credentials_rotated = namespace.is_some() && *storage_options != prev_options;
                if !same_lance_snapshot(&latest, dataset) || credentials_rotated {
                    *dataset = Arc::new(latest);
                }
            }
        }
        self.replace_state(&current, sources, false).await?;
        Ok(())
    }

    /// Rebuild each CSR that carries a delta, at the snapshot the engine is pinned to: the
    /// CSR's counterpart of Lance's `optimize_indices()`.
    ///
    /// `checkout_latest()` applies changes as a delta over the base CSR and rebuilds on its own
    /// only once they pass 25% of the base. This rebuilds every CSR that carries a delta
    /// now, so lookups stop carrying it; one without a delta, and everything else, is
    /// reused. Results never change. The replacement is validated in full before it is
    /// swapped in, as for `checkout_latest()`, and the two run one at a time.
    pub async fn optimize_csr(&self) -> Result<()> {
        let _updating = self.update_lock.lock().await;
        let current = self.snapshot();
        self.replace_state(&current, current.sources.clone(), true)
            .await?;
        Ok(())
    }

    /// Delete the CSR files stored for this engine's Lance relationship datasets
    /// (see [`EngineOptions::persist_csr`]), returning how many files were deleted.
    ///
    /// The engine keeps the CSR it has in memory, so queries are unaffected. An
    /// engine with [`PersistCsr::LoadAndStore`] stores a new file at its next full build;
    /// create engines without it to stay in memory only. An engine with
    /// [`PersistCsr::Load`] never writes, so this returns a configuration error. Runs one
    /// at a time with `checkout_latest()` and `optimize_csr()`.
    pub async fn delete_stored_csr(&self) -> Result<usize> {
        if self.options.persist_csr == PersistCsr::Load {
            return Err(GraphError::ConfigError {
                message: "delete_stored_csr() is unavailable on a load-only engine, which \
                          never writes to its datasets"
                    .to_string(),
                location: snafu::Location::new(file!(), line!(), column!()),
            });
        }
        let _updating = self.update_lock.lock().await;
        let current = self.snapshot();
        let mut deleted = 0;
        for (_, mapping) in self.config.iter_relationship_mappings() {
            let source = current
                .sources
                .iter()
                .find(|(name, _)| name.eq_ignore_case(mapping.table_name()));
            if let Some((_, EngineSource::Lance { dataset, .. })) = source {
                deleted += csr_store::delete_all(dataset).await?;
            }
        }
        Ok(deleted)
    }

    fn csr_name(&self, mapping: &RelationshipMapping) -> String {
        if self.config.relationship_plan_type(mapping) == mapping.relationship_type {
            mapping.relationship_type.clone()
        } else {
            format!("{} ({})", mapping.relationship_type, mapping.table_name())
        }
    }

    /// CSR adjacency statistics per relationship type (experimental, `use_csr`).
    ///
    /// A type that connects several pairs of node tables has one entry per pair, keyed
    /// `TYPE (dataset)`, since each pair has its own dataset, CSR and version.
    ///
    /// An identical map after `checkout_latest()` means the snapshot itself was unchanged.
    pub fn csr_stats(&self) -> HashMap<String, CsrStats> {
        let state = self.snapshot();
        self.config
            .iter_relationship_mappings()
            .filter_map(|(_, mapping)| {
                let entry = state.csr.get(mapping.table_name())?;
                let stats = CsrStats {
                    edges: entry.outgoing.num_edges(),
                    delta_edges: entry.outgoing.delta_edges(),
                    tombstones: entry.outgoing.tombstones(),
                    unindexed_edges: entry.outgoing.unindexed_edges(),
                    update: entry.update,
                    version: entry.source.lance_version(),
                    base_version: entry.base_version,
                    build_ms: entry.build_ms,
                    store_error: entry.store_error.clone(),
                };
                Some((self.csr_name(mapping), stats))
            })
            .collect()
    }

    /// Relationship types that `use_csr` left without a CSR, each with a message that names
    /// its endpoint column types. Their hops use hash joins. Empty without `use_csr`. Keyed as
    /// [`csr_stats`](Self::csr_stats) is, so one pair of a type can be listed here and another there.
    pub fn csr_skipped(&self) -> HashMap<String, String> {
        if !self.options.use_csr {
            return HashMap::new();
        }
        let state = self.snapshot();
        self.config
            .iter_relationship_mappings()
            .filter(|(_, mapping)| !state.csr.contains_key(mapping.table_name()))
            .filter_map(|(_, mapping)| {
                let rel_type = self.csr_name(mapping);
                let (_, source) = state
                    .sources
                    .iter()
                    .find(|(name, _)| name.eq_ignore_case(mapping.table_name()))?;
                let schema = source.schema();
                let endpoint = |column: &str| {
                    schema
                        .fields()
                        .iter()
                        .find(|f| f.name().eq_ignore_ascii_case(column))
                        .map_or(format!("{column}: missing"), |f| {
                            format!("{}: {}", f.name(), f.data_type())
                        })
                };
                let message = format!(
                    "{rel_type} has no CSR index (endpoints {}, {}; the CSR needs integer \
                     endpoints, int8 to int64 or uint8 to uint32), so its hops use hash joins",
                    endpoint(&mapping.source_id_field),
                    endpoint(&mapping.target_id_field),
                );
                Some((rel_type, message))
            })
            .collect()
    }

    /// Node id -> row index statistics per node label (experimental, `use_csr`).
    ///
    /// A label is missing when its ids are not unique integers; its targets then use
    /// a join.
    pub fn node_index_stats(&self) -> HashMap<String, NodeIndexStats> {
        self.snapshot()
            .node_index
            .iter()
            .map(|(label, entry)| {
                let stats = NodeIndexStats {
                    rows: entry.rows.num_rows(),
                    version: entry.source.lance_version(),
                    build_ms: entry.build_ms,
                };
                (label.clone(), stats)
            })
            .collect()
    }

    /// The graph as dense CSR arrays, for graph-algorithm libraries (icebug, igraph,
    /// scipy). Reads the engine's pinned snapshot, with or without `use_csr`.
    ///
    /// `rel_types` `None` exports every relationship type whose dataset has integer
    /// endpoints. See [`crate::graph_export`] for how ids and rows are laid out.
    ///
    /// `weights` says which numeric column of each relationship table to export as `f64`
    /// edge weights, the weight of types without one, and how a repeated edge merges its
    /// weights. `None` exports no weights and allocates nothing for them.
    ///
    /// Sorting the edges is CPU-bound and runs on rayon's pool; as with the CSR
    /// build, call it from a blocking thread in an application with its own runtime.
    ///
    /// # Errors
    /// [`GraphError::ConfigError`] for an unknown relationship type or label, a missing
    /// or non-integer key or endpoint column, a missing or non-numeric weight column, a type
    /// with no weight column and no default, or nothing to export;
    /// [`GraphError::ExecutionError`] for a repeated node key or a failed scan. An edge with a
    /// null weight is dropped and counted in `dropped_edges`.
    pub async fn export_graph(
        &self,
        rel_types: Option<&[String]>,
        directed: bool,
        weights: Option<&crate::graph_export::EdgeWeights>,
    ) -> Result<crate::graph_export::GraphExport> {
        let snapshot = self.snapshot();
        crate::graph_export::export_graph(
            &self.config,
            &snapshot.sources,
            rel_types,
            directed,
            weights,
        )
        .await
    }

    /// The part of the graph a Cypher query selects, as dense CSR arrays: the same form and
    /// edge rules as [`CypherEngine::export_graph`].
    ///
    /// The query's first two RETURN columns are the source and target node keys, one row per
    /// edge. The nodes are the keys present. When both columns are a labeled node's key
    /// (`RETURN a.id, b.id` with `(a:Person)`, and `id` its key), ids are grouped per label as
    /// in `export_graph`, so `label_ranges` is filled and [`CypherEngine::write_node_column`]
    /// works; otherwise all keys share one id space and `label_ranges` is empty. `weights`
    /// names a column of the result (not one per relationship type), or sets one weight per
    /// row with `default`.
    ///
    /// # Errors
    /// Any error of [`CypherEngine::execute`]; [`GraphError::ConfigError`] when the first two
    /// columns aren't integer keys, the weight column is missing or isn't numeric, or weights
    /// are given per relationship type.
    pub async fn export_subgraph(
        &self,
        query: &str,
        params: HashMap<String, JsonValue>,
        directed: bool,
        weights: Option<&crate::graph_export::EdgeWeights>,
    ) -> Result<crate::graph_export::GraphExport> {
        let state = self.snapshot();
        let parsed = self.parse(query, params, &state, true)?;
        let labels = crate::graph_export::returned_labels(&self.config, parsed.ast());
        let rows = parsed
            .execute_with_catalog_and_context(state.catalog.clone(), state.context.clone())
            .await?;
        crate::graph_export::export_rows(&rows, labels, directed, weights)
    }

    /// Add `column` to the node tables of `export`, from `values` indexed by dense id, and pin the
    /// engine to the new versions of those datasets.
    ///
    /// `values` has one entry per node of `export`, such as the scores a graph algorithm returns.
    /// Each label's values are merged into its Lance dataset on the key column, so nodes the
    /// export left out (null keys) get nulls. Other datasets stay at the versions the engine is
    /// pinned to.
    ///
    /// # Errors
    /// [`GraphError::ConfigError`] if `values` has the wrong length, a label is in-memory Arrow
    /// data, `column` is a key column, or it exists and `overwrite` is false;
    /// [`GraphError::ExecutionError`] if a write fails. Labels are written one after another, so
    /// a failed write leaves earlier labels written.
    pub async fn write_node_column(
        &self,
        export: &crate::graph_export::GraphExport,
        column: &str,
        values: &arrow::array::ArrayRef,
        overwrite: bool,
    ) -> Result<()> {
        let _updating = self.update_lock.lock().await;
        let current = self.snapshot();
        let updated = crate::graph_export::write_node_column(
            &self.config,
            &current.sources,
            export,
            column,
            values,
            overwrite,
        )
        .await?;
        let mut sources = current.sources.clone();
        sources.extend(updated);
        self.replace_state(&current, sources, false).await?;
        Ok(())
    }

    /// Compact each Lance dataset, move the engine onto the result and delete old versions.
    ///
    /// For every Lance dataset the engine reads, in this order:
    ///
    /// 1. open its newest version, so writes made through other handles are included;
    /// 2. compact it with Lance's `compact_files`, which rewrites small fragments into larger ones;
    /// 3. move the engine to the new versions, as [`checkout_latest`](Self::checkout_latest) does;
    /// 4. delete versions older than `cleanup_older_than`, except the latest and tagged ones.
    ///
    /// Moving the engine before the cleanup means it never reads a version the cleanup deleted.
    /// Other readers pinned to an older version, including queries already running on this
    /// engine, fail if their version is deleted, so a short `cleanup_older_than` is only safe when
    /// nothing else reads the datasets. Lance indexes aren't updated. Arrow inputs are skipped.
    ///
    /// # Errors
    /// [`GraphError::ExecutionError`] if a dataset can't be opened, compacted or cleaned up, or
    /// [`checkout_latest`](Self::checkout_latest)'s errors. A dataset compacted before a later one
    /// fails stays compacted.
    pub async fn optimize_datasets(
        &self,
        cleanup_older_than: std::time::Duration,
    ) -> Result<HashMap<String, DatasetOptimizeStats>> {
        let older_than = chrono::Duration::from_std(cleanup_older_than)
            .map_err(|e| exec_error(format!("cleanup_older_than is too large: {e}")))?;
        let _updating = self.update_lock.lock().await;
        let current = self.snapshot();
        let mut sources = current.sources.clone();
        let mut stats = HashMap::new();
        for (name, source) in sources.iter_mut() {
            let EngineSource::Lance {
                uri,
                storage_options,
                dataset,
                namespace,
            } = source
            else {
                continue;
            };
            let prev_options = storage_options.clone();
            let mut latest = reopen_latest_lance(uri, storage_options, namespace.as_ref()).await?;
            let metrics = lance::dataset::optimize::compact_files(
                &mut latest,
                lance::dataset::optimize::CompactionOptions::default(),
                None,
            )
            .await
            .map_err(|e| exec_error(format!("Compacting '{name}': {e}")))?;
            stats.insert(
                name.clone(),
                DatasetOptimizeStats {
                    fragments_removed: metrics.fragments_removed as u64,
                    fragments_added: metrics.fragments_added as u64,
                    ..Default::default()
                },
            );
            let credentials_rotated = namespace.is_some() && *storage_options != prev_options;
            if !same_lance_snapshot(&latest, dataset) || credentials_rotated {
                *dataset = Arc::new(latest);
            }
        }
        let state = self.replace_state(&current, sources, false).await?;

        for (name, source) in &state.sources {
            let EngineSource::Lance { dataset, .. } = source else {
                continue;
            };
            let removed = dataset
                .cleanup_old_versions(older_than, None, Some(false))
                .await
                .map_err(|e| exec_error(format!("Cleaning up '{name}': {e}")))?;
            let entry = stats.entry(name.clone()).or_default();
            entry.old_versions = removed.old_versions;
            entry.bytes_removed = removed.bytes_removed;
        }
        Ok(stats)
    }

    /// Pinned version of each Lance dataset, keyed by dataset name.
    pub fn dataset_versions(&self) -> HashMap<String, u64> {
        self.snapshot()
            .sources
            .iter()
            .filter_map(|(name, source)| Some((name.clone(), source.lance_version()?)))
            .collect()
    }

    /// The graph configuration the engine was built with.
    pub fn config(&self) -> &GraphConfig {
        &self.config
    }
}

/// SQL over a set of datasets, with graph patterns when it has a graph.
///
/// Datasets are tables under their lower-cased names; Lance datasets are scanned in place
/// at their pinned version, with column and filter pushdown. With a [`GraphConfig`], a
/// `GRAPH_TABLE (MATCH ... COLUMNS (...))` clause (see [`crate::graph_table`]) embeds a
/// Cypher pattern, whose hops use the CSR when the engine has one.
///
/// It runs on a [`CypherEngine`]'s snapshot. [`from_engine`](Self::from_engine) shares an
/// existing engine's, so the datasets, CSR and statistics are built once for both, and
/// [`checkout_latest`](Self::checkout_latest) on either moves both.
#[derive(Clone)]
pub struct SqlEngine {
    engine: Arc<CypherEngine>,
}

impl SqlEngine {
    /// An engine over `sources` with no graph: plain SQL only.
    ///
    /// # Errors
    /// As [`CypherEngine::new`].
    pub async fn new(sources: HashMap<String, EngineSource>) -> Result<Self> {
        Self::with_graph(GraphConfig::default(), sources, EngineOptions::default()).await
    }

    /// An engine over `sources` with `config` as its graph, built as
    /// [`CypherEngine::with_options`] builds one.
    ///
    /// # Errors
    /// As [`CypherEngine::with_options`].
    pub async fn with_graph(
        config: GraphConfig,
        sources: HashMap<String, EngineSource>,
        options: EngineOptions,
    ) -> Result<Self> {
        let engine = CypherEngine::with_options(config, sources, options).await?;
        Ok(Self::from_engine(Arc::new(engine)))
    }

    /// SQL over `engine`'s snapshot, sharing its datasets, CSR and statistics.
    pub fn from_engine(engine: Arc<CypherEngine>) -> Self {
        Self { engine }
    }

    /// Run a SQL query and return the whole result as one batch.
    ///
    /// `params` gives values for `$name` parameters, in the SQL and in `GRAPH_TABLE`
    /// patterns alike. Plans are cached per snapshot like Cypher templates: keyed by the
    /// query text and the parameters' names and scalar types, and bound on every call.
    /// Container parameters, and patterns Cypher can't plan as templates, are planned
    /// on every call. Use [`execute_stream`](Self::execute_stream) for large outputs.
    ///
    /// # Errors
    /// [`GraphError::PlanError`] for invalid SQL, a missing parameter, or a query that
    /// would write (DDL, DML, `SET`); [`GraphError::ConfigError`] for `GRAPH_TABLE`
    /// without a graph; [`GraphError::ExecutionError`] if execution fails.
    pub async fn execute(
        &self,
        sql: &str,
        params: HashMap<String, JsonValue>,
    ) -> Result<RecordBatch> {
        self.engine.sql(sql, params).await
    }

    /// Run a SQL query and stream the result.
    ///
    /// Batches are computed as the stream is polled. Scans, filters and projections
    /// stream with bounded memory; joins, sorts and aggregations may still buffer.
    /// The stream keeps what it reads alive, so a concurrent `checkout_latest()` does not
    /// affect it. Planning errors return here; execution errors arrive in the stream.
    /// Dropping the stream cancels the remaining work.
    ///
    /// Uses the same read-only checks, `$name` parameter binding and plan template cache
    /// as [`execute`](Self::execute).
    ///
    /// # Errors
    /// [`GraphError::PlanError`] for invalid SQL, a missing parameter, or a query that
    /// would write (DDL, DML, `SET`); [`GraphError::ConfigError`] for `GRAPH_TABLE`
    /// without a graph; [`GraphError::ExecutionError`] if starting the stream fails.
    pub async fn execute_stream(
        &self,
        sql: &str,
        params: HashMap<String, JsonValue>,
    ) -> Result<SendableRecordBatchStream> {
        self.engine.sql_stream(sql, params).await
    }

    /// The optimized logical and physical plans of a query, always planned afresh.
    pub async fn explain(&self, sql: &str, params: HashMap<String, JsonValue>) -> Result<String> {
        self.engine.explain_sql(sql, params, false).await
    }

    /// Run the query and return its optimized logical plan and its physical plan with
    /// DataFusion's per-operator metrics, like SQL's `EXPLAIN ANALYZE`. The rows are discarded.
    pub async fn explain_analyze(
        &self,
        sql: &str,
        params: HashMap<String, JsonValue>,
    ) -> Result<String> {
        self.engine.explain_sql(sql, params, true).await
    }

    /// Move to the latest version of every Lance dataset; see [`CypherEngine::checkout_latest`].
    pub async fn checkout_latest(&self) -> Result<()> {
        self.engine.checkout_latest().await
    }

    /// Relationship types left without a CSR; see [`CypherEngine::csr_skipped`].
    pub fn csr_skipped(&self) -> HashMap<String, String> {
        self.engine.csr_skipped()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Array, Int64Array, RecordBatchIterator};
    use arrow_schema::{DataType, Field, Schema};
    use lance::dataset::{WriteMode, WriteParams};

    fn people_engine_sources() -> HashMap<String, EngineSource> {
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from(vec![1, 2, 3])) as arrow_array::ArrayRef,
        )])
        .unwrap();
        HashMap::from([("Person".to_string(), EngineSource::Arrow(batch))])
    }

    fn person_config() -> GraphConfig {
        GraphConfig::builder()
            .node_table("Person", "id")
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn target_partitions_survive_checkout_latest_without_changing_other_defaults() {
        let defaults = SessionConfig::new();
        for target_partitions in [None, Some(1), Some(2)] {
            let engine = CypherEngine::with_target_partitions(
                person_config(),
                people_engine_sources(),
                false,
                target_partitions,
            )
            .await
            .unwrap();
            let before = engine.snapshot();
            engine.checkout_latest().await.unwrap();
            for snapshot in [before, engine.snapshot()] {
                let state = snapshot.context.state();
                assert_eq!(
                    state.config().target_partitions(),
                    target_partitions.unwrap_or(defaults.target_partitions())
                );
                assert_eq!(
                    state.config().round_robin_repartition(),
                    defaults.round_robin_repartition()
                );
            }
        }
        for out_of_range in [0, MAX_TARGET_PARTITIONS + 1] {
            let result = CypherEngine::with_target_partitions(
                person_config(),
                people_engine_sources(),
                false,
                Some(out_of_range),
            )
            .await;
            assert!(matches!(result, Err(GraphError::ConfigError { .. })));
        }
    }

    #[test]
    fn pairs_need_the_same_properties() {
        use DataType::{Int64, Utf8};
        let schema = |endpoints: [&str; 2], properties: &[(&str, DataType)], nullable| {
            let mut fields = endpoints
                .map(|name| Field::new(name, Int64, false))
                .to_vec();
            fields.extend(
                properties
                    .iter()
                    .map(|(name, ty)| Field::new(*name, ty.clone(), nullable)),
            );
            Arc::new(Schema::new(fields))
        };
        let person = RelationshipMapping::new("R", "src", "dst");
        let company = RelationshipMapping::new("R", "company", "city");
        let left = schema(["src", "dst"], &[("since", Int64), ("Älter", Utf8)], false);
        let cases = [
            (
                "case and column order",
                vec![("älter", Utf8), ("SINCE", Int64)],
                true,
            ),
            ("missing", vec![("since", Int64)], false),
            (
                "extra",
                vec![("since", Int64), ("Älter", Utf8), ("note", Utf8)],
                false,
            ),
            ("wrong type", vec![("since", Utf8), ("Älter", Utf8)], false),
            (
                "other pair's endpoint is a property",
                vec![("since", Int64), ("Älter", Utf8), ("src", Int64)],
                false,
            ),
        ];
        for (case, properties, same) in cases {
            let right = schema(["Company", "CITY"], &properties, true);
            let result = check_same_properties((&person, &left), (&company, &right));
            assert_eq!(result.is_ok(), same, "{case}: {result:?}");
        }
    }

    #[tokio::test]
    async fn csr_skipped_names_non_integer_endpoints() {
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .rel_table("KNOWS", "Person", "Person", "src", "dst")
            .rel_table("LIKES", "Person", "Person", "src", "dst")
            .build()
            .unwrap();
        let ints = Arc::new(Int64Array::from(vec![1, 2])) as arrow_array::ArrayRef;
        let strings = Arc::new(arrow_array::StringArray::from(vec!["1", "2"])) as _;
        let edges = |column: &arrow_array::ArrayRef| {
            RecordBatch::try_from_iter([("src", column.clone()), ("dst", column.clone())]).unwrap()
        };
        let mut sources = people_engine_sources();
        sources.insert("KNOWS".into(), EngineSource::Arrow(edges(&ints)));
        sources.insert("LIKES".into(), EngineSource::Arrow(edges(&strings)));
        for use_csr in [true, false] {
            let engine = CypherEngine::new(config.clone(), sources.clone(), use_csr)
                .await
                .unwrap();
            let skipped = engine.csr_skipped();
            if use_csr {
                assert_eq!(skipped.keys().collect::<Vec<_>>(), ["LIKES"]);
                assert!(skipped["LIKES"].contains("endpoints src: Utf8, dst: Utf8"));
            } else {
                assert!(skipped.is_empty());
            }
        }
    }

    #[tokio::test]
    async fn plan_cache_rebinds_path_inventory_filters() {
        let config = GraphConfig::builder()
            .node_table("N", "id")
            .rel_table("A", "N", "N", "src", "dst")
            .rel_table("B", "N", "N", "src", "dst")
            .build()
            .unwrap();
        let nodes = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from(vec![1, 2, 3])) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let edges = |src: Vec<i64>, dst: Vec<i64>| {
            RecordBatch::try_from_iter([
                (
                    "src",
                    Arc::new(Int64Array::from(src)) as arrow_array::ArrayRef,
                ),
                (
                    "dst",
                    Arc::new(Int64Array::from(dst)) as arrow_array::ArrayRef,
                ),
            ])
            .unwrap()
        };
        let sources = HashMap::from([
            ("N".to_string(), EngineSource::Arrow(nodes)),
            (
                "A".to_string(),
                EngineSource::Arrow(edges(vec![1, 2], vec![2, 3])),
            ),
            ("B".to_string(), EngineSource::Arrow(edges(vec![], vec![]))),
        ]);
        let cases = [
            (
                "MATCH p = (s:N {id: 1})-[:A*1..2]->(q:N {id: $t}) RETURN length(p) AS value",
                1,
                false,
            ),
            (
                "MATCH (s:N {id: 1}) WHERE EXISTS { MATCH p = (s)-[:A*1..2]->(:N {id: $t}) } RETURN s.id AS value",
                1,
                false,
            ),
            (
                "MATCH (s:N {id: 1}) WHERE EXISTS { MATCH (s)-[:A*1..2]->(:N {id: $t}) } RETURN s.id AS value",
                1,
                false,
            ),
            (
                "MATCH (s:N {id: 1})-[:A|B*1..2]-(q:N {id: $t}) RETURN q.id AS value",
                2,
                false,
            ),
            (
                "MATCH (s:N {id: 1}) WHERE (s)-[:A|B*1..2]-(:N {id: $t}) RETURN s.id AS value",
                1,
                false,
            ),
            (
                "MATCH (s:N {id: 1}) RETURN [(s)-[:A|B*1..2]-(q:N {id: $t}) | q.id] AS value",
                2,
                true,
            ),
            (
                "MATCH p = (s:N {id: 1})-[:A {dst: $t}]->(q:N) RETURN q.id AS value",
                2,
                false,
            ),
        ];
        for use_csr in [false, true] {
            let engine = CypherEngine::new(config.clone(), sources.clone(), use_csr)
                .await
                .unwrap();
            let snapshot = engine.snapshot();
            for (query, expected, list) in cases {
                for target in [2, 1] {
                    let params = HashMap::from([("t".to_string(), JsonValue::from(target))]);
                    let batch = engine
                        .execute(query, params)
                        .await
                        .unwrap_or_else(|err| panic!("{query} with t={target}: {err}"));
                    let expected = if target == 2 { vec![expected] } else { vec![] };
                    let values = if list {
                        let array = batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<arrow_array::ListArray>()
                            .unwrap();
                        assert_eq!(array.len(), 1, "{query}");
                        let values = array.value(0);
                        let values = values.as_any().downcast_ref::<Int64Array>().unwrap();
                        values.values().to_vec()
                    } else {
                        int_column(&batch, "value")
                    };
                    assert_eq!(values, expected, "{query} with t={target}");
                    let plans = snapshot.plans.0.lock().unwrap();
                    let entry = plans
                        .iter()
                        .find(|(t, _, _)| t == query)
                        .unwrap_or_else(|| panic!("missing cached template for {query}"));
                    assert_eq!(entry.2.parameters()["t"], JsonValue::from(2), "{query}");
                }
            }
            let sql = "SELECT g.target FROM GRAPH_TABLE (
                MATCH p = (s:N {id: 1})-[:A*1..2]->(q:N {id: $t})
                COLUMNS (q.id AS target)
            ) AS g";
            for (target, expected) in [(2, vec![2]), (3, vec![3])] {
                let params = HashMap::from([("t".to_string(), JsonValue::from(target))]);
                let batch = engine.sql(sql, params).await.unwrap();
                assert_eq!(int_column(&batch, "target"), expected);
            }
            assert_eq!(snapshot.sql_plans.0.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn plan_cache_reuses_bounds_and_resets_on_checkout_latest() {
        let engine = CypherEngine::new(person_config(), people_engine_sources(), false)
            .await
            .unwrap();
        let snapshot = engine.snapshot();
        let cached = || snapshot.plans.0.lock().unwrap().len();
        let text = "MATCH (p:Person) WHERE p.id = $value RETURN p.id";
        for value in [1, 2, 3] {
            let params = HashMap::from([("value".to_string(), JsonValue::from(value))]);
            engine.parse(text, params, &snapshot, true).unwrap();
            assert_eq!(cached(), 1);
            // The retained template keeps its first parameters: later calls looked it
            // up and rebound values rather than replacing the entry.
            assert_eq!(
                snapshot.plans.0.lock().unwrap()[0].2.parameters()["value"],
                JsonValue::from(1)
            );
        }
        // A different scalar type is a different template.
        for value in [JsonValue::Null, JsonValue::from(1.5)] {
            let params = HashMap::from([("value".to_string(), value)]);
            engine.parse(text, params, &snapshot, true).unwrap();
        }
        assert_eq!(cached(), 3);
        // Container parameters stay on the uncached path.
        let ids = HashMap::from([("ids".to_string(), serde_json::json!([1, 2]))]);
        engine
            .parse(
                "MATCH (p:Person) WHERE p.id IN $ids RETURN p.id",
                ids,
                &snapshot,
                true,
            )
            .unwrap();
        assert_eq!(cached(), 3);
        // Explain-style parses never cache.
        engine
            .parse(
                "MATCH (p:Person) RETURN p.id",
                HashMap::new(),
                &snapshot,
                false,
            )
            .unwrap();
        assert_eq!(cached(), 3);
        for limit in 0..130 {
            let text = format!("MATCH (p:Person) RETURN p.id AS id LIMIT {limit}");
            engine
                .parse(&text, HashMap::new(), &snapshot, true)
                .unwrap();
        }
        assert_eq!(cached(), PLAN_CACHE_ENTRIES);
        assert!(snapshot
            .plans
            .0
            .lock()
            .unwrap()
            .iter()
            .all(|(t, _, _)| t != text));

        // Cached and uncached plans return the same rows.
        let params = || HashMap::from([("value".to_string(), JsonValue::from(2))]);
        let first = engine.execute(text, params()).await.unwrap();
        let again = engine.execute(text, params()).await.unwrap();
        assert_eq!(first, again);
        assert_eq!(first.num_rows(), 1);

        // `checkout_latest()` publishes a new snapshot with an empty cache; the old one is untouched.
        engine.checkout_latest().await.unwrap();
        assert!(engine.snapshot().plans.0.lock().unwrap().is_empty());
        assert_eq!(cached(), PLAN_CACHE_ENTRIES);
    }

    #[tokio::test]
    async fn parameterized_lookup_promotes_where_in_either_order() {
        let engine = CypherEngine::new(person_config(), people_engine_sources(), true)
            .await
            .unwrap();
        for predicate in ["p.id = $ID", "$ID = p.id"] {
            let query = format!("MATCH (p:Person) WHERE {predicate} RETURN p.id AS value");
            let params = |id| HashMap::from([("id".to_string(), JsonValue::from(id))]);
            let plan = engine.explain_analyze(&query, params(1)).await.unwrap();
            assert!(
                plan.contains("ParamRowExec") && plan.contains("NodeLookupExec"),
                "{plan}"
            );
            for id in [1, 2, 3] {
                let rows = engine.execute(&query, params(id)).await.unwrap();
                assert_eq!(int_column(&rows, "value"), vec![id]);
            }
        }
    }

    #[tokio::test]
    async fn parameterized_lookup_reuses_only_matching_filter_values() {
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .rel_table("R", "Person", "Person", "src", "dst")
            .build()
            .unwrap();
        let mut sources = people_engine_sources();
        let edges = RecordBatch::try_from_iter(["src", "dst", "day"].map(|name| {
            (
                name,
                Arc::new(Int64Array::from(vec![1, 2, 3])) as arrow_array::ArrayRef,
            )
        }))
        .unwrap();
        sources.insert("R".into(), EngineSource::Arrow(edges));
        let engine = CypherEngine::new(config, sources, true).await.unwrap();
        let query =
            "MATCH (p:Person {id: $id})-[r:R]->(q:Person) WHERE r.day < $end RETURN q.id AS value";
        let args = |id: i64, end: i64| params(&[("id", id.into()), ("end", end.into())]);
        let state = engine.snapshot();
        let cached = || {
            let plans = state.physical_plans.0.lock().unwrap();
            assert_eq!(plans.len(), 1);
            let (plan, _, _) = &plans[0].2;
            plan.clone()
        };
        engine.execute(query, args(1, 3)).await.unwrap();
        let first = cached();
        // The stored expansion must not retain the first execution's masks or columns.
        use datafusion::common::tree_node::TreeNode;
        assert!(first
            .exists(|node| Ok(node
                .downcast_ref::<crate::csr_expand::CsrExpandExec>()
                .is_some()
                && node.metrics().unwrap().iter().next().is_none()))
            .unwrap());
        let rows = engine.execute(query, args(2, 3)).await.unwrap();
        assert_eq!(int_column(&rows, "value"), vec![2]);
        assert!(Arc::ptr_eq(&first, &cached()));
        let rows = engine.execute(query, args(2, 2)).await.unwrap();
        assert_eq!(rows.num_rows(), 0);
        assert!(!Arc::ptr_eq(&first, &cached()));
        let (a, b) = tokio::join!(
            engine.execute(query, args(1, 2)),
            engine.execute(query, args(3, 4))
        );
        assert_eq!(int_column(&a.unwrap(), "value"), vec![1]);
        assert_eq!(int_column(&b.unwrap(), "value"), vec![3]);
    }

    #[tokio::test]
    async fn parameterized_lookup_checks_projected_parameters() {
        let engine = CypherEngine::new(person_config(), people_engine_sources(), true)
            .await
            .unwrap();
        let query = "MATCH (p:Person {id: $id}) RETURN $id AS echo, $x AS x";
        for (id, x) in [(1_i64, 0.0_f64), (2, 0.0), (2, -0.0)] {
            let rows = engine
                .execute(query, params(&[("id", id.into()), ("x", x.into())]))
                .await
                .unwrap();
            assert_eq!(int_column(&rows, "echo"), vec![id]);
            let value = rows
                .column(1)
                .as_any()
                .downcast_ref::<arrow_array::Float64Array>()
                .unwrap()
                .value(0);
            assert_eq!(value.to_bits(), x.to_bits());
        }
    }

    #[tokio::test]
    async fn physical_plan_cache_reuses_pk_lookup_safely() {
        let engine = Arc::new(
            CypherEngine::with_target_partitions(
                person_config(),
                people_engine_sources(),
                true,
                Some(4),
            )
            .await
            .unwrap(),
        );
        let pk_query = "MATCH (p:Person {id: $personId}) RETURN p.id";
        let params = |id: i64| HashMap::from([("personId".to_string(), JsonValue::from(id))]);
        let id_values = |batch: &RecordBatch| {
            let col = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap();
            (0..col.len()).map(|i| col.value(i)).collect::<Vec<_>>()
        };

        let explained = engine.explain(pk_query, params(1)).await.unwrap();
        assert!(explained.contains("NodeLookupExec"), "{explained}");

        let analyzed = engine.explain_analyze(pk_query, params(1)).await.unwrap();
        assert!(analyzed.contains("NodeLookupExec"), "{analyzed}");
        assert!(analyzed.contains("ParamRowExec"), "{analyzed}");

        // First call compiles & caches; subsequent calls reset plan state and rebind QueryParams.
        assert_eq!(
            id_values(&engine.execute(pk_query, params(1)).await.unwrap()),
            vec![1]
        );
        assert_eq!(engine.snapshot().physical_plans.0.lock().unwrap().len(), 1);
        assert_eq!(
            id_values(&engine.execute(pk_query, params(2)).await.unwrap()),
            vec![2]
        );
        assert_eq!(
            engine
                .execute(pk_query, params(999))
                .await
                .unwrap()
                .num_rows(),
            0
        );

        // Repeated and concurrent executions on the cached physical plan return each caller's row.
        let (a, b, c) = tokio::join!(
            engine.execute(pk_query, params(1)),
            engine.execute(pk_query, params(2)),
            engine.execute(pk_query, params(999)),
        );
        assert_eq!(id_values(&a.unwrap()), vec![1]);
        assert_eq!(id_values(&b.unwrap()), vec![2]);
        assert_eq!(c.unwrap().num_rows(), 0);

        // Streaming also receives QueryParams.
        let streamed: Vec<RecordBatch> = engine
            .execute_stream(pk_query, params(2))
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(streamed.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
        assert_eq!(id_values(&streamed[0]), vec![2]);

        // Unabsorbed filter placeholders must not be cached as static physical plans.
        let filter_query = "MATCH (p:Person) WHERE p.id > $value RETURN p.id";
        let fparams = |v: i64| HashMap::from([("value".to_string(), JsonValue::from(v))]);
        assert_eq!(
            id_values(&engine.execute(filter_query, fparams(1)).await.unwrap()),
            vec![2, 3]
        );
        assert_eq!(
            id_values(&engine.execute(filter_query, fparams(2)).await.unwrap()),
            vec![3]
        );
        assert_eq!(engine.snapshot().physical_plans.0.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn execution_deadline_stops_nested_loop_joins() {
        let engine = CypherEngine::new(person_config(), people_engine_sources(), false)
            .await
            .unwrap();
        // A non-equality join plans as a nested-loop join, whose filter checks the deadline.
        let query = "MATCH (a:Person), (b:Person) WHERE a.id < b.id RETURN count(*) AS n";
        let expired = crate::query::with_execution_deadline(
            Some(tokio::time::Instant::now()),
            engine.execute(query, HashMap::new()),
        )
        .await;
        let message = expired.unwrap_err().to_string();
        assert!(message.contains("Query timeout exceeded"), "{message}");
        // No deadline, or a distant one, leaves the same query untouched.
        let later = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
        for deadline in [None, Some(later)] {
            let batch = crate::query::with_execution_deadline(
                deadline,
                engine.execute(query, HashMap::new()),
            )
            .await
            .unwrap();
            assert_eq!(batch.num_rows(), 1);
            assert!(
                engine
                    .snapshot()
                    .physical_plans
                    .0
                    .lock()
                    .unwrap()
                    .is_empty(),
                "nested-loop join plans must not be cached"
            );
        }
    }

    async fn write_people(uri: &str, ids: Vec<i64>, mode: WriteMode) {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(ids))]).unwrap();
        let params = WriteParams {
            mode,
            ..Default::default()
        };
        Dataset::write(
            RecordBatchIterator::new([Ok(batch)], schema),
            uri,
            Some(params),
        )
        .await
        .unwrap();
    }

    /// A `checkout_latest()` that starts while another is in flight waits for it, then publishes
    /// the newest version: an older snapshot can never land after a newer one.
    #[tokio::test]
    async fn checkout_latest_waits_for_an_in_flight_checkout() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().join("person.lance").display().to_string();
        write_people(&uri, vec![1], WriteMode::Create).await;
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .build()
            .unwrap();
        let source = EngineSource::open_lance(uri.clone(), None, HashMap::new())
            .await
            .unwrap();
        let sources = HashMap::from([("Person".to_string(), source)]);
        let engine = Arc::new(CypherEngine::new(config, sources, true).await.unwrap());

        // Stand in for `checkout_latest()` A, still building its replacement.
        let in_flight = engine.update_lock.lock().await;
        let b = tokio::spawn({
            let engine = engine.clone();
            async move { engine.checkout_latest().await }
        });
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!b.is_finished(), "checkout B ran while A was in flight");

        // A newer version lands before A finishes; B must publish it, not anything older.
        write_people(&uri, vec![2], WriteMode::Append).await;
        drop(in_flight);
        b.await.unwrap().unwrap();
        assert_eq!(engine.dataset_versions()["Person"], 2);
        assert_eq!(engine.node_index_stats()["Person"].rows, 2);
    }

    async fn write_knows(uri: &str, edges: &[(i64, i64)], mode: WriteMode) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("src", DataType::Int64, false),
            Field::new("dst", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(edges.iter().map(|e| e.0))),
                Arc::new(Int64Array::from_iter_values(edges.iter().map(|e| e.1))),
            ],
        )
        .unwrap();
        let params = WriteParams {
            mode,
            max_rows_per_file: 40,
            ..Default::default()
        };
        Dataset::write(
            RecordBatchIterator::new([Ok(batch)], schema),
            uri,
            Some(params),
        )
        .await
        .unwrap();
    }

    /// Every `(a, b)` reachable in two hops, sorted, from an engine over `uri`.
    #[tokio::test]
    async fn open_namespace_reads_each_configured_table() {
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().display().to_string();
        write_knows(
            &format!("{base}/KNOWS.lance"),
            &[(1, 2), (2, 3)],
            WriteMode::Create,
        )
        .await;
        let people = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from(vec![1, 2, 3])) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let schema = people.schema();
        Dataset::write(
            RecordBatchIterator::new([Ok(people)], schema),
            &format!("{base}/Person.lance"),
            None,
        )
        .await
        .unwrap();
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .rel_table("KNOWS", "Person", "Person", "src", "dst")
            .build()
            .unwrap();
        // Kept with each source, so `checkout_latest()` reopens with the same credentials.
        let options = HashMap::from([("timeout".to_string(), "30s".to_string())]);
        let namespace = crate::DirNamespace::new(&base).with_storage_options(options.clone());
        let sources = EngineSource::open_namespace(&namespace, &config)
            .await
            .unwrap();
        let mut names: Vec<_> = sources.keys().cloned().collect();
        names.sort();
        assert_eq!(names, ["KNOWS", "Person"]);
        for source in sources.values() {
            let EngineSource::Lance {
                storage_options, ..
            } = source
            else {
                panic!("a namespace opens Lance datasets");
            };
            assert_eq!(storage_options, &options);
        }
        let engine = CypherEngine::new(config, sources, true).await.unwrap();
        let rows = engine
            .execute(
                "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN count(*) AS n",
                HashMap::new(),
            )
            .await
            .unwrap();
        let n = rows
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(n.value(0), 2);
        engine.checkout_latest().await.unwrap();

        let missing = GraphConfig::builder()
            .node_table("Company", "id")
            .build()
            .unwrap();
        let Err(error) = EngineSource::open_namespace(&namespace, &missing).await else {
            panic!("a missing table must fail");
        };
        let error = error.to_string();
        assert!(
            error.contains("table 'Company'") && error.contains("Company.lance"),
            "{error}"
        );
    }

    async fn two_hops(uri: &str, persist_csr: PersistCsr) -> (Vec<(i64, i64)>, CsrStats) {
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .rel_table("KNOWS", "Person", "Person", "src", "dst")
            .build()
            .unwrap();
        let people = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from_iter_values(0..60)) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let knows = EngineSource::open_lance(uri, None, HashMap::new())
            .await
            .unwrap();
        let sources = HashMap::from([
            ("Person".to_string(), EngineSource::Arrow(people)),
            ("KNOWS".to_string(), knows),
        ]);
        let options = EngineOptions {
            use_csr: true,
            persist_csr,
            ..Default::default()
        };
        let engine = CypherEngine::with_options(config, sources, options)
            .await
            .unwrap();
        let batch = engine
            .execute(
                "MATCH (a:Person)-[:KNOWS]->(:Person)<-[:KNOWS]-(b:Person) \
                 RETURN a.id AS a, b.id AS b",
                HashMap::new(),
            )
            .await
            .unwrap();
        let column = |i: usize| {
            batch
                .column(i)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .clone()
        };
        let (a, b) = (column(0), column(1));
        let mut rows: Vec<_> = a
            .values()
            .iter()
            .copied()
            .zip(b.values().iter().copied())
            .collect();
        rows.sort_unstable();
        (rows, engine.csr_stats()["KNOWS"].clone())
    }

    fn stored_files(uri: &str) -> Vec<String> {
        let mut names: Vec<String> =
            std::fs::read_dir(std::path::Path::new(uri).join("_lance_csr"))
                .map(|entries| {
                    entries
                        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
                        .collect()
                })
                .unwrap_or_default();
        names.sort();
        names
    }

    /// A stored CSR is loaded in place of a build, brought up to date with later
    /// appends and deletes, ignored when corrupt, and replaced by `optimize_csr()`;
    /// every answer matches an engine that builds from scratch.
    #[tokio::test]
    async fn persisted_csr_loads_and_catches_up() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().join("knows.lance").display().to_string();
        // Duplicate edges and a self-loop, over three fragments.
        let mut edges: Vec<(i64, i64)> = (0..100).map(|i| (i % 50, (i * 7) % 60)).collect();
        edges.extend([(3, 3), (3, 21), (3, 21)]);
        write_knows(&uri, &edges, WriteMode::Create).await;

        let (expected, stats) = two_hops(&uri, PersistCsr::Off).await;
        assert_eq!(stats.update, "build");
        assert!(
            stored_files(&uri).is_empty(),
            "nothing is stored without persist_csr"
        );

        let (rows, stats) = two_hops(&uri, PersistCsr::LoadAndStore).await;
        assert_eq!((rows == expected, stats.update), (true, "build"));
        assert_eq!(stored_files(&uri), ["1.arrow"]);

        let (rows, stats) = two_hops(&uri, PersistCsr::LoadAndStore).await;
        assert_eq!((rows == expected, stats.update), (true, "loaded"));
        assert_eq!((stats.edges, stats.base_version), (103, Some(1)));

        // An append and a delete since the stored version become a delta.
        write_knows(&uri, &[(1, 2), (2, 1), (40, 3)], WriteMode::Append).await;
        let mut ds = Dataset::open(&uri).await.unwrap();
        ds.delete("src = 3 AND dst = 21").await.unwrap();
        let (expected, _) = two_hops(&uri, PersistCsr::Off).await;
        let (rows, stats) = two_hops(&uri, PersistCsr::LoadAndStore).await;
        assert_eq!((rows == expected, stats.update), (true, "loaded"));
        assert_eq!(
            (
                stats.delta_edges,
                stats.tombstones,
                stats.version,
                stats.base_version
            ),
            (3, 3, Some(3), Some(1))
        );
        assert_eq!(
            stored_files(&uri),
            ["1.arrow"],
            "a delta doesn't store a new base"
        );

        // A corrupt file is ignored: the engine builds and stores the current version.
        std::fs::write(
            dir.path().join("knows.lance/_lance_csr/1.arrow"),
            b"not arrow",
        )
        .unwrap();
        let (rows, stats) = two_hops(&uri, PersistCsr::LoadAndStore).await;
        assert_eq!((rows == expected, stats.update), (true, "build"));
        assert_eq!(stored_files(&uri), ["3.arrow"], "older files are pruned");

        // optimize_csr() stores the rebuilt base of a CSR loaded with a delta.
        write_knows(&uri, &[(5, 6)], WriteMode::Append).await;
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .rel_table("KNOWS", "Person", "Person", "src", "dst")
            .build()
            .unwrap();
        let knows = EngineSource::open_lance(&uri, None, HashMap::new())
            .await
            .unwrap();
        let options = EngineOptions {
            use_csr: true,
            persist_csr: PersistCsr::LoadAndStore,
            ..Default::default()
        };
        let engine = CypherEngine::with_options(
            config,
            HashMap::from([("KNOWS".to_string(), knows)]),
            options,
        )
        .await
        .unwrap();
        assert_eq!(engine.csr_stats()["KNOWS"].delta_edges, 1);
        engine.optimize_csr().await.unwrap();
        let stats = &engine.csr_stats()["KNOWS"];
        assert_eq!((stats.update, stats.base_version), ("rebuild", Some(4)));
        assert_eq!(stored_files(&uri), ["4.arrow"]);
        let (rows, stats) = two_hops(&uri, PersistCsr::LoadAndStore).await;
        assert_eq!(stats.update, "loaded");
        assert_eq!(rows, two_hops(&uri, PersistCsr::Off).await.0);

        // Deleting the stored files leaves the engine's CSR in place.
        assert_eq!(engine.delete_stored_csr().await.unwrap(), 1);
        assert!(stored_files(&uri).is_empty());
        assert!(!dir.path().join("knows.lance/_lance_csr").exists());
        assert_eq!(engine.csr_stats()["KNOWS"].edges, 104);
        assert_eq!(engine.delete_stored_csr().await.unwrap(), 0);
        assert_eq!(
            two_hops(&uri, PersistCsr::LoadAndStore).await.1.update,
            "build"
        );
    }

    /// A load-only engine loads a stored CSR but never writes: a miss builds in memory,
    /// and `delete_stored_csr()` refuses. A store that can't be written fails before the
    /// encode and is reported in `csr_stats()`.
    #[tokio::test]
    async fn load_only_csr_never_writes() {
        let dir = tempfile::tempdir().unwrap();
        let uri = dir.path().join("knows.lance").display().to_string();
        let edges: Vec<(i64, i64)> = (0..100).map(|i| (i % 50, (i * 7) % 60)).collect();
        write_knows(&uri, &edges, WriteMode::Create).await;
        let (expected, _) = two_hops(&uri, PersistCsr::Off).await;

        let (rows, stats) = two_hops(&uri, PersistCsr::Load).await;
        assert_eq!((rows == expected, stats.update), (true, "build"));
        assert!(
            stored_files(&uri).is_empty(),
            "a load-only miss writes nothing"
        );

        two_hops(&uri, PersistCsr::LoadAndStore).await;
        let (rows, stats) = two_hops(&uri, PersistCsr::Load).await;
        assert_eq!((rows == expected, stats.update), (true, "loaded"));
        assert_eq!(stats.store_error, None);

        let knows = EngineSource::open_lance(&uri, None, HashMap::new())
            .await
            .unwrap();
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .rel_table("KNOWS", "Person", "Person", "src", "dst")
            .build()
            .unwrap();
        let options = EngineOptions {
            use_csr: true,
            persist_csr: PersistCsr::Load,
            ..Default::default()
        };
        let engine = CypherEngine::with_options(
            config,
            HashMap::from([("KNOWS".to_string(), knows)]),
            options,
        )
        .await
        .unwrap();
        let error = engine.delete_stored_csr().await.unwrap_err();
        assert!(matches!(error, GraphError::ConfigError { .. }), "{error}");
        assert_eq!(stored_files(&uri), ["1.arrow"]);

        // A file where the folder should be makes every write fail, on any platform.
        std::fs::remove_dir_all(dir.path().join("knows.lance/_lance_csr")).unwrap();
        std::fs::write(dir.path().join("knows.lance/_lance_csr"), b"").unwrap();
        let (rows, stats) = two_hops(&uri, PersistCsr::LoadAndStore).await;
        assert_eq!((rows == expected, stats.update), (true, "build"));
        let error = stats.store_error.expect("the failed write is reported");
        assert!(
            error.contains(".write-probe"),
            "fails before the encode: {error}"
        );
    }

    #[tokio::test]
    async fn restore_restores_deleted_edges_on_checkout_and_stored_load() {
        let dir = tempfile::tempdir().unwrap();
        let people_uri = dir.path().join("person.lance").display().to_string();
        let knows_uri = dir.path().join("knows.lance").display().to_string();
        write_people(&people_uri, (0..40).collect(), WriteMode::Create).await;

        // 5 fragments of 40 edges each, with unique `since` property and parallel edges.
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            arrow_schema::Field::new("src", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("dst", arrow_schema::DataType::Int64, false),
            arrow_schema::Field::new("since", arrow_schema::DataType::Int64, false),
        ]));
        let mut src_vals: Vec<i64> = (0..190).map(|i| i % 40).collect();
        let mut dst_vals: Vec<i64> = (0..190).map(|i| (i * 7 + 1) % 40).collect();
        // Duplicate edges in fragment 4 (since 190..200) and duplicate (3, 4) in fragment 0.
        src_vals[3] = 3;
        dst_vals[3] = 4;
        src_vals[4] = 3;
        dst_vals[4] = 4;
        src_vals.extend(0..10);
        dst_vals.extend(1..11);
        let since_vals: Vec<i64> = (0..200).collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(arrow_array::Int64Array::from(src_vals)),
                Arc::new(arrow_array::Int64Array::from(dst_vals)),
                Arc::new(arrow_array::Int64Array::from(since_vals)),
            ],
        )
        .unwrap();
        let reader = arrow_array::RecordBatchIterator::new(vec![Ok(batch)], schema);
        Dataset::write(
            reader,
            &knows_uri,
            Some(lance::dataset::WriteParams {
                mode: WriteMode::Create,
                max_rows_per_file: 40,
                ..Default::default()
            }),
        )
        .await
        .unwrap();

        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .rel_table("KNOWS", "Person", "Person", "src", "dst")
            .build()
            .unwrap();
        async fn open_engine(
            config: &GraphConfig,
            people_uri: &str,
            knows_uri: &str,
            use_csr: bool,
            persist_csr: PersistCsr,
        ) -> CypherEngine {
            let people = EngineSource::open_lance(people_uri, None, HashMap::new())
                .await
                .unwrap();
            let knows = EngineSource::open_lance(knows_uri, None, HashMap::new())
                .await
                .unwrap();
            CypherEngine::with_options(
                config.clone(),
                HashMap::from([("Person".to_string(), people), ("KNOWS".to_string(), knows)]),
                EngineOptions {
                    use_csr,
                    persist_csr,
                    ..Default::default()
                },
            )
            .await
            .unwrap()
        }
        async fn query_rows(engine: &CypherEngine, cypher: &str) -> Vec<(i64, i64, i64)> {
            let batch = engine.execute(cypher, HashMap::new()).await.unwrap();
            let a = batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap();
            let b = batch
                .column(1)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap();
            let s = batch
                .column(2)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap();
            let mut out: Vec<(i64, i64, i64)> = (0..batch.num_rows())
                .map(|i| (a.value(i), b.value(i), s.value(i)))
                .collect();
            out.sort_unstable();
            out
        }
        async fn assert_matches_fresh(
            engine: &CypherEngine,
            config: &GraphConfig,
            people_uri: &str,
            knows_uri: &str,
        ) {
            let join = open_engine(config, people_uri, knows_uri, false, PersistCsr::Off).await;
            let fresh = open_engine(config, people_uri, knows_uri, true, PersistCsr::Off).await;
            for q in [
                "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a.id, b.id, r.since",
                "MATCH (a:Person)<-[r:KNOWS]-(b:Person) RETURN a.id, b.id, r.since",
            ] {
                let expected = query_rows(&join, q).await;
                assert_eq!(query_rows(engine, q).await, expected, "{q}");
                assert_eq!(query_rows(&fresh, q).await, expected, "{q}");
            }
        }

        let live = open_engine(&config, &people_uri, &knows_uri, true, PersistCsr::Off).await;

        // v2: delete one of the parallel edges in fragment 0.
        let mut ds = Dataset::open(&knows_uri).await.unwrap();
        ds.delete("since = 3").await.unwrap();
        live.checkout_latest().await.unwrap();
        assert_eq!(live.csr_stats()["KNOWS"].update, "delta");
        assert_eq!(live.csr_stats()["KNOWS"].delta_edges, 0);
        assert_matches_fresh(&live, &config, &people_uri, &knows_uri).await;

        // v3: second incremental delete in fragment 0 (must stay cheap tombstone delta).
        ds.delete("since = 5").await.unwrap();
        live.checkout_latest().await.unwrap();
        let s = &live.csr_stats()["KNOWS"];
        assert_eq!((s.update, s.delta_edges, s.tombstones), ("delta", 0, 2));
        assert_matches_fresh(&live, &config, &people_uri, &knows_uri).await;

        // Save stored CSR at v3 (two rows deleted in fragment 0).
        let _saved_v3 = open_engine(
            &config,
            &people_uri,
            &knows_uri,
            true,
            PersistCsr::LoadAndStore,
        )
        .await;

        // v4: restore v2 (deletion vector shrinks from {3, 5} to {3}).
        let mut v2 = Dataset::open(&knows_uri)
            .await
            .unwrap()
            .checkout_version(2)
            .await
            .unwrap();
        v2.restore().await.unwrap();
        live.checkout_latest().await.unwrap();
        assert_matches_fresh(&live, &config, &people_uri, &knows_uri).await;
        let loaded_v4 = open_engine(&config, &people_uri, &knows_uri, true, PersistCsr::Load).await;
        assert_matches_fresh(&loaded_v4, &config, &people_uri, &knows_uri).await;

        // v5: restore v1 (deletion file disappears completely).
        let mut v1 = Dataset::open(&knows_uri)
            .await
            .unwrap()
            .checkout_version(1)
            .await
            .unwrap();
        v1.restore().await.unwrap();
        live.checkout_latest().await.unwrap();
        assert_matches_fresh(&live, &config, &people_uri, &knows_uri).await;
        let loaded_v5 = open_engine(&config, &people_uri, &knows_uri, true, PersistCsr::Load).await;
        assert_matches_fresh(&loaded_v5, &config, &people_uri, &knows_uri).await;

        // v6: delete since = 7 (1 row deleted in frag 0), then save stored CSR at v6.
        let mut ds = Dataset::open(&knows_uri).await.unwrap();
        ds.delete("since = 7").await.unwrap();
        live.checkout_latest().await.unwrap();
        assert_matches_fresh(&live, &config, &people_uri, &knows_uri).await;
        let _saved_v6 = open_engine(
            &config,
            &people_uri,
            &knows_uri,
            true,
            PersistCsr::LoadAndStore,
        )
        .await;

        // v7: restore v1, v8: delete since = 9 (same cardinality 1 as v6, different member!).
        let mut v1 = Dataset::open(&knows_uri)
            .await
            .unwrap()
            .checkout_version(1)
            .await
            .unwrap();
        v1.restore().await.unwrap();
        let mut ds = Dataset::open(&knows_uri).await.unwrap();
        ds.delete("since = 9").await.unwrap();
        live.checkout_latest().await.unwrap();
        assert_matches_fresh(&live, &config, &people_uri, &knows_uri).await;
        let loaded_v8 = open_engine(&config, &people_uri, &knows_uri, true, PersistCsr::Load).await;
        assert_matches_fresh(&loaded_v8, &config, &people_uri, &knows_uri).await;

        // Cleanup old versions so v6's deletion file is removed, then reload from v6 stored CSR.
        let ds = Dataset::open(&knows_uri).await.unwrap();
        ds.cleanup_old_versions(chrono::TimeDelta::zero(), Some(true), None)
            .await
            .unwrap();
        let loaded_after_cleanup =
            open_engine(&config, &people_uri, &knows_uri, true, PersistCsr::Load).await;
        assert_matches_fresh(&loaded_after_cleanup, &config, &people_uri, &knows_uri).await;

        // Single-fragment reproducer from #297: v1 (10 edges) -> v2 delete -> v3 restore v1.
        let single_uri = dir.path().join("single_knows.lance").display().to_string();
        let single_edges: Vec<(i64, i64)> = (0..10).map(|i| (i, i + 1)).collect();
        write_knows(&single_uri, &single_edges, WriteMode::Create).await;
        let single_live =
            open_engine(&config, &people_uri, &single_uri, true, PersistCsr::Off).await;
        Dataset::open(&single_uri)
            .await
            .unwrap()
            .delete("src = 3")
            .await
            .unwrap();
        single_live.checkout_latest().await.unwrap();
        assert_eq!(single_live.csr_stats()["KNOWS"].edges, 9);
        let _saved_single_v2 = open_engine(
            &config,
            &people_uri,
            &single_uri,
            true,
            PersistCsr::LoadAndStore,
        )
        .await;
        Dataset::open(&single_uri)
            .await
            .unwrap()
            .checkout_version(1)
            .await
            .unwrap()
            .restore()
            .await
            .unwrap();
        single_live.checkout_latest().await.unwrap();
        let single_loaded =
            open_engine(&config, &people_uri, &single_uri, true, PersistCsr::Load).await;
        let count_q = "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.id, b.id";
        assert_eq!(
            single_live
                .execute(count_q, HashMap::new())
                .await
                .unwrap()
                .num_rows(),
            10
        );
        assert_eq!(
            single_loaded
                .execute(count_q, HashMap::new())
                .await
                .unwrap()
                .num_rows(),
            10
        );
    }

    /// An engine over Lance `Person(id)` and `KNOWS(src, dst)` datasets in `dir`.
    async fn lance_graph_engine(dir: &std::path::Path, use_csr: bool) -> CypherEngine {
        let (people, knows) = (
            dir.join("person").display().to_string(),
            dir.join("knows").display().to_string(),
        );
        write_people(&people, (0..10).collect(), WriteMode::Create).await;
        let edges: Vec<(i64, i64)> = (0..10)
            .flat_map(|i| [(i, (i + 1) % 10), (i, (i + 3) % 10)])
            .collect();
        write_knows(&knows, &edges, WriteMode::Create).await;
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .rel_table("KNOWS", "Person", "Person", "src", "dst")
            .build()
            .unwrap();
        let sources = HashMap::from([
            (
                "Person".to_string(),
                EngineSource::open_lance(&people, None, HashMap::new())
                    .await
                    .unwrap(),
            ),
            (
                "KNOWS".to_string(),
                EngineSource::open_lance(&knows, None, HashMap::new())
                    .await
                    .unwrap(),
            ),
        ]);
        CypherEngine::new(config, sources, use_csr).await.unwrap()
    }

    fn int_column(batch: &RecordBatch, name: &str) -> Vec<i64> {
        let column = batch.column_by_name(name).unwrap();
        let column = arrow::compute::cast(column, &DataType::Int64).unwrap();
        column
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .to_vec()
    }

    fn params(values: &[(&str, JsonValue)]) -> HashMap<String, JsonValue> {
        values
            .iter()
            .map(|(name, value)| (name.to_string(), value.clone()))
            .collect()
    }

    /// GRAPH_TABLE hops run on the CSR inside SQL, and match both Cypher and the join path.
    #[tokio::test]
    async fn sql_graph_table_uses_csr_and_matches_cypher() {
        let dir = tempfile::tempdir().unwrap();
        let csr = Arc::new(lance_graph_engine(dir.path(), true).await);
        let joins = Arc::new(lance_graph_engine(&dir.path().join("joins"), false).await);
        let sql = "SELECT g.b, count(*) AS n FROM GRAPH_TABLE (
                       MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) WHERE a.id < 5
                       COLUMNS (b.id AS b)
                   ) g JOIN person p ON p.id = g.b
                   GROUP BY g.b ORDER BY g.b";
        let cypher = "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) WHERE a.id < 5
                      RETURN b.id AS b, count(*) AS n ORDER BY b";
        let expected = csr.execute(cypher, HashMap::new()).await.unwrap();
        for engine in [&csr, &joins] {
            let result = SqlEngine::from_engine(engine.clone())
                .execute(sql, HashMap::new())
                .await
                .unwrap();
            assert_eq!(int_column(&result, "b"), int_column(&expected, "b"));
            assert_eq!(int_column(&result, "n"), int_column(&expected, "n"));
        }
        let explain = |engine: &Arc<CypherEngine>| {
            let engine = SqlEngine::from_engine(engine.clone());
            async move { engine.explain(sql, HashMap::new()).await.unwrap() }
        };
        assert!(explain(&csr).await.contains("CsrExpandExec"));
        assert!(!explain(&joins).await.contains("CsrExpand"));

        // The direct function call is the same plan.
        let direct =
            "SELECT * FROM graph_table('MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b.id AS b')";
        let sql_engine = SqlEngine::from_engine(csr);
        assert_eq!(
            sql_engine
                .execute(direct, HashMap::new())
                .await
                .unwrap()
                .num_rows(),
            20
        );
    }

    /// `explain_analyze` runs the query and shows metrics, ours included, for Cypher and SQL.
    #[tokio::test]
    async fn explain_analyze_reports_operator_metrics() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(lance_graph_engine(dir.path(), true).await);
        // Person i knows i + 1 and i + 3 (mod 10), so persons 0 to 4 have 10 friends in all.
        let cypher = "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.id < 5 RETURN b.id AS b";
        let expand = |plan: &str| {
            let line = plan.lines().find(|l| l.contains("CsrExpandExec")).unwrap();
            line.to_string()
        };
        let plan = engine
            .explain_analyze(cypher, HashMap::new())
            .await
            .unwrap();
        assert!(plan.contains("physical_plan_with_metrics"), "{plan}");
        assert!(expand(&plan).contains("output_rows=10"), "{plan}");
        assert!(expand(&plan).contains("elapsed_compute="), "{plan}");
        let plain = engine.explain(cypher, HashMap::new()).await.unwrap();
        assert!(!plain.contains("output_rows="), "{plain}");

        let sql = "SELECT g.b FROM GRAPH_TABLE (
                       MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.id < 5 COLUMNS (b.id AS b)
                   ) g";
        let plan = SqlEngine::from_engine(engine)
            .explain_analyze(sql, HashMap::new())
            .await
            .unwrap();
        assert!(plan.contains("== Physical Plan with Metrics =="), "{plan}");
        assert!(expand(&plan).contains("output_rows=10"), "{plan}");
    }

    /// An expansion fed by an UNWIND, whose rows arrive as one batch in one partition,
    /// runs in several partitions, as IC9's message hop does (#266).
    #[tokio::test]
    async fn unwind_fed_expand_reaches_several_partitions() {
        use datafusion::physical_plan::{collect, displayable, ExecutionPlan};

        let dir = tempfile::tempdir().unwrap();
        let (people, knows) = (
            dir.path().join("person").display().to_string(),
            dir.path().join("knows").display().to_string(),
        );
        // Enough people for several slices of at least MIN_SLICE_ROWS rows each.
        write_people(&people, (0..2000).collect(), WriteMode::Create).await;
        let edges: Vec<(i64, i64)> = (0..2000)
            .flat_map(|i| [(i, (i + 1) % 2000), (i, (i + 3) % 2000)])
            .collect();
        write_knows(&knows, &edges, WriteMode::Create).await;
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .rel_table("KNOWS", "Person", "Person", "src", "dst")
            .build()
            .unwrap();
        let mut sources = HashMap::new();
        for (name, uri) in [("Person", &people), ("KNOWS", &knows)] {
            let source = EngineSource::open_lance(uri, None, HashMap::new());
            sources.insert(name.to_string(), source.await.unwrap());
        }
        let engine = CypherEngine::with_target_partitions(config, sources, true, Some(4))
            .await
            .unwrap();
        let query = "MATCH (a:Person) WITH collect(DISTINCT a) AS people \
                     UNWIND people AS p MATCH (p)-[:KNOWS]->(f:Person) RETURN f.id AS f";

        let state = engine.snapshot();
        let parsed = engine.parse(query, HashMap::new(), &state, false).unwrap();
        let plan = parsed.datafusion_plan(state.catalog.clone()).unwrap();
        let ctx = state.context.state();
        let physical = ctx.create_physical_plan(&plan).await.unwrap();
        let rows: usize = collect(physical.clone(), state.context.task_ctx())
            .await
            .unwrap()
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        assert_eq!(rows, 4000);

        fn expands(plan: &Arc<dyn ExecutionPlan>, out: &mut Vec<Arc<dyn ExecutionPlan>>) {
            if plan.name() == "CsrExpandExec" {
                out.push(plan.clone());
            }
            plan.children().into_iter().for_each(|c| expands(c, out));
        }
        let mut found = Vec::new();
        expands(&physical, &mut found);
        let shown = displayable(physical.as_ref()).indent(true).to_string();
        let [expand] = found.as_slice() else {
            panic!("one expansion expected: {shown}");
        };
        let busy: std::collections::HashSet<usize> = expand
            .metrics()
            .unwrap()
            .iter()
            .filter(|m| {
                matches!(m.value(), datafusion::physical_plan::metrics::MetricValue::OutputRows(n) if n.value() > 0)
            })
            .filter_map(|m| m.partition())
            .collect();
        assert!(busy.len() > 1, "partitions with output {busy:?}: {shown}");
    }

    /// Plain SQL scans Lance datasets with pushdown, only reads, and needs no graph.
    #[tokio::test]
    async fn sql_scans_lance_lazily_and_rejects_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("knows").display().to_string();
        write_knows(&path, &[(3, 4), (3, 6), (1, 2)], WriteMode::Create).await;
        let knows = EngineSource::open_lance(&path, None, HashMap::new())
            .await
            .unwrap();
        let engine = SqlEngine::new(HashMap::from([("KNOWS".to_string(), knows)]))
            .await
            .unwrap();
        let sql = "SELECT dst FROM knows WHERE src = 3 ORDER BY dst";
        let result = engine.execute(sql, HashMap::new()).await.unwrap();
        assert_eq!(int_column(&result, "dst"), vec![4, 6]);
        let plan = engine.explain(sql, HashMap::new()).await.unwrap();
        assert!(plan.contains("full_filter=src = Int64(3)"), "{plan}");
        for query in [
            "CREATE TABLE t AS SELECT 1",
            "COPY knows TO '/tmp/knows.parquet'",
            "INSERT INTO knows VALUES (9, 9)",
            "SET datafusion.execution.batch_size = 1",
            "SELECT * FROM GRAPH_TABLE (MATCH (a:Person) COLUMNS (a.id))",
        ] {
            assert!(
                engine.execute(query, HashMap::new()).await.is_err(),
                "{query}"
            );
        }
    }

    /// One template per query text and parameter types, bound on every call, in SQL
    /// and in GRAPH_TABLE alike; container values and checkout_latest skip or reset it.
    #[tokio::test]
    async fn sql_parameters_bind_into_cached_templates() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(lance_graph_engine(dir.path(), true).await);
        let sql_engine = SqlEngine::from_engine(engine.clone());
        let cached = || engine.snapshot().sql_plans.0.lock().unwrap().len();
        let sql = "SELECT g.b FROM GRAPH_TABLE (
                       MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.id = $start
                       COLUMNS (b.id AS b)
                   ) g WHERE g.b <> $skip ORDER BY g.b";
        // Person i knows i + 1 and i + 3 (mod 10).
        for (start, skip, expected) in [(1, 0, vec![2, 4]), (2, 3, vec![5]), (8, 9, vec![1])] {
            let values = params(&[("start", start.into()), ("SKIP", skip.into())]);
            let result = sql_engine.execute(sql, values).await.unwrap();
            assert_eq!(int_column(&result, "b"), expected);
            assert_eq!(cached(), 1);
        }
        let plan = sql_engine
            .explain(sql, params(&[("start", 1.into()), ("skip", 0.into())]))
            .await
            .unwrap();
        assert!(
            plan.contains("CsrExpandExec")
                && (plan.contains("id = Int64(1)")
                    || (plan.contains("NodeLookupExec")
                        && plan.contains("1 as __root_lookup_key"))),
            "{plan}"
        );

        // Other parameter types are another template; a container is planned each time.
        let values = params(&[("start", 1.into()), ("skip", JsonValue::Null)]);
        assert!(sql_engine.execute(sql, values).await.unwrap().num_rows() == 0);
        assert_eq!(cached(), 2);
        let listed =
            "SELECT * FROM GRAPH_TABLE (MATCH (a:Person) WHERE a.id IN $ids COLUMNS (a.id AS id))
                      ORDER BY id";
        let values = params(&[("ids", serde_json::json!([3, 1]))]);
        let result = sql_engine.execute(listed, values).await.unwrap();
        assert_eq!(int_column(&result, "id"), vec![1, 3]);
        assert_eq!(cached(), 2);
        // SQL's own placeholders ignore case, and scalars still bind beside a container.
        let mixed =
            "SELECT * FROM GRAPH_TABLE (MATCH (a:Person) WHERE a.id IN $ids COLUMNS (a.id AS id))
                     g WHERE g.id > $minId ORDER BY id";
        let values = params(&[("ids", serde_json::json!([3, 1, 5])), ("minId", 1.into())]);
        let result = sql_engine.execute(mixed, values).await.unwrap();
        assert_eq!(int_column(&result, "id"), vec![3, 5]);
        let values = params(&[("MINID", 3.into()), ("ids", serde_json::json!([3, 1, 5]))]);
        let result = sql_engine.execute(mixed, values).await.unwrap();
        assert_eq!(int_column(&result, "id"), vec![5]);
        let plain = "SELECT a FROM (VALUES (1), (2), (3)) t(a) WHERE a >= $minA ORDER BY a";
        let result = sql_engine
            .execute(plain, params(&[("minA", 2.into())]))
            .await
            .unwrap();
        assert_eq!(int_column(&result, "a"), vec![2, 3]);

        assert!(sql_engine
            .execute(sql, params(&[("start", 1.into())]))
            .await
            .is_err());
        sql_engine.checkout_latest().await.unwrap();
        assert_eq!(cached(), 0);
    }

    /// `GRAPH_TABLE` `{id: $start}` uses `ParamRowExec` + `NodeLookupExec`, so `execute`,
    /// `execute_stream`, and `explain_analyze` must all attach `QueryParams` to the SQL context.
    #[tokio::test]
    async fn sql_graph_table_pk_lookup_binds_params_across_sql_apis() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(lance_graph_engine(dir.path(), true).await);
        let sql_engine = SqlEngine::from_engine(engine);
        let sql = "SELECT g.b FROM GRAPH_TABLE (
                       MATCH (a:Person {id: $start})-[:KNOWS]->(b:Person)
                       COLUMNS (b.id AS b)
                   ) g ORDER BY g.b";
        for (start, expected) in [(1, vec![2, 4]), (2, vec![3, 5]), (999, vec![])] {
            let values = params(&[("start", start.into())]);
            let batch = sql_engine.execute(sql, values.clone()).await.unwrap();
            assert_eq!(int_column(&batch, "b"), expected);

            let batches: Vec<RecordBatch> = sql_engine
                .execute_stream(sql, values.clone())
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            let streamed: Vec<i64> = batches.iter().flat_map(|b| int_column(b, "b")).collect();
            assert_eq!(streamed, expected);

            let analyzed = sql_engine.explain_analyze(sql, values).await.unwrap();
            assert!(
                analyzed.contains("ParamRowExec") && analyzed.contains("NodeLookupExec"),
                "{analyzed}"
            );
        }
    }

    #[tokio::test]
    async fn first_clause_optional_match_emits_null_when_unmatched() {
        let dir = tempfile::tempdir().unwrap();
        let engine = lance_graph_engine(dir.path(), true).await;

        let node_query = "OPTIONAL MATCH (p:Person {id: $id}) RETURN p.id AS id";
        let hit = engine
            .execute(node_query, params(&[("id", 1.into())]))
            .await
            .unwrap();
        assert_eq!(int_column(&hit, "id"), vec![1]);
        let miss = engine
            .execute(node_query, params(&[("id", 999.into())]))
            .await
            .unwrap();
        assert_eq!(miss.num_rows(), 1);
        assert!(miss.column(0).is_null(0));

        // Matches finbench/tcr3 shape: leading OPTIONAL MATCH shortestPath + NULL fallback.
        let path_query =
            "OPTIONAL MATCH p = shortestPath((a:Person {id: $s})-[:KNOWS*]->(b:Person {id: $t})) \
                          WHERE all(e IN relationships(p) WHERE $min_id < a.id) \
                          RETURN CASE WHEN p IS NULL THEN -1 ELSE length(p) END AS len";
        let connected = engine
            .execute(
                path_query,
                params(&[("s", 1.into()), ("t", 2.into()), ("min_id", 0.into())]),
            )
            .await
            .unwrap();
        assert_eq!(int_column(&connected, "len"), vec![1]);
        let filtered_out = engine
            .execute(
                path_query,
                params(&[("s", 1.into()), ("t", 2.into()), ("min_id", 10.into())]),
            )
            .await
            .unwrap();
        assert_eq!(int_column(&filtered_out, "len"), vec![-1]);
        let missing = engine
            .execute(
                path_query,
                params(&[("s", 1.into()), ("t", 999.into()), ("min_id", 0.into())]),
            )
            .await
            .unwrap();
        assert_eq!(int_column(&missing, "len"), vec![-1]);
    }

    #[tokio::test]
    async fn mixed_label_variable_rebinds_across_match_clauses() {
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .node_table("Post", "id")
            .node_table("Comment", "id")
            .node_table("Tag", "id")
            .rel_table_with_table(
                "HAS_CREATOR",
                "Post",
                "Person",
                "src",
                "dst",
                Some("post_creator".to_string()),
            )
            .rel_table_with_table(
                "HAS_CREATOR",
                "Comment",
                "Person",
                "src",
                "dst",
                Some("comment_creator".to_string()),
            )
            .rel_table_with_table(
                "HAS_TAG",
                "Post",
                "Tag",
                "src",
                "dst",
                Some("post_tag".to_string()),
            )
            .rel_table_with_table(
                "HAS_TAG",
                "Comment",
                "Tag",
                "src",
                "dst",
                Some("comment_tag".to_string()),
            )
            .build()
            .unwrap();
        let node_src = |vals: Vec<i64>| {
            let batch = RecordBatch::try_from_iter([(
                "id",
                Arc::new(Int64Array::from(vals)) as arrow_array::ArrayRef,
            )])
            .unwrap();
            EngineSource::from_batches(batch.schema(), vec![batch])
        };
        let rel_src = |src: Vec<i64>, dst: Vec<i64>| {
            let batch = RecordBatch::try_from_iter([
                (
                    "src",
                    Arc::new(Int64Array::from(src)) as arrow_array::ArrayRef,
                ),
                (
                    "dst",
                    Arc::new(Int64Array::from(dst)) as arrow_array::ArrayRef,
                ),
            ])
            .unwrap();
            EngineSource::from_batches(batch.schema(), vec![batch])
        };
        let mut sources = HashMap::new();
        sources.insert("Person".to_string(), node_src(vec![10]));
        // Overlapping id=1 across Post and Comment.
        sources.insert("Post".to_string(), node_src(vec![1]));
        sources.insert("Comment".to_string(), node_src(vec![1]));
        sources.insert("Tag".to_string(), node_src(vec![100, 200]));
        sources.insert("post_creator".to_string(), rel_src(vec![1], vec![10]));
        sources.insert("comment_creator".to_string(), rel_src(vec![1], vec![10]));
        // Post 1 has tag 100; Comment 1 has tag 200.
        sources.insert("post_tag".to_string(), rel_src(vec![1], vec![100]));
        sources.insert("comment_tag".to_string(), rel_src(vec![1], vec![200]));

        let engine = CypherEngine::new(config, sources, true).await.unwrap();
        // Separate MATCH clauses allow traversing the same HAS_TAG edge twice (t1 == t2)
        // and must NOT cross Post(1) with Comment(1)'s tags.
        let query = "MATCH (p:Person)<-[:HAS_CREATOR]-(m:Post:Comment)-[:HAS_TAG]->(t1:Tag) \
                     MATCH (m)-[:HAS_TAG]->(t2:Tag) \
                     RETURN t1.id AS t1, t2.id AS t2 \
                     ORDER BY t1, t2";
        let batch = engine.execute(query, HashMap::new()).await.unwrap();
        assert_eq!(int_column(&batch, "t1"), vec![100, 200]);
        assert_eq!(int_column(&batch, "t2"), vec![100, 200]);
    }

    #[tokio::test]
    async fn temporal_step_order_pushdown_matches_post_filter_semantics() {
        use arrow_array::TimestampMicrosecondArray;
        let config = GraphConfig::builder()
            .node_table("Account", "id")
            .rel_table("Transfer", "Account", "Account", "src", "dst")
            .build()
            .unwrap();
        let accounts = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])) as arrow_array::ArrayRef,
        )])
        .unwrap();
        // Microsecond timestamps: 1000s, 2000s, 3000s (within 86400s), 90000s (outside),
        // and one NULL timestamp.
        let s = 1_000_000i64;
        let transfers = RecordBatch::try_from_iter([
            (
                "src",
                Arc::new(Int64Array::from(vec![1, 2, 3, 2, 2, 1])) as arrow_array::ArrayRef,
            ),
            (
                "dst",
                Arc::new(Int64Array::from(vec![2, 3, 4, 3, 4, 4])) as arrow_array::ArrayRef,
            ),
            (
                "ts",
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(1_000 * s),
                    Some(2_000 * s),
                    Some(3_000 * s),
                    Some(500 * s),    // non-monotonic (500 <= 1000)
                    Some(90_000 * s), // outside 86400s window from 1000s
                    None,             // NULL timestamp
                ])) as arrow_array::ArrayRef,
            ),
        ])
        .unwrap();
        let mut sources = HashMap::new();
        sources.insert(
            "Account".to_string(),
            EngineSource::from_batches(accounts.schema(), vec![accounts]),
        );
        sources.insert(
            "Transfer".to_string(),
            EngineSource::from_batches(transfers.schema(), vec![transfers]),
        );
        let engine = CypherEngine::new(config, sources, true).await.unwrap();
        // Valid paths of length 2..3 with strictly increasing ts and span < 86400s:
        //   1->2 (1000) -> 3 (2000)
        //   1->2 (1000) -> 3 (2000) -> 4 (3000)
        //   2->3 (2000) -> 4 (3000)
        //   2->3 (500)  -> 4 (3000)
        // Rejected: 1->2 (1000) -> 3 (500) [non-monotonic], 1->2 (1000) -> 4 (90000) [span > 86400s],
        //           and anything using 1->4 (NULL).
        let query = "MATCH p = (a:Account)-[:Transfer*2..3]->(b:Account) \
                     WHERE all(i IN range(0, length(p) - 2) WHERE relationships(p)[i + 1].ts > relationships(p)[i].ts) \
                       AND to_epoch_ms(relationships(p)[length(p) - 1].ts) - to_epoch_ms(relationships(p)[0].ts) < 86400000 \
                     RETURN count(*) AS paths";
        let batch = engine.execute(query, HashMap::new()).await.unwrap();
        assert_eq!(int_column(&batch, "paths"), vec![4]);

        // Sub-millisecond boundary with `<=`: to_epoch_ms(86_400_000_999 us) - to_epoch_ms(0 us)
        // is 86_400_000 <= 86_400_000, so the pruning slack must NOT drop the path.
        let subms_accounts = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from(vec![1, 2, 3])) as arrow_array::ArrayRef,
        )])
        .unwrap();
        let subms_transfers = RecordBatch::try_from_iter([
            (
                "src",
                Arc::new(Int64Array::from(vec![1, 2])) as arrow_array::ArrayRef,
            ),
            (
                "dst",
                Arc::new(Int64Array::from(vec![2, 3])) as arrow_array::ArrayRef,
            ),
            (
                "ts",
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(0),
                    Some(86_400_000_999),
                ])) as arrow_array::ArrayRef,
            ),
        ])
        .unwrap();
        let mut subms_sources = HashMap::new();
        subms_sources.insert(
            "Account".to_string(),
            EngineSource::from_batches(subms_accounts.schema(), vec![subms_accounts]),
        );
        subms_sources.insert(
            "Transfer".to_string(),
            EngineSource::from_batches(subms_transfers.schema(), vec![subms_transfers]),
        );
        let subms_cfg = GraphConfig::builder()
            .node_table("Account", "id")
            .rel_table("Transfer", "Account", "Account", "src", "dst")
            .build()
            .unwrap();
        let subms_engine = CypherEngine::new(subms_cfg, subms_sources, true)
            .await
            .unwrap();
        let le_query = "MATCH p = (a:Account)-[:Transfer*2..2]->(b:Account) \
                        WHERE all(i IN range(0, length(p) - 2) WHERE relationships(p)[i + 1].ts > relationships(p)[i].ts) \
                          AND to_epoch_ms(relationships(p)[length(p) - 1].ts) - to_epoch_ms(relationships(p)[0].ts) <= 86400000 \
                        RETURN count(*) AS paths";
        let subms_batch = subms_engine
            .execute(le_query, HashMap::new())
            .await
            .unwrap();
        assert_eq!(int_column(&subms_batch, "paths"), vec![1]);
    }

    /// The span pushed into the walk keeps every path that the `WHERE` accepts, at and next to
    /// the bound, for each column type `date_part('epoch', ...)` reads.
    #[tokio::test]
    async fn epoch_seconds_span_pushdown_matches_post_filter_semantics() {
        use arrow_array::{
            ArrayRef, Date32Array, TimestampMicrosecondArray, TimestampMillisecondArray,
            TimestampNanosecondArray, TimestampSecondArray,
        };
        let day = 86_400i64;
        // Each pair of values is one two-hop path. A real timestamp makes Float64 round.
        let start = 1_700_000_000i64;
        let around = |per_second: i64| {
            [-1, 0, 1]
                .iter()
                .flat_map(|d| [start * per_second + 1, (start + day) * per_second + 1 + d])
                .chain([start * per_second, (start + 3 * day) * per_second])
                .collect::<Vec<_>>()
        };
        let columns: Vec<ArrayRef> = vec![
            Arc::new(TimestampSecondArray::from(around(1))),
            Arc::new(TimestampMillisecondArray::from(around(1_000))),
            Arc::new(TimestampMicrosecondArray::from(around(1_000_000))),
            Arc::new(TimestampNanosecondArray::from(around(1_000_000_000))),
            Arc::new(Date32Array::from(vec![10, 11, 10, 12, 10, 13, 10, 10])),
        ];
        for ts in columns {
            let data_type = ts.data_type().clone();
            let accounts = RecordBatch::try_from_iter([(
                "id",
                Arc::new(Int64Array::from_iter_values(0..12)) as ArrayRef,
            )])
            .unwrap();
            // Path k runs 3k -> 3k + 1 -> 3k + 2.
            let src: Vec<i64> = (0..4).flat_map(|k| [3 * k, 3 * k + 1]).collect();
            let dst: Vec<i64> = src.iter().map(|id| id + 1).collect();
            let transfers = RecordBatch::try_from_iter([
                ("src", Arc::new(Int64Array::from(src)) as ArrayRef),
                ("dst", Arc::new(Int64Array::from(dst)) as ArrayRef),
                ("ts", ts),
            ])
            .unwrap();
            let config = GraphConfig::builder()
                .node_table("Account", "id")
                .rel_table("Transfer", "Account", "Account", "src", "dst")
                .build()
                .unwrap();
            let sources = HashMap::from([
                (
                    "Account".to_string(),
                    EngineSource::from_batches(accounts.schema(), vec![accounts]),
                ),
                (
                    "Transfer".to_string(),
                    EngineSource::from_batches(transfers.schema(), vec![transfers]),
                ),
            ]);
            let engine = CypherEngine::new(config, sources, true).await.unwrap();
            for op in ["<", "<="] {
                let run = |bound: &str| {
                    let query = format!(
                        "MATCH p = (a:Account)-[:Transfer*2..2]->(b:Account) \
                         WHERE all(i IN range(0, length(p) - 2) WHERE relationships(p)[i + 1].ts > relationships(p)[i].ts) \
                           AND date_part('epoch', last(relationships(p)).ts) - date_part('epoch', head(relationships(p)).ts) {op} {bound} \
                         RETURN a.id AS id ORDER BY id"
                    );
                    let engine = &engine;
                    async move {
                        let batch = engine.execute(&query, HashMap::new()).await.unwrap();
                        int_column(&batch, "id")
                    }
                };
                // A bound that is not an integer literal is never pushed down.
                let pushed = run("86400").await;
                assert_eq!(pushed, run("(86400 + 0)").await, "{data_type} {op}");
                assert!(pushed.contains(&0) || op == "<", "{data_type} {op}");
                assert!(!pushed.contains(&9), "{data_type} {op}");
            }
        }
    }

    /// `SqlEngine::execute_stream` streams batches lazily, supports early drop, preserves
    /// schema on empty results, and enforces the same read-only checks as `execute`.
    #[tokio::test]
    async fn sql_execute_stream_streams_and_rejects_writes() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("knows").display().to_string();
        let edges: Vec<(i64, i64)> = (0..20_000).map(|i| (i, i + 1)).collect();
        write_knows(&path, &edges, WriteMode::Create).await;
        let knows = EngineSource::open_lance(&path, None, HashMap::new())
            .await
            .unwrap();
        let engine = SqlEngine::new(HashMap::from([("KNOWS".to_string(), knows)]))
            .await
            .unwrap();

        // Full stream returns all rows matching execute().
        let mut stream = engine
            .execute_stream("SELECT src, dst FROM knows", HashMap::new())
            .await
            .unwrap();
        assert_eq!(stream.schema().fields().len(), 2);
        let mut total_rows = 0usize;
        let mut batch_count = 0usize;
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            total_rows += batch.num_rows();
            batch_count += 1;
        }
        assert_eq!(total_rows, 20_000);
        assert!(batch_count > 1);

        // Dropping the stream after the first batch cancels remaining work cleanly.
        let mut early = engine
            .execute_stream("SELECT src, dst FROM knows", HashMap::new())
            .await
            .unwrap();
        let first = early.next().await.unwrap().unwrap();
        assert!(first.num_rows() > 0 && first.num_rows() < 20_000);
        drop(early);

        // Empty result still exposes the output schema.
        let empty = engine
            .execute_stream("SELECT dst FROM knows WHERE src < 0", HashMap::new())
            .await
            .unwrap();
        assert_eq!(empty.schema().field(0).name(), "dst");
        let empty_rows: usize = empty
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .iter()
            .map(RecordBatch::num_rows)
            .sum();
        assert_eq!(empty_rows, 0);

        // Read-only and graph-required checks run before returning a stream.
        for query in [
            "CREATE TABLE t AS SELECT 1",
            "COPY knows TO '/tmp/knows.parquet'",
            "INSERT INTO knows VALUES (9, 9)",
            "SET datafusion.execution.batch_size = 1",
            "SELECT * FROM GRAPH_TABLE (MATCH (a:Person) COLUMNS (a.id))",
        ] {
            assert!(
                engine.execute_stream(query, HashMap::new()).await.is_err(),
                "{query}"
            );
        }
    }

    /// `SqlEngine::execute_stream` shares the template cache, parameter binding and
    /// `GRAPH_TABLE` CSR execution with `execute`, and survives `checkout_latest()`.
    #[tokio::test]
    async fn sql_execute_stream_uses_templates_graph_table_and_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let engine = Arc::new(lance_graph_engine(dir.path(), true).await);
        let sql_engine = SqlEngine::from_engine(engine.clone());
        let cached = || engine.snapshot().sql_plans.0.lock().unwrap().len();
        let sql = "SELECT g.b FROM GRAPH_TABLE (
                       MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.id = $start
                       COLUMNS (b.id AS b)
                   ) g WHERE g.b <> $skip ORDER BY g.b";

        for (start, skip, expected) in [(1, 0, vec![2, 4]), (2, 3, vec![5])] {
            let values = params(&[("start", start.into()), ("skip", skip.into())]);
            let batches: Vec<RecordBatch> = sql_engine
                .execute_stream(sql, values)
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            let got: Vec<i64> = batches.iter().flat_map(|b| int_column(b, "b")).collect();
            assert_eq!(got, expected);
            assert_eq!(cached(), 1);
        }

        // Open stream stays valid across checkout_latest().
        let stream = sql_engine
            .execute_stream(sql, params(&[("start", 8.into()), ("skip", 9.into())]))
            .await
            .unwrap();
        sql_engine.checkout_latest().await.unwrap();
        let batches: Vec<RecordBatch> = stream.try_collect().await.unwrap();
        let got: Vec<i64> = batches.iter().flat_map(|b| int_column(b, "b")).collect();
        assert_eq!(got, vec![1]);

        assert!(sql_engine
            .execute_stream(sql, params(&[("start", 1.into())]))
            .await
            .is_err());
    }

    #[test]
    fn compute_coverage_clamps_and_omits_missing_or_zero_rows() {
        let node_rows: HashMap<String, usize> = [
            ("comment".to_string(), 200),
            ("post".to_string(), 50),
            ("empty".to_string(), 0),
        ]
        .into();
        let inputs = [
            CoverageInputs {
                rel_type: "replyofpost".to_string(),
                source_label: Some("Comment".to_string()),
                distinct_src: Some(100),
                target_label: Some("Post".to_string()),
                // Dangling/duplicate ids exceed node count -> clamped to 1.0.
                distinct_dst: Some(80),
            },
            CoverageInputs {
                rel_type: "hasempty".to_string(),
                source_label: Some("Empty".to_string()),
                distinct_src: Some(10),
                target_label: Some("Missing".to_string()),
                distinct_dst: Some(5),
            },
            CoverageInputs {
                rel_type: "unlabeled".to_string(),
                source_label: None,
                distinct_src: Some(10),
                target_label: Some("Post".to_string()),
                distinct_dst: None,
            },
        ];
        let coverage = compute_coverage(&node_rows, inputs.iter());
        assert_eq!(coverage.get(&("replyofpost".to_string(), true)), Some(&0.5));
        assert_eq!(
            coverage.get(&("replyofpost".to_string(), false)),
            Some(&1.0)
        );
        assert_eq!(coverage.len(), 2);
    }

    #[tokio::test]
    async fn unnamed_fixed_length_match_preserves_parallel_edges() {
        let config = GraphConfig::builder()
            .node_table("Account", "id")
            .rel_table("S", "Account", "Account", "src", "dst")
            .rel_table("T", "Account", "Account", "src", "dst")
            .build()
            .unwrap();
        let make = |cols: &[(&str, &[i64])]| {
            let fields: Vec<Field> = cols
                .iter()
                .map(|(n, _)| Field::new(*n, DataType::Int64, false))
                .collect();
            let arrays: Vec<arrow::array::ArrayRef> = cols
                .iter()
                .map(|(_, v)| Arc::new(Int64Array::from(v.to_vec())) as arrow::array::ArrayRef)
                .collect();
            EngineSource::Arrow(
                RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap(),
            )
        };
        let sources = HashMap::from([
            ("Account".to_string(), make(&[("id", &[1, 2])])),
            ("S".to_string(), make(&[("src", &[1]), ("dst", &[1])])),
            ("T".to_string(), make(&[("src", &[1, 1]), ("dst", &[2, 2])])),
        ]);
        for use_csr in [false, true] {
            let engine = CypherEngine::new(config.clone(), sources.clone(), use_csr)
                .await
                .unwrap();
            let tri = engine
                .execute(
                    "MATCH (a:Account)-[:S]->(c:Account), (c)-[:T]->(b:Account), \
                     (a)-[:T]->(b) RETURN count(*) AS n",
                    HashMap::new(),
                )
                .await
                .unwrap();
            assert_eq!(int_column(&tri, "n"), vec![2], "triangle use_csr={use_csr}");

            let back = engine
                .execute(
                    "MATCH (a:Account {id: 1})-[:T]->(b:Account)<-[:T]-(a) RETURN count(*) AS n",
                    HashMap::new(),
                )
                .await
                .unwrap();
            assert_eq!(
                int_column(&back, "n"),
                vec![2],
                "parallel back use_csr={use_csr}"
            );
        }
    }

    #[tokio::test]
    async fn endpoint_count_exclusion_matches_non_csr_and_falls_back_when_needed() {
        let config = GraphConfig::builder()
            .node_table("Account", "id")
            .rel_table("S", "Account", "Account", "src", "dst")
            .rel_table("T", "Account", "Account", "src", "dst")
            .build()
            .unwrap();
        let make = |cols: &[(&str, &[i64])]| {
            let fields: Vec<Field> = cols
                .iter()
                .map(|(n, _)| Field::new(*n, DataType::Int64, false))
                .collect();
            let arrays: Vec<arrow::array::ArrayRef> = cols
                .iter()
                .map(|(_, v)| Arc::new(Int64Array::from(v.to_vec())) as arrow::array::ArrayRef)
                .collect();
            EngineSource::Arrow(
                RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap(),
            )
        };
        // Graph with:
        // - 3 parallel self-loops (1->1) with weights w=1, 2, 3
        // - 2 parallel directed edges (1->2) with w=1, 2
        // - 1 opposite edge (2->1) with w=2
        // - 1 edge (2->3) with w=1
        // - S self-loop (1->1) and (1->2)
        let sources = HashMap::from([
            ("Account".to_string(), make(&[("id", &[1, 2, 3])])),
            ("S".to_string(), make(&[("src", &[1, 1]), ("dst", &[1, 2])])),
            (
                "T".to_string(),
                make(&[
                    ("src", &[1, 1, 1, 1, 1, 2, 2]),
                    ("dst", &[1, 1, 1, 2, 2, 1, 3]),
                    ("w", &[1, 2, 3, 1, 2, 2, 1]),
                ]),
            ),
        ]);

        let csr_engine = CypherEngine::new(config.clone(), sources.clone(), true)
            .await
            .unwrap();
        let join_engine = CypherEngine::new(config, sources, false).await.unwrap();

        // 1. Queries that MUST use `exclude_endpoints` (no edge_occ materialized).
        let endpoint_queries = [
            // Closing triangle with self-loop a==c and parallel T edges
            "MATCH (a:Account)-[:S]->(c:Account), (a)-[:T]->(b:Account), (c)-[:T]->(b) \
             RETURN count(*) + 0 AS n",
            // Directed 2-hop chain with parallel self-loops
            "MATCH (a:Account)-[:T]->(b:Account)-[:T]->(c:Account) RETURN count(*) + 0 AS n",
            // Directed 3-hop chain (comma-separated so it uses distinct_relationships, not PathMatch;
            // keep c and d alive so their ids stay in hop 3's input schema)
            "MATCH (a:Account)-[:T]->(b:Account), (b)-[:T]->(c:Account), (c)-[:T]->(d:Account) \
             RETURN count(c.id + d.id) + 0 AS n",
            // Undirected 2-hop with parallel edges, 1->2 + 2->1, and self-loops
            "MATCH (a:Account)-[:T]-(b:Account)-[:T]-(c:Account) RETURN count(*) + 0 AS n",
            // Shared-source 2-hop (IC6 shape)
            "MATCH (a:Account)-[:T]->(b:Account), (a)-[:T]->(c:Account) RETURN count(*) + 0 AS n",
        ];
        for query in endpoint_queries {
            let plan = csr_engine.explain(query, HashMap::new()).await.unwrap();
            let physical = plan
                .split("physical_plan")
                .nth(1)
                .expect("explain must include physical_plan");
            assert!(
                physical.contains("exclude_endpoints=["),
                "expected exclude_endpoints in physical plan for {query}:\n{plan}"
            );
            assert!(
                !physical.contains("__lance_csr_edge_occ__"),
                "expected no edge_occ column in physical plan for {query}:\n{plan}"
            );
            let got = csr_engine.execute(query, HashMap::new()).await.unwrap();
            let want = join_engine.execute(query, HashMap::new()).await.unwrap();
            assert_eq!(
                int_column(&got, "n"),
                int_column(&want, "n"),
                "mismatch for {query}"
            );
        }

        // 2. Queries that MUST fall back to physical edge_occ (NOT exclude_endpoints):
        //    mixed directed+undirected and relationship property filters.
        let fallback_queries = [
            "MATCH (a:Account)-[:T]-(b:Account)-[:T]->(c:Account) RETURN count(*) + 0 AS n",
            "MATCH (a:Account)-[r1:T]->(b:Account)-[r2:T]->(c:Account) \
             WHERE r1.w <> 2 AND r2.w = 2 RETURN count(*) + 0 AS n",
        ];
        for query in fallback_queries {
            let plan = csr_engine.explain(query, HashMap::new()).await.unwrap();
            assert!(
                !plan.contains("exclude_endpoints=["),
                "expected fallback to physical edge_occ for {query}:\n{plan}"
            );
            let got = csr_engine.execute(query, HashMap::new()).await.unwrap();
            let want = join_engine.execute(query, HashMap::new()).await.unwrap();
            assert_eq!(
                int_column(&got, "n"),
                int_column(&want, "n"),
                "mismatch for {query}"
            );
        }
    }

    #[tokio::test]
    async fn sql_engine_supports_contains_tokens() {
        use arrow_array::StringArray;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("text", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![0, 1, 2, 3, 4, 5, 6, 7])),
                Arc::new(StringArray::from(vec![
                    Some("archive"),
                    Some("the archive room"),
                    Some("archived"),
                    Some("Archive"),
                    Some("archive,archive!"),
                    Some("café archive"),
                    Some(""),
                    None,
                ])),
            ],
        )
        .unwrap();
        let engine = SqlEngine::new(HashMap::from([(
            "documents".to_string(),
            EngineSource::Arrow(batch),
        )]))
        .await
        .unwrap();

        let got = engine
            .execute(
                "SELECT id FROM documents WHERE contains_tokens(text, 'archive') ORDER BY id",
                HashMap::new(),
            )
            .await
            .unwrap();
        assert_eq!(int_column(&got, "id"), vec![0, 1, 4, 5]);

        let sql = "SELECT id FROM documents WHERE contains_tokens(text, $q) ORDER BY id";
        let expected_cases = [
            ("archive", vec![0, 1, 4, 5]),
            ("Archive", vec![3]),
            ("café", vec![5]),
            ("archive archive", vec![0, 1, 4, 5]),
            ("", vec![0, 1, 2, 3, 4, 5, 6]),
        ];
        for (term, expected) in expected_cases {
            let params = HashMap::from([("q".to_string(), JsonValue::String(term.to_string()))]);
            let res = engine.execute(sql, params.clone()).await.unwrap();
            assert_eq!(int_column(&res, "id"), expected, "term={term:?}");

            let batches: Vec<RecordBatch> = engine
                .execute_stream(sql, params)
                .await
                .unwrap()
                .try_collect()
                .await
                .unwrap();
            let stream_ids: Vec<i64> = batches.iter().flat_map(|b| int_column(b, "id")).collect();
            assert_eq!(stream_ids, expected, "stream term={term:?}");
        }

        let null_res = engine
            .execute(sql, HashMap::from([("q".to_string(), JsonValue::Null)]))
            .await
            .unwrap();
        assert!(int_column(&null_res, "id").is_empty());

        let plan = engine
            .explain(
                "SELECT count(*) FROM documents WHERE contains_tokens(text, 'archive')",
                HashMap::new(),
            )
            .await
            .unwrap();
        assert!(plan.contains("contains_tokens"), "unexpected plan:\n{plan}");

        let err = engine
            .execute(
                "CREATE TABLE t AS SELECT * FROM documents WHERE contains_tokens(text, 'archive')",
                HashMap::new(),
            )
            .await;
        assert!(err.is_err());
    }
}
