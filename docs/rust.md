# Using lance-csr from Rust

lance-csr is a Rust library first. The Python package is a thin wrapper around the same engine, so everything
on the other pages (the [graph schema](graph-schema.md), the [supported Cypher](cypher.md#supported-cypher),
the [CSR index](csr.md) and [version pinning](lance.md)) applies to Rust too. This page covers what's
different: installing the crate, the async API, and the Rust types.

!!! info "Rust API reference"

    Every public Rust type and function is documented on docs.rs under
    [`lance-csr`](https://docs.rs/lance-csr), including `DirNamespace` and the catalog types, which
    used to live in a separate `lance-csr-catalog` crate.

Every Rust snippet on this page comes from
[`examples/embedded_query.rs`](https://github.com/hyperdimensionalcomputingai/lance-csr/blob/main/crates/lance-csr/examples/embedded_query.rs),
which CI compiles and runs. Run it yourself from a checkout:

```bash
cargo run -p lance-csr --example embedded_query
```

## Install

The engine is published on crates.io as `lance-csr`:

```bash
cargo add lance-csr
```

Building it needs `protoc`, the Protocol Buffers compiler, for Lance's dependencies (see
[Contributing](contributing.md)). The engine is async, so your program also needs a runtime such as
[Tokio](https://tokio.rs/).

!!! warning "Use the same Lance, DataFusion and Arrow versions"

    lance-csr builds on specific major versions of `lance`, `datafusion` and `arrow`, listed in its
    [`Cargo.toml`](https://github.com/hyperdimensionalcomputingai/lance-csr/blob/main/crates/lance-csr/Cargo.toml)
    and moved forward as those projects release. If your program also uses those crates, for example to open
    datasets or read results, depend on the same major versions. Otherwise their types
    (`Dataset`, `RecordBatch`) won't match lance-csr's.

## Build an engine

`CypherEngine` is the same engine as in Python. It registers your datasets once, optionally builds the CSR,
and serves many queries:

```rust
--8<-- "crates/lance-csr/examples/embedded_query.rs:engine"
```

Cypher queries use `[:KNOWS]` and `type(r)` returns `KNOWS`. The last argument of `rel_table_with_table` names
the dataset `friend_edges`, so the `sources` map supplies the edges under that key.

With `None`, the relationship type supplies the dataset name. `rel_table` is the shorter form for that case: use
`.rel_table("KNOWS", "Person", "Person", "src_id", "dst_id")` and supply the edges under `"KNOWS"`.

A type that connects [several pairs of node tables](graph-schema.md#several-pairs) is registered once per pair,
each with its own dataset:

```rust
--8<-- "crates/lance-csr/examples/embedded_query.rs:several_pairs"
```

Each input is an `EngineSource`:

`EngineSource::open_lance(uri, version, storage_options)`
:   Opens a Lance dataset, pinned to `version` (`None` means the latest). The dataset is read lazily as
    queries need it, and `storage_options` are kept so `checkout_latest()` can reopen it with the same credentials.
    See [Lance datasets](lance.md).

`EngineSource::open_namespace_table(namespace, table_id, version)`
:   Opens one table (including multi-component hierarchical `table_id`s) through an `Arc<dyn LanceNamespace>`,
    preserving catalogue-managed versioning (`managed_versioning = true`), version pinning, automatic renewal
    of expiring vended credentials, and per-open caller isolation. Retains the namespace client so
    `checkout_latest()` re-describes the table. Use `EngineSource::open_namespace_arc(namespace, &config)`
    to open every table in a `GraphConfig` the same way. The older borrowed `EngineSource::open_namespace`
    remains for static, unmanaged namespaces such as `DirNamespace`, and rejects `managed_versioning = true`
    or expiring credentials (`expires_at_millis`) with a `ConfigError`. See
    `cargo run -p lance-csr --example namespace_lazy_lance`.

`EngineSource::Arrow(batch)`
:   An in-memory Arrow `RecordBatch`. It never changes; build a new engine to replace it.

The third argument of `CypherEngine::new` is `use_csr`. With `true`, relationship types with integer endpoints
get [CSR adjacencies](csr.md) and node labels with unique integer ids get a node index, exactly as with
`use_csr=True` in Python. `CypherEngine::with_target_partitions(config, sources, use_csr, Some(n))` also sets
DataFusion's query partition target (1 to 1024), like `target_partitions=` in Python; see
[Query parallelism](running-queries.md#query-parallelism). `CypherEngine::with_options(config, sources, options)` takes every
setting at once as an `EngineOptions` (in `lance_csr::engine`), including `persist_csr`, a `PersistCsr` that
[loads and stores the CSR](csr.md#storing-the-csr) as in Python: `Off`, `Load` (`"load"`) or `LoadAndStore`
(`True`).

## Run queries

`execute` returns the whole result as one `RecordBatch`. Parameters are a `HashMap` of `serde_json::Value`s,
one per `$name` in the query; pass `HashMap::new()` when there are none:

```rust
--8<-- "crates/lance-csr/examples/embedded_query.rs:query"
```

The other query methods take the same arguments:

| Method | Returns |
| --- | --- |
| `execute(query, params)` | `RecordBatch`, the whole result |
| `execute_stream(query, params)` | DataFusion `SendableRecordBatchStream`, computed as you poll it; see [streaming](lance.md#streaming-large-results); `SqlEngine` has it too |
| `explain(query, params)` | `String`, the logical and physical plans |
| `explain_analyze(query, params)` | `String`, the plans after running the query, with each physical operator's metrics; `SqlEngine` has it too |
| `execute_with_vector_rerank(query, &vector_search)` | `RecordBatch`, reranked by a [`VectorSearch`](vector-search.md) |

Each query runs on the snapshot that was current when it started.

## Pick up new writes

`checkout_latest()` moves every Lance dataset to its latest version and updates the CSR, applying the new edges as a
delta when it can (see [Keeping the CSR current](csr.md#keeping-the-csr-current)):

```rust
--8<-- "crates/lance-csr/examples/embedded_query.rs:checkout_latest"
```

`csr_stats()` and `node_index_stats()` return the same fields as in Python, as `CsrStats` and `NodeIndexStats`
structs keyed by relationship type and node label. A type with several node table pairs has one `CsrStats` per
pair, keyed `TYPE (dataset)`. `dataset_versions()` gives the pinned version of each Lance
dataset.

## Errors

Every method returns `lance_csr::Result<T>`, whose error is `GraphError`. The Python package raises a
different exception depending on the variant:

| `GraphError` variant | Meaning | Python exception |
| --- | --- | --- |
| `ParseError` | The Cypher text doesn't parse. The message gives the line and column where parsing stopped and what was expected there, and `position` holds the byte offset | `ValueError` |
| `ConfigError` | Bad graph configuration, no datasets, or a configured column is missing | `ValueError` |
| `PlanError`, `InvalidPattern` | The query can't be planned against the configuration | `ValueError` |
| `UnsupportedFeature` | Valid Cypher that lance-csr doesn't support | `NotImplementedError` |
| `UnsupportedClause` | A write clause (`CREATE`, `SET`, `DELETE` and so on) or `CALL`. `clause` names it, and `line` and `column` give its position | `NotImplementedError` |
| `ExecutionError`, `DataFusion`, `LanceCore`, `Arrow` | Opening, scanning or executing failed | `RuntimeError` |

## Async runtimes and cancellation

- Building the CSR in the constructors, `checkout_latest()` and `optimize_csr()` is CPU-heavy work inside an
  async function, so it holds a runtime worker thread until it finishes. In an application with its own runtime
  (a desktop or web backend), run those calls with `tokio::task::spawn_blocking` so other tasks keep running.
- Dropping a query's future, or the stream from `execute_stream`, cancels the rest of that query.

## Timeouts

`lance_csr::query::with_execution_deadline` runs a query with a cooperative deadline, the same mechanism behind
Python's `timeout=`. Inside it, nested-loop joins (joins with non-equality conditions) check the deadline while
evaluating candidates and fail with a `Query timeout exceeded` error, even when no rows match, and cross joins
yield to the runtime between batches. Yielding only lets a timer stop the work, and other operators aren't
checked, so also race the query against the same deadline with `tokio::time::timeout_at`:

```rust
--8<-- "crates/lance-csr/examples/embedded_query.rs:timeout"
```

The deadline applies only to work inside the call; it isn't stored in the engine. A timed-out query surfaces as
`Err(Elapsed)` from `timeout_at`, or as an execution error from a join checkpoint; treat both as a timeout.

## Graph mappings and pinned snapshots

An application that keeps a graph as plain Lance tables, one per node label and relationship type, has to
record which table plays which role and which version of each table it read. The `mapping` module holds
both, in a JSON format that applications can store next to their tables or in a publication manifest:

- `GraphMapping` is the graph descriptor: per label, its table and key column, and per relationship type,
  its source and target columns and the node labels they point to. `validate()` checks what needs no
  table data: version 1, at least one node label, at most 64 node and relationship tables
  together, labels that are ASCII identifiers of at most 80 bytes, and one graph role per table. Labels are unique
  ignoring case, except that a relationship label may repeat for different pairs of node labels.
- `GraphSnapshot` pins each table, by `name`, to a `path` and Lance `version`, and carries the mapping.
  It ignores fields it doesn't know, so it reads a manifest that also lists row counts or schemas.

A relationship label that repeats connects [several pairs of node tables](graph-schema.md#several-pairs), and
each entry names the table of its pair:

```json
"edges": [
  {"label": "LOCATED_IN", "table": "person_located_in", "source": "src", "target": "dst",
   "sourceType": "Person", "targetType": "City"},
  {"label": "LOCATED_IN", "table": "company_located_in", "source": "src", "target": "dst",
   "sourceType": "Company", "targetType": "City"}
]
```

`open` keys each source by its label. The sources of a repeated relationship label are keyed by their table
names instead, so those names must differ, ignoring case, from the labels and from each other.

A relationship's `key` is optional (`Option<String>` in Rust). The engine reads only the source and target
columns, so leave `key` out when a relationship table has no ID column of its own. A key that is given must
name a scalar column. Node keys stay required. Applications decide how to identify relationships that have
no key and how to present parallel records.

`GraphSnapshot::open` opens each mapped table at its pinned version and returns the `GraphConfig` and
sources that `CypherEngine::new` takes. Building the configuration also checks the tables themselves: the
key, display and endpoint columns exist, keys are scalar, and each endpoint column has the type of the node
key it refers to.

```rust
use std::collections::HashMap;
use lance_csr::{CypherEngine, GraphSnapshot};

let snapshot: GraphSnapshot = serde_json::from_str(&manifest)?;
let (config, sources) = snapshot.open(&HashMap::new()).await?;
let engine = CypherEngine::new(config, sources, true).await?;
```

A relative `path` in a manifest is relative to wherever the application keeps its data, so resolve it
before calling `open`. To open one table at a pinned version without a mapping, use
`lance_csr::open_lance_dataset(uri, Some(version), &storage_options)`.

`CypherQuery::execute_with_namespace` and `EngineSource::open_namespace` (which builds the `sources` map for
`CypherEngine`) accept any Lance namespace, such as Lance's own `DirectoryNamespace` as well as
`DirNamespace`. They open each table at the version and with the storage options that the namespace's
`describe_table` returns, and at the latest version when it returns none, which is always the case for
`DirNamespace`. Give `DirNamespace` storage options with `with_storage_options`.

## Python and Rust side by side

| Python | Rust |
| --- | --- |
| `CypherEngine(config, datasets, use_csr=True)` | `CypherEngine::new(config, sources, true).await` |
| `lance.dataset(uri)` in `datasets` | `EngineSource::open_lance(uri, None, options).await` |
| a PyArrow table in `datasets` | `EngineSource::Arrow(batch)` |
| `engine.execute(query, params)` → `pyarrow.Table` | `engine.execute(query, params).await` → `RecordBatch` |
| `engine.execute_batches(...)` → `RecordBatchReader` | `engine.execute_stream(...).await` → stream |
| `engine.checkout_latest()` | `engine.checkout_latest().await` |
| `engine.optimize_datasets(cleanup_older_than)` | `engine.optimize_datasets(cleanup_older_than).await` |
| `engine.optimize_csr()` | `engine.optimize_csr().await` |
| `engine.delete_stored_csr()` → `int` | `engine.delete_stored_csr().await` → `usize` |
| `engine.export_graph(...)`, `export_subgraph(...)` | `engine.export_graph(...).await`, `export_subgraph(...).await` → `GraphExport` |
| `engine.write_node_column(...)` | `engine.write_node_column(&export, col, &values, overwrite).await` |
| `engine.explain(query, analyze=True)` | `engine.explain_analyze(query, params).await` |
| `engine.execute(query, timeout=2.0)` | `timeout_at(deadline, with_execution_deadline(Some(deadline), engine.execute(...)))` |
| `CypherEngine(..., target_partitions=4)` | `CypherEngine::with_target_partitions(config, sources, use_csr, Some(4)).await` |
| `CypherEngine(..., persist_csr=True)` | `CypherEngine::with_options(config, sources, EngineOptions { use_csr: true, persist_csr: PersistCsr::LoadAndStore, ..Default::default() }).await` |
| `CypherEngine(..., persist_csr="load")` | The same, with `persist_csr: PersistCsr::Load` |
| `engine.csr_stats()` → `dict` | `engine.csr_stats()` → `HashMap<String, CsrStats>` |
| `ValueError`, `RuntimeError`, ... | `GraphError` variants |

`CypherQuery` (one query over in-memory batches), `SqlEngine` (with `SqlEngine::from_engine(Arc<CypherEngine>)`), `SqlQuery`
and `DirNamespace` also exist in Rust. The
[API documentation on docs.rs](https://docs.rs/lance-csr) lists every type and method.

## Performance

The engine code is the same whichever language calls it. The [benchmarks](benchmarks.md) were all measured
through the Python package; there are no separate Rust benchmark results.
