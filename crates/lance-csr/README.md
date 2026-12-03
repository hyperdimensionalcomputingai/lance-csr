# lance-csr

A Cypher graph query engine for [Lance](https://lance.org/) datasets, built on Apache DataFusion,
with a CSR (compressed sparse row) adjacency index for fast multi-hop traversal. It interprets Lance datasets or
Arrow tables as property graphs. The [lance-csr Python package](https://pypi.org/project/lance-csr/) wraps this
crate.

## Features

- Cypher query parsing and AST construction
- Graph configuration for mapping Lance tables to nodes and relationships
- Semantic validation with typed `GraphError` diagnostics
- Pluggable execution strategies (DataFusion planner by default, Lance Native placeholder)
- `CypherEngine`: register datasets once, optionally build the CSR, and serve many queries
- `SqlEngine`: SQL over the same datasets, with Cypher patterns inside a `GRAPH_TABLE` clause
- Lance datasets read lazily and pinned to a version until `checkout_latest()`
- Async query execution that returns Arrow `RecordBatch` results or a stream
- JSON-serializable parameter binding for reusable query templates
- Logical plan debugging via `CypherQuery::explain`

## Quick start

```rust
use std::collections::HashMap;
use lance_csr::{CypherEngine, EngineSource, GraphConfig};

let config = GraphConfig::builder()
    .node_table("Person", "id")
    .rel_table("KNOWS", "Person", "Person", "src_id", "dst_id")
    .build()?;
let sources = HashMap::from([
    ("Person".to_string(), EngineSource::open_lance("person.lance", None, HashMap::new()).await?),
    ("KNOWS".to_string(), EngineSource::open_lance("knows.lance", None, HashMap::new()).await?),
]);
let engine = CypherEngine::new(config, sources, true).await?;
let batch = engine
    .execute("MATCH (a:Person)-[:KNOWS]->(b) RETURN a.name, b.name", HashMap::new())
    .await?;
```

`examples/embedded_query.rs` is a complete program that writes two Lance datasets, queries them, and picks up a
new write with `checkout_latest()`:

```bash
cargo run -p lance-csr --example embedded_query
```

The [Rust guide](https://lance-csr.hdclabs.ai/rust/) covers the API, and the rest of the
[documentation](https://lance-csr.hdclabs.ai/) covers the graph schema, supported Cypher and the CSR index.
Building the crate needs `protoc` for Lance's dependencies.

For one query over in-memory batches, `CypherQuery` works without an engine:

```rust
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use lance_csr::{CypherQuery, ExecutionStrategy, GraphConfig};

let config = GraphConfig::builder()
    .node_table("Person", "person_id")
    .rel_table("KNOWS", "Person", "Person", "src_person_id", "dst_person_id")
    .build()?;

let schema = Arc::new(Schema::new(vec![
    Field::new("person_id", DataType::Int32, false),
    Field::new("name", DataType::Utf8, false),
    Field::new("age", DataType::Int32, false),
]));
let batch = RecordBatch::try_new(
    schema,
    vec![
        Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef,
        Arc::new(StringArray::from(vec!["Alice", "Bob"])) as ArrayRef,
        Arc::new(Int32Array::from(vec![29, 35])) as ArrayRef,
    ],
)?;

let mut tables = HashMap::new();
tables.insert("Person".to_string(), batch);

let query = CypherQuery::new("MATCH (p:Person) WHERE p.age > $min RETURN p.name")?
    .with_config(config)
    .with_parameter("min", 30);

let runtime = tokio::runtime::Runtime::new()?;
// Use default DataFusion-based execution
let result = runtime.block_on(query.execute(tables, None))?;
```

The query expects a `HashMap<String, RecordBatch>` keyed by the labels and relationship types referenced in the Cypher text. Each record batch should expose the columns configured through `GraphConfig` (ID fields, property fields, etc.). Relationship mappings also expect a batch keyed by the relationship type (for example `KNOWS`) that contains the configured source/target ID columns and any optional property columns.

## Configuring Graph Mappings

Graph mappings are declared with `GraphConfig::builder()`:

```rust
use lance_csr::{GraphConfig, NodeMapping, RelationshipMapping};

let config = GraphConfig::builder()
    .node_table("Person", "person_id")
    .rel_table("KNOWS", "Person", "Person", "src_person_id", "dst_person_id")
    .build()?;
```

For finer control, build `NodeMapping` and `RelationshipMapping` instances explicitly:

```rust
let person = NodeMapping::new("Person", "person_id")
    .with_properties(vec!["name".into(), "age".into()])
    .with_filter("kind = 'person'");

let knows = RelationshipMapping::new("KNOWS", "src_person_id", "dst_person_id")
    .with_properties(vec!["since".into()]);

let config = GraphConfig::builder()
    .with_node_mapping(person)
    .with_relationship_mapping(knows)
    .build()?;
```

`GraphConfig`'s mapping fields are private, so mappings are built only through `GraphConfigBuilder`,
which normalizes keys. Use `get_node_mapping(label)` and `get_relationship_mapping(type_name)` for
case-insensitive lookups. The iterators yield read-only `(normalized_key, mapping)` pairs in
unspecified order. For a relationship, the key is its dataset name. To name the dataset yourself,
use `rel_table_with_table`, which takes the name as an extra `Option<String>`, or set
`knows.table = Some("friend_edges".into())` on a mutable mapping before registration.
Supply the edges under `friend_edges` and query them as `[:KNOWS]`. Omitting `table` uses
the type name as the dataset name, including when reading an older serialized configuration.

Register a type once per pair of node tables to connect several pairs. Each pair reads its own
dataset, so at most one of them can leave out `table`.

## Executing Cypher Queries

- `CypherQuery::new` parses Cypher text into the internal AST.
- `with_config` attaches the graph configuration used for validation and execution.
- `with_parameter` / `with_parameters` bind JSON-serializable values that can be referenced as `$param` in the Cypher text.
- `execute` is asynchronous and returns an Arrow `RecordBatch`. Pass `None` to use the default DataFusion planner. `ExecutionStrategy::LanceNative` is reserved for future native execution support and currently errors.
- `explain` is asynchronous and returns a formatted string containing the graph logical plan alongside the DataFusion logical and physical plans.

All queries use the DataFusion planner for optimization and execution.

A builder (`CypherQueryBuilder`) is also available for constructing queries programmatically without parsing text.

## Supported Cypher

See [Supported Cypher](https://lance-csr.hdclabs.ai/cypher/#supported-cypher) in the documentation for the
clauses, patterns, expressions and functions the engine runs.

## Crate Layout

- `ast` – Cypher AST definitions.
- `parser` – Nom-based Cypher parser.
- `semantic` – Lightweight semantic checks on the AST.
- `logical_plan` – Builders for graph logical plans.
- `datafusion_planner` – DataFusion-based execution planning.
- `config` – Graph configuration types and builders.
- `engine` – `CypherEngine` and `SqlEngine`: cached snapshot, CSR adjacencies, `checkout_latest()`.
- `graph_table` – The `GRAPH_TABLE` clause and the `graph_table` table function.
- `query` – High level `CypherQuery` API and runtime.
- `csr_index`, `csr_expand` – The CSR adjacency index and the traversal operators that use it.
- `error` – `GraphError` and result helpers.
- `mapping` – `GraphMapping`, the JSON graph descriptor that maps labels to tables, and
  `GraphSnapshot`, which pins each table to a Lance version and opens them for `CypherEngine`.
- `namespace` – `DirNamespace`, a Lance namespace for a directory of datasets.
- `source_catalog` – `GraphSourceCatalog`, which resolves labels to DataFusion table sources.

Up to 0.7.1 the `namespace` and `source_catalog` types lived in a separate `lance-csr-catalog` crate.
They now live here, at the same root paths (`lance_csr::DirNamespace` and so on).

## Error Handling

Most APIs return `Result<T, GraphError>`. Errors include parsing failures, missing mappings, and execution issues surfaced from DataFusion.

## Constructing query ASTs directly

Prefer `CypherQuery::new` or the query builder when you do not need direct AST access. Pagination fields
now use `Option<ast::RowCount>`: wrap literal values with `RowCount::Literal(n)`, or use
`RowCount::Parameter(name)` before parameter substitution. AST struct literals also set
`union_branches: Vec::new()` for a single query. `UnionBranch` holds each following query and its `all`
flag; each branch has its own variable scope. Exhaustive matches on `LogicalOperator` must handle the
new `SingleRow` and `QueryUnion` variants. These are Rust source compatibility changes; Python method
signatures are unchanged by UNION.

Named ordinary paths add `PathPattern.variable`; set it to `None` in existing unnamed-path struct
literals, or `Some(name)` for `p = (a)-[:R]->(b)`. Shortest-path names still use
`ShortestPathSpec.variable`. `LogicalOperator::PathMatch` retains ordered node and relationship
records, so visitors must traverse its input and path pattern instead of treating a path value as a
length. The public `nodes(path)` result remains a list of integer keys; the Cypher guide describes the
separate Arrow record returned by a path value.

`CALL { ... }` subqueries, a Neo4j extension outside openCypher 9, were removed: drop match arms for
`ReadingClause::Call` and `LogicalOperator::{Apply, CallInput}`. A query that uses `CALL` now fails
with `GraphError::UnsupportedFeature`.

List folds add `ValueExpression::{Reduce, ListPredicate, LocalVariable}`. Update exhaustive matches
and visitors to traverse the input and body while respecting iterator and accumulator scope. Prefer
parsing Cypher text to construct these expressions: the parser marks local variable references so they
cannot accidentally bind to graph variables with the same name. These path and fold additions
also require updates from Rust consumers that construct ASTs or exhaustively match public enums.

## Testing

```bash
cargo test -p lance-csr
```

## Benchmarks

All published numbers were measured through the Python package; see the
[benchmarks page](https://lance-csr.hdclabs.ai/benchmarks/). Criterion micro-benchmarks live in the unpublished
`lance-csr-benches` crate.

## Python Bindings

See the Python package docs for setup and development:

- Python package README: `python/README.md`
- Runnable examples (from repo root): `examples/README.md`

## License

Apache-2.0. See `LICENSE` and `NOTICE`.
