<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/brand/desktop-dark-1016.png">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/brand/desktop-light-1016.png">
    <img src="docs/assets/brand/desktop-light-1016.png" alt="lance-csr" width="340">
  </picture>
</h1>

**Fast graph queries on Lance**

[![License: Apache 2.0](https://img.shields.io/badge/license-Apache%202.0-blue?style=for-the-badge)](LICENSE)
[![crates.io](https://img.shields.io/crates/v/lance-csr?logo=rust&style=for-the-badge)](https://crates.io/crates/lance-csr)
[![PyPI](https://img.shields.io/pypi/v/lance-csr?logo=pypi&logoColor=white&style=for-the-badge)](https://pypi.org/project/lance-csr/)
[![npm](https://img.shields.io/npm/v/lance-csr?logo=npm&logoColor=white&style=for-the-badge)](https://www.npmjs.com/package/lance-csr)

[Documentation](https://lance-csr.hdclabs.ai/) · [Examples](examples/README.md) ·
[Releases](https://github.com/hyperdimensionalcomputingai/lance-csr/releases) · [Contributing](CONTRIBUTING.md)

lance-csr is a graph query engine for [Lance](https://lance.org/) datasets and Arrow tables. It supports a
read-only subset of [openCypher](https://lance-csr.hdclabs.ai/cypher/) and read-only
[SQL](https://lance-csr.hdclabs.ai/sql/) queries. Built in Rust on Apache DataFusion, it ships with Python
and Node.js bindings. It's a fork of [lance-graph](https://github.com/lance-format/lance-graph) and a research
test bed for making multi-hop graph traversal fast with CSR indexes and DataFusion.

Compressed sparse row (CSR) is a compact adjacency format from the sparse-matrix literature. Each node's
neighbours sit in one contiguous slice of an array, and a second array of offsets says where each slice starts.
That lets the engine find a node's neighbours with an array lookup. Embedded graph databases such as
[Kùzu](https://github.com/kuzudb/kuzu) and [LadybugDB](https://github.com/LadybugDB/ladybug) store their
relationships this way. lance-csr builds the same structure over your existing relationship tables.

## Goals

- **Provide a fast, lightweight and portable query engine.** Run graph queries inside your process on a single
  machine, with no server to operate.
- **Enable multimodal knowledge graphs.** Lance stores images, video, audio and other media alongside vectors and
  structured columns. lance-csr traverses those same datasets without copying the data into a separate graph database.
- **Push the limits of DataFusion for graph traversal.** We want to find out how far DataFusion's execution engine
  can go in powering multi-hop graph traversal, an area with little open-source work so far.

> [!NOTE]
> Distributed execution across multiple machines is **out of scope**, and issues and pull requests that target it
> will be closed. If you need to distribute graph queries or graph algorithms across a cluster, that's the kind
> of engine we're building at HDC Labs. [Reach out to us](https://hyperdimensionalcomputing.ai/contact/) to learn more.

## Features

- **[Cypher](https://lance-csr.hdclabs.ai/cypher/).** Use `OPTIONAL MATCH`, variable-length paths, `shortestPath`,
  comprehensions, `$parameters` and more. Write clauses and `CALL` are unsupported.
- **[CSR traversal](https://lance-csr.hdclabs.ai/csr/#which-hops-use-it).** With `use_csr=True`, eligible hops
  use the index. Use integer node IDs and relationship endpoints: signed integers up to `int64`, or unsigned up to
  `uint32`. Hops with string or `uint64` endpoints
  or inline relationship property maps fall back to joins. Set `persist_csr=True` on Lance datasets to reuse
  the index across restarts.
- **[Lance snapshots](https://lance-csr.hdclabs.ai/lance/).** `CypherEngine` reads each dataset lazily at a pinned
  version. Call `checkout_latest()` to pick up new writes and refresh the indexes incrementally when possible.
- **[LanceDB tables](https://lance-csr.hdclabs.ai/lance/#directory-namespaces).** Point `DirNamespace` at a local
  or object-store directory to open Lance datasets by name, including tables created by LanceDB.
- **[SQL](https://lance-csr.hdclabs.ai/sql/).** Run read-only SQL over the same tables and match graph patterns
  inside SQL with `GRAPH_TABLE`.
- **[Streaming results](https://lance-csr.hdclabs.ai/running-queries/#streaming).** Both `CypherEngine` and
  `SqlEngine` can return Arrow batches as they become available with `execute_batches()` in Python.
- **[Vector search](https://lance-csr.hdclabs.ai/vector-search/).** Combine graph traversal with vector similarity
  filtering or reranking over the same data.
- **[Graph algorithms](#graph-algorithms-with-icebug).** Export a graph or subgraph, run algorithms locally
  with [icebug](https://github.com/Ladybug-Memory/icebug) and write node scores or community labels back to Lance.

## Install

### Python

Install lance-csr in a [uv](https://docs.astral.sh/uv/) project with Python 3.12 or later.

```bash
uv add lance-csr
```

uv installs PyArrow automatically. This is enough to query Arrow tables or open existing Lance datasets
by name with [`DirNamespace`](https://lance-csr.hdclabs.ai/lance/#directory-namespaces).

To write datasets with `lance.write_dataset()` or open them with `lance.dataset()`, add `pylance` as well.

```bash
uv add lance-csr pylance
```

Prebuilt wheels cover Linux x86-64 and aarch64 (glibc 2.28+), Apple Silicon (macOS 11+) and native Windows
x86-64. The x86-64 wheels require AVX2. To build from source, see [Python development](python/DEVELOPMENT.md).

### Rust

```bash
cargo add lance-csr
```

Building the crate requires `protoc`. See the [Rust guide](https://lance-csr.hdclabs.ai/rust/) for the async API.

### TypeScript and Node.js

```bash
npm install lance-csr apache-arrow@21
```

Use Node.js 22 or later. Prebuilt binaries cover Linux x86-64 and aarch64 (glibc 2.28+) and Apple Silicon
(macOS 11+). The x86-64 binary requires AVX2. On Windows, use WSL2. See the
[TypeScript guide](https://lance-csr.hdclabs.ai/typescript/).

## Examples

### Multi-hop traversal over Arrow tables

The easiest way to get a feel for lance-csr is to build a tiny graph from in-memory Arrow tables. Once that clicks,
you can point the same engine at Lance datasets on disk, which we'll do in the
[next example](#lazy-scans-over-lance-datasets).

Let's start with four people. Maya knows Nina and Omar, and Nina knows Pedro. Each person also has an age, which
we'll use to filter the results. Here's what the graph looks like:

```mermaid
flowchart LR
    maya["Maya<br/>age 29"] -- KNOWS --> nina["Nina<br/>age 32"]
    maya -- KNOWS --> omar["Omar<br/>age 27"]
    nina -- KNOWS --> pedro["Pedro<br/>age 35"]
    classDef person fill:#FDF1E7,stroke:#E87516,stroke-width:2px,color:#292929
    class maya,nina,omar,pedro person
    linkStyle default stroke:#E87516,stroke-width:2px
```

Now suppose we want to find everyone over 30 whom Maya can reach in one or two hops. We'll keep the people in a
`Person` table and the relationships in a `KNOWS` table, tell lance-csr how the two fit together, and then ask the
question in Cypher:

```python
import pyarrow as pa
from lance_csr import CypherEngine, GraphConfig

tables = {
    "Person": pa.table({
        "person_id": [1, 2, 3, 4],
        "name": ["Maya", "Nina", "Omar", "Pedro"],
        "age": [29, 32, 27, 35],
    }),
    "KNOWS": pa.table({"src_id": [1, 1, 2], "dst_id": [2, 3, 4]}),
}
config = (
    GraphConfig.builder()
    .node_table("Person", "person_id")
    .rel_table("KNOWS", "Person", "Person", "src_id", "dst_id")
    .build()
)
engine = CypherEngine(config, tables, use_csr=True)
query = """
    MATCH (maya:Person {name: 'Maya'})-[:KNOWS*1..2]->(p:Person)
    WHERE p.age > 30
    RETURN p.name AS name, p.age AS age
    ORDER BY name
"""
print(engine.execute(query).to_pylist())
# [{'name': 'Nina', 'age': 32}, {'name': 'Pedro', 'age': 35}]
```

Maya knows Nina and Omar directly, and she can reach Pedro through Nina, so all three are within two hops of her.
Omar is only 27, though, so the `WHERE` clause filters him out and we're left with Nina and Pedro.

It's the `GraphConfig` that tells lance-csr how to read these two ordinary tables as a graph.
`node_table("Person", "person_id")` says that each row of `Person` is a node, identified by its `person_id`.
`rel_table("KNOWS", "Person", "Person", "src_id", "dst_id")` says that each row of `KNOWS` is a relationship from
the person in `src_id` to the person in `dst_id`. The names `Person` and `KNOWS` are the ones you'll use in your
Cypher queries, and they need to match the keys of the `tables` dictionary.

### Lazy scans over Lance datasets

Arrow tables are a great way to get started, but they have to fit in memory. As your graph grows, you'll want to
keep it in Lance datasets on local disk or in object storage, and lance-csr can query those directly. It scans them
lazily, so each query reads only the columns and rows it needs instead of loading whole tables into memory first.

To try it, install `pylance` and write the two tables from the first example to disk. You only need to do this
once:

```python
import lance

lance.write_dataset(tables["Person"], "graph/Person.lance")
lance.write_dataset(tables["KNOWS"], "graph/KNOWS.lance")
```

Now we can open the same graph from disk, with the same `config` and the same query. `DirNamespace` looks for each
label or relationship type as a `<name>.lance` dataset in the directory, so `Person` is read from
`graph/Person.lance`. The directory could just as well be on object storage, such as `s3://bucket/graph`. Setting
`persist_csr=True` also saves the CSR index inside `graph/KNOWS.lance` the first time the graph is opened, so later
engines can load it rather than rebuild it from scratch:

```python
from lance_csr import DirNamespace

engine = CypherEngine(config, DirNamespace("graph"), use_csr=True, persist_csr=True)
print(engine.execute(query).to_pylist())
# [{'name': 'Nina', 'age': 32}, {'name': 'Pedro', 'age': 35}]
print(engine.csr_stats()["KNOWS"]["update"])  # build on the first run, loaded afterwards
```

### Graph algorithms with icebug

[icebug](https://github.com/Ladybug-Memory/icebug) is a general-purpose graph algorithms library and a fork of
[NetworKit](https://github.com/networkit/networkit), with a C++ core and Python bindings. Like Lance, icebug is
Arrow-native. That makes the handoff from lance-csr **zero-copy**. `export_graph()` builds the CSR arrays in Arrow,
and icebug's `Graph.fromCSR()` reads those same buffers directly.

You can run any algorithm icebug supports for your graph, from shortest paths and connected components to community
detection and centrality. Algorithms that modify the graph need an
[editable copy](https://lance-csr.hdclabs.ai/graph-algorithms/#running-algorithms-with-icebug).

Install icebug with `uv add icebug` (on macOS, run `brew install libomp` first). As an example, let's run PageRank
on the same graph. PageRank scores each person by the relationships that lead to them, and gives more weight to
those that come from highly ranked people:

```python
import icebug as ib

g = engine.export_graph()
graph = ib.Graph.fromCSR(
    n=g.num_nodes,
    directed=g.directed,
    out_indices=g.out_indices,
    out_indptr=g.out_indptr,
    in_indices=g.in_indices,
    in_indptr=g.in_indptr,
)
# Omar and Pedro have no outgoing relationships, so redistribute their rank across all nodes.
pagerank = ib.centrality.PageRank(
    graph, distributeSinks=ib.centrality.SinkHandling.DistributeSinks
)
for key, score in zip(g.node_keys, pagerank.run().scores()):
    print(key, round(score, 3))
```

`g.node_keys` maps each score back to its original `person_id`. Rank flows along the `KNOWS` relationships, so
Pedro (4), at the end of the longest path, comes out on top at 0.365. Nina (2) and Omar (3) tie at 0.235, and Maya
(1) ranks lowest at 0.165, since nobody in the graph knows her.

For more, see the [getting started guide](https://lance-csr.hdclabs.ai/getting-started/) and
[examples](examples/README.md).

## Benchmarks

We continually improve lance-csr's query planner and internals, and verify every change to them on three benchmark
suites before it merges, with tables held in memory and read lazily from Lance. The first two run the same queries
on lance-csr and other graph engines over the Graph Data Council's Social Network Benchmark (GDC SNB) SF1 dataset
(3.18M nodes, 17.3M relationships). Each repository includes the queries, expected answers and instructions for
reproducing the [results](https://lance-csr.hdclabs.ai/benchmarks/).

- [graph-benchmark-ldbc-complex](https://github.com/hyperdimensionalcomputingai/graph-benchmark-ldbc-complex)
  runs all 14 SNB Interactive complex read queries (IC1 to IC14).
- [graph-benchmark-ldbc](https://github.com/hyperdimensionalcomputingai/graph-benchmark-ldbc)
  runs 30 custom Cypher queries.
- The [local shape suite](python/benchmarks/shapes.py) varies query phrasing and hub degree on a generated synthetic
  graph to catch slowdowns the fixed GDC SNB workloads can miss.

These are independent measurements we assess ourselves, not officially endorsed GDC benchmark results.

## Contributing

Contributions within the [project's goals](#goals) are welcome from humans who understand the outputs of their
coding agents. Explain the problem your pull request solves. For a bug fix, include a regression test that fails
on `main`. For any claim about performance, compare your branch with `main` on all three suites in both
`memory` and `lazy` modes. See [CONTRIBUTING.md](CONTRIBUTING.md#what-evidence-each-change-needs) for the
evidence each change needs and how to run the benchmarks. If you're unsure whether an idea is suitable, please
open an issue first.

## Credits

lance-csr builds on the work of two open-source projects:

- The maintainers and contributors of [lance-graph](https://github.com/lance-format/lance-graph), who built the
  foundation lance-csr stands on: the Cypher parser, semantic analysis, the DataFusion planner, the graph
  configuration and the Python bindings. See [`NOTICE`](NOTICE) for the fork point.
- The contributors of [Apache DataFusion](https://github.com/apache/datafusion), whose query engine does much of
  the work here: planning, optimization and vectorized execution, which lance-csr extends with its CSR traversal
  operators.
