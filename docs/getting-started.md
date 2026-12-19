# Getting started

This page takes you from an empty environment to a working graph query. You'll install lance-csr, describe a
small graph, and query it with Cypher.

## Install

lance-csr is published on PyPI as `lance-csr`. Use [uv](https://docs.astral.sh/uv/):

=== "In a uv project"

    ```bash
    uv add lance-csr
    ```

=== "For a single script"

    ```bash
    uv run --with lance-csr python your_script.py
    ```

=== "Wheels only, never compile"

    ```bash
    uv add lance-csr --no-build-package lance-csr
    ```

Prebuilt wheels cover **Linux x86-64 and aarch64** (glibc 2.28+: RHEL 8, Ubuntu 20.04 and later), **Apple Silicon**
(macOS 11+) and **Windows x86-64**, for **CPython 3.12, 3.13 and 3.14**. Installing a wheel needs no Rust
toolchain. On Windows you can also use lance-csr inside WSL2, where it installs the Linux wheel. Other platforms
build from the source distribution, which needs Rust and `protoc` (see [Contributing](contributing.md)).

The package depends only on `pyarrow>=14`, which uv installs for you. To write Lance datasets or query them on
disk, also add `pylance` (`uv add lance-csr pylance`); see [Lance datasets](lance.md).

!!! tip "Using Rust or TypeScript?"

    The same engine is on crates.io: run `cargo add lance-csr` and see [Using from Rust](rust.md). For
    Node.js, run `npm install lance-csr apache-arrow@21` and see [Using from TypeScript](typescript.md). The
    TypeScript tabs below show the same steps.

!!! note "Docs track the `main` branch"

    These pages describe the code on `main`, which can be ahead of the latest release on PyPI.

Check the install:

```python
import lance_csr

print(lance_csr.__version__)
```

## Your first graph

A graph in lance-csr is a set of ordinary tables plus a `GraphConfig` that says which tables are nodes,
which are relationships, and which columns link them. Here are people, the cities they live in, and who
knows whom:

=== "Python"

    ```python
    import pyarrow as pa

    datasets = {
        "Person": pa.table({
            "id": [1, 2, 3, 4],
            "name": ["Alice", "Bob", "Carol", "David"],
            "age": [28, 34, 29, 42],
        }),
        "City": pa.table({"id": [10, 20], "name": ["London", "Sydney"]}),
        "KNOWS": pa.table({"src": [1, 1, 2, 3], "dst": [2, 3, 4, 4]}),
        "LIVES_IN": pa.table({"src": [1, 2, 3, 4], "dst": [10, 10, 20, 20]}),
    }
    ```

=== "Rust"

    ```rust
    --8<-- "crates/lance-csr/examples/embedded_query.rs:gs_datasets"
    ```

=== "TypeScript"

    ```typescript
    --8<-- "nodejs/examples/getting_started.ts:gs_datasets"
    ```

Each key of `datasets` is a node label or relationship type. Now describe how they connect:

=== "Python"

    ```python
    from lance_csr import GraphConfig

    config = (
        GraphConfig.builder()
        .node_table("Person", "id")  # (1)!
        .node_table("City", "id")
        .rel_table("KNOWS", "Person", "Person", "src", "dst")  # (2)!
        .rel_table("LIVES_IN", "Person", "City", "src", "dst")
        .build()
    )
    ```

    1. A node table: the label `Person`, read from the dataset named `Person`, identified by its `id` column.
    2. A relationship table: `KNOWS` edges go from `Person` to `Person`; the `src` column holds the source
       node's `id` and `dst` the target's.

=== "Rust"

    ```rust
    --8<-- "crates/lance-csr/examples/embedded_query.rs:gs_config"
    ```

=== "TypeScript"

    ```typescript
    --8<-- "nodejs/examples/getting_started.ts:gs_config"
    ```

!!! tip "Use integer keys"

    Prefer integer node keys and integer `src`/`dst` columns, as shown here. String keys (including UUIDs) return
    the same results, but the [CSR index](#go-multi-hop-with-the-csr) and named path variables (`MATCH p = ...`)
    require integer keys. If your data uses UUIDs, add an integer ID column as the key and keep the UUID as a
    regular property. See [Key types and traversal performance](graph-schema.md#key-types-and-traversal-performance).

## Run a query

`CypherEngine` registers the datasets once and runs as many queries as you like against them:

=== "Python"

    ```python
    from lance_csr import CypherEngine

    engine = CypherEngine(config, datasets)

    result = engine.execute("""
        MATCH (p:Person)-[:LIVES_IN]->(c:City {name: 'London'})
        RETURN p.name AS name, p.age AS age
        ORDER BY age
    """)
    print(result.to_pylist())
    # [{'name': 'Alice', 'age': 28}, {'name': 'Bob', 'age': 34}]
    ```

=== "Rust"

    ```rust
    --8<-- "crates/lance-csr/examples/embedded_query.rs:gs_query"
    ```

=== "TypeScript"

    ```typescript
    --8<-- "nodejs/examples/getting_started.ts:gs_query"
    ```

Results come back as a [`pyarrow.Table`](https://arrow.apache.org/docs/python/generated/pyarrow.Table.html),
so `to_pylist()`, `to_pydict()`, `to_pandas()` and Polars' `pl.from_arrow()` all work. In Rust, `execute`
returns an Arrow `RecordBatch`, and in TypeScript an [apache-arrow](https://arrow.apache.org/docs/js/) `Table`.

!!! tip "Streaming large results"

    `execute()` is the default and loads the whole result into memory before returning. Both `CypherEngine`
    and `SqlEngine` also have a streaming mode (`execute_batches()` in Python, `execute_stream()` in Rust,
    `executeBatches()` in TypeScript) that yields Arrow record batches on demand. Use it over `execute()` when
    a query can return millions of rows, when you want to process results as they arrive, or when you only
    need the first few thousand rows and want closing or dropping the stream to cancel the rest of the scan.
    See [Streaming with `execute_batches()`](running-queries.md#streaming).

Pass values with `$parameters` instead of formatting them into the query string:

=== "Python"

    ```python
    older = engine.execute(
        "MATCH (p:Person) WHERE p.age >= $min_age RETURN p.name AS name ORDER BY name",
        {"min_age": 30},
    )
    print(older.to_pydict())  # {'name': ['Bob', 'David']}
    ```

=== "Rust"

    ```rust
    --8<-- "crates/lance-csr/examples/embedded_query.rs:gs_params"
    ```

=== "TypeScript"

    ```typescript
    --8<-- "nodejs/examples/getting_started.ts:gs_params"
    ```

## Go multi-hop with the CSR

Pass `use_csr=True` and the engine builds a CSR adjacency index for each relationship type. Multi-hop
patterns then become array lookups instead of joins:

=== "Python"

    ```python
    engine = CypherEngine(config, datasets, use_csr=True)

    friends_of_friends = engine.execute("""
        MATCH (a:Person {name: 'Alice'})-[:KNOWS]->()-[:KNOWS]->(c:Person)
        RETURN DISTINCT c.name AS friend_of_friend
    """)
    print(friends_of_friends.to_pylist())  # [{'friend_of_friend': 'David'}]
    ```

=== "Rust"

    The third argument of `CypherEngine::new` is `use_csr`.

    ```rust
    --8<-- "crates/lance-csr/examples/embedded_query.rs:gs_csr"
    ```

=== "TypeScript"

    ```typescript
    --8<-- "nodejs/examples/getting_started.ts:gs_csr"
    ```

!!! tip "When should I turn the CSR on?"

    Turn it on when your queries traverse relationships, and especially for two or more hops. Node keys and
    edge endpoints must be integer columns to benefit; anything else quietly uses joins. Read
    [The CSR index](csr.md) for the full picture.

## One-off queries

For a single query you don't plan to repeat, `CypherQuery` skips the engine:

=== "Python"

    ```python
    from lance_csr import CypherQuery

    result = (
        CypherQuery("MATCH (p:Person) WHERE p.age > 30 RETURN p.name AS name ORDER BY name")
        .with_config(config)
        .execute(datasets)
    )
    print(result.to_pydict())  # {'name': ['Bob', 'David']}
    ```

=== "Rust"

    ```rust
    --8<-- "crates/lance-csr/examples/embedded_query.rs:gs_one_off"
    ```

=== "TypeScript"

    ```typescript
    --8<-- "nodejs/examples/getting_started.ts:gs_one_off"
    ```

`CypherQuery` rebuilds its context on every `execute()` call, so prefer `CypherEngine` whenever you run more
than one query against the same data.

## Next steps

- [Graph schema](graph-schema.md): every option of `GraphConfig`.
- [Running queries](running-queries.md): `CypherEngine`, parameters, streaming, deadlines, `explain()` and tuning.
- [Cypher reference](cypher.md): supported clauses, patterns, path values, expressions and functions.
- [Lance datasets](lance.md): query data on disk without loading it, and pick up new writes with `checkout_latest()`.
- [Using from Rust](rust.md): the same engine as a Rust library.
- [Using from TypeScript](typescript.md): the same engine in Node.js.
- The [`examples/`](https://github.com/hyperdimensionalcomputingai/lance-csr/tree/main/examples) directory has
  runnable scripts.
