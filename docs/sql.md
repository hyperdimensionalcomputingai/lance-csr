# SQL queries

Not every question is a graph question. lance-csr also runs plain SQL, through DataFusion, over the same
PyArrow tables and Lance datasets. No `GraphConfig` is needed: you write the joins yourself.

```python
import pyarrow as pa
from lance_csr import SqlEngine, SqlQuery

datasets = {
    "person": pa.table({"id": [1, 2, 3], "name": ["Alice", "Bob", "Carol"], "age": [28, 34, 29]}),
    "knows": pa.table({"src_id": [1, 1, 2], "dst_id": [2, 3, 3]}),
}
```

## `SqlQuery`: one query

```python
result = SqlQuery("SELECT name, age FROM person WHERE age > 30").execute(datasets)
print(result.to_pylist())  # [{'name': 'Bob', 'age': 34}]
```

| Method | What it does |
| --- | --- |
| `SqlQuery(sql)` | Holds the query text. |
| `execute(datasets)` | Registers the datasets, runs the query and returns a `pyarrow.Table`. |
| `explain(datasets)` | The DataFusion logical and physical plans, as text. |
| `sql()` | The query text. |

Like `SqlEngine`, `SqlQuery` runs only read queries: `CREATE`, `INSERT`, `COPY` and `SET` raise `ValueError`
before anything runs, so a query can't write files or register new tables.

## `SqlEngine`: many queries

`SqlEngine` registers the datasets once and keeps them for every query. Lance datasets are scanned in place,
pinned to the version passed in, with the query's columns and filters pushed into the scan; PyArrow tables are
held in memory. `$name` parameters take their values from a dict and ignore case, as in Cypher:

```python
engine = SqlEngine(datasets)

print(engine.execute("SELECT COUNT(*) AS cnt FROM person").to_pylist())  # [{'cnt': 3}]

friends = engine.execute("""
    SELECT p1.name AS person, p2.name AS friend
    FROM person p1
    JOIN knows k ON p1.id = k.src_id
    JOIN person p2 ON p2.id = k.dst_id
    WHERE p1.age < $max_age
    ORDER BY person, friend
""", {"max_age": 40})
print(friends.to_pylist())
# [{'person': 'Alice', 'friend': 'Bob'}, {'person': 'Alice', 'friend': 'Carol'},
#  {'person': 'Bob', 'friend': 'Carol'}]
```

| Method | What it does |
| --- | --- |
| `SqlEngine(datasets, config=None, use_csr=False)` | Registers the datasets; `config` and `use_csr` add a [graph](#graph-patterns-in-sql). |
| `SqlEngine.from_engine(engine)` | SQL over a `CypherEngine`'s snapshot, sharing its datasets and CSR. |
| `execute(sql, params=None, *, timeout=None)` | Runs a query and returns a `pyarrow.Table`. `timeout` works as for [Cypher queries](running-queries.md#query-deadlines). |
| `execute_batches(sql, params=None, *, timeout=None, cancel=None)` | Streams the result as a `pyarrow.RecordBatchReader`, with optional [cooperative cancellation](running-queries.md#cancellation), as for [`CypherEngine.execute_batches`](running-queries.md#streaming). |
| `explain(sql, params=None, *, analyze=False)` | The optimized logical and physical plans, as text. `analyze=True` runs the query and shows each operator's metrics, as for [`CypherEngine.explain`](running-queries.md#explain). |
| `checkout_latest()` | Moves every Lance dataset to its latest version, as for [`CypherEngine`](lance.md). |

!!! note "Table names are lowercased"

    `SqlEngine` lowercases dataset names when it registers them, so a `"Person"` key is queried as `person`.
    A quoted table name must be lowercase too: a `"Device Type"` key is queried as `"device type"`.
    Constructing an engine with an empty dict raises `ValueError`.

`SqlEngine` caches up to 128 query plans per snapshot and binds scalar parameters on every call, following the
same rules as [`CypherEngine`](running-queries.md#repeated-queries). Only read queries run: `CREATE`, `INSERT`,
`COPY` and `SET` raise `ValueError`, as does a `$name` with no value.

A Lance dataset opened through `lance.dataset(namespace_client=..., table_id=...)` is scanned lazily,
pinned to its version, with credentials refreshed through the namespace client during scans and on
`checkout_latest()`, whether or not a `config` is passed. Access denials, expired credentials, and
unsupported `_base_store_params` raise an error instead of silently calling `to_table()` or falling back
to ambient credentials. Existing Arrow inputs (`pyarrow.Table`, `RecordBatch`, `RecordBatchReader`, and
objects implementing `to_table()` that are not `lance.LanceDataset`) continue to be read into memory as
before. The SQL dialect is DataFusion's; see the
[DataFusion SQL reference](https://datafusion.apache.org/user-guide/sql/index.html) for what it supports.

### Token matching with `contains_tokens`

`SqlEngine` also registers Lance's `contains_tokens(column, query)` scalar predicate, which returns `true` when
`column` contains every token in `query` (case-sensitive exact tokens split on non-alphanumeric Unicode
characters, not substrings):

```python
docs = pa.table({"id": [1, 2, 3], "text": ["the archive room", "archived", None]})
docs_engine = SqlEngine({"documents": docs})
print(docs_engine.execute(
    "SELECT id FROM documents WHERE contains_tokens(text, $q) ORDER BY id",
    {"q": "archive"},
).to_pylist())  # [{'id': 1}]
```

??? note "`contains_tokens` edge cases and Lance index behaviour"

    - A `NULL` text or `NULL` query evaluates to `NULL` (no match in `WHERE`).
    - An empty, whitespace-only, or punctuation-only query has no tokens, so it matches every non-null row.
    - Repeated tokens in the query or text do not change membership.
    - On Arrow tables, DataFusion evaluates `contains_tokens` in a `FilterExec`.
    - On Lance datasets, `LanceTableProvider` pushes the predicate down into `LanceRead`. When the column has
      a suitable `INVERTED` scalar index (`stem=False`, `max_token_length=None`) and the query produces at
      least one index token, Lance uses `ScalarIndexQuery` to narrow candidates and rechecks them with
      `contains_tokens` (because an index tokenizer may lowercase, fold, or drop stop words). Without a
      suitable index (including default `INVERTED` index settings), or for queries reduced to no index tokens
      (for example, stop words only), Lance scans and evaluates `contains_tokens` directly.
    - `SqlEngine` uses the same read-only checks and `$name` parameter binding; `SqlQuery` does not register
      `contains_tokens`.

## Graph patterns in SQL

Plain SQL doesn't know the graph, so every hop is a join you write. Given a `GraphConfig`, `SqlEngine` adds a
`GRAPH_TABLE` clause, modelled on SQL/PGQ and [DuckPGQ](https://duckpgq.org/), whose pattern the Cypher planner
plans. With `use_csr=True`, those hops run on the [CSR](csr.md), and the rest of the SQL query joins, filters and
groups the pattern's rows like any other table.

```python
from lance_csr import CypherEngine, GraphConfig

config = (
    GraphConfig.builder()
    .node_table("Person", "id")
    .rel_table("KNOWS", "Person", "Person", "src_id", "dst_id")
    .build()
)
graph = {"Person": datasets["person"], "KNOWS": datasets["knows"]}

engine = SqlEngine(graph, config, use_csr=True)
print(engine.execute("""
    SELECT g.person, p.age AS friend_age
    FROM GRAPH_TABLE (
        MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.age < $max_age
        COLUMNS (a.name AS person, b.id AS friend_id)
    ) g
    JOIN person p ON p.id = g.friend_id
    ORDER BY person, friend_age
""", {"max_age": 30}).to_pylist())
# [{'person': 'Alice', 'friend_age': 29}, {'person': 'Alice', 'friend_age': 34}]
```

Inside `GRAPH_TABLE`, the `MATCH` pattern, the `WHERE` condition and the `COLUMNS` list are Cypher with SQL's
quoting: the clause behaves like `MATCH ... WHERE ... RETURN <columns>`, so any pattern supported by
`CypherEngine.execute` works here, and output columns take their `AS` aliases. One `params` dict serves the SQL
and every pattern, and a list for a pattern doesn't stop the scalar values binding in the SQL. Only the
clause's shape comes from SQL/PGQ. There is no `CREATE PROPERTY GRAPH`: the graph is the engine's `GraphConfig`,
and a graph name before `MATCH` is accepted and ignored. `graph_table('<Cypher query>')` is the same table written
as a function call. Without a `config`, `GRAPH_TABLE` raises `ValueError`.

As in the rest of the SQL query, strings inside `GRAPH_TABLE` use single quotes, and double quotes name a label,
relationship type, variable, property or column that contains spaces or other characters, or that matches a
keyword, such as `x."asset id"` or `(x:"Device Type")`. Inside a double-quoted name, `""` stands for one `"`.
Cypher's backticks work too. The direct `graph_table('...')` call takes Cypher text as written, so there `"..."`
is a string.

```python
device_config = GraphConfig.builder().node_table("Device Type", "asset id").build()
devices = {
    "Device Type": pa.table({"asset id": ["a-1", "b-2"], "status": ["active", "retired"]})
}
device_engine = SqlEngine(devices, device_config)
device_engine.execute("""
    SELECT g."asset id" FROM GRAPH_TABLE (
        MATCH (x:"Device Type") WHERE x.status = 'active'
        COLUMNS (x."asset id" AS "asset id")
    ) g
""").to_pylist()  # [{'asset id': 'a-1'}]
```

To run Cypher and SQL over the same data, build the `CypherEngine` and share its snapshot. Nothing is rebuilt, and
because the two engines share one snapshot, `checkout_latest()` on either moves both:

```python
cypher = CypherEngine(config, graph, use_csr=True)
sql = SqlEngine.from_engine(cypher)
print(sql.execute(
    "SELECT count(*) AS n FROM GRAPH_TABLE (MATCH (a:Person)-[:KNOWS]->(b) COLUMNS (b.id))"
).to_pylist())  # [{'n': 3}]
```

`explain(sql, params)` shows the pushed-down `LanceRead` filters and any `CsrExpandExec` in the plan.

## From Cypher to SQL

`CypherQuery.to_sql(datasets, dialect=None)` exports supported Cypher expressions as SQL. It's handy
for understanding a query, or for running a graph pattern on another SQL engine:

```python
from lance_csr import CypherQuery, SqlDialect

query = CypherQuery(
    "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name, b.name"
).with_config(config)

print(query.to_sql(graph))
print(query.to_sql(graph, SqlDialect.PostgreSql))
```

`SqlDialect` supports `Default` (DataFusion), `Spark`, `PostgreSql`, `MySql` and `Sqlite`.

Export covers a subset of Cypher execution: functions whose Cypher semantics have no faithful SQL equivalent
(such as `round`, `abs`, `left`, and string `size` on column values) raise `NotImplementedError`. Use
`CypherQuery.execute` or `CypherEngine.execute` for those queries.

??? note "SQL export limits and dialect differences"

    - Cypher `round(-1.5)` returns `-1.0` whereas DataFusion SQL `round(-1.5)` returns `-2.0`, and Cypher
      integer `abs` normalizes to `Int64` while SQL preserves input width, so both raise `NotImplementedError`
      when applied to column values.
    - Constant-folded typed nulls use DataFusion `arrow_cast` in `SqlDialect.Default` to preserve Arrow types.
      Other dialects emit bare SQL `NULL`, leaving the column type to the destination database.
    - List `size`, inclusive `range` (with optional step and null handling), and constant expressions folded by
      the optimizer export as native SQL. Validate exported SQL on your target engine when using non-default
      dialects.

!!! info "This is the join path"

    The generated SQL expresses each hop as a join. It describes what the query computes, not how
    `CypherEngine` runs it: with `use_csr=True`, hops run on the [CSR](csr.md) instead.
