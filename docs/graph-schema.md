# Graph schema

lance-csr doesn't have a storage format of its own. Your graph is a set of tables, and a `GraphConfig` tells
the engine how to read them as a property graph:

- a **node table** holds one node per row, all with the same label;
- a **relationship table** holds one edge per row, all of the same type, with one column for the source
  node's key and one for the target's;
- every other column is a **property**, readable in Cypher as `n.column` or `r.column`.

```mermaid
erDiagram
    Person ||--o{ KNOWS : "src"
    Person ||--o{ KNOWS : "dst"
    Person ||--o{ LIVES_IN : "src"
    City ||--o{ LIVES_IN : "dst"
    Person {
        int64 id PK
        string name
        int64 age
    }
    City {
        int64 id PK
        string name
    }
    KNOWS {
        int64 src FK
        int64 dst FK
        int64 since
    }
    LIVES_IN {
        int64 src FK
        int64 dst FK
    }
```

## Building a `GraphConfig`

Start from `GraphConfig.builder()` (or `GraphConfigBuilder()`), add tables, and call `build()`. Each builder
method returns a new builder, so the calls chain:

```python
from lance_csr import GraphConfig

config = (
    GraphConfig.builder()
    .node_table("Person", "id")
    .node_table("City", "id")
    .rel_table("KNOWS", "Person", "Person", "src", "dst")
    .rel_table("LIVES_IN", "Person", "City", "src", "dst")
    .build()
)
print(sorted(config.node_labels()))  # ['city', 'person']
print(sorted(config.relationship_types()))  # ['knows', 'lives_in']
```

### `node_table(label, primary_key)`

| Argument | Meaning |
| --- | --- |
| `label` | The node label used in Cypher (`(p:Person)`). Also the **name of the dataset** that holds these nodes. |
| `primary_key` | The column that identifies each node. Relationship tables refer to nodes by this value. |

### `rel_table(rel_type, from_table, to_table, src, dst, *, table=None)`

| Argument | Meaning |
| --- | --- |
| `rel_type` | The relationship type used in Cypher (`-[:KNOWS]->`). Also the **name of the dataset** that holds these edges, unless you pass `table`. |
| `from_table` | The node label at the source end. |
| `to_table` | The node label at the target end. |
| `src` | The column holding the source node's `primary_key` value. |
| `dst` | The column holding the target node's `primary_key` value. |
| `table` | Keyword-only. The name of the dataset that holds these edges, when it differs from `rel_type`. |

This mirrors `CREATE REL TABLE KNOWS (FROM Person TO Person)` in Kùzu. Knowing both ends lets the engine:

- **infer labels** you leave out: in `(p:Person)-[:LIVES_IN]->(c)`, `c` is a `City`;
- **resolve alternation**: `-[:LIKES_POST|LIKES_COMMENT]->(m)` reads each branch's target from the right
  table.

`build()` raises `ValueError` if a relationship names an endpoint label that has no `node_table`, or if a
label is registered twice with different arguments, which would otherwise leave only one of the two in
effect. A relationship type can be registered again for
[another pair of node tables](#several-pairs).

!!! info "Names are case-insensitive"

    Labels, relationship types, dataset names and column names all compare case-insensitively, so
    `(p:person)` matches a `Person` node table, and a `"person"` dataset key satisfies the `Person` label. The
    config reports names in lower case, in no particular order.

## Supplying the data

Queries take a `datasets` dict whose keys are the labels and relationship types from the config, or the `table`
name of a relationship that has one:

```python
import pyarrow as pa

datasets = {
    "Person": pa.table({
        "id": [1, 2, 3],
        "name": ["Alice", "Bob", "Carol"],
        "age": [28, 34, 29],
    }),
    "City": pa.table({"id": [10, 20], "name": ["London", "Sydney"]}),
    "KNOWS": pa.table({"src": [1, 2], "dst": [2, 3], "since": [2020, 2023]}),
    "LIVES_IN": pa.table({"src": [1, 2, 3], "dst": [10, 10, 20]}),
}
```

Each value can be:

=== "PyArrow"

    A `pyarrow.Table`, `pyarrow.RecordBatch` or `pyarrow.RecordBatchReader`. Anything that exports the
    [Arrow C stream interface](https://arrow.apache.org/docs/format/CStreamInterface.html), such as a pandas
    or Polars DataFrame, works too. The data is held in memory and treated as immutable.

=== "Lance dataset"

    A `lance.LanceDataset` from `lance.dataset(uri)`. `CypherEngine` reads it lazily, pinned to that
    version, and pushes projections and filters into the scan. See [Lance datasets](lance.md).

=== "LanceDB table"

    Pass `table.to_lance()`, the Lance dataset behind a LanceDB table, not the `Table` object itself. See
    [Tables created with LanceDB](lance.md#tables-created-with-lancedb).

`CypherEngine` checks at construction that every configured key and endpoint column exists in its dataset
and raises `ValueError` if one is missing. Labels in the config with no dataset are fine as long as no query
touches them.

## Properties

Every column that isn't a key is a property. Relationship columns are properties of the edge:

```python
from lance_csr import CypherEngine

engine = CypherEngine(config, datasets)
recent = engine.execute("""
    MATCH (a:Person)-[k:KNOWS]->(b:Person)
    WHERE k.since >= 2021
    RETURN a.name AS a, b.name AS b, k.since AS since
""")
print(recent.to_pylist())  # [{'a': 'Bob', 'b': 'Carol', 'since': 2023}]
```

Key columns are properties too: `p.id` returns the node's key.

## Labels in patterns

| Pattern | Meaning |
| --- | --- |
| `(p:Person)` | Nodes from the `Person` table. |
| `(m:Post:Comment)` | Nodes that are a `Post` **or** a `Comment`. Each label becomes its own branch of a `UNION ALL`. |
| `(p:Person)-[:LIVES_IN]->(c)` | `c` has no label, so it takes the `to_table` of `LIVES_IN`: `City`. |
| `MATCH (n)` | No label and nothing to infer it from: an error. Give the node a label. |

!!! example "Alternation across tables"

    With `LIKES_POST` (`Person` → `Post`) and `LIKES_COMMENT` (`Person` → `Comment`) configured,
    `MATCH (p:Person)-[:LIKES_POST|LIKES_COMMENT]->(m) RETURN m.content` returns content from both tables.
    The engine plans one branch per relationship type, each joined to the right target table.

## Several node table pairs { #several-pairs }

One relationship type can connect several pairs of node tables. People and companies, for example, are both
located in a city. Each pair has its own dataset, named with `table`, because a `src` value of 1 alone doesn't
say whether it means person 1 or company 1:

```python
located = (
    GraphConfig.builder()
    .node_table("Person", "id")
    .node_table("Company", "id")
    .node_table("City", "id")
    .rel_table("LOCATED_IN", "Person", "City", "src", "dst", table="person_located_in")
    .rel_table("LOCATED_IN", "Company", "City", "src", "dst", table="company_located_in")
    .build()
)
print(located.relationship_types())  # ['located_in']

places = CypherEngine(
    located,
    {
        "Person": pa.table({"id": [1], "name": ["Alice"]}),
        "Company": pa.table({"id": [1], "name": ["Acme"]}),
        "City": pa.table({"id": [1], "name": ["Paris"]}),
        "person_located_in": pa.table({"src": [1], "dst": [1], "since": [2019]}),
        "company_located_in": pa.table({"src": [1], "dst": [1], "since": [2004]}),
    },
)
everyone = places.execute("""
    MATCH (x)-[r:LOCATED_IN]->(c:City {name: 'Paris'})
    RETURN x.name AS name, type(r) AS type, r.since AS since
    ORDER BY name
""")
print(everyone.to_pylist())
# [{'name': 'Acme', 'type': 'LOCATED_IN', 'since': 2004},
#  {'name': 'Alice', 'type': 'LOCATED_IN', 'since': 2019}]

companies = places.execute("MATCH (x:Company)-[:LOCATED_IN]->(:City) RETURN x.name AS name")
print(companies.to_pylist())  # [{'name': 'Acme'}]
```

Queries use the type name, and `type(r)` returns it. The dataset names aren't relationship types. An endpoint
label picks the pairs that fit it, and an endpoint without a label matches every pair.

| Registrations of one type | Result |
| --- | --- |
| One pair, no `table` | Reads the dataset named after the type. |
| Several pairs, at most one without `table` | Each pair reads its own dataset. A pair without `table` reads the one named after the type. |
| Two pairs without `table` | `build()` raises `ValueError`, because both would read the same dataset. |
| The same registration twice | Kept once. |
| Different mappings for the same endpoint pair and type | `build()` raises `ValueError`. |

The pairs of one type must have the same property columns, with the same types. The engine checks this when it
opens the datasets.

??? note "Limits of a variable that spans several tables"

    A variable such as `x` above, which can come from more than one node table, has the limits of
    [type alternation](cypher.md#alternation-and-untyped-relationships):

    - A later `MATCH` can't extend it.
    - Some uses of the whole node, such as `RETURN DISTINCT x`, raise an error. Return its properties instead.
    - One pattern can expand to at most 64 alternatives.

## Key types and traversal performance

Any column type works as a key for joins. The [CSR index](csr.md) is stricter: it needs **integer**
relationship endpoints (`int8` to `int64`, `uint8` to `uint32`), and its fused target lookup needs **unique
integer** node keys. If your keys are strings or UUIDs, queries still return the same results, but every hop
uses hash joins over whole tables instead of the CSR, without a warning. Add an integer id column if traversal
speed matters; the ids don't have to be consecutive.

## Migrating older builder names { #removed-builder-methods }

??? note "Replaced methods from early releases and lance-graph"

    Code written for early releases of lance-csr, or for lance-graph, may use `with_node_label` and
    `with_relationship`. Those names no longer exist; replace them as follows:

    | Removed | Replacement |
    | --- | --- |
    | `with_node_label(label, id_field)` | `node_table(label, primary_key)` |
    | `with_relationship(rel_type, source_field, target_field, source_label=None, target_label=None)` | `rel_table(rel_type, from_table, to_table, src, dst)` |

    `rel_table` requires the node tables at both ends, which `with_relationship` left optional. Register a
    `node_table` for each end before calling `build()`.
