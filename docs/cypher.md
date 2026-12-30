# Cypher reference

lance-csr implements a read-only subset of [openCypher](https://opencypher.org/) rich enough to run the
[GDC SNB Interactive](https://ldbcouncil.org/benchmarks/snb/) complex queries (IC1–IC14), including
`OPTIONAL MATCH`, `EXISTS`, variable-length trails, named path values, `shortestPath`,
comprehensions and `reduce`.

This reference applies equally across [Python](running-queries.md), [Rust](rust.md) and
[TypeScript](typescript.md). For engine setup, parameters, streaming, deadlines and `explain()`, see
[Running queries](running-queries.md).

A query may end with one optional semicolon; each execution call accepts a single statement. `//` line comments
and `/* */` block comments are ignored. The runnable
examples below use this graph:

```python
import pyarrow as pa
from lance_csr import CypherEngine, GraphConfig

config = (
    GraphConfig.builder()
    .node_table("Person", "id")
    .node_table("City", "id")
    .rel_table("KNOWS", "Person", "Person", "src", "dst")
    .rel_table("LIVES_IN", "Person", "City", "src", "dst")
    .build()
)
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
engine = CypherEngine(config, datasets, use_csr=True)
```

## Clauses { #supported-cypher }

| Clause | Notes |
| --- | --- |
| `MATCH` | Comma-separated patterns are supported. |
| `OPTIONAL MATCH` | Can appear as the first clause (returning one row of `null`s when nothing matches) or share a variable with an earlier clause. |
| `WHERE` | Follows `MATCH`, `OPTIONAL MATCH` (filters inside the optional part) or `WITH`. |
| `WITH [DISTINCT]` | Supports `ORDER BY`, `LIMIT` and `WHERE`; chain as many as needed. `WITH SKIP` is unsupported. |
| `UNWIND list AS x` | Expands a list into one row per element. |
| `UNION`, `UNION ALL` | Combines independent queries with matching column names/order and compatible Arrow types. |
| `RETURN [DISTINCT]` | Supports `AS` aliases. Without a `MATCH`, expressions run on one implicit row (a configured engine is still required). |
| `ORDER BY`, `SKIP`, `LIMIT` | Nulls sort last ascending and first descending, as in openCypher. A sort key can't be a comprehension or pattern expression: project it with an alias and order by the alias. `SKIP` and `LIMIT` take non-negative integer literals or `$parameters`. |

!!! failure "Not supported"

    Write clauses (`CREATE`, `MERGE`, `SET`, `DELETE`, `DETACH DELETE`, `REMOVE`, `FOREACH`, `LOAD CSV`),
    `CALL { ... }` subqueries and procedure calls (`CALL name(...)` / `YIELD`). They raise
    `NotImplementedError` naming the clause and its line and column. See [Per-row work without
    `CALL`](#per-row-work-without-call) for the openCypher forms of common subqueries.

### Labels are required or inferred

Because each node label maps to a table in [`GraphConfig`](graph-schema.md#labels-in-patterns), every node in a
pattern must either state a label (`(n:Person)`) or inherit one from a connected relationship (`(p:Person)-[:LIVES_IN]->(c)`
infers `City`, and untyped `MATCH (a)-[]-(b)` ranges over every configured relationship's endpoints). An
unlabeled standalone node such as `MATCH (n) RETURN n` raises `ValueError`:

```text
Query planning error: A node pattern has no label and no relationship to infer one from: add a label, e.g. `(n:Person)`
```

An explicit label restricts which relationships can match. If `WORKS_AT` goes from `Person` to `Company`,
`MATCH (:City)-[:WORKS_AT]->(:Company)` returns no rows, even when a city and a person share the same key.
An `OPTIONAL MATCH` with that pattern keeps the outer row with nulls for new variables, and an
`EXISTS` check returns false.
A variable bound to multiple labels (such as `(m:Post:Comment)`) can be matched again in a later `MATCH` or
`OPTIONAL MATCH`; the planner runs that later clause once per label while keeping nodes with the same ID in
different tables separate.
Endpoint labels use the same case-insensitive lookup as the table registry. For example, a pattern
can refer to a registered `Ä` table as `ä`, including when it uses a variable from an earlier `MATCH`.
If no combination of relationship types can complete a pattern, returning a whole node from it
produces zero rows with columns for the possible tables' primary keys and configured properties.
For a pattern that can match several node tables, project the properties you need (for example,
`RETURN b.id`). A whole-node projection needs to identify the table each result belongs to.

A fixed-length relationship variable carried into an `OPTIONAL MATCH` keeps its original edge.
For example, after `MATCH (s)-[c:CITED_IN]->(d)`, the pattern
`OPTIONAL MATCH (x)-[c]->(d)` binds `x` to the source of that citation. If the optional
clause's `WHERE` rejects the citation, the row keeps `s`, `c` and `d`, with `x` null.

### `UNION` and `UNION ALL`

`UNION` removes duplicate rows; `UNION ALL` keeps them. Each branch has its own variable scope, `ORDER BY`,
`SKIP` and `LIMIT`, and combined output has no guaranteed order. As in openCypher, one query cannot mix `UNION`
and `UNION ALL`. Compatible numeric columns promote to a common type; mismatched column counts, names or types
raise `ValueError`.

```python
print(engine.execute("RETURN 1 AS n UNION RETURN 1 AS n").to_pylist())  # [{'n': 1}]
```

### List literals

Integer list literals preserve signed 64-bit values (so `UNWIND [1131, 19791209300775] AS id RETURN id` keeps
exact IDs). Lists with a decimal point or exponent (`[0.1, 1e-3]`) form `float32` vectors; whole-number lists
also work in [vector functions](vector-search.md#vector-functions-in-cypher) and convert to `float32` inside the
vector operation.

## Per-row work without `CALL`

`CALL { ... }` subqueries, which run a query once for each incoming row, are a Neo4j extension rather than part of
openCypher 9, so lance-csr doesn't run them. The common per-row uses have openCypher forms:

| For each incoming row | openCypher form |
| --- | --- |
| Count matches, keeping rows with none | `OPTIONAL MATCH (p)-[:KNOWS]->(f) RETURN p.name, count(f)` |
| Join another pattern | A further `MATCH` that shares a variable with the earlier ones |
| Keep the top match | Sort in a `WITH`, then take `collect(...)[0]` |

For example, each person's oldest friend:

```python
print(engine.execute("""
    MATCH (p:Person)-[:KNOWS]->(f:Person)
    WITH p, f ORDER BY f.age DESC
    WITH p, collect(f.name)[0] AS friend
    RETURN p.name AS person, friend ORDER BY person
""").to_pylist())
# [{'person': 'Alice', 'friend': 'Bob'}, {'person': 'Bob', 'friend': 'David'},
#  {'person': 'Carol', 'friend': 'David'}]
```

## Patterns

```cypher
// Direction: outgoing, incoming or either
MATCH (a:Person)-[:KNOWS]->(b)     // outgoing
MATCH (a:Person)<-[:KNOWS]-(b)     // incoming
MATCH (a:Person)-[:KNOWS]-(b)      // either direction

// Variable length: *, *n, *n..m, *..m, *n..
MATCH (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person)

// Alternation (single-hop or variable-length)
MATCH (p:Person)-[:LIKES_POST|LIKES_COMMENT]->(m)

// Relationship variables and properties
MATCH (a:Person)-[k:KNOWS]->(b:Person) WHERE k.since > 2020

// Shortest paths (one relationship type, both ends bound)
MATCH p = shortestPath((a:Person {id: 1})-[:KNOWS*]-(b:Person {id: 4}))
RETURN length(p), nodes(p)
```

### Variable-length paths

- **Bounds:** ranges default to a minimum of `1` and a maximum of `20` hops; anything above `20` raises
  `NotImplementedError`. `*0..` includes a zero-hop identity match when start and end share the same label and
  key; `*0..0` matches only that identity.
- **Trail semantics (edge uniqueness):** each stored relationship can be used at most once per variable-length
  segment, in either direction. A path may revisit a node through a different edge, and parallel edges between
  the same two nodes produce distinct trails.
- **Execution:** eligible CSR paths run as one iterative expansion across the full range (see
  [Variable-length traversal](csr.md#variable-length-traversal)); the join fallback uses one branch per length.
- **Filtering edges along the path:** an inline property map such as `[:KNOWS*1..3 {since: 2020}]` must hold for
  every edge on the path (this form uses the join fallback). On a named path with the CSR,
  `WHERE all(r IN relationships(p) WHERE ...)` and `none(r IN relationships(p) WHERE ...)` prune failing edges
  *during* the walk whenever the predicate only reads `r`'s properties, parameters and literals (comparisons,
  `IN`, `OR`, `IS NULL`); other predicates (`any()`, `single()`, or `all()` under `OR`/`NOT`) run once each path
  is complete. Monotonic step ordering (`all(i IN range(0, length(p) - 2) WHERE relationships(p)[i + 1].t > relationships(p)[i].t)`,
  with `>`, `>=`, `<` or `<=`) and an optional span bound between the first and last relationship
  (`last(relationships(p)).t - head(relationships(p)).t <= bound` or `<`, with an integer literal as the bound) also
  prune failing branches during the CSR walk; the enclosing `WHERE` still runs afterwards. The ends can also be written
  `relationships(p)[length(p) - 1].t` and `relationships(p)[0].t`, and both can be wrapped in `to_epoch_ms(...)`
  (milliseconds) or `date_part('epoch', ...)` (seconds).

### Alternation and untyped relationships

- **Typed alternation** (`[:A|B]` and `[:hasType|isSubclassOf*1..3]`) follows each relationship type's configured
  endpoint labels. With CSR and node indexes on every participating type and label, variable-length alternation
  stays in one iterative operator. Standalone bounded undirected alternation (`[:KNOWS|WORKS_WITH*1..3]-`) can
  change direction at each hop (including in `OPTIONAL MATCH`) when endpoints have known labels and integer keys.
- **A type with [several node table pairs](graph-schema.md#several-pairs)** runs like an alternation over its pairs,
  and `type(r)` returns the one type name.
- **Untyped relationships** (`(a)-[]-(b)` or `path = (a)-[]-(b)`) range over all configured relationship types
  without mixing identities across node tables. Undirected matches include both orientations, self-loops appear
  once, and parallel edges stay distinct. Whole-node and path returns include the union of participating fields
  (with nulls where a label lacks a field); conflicting Arrow types for the same property name fail at planning
  time.
- **How an untyped relationship runs** depends on what the query reads. If it reads nodes and relationships only
  through their properties (`a.id`, `r.since`) or asks for the type of a fixed-length relationship
  (`type(r)`, `labels(r)`), an untyped hop can run like the list of
  every configured type: `(a:Account)-[r]->(b)` is planned as `[r:T|S|...]`, one branch per type that fits the
  labels you wrote, each of which can use the CSR. If the query returns a whole node or relationship (`RETURN a`, `collect(r)`),
  or the untyped relationship is variable-length, it runs on a slower route that builds a record for each node and
  relationship, so that whole values carry every label's properties.

!!! note "Untyped relationships cover the types in this engine's `GraphConfig`"

    lance-csr learns which relationship types exist from the `GraphConfig` you pass to `CypherEngine`, not from
    the Lance datasets. Stored CSR files (`persist_csr`) hold only the adjacency, not the schema. So when one
    script writes the data and another queries it, the querying script must build a `GraphConfig` with every
    relationship type it should see. Untyped relationships never match a type it leaves out, and a pattern that
    names one, such as `[:M]`, raises `ValueError: Relationship type 'M' doesn't exist`.

### Relationship uniqueness and reuse

- **Within one `MATCH`:** a trail can visit the same node more than once, but it cannot use the same
  relationship twice. Separate `MATCH` clauses may reuse an edge. In a chain of three or more fixed hops
  with anonymous relationships and resolved labels, each edge row counts separately. For example, after
  `(a)-[:R]->(b)` reaches a node with two self-loops, the next two `R` hops can take the loops in either
  order. The ordinary two-hop check still compares endpoints, so it treats parallel edges as one.
- **Across segments of a path:** named paths track edge occurrences across all of their segments. Unnamed paths
  such as `(p)-[:KNOWS*1..2]-(f)-[:KNOWS]-(g)` do the same when the relationships are anonymous and typed, their
  boundary labels resolve, and a shared CSR walk or bounded join chain (at most 64 branches) applies; separate
  comma-separated paths in the same `MATCH` do not share history. A path such as
  `(a)-[r]->(b)<-[:T*1..2]-(c)` also keeps track of the edge bound to `r` when returning `type(r)` or `labels(r)`.
- **Reusing a relationship variable:** writing a bound variable again (such as `(a)-[r:KNOWS]->(b), (c)-[r]->(d)`,
  in a later `MATCH` or `OPTIONAL MATCH`, or after `WITH r`) matches that same edge (`c = a`, `d = b`). The type
  may be omitted; a conflicting type matches nothing. Undirected reuse can match either orientation allowed by the labels.
  When the two node tables differ, directed reuse follows the relationship's
  registered direction. Within a single node table, a directed reuse after an undirected first match follows
  the traversed direction. Reusing a relationship variable inside a
  variable-length segment is unsupported. If `WITH` drops `r`, a later `MATCH ()-[r]->()` can bind any
  relationship type. Each arm of a `UNION` also binds its own variables.
- **Renamed relationships:** `WITH n, r AS edge` followed by `MATCH (n)-[edge]->(x)` raises
  `NotImplementedError` in Python. To reuse the relationship in a pattern, write `WITH n, r` and
  `MATCH (n)-[r]->(x)`. The alias still works in expressions such as `edge.w`, `type(edge)` and `collect(edge)`.
- **`count(r)`:** counts rows where `r` matched (an unmatched `OPTIONAL MATCH` counts `0`). `count(DISTINCT r)`
  compares all of `r`'s columns, so identical parallel edges count once.

### Shortest paths

`shortestPath` and `allShortestPaths` require one relationship type, no relationship variable, named
endpoints and integer node keys. The minimum length can be 0 or 1, as in Neo4j: the search stops at the
shortest depth, so a longer minimum raises `NotImplementedError` rather than skip shorter paths. Lengths are
unbounded unless you specify a maximum. When no path exists, `MATCH` drops the row and
`OPTIONAL MATCH` returns `null`. `shortestPath` returns one minimum-length path; `allShortestPaths` returns all
of them, including distinct parallel edges. With CSR indexes, single-target lookups search bidirectionally and
multi-source batches share forward searches (see [ShortestPath](internals/operators.md#shortestpath-breadth-first-search-over-the-adjacency)).

An edge condition in the same `MATCH` or `OPTIONAL MATCH` is applied **before** choosing the shortest
path. For example, `WHERE all(e IN relationships(p) WHERE e.day > 5)` can select a two-hop path
even when a direct edge exists on day 4. This applies to top-level `all` and `none` conjuncts
whose conditions use only the current edge's properties, parameters and literals. Other conditions
still filter the chosen paths. To test a path after selection, use `WITH p WHERE ...`.

## Returned nodes and relationships

Returning a whole node or relationship gives one flat column per stored field. A node `p` becomes `p.id`, `p.name`
and so on (its key and configured properties), and a relationship `r` becomes `r__src`, `r__dst` and its
properties. An alias renames the prefix (`RETURN p AS person` gives `person.id`).
`collect(r)` of a typed relationship gives a list of maps of the same fields, such as
`[{src: 1, dst: 2, since: 2020}]`, and skips rows where an `OPTIONAL MATCH` found no relationship.
An untyped relationship collects records instead (see how an untyped relationship runs, above).

The column names alone can't tell a caller, such as a graph UI drawing the result, which columns make up one
entity. So each of these columns carries Arrow field metadata saying where it came from. The metadata passes
through the Python and Node.js results unchanged:

| Key | Value |
| --- | --- |
| `lance_csr.entity` | `node` or `relationship` |
| `lance_csr.variable` | The column prefix: the variable or its `RETURN` alias |
| `lance_csr.label` | The node label or relationship type, when only one is possible |
| `lance_csr.property` | The stored field, without the prefix |
| `lance_csr.key` | `true` on a node's key column |
| `lance_csr.source`, `lance_csr.target` | `true` on a relationship's endpoint columns |

```python
result = engine.execute("""
    MATCH (a:Person {id: 1})-[r:KNOWS]->(b:Person {id: 2})
    WITH a AS person, r
    RETURN person, r
""")
print(result.schema.names)
# ['person.id', 'r__src', 'r__dst']
metadata = result.schema.field("r__src").metadata
print(dict(sorted((k.decode(), v.decode()) for k, v in metadata.items())))
# {'lance_csr.entity': 'relationship', 'lance_csr.label': 'KNOWS', 'lance_csr.property': 'src',
#  'lance_csr.source': 'true', 'lance_csr.variable': 'r'}
```

Aliases are followed through `WITH`, so `person.*` above is still labelled `Person`. A property you return yourself
(`RETURN p.name`, even unaliased) and an aggregate are not part of a whole entity, so they carry no metadata. Under
`UNION` a column keeps only the metadata every branch gives it. A node whose label alternates (`(p:Person|City)`)
omits `lance_csr.label`, and so does a relationship with several types (`[r:KNOWS|LIVES_IN]`). An untyped
relationship pattern returns its nodes and relationships as records instead, already tagged as described under
[Arrow struct layout](#path-values).

## Path values

A named path (`MATCH path = (a)-[:KNOWS*1..2]->(b)`) retains its ordered node and relationship records across
`WITH`, `collect()` and `UNWIND`, keeping parallel edges distinct even when their properties are identical:

```python
paths = engine.execute("""
    MATCH path = (a:Person {id: 1})-[:KNOWS]->(b:Person)
    WITH collect(path) AS paths
    UNWIND paths AS path
    RETURN [n IN nodes(path) | n.name] AS names,
           [r IN relationships(path) | endNode(r).id] AS targets
    ORDER BY names
""")
print(paths.to_pylist())
# [{'names': ['Alice', 'Bob'], 'targets': [2]},
#  {'names': ['Alice', 'Carol'], 'targets': [3]}]
```

- `nodes(path)` returns integer keys when returned directly; comprehensions over `nodes(path)` read the stored
  node records, keeping equal keys from different labels distinct.
- `relationships(path)` returns relationship records (binding a relationship variable inside a named
  variable-length segment is unsupported). `startNode(r)` and `endNode(r)` return the relationship's stored
  source and target even when the path walked it backwards.
- A zero-hop path has one node and an empty relationship list. All path functions return `null` for a `null` path.
- **Cost:** constructing path values reads participating node tables in full. With `use_csr=True`, named trail
  paths walk the CSR and read relationship properties only for returned paths; shortest paths and non-CSR
  relationship types build a query-local edge inventory whose memory grows with the graph. A path whose name
  appears nowhere else in its query (such as `MATCH p = ... RETURN count(*)`) is planned as the same pattern without
  the name, so it builds no path values and reads no node table in full.

??? info "Arrow struct layout and exact path semantics"

    - `RETURN path` yields an Arrow struct with fields `length`, `nodes`, `node_records` and `relationships`.
    - Entity records store user properties in `__lance_csr_properties` and `{label, id}` identity metadata in
      `__lance_csr_identity`. Relationship records also carry `__lance_csr_start` and `__lance_csr_end` node
      records. These metadata fields never collide with user properties of the same name.
    - Prefer Cypher property and endpoint functions (`startNode`, `endNode`, `keys`, `labels`) rather than
      relying on internal struct fields. Relationship identities distinguish occurrences within a single query
      only; they are not persistent IDs across queries or snapshots.
      For a type with several endpoint pairs, each dataset numbers its own rows. To distinguish
      occurrences in returned path records, use the relationship's type and row ID together with
      its start and end node labels, in the registered direction.
    - Rich paths require the same integer key types as the CSR (signed integers and `uint8`/`uint16`/`uint32`)
      and unique non-null node IDs per participating label (duplicates raise an error). Mixed labels may share
      compatible properties; conflicting Arrow types fail explicitly. Expanding a graph pattern from a
      mixed-label value is unsupported.
    - Queries reading only shortest-path length, node keys, path null checks or homogeneous node-property
      comprehensions (including through `WITH` aliases) use compact search within a single label,
      scanning filtered edges when an edge condition applies. Cross-label shortest paths (including inside `UNION` or when equal-label endpoints pass
      through another label) use typed identities so equal numeric keys from different labels never form a false
      zero-hop match.
    - Rich path queries can reuse cached plan templates, bind fresh parameters per execution, and honor snapshot
      isolation for open batch readers.

## Expressions and predicates

| Kind | Supported |
| --- | --- |
| Arithmetic | `+ - * / %`, and `^` (exponentiation, binding tighter than `*`) |
| Comparison | `= <> != < <= > >=`, and chains such as `18 <= p.age < 65` |
| Boolean | `AND OR NOT`; bare boolean properties/expressions work directly (`WHERE n.active`) |
| Strings | `+` (concatenation), `STARTS WITH`, `ENDS WITH`, `CONTAINS`, `=~` (regular expression), and `LIKE` / `ILIKE` with SQL wildcards |
| Lists | `IN`, literals `[1, 2]`, indexing `list[0]` (`list[-1]` is the last item), list comprehensions <code>[x IN list WHERE ... &#124; ...]</code> |
| Maps | Literals `{k: v}` and key access `m.k` |
| Patterns | `EXISTS { MATCH ... WHERE ... }`, bare pattern predicates `NOT (a)-[:R]->(b)`, pattern comprehensions <code>[(a)--&gt;(b) &#124; b.name]</code> |
| Conditionals | `CASE WHEN ... THEN ... ELSE ... END` and `CASE x WHEN ...` |
| Nulls | `IS NULL`, `IS NOT NULL` |
| Temporal | `d.year`, `d.month`, `d.day`, `d.hour` and other component access |

!!! note "Regular expressions and literal text"

    `=~` matches the whole string, using the Rust [`regex`](https://docs.rs/regex/latest/regex/#syntax) syntax
    (`(?i)` at the start ignores case). `STARTS WITH`, `ENDS WITH` and `CONTAINS` match literal text; use `LIKE`
    or `ILIKE` for wildcards. `+` with a null string operand returns null.

Aggregate results can be compared in `RETURN` or `WITH`, combined with `AND`/`OR`/`NOT`, or used in `CASE`:

```cypher
MATCH (p:Person) WHERE p.id = 99
RETURN count(DISTINCT p.id) > 0 AS present
```

On empty input, a global `count` returns `0` (so the query above returns one row with `present = false`), and
`count(DISTINCT value)` skips nulls and duplicates, including when a filter fixes the counted property to a
constant.

## Functions

| Group | Functions |
| --- | --- |
| Aggregates | `count` (`count(*)`, `count(DISTINCT x)`), `sum`, `avg`, `min`, `max`, `collect` (supports `DISTINCT`; skips nulls) |
| Strings | `toLower` / `lower`, `toUpper` / `upper`, `toString`, `left`, `right`, `substring`, `replace`, `split`, `trim`, `lTrim`, `rTrim`, `reverse`, `size` |
| Conversion | `toInteger`, `toFloat`, `coalesce` |
| Properties | `keys(map)`, `keys(node)`, `keys(relationship)`, `labels(node)`, `labels(relationship)`, `type(relationship)` |
| Lists | `size`, `head`, `last`, `tail`, `reverse`, `range(start, end [, step])` (inclusive), `reduce` |
| List predicates | `all`, `any`, `none`, `single` |
| Math | `abs`, `round`, `floor`, `ceil`, `sqrt`, `ln`, `log10`, `exp`, `sin`, `cos`, `atan2`, `pow` / `power` |
| Temporal | `date`, `datetime`, `date_part('month', d)`, `to_epoch_ms`, `duration.inSeconds(a, b).seconds` |
| Paths | `length(p)`, `nodes(p)`, `relationships(p)`; `startNode(r)`, `endNode(r)` on relationship values |
| Vectors | `vector_distance(a, b, metric)`, `vector_similarity(a, b, metric)`; see [Vector search](vector-search.md) |

Any unlisted function raises `ValueError` with `Cypher function 'name' is not implemented`.

```python
result = engine.execute("""
    RETURN substring('a猫😀z', 1, 2) AS text,
           reverse(range(1, 5, 2)) AS numbers,
           round(-1.5) AS rounded
""")
print(result.to_pylist())  # [{'text': '猫😀', 'numbers': [5, 3, 1], 'rounded': -1.0}]
```

`keys()` returns field names of a map (including null-valued keys) or the non-null exposed property names of a
node or relationship. `labels(node)` returns the canonical configured label of a single-label node binding
(preserving aliases through `WITH`, and returning `null` for an unmatched `OPTIONAL MATCH`):

```python
result = engine.execute("""
    MATCH (p:Person {name: 'Alice'}) WITH p AS person
    RETURN labels(person) AS labels, size(keys(person)) AS properties
""")
print(result.to_pylist())  # [{'labels': ['Person'], 'properties': 3}]
```

For a fixed-length relationship, `labels(r)` returns a list containing its configured type.
`type(r)` returns that same name as a string. A type list or an untyped `[r]` reports
the actual type of each matched relationship. Both functions accept a relationship
carried through `WITH r AS edge` and return null for an unmatched optional relationship.
For example, `RETURN type(r), count(*) AS n` returns a `type(r)` column and a count for each type.

```python
result = engine.execute("""
    MATCH (:Person {name: 'Alice'})-[r:KNOWS|LIVES_IN]->()
    RETURN DISTINCT labels(r) AS labels, type(r) AS kind ORDER BY kind
""")
assert result.to_pylist() == [
    {"labels": ["KNOWS"], "kind": "KNOWS"},
    {"labels": ["LIVES_IN"], "kind": "LIVES_IN"},
]
```

!!! note "Labels on mixed-label node bindings"

    For a node, `labels(p)` requires a binding with one configured label. A multi-label pattern such as `(p:Person:City)`
    raises a mixed-label error (including after `WITH p AS x`), because the engine does not retain per-row labels
    across the union and never guesses a label from an ID.

??? note "Exact function semantics and edge cases"

    String and list functions follow the
    [openCypher 9 reference](https://s3.amazonaws.com/artifacts.opencypher.org/openCypher9.pdf); math functions
    follow the [Neo4j 4.4 numeric reference](https://neo4j.com/docs/cypher-manual/4.4/functions/mathematical-numeric/).

    - **Strings:** `size`, `left`, `right` and `substring(text, start [, length])` count Unicode characters
      (`substring` starts at `0`). Starts and lengths must be non-negative integers; a null string returns null,
      while a null start or length on a non-null string raises an error. `trim`/`lTrim`/`rTrim` strip whitespace;
      `replace` replaces all literal matches; `split` preserves empty fields (`split('', ',')` returns `['']`,
      and an empty delimiter splits into characters).
    - **Lists:** `size` counts outer elements; `last([])` returns null; `tail([])` and `reverse([])` return `[]`;
      `reverse` also accepts strings. `range(start, end [, step])` is inclusive, defaults to step `1`, accepts
      negative steps, returns `[]` when the step points away from `end`, returns null on null arguments, and
      raises an error on step `0`, non-integers, unsigned Arrow integers outside `Int64` range, or a range of more
      than 10,000,000 values (so a typo can't exhaust memory).
    - **Math:** `abs` preserves integers and raises on overflow or unsigned inputs outside `Int64` range. `round`,
      `floor`, `ceil` and `sqrt` convert numeric inputs (including `UInt64`) to `Float64`. `round` takes one
      argument and breaks ties toward $+\infty$ (`round(-1.5) == -1.0`). `sqrt` of a negative number returns `NaN`.
      `ln`, `log10`, `exp`, `sin`, `cos`, `atan2`, `pow` and `^` also return `Float64`.
      All math functions return null for null input and reject non-numeric values.
    - **Properties:** `keys(entity)` returns normalized column spellings in unspecified order (including ID or
      endpoint columns); `keys({})` returns `[]`.
    - **Direct count of unmapped list comprehensions:** `size([x IN values WHERE x > 0])` counts retained elements
      directly instead of materializing the filtered list (duplicates and retained nulls still count as `1`, an
      empty or null list produces `0`, and the Arrow output column is non-nullable). Mapped comprehensions
      (`| expr`) and pattern comprehensions use the regular list-building path.

## Ordered `reduce` and list predicates

`reduce(total = initial, item IN list | expression)` folds a list in order, passing each step the previous
accumulator. The list predicates `all`, `any`, `none` and `single` test `function(item IN list WHERE predicate)`:

```python
result = engine.execute("""
    RETURN reduce(total = 0, item IN [1, 2, 3] | total * 10 + item) AS ordered,
           all(item IN [1, 2, 3] WHERE item > 0) AS positive,
           single(item IN [1, 2, 3] WHERE item = 2) AS exactly_one
""")
print(result.to_pylist())  # [{'ordered': 123, 'positive': True, 'exactly_one': True}]
```

- Both forms can capture outer variables and nest scalar folds or predicates.
- List predicates also support correlated graph predicates such as `EXISTS { MATCH ... }`.
- `reduce` accepts list comprehensions, pattern comprehensions or `collect(...)` as its input list; its body
  supports scalar expressions only (compute nested graph patterns, comprehensions or aggregates beforehand).

??? note "Empty-list, null and type semantics for `reduce` and list predicates"

    Semantics follow the pinned
    [Cypher 4.4 list](https://neo4j.com/docs/cypher-manual/4.4/functions/list/#functions-reduce) and
    [predicate](https://neo4j.com/docs/cypher-manual/4.4/functions/predicate/) references:

    - **`reduce`:** an empty list returns `initial`; a null list returns `null`. Null elements are passed to the
      body (use `coalesce()` to replace them). The accumulator and iterator names are local to the body while
      `initial` and `list` read outer variables. The accumulator must keep a compatible Arrow type (integers can
      promote to float).
    - **List predicates on empty/null lists:** on `[]`, `all` and `none` return `true`, while `any` and `single`
      return `false`. A null list returns `null`.
    - **Three-valued logic:** a null predicate result makes the outcome `null` unless a decisive element already
      fixes it (`false` decides `all`, `true` decides `any` and `none`, two `true`s decide `single`). Inspect
      null elements explicitly with `item IS NULL`.

## Putting it together

```python
result = engine.execute("""
    MATCH (p:Person)
    OPTIONAL MATCH (p)-[:KNOWS]->(f:Person)
    WITH p, count(f) AS friends
    WHERE EXISTS { MATCH (p)-[:LIVES_IN]->(:City {name: 'London'}) }
    RETURN p.name AS name,
           friends,
           CASE WHEN p.age >= 30 THEN 'senior' ELSE 'junior' END AS band
    ORDER BY name
""")
print(result.to_pylist())
# [{'name': 'Alice', 'friends': 2, 'band': 'junior'},
#  {'name': 'Bob', 'friends': 1, 'band': 'senior'}]
```

## Case sensitivity and quoted names

Keywords, function names, variables, labels, relationship types and property names are all **case-insensitive**:
`p.firstName`, `p.firstname` and `p.FIRSTNAME` refer to the same Arrow or Lance column (including in inline
filters and relationship properties). Source field names stay intact, unaliased `RETURN` items keep the spelling
you wrote, and explicit aliases follow the lowercase convention.

An output alias may reuse an input variable's name: expressions in the same `RETURN` still read the input
variable, while a following `ORDER BY` reads the output alias (for example,
`RETURN p.name AS p, p.id AS id ORDER BY p` sorts by name, including with aggregation and `OPTIONAL MATCH`).

Use backticks to quote labels, relationship types, variables, properties or aliases containing spaces, special
characters or keywords (double a backtick inside a quoted name). Quoting does not change case-insensitivity:

```python
device_config = GraphConfig.builder().node_table("Device Type", "asset id").build()
devices = {
    "Device Type": pa.table({"asset id": ["a-1", "b-2"], "status": ["active", "retired"]})
}
device_engine = CypherEngine(device_config, devices)
print(
    device_engine.execute(
        "MATCH (x:`Device Type`) WHERE x.`asset id` IN $keys RETURN x.`asset id` AS `asset id`",
        {"keys": ["a-1"]},
    ).to_pylist()
)  # [{'asset id': 'a-1'}]
```
