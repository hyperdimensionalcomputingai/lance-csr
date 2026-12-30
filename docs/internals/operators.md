# Custom operators

Every graph operator in lance-csr is a DataFusion extension: a logical node that implements
`UserDefinedLogicalNodeCore`, lowered by `CsrExtensionPlanner` to its own `ExecutionPlan`. This page covers each one,
with the plans `engine.explain(query)` prints for it. Hops that the CSR cannot express fall back to DataFusion
hash joins (the `use_csr=False` plan below).

Each operator also reports metrics for `explain(..., analyze=True)`. A shared wrapper (`exec_metrics.rs`) times the
operator's input stream and its output stream, and records `output_rows` and `elapsed_compute`: the time spent in the
operator's own polls minus the time spent polling its input, which is how DataFusion's operators count it. Work an
operator hands to another task isn't counted, and the child plans `PathMatch` runs itself count as its own time.

The plans below come from a four-person graph: a `Person` table (`id`, `name`, `age`) and a `KNOWS` table (`src`,
`dst`, `since`) with four edges, in memory, with `use_csr=True`. Plans of real graphs differ in their numbers and
partitioning, not in their operators.

## `CsrExpand`: a hop as an array lookup

Without it, `(a:Person)-[:KNOWS]->(b:Person)` is a hash join of `a` against the whole `KNOWS` table and a second hash
join against the whole `Person` table to fetch `b`. With it, each input row looks up `a`'s neighbours in the CSR and
fetches `b`'s rows by position. It returns relationship endpoint columns when a later operator needs them.

Here is the same two-hop query planned both ways:

```cypher
MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person {name: 'Dan'}) RETURN a.name
```

=== "use_csr=True"

    ```text
    ProjectionExec: expr=[a__name@2 as a.name]
      CsrExpandExec: key=b__id, edges=4, take=a[a__name], exclude_endpoints=[b__id->c__id]
        CsrExpandExec: key=c__id, edges=4, take=b[b__id*]
          RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
            ProjectionExec: expr=[id@0 as c__id]
              FilterExec: name@1 = Dan, projection=[id@0]
                KeyStatisticsExec: distinct=[id=4]
                  DataSourceExec: partitions=1, partition_sizes=[1]
    ```

=== "use_csr=False"

    ```text
    ProjectionExec: expr=[a__name@0 as a.name]
      HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(knows_2__src@0, a__id@0)], projection=[a__name@2]
        HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(b__id@1, knows_2__dst@1)], filter=__lance_csr_edge_occ__1@1 != __lance_csr_edge_occ__0@0, projection=[knows_2__src@2]
          HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(knows_1__src@0, b__id@0)], projection=[__lance_csr_edge_occ__0@1, b__id@2]
            HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(c__id@0, knows_1__dst@1)], projection=[knows_1__src@1, __lance_csr_edge_occ__0@3]
              ProjectionExec: expr=[id@0 as c__id]
                FilterExec: name@1 = Dan, projection=[id@0]
                  KeyStatisticsExec: distinct=[id=4]
                    DataSourceExec: partitions=1, partition_sizes=[1]
              ProjectionExec: expr=[src@0 as knows_1__src, dst@1 as knows_1__dst, __lance_csr_edge_ordinal@2 as __lance_csr_edge_occ__0]
                KeyStatisticsExec: distinct=[dst=3, src=3]
                  DataSourceExec: partitions=1, partition_sizes=[1]
            ProjectionExec: expr=[id@0 as b__id]
              KeyStatisticsExec: distinct=[id=4]
                DataSourceExec: partitions=1, partition_sizes=[1]
          ProjectionExec: expr=[src@0 as knows_2__src, dst@1 as knows_2__dst, __lance_csr_edge_ordinal@2 as __lance_csr_edge_occ__1]
            KeyStatisticsExec: distinct=[dst=3, src=3]
              DataSourceExec: partitions=1, partition_sizes=[1]
        ProjectionExec: expr=[id@0 as a__id, name@1 as a__name]
          KeyStatisticsExec: distinct=[id=4]
            DataSourceExec: partitions=1, partition_sizes=[1]
    ```

Four hash joins over five scans become two `CsrExpandExec`s over one filtered scan. The `exclude_endpoints` clause on
the second hop keeps the two hops from reusing one edge without materializing edge row ids. Both plans start from `c`
(Dan), not `a`: that is [re-rooting](optimizer.md#re-rooting-start-at-the-most-selective-node).

### What one expansion can do

| Capability | In `explain()` | What it replaces |
| --- | --- | --- |
| Neighbour lookup in one direction, or both for `-[:R]-` | `key=a__id, edges=N`, `undirected` | Join against the relationship table |
| [Fused target lookup](../csr.md#the-fused-target-lookup): neighbour id to row position, then `take` of only the columns the query reads | `take=b[b__name]` | Join against the target node table |
| [Relationship properties](../csr.md#relationship-variables) fetched by edge row, since each CSR entry records the row its edge came from | `edge=k[k__since]` | Keeping the relationship table in the join |
| Target filter: reads the filter's columns first, and fetches the rest only for neighbours that pass | `filter=age > 35` | `FilterExec` after a full fetch |
| Relationship filter: drops failing edges before anything else is fetched | `edge_filter=since > 2020` | `FilterExec` after the join |
| Closing edge: the target is already bound (a cycle), so only neighbours equal to it are kept. Each row reads the shorter of its two ends' lists (for a directed hop, the target's list is its incoming one), so a hub at one end costs no more than the other end's degree. When both ends are long (over 256 entries), the second row in a batch that reads the same list indexes it, and later rows answer from the index with one lookup each | `match=b__id` | Expanding everything, then filtering |
| Relationship uniqueness exclusion: drops edges already used by an earlier colliding hop of the same relationship type. Uses physical edge row ids (`exclude`) when relationship properties or mixed directions distinguish parallel edges, or endpoint-count skipping (`exclude_endpoints`) when colliding hops are indistinguishable over parallel edges so neither hop unpacks edge row ids | `exclude=[__lance_csr_edge_occ__0]`, `exclude_endpoints=[a__id->b__id]` | `FilterExec` on edge occurrence ids after expansion |
| [Iterative variable-length traversal](../csr.md#variable-length-traversal): one cursor per hop over typed (label, key) frontiers, with bounded output batches | `iterative hops=1..3` | One join branch per path length, combined with `UNION ALL` |
| Outer expansion for a one-hop `OPTIONAL MATCH`: an input row with no neighbour keeps one row, with nulls in the columns the hop adds. The optional clause's own `WHERE` moves into the hop when it reads only the optional node and relationship: a neighbour that fails it is skipped, and a row left with none keeps its row of nulls. No later filter moves in, because that would turn rows it drops into rows of nulls, and a `WHERE` that also reads earlier variables keeps the left join | `outer` | Planning the input a second time to start the optional side, then a left join back |
| Degrees: one row per input node with the number of its neighbours that pass the target filter, and how many of them are the node itself, for the [two-hop count](optimizer.md#two-hop-counts-from-degrees). An [outer degree count](optimizer.md#counting-optional-neighbours) keeps zeros for unmatched inputs | `degrees=[__n1, __s1]` | A hash aggregate over one row per edge |

A hop that uses several of these at once:

```text
MATCH (a:Person {id: 1})-[k:KNOWS]->(b:Person) WHERE k.since > 2020 AND b.age > 35 RETURN b.name

ProjectionExec: expr=[b__name@1 as b.name]
  CsrExpandExec: key=a__id, edges=4, take=b[b__name], edge=k[], filter=age@0 > 35, edge_filter=since@0 > 2020
    FilterExec: a__id@0 IS NOT NULL
      RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
        SliceBatchesExec: pieces=10
          ProjectionExec: expr=[a__id@1 as a__id]
            NodeLookupExec: key=__root_lookup_key, take=a[a__id]
              ProjectionExec: expr=[1 as __root_lookup_key]
                PlaceholderRowExec
```

Both `WHERE` conditions moved into the expansion, and the columns only they read (`age`, `since`) are gone from its
output. [Optimizer rules](optimizer.md#logical-optimizer-rules) explains how.

A variable-length path is one operator instead of a branch per length:

```text
MATCH (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person) RETURN b.name

ProjectionExec: expr=[b__name@1 as b.name]
  CsrExpandExec: key=a__id, edges=4, take=b[b__name], iterative hops=1..3
    ...
```

### Performance details

- **Adaptive reads of lazy Lance tables.** A batch of scattered rows from a large Lance table touches most of a
  column's pages. For small hops that return a single primitive relationship property such as an
  amount, the operator fetches it with the filter columns in one Lance take. Wider projections and
  strings wait until after filtering. A plain `count(r)` directly above the hop can count
  its neighbour column, which is null for unmatched optional rows. This leaves unused properties
  out of the read. A distinct count still compares whole relationships.
  Once a relationship filter has seen more than 1/256 of the relationship's edges, the operator reads
  the filter's columns once, in order, builds a bitset per fragment, and checks edges against it from then on.
  Target-column fetches switch to one sequential read once the fetched target rows pass 1/8 of the node table and
  more than one batch, capped at 256 MiB of scanned column bytes (keeping scanned chunks without concatenating them);
  wider scans stay on takes. A named relationship's output columns switch
  once a hop fetches more than two chunks of them: one take of a chunk of scattered rows costs 0.3 to 0.6 of reading
  the column (measured on tables of 180K to 20M edges). Edges are counted where they are fetched, after the filters.
  When the operator has no filter, closing column or path walk, each input batch's keys give an upper bound on its
  edges (their CSR degrees), so the operator adds that bound to the count when the batch arrives and a large hop
  reads the columns before its first take. The read keeps one position per row, indexed by fragment and row offset
  like the filter's bitset, and covers only fixed-width columns up to 256 MiB in total; variable-width columns stay
  on takes. In-memory Arrow tables always gather directly.
- **Bounded memory per partition.** Each partition holds one input batch and at most one output chunk of neighbour
  positions, sized by DataFusion's batch size, before it fetches properties. It yields partway through a high-degree
  node's neighbour list. The exception is the sequential reads described above: once a hop switches to a sequential
  read, the loaded columns stay in memory for the rest of the query and are shared across partitions.
- **A `LIMIT` stops the expansion.** DataFusion pushes a limit with no `ORDER BY` into the operator (shown as
  `fetch=10` in the plan), and each partition then stops reading input once it has emitted that many rows. Its chunks
  also ask for no more rows than are still owed, so `RETURN b.note LIMIT 10` fetches `note` for 10 rows per
  partition, not for a whole batch. A hop with a target or relationship filter keeps full-size chunks, because the
  filter can drop most of a chunk and many small chunks would each pay for a fetch; there the limit only stops the
  stream. A count of degrees can't stop early, so its limit stays above it.
- **Fast hashing on the hot path.** Integer-keyed maps on the per-edge lookup path use `ahash`, as Arrow and
  DataFusion do; with the standard library's SipHash, hashing dominated expansion time in profiles.
- **A predicate pushdown boundary.** The node lists its own output columns in `prevent_predicate_push_down_columns`,
  so DataFusion pushes filters on input columns below it and keeps filters on the columns it creates above it.

A hop is eligible when its endpoint columns are integers, it has exactly one relationship type (alternation is split
into branches first) and it has no inline relationship property map. [Which hops use it](../csr.md#which-hops-use-it)
has the full list. Any other hop stays a join.

## `NodeLookup`: group by id, then look up

`WITH b, count(*) AS n` groups by the node `b`, which relationally means grouping by every one of `b`'s columns, and
`RETURN b.id, b.name, count(*)` groups by two of them. Rows before a grouping can outnumber nodes many times over,
because they come out of an expansion, so carrying `b`'s properties through the aggregate for each of them is
expensive. When `b`'s label has a node index (unique ids) and the grouping includes `b`'s id, whole or as `b.id`, the
planner groups by the id alone and adds a `NodeLookup` above the aggregate that fetches `b`'s other grouped properties
once per group:

```text
MATCH (a:Person)-[:KNOWS]->(b:Person) WITH b, count(*) AS n RETURN b.name, n

ProjectionExec: expr=[b__name@2 as b.name, __agg_0@1 as n]
  NodeLookupExec: key=b__id, take=b[b__name]
    AggregateExec: mode=FinalPartitioned, gby=[b__id@0 as b__id], aggr=[count(1) as __agg_0]
      RepartitionExec: partitioning=Hash([b__id@0], 10), input_partitions=10
        AggregateExec: mode=Partial, gby=[b__id@0 as b__id], aggr=[count(1) as __agg_0]
          RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
            ProjectionExec: expr=[b__id@1 as b__id]
              CsrExpandExec: key=a__id, edges=4, take=b[b__id*]
                ...
```

The expansion below takes only `b`'s id: the lookup's `b__name` is a column of its own, so
[`PruneCsrTargetColumns`](optimizer.md#prunecsrtargetcolumns) doesn't count it as a use of the expansion's. Grouping by
`b.name` without `b.id` keeps the plain grouping, since two nodes may share a name. Unlike a join back to the node
table, the lookup's cost follows the number of groups, not the size of the table. A lazily read Lance node table
gets the lookup only when a `CsrExpand` in the aggregate's input fetches the grouped columns and no other node in that
input reads them (a projection passing them through doesn't count; a `Filter` or `Distinct` does). Pruning then drops
them from the expansion, so the lookup replaces that per-edge fetch instead of reading the columns a second time; see
[grouping by a node](../csr.md#grouping-by-a-node). From Lance, once the looked-up rows pass 1/8 of the table, the
lookup reads its columns in one sequential pass and gathers from memory, with the same threshold and shared state as
`CsrExpand`'s target columns. A [list comprehension](optimizer.md#list-comprehensions-keep-each-row-once) over a list of nodes uses
it too, to bind each element to its node, and so does a top-k sort, to fetch wide properties for the rows it keeps
([`PruneCsrTargetColumns`](optimizer.md#prunecsrtargetcolumns)). The lookup emits one row per input row in the same
order, so it keeps a sort's order and lets a `LIMIT` above it run below it.

A start node whose ID is fixed (`{id: 1}`, `WHERE a.id = $id`) is found the same way instead of by a filtered scan:
the lookup reads a one-row input holding the ID (`ProjectionExec` over `PlaceholderRowExec`, or `ParamRowExec`
for a parameter) and a `FilterExec: a__id IS NOT NULL` drops the null row an unknown ID produces. `ParamRowExec`
reads the ID when the plan runs. A value that doesn't fit the ID column's type becomes null and matches nothing.

For a lookup followed by `WHERE r.day < $day`, the physical plan can serve different IDs while `$day` stays
the same. The engine checks every placeholder bound before optimization, including an ID also used in another
expression. A changed value requires a new plan. The [cache](../running-queries.md#repeated-queries) keeps
one physical plan per query text and parameter type signature.

## `PathExists`: pattern predicates walked in place

A pattern predicate such as `WHERE NOT (b)-[:KNOWS]->(a)` asks, for each row, whether a path exists. Relationally,
the planner answers it by planning everything before the predicate a second time, matching the pattern from that
copy, and left-joining a mark back onto the rows. That doubles the plan beneath every predicate, and DataFusion plans
and runs both copies. When the pattern qualifies, `PathExistsExec` instead walks the CSR from each row's start node,
stops at the first path it finds, and appends the same mark (`true`, or null for no path), so the filter or `CASE`
above it is unchanged:

```cypher
MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE NOT (b)-[:KNOWS]->(a) RETURN a.name, b.name
```

=== "use_csr=True"

    ```text
    ProjectionExec: expr=[a__name@0 as a.name, b__name@1 as b.name]
      FilterExec: __exists_1@2 IS NULL, projection=[a__name@0, b__name@1]
        ProjectionExec: expr=[a__name@1 as a__name, b__name@3 as b__name, __exists_1@4 as __exists_1]
          PathExistsExec: start=b__id, hops=1, match=a__id
            RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
              CsrExpandExec: key=a__id, edges=4, take=b[b__id*, b__name]
                ProjectionExec: expr=[id@0 as a__id, name@1 as a__name]
                  KeyStatisticsExec: distinct=[id=4]
                    DataSourceExec: partitions=1, partition_sizes=[1]
    ```

=== "use_csr=False"

    ```text
    ProjectionExec: expr=[a__name@0 as a.name, b__name@1 as b.name]
      FilterExec: __exists_1@2 IS NULL, projection=[a__name@0, b__name@1]
        HashJoinExec: mode=CollectLeft, join_type=Right, on=[(__optional__b__id@0, b__id@2), (__optional__a__id@1, a__id@0)], ...
          CoalescePartitionsExec
            ProjectionExec: expr=[b__id@0 as __optional__b__id, a__id@3 as __optional__a__id, __exists_1@6 as __exists_1]
              AggregateExec: mode=FinalPartitioned, gby=[b__id@0 as b__id, ..., __exists_1@6 as __exists_1], aggr=[]
                ...
                  HashJoinExec: mode=CollectLeft, join_type=LeftSemi, on=[(b__id@0, knows_3__src@0), (a__id@3, knows_3__dst@1)]
                    ...
                      HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(knows_2__dst@3, b__id@0)], ...
                        ...             (the MATCH again, as the seed of the predicate)
          RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
            HashJoinExec: mode=CollectLeft, join_type=Inner, on=[(knows_1__dst@2, b__id@0)], ...
              ...                       (the MATCH, planned once for the rows)
    ```

A predicate qualifies when it is one path that:

- starts at a node bound earlier in the query;
- passes through anonymous nodes, with no properties and only the label the relationship implies;
- uses anonymous relationships of one type each, all different, so no two hops can bind the same relationship, and
  none variable-length (for a type with several pairs of node labels, the labels must leave one usable pair);
- ends at an anonymous node or at another bound node (`match=` in the plan);
- has no `WHERE` of its own.

Every node reached by the walk must exist in its label's node index (matching the relational plan's join to the
node table), so an edge pointing to a missing node matches nothing. A predicate that doesn't qualify, a hop or label without a CSR, or an
endpoint that isn't an integer id keeps the relational plan, which the logical operator carries as its fallback. Both
give the same rows. Within a row, the walk remembers each node it has explored at each depth, so a node reached again by
another path isn't walked twice: a long chain of high-degree hops costs the degrees of the nodes it explores,
not the product of the degrees along every path. A last hop to a bound node reads the shorter of its two ends' lists, as a
[closing edge](#what-one-expansion-can-do) does, so a hub on that hop costs no more than the other end.

## `ShortestPath`: breadth-first search over the adjacency

`shortestPath` and `allShortestPaths` run as a breadth-first search over the CSR adjacency. Without a CSR, the node
gets a second input, a scan of the relationship's two endpoint columns, and builds an adjacency from one pass of that
scan once per query (building both directions from the same pass for undirected searches), shared by all partitions.

For a conjunction, the planner removes only the terms that the shortest-path search enforces.
Endpoint filters and multiple edge conditions can therefore use the compact search together.
If a remaining condition reads relationship records, the planner still builds them to test the chosen path.

An edge-local `all` or `none` condition on the same match also uses the scan, since the snapshot CSR
includes rejected edges. The scan filters on relationship properties, checks destination ids against
the node table with a semi join and sends endpoint pairs to the search. Undirected walks check both ids. This can cost more than a CSR
lookup when most edges pass. Queries needing full path records or typed identities check the same
condition in the path inventory before search.

When the query reads only the length, the operator skips constructing the
list of node ids. For single-path `shortestPath` queries that do not materialize nodes, it takes a distance-only
path: bidirectional searches track only visited sets and stop on the first meeting edge, and forward searches skip
predecessor lists, backtracking, and final-level (`level == max_hops`) visited insertions. With `allShortestPaths`,
predecessors are still recorded so it emits a row for each shortest path (including parallel edges).

- A source with one target searches from both ends using the outgoing and incoming adjacency. It expands the smaller
  frontier and finishes each layer before joining paths, so it keeps every shortest alternative.
- Several targets for the same source share one forward search. So does a single target when there is no incoming
  adjacency to search from.
- The forward searches of an input batch run together, up to 64 sources at a time. Each source owns one bit of a
  64-bit mask. A node reached by any of them keeps two masks (the searches that reached it earlier, and those
  reaching it at the current level) and one `(predecessor, mask)` record per edge that reached it. A node's
  neighbours are read once per level for all the searches whose frontier holds it, and the per-node state doesn't
  grow with the number of sources. A search stops expanding when its last target is reached; the rest continue.
- After the last level, each source's predecessors are collected by walking back from the targets it reached, so
  only nodes on a shortest path to a requested target get per-source state.
- Predecessors retain every shortest path, including parallel edges.

The batched search follows multi-source breadth-first search, from
[The More the Merrier: Efficient Multi-Source Graph Traversal](https://www.vldb.org/pvldb/vol8/p449-then.pdf) (Then
et al., VLDB 2015), which [DuckPGQ](https://vldb.org/cidrdb/papers/2023/p66-wolde.pdf) uses for shortest paths
between sets of bound endpoints. Both index dense arrays of bitsets by vertex number. lance-csr's CSR stores raw
neighbour keys, so it keeps the masks in a hash map, and it shares predecessor records across searches because it
returns every shortest path, not one.

The operator emits one row per path with its length in `<path>__length`. When the query reads `nodes(p)`,
the operator reconstructs the matching node lists for each endpoint pair and releases each temporary list
after copying it into the Arrow `<path>__nodes` column. Rows with no path are dropped for MATCH, and kept
with nulls through a left join for OPTIONAL MATCH.

```text
MATCH (a:Person {id: 1}), (b:Person {id: 4}) MATCH p = shortestPath((a)-[:KNOWS*]-(b)) RETURN length(p)

ProjectionExec: expr=[p__length@2 as length(p)]
  ShortestPathExec: a__id -> b__id, Undirected, hops 1..4294967295, one, length only
    CrossJoinExec
      ...
```

## `PathMatch`: named paths with real edge identity

CSR neighbours don't carry edge identity or properties, but `MATCH p = ...` with `relationships(p)` needs both,
and parallel edges must stay distinct even through `collect()` and `UNWIND`. `PathMatchExec` chooses between two
execution routes at planning time. Both read the start node from its ID column when available. In
`WITH b MATCH (b)-[r]->(x)`, `b` can instead arrive as a node record. The walk uses the record's ID only
when its label matches the expected node table, since two tables can share an ID. A null start node
produces no paths.

- **CSR walk (`PathMatchExec: p csr walk`):** used for trail patterns when a CSR exists for every relationship
  type and direction traversed. Only the participating node tables are scanned into a node inventory. The walk
  enumerates trails depth first from each start node (resuming between output batches), reading each node's
  neighbours and edge rows on demand. Undirected steps read outgoing and incoming CSRs separately so each edge
  keeps its stored direction. Step predicates run through `EdgeFilterState` (the same adaptive Lance read rule
  used by `CsrExpandExec`, shared across both halves of an undirected step). Edge identity is the CSR row address,
  and full relationship records (properties, identity, start and end nodes) are materialized only for paths in
  each output batch. Following Kùzu's design, work scales with the traversed frontier rather than the full edge
  table.
- **Edge inventory (`PathMatchExec: p edge inventory`):** used for rich shortest paths or relationship types
  without a CSR. Builds one immutable, query-local edge inventory where each edge's identity is its occurrence
  (using CSR row addresses where a CSR exists so trails and shortest paths in the same query assign identical edge
  IDs, or scan row position otherwise). Reuses bidirectional BFS over a bipartite node and edge graph for shortest
  paths.

Additional planning and schema details:

- **Property metadata and untyped branches:** path values store user properties in a marked child struct so they
  cannot collide with identity metadata. When untyped matches combine branches, the planner merges those marked
  property fields by name before casting each branch to the common schema (including nested endpoint records; see
  [path values](../cypher.md#path-values)).
- **Unnamed undirected segments with several types:** bounded undirected segments with multiple types use
  iterative `CsrExpandExec` when CSR and node indexes exist; otherwise `PathMatchExec` emits boundary columns
  without building Arrow path values.
- **Skipping unused path values:** building Arrow path structs is expensive when a query only counts paths or
  returns endpoints (on LDBC SF1, 86K paths from `[:knows*1..3]` produced ~100 MB of unused structs). When the
  path's name appears nowhere else in its query (UNION branches are separate), the logical planner drops the name
  before planning, so the pattern gets the same plan as when written unnamed, with no `PathMatch` and no node
  inventory. A name that is only passed along (`WITH b, p RETURN count(b)`) keeps `PathMatch`, but
  `PruneCsrTargetColumns` drops the unread path column (`PathMatchExec: endpoints`), letting the CSR walk skip
  relationship records unless a relationship variable needs them.
- **Predicate pushdown and caching:** path property values are logical expressions so cached plan templates bind
  fresh parameters per execution. Conjuncts of `all(r IN relationships(p) WHERE ...)` and
  `none(r IN relationships(p) WHERE ...)` that read only `r`'s properties, parameters and literals are combined
  with `AND` into each step's relationship predicate to prune failing edges during the walk (while keeping the outer
  `WHERE`). Monotonic ordering between consecutive steps (`all(i IN range(0, length(p) - 2) WHERE relationships(p)[i + 1].col <op> relationships(p)[i].col)`)
  and an optional span bound between the first and last step (optionally wrapped in `to_epoch_ms(...)` or
  `date_part('epoch', ...)`) are also
  extracted into a `StepOrder` and checked during the CSR walk so failing branches stop before deeper hops. If any
  relationship table lacks the column or uses an unsupported type, `StepOrder` is skipped and the outer `WHERE`
  filters completed paths as usual. An epoch bound on a column that is not a timestamp is left to the outer `WHERE`,
  while the step ordering still prunes. A property missing from a table evaluates to null, and a condition that references none of the table's columns is
  evaluated once for all of its edges. Only the condition's parameters are logical expressions of the node, since
  DataFusion cannot type its columns against the node's inputs. Each execution starts with fresh table scans that
  can share source batches within that execution.

### Trails across segments of an unnamed path

In an unnamed chain of three or more fixed hops with repeated relationship types, the planner tracks
edge occurrences when the relationships are anonymous and the boundary labels resolve. After type
alternatives are resolved, each `CsrExpandExec` for a repeated type emits its edge row ID alongside
the requested columns. The next hop of that type excludes the IDs already used by the trail. If any
hop cannot use the required indexes, the whole chain uses joins so all comparisons use the same
source of row IDs.

For an unnamed path such as `(p)-[:KNOWS*1..2]-(f)-[:KNOWS]-(g)`, the final hop must exclude edge occurrences
already used by the first segment:

- **With CSR and node indexes (`TrailWalkExec`):** the planner can start at the most selective endpoint (even if
  written last), carries `(relationship_type, edge_row)` through every segment, and emits boundary node IDs so
  properties can be fetched on demand.
- **Without indexes (join chain):** the planner builds one branch per combination of hop lengths and compares each
  hop against earlier occurrences of its type using Lance row addresses or shared Arrow row ordinals (custom
  catalogs without occurrence IDs number parallel rows per endpoint pair ordered by tested properties).
- **Eligibility:** decided purely from the pattern and available indexes, with no data scan. Patterns with a
  relationship variable, unresolved boundary labels, or more than 64 join branches without a suitable CSR walk
  fall back to ordinary expansions (which track edge uniqueness within each variable-length segment only).

## `KeyStatistics`: statistics on the scan

`KeyStatisticsExec` is a transparent wrapper over a table scan that reports distinct counts for join keys (see
[join statistics](optimizer.md#join-statistics-for-graph-workloads)). Filters, projections, limits and sort pushdown
pass through to the inner scan unchanged, as with DataFusion's own `CooperativeExec`. It shows in plans as
`KeyStatisticsExec: distinct=[id=4]`, with `, rows/N` appended when it divides the row count for equality filters
pushed into a Lance scan (see [join statistics](optimizer.md#join-statistics-for-graph-workloads)).
