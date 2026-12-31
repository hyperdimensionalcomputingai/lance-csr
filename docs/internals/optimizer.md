# Optimizer rules and rewrites

lance-csr changes plans at two levels: graph rewrites before the plan reaches DataFusion, and DataFusion optimizer
rules that understand the [custom operators](operators.md). It also gives DataFusion the join statistics it needs for
the hops that stay relational.

## Timestamp comparisons

When you compare a timestamp column with a `datetime()` string literal, the planner parses the instant in UTC
and expresses the bound in the column's unit and time zone. This leaves the column available for Lance scan
filters and CSR edge filters. If the bound falls between two ticks, the planner adjusts the comparison.
For example, a microsecond timestamp strictly below one nanosecond after the epoch can be at most the epoch.
Equality cannot match a tick in that case, and a null timestamp still gives null.

## Logical optimizer rules

DataFusion's own optimizer treats extension nodes as opaque, so three `OptimizerRule`s fill the gaps. They run
in the order below.

### `PushCsrTargetFilters`

DataFusion can push a filter below a join, but not into an extension node. This rule splits a `Filter` above a
`CsrExpand` into its conjuncts, looking through column-only projections that projection pushdown may have left between
them, and moves:

- conjuncts that read only the fused target's columns into the node's target filter;
- conjuncts that read only the named relationship's own columns into its relationship filter;
- relationship uniqueness inequalities (`NOT (occ_this = occ_prev)` or `occ_this != occ_prev`) between colliding hops of the same type into `exclude_edge_columns`. When every hop in a colliding component is indistinguishable over parallel edges (no relationship properties, no edge filter, same orientation class, and no intervening `Limit`, `Distinct`, or `Aggregate`), a follow-up pass rewrites those exclusions to `exclude_endpoints` so `PruneCsrTargetColumns` can drop the edge occurrence columns from both hops.

Conjuncts that mix variables, or are volatile, stay where they were. The operator then reads just the filter's columns
for each batch of candidates, evaluates the predicate, and fetches the remaining columns only for rows that pass.
Evaluating the filter once over the whole target table was tried first; it cost more than it saved whenever the
expansion was already small, which re-rooting usually ensures.

### `PruneCsrTargetColumns`

The rule starts with the query's output columns and follows their dependencies down the plan. A CSR hop
keeps the relationship endpoints, edge properties and target properties its parent reads. It still reads
the keys needed for traversal and the properties needed to evaluate a filter inside the hop.

A `NodeLookup` fetches only the properties needed above that lookup. For example, when a lookup fetches
`b__name` after grouping by `b__id`, the hop below the grouping can carry just the id. A lookup with no
requested properties disappears. A shortest path whose caller reads only its length emits one length per
matching path, including ties, and skips building the list of node ids.

A top-k sort (`ORDER BY ... LIMIT n`) keeps only `n` rows, but each hop below it copies every column it carries into
each row it emits. A string fetched by the first hop is copied again by every later hop, and by the sort, for rows
the sort then discards. When the RETURN or WITH projection under such a sort reads wide target properties (strings,
binaries and lists) that the sort keys don't, the rule drops them from their hops and adds a `NodeLookup` per node
after the sort, which fetches them by id for the `n` rows kept. The projection moves above the sort, so it runs on
those rows too. When DataFusion inserts a projection that only passes columns through from a CSR hop to
an edge uniqueness filter, the rule bypasses it to keep intermediate node ids available for lookup, even
when the query only sorts by the final node id. Numbers and booleans
stay with their hop, since copying one costs about as much as looking it up:

```text
MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) RETURN b.name, c.name ORDER BY c.id DESC LIMIT 2

ProjectionExec: expr=[b__name@2 as b.name, c__name@3 as c.name]
  NodeLookupExec: key=c__id, take=c[c__name]
    NodeLookupExec: key=b__id, take=b[b__name]
      SortPreservingMergeExec: [c__id@1 DESC], fetch=2
        SortExec: TopK(fetch=2), expr=[c__id@1 DESC], preserve_partitioning=[true]
          ProjectionExec: expr=[b__id@1 as b__id, c__id@2 as c__id]
            CsrExpandExec: key=b__id, edges=4, take=c[c__id*], exclude_endpoints=[a__id->b__id]
              RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
                SliceBatchesExec: pieces=10
                  CsrExpandExec: key=a__id, edges=4, take=b[b__id*]
                    ...
```

A property stays with its hop when the sort or an operator below it reads it, when a sort key is computed
(`ORDER BY count(*)`) rather than a renamed column, or when another operator below adds a column of the same name, as
the branches of a `UNION` do, or a variable bound again after `WITH` to a node of another label. Only a top-k sort moves properties. A filter can keep almost every row: the filter that
keeps a pattern's relationships distinct sits above every multi-hop pattern and removes almost none, so a lookup after
it would read nearly the same rows the hop did.

Pruning stops at any operator that doesn't report which input columns it reads (through `necessary_children_exprs`):
everything below it keeps all its columns. Every lance-csr extension node (`CsrExpand`, `NodeLookup`, `PathExists`,
`TrailWalk`, `ShortestPath` and `PathMatch`) implements `necessary_children_exprs`, so pruning reaches through path
operators to drop unread properties from hops below them (while keeping `PathMatch`'s inventory table scans intact).

### `ScanFilteredEdges`

A hop that starts from every node of a label visits every relationship. When only the relationship's own
properties narrow it, this rule replaces the `CsrExpand` with a scan of the relationship table so Lance
can evaluate the filter before looking up either endpoint.

```text
MATCH (a:Person)-[k:KNOWS]->(b:Person) WHERE k.since > 2020 RETURN a.id, k.since

ProjectionExec: expr=[a__id@0 as a.id, k__since@1 as k.since]
  FilterExec: b__id@2 IS NOT NULL, projection=[a__id@1, k__since@0]
    ProjectionExec: expr=[k__since@1 as k__since, a__id@2 as a__id, b__id@3 as b__id]
      NodeLookupExec: key=k__dst, take=b[b__id]
        FilterExec: a__id@2 IS NOT NULL
          RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
            ProjectionExec: expr=[k__dst@1 as k__dst, k__since@2 as k__since, a__id@3 as a__id]
              NodeLookupExec: key=k__src, take=a[a__id]
                ProjectionExec: expr=[src@0 as k__src, dst@1 as k__dst, since@2 as k__since]
                  FilterExec: since@2 > 2020
                    KeyStatisticsExec: distinct=[dst=3, src=3]
                      DataSourceExec: partitions=1, partition_sizes=[1]
```

A relationship whose source or target row is missing must not match. The two `NodeLookup`s check both ends of each
relationship that passes the filter against the node indexes, and the `IS NOT NULL` filters drop the ones they
don't find. Column pruning keeps the ids for those checks and only the node properties the query reads.
An id-only lookup probes the index and reads nothing from the node table. For a single hop, the scan
offers only the endpoint ids, so reading any other node property keeps the expansion. This avoids
scattered lookups on lazy tables. In a query with multiple relationships the scan can also fetch
properties, avoiding a full node scan and expansion of the first hop. This can cost more for very
selective lazy reads, and fetching properties for many pairs can increase peak memory.

The hop stays a `CsrExpand` when it is undirected, optional or has no relationship filter, when a node has a
filter, when an endpoint label has no node index, or when a later hop has to exclude its edges. The planner builds the scan along with the hop, and the rule decides between them
once the first two rules have moved the filters and dropped the unread columns.

### Why the order matters

`PushCsrTargetFilters` runs before `PruneCsrTargetColumns`. After a filter moves into the node, any columns used only by that filter are no longer
referenced above it, so `PruneCsrTargetColumns` can drop them from the output. The logical plan (before the rules) and
the physical plan (after them) of one hop show both:

```text
MATCH (a:Person {id: 1})-[k:KNOWS]->(b:Person) WHERE k.since > 2020 AND b.age > 35 RETURN b.name

logical:  CsrExpand: key=a__id -> [k__src, k__dst], edges=4, take=b[b__id*, b__name, b__age], edge=k[k__since]
physical: CsrExpandExec: key=a__id, edges=4, take=b[b__name], edge=k[], filter=age@0 > 35, edge_filter=since@0 > 2020
```

## Graph rewrites before DataFusion sees the plan

### Re-rooting: start at the most selective node

The logical planner scans a path's first node and expands left to right, so
`MATCH (f:Forum)-[:hasMember]->(p:Person) WHERE p.id = 42` would expand every forum's memberships before filtering.
The join path partly recovers because DataFusion pushes the filter below the join; a CSR expansion can't. So
`pattern_order.rs` rewrites each `MATCH` into an equivalent traversal that starts at the best-scoring node (one with a
key or property filter), walking segments backwards where needed: an outgoing edge walked from its target is incoming.

```mermaid
flowchart LR
    subgraph before ["As written"]
        direction LR
        F1["(f:Forum)<br/>every forum"] -->|hasMember| P1["(p:Person)<br/>WHERE p.id = 42"]
    end
    subgraph after ["Re-rooted"]
        direction LR
        P2["(p:Person {id: 42})<br/>one row"] -->|"hasMember, incoming"| F2["(f:Forum)"]
    end
    before ~~~ after
```

The same edges, endpoints, labels and variables are matched, and the full `WHERE` clause still applies above the
match. Only the order of work changes.

The same rewrite chooses the order of the hops after the start, using each relationship's conditional mean fan-out
(edges divided by distinct source or target ids, collected when the engine is built) and endpoint coverage (distinct
source or target ids divided by the endpoint label's row count, clamped to `[0, 1]`). Of the hops that touch a bound
node, it takes a closing edge first, one whose two ends are both bound, because that can only remove rows. Among ready
closing edges, it orders by the smaller of the two endpoints' conditional mean fan-outs (`min(from_out, from_in)`), with
closing edges that lack statistics placed after those with statistics, but still strictly before open hops. Each closing edge is oriented
from the end with the smaller conditional mean fan-out (falling back to the current node on a tie or when statistics
are missing) so it does not scan a hub's list unnecessarily, even when the edges stay in their written order. Otherwise
it takes the hop with the smallest expected fan-out from its bound end, so rows multiply as late as possible. For the
initial expansion from an unfiltered node scan, where every node of the label is visited once, that estimate weights
conditional fan-out by endpoint coverage (`fan_out * coverage = edges / node_rows`) so globally sparse hops prune rows
early. After a predicate or an earlier hop has narrowed the input, the reached nodes need not follow the label's overall
participation rate, so filtered starts and subsequent hops use conditional mean fan-out alone. A tie goes to the hop
that continues the current path, then to the written order. When naming anonymous nodes, the planner skips
explicit pattern variables regardless of case. For example, if a query uses `_ANON_1`, assigning `_anon_1` to a
different node would give both nodes the same ID column. This applies to reordered paths (`_anon_N`) and paths
planned in their written order (`_node_N`). Patterns that repeat an inline property key or conflict on a
label for the same variable are left as written so every constraint stays intact. In
`MATCH (a:Account {name: $n})-[:T]->(b), (b)<-[:T]-(c), (c)<-[:S]-(a)`, with one `S` edge per account and about
twelve `T` edges, the walk takes `a`'s `S` edge to `c` first, then `c`'s `T` edges to `b`, and checks the `T`
edge from `a` to `b` last as a closing edge. Taking the hops as written would expand `b`'s incoming `T` edges
before the cheap `S` hop could prune them. Mean fan-out says nothing about a single hub, so a pattern can still
expand a hub's list early.

When no node has a filter and the pattern has two to eight edges, the rewrite instead tries every start and connected
hop order and keeps the one with the fewest estimated intermediate rows, using each label's row count, the fan-outs
above, and about half the rows for each `<`/`>` comparison between two variables' properties once both are bound. A closing edge keeps a row
with probability `fan_out / target_rows`. A single unfiltered hop keeps its written direction, so its start table is
still read sequentially.

An edge filter such as `WHERE r.amount < $limit` can make a directed relationship the first hop.
When no node has a filter, the search credits a first hop on a filtered relationship with the same
half-row estimate as a comparison if its type occurs only once. Later expansions still visit all
their neighbours, so the estimate gives them no discount. A first hop can use
[`ScanFilteredEdges`](#scanfilterededges) to filter before producing endpoint pairs. Multiple bounds on the
same relationship count once. The estimate does not model property lookup costs or the actual fraction of rows that pass.

Two related rewrites run first. A `WHERE` conjunct `v.id = <literal or $parameter>` on a node of a non-optional
`MATCH` moves into `v`'s inline properties, so `WHERE v.id = $id` and `{id: $id}` plan the same way. Consecutive
non-optional `MATCH` clauses without their own `WHERE` are planned starting from the clause with a filter (then one
with a cycle), each next one preferring a clause that shares variables with those already planned; each stays a separate
`MATCH`, so its own rule that a path uses each edge once still holds.

An [unnamed fixed chain with repeated relationship types](operators.md#trails-across-segments-of-an-unnamed-path)
stays intact so each hop can exclude edges the path already used. For a single `MATCH` without filters,
`OPTIONAL`, label branching or a following `WITH`, the planner compares the two directions by adding the
starting scan's row count and the estimated rows after each intermediate hop. The last hop produces the same
matches either way. Ties and missing estimates keep the written direction.

A single named path (`p = ...`) whose name the query reads, or a path with a variable-length segment, is not split,
so it can only be walked from one end or the other. The planner walks it from its written end when that end is bound,
or when its conditions score higher than the start's. A named path walked backwards is marked `reversed` in `PathMatch`, which reverses each
path's nodes and relationships before building `p`, so `nodes(p)` and `relationships(p)` keep their written order.
A variable-length segment with a relationship variable (`[r:KNOWS*1..3]`) keeps its written direction, because `r`
is a list in that order. A `MATCH` after `WITH` makes the same choices using its stage's `WHERE`.

`PathMatch` also blocks DataFusion's filter pushdown for start-node columns, because they exist only in its first
input. So the planner filters a path's start scan with the `WHERE` conjuncts that read only the start node (and no
pattern or comprehension); the full clause still runs above.

### Predicates implied by an `OR`

A condition that accepts either direction of an edge between `a` and `b` is an `OR` whose branches each read both
variables:

```cypher
WHERE (a.id = $x AND b.id = $y) OR (a.id = $y AND b.id = $x)
```

Neither re-rooting nor DataFusion's filter pushdown can use it, because no single conjunct reads only `a`. The filter
waits until both ends are bound, so the match expands from every `a`. When the pattern comprehension or `OPTIONAL
MATCH` around it is correlated with outer rows through this condition, that cost is paid for every distinct outer
binding: the official LDBC IC14 text spent minutes this way on SF1.

So when a `WHERE` is planned, `implied_by_disjunctions` in `pattern_order.rs` adds, for each variable the `OR` reads,
the `OR` of each branch without the conjuncts that read that variable. Dropping `b` above leaves
`a.id = $x OR a.id = $y`, which reads only `a` and outer values. DataFusion moves it below the expansion as an
ordinary filter or join condition, so the expansion starts from at most two people per outer row.

The added predicate is implied by the original, which stays in the filter, so the rows don't change: a true branch
makes each of its conjuncts true, so the shortened branch is true too. Nothing is added when a branch would be left
with no conjunct (`a.x = 1 OR b.y = 2` says nothing about `a` alone) or when no conjunct was dropped. Only
comparisons and `IN` lists without subqueries are copied, so no pattern or comprehension is planned twice.

### Alternation and multi-label nodes become branches

`-[:A|B]->` and `(m:Post:Comment)` are rewritten into branches with exactly one type per relationship and at most one
label per node, combined with `UNION ALL`. Only combinations consistent with the configured endpoint labels are kept,
and each branch is an ordinary pattern, so each keeps the CSR and re-rooting. When a later `MATCH` or `OPTIONAL MATCH`
reuses a variable that has multiple labels from an earlier `UNION ALL`, the planner distributes that clause across the
input branches (`plan_on_union_branches`) so each branch binds the variable to one concrete label and nodes with the
same ID in different tables stay separate.

A relationship type registered for several pairs of node tables is rewritten into alternation over its datasets,
so it goes through the same branching. The rewrite works on a copy of the parsed query, which keeps the type name
for `CypherQuery.relationship_types` and `type(r)`. Types with one dataset aren't rewritten.

The planner also checks endpoint labels on a single relationship type. For an undirected fixed hop
between different node tables, the registered labels determine which way to read the edge.
When the labels rule out every match, the planner keeps the pattern's output schema and gives DataFusion
an empty relation. A surrounding left join can then supply correctly typed nulls without scanning edges.
For a whole-node projection from that empty relation, the planner uses the actual tables from
the branches to build its columns. This also works for registered labels that contain a literal `|`.

When a query reads `labels(r)` or `type(r)` from a fixed-length relationship, each flat branch
projects its configured type beside the matched edge. The planner reserves the prefix `__lance_csr_type__`
for these columns. The union keeps that value on the row,
including through a `WITH` rename. A missing optional edge has a null type. Paths that already
produce a relationship record read its identity label directly. A query that only reads edge
properties keeps its existing projection. When an aggregate groups by `type(r)` or `labels(r)`,
it uses the type carried by the row and names the output column from the Cypher expression.

When an optional hop reuses an earlier relationship, its seed carries the bound endpoints
and, for multiple edge tables, the table that supplied the edge. Inline filters and simple
property comparisons also carry the properties they read. More complex expressions can
carry the whole edge. The left join compares the same columns as the distinct seed, so
parallel edges retain their multiplicity and an unread citation quote can stay out of the join.
For a named path the inventory already gives each relationship an occurrence ID. When nodes
are shared, the optional branch walks from them. With only a shared relationship it walks
the candidate edge tables once, even for a single input row. Both forms join back on the
occurrence, relationship type and endpoint labels, so row zero in two citation tables can
identify two different edges.

An optional hop such as `OPTIONAL MATCH (a)-[r:KNOWS]->(b) WHERE type(r) = $k` uses an ordinary left
join. The single outer CSR expansion evaluates its filter before the branch projects the relationship type.
The join filters the optional matches after that projection and keeps a null-extended row for each
`a` with no qualifying edge.

A variable-length segment with several types, such as `-[:hasType|isSubclassOf*1..20]->`, runs as one typed
[iterative traversal](../csr.md#variable-length-traversal) when every type and label is indexed. Otherwise it is
unrolled into the sequences of types whose endpoint labels chain, and each sequence is branched the same way.

Combinations that the configuration can't pin down are an error rather than a guess: joining an edge type to the
wrong node table silently matches wrong rows whenever two labels share ids.

The planner tracks typed relationship variables separately in each `UNION` arm and carries them through
`WITH` only when projected. A fresh untyped relationship branches over every configured type whose endpoint
labels fit, labelling each unlabeled end per branch. For a fixed-length relationship,
`type(r)` and `labels(r)` can read the type already known in each branch. These calls keep the
inventory route when an unnamed path binds a relationship variable and a variable-length
segment could reuse another segment's edge. A separate read of the whole relationship still needs its record.
It falls back to `PathMatch` (with typed node
records, so rows from different node tables stay apart) for every pattern in the query when the query reads a node
or relationship variable whole, since `PathMatch` returns those as records and the branches as columns; when an
untyped relationship is variable-length; or when a configured type has no endpoint labels, which only the Rust API
allows.

### List comprehensions keep each row once

`[p IN posts WHERE ...]` is evaluated relationally: the rows are numbered, each row's list becomes one row per element,
the filter (and any pattern predicate, through [`PathExists`](operators.md#pathexists-pattern-predicates-walked-in-place)
or its fallback) runs on those element rows, and the kept elements are counted or collected back per row number.
Two details keep this from repeating each row's data once per element:

- The list is unnested beside its element positions, so an element row holds its own item rather than a copy of the
  whole list.
- A list read from a column, such as `posts` from an earlier `collect(post)`, is not a grouping key on the way back.
  It is rebuilt once per row from its elements, in order (null for a null list, empty for an empty one), so when the
  comprehension doesn't read the list itself, projection pushdown drops it before the unnest.

A list of nodes binds each element to its node through a [`NodeLookup`](operators.md#nodelookup-group-by-id-then-look-up)
when the node table is in memory, rather than a hash join against the whole table.

### Two-hop counts from degrees

`MATCH (a)-[:R]->(b)-[:S]->(c) RETURN count(*)` counts paths, and the paths through a middle node `b` number
`n1(b) × n2(b)`: its neighbours on each side that pass that side's filters. `count_ops.rs` plans the count as
`Σ n1(b) × n2(b)` (eager aggregation, after Yan and Larson), so the work follows the edges, not the paths. Each hop
is planned from `b` on its own, after any filter on `b` alone, and grouped to one row per `b` before the two sides
join on `b`'s id. When both hops have the same type, Cypher's rule that a path uses each edge once excludes the pairs
that reuse the same physical self-loop at `b`. When parallel edges are indistinguishable under the hops' filters, the
planner subtracts `s1(b)` whenever both `s1(b) > 0` and `s2(b) > 0` (so `k` parallel self-loops exclude `k` self-pairs
and keep the `k(k - 1)` distinct pairs). When relationship property filters can split parallel self-loops on a directed
chain, the planner intersects the passing self-loop edge occurrence ids from both hops and subtracts that exact count.

Same-type hops that share an end, such as `(a)-[:R]->(b)<-[:R]-(c)`, or where both hops are undirected, exclude
every pair that reuses the same physical edge between `b` and a far end `x`: when parallel edges are indistinguishable,
`k` parallel edges between `b` and `x` exclude `k` pairs (`k1(b, x)` whenever both `k1(b, x) > 0` and `k2(b, x) > 0`).
These hops are grouped by both ends, `b` and the far end, and then by `b`, which gives `n1(b)`, `n2(b)` and the
excluded pairs in one pass over the edges; they don't count in place. Mixed directed and undirected same-type hops, or
shared-end hops with relationship property filters that can split parallel edges, keep the regular plan with exact edge
occurrence ids. An undirected hop's mean fan-out is the sum of both directions'.

The second hop can also be an `OPTIONAL MATCH (b)-[:S]->(c)` from the first hop's `b`. It is grouped per `b` the
same way and left-joined, and a `b` without a match contributes `n1(b)` rows, one per first-hop edge, with `c` null:
the count is `Σ n1(b) × coalesce(n2(b), 1)`, or `coalesce(n2(b), 0)` for `count(c)`, which skips nulls. The
optional clause's own `WHERE` filters the second hop's edges, including conditions on `b` alone, since a `b` it
rejects still keeps its null row. The two clauses don't share the rule that a path uses each edge once, so no pairs
are subtracted.

The rewrite applies when every `WHERE` condition reads one hop's variables, and the hops' mean fan-outs at `b` (from
the [join statistics](#join-statistics-for-graph-workloads)) say there are at least twice as many paths as edges. It
doesn't apply when the node the pattern starts from, after [re-rooting](#re-rooting-start-at-the-most-selective-node),
has its id fixed by an inline property or a `WHERE` equality with a literal or parameter: a walk from that one node
reads only its own paths, while counting degrees reads every edge of both hops. Other conditions don't stop the
rewrite yet, however selective, because the planner has no distinct counts for columns other than ids.

A relationship variable that no condition references is left unbound, so the CSR skips fetching its edge rows. When a side is a CSR hop with at most a far-end target filter, `CsrExpandNode::degrees_plan` lowers it directly into a degree-counting `CsrExpand` ([`degrees=`](operators.md#what-one-expansion-can-do)), emitting one row per node with its filtered neighbour and self-loop counts; any `$parameter` placeholders inside the target filter are exposed through `CsrExpandNode::expressions()` so cached plan templates bind them before optimization. Any other hop keeps the hash aggregate. On a graph of 100,000 people and 2.4
million `FOLLOWS` edges:

```text
MATCH (a:Person)-[r1:FOLLOWS]->(b:Person)-[r2:FOLLOWS]->(c:Person)
WHERE b.age < $age_1 AND c.age > $age_2 RETURN count(*) AS numpaths

ProjectionExec: expr=[CASE WHEN __paths@0 IS NOT NULL THEN __paths@0 ELSE 0 END as numpaths]
  AggregateExec: mode=Final, gby=[], aggr=[sum(__n1 * __n2 - CASE WHEN __s1 > 0 AND __s2 > 0 THEN __s1 ELSE 0 END) as __paths]
    CoalescePartitionsExec
      AggregateExec: mode=Partial, gby=[], aggr=[sum(__n1 * __n2 - CASE WHEN __s1 > 0 AND __s2 > 0 THEN __s1 ELSE 0 END) as __paths]
        HashJoinExec: mode=Partitioned, join_type=Inner, on=[(__m1@0, __m2@0)], projection=[__n1@1, __s1@2, __n2@4, __s2@5]
          RepartitionExec: partitioning=Hash([__m1@0], 10), input_partitions=10
            ProjectionExec: expr=[b__id@0 as __m1, __n1@1 as __n1, __s1@2 as __s1]
              CsrExpandExec: key=b__id, edges=2417738, take=c[], filter=age@0 > 25, degrees=[__n1, __s1]
                ProjectionExec: expr=[id@0 as b__id]
                  FilterExec: age@1 < 50, projection=[id@0]
                    KeyStatisticsExec: distinct=[id=100000]
                      DataSourceExec: partitions=10, partition_sizes=[2, 2, 2, 1, 1, 1, 1, 1, 1, 1]
          RepartitionExec: partitioning=Hash([__m2@0], 10), input_partitions=10
            ProjectionExec: expr=[b__id@0 as __m2, __n2@1 as __n2, __s2@2 as __s2]
              CsrExpandExec: key=b__id, edges=2417738, take=a[], degrees=[__n2, __s2]
                ProjectionExec: expr=[id@0 as b__id]
                  FilterExec: age@1 < 50, projection=[id@0]
                    KeyStatisticsExec: distinct=[id=100000]
                      DataSourceExec: partitions=10, partition_sizes=[2, 2, 2, 1, 1, 1, 1, 1, 1, 1]
```

### Grouped two-hop counts

The two-hop count rewrite also handles plain row counts grouped by direct properties of one node:

- **Eligibility:** requires a node index proving unique integer IDs on the middle node (preventing row
  multiplication from duplicate middle keys), plus the same fan-out gate and hop-local predicate checks as the
  scalar count. An outer grouping node bound by an ID equality keeps its selective walk instead of counting the
  opposite hop across the graph. Grouped optional matches skip this two-hop rewrite. Distinct counts, counts of nullable
  properties, mixed aggregates, computed grouping keys and multi-node groupings keep their regular plans.
- **Grouping by the middle node:** retains `n1(b) * n2(b)` minus edge-reuse exclusions as `__paths` per middle ID,
  uses a `NodeLookup` to fetch requested grouping properties, and sums weights by those properties (merging equal
  values across nodes, with null as a group key). Exclusions for identical far ends keep the `(middle, far end)`
  aggregates used by the scalar rewrite.
- **Grouping by an outer node:** emits one row per edge of the grouped hop, joins the other hop's count per middle
  node, and applies edge-reuse exclusions (subtracting `1` for a directed self-loop of the same type when `s2(b) > 0`,
  or subtracting `1` when a left-joined `(b, a)` count is positive for shared endpoints and undirected hops) before
  summing by the retained outer endpoint's properties.
- **Dropping zero weights:** both grouped plans remove zero weights before grouping so edges whose continuations
  are all excluded never emit a group with count `0` (unlike scalar `count(*)`, which still returns `0` on empty
  input).

On twelve nodes with complete directed `R` and `S` relationships (144 edges each), selected physical-plan
lines from `explain()` show the difference. Intermediate operators are omitted from these excerpts.

```cypher
MATCH (a:N)-[:R]->(b:N)-[:S]->(c:N) RETURN b.id, count(*) AS n
```

```text
AggregateExec: mode=FinalPartitioned, gby=[b__id@0 as b__id], aggr=[sum(__paths) as __agg_0]
CsrExpandExec: key=b__id, edges=144, take=a[], degrees=[__n1, __s1]
CsrExpandExec: key=b__id, edges=144, take=c[], degrees=[__n2, __s2]
```

```cypher
MATCH (a:N)-[:R]->(b:N)-[:S]->(c:N) RETURN a.id, count(*) AS n
```

```text
AggregateExec: mode=FinalPartitioned, gby=[a__id@0 as a__id], aggr=[sum(__paths) as __agg_0]
CsrExpandExec: key=b__id, edges=144, take=c[], degrees=[__n2, __s2]
CsrExpandExec: key=b__id, edges=144, take=a[a__id*]
```

### Counting the first hop per node

`MATCH (x)-[:R]->(m)-[:S]->(c) RETURN c.name, count(x)` doesn't need `x`'s rows, only how many there are for each
`m`. When every aggregate is a plain count of rows and nothing else reads `x` or the relationship, the planner
counts each `m`'s `x` neighbours through the same in-place degree count and sums them in place of the count. Where
the [start order](#re-rooting-start-at-the-most-selective-node) begins at `x`, it counts every `m`'s neighbours
once, plans the rest of the pattern from `m`, and joins the counts on `m`'s id. Where `x` comes later, it plans the
rest of the pattern without that hop and counts `x` on each of its rows, so a selective start still bounds the work.
Conditions on `x` alone filter the counted neighbours. It applies only with the CSR, when the hop's mean fan-out at
`m` is at least two, so that the counts are fewer than the edges, and when `x`'s id isn't fixed, as for the two-hop
count.

Without it, the first hop's edges come out of the CSR expansion one row each, and those rows reach the aggregate spread
over every partition, so each partition's partial aggregate holds a row for nearly every group. On the benchmark
graph that made `RETURN person.name, count(follower.id), city.city, city.state, city.country` over two hops about
three times slower than the join path. Counting first, the rest of the pattern and the aggregate see one row per
person:

```text
MATCH (follower:Person)-[:FOLLOWS]->(person:Person)-[:LIVES_IN]->(city:City)
RETURN person.name AS name, count(follower.id) AS numfollowers, city.city AS city, city.state AS state,
       city.country AS country ORDER BY numfollowers DESC LIMIT 1

SortPreservingMergeExec: [numfollowers@1 DESC], fetch=1
  SortExec: TopK(fetch=1), expr=[numfollowers@1 DESC], preserve_partitioning=[true]
    ProjectionExec: expr=[person__name@0 as name, CASE WHEN __agg_0@4 IS NOT NULL THEN __agg_0@4 ELSE 0 END as numfollowers, city__city@1 as city, city__state@2 as state, city__country@3 as country]
      AggregateExec: mode=FinalPartitioned, gby=[person__name@0 as person__name, city__city@1 as city__city, city__state@2 as city__state, city__country@3 as city__country], aggr=[sum(__n0) as __agg_0]
        RepartitionExec: partitioning=Hash([person__name@0, city__city@1, city__state@2, city__country@3], 10), input_partitions=10
          AggregateExec: mode=Partial, gby=[person__name@3 as person__name, city__city@0 as city__city, city__state@1 as city__state, city__country@2 as city__country], aggr=[sum(__n0) as __agg_0]
            ProjectionExec: expr=[city__city@1 as city__city, city__state@2 as city__state, city__country@3 as city__country, person__name@5 as person__name, __n0@6 as __n0]
              CsrExpandExec: key=person__id, edges=2417738, take=follower[], degrees=[__n0, __s0]
                RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
                  CsrExpandExec: key=city__id, edges=100000, take=person[person__id*, person__name]
                    ProjectionExec: expr=[id@0 as city__id, city@1 as city__city, state@2 as city__state, country@3 as city__country]
                      KeyStatisticsExec: distinct=[id=7117]
                        DataSourceExec: partitions=1, partition_sizes=[1]
```

### Counting optional neighbours

For `MATCH (a) OPTIONAL MATCH (a)-[:R]->(b) WITH a, count(b) AS d`, the final outer CSR expansion
counts neighbours on each input row. It keeps a zero when no neighbour passes the optional filter,
including when an earlier optional hop left the source null. Summing these counts preserves repeated
input rows and parallel edges. This applies to a single outer hop with no edge lookup when each aggregate
counts the target or its ID and the grouping keys use earlier bindings. A `count(*)` must count an unmatched row once, so it keeps
the ordinary expansion.

## Join statistics for graph workloads

Not every hop runs on the CSR, and the joins that remain need good cardinality estimates. DataFusion estimates an
equi-join's output as `L × R / max(NDV_l, NDV_r)`, using the number of distinct values (NDV) of each join key.
Neither `MemTable` nor `LanceTableProvider` reports distinct counts, so DataFusion substitutes the row count. For a
graph join chain, that turns a multi-million-row intermediate into an estimate of a few thousand rows, under the
128k-row `CollectLeft` threshold, and DataFusion then builds that intermediate as one single-threaded hash table.

`KeyStatisticsProvider` wraps each table and reports distinct counts for its node-id and edge-endpoint columns, taken
from the CSR when there is one and otherwise from one scan of the endpoint columns. Lance applies filters pushed into
its scan exactly, so no `FilterExec` is left to estimate them; for each `column = literal` filter pushed into the
scan on a column with a known distinct count, the provider divides the row count by that count, as DataFusion
estimates equality. Every other statistic comes from the inner table. The counts are cached per dataset version, so a `checkout_latest()` with no changes costs nothing.

### Cross joins build on the side with fewer rows

DataFusion's join selection picks a cross join's build side by `total_byte_size` when both inputs report one, and
falls back to row counts only when either doesn't. Lance scans report byte sizes since lance 14. That matters because
`CrossJoinExec` emits one output batch per build row: with a narrow many-row input on the build side and a wide
single row on the other, one batch becomes thousands of one-row batches, and every operator above the join pays its
per-batch cost thousands of times. IC3 does this when it joins the cities against its one-row `WITH ... LIMIT 1`
result: 1,340 one-row batches instead of one, and the query ran 14% slower in lazy mode.

The physical rule `CrossJoinBuildRows` (`cross_join_build_rows`) runs right after join selection, before distribution
enforcement, and swaps a cross join back when its build side has more estimated rows than its probe side. Hash and
nested-loop joins keep DataFusion's choice.
