# Execution plumbing

This page covers the supporting pieces that make the [custom operators](operators.md) run smoothly inside
DataFusion.

## Partitioning in-memory tables

A `MemTable` holding one large batch is one partition with one batch, and `RoundRobinBatch` repartitioning moves
whole batches. An operator that doesn't hash-repartition, such as `CsrExpandExec`, would then run on one thread over
all of the input. So the engine splits each in-memory table into zero-copy slices of 8,192 rows, spread over one
partition per core. Lance datasets are scanned by Lance's own parallel reader.

## Spreading an expansion's input

The same limit applies to rows that operators produce, not only to tables. An `UNWIND` of a collected list, or a
`CsrExpandExec` reading one partition, emits its rows as one batch in one partition. The `RoundRobinBatch`
repartition above it can't split that batch, and a `CollectLeft` hash join keeps its probe side's partitions, so the
`CsrExpandExec` that fans those rows out would run on one thread. IC9 hits this: its 3,000 friends from
`collect(...)` and `UNWIND` expand to 152,000 messages in one partition.

The physical rule `SpreadExpandInput` (`spread_expand_input`) runs just before DataFusion's final sanity check. It
follows each `CsrExpandExec`, `TrailWalkExec`, `PathExistsExec`, or `ShortestPathExec`'s input down through operators that keep the same number of partitions, stopping at
any other repartition. Where it reaches a `RoundRobinBatch` repartition fed by one partition, it inserts a
`SliceBatchesExec` below it. That operator cuts the first batches it sees into zero-copy slices until it has emitted
about one per output partition, and then passes later batches through whole, so a stream that already has many
batches costs nothing more. Each slice keeps at least 512 rows, so a batch of fewer than 1,024 rows stays whole.
Smaller slices cost more than they save: each is a Lance take in lazy mode, and slices fetched at once all take before
the expansion's shared count of fetched targets switches it to one scan of the target columns. With 128-row slices,
graph-benchmark-ldbc lookups that feed an expansion 8 to 121 rows ran 10 to 15% slower, and a 2,000-row input
fetching a wide column ran four times slower. An
input estimated at one row, such as a lookup by id, gets no slicer at all, and neither does one estimated at a full
batch (`datafusion.execution.batch_size`) or more per output partition: the round robin already spreads that many
batches, and slicing the first one only made graph-benchmark-ldbc q30's two-million-row scan slower. An input with no
row estimate, such as an `UNWIND`, is sliced:

```text
CsrExpandExec: key=b__id, edges=4, take=c[c__id*]
  RepartitionExec: partitioning=RoundRobinBatch(10), input_partitions=1
    SliceBatchesExec: pieces=10
      CsrExpandExec: key=a__id, edges=4, take=b[b__id*]
        ...
```

Requiring a hash repartition on every expansion's key also spreads such input, but it adds a repartition to point
lookups and to input that is already balanced, and hashing can put a hub's rows on one partition. Over the
graph-benchmark-ldbc queries, most of which take under a millisecond, that was 1.2 to 1.4 times slower overall
([#266](https://github.com/hyperdimensionalcomputingai/lance-csr/issues/266)).

## The plan template cache

Each [snapshot](../execution.md#snapshots-and-concurrency) keeps up to 128 unoptimized DataFusion plan templates,
least recently used first out, keyed by the query text and the types of its parameters. Running a query again with
new scalar `$parameters` skips parsing and graph planning, and only binds the new values. Some operators need literal
values while planning; when a template can't be built, the query is planned in full as before. `checkout_latest()` starts the
new snapshot with an empty cache.

## Relationship dataset lookup

The relationship mapping supplies two names. Cypher resolves a pattern and evaluates
`type(r)` using the relationship type. Dataset scans, namespace opens and the stored
CSR use `RelationshipMapping::table_name()`, which defaults to the type name. A type can
have several mappings, one per pair of node tables, and each has its own dataset name. The
[planner reads such a type as alternatives](optimizer.md#alternation-and-multi-label-nodes-become-branches)
over its datasets.

## Cooperative deadlines

DataFusion has no query deadline, and a nested-loop join over a Cartesian product can run for a long time without
producing a row. `with_execution_deadline` (in `query/deadline.rs`) installs the `DeadlineJoins` physical optimizer
rule for queries planned inside it. The rule adds a volatile deadline check to the filter of each nested-loop join,
so it fails with `Query timeout exceeded` while evaluating candidates even when nothing matches, and makes cross
joins yield to the runtime between batches so a timer can stop them. The Python `timeout` argument uses one deadline
for planning, execution and every streamed batch; see [timeouts](../api-reference.md#timeouts).

## Cypher functions

DataFusion's built-in functions don't always match Cypher's semantics, so the planner registers its own:

- `cypher_list` builds list literals: Cypher lists may mix types and Arrow lists hold one, so elements of different
  kinds become strings instead of failing to cast;
- `cypher_field` reads a struct field by name, ignoring case;
- Cypher math and scalar functions where DataFusion's equivalents differ;
- ordered folds and three-valued list predicates, built on DataFusion lambdas;
- vector distance and similarity functions for [vector search](../vector-search.md) inside Cypher.

## A workaround for COUNT DISTINCT

DataFusion 54 and 55 treat filtered distinct-count estimates as exact, so their `aggregate_statistics` physical rule can
answer a `count(DISTINCT ...)` from statistics that don't preserve empty-input semantics. When a plan contains a
distinct count, the engine removes that one rule for that query, leaving the caller's session unchanged. The
workaround goes once DataFusion's statistics handle empty inputs.

## Running from Python

The GIL is released while a query runs, so several Python threads can query one engine at the same time, and
`Ctrl-C` interrupts a running `execute()`.
