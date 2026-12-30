# DataFusion internals

This section is for contributors and for readers who want to know how lance-csr extends
[Apache DataFusion](https://datafusion.apache.org/) to run graph queries. You don't need any of it to use the engine:
[How it works](../execution.md) gives the short version.

lance-csr's goal is fast multi-hop traversal over data that already lives in [Lance](https://lance.org/),
with no import into a graph database and no second copy of the data. DataFusion is a strong relational engine, but a
graph hop written relationally is two hash joins, and a five-hop query is ten of them. lance-csr keeps DataFusion for
everything it already does well (filters, projections, aggregates, sorts, joins, vectorized multi-threaded execution)
and adds graph-aware pieces where relational plans fall short. The [compressed sparse row (CSR) index](../csr.md) is
the data structure those pieces read.

| Page | What it covers |
| --- | --- |
| [Custom operators](operators.md) | `CsrExpand`, `NodeLookup`, `PathExists`, `ShortestPath`, `PathMatch` and `KeyStatistics`, with their plans |
| [Optimizer rules and rewrites](optimizer.md) | The two logical optimizer rules, graph rewrites before DataFusion sees the plan, and join statistics |
| [Indexes and updates](indexes.md) | How the CSR adjacency and node indexes are laid out, and how `checkout_latest()` diffs Lance versions |
| [Execution plumbing](execution-plumbing.md) | Partitioning, the plan template cache, deadlines and Cypher functions |

## What lance-csr added to lance-graph

lance-csr is a fork of [lance-graph](https://github.com/lance-format/lance-graph), and the two parts of the engine have
different origins.

From [lance-graph](https://github.com/lance-format/lance-graph)
:   The Cypher parser and semantic analysis, the graph logical plan's core operators (`ScanByLabel`, `Expand`,
    `VariableLengthExpand`, `Filter`, `Unwind`, `Project`, `Distinct`, `Sort`, `Offset`, `Limit`), and the planner
    that turns them into DataFusion scans and joins, with variable-length paths unrolled into one branch per length.
    Vector search functions, releasing the GIL from Python, and a compact CSR neighbour store that lance-graph's query
    planner didn't use. lance-csr has since extended and fixed much of this code.

Added in lance-csr
:   Everything this section describes as a DataFusion extension: the extension nodes and their operators, the
    extension planner, the two optimizer rules, the deadline rule and the join statistics. Also the graph rewrites
    (re-rooting, alternation and multi-label branching), the `OptionalMatch`, `ShortestPath`, `PathMatch` and `PathExists`
    operators, the CSR adjacency and node indexes with incremental updates, engine snapshots, the plan template cache
    and the Cypher-specific functions.

[lance-graph](https://github.com/lance-format/lance-graph) plans every hop as joins, and lance-csr keeps that planning
as the fallback for any hop the CSR can't take. Each page in this section says what came from lance-graph where it
matters.

## Design principles

- **The data stays in Lance.** Tables are read through Lance's own `LanceTableProvider`. The graph indexes store
  Lance row addresses and row ids, so a hop fetches exactly the rows it needs with `take`, and an index never holds a
  copy of node or relationship properties.
- **Every graph operator is a DataFusion extension node.** It sits inside an ordinary DataFusion plan, so everything
  around it is still planned, optimized and executed by DataFusion.
- **Results never depend on the fast path.** Any hop the CSR can't express is planned as a hash join in the same plan.
  The test suite runs each supported shape with the CSR on and off and compares the answers.
- **Bounded, streaming operators.** The extension operators yield bounded output batches and resume where they left
  off, even inside a single high-degree node's neighbour list, and they check for cancellation as they go.
- **Immutable snapshots.** An engine holds a snapshot of pinned dataset versions plus the indexes built for them.
  `checkout_latest()` builds a replacement next to it, reusing whatever didn't change, and swaps it in atomically, so running
  queries never see a half-updated index.

## Where the extensions plug in

```mermaid
flowchart TD
    T["Cypher text"] --> P["Parse<br/><code>parser.rs</code>"]
    P --> S["Semantic analysis<br/><code>semantic.rs</code><br/>scopes, labels, $parameters"]
    S --> R["Graph rewrites<br/><code>pattern_order.rs</code><br/><code>pattern_alternatives.rs</code>"]
    R --> G["Graph logical plan<br/><code>logical_plan.rs</code><br/>ScanByLabel, Expand, VariableLengthExpand,<br/>ShortestPath, PathMatch, PathExists,<br/>ListComprehension, OptionalMatch"]
    G --> D["DataFusion logical plan<br/><code>datafusion_planner/</code><br/>scans + joins + extension nodes"]
    D --> O["DataFusion optimizer<br/>+ PushCsrTargetFilters<br/>+ PruneCsrTargetColumns<br/>+ ScanFilteredEdges"]
    O --> X["Physical planning<br/>CsrQueryPlanner → CsrExtensionPlanner"]
    X --> E["Execution<br/>CsrExpandExec, NodeLookupExec, PathExistsExec,<br/>ShortestPathExec, PathMatchExec,<br/>KeyStatisticsExec"]
    E --> B["Arrow record batches"]
```

Parsing, semantic analysis and the core of both logical plans came from
[lance-graph](https://github.com/lance-format/lance-graph). The graph rewrites, the extension nodes, the optimizer
rules and the extension planner were added in lance-csr. `engine.explain(query)` prints the graph logical plan, the
DataFusion logical plan and the physical plan, and every custom operator shows up in it by name.

## Every extension point

| DataFusion trait | lance-csr implementation | Role |
| --- | --- | --- |
| `UserDefinedLogicalNodeCore` | `CsrExpandNode`, `NodeLookupNode`, `PathExistsNode`, `ShortestPathNode`, `PathMatchNode`, `TrailWalkNode` | Graph operators as logical plan nodes |
| `ExecutionPlan` | `CsrExpandExec`, `NodeLookupExec`, `PathExistsExec`, `ShortestPathExec`, `PathMatchExec`, `TrailWalkExec`, `KeyStatisticsExec`, `SliceBatchesExec` | Their physical operators, and the slicer that spreads a one-batch input |
| `ExtensionPlanner` | `CsrExtensionPlanner` | Lowers each graph node to its `ExecutionPlan` |
| `QueryPlanner` | `CsrQueryPlanner` | Installs the extension planner on the session |
| `OptimizerRule` | `PushCsrTargetFilters`, `PruneCsrTargetColumns`, `ScanFilteredEdges` | Filter pushdown into extension nodes, column pruning, and reading the relationship table for a hop that only its properties filter |
| `PhysicalOptimizerRule` | `DeadlineJoins` (`query_deadline_joins`), `CrossJoinBuildRows` (`cross_join_build_rows`), `SpreadExpandInput` (`spread_expand_input`) | Cooperative deadlines in nested-loop and cross joins; cross joins build on the input with fewer rows; an expansion's one-batch input is [spread over partitions](execution-plumbing.md#spreading-an-expansions-input) |
| `TableFunctionImpl` | `GraphTableFunction` (`graph_table`) | A Cypher pattern inside SQL: its plan, returned as a view that DataFusion inlines into the SQL plan |
| `TableProvider` | `KeyStatisticsProvider` | Reports distinct counts of join keys so DataFusion sizes graph joins correctly |
| `ScalarUDFImpl` | `cypher_list`, `cypher_field`, Cypher math and scalar functions; vector distance and similarity functions (from [lance-graph](https://github.com/lance-format/lance-graph)) | Cypher semantics that DataFusion's built-ins don't match |
| `HigherOrderUDFImpl` | `CypherFold` (`list_folds.rs`) | Ordered `reduce()` folds and three-valued list predicates, on DataFusion lambdas |

Apart from the vector functions, every implementation in this table was added in lance-csr;
[lance-graph](https://github.com/lance-format/lance-graph) used no DataFusion extension points. `CypherEngine` builds one DataFusion session per snapshot (via `build_session_context` in `engine.rs`). It installs `CsrQueryPlanner` and adds `PushCsrTargetFilters`, `PruneCsrTargetColumns` and `ScanFilteredEdges`, in that order: pushing a filter into a hop first lets pruning drop columns that only that filter reads, and the columns left decide whether a scan can replace the hop. `SqlEngine` runs on a
`CypherEngine`'s snapshot and plans in a copy of its session with `graph_table` registered, so SQL and Cypher share
the planner, rules and statistics. Its plan cache holds whole SQL plans whose `GRAPH_TABLE` patterns were planned
as Cypher templates, so binding the SQL plan binds both.
Rust callers that bring
their own `SessionContext` must install `CsrQueryPlanner` themselves; contexts created by `CypherQuery` and
`CypherEngine` already have it.

## Source map

All paths are under
[`crates/lance-csr/src/`](https://github.com/hyperdimensionalcomputingai/lance-csr/tree/main/crates/lance-csr/src).

| File | What it holds | Origin |
| --- | --- | --- |
| `csr_expand/mod.rs` | `CsrExtensionPlanner`, `CsrQueryPlanner`, `PushCsrTargetFilters`, `AdaptiveOnce`, shared helpers and re-exports | lance-csr |
| `csr_expand/adjacency.rs` | `Adjacency`, `AdjacencyCatalog`, `Neighbors`, fragment diffing for `checkout_latest()` | lance-csr |
| `csr_expand/storage.rs` | `NodeRows`, `EdgeRows`, `TargetLookup`, `EdgeLookup`, adaptive scan/filter caches and `CompiledFilter` | lance-csr |
| `csr_expand/edge_scan.rs` | `ScanFilteredEdges` | lance-csr |
| `csr_expand/expand_exec.rs` | `CsrExpandNode` and `CsrExpandExec` | lance-csr |
| `csr_expand/node_lookup.rs` | `NodeLookupNode` and `NodeLookupExec` | lance-csr |
| `csr_expand/path_exists.rs` | `PathExistsNode` and `PathExistsExec` | lance-csr |
| `csr_expand/prune_columns.rs` | `PruneCsrTargetColumns` | lance-csr |
| `csr_expand/trail_walk.rs` | Shared CSR trail cursor (`TrailWalk`, `TrailWalkNode`, `TrailWalkExec`) | lance-csr |
| `csr_store.rs` | CSR files stored with `persist_csr` | lance-csr |
| `exec_metrics.rs` | The wrapper that records each operator's metrics for `explain(..., analyze=True)` | lance-csr |
| `csr_index.rs` | The compact CSR neighbour store | [lance-graph](https://github.com/lance-format/lance-graph); edge rows and their block packing (`PackedU64`) added in lance-csr, unused traversal helpers removed |
| `shortest_path.rs` | `ShortestPathNode` and `ShortestPathExec`, bidirectional and batched forward breadth-first search | lance-csr |
| `path_match.rs`, `path_inventory.rs`, `path_value.rs` | Named paths (the CSR walk and the edge inventory), Arrow path values | lance-csr |
| `cross_join_order.rs` | `CrossJoinBuildRows` | lance-csr |
| `spread_expand_input.rs` | `SpreadExpandInput` and `SliceBatchesExec` | lance-csr |
| `key_statistics.rs` | `KeyStatisticsProvider` and `KeyStatisticsExec` | lance-csr |
| `pattern_order.rs`, `pattern_alternatives.rs` | Re-rooting, predicates implied by an `OR`, alternation and multi-label branching | lance-csr |
| `logical_plan.rs` | Graph logical operators | [lance-graph](https://github.com/lance-format/lance-graph), extended in lance-csr |
| `datafusion_planner/` | Graph plan to DataFusion plan; `builder/expand_ops.rs` chooses CSR or join for each hop; `builder/count_ops.rs` plans counts from degrees; `list_folds.rs` holds `CypherFold` | [lance-graph](https://github.com/lance-format/lance-graph), extended in lance-csr |
| `engine.rs` | `CypherEngine`: snapshots, session setup, `checkout_latest()`, plan template cache, SQL entry points | lance-csr |
| `graph_table.rs` | The `GRAPH_TABLE` rewrite and `GraphTableFunction` | lance-csr |
| `query/deadline.rs` | `DeadlineJoins` and `with_execution_deadline` | lance-csr |
