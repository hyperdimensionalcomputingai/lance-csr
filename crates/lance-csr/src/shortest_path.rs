// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! `shortestPath` / `allShortestPaths` as a breadth-first search over the adjacency.
//!
//! [`ShortestPathNode`] takes rows that already bind both end nodes and appends, per
//! matching path, the path's length and its node ids (`<path>__length`, `<path>__nodes`),
//! repeating the input row once per path. Rows with no path within the length range are
//! dropped, as MATCH requires; OPTIONAL MATCH keeps them with nulls through its left join.
//!
//! The adjacency is the engine's CSR when it has one (`use_csr=True`). Otherwise the node has
//! a second input, a scan of the relationship's two endpoint columns, and builds an adjacency
//! from it once per query, shared by all partitions.
//!
//! A source with one target searches from both ends when reverse adjacency is available,
//! expanding the smaller complete frontier. The other sources search forward together, up
//! to 64 at a time, sharing each neighbour read (see [`search_sources`]). Predecessors
//! retain every shortest path, including parallel edges.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::array::Int64Builder;
use arrow::array::{Array, ArrayRef, AsArray, Int64Array, ListBuilder, RecordBatch, UInt32Array};
use arrow::compute::{cast, take};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef};
use datafusion::common::{DFSchema, DFSchemaRef};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use futures::lock::Mutex;
use futures::StreamExt;

use crate::csr_expand::{Adjacency, Neighbors};
use crate::error::{GraphError, Result};

type FastMap<K, V> = HashMap<K, V, ahash::RandomState>;
type FastSet<K> = HashSet<K, ahash::RandomState>;

/// One source's search: the depth of the nodes it reached, and their predecessors.
type Search = (FastMap<i64, u32>, FastMap<i64, Vec<i64>>);

/// Which way the search follows edges.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum SearchDirection {
    Outgoing,
    Incoming,
    Undirected,
}

/// The search parameters shared by the logical and physical nodes.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct ShortestPathSpec {
    /// Input columns holding the source and target node ids.
    pub source_column: String,
    pub target_column: String,
    pub direction: SearchDirection,
    pub min_hops: u32,
    pub max_hops: u32,
    /// Every shortest path, not just one.
    pub all: bool,
    /// Output column names.
    pub length_column: String,
    pub nodes_column: String,
    /// Endpoint columns of the edge scan (the second input), when there is no CSR.
    pub edge_source: String,
    pub edge_target: String,
}

/// Logical node; see the module docs.
#[derive(Clone)]
pub struct ShortestPathNode {
    input: LogicalPlan,
    /// Scan of the relationship's endpoints; `None` when `adjacency` is given.
    edges: Option<LogicalPlan>,
    adjacency: Option<Neighbors>,
    reverse_adjacency: Option<Neighbors>,
    spec: ShortestPathSpec,
    emit_nodes: bool,
    schema: DFSchemaRef,
}

impl ShortestPathNode {
    pub fn try_new(
        input: LogicalPlan,
        edges: Option<LogicalPlan>,
        adjacency: Option<Neighbors>,
        spec: ShortestPathSpec,
    ) -> Result<Self> {
        Self::with_node_output(input, edges, adjacency, spec, true)
    }

    fn with_node_output(
        input: LogicalPlan,
        edges: Option<LogicalPlan>,
        adjacency: Option<Neighbors>,
        spec: ShortestPathSpec,
        emit_nodes: bool,
    ) -> Result<Self> {
        if edges.is_none() == adjacency.is_none() {
            return Err(plan_error(
                "shortestPath needs exactly one of a CSR or an edge scan",
            ));
        }
        let mut fields = vec![Field::new(&spec.length_column, DataType::Int64, true)];
        if emit_nodes {
            fields.push(Field::new(
                &spec.nodes_column,
                DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
                true,
            ));
        }
        let added = DFSchema::try_from(Schema::new(fields))
            .map_err(|e| plan_error(&format!("shortestPath schema: {e}")))?;
        let schema = input
            .schema()
            .join(&added)
            .map_err(|e| plan_error(&format!("shortestPath schema: {e}")))?;
        Ok(Self {
            input,
            edges,
            adjacency,
            reverse_adjacency: None,
            spec,
            emit_nodes,
            schema: Arc::new(schema),
        })
    }

    pub(crate) fn without_unused_nodes(&self, used: &HashSet<String>) -> Option<Self> {
        if !self.emit_nodes || used.contains(&self.spec.nodes_column) {
            return None;
        }
        Self::with_node_output(
            self.input.clone(),
            self.edges.clone(),
            self.adjacency.clone(),
            self.spec.clone(),
            false,
        )
        .ok()
        .map(|node| node.with_reverse_adjacency(self.reverse_adjacency.clone()))
    }

    pub(crate) fn with_reverse_adjacency(mut self, adjacency: Option<Neighbors>) -> Self {
        self.reverse_adjacency = adjacency;
        self
    }
}

impl PartialEq for ShortestPathNode {
    fn eq(&self, other: &Self) -> bool {
        self.input == other.input
            && self.edges == other.edges
            && self.emit_nodes == other.emit_nodes
            && self.spec == other.spec
            && match (&self.reverse_adjacency, &other.reverse_adjacency) {
                (Some(a), Some(b)) => a.ptr_eq(b),
                (None, None) => true,
                _ => false,
            }
            && match (&self.adjacency, &other.adjacency) {
                (Some(a), Some(b)) => a.ptr_eq(b),
                (None, None) => true,
                _ => false,
            }
    }
}
impl Eq for ShortestPathNode {}
impl Hash for ShortestPathNode {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.input.hash(state);
        self.emit_nodes.hash(state);
        self.spec.hash(state);
    }
}
impl PartialOrd for ShortestPathNode {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (&self.spec, self.emit_nodes).partial_cmp(&(&other.spec, other.emit_nodes))
    }
}

// DataFusion formats every extension node while planning it; printing the input plan
// here would make that quadratic in the plan's depth.
impl std::fmt::Debug for ShortestPathNode {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        UserDefinedLogicalNodeCore::fmt_for_explain(self, f)
    }
}

impl UserDefinedLogicalNodeCore for ShortestPathNode {
    fn name(&self) -> &str {
        "ShortestPath"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        std::iter::once(&self.input)
            .chain(self.edges.as_ref())
            .collect()
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn necessary_children_exprs(&self, output_columns: &[usize]) -> Option<Vec<Vec<usize>>> {
        let mut needed = crate::csr_expand::necessary_input_columns(
            &self.input,
            output_columns,
            [
                self.spec.source_column.as_str(),
                self.spec.target_column.as_str(),
            ],
        )?;
        if let Some(edges) = &self.edges {
            let schema = edges.schema();
            let mut edge_cols = Vec::with_capacity(2);
            for name in [&self.spec.edge_source, &self.spec.edge_target] {
                let index = schema
                    .fields()
                    .iter()
                    .position(|f| f.name().eq_ignore_ascii_case(name))?;
                edge_cols.push(index);
            }
            edge_cols.sort_unstable();
            edge_cols.dedup();
            needed.push(edge_cols);
        }
        Some(needed)
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let s = &self.spec;
        write!(
            f,
            "ShortestPath: {} -> {}, {:?}, hops {}..{}, {}, {}",
            s.source_column,
            s.target_column,
            s.direction,
            s.min_hops,
            s.max_hops,
            if s.all { "all" } else { "one" },
            if self.adjacency.is_some() {
                "csr"
            } else {
                "edge scan"
            }
        )
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> datafusion::common::Result<Self> {
        let edges = if inputs.len() > 1 { inputs.pop() } else { None };
        let input = inputs.pop().ok_or_else(|| {
            datafusion::common::internal_datafusion_err!("ShortestPath has an input")
        })?;
        Self::with_node_output(
            input,
            edges,
            self.adjacency.clone(),
            self.spec.clone(),
            self.emit_nodes,
        )
        .map(|node| node.with_reverse_adjacency(self.reverse_adjacency.clone()))
        .map_err(|e| datafusion::common::DataFusionError::Plan(e.to_string()))
    }
}

/// Physical operator for [`ShortestPathNode`].
#[derive(Debug)]
pub struct ShortestPathExec {
    /// Per-partition metrics for `EXPLAIN ANALYZE`.
    metrics: datafusion::physical_plan::metrics::ExecutionPlanMetricsSet,
    input: Arc<dyn ExecutionPlan>,
    /// Single-partition edge scan, when there is no CSR.
    edges: Option<Arc<dyn ExecutionPlan>>,
    /// The CSR, or the adjacency built from `edges` by the first batch that needs it.
    adjacency: Arc<Mutex<Option<Neighbors>>>,
    reverse_adjacency: Option<Neighbors>,
    spec: ShortestPathSpec,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl ShortestPathExec {
    fn new(
        input: Arc<dyn ExecutionPlan>,
        edges: Option<Arc<dyn ExecutionPlan>>,
        adjacency: Option<Neighbors>,
        reverse_adjacency: Option<Neighbors>,
        spec: ShortestPathSpec,
        schema: SchemaRef,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            input.output_partitioning().clone(),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            metrics: Default::default(),
            input,
            edges,
            adjacency: Arc::new(Mutex::new(adjacency)),
            reverse_adjacency,
            spec,
            schema,
            properties,
        }
    }
}

impl DisplayAs for ShortestPathExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let s = &self.spec;
        write!(
            f,
            "ShortestPathExec: {} -> {}, {:?}, hops {}..{}, {}",
            s.source_column,
            s.target_column,
            s.direction,
            s.min_hops,
            s.max_hops,
            if s.all { "all" } else { "one" }
        )?;
        if self.schema.index_of(&s.nodes_column).is_err() {
            write!(f, ", length only")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for ShortestPathExec {
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ) -> datafusion::common::Result<
            datafusion::common::tree_node::TreeNodeRecursion,
        >,
    ) -> datafusion::common::Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn name(&self) -> &str {
        "ShortestPathExec"
    }

    fn metrics(&self) -> Option<datafusion::physical_plan::metrics::MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        std::iter::once(&self.input)
            .chain(self.edges.as_ref())
            .collect()
    }

    /// The edge scan must be one partition: the build reads it as a single stream. Without
    /// this, DataFusion's distribution rule drops a coalesce added at planning time and the
    /// build sees only partition 0's edges.
    fn required_input_distribution(&self) -> Vec<datafusion::physical_plan::Distribution> {
        use datafusion::physical_plan::Distribution;
        std::iter::once(Distribution::UnspecifiedDistribution)
            .chain(self.edges.as_ref().map(|_| Distribution::SinglePartition))
            .collect()
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let edges = if children.len() > 1 {
            children.pop()
        } else {
            None
        };
        let input = children.pop().ok_or_else(|| {
            datafusion::common::internal_datafusion_err!("ShortestPathExec has a child")
        })?;
        let mut exec = Self::new(
            input,
            edges,
            None,
            self.reverse_adjacency.clone(),
            self.spec.clone(),
            self.schema.clone(),
        );
        exec.adjacency = self.adjacency.clone();
        Ok(Arc::new(exec))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        let (input, input_time) =
            crate::exec_metrics::time_input(self.input.execute(partition, context.clone())?);
        let source_index = input.schema().index_of(&self.spec.source_column)?;
        let target_index = input.schema().index_of(&self.spec.target_column)?;
        let (cell, edges, spec, schema) = (
            self.adjacency.clone(),
            self.edges.clone(),
            self.spec.clone(),
            self.schema.clone(),
        );
        let out_schema = schema.clone();
        let reverse_adjacency = self.reverse_adjacency.clone();
        let batch_size = context.session_config().batch_size().max(1);
        let stream = futures::stream::try_unfold(
            (input, None::<Neighbors>, None::<PendingSearch>),
            move |(mut input, mut cached, mut pending)| {
                let reverse_adjacency = reverse_adjacency.clone();
                let (cell, edges, spec, schema, context) = (
                    cell.clone(),
                    edges.clone(),
                    spec.clone(),
                    schema.clone(),
                    context.clone(),
                );
                async move {
                    loop {
                        if pending.is_none() {
                            let Some(batch) = input.next().await else {
                                return Ok(None);
                            };
                            let adjacency = match &cached {
                                Some(adjacency) => adjacency,
                                None => {
                                    let built = {
                                        let mut slot = cell.lock().await;
                                        if slot.is_none() {
                                            *slot = Some(
                                                build_adjacency(
                                                    edges.clone(),
                                                    &spec,
                                                    context.clone(),
                                                )
                                                .await?,
                                            );
                                        }
                                        slot.clone().expect("just set")
                                    };
                                    cached.insert(built)
                                }
                            };
                            let distance_only =
                                !spec.all && schema.index_of(&spec.nodes_column).is_err();
                            pending = Some(
                                PendingSearch::new(
                                    batch?,
                                    source_index,
                                    target_index,
                                    adjacency,
                                    reverse_adjacency.as_ref().or_else(|| {
                                        (spec.direction == SearchDirection::Undirected)
                                            .then_some(adjacency)
                                    }),
                                    &spec,
                                    distance_only,
                                )
                                .await?,
                            );
                        }
                        if let Some(out) = pending
                            .as_mut()
                            .expect("pending just set")
                            .next_chunk(&spec, &schema, batch_size)
                            .await?
                        {
                            return Ok(Some((out, (input, cached, pending))));
                        }
                        pending = None;
                    }
                }
            },
        );
        let output: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(out_schema, stream));
        Ok(crate::exec_metrics::measure(
            output,
            &self.metrics,
            partition,
            input_time,
        ))
    }
}

/// The adjacency for a query without a CSR: built once from one pass of the edge scan,
/// in the direction(s) the search follows.
async fn build_adjacency(
    edges: Option<Arc<dyn ExecutionPlan>>,
    spec: &ShortestPathSpec,
    context: Arc<TaskContext>,
) -> datafusion::common::Result<Neighbors> {
    let edges = edges.expect("an edge scan when there is no CSR");
    let (src, dst) = (spec.edge_source.as_str(), spec.edge_target.as_str());
    let stream = edges.execute(0, context)?;
    let err = |e| datafusion::common::DataFusionError::External(Box::new(e));
    Ok(match spec.direction {
        SearchDirection::Outgoing => Neighbors::directed(Arc::new(
            Adjacency::build_with_address_column(stream, src, dst, None)
                .await
                .map_err(err)?,
        )),
        SearchDirection::Incoming => Neighbors::directed(Arc::new(
            Adjacency::build_with_address_column(stream, dst, src, None)
                .await
                .map_err(err)?,
        )),
        SearchDirection::Undirected => {
            let (out, inc) = Adjacency::build_pair_with_address_column(stream, src, dst, None)
                .await
                .map_err(err)?;
            Neighbors::undirected(Arc::new(out), Arc::new(inc))
        }
    })
}

/// Breadth-first search from `source` until every node in `targets` is reached (or the
/// frontier empties, or `max_hops`). Returns each reached node's depth and, for every node
/// at depth d > 0, its predecessors at depth d - 1. The reference for [`search_sources`].
#[cfg(test)]
async fn search(
    adjacency: &Neighbors,
    source: i64,
    targets: &HashSet<i64>,
    max_hops: u32,
) -> (FastMap<i64, u32>, FastMap<i64, Vec<i64>>) {
    let mut depth: FastMap<i64, u32> = FastMap::default();
    let mut parents: FastMap<i64, Vec<i64>> = FastMap::default();
    depth.insert(source, 0);
    let mut remaining: HashSet<i64> = targets.iter().copied().filter(|t| *t != source).collect();
    let mut frontier = vec![source];
    let mut level = 0;
    while !frontier.is_empty() && !remaining.is_empty() && level < max_hops {
        level += 1;
        let next = expand_level(adjacency, &frontier, level, &mut depth, &mut parents).await;
        // Finish the level before stopping, so every shortest path is recorded.
        for n in &next {
            remaining.remove(n);
        }
        frontier = next;
    }
    (depth, parents)
}

/// Sources per [`search_sources`] call: one bit of a machine word each.
const LANES: usize = 64;

/// What the searches of one [`search_sources`] call know about a node. Bit `i` of a mask
/// stands for the search from the call's `i`th source.
#[derive(Default)]
struct Reached {
    /// Searches that reached the node at an earlier level.
    seen: u64,
    /// Searches reaching it at the level being expanded.
    next: u64,
    /// One `(predecessor, searches it is a shortest-path predecessor for)` per edge that
    /// reached the node, so parallel edges and ties stay distinct.
    parents: Vec<(i64, u64)>,
}

/// Forward breadth-first searches from up to [`LANES`] distinct sources at once, each until
/// its own targets are reached (or its frontier empties, or `max_hops`).
///
/// The searches advance level by level together. A node's neighbours are read once per
/// level for all the searches whose frontier holds it, and the state kept per node is
/// shared: two masks and one predecessor record per edge, whatever the number of sources.
/// Searching the sources one at a time repeats the neighbour reads and keeps a depth and a
/// predecessor list per source for every node reached, which dominated the cost when
/// searches overlapped.
///
/// Returns, per source, the depth of the source and of each target reached, and the
/// predecessors of every node on a shortest path to one of those targets: the part of a
/// single search's result that [`paths_to`] reads.
async fn search_sources(
    adjacency: &Neighbors,
    requests: &[(i64, &HashSet<i64>)],
    max_hops: u32,
) -> Vec<Search> {
    assert!(requests.len() <= LANES);
    let mut results: Vec<Search> = requests.iter().map(|_| Default::default()).collect();
    let mut remaining: Vec<Vec<i64>> = requests
        .iter()
        .map(|(s, ts)| ts.iter().copied().filter(|t| t != s).collect())
        .collect();
    let mut reached: FastMap<i64, Reached> = FastMap::default();
    let mut frontier: Vec<(i64, u64)> = Vec::new();
    let mut active = 0_u64;
    for (i, (source, _)) in requests.iter().enumerate() {
        results[i].0.insert(*source, 0);
        let seen = &mut reached.entry(*source).or_default().seen;
        debug_assert_eq!(*seen, 0, "sources are distinct");
        *seen = 1 << i;
        if !remaining[i].is_empty() {
            active |= 1 << i;
            frontier.push((*source, 1 << i));
        }
    }
    let mut work = 0_usize;
    for level in 1..=max_hops {
        if frontier.is_empty() || active == 0 {
            break;
        }
        let mut touched = Vec::new();
        for &(node, mask) in &frontier {
            // Searches that found their last target stop expanding.
            let mask = mask & active;
            let previous_work = work;
            let mut position = crate::csr_expand::NeighborPosition::default();
            let candidates = (mask != 0)
                .then(|| adjacency.candidates_from::<false>(node, &mut position))
                .into_iter()
                .flatten();
            for candidate in candidates {
                work += 1;
                if work.is_multiple_of(1024) {
                    crate::csr_expand::cooperative_yield().await;
                }
                let Some((n, _)) = candidate else {
                    continue;
                };
                let n = n as i64;
                let state = reached.entry(n).or_default();
                // `seen` changes only after the level, so every shortest path is recorded.
                let lanes = mask & !state.seen;
                if lanes == 0 {
                    continue;
                }
                if state.next == 0 {
                    touched.push(n);
                }
                state.next |= lanes;
                state.parents.push((node, lanes));
            }
            if work == previous_work {
                work += 1;
                if work.is_multiple_of(1024) {
                    crate::csr_expand::cooperative_yield().await;
                }
            }
        }
        frontier.clear();
        for node in touched {
            let state = reached.get_mut(&node).expect("touched");
            state.seen |= state.next;
            frontier.push((node, std::mem::take(&mut state.next)));
        }
        for (i, targets) in remaining.iter_mut().enumerate() {
            let bit = 1_u64 << i;
            if active & bit == 0 {
                continue;
            }
            targets.retain(|t| {
                let found = reached.get(t).is_some_and(|state| state.seen & bit != 0);
                if found {
                    results[i].0.insert(*t, level);
                }
                !found
            });
            if targets.is_empty() {
                active &= !bit;
            }
        }
    }
    // Each search's own predecessors, walking back from the targets it reached.
    for (i, (depth, parents)) in results.iter_mut().enumerate() {
        let bit = 1_u64 << i;
        let mut pending: Vec<i64> = depth.keys().copied().collect();
        while let Some(node) = pending.pop() {
            work += 1;
            if work.is_multiple_of(1024) {
                crate::csr_expand::cooperative_yield().await;
            }
            if parents.contains_key(&node) {
                continue;
            }
            let own: Vec<i64> = reached[&node]
                .parents
                .iter()
                .filter(|(_, lanes)| lanes & bit != 0)
                .map(|(parent, _)| *parent)
                .collect();
            // The source has none, and `paths_to` ends a path at a node without an entry.
            if !own.is_empty() {
                pending.extend(&own);
                parents.insert(node, own);
            }
        }
    }
    results
}

/// Single-source distance-only BFS for `!all` queries without node output.
/// Uses an 8-byte `FastSet<i64>` for visited nodes, skips `visited` insertions on
/// `level == max_hops`, and returns immediately once every target is found.
async fn search_single_source_distance(
    adjacency: &Neighbors,
    source: i64,
    targets: &HashSet<i64>,
    max_hops: u32,
) -> FastMap<i64, u32> {
    let mut depth: FastMap<i64, u32> = FastMap::default();
    depth.insert(source, 0);
    let mut remaining: FastSet<i64> = targets.iter().copied().filter(|&t| t != source).collect();
    if remaining.is_empty() || max_hops == 0 {
        return depth;
    }
    let mut visited: FastSet<i64> = FastSet::default();
    visited.insert(source);
    let mut frontier = vec![source];
    let mut next = Vec::new();
    let mut work = 0_usize;
    for level in 1..=max_hops {
        if frontier.is_empty() || remaining.is_empty() {
            break;
        }
        let final_level = level == max_hops;
        next.clear();
        for &node in &frontier {
            let previous_work = work;
            let mut position = crate::csr_expand::NeighborPosition::default();
            for candidate in adjacency.candidates_from::<false>(node, &mut position) {
                work += 1;
                if work.is_multiple_of(1024) {
                    crate::csr_expand::cooperative_yield().await;
                }
                let Some((n, _)) = candidate else {
                    continue;
                };
                let n = n as i64;
                if !final_level && !visited.insert(n) {
                    continue;
                }
                if remaining.remove(&n) {
                    depth.insert(n, level);
                    if remaining.is_empty() {
                        return depth;
                    }
                }
                if !final_level {
                    next.push(n);
                }
            }
            if work == previous_work {
                work += 1;
                if work.is_multiple_of(1024) {
                    crate::csr_expand::cooperative_yield().await;
                }
            }
        }
        std::mem::swap(&mut frontier, &mut next);
    }
    depth
}

/// Distance-only variant of [`search_sources`] for single-path (`!all`) queries that do not
/// materialize path nodes. Skips predecessor lists and backtracking, and avoids inserting
/// final-level (`level == max_hops`) nodes into `reached`.
async fn search_sources_distance(
    adjacency: &Neighbors,
    requests: &[(i64, &HashSet<i64>)],
    max_hops: u32,
) -> Vec<Search> {
    assert!(requests.len() <= LANES);
    if let [(source, targets)] = requests {
        let depth = search_single_source_distance(adjacency, *source, targets, max_hops).await;
        return vec![(depth, FastMap::default())];
    }
    let mut results: Vec<Search> = requests.iter().map(|_| Default::default()).collect();
    let mut remaining_count = [0_usize; LANES];
    let mut target_lanes: FastMap<i64, u64> = FastMap::default();
    let mut reached: FastMap<i64, (u64, u64)> = FastMap::default();
    let mut frontier: Vec<(i64, u64)> = Vec::new();
    let mut active = 0_u64;
    for (i, (source, targets)) in requests.iter().enumerate() {
        let bit = 1_u64 << i;
        results[i].0.insert(*source, 0);
        let seen = &mut reached.entry(*source).or_default().0;
        debug_assert_eq!(*seen, 0, "sources are distinct");
        *seen = bit;
        let mut count = 0_usize;
        for &target in *targets {
            if target != *source {
                *target_lanes.entry(target).or_default() |= bit;
                count += 1;
            }
        }
        remaining_count[i] = count;
        if count > 0 {
            active |= bit;
            frontier.push((*source, bit));
        }
    }
    let mut work = 0_usize;
    let mut touched = Vec::new();
    for level in 1..=max_hops {
        if frontier.is_empty() || active == 0 {
            break;
        }
        let final_level = level == max_hops;
        touched.clear();
        for &(node, raw_mask) in &frontier {
            let mut mask = raw_mask & active;
            if mask == 0 {
                continue;
            }
            let previous_work = work;
            let mut position = crate::csr_expand::NeighborPosition::default();
            for candidate in adjacency.candidates_from::<false>(node, &mut position) {
                work += 1;
                if work.is_multiple_of(1024) {
                    crate::csr_expand::cooperative_yield().await;
                }
                let Some((n, _)) = candidate else {
                    continue;
                };
                let n = n as i64;
                let lanes = if final_level {
                    mask
                } else {
                    let state = reached.entry(n).or_default();
                    let new_lanes = mask & !(state.0 | state.1);
                    if new_lanes == 0 {
                        continue;
                    }
                    if state.1 == 0 {
                        touched.push(n);
                    }
                    state.1 |= new_lanes;
                    new_lanes
                };
                if let Some(wanted) = target_lanes.get_mut(&n) {
                    let mut hit = lanes & *wanted;
                    if hit != 0 {
                        *wanted &= !hit;
                        while hit != 0 {
                            let lane = hit.trailing_zeros() as usize;
                            hit &= hit - 1;
                            results[lane].0.insert(n, level);
                            remaining_count[lane] -= 1;
                            if remaining_count[lane] == 0 {
                                active &= !(1_u64 << lane);
                            }
                        }
                        mask &= active;
                        if mask == 0 {
                            break;
                        }
                    }
                }
            }
            if active == 0 {
                break;
            }
            if work == previous_work {
                work += 1;
                if work.is_multiple_of(1024) {
                    crate::csr_expand::cooperative_yield().await;
                }
            }
        }
        if final_level || active == 0 {
            break;
        }
        frontier.clear();
        for &node in &touched {
            let state = reached.get_mut(&node).expect("touched");
            let next_mask = std::mem::take(&mut state.1);
            state.0 |= next_mask;
            let live = next_mask & active;
            if live != 0 {
                frontier.push((node, live));
            }
        }
    }
    results
}

/// Finish the whole level so parallel edges and alternative shortest paths survive.
async fn expand_level(
    adjacency: &Neighbors,
    frontier: &[i64],
    level: u32,
    depth: &mut FastMap<i64, u32>,
    parents: &mut FastMap<i64, Vec<i64>>,
) -> Vec<i64> {
    let mut next = Vec::new();
    let mut work = 0_usize;
    for &node in frontier {
        let previous_work = work;
        let mut position = crate::csr_expand::NeighborPosition::default();
        for candidate in adjacency.candidates_from::<false>(node, &mut position) {
            work += 1;
            if work.is_multiple_of(1024) {
                crate::csr_expand::cooperative_yield().await;
            }
            let Some((n, _)) = candidate else {
                continue;
            };
            let n = n as i64;
            match depth.get(&n) {
                Some(&d) if d == level => parents.entry(n).or_default().push(node),
                Some(_) => {}
                None => {
                    depth.insert(n, level);
                    parents.insert(n, vec![node]);
                    next.push(n);
                }
            }
        }
        if work == previous_work {
            work += 1;
            if work.is_multiple_of(1024) {
                crate::csr_expand::cooperative_yield().await;
            }
        }
    }
    next
}

/// Search a single pair using complete layers from the smaller frontier. At the
/// first intersection every meeting node lies on the same depth cut of a shortest path.
pub(crate) async fn search_bidirectional(
    forward: &Neighbors,
    reverse: &Neighbors,
    source: i64,
    target: i64,
    max_hops: u32,
) -> (FastMap<i64, u32>, FastMap<i64, Vec<i64>>) {
    let mut depth = FastMap::default();
    let mut parents = FastMap::default();
    depth.insert(source, 0);
    if source == target {
        return (depth, parents);
    }
    let mut reverse_depth = FastMap::default();
    let mut reverse_parents: FastMap<i64, Vec<i64>> = FastMap::default();
    reverse_depth.insert(target, 0);
    let (mut frontier, mut reverse_frontier) = (vec![source], vec![target]);
    let (mut level, mut reverse_level) = (0, 0);
    while !frontier.is_empty() && !reverse_frontier.is_empty() && level + reverse_level < max_hops {
        if frontier.len() <= reverse_frontier.len() {
            level += 1;
            frontier = expand_level(forward, &frontier, level, &mut depth, &mut parents).await;
        } else {
            reverse_level += 1;
            reverse_frontier = expand_level(
                reverse,
                &reverse_frontier,
                reverse_level,
                &mut reverse_depth,
                &mut reverse_parents,
            )
            .await;
        }
        let mut pending: Vec<_> = frontier
            .iter()
            .copied()
            .filter(|n| reverse_depth.get(n) == Some(&reverse_level))
            .collect();
        if pending.is_empty() {
            continue;
        }
        // Reverse only the DAG beyond this cut; stitching at several depths duplicates paths.
        let mut visited = HashSet::new();
        let mut work = 0_usize;
        while let Some(node) = pending.pop() {
            work += 1;
            if work.is_multiple_of(1024) {
                crate::csr_expand::cooperative_yield().await;
            }
            if !visited.insert(node) {
                continue;
            }
            if let Some(next) = reverse_parents.get(&node) {
                for &n in next {
                    parents.entry(n).or_default().push(node);
                    pending.push(n);
                }
            }
        }
        depth.insert(target, level + reverse_level);
        break;
    }
    (depth, parents)
}

/// Distance-only bidirectional BFS for single-path (`!all`) queries that do not materialize
/// path nodes. Stops immediately on the first edge intersecting the opposite visited set,
/// skipping predecessor lists and reverse DAG stitching.
async fn search_bidirectional_distance(
    forward: &Neighbors,
    reverse: &Neighbors,
    source: i64,
    target: i64,
    max_hops: u32,
) -> Option<u32> {
    if source == target {
        return Some(0);
    }
    let mut visited_fwd: FastSet<i64> = FastSet::default();
    let mut visited_rev: FastSet<i64> = FastSet::default();
    visited_fwd.insert(source);
    visited_rev.insert(target);
    let (mut frontier, mut reverse_frontier) = (vec![source], vec![target]);
    let (mut level, mut reverse_level) = (0_u32, 0_u32);
    let mut work = 0_usize;
    while !frontier.is_empty() && !reverse_frontier.is_empty() && level + reverse_level < max_hops {
        let (adj, cur_frontier, cur_visited, other_visited) =
            if frontier.len() <= reverse_frontier.len() {
                level += 1;
                (forward, &mut frontier, &mut visited_fwd, &visited_rev)
            } else {
                reverse_level += 1;
                (
                    reverse,
                    &mut reverse_frontier,
                    &mut visited_rev,
                    &visited_fwd,
                )
            };
        let final_step = level + reverse_level == max_hops;
        let mut next = Vec::new();
        for &node in cur_frontier.iter() {
            let previous_work = work;
            let mut position = crate::csr_expand::NeighborPosition::default();
            for candidate in adj.candidates_from::<false>(node, &mut position) {
                work += 1;
                if work.is_multiple_of(1024) {
                    crate::csr_expand::cooperative_yield().await;
                }
                let Some((n, _)) = candidate else {
                    continue;
                };
                let n = n as i64;
                if other_visited.contains(&n) {
                    return Some(level + reverse_level);
                }
                if !final_step && cur_visited.insert(n) {
                    next.push(n);
                }
            }
            if work == previous_work {
                work += 1;
                if work.is_multiple_of(1024) {
                    crate::csr_expand::cooperative_yield().await;
                }
            }
        }
        *cur_frontier = next;
    }
    None
}

/// Lazy depth-first cursor over a BFS predecessor DAG. Keeps only the active path on
/// the stack, so enumeration uses O(depth) memory regardless of how many shortest paths
/// exist. Retains its cooperative yield budget across calls so enumerating many shallow
/// paths still yields periodically for cancellation.
pub(crate) struct PredecessorPaths {
    stack: Vec<(i64, usize)>,
    all: bool,
    done: bool,
    work: usize,
}

impl PredecessorPaths {
    pub(crate) fn new(target: i64, all: bool) -> Self {
        Self {
            stack: vec![(target, 0)],
            all,
            done: false,
            work: 0,
        }
    }

    /// Advance to the next shortest path and return the active stack in target-to-source
    /// order. Each `(node, _)` entry is one vertex along the path.
    pub(crate) async fn next_stack(
        &mut self,
        parents: &FastMap<i64, Vec<i64>>,
    ) -> Option<&[(i64, usize)]> {
        if self.done {
            return None;
        }
        while let Some((node, next)) = self.stack.last_mut() {
            self.work += 1;
            if self.work >= 1024 {
                self.work = 0;
                crate::csr_expand::cooperative_yield().await;
            }
            match parents.get(node) {
                None if *next == 0 => {
                    *next = 1;
                    self.done = !self.all;
                    // Account for the work of materializing the emitted path as well.
                    self.work += self.stack.len();
                    return Some(&self.stack);
                }
                Some(ps) if *next < ps.len() => {
                    let parent = ps[*next];
                    *next += 1;
                    self.stack.push((parent, 0));
                }
                _ => {
                    self.stack.pop();
                }
            }
        }
        None
    }
}

/// Shortest paths from the search source to `target`, as node ids from source to target:
/// all of them, or the first found.
#[cfg(test)]
async fn paths_to(target: i64, parents: &FastMap<i64, Vec<i64>>, all: bool) -> Vec<Vec<i64>> {
    let mut out = Vec::new();
    let mut cursor = PredecessorPaths::new(target, all);
    while let Some(stack) = cursor.next_stack(parents).await {
        out.push(stack.iter().rev().map(|&(n, _)| n).collect());
    }
    out
}

/// Count paths through the predecessor DAG in O(V + E) time via memoized post-order DFS.
/// Preserves parallel-edge multiplicity because duplicate entries in `parents[u]` are summed.
/// Returns `None` when the exact count overflows `usize`.
async fn path_count(target: i64, parents: &FastMap<i64, Vec<i64>>) -> Option<usize> {
    let mut memo: FastMap<i64, usize> = FastMap::default();
    let mut stack: Vec<(i64, bool)> = vec![(target, false)];
    let mut work = 0_usize;
    while let Some((node, expanded)) = stack.pop() {
        work += 1;
        if work.is_multiple_of(1024) {
            crate::csr_expand::cooperative_yield().await;
        }
        if memo.contains_key(&node) {
            continue;
        }
        let Some(previous) = parents.get(&node) else {
            memo.insert(node, 1);
            continue;
        };
        if expanded {
            let mut total = 0_usize;
            for p in previous {
                total = total.checked_add(memo[p])?;
            }
            memo.insert(node, total);
        } else {
            stack.push((node, true));
            for &p in previous {
                if !memo.contains_key(&p) {
                    stack.push((p, false));
                }
            }
        }
    }
    Some(memo.get(&target).copied().unwrap_or(1))
}

enum RowEmission {
    Paths {
        source: i64,
        depth: i64,
        cursor: PredecessorPaths,
    },
    Count {
        depth: i64,
        remaining: usize,
    },
}

/// Incremental, batch-bounded emission of shortest paths for one input `RecordBatch`.
/// Keeps cursor state between output batches so full-node paths stream without buffering
/// every path in memory and length-only multiplicities emit in bounded chunks.
struct PendingSearch {
    batch: RecordBatch,
    sources: Int64Array,
    targets: Int64Array,
    searches: FastMap<i64, Search>,
    row: usize,
    emission: Option<RowEmission>,
}

impl PendingSearch {
    async fn new(
        batch: RecordBatch,
        source_index: usize,
        target_index: usize,
        adjacency: &Neighbors,
        reverse_adjacency: Option<&Neighbors>,
        spec: &ShortestPathSpec,
        distance_only: bool,
    ) -> datafusion::common::Result<Self> {
        let sources = cast(batch.column(source_index), &DataType::Int64)?
            .as_primitive::<Int64Type>()
            .clone();
        let targets = cast(batch.column(target_index), &DataType::Int64)?
            .as_primitive::<Int64Type>()
            .clone();
        // Targets per source, so each source is searched once for the whole batch.
        let mut by_source: FastMap<i64, HashSet<i64>> = FastMap::default();
        for i in 0..batch.num_rows() {
            if sources.is_valid(i) && targets.is_valid(i) {
                by_source
                    .entry(sources.value(i))
                    .or_default()
                    .insert(targets.value(i));
            }
        }
        let mut searches = FastMap::default();
        let mut forward = Vec::new();
        for (&source, targets) in &by_source {
            let mut iter = targets.iter();
            match (reverse_adjacency, iter.next(), iter.next()) {
                (Some(reverse), Some(&target), None) => {
                    let result = if distance_only {
                        let mut depth = FastMap::default();
                        if let Some(d) = search_bidirectional_distance(
                            adjacency,
                            reverse,
                            source,
                            target,
                            spec.max_hops,
                        )
                        .await
                        {
                            depth.insert(target, d);
                        }
                        (depth, FastMap::default())
                    } else {
                        search_bidirectional(adjacency, reverse, source, target, spec.max_hops)
                            .await
                    };
                    searches.insert(source, result);
                }
                _ => forward.push((source, targets)),
            }
        }
        for sources in forward.chunks(LANES) {
            let results = if distance_only {
                search_sources_distance(adjacency, sources, spec.max_hops).await
            } else {
                search_sources(adjacency, sources, spec.max_hops).await
            };
            searches.extend(sources.iter().map(|(source, _)| *source).zip(results));
        }
        Ok(Self {
            batch,
            sources,
            targets,
            searches,
            row: 0,
            emission: None,
        })
    }

    async fn next_chunk(
        &mut self,
        spec: &ShortestPathSpec,
        schema: &SchemaRef,
        batch_size: usize,
    ) -> datafusion::common::Result<Option<RecordBatch>> {
        let limit = batch_size.max(1);
        let mut rows = Vec::new();
        let mut lengths = Vec::new();
        let mut nodes = schema
            .index_of(&spec.nodes_column)
            .ok()
            .map(|_| ListBuilder::new(Int64Builder::new()));
        let mut emit_work = 0_usize;

        while self.row < self.batch.num_rows() && rows.len() < limit {
            if self.emission.is_none() {
                if !(self.sources.is_valid(self.row) && self.targets.is_valid(self.row)) {
                    self.row += 1;
                    continue;
                }
                let (s, t) = (self.sources.value(self.row), self.targets.value(self.row));
                let (depth, parents) = &self.searches[&s];
                let Some(&d) = depth.get(&t) else {
                    self.row += 1;
                    continue;
                };
                if d < spec.min_hops || d > spec.max_hops {
                    self.row += 1;
                    continue;
                }
                self.emission = Some(if nodes.is_some() {
                    RowEmission::Paths {
                        source: s,
                        depth: i64::from(d),
                        cursor: PredecessorPaths::new(t, spec.all),
                    }
                } else if spec.all {
                    // Equal-length alternatives, including parallel edges, each emit a row.
                    let count = path_count(t, parents).await.ok_or_else(|| {
                        datafusion::common::DataFusionError::Execution(
                            "allShortestPaths matched too many paths to materialize \
                             (count exceeds platform limit)"
                                .to_string(),
                        )
                    })?;
                    RowEmission::Count {
                        depth: i64::from(d),
                        remaining: count,
                    }
                } else {
                    RowEmission::Count {
                        depth: i64::from(d),
                        remaining: 1,
                    }
                });
            }

            let finished = match self.emission.as_mut().expect("emission just set") {
                RowEmission::Paths {
                    source,
                    depth,
                    cursor,
                } => {
                    let parents = &self.searches[source].1;
                    let nodes = nodes.as_mut().expect("nodes builder present");
                    let mut done = false;
                    while rows.len() < limit {
                        let Some(stack) = cursor.next_stack(parents).await else {
                            done = true;
                            break;
                        };
                        for &(n, _) in stack.iter().rev() {
                            nodes.values().append_value(n);
                        }
                        nodes.append(true);
                        rows.push(self.row as u32);
                        lengths.push(*depth);
                    }
                    done
                }
                RowEmission::Count { depth, remaining } => {
                    let take_n = (*remaining).min(limit - rows.len());
                    rows.extend(std::iter::repeat_n(self.row as u32, take_n));
                    lengths.extend(std::iter::repeat_n(*depth, take_n));
                    *remaining -= take_n;
                    emit_work += take_n;
                    if emit_work >= 1024 {
                        emit_work = 0;
                        crate::csr_expand::cooperative_yield().await;
                    }
                    *remaining == 0
                }
            };

            if finished {
                self.emission = None;
                self.row += 1;
            }
        }

        if rows.is_empty() {
            return Ok(None);
        }
        let rows = UInt32Array::from(rows);
        let mut columns: Vec<ArrayRef> = self
            .batch
            .columns()
            .iter()
            .map(|c| take(c.as_ref(), &rows, None))
            .collect::<std::result::Result<_, _>>()?;
        columns.push(Arc::new(Int64Array::from(lengths)));
        if let Some(mut nodes) = nodes {
            columns.push(Arc::new(nodes.finish()));
        }
        Ok(Some(RecordBatch::try_new(schema.clone(), columns)?))
    }
}

#[cfg(test)]
async fn search_batch(
    batch: &RecordBatch,
    source_index: usize,
    target_index: usize,
    adjacency: &Neighbors,
    reverse_adjacency: Option<&Neighbors>,
    spec: &ShortestPathSpec,
    schema: &SchemaRef,
) -> datafusion::common::Result<RecordBatch> {
    let distance_only = !spec.all && schema.index_of(&spec.nodes_column).is_err();
    let mut pending = PendingSearch::new(
        batch.clone(),
        source_index,
        target_index,
        adjacency,
        reverse_adjacency,
        spec,
        distance_only,
    )
    .await?;
    let mut out = Vec::new();
    while let Some(chunk) = pending.next_chunk(spec, schema, usize::MAX).await? {
        out.push(chunk);
    }
    if out.is_empty() {
        return Ok(RecordBatch::new_empty(schema.clone()));
    }
    Ok(arrow::compute::concat_batches(schema, &out)?)
}

/// Plan [`ShortestPathNode`]s; installed by [`crate::csr_expand::CsrQueryPlanner`].
pub(crate) fn plan_shortest_path(
    node: &ShortestPathNode,
    physical_inputs: &[Arc<dyn ExecutionPlan>],
) -> Arc<dyn ExecutionPlan> {
    let edges = physical_inputs.get(1).map(|scan| {
        // One stream feeds the build: merge the scan's partitions.
        Arc::new(CoalescePartitionsExec::new(scan.clone())) as Arc<dyn ExecutionPlan>
    });
    Arc::new(ShortestPathExec::new(
        physical_inputs[0].clone(),
        edges,
        node.adjacency.clone(),
        node.reverse_adjacency.clone(),
        node.spec.clone(),
        Arc::new(node.schema.as_arrow().clone()),
    ))
}

fn plan_error(message: &str) -> GraphError {
    GraphError::PlanError {
        message: message.to_string(),
        location: snafu::Location::new(file!(), line!(), column!()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn adjacencies(edges: &[(i64, i64)]) -> (Arc<Adjacency>, Arc<Adjacency>) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("src", DataType::Int64, false),
            Field::new("dst", DataType::Int64, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(
                    edges.iter().map(|e| e.0).collect::<Vec<_>>(),
                )),
                Arc::new(Int64Array::from(
                    edges.iter().map(|e| e.1).collect::<Vec<_>>(),
                )),
            ],
        )
        .unwrap();
        let stream = || {
            let batch = batch.clone();
            Box::pin(RecordBatchStreamAdapter::new(
                schema.clone(),
                futures::stream::once(async move { Ok(batch) }),
            )) as SendableRecordBatchStream
        };
        let out = Adjacency::build(stream(), "src", "dst").await.unwrap();
        let inc = Adjacency::build(stream(), "dst", "src").await.unwrap();
        (Arc::new(out), Arc::new(inc))
    }

    async fn neighbors(edges: &[(i64, i64)]) -> Neighbors {
        let (out, inc) = adjacencies(edges).await;
        Neighbors::undirected(out, inc)
    }

    #[tokio::test]
    async fn finds_every_shortest_path_and_only_shortest_ones() {
        // Two 2-hop routes 1-2-4 and 1-3-4, and a longer 1-5-6-4.
        let adj = neighbors(&[(1, 2), (2, 4), (1, 3), (3, 4), (1, 5), (5, 6), (6, 4)]).await;
        let (depth, parents) = search(&adj, 1, &HashSet::from([4]), 10).await;
        assert_eq!(depth[&4], 2);
        let mut all = paths_to(4, &parents, true).await;
        all.sort();
        assert_eq!(all, vec![vec![1, 2, 4], vec![1, 3, 4]]);
        assert_eq!(paths_to(4, &parents, false).await.len(), 1);
        // Beyond the hop limit, nothing is reached.
        let (depth, _) = search(&adj, 1, &HashSet::from([4]), 1).await;
        assert!(!depth.contains_key(&4));
    }

    #[tokio::test]
    async fn cancellation_without_edges_yields_while_scanning_frontier() {
        let (out, _) = adjacencies(&[]).await;
        let adjacency = Neighbors::directed(out);
        let frontier = vec![99; 100_000];
        let mut depth = FastMap::default();
        let mut parents = FastMap::default();
        let mut next = Box::pin(expand_level(
            &adjacency,
            &frontier,
            1,
            &mut depth,
            &mut parents,
        ));
        assert!(futures::poll!(next.as_mut()).is_pending());
        drop(next);
        assert!(depth.is_empty() && parents.is_empty());
        assert!(
            expand_level(&adjacency, &frontier, 1, &mut depth, &mut parents)
                .await
                .is_empty()
        );
    }

    #[tokio::test]
    async fn bidirectional_keeps_every_meeting_node_and_parallel_edge() {
        // A wide first layer makes the target's side expand. Two meeting nodes,
        // including parallel edges on both sides of the cut, yield six paths.
        let (out, inc) = adjacencies(&[
            (1, 2),
            (1, 2),
            (1, 3),
            (1, 9),
            (2, 4),
            (2, 4),
            (3, 4),
            (3, 4),
            (4, 5),
            (5, 5),
            (5, 1),
        ])
        .await;
        let (forward, reverse) = (Neighbors::directed(out), Neighbors::directed(inc));
        let (depth, parents) = search_bidirectional(&forward, &reverse, 1, 5, 3).await;
        assert_eq!(depth[&5], 3);
        let mut all = paths_to(5, &parents, true).await;
        all.sort();
        assert_eq!(
            all,
            vec![vec![1, 2, 4, 5]; 4]
                .into_iter()
                .chain(vec![vec![1, 3, 4, 5]; 2])
                .collect::<Vec<_>>()
        );
        let one = paths_to(5, &parents, false).await;
        assert_eq!(one.len(), 1);
        assert!(all.contains(&one[0]));
        assert!(!search_bidirectional(&forward, &reverse, 1, 5, 2)
            .await
            .0
            .contains_key(&5));
    }

    #[tokio::test]
    async fn bidirectional_matches_forward_search_for_small_graphs() {
        // All directed graphs on three nodes, including disconnected pairs and cycles.
        let edges = [(0, 1), (0, 2), (1, 0), (1, 2), (2, 0), (2, 1)];
        for mask in 0..(1 << edges.len()) {
            let selected: Vec<_> = edges
                .iter()
                .enumerate()
                .filter_map(|(bit, &edge)| (mask & (1 << bit) != 0).then_some(edge))
                .collect();
            let (out, inc) = adjacencies(&selected).await;
            let directed = Neighbors::directed(out.clone());
            let reverse = Neighbors::directed(inc.clone());
            let undirected = Neighbors::undirected(out, inc);
            for (forward, reverse) in [(&directed, &reverse), (&undirected, &undirected)] {
                for source in 0..3 {
                    for target in 0..3 {
                        for max_hops in 0..=3 {
                            let (expected_depth, expected_parents) =
                                search(forward, source, &HashSet::from([target]), max_hops).await;
                            let (depth, parents) =
                                search_bidirectional(forward, reverse, source, target, max_hops)
                                    .await;
                            assert_eq!(
                                depth.get(&target),
                                expected_depth.get(&target),
                                "graph {mask}, {source}->{target}, max {max_hops}"
                            );
                            if depth.contains_key(&target) {
                                let mut expected = paths_to(target, &expected_parents, true).await;
                                let mut actual = paths_to(target, &parents, true).await;
                                expected.sort();
                                actual.sort();
                                assert_eq!(
                                    actual, expected,
                                    "graph {mask}, {source}->{target}, max {max_hops}"
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn batched_search_matches_one_search_per_source() {
        // All directed graphs on three nodes; every other one adds a parallel edge and a
        // self-loop. Each source asks for every node and one that does not exist.
        let edges = [(0, 1), (0, 2), (1, 0), (1, 2), (2, 0), (2, 1)];
        let targets = HashSet::from([0, 1, 2, 99]);
        for mask in 0..(1 << edges.len()) {
            let mut selected: Vec<_> = edges
                .iter()
                .enumerate()
                .filter_map(|(bit, &edge)| (mask & (1 << bit) != 0).then_some(edge))
                .collect();
            if mask % 2 == 1 {
                selected.extend([(0, 1), (1, 1)]);
            }
            let (out, inc) = adjacencies(&selected).await;
            let directed = Neighbors::directed(out.clone());
            let undirected = Neighbors::undirected(out, inc);
            for adjacency in [&directed, &undirected] {
                for max_hops in 0..=3 {
                    let requests: Vec<_> = (0..3).map(|source| (source, &targets)).collect();
                    let batched = search_sources(adjacency, &requests, max_hops).await;
                    for ((source, _), (depth, parents)) in requests.iter().zip(&batched) {
                        let (expected_depth, expected_parents) =
                            search(adjacency, *source, &targets, max_hops).await;
                        for target in &targets {
                            let context =
                                format!("graph {mask}, {source}->{target}, max {max_hops}");
                            assert_eq!(depth.get(target), expected_depth.get(target), "{context}");
                            if depth.contains_key(target) {
                                let mut expected = paths_to(*target, &expected_parents, true).await;
                                let mut actual = paths_to(*target, parents, true).await;
                                expected.sort();
                                actual.sort();
                                assert_eq!(actual, expected, "{context}");
                            }
                        }
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn sources_beyond_one_batch_of_lanes_keep_their_own_paths() {
        // 150 sources need three batches. Steps of one and two give ties: two shortest
        // paths to the node three ahead, three to the node five ahead.
        let n = 150_i64;
        let edges: Vec<_> = (0..n)
            .flat_map(|i| [(i, (i + 1) % n), (i, (i + 2) % n)])
            .collect();
        let (out, _) = adjacencies(&edges).await;
        let adjacency = Neighbors::directed(out);
        let rows: Vec<_> = (0..n)
            .flat_map(|s| [(s, (s + 3) % n), (s, (s + 5) % n)])
            .collect();
        let ids = |f: fn(&(i64, i64)) -> i64| {
            Arc::new(Int64Array::from(rows.iter().map(f).collect::<Vec<_>>())) as ArrayRef
        };
        let batch = RecordBatch::try_from_iter([("s", ids(|r| r.0)), ("t", ids(|r| r.1))]).unwrap();
        let spec = ShortestPathSpec {
            source_column: "s".into(),
            target_column: "t".into(),
            direction: SearchDirection::Outgoing,
            min_hops: 1,
            max_hops: 10,
            all: true,
            length_column: "length".into(),
            nodes_column: "nodes".into(),
            edge_source: "src".into(),
            edge_target: "dst".into(),
        };
        let mut fields: Vec<_> = batch.schema().fields().iter().cloned().collect();
        fields.push(Arc::new(Field::new("length", DataType::Int64, true)));
        let item = Arc::new(Field::new("item", DataType::Int64, true));
        fields.push(Arc::new(Field::new("nodes", DataType::List(item), true)));
        let schema = Arc::new(Schema::new(fields));
        let found = search_batch(&batch, 0, 1, &adjacency, None, &spec, &schema)
            .await
            .unwrap();
        let nodes = found.column(3).as_list::<i32>();
        let mut actual: Vec<Vec<i64>> = (0..found.num_rows())
            .map(|i| nodes.value(i).as_primitive::<Int64Type>().values().to_vec())
            .collect();
        let mut expected = Vec::new();
        for &(source, target) in &rows {
            let (_, parents) = search(&adjacency, source, &HashSet::from([target]), 10).await;
            expected.extend(paths_to(target, &parents, true).await);
        }
        assert_eq!(expected.len(), 150 * (2 + 3));
        actual.sort();
        expected.sort();
        assert_eq!(actual, expected);
    }

    #[tokio::test]
    async fn batched_search_yields_within_a_wide_level() {
        let edges: Vec<_> = (1..=3000).map(|i| (0, i)).collect();
        let (out, _) = adjacencies(&edges).await;
        let adjacency = Neighbors::directed(out);
        let targets = HashSet::from([3000]);
        let requests = [(0, &targets)];
        let mut search = Box::pin(search_sources(&adjacency, &requests, 4));
        // Dropping the pending search here is how a cancelled query stops it.
        assert!(futures::poll!(search.as_mut()).is_pending());
        assert_eq!(search.await[0].0[&3000], 1);
    }

    #[tokio::test]
    async fn bidirectional_avoids_expanding_the_wide_middle_layer() {
        let mut edges = Vec::new();
        for branch in 1..=100 {
            edges.push((0, branch));
            for leaf in 0..100 {
                edges.push((branch, 101 + (branch - 1) * 100 + leaf));
            }
        }
        let (out, inc) = adjacencies(&edges).await;
        let (forward, reverse) = (Neighbors::directed(out), Neighbors::directed(inc));
        let (depth, parents) = search_bidirectional(&forward, &reverse, 0, 101, 2).await;
        assert_eq!(paths_to(101, &parents, true).await, vec![vec![0, 1, 101]]);
        assert_eq!(depth.len(), 102); // Root, first layer and stitched target.
        assert_eq!(
            search(&forward, 0, &HashSet::from([101]), 2).await.0.len(),
            10_101
        );
    }

    #[tokio::test]
    async fn path_count_handles_exponential_diamonds_and_parallel_edges() {
        // 20 chained diamonds -> 2^20 shortest paths, plus one parallel edge doubling it.
        let mut parents: FastMap<i64, Vec<i64>> = FastMap::default();
        for layer in 0..20_i64 {
            let src = layer * 3;
            let a = src + 1;
            let b = src + 2;
            let dst = src + 3;
            parents.insert(a, vec![src]);
            parents.insert(b, vec![src]);
            parents.insert(dst, vec![a, b]);
        }
        assert_eq!(path_count(60, &parents).await, Some(1 << 20));
        // Parallel edge (duplicate parent entry) preserves edge multiplicity.
        parents.insert(61, vec![60, 60]);
        assert_eq!(path_count(61, &parents).await, Some(1 << 21));
    }

    #[tokio::test]
    async fn path_count_returns_none_on_overflow() {
        // `usize::BITS` layers with 2 parallel edges each has exact count 2^usize::BITS.
        let mut parents: FastMap<i64, Vec<i64>> = FastMap::default();
        for layer in 1..=(usize::BITS as i64) {
            parents.insert(layer, vec![layer - 1, layer - 1]);
        }
        assert_eq!(path_count(usize::BITS as i64, &parents).await, None);
    }

    #[tokio::test]
    async fn paths_to_yields_across_many_shallow_paths() {
        // 14 hops with 2 parallel edges per hop -> 16,384 shortest paths.
        let mut parents: FastMap<i64, Vec<i64>> = FastMap::default();
        for i in 1..=14_i64 {
            parents.insert(i, vec![i - 1, i - 1]);
        }
        let mut fut = Box::pin(paths_to(14, &parents, true));
        assert!(futures::poll!(fut.as_mut()).is_pending());
        let all = fut.await;
        assert_eq!(all.len(), 1 << 14);
        assert!(all
            .iter()
            .all(|p| p.len() == 15 && p[0] == 0 && p[14] == 14));

        // Single-path mode returns just one path without enumerating the rest.
        let one = paths_to(14, &parents, false).await;
        assert_eq!(one.len(), 1);
        assert_eq!(one[0], (0..=14).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn shortest_path_streams_bounded_batches_and_stops_early_under_limit() {
        use datafusion::physical_plan::limit::GlobalLimitExec;
        use datafusion::prelude::{SessionConfig, SessionContext};

        // 8 layers with 2 parallel edges each -> 256 shortest paths from 0 to 8.
        let mut edges = Vec::new();
        for i in 0..8_i64 {
            edges.push((i, i + 1));
            edges.push((i, i + 1));
        }
        let (out, inc) = adjacencies(&edges).await;
        let input_batch = RecordBatch::try_from_iter([
            ("s", Arc::new(Int64Array::from(vec![0])) as ArrayRef),
            ("t", Arc::new(Int64Array::from(vec![8])) as ArrayRef),
        ])
        .unwrap();
        let spec = ShortestPathSpec {
            source_column: "s".into(),
            target_column: "t".into(),
            direction: SearchDirection::Outgoing,
            min_hops: 1,
            max_hops: 16,
            all: true,
            length_column: "length".into(),
            nodes_column: "nodes".into(),
            edge_source: "src".into(),
            edge_target: "dst".into(),
        };

        let ctx = SessionContext::new_with_config(SessionConfig::new().with_batch_size(16));
        let input_plan = ctx
            .read_batch(input_batch.clone())
            .unwrap()
            .create_physical_plan()
            .await
            .unwrap();

        for with_nodes in [false, true] {
            let mut fields: Vec<_> = input_batch.schema().fields().iter().cloned().collect();
            fields.push(Arc::new(Field::new("length", DataType::Int64, true)));
            if with_nodes {
                let item = Arc::new(Field::new("item", DataType::Int64, true));
                fields.push(Arc::new(Field::new("nodes", DataType::List(item), true)));
            }
            let schema = Arc::new(Schema::new(fields));
            let exec = Arc::new(ShortestPathExec::new(
                input_plan.clone(),
                None,
                Some(Neighbors::directed(out.clone())),
                Some(Neighbors::directed(inc.clone())),
                spec.clone(),
                schema,
            ));

            // Full stream emits bounded <= 16-row batches totaling 256 rows.
            let mut stream = exec.execute(0, ctx.task_ctx()).unwrap();
            let mut total_rows = 0;
            let mut batch_count = 0;
            while let Some(batch) = stream.next().await {
                let batch = batch.unwrap();
                assert!(
                    batch.num_rows() <= 16,
                    "batch exceeded batch_size: {}",
                    batch.num_rows()
                );
                total_rows += batch.num_rows();
                batch_count += 1;
            }
            assert_eq!(total_rows, 256);
            assert_eq!(batch_count, 16);

            // Dropping the stream after the first batch cancels remaining work cleanly.
            let mut stream = exec.execute(0, ctx.task_ctx()).unwrap();
            let first = stream.next().await.unwrap().unwrap();
            assert_eq!(first.num_rows(), 16);
            drop(stream);

            // LIMIT 1 stops after reading only the first bounded chunk.
            let before = exec.metrics().unwrap().output_rows().unwrap();
            let limited: Arc<dyn ExecutionPlan> =
                Arc::new(GlobalLimitExec::new(exec.clone(), 0, Some(1)));
            let batches = datafusion::physical_plan::collect(limited, ctx.task_ctx())
                .await
                .unwrap();
            let limited_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
            assert_eq!(limited_rows, 1);
            let output_rows = exec.metrics().unwrap().output_rows().unwrap() - before;
            assert!(
                output_rows <= 16,
                "LIMIT 1 materialized {output_rows} rows (expected <= 16)"
            );
        }
    }

    #[tokio::test]
    async fn undirected_edge_scan_builds_both_directions_from_one_execution() {
        use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

        use datafusion::common::tree_node::TreeNodeRecursion;
        use datafusion::physical_expr::PhysicalExpr;
        use datafusion::physical_plan::{DisplayAs, DisplayFormatType, Partitioning};
        use datafusion::prelude::SessionContext;

        /// Single-shot execution plan mimicking Lance's `FilteredReadExec`, which drains
        /// its shared stream on the first `execute(0)` call and yields nothing afterwards.
        #[derive(Debug)]
        struct OneShotEdges {
            batch: RecordBatch,
            calls: Arc<AtomicUsize>,
            properties: Arc<PlanProperties>,
        }

        impl DisplayAs for OneShotEdges {
            fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
                write!(f, "OneShotEdges")
            }
        }

        impl ExecutionPlan for OneShotEdges {
            fn name(&self) -> &str {
                "OneShotEdges"
            }
            fn properties(&self) -> &Arc<PlanProperties> {
                &self.properties
            }
            fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
                vec![]
            }
            fn apply_expressions(
                &self,
                _f: &mut dyn FnMut(
                    &Arc<dyn PhysicalExpr>,
                )
                    -> datafusion::common::Result<TreeNodeRecursion>,
            ) -> datafusion::common::Result<TreeNodeRecursion> {
                Ok(TreeNodeRecursion::Continue)
            }
            fn with_new_children(
                self: Arc<Self>,
                _children: Vec<Arc<dyn ExecutionPlan>>,
            ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
                Ok(self)
            }
            fn execute(
                &self,
                _partition: usize,
                _context: Arc<TaskContext>,
            ) -> datafusion::common::Result<SendableRecordBatchStream> {
                let first = self.calls.fetch_add(1, AtomicOrdering::SeqCst) == 0;
                let batches = if first {
                    vec![Ok(self.batch.clone())]
                } else {
                    vec![]
                };
                Ok(Box::pin(RecordBatchStreamAdapter::new(
                    self.batch.schema(),
                    futures::stream::iter(batches),
                )))
            }
        }

        let schema = Arc::new(Schema::new(vec![
            Field::new("src", DataType::Int64, true),
            Field::new("dst", DataType::Int64, true),
        ]));
        // Reverse edge 2->1, alternative route 1->3->2, 1->4, duplicate 2->1, self-loop 1->1,
        // and a null endpoint row.
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![
                    Some(2),
                    Some(2),
                    Some(1),
                    Some(1),
                    Some(3),
                    Some(1),
                    None,
                ])),
                Arc::new(Int64Array::from(vec![
                    Some(1),
                    Some(1),
                    Some(3),
                    Some(4),
                    Some(2),
                    Some(1),
                    Some(2),
                ])),
            ],
        )
        .unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let edges: Arc<dyn ExecutionPlan> = Arc::new(OneShotEdges {
            batch,
            calls: calls.clone(),
            properties: Arc::new(PlanProperties::new(
                EquivalenceProperties::new(schema),
                Partitioning::UnknownPartitioning(1),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )),
        });
        let spec = ShortestPathSpec {
            source_column: "a__id".into(),
            target_column: "b__id".into(),
            direction: SearchDirection::Undirected,
            min_hops: 1,
            max_hops: 3,
            all: true,
            length_column: "length".into(),
            nodes_column: "nodes".into(),
            edge_source: "src".into(),
            edge_target: "dst".into(),
        };
        let ctx = SessionContext::new();
        let adjacency = build_adjacency(Some(edges), &spec, ctx.task_ctx())
            .await
            .unwrap();
        assert_eq!(
            calls.load(AtomicOrdering::SeqCst),
            1,
            "undirected build must scan the edge plan exactly once"
        );

        // Self-loop 1->1 is visited once; both reverse edges 2->1 are reachable from 1.
        let mut from_1 = Vec::new();
        adjacency.for_each_neighbor(1, |n| from_1.push(n as i64));
        from_1.sort_unstable();
        assert_eq!(from_1, vec![1, 2, 2, 3, 4]);

        // Bidirectional shortest path from 1 to 2 finds the two parallel 1-hop reverse edges.
        let (depth, parents) =
            search_bidirectional(&adjacency, &adjacency, 1, 2, spec.max_hops).await;
        assert_eq!(depth.get(&2).copied(), Some(1));
        assert_eq!(parents.get(&2).map(Vec::as_slice), Some(&[1, 1][..]));
    }

    #[tokio::test]
    async fn distance_only_bidirectional_matches_full_search_on_all_small_graphs() {
        let edges = [(0, 1), (0, 2), (1, 0), (1, 2), (2, 0), (2, 1)];
        for mask in 0..(1 << edges.len()) {
            let mut selected: Vec<_> = edges
                .iter()
                .enumerate()
                .filter_map(|(bit, &edge)| (mask & (1 << bit) != 0).then_some(edge))
                .collect();
            if mask % 2 == 1 {
                selected.extend([(0, 1), (1, 1)]);
            }
            let (out, inc) = adjacencies(&selected).await;
            let directed = Neighbors::directed(out.clone());
            let reverse = Neighbors::directed(inc.clone());
            let undirected = Neighbors::undirected(out, inc);
            for (forward, rev) in [(&directed, &reverse), (&undirected, &undirected)] {
                for source in 0..3 {
                    for target in [0, 1, 2, 99] {
                        for max_hops in 0..=3 {
                            let (expected_depth, _) =
                                search_bidirectional(forward, rev, source, target, max_hops).await;
                            let got = search_bidirectional_distance(
                                forward, rev, source, target, max_hops,
                            )
                            .await;
                            assert_eq!(
                                got,
                                expected_depth.get(&target).copied(),
                                "graph {mask}, {source}->{target}, max {max_hops}"
                            );
                        }
                    }
                }
            }
        }

        // Multiple meeting nodes and parallel edges across bidirectional frontiers.
        let (out, inc) = adjacencies(&[
            (1, 2),
            (1, 2),
            (1, 3),
            (1, 9),
            (2, 4),
            (2, 4),
            (3, 4),
            (3, 4),
            (4, 5),
            (5, 5),
            (5, 1),
        ])
        .await;
        let (forward, reverse) = (Neighbors::directed(out), Neighbors::directed(inc));
        assert_eq!(
            search_bidirectional_distance(&forward, &reverse, 1, 5, 3).await,
            Some(3)
        );
        assert_eq!(
            search_bidirectional_distance(&forward, &reverse, 1, 5, 2).await,
            None
        );
        assert_eq!(
            search_bidirectional_distance(&forward, &reverse, 1, 1, 0).await,
            Some(0)
        );
    }

    #[tokio::test]
    async fn distance_only_sources_matches_full_search_single_and_multi_lane() {
        let edges = [(0, 1), (0, 2), (1, 0), (1, 2), (2, 0), (2, 1)];
        let targets = HashSet::from([0, 1, 2, 99]);
        for mask in 0..(1 << edges.len()) {
            let mut selected: Vec<_> = edges
                .iter()
                .enumerate()
                .filter_map(|(bit, &edge)| (mask & (1 << bit) != 0).then_some(edge))
                .collect();
            if mask % 2 == 1 {
                selected.extend([(0, 1), (1, 1)]);
            }
            let (out, inc) = adjacencies(&selected).await;
            let directed = Neighbors::directed(out.clone());
            let undirected = Neighbors::undirected(out, inc);
            for adjacency in [&directed, &undirected] {
                for max_hops in 0..=3 {
                    let requests: Vec<_> = (0..3).map(|source| (source, &targets)).collect();
                    let full = search_sources(adjacency, &requests, max_hops).await;
                    let multi = search_sources_distance(adjacency, &requests, max_hops).await;
                    for (idx, (source, _)) in requests.iter().enumerate() {
                        assert!(
                            multi[idx].1.is_empty(),
                            "distance-only must not build parents"
                        );
                        let single =
                            search_sources_distance(adjacency, &[(*source, &targets)], max_hops)
                                .await;
                        assert!(single[0].1.is_empty());
                        for target in &targets {
                            let ctx = format!("graph {mask}, {source}->{target}, max {max_hops}");
                            let expected = full[idx].0.get(target).copied();
                            assert_eq!(multi[idx].0.get(target).copied(), expected, "multi: {ctx}");
                            assert_eq!(single[0].0.get(target).copied(), expected, "single: {ctx}");
                        }
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn distance_only_batch_matches_materialized_over_64_lanes_and_parallel_edges() {
        // 150 sources (> 2 * LANES) with ties, parallel edges, zero-hop, and unreachable targets.
        let n = 150_i64;
        let mut edges: Vec<_> = (0..n)
            .flat_map(|i| [(i, (i + 1) % n), (i, (i + 2) % n)])
            .collect();
        // Parallel edge 0->1 (twice) and disconnected node 999.
        edges.push((0, 1));
        let (out, inc) = adjacencies(&edges).await;
        let forward = Neighbors::directed(out);
        let reverse = Neighbors::directed(inc);

        let mut rows = Vec::new();
        for s in 0..n {
            rows.push((s, s)); // zero-hop
            rows.push((s, (s + 1) % n)); // 1-hop (parallel for s=0)
            rows.push((s, (s + 3) % n)); // 2-hop ties
            rows.push((s, (s + 5) % n)); // 3-hop ties (exact max_hops=3)
            rows.push((s, (s + 7) % n)); // 4-hop (beyond max_hops=3)
            rows.push((s, 999)); // unreachable
        }
        let ids = |f: fn(&(i64, i64)) -> i64| {
            Arc::new(Int64Array::from(rows.iter().map(f).collect::<Vec<_>>())) as ArrayRef
        };
        let batch = RecordBatch::try_from_iter([("s", ids(|r| r.0)), ("t", ids(|r| r.1))]).unwrap();

        let make_schema = |with_nodes: bool| {
            let mut fields: Vec<_> = batch.schema().fields().iter().cloned().collect();
            fields.push(Arc::new(Field::new("length", DataType::Int64, true)));
            if with_nodes {
                let item = Arc::new(Field::new("item", DataType::Int64, true));
                fields.push(Arc::new(Field::new("nodes", DataType::List(item), true)));
            }
            Arc::new(Schema::new(fields))
        };
        let collect_triples = |rb: &RecordBatch| -> Vec<(i64, i64, i64)> {
            let s = rb.column(0).as_primitive::<Int64Type>();
            let t = rb.column(1).as_primitive::<Int64Type>();
            let l = rb.column(2).as_primitive::<Int64Type>();
            (0..rb.num_rows())
                .map(|i| (s.value(i), t.value(i), l.value(i)))
                .collect()
        };

        for min_hops in [0, 1] {
            let spec_one = ShortestPathSpec {
                source_column: "s".into(),
                target_column: "t".into(),
                direction: SearchDirection::Outgoing,
                min_hops,
                max_hops: 3,
                all: false,
                length_column: "length".into(),
                nodes_column: "nodes".into(),
                edge_source: "src".into(),
                edge_target: "dst".into(),
            };
            let len_only = search_batch(
                &batch,
                0,
                1,
                &forward,
                Some(&reverse),
                &spec_one,
                &make_schema(false),
            )
            .await
            .unwrap();
            let with_nodes = search_batch(
                &batch,
                0,
                1,
                &forward,
                Some(&reverse),
                &spec_one,
                &make_schema(true),
            )
            .await
            .unwrap();
            assert_eq!(
                collect_triples(&len_only),
                collect_triples(&with_nodes),
                "min_hops={min_hops}: shortestPath length-only must match materialized"
            );
        }

        // Parallel edge 0->1: shortestPath length returns 1 row (1),
        // allShortestPaths length returns 2 rows (1, 1).
        let pair_batch = RecordBatch::try_from_iter([
            ("s", Arc::new(Int64Array::from(vec![0])) as ArrayRef),
            ("t", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
        ])
        .unwrap();
        let len_schema = make_schema(false);
        for (all, expected_rows) in [(false, vec![(0, 1, 1)]), (true, vec![(0, 1, 1), (0, 1, 1)])] {
            let spec = ShortestPathSpec {
                source_column: "s".into(),
                target_column: "t".into(),
                direction: SearchDirection::Outgoing,
                min_hops: 1,
                max_hops: 3,
                all,
                length_column: "length".into(),
                nodes_column: "nodes".into(),
                edge_source: "src".into(),
                edge_target: "dst".into(),
            };
            let got = search_batch(
                &pair_batch,
                0,
                1,
                &forward,
                Some(&reverse),
                &spec,
                &len_schema,
            )
            .await
            .unwrap();
            assert_eq!(collect_triples(&got), expected_rows, "all={all}");
        }
    }

    #[tokio::test]
    async fn distance_only_searches_yield_cooperatively_on_wide_levels() {
        let edges: Vec<_> = (1..=3000).map(|i| (0, i)).collect();
        let (out, inc) = adjacencies(&edges).await;
        let forward = Neighbors::directed(out);
        let reverse = Neighbors::directed(inc);

        let mut bidir = Box::pin(search_bidirectional_distance(
            &forward, &reverse, 0, 9999, 2,
        ));
        assert!(futures::poll!(bidir.as_mut()).is_pending());
        assert_eq!(bidir.await, None);

        let targets = HashSet::from([3000]);
        let single_req = [(0, &targets)];
        let mut single = Box::pin(search_sources_distance(&forward, &single_req, 4));
        assert!(futures::poll!(single.as_mut()).is_pending());
        assert_eq!(single.await[0].0[&3000], 1);

        let multi_req = [(0, &targets), (1, &targets)];
        let mut multi = Box::pin(search_sources_distance(&forward, &multi_req, 4));
        assert!(futures::poll!(multi.as_mut()).is_pending());
        assert_eq!(multi.await[0].0[&3000], 1);
    }
}
