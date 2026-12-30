// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Experimental CSR-backed single-hop expansion.
//!
//! The join path expands `(a)-[:R]->(b)` by scanning the whole relationship table
//! and hash-joining it to `a`. When an [`Adjacency`] for `R` is supplied, the planner
//! instead emits a [`CsrExpandNode`]: for each input row it looks up `a`'s neighbours
//! in the CSR and appends the relationship's two endpoint columns, exactly as the
//! relationship scan would have produced them.
//!
//! When a [`NodeRows`] index exists for the target label, the node also replaces the
//! target join: each neighbour id is mapped to its row in the target node table and
//! those rows are fetched by position (Lance `take_rows`, or Arrow `take` for
//! in-memory tables). Neighbours with no target row are dropped, as the inner join
//! would drop them. Otherwise the target join is planned as before.
//!
//! The adjacency is built from the relationship table alone:
//! - source endpoint values map to neighbour ranges through one of three layouts
//!   (`Sources`), chosen per direction from the number and spread of its keys;
//! - neighbours store the raw target endpoint values (`i64` bit-cast to `u64`), so
//!   no node-table scan or second map is needed, and node-table writes never
//!   invalidate it. Rebuild only when the relationship table changes.
//!
//! The node index depends only on its node table, so the two are rebuilt
//! independently: edge commits rebuild the CSR, node commits rebuild the index.
//!
//! Only integer endpoint columns are supported; other shapes keep the join path.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{ArrayRef, AsArray, Int64Array, RecordBatch};
use arrow::compute::{cast, cast_with_options, CastOptions};
use arrow::datatypes::{DataType, Int64Type};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::execution::context::QueryPlanner;
use datafusion::logical_expr::utils::{conjunction, split_conjunction};
use datafusion::logical_expr::{
    Expr, Extension, LogicalPlan, LogicalPlanBuilder, Operator, UserDefinedLogicalNode,
};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_planner::{DefaultPhysicalPlanner, ExtensionPlanner, PhysicalPlanner};

mod adjacency;
mod edge_scan;
mod expand_exec;
mod node_lookup;
mod path_exists;
mod prune_columns;
mod storage;
mod trail_walk;

pub use adjacency::{
    edge_changes, Adjacency, AdjacencyCatalog, EdgeChanges, Neighbors, RemovedRows,
};
pub(crate) use adjacency::{
    edge_changes_since, endpoint_fields, ranges_bytes, AdjacencyScratch, DirectionLayout,
    EndpointFields, NeighborPosition, PersistedArray, PersistedDirection, PersistedSources,
};
#[cfg(test)]
use adjacency::{wants_bitmap, BITMAP_MIN_SOURCES};
use adjacency::{CsrBase, Sources, Targets};
pub use edge_scan::ScanFilteredEdges;
use expand_exec::SCAN_CLOSING_UP_TO;
#[cfg(test)]
use expand_exec::{assemble_fetched_columns, materialize, BatchExpansion, ExpandedRows};
pub use expand_exec::{CsrExpandExec, CsrExpandNode};
pub use node_lookup::NodeLookupNode;
pub(crate) use node_lookup::{ParamRowNode, QueryParams};
pub(crate) use path_exists::PathExistsExec;
pub use path_exists::{Hop, PathExistsNode};
pub use prune_columns::PruneCsrTargetColumns;
pub(crate) use storage::{mask_after, CompiledFilter, EdgeFilterState, EdgeOrderState};
use storage::{
    read_once_after, take_target, EdgeMask, EdgeScanState, TargetColumns, TargetScanState,
    EDGE_MASK_FRACTION,
};
pub use storage::{EdgeLookup, EdgeRows, NodeRows, TargetLookup};
pub(crate) use trail_walk::{
    Tie, TrailCursor, TrailWalk, TrailWalkExec, TrailWalkNode, WalkSegmentSpec,
};

/// Yield after bounded CPU work without requiring a particular async runtime.
pub(crate) async fn cooperative_yield() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            std::task::Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    })
    .await
}

/// Lance's row-address column (`lance_core::ROW_ADDR`, not re-exported by `lance`).
pub(crate) const ROW_ADDR: &str = "_rowaddr";

use crate::case_insensitive::qualify_column;

/// Integer-keyed maps on the per-edge lookup path. With std's default hasher
/// (SipHash), hashing dominated CSR expansion time (profiled on LDBC Q30); ahash is
/// what Arrow and DataFusion use for their own hash tables.
type FastMap<K, V> = HashMap<K, V, ahash::RandomState>;
#[cfg(test)]
#[path = "../csr_memory_probe.rs"]
mod csr_memory_probe;
use crate::error::{GraphError, Result};

fn int64_values(array: &ArrayRef, label: &str) -> Result<Int64Array> {
    // Not the safe cast: a value that doesn't fit (a UInt64 above i64::MAX) errors, not null.
    let array = cast_with_options(
        array,
        &DataType::Int64,
        &CastOptions {
            safe: false,
            ..Default::default()
        },
    )
    .map_err(|e| exec_error(format!("{} is not an integer: {}", label, e)))?;
    Ok(array.as_primitive::<Int64Type>().clone())
}

fn int64_column(batch: &RecordBatch, name: &str) -> Result<Int64Array> {
    let (idx, _) = batch
        .schema()
        .fields()
        .iter()
        .enumerate()
        .find(|(_, f)| f.name().eq_ignore_ascii_case(name))
        .ok_or_else(|| exec_error(format!("Edge column '{}' not found", name)))?;
    int64_values(batch.column(idx), &format!("Edge column '{}'", name))
}

/// Integer types whose values round-trip through `i64` without loss.
pub fn is_supported_id_type(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
    )
}

fn lance_error(e: lance::Error) -> GraphError {
    exec_error(format!("Lance: {}", e))
}

/// Threshold-triggered one-time async cache shared across an operator's partitions.
/// The per-chunk fast path (`get` / `should_build`) is synchronous so hot chunks incur no
/// future-polling overhead until the threshold is crossed.
pub(crate) struct AdaptiveOnce<T> {
    count: std::sync::atomic::AtomicU64,
    value: std::sync::OnceLock<T>,
    building: futures::lock::Mutex<()>,
}

impl<T> Default for AdaptiveOnce<T> {
    fn default() -> Self {
        Self {
            count: std::sync::atomic::AtomicU64::new(0),
            value: std::sync::OnceLock::new(),
            building: futures::lock::Mutex::new(()),
        }
    }
}

impl<T> AdaptiveOnce<T> {
    #[inline(always)]
    pub(crate) fn get(&self) -> Option<&T> {
        self.value.get()
    }

    #[inline(always)]
    pub(crate) fn should_build(&self, delta: u64, threshold: u64) -> bool {
        self.value.get().is_none()
            && self
                .count
                .fetch_add(delta, std::sync::atomic::Ordering::Relaxed)
                + delta
                >= threshold
    }

    #[cold]
    pub(crate) async fn get_or_try_init<E, F, Fut>(&self, init: F) -> std::result::Result<&T, E>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = std::result::Result<T, E>>,
    {
        let _building = self.building.lock().await;
        if let Some(existing) = self.value.get() {
            return Ok(existing);
        }
        let built = init().await?;
        let _ = self.value.set(built);
        Ok(self.value.get().expect("just initialized"))
    }
}

/// Collect every `Expr::Placeholder` leaf in `expr`, in tree order.
pub(crate) fn placeholders(expr: Option<&Expr>) -> Vec<Expr> {
    let mut found = Vec::new();
    if let Some(expr) = expr {
        expr.apply(|e| {
            if matches!(e, Expr::Placeholder(_)) {
                found.push(e.clone());
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })
        .expect("visiting does not fail");
    }
    found
}

/// Replace every `Expr::Placeholder` leaf in `expr` with the next item from `values`.
pub(crate) fn replace_placeholders(
    expr: Expr,
    values: &mut impl Iterator<Item = Expr>,
) -> datafusion::common::Result<Expr> {
    Ok(expr
        .transform_up(|e| match e {
            Expr::Placeholder(_) => Ok(Transformed::yes(values.next().ok_or_else(|| {
                datafusion::common::internal_datafusion_err!("missing bound placeholder value")
            })?)),
            other => Ok(Transformed::no(other)),
        })?
        .data)
}

/// Shared projection-pushdown helper for single-input graph extension nodes: keeps
/// requested input columns plus the named key columns required by the operator.
pub(crate) fn necessary_input_columns<'a>(
    input: &LogicalPlan,
    output_columns: &[usize],
    required_names: impl IntoIterator<Item = &'a str>,
) -> Option<Vec<Vec<usize>>> {
    let schema = input.schema();
    let input_width = schema.fields().len();
    let mut needed: Vec<usize> = output_columns
        .iter()
        .copied()
        .filter(|&i| i < input_width)
        .collect();
    for name in required_names {
        needed.push(schema.index_of_column_by_name(None, name)?);
    }
    needed.sort_unstable();
    needed.dedup();
    Some(vec![needed])
}

/// Lowers [`CsrExpandNode`] to [`CsrExpandExec`].
#[derive(Debug, Default)]
pub struct CsrExtensionPlanner;

#[async_trait]
impl ExtensionPlanner for CsrExtensionPlanner {
    async fn plan_extension(
        &self,
        _planner: &dyn PhysicalPlanner,
        node: &dyn UserDefinedLogicalNode,
        _logical_inputs: &[&LogicalPlan],
        physical_inputs: &[Arc<dyn ExecutionPlan>],
        session_state: &dyn Session,
        _planning_ctx: &datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext,
    ) -> datafusion::common::Result<Option<Arc<dyn ExecutionPlan>>> {
        if let Some(node) = node
            .as_any()
            .downcast_ref::<crate::path_match::PathMatchNode>()
        {
            return crate::path_match::plan_path_match(node, physical_inputs, session_state)
                .map(Some);
        }
        if let Some(node) = node
            .as_any()
            .downcast_ref::<crate::shortest_path::ShortestPathNode>()
        {
            return Ok(Some(crate::shortest_path::plan_shortest_path(
                node,
                physical_inputs,
            )));
        }
        if let Some(node) = node.as_any().downcast_ref::<NodeLookupNode>() {
            return Ok(Some(node_lookup::plan_node_lookup(node, physical_inputs)));
        }
        if let Some(node) = node.as_any().downcast_ref::<ParamRowNode>() {
            return Ok(Some(node_lookup::plan_param_row(node)));
        }
        if let Some(node) = node.as_any().downcast_ref::<PathExistsNode>() {
            return Ok(Some(path_exists::plan_path_exists(node, physical_inputs)));
        }
        if let Some(node) = node.as_any().downcast_ref::<TrailWalkNode>() {
            return Ok(Some(trail_walk::plan_trail_walk(node, physical_inputs)));
        }
        let Some(node) = node.as_any().downcast_ref::<CsrExpandNode>() else {
            return Ok(None);
        };
        let target_filter = match (&node.target, &node.target_filter) {
            (Some(target), Some(filter)) => Some(target.compile_filter(filter, session_state)?),
            _ => None,
        };
        let edge_filter = match (&node.edge, &node.edge_filter) {
            (Some(edge), Some(filter)) => Some(edge.compile_filter(filter, session_state)?),
            _ => None,
        };
        Ok(Some(Arc::new(
            CsrExpandExec::new(
                physical_inputs[0].clone(),
                node.key_column.clone(),
                node.endpoints.each_ref().map(Option::is_some),
                node.adjacency.clone(),
                node.target.clone(),
                node.edge.clone(),
                target_filter,
                edge_filter,
                node.closing_column.clone(),
                node.traversal.clone(),
                node.degrees.is_some(),
                node.outer,
                Arc::new(node.schema.as_arrow().clone()),
            )
            .with_exclude_edge_columns(node.exclude_edge_columns.clone())
            .with_exclude_endpoints(node.exclude_endpoints.clone(), node.direction.clone()),
        )))
    }
}

/// Query planner that adds [`CsrExtensionPlanner`]; install it on any
/// `SessionContext` that executes plans built with an [`AdjacencyCatalog`].
#[derive(Debug, Default)]
pub struct CsrQueryPlanner;

#[async_trait]
impl QueryPlanner for CsrQueryPlanner {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session_state: &dyn Session,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        DefaultPhysicalPlanner::with_extension_planners(vec![Arc::new(CsrExtensionPlanner)])
            .create_physical_plan(logical_plan, session_state)
            .await
    }
}

/// Optimizer rule: move WHERE conjuncts that read only a fused target's columns, or
/// only a named relationship's own columns, into the CSR node, which evaluates them
/// before taking that table's other columns.
///
/// Without this, `... WHERE tc.name = 'Athlete'` takes every projected target column
/// for every expanded row, then filters. The CSR node
/// instead takes just the filter's columns for each batch's candidates, evaluates the
/// predicate, and takes the remaining columns only for rows that pass; columns used
/// only by the filter are then pruned from the output. The cost follows the expanded
/// rows, never the target table's size. (Evaluating the filter once per query over the
/// whole target table was tried first: it cost more than it saved whenever the
/// expansion was already small, which re-rooting usually ensures.) Volatile conjuncts
/// stay put.
#[derive(Debug, Default)]
pub struct PushCsrTargetFilters;

impl OptimizerRule for PushCsrTargetFilters {
    fn name(&self) -> &str {
        "push_csr_target_filters"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> datafusion::common::Result<Transformed<LogicalPlan>> {
        let first = plan.transform_up(|node| {
            let LogicalPlan::Filter(filter) = &node else {
                return Ok(Transformed::no(node));
            };
            // Projection pushdown can leave column-only projections between the filter
            // and the CSR node; look through them (they are rebuilt unchanged below).
            let mut projections = Vec::new();
            let mut below = filter.input.as_ref();
            while let LogicalPlan::Projection(p) = below {
                if !p.expr.iter().all(|e| matches!(e, Expr::Column(_))) {
                    return Ok(Transformed::no(node));
                }
                projections.push(p.expr.clone());
                below = p.input.as_ref();
            }
            let LogicalPlan::Extension(ext) = below else {
                return Ok(Transformed::no(node));
            };
            let Some(csr) = ext
                .node
                .as_any()
                .downcast_ref::<CsrExpandNode>()
                .filter(|csr| !csr.outer)
            else {
                return Ok(Transformed::no(node));
            };
            let target_columns = csr.target.as_ref().map(TargetLookup::raw_columns);
            let edge_columns = csr.edge.as_ref().map(EdgeLookup::raw_columns);
            // Conjuncts over only one table's columns move; anything else stays here.
            let over = |e: &Expr, columns: &Option<HashMap<String, String>>| {
                let refs = e.column_refs();
                columns.as_ref().is_some_and(|columns| {
                    !refs.is_empty()
                        && !e.is_volatile()
                        && refs.iter().all(|c| columns.contains_key(&c.name))
                })
            };
            let edge_occ_column = if !csr.outer && csr.traversal.is_none() && csr.degrees.is_none()
            {
                csr.endpoints[2]
                    .as_ref()
                    .map(|f| f.name().as_str())
                    .filter(|name| name.starts_with(crate::path_value::EDGE_OCCURRENCE_PREFIX))
            } else {
                None
            };
            let (mut to_target, mut to_edge, mut to_exclude, mut kept) =
                (vec![], vec![], vec![], vec![]);
            for e in split_conjunction(&filter.predicate) {
                if over(e, &target_columns) {
                    to_target.push(e.clone());
                } else if over(e, &edge_columns) {
                    to_edge.push(e.clone());
                } else if let Some(prev) = edge_occ_column
                    .and_then(|edge_col| excluded_occurrence_column(e, edge_col))
                    .filter(|prev| {
                        prev.starts_with(crate::path_value::EDGE_OCCURRENCE_PREFIX)
                            && csr
                                .input
                                .schema()
                                .index_of_column_by_name(None, prev)
                                .is_some()
                    })
                {
                    to_exclude.push(prev);
                } else {
                    kept.push(e);
                }
            }
            if to_target.is_empty() && to_edge.is_empty() && to_exclude.is_empty() {
                return Ok(Transformed::no(node));
            }
            let mut pushed = csr.clone();
            pushed.target_filter = conjunction(csr.target_filter.iter().cloned().chain(to_target));
            pushed.edge_filter = conjunction(csr.edge_filter.iter().cloned().chain(to_edge));
            for col in to_exclude {
                if !pushed.exclude_edge_columns.contains(&col) {
                    pushed.exclude_edge_columns.push(col);
                }
            }
            let mut rebuilt = LogicalPlan::Extension(Extension {
                node: Arc::new(pushed),
            });
            for exprs in projections.into_iter().rev() {
                rebuilt = LogicalPlanBuilder::from(rebuilt).project(exprs)?.build()?;
            }
            Ok(Transformed::yes(
                match conjunction(kept.into_iter().cloned()) {
                    Some(rest) => LogicalPlanBuilder::from(rebuilt).filter(rest)?.build()?,
                    None => rebuilt,
                },
            ))
        })?;
        let second = rewrite_endpoint_exclusions(first.data)?;
        Ok(Transformed::new(
            second.data,
            first.transformed || second.transformed,
            second.tnr,
        ))
    }
}

/// Replace `exclude_edge_columns` with endpoint-count exclusions (`exclude_endpoints`)
/// across any connected component of colliding `CsrExpandNode`s where every hop is
/// indistinguishable over parallel edges (no relationship properties, no edge filters,
/// no outer/traversal/degrees, same orientation class, and no intervening cardinality
/// change). Once replaced, `PruneCsrTargetColumns` drops the unused occurrence columns
/// from both hops so neither needs to unpack or materialize physical edge row IDs.
fn rewrite_endpoint_exclusions(
    plan: LogicalPlan,
) -> datafusion::common::Result<Transformed<LogicalPlan>> {
    use datafusion::common::tree_node::TreeNodeRecursion;
    use std::collections::HashSet;

    struct OccHop {
        src_col: String,
        dst_col: String,
        undirected: bool,
        eligible: bool,
        excludes: Vec<String>,
    }

    let mut hops: HashMap<String, OccHop> = HashMap::new();
    let mut pinned: HashSet<String> = HashSet::new();
    let is_occ = |name: &str| name.starts_with(crate::path_value::EDGE_OCCURRENCE_PREFIX);
    let passes_through = |e: &Expr| match e {
        Expr::Column(_) => true,
        Expr::Alias(a) => matches!(a.expr.as_ref(), Expr::Column(_)),
        _ => false,
    };

    plan.apply(|node| {
        if let LogicalPlan::Extension(ext) = node {
            if let Some(csr) = ext.node.as_any().downcast_ref::<CsrExpandNode>() {
                let occ = csr.endpoints[2]
                    .as_ref()
                    .map(|f| f.name().as_str())
                    .filter(|n| is_occ(n));
                let undirected = csr.direction == crate::ast::RelationshipDirection::Undirected;
                let end_col = csr.target_id_column().map(str::to_string);
                let eligible = !csr.outer
                    && csr.traversal.is_none()
                    && csr.degrees.is_none()
                    && csr.edge.is_none()
                    && csr.edge_filter.is_none()
                    && end_col.is_some();

                if let Some(occ_name) = occ {
                    let end = end_col.unwrap_or_default();
                    let (src_col, dst_col) = match csr.direction {
                        crate::ast::RelationshipDirection::Incoming => {
                            (end, csr.key_column.clone())
                        }
                        crate::ast::RelationshipDirection::Outgoing
                        | crate::ast::RelationshipDirection::Undirected => {
                            (csr.key_column.clone(), end)
                        }
                    };
                    if !eligible {
                        pinned.insert(occ_name.to_string());
                    }
                    hops.insert(
                        occ_name.to_string(),
                        OccHop {
                            src_col,
                            dst_col,
                            undirected,
                            eligible,
                            excludes: csr.exclude_edge_columns.clone(),
                        },
                    );
                } else {
                    for ex in &csr.exclude_edge_columns {
                        pinned.insert(ex.clone());
                    }
                }
                return Ok(TreeNodeRecursion::Continue);
            }
        }
        // Any non-passthrough expression reading an occ column (e.g. an unpushed Filter or Join)
        // pins it.
        let projection = matches!(node, LogicalPlan::Projection(_));
        for e in node.expressions() {
            if projection && passes_through(&e) {
                continue;
            }
            for c in e.column_refs() {
                if is_occ(&c.name) {
                    pinned.insert(c.name.clone());
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;

    if hops.is_empty() {
        return Ok(Transformed::no(plan));
    }

    // True if a Limit, Distinct, or Aggregate sits between `hop2` (whose input is `plan`)
    // and the producer of `occ_col`, which could alter parallel-edge multiplicity.
    let has_cardinality_barrier =
        |plan: &LogicalPlan, occ_col: &str| -> datafusion::common::Result<bool> {
            let mut barrier = false;
            plan.apply(|node| {
                if matches!(
                    node,
                    LogicalPlan::Limit(_) | LogicalPlan::Distinct(_) | LogicalPlan::Aggregate(_)
                ) && node.inputs().iter().any(|inp| {
                    inp.schema()
                        .index_of_column_by_name(None, occ_col)
                        .is_some()
                }) {
                    barrier = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            Ok(barrier)
        };

    // Verify pairwise compatibility and input schema availability for every excluded column.
    plan.apply(|node| {
        if let LogicalPlan::Extension(ext) = node {
            if let Some(csr) = ext.node.as_any().downcast_ref::<CsrExpandNode>() {
                if csr.exclude_edge_columns.is_empty() {
                    return Ok(TreeNodeRecursion::Continue);
                }
                let occ = csr.endpoints[2]
                    .as_ref()
                    .map(|f| f.name().as_str())
                    .filter(|n| is_occ(n));
                let undirected = csr.direction == crate::ast::RelationshipDirection::Undirected;
                for ex in &csr.exclude_edge_columns {
                    let ok = match hops.get(ex) {
                        Some(prev) => {
                            prev.eligible
                                && prev.undirected == undirected
                                && !has_cardinality_barrier(&csr.input, ex)?
                                && csr
                                    .input
                                    .schema()
                                    .index_of_column_by_name(None, &prev.src_col)
                                    .is_some()
                                && csr
                                    .input
                                    .schema()
                                    .index_of_column_by_name(None, &prev.dst_col)
                                    .is_some()
                        }
                        None => false,
                    };
                    if !ok {
                        pinned.insert(ex.clone());
                        if let Some(occ_name) = occ {
                            pinned.insert(occ_name.to_string());
                        }
                    }
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;

    // Propagate pinning across connected components of exclude_edge_columns so no component
    // mixes endpoint-count skipping with physical-ID exclusion.
    loop {
        let mut changed = false;
        for (occ, info) in &hops {
            let occ_pinned = pinned.contains(occ);
            let any_ex_pinned = info.excludes.iter().any(|ex| pinned.contains(ex));
            if occ_pinned || any_ex_pinned {
                if pinned.insert(occ.clone()) {
                    changed = true;
                }
                for ex in &info.excludes {
                    if pinned.insert(ex.clone()) {
                        changed = true;
                    }
                }
            }
        }
        if !changed {
            break;
        }
    }

    plan.transform_up(|node| {
        let LogicalPlan::Extension(ext) = &node else {
            return Ok(Transformed::no(node));
        };
        let Some(csr) = ext.node.as_any().downcast_ref::<CsrExpandNode>() else {
            return Ok(Transformed::no(node));
        };
        if csr.exclude_edge_columns.is_empty() {
            return Ok(Transformed::no(node));
        }
        let occ = csr.endpoints[2]
            .as_ref()
            .map(|f| f.name().as_str())
            .filter(|n| is_occ(n));
        if occ.is_none_or(|n| pinned.contains(n)) {
            return Ok(Transformed::no(node));
        }
        let mut new_exclude_cols = Vec::new();
        let mut new_exclude_eps = csr.exclude_endpoints.clone();
        let mut changed = false;
        for ex in &csr.exclude_edge_columns {
            if !pinned.contains(ex) {
                if let Some(prev) = hops.get(ex) {
                    new_exclude_eps.push(expand_exec::ExcludeEndpoint {
                        src_column: prev.src_col.clone(),
                        dst_column: prev.dst_col.clone(),
                        undirected: prev.undirected,
                    });
                    changed = true;
                    continue;
                }
            }
            new_exclude_cols.push(ex.clone());
        }
        if !changed {
            return Ok(Transformed::no(node));
        }
        let mut pushed = csr.clone();
        pushed.exclude_edge_columns = new_exclude_cols;
        pushed.exclude_endpoints = new_exclude_eps;
        Ok(Transformed::yes(LogicalPlan::Extension(Extension {
            node: Arc::new(pushed),
        })))
    })
}

/// If `expr` is `NOT (a = b)` or `a != b` (in either operand order) comparing `edge_col`
/// to another column, return that other column's name.
fn excluded_occurrence_column(expr: &Expr, edge_col: &str) -> Option<String> {
    let (left, right) = match expr {
        Expr::Not(inner) => match inner.as_ref() {
            Expr::BinaryExpr(b) if b.op == Operator::Eq => (b.left.as_ref(), b.right.as_ref()),
            _ => return None,
        },
        Expr::BinaryExpr(b) if b.op == Operator::NotEq => (b.left.as_ref(), b.right.as_ref()),
        _ => return None,
    };
    match (left, right) {
        (Expr::Column(l), Expr::Column(r)) if l.name == edge_col && r.name != edge_col => {
            Some(r.name.clone())
        }
        (Expr::Column(l), Expr::Column(r)) if r.name == edge_col && l.name != edge_col => {
            Some(l.name.clone())
        }
        _ => None,
    }
}

/// Whether a CSR hop in `plan` fetches a column for which `wanted` holds and nothing
/// else in `plan` reads one, other than a projection passing it through. Pruning then
/// leaves the hop fetching none of them, once the columns are only needed above `plan`.
pub(crate) fn only_hop_fetches(plan: &LogicalPlan, wanted: impl Fn(&str) -> bool) -> bool {
    let passes_through = |e: &Expr| match e {
        Expr::Column(_) => true,
        Expr::Alias(alias) => matches!(alias.expr.as_ref(), Expr::Column(_)),
        _ => false,
    };
    let mut fetched = false;
    let read = plan.exists(|node| {
        if let LogicalPlan::Extension(ext) = node {
            if let Some(csr) = ext.node.as_any().downcast_ref::<CsrExpandNode>() {
                fetched |= csr.added_columns().any(|c| wanted(c));
                return Ok(false);
            }
        }
        // `DISTINCT` compares every column without naming them.
        if let LogicalPlan::Distinct(_) = node {
            return Ok(node.schema().fields().iter().any(|f| wanted(f.name())));
        }
        let projection = matches!(node, LogicalPlan::Projection(_));
        Ok(node
            .expressions()
            .iter()
            .filter(|e| !(projection && passes_through(e)))
            .any(|e| e.column_refs().iter().any(|c| wanted(&c.name))))
    });
    fetched && read.is_ok_and(|read| !read)
}

fn plan_error(message: String) -> GraphError {
    GraphError::PlanError {
        message,
        location: snafu::Location::new(file!(), line!(), column!()),
    }
}

fn exec_error(message: String) -> GraphError {
    GraphError::ExecutionError {
        message,
        location: snafu::Location::new(file!(), line!(), column!()),
    }
}

#[cfg(test)]
mod tests;
