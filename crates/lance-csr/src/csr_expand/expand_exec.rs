// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Logical and physical CSR hop expansion operator (`CsrExpandNode` and `CsrExpandExec`).

use std::borrow::Borrow;
use std::cmp::Ordering;
use std::collections::HashSet;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch, UInt32Array, UInt64Array};
use arrow::compute::{cast, filter as filter_array, take};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef, UInt64Type};
use datafusion::common::{Column, DFSchema, DFSchemaRef};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{
    Expr, Extension, LogicalPlan, LogicalPlanBuilder, UserDefinedLogicalNodeCore,
};
use datafusion::optimizer::OptimizerRule;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, Partitioning,
    PlanProperties,
};
use futures::StreamExt;

use super::{
    cooperative_yield, necessary_input_columns, placeholders, plan_error, read_once_after,
    replace_placeholders, take_target, CompiledFilter, CsrBase, EdgeFilterState, EdgeLookup,
    EdgeMask, EdgeScanState, FastMap, NeighborPosition, Neighbors, PushCsrTargetFilters, Sources,
    TargetColumns, TargetLookup, TargetScanState, Targets, TrailCursor, TrailWalk,
    EDGE_MASK_FRACTION,
};
use crate::ast::RelationshipDirection;
use crate::error::Result;

/// Prior colliding hop's physical endpoints, used to skip one matching edge per
/// equal-endpoint occurrence without materializing physical edge row IDs.
///
/// Only valid when both hops are over the same relationship table, have the same
/// orientation class (both directed or both undirected), and neither hop reads or
/// filters relationship properties.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(super) struct ExcludeEndpoint {
    /// Input column holding the prior hop's physical source node id (or first endpoint if undirected).
    pub(super) src_column: String,
    /// Input column holding the prior hop's physical target node id (or second endpoint if undirected).
    pub(super) dst_column: String,
    /// True when both hops are undirected (unordered endpoint comparison).
    pub(super) undirected: bool,
}

impl fmt::Display for ExcludeEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let sep = if self.undirected { "-" } else { "->" };
        write!(f, "{}{}{}", self.src_column, sep, self.dst_column)
    }
}

/// Logical node: append `(key_output, neighbor_output)` for every neighbour of `key_column`.
#[derive(Clone)]
pub struct CsrExpandNode {
    pub(super) input: LogicalPlan,
    /// Input column holding the source node id.
    pub(super) key_column: String,
    /// Key, neighbour and optional physical edge row, in output order.
    pub(super) endpoints: [Option<Field>; 3],
    pub(super) adjacency: Neighbors,
    /// When set, the target node's columns are fetched here instead of by a join.
    pub(super) target: Option<TargetLookup>,
    /// When set, a named relationship's other columns are fetched here by edge row.
    pub(super) edge: Option<EdgeLookup>,
    /// WHERE conjuncts over target columns only, moved here by [`PushCsrTargetFilters`]:
    /// neighbours that fail it are dropped before any take.
    pub(super) target_filter: Option<Expr>,
    /// WHERE conjuncts over the named relationship's own columns only, moved here by
    /// [`PushCsrTargetFilters`]: edges that fail it are dropped before any other take.
    pub(super) edge_filter: Option<Expr>,
    /// Closing edge: input column holding the already-bound target id. Only neighbours
    /// equal to it are kept, replacing a filter after a full expansion.
    pub(super) closing_column: Option<String>,
    /// Input columns holding prior physical edge occurrences (from the same relationship
    /// table) that must differ from this hop's edge row.
    pub(super) exclude_edge_columns: Vec<String>,
    /// Prior colliding hops' endpoint columns for endpoint-count exclusion without
    /// materializing edge occurrence IDs.
    pub(super) exclude_endpoints: Vec<ExcludeEndpoint>,
    /// Direction of this hop (`Outgoing`, `Incoming`, or `Undirected`).
    pub(super) direction: RelationshipDirection,
    pub(super) traversal: Option<Arc<TrailWalk>>,
    /// When set, one row per input row with its neighbours' count and the self-loops
    /// among them (see [`CsrExpandNode::degrees_plan`]) instead of one row per neighbour.
    pub(super) degrees: Option<[Field; 2]>,
    /// OPTIONAL MATCH: an input row with no neighbour is kept once, with nulls for the
    /// columns this node adds, or zero counts in degree mode.
    pub(super) outer: bool,
    /// The same rows read from the relationship table, for [`ScanFilteredEdges`].
    pub(crate) edge_scan: Option<Arc<LogicalPlan>>,
    pub(super) schema: DFSchemaRef,
}

impl CsrExpandNode {
    pub fn try_new(
        input: LogicalPlan,
        key_column: String,
        key_output: Field,
        neighbor_output: Field,
        adjacency: Neighbors,
        target: Option<TargetLookup>,
        edge: Option<EdgeLookup>,
    ) -> Result<Self> {
        Self::with_endpoints(
            input,
            key_column,
            [Some(key_output), Some(neighbor_output), None],
            adjacency,
            target,
            edge,
        )
    }

    pub(crate) fn with_endpoints(
        input: LogicalPlan,
        key_column: String,
        endpoints: [Option<Field>; 3],
        adjacency: Neighbors,
        target: Option<TargetLookup>,
        edge: Option<EdgeLookup>,
    ) -> Result<Self> {
        let mut added_fields: Vec<_> = endpoints.iter().flatten().cloned().collect();
        added_fields.extend(target.iter().flat_map(|t| t.fields.iter().cloned()));
        added_fields.extend(edge.iter().flat_map(|e| e.fields.iter().cloned()));
        let added = DFSchema::try_from(Schema::new(added_fields))
            .map_err(|e| plan_error(format!("CsrExpand schema: {}", e)))?;
        let schema = input
            .schema()
            .join(&added)
            .map_err(|e| plan_error(format!("CsrExpand schema: {}", e)))?;
        Ok(Self {
            input,
            key_column,
            endpoints,
            adjacency,
            target,
            edge,
            target_filter: None,
            edge_filter: None,
            closing_column: None,
            exclude_edge_columns: Vec::new(),
            exclude_endpoints: Vec::new(),
            direction: RelationshipDirection::Outgoing,
            traversal: None,
            degrees: None,
            outer: false,
            edge_scan: None,
            schema: Arc::new(schema),
        })
    }

    /// `plan`, a single hop that fetches its target, as a left outer expansion; `None`
    /// for any other plan (a closing edge, a walk, a degree count). A filter already
    /// moved into the hop must be the OPTIONAL MATCH's own WHERE: it then skips failing
    /// neighbours, and a row with none left keeps its row of nulls.
    pub(crate) fn outer_plan(plan: &LogicalPlan) -> Option<LogicalPlan> {
        let LogicalPlan::Extension(ext) = plan else {
            return None;
        };
        let node = ext.node.as_any().downcast_ref::<CsrExpandNode>()?;
        let simple = node.target.is_some()
            && node.closing_column.is_none()
            && node.exclude_edge_columns.is_empty()
            && node.exclude_endpoints.is_empty()
            && node.traversal.is_none()
            && node.degrees.is_none();
        let node = node.clone().into_outer().ok().filter(|_| simple)?;
        Some(LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        }))
    }

    /// This hop as a left outer expansion: input rows without a neighbour keep one row,
    /// whose added columns are null. Replaces OPTIONAL MATCH's seed and left join for a
    /// single hop. Filters must not move into an outer node: they would null a row out
    /// instead of dropping it.
    fn into_outer(mut self) -> Result<Self> {
        let width = self.input.schema().fields().len();
        let fields: Vec<Field> = self.schema.fields()[width..]
            .iter()
            .map(|f| f.as_ref().clone().with_nullable(true))
            .collect();
        let added = DFSchema::try_from(Schema::new(fields))
            .map_err(|e| plan_error(format!("CsrExpand schema: {}", e)))?;
        self.schema = Arc::new(
            self.input
                .schema()
                .join(&added)
                .map_err(|e| plan_error(format!("CsrExpand schema: {}", e)))?,
        );
        self.outer = true;
        Ok(self)
    }

    /// `plan`, a hop over a fused target with at most a filter on the target above it
    /// (and column-only projections), lowered to an in-place CSR degree count projecting
    /// `[key as key_alias, count]` (and `loops` when `include_loops` is true). `None` for
    /// any other plan.
    pub(crate) fn degrees_plan(
        plan: &LogicalPlan,
        key: &str,
        key_alias: &str,
        count: &str,
        loops: &str,
        include_loops: bool,
    ) -> Option<LogicalPlan> {
        let degrees = Self::degrees_on_rows(plan, count, loops)?;
        let column = |name: &str| Expr::Column(Column::new_unqualified(name));
        let mut columns = vec![column(key).alias(key_alias), column(count)];
        if include_loops {
            columns.push(column(loops));
        }
        LogicalPlanBuilder::from(degrees)
            .project(columns)
            .and_then(|b| b.build())
            .ok()
    }

    /// `plan`, as for [`Self::degrees_plan`], lowered to a degree count that keeps every
    /// input column and appends `count` and `loops` to each input row.
    pub(crate) fn degrees_on_rows(
        plan: &LogicalPlan,
        count: &str,
        loops: &str,
    ) -> Option<LogicalPlan> {
        let mut plan = PushCsrTargetFilters
            .rewrite(
                plan.clone(),
                &datafusion::optimizer::OptimizerContext::new(),
            )
            .ok()?
            .data;
        while let LogicalPlan::Projection(p) = &plan {
            if !p.expr.iter().all(|e| matches!(e, Expr::Column(_))) {
                return None;
            }
            plan = p.input.as_ref().clone();
        }
        let LogicalPlan::Extension(ext) = &plan else {
            return None;
        };
        let node = ext.node.as_any().downcast_ref::<CsrExpandNode>()?;
        let simple = node.edge.is_none()
            && node.closing_column.is_none()
            && node.exclude_edge_columns.is_empty()
            && node.exclude_endpoints.is_empty()
            && node.traversal.is_none()
            && node.degrees.is_none();
        let target = node.target.as_ref().filter(|_| simple)?;
        let target = TargetLookup {
            columns: vec![],
            fields: vec![],
            ..target.clone()
        };
        let mut counted = node
            .rebuilt(node.input.clone(), [None, None, None], Some(target), None)
            .ok()?;
        counted
            .count_degrees([count, loops].map(|n| Field::new(n, DataType::Int64, false)))
            .ok()?;
        Some(LogicalPlan::Extension(Extension {
            node: Arc::new(counted),
        }))
    }

    fn count_degrees(&mut self, fields: [Field; 2]) -> Result<()> {
        let added = DFSchema::try_from(Schema::new(fields.to_vec()))
            .map_err(|e| plan_error(format!("CsrExpand schema: {}", e)))?;
        self.schema = Arc::new(
            self.input
                .schema()
                .join(&added)
                .map_err(|e| plan_error(format!("CsrExpand schema: {}", e)))?,
        );
        self.degrees = Some(fields);
        Ok(())
    }

    /// Keep only neighbours equal to the bound target id in `column` (a closing edge).
    pub fn with_closing_column(mut self, column: String) -> Self {
        self.closing_column = Some(column);
        self
    }

    pub(crate) fn with_direction(mut self, direction: RelationshipDirection) -> Self {
        self.direction = direction;
        self
    }

    /// A matched relationship has a neighbour, even if every property is null.
    /// The unmatched row of an optional hop has a null neighbour.
    pub(crate) fn edge_endpoint(input: &LogicalPlan, variable: &str) -> Option<Column> {
        let mut plan = input;
        while let LogicalPlan::Filter(filter) = plan {
            plan = &filter.input;
        }
        let LogicalPlan::Extension(ext) = plan else {
            return None;
        };
        let hop = ext.node.as_any().downcast_ref::<Self>()?;
        let edge = hop.edge.as_ref()?;
        if !edge.variable.eq_ignore_ascii_case(variable) {
            return None;
        }
        Some(Column::new_unqualified(hop.endpoints[1].as_ref()?.name()))
    }

    /// Output column holding this hop's target (neighbor) node id.
    pub(super) fn target_id_column(&self) -> Option<&str> {
        self.target
            .as_ref()
            .and_then(TargetLookup::id_column)
            .or(self.closing_column.as_deref())
            .or_else(|| self.endpoints[1].as_ref().map(|f| f.name().as_str()))
    }

    pub(crate) fn with_traversal(mut self, traversal: TrailWalk) -> Self {
        self.traversal = Some(Arc::new(traversal));
        self
    }

    /// The same node over `input` with `target` and `edge`, keeping the moved filter
    /// and closing column.
    fn rebuilt(
        &self,
        input: LogicalPlan,
        endpoints: [Option<Field>; 3],
        target: Option<TargetLookup>,
        edge: Option<EdgeLookup>,
    ) -> Result<Self> {
        let mut node = Self::with_endpoints(
            input,
            self.key_column.clone(),
            endpoints,
            self.adjacency.clone(),
            target,
            edge,
        )?;
        node.target_filter = self.target_filter.clone();
        node.edge_filter = self.edge_filter.clone();
        node.closing_column = self.closing_column.clone();
        node.exclude_edge_columns = self.exclude_edge_columns.clone();
        node.exclude_endpoints = self.exclude_endpoints.clone();
        node.direction = self.direction.clone();
        node.traversal = self.traversal.clone();
        node.edge_scan = self.edge_scan.clone();
        // An outer degree is zero for a missing match, so the counts stay non-null.
        if self.outer {
            node = node.into_outer()?;
        }
        if let Some(fields) = &self.degrees {
            node.count_degrees(fields.clone())?;
        }
        Ok(node)
    }

    /// This node with only the endpoints, target and edge columns named in `used`, or `None`
    /// if nothing changes.
    pub(super) fn with_output_columns(&self, used: &HashSet<String>) -> Option<Self> {
        let keep = |columns: &[usize], fields: &[Field]| -> (Vec<usize>, Vec<Field>) {
            columns
                .iter()
                .zip(fields)
                .filter(|(_, f)| used.contains(f.name()))
                .map(|(&c, f)| (c, f.clone()))
                .unzip()
        };
        let target = self.target.as_ref().map(|t| {
            let (columns, fields) = keep(&t.columns, &t.fields);
            TargetLookup {
                columns,
                fields,
                ..t.clone()
            }
        });
        let edge = self.edge.as_ref().map(|e| {
            let (columns, fields) = keep(&e.columns, &e.fields);
            EdgeLookup {
                columns,
                fields,
                ..e.clone()
            }
        });
        let width = |t: Option<&TargetLookup>, e: Option<&EdgeLookup>| {
            t.map_or(0, |t| t.fields.len()) + e.map_or(0, |e| e.fields.len())
        };
        let endpoints = self
            .endpoints
            .each_ref()
            .map(|field| field.as_ref().filter(|f| used.contains(f.name())).cloned());
        if endpoints == self.endpoints
            && width(target.as_ref(), edge.as_ref())
                == width(self.target.as_ref(), self.edge.as_ref())
        {
            return None;
        }
        self.rebuilt(self.input.clone(), endpoints, target, edge)
            .ok()
    }

    /// Names of the columns this node adds (endpoints, then any target and edge columns,
    /// or the degree columns).
    pub(super) fn added_columns(&self) -> Box<dyn Iterator<Item = &String> + '_> {
        if let Some(fields) = &self.degrees {
            return Box::new(fields.iter().map(|f| f.name()));
        }
        let columns = self
            .endpoints
            .iter()
            .flatten()
            .map(Field::name)
            .chain(
                self.target
                    .iter()
                    .flat_map(|t| t.fields.iter().map(|f| f.name())),
            )
            .chain(
                self.edge
                    .iter()
                    .flat_map(|e| e.fields.iter().map(|f| f.name())),
            );
        Box::new(columns)
    }
}

// Logical nodes must be comparable; the adjacency compares by identity.
impl PartialEq for CsrExpandNode {
    fn eq(&self, other: &Self) -> bool {
        self.input == other.input
            && self.key_column == other.key_column
            && self.endpoints == other.endpoints
            && self.adjacency.ptr_eq(&other.adjacency)
            && match (&self.target, &other.target) {
                (Some(a), Some(b)) => {
                    a.variable == b.variable
                        && a.columns == b.columns
                        && Arc::ptr_eq(&a.rows, &b.rows)
                }
                (None, None) => true,
                _ => false,
            }
            && match (&self.edge, &other.edge) {
                (Some(a), Some(b)) => {
                    a.variable == b.variable
                        && a.columns == b.columns
                        && Arc::ptr_eq(&a.rows, &b.rows)
                }
                (None, None) => true,
                _ => false,
            }
            && self.target_filter == other.target_filter
            && self.edge_filter == other.edge_filter
            && self.closing_column == other.closing_column
            && self.exclude_edge_columns == other.exclude_edge_columns
            && self.exclude_endpoints == other.exclude_endpoints
            && self.direction == other.direction
            && match (&self.traversal, &other.traversal) {
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                (None, None) => true,
                _ => false,
            }
            && self.degrees == other.degrees
            && self.outer == other.outer
    }
}
impl Eq for CsrExpandNode {}
impl Hash for CsrExpandNode {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.input.hash(state);
        self.key_column.hash(state);
        self.endpoints.hash(state);
        self.target.as_ref().map(|t| &t.variable).hash(state);
        self.edge
            .as_ref()
            .map(|e| (&e.variable, &e.columns))
            .hash(state);
        self.target_filter.hash(state);
        self.edge_filter.hash(state);
        self.closing_column.hash(state);
        self.exclude_edge_columns.hash(state);
        self.exclude_endpoints.hash(state);
        std::mem::discriminant(&self.direction).hash(state);
        self.degrees
            .as_ref()
            .map(|f| [f[0].name(), f[1].name()])
            .hash(state);
        self.outer.hash(state);
    }
}
impl PartialOrd for CsrExpandNode {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        fn names(fields: &[Option<Field>; 3]) -> [Option<&String>; 3] {
            fields.each_ref().map(|f| f.as_ref().map(Field::name))
        }
        (&self.key_column, names(&self.endpoints))
            .partial_cmp(&(&other.key_column, names(&other.endpoints)))
            .filter(|order| *order != Ordering::Equal || self == other)
    }
}

// DataFusion formats every extension node while planning it; printing the input plan
// here would make that quadratic in the plan's depth.
impl std::fmt::Debug for CsrExpandNode {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        UserDefinedLogicalNodeCore::fmt_for_explain(self, f)
    }
}

impl UserDefinedLogicalNodeCore for CsrExpandNode {
    fn name(&self) -> &str {
        "CsrExpand"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        placeholders(self.target_filter.as_ref())
            .into_iter()
            .chain(placeholders(self.edge_filter.as_ref()))
            .collect()
    }

    /// Filters on input columns may move below the expansion; filters on the
    /// columns this node creates must stay above it.
    fn prevent_predicate_push_down_columns(&self) -> HashSet<String> {
        self.added_columns().cloned().collect()
    }

    /// Projection pushdown: the input only needs the requested input columns plus
    /// the key; the appended columns are computed here.
    fn necessary_children_exprs(&self, output_columns: &[usize]) -> Option<Vec<Vec<usize>>> {
        necessary_input_columns(
            &self.input,
            output_columns,
            std::iter::once(self.key_column.as_str())
                .chain(self.closing_column.as_deref())
                .chain(self.exclude_edge_columns.iter().map(String::as_str))
                .chain(
                    self.exclude_endpoints
                        .iter()
                        .flat_map(|e| [e.src_column.as_str(), e.dst_column.as_str()]),
                ),
        )
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "CsrExpand: key={} -> [{}], edges={}",
            self.key_column,
            self.endpoints
                .iter()
                .flatten()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>()
                .join(", "),
            self.adjacency.num_edges()
        )?;
        if self.adjacency.is_undirected() {
            write!(f, ", undirected")?;
        }
        if let Some(target) = &self.target {
            write!(f, ", take={}{}", target.variable, target.describe_columns())?;
        }
        if let Some(edge) = &self.edge {
            write!(f, ", edge={}{}", edge.variable, edge.describe_columns())?;
        }
        if let Some(filter) = &self.target_filter {
            write!(f, ", filter={}", filter)?;
        }
        if let Some(filter) = &self.edge_filter {
            write!(f, ", edge_filter={}", filter)?;
        }
        if let Some(column) = &self.closing_column {
            write!(f, ", match={}", column)?;
        }
        if !self.exclude_edge_columns.is_empty() {
            write!(f, ", exclude=[{}]", self.exclude_edge_columns.join(", "))?;
        }
        if !self.exclude_endpoints.is_empty() {
            let eps: Vec<String> = self
                .exclude_endpoints
                .iter()
                .map(ToString::to_string)
                .collect();
            write!(f, ", exclude_endpoints=[{}]", eps.join(", "))?;
        }
        if let Some(walk) = &self.traversal {
            let (min_hops, max_hops) = walk.hop_bounds();
            write!(f, ", iterative hops={}..{}", min_hops, max_hops)?;
        }
        if let Some([count, loops]) = &self.degrees {
            write!(f, ", degrees=[{}, {}]", count.name(), loops.name())?;
        }
        if self.outer {
            write!(f, ", outer")?;
        }
        Ok(())
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> datafusion::common::Result<Self> {
        let [input]: [LogicalPlan; 1] = inputs.try_into().map_err(|inputs: Vec<LogicalPlan>| {
            datafusion::common::DataFusionError::Internal(format!(
                "CsrExpandNode expected exactly 1 input, got {}",
                inputs.len()
            ))
        })?;
        let mut node = self
            .rebuilt(
                input,
                self.endpoints.clone(),
                self.target.clone(),
                self.edge.clone(),
            )
            .map_err(|e| datafusion::common::DataFusionError::Plan(e.to_string()))?;
        if !exprs.is_empty() {
            let mut values = exprs.into_iter();
            if let Some(filter) = node.target_filter.take() {
                node.target_filter = Some(replace_placeholders(filter, &mut values)?);
            }
            if let Some(filter) = node.edge_filter.take() {
                node.edge_filter = Some(replace_placeholders(filter, &mut values)?);
            }
        }
        Ok(node)
    }
}

/// Physical operator for [`CsrExpandNode`]; expands input rows in bounded chunks.
#[derive(Debug)]
pub struct CsrExpandExec {
    output_endpoints: [bool; 3],
    /// Per-partition metrics for `EXPLAIN ANALYZE`.
    metrics: datafusion::physical_plan::metrics::ExecutionPlanMetricsSet,
    input: Arc<dyn ExecutionPlan>,
    key_column: String,
    adjacency: Neighbors,
    target: Option<TargetLookup>,
    edge: Option<EdgeLookup>,
    /// The moved target filter, if any.
    target_filter: Option<CompiledFilter>,
    /// The moved relationship filter, if any, and its shared progress.
    edge_filter: Option<CompiledFilter>,
    edge_state: Arc<EdgeFilterState>,
    /// Target rows fetched so far, and the target columns once read whole.
    target_state: Arc<TargetScanState>,
    /// The same, for the named relationship's output columns.
    edge_columns_state: Arc<EdgeScanState>,
    closing_column: Option<String>,
    exclude_edge_columns: Vec<String>,
    exclude_endpoints: Vec<ExcludeEndpoint>,
    direction: RelationshipDirection,
    traversal: Option<Arc<TrailWalk>>,
    /// Count each input row's neighbours instead of emitting them.
    degrees: bool,
    /// Keep each input row without a neighbour once, with nulls or zero degrees.
    outer: bool,
    /// Most rows a partition emits, from a `LIMIT` that DataFusion pushed down.
    fetch: Option<usize>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl CsrExpandExec {
    fn limited(mut self, fetch: Option<usize>) -> Self {
        self.fetch = fetch;
        self
    }

    pub(super) fn with_exclude_edge_columns(mut self, columns: Vec<String>) -> Self {
        self.exclude_edge_columns = columns;
        self
    }

    pub(super) fn with_exclude_endpoints(
        mut self,
        endpoints: Vec<ExcludeEndpoint>,
        direction: RelationshipDirection,
    ) -> Self {
        self.exclude_endpoints = endpoints;
        self.direction = direction;
        self
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn new(
        input: Arc<dyn ExecutionPlan>,
        key_column: String,
        output_endpoints: [bool; 3],
        adjacency: Neighbors,
        target: Option<TargetLookup>,
        edge: Option<EdgeLookup>,
        target_filter: Option<CompiledFilter>,
        edge_filter: Option<CompiledFilter>,
        closing_column: Option<String>,
        traversal: Option<Arc<TrailWalk>>,
        degrees: bool,
        outer: bool,
        schema: SchemaRef,
    ) -> Self {
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(input.output_partitioning().partition_count()),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Self {
            metrics: Default::default(),
            input,
            key_column,
            output_endpoints,
            adjacency,
            target,
            edge,
            target_filter,
            edge_filter,
            edge_state: Arc::default(),
            target_state: Arc::default(),
            edge_columns_state: Arc::default(),
            closing_column,
            exclude_edge_columns: Vec::new(),
            exclude_endpoints: Vec::new(),
            direction: RelationshipDirection::Outgoing,
            traversal,
            degrees,
            outer,
            fetch: None,
            schema,
            properties,
        }
    }
}

/// A closing edge whose source has at most this many edges scans them rather than
/// comparing its two ends' degrees.
///
/// Why 32: the comparison costs two degree lookups, each a hash probe (plus one more when
/// edges were appended), while a scan reads 8-byte neighbour ids in order, so a few dozen
/// entries cost about as much as the lookups. Below that the scan is the cheaper choice:
/// graph-benchmark-ldbc q30, whose closing edges start at nodes with one edge, was 5%
/// slower when every row did the lookups. The value is an order of magnitude, not tuned;
/// it only has to sit well below the degrees where reading the other end pays off.
pub(super) const SCAN_CLOSING_UP_TO: usize = 32;

/// A closing edge that would read a list longer than this indexes it the second time the
/// same node comes up in a batch: with a hub at both ends, each row is then one lookup.
///
/// Why 256: building an index costs an allocation and a hash insert per edge, several
/// times the cost of reading the entry in a scan, and holds about 40 bytes per neighbour
/// until the batch ends. Waiting for the second sighting means only a node that repeats is
/// indexed. Lists shorter than 256 are cheap enough to scan for every row that an index
/// gains little. Like the scan cutoff, this is an order of magnitude, not a tuned value.
const INDEX_CLOSING_FROM: usize = 256;

/// A long list's neighbours to the edge rows that reach them, for closing edges.
type HubIndex = Arc<FastMap<i64, Vec<u64>>>;

/// Resolved per-row endpoint arrays for one prior colliding hop.
struct ExcludedEndpointArrays {
    src: Int64Array,
    dst: Int64Array,
    undirected: bool,
}

/// One input batch and its current row/occurrence, independent of total fan-out.
pub(super) struct BatchExpansion {
    batch: RecordBatch,
    pub(super) keys: Int64Array,
    bound: Option<Int64Array>,
    pub(super) row: usize,
    pub(super) position: NeighborPosition,
    /// Current source row and its reusable trail cursor.
    walk: Option<(usize, TrailCursor)>,
    /// Record each output row's edge row, for a relationship-column fetch.
    pub(super) edge_rows: bool,
    /// Per-row physical edge occurrences from prior colliding hops that must be skipped.
    pub(super) excluded: Vec<UInt64Array>,
    /// Per-row prior colliding hop endpoints for endpoint-count exclusion.
    exclude_endpoints: Vec<ExcludedEndpointArrays>,
    /// Hop direction, used by endpoint-count exclusion.
    direction: RelationshipDirection,
    /// Input row index for which `skip_targets` was prepared (`usize::MAX` = none).
    skip_row: usize,
    /// Remaining `(neighbor_id, count)` skips for `skip_row` (persists across chunk pauses).
    skip_targets: Vec<(i64, u32)>,
    /// Passing edge rows of the relationship filter, once built: others are skipped.
    pub(super) edge_mask: Option<Arc<EdgeMask>>,
    /// Per input row, in degree mode: neighbours kept, and those equal to the key.
    degrees: Option<(Vec<i64>, Vec<i64>)>,
    /// Per input row, in outer mode: whether it has produced a row yet.
    matched: Option<Vec<bool>>,
    /// Closing edges from long lists, keyed by (read from the other end, node): `None`
    /// once seen, then an index of the node's neighbours to their edge rows.
    // shortcut: kept per input batch, so a hub seen again in a later batch is indexed
    // again; share it across batches if repeated hubs span many batches.
    pub(super) hubs: FastMap<(bool, i64), Option<HubIndex>>,
}

impl BatchExpansion {
    pub(super) fn try_new(
        batch: RecordBatch,
        key_index: usize,
        closing_index: Option<usize>,
    ) -> datafusion::common::Result<Self> {
        let ints = |i| {
            cast(batch.column(i), &DataType::Int64).map(|a| a.as_primitive::<Int64Type>().clone())
        };
        let keys = ints(key_index)?;
        let bound = closing_index.map(ints).transpose()?;
        Ok(Self {
            batch,
            keys,
            bound,
            row: 0,
            position: NeighborPosition::default(),
            walk: None,
            edge_rows: false,
            excluded: Vec::new(),
            exclude_endpoints: Vec::new(),
            direction: RelationshipDirection::Outgoing,
            skip_row: usize::MAX,
            skip_targets: Vec::new(),
            edge_mask: None,
            degrees: None,
            matched: None,
            hubs: FastMap::default(),
        })
    }

    /// Populate per-row excluded edge occurrence arrays from `exclude_indices`.
    pub(super) fn with_excluded(
        mut self,
        exclude_indices: &[usize],
    ) -> datafusion::common::Result<Self> {
        self.excluded = exclude_indices
            .iter()
            .map(|&i| {
                cast(self.batch.column(i), &DataType::UInt64)
                    .map(|a| a.as_primitive::<UInt64Type>().clone())
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        Ok(self)
    }

    /// Populate per-row excluded endpoint arrays and hop direction for endpoint-count exclusion.
    pub(super) fn with_excluded_endpoints(
        mut self,
        endpoints: &[(usize, usize, bool)],
        direction: RelationshipDirection,
    ) -> datafusion::common::Result<Self> {
        self.direction = direction;
        self.exclude_endpoints = endpoints
            .iter()
            .map(|&(src_idx, dst_idx, undirected)| {
                let src = cast(self.batch.column(src_idx), &DataType::Int64)?
                    .as_primitive::<Int64Type>()
                    .clone();
                let dst = cast(self.batch.column(dst_idx), &DataType::Int64)?
                    .as_primitive::<Int64Type>()
                    .clone();
                Ok(ExcludedEndpointArrays {
                    src,
                    dst,
                    undirected,
                })
            })
            .collect::<datafusion::common::Result<Vec<_>>>()?;
        Ok(self)
    }

    /// Populate `skip_targets` for input row `i` (called once per row, surviving chunk pauses).
    #[inline]
    fn prepare_skips_for_row(
        exclude_endpoints: &[ExcludedEndpointArrays],
        direction: &RelationshipDirection,
        skip_row: &mut usize,
        skip_targets: &mut Vec<(i64, u32)>,
        i: usize,
        key: i64,
    ) {
        *skip_row = i;
        skip_targets.clear();
        for ep in exclude_endpoints {
            if !ep.src.is_valid(i) || !ep.dst.is_valid(i) {
                continue;
            }
            let s = ep.src.value(i);
            let d = ep.dst.value(i);
            let skip_neighbor = if ep.undirected {
                if s == key {
                    Some(d)
                } else if d == key {
                    Some(s)
                } else {
                    None
                }
            } else {
                match direction {
                    RelationshipDirection::Outgoing => (s == key).then_some(d),
                    RelationshipDirection::Incoming => (d == key).then_some(s),
                    RelationshipDirection::Undirected => None,
                }
            };
            if let Some(target) = skip_neighbor {
                if let Some(entry) = skip_targets.iter_mut().find(|(t, _)| *t == target) {
                    entry.1 += 1;
                } else {
                    skip_targets.push((target, 1));
                }
            }
        }
    }

    /// Consume one pending skip for `neighbor`, returning true if this edge should be skipped.
    #[inline(always)]
    fn consume_skip(skips: &mut [(i64, u32)], neighbor: i64) -> bool {
        for (target, remaining) in skips.iter_mut() {
            if *target == neighbor && *remaining > 0 {
                *remaining -= 1;
                return true;
            }
        }
        false
    }

    /// In outer mode, the input rows that produced no row, each with null added
    /// columns; `None` otherwise or when every row matched.
    fn unmatched_batch(
        &self,
        schema: &SchemaRef,
    ) -> datafusion::common::Result<Option<RecordBatch>> {
        let Some(matched) = &self.matched else {
            return Ok(None);
        };
        let keep = arrow::array::BooleanArray::from_iter(matched.iter().map(|&m| Some(!m)));
        let rows = keep.true_count();
        if rows == 0 {
            return Ok(None);
        }
        let mut columns = self
            .batch
            .columns()
            .iter()
            .map(|c| filter_array(c.as_ref(), &keep))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        for field in &schema.fields()[columns.len()..] {
            columns.push(arrow::array::new_null_array(field.data_type(), rows));
        }
        Ok(Some(RecordBatch::try_new(schema.clone(), columns)?))
    }

    /// An outer hop keeps every input row. An inner hop drops rows with no neighbours.
    fn degree_batch(
        self,
        schema: &SchemaRef,
        outer: bool,
    ) -> datafusion::common::Result<Option<RecordBatch>> {
        let Some((counts, loops)) = self.degrees else {
            return Ok(None);
        };
        if outer {
            let mut columns = self.batch.columns().to_vec();
            columns.push(Arc::new(Int64Array::from(counts)));
            columns.push(Arc::new(Int64Array::from(loops)));
            return Ok(Some(RecordBatch::try_new(schema.clone(), columns)?));
        }
        let keep = arrow::array::BooleanArray::from_iter(counts.iter().map(|&c| Some(c > 0)));
        if keep.true_count() == 0 {
            return Ok(None);
        }
        let mut columns = self
            .batch
            .columns()
            .iter()
            .map(|c| filter_array(c.as_ref(), &keep))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        columns.push(filter_array(&Int64Array::from(counts), &keep)?);
        columns.push(filter_array(&Int64Array::from(loops), &keep)?);
        Ok(Some(RecordBatch::try_new(schema.clone(), columns)?))
    }

    /// Collect only the next chunk; target properties are fetched after this returns.
    pub(super) async fn next_chunk(
        &mut self,
        adjacency: &Neighbors,
        target: Option<&TargetLookup>,
        batch_size: usize,
    ) -> ExpandedRows {
        let mut chunk = ExpandedRows::default();
        loop {
            // Closing edges get their own copy of the loop, so the common path compiles
            // exactly as it did before they read the shorter end.
            let paused = match (self.edge_rows, self.bound.is_some()) {
                (true, true) => {
                    self.fill_chunk::<true, true>(adjacency, target, batch_size, &mut chunk)
                }
                (true, false) => {
                    self.fill_chunk::<true, false>(adjacency, target, batch_size, &mut chunk)
                }
                (false, true) => {
                    self.fill_chunk::<false, true>(adjacency, target, batch_size, &mut chunk)
                }
                (false, false) => {
                    self.fill_chunk::<false, false>(adjacency, target, batch_size, &mut chunk)
                }
            };
            if paused {
                cooperative_yield().await;
            }
            if self.row == self.keys.len() || chunk.rows.len() == batch_size.max(1) {
                return chunk;
            }
        }
    }

    /// Keep coroutine state outside the scan while counting deleted occurrences as work.
    // Inlined into the async caller, this loop ran LDBC Q28 and Q30 over 20% slower on Rust 1.99.1.
    #[inline(never)]
    fn fill_chunk<const ROWS: bool, const CLOSING: bool>(
        &mut self,
        adjacency: &Neighbors,
        target: Option<&TargetLookup>,
        batch_size: usize,
        chunk: &mut ExpandedRows,
    ) -> bool {
        let mut position = self.position;
        let mut row = self.row;
        let mut work = 0_usize;
        // A closing edge reads the shorter of its two ends' lists, so a hub at one end
        // costs no more than the other end's degree.
        // Decided once per hop: with no long list anywhere, every row just scans.
        let back = if CLOSING && adjacency.max_degree_bound() > SCAN_CLOSING_UP_TO {
            adjacency.flipped()
        } else {
            None
        };
        let limit = batch_size.max(1);
        let exclude = !self.excluded.is_empty();
        let skip_endpoints = !self.exclude_endpoints.is_empty();
        if back.is_none() && (!ROWS || self.edge_mask.is_none()) {
            if let Some(base) = adjacency.directed_base() {
                let paused = if !ROWS && !exclude && !skip_endpoints {
                    self.fill_chunk_base_plain::<CLOSING>(base, target, limit, chunk)
                } else if !ROWS && !exclude && skip_endpoints {
                    self.fill_chunk_base_skip_endpoints::<CLOSING>(base, target, limit, chunk)
                } else {
                    self.fill_chunk_base_rows::<ROWS, CLOSING>(base, target, limit, chunk)
                };
                if let Some(paused) = paused {
                    return paused;
                }
            }
        }
        let edge_mask = if ROWS {
            self.edge_mask.as_deref()
        } else {
            None
        };
        'rows: while row < self.keys.len() {
            let i = row;
            let previous_work = work;
            if self.keys.is_valid(i) && self.bound.as_ref().is_none_or(|b| b.is_valid(i)) {
                let key = self.keys.value(i);
                let required = self.bound.as_ref().map(|b| b.value(i));
                if skip_endpoints && self.skip_row != i {
                    Self::prepare_skips_for_row(
                        &self.exclude_endpoints,
                        &self.direction,
                        &mut self.skip_row,
                        &mut self.skip_targets,
                        i,
                        key,
                    );
                }
                let (mut list, mut from, mut wanted) = (adjacency, key, required);
                let mut hub = None;
                if let (true, Some(back), Some(r)) = (CLOSING, &back, required) {
                    // A short list is cheaper to scan than to look up the other end.
                    let mut degree = adjacency.degree_bound(key);
                    let mut flipped = false;
                    if degree > SCAN_CLOSING_UP_TO {
                        let there = back.degree_bound(r);
                        if there < degree {
                            (list, from, wanted, degree, flipped) =
                                (back, r, Some(key), there, true);
                        }
                    }
                    // Decided only where a row starts, so a paused row resumes as it began.
                    let fresh = position.forward == 0 && position.reverse == 0;
                    if degree > INDEX_CLOSING_FROM {
                        hub = match self.hubs.get(&(flipped, from)) {
                            Some(Some(index)) => Some(index.clone()),
                            Some(None) if fresh => {
                                let mut index: FastMap<i64, Vec<u64>> = FastMap::default();
                                let mut at = NeighborPosition::default();
                                if ROWS || exclude {
                                    for (n, e) in
                                        list.candidates_from::<true>(from, &mut at).flatten()
                                    {
                                        index.entry(n as i64).or_default().push(e);
                                    }
                                } else {
                                    for (n, e) in
                                        list.candidates_from::<false>(from, &mut at).flatten()
                                    {
                                        index.entry(n as i64).or_default().push(e);
                                    }
                                }
                                let index = Arc::new(index);
                                self.hubs.insert((flipped, from), Some(index.clone()));
                                Some(index)
                            }
                            None if fresh => {
                                self.hubs.insert((flipped, from), None);
                                None
                            }
                            _ => None,
                        };
                    }
                }
                if let Some(index) = hub {
                    // The row's edges in one lookup; `position.forward` is the offset into them.
                    let neighbor = required.expect("a closing edge has a bound target");
                    let wanted = wanted.expect("a closing edge has a bound target");
                    let edges = index.get(&wanted).map_or(&[][..], Vec::as_slice);
                    // Within the same work budget as a scan, so a long run of edges pauses too.
                    while position.forward < edges.len() && work < 1024 {
                        let edge_row = edges[position.forward];
                        position.forward += 1;
                        work += 1;
                        if exclude && is_edge_excluded(&self.excluded, i, edge_row) {
                            continue;
                        }
                        if skip_endpoints && Self::consume_skip(&mut self.skip_targets, neighbor) {
                            continue;
                        }
                        if chunk.push_match::<ROWS>(
                            i as u32, neighbor, edge_row, edge_mask, target, limit,
                        ) {
                            break 'rows;
                        }
                    }
                } else if !ROWS && exclude {
                    for candidate in list
                        .candidates_from::<true>(from, &mut position)
                        .take(1024 - work)
                    {
                        work += 1;
                        let Some((neighbor, edge_row)) = candidate else {
                            continue;
                        };
                        if wanted.is_some_and(|w| w != neighbor as i64) {
                            continue;
                        }
                        if is_edge_excluded(&self.excluded, i, edge_row) {
                            continue;
                        }
                        let neighbor = if CLOSING {
                            required.unwrap_or(neighbor as i64)
                        } else {
                            neighbor as i64
                        };
                        if skip_endpoints && Self::consume_skip(&mut self.skip_targets, neighbor) {
                            continue;
                        }
                        if chunk
                            .push_match::<false>(i as u32, neighbor, edge_row, None, target, limit)
                        {
                            break 'rows;
                        }
                    }
                } else {
                    for candidate in list
                        .candidates_from::<ROWS>(from, &mut position)
                        .take(1024 - work)
                    {
                        work += 1;
                        let Some((neighbor, edge_row)) = candidate else {
                            continue;
                        };
                        if wanted.is_some_and(|w| w != neighbor as i64) {
                            continue;
                        }
                        if exclude && is_edge_excluded(&self.excluded, i, edge_row) {
                            continue;
                        }
                        let neighbor = if CLOSING {
                            required.unwrap_or(neighbor as i64)
                        } else {
                            neighbor as i64
                        };
                        if skip_endpoints && Self::consume_skip(&mut self.skip_targets, neighbor) {
                            continue;
                        }
                        if chunk.push_match::<ROWS>(
                            i as u32, neighbor, edge_row, edge_mask, target, limit,
                        ) {
                            break 'rows;
                        }
                    }
                }
                if work == 1024 {
                    break;
                }
            }
            if work == previous_work {
                work += 1;
            }
            row += 1;
            position = NeighborPosition::default();
            if work == 1024 {
                break;
            }
        }
        self.row = row;
        self.position = position;
        work == 1024
    }

    /// Plain fast path for directed, delta-free hops without edge rows or exclusions:
    /// isolated from `ROWS`/`exclude` codegen so non-colliding hops keep tight loops.
    fn fill_chunk_base_plain<const CLOSING: bool>(
        &mut self,
        base: &CsrBase,
        target: Option<&TargetLookup>,
        limit: usize,
        chunk: &mut ExpandedRows,
    ) -> Option<bool> {
        let start_len = chunk.rows.len();
        let paused = match (&base.sources, &base.neighbors) {
            (Sources::Direct { min, offsets, .. }, Targets::Wide(vals)) => {
                let (min, offsets, vals) = (*min, offsets.as_ref(), vals.as_ref());
                self.expand_base_slice_plain::<CLOSING>(
                    limit,
                    chunk,
                    |key| {
                        if key < min {
                            return 0..0;
                        }
                        let i = key.abs_diff(min);
                        if i >= (offsets.len() - 1) as u64 {
                            return 0..0;
                        }
                        let i = i as usize;
                        offsets[i] as usize..offsets[i + 1] as usize
                    },
                    |pos| vals[pos] as i64,
                )
            }
            (Sources::Direct { min, offsets, .. }, Targets::Narrow { min: tmin, deltas }) => {
                let (min, offsets, tbase, deltas) =
                    (*min, offsets.as_ref(), *tmin as u64, deltas.as_ref());
                self.expand_base_slice_plain::<CLOSING>(
                    limit,
                    chunk,
                    |key| {
                        if key < min {
                            return 0..0;
                        }
                        let i = key.abs_diff(min);
                        if i >= (offsets.len() - 1) as u64 {
                            return 0..0;
                        }
                        let i = i as usize;
                        offsets[i] as usize..offsets[i + 1] as usize
                    },
                    |pos| tbase.wrapping_add(u64::from(deltas[pos])) as i64,
                )
            }
            (Sources::Ranges(ranges), Targets::Wide(vals)) => {
                let vals = vals.as_ref();
                self.expand_base_slice_plain::<CLOSING>(
                    limit,
                    chunk,
                    |key| {
                        ranges
                            .get(&key)
                            .map_or(0..0, |&v| (v >> 32) as usize..(v as u32) as usize)
                    },
                    |pos| vals[pos] as i64,
                )
            }
            (Sources::Ranges(ranges), Targets::Narrow { min: tmin, deltas }) => {
                let (tbase, deltas) = (*tmin as u64, deltas.as_ref());
                self.expand_base_slice_plain::<CLOSING>(
                    limit,
                    chunk,
                    |key| {
                        ranges
                            .get(&key)
                            .map_or(0..0, |&v| (v >> 32) as usize..(v as u32) as usize)
                    },
                    |pos| tbase.wrapping_add(u64::from(deltas[pos])) as i64,
                )
            }
            (Sources::Bitmap(bitmaps), Targets::Wide(vals)) => {
                let vals = vals.as_ref();
                self.expand_base_slice_plain::<CLOSING>(
                    limit,
                    chunk,
                    |key| {
                        let Some(&(bits, first)) = bitmaps.get(&(key >> 6)) else {
                            return 0..0;
                        };
                        let bit = 1u64 << (key & 63);
                        let pos = first as usize + (bits & (bit - 1)).count_ones() as usize;
                        pos..pos + usize::from(bits & bit != 0)
                    },
                    |pos| vals[pos] as i64,
                )
            }
            (Sources::Bitmap(bitmaps), Targets::Narrow { min: tmin, deltas }) => {
                let (tbase, deltas) = (*tmin as u64, deltas.as_ref());
                self.expand_base_slice_plain::<CLOSING>(
                    limit,
                    chunk,
                    |key| {
                        let Some(&(bits, first)) = bitmaps.get(&(key >> 6)) else {
                            return 0..0;
                        };
                        let bit = 1u64 << (key & 63);
                        let pos = first as usize + (bits & (bit - 1)).count_ones() as usize;
                        pos..pos + usize::from(bits & bit != 0)
                    },
                    |pos| tbase.wrapping_add(u64::from(deltas[pos])) as i64,
                )
            }
            (Sources::Wide { .. }, _) => return None,
        };
        if let Some(target) = target {
            target.rows.resolve_chunk::<false>(
                &mut chunk.rows,
                &mut chunk.neighbor_values,
                &mut chunk.edge_rows,
                &mut chunk.target_positions,
                start_len,
            );
        }
        Some(paused)
    }

    #[inline(always)]
    fn expand_base_slice_plain<const CLOSING: bool>(
        &mut self,
        limit: usize,
        chunk: &mut ExpandedRows,
        mut range_of: impl FnMut(i64) -> std::ops::Range<usize>,
        mut target_at: impl FnMut(usize) -> i64,
    ) -> bool {
        let mut row = self.row;
        let mut offset = self.position.forward;
        let mut work = 0usize;
        let keys = &self.keys;
        let bound = self.bound.as_ref();
        'rows: while row < keys.len() {
            let i = row;
            let previous_work = work;
            if keys.is_valid(i) && bound.is_none_or(|b| b.is_valid(i)) {
                let key = keys.value(i);
                let wanted = if CLOSING {
                    bound.map(|b| b.value(i))
                } else {
                    None
                };
                let base = range_of(key);
                let start = base.start + offset.min(base.len());
                let step = (base.end - start).min(1024 - work);
                for pos in start..start + step {
                    work += 1;
                    offset += 1;
                    let neighbor = target_at(pos);
                    if CLOSING && wanted.is_some_and(|w| w != neighbor) {
                        continue;
                    }
                    chunk.rows.push(i as u32);
                    chunk.neighbor_values.push(neighbor);
                    if chunk.rows.len() == limit {
                        break 'rows;
                    }
                }
                if work == 1024 {
                    break;
                }
            }
            if work == previous_work {
                work += 1;
            }
            row += 1;
            offset = 0;
            if work == 1024 {
                break;
            }
        }
        self.row = row;
        self.position.forward = offset;
        work == 1024
    }

    /// Fast path for directed, delta-free hops with endpoint-count exclusion (no edge rows).
    #[inline(never)]
    fn fill_chunk_base_skip_endpoints<const CLOSING: bool>(
        &mut self,
        base: &CsrBase,
        target: Option<&TargetLookup>,
        limit: usize,
        chunk: &mut ExpandedRows,
    ) -> Option<bool> {
        let start_len = chunk.rows.len();
        let paused = match (&base.sources, &base.neighbors) {
            (Sources::Direct { min, offsets, .. }, Targets::Wide(vals)) => {
                let (min, offsets, vals) = (*min, offsets.as_ref(), vals.as_ref());
                self.expand_base_slice_skip_endpoints::<CLOSING>(
                    limit,
                    chunk,
                    |key| {
                        if key < min {
                            return 0..0;
                        }
                        let i = key.abs_diff(min);
                        if i >= (offsets.len() - 1) as u64 {
                            return 0..0;
                        }
                        let i = i as usize;
                        offsets[i] as usize..offsets[i + 1] as usize
                    },
                    |pos| vals[pos] as i64,
                )
            }
            (Sources::Direct { min, offsets, .. }, Targets::Narrow { min: tmin, deltas }) => {
                let (min, offsets, tbase, deltas) =
                    (*min, offsets.as_ref(), *tmin as u64, deltas.as_ref());
                self.expand_base_slice_skip_endpoints::<CLOSING>(
                    limit,
                    chunk,
                    |key| {
                        if key < min {
                            return 0..0;
                        }
                        let i = key.abs_diff(min);
                        if i >= (offsets.len() - 1) as u64 {
                            return 0..0;
                        }
                        let i = i as usize;
                        offsets[i] as usize..offsets[i + 1] as usize
                    },
                    |pos| tbase.wrapping_add(u64::from(deltas[pos])) as i64,
                )
            }
            (Sources::Ranges(ranges), Targets::Wide(vals)) => {
                let vals = vals.as_ref();
                self.expand_base_slice_skip_endpoints::<CLOSING>(
                    limit,
                    chunk,
                    |key| {
                        ranges
                            .get(&key)
                            .map_or(0..0, |&v| (v >> 32) as usize..(v as u32) as usize)
                    },
                    |pos| vals[pos] as i64,
                )
            }
            (Sources::Ranges(ranges), Targets::Narrow { min: tmin, deltas }) => {
                let (tbase, deltas) = (*tmin as u64, deltas.as_ref());
                self.expand_base_slice_skip_endpoints::<CLOSING>(
                    limit,
                    chunk,
                    |key| {
                        ranges
                            .get(&key)
                            .map_or(0..0, |&v| (v >> 32) as usize..(v as u32) as usize)
                    },
                    |pos| tbase.wrapping_add(u64::from(deltas[pos])) as i64,
                )
            }
            (Sources::Bitmap(bitmaps), Targets::Wide(vals)) => {
                let vals = vals.as_ref();
                self.expand_base_slice_skip_endpoints::<CLOSING>(
                    limit,
                    chunk,
                    |key| {
                        let Some(&(bits, first)) = bitmaps.get(&(key >> 6)) else {
                            return 0..0;
                        };
                        let bit = 1u64 << (key & 63);
                        let pos = first as usize + (bits & (bit - 1)).count_ones() as usize;
                        pos..pos + usize::from(bits & bit != 0)
                    },
                    |pos| vals[pos] as i64,
                )
            }
            (Sources::Bitmap(bitmaps), Targets::Narrow { min: tmin, deltas }) => {
                let (tbase, deltas) = (*tmin as u64, deltas.as_ref());
                self.expand_base_slice_skip_endpoints::<CLOSING>(
                    limit,
                    chunk,
                    |key| {
                        let Some(&(bits, first)) = bitmaps.get(&(key >> 6)) else {
                            return 0..0;
                        };
                        let bit = 1u64 << (key & 63);
                        let pos = first as usize + (bits & (bit - 1)).count_ones() as usize;
                        pos..pos + usize::from(bits & bit != 0)
                    },
                    |pos| tbase.wrapping_add(u64::from(deltas[pos])) as i64,
                )
            }
            (Sources::Wide { .. }, _) => return None,
        };
        if let Some(target) = target {
            target.rows.resolve_chunk::<false>(
                &mut chunk.rows,
                &mut chunk.neighbor_values,
                &mut chunk.edge_rows,
                &mut chunk.target_positions,
                start_len,
            );
        }
        Some(paused)
    }

    #[inline(always)]
    fn expand_base_slice_skip_endpoints<const CLOSING: bool>(
        &mut self,
        limit: usize,
        chunk: &mut ExpandedRows,
        mut range_of: impl FnMut(i64) -> std::ops::Range<usize>,
        mut target_at: impl FnMut(usize) -> i64,
    ) -> bool {
        let mut row = self.row;
        let mut offset = self.position.forward;
        let mut work = 0usize;
        'rows: while row < self.keys.len() {
            let i = row;
            let previous_work = work;
            if self.keys.is_valid(i) && self.bound.as_ref().is_none_or(|b| b.is_valid(i)) {
                let key = self.keys.value(i);
                let wanted = if CLOSING {
                    self.bound.as_ref().map(|b| b.value(i))
                } else {
                    None
                };
                if self.skip_row != i {
                    Self::prepare_skips_for_row(
                        &self.exclude_endpoints,
                        &self.direction,
                        &mut self.skip_row,
                        &mut self.skip_targets,
                        i,
                        key,
                    );
                }
                let base = range_of(key);
                let start = base.start + offset.min(base.len());
                let step = (base.end - start).min(1024 - work);
                if self.skip_targets.is_empty() {
                    for pos in start..start + step {
                        work += 1;
                        offset += 1;
                        let neighbor = target_at(pos);
                        if CLOSING && wanted.is_some_and(|w| w != neighbor) {
                            continue;
                        }
                        chunk.rows.push(i as u32);
                        chunk.neighbor_values.push(neighbor);
                        if chunk.rows.len() == limit {
                            break 'rows;
                        }
                    }
                } else {
                    let skips = self.skip_targets.as_mut_slice();
                    for pos in start..start + step {
                        work += 1;
                        offset += 1;
                        let neighbor = target_at(pos);
                        if CLOSING && wanted.is_some_and(|w| w != neighbor) {
                            continue;
                        }
                        if Self::consume_skip(skips, neighbor) {
                            continue;
                        }
                        chunk.rows.push(i as u32);
                        chunk.neighbor_values.push(neighbor);
                        if chunk.rows.len() == limit {
                            break 'rows;
                        }
                    }
                }
                if work == 1024 {
                    break;
                }
            }
            if work == previous_work {
                work += 1;
            }
            row += 1;
            offset = 0;
            if work == 1024 {
                break;
            }
        }
        self.row = row;
        self.position.forward = offset;
        work == 1024
    }

    /// Fast path for directed, delta-free hops that emit edge rows or check physical edge exclusions.
    #[inline(never)]
    fn fill_chunk_base_rows<const ROWS: bool, const CLOSING: bool>(
        &mut self,
        base: &CsrBase,
        target: Option<&TargetLookup>,
        limit: usize,
        chunk: &mut ExpandedRows,
    ) -> Option<bool> {
        let start_len = chunk.rows.len();
        let edge_rows = &base.edge_rows;
        let paused = match (&base.sources, &base.neighbors) {
            (Sources::Direct { min, offsets, .. }, Targets::Wide(vals)) => {
                let (min, offsets, vals) = (*min, offsets.as_ref(), vals.as_ref());
                self.expand_base_slice_rows::<ROWS, CLOSING>(
                    limit,
                    chunk,
                    edge_rows,
                    |key| {
                        if key < min {
                            return 0..0;
                        }
                        let i = key.abs_diff(min);
                        if i >= (offsets.len() - 1) as u64 {
                            return 0..0;
                        }
                        let i = i as usize;
                        offsets[i] as usize..offsets[i + 1] as usize
                    },
                    |pos| vals[pos] as i64,
                )
            }
            (Sources::Direct { min, offsets, .. }, Targets::Narrow { min: tmin, deltas }) => {
                let (min, offsets, tbase, deltas) =
                    (*min, offsets.as_ref(), *tmin as u64, deltas.as_ref());
                self.expand_base_slice_rows::<ROWS, CLOSING>(
                    limit,
                    chunk,
                    edge_rows,
                    |key| {
                        if key < min {
                            return 0..0;
                        }
                        let i = key.abs_diff(min);
                        if i >= (offsets.len() - 1) as u64 {
                            return 0..0;
                        }
                        let i = i as usize;
                        offsets[i] as usize..offsets[i + 1] as usize
                    },
                    |pos| tbase.wrapping_add(u64::from(deltas[pos])) as i64,
                )
            }
            (Sources::Ranges(ranges), Targets::Wide(vals)) => {
                let vals = vals.as_ref();
                self.expand_base_slice_rows::<ROWS, CLOSING>(
                    limit,
                    chunk,
                    edge_rows,
                    |key| {
                        ranges
                            .get(&key)
                            .map_or(0..0, |&v| (v >> 32) as usize..(v as u32) as usize)
                    },
                    |pos| vals[pos] as i64,
                )
            }
            (Sources::Ranges(ranges), Targets::Narrow { min: tmin, deltas }) => {
                let (tbase, deltas) = (*tmin as u64, deltas.as_ref());
                self.expand_base_slice_rows::<ROWS, CLOSING>(
                    limit,
                    chunk,
                    edge_rows,
                    |key| {
                        ranges
                            .get(&key)
                            .map_or(0..0, |&v| (v >> 32) as usize..(v as u32) as usize)
                    },
                    |pos| tbase.wrapping_add(u64::from(deltas[pos])) as i64,
                )
            }
            (Sources::Bitmap(bitmaps), Targets::Wide(vals)) => {
                let vals = vals.as_ref();
                self.expand_base_slice_rows::<ROWS, CLOSING>(
                    limit,
                    chunk,
                    edge_rows,
                    |key| {
                        let Some(&(bits, first)) = bitmaps.get(&(key >> 6)) else {
                            return 0..0;
                        };
                        let bit = 1u64 << (key & 63);
                        let pos = first as usize + (bits & (bit - 1)).count_ones() as usize;
                        pos..pos + usize::from(bits & bit != 0)
                    },
                    |pos| vals[pos] as i64,
                )
            }
            (Sources::Bitmap(bitmaps), Targets::Narrow { min: tmin, deltas }) => {
                let (tbase, deltas) = (*tmin as u64, deltas.as_ref());
                self.expand_base_slice_rows::<ROWS, CLOSING>(
                    limit,
                    chunk,
                    edge_rows,
                    |key| {
                        let Some(&(bits, first)) = bitmaps.get(&(key >> 6)) else {
                            return 0..0;
                        };
                        let bit = 1u64 << (key & 63);
                        let pos = first as usize + (bits & (bit - 1)).count_ones() as usize;
                        pos..pos + usize::from(bits & bit != 0)
                    },
                    |pos| tbase.wrapping_add(u64::from(deltas[pos])) as i64,
                )
            }
            (Sources::Wide { .. }, _) => return None,
        };
        if let Some(target) = target {
            target.rows.resolve_chunk::<ROWS>(
                &mut chunk.rows,
                &mut chunk.neighbor_values,
                &mut chunk.edge_rows,
                &mut chunk.target_positions,
                start_len,
            );
        }
        Some(paused)
    }

    #[inline(always)]
    fn expand_base_slice_rows<const ROWS: bool, const CLOSING: bool>(
        &mut self,
        limit: usize,
        chunk: &mut ExpandedRows,
        edge_rows: &crate::csr_index::PackedU64,
        mut range_of: impl FnMut(i64) -> std::ops::Range<usize>,
        mut target_at: impl FnMut(usize) -> i64,
    ) -> bool {
        let mut row = self.row;
        let mut offset = self.position.forward;
        let mut work = 0usize;
        let keys = &self.keys;
        let bound = self.bound.as_ref();
        let excluded = self.excluded.as_slice();
        let exclude = !excluded.is_empty();
        'rows: while row < keys.len() {
            let i = row;
            let previous_work = work;
            if keys.is_valid(i) && bound.is_none_or(|b| b.is_valid(i)) {
                let key = keys.value(i);
                let wanted = if CLOSING {
                    bound.map(|b| b.value(i))
                } else {
                    None
                };
                let base = range_of(key);
                let start = base.start + offset.min(base.len());
                let step = (base.end - start).min(1024 - work);
                if (ROWS || exclude) && !CLOSING {
                    // Cache block headers across 128-value PackedU64 blocks when inspecting every edge.
                    for (pos, edge_row) in
                        (start..start + step).zip(edge_rows.iter(start..start + step))
                    {
                        work += 1;
                        offset += 1;
                        if exclude && is_edge_excluded(excluded, i, edge_row) {
                            continue;
                        }
                        let neighbor = target_at(pos);
                        chunk.rows.push(i as u32);
                        chunk.neighbor_values.push(neighbor);
                        if ROWS {
                            chunk.edge_rows.push(edge_row);
                        }
                        if chunk.rows.len() == limit {
                            break 'rows;
                        }
                    }
                } else {
                    for pos in start..start + step {
                        work += 1;
                        offset += 1;
                        let neighbor = target_at(pos);
                        if CLOSING && wanted.is_some_and(|w| w != neighbor) {
                            continue;
                        }
                        if ROWS || exclude {
                            // Unpack the edge row only after the closing target matches.
                            let edge_row = edge_rows.get(pos);
                            if exclude && is_edge_excluded(excluded, i, edge_row) {
                                continue;
                            }
                            chunk.rows.push(i as u32);
                            chunk.neighbor_values.push(neighbor);
                            if ROWS {
                                chunk.edge_rows.push(edge_row);
                            }
                        } else {
                            chunk.rows.push(i as u32);
                            chunk.neighbor_values.push(neighbor);
                        }
                        if chunk.rows.len() == limit {
                            break 'rows;
                        }
                    }
                }
                if work == 1024 {
                    break;
                }
            }
            if work == previous_work {
                work += 1;
            }
            row += 1;
            offset = 0;
            if work == 1024 {
                break;
            }
        }
        self.row = row;
        self.position.forward = offset;
        work == 1024
    }

    pub(super) async fn next_path_chunk(
        &mut self,
        walk: &TrailWalk,
        target: Option<&TargetLookup>,
        batch_size: usize,
    ) -> ExpandedRows {
        let mut chunk = ExpandedRows::default();
        let limit = batch_size.max(1);
        let mut ends = Vec::new();
        let mut source_work = 0_usize;
        while self.row < self.keys.len() {
            source_work += 1;
            if source_work.is_multiple_of(1024) {
                cooperative_yield().await;
            }
            let i = self.row;
            if self.keys.is_valid(i) && self.bound.as_ref().is_none_or(|b| b.is_valid(i)) {
                let key = self.keys.value(i);
                let required = self.bound.as_ref().map(|b| b.value(i));
                let (source, cursor) = self
                    .walk
                    .get_or_insert_with(|| (i, TrailCursor::new(walk, key)));
                if *source != i {
                    cursor.restart(walk, key);
                    *source = i;
                }
                loop {
                    // A group never exceeds the room left, so no end has to be carried over.
                    if !cursor
                        .next_group(walk, &[], required, limit - chunk.rows.len(), &mut ends)
                        .await
                    {
                        break;
                    }
                    for &neighbor in &ends {
                        if let Some(target) = target {
                            let Some(position) = target.rows.position(neighbor) else {
                                continue;
                            };
                            chunk.target_positions.push(position);
                        }
                        chunk.rows.push(i as u32);
                        chunk.neighbor_values.push(neighbor);
                    }
                    if chunk.rows.len() == limit {
                        return chunk;
                    }
                }
            }
            self.row += 1;
        }
        chunk
    }
}

/// Expanded rows of one input batch: input row index, both endpoints, the edge row
/// (single hops only), and the target row position when a lookup is fused in.
#[derive(Default)]
pub(super) struct ExpandedRows {
    pub(super) rows: Vec<u32>,
    pub(super) neighbor_values: Vec<i64>,
    pub(super) edge_rows: Vec<u64>,
    pub(super) target_positions: Vec<u64>,
}

impl ExpandedRows {
    /// Append one surviving edge match to this chunk; returns true when `limit` is reached.
    #[inline(always)]
    fn push_match<const ROWS: bool>(
        &mut self,
        row: u32,
        neighbor: i64,
        edge_row: u64,
        edge_mask: Option<&EdgeMask>,
        target: Option<&TargetLookup>,
        limit: usize,
    ) -> bool {
        if ROWS && edge_mask.is_some_and(|m| !m.contains(edge_row)) {
            return false;
        }
        if let Some(target) = target {
            let Some(target_row) = target.rows.position(neighbor) else {
                return false;
            };
            self.target_positions.push(target_row);
        }
        self.rows.push(row);
        self.neighbor_values.push(neighbor);
        if ROWS {
            self.edge_rows.push(edge_row);
        }
        self.rows.len() == limit
    }

    /// Keep the rows whose entry in `keep` is true.
    fn retain(&mut self, keep: &[bool]) {
        retain_by_mask(&mut self.rows, keep);
        retain_by_mask(&mut self.neighbor_values, keep);
        retain_by_mask(&mut self.edge_rows, keep);
        retain_by_mask(&mut self.target_positions, keep);
    }
}

/// Apply the moved target filter to `expanded`, then build the output batch.
#[allow(clippy::too_many_arguments)]
pub(super) async fn materialize(
    batch: &RecordBatch,
    expanded: ExpandedRows,
    (key_output, neighbor_output, row_output): (Option<usize>, bool, bool),
    target: Option<&TargetLookup>,
    scanned: Option<&TargetColumns>,
    edge: Option<&EdgeLookup>,
    (edge_state, edge_scan_after): (&EdgeScanState, u64),
    target_filter: Option<&CompiledFilter>,
    edge_filter: Option<&CompiledFilter>,
    schema: &SchemaRef,
    matched: Option<&mut [bool]>,
) -> datafusion::common::Result<RecordBatch> {
    let mut expanded = expanded;
    let mut reused_edge: Vec<(usize, ArrayRef)> = Vec::new();
    if let (Some(edge), Some(filter)) = (edge, edge_filter) {
        // Fold a single primitive output into the filter take. Wider projections
        // can read many pages for rows that the filter will discard.
        let mut fetch = filter.columns.clone();
        if let &[c] = edge.columns.as_slice() {
            let field = edge.rows.schema().field(c);
            if !edge.rows.in_memory() && field.data_type().primitive_width().is_some() {
                if let Err(index) = fetch.binary_search(&c) {
                    fetch.insert(index, c);
                }
            }
        }
        let columns = edge
            .rows
            .take(&expanded.edge_rows, &fetch)
            .await
            .map_err(|e| datafusion::common::DataFusionError::External(Box::new(e)))?;
        let inputs = fetch
            .iter()
            .zip(&columns)
            .filter(|(c, _)| filter.columns.contains(c))
            .map(|(_, array)| array.clone())
            .collect();
        let keep = filter.keep(inputs)?;
        let mask = arrow::array::BooleanArray::from(keep.clone());
        for (array, column) in columns.into_iter().zip(fetch) {
            if edge.columns.contains(&column) {
                reused_edge.push((column, filter_array(array.as_ref(), &mask)?));
            }
        }
        expanded.retain(&keep);
    }
    let reused = match (target, target_filter) {
        (Some(target), Some(filter)) => {
            filter_targets(target, scanned, filter, &mut expanded, &mut reused_edge).await?
        }
        _ => vec![],
    };
    // In an outer hop, a row counts as matched only once a neighbour passes the filters.
    if let Some(matched) = matched {
        for &row in &expanded.rows {
            matched[row as usize] = true;
        }
    }
    let ExpandedRows {
        rows,
        neighbor_values,
        edge_rows,
        target_positions,
    } = expanded;
    let rows = UInt32Array::from(rows);
    let mut columns: Vec<ArrayRef> = batch
        .columns()
        .iter()
        .map(|c| take(c.as_ref(), &rows, None))
        .collect::<std::result::Result<_, _>>()?;
    let neighbor_values = Int64Array::from(neighbor_values);
    if let Some(index) = key_output {
        columns.push(cast(
            &columns[index],
            schema.field(columns.len()).data_type(),
        )?);
    }
    if neighbor_output {
        columns.push(cast(
            &neighbor_values,
            schema.field(columns.len()).data_type(),
        )?);
    }
    let row_position = columns.len();
    if let Some(target) = target {
        let id_index = target.rows.id_index;
        let fetch: Vec<usize> = target
            .columns
            .iter()
            .copied()
            .filter(|&c| c != id_index && !reused.iter().any(|(column, _)| *column == c))
            .collect();
        let fetched = take_target(target, scanned, &target_positions, &fetch).await?;
        // The target id equals the neighbour value, so it is never fetched.
        let cast_id = |dt: &DataType| cast(&neighbor_values, dt);
        columns.extend(assemble_fetched_columns(
            "target lookup",
            &target.variable,
            &target.columns,
            &target.fields,
            Some((id_index, &cast_id)),
            &reused,
            fetched,
        )?);
    }
    if let Some(edge) = edge {
        // Counted here, after the filters, so only edges that are fetched count.
        let read = edge_state.read_once(edge, edge_rows.len() as u64, edge_scan_after);
        match read.await {
            Ok(Some(scanned)) => {
                let fetched = scanned
                    .take(&edge_rows)
                    .map_err(|e| datafusion::common::DataFusionError::External(Box::new(e)))?;
                columns.extend(fetched);
            }
            Ok(None) => {
                let fetch: Vec<usize> = edge
                    .columns
                    .iter()
                    .copied()
                    .filter(|&c| !reused_edge.iter().any(|(column, _)| *column == c))
                    .collect();
                let fetched = if fetch.is_empty() {
                    Vec::new()
                } else {
                    edge.rows
                        .take(&edge_rows, &fetch)
                        .await
                        .map_err(|e| datafusion::common::DataFusionError::External(Box::new(e)))?
                };
                columns.extend(assemble_fetched_columns(
                    "edge lookup",
                    &edge.variable,
                    &edge.columns,
                    &edge.fields,
                    None,
                    &reused_edge,
                    fetched,
                )?);
            }
            Err(e) => return Err(datafusion::common::DataFusionError::External(Box::new(e))),
        }
    }
    if row_output {
        columns.insert(row_position, Arc::new(UInt64Array::from(edge_rows)));
    }
    Ok(RecordBatch::try_new(schema.clone(), columns)?)
}

type IdArrayBuilder<'a> = &'a dyn Fn(&DataType) -> arrow::error::Result<ArrayRef>;

/// Assemble output or filter arrays from synthesized id columns, already-fetched reused
/// columns, and freshly fetched column arrays, returning an internal error on count mismatch.
pub(super) fn assemble_fetched_columns<F: Borrow<Field>>(
    operation: &str,
    variable: &str,
    columns: &[usize],
    fields: &[F],
    id_column: Option<(usize, IdArrayBuilder<'_>)>,
    reused: &[(usize, ArrayRef)],
    fetched: Vec<ArrayRef>,
) -> datafusion::common::Result<Vec<ArrayRef>> {
    if columns.len() != fields.len() {
        return Err(datafusion::common::DataFusionError::Internal(format!(
            "CsrExpand {operation} for '{variable}' column/field count mismatch: {} columns vs {} fields",
            columns.len(),
            fields.len(),
        )));
    }
    let fetched_count = fetched.len();
    let mut fetched = fetched.into_iter();
    let mut out = Vec::with_capacity(columns.len());
    let mut consumed = 0usize;
    for (&c, field) in columns.iter().zip(fields) {
        let field = field.borrow();
        out.push(
            if let Some((_, make_id)) = id_column.filter(|(id_index, _)| *id_index == c) {
                make_id(field.data_type())?
            } else if let Some((_, array)) = reused.iter().find(|(col, _)| *col == c) {
                array.clone()
            } else {
                consumed += 1;
                fetched.next().ok_or_else(|| {
                    datafusion::common::DataFusionError::Internal(format!(
                        "CsrExpand {operation} for '{variable}' missing fetched array for column '{}' (index {c}): got {fetched_count}",
                        field.name(),
                    ))
                })?
            },
        );
    }
    if fetched.next().is_some() {
        return Err(datafusion::common::DataFusionError::Internal(format!(
            "CsrExpand {operation} for '{variable}' received unexpected extra fetched arrays: expected {consumed}, got {fetched_count}",
        )));
    }
    Ok(out)
}

/// Keep the rows of `expanded` whose target passes the moved target filter. Takes only
/// the filter's columns; returns those the target also outputs, for the rows kept.
/// Null counts as false, as in a WHERE clause.
async fn filter_targets(
    target: &TargetLookup,
    scanned: Option<&TargetColumns>,
    filter: &CompiledFilter,
    expanded: &mut ExpandedRows,
    reused_edge: &mut [(usize, ArrayRef)],
) -> datafusion::common::Result<Vec<(usize, ArrayRef)>> {
    let fetch: Vec<_> = filter
        .columns
        .iter()
        .copied()
        .filter(|&c| c != target.rows.id_index)
        .collect();
    let taken = take_target(target, scanned, &expanded.target_positions, &fetch).await?;
    let cast_id = |dt: &DataType| cast(&Int64Array::from(expanded.neighbor_values.clone()), dt);
    let arrays = assemble_fetched_columns(
        "target filter",
        &target.variable,
        &filter.columns,
        filter.schema.fields(),
        Some((target.rows.id_index, &cast_id)),
        &[],
        taken,
    )?;
    let candidates = RecordBatch::try_new(filter.schema.clone(), arrays)?;
    let mask = filter
        .predicate
        .evaluate(&candidates)?
        .into_array(candidates.num_rows())?;
    let mask = mask.as_boolean();
    let keep: Vec<bool> = (0..mask.len())
        .map(|i| mask.is_valid(i) && mask.value(i))
        .collect();
    let mut reused = Vec::new();
    for (i, &column) in filter.columns.iter().enumerate() {
        if column != target.rows.id_index && target.columns.contains(&column) {
            reused.push((column, filter_array(candidates.column(i), mask)?));
        }
    }
    for (_, array) in reused_edge {
        *array = filter_array(array.as_ref(), mask)?;
    }
    expanded.retain(&keep);
    Ok(reused)
}

/// Keep the elements of `values` whose position in `keep` is true.
fn retain_by_mask<T>(values: &mut Vec<T>, keep: &[bool]) {
    let mut keep = keep.iter();
    values.retain(|_| *keep.next().expect("one mask entry per value"));
}

/// True when any valid entry in `excluded` for input `row` equals `edge_row`.
/// Null entries (e.g. from an unmatched OPTIONAL MATCH hop) never exclude live edges.
#[inline(always)]
fn is_edge_excluded(excluded: &[UInt64Array], row: usize, edge_row: u64) -> bool {
    excluded
        .iter()
        .any(|col| col.is_valid(row) && col.value(row) == edge_row)
}

impl DisplayAs for CsrExpandExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "CsrExpandExec: key={}, edges={}",
            self.key_column,
            self.adjacency.num_edges()
        )?;
        if self.adjacency.is_undirected() {
            write!(f, ", undirected")?;
        }
        if let Some(target) = &self.target {
            write!(f, ", take={}{}", target.variable, target.describe_columns())?;
        }
        if let Some(edge) = &self.edge {
            write!(f, ", edge={}{}", edge.variable, edge.describe_columns())?;
        }
        if let Some(filter) = &self.target_filter {
            write!(f, ", filter={}", filter.predicate)?;
        }
        if let Some(filter) = &self.edge_filter {
            write!(f, ", edge_filter={}", filter.predicate)?;
        }
        if let Some(column) = &self.closing_column {
            write!(f, ", match={}", column)?;
        }
        if !self.exclude_edge_columns.is_empty() {
            write!(f, ", exclude=[{}]", self.exclude_edge_columns.join(", "))?;
        }
        if !self.exclude_endpoints.is_empty() {
            let eps: Vec<String> = self
                .exclude_endpoints
                .iter()
                .map(ToString::to_string)
                .collect();
            write!(f, ", exclude_endpoints=[{}]", eps.join(", "))?;
        }
        if let Some(walk) = &self.traversal {
            let (min_hops, max_hops) = walk.hop_bounds();
            write!(f, ", iterative hops={}..{}", min_hops, max_hops)?;
        }
        if self.degrees {
            let names: Vec<_> = self.schema.fields().iter().rev().take(2).collect();
            write!(f, ", degrees=[{}, {}]", names[1].name(), names[0].name())?;
        }
        if self.outer {
            write!(f, ", outer")?;
        }
        if let Some(fetch) = self.fetch {
            write!(f, ", fetch={fetch}")?;
        }
        Ok(())
    }
}

impl ExecutionPlan for CsrExpandExec {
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
        "CsrExpandExec"
    }

    fn metrics(&self) -> Option<datafusion::physical_plan::metrics::MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    /// Estimated output rows: input rows times the mean degree. Column statistics
    /// are unknown. Feeds DataFusion's join sizing above the expansion.
    fn child_stats_requests(
        &self,
        partition: Option<usize>,
    ) -> Vec<datafusion::physical_plan::ChildStats> {
        vec![datafusion::physical_plan::ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<datafusion::common::Statistics>],
        _args: &datafusion::physical_plan::StatisticsArgs,
    ) -> datafusion::common::Result<Arc<datafusion::common::Statistics>> {
        use datafusion::common::stats::Precision;
        let input = &input_stats[0];
        let mut stats = datafusion::common::Statistics::new_unknown(&self.schema);
        if self.traversal.is_some() {
            return Ok(Arc::new(stats));
        }
        // At most one row per input row when counting.
        let degree = if self.degrees {
            1.0
        } else {
            self.adjacency.mean_degree()
        };
        stats.num_rows = match input.num_rows {
            Precision::Exact(n) | Precision::Inexact(n) => {
                Precision::Inexact((n as f64 * degree).ceil() as usize)
            }
            Precision::Absent => Precision::Absent,
        };
        Ok(Arc::new(stats))
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let [input]: [Arc<dyn ExecutionPlan>; 1] =
            children.try_into().map_err(|children: Vec<_>| {
                datafusion::common::DataFusionError::Internal(format!(
                    "CsrExpandExec expected exactly 1 child, got {}",
                    children.len()
                ))
            })?;
        Ok(Arc::new(
            Self::new(
                input,
                self.key_column.clone(),
                self.output_endpoints,
                self.adjacency.clone(),
                self.target.clone(),
                self.edge.clone(),
                self.target_filter.clone(),
                self.edge_filter.clone(),
                self.closing_column.clone(),
                self.traversal.clone(),
                self.degrees,
                self.outer,
                self.schema.clone(),
            )
            .with_exclude_edge_columns(self.exclude_edge_columns.clone())
            .with_exclude_endpoints(self.exclude_endpoints.clone(), self.direction.clone())
            .limited(self.fetch),
        ))
    }

    fn fetch(&self) -> Option<usize> {
        self.fetch
    }

    /// Stop after `limit` rows per partition. A count's degree batch has one row per
    /// input row, so a limit can't stop it early; DataFusion keeps its own limit there.
    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        if self.degrees {
            return None;
        }
        let plan = Self::new(
            self.input.clone(),
            self.key_column.clone(),
            self.output_endpoints,
            self.adjacency.clone(),
            self.target.clone(),
            self.edge.clone(),
            self.target_filter.clone(),
            self.edge_filter.clone(),
            self.closing_column.clone(),
            self.traversal.clone(),
            self.degrees,
            self.outer,
            self.schema.clone(),
        )
        .with_exclude_edge_columns(self.exclude_edge_columns.clone())
        .with_exclude_endpoints(self.exclude_endpoints.clone(), self.direction.clone());
        Some(Arc::new(plan.limited(limit)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        let (input, input_time) =
            crate::exec_metrics::time_input(self.input.execute(partition, context.clone())?);
        // Resolve by name at execution time, so later column pruning cannot shift it.
        let key_index = input.schema().index_of(&self.key_column)?;
        let closing_index = self
            .closing_column
            .as_deref()
            .map(|c| input.schema().index_of(c))
            .transpose()?;
        let exclude_indices: Vec<usize> = self
            .exclude_edge_columns
            .iter()
            .map(|c| input.schema().index_of(c))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let exclude_endpoint_indices: Vec<(usize, usize, bool)> = self
            .exclude_endpoints
            .iter()
            .map(|ep| {
                Ok((
                    input.schema().index_of(&ep.src_column)?,
                    input.schema().index_of(&ep.dst_column)?,
                    ep.undirected,
                ))
            })
            .collect::<datafusion::common::Result<Vec<_>>>()?;
        let direction = self.direction.clone();
        let adjacency = self.adjacency.clone();
        let target = self.target.clone().map(Arc::new);
        let edge = self.edge.clone().map(Arc::new);
        let target_filter = self.target_filter.clone().map(Arc::new);
        let edge_filter = self.edge_filter.clone().map(Arc::new);
        let edge_state = self.edge_state.clone();
        // In memory, each partition gathers its chunk's filter columns from loaded arrays,
        // in parallel; the shared mask only beats scattered Lance reads.
        let mask_after = match &self.edge {
            Some(edge) if edge.rows.in_memory() => u64::MAX,
            _ => (self.adjacency.num_edges() / EDGE_MASK_FRACTION).max(1),
        };
        let target_state = self.target_state.clone();
        // Every non-id column the target fetches: its output and its filter's columns.
        let scan_columns: Arc<Vec<usize>> = Arc::new(
            self.target
                .as_ref()
                .map(|t| {
                    let filter = self.target_filter.iter().flat_map(|f| &f.columns);
                    let mut columns: Vec<usize> = t
                        .columns
                        .iter()
                        .chain(filter)
                        .copied()
                        .filter(|&c| c != t.rows.id_index)
                        .collect();
                    columns.sort_unstable();
                    columns.dedup();
                    columns
                })
                .unwrap_or_default(),
        );
        let batch_size = context.session_config().batch_size();
        let scan_after = self
            .target
            .as_ref()
            .map_or(1, |t| read_once_after(&t.rows, batch_size));
        let edge_columns_state = self.edge_columns_state.clone();
        // A hop reads its named relationship's output columns whole once it fetches more
        // than two chunks of them. Lance stores a narrow column in compressed chunks and
        // decodes a whole chunk to return one value, so a chunk of scattered rows costs
        // 0.3 to 0.6 of reading the column (measured on tables of 180K to 20M edges).
        // shortcut: no table-size term; on a 2M-edge table of random rows a read cost about three takes, so a hop just over two chunks there gains nothing. Add one if such hops matter.
        let edge_scan_after = 2 * batch_size as u64 + 1;
        // With nothing to drop edges after expansion, an input batch's degrees say how
        // many it fetches, so a large hop reads the columns before its first take.
        let edges_known = self.edge.as_ref().is_some_and(|e| !e.columns.is_empty())
            && self.target_filter.is_none()
            && self.edge_filter.is_none()
            && self.closing_column.is_none()
            && self.exclude_edge_columns.is_empty()
            && self.exclude_endpoints.is_empty()
            && self.traversal.is_none()
            && !self.degrees;
        let schema = self.schema.clone();
        let out_schema = schema.clone();
        let traversal = self.traversal.clone();
        let degrees = self.degrees;
        let [key_output, neighbor_output, row_output] = self.output_endpoints;
        let outer = self.outer;
        // Under a pushed-down limit, a chunk asks for no more rows than are still owed, so
        // a `LIMIT 10` fetches target columns for 10 rows, not a batch. Not when a filter
        // drops rows after expansion: chunks that small would each pay a fetch for a few
        // rows, so those chunks keep the batch size and the limit only stops the stream.
        let size_to_limit = self.target_filter.is_none() && self.edge_filter.is_none();
        let cut = |batch: RecordBatch, remaining: &mut Option<usize>| match remaining {
            Some(rows) => {
                let batch = batch.slice(0, batch.num_rows().min(*rows));
                *rows -= batch.num_rows();
                batch
            }
            None => batch,
        };
        // Keep one input and one materialization in flight per partition. A hub's
        // remaining neighbours stay in the immutable adjacency until the next poll.
        let state = (input, None, self.fetch);
        let stream =
            futures::stream::try_unfold(state, move |(mut input, mut pending, mut remaining)| {
                let (adjacency, target, edge, target_filter, schema) = (
                    adjacency.clone(),
                    target.clone(),
                    edge.clone(),
                    target_filter.clone(),
                    schema.clone(),
                );
                let (edge_filter, edge_state) = (edge_filter.clone(), edge_state.clone());
                let (target_state, scan_columns) = (target_state.clone(), scan_columns.clone());
                let edge_columns_state = edge_columns_state.clone();
                let traversal = traversal.clone();
                let exclude_indices = exclude_indices.clone();
                let exclude_endpoint_indices = exclude_endpoint_indices.clone();
                let direction = direction.clone();
                async move {
                    loop {
                        if remaining == Some(0) {
                            return Ok(None);
                        }
                        let chunk_rows = match remaining {
                            Some(rows) if size_to_limit => rows.min(batch_size),
                            _ => batch_size,
                        };
                        if pending.is_none() {
                            let Some(batch) = input.next().await else {
                                return Ok(None);
                            };
                            let mut expansion =
                                BatchExpansion::try_new(batch?, key_index, closing_index)?
                                    .with_excluded(&exclude_indices)?
                                    .with_excluded_endpoints(
                                        &exclude_endpoint_indices,
                                        direction.clone(),
                                    )?;
                            expansion.edge_rows = edge.is_some() || row_output;
                            let rows = expansion.keys.len();
                            expansion.degrees = degrees.then(|| (vec![0; rows], vec![0; rows]));
                            expansion.matched = (outer && !degrees).then(|| vec![false; rows]);
                            let undecided = edges_known && edge_columns_state.0.get().is_none();
                            if let Some(edge) = edge.as_deref().filter(|_| undecided) {
                                let keys = expansion.keys.iter().flatten();
                                let expected: u64 =
                                    keys.map(|key| adjacency.degree_bound(key) as u64).sum();
                                Box::pin(edge_columns_state.read_once(
                                    edge,
                                    0,
                                    edge_scan_after.saturating_sub(expected),
                                ))
                                .await
                                .map_err(|e| {
                                    datafusion::common::DataFusionError::External(Box::new(e))
                                })?;
                            }
                            pending = Some(expansion);
                        }
                        let expansion = pending.as_mut().expect("input batch just set");
                        // Once built, the mask filters edges during expansion instead.
                        let mask = edge_filter.as_ref().and(edge_state.0.get().cloned());
                        let mut filter = if mask.is_some() {
                            None
                        } else {
                            edge_filter.as_deref()
                        };
                        expansion.edge_mask = mask;
                        let chunk = match &traversal {
                            Some(walk) => {
                                expansion
                                    .next_path_chunk(walk, target.as_deref(), chunk_rows)
                                    .await
                            }
                            None => {
                                expansion
                                    .next_chunk(&adjacency, target.as_deref(), chunk_rows)
                                    .await
                            }
                        };
                        if chunk.rows.is_empty() {
                            let done = pending.take().expect("input batch just set");
                            if let Some(batch) = done.unmatched_batch(&schema)? {
                                let batch = cut(batch, &mut remaining);
                                return Ok(Some((batch, (input, None, remaining))));
                            }
                            if let Some(batch) = done.degree_batch(&schema, outer)? {
                                return Ok(Some((batch, (input, None, remaining))));
                            }
                            continue;
                        }
                        let mut chunk = chunk;
                        if let (Some(edge), Some(compiled)) = (&edge, filter) {
                            // Synchronous fast-path check; cold boxed async init keeps the
                            // per-chunk `try_unfold` future small.
                            let expanded = chunk.rows.len() as u64;
                            if edge_state.0.should_build(expanded, mask_after) {
                                Box::pin(edge_state.0.get_or_try_init(|| async {
                                    let mask = edge.rows.mask(compiled).await.map_err(|e| {
                                        datafusion::common::DataFusionError::External(Box::new(e))
                                    })?;
                                    Ok::<_, datafusion::common::DataFusionError>(Arc::new(mask))
                                }))
                                .await?;
                            }
                            if let Some(mask) = edge_state.0.get() {
                                let keep: Vec<bool> =
                                    chunk.edge_rows.iter().map(|&r| mask.contains(r)).collect();
                                chunk.retain(&keep);
                                filter = None;
                            }
                        }
                        if let Some(target) = target.as_deref().filter(|_| !scan_columns.is_empty())
                        {
                            let fetched = chunk.target_positions.len() as u64;
                            if target_state.0.should_build(fetched, scan_after) {
                                Box::pin(target_state.0.get_or_try_init(|| async {
                                    let cols =
                                        target.rows.scan_columns(&scan_columns).await.map_err(
                                            |e| {
                                                datafusion::common::DataFusionError::External(
                                                    Box::new(e),
                                                )
                                            },
                                        )?;
                                    Ok::<_, datafusion::common::DataFusionError>(cols.map(Arc::new))
                                }))
                                .await?;
                            }
                        }
                        let scanned = target_state.0.get().cloned().flatten();
                        if let Some((counts, loops)) = expansion.degrees.as_mut() {
                            if let (Some(target), Some(compiled)) =
                                (target.as_deref(), target_filter.as_deref())
                            {
                                filter_targets(
                                    target,
                                    scanned.as_deref(),
                                    compiled,
                                    &mut chunk,
                                    &mut [],
                                )
                                .await?;
                            }
                            for (&row, &neighbor) in chunk.rows.iter().zip(&chunk.neighbor_values) {
                                let key = expansion.keys.value(row as usize);
                                counts[row as usize] += 1;
                                loops[row as usize] += i64::from(key == neighbor);
                            }
                            continue;
                        }
                        let batch = materialize(
                            &expansion.batch,
                            chunk,
                            (key_output.then_some(key_index), neighbor_output, row_output),
                            target.as_deref(),
                            scanned.as_deref(),
                            edge.as_deref(),
                            (&edge_columns_state, edge_scan_after),
                            target_filter.as_deref(),
                            filter,
                            &schema,
                            expansion.matched.as_deref_mut(),
                        )
                        .await?;
                        if batch.num_rows() == 0 {
                            continue;
                        }
                        let batch = cut(batch, &mut remaining);
                        return Ok(Some((batch, (input, pending, remaining))));
                    }
                }
            });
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::csr_expand::{Adjacency, NodeRows};

    #[tokio::test]
    async fn fill_chunk_base_with_rows_preserves_parallel_edge_rows() {
        // Edges: row 0: 1->2, row 1: 1->99 (missing target), row 2: 1->2 (parallel), row 3: 1->3.
        let edge_schema = Arc::new(Schema::new(vec![
            Field::new("src", DataType::Int64, false),
            Field::new("dst", DataType::Int64, false),
        ]));
        let edge_batch = RecordBatch::try_new(
            edge_schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 1, 1, 1])),
                Arc::new(Int64Array::from(vec![2, 99, 2, 3])),
            ],
        )
        .unwrap();
        let adjacency = Adjacency::build_with_address_column(
            futures::stream::iter([Ok::<_, arrow::error::ArrowError>(edge_batch)]),
            "src",
            "dst",
            None,
        )
        .await
        .unwrap();
        let base = adjacency.base.as_ref();

        // Target table contains nodes 1, 2, 3 (node 99 is missing and must be compacted out).
        let node_schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let node_batch =
            RecordBatch::try_new(node_schema, vec![Arc::new(Int64Array::from(vec![1, 2, 3]))])
                .unwrap();
        let target = TargetLookup {
            variable: "b".to_string(),
            rows: Arc::new(NodeRows::from_batch(node_batch, "id").unwrap().unwrap()),
            fields: vec![],
            columns: vec![],
        };

        // 1. Non-closing (ROWS = true, CLOSING = false): PackedIter path + resolve_chunk::<true>.
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("a__id", DataType::Int64, false),
            Field::new("bound__id", DataType::Int64, false),
        ]));
        let input_batch = RecordBatch::try_new(
            input_schema,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![2])),
            ],
        )
        .unwrap();
        let mut expansion = BatchExpansion::try_new(input_batch.clone(), 0, None).unwrap();
        expansion.edge_rows = true;
        let mut chunk = ExpandedRows::default();
        let paused = expansion
            .fill_chunk_base_rows::<true, false>(base, Some(&target), 1024, &mut chunk)
            .expect("base fast path must run");
        assert!(!paused);
        assert_eq!(chunk.rows, vec![0, 0, 0]);
        assert_eq!(chunk.neighbor_values, vec![2, 2, 3]);
        assert_eq!(chunk.edge_rows, vec![0, 2, 3]);
        assert_eq!(chunk.target_positions, vec![1, 1, 2]);

        // 2. Closing (ROWS = true, CLOSING = true): get(pos) only on matching target.
        let mut closing = BatchExpansion::try_new(input_batch, 0, Some(1)).unwrap();
        closing.edge_rows = true;
        let mut closing_chunk = ExpandedRows::default();
        let paused = closing
            .fill_chunk_base_rows::<true, true>(base, Some(&target), 1024, &mut closing_chunk)
            .expect("base fast path must run for closing hop");
        assert!(!paused);
        assert_eq!(closing_chunk.rows, vec![0, 0]);
        assert_eq!(closing_chunk.neighbor_values, vec![2, 2]);
        assert_eq!(closing_chunk.edge_rows, vec![0, 2]);
        assert_eq!(closing_chunk.target_positions, vec![1, 1]);
    }

    #[tokio::test]
    async fn push_csr_target_filters_pushes_occurrence_inequality_and_guards() {
        use crate::path_value::EDGE_OCCURRENCE_PREFIX;
        use datafusion::logical_expr::{col, Expr, LogicalPlanBuilder, Operator};
        use datafusion::optimizer::OptimizerContext;

        let occ0 = format!("{EDGE_OCCURRENCE_PREFIX}0");
        let occ1 = format!("{EDGE_OCCURRENCE_PREFIX}1");

        let edge_schema = Arc::new(Schema::new(vec![
            Field::new("src", DataType::Int64, false),
            Field::new("dst", DataType::Int64, false),
        ]));
        let edge_batch = RecordBatch::try_new(
            edge_schema,
            vec![
                Arc::new(Int64Array::from(vec![1])),
                Arc::new(Int64Array::from(vec![2])),
            ],
        )
        .unwrap();
        let adjacency = Neighbors::directed(Arc::new(
            Adjacency::build_with_address_column(
                futures::stream::iter([Ok::<_, arrow::error::ArrowError>(edge_batch)]),
                "src",
                "dst",
                None,
            )
            .await
            .unwrap(),
        ));

        let input_schema = Arc::new(Schema::new(vec![
            Field::new("a__id", DataType::Int64, false),
            Field::new(&occ0, DataType::UInt64, false),
            Field::new("other_col", DataType::UInt64, false),
        ]));
        let input = LogicalPlanBuilder::from(LogicalPlan::EmptyRelation(
            datafusion::logical_expr::EmptyRelation {
                produce_one_row: false,
                schema: Arc::new(DFSchema::try_from(input_schema).unwrap()),
            },
        ))
        .build()
        .unwrap();
        let csr = CsrExpandNode::with_endpoints(
            input,
            "a__id".to_string(),
            [
                None,
                Some(Field::new("b__id", DataType::Int64, false)),
                Some(Field::new(&occ1, DataType::UInt64, false)),
            ],
            adjacency,
            None,
            None,
        )
        .unwrap();
        let csr_plan = LogicalPlan::Extension(Extension {
            node: Arc::new(csr.clone()),
        });
        let ctx = OptimizerContext::new();

        // 1. NOT (occ1 = occ0) -> pushed, Filter removed.
        let plan = LogicalPlanBuilder::from(csr_plan.clone())
            .filter(Expr::Not(Box::new(col(&occ1).eq(col(&occ0)))))
            .unwrap()
            .build()
            .unwrap();
        let rewritten = PushCsrTargetFilters.rewrite(plan, &ctx).unwrap().data;
        let LogicalPlan::Extension(ext) = rewritten else {
            panic!("expected Filter to be removed, got {rewritten:?}");
        };
        let node = ext.node.as_any().downcast_ref::<CsrExpandNode>().unwrap();
        assert_eq!(node.exclude_edge_columns, vec![occ0.clone()]);

        // 2. occ0 != occ1 (reversed operands) -> pushed, Filter removed.
        let neq = Expr::BinaryExpr(datafusion::logical_expr::BinaryExpr::new(
            Box::new(col(&occ0)),
            Operator::NotEq,
            Box::new(col(&occ1)),
        ));
        let plan = LogicalPlanBuilder::from(csr_plan.clone())
            .filter(neq)
            .unwrap()
            .build()
            .unwrap();
        let rewritten = PushCsrTargetFilters.rewrite(plan, &ctx).unwrap().data;
        let LogicalPlan::Extension(ext) = rewritten else {
            panic!("expected Filter to be removed, got {rewritten:?}");
        };
        let node = ext.node.as_any().downcast_ref::<CsrExpandNode>().unwrap();
        assert_eq!(node.exclude_edge_columns, vec![occ0.clone()]);

        // 3. outer = true -> NOT pushed.
        let outer = csr.clone().into_outer().unwrap();
        let plan = LogicalPlanBuilder::from(LogicalPlan::Extension(Extension {
            node: Arc::new(outer),
        }))
        .filter(Expr::Not(Box::new(col(&occ1).eq(col(&occ0)))))
        .unwrap()
        .build()
        .unwrap();
        let rewritten = PushCsrTargetFilters.rewrite(plan, &ctx).unwrap().data;
        assert!(matches!(rewritten, LogicalPlan::Filter(_)));

        // 4. Non-occurrence column -> NOT pushed.
        let plan = LogicalPlanBuilder::from(csr_plan)
            .filter(Expr::Not(Box::new(col(&occ1).eq(col("other_col")))))
            .unwrap()
            .build()
            .unwrap();
        let rewritten = PushCsrTargetFilters.rewrite(plan, &ctx).unwrap().data;
        assert!(matches!(rewritten, LogicalPlan::Filter(_)));
    }

    #[tokio::test]
    async fn exclude_edge_columns_filters_non_closing_closing_hub_index_and_nulls() {
        // Edges: 2 parallel 1->999 (rows 0, 1) plus 260 1->(1000+k) to exceed INDEX_CLOSING_FROM.
        let n = 262;
        let srcs: Vec<i64> = vec![1; n];
        let mut dsts = vec![999i64, 999];
        dsts.extend((0..(n - 2)).map(|k| 1000 + k as i64));
        let edge_schema = Arc::new(Schema::new(vec![
            Field::new("src", DataType::Int64, false),
            Field::new("dst", DataType::Int64, false),
        ]));
        let edge_batch = RecordBatch::try_new(
            edge_schema,
            vec![
                Arc::new(Int64Array::from(srcs)),
                Arc::new(Int64Array::from(dsts)),
            ],
        )
        .unwrap();
        let (fwd, rev) = Adjacency::build_pair_with_address_column(
            futures::stream::iter([Ok::<_, arrow::error::ArrowError>(edge_batch)]),
            "src",
            "dst",
            None,
        )
        .await
        .unwrap();
        let adj = Neighbors::directed(Arc::new(fwd)).with_back(Some(Arc::new(rev)));
        let base = adj.directed_base().unwrap();

        let input_schema = Arc::new(Schema::new(vec![
            Field::new("a__id", DataType::Int64, false),
            Field::new("bound__id", DataType::Int64, false),
            Field::new("occ0", DataType::UInt64, true),
        ]));
        // Row 0 excludes edge 0; row 1 has NULL occ0 (must exclude nothing).
        let input_batch = RecordBatch::try_new(
            input_schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 1])),
                Arc::new(Int64Array::from(vec![999, 999])),
                Arc::new(UInt64Array::from(vec![Some(0), None])),
            ],
        )
        .unwrap();

        // 1. Non-closing base fast path (ROWS = false, exclude = true).
        let mut exp = BatchExpansion::try_new(input_batch.clone(), 0, None)
            .unwrap()
            .with_excluded(&[2])
            .unwrap();
        let mut chunk = ExpandedRows::default();
        exp.fill_chunk_base_rows::<false, false>(base, None, 1024, &mut chunk)
            .expect("base fast path must run");
        assert!(chunk.edge_rows.is_empty());
        assert_eq!(chunk.rows.iter().filter(|&&r| r == 0).count(), n - 1);
        assert_eq!(chunk.rows.iter().filter(|&&r| r == 1).count(), n);

        // 2. Closing base fast path (ROWS = false, CLOSING = true, exclude = true).
        let mut closing = BatchExpansion::try_new(input_batch.clone(), 0, Some(1))
            .unwrap()
            .with_excluded(&[2])
            .unwrap();
        let mut closing_chunk = ExpandedRows::default();
        closing
            .fill_chunk_base_rows::<false, true>(base, None, 1024, &mut closing_chunk)
            .expect("base fast path must run for closing hop");
        assert!(closing_chunk.edge_rows.is_empty());
        assert_eq!(closing_chunk.rows, vec![0, 1, 1]);
        assert_eq!(closing_chunk.neighbor_values, vec![999, 999, 999]);

        // 3. HubIndex / back.is_some() path with row_output = false (ROWS = false, exclude = true).
        let hub_batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("a__id", DataType::Int64, false),
                Field::new("bound__id", DataType::Int64, false),
                Field::new("occ0", DataType::UInt64, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![1, 1, 1])),
                Arc::new(Int64Array::from(vec![999, 999, 999])),
                Arc::new(UInt64Array::from(vec![Some(0), Some(1), None])),
            ],
        )
        .unwrap();
        let mut hub_exp = BatchExpansion::try_new(hub_batch, 0, Some(1))
            .unwrap()
            .with_excluded(&[2])
            .unwrap();
        let mut hub_chunk = ExpandedRows::default();
        hub_exp.fill_chunk::<false, true>(&adj, None, 1024, &mut hub_chunk);
        assert!(hub_chunk.edge_rows.is_empty());
        // Row 0 excludes edge 0 (keeps edge 1); row 1 excludes edge 1 (keeps edge 0); row 2 NULL (keeps both).
        assert_eq!(hub_chunk.rows, vec![0, 1, 2, 2]);
        assert_eq!(hub_chunk.neighbor_values, vec![999, 999, 999, 999]);
    }

    #[tokio::test]
    async fn exclude_endpoints_survives_chunk_pausing_and_multi_skips() {
        // Node 1 has 3 parallel edges to 2 and 1 edge to 3.
        let edge_schema = Arc::new(Schema::new(vec![
            Field::new("src", DataType::Int64, false),
            Field::new("dst", DataType::Int64, false),
        ]));
        let edge_batch = RecordBatch::try_new(
            edge_schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 1, 1, 1])),
                Arc::new(Int64Array::from(vec![2, 2, 2, 3])),
            ],
        )
        .unwrap();
        let adjacency = Adjacency::build_with_address_column(
            futures::stream::iter([Ok::<_, arrow::error::ArrowError>(edge_batch)]),
            "src",
            "dst",
            None,
        )
        .await
        .unwrap();
        let base = adjacency.base.as_ref();

        // Row 0: excludes two prior hops (1->2) and (1->2) -> must skip 2 of the 3 edges to 2, keeping [2, 3].
        // Row 1: excludes (9->2) (src != key) -> skips nothing, keeping [2, 2, 2, 3].
        let input_schema = Arc::new(Schema::new(vec![
            Field::new("key", DataType::Int64, false),
            Field::new("s1", DataType::Int64, true),
            Field::new("d1", DataType::Int64, true),
            Field::new("s2", DataType::Int64, true),
            Field::new("d2", DataType::Int64, true),
        ]));
        let input_batch = RecordBatch::try_new(
            input_schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 1])),
                Arc::new(Int64Array::from(vec![Some(1), Some(9)])),
                Arc::new(Int64Array::from(vec![Some(2), Some(2)])),
                Arc::new(Int64Array::from(vec![Some(1), None])),
                Arc::new(Int64Array::from(vec![Some(2), None])),
            ],
        )
        .unwrap();

        // Force chunk pausing after EVERY single emitted row (limit = 1).
        let mut exp = BatchExpansion::try_new(input_batch, 0, None)
            .unwrap()
            .with_excluded_endpoints(
                &[(1, 2, false), (3, 4, false)],
                RelationshipDirection::Outgoing,
            )
            .unwrap();
        let mut all_rows = Vec::new();
        let mut all_neighbors = Vec::new();
        loop {
            let mut chunk = ExpandedRows::default();
            exp.fill_chunk_base_skip_endpoints::<false>(base, None, 1, &mut chunk)
                .expect("skip_endpoints base path must run");
            if chunk.rows.is_empty() {
                break;
            }
            all_rows.extend_from_slice(&chunk.rows);
            all_neighbors.extend_from_slice(&chunk.neighbor_values);
        }
        assert_eq!(all_rows, vec![0, 0, 1, 1, 1, 1]);
        assert_eq!(all_neighbors, vec![2, 3, 2, 2, 2, 3]);
    }
}
