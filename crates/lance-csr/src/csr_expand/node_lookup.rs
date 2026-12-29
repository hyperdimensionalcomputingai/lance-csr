// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! A node's columns fetched by id through its node index, for the rows of `input`.
//!
//! The planner groups `WITH b, ...` by `b`'s id alone when `b`'s label has a node index
//! (unique ids), then adds `b`'s other columns with this node: one lookup per group
//! instead of carrying them through the aggregate for every input row. Unlike a join
//! back to the node table, the cost follows the rows looked up, not the table's size.

use std::cmp::Ordering;
use std::collections::HashSet;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::array::{Array, RecordBatch, UInt32Array};
use arrow::compute::take;
use arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::common::{DFSchema, DFSchemaRef};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::{Expr, LogicalPlan, UserDefinedLogicalNodeCore};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use futures::StreamExt;

use super::*;
use crate::error::Result;

/// `input` plus the columns of the node whose id is in `key_column`. A null or unknown
/// id (an unmatched OPTIONAL MATCH) gets nulls.
#[derive(Clone)]
pub struct NodeLookupNode {
    input: LogicalPlan,
    key_column: String,
    variable: String,
    rows: Arc<NodeRows>,
    /// Output fields (`b__name`), nullable.
    fields: Vec<Field>,
    /// For each output field, its column index in `rows` (ascending).
    columns: Vec<usize>,
    schema: DFSchemaRef,
}

impl NodeLookupNode {
    /// `wanted` pairs each output name (`b__name`) with the node table's column name.
    pub fn try_new(
        input: LogicalPlan,
        key_column: String,
        variable: String,
        rows: Arc<NodeRows>,
        wanted: &[(String, String)],
    ) -> Result<Self> {
        let mut columns: Vec<(usize, String)> = wanted
            .iter()
            .map(|(name, column)| {
                rows.schema
                    .index_of(column)
                    .map(|c| (c, name.clone()))
                    .map_err(|e| plan_error(format!("NodeLookup column: {}", e)))
            })
            .collect::<Result<_>>()?;
        columns.sort_unstable();
        let fields = columns
            .iter()
            .map(|(c, name)| {
                rows.schema
                    .field(*c)
                    .clone()
                    .with_name(name)
                    .with_nullable(true)
            })
            .collect();
        Self::with_fields(
            input,
            key_column,
            variable,
            rows,
            fields,
            columns.into_iter().map(|(c, _)| c).collect(),
        )
    }

    /// `fields` (output fields) pair with `columns` (their indices in `rows`, ascending).
    pub(super) fn with_fields(
        input: LogicalPlan,
        key_column: String,
        variable: String,
        rows: Arc<NodeRows>,
        fields: Vec<Field>,
        columns: Vec<usize>,
    ) -> Result<Self> {
        let added = DFSchema::try_from(Schema::new(fields.clone()))
            .map_err(|e| plan_error(format!("NodeLookup schema: {}", e)))?;
        let schema = input
            .schema()
            .join(&added)
            .map_err(|e| plan_error(format!("NodeLookup schema: {}", e)))?;
        Ok(Self {
            input,
            key_column,
            variable,
            rows,
            fields,
            columns,
            schema: Arc::new(schema),
        })
    }

    /// The same lookup with only the fetched columns in `used`; `Some(input)` when none
    /// remain, so the lookup can be dropped. `None` when every column is used.
    pub(super) fn pruned(
        &self,
        used: &HashSet<String>,
    ) -> Option<std::result::Result<Self, LogicalPlan>> {
        let keep: Vec<usize> = (0..self.fields.len())
            .filter(|&i| used.contains(self.fields[i].name()))
            .collect();
        if keep.len() == self.fields.len() {
            return None;
        }
        if keep.is_empty() {
            return Some(Err(self.input.clone()));
        }
        Self::with_fields(
            self.input.clone(),
            self.key_column.clone(),
            self.variable.clone(),
            self.rows.clone(),
            keep.iter().map(|&i| self.fields[i].clone()).collect(),
            keep.iter().map(|&i| self.columns[i]).collect(),
        )
        .ok()
        .map(Ok)
    }

    #[cfg(test)]
    pub(super) fn fields(&self) -> &[Field] {
        &self.fields
    }

    fn describe(&self) -> String {
        let names: Vec<&str> = self.fields.iter().map(|f| f.name().as_str()).collect();
        format!(
            "key={}, take={}[{}]",
            self.key_column,
            self.variable,
            names.join(", ")
        )
    }
}

// Logical nodes must be comparable; the node index compares by identity.
impl PartialEq for NodeLookupNode {
    fn eq(&self, other: &Self) -> bool {
        self.input == other.input
            && self.key_column == other.key_column
            && self.variable == other.variable
            && self.columns == other.columns
            && Arc::ptr_eq(&self.rows, &other.rows)
    }
}
impl Eq for NodeLookupNode {}
impl Hash for NodeLookupNode {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.input.hash(state);
        self.key_column.hash(state);
        self.variable.hash(state);
        self.columns.hash(state);
    }
}
impl PartialOrd for NodeLookupNode {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (&self.key_column, &self.variable)
            .partial_cmp(&(&other.key_column, &other.variable))
            .filter(|order| *order != Ordering::Equal || self == other)
    }
}

// DataFusion formats every extension node while planning it; printing the input plan
// here would make that quadratic in the plan's depth.
impl std::fmt::Debug for NodeLookupNode {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        UserDefinedLogicalNodeCore::fmt_for_explain(self, f)
    }
}

impl UserDefinedLogicalNodeCore for NodeLookupNode {
    fn name(&self) -> &str {
        "NodeLookup"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    /// Filters on the fetched columns must stay above the lookup.
    fn prevent_predicate_push_down_columns(&self) -> HashSet<String> {
        self.fields.iter().map(|f| f.name().clone()).collect()
    }

    /// The input only needs the requested input columns plus the key.
    fn necessary_children_exprs(&self, output_columns: &[usize]) -> Option<Vec<Vec<usize>>> {
        necessary_input_columns(&self.input, output_columns, [self.key_column.as_str()])
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "NodeLookup: {}", self.describe())
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> datafusion::common::Result<Self> {
        let input = inputs.into_iter().next().ok_or_else(|| {
            datafusion::common::internal_datafusion_err!("NodeLookup has one input")
        })?;
        Self::with_fields(
            input,
            self.key_column.clone(),
            self.variable.clone(),
            self.rows.clone(),
            self.fields.clone(),
            self.columns.clone(),
        )
        .map_err(|e| datafusion::common::DataFusionError::Plan(e.to_string()))
    }
}

/// Executes [`NodeLookupNode`]: per batch, the key's node rows, then one take of the
/// wanted columns. From a Lance table, once the looked-up rows pass the share a CSR
/// hop's target fetch switches at, the columns are read whole once and gathered from
/// memory, like the hop's.
#[derive(Debug)]
pub struct NodeLookupExec {
    /// Per-partition metrics for `EXPLAIN ANALYZE`.
    metrics: datafusion::physical_plan::metrics::ExecutionPlanMetricsSet,
    input: Arc<dyn ExecutionPlan>,
    key_column: String,
    variable: String,
    rows: Arc<NodeRows>,
    columns: Vec<usize>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    /// Shared by the partitions: rows looked up so far, and the columns once read whole.
    scan_state: Arc<TargetScanState>,
}

impl NodeLookupExec {
    fn new(node: &NodeLookupNode, input: Arc<dyn ExecutionPlan>) -> Self {
        let schema: SchemaRef = Arc::new(node.schema.as_arrow().clone());
        let properties = lookup_properties(schema.clone(), &input);
        Self {
            metrics: Default::default(),
            input,
            key_column: node.key_column.clone(),
            variable: node.variable.clone(),
            rows: node.rows.clone(),
            columns: node.columns.clone(),
            schema,
            properties,
            scan_state: Arc::default(),
        }
    }

    /// The batch's rows with their node's columns appended.
    async fn lookup(
        batch: RecordBatch,
        key_index: usize,
        rows: &NodeRows,
        columns: &[usize],
        schema: &SchemaRef,
        scan_state: &TargetScanState,
        scan_after: u64,
    ) -> datafusion::common::Result<RecordBatch> {
        let external = |e: GraphError| datafusion::common::DataFusionError::External(Box::new(e));
        let ids = int64_values(batch.column(key_index), "Key column").map_err(external)?;
        // As in a fused expansion, a known key already is the node id. An
        // unknown key must still produce a null, even for an id-only lookup.
        if columns == [rows.id_index] {
            let valid = ids
                .iter()
                .map(|id| id.filter(|&v| rows.position(v).is_some()))
                .collect::<Int64Array>();
            let mut output = batch.columns().to_vec();
            output.push(cast(&valid, rows.schema.field(rows.id_index).data_type())?);
            return Ok(RecordBatch::try_new(schema.clone(), output)?);
        }
        let mut positions = Vec::with_capacity(ids.len());
        // Row -> its slot in `positions`, or None for a null or unknown id.
        let slots: Vec<Option<u32>> = (0..ids.len())
            .map(|i| {
                let position = ids
                    .is_valid(i)
                    .then(|| rows.position(ids.value(i)))
                    .flatten()?;
                positions.push(position);
                Some(positions.len() as u32 - 1)
            })
            .collect();
        let scanned = scan_state
            .read_once(rows, columns, positions.len() as u64, scan_after)
            .await?;
        let fetched = match scanned {
            Some(scanned) => scanned.take(&positions, columns),
            None => rows.take(&positions, columns).await,
        }
        .map_err(external)?;
        let fetched = if positions.len() == ids.len() {
            fetched
        } else {
            let slots = UInt32Array::from(slots);
            fetched
                .iter()
                .map(|array| take(array.as_ref(), &slots, None))
                .collect::<std::result::Result<_, _>>()?
        };
        let mut output = batch.columns().to_vec();
        output.extend(fetched);
        Ok(RecordBatch::try_new(schema.clone(), output)?)
    }
}

/// The input's partitioning and order: a lookup appends columns, so the input's keep
/// their indices, and each row keeps its place. A lookup above a top-k sort then
/// needs no second sort.
fn lookup_properties(schema: SchemaRef, input: &Arc<dyn ExecutionPlan>) -> Arc<PlanProperties> {
    Arc::new(PlanProperties::new(
        EquivalenceProperties::new_with_orderings(schema, input.output_ordering().cloned()),
        input.output_partitioning().clone(),
        EmissionType::Incremental,
        Boundedness::Bounded,
    ))
}

impl DisplayAs for NodeLookupExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let names: Vec<&str> = self.schema.fields()
            [self.schema.fields().len() - self.columns.len()..]
            .iter()
            .map(|f| f.name().as_str())
            .collect();
        write!(
            f,
            "NodeLookupExec: key={}, take={}[{}]",
            self.key_column,
            self.variable,
            names.join(", ")
        )
    }
}

impl ExecutionPlan for NodeLookupExec {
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
        "NodeLookupExec"
    }

    fn metrics(&self) -> Option<datafusion::physical_plan::metrics::MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    /// One output row per input row, so a limit above the lookup applies below it: a
    /// lookup above `ORDER BY ... SKIP s LIMIT n` then reads n rows, not s + n.
    fn supports_limit_pushdown(&self) -> bool {
        true
    }

    /// A lookup above a top-k sort reads a handful of rows: splitting them across
    /// partitions would only lose their order.
    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let input = children.into_iter().next().ok_or_else(|| {
            datafusion::common::internal_datafusion_err!("NodeLookupExec has one child")
        })?;
        let properties = lookup_properties(self.schema.clone(), &input);
        Ok(Arc::new(Self {
            metrics: Default::default(),
            input,
            key_column: self.key_column.clone(),
            variable: self.variable.clone(),
            rows: self.rows.clone(),
            columns: self.columns.clone(),
            schema: self.schema.clone(),
            properties,
            scan_state: Arc::default(),
        }))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        let key_index = self.input.schema().index_of(&self.key_column)?;
        let scan_after = read_once_after(&self.rows, context.session_config().batch_size());
        let (input, input_time) =
            crate::exec_metrics::time_input(self.input.execute(partition, context)?);
        let (rows, columns, schema) =
            (self.rows.clone(), self.columns.clone(), self.schema.clone());
        let scan_state = self.scan_state.clone();
        let stream = input.then(move |batch| {
            let (rows, columns, schema) = (rows.clone(), columns.clone(), schema.clone());
            let scan_state = scan_state.clone();
            async move {
                let batch = batch?;
                Self::lookup(
                    batch,
                    key_index,
                    &rows,
                    &columns,
                    &schema,
                    &scan_state,
                    scan_after,
                )
                .await
            }
        });
        let output: SendableRecordBatchStream =
            Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), stream));
        Ok(crate::exec_metrics::measure(
            output,
            &self.metrics,
            partition,
            input_time,
        ))
    }
}

pub(super) fn plan_node_lookup(
    node: &NodeLookupNode,
    physical_inputs: &[Arc<dyn ExecutionPlan>],
) -> Arc<dyn ExecutionPlan> {
    Arc::new(NodeLookupExec::new(node, physical_inputs[0].clone()))
}

/// Scalar query parameters injected into [`TaskContext`] for cached physical plans.
#[derive(Clone, Debug)]
pub(crate) struct QueryParams(
    pub(crate) Arc<std::collections::HashMap<String, datafusion::common::ScalarValue>>,
);

/// A single-row source yielding one query parameter cast to `data_type`.
///
/// Used by cached physical plans so root `{id: $id}` lookups reuse the compiled
/// `Arc<dyn ExecutionPlan>` across calls with different parameter values without
/// re-running DataFusion's optimizer or physical planner.
#[derive(Clone)]
pub(crate) struct ParamRowNode {
    param_name: String,
    output_name: String,
    data_type: arrow::datatypes::DataType,
    schema: DFSchemaRef,
}

impl ParamRowNode {
    pub(crate) fn try_new(
        param_name: String,
        output_name: String,
        data_type: arrow::datatypes::DataType,
    ) -> Result<Self> {
        let schema = DFSchema::try_from(Schema::new(vec![Field::new(
            &output_name,
            data_type.clone(),
            true,
        )]))
        .map_err(|e| plan_error(format!("ParamRow schema: {e}")))?;
        Ok(Self {
            param_name,
            output_name,
            data_type,
            schema: Arc::new(schema),
        })
    }
}

impl PartialEq for ParamRowNode {
    fn eq(&self, other: &Self) -> bool {
        self.param_name == other.param_name
            && self.output_name == other.output_name
            && self.data_type == other.data_type
    }
}
impl Eq for ParamRowNode {}
impl Hash for ParamRowNode {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.param_name.hash(state);
        self.output_name.hash(state);
        self.data_type.hash(state);
    }
}
impl PartialOrd for ParamRowNode {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (&self.param_name, &self.output_name)
            .partial_cmp(&(&other.param_name, &other.output_name))
            .filter(|order| *order != Ordering::Equal || self == other)
    }
}
impl fmt::Debug for ParamRowNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        UserDefinedLogicalNodeCore::fmt_for_explain(self, f)
    }
}

impl UserDefinedLogicalNodeCore for ParamRowNode {
    fn name(&self) -> &str {
        "ParamRow"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ParamRow: ${} as {}", self.param_name, self.output_name)
    }

    fn with_exprs_and_inputs(
        &self,
        _exprs: Vec<Expr>,
        _inputs: Vec<LogicalPlan>,
    ) -> datafusion::common::Result<Self> {
        Ok(self.clone())
    }
}

#[derive(Debug)]
struct ParamRowExec {
    param_name: String,
    output_name: String,
    data_type: arrow::datatypes::DataType,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl ParamRowExec {
    fn new(node: &ParamRowNode) -> Self {
        let schema = Arc::new(Schema::new(vec![Field::new(
            &node.output_name,
            node.data_type.clone(),
            true,
        )]));
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            datafusion::physical_expr::Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        ));
        Self {
            param_name: node.param_name.clone(),
            output_name: node.output_name.clone(),
            data_type: node.data_type.clone(),
            schema,
            properties,
        }
    }
}

impl DisplayAs for ParamRowExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ParamRowExec: ${} as {}",
            self.param_name, self.output_name
        )
    }
}

impl ExecutionPlan for ParamRowExec {
    fn name(&self) -> &str {
        "ParamRowExec"
    }

    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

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

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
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
        context: Arc<TaskContext>,
    ) -> datafusion::common::Result<SendableRecordBatchStream> {
        let value = context
            .session_config()
            .get_extension::<QueryParams>()
            .and_then(|p| p.0.get(&self.param_name).cloned())
            .ok_or_else(|| {
                datafusion::common::exec_datafusion_err!(
                    "missing query parameter '${}'",
                    self.param_name
                )
            })?;
        // An id that does not fit the key type matches no row: cast it to null, which the
        // lookup's `IS NOT NULL` filter drops, as a scan's equality filter would.
        let cast_val = value.cast_to_with_options(
            &self.data_type,
            &arrow::compute::CastOptions {
                safe: true,
                ..Default::default()
            },
        )?;
        let array = cast_val.to_array_of_size(1)?;
        let batch = RecordBatch::try_new(self.schema.clone(), vec![array])?;
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            futures::stream::once(async move { Ok(batch) }),
        )))
    }
}

pub(super) fn plan_param_row(node: &ParamRowNode) -> Arc<dyn ExecutionPlan> {
    Arc::new(ParamRowExec::new(node))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::StringArray;

    #[tokio::test]
    async fn param_row_casts_out_of_range_ids_to_null() {
        use datafusion::common::ScalarValue;
        use datafusion::prelude::SessionConfig;

        let node = ParamRowNode::try_new("id".into(), "key".into(), DataType::Int32).unwrap();
        let exec = plan_param_row(&node);
        let run = |value: i64| {
            let params = std::collections::HashMap::from([(
                "id".to_string(),
                ScalarValue::Int64(Some(value)),
            )]);
            let config =
                SessionConfig::new().with_extension(Arc::new(QueryParams(Arc::new(params))));
            let ctx = Arc::new(TaskContext::default().with_session_config(config));
            let exec = exec.clone();
            async move {
                let batches = datafusion::physical_plan::collect(exec, ctx).await.unwrap();
                batches[0].column(0).clone()
            }
        };
        assert_eq!(
            run(7)
                .await
                .as_primitive::<arrow::datatypes::Int32Type>()
                .value(0),
            7
        );
        assert!(run(i64::from(i32::MAX) + 1).await.is_null(0));
    }

    #[tokio::test]
    async fn looks_up_columns_with_nulls_for_unknown_ids() {
        let people = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from(vec![10, 20, 30])) as ArrayRef,
            ),
            (
                "name",
                Arc::new(StringArray::from(vec!["a", "b", "c"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let rows = NodeRows::from_batch(people, "id").unwrap().unwrap();
        let input = RecordBatch::try_from_iter([(
            "b__id",
            Arc::new(Int64Array::from(vec![Some(30), None, Some(99), Some(10)])) as ArrayRef,
        )])
        .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("b__id", DataType::Int64, true),
            Field::new("b__name", DataType::Utf8, true),
        ]));
        let state = TargetScanState::default();
        let ids = Arc::new(Schema::new(vec![
            Field::new("b__id", DataType::Int64, true),
            Field::new("id", DataType::Int64, true),
        ]));
        let out = NodeLookupExec::lookup(input.clone(), 0, &rows, &[0], &ids, &state, u64::MAX)
            .await
            .unwrap();
        assert_eq!(
            out.column(1).as_primitive::<Int64Type>(),
            &Int64Array::from(vec![Some(30), None, None, Some(10)])
        );
        assert_eq!(
            rows.fetched_cells
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );

        let out = NodeLookupExec::lookup(input, 0, &rows, &[1], &schema, &state, u64::MAX)
            .await
            .unwrap();
        let names = out.column(1).as_string::<i32>();
        let names: Vec<Option<&str>> = (0..names.len())
            .map(|i| names.is_valid(i).then(|| names.value(i)))
            .collect();
        assert_eq!(names, vec![Some("c"), None, None, Some("a")]);
    }
}
