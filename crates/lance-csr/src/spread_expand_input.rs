//! Spread a CSR expansion's input when it arrives as one batch in one partition (#266).
//!
//! `RoundRobinBatch` repartitioning moves whole batches, so a single batch (such as the
//! rows an `UNWIND` of a collected list produces) stays in one partition, and the
//! `CsrExpandExec` above it then fans every row out on one thread. Requiring a hash
//! repartition on every expansion fixed that but slowed point lookups and balanced inputs.
//!
//! This rule follows each expansion's input down through operators that keep its
//! partitions. Where it reaches a round-robin repartition fed by one partition, it slices
//! the first batches that partition produces into about one piece per output partition,
//! so the round robin spreads them. An input estimated at one row (a point lookup), or at
//! a batch or more per output partition (a large scan the round robin already spreads), is
//! left alone, and a stream that turns out to have many batches passes through after its
//! first one.

use std::fmt;
use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::Result;
use datafusion::execution::session_state::{SessionState, SessionStateBuilder};
use datafusion::execution::TaskContext;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    replace_children_if_necessary, ChildStats, DisplayAs, DisplayFormatType, ExecutionPlan,
    ExecutionPlanProperties, Partitioning, PlanProperties, SendableRecordBatchStream, Statistics,
    StatisticsArgs,
};
use futures::StreamExt;

use crate::csr_expand::CsrExpandExec;

/// Insert [`SliceBatchesExec`] below the single-input round robins that feed an expansion.
#[derive(Debug)]
struct SpreadExpandInput;

impl PhysicalOptimizerRule for SpreadExpandInput {
    fn name(&self) -> &str {
        "spread_expand_input"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        spread(plan, false, config.execution.batch_size.get())
    }
}

/// `plan` with its single-input round robins sliced, where `feeds` says its partitions
/// reach an expansion unchanged and `batch_size` is the session's batch size.
fn spread(
    plan: Arc<dyn ExecutionPlan>,
    feeds: bool,
    batch_size: usize,
) -> Result<Arc<dyn ExecutionPlan>> {
    if feeds {
        if let Some(repartition) = plan.downcast_ref::<RepartitionExec>() {
            let input = repartition.input();
            return match repartition.partitioning() {
                Partitioning::RoundRobinBatch(n)
                    if *n > 1
                        && input.output_partitioning().partition_count() == 1
                        && input.downcast_ref::<SliceBatchesExec>().is_none()
                        && worth_slicing(input, *n, batch_size)? =>
                {
                    let input = spread(Arc::clone(input), false, batch_size)?;
                    let sliced = Arc::new(SliceBatchesExec::new(input, *n));
                    replace_children_if_necessary(plan, vec![sliced])
                }
                // Any other repartition already redistributes its input.
                _ => spread_children(plan, batch_size, |_| false),
            };
        }
    }
    let expands = plan.downcast_ref::<CsrExpandExec>().is_some()
        || plan
            .downcast_ref::<crate::csr_expand::TrailWalkExec>()
            .is_some()
        || plan
            .downcast_ref::<crate::csr_expand::PathExistsExec>()
            .is_some()
        || plan
            .downcast_ref::<crate::shortest_path::ShortestPathExec>()
            .is_some();
    let partitions = plan.output_partitioning().partition_count();
    spread_children(plan, batch_size, |child| {
        expands || (feeds && child.output_partitioning().partition_count() == partitions)
    })
}

/// Whether slicing `plan` for `pieces` partitions can help: not when it is estimated at one
/// row (a lookup by id), nor at `pieces` full batches or more, which the round robin already
/// spreads and slicing only cuts smaller (graph-benchmark-ldbc q30's 2M-row scan ran 4-18%
/// slower sliced). An input with no estimate, such as an `UNWIND`, is sliced.
fn worth_slicing(plan: &Arc<dyn ExecutionPlan>, pieces: usize, batch_size: usize) -> Result<bool> {
    let stats = datafusion::physical_plan::StatisticsContext::new()
        .compute(plan.as_ref(), &StatisticsArgs::new())?;
    Ok(stats
        .num_rows
        .get_value()
        .is_none_or(|&rows| rows > 1 && rows < pieces.saturating_mul(batch_size)))
}

/// `plan` with each child spread, `feeds(child)` saying whether that child feeds an expansion.
fn spread_children(
    plan: Arc<dyn ExecutionPlan>,
    batch_size: usize,
    feeds: impl Fn(&Arc<dyn ExecutionPlan>) -> bool,
) -> Result<Arc<dyn ExecutionPlan>> {
    let children = plan
        .children()
        .into_iter()
        .map(|child| spread(Arc::clone(child), feeds(child), batch_size))
        .collect::<Result<Vec<_>>>()?;
    if children.is_empty() {
        return Ok(plan);
    }
    replace_children_if_necessary(plan, children)
}

/// Cuts the first batches of its one input partition into zero-copy slices, until it has
/// emitted `pieces` batches; later batches pass through whole.
#[derive(Debug)]
pub(crate) struct SliceBatchesExec {
    input: Arc<dyn ExecutionPlan>,
    pieces: usize,
}

impl SliceBatchesExec {
    fn new(input: Arc<dyn ExecutionPlan>, pieces: usize) -> Self {
        Self { input, pieces }
    }
}

/// The fewest rows a slice gets. Smaller slices cost more than they save: each is a Lance
/// take in lazy mode, and slices fetched at once all take before the expansion's shared
/// count switches it to one scan of the target columns. At 128 rows, graph-benchmark-ldbc
/// lookups feeding 8 to 121 rows ran 10-15% slower and the shapes suite's 2,000-row
/// `hop_all_notes` four times slower; at 512, IC9 (3,020 rows) still runs 73% faster in
/// memory and q11 (1,570 rows) 20-25% faster.
const MIN_SLICE_ROWS: usize = 512;

/// The slices of `batch` when `emitted` batches have gone out of at most `pieces`.
fn slices(
    batch: &arrow_array::RecordBatch,
    emitted: usize,
    pieces: usize,
) -> Vec<arrow_array::RecordBatch> {
    let rows = batch.num_rows();
    let parts = pieces.saturating_sub(emitted).min(rows / MIN_SLICE_ROWS);
    if parts <= 1 {
        return vec![batch.clone()];
    }
    let len = rows.div_ceil(parts);
    (0..rows)
        .step_by(len)
        .map(|offset| batch.slice(offset, len.min(rows - offset)))
        .collect()
}

impl DisplayAs for SliceBatchesExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "SliceBatchesExec: pieces={}", self.pieces)
    }
}

impl ExecutionPlan for SliceBatchesExec {
    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(
            &Arc<dyn datafusion::physical_expr::PhysicalExpr>,
        ) -> Result<datafusion::common::tree_node::TreeNodeRecursion>,
    ) -> Result<datafusion::common::tree_node::TreeNodeRecursion> {
        Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
    }

    fn name(&self) -> &str {
        "SliceBatchesExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(children.swap_remove(0), self.pieces)))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        let schema = input.schema();
        let pieces = self.pieces;
        let mut emitted = 0;
        let stream = input.flat_map(move |batch| {
            let out: Vec<Result<_>> = match batch {
                Ok(batch) => {
                    let parts = slices(&batch, emitted, pieces);
                    emitted += parts.len();
                    parts.into_iter().map(Ok).collect()
                }
                Err(e) => vec![Err(e)],
            };
            futures::stream::iter(out)
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, stream)))
    }

    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }

    fn statistics_from_inputs(
        &self,
        input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        Ok(Arc::clone(&input_stats[0]))
    }
}

/// `state` with [`SpreadExpandInput`] right before DataFusion's final sanity check, so it
/// sees the repartitions distribution enforcement placed.
pub(crate) fn install(state: SessionState) -> SessionState {
    let mut rules = state.physical_optimizers().to_vec();
    let at = rules
        .iter()
        .position(|rule| rule.name() == "SanityCheckPlan")
        .unwrap_or(rules.len());
    rules.insert(at, Arc::new(SpreadExpandInput));
    SessionStateBuilder::from(state)
        .with_physical_optimizer_rules(rules)
        .build()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{Int64Array, RecordBatch};

    fn batch(rows: i64) -> RecordBatch {
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from_iter_values(0..rows)) as _)])
            .unwrap()
    }

    fn lengths(batches: &[RecordBatch]) -> Vec<usize> {
        batches.iter().map(RecordBatch::num_rows).collect()
    }

    /// One batch becomes one slice per partition, of at least `MIN_SLICE_ROWS` rows; a small
    /// batch, or one after enough batches have gone out, passes through whole.
    #[test]
    fn slices_only_until_each_partition_has_a_batch() {
        assert_eq!(lengths(&slices(&batch(2050), 0, 4)), [513, 513, 513, 511]);
        assert_eq!(lengths(&slices(&batch(2050), 3, 4)), [2050]);
        assert_eq!(lengths(&slices(&batch(2050), 2, 4)), [1025, 1025]);
        assert_eq!(lengths(&slices(&batch(1290), 0, 16)), [645, 645]);
        assert_eq!(lengths(&slices(&batch(1023), 0, 16)), [1023]);
        assert_eq!(lengths(&slices(&batch(1), 0, 4)), [1]);
        assert_eq!(lengths(&slices(&batch(0), 0, 4)), [0]);
    }

    /// An input estimated at one row, or at a batch per partition or more, is not sliced.
    #[test]
    fn slices_only_inputs_estimated_between_one_row_and_a_batch_per_partition() {
        let estimated = |rows| {
            let batch = batch(rows);
            let plan: Arc<dyn ExecutionPlan> =
                datafusion::datasource::memory::MemorySourceConfig::try_new_exec(
                    &[vec![batch.clone()]],
                    batch.schema(),
                    None,
                )
                .unwrap();
            worth_slicing(&plan, 4, 100).unwrap()
        };
        assert!(!estimated(1));
        assert!(estimated(2));
        assert!(estimated(399));
        assert!(!estimated(400));
    }
}
