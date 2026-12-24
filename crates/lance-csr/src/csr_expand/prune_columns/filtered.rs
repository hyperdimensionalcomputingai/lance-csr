// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Defer earlier text reads on repeated chains with a selective final hop.
//! Inspect only batches the eager plan already produces. No sampling reads.

use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;

use arrow::array::{AsArray, Int64Array, RecordBatch};

use super::*;

/// Shared by clones of a cached logical hop. One positive hint per template.
/// Include the bound input and predicate so different parameter values fall
/// back to the eager plan. A collision can only affect cost, never results.
pub(in crate::csr_expand) type Hint = Arc<OnceLock<u64>>;

fn fingerprint(hop: &CsrExpandNode) -> u64 {
    let mut hash = DefaultHasher::new();
    hop.hash(&mut hash);
    hash.finish()
}

fn fixed(hop: &CsrExpandNode) -> bool {
    !hop.outer
        && hop.traversal.is_none()
        && hop.degrees.is_none()
        && hop.closing_column.is_none()
        && hop.target.is_some()
}

fn fixed_hop(mut plan: &LogicalPlan) -> Option<&CsrExpandNode> {
    loop {
        match plan {
            LogicalPlan::Filter(f) => plan = &f.input,
            LogicalPlan::Projection(p) if p.expr.iter().all(|e| matches!(e, Expr::Column(_))) => {
                plan = &p.input;
            }
            LogicalPlan::Extension(ext) => {
                let hop = ext.node.as_any().downcast_ref::<CsrExpandNode>()?;
                return fixed(hop).then_some(hop);
            }
            _ => return None,
        }
    }
}

/// Per physical execution. Only publish after every partition drains, so
/// cancelling a stream or stopping at LIMIT can't imply high selectivity.
#[derive(Debug, Default)]
pub(in crate::csr_expand) struct Observation {
    hint: Hint,
    key: u64,
    lazy_rows: Option<Arc<NodeRows>>,
    input: AtomicUsize,
    bytes: AtomicUsize,
    output: AtomicUsize,
    finished: AtomicUsize,
}

impl Observation {
    pub(in crate::csr_expand) fn new(hop: &CsrExpandNode) -> Option<Arc<Self>> {
        if hop.target_filter.is_none()
            || hop.hint.get().is_some()
            || !fixed(hop)
            // With little fanout, scattered lazy takes can cost more than copying.
            || hop.adjacency.mean_degree() < 2.0
            || !hop
                .input
                .schema()
                .fields()
                .iter()
                .any(|f| f.data_type() == &DataType::Utf8)
        {
            return None;
        }
        // On a two-hop chain the first take can already be contiguous. A
        // scattered lookup after the filter loses even at low selectivity.
        // Require an intervening expansion that multiplies earlier text.
        let middle = fixed_hop(&hop.input)?;
        if middle.adjacency.mean_degree() < 2.0 {
            return None;
        }
        fixed_hop(&middle.input)?;
        let target = middle.target.as_ref()?;
        if hop.key_column
            != qualify_column(
                &target.variable,
                target.rows.schema.field(target.rows.id_index).name(),
            )
        {
            return None;
        }
        Some(Arc::new(Self {
            hint: hop.hint.clone(),
            key: fingerprint(hop),
            lazy_rows: (!target.rows.in_memory()).then(|| target.rows.clone()),
            ..Default::default()
        }))
    }

    pub(in crate::csr_expand) fn read(&self, batch: &RecordBatch, keys: &Int64Array) {
        self.input.fetch_add(batch.num_rows(), Ordering::Relaxed);
        // A sequential Lance take can be cheaper than a few scattered reads.
        // Only credit text savings for batches whose first keys mostly jump
        // between rows. The position index is already in memory.
        if let Some(rows) = &self.lazy_rows {
            let pairs = keys.values().windows(2).take(16);
            let count = pairs.len();
            let jumps = pairs
                .filter(|pair| {
                    rows.position(pair[0])
                        .zip(rows.position(pair[1]))
                        .is_some_and(|(a, b)| a.abs_diff(b) > 1)
                })
                .count();
            if jumps * 2 <= count {
                return;
            }
        }
        // Offset differences respect slices. Even the narrowest carried string
        // must be wide, so a large root property alone can't justify a lookup.
        let bytes = batch
            .columns()
            .iter()
            .filter_map(|a| a.as_string_opt::<i32>())
            .map(|s| {
                let offsets = s.value_offsets();
                (offsets[offsets.len() - 1] - offsets[0]) as usize
            })
            .min()
            .unwrap_or(0);
        self.bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    pub(in crate::csr_expand) fn emitted(&self, rows: usize) {
        self.output.fetch_add(rows, Ordering::Relaxed);
    }

    pub(in crate::csr_expand) fn finish(&self, partitions: usize) {
        if self.finished.fetch_add(1, Ordering::AcqRel) + 1 == partitions {
            let rows = self.input.load(Ordering::Relaxed);
            if rows >= 4096
                && self.output.load(Ordering::Relaxed) <= rows / 16
                && self.bytes.load(Ordering::Relaxed) / rows >= 256
            {
                let _ = self.hint.set(self.key);
            }
        }
    }
}

/// Run once at the physical planning boundary, after binding and pushdown.
/// Only the final RETURN may move reads. Leave sorting and limiting alone.
pub(in crate::csr_expand) fn defer(plan: &LogicalPlan) -> DFResult<Option<LogicalPlan>> {
    // EXPLAIN ANALYZE wraps the same bound query in a metrics collector.
    if let LogicalPlan::Analyze(analyze) = plan {
        return Ok(defer_projection(&analyze.input)?.map(|input| {
            let mut analyze = analyze.clone();
            analyze.input = Arc::new(input);
            LogicalPlan::Analyze(analyze)
        }));
    }
    defer_projection(plan)
}

fn defer_projection(plan: &LogicalPlan) -> DFResult<Option<LogicalPlan>> {
    let LogicalPlan::Projection(p) = plan else {
        return Ok(None);
    };
    let Some(hop) = fixed_hop(&p.input) else {
        return Ok(None);
    };
    if !hop.hint.get().is_some_and(|&key| key == fingerprint(hop)) {
        return Ok(None);
    }
    let input = expose_hop_keys(p.input.as_ref().clone())?.data;
    let schema = input.schema();
    let mut wide = HashMap::new();
    hop_wide_columns(&input, &mut wide);
    let mut reads = Vec::new();
    for expr in &p.expr {
        add_columns(expr, schema, &mut reads)?;
    }
    reads.sort_unstable();
    reads.dedup();
    let mut groups: Vec<Vec<&LateColumn>> = Vec::new();
    for index in &mut reads {
        let name = schema.field(*index).name();
        let Some(Some(column)) = wide.get(name) else {
            continue;
        };
        if column.field.data_type() != &DataType::Utf8
            || hop
                .input
                .schema()
                .index_of_column_by_name(None, name)
                .is_none()
        {
            continue;
        }
        let Some(key) = schema.index_of_column_by_name(None, &column.key) else {
            continue;
        };
        *index = key;
        match groups.iter_mut().find(|g| g[0].key == column.key) {
            Some(group) => group.push(column),
            None => groups.push(vec![column]),
        }
    }
    // A property of the last input alone never travelled through the middle hop.
    if groups.len() < 2 {
        return Ok(None);
    }
    reads.sort_unstable();
    reads.dedup();
    let mut narrowed = prune(input, &reads)?.data;
    for group in &mut groups {
        // An intervening predicate may still need the original value.
        group.retain(|c| {
            narrowed
                .schema()
                .index_of_column_by_name(None, c.field.name())
                .is_none()
        });
    }
    groups.retain(|group| !group.is_empty());
    if groups.len() < 2 {
        return Ok(None);
    }
    for mut group in groups {
        group.sort_unstable_by_key(|c| c.column);
        let first = group[0];
        let lookup = NodeLookupNode::with_fields(
            narrowed,
            first.key.clone(),
            first.variable.clone(),
            first.rows.clone(),
            group.iter().map(|c| c.field.clone()).collect(),
            group.iter().map(|c| c.column).collect(),
        )
        .map_err(|e| datafusion::common::DataFusionError::Plan(e.to_string()))?;
        narrowed = extension(lookup);
    }
    Ok(Some(LogicalPlan::Projection(Projection::try_new(
        p.expr.clone(),
        Arc::new(narrowed),
    )?)))
}

#[cfg(test)]
mod tests {
    use arrow::array::{ArrayRef, Int64Array, StringArray};

    use super::*;
    use crate::{CypherEngine, EngineSource, GraphConfig};

    #[tokio::test]
    async fn trail_filter_preserves_both_intermediate_lookups() {
        let config = GraphConfig::builder()
            .node_table("N", "id")
            .rel_table("T", "N", "N", "src", "dst")
            .build()
            .unwrap();
        let n = 2000;
        let ids = |v: Vec<i64>| Arc::new(Int64Array::from(v)) as ArrayRef;
        let notes = StringArray::from_iter_values((0..n).map(|i| format!("{i:0500}")));
        let nodes = RecordBatch::try_from_iter([
            ("id", ids((0..n).collect())),
            ("rank", ids((0..n).collect())),
            ("flag", ids((0..n).map(|i| i % 10).collect())),
            ("note", Arc::new(notes)),
        ])
        .unwrap();
        let edges = RecordBatch::try_from_iter([
            ("src", ids((0..n).flat_map(|i| [i; 8]).collect())),
            (
                "dst",
                ids((0..n)
                    .flat_map(|i| (0..8).map(move |j| (i * 7 + j) % n))
                    .collect()),
            ),
        ])
        .unwrap();
        let sources = HashMap::from([
            ("N".to_string(), EngineSource::Arrow(nodes)),
            ("T".to_string(), EngineSource::Arrow(edges)),
        ]);
        let engine = CypherEngine::new(config, sources, true).await.unwrap();
        let query = "MATCH (a:N)-[:T]->(b:N)-[:T]->(c:N)-[:T]->(d:N) \
                     WHERE a.rank < 10 AND d.flag = 1 RETURN b.note, c.note, d.note";
        let eager = engine.execute(query, HashMap::new()).await.unwrap();
        assert!(eager.num_rows() > 0);
        let plan = engine.explain_analyze(query, HashMap::new()).await.unwrap();
        for key in ["b__id", "c__id"] {
            assert!(
                plan.contains(&format!("NodeLookupExec: key={key}")),
                "{plan}"
            );
        }
        let late = engine.execute(query, HashMap::new()).await.unwrap();
        let sorted = |batch: &RecordBatch| {
            let mut rows: Vec<_> = (0..batch.num_rows())
                .map(|i| {
                    batch
                        .columns()
                        .iter()
                        .map(|c| c.as_string::<i32>().value(i).to_owned())
                        .collect::<Vec<_>>()
                })
                .collect();
            rows.sort_unstable();
            rows
        };
        assert_eq!(eager.schema(), late.schema());
        assert_eq!(sorted(&eager), sorted(&late));
    }

    #[test]
    fn only_complete_selective_executions_publish_a_hint() {
        let text = "x".repeat(256);
        let values = StringArray::from_iter_values(std::iter::repeat_n(text.as_str(), 4098));
        let batch = RecordBatch::try_from_iter([("note", Arc::new(values) as ArrayRef)]).unwrap();
        for (rows, emitted, expected) in [(4095, 0, false), (4096, 257, false), (4096, 256, true)] {
            let obs = Observation::default();
            obs.read(&batch.slice(1, rows), &Int64Array::from(vec![0; rows]));
            obs.finish(2);
            assert!(obs.hint.get().is_none());
            obs.emitted(emitted);
            obs.finish(2);
            assert_eq!(obs.hint.get().is_some(), expected);
        }
    }
}
