// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Read the relationship table instead of expanding every node when a hop from an
//! unfiltered node scan is narrowed only by the relationship's own properties.

use datafusion::logical_expr::Union;

use super::*;

/// Optimizer rule: replace such a [`CsrExpandNode`] with the filtered relationship scan
/// it carries. Runs after [`PruneCsrTargetColumns`], when the hop's output holds only the
/// columns the query reads: a node property among them is not in the scan, so the hop stays.
#[derive(Debug, Default)]
pub struct ScanFilteredEdges;

impl OptimizerRule for ScanFilteredEdges {
    fn name(&self) -> &str {
        "scan_filtered_edges"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> datafusion::common::Result<Transformed<LogicalPlan>> {
        let rewritten = plan.transform_up(|node| {
            let LogicalPlan::Extension(ext) = &node else {
                return Ok(Transformed::no(node));
            };
            let Some(csr) = ext.node.as_any().downcast_ref::<CsrExpandNode>() else {
                return Ok(Transformed::no(node));
            };
            let (Some(scan), Some(filter)) = (&csr.edge_scan, &csr.edge_filter) else {
                return Ok(Transformed::no(node));
            };
            let output = csr.schema.fields();
            if csr.outer
                || csr.target_filter.is_some()
                || !reads_whole_table(&csr.input)
                || !output
                    .iter()
                    .all(|f| scan.schema().has_column_with_unqualified_name(f.name()))
            {
                return Ok(Transformed::no(node));
            }
            LogicalPlanBuilder::from(scan.as_ref().clone())
                .filter(filter.clone())?
                .project(output.iter().map(|f| Expr::Column(f.name().into())))?
                .build()
                .map(Transformed::yes)
        })?;
        if !rewritten.transformed {
            return Ok(rewritten);
        }
        // The scan's node ids are nullable even when the node table's are not.
        rewritten.transform_data(|plan| {
            plan.transform_up(|node| match node {
                LogicalPlan::Extension(_) => Ok(Transformed::no(node)),
                // `recompute_schema` keeps a union's schema unless its width changed.
                LogicalPlan::Union(union) => Union::try_new(union.inputs)
                    .map(|union| Transformed::yes(LogicalPlan::Union(union))),
                node => node.recompute_schema().map(Transformed::yes),
            })
        })
    }
}

/// Whether `plan` is a table scan that keeps every row.
fn reads_whole_table(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Projection(p) => reads_whole_table(&p.input),
        LogicalPlan::TableScan(scan) => scan.filters.is_empty() && scan.fetch.is_none(),
        _ => false,
    }
}
