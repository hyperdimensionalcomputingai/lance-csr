// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Plan Building Phase
//!
//! Converts logical operators into DataFusion logical plans
//!
//! This module is split into several submodules for better organization:
//! - `basic_ops`: Basic operations (filter, project, sort, limit, offset, distinct)
//! - `expand_ops`: Graph traversal operations (expand, variable-length expand)
//! - `aggregate_ops`: Aggregation and grouping operations
//! - `count_ops`: `count(*)` of two-hop paths from per-node degrees
//! - `join_builder`: Join inference and building
//! - `helpers`: Utility functions

mod aggregate_ops;
mod basic_ops;
mod comprehension_ops;
mod count_ops;
mod expand_ops;
mod helpers;
mod join_builder;
mod path_ops;
mod trail_joins;

use super::DataFusionPlanner;
use crate::error::Result;
use crate::logical_plan::*;
use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder};

use super::analysis::PlanningContext;

impl DataFusionPlanner {
    /// Phase 2: Build DataFusion LogicalPlan from logical operator with context
    pub(crate) fn build_operator(
        &self,
        ctx: &mut PlanningContext,
        op: &LogicalOperator,
    ) -> Result<LogicalPlan> {
        self.build_with_filter(ctx, op, None)
    }

    // Carry a filter through inner hops and filters only. Other operators start a new scope.
    fn build_with_filter(
        &self,
        ctx: &mut PlanningContext,
        op: &LogicalOperator,
        filtered: Option<&str>,
    ) -> Result<LogicalPlan> {
        match op {
            LogicalOperator::SingleRow => LogicalPlanBuilder::empty(true)
                .build()
                .map_err(|e| self.plan_error("Failed to build singleton row", e)),
            LogicalOperator::ScanByLabel {
                variable,
                label,
                properties,
                ..
            } => self.build_scan(ctx, variable, label, properties),
            LogicalOperator::Filter { input, predicate } => {
                // Multi-hop MATCH can add a relationship-uniqueness filter between
                // WHERE and the expansions. A single hop keeps its CSR edge filter.
                let filtered = filtered.or_else(|| {
                    let var = crate::pattern_order::filtered_variable(predicate)?;
                    let mut hops = input.as_ref();
                    while let LogicalOperator::Filter { input, .. } = hops {
                        hops = input;
                    }
                    let LogicalOperator::Expand { input, .. } = hops else {
                        return None;
                    };
                    matches!(input.as_ref(), LogicalOperator::Expand { .. }).then_some(var)
                });
                let plan = self.build_with_filter(ctx, input, filtered)?;
                self.build_filter(plan, predicate)
            }
            LogicalOperator::Empty {
                input,
                bound_labels,
            } => {
                let mut analysis = ctx.analysis.clone();
                analysis.var_to_label.extend(bound_labels.clone());
                let mut branch = ctx.with_analysis(&analysis);
                branch.unmatchable = true;
                let plan = self.build_operator(&mut branch, input)?;
                ctx.relationship_instance_idx = branch.relationship_instance_idx;
                Ok(LogicalPlan::EmptyRelation(
                    datafusion::logical_expr::EmptyRelation {
                        produce_one_row: false,
                        schema: plan.schema().clone(),
                    },
                ))
            }
            LogicalOperator::Project { input, projections } => {
                self.build_project(ctx, input, projections)
            }
            LogicalOperator::Distinct { input } => self.build_distinct(ctx, input, None),
            LogicalOperator::OptionalEdgeSeed { input, fields } => {
                self.build_distinct(ctx, input, Some(fields))
            }
            LogicalOperator::Sort { input, sort_items } => self.build_sort(ctx, input, sort_items),
            LogicalOperator::Limit { input, count } => self.build_limit(ctx, input, count),
            LogicalOperator::Offset { input, offset } => self.build_offset(ctx, input, offset),
            LogicalOperator::Expand {
                input,
                source_variable,
                target_variable,
                target_label,
                relationship_types,
                direction,
                relationship_variable,
                properties,
                target_properties,
                edge_occurrence,
            } => self.build_expand(
                ctx,
                input,
                filtered,
                source_variable,
                target_variable,
                target_label,
                relationship_types,
                direction,
                relationship_variable.as_deref(),
                properties,
                target_properties,
                edge_occurrence.as_deref(),
            ),
            LogicalOperator::VariableLengthExpand {
                input,
                source_variable,
                target_variable,
                relationship_types,
                direction,
                min_length,
                max_length,
                properties,
                target_properties,
                ..
            } => self.build_variable_length_expand(
                ctx,
                input,
                source_variable,
                target_variable,
                relationship_types,
                direction,
                *min_length,
                *max_length,
                properties,
                target_properties,
            ),
            LogicalOperator::Join {
                left,
                right,
                join_type,
            } => self.build_join(ctx, left, right, join_type),
            LogicalOperator::Unwind {
                input,
                expression,
                alias,
                label,
            } => self.build_unwind(ctx, input, expression, alias, label.as_deref()),
            LogicalOperator::Union { inputs } => self.build_union(ctx, inputs),
            LogicalOperator::QueryUnion { left, right, all } => {
                self.build_query_union(ctx, left, right, *all)
            }
            LogicalOperator::ListComprehension {
                input,
                list,
                variable,
                label,
                element,
                keep,
                map,
                output,
                count_only,
            } => self.build_list_comprehension(
                ctx,
                input,
                list,
                (variable, label.as_deref()),
                element,
                keep.as_ref(),
                map,
                output,
                *count_only,
            ),
            LogicalOperator::PathExists {
                input,
                start,
                hops,
                end,
                mark,
                fallback,
            } => self.build_path_exists(ctx, input, start, hops, end.as_deref(), mark, fallback),
            LogicalOperator::ComprehensionElement => {
                ctx.comprehension_elements.last().cloned().ok_or_else(|| {
                    crate::error::GraphError::internal(
                        "element rows are built inside their comprehension",
                    )
                })
            }
            LogicalOperator::OptionalMatch {
                input,
                optional,
                keys,
            } => self.build_optional_match(ctx, input, optional, keys),
            LogicalOperator::PathMatch {
                input,
                path,
                node_values,
                relationship_condition,
                step_order,
                reversed,
            } => self.build_path_match(
                ctx,
                input,
                path,
                *node_values,
                relationship_condition.as_ref(),
                step_order.as_ref(),
                *reversed,
            ),
            LogicalOperator::ShortestPath {
                input,
                source_variable,
                target_variable,
                relationship_type,
                direction,
                min_hops,
                max_hops,
                all,
                path_variable,
                relationship_condition,
            } => self.build_shortest_path(
                ctx,
                input,
                [source_variable.as_str(), target_variable.as_str()],
                relationship_type,
                direction,
                (*min_hops, *max_hops),
                *all,
                path_variable,
                relationship_condition.as_ref(),
            ),
        }
    }
}
