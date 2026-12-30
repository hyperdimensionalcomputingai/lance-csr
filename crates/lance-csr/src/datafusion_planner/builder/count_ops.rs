// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! `count(*)` over a two-hop pattern, computed from per-node degrees.
//!
//! The paths through a middle node `m` number `in(m) × out(m)`, so the count is
//! `Σ_m n1(m) · n2(m)`, where `n1` and `n2` count each hop's edges at `m` that pass that
//! hop's filters (eager aggregation, Yan and Larson). Each hop is planned as a one-hop
//! pattern of its own from `m` and grouped down to one row per `m` before the join, so
//! the work follows the edges, not the paths. On the CSR the grouping is the expansion
//! itself: it counts each `m`'s neighbours in place (`CsrExpandNode::degrees_plan`).

use std::collections::HashSet;

use crate::ast::{BooleanExpression, ComparisonOperator, RelationshipDirection, ValueExpression};
use crate::case_insensitive::{qualify_column, EqIgnoreCase};
use crate::csr_expand::{CsrExpandNode, NodeLookupNode};
use crate::datafusion_planner::analysis::PlanningContext;
use crate::datafusion_planner::DataFusionPlanner;
use crate::error::Result;
use crate::logical_plan::*;
use datafusion::common::Column;
use datafusion::functions::core::expr_fn::coalesce;
use datafusion::functions_aggregate::expr_fn::{count, sum};
use datafusion::logical_expr::{
    col, lit, when, Expr, Extension, JoinType, LogicalPlan, LogicalPlanBuilder,
};

/// The pairs of a two-hop pattern's edges that the distinct-edges predicate excludes, as
/// the paths that would use one edge twice. Ordered so that the larger set wins.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Excluded {
    /// Both edges are self-loops at the middle node: a directed chain.
    SelfLoops,
    /// Both edges join the middle node to the same far end: hops that share an end, or
    /// any undirected hop.
    SameFarEnd,
}

/// One `Expand` of the pattern.
struct Hop<'a> {
    op: &'a LogicalOperator,
    source: &'a str,
    target: &'a str,
    relationship: Option<&'a str>,
    rel_type: &'a str,
    direction: &'a RelationshipDirection,
    edge_occurrence: Option<&'a str>,
    has_rel_properties: bool,
}

impl<'a> Hop<'a> {
    fn of(op: &'a LogicalOperator) -> Option<(Self, &'a LogicalOperator)> {
        let LogicalOperator::Expand {
            input,
            source_variable,
            target_variable,
            relationship_types,
            direction,
            relationship_variable,
            properties,
            edge_occurrence,
            ..
        } = op
        else {
            return None;
        };
        let (source, target) = (source_variable.as_str(), target_variable.as_str());
        (relationship_types.len() == 1 && source != target).then_some((
            Self {
                op,
                source,
                target,
                relationship: relationship_variable.as_deref(),
                rel_type: &relationship_types[0],
                direction,
                edge_occurrence: edge_occurrence.as_deref(),
                has_rel_properties: !properties.is_empty(),
            },
            input.as_ref(),
        ))
    }

    fn variables(&self) -> HashSet<&'a str> {
        [self.source, self.target]
            .into_iter()
            .chain(self.relationship)
            .collect()
    }

    /// Mean edges per `middle` node, from the engine's key statistics: both directions'
    /// for an undirected hop.
    fn fan_out(&self, fan_out: &FanOut, middle: &str) -> Option<f64> {
        let mean = |outgoing| {
            fan_out
                .get(&(self.rel_type.to_lowercase(), outgoing))
                .copied()
        };
        match self.direction {
            RelationshipDirection::Outgoing => mean(self.source == middle),
            RelationshipDirection::Incoming => mean(self.target == middle),
            RelationshipDirection::Undirected => Some(mean(true)? + mean(false)?),
        }
    }

    /// The endpoint that is not `middle`.
    fn other(&self, middle: &str) -> &'a str {
        if self.source == middle {
            self.target
        } else {
            self.source
        }
    }
}

/// Names of the variables `expr` reads; `None` for an `EXISTS` pattern, whose variables
/// this does not track.
fn referenced<'a>(expr: &'a BooleanExpression, out: &mut HashSet<&'a str>) -> Option<()> {
    let mut has_pattern = false;
    crate::ast::visit_booleans(expr, &mut |b| {
        has_pattern |= matches!(b, BooleanExpression::PatternExists { .. });
    });
    if has_pattern {
        return None;
    }
    crate::pattern_order::boolean_variables(expr, out);
    Some(())
}

fn unqualified_col(name: &str) -> Expr {
    col(Column::new_unqualified(name))
}

fn strip_filters<'a>(
    mut op: &'a LogicalOperator,
    predicates: &mut Vec<&'a BooleanExpression>,
) -> &'a LogicalOperator {
    while let LogicalOperator::Filter { input, predicate } = op {
        predicates.extend(crate::pattern_order::conjuncts(predicate));
        op = input;
    }
    op
}

fn wrap_filter(op: LogicalOperator, predicates: Vec<BooleanExpression>) -> LogicalOperator {
    match predicates
        .into_iter()
        .reduce(|a, b| BooleanExpression::And(Box::new(a), Box::new(b)))
    {
        Some(predicate) => LogicalOperator::Filter {
            input: Box::new(op),
            predicate,
        },
        None => op,
    }
}

impl DataFusionPlanner {
    /// The node id column of `variable` (`b` -> `b__id`).
    pub(crate) fn id_column(&self, ctx: &PlanningContext, variable: &str) -> Option<String> {
        let label = ctx.analysis.var_to_label.get(variable)?;
        let mapping = self.config.get_node_mapping(label)?;
        Some(qualify_column(variable, &mapping.id_field))
    }

    /// Whether `predicate` is `variable`'s id compared equal to a literal or parameter.
    fn binds_id(
        &self,
        ctx: &PlanningContext,
        variable: &str,
        predicate: &BooleanExpression,
    ) -> bool {
        let BooleanExpression::Comparison {
            left,
            operator: ComparisonOperator::Equal,
            right,
        } = predicate
        else {
            return false;
        };
        let Some(id) = self.id_column(ctx, variable) else {
            return false;
        };
        let is_id = |value: &ValueExpression| {
            matches!(value,
            ValueExpression::Property(p) if qualify_column(&p.variable, &p.property) == id)
        };
        let constant = |value: &ValueExpression| {
            matches!(
                value,
                ValueExpression::Literal(_) | ValueExpression::Parameter(_)
            )
        };
        (is_id(left) && constant(right)) || (is_id(right) && constant(left))
    }

    /// Whether the scan the usual plan starts from is pinned to one node by an id, inline
    /// or in `WHERE`. A walk from one node reads about `d1 · d2` paths, where counting
    /// degrees reads every edge of each hop, so a count rewrite only loses there: on a
    /// 20,000-node graph with 12 edges per node an anchored two-hop count took 3.1 ms
    /// rewritten and 0.6 ms walked, even with the anchor on the middle node (1.6 ms).
    // shortcut: only an id equality counts as selective; weigh other conditions by their
    // estimated rows once the planner has distinct counts for non-id columns.
    fn start_is_anchored(
        &self,
        ctx: &PlanningContext,
        root: &str,
        root_properties: &std::collections::HashMap<String, crate::ast::PropertyValue>,
        predicates: &[&BooleanExpression],
    ) -> bool {
        let inline = ctx
            .analysis
            .var_to_label
            .get(root)
            .and_then(|label| self.config.get_node_mapping(label))
            .is_some_and(|mapping| {
                root_properties
                    .keys()
                    .any(|key| key.eq_ignore_ascii_case(&mapping.id_field))
            });
        inline || predicates.iter().any(|p| self.binds_id(ctx, root, p))
    }

    /// Which pairs of edges `expr` excludes, if it is the predicate the logical planner adds
    /// so that two hops of one type never bind the same edge (`distinct_relationships`):
    /// `NOT (x1 = y1 AND x2 = y2)` over node ids, or, when a hop is undirected, an `OR` of
    /// that and the swapped endpoints. Every endpoint is the middle node `m` or a far end,
    /// `a` of the first hop or `c` of the second; `None` for any other predicate.
    /// Whether every filter predicate on the two hops treats parallel edges between the
    /// same `(m, x)` identically: no non-endpoint relationship property reads, and no
    /// relationship property reads at all on undirected hops.
    fn parallel_edges_indistinguishable(
        &self,
        hops: [&Hop; 2],
        filters: [&[BooleanExpression]; 2],
    ) -> bool {
        let is_endpoint = |prop: &str, endpoints: &[&str; 2]| {
            endpoints.iter().any(|ep| ep.eq_ignore_ascii_case(prop))
        };
        for (hop, hop_filters) in hops.into_iter().zip(filters) {
            let Some(rel) = hop.relationship else {
                continue;
            };
            let Some(mapping) = self.config.get_relationship_mapping(hop.rel_type) else {
                return false;
            };
            let endpoints = if *hop.direction == RelationshipDirection::Undirected {
                ["", ""]
            } else {
                [
                    mapping.source_id_field.as_str(),
                    mapping.target_id_field.as_str(),
                ]
            };
            for expr in hop_filters {
                let mut disallowed = false;
                crate::ast::visit_booleans(expr, &mut |b| match b {
                    BooleanExpression::Exists(p)
                        if p.variable.eq_ignore_ascii_case(rel)
                            && !is_endpoint(&p.property, &endpoints) =>
                    {
                        disallowed = true;
                    }
                    BooleanExpression::PatternExists { .. } => disallowed = true,
                    _ => {}
                });
                crate::ast::visit_boolean_values(expr, &mut |v| match v {
                    ValueExpression::Property(p)
                        if p.variable.eq_ignore_ascii_case(rel)
                            && !is_endpoint(&p.property, &endpoints) =>
                    {
                        disallowed = true;
                    }
                    ValueExpression::Variable(name) if name.eq_ignore_ascii_case(rel) => {
                        disallowed = true;
                    }
                    _ => {}
                });
                if disallowed {
                    return false;
                }
            }
        }
        true
    }

    fn excluded_pairs(
        &self,
        ctx: &PlanningContext,
        expr: &BooleanExpression,
        [m, a, c]: [&str; 3],
        first: &Hop,
        second: &Hop,
    ) -> Option<Excluded> {
        let BooleanExpression::Not(inner) = expr else {
            return None;
        };
        if let (
            Some(o1),
            Some(o2),
            BooleanExpression::Comparison {
                left: ValueExpression::Variable(l),
                operator: ComparisonOperator::Equal,
                right: ValueExpression::Variable(r),
            },
        ) = (
            first.edge_occurrence,
            second.edge_occurrence,
            inner.as_ref(),
        ) {
            let matches_pair = (l == o1 && r == o2) || (l == o2 && r == o1);
            if matches_pair {
                if first.has_rel_properties || second.has_rel_properties {
                    return None;
                }
                let dir_from_middle = |hop: &Hop| {
                    if hop.source == m {
                        hop.direction.clone()
                    } else {
                        hop.direction.reversed()
                    }
                };
                return match (dir_from_middle(first), dir_from_middle(second)) {
                    (RelationshipDirection::Outgoing, RelationshipDirection::Incoming)
                    | (RelationshipDirection::Incoming, RelationshipDirection::Outgoing) => {
                        Some(Excluded::SelfLoops)
                    }
                    (RelationshipDirection::Outgoing, RelationshipDirection::Outgoing)
                    | (RelationshipDirection::Incoming, RelationshipDirection::Incoming)
                    | (RelationshipDirection::Undirected, RelationshipDirection::Undirected) => {
                        Some(Excluded::SameFarEnd)
                    }
                    _ => None,
                };
            }
        }
        let variable = |value: &ValueExpression| match value {
            ValueExpression::Property(p)
                if self.id_column(ctx, &p.variable)
                    == Some(qualify_column(&p.variable, &p.property)) =>
            {
                [m, a, c].into_iter().find(|v| *v == p.variable)
            }
            _ => None,
        };
        // The nodes one `x1 = y1 AND x2 = y2` makes equal: all three, or `a` and `c`.
        let same = |expr: &BooleanExpression| {
            let BooleanExpression::And(first, second) = expr else {
                return None;
            };
            let mut equal = Vec::new();
            for expr in [first, second] {
                let BooleanExpression::Comparison {
                    left,
                    operator: ComparisonOperator::Equal,
                    right,
                } = expr.as_ref()
                else {
                    return None;
                };
                let pair = [variable(left)?, variable(right)?];
                if pair[0] != pair[1] {
                    equal.push(pair);
                }
            }
            let joins = |x: &str, y: &str| equal.iter().any(|p| p.contains(&x) && p.contains(&y));
            match equal.len() {
                1 if joins(a, c) => Some(Excluded::SameFarEnd),
                2 if joins(a, m) && joins(m, c) => Some(Excluded::SelfLoops),
                _ => None,
            }
        };
        match inner.as_ref() {
            BooleanExpression::Or(first, second) => {
                let (first, second) = (same(first)?, same(second)?);
                // Self-loops at `m` already have the same far end.
                Some(first.max(second))
            }
            inner => same(inner),
        }
    }

    /// `RETURN count(*)` (or `count(v)` of a pattern variable, never null) over
    /// `(x)-[r1]-(m)-[r2]-(y)`, as `Σ_m n1(m) · n2(m) - s1(m) · s2(m)` without building
    /// any path. `None` (plan as usual) for any other query.
    ///
    /// Applies when every `WHERE` conjunct reads the variables of only one hop, so it can
    /// filter that hop's edges before grouping, and the hops' mean fan-outs at `m` say
    /// there are many more paths than edges (not so for `(i)<--(p)-->(city)`, one city
    /// per person, where grouping only adds work), and the pattern's start is not pinned
    /// to one id (see `start_is_anchored`). When both hops have the same type the
    /// logical planner also requires that they not have the same endpoints; for a directed
    /// chain (`m` the target of one edge and the source of the other) that only excludes
    /// pairs of self-loops at `m`, which `s1` and `s2` count. Endpoints are compared, not
    /// edge ids, so k parallel self-loops exclude k² pairs, as on the join path.
    ///
    /// Two same-type hops that share an end (`(a)-->(m)<--(c)`), or where either hop is
    /// undirected, exclude every pair whose far ends are the same node `x`:
    /// `Σ_x k1(m, x) · k2(m, x)`, where `k1` and `k2` count each hop's edges between `m`
    /// and `x`. Those hops are grouped by both ends instead, which
    /// [`Self::shared_end_weights`] reduces to per-middle counts.
    pub(crate) fn try_build_two_hop_count(
        &self,
        ctx: &mut PlanningContext,
        input: &LogicalOperator,
        projections: &[ProjectionItem],
    ) -> Result<Option<LogicalPlan>> {
        let mut group = None;
        let mut counts = Vec::new();
        for item in projections {
            match &item.expression {
                ValueExpression::Property(p) => {
                    if group.is_some_and(|v| v != p.variable.as_str()) {
                        return Ok(None);
                    }
                    group = Some(p.variable.as_str());
                }
                ValueExpression::AggregateFunction {
                    name,
                    args,
                    distinct: false,
                } if name.eq_ignore_ascii_case("count") => {
                    // Matched node ids are never null.
                    let counted = match args.as_slice() {
                        [ValueExpression::Variable(v)] => v.as_str(),
                        [ValueExpression::Property(p)]
                            if self.id_column(ctx, &p.variable)
                                == Some(qualify_column(&p.variable, &p.property)) =>
                        {
                            p.variable.as_str()
                        }
                        _ => return Ok(None),
                    };
                    counts.push(counted);
                }
                _ => return Ok(None),
            }
        }
        if counts.is_empty() || (group.is_none() && projections.len() != 1) {
            return Ok(None);
        }
        let counted = counts[0];

        let mut predicates = Vec::new();
        let op = strip_filters(input, &mut predicates);
        // `OPTIONAL MATCH (m)-[r2]-(y)` after the first hop: the second hop, planned from
        // the distinct `m`, and its own `WHERE`, which applies before rows are null-extended.
        let mut optional_filters = None;
        let (second, op) = match op {
            LogicalOperator::OptionalMatch {
                input,
                optional,
                keys,
            } if predicates.is_empty() => {
                let mut own = Vec::new();
                let op = strip_filters(optional.as_ref(), &mut own);
                let Some((second, seed)) = Hop::of(op) else {
                    return Ok(None);
                };
                let LogicalOperator::Distinct { input: seed } = seed else {
                    return Ok(None);
                };
                let distinct_middle = matches!(seed.as_ref(), LogicalOperator::Project { projections, .. }
                    if matches!(projections.as_slice(), [ProjectionItem {
                        expression: ValueExpression::Variable(v), ..
                    }] if v == second.source));
                if !distinct_middle || keys.len() != 1 {
                    return Ok(None);
                }
                optional_filters = Some(own);
                let op = strip_filters(input.as_ref(), &mut predicates);
                (second, op)
            }
            op => {
                let Some((second, op)) = Hop::of(op) else {
                    return Ok(None);
                };
                (second, op)
            }
        };
        let Some((first, op)) = Hop::of(op) else {
            return Ok(None);
        };
        let LogicalOperator::ScanByLabel {
            variable: root,
            label: root_label,
            properties: root_properties,
        } = op
        else {
            return Ok(None);
        };
        if first.source != root.as_str()
            || self.start_is_anchored(ctx, root, root_properties, &predicates)
        {
            return Ok(None);
        }
        // The second hop starts from the root (`m` re-rooted) or the first hop's target.
        let middle = second.source;
        let (middle_label, middle_properties) = if middle == root.as_str() {
            (root_label, root_properties)
        } else if middle == first.target {
            let LogicalOperator::Expand {
                target_label,
                target_properties,
                ..
            } = first.op
            else {
                return Err(crate::error::GraphError::internal(
                    "Hop::of matched an Expand",
                ));
            };
            (target_label, target_properties)
        } else {
            return Ok(None);
        };
        let (first_vars, second_vars) = (first.variables(), second.variables());
        // A closing edge (cycle) or a relationship bound twice is not a free second hop.
        if first_vars.contains(second.target)
            || second.relationship.is_some_and(|r| first_vars.contains(r))
            || first.relationship.is_some_and(|r| second_vars.contains(r))
        {
            return Ok(None);
        }
        if counts
            .iter()
            .any(|v| *v != "*" && !first_vars.contains(v) && !second_vars.contains(v))
        {
            return Ok(None);
        }
        if let Some(group) = group {
            // Re-rooting must not multiply duplicate middle-node rows. The node index
            // proves uniqueness; estimated distinct counts do not.
            if optional_filters.is_some()
                || ![middle, first.other(middle), second.other(middle)].contains(&group)
                || self
                    .adjacency
                    .as_ref()
                    .and_then(|a| a.nodes(middle_label))
                    .is_none()
                || counts
                    .iter()
                    .any(|v| *v != "*" && self.id_column(ctx, v).is_none())
            {
                return Ok(None);
            }
            if group != middle {
                let Some(mapping) = ctx
                    .analysis
                    .var_to_label
                    .get(group)
                    .and_then(|label| self.config.get_node_mapping(label))
                else {
                    return Ok(None);
                };
                let bound =
                    |properties: &std::collections::HashMap<String, crate::ast::PropertyValue>| {
                        properties
                            .keys()
                            .any(|key| key.eq_ignore_ascii_case(&mapping.id_field))
                    };
                let inline_id = if group == root {
                    bound(root_properties)
                } else {
                    [first.op, second.op].iter().any(|hop| {
                        matches!(hop,
                        LogicalOperator::Expand { target_variable, target_properties, .. }
                            if target_variable == group && bound(target_properties))
                    })
                };
                if inline_id {
                    return Ok(None);
                }
            }
        }
        // Grouping pays off only when paths through `m` outnumber the edges grouped there:
        // at least twice, by mean fan-out. Without statistics, keep the join plan.
        let fan_out = |hop: &Hop| self.fan_out.as_ref().and_then(|f| hop.fan_out(f, middle));
        let (Some(d1), Some(d2)) = (fan_out(&first), fan_out(&second)) else {
            return Ok(None);
        };
        if d1 * d2 < 2.0 * (d1 + d2) {
            return Ok(None);
        }
        let ids = [middle, first.other(middle), second.other(middle)]
            .map(|variable| self.id_column(ctx, variable));
        let [Some(middle_id), Some(first_other), Some(second_other)] = ids else {
            return Ok(None);
        };

        let ends = [middle, first.other(middle), second.other(middle)];
        let (mut middle_filter, mut first_filter, mut second_filter) = (vec![], vec![], vec![]);
        // The correction the distinct-edges predicate needs: self-loops for a directed
        // chain, pairs with the same far end for hops that share an end or are undirected.
        let (mut self_loops, mut shared_end) = (false, false);
        // Variables the kept filters read: a relationship no filter reads needs no edge.
        let mut read = HashSet::new();
        for predicate in predicates {
            // A bound outer id can start a selective walk; counting the opposite hop
            // across the graph was 2.5x slower in the selective benchmark.
            if group.is_some_and(|g| g != middle && self.binds_id(ctx, g, predicate)) {
                return Ok(None);
            }
            if let Some(excluded) = self.excluded_pairs(ctx, predicate, ends, &first, &second) {
                match excluded {
                    Excluded::SelfLoops => self_loops = true,
                    Excluded::SameFarEnd => shared_end = true,
                }
                continue;
            }
            let mut names = HashSet::new();
            if referenced(predicate, &mut names).is_none() {
                return Ok(None);
            }
            if names.iter().all(|&n| n == middle) {
                middle_filter.push(predicate.clone());
            } else if names.iter().all(|&n| first_vars.contains(n)) {
                first_filter.push(predicate.clone());
            } else if names.iter().all(|&n| second_vars.contains(n)) {
                second_filter.push(predicate.clone());
            } else {
                return Ok(None);
            }
            read.extend(names);
        }
        // The optional hop's own conditions filter its edges, `m` included: a middle node
        // they reject keeps its rows, null-extended.
        for predicate in optional_filters.iter().flatten() {
            let mut names = HashSet::new();
            if referenced(predicate, &mut names).is_none()
                || !names.iter().all(|&n| second_vars.contains(n))
            {
                return Ok(None);
            }
            second_filter.push((*predicate).clone());
            read.extend(names);
        }
        // The distinct-edges predicate became the self-loop/shared-end correction above.
        // Those corrections assume parallel edges between the same endpoints pass or fail
        // together: non-endpoint relationship properties can split them, and endpoint
        // properties can split opposite-direction undirected edges. For directed chains
        // (`self_loops` without `shared_end`, ungrouped or grouped by `middle`), we can
        // still keep the two-hop count rewrite by intersecting passing self-loop edge
        // occurrences directly.
        let indistinguishable = !(self_loops || shared_end)
            || self.parallel_edges_indistinguishable(
                [&first, &second],
                [&first_filter, &second_filter],
            );
        let exact_self_loop_overlap = !indistinguishable
            && self_loops
            && !shared_end
            && group.is_none_or(|g| g == middle)
            && first.edge_occurrence.is_some()
            && second.edge_occurrence.is_some();
        if !indistinguishable && !exact_self_loop_overlap {
            return Ok(None);
        }
        // Edge identity is needed only by a filter on the relationship; an unread one is left
        // unbound, and the CSR does not fetch its edge rows.
        let bound = |relationship: Option<&str>| {
            relationship
                .filter(|r| read.contains(*r))
                .map(str::to_string)
        };

        // Each hop is re-rooted at `m`, after the filters on `m` alone, so that on the CSR
        // it reads `m`'s neighbours in one direction and can count them in place.
        let from_middle = |hop: &Hop, predicates: Vec<BooleanExpression>| {
            let LogicalOperator::Expand {
                target_label,
                relationship_types,
                direction,
                relationship_variable,
                properties,
                target_properties,
                ..
            } = hop.op
            else {
                return Err(crate::error::GraphError::internal(
                    "Hop::of matched an Expand",
                ));
            };
            let (other_label, other_properties, direction) = if hop.source == middle {
                (target_label, target_properties, direction.clone())
            } else {
                // Only the first hop ends at `m`, and its source is then the root.
                (root_label, root_properties, direction.reversed())
            };
            let scan = LogicalOperator::ScanByLabel {
                variable: middle.to_string(),
                label: middle_label.clone(),
                properties: middle_properties.clone(),
            };
            let expand = LogicalOperator::Expand {
                input: Box::new(wrap_filter(scan, middle_filter.clone())),
                source_variable: middle.to_string(),
                target_variable: hop.other(middle).to_string(),
                target_label: other_label.clone(),
                relationship_types: relationship_types.clone(),
                direction,
                relationship_variable: bound(relationship_variable.as_deref()),
                properties: properties.clone(),
                target_properties: other_properties.clone(),
                edge_occurrence: exact_self_loop_overlap
                    .then(|| hop.edge_occurrence.map(str::to_string))
                    .flatten(),
            };
            Ok(wrap_filter(expand, predicates))
        };
        // Built in the original order, so each hop takes the same relationship instance.
        let first_plan = self.build_operator(ctx, &from_middle(&first, first_filter)?)?;
        let second_plan = self.build_operator(ctx, &from_middle(&second, second_filter)?)?;
        if let Some(group) = group.filter(|g| *g != middle) {
            let hops = if group == first.other(middle) {
                [
                    (first_plan, first_other.as_str()),
                    (second_plan, second_other.as_str()),
                ]
            } else {
                [
                    (second_plan, second_other.as_str()),
                    (first_plan, first_other.as_str()),
                ]
            };
            let excluded = if shared_end {
                Some(Excluded::SameFarEnd)
            } else if self_loops {
                Some(Excluded::SelfLoops)
            } else {
                None
            };
            let weights = self.outer_hop_weights(hops, &middle_id, excluded)?;
            return self
                .project_path_weights(ctx, weights, projections)
                .map(Some);
        }
        let item = &projections[0];
        let output = item.alias.as_ref().map_or_else(
            || super::super::expression::to_cypher_column_name(&item.expression),
            |alias| alias.to_lowercase(),
        );
        if shared_end {
            let weights = self.shared_end_weights(
                [
                    (first_plan, first_other.as_str()),
                    (second_plan, second_other.as_str()),
                ],
                &middle_id,
            )?;
            if group.is_some() {
                return self
                    .project_middle_weights(ctx, weights, middle, &middle_id, projections)
                    .map(Some);
            }
            return self
                .sum_ungrouped_paths(
                    LogicalPlanBuilder::from(weights),
                    unqualified_col("__paths"),
                    &output,
                )
                .map(Some);
        }

        let exact_overlap = if exact_self_loop_overlap {
            let (Some(occ1), Some(occ2)) = (first.edge_occurrence, second.edge_occurrence) else {
                return Ok(None);
            };
            let s1 = LogicalPlanBuilder::from(first_plan.clone())
                .filter(unqualified_col(&first_other).eq(unqualified_col(&middle_id)))?
                .project(vec![
                    unqualified_col(&middle_id).alias("__sm1"),
                    unqualified_col(occ1).alias("__so1"),
                ])?
                .build()?;
            let s2 = LogicalPlanBuilder::from(second_plan.clone())
                .filter(unqualified_col(&second_other).eq(unqualified_col(&middle_id)))?
                .project(vec![
                    unqualified_col(&middle_id).alias("__sm2"),
                    unqualified_col(occ2).alias("__so2"),
                ])?
                .build()?;
            Some(
                LogicalPlanBuilder::from(s1)
                    .join(
                        s2,
                        JoinType::Inner,
                        (vec!["__sm1", "__so1"], vec!["__sm2", "__so2"]),
                        None,
                    )?
                    .aggregate(
                        vec![unqualified_col("__sm1").alias("__mb")],
                        vec![count(lit(1)).alias("__sb")],
                    )?
                    .build()?,
            )
        } else {
            None
        };

        let simple_loops = self_loops && !exact_self_loop_overlap;
        let first_plan = self.hop_counts(first_plan, &middle_id, &first_other, 1, simple_loops)?;
        let second_plan =
            self.hop_counts(second_plan, &middle_id, &second_other, 2, simple_loops)?;

        // A middle node without an optional match still has one row per first-hop edge,
        // with nulls that `count` of an optional variable skips.
        let (join, second_count) = match optional_filters {
            None => (JoinType::Inner, unqualified_col("__n2")),
            Some(_) => {
                let skips_nulls = counted != middle && second_vars.contains(counted);
                let unmatched = lit(if skips_nulls { 0_i64 } else { 1_i64 });
                (
                    JoinType::Left,
                    coalesce(vec![unqualified_col("__n2"), unmatched]),
                )
            }
        };
        let mut paths = unqualified_col("__n1") * second_count;
        let mut joined = LogicalPlanBuilder::from(first_plan).join(
            second_plan,
            join,
            (vec!["__m1"], vec!["__m2"]),
            None,
        )?;
        if let Some(overlap) = exact_overlap {
            joined = joined.join(overlap, JoinType::Left, (vec!["__m1"], vec!["__mb"]), None)?;
            paths = paths - coalesce(vec![unqualified_col("__sb"), lit(0_i64)]);
        } else if self_loops {
            let excluded = when(
                unqualified_col("__s1")
                    .gt(lit(0_i64))
                    .and(unqualified_col("__s2").gt(lit(0_i64))),
                unqualified_col("__s1"),
            )
            .otherwise(lit(0_i64))?;
            paths = paths - excluded;
        }
        if group.is_some() {
            let weights = joined
                .project(vec![
                    unqualified_col("__m1").alias(&middle_id),
                    paths.alias("__paths"),
                ])?
                .build()?;
            return self
                .project_middle_weights(ctx, weights, middle, &middle_id, projections)
                .map(Some);
        }
        self.sum_ungrouped_paths(joined, paths, &output).map(Some)
    }

    fn sum_ungrouped_paths(
        &self,
        input: LogicalPlanBuilder,
        paths: Expr,
        output: &str,
    ) -> Result<LogicalPlan> {
        input
            .aggregate(Vec::<Expr>::new(), vec![sum(paths).alias("__paths")])?
            .project(vec![
                coalesce(vec![unqualified_col("__paths"), lit(0_i64)]).alias(output)
            ])?
            .build()
            .map_err(|e| self.plan_error("Failed to build two-hop count", e))
    }

    /// Count one filtered hop per middle id, lowered directly to CSR degrees when eligible.
    fn hop_counts(
        &self,
        plan: LogicalPlan,
        middle: &str,
        other: &str,
        side: usize,
        loops: bool,
    ) -> Result<LogicalPlan> {
        let (paths, self_loops) = (format!("__n{side}"), format!("__s{side}"));
        let middle_alias = format!("__m{side}");
        if self.adjacency.is_some() {
            if let Some(degrees) = CsrExpandNode::degrees_plan(
                &plan,
                middle,
                &middle_alias,
                &paths,
                &self_loops,
                loops,
            ) {
                return Ok(degrees);
            }
        }
        let mut aggregates = vec![count(lit(1)).alias(&paths)];
        if loops {
            aggregates.push(
                sum(when(
                    unqualified_col(other).eq(unqualified_col(middle)),
                    lit(1_i64),
                )
                .otherwise(lit(0_i64))?)
                .alias(&self_loops),
            );
        }
        LogicalPlanBuilder::from(plan)
            .aggregate(
                vec![unqualified_col(middle).alias(middle_alias)],
                aggregates,
            )?
            .build()
            .map_err(|e| self.plan_error("Failed to count a hop per node", e))
    }

    /// Retain the grouped endpoint's rows, weighted by valid continuations of each edge.
    fn outer_hop_weights(
        &self,
        hops: [(LogicalPlan, &str); 2],
        middle: &str,
        excluded: Option<Excluded>,
    ) -> Result<LogicalPlan> {
        let [(first, endpoint), (second, opposite)] = hops;
        let column = |name: &str| col(Column::new_unqualified(name));
        let mut columns: Vec<_> = first
            .schema()
            .fields()
            .iter()
            .map(|f| column(f.name()))
            .collect();
        let correction = if excluded == Some(Excluded::SameFarEnd) {
            Some(
                LogicalPlanBuilder::from(second.clone())
                    .aggregate(
                        vec![column(middle).alias("__cm"), column(opposite).alias("__cx")],
                        vec![count(lit(1)).alias("__excluded")],
                    )?
                    .build()?,
            )
        } else {
            None
        };
        let counts = self.hop_counts(
            second,
            middle,
            opposite,
            2,
            excluded == Some(Excluded::SelfLoops),
        )?;
        let mut joined = LogicalPlanBuilder::from(first).join(
            counts,
            JoinType::Inner,
            (vec![middle], vec!["__m2"]),
            None,
        )?;
        let mut weight = column("__n2");
        if let Some(correction) = correction {
            joined = joined.join(
                correction,
                JoinType::Left,
                (vec![middle, endpoint], vec!["__cm", "__cx"]),
                None,
            )?;
            weight = weight
                - when(column("__excluded").gt(lit(0_i64)), lit(1_i64)).otherwise(lit(0_i64))?;
        } else if excluded == Some(Excluded::SelfLoops) {
            weight = weight
                - when(
                    column(endpoint)
                        .eq(column(middle))
                        .and(column("__s2").gt(lit(0_i64))),
                    lit(1_i64),
                )
                .otherwise(lit(0_i64))?;
        }
        columns.push(weight.alias("__paths"));
        joined
            .project(columns)?
            .build()
            .map_err(|e| self.plan_error("Failed to weight a hop", e))
    }

    /// Fetch grouping properties once per middle node before merging equal values.
    fn project_middle_weights(
        &self,
        ctx: &PlanningContext,
        mut plan: LogicalPlan,
        middle: &str,
        middle_id: &str,
        projections: &[ProjectionItem],
    ) -> Result<LogicalPlan> {
        let label = &ctx.analysis.var_to_label[middle];
        // Eligibility already required this index, which proves middle ids unique.
        let rows = self
            .adjacency
            .as_ref()
            .and_then(|adjacency| adjacency.nodes(label))
            .ok_or_else(|| crate::error::GraphError::internal("eligibility required a node index"))?
            .clone();
        let mut wanted: Vec<(String, String)> = Vec::new();
        for item in projections {
            if let ValueExpression::Property(p) = &item.expression {
                let name = qualify_column(&p.variable, &p.property);
                if name != middle_id && !wanted.iter().any(|(n, _)| *n == name) {
                    let field = rows
                        .schema()
                        .fields()
                        .iter()
                        .find(|f| f.name().eq_ignore_ascii_case(&p.property))
                        .ok_or_else(|| self.plan_error("Unknown grouping property", &p.property))?;
                    wanted.push((name, field.name().clone()));
                }
            }
        }
        if !wanted.is_empty() {
            plan = LogicalPlan::Extension(Extension {
                node: std::sync::Arc::new(NodeLookupNode::try_new(
                    plan,
                    middle_id.to_string(),
                    middle.to_string(),
                    rows,
                    &wanted,
                )?),
            });
        }
        self.project_path_weights(ctx, plan, projections)
    }

    /// Restore the original grouping and aliases, replacing each row count by a sum.
    fn project_path_weights(
        &self,
        ctx: &PlanningContext,
        plan: LogicalPlan,
        projections: &[ProjectionItem],
    ) -> Result<LogicalPlan> {
        let plan = LogicalPlanBuilder::from(plan)
            // A group with no valid inner-match paths must disappear, not count as zero.
            .filter(col("__paths").gt(lit(0_i64)))?
            .build()?;
        let projections: Vec<_> = projections
            .iter()
            .map(|p| {
                if matches!(&p.expression, ValueExpression::AggregateFunction { .. }) {
                    ProjectionItem {
                        expression: ValueExpression::AggregateFunction {
                            name: "sum".to_string(),
                            args: vec![ValueExpression::Variable("__paths".to_string())],
                            distinct: false,
                        },
                        alias: Some(p.alias.clone().unwrap_or_else(|| {
                            super::super::expression::to_cypher_column_name(&p.expression)
                        })),
                    }
                } else {
                    p.clone()
                }
            })
            .collect();
        self.build_project_with_aggregates(ctx, plan, &projections, &[])
    }

    /// The two-hop count for same-type hops that share an end `m`, from each hop's rows
    /// (`m`'s id column `middle_id`, the far end's id column): `Σ_m n1(m) · n2(m) - c(m)`,
    /// where `c(m) = Σ_x k1(m, x) · k2(m, x)` counts the excluded pairs, whose two edges
    /// join `m` to the same `x`. Both hops' rows go through one grouping by `(m, x)` and
    /// one by `m`, so the work still follows the edges.
    fn shared_end_weights(
        &self,
        hops: [(LogicalPlan, &str); 2],
        middle_id: &str,
    ) -> Result<LogicalPlan> {
        let column = |name: &str| col(Column::new_unqualified(name));
        // One row per edge, marked with the hop it belongs to.
        let side = |plan: LogicalPlan, other: &str, marks: [i64; 2]| {
            LogicalPlanBuilder::from(plan)
                .project(vec![
                    column(middle_id).alias("__m"),
                    column(other).alias("__x"),
                    lit(marks[0]).alias("__k1"),
                    lit(marks[1]).alias("__k2"),
                ])?
                .build()
        };
        let [(first, first_other), (second, second_other)] = hops;
        let pairs = when(
            column("__k1")
                .gt(lit(0_i64))
                .and(column("__k2").gt(lit(0_i64))),
            column("__k1"),
        )
        .otherwise(lit(0_i64))?
        .alias("__c");
        LogicalPlanBuilder::from(side(first, first_other, [1, 0])?)
            .union(side(second, second_other, [0, 1])?)?
            .aggregate(
                vec![column("__m"), column("__x")],
                vec![
                    sum(column("__k1")).alias("__k1"),
                    sum(column("__k2")).alias("__k2"),
                ],
            )?
            .aggregate(
                vec![column("__m")],
                vec![
                    sum(column("__k1")).alias("__n1"),
                    sum(column("__k2")).alias("__n2"),
                    sum(pairs).alias("__c"),
                ],
            )?
            .project(vec![
                column("__m").alias(middle_id),
                (column("__n1") * column("__n2") - column("__c")).alias("__paths"),
            ])?
            .build()
            .map_err(|e| self.plan_error("Failed to build two-hop count", e))
    }
}

impl DataFusionPlanner {
    /// `RETURN m.name, count(x)` (or `count(*)`) over `(x)-[r]->(m)...`, where nothing else
    /// reads `x` or `r`: on the CSR, count each `m`'s neighbours `x` once (`n(m)`, in place,
    /// via [`crate::csr_expand::CsrExpandNode::degrees_plan`]), plan the rest of the pattern from `m`, and sum `n(m)` over
    /// its rows. The hop's edges are read once to count them, rather than carried, one row
    /// each, through the rest of the pattern and into the aggregate (eager aggregation,
    /// as in [`Self::try_build_two_hop_count`]). `None` (plan as usual) for any other query.
    ///
    /// `x` may sit anywhere in the planned chain, since the start order may not begin
    /// there: at the root, the rest is planned from `m` and joins the counts on `m`'s id;
    /// at a hop's target, the rest is every other hop as planned, and `x` is counted on
    /// each of its rows, so a selective start still bounds the work.
    ///
    /// Applies when neither `x` nor the plan's start is pinned to one id, the hop's mean fan-out at `m` is at least
    /// two, every aggregate is a plain count of rows, and the group keys are properties or
    /// variables other than `x` and `r`. `WHERE` conjuncts over `x` alone filter the counted neighbours; any
    /// other conjunct that reads `x` or `r` keeps the usual plan.
    pub(crate) fn try_build_root_hop_count(
        &self,
        ctx: &mut PlanningContext,
        input: &LogicalOperator,
        projections: &[ProjectionItem],
    ) -> Result<Option<LogicalPlan>> {
        if self.adjacency.is_none() {
            return Ok(None);
        }
        let mut predicates = Vec::new();
        let mut op = strip_filters(input, &mut predicates);
        // The pattern's hops, last first, down to the one from the root.
        let mut hops = vec![op];
        while let LogicalOperator::Expand { input, .. } = op {
            if matches!(input.as_ref(), LogicalOperator::ScanByLabel { .. }) {
                break;
            }
            op = input;
            hops.push(op);
        }
        let Some((_, root_op)) = Hop::of(op) else {
            return Ok(None);
        };
        let LogicalOperator::ScanByLabel {
            variable: root,
            label: root_label,
            properties: root_properties,
        } = root_op
        else {
            return Ok(None);
        };
        if self.start_is_anchored(ctx, root, root_properties, &predicates) {
            return Ok(None);
        }
        // The counted node `x` is the root, through the hop from it, or the target of any
        // hop, through that hop: the start-order code may have put it at either end, or
        // between. `hops` is last first, so `n - 1` is the hop from the root.
        let n = hops.len();
        let picks = std::iter::once((n - 1, true)).chain((0..n).map(|k| (k, false)));
        for (k, at_root) in picks {
            let Some((hop, _)) = Hop::of(hops[k]) else {
                return Ok(None);
            };
            let LogicalOperator::Expand {
                target_label,
                relationship_types,
                direction,
                properties,
                target_properties,
                ..
            } = hop.op
            else {
                return Err(crate::error::GraphError::internal(
                    "Hop::of matched an Expand",
                ));
            };
            let (x, m) = if at_root {
                (root.as_str(), hop.target)
            } else {
                (hop.target, hop.source)
            };
            if x == m {
                continue;
            }
            if !at_root && self.start_is_anchored(ctx, x, target_properties, &predicates) {
                continue;
            }
            let hidden: HashSet<&str> = [x].into_iter().chain(hop.relationship).collect();
            // `x` and `r` appear in no other hop.
            let mut shared = false;
            for (i, other) in hops.iter().enumerate() {
                let LogicalOperator::Expand {
                    source_variable,
                    target_variable,
                    relationship_variable,
                    ..
                } = other
                else {
                    return Ok(None);
                };
                let names = [
                    Some(source_variable),
                    Some(target_variable),
                    relationship_variable.as_ref(),
                ];
                shared |= i != k
                    && names
                        .into_iter()
                        .flatten()
                        .any(|n| hidden.contains(n.as_str()));
            }
            if shared || hop.edge_occurrence.is_some() {
                continue;
            }
            let Some((far, rest)) =
                self.count_only(ctx, x, &hidden, projections, &predicates, false)
            else {
                continue;
            };
            let fan_out = self.fan_out.as_ref().and_then(|f| hop.fan_out(f, m));
            if !fan_out.is_some_and(|d| d >= 2.0) {
                continue;
            }
            let Some(middle_id) = self.id_column(ctx, m) else {
                continue;
            };
            // The rest of the pattern is every other hop: from `m` when `x` was the root,
            // and from the planned start otherwise.
            let mut rest_op = if at_root {
                LogicalOperator::ScanByLabel {
                    variable: m.to_string(),
                    label: target_label.clone(),
                    properties: target_properties.clone(),
                }
            } else {
                root_op.clone()
            };
            for (i, hop) in hops.iter().enumerate().rev() {
                if i == k {
                    continue;
                }
                let mut hop = (*hop).clone();
                if let LogicalOperator::Expand { input, .. } = &mut hop {
                    **input = rest_op;
                }
                rest_op = hop;
            }
            let toward_x = |input: LogicalOperator| LogicalOperator::Expand {
                input: Box::new(input),
                source_variable: m.to_string(),
                target_variable: x.to_string(),
                target_label: if at_root { root_label } else { target_label }.clone(),
                relationship_types: relationship_types.clone(),
                direction: if at_root {
                    direction.reversed()
                } else {
                    direction.clone()
                },
                relationship_variable: None,
                properties: properties.clone(),
                target_properties: if at_root {
                    root_properties
                } else {
                    target_properties
                }
                .clone(),
                edge_occurrence: None,
            };
            let counted = if at_root {
                // The usual plan would start at `x`: count each `m`'s `x` once, plan the
                // rest from `m`, and join the counts on `m`'s id. Built in the original
                // order, so each hop takes the same relationship instance.
                let scan = LogicalOperator::ScanByLabel {
                    variable: m.to_string(),
                    label: target_label.clone(),
                    properties: target_properties.clone(),
                };
                let hop_plan = self.build_operator(ctx, &wrap_filter(toward_x(scan), far))?;
                let rest_plan = self.build_operator(ctx, &wrap_filter(rest_op, rest))?;
                let degrees = self.hop_counts(hop_plan, &middle_id, "", 0, false)?;
                LogicalPlanBuilder::from(rest_plan)
                    .join(
                        degrees,
                        JoinType::Inner,
                        (vec![middle_id.as_str()], vec!["__m0"]),
                        None,
                    )?
                    .build()
                    .map_err(|e| self.plan_error("Failed to join a hop's counts", e))?
            } else {
                // The planned start comes first, often a selective one: count `x` on each
                // row the rest reaches, so no `m` the walk misses is counted.
                let saved = ctx.relationship_instance_idx.clone();
                let hop = toward_x(wrap_filter(rest_op, rest));
                let hop_plan = self.build_operator(ctx, &wrap_filter(hop, far))?;
                let Some(plan) = CsrExpandNode::degrees_on_rows(&hop_plan, "__n0", "__s0") else {
                    ctx.relationship_instance_idx = saved;
                    continue;
                };
                plan
            };
            return self.sum_hop_counts(ctx, counted, projections).map(Some);
        }
        Ok(None)
    }

    /// Count the final optional target on each input row. The existing outer expansion
    /// has already applied the clause's own filters and ruled out shared targets.
    pub(super) fn try_sum_optional_degrees(
        &self,
        ctx: &mut PlanningContext,
        input: &LogicalOperator,
        plan: &LogicalPlan,
        projections: &[ProjectionItem],
    ) -> Result<Option<LogicalPlan>> {
        let LogicalOperator::OptionalMatch { optional, .. } = input else {
            return Ok(None);
        };
        let hop = match optional.as_ref() {
            LogicalOperator::Filter { input, .. } => input.as_ref(),
            other => other,
        };
        let Some((hop, _)) = Hop::of(hop) else {
            return Ok(None);
        };
        let hidden = [hop.target].into_iter().chain(hop.relationship).collect();
        if self
            .count_only(ctx, hop.target, &hidden, projections, &[], true)
            .is_none()
        {
            return Ok(None);
        }
        let Some(counted) = CsrExpandNode::degrees_on_rows(plan, "__n0", "__s0") else {
            return Ok(None);
        };
        self.sum_hop_counts(ctx, counted, projections).map(Some)
    }

    /// The `WHERE` conjuncts over `x` alone and the rest, when the projections are group
    /// keys that don't read `hidden` (`x` and its relationship) and plain counts of `x` or
    /// rows; `None` when anything else reads `x` or the relationship.
    fn count_only(
        &self,
        ctx: &PlanningContext,
        x: &str,
        hidden: &HashSet<&str>,
        projections: &[ProjectionItem],
        predicates: &[&BooleanExpression],
        outer: bool,
    ) -> Option<(Vec<BooleanExpression>, Vec<BooleanExpression>)> {
        // An unmatched optional row contributes one to count(*) and zero to count(x).
        let counted = |v: &str| v == x || (!outer && v == "*");
        let is_hidden = |v: &str| hidden.iter().any(|name| name.eq_ignore_case(v));
        let mut counts = false;
        for p in projections {
            match &p.expression {
                ValueExpression::AggregateFunction {
                    name,
                    args,
                    distinct: false,
                } if name.eq_ignore_ascii_case("count") => match args.as_slice() {
                    [ValueExpression::Variable(v)] if counted(v) => counts = true,
                    // `count(x)` of a node arrives as `count(x.id)`, non-null on matched rows.
                    [ValueExpression::Property(p)]
                        if p.variable == x
                            && self.id_column(ctx, x) == Some(qualify_column(x, &p.property)) =>
                    {
                        counts = true
                    }
                    _ => return None,
                },
                ValueExpression::Property(p) if !is_hidden(&p.variable) => {}
                ValueExpression::Variable(v) if !is_hidden(v) => {}
                _ => return None,
            }
        }
        if !counts {
            return None;
        }
        let (mut far, mut rest) = (vec![], vec![]);
        for &predicate in predicates {
            let mut names = HashSet::new();
            referenced(predicate, &mut names)?;
            if names.iter().all(|&n| n == x) {
                far.push(predicate.clone());
            } else if names.iter().any(|n| is_hidden(n)) {
                return None;
            } else {
                rest.push(predicate.clone());
            }
        }
        Some((far, rest))
    }

    /// `counted`, rows each carrying a count of neighbours `__n0`, aggregated with that
    /// count's sum in place of each count of rows.
    fn sum_hop_counts(
        &self,
        ctx: &mut PlanningContext,
        counted: LogicalPlan,
        projections: &[ProjectionItem],
    ) -> Result<LogicalPlan> {
        // Each count of rows becomes the sum of the counted neighbours, 0 over no rows.
        let summed = ValueExpression::ScalarFunction {
            name: "coalesce".to_string(),
            args: vec![
                ValueExpression::AggregateFunction {
                    name: "sum".to_string(),
                    args: vec![ValueExpression::Variable("__n0".to_string())],
                    distinct: false,
                },
                ValueExpression::Literal(crate::ast::PropertyValue::Integer(0)),
            ],
        };
        let projections: Vec<ProjectionItem> = projections
            .iter()
            .map(|p| match &p.expression {
                ValueExpression::AggregateFunction { .. } => ProjectionItem {
                    expression: summed.clone(),
                    alias: Some(p.alias.clone().unwrap_or_else(|| {
                        super::super::expression::to_cypher_column_name(&p.expression)
                    })),
                },
                _ => p.clone(),
            })
            .collect();
        self.build_project_with_aggregates(ctx, counted, &projections, &[])
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};

    use crate::{CypherEngine, EngineSource, GraphConfig};

    fn batch(columns: &[(&str, Vec<i64>)]) -> RecordBatch {
        let fields = columns
            .iter()
            .map(|(name, _)| Field::new(*name, DataType::Int64, false))
            .collect::<Vec<_>>();
        let arrays = columns
            .iter()
            .map(|(_, values)| Arc::new(Int64Array::from(values.clone())) as _)
            .collect();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
    }

    fn edges(pairs: &[(i64, i64)]) -> RecordBatch {
        batch(&[
            ("src", pairs.iter().map(|p| p.0).collect()),
            ("dst", pairs.iter().map(|p| p.1).collect()),
        ])
    }

    /// An engine over Persons 1–4 (ages 10, 30, 60, 40) and the given edges. Each type
    /// also gets a dense block of 50 edges between other nodes, which adds no two-hop
    /// path but gives the mean fan-out at which the rewrite pays off; `LIVES_IN` has one
    /// edge per person, so a hop over it never does.
    async fn engine(follows: &[(i64, i64)], likes: &[(i64, i64)], use_csr: bool) -> CypherEngine {
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .rel_table("FOLLOWS", "Person", "Person", "src", "dst")
            .rel_table("LIKES", "Person", "Person", "src", "dst")
            .rel_table("LIVES_IN", "Person", "Person", "src", "dst")
            .build()
            .unwrap();
        let mut ids = vec![1, 2, 3, 4];
        let mut ages = vec![10, 30, 60, 40];
        ids.extend(10..50);
        ages.extend(10..50);
        let dense = |from: i64, to: i64| (0..50).map(move |i| (from + i % 5, to + i / 10));
        let follows: Vec<_> = follows.iter().copied().chain(dense(10, 20)).collect();
        let likes: Vec<_> = likes.iter().copied().chain(dense(30, 40)).collect();
        let lives_in: Vec<_> = (1..50).map(|i| (i, 1)).collect();
        let sources = HashMap::from([
            (
                "Person".to_string(),
                EngineSource::Arrow(batch(&[("id", ids), ("age", ages)])),
            ),
            ("FOLLOWS".to_string(), EngineSource::Arrow(edges(&follows))),
            ("LIKES".to_string(), EngineSource::Arrow(edges(&likes))),
            (
                "LIVES_IN".to_string(),
                EngineSource::Arrow(edges(&lives_in)),
            ),
        ]);
        CypherEngine::new(config, sources, use_csr).await.unwrap()
    }

    /// The count from `query`, checking it uses the rewrite, equals the join plan's (forced
    /// by `+ 0`, which the rewrite does not match), and is the same with the CSR.
    async fn count(follows: &[(i64, i64)], likes: &[(i64, i64)], query: &str) -> i64 {
        let close = query.find("count(").unwrap()
            + query[query.find("count(").unwrap()..].find(')').unwrap()
            + 1;
        let join = format!("{} + 0{}", &query[..close], &query[close..]);
        let mut counts = Vec::new();
        for use_csr in [false, true] {
            let engine = engine(follows, likes, use_csr).await;
            for (q, rewritten) in [(query, true), (join.as_str(), false)] {
                let plan = engine.explain(q, HashMap::new()).await.unwrap();
                assert_eq!(plan.contains("__paths"), rewritten, "{plan}");
                let result = engine.execute(q, HashMap::new()).await.unwrap();
                let column = result.column(0).as_any().downcast_ref::<Int64Array>();
                counts.push(column.unwrap().value(0));
            }
        }
        assert!(counts.iter().all(|c| *c == counts[0]), "{counts:?}");
        counts[0]
    }

    const CHAIN: &str =
        "MATCH (a:Person)-[r1:FOLLOWS]->(b:Person)-[r2:FOLLOWS]->(c:Person) RETURN count(*) AS n";

    #[tokio::test]
    async fn self_loops_at_the_middle_node() {
        // in(2) × out(2) = 4 includes the self-loop paired with itself.
        assert_eq!(count(&[(1, 2), (2, 3), (2, 2)], &[], CHAIN).await, 3);
        // Physical edge IDs are compared, so two parallel self-loops still form two
        // valid trails: (r1, r2) and (r2, r1).
        assert_eq!(count(&[(2, 2), (2, 2)], &[], CHAIN).await, 2);
        assert_eq!(
            count(&[(1, 2), (2, 3), (2, 2), (2, 2)], &[], CHAIN).await,
            7
        );
        // Parallel edges between different nodes count like any others.
        assert_eq!(
            count(&[(1, 2), (1, 2), (2, 3), (2, 3)], &[], CHAIN).await,
            4
        );
        // No paths at all is 0, not null.
        assert_eq!(count(&[(1, 2)], &[], CHAIN).await, 0);
    }

    #[tokio::test]
    async fn filters_decide_which_self_loops_are_subtracted() {
        let follows = [(1, 2), (2, 3), (2, 2), (3, 3), (3, 4)];
        // The self-loop at 2 fails `c.age > 50` (2 is 30), so nothing is subtracted for it.
        let query = CHAIN.replace("RETURN", "WHERE c.age > 50 RETURN");
        assert_eq!(count(&follows, &[], &query).await, 3);
        // q9's filters, which re-root the pattern at b.
        let query = CHAIN.replace("RETURN", "WHERE b.age < 50 AND c.age > 25 RETURN");
        assert_eq!(count(&follows, &[], &query).await, 3);
        let query = CHAIN.replace("RETURN", "WHERE a.age < b.age AND r2.src <> 4 RETURN");
        assert_eq!(count(&follows, &[], &query).await, 4);
    }

    #[tokio::test]
    async fn only_relationships_a_filter_reads_fetch_edges() {
        let engine = engine(&[(1, 2), (2, 3)], &[], true).await;
        let plan = engine.explain(CHAIN, HashMap::new()).await.unwrap();
        assert!(
            plan.contains("__paths") && !plan.contains("edge="),
            "{plan}"
        );
        let query = CHAIN.replace("RETURN", "WHERE r2.src <> 4 RETURN");
        let plan = engine.explain(&query, HashMap::new()).await.unwrap();
        assert_eq!(plan.matches("edge=").count(), 2, "{plan}");
    }

    #[tokio::test]
    async fn csr_hops_count_degrees_in_place() {
        // Edges to and from 99, which has no Person row, match nothing on either path.
        let dangling = [(1, 2), (2, 3), (2, 99), (99, 2), (2, 2)];
        assert_eq!(count(&dangling, &[], CHAIN).await, 3);
        let engine = engine(&dangling, &[], true).await;
        for (filter, degrees) in [
            ("", 2),
            // Filters on the far ends and the middle node count in place.
            ("WHERE b.age < 50 AND c.age > 25 AND a.age > 5", 2),
            // A filter across a hop's ends, or on its edge, needs that hop's rows.
            ("WHERE a.age < b.age", 1),
            ("WHERE r2.src <> 4", 1),
        ] {
            let query = CHAIN.replace("RETURN", &format!("{filter} RETURN"));
            let plan = engine.explain(&query, HashMap::new()).await.unwrap();
            let hops: Vec<_> = plan
                .lines()
                .filter(|l| l.contains("CsrExpandExec:"))
                .collect();
            assert_eq!(hops.len(), 2, "{plan}");
            assert_eq!(
                hops.iter().filter(|l| l.contains("degrees=")).count(),
                degrees,
                "{query}: {plan}"
            );
        }
        // A far-end filter with a parameter, bound into a cached plan after planning.
        let literal = CHAIN.replace("RETURN", "WHERE c.age > 25 RETURN");
        assert_eq!(count(&dangling, &[], &literal).await, 3);
        let query = CHAIN.replace("RETURN", "WHERE c.age > $age RETURN");
        let params = HashMap::from([("age".to_string(), serde_json::Value::from(25))]);
        for _ in 0..2 {
            let result = engine.execute(&query, params.clone()).await.unwrap();
            let column = result.column(0).as_any().downcast_ref::<Int64Array>();
            assert_eq!(column.unwrap().value(0), 3);
        }
        // Parameterized target filter pushed into an OPTIONAL MATCH CsrExpandNode during planning:
        // alternate parameters and compare full sorted rows (including nulls, duplicate edges,
        // and overlapping filter/output columns) against literal execution.
        let dup_edges = [(1, 2), (1, 2), (2, 3), (2, 99), (99, 2), (2, 2)];
        let dup_engine = self::engine(&dup_edges, &[], true).await;
        let sorted_rows = |batch: &RecordBatch| {
            let mut rows: Vec<Vec<String>> = (0..batch.num_rows())
                .map(|i| {
                    batch
                        .columns()
                        .iter()
                        .map(|c| arrow::util::display::array_value_to_string(c, i).unwrap())
                        .collect()
                })
                .collect();
            rows.sort();
            rows
        };
        let opt = "MATCH (a:Person) OPTIONAL MATCH (a)-[:FOLLOWS]->(b:Person) \
                   WHERE b.age > $age RETURN a.id, b.id, b.age";
        for age in [25_i64, 50, 25, 1000] {
            let opt_lit = format!(
                "MATCH (a:Person) OPTIONAL MATCH (a)-[:FOLLOWS]->(b:Person) \
                 WHERE b.age > {age} RETURN a.id, b.id, b.age"
            );
            let expected = dup_engine.execute(&opt_lit, HashMap::new()).await.unwrap();
            let params = HashMap::from([("age".to_string(), serde_json::Value::from(age))]);
            let actual = dup_engine.execute(opt, params).await.unwrap();
            assert_eq!(
                sorted_rows(&actual),
                sorted_rows(&expected),
                "OPTIONAL MATCH mismatch for age={age}"
            );
        }
    }

    /// Rows of `query` as sorted strings, equal on the join path and the CSR; on the CSR,
    /// whether the plan counts a hop in place matches `in_place`.
    async fn grouped(follows: &[(i64, i64)], query: &str, in_place: bool) -> Vec<String> {
        let mut answers = Vec::new();
        for use_csr in [false, true] {
            let engine = engine(follows, &[], use_csr).await;
            let plan = engine.explain(query, HashMap::new()).await.unwrap();
            assert_eq!(
                plan.contains("degrees="),
                use_csr && in_place,
                "{query}: {plan}"
            );
            let result = engine.execute(query, HashMap::new()).await.unwrap();
            let mut rows: Vec<String> = (0..result.num_rows())
                .map(|i| {
                    let values = result
                        .columns()
                        .iter()
                        .map(|c| arrow::util::display::array_value_to_string(c, i).unwrap());
                    values.collect::<Vec<_>>().join(",")
                })
                .collect();
            rows.sort();
            answers.push(rows);
        }
        assert_eq!(answers[0], answers[1], "{query}");
        answers.pop().unwrap()
    }

    #[tokio::test]
    async fn root_hop_counted_per_node() {
        // 1, 2 and 3 follow 2; 2 follows 3 and itself; 99 has no Person row.
        let follows = [(1, 2), (3, 2), (2, 2), (99, 2), (2, 3), (2, 99)];
        let one = "MATCH (a:Person)-[:FOLLOWS]->(b:Person) ";
        let query = format!("{one}RETURN b.id AS b, count(a.id) AS n");
        assert!(grouped(&follows, &query, true)
            .await
            .contains(&"2,3".to_string()));
        let query = format!("{one}WHERE a.age > 15 AND b.age < 50 RETURN b.age, count(*)");
        assert!(grouped(&follows, &query, true)
            .await
            .contains(&"30,2".to_string()));
        // Nothing left to count is 0, not null.
        let query = format!("{one}WHERE b.age > 1000 RETURN count(*) AS n");
        assert_eq!(grouped(&follows, &query, true).await, ["0"]);
        // The rest of the pattern continues from b, with b's count on each of its rows.
        let two = "MATCH (a:Person)-[:FOLLOWS]->(b:Person)-[:LIVES_IN]->(c:Person) ";
        let query = format!("{two}RETURN c.id AS c, b.age AS age, count(a) AS n");
        assert!(grouped(&follows, &query, true)
            .await
            .contains(&"1,30,3".to_string()));
        // b, read by nothing but the count, is counted per a just as a is per b.
        let query = format!("{one}RETURN a.age AS age, count(*) AS n");
        let rows = grouped(&follows, &query, true).await;
        assert!(rows.contains(&"30,2".to_string()) && rows.contains(&"60,1".to_string()));
        // The start order may put a at the end or in the middle of the planned chain.
        let back = "MATCH (c:Person)<-[:LIVES_IN]-(b:Person)<-[:FOLLOWS]-(a:Person) ";
        for query in [
            format!("{back}RETURN c.id AS c, b.age AS age, count(a) AS n"),
            format!("{back}WHERE c.age < 20 RETURN c.id AS c, b.age AS age, count(*) AS n"),
            format!("{two}WHERE c.age < 20 RETURN c.id AS c, b.age AS age, count(a) AS n"),
            format!("{two}WHERE b.age = 30 RETURN c.id AS c, b.age AS age, count(a.id) AS n"),
        ] {
            let rows = grouped(&follows, &query, true).await;
            assert!(rows.contains(&"1,30,3".to_string()), "{query}: {rows:?}");
        }
        // Planned from a filtered c, a is counted on the rows that reach b: no scan of
        // every b, and no join.
        let query = format!("{back}WHERE c.age < 20 RETURN b.age, count(a) AS n");
        let plan = engine(&follows, &[], true)
            .await
            .explain(&query, HashMap::new())
            .await
            .unwrap();
        assert!(
            plan.contains("degrees=") && !plan.contains("HashJoinExec"),
            "{plan}"
        );
        // Anything else that reads a, or a different aggregate, keeps the usual plan.
        for query in [
            format!("{one}RETURN b.id, count(a.age)"),
            format!("{one}RETURN a.age, b.age, count(*)"),
            format!("{one}RETURN b.id, count(DISTINCT a)"),
            format!("{one}RETURN b.id, sum(b.age)"),
            format!("{one}WHERE a.age < b.age RETURN b.id, count(*)"),
            format!("{two}WHERE c.id <> a.id RETURN c.id, count(*)"),
            // An anchored a is cheaper to walk from than to count across the graph.
            format!("{one}WHERE a.id = 1 RETURN b.id, count(*)"),
            format!("{back}WHERE c.id = 1 RETURN b.id, count(a)"),
            format!("{back}WHERE a.id = 1 RETURN b.id, count(a)"),
            format!("{back}RETURN b.id, a.age, count(*)"),
        ] {
            grouped(&follows, &query, false).await;
        }
    }

    #[tokio::test]
    async fn grouped_two_hop_weights_match_enumeration() {
        let follows = [(1, 2), (1, 2), (2, 2), (2, 3), (3, 2), (3, 3), (4, 99)];
        let likes = [(1, 2), (2, 2), (2, 3), (3, 2), (3, 4)];
        for use_csr in [false, true] {
            let engine = engine(&follows, &likes, use_csr).await;
            for pattern in [
                "(a:Person)-[:FOLLOWS]->(b:Person)-[:LIKES]->(c:Person)",
                "(a:Person)-[:FOLLOWS]->(b:Person)-[:FOLLOWS]->(c:Person)",
                "(a:Person)-[:FOLLOWS]->(b:Person)<-[:FOLLOWS]-(c:Person)",
                "(a:Person)<-[:FOLLOWS]-(b:Person)-[:FOLLOWS]->(c:Person)",
                "(a:Person)-[:FOLLOWS]-(b:Person)-[:FOLLOWS]-(c:Person)",
                "(a:Person)<-[:FOLLOWS]-(b:Person)<-[:LIKES]-(c:Person)",
            ] {
                for group in [
                    "a.id",
                    "b.id",
                    "c.id",
                    "a.age",
                    "b.age",
                    "c.age",
                    "b.id, b.age",
                ] {
                    for filter in ["", "WHERE a.age > 15 AND b.age < 60 AND c.age > 15"] {
                        let query = format!("MATCH {pattern} {filter} RETURN {group}, count(*) AS n, count(a.id) AS na, count(c) AS nc");
                        let reference = query
                            .replace("count(*)", "(count(*) + 0)")
                            .replace("count(a.id)", "(count(a.id) + 0)")
                            .replace("count(c)", "(count(c) + 0)");
                        let plan = engine.explain(&query, HashMap::new()).await.unwrap();
                        assert_eq!(plan.contains("__paths"), use_csr, "{query}: {plan}");
                        let reference_plan =
                            engine.explain(&reference, HashMap::new()).await.unwrap();
                        assert!(
                            !reference_plan.contains("__paths")
                                && !reference_plan.contains("degrees="),
                            "{reference_plan}"
                        );
                        let result = engine.execute(&query, HashMap::new()).await.unwrap();
                        let expected = engine.execute(&reference, HashMap::new()).await.unwrap();
                        let sorted = |batch: &RecordBatch| {
                            let mut rows: Vec<_> = (0..batch.num_rows())
                                .map(|i| {
                                    batch
                                        .columns()
                                        .iter()
                                        .map(|c| {
                                            arrow::util::display::array_value_to_string(c, i)
                                                .unwrap()
                                        })
                                        .collect::<Vec<_>>()
                                })
                                .collect();
                            rows.sort();
                            rows
                        };
                        assert_eq!(sorted(&result), sorted(&expected), "{query}: {plan}");
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn optional_degrees_keep_unmatched_rows() {
        let engine = engine(&[(1, 2), (1, 2), (1, 3), (3, 3)], &[], true).await;
        let base = "MATCH (a:Person) WHERE a.id < 5 OPTIONAL MATCH (a)-[:FOLLOWS]->(b:Person)";
        let query = format!("{base} WHERE b.age > $age RETURN a.id, count(b) AS n ORDER BY a.id");
        for (age, expected) in [(20, [3, 0, 1, 0]), (50, [1, 0, 1, 0]), (60, [0; 4])] {
            let params = HashMap::from([("age".to_string(), serde_json::Value::from(age))]);
            let plan = engine.explain(&query, params.clone()).await.unwrap();
            assert!(plan.contains("degrees="), "{plan}");
            let result = engine.execute(&query, params).await.unwrap();
            assert_eq!(
                result.column(1).as_ref(),
                &Int64Array::from(expected.to_vec())
            );
        }
        // The null row contributes to count(*), and a degree cannot replace distinct
        // counts, nullable properties, or a group key that reads the neighbour.
        for projection in [
            "count(*)",
            "count(b), count(*)",
            "count(DISTINCT b.id)",
            "count(b.age)",
            "b.age, count(b)",
            "B.age, count(b)",
        ] {
            let query = format!("{base} RETURN a.id, {projection}");
            let plan = engine.explain(&query, HashMap::new()).await.unwrap();
            assert!(!plan.contains("degrees="), "{query}: {plan}");
        }
    }

    #[tokio::test]
    async fn grouped_zero_paths_and_cached_filters() {
        let engine = engine(&[(1, 1), (2, 2), (1, 2)], &[], true).await;
        for group in ["a.id", "b.id", "c.id", "b.age"] {
            let query = format!(
                "MATCH (a:Person)-[:FOLLOWS]->(b:Person)-[:FOLLOWS]->(c:Person) \
                WHERE b.id = 2 AND a.id = 2 RETURN {group}, count(*) AS n"
            );
            assert_eq!(
                engine
                    .execute(&query, HashMap::new())
                    .await
                    .unwrap()
                    .num_rows(),
                0
            );
        }
        let query = "MATCH (a:Person)-[:FOLLOWS]->(b:Person)-[:FOLLOWS]->(c:Person) \
            WHERE a.id < 5 AND c.age > $age RETURN a.id, count(*) AS n";
        for (age, rows) in [(20, 1), (50, 0), (20, 1)] {
            let params = HashMap::from([("age".to_string(), serde_json::Value::from(age))]);
            let plan = engine.explain(query, params.clone()).await.unwrap();
            assert!(plan.contains("__paths"), "{plan}");
            assert_eq!(
                engine.execute(query, params).await.unwrap().num_rows(),
                rows
            );
        }
    }

    #[tokio::test]
    async fn grouped_count_plan_boundaries() {
        let engine = engine(&[(1, 2), (2, 3)], &[(2, 3)], true).await;
        let pattern = "MATCH (a:Person)-[:FOLLOWS]->(b:Person)-[:LIKES]->(c:Person)";
        for (key, degrees) in [("b.id", 2), ("a.id", 1), ("c.id", 1)] {
            let query = format!("{pattern} RETURN {key}, count(*)");
            let plan = engine.explain(&query, HashMap::new()).await.unwrap();
            let hops: Vec<_> = plan
                .lines()
                .filter(|l| l.contains("CsrExpandExec:"))
                .collect();
            assert_eq!(hops.len(), 2, "{plan}");
            assert_eq!(
                hops.iter().filter(|l| l.contains("degrees=")).count(),
                degrees,
                "{plan}"
            );
        }
        for suffix in [
            "RETURN b.id, count(DISTINCT c)",
            "RETURN a.id, count(c.age)",
            "RETURN a.id, sum(c.age)",
            "RETURN b.id, count(*), sum(c.age)",
            "RETURN a.id, b.id, count(*)",
            "RETURN b.age + 1, count(*)",
            "WHERE a.age < c.age RETURN a.id, count(*)",
        ] {
            let query = format!("{pattern} {suffix}");
            let plan = engine.explain(&query, HashMap::new()).await.unwrap();
            assert!(!plan.contains("__paths"), "{query}: {plan}");
        }
        let query = "MATCH (a:Person)-[:FOLLOWS]->(b:Person) \
            OPTIONAL MATCH (b)-[:LIKES]->(c:Person) RETURN a.id, count(*)";
        assert!(!engine
            .explain(query, HashMap::new())
            .await
            .unwrap()
            .contains("__paths"));
        for query in [
            format!("{pattern} WHERE a.id = 1 RETURN a.id, count(*)"),
            format!("{pattern} WHERE 1 = a.id RETURN a.age, count(*)"),
            format!("{pattern} WHERE c.id = 3 RETURN c.id, count(*)"),
            format!("{pattern} WHERE a.id = $start RETURN a.id, count(*)"),
            "MATCH (a:Person {id: 1})-[:FOLLOWS]->(b:Person)-[:LIKES]->(c:Person) \
             RETURN a.age, count(*)"
                .to_string(),
        ] {
            let params = HashMap::from([("start".to_string(), serde_json::Value::from(1))]);
            let plan = engine.explain(&query, params).await.unwrap();
            assert!(!plan.contains("__paths"), "{query}: {plan}");
        }
    }

    #[tokio::test]
    async fn other_two_hop_shapes() {
        // Different types never bind the same edge: the self-loops pair up.
        let mixed = "MATCH (a:Person)-[:FOLLOWS]->(b:Person)-[:LIKES]->(c:Person) RETURN count(*)";
        assert_eq!(count(&[(2, 2)], &[(2, 2), (2, 3)], mixed).await, 2);
        let shared = "MATCH (a:Person)-[:FOLLOWS]->(b:Person)<-[:LIKES]-(c:Person) RETURN count(b)";
        assert_eq!(count(&[(1, 2), (3, 2)], &[(1, 2)], shared).await, 2);
        let reversed =
            "MATCH (c:Person)<-[:FOLLOWS]-(b:Person)<-[:FOLLOWS]-(a:Person) RETURN count(*)";
        assert_eq!(count(&[(1, 2), (2, 3), (2, 2)], &[], reversed).await, 3);
    }

    #[tokio::test]
    async fn same_type_hops_sharing_an_end() {
        let into =
            "MATCH (a:Person)-[r1:FOLLOWS]->(b:Person)<-[r2:FOLLOWS]-(c:Person) RETURN count(*)";
        let out_of =
            "MATCH (a:Person)<-[:FOLLOWS]-(b:Person)-[:FOLLOWS]->(c:Person) RETURN count(c)";
        // The engine's dense block adds 450 paths to each shape: each of its five middle
        // nodes has two parallel edges to five far ends, 10² - 5 · 2 pairs.
        const DENSE: i64 = 450;
        // 1 and 3 follow 2: each pairs with the other, never with itself.
        assert_eq!(count(&[(1, 2), (3, 2)], &[], into).await, DENSE + 2);
        // Physical edge IDs are compared: 1's two parallel edges to 2 pair with each
        // other both ways (2), plus 1 and 3 paired both ways twice each (4).
        assert_eq!(count(&[(1, 2), (1, 2), (3, 2)], &[], into).await, DENSE + 6);
        // A self-loop at 2 is one more far end, 2 itself.
        assert_eq!(count(&[(1, 2), (2, 2)], &[], into).await, DENSE + 2);
        assert_eq!(
            count(&[(2, 1), (2, 3), (2, 2)], &[], out_of).await,
            DENSE + 6
        );
        // The shared end as the pattern's root.
        let rooted =
            "MATCH (b:Person)-[:FOLLOWS]->(a:Person), (b)-[:FOLLOWS]->(c:Person) RETURN count(*)";
        assert_eq!(
            count(&[(2, 1), (2, 3), (2, 2)], &[], rooted).await,
            DENSE + 6
        );
        // A far end that passes only one hop's filter is never excluded; the counts are
        // checked against the join plan.
        let follows = [(1, 2), (3, 2), (4, 2), (4, 2), (2, 2), (4, 3)];
        for filter in [
            "WHERE a.age > 15",
            "WHERE a.age > 15 AND c.age < 50",
            "WHERE b.age < 50 AND c.age > 25",
            "WHERE r1.src <> 3",
        ] {
            let query = into.replace("RETURN", &format!("{filter} RETURN"));
            let n = count(&follows, &[], &query).await;
            assert!(n > 0, "{query}");
        }
    }

    #[tokio::test]
    async fn undirected_hops() {
        // Counts beyond the engine's dense block, which `count` checks against the join plan.
        let extra = |edges: &'static [(i64, i64)],
                     likes: &'static [(i64, i64)],
                     q: &'static str| async move {
            count(edges, likes, q).await - count(&[], &[], q).await
        };
        let mixed = "MATCH (a:Person)-[:FOLLOWS]-(b:Person)-[:LIKES]->(c:Person) RETURN count(*)";
        // 2's undirected FOLLOWS neighbours 1 and 3, times its one LIKES edge.
        assert_eq!(extra(&[(1, 2), (2, 3)], &[(2, 4)], mixed).await, 2);
        // An undirected self-loop is one neighbour, and different types never share an edge.
        assert_eq!(extra(&[(2, 2)], &[(2, 2)], mixed).await, 1);
        // Same type: a pair with the same far end would walk one edge twice.
        let both = "MATCH (a:Person)-[:FOLLOWS]-(b:Person)-[:FOLLOWS]-(c:Person) RETURN count(*)";
        assert_eq!(extra(&[(1, 2), (2, 3)], &[], both).await, 2);
        assert_eq!(extra(&[(1, 2), (2, 3), (2, 2)], &[], both).await, 6);
        // Physical edge IDs are compared, so 1→2 and 2→1 are distinct edges:
        // 6 paths through node 2 plus 2 paths through node 1.
        assert_eq!(extra(&[(1, 2), (2, 1), (2, 3)], &[], both).await, 8);
        // Physical edge IDs are compared, so 2→3 and 3→2 are distinct edges:
        // mixed undirected + directed skips the rewrite and keeps the exact edge-ID filter.
        let exact = |edges: &'static [(i64, i64)], q: &'static str| async move {
            let mut base = Vec::new();
            let mut with_edges = Vec::new();
            for use_csr in [false, true] {
                let b = engine(&[], &[], use_csr)
                    .await
                    .execute(q, HashMap::new())
                    .await
                    .unwrap();
                let w = engine(edges, &[], use_csr)
                    .await
                    .execute(q, HashMap::new())
                    .await
                    .unwrap();
                base.push(
                    b.column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(0),
                );
                with_edges.push(
                    w.column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap()
                        .value(0),
                );
            }
            assert_eq!(base[0], base[1], "{q}");
            assert_eq!(with_edges[0], with_edges[1], "{q}");
            with_edges[0] - base[0]
        };
        let half = "MATCH (a:Person)-[:FOLLOWS]-(b:Person)-[:FOLLOWS]->(c:Person) RETURN count(c)";
        assert_eq!(exact(&[(1, 2), (2, 3), (3, 2)], half).await, 3);
        let into = "MATCH (a:Person)-[:FOLLOWS]->(b:Person)-[:FOLLOWS]-(c:Person) \
                    WHERE a.age > 15 RETURN count(*)";
        assert_eq!(exact(&[(1, 2), (3, 2), (4, 2), (2, 2)], into).await, 9);
        // The root hop, counted per node.
        let follows = [(1, 2), (3, 2), (2, 2), (2, 4)];
        let query = "MATCH (a:Person)-[:FOLLOWS]-(b:Person) RETURN b.id AS b, count(a) AS n";
        assert!(grouped(&follows, query, true)
            .await
            .contains(&"2,4".to_string()));
    }

    #[tokio::test]
    async fn optional_second_hop() {
        // Counts beyond the engine's dense block, which `count` checks against the join plan.
        async fn extra(follows: &[(i64, i64)], likes: &[(i64, i64)], query: &str) -> i64 {
            count(follows, likes, query).await - count(&[], &[], query).await
        }
        let base =
            "MATCH (a:Person)-[:FOLLOWS]->(b:Person) OPTIONAL MATCH (b)-[:LIKES]->(c:Person)";
        // 1 and 3 follow 2, which likes 3 and 1; 1 follows 4, which likes no one.
        let (follows, likes) = ([(1, 2), (3, 2), (1, 4)], [(2, 3), (2, 1)]);
        for (rest, n) in [
            // 2 · 2 at 2, and 4's one row with nulls.
            ("RETURN count(*)", 5),
            ("RETURN count(a)", 5),
            // Counting the optional variable skips the null row.
            ("RETURN count(c)", 4),
            // The optional hop's own WHERE filters its edges; 2 keeps one, 4 its null row.
            ("WHERE c.age > 50 RETURN count(*)", 3),
            // Rejecting 2 itself leaves it a null row per follower.
            ("WHERE b.age > 35 RETURN count(*)", 3),
            ("WHERE b.age > 35 RETURN count(c)", 0),
        ] {
            let query = format!("{base} {rest}");
            assert_eq!(extra(&follows, &likes, &query).await, n, "{query}");
        }
        // The first clause's WHERE drops 4 before the optional match.
        let query = base.replace(" OPTIONAL", " WHERE b.age < 35 OPTIONAL") + " RETURN count(*)";
        assert_eq!(extra(&follows, &likes, &query).await, 4);
        // A separate clause may walk the first hop's edge again: 2's self-loop pairs with
        // itself.
        let query = "MATCH (a:Person)-[:FOLLOWS]->(b:Person) \
                     OPTIONAL MATCH (b)-[:FOLLOWS]->(c:Person) RETURN count(*)";
        assert_eq!(extra(&[(1, 2), (2, 2)], &[], query).await, 2);
    }

    #[tokio::test]
    async fn other_queries_keep_the_join_plan() {
        let engine = engine(&[(1, 2), (2, 3)], &[], false).await;
        for query in [
            // A filter across the two hops.
            "MATCH (a:Person)-[:FOLLOWS]->(b:Person)-[:FOLLOWS]->(c:Person) \
             WHERE a.age < c.age RETURN count(*)",
            "MATCH (a:Person)-[:FOLLOWS]->(b:Person)-[:FOLLOWS]->(a) RETURN count(*)",
            "MATCH (a:Person)-[:FOLLOWS]->(b:Person)-[:FOLLOWS]->(c:Person) \
             RETURN count(DISTINCT c)",
            "MATCH (a:Person)-[:FOLLOWS]->(b:Person)-[:FOLLOWS]->(c:Person) \
             RETURN b.id, count(*)",
            "MATCH (a:Person)-[:FOLLOWS]->(b:Person)-[:FOLLOWS]->(c:Person) \
             RETURN count(c.age)",
            "MATCH (a:Person)-[:FOLLOWS*2]->(c:Person) RETURN count(*)",
            // One edge per person on one side: no more paths than edges.
            "MATCH (a:Person)-[:FOLLOWS]->(b:Person)-[:LIVES_IN]->(c:Person) RETURN count(*)",
        ] {
            let plan = engine.explain(query, HashMap::new()).await.unwrap();
            assert!(!plan.contains("__paths"), "{query}: {plan}");
        }
    }

    /// A start pinned to one id is walked, not counted: any node of the chain, inline or
    /// in `WHERE`, with a literal or a parameter. The count matches the join plan's.
    #[tokio::test]
    async fn anchored_counts_keep_the_usual_plan() {
        let follows = [(1, 2), (2, 3), (2, 4), (3, 4), (2, 2)];
        let chain = "(a:Person)-[:FOLLOWS]->(b:Person)-[:FOLLOWS]->(c:Person)";
        let anchored = "MATCH (a:Person {id: 1})-[:FOLLOWS]->(b:Person)-[:FOLLOWS]->(c:Person)";
        let params = HashMap::from([("id".to_string(), serde_json::json!(2))]);
        for use_csr in [false, true] {
            let engine = engine(&follows, &[], use_csr).await;
            for (query, rewritten) in [
                (format!("MATCH {chain} RETURN count(*)"), true),
                (
                    format!("MATCH {chain} WHERE a.age > 0 RETURN count(*)"),
                    true,
                ),
                (format!("{anchored} RETURN count(*)"), false),
                (
                    format!("MATCH {chain} WHERE a.id = 1 RETURN count(*)"),
                    false,
                ),
                (
                    format!("MATCH {chain} WHERE b.id = $id RETURN count(*)"),
                    false,
                ),
                (
                    format!("MATCH {chain} WHERE c.id = 4 RETURN count(*)"),
                    false,
                ),
            ] {
                let plan = engine.explain(&query, params.clone()).await.unwrap();
                assert_eq!(plan.contains("__paths"), rewritten, "{query}: {plan}");
                let mut counts = Vec::new();
                for q in [query.clone(), query.replace("count(*)", "count(*) + 0")] {
                    let result = engine.execute(&q, params.clone()).await.unwrap();
                    let column = result.column(0).as_any().downcast_ref::<Int64Array>();
                    counts.push(column.unwrap().value(0));
                }
                assert_eq!(counts[0], counts[1], "{query}");
            }
        }
    }
}
