// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Choose where a MATCH clause's patterns start, so traversal begins at the most
//! selective node.
//!
//! The logical planner scans each path's first node and expands left to right, so
//! `MATCH (f:Forum)-[:hasMember]->(p:Person) WHERE p.id = 42` expands every forum's
//! memberships before the filter on `p` runs. The join path partly recovers because
//! DataFusion pushes the filter below the join, but a CSR expansion cannot.
//! [`reorder_patterns`] rewrites the patterns into an
//! equivalent traversal that starts at the best-scoring node, walking segments
//! backwards where needed (an outgoing edge walked from its target is incoming).
//!
//! Semantics are unchanged: the same edges with the same endpoints, labels,
//! relationship properties and variables are matched, and the WHERE clause is still
//! applied in full above the match. Only the traversal order differs.

use std::collections::{HashMap, HashSet};

use crate::ast::{
    BooleanExpression, ComparisonOperator, GraphPattern, NodePattern, PathPattern, PathSegment,
    RelationshipDirection, RelationshipPattern, ValueExpression,
};
use crate::config::GraphConfig;
use crate::logical_plan::FanOut;

/// How strongly the conditions on one node narrow it down. Ordered: higher is more selective.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Selectivity {
    None,
    /// `IS NULL`, `IS NOT NULL`, `<>`, `NOT ...`
    Weak,
    /// Ranges, `IN`, `CONTAINS`, `STARTS WITH`, `LIKE`, ...
    Range,
    /// Equality on a non-id property
    Equality,
    /// Equality on the node's id column
    IdEquality,
}

/// Maximum edges considered by the exhaustive cost-based orderer for unfiltered patterns.
const MAX_COST_ORDER_EDGES: usize = 8;

/// Extract pairs of distinct variables compared with an ordering operator (`<`, `<=`, `>`, `>=`)
/// in top-level `AND` conjuncts, so the cost model credits the ~0.5x reduction once both bind.
fn ordering_pairs(filter: &BooleanExpression) -> Vec<(&str, &str)> {
    conjuncts(filter)
        .into_iter()
        .filter_map(|expr| match expr {
            BooleanExpression::Comparison {
                left,
                operator:
                    ComparisonOperator::LessThan
                    | ComparisonOperator::LessThanOrEqual
                    | ComparisonOperator::GreaterThan
                    | ComparisonOperator::GreaterThanOrEqual,
                right,
            } => {
                let (a, b) = (property_var(left)?, property_var(right)?);
                (a != b).then_some((a, b))
            }
            _ => None,
        })
        .collect()
}

fn property_var(expr: &ValueExpression) -> Option<&str> {
    match expr {
        ValueExpression::Property(prop) => Some(prop.variable.as_str()),
        _ => None,
    }
}

/// The patterns rewritten to start at their most selective node, with hops in the order
/// [`PatternGraph::next_edge`] picks (or the lowest-cost order when every node is unfiltered
/// and full table statistics are available), or `None` to keep them.
///
/// Returns `None` (plan as written) when neither the start, the hop order, nor any chosen
/// edge orientation differs from the text, or when the patterns are outside what this
/// rewrite handles: variable-length segments, more than one connected component, anonymous
/// or multi-label bare node patterns, or repeated inline property keys / conflicting labels
/// on the same variable.
pub(crate) fn reorder_patterns(
    patterns: &[GraphPattern],
    filter: Option<&BooleanExpression>,
    config: &GraphConfig,
    fan_out: Option<&FanOut>,
    coverage: Option<&FanOut>,
    node_rows: Option<&HashMap<String, usize>>,
) -> Option<Vec<GraphPattern>> {
    if patterns.iter().any(|p| matches!(p, GraphPattern::Path(path) if path.variable.is_some() || path.shortest.is_some())) { return None; }
    let graph = PatternGraph::from_patterns(patterns)?;
    if graph.edges.is_empty() || !graph.is_connected() {
        return None;
    }

    let mut scores: HashMap<&str, Selectivity> = HashMap::new();
    for node in &graph.nodes {
        scores.insert(name(node), node_selectivity(node, filter, config));
    }

    // Ties keep the earliest node in the text, so equal scores never reorder.
    let textual_start = name(&graph.nodes[0]);
    let start = graph
        .nodes
        .iter()
        .map(name)
        .fold(textual_start, |best, candidate| {
            if scores[candidate] > scores[best] {
                candidate
            } else {
                best
            }
        });
    // Without fan-out, the text's hop order is kept whenever its start is.
    if start == textual_start && fan_out.is_none() {
        return None;
    }
    let start_unfiltered = scores[start] == Selectivity::None;
    let (chosen_start, paths, order, orientation_changed) = if start_unfiltered {
        if let (Some(fan), Some(cov), Some(nr)) = (fan_out, coverage, node_rows) {
            if let Some((best_start, best_order)) = graph.cost_based_order(filter, fan, cov, nr) {
                let (paths, orientation_changed) = graph.emit_order(best_start, &best_order, fan);
                (best_start, paths, best_order, orientation_changed)
            } else {
                let (paths, order, orientation_changed) =
                    graph.traverse_from(start, start_unfiltered, fan_out, coverage);
                (start, paths, order, orientation_changed)
            }
        } else {
            let (paths, order, orientation_changed) =
                graph.traverse_from(start, start_unfiltered, fan_out, coverage);
            (start, paths, order, orientation_changed)
        }
    } else {
        let (paths, order, orientation_changed) =
            graph.traverse_from(start, start_unfiltered, fan_out, coverage);
        (start, paths, order, orientation_changed)
    };
    if chosen_start == textual_start && order.is_sorted() && !orientation_changed {
        return None;
    }
    Some(paths)
}

/// Conditional mean fan-out (`edges / distinct_endpoints`) of `relationship` walked from its
/// left end (`forward`) or its right end, summed over its types; `None` when a type has no
/// statistics.
pub(crate) fn hop_fan_out(
    fan_out: &FanOut,
    relationship: &RelationshipPattern,
    forward: bool,
) -> Option<f64> {
    hop_effective_fan_out(fan_out, None, relationship, forward)
}

/// Mean output rows per input row of the bound endpoint.
///
/// When `coverage` is `Some`, each type's conditional fan-out is multiplied by its label-wide
/// source coverage (`distinct_endpoints / node_rows`, defaulting missing entries to `1.0`),
/// giving `edges / node_rows` for an unfiltered full label scan. When `coverage` is `None`,
/// returns the conditional mean fan-out among participating endpoints. Returns `None` when a
/// type has no fan-out statistics.
fn hop_effective_fan_out(
    fan_out: &FanOut,
    coverage: Option<&FanOut>,
    relationship: &RelationshipPattern,
    forward: bool,
) -> Option<f64> {
    let get = |rel_type: &String, outgoing: bool| {
        let key = (rel_type.to_lowercase(), outgoing);
        let fan = fan_out.get(&key).copied()?;
        let cov = coverage.and_then(|c| c.get(&key).copied()).unwrap_or(1.0);
        Some(fan * cov)
    };
    let mut total = None;
    for rel_type in &relationship.types {
        let per_type = match (&relationship.direction, forward) {
            (RelationshipDirection::Outgoing, true) | (RelationshipDirection::Incoming, false) => {
                get(rel_type, true)?
            }
            (RelationshipDirection::Incoming, true) | (RelationshipDirection::Outgoing, false) => {
                get(rel_type, false)?
            }
            (RelationshipDirection::Undirected, _) => get(rel_type, true)? + get(rel_type, false)?,
        };
        total = Some(total.unwrap_or(0.0) + per_type);
    }
    total
}

fn node_selectivity(
    node: &NodePattern,
    filter: Option<&BooleanExpression>,
    config: &GraphConfig,
) -> Selectivity {
    let id = node
        .labels
        .first()
        .and_then(|label| config.get_node_mapping(label))
        .map(|m| m.id_field.as_str());
    let inline = node.properties.keys().map(|key| match id {
        Some(id) if id.eq_ignore_ascii_case(key) => Selectivity::IdEquality,
        _ => Selectivity::Equality,
    });
    let filtered = filter
        .into_iter()
        .flat_map(conjuncts)
        .filter_map(|expr| score_conjunct(expr, node.variable.as_deref()?, id));
    inline.chain(filtered).max().unwrap_or(Selectivity::None)
}

/// Compare the two ends of an undivided trail using the same predicate scores as fixed hops.
pub(crate) fn prefer_trail_end(
    start: &NodePattern,
    end: &NodePattern,
    filter: Option<&BooleanExpression>,
    config: &GraphConfig,
) -> bool {
    node_selectivity(end, filter, config) > node_selectivity(start, filter, config)
}

/// An unnamed trail must stay intact to track edge occurrences. Compare its
/// two possible walks by the scan and intermediate rows, since both emit the
/// same final rows. Keep the written direction on ties or missing statistics.
pub(crate) fn cheaper_trail_end(
    path: &PathPattern,
    fan_out: Option<&FanOut>,
    coverage: Option<&FanOut>,
    node_rows: Option<&HashMap<String, usize>>,
) -> bool {
    if !path.start_node.properties.is_empty()
        || path.segments.iter().any(|s| {
            s.relationship.length.is_some()
                || !s.relationship.properties.is_empty()
                || !s.end_node.properties.is_empty()
        })
    {
        return false;
    }
    let cost = |forward: bool| -> Option<f64> {
        let start = if forward {
            &path.start_node
        } else {
            &path.segments.last()?.end_node
        };
        let [label] = start.labels.as_slice() else {
            return None;
        };
        let mut rows = *node_rows?.get(&label.to_lowercase()).filter(|&&n| n > 0)? as f64;
        let mut work = rows;
        let mut hops = path.segments.iter();
        let mut initial = coverage;
        while hops.len() > 1 {
            let hop = if forward {
                hops.next()?
            } else {
                hops.next_back()?
            };
            rows *= hop_effective_fan_out(fan_out?, initial.take(), &hop.relationship, forward)?;
            work += rows;
        }
        Some(work)
    };
    matches!((cost(true), cost(false)), (Some(start), Some(end)) if end < start)
}

/// The conjuncts of `filter` that read `variable` and nothing else, AND-ed together.
///
/// Filtering a node's scan with them narrows it before an operator that DataFusion
/// cannot push the WHERE clause through (`PathMatch`); the clause is still applied in
/// full above, so results are unchanged. Conjuncts with pattern predicates or
/// comprehensions stay out, so no subquery is planned twice.
pub(crate) fn conjuncts_on(
    filter: &BooleanExpression,
    variable: &str,
) -> Option<BooleanExpression> {
    conjuncts(filter)
        .into_iter()
        .filter(|c| {
            let mut names = HashSet::new();
            boolean_variables(c, &mut names);
            names.len() == 1
                && names.contains(variable)
                && !crate::ast::needs_relational_evaluation(&ValueExpression::Boolean(Box::new(
                    (*c).clone(),
                )))
        })
        .cloned()
        .reduce(|l, r| BooleanExpression::And(Box::new(l), Box::new(r)))
}

/// A graph node's variable; [`PatternGraph`] names every node, anonymous ones included.
fn name(node: &NodePattern) -> &str {
    node.variable
        .as_deref()
        .expect("PatternGraph names every node")
}

/// The top-level `AND` conjuncts of a predicate.
pub(crate) fn conjuncts(expr: &BooleanExpression) -> Vec<&BooleanExpression> {
    match expr {
        BooleanExpression::And(left, right) => {
            let mut out = conjuncts(left);
            out.extend(conjuncts(right));
            out
        }
        other => vec![other],
    }
}

/// The top-level `OR` disjuncts of a predicate.
fn disjuncts(expr: &BooleanExpression) -> Vec<&BooleanExpression> {
    match expr {
        BooleanExpression::Or(left, right) => {
            let mut out = disjuncts(left);
            out.extend(disjuncts(right));
            out
        }
        other => vec![other],
    }
}

/// Predicates implied by `predicate`'s `OR`-of-`AND` conjuncts, one per variable they
/// read: each disjunct without its conjuncts that read that variable, OR-ed back together.
///
/// `(a.id = $x AND b.id = $y) OR (a.id = $y AND b.id = $x)` implies `a.id = $x OR a.id = $y`
/// (and the same for `b`). Adding that to the filter lets planning narrow `a` before
/// expanding to `b`, where the whole `OR` can only run once both are bound. The original
/// stays in the filter, so results are unchanged: a true disjunct makes each of its
/// conjuncts, hence the implied disjunct, true. Only comparisons and `IN` without
/// subqueries are copied, so no pattern or comprehension is planned twice.
pub(crate) fn implied_by_disjunctions(predicate: &BooleanExpression) -> Vec<BooleanExpression> {
    let copyable = |c: &BooleanExpression| match c {
        BooleanExpression::Comparison { left, right, .. } => {
            !crate::ast::needs_relational_evaluation(left)
                && !crate::ast::needs_relational_evaluation(right)
        }
        BooleanExpression::In { expression, list } => {
            !crate::ast::needs_relational_evaluation(expression)
                && !list.iter().any(crate::ast::needs_relational_evaluation)
        }
        _ => false,
    };
    let mut implied = Vec::new();
    for conjunct in conjuncts(predicate) {
        let branches: Vec<_> = disjuncts(conjunct)
            .into_iter()
            .map(|d| {
                conjuncts(d)
                    .into_iter()
                    .map(|c| {
                        let mut vars = HashSet::new();
                        boolean_variables(c, &mut vars);
                        (c, copyable(c), vars)
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        if branches.len() < 2 {
            continue;
        }
        let mut variables: Vec<_> = branches
            .iter()
            .flatten()
            .flat_map(|(_, _, vars)| vars.iter().copied())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        variables.sort_unstable();
        for dropped in variables {
            // Each branch keeps its copyable conjuncts that don't read `dropped`; a branch
            // left with none implies nothing, and neither does a branch that lost none.
            let mut weakened = false;
            let mut kept_branches = Vec::with_capacity(branches.len());
            for branch in &branches {
                let kept: Vec<_> = branch
                    .iter()
                    .filter(|(_, can_copy, vars)| *can_copy && !vars.contains(dropped))
                    .map(|(c, _, _)| (*c).clone())
                    .collect();
                weakened |= kept.len() < branch.len();
                let Some(kept) = kept
                    .into_iter()
                    .reduce(|l, r| BooleanExpression::And(Box::new(l), Box::new(r)))
                else {
                    kept_branches.clear();
                    break;
                };
                kept_branches.push(kept);
            }
            let Some(or) = kept_branches
                .into_iter()
                .reduce(|l, r| BooleanExpression::Or(Box::new(l), Box::new(r)))
            else {
                continue;
            };
            if weakened && !implied.contains(&or) {
                implied.push(or);
            }
        }
    }
    implied
}

/// Selectivity of `conjunct` for `variable`, if it constrains only that variable.
fn score_conjunct(
    conjunct: &BooleanExpression,
    variable: &str,
    id_field: Option<&str>,
) -> Option<Selectivity> {
    let mut variables = HashSet::new();
    boolean_variables(conjunct, &mut variables);
    if variables.len() != 1 || !variables.contains(variable) {
        return None;
    }
    Some(match conjunct {
        BooleanExpression::PatternExists { .. } => return None,
        BooleanExpression::Comparison {
            left,
            operator: ComparisonOperator::Equal,
            right,
        } => {
            let property = match (left, right) {
                (ValueExpression::Property(p), other) | (other, ValueExpression::Property(p))
                    if is_constant(other) =>
                {
                    Some(p.property.as_str())
                }
                _ => None,
            };
            match (property, id_field) {
                (Some(p), Some(id)) if p.eq_ignore_ascii_case(id) => Selectivity::IdEquality,
                (Some(_), _) => Selectivity::Equality,
                (None, _) => Selectivity::Range,
            }
        }
        BooleanExpression::Comparison {
            operator: ComparisonOperator::NotEqual,
            ..
        } => Selectivity::Weak,
        BooleanExpression::Comparison { .. }
        | BooleanExpression::In { .. }
        | BooleanExpression::Member { .. }
        | BooleanExpression::Like { .. }
        | BooleanExpression::ILike { .. }
        | BooleanExpression::Contains { .. }
        | BooleanExpression::StartsWith { .. }
        | BooleanExpression::EndsWith { .. }
        | BooleanExpression::Or(..) => Selectivity::Range,
        BooleanExpression::Not(_)
        | BooleanExpression::IsNull(_)
        | BooleanExpression::IsNotNull(_)
        | BooleanExpression::Exists(_)
        | BooleanExpression::And(..) => Selectivity::Weak,
    })
}

fn is_constant(expr: &ValueExpression) -> bool {
    matches!(
        expr,
        ValueExpression::Literal(_) | ValueExpression::Parameter(_)
    )
}

pub(crate) fn boolean_variables<'a>(expr: &'a BooleanExpression, out: &mut HashSet<&'a str>) {
    collect_expr_vars(crate::ast::ExprRef::Boolean(expr), false, out);
}

/// Every variable referenced anywhere inside `expr`, including correlated references
/// nested inside `PatternExists` subqueries under both value and Boolean roots (for
/// liveness checks rather than selectivity estimation).
pub(crate) fn all_referenced_variables<'a>(
    expr: crate::ast::ExprRef<'a>,
    out: &mut HashSet<&'a str>,
) {
    collect_expr_vars(expr, true, out);
}

fn collect_expr_vars<'a>(
    expr: crate::ast::ExprRef<'a>,
    include_exists: bool,
    out: &mut HashSet<&'a str>,
) {
    use crate::ast::ExprRef;
    crate::ast::walk_expr(expr, &mut |node| match node {
        // Selectivity skips subqueries; liveness enters them (and any nested EXISTS).
        ExprRef::Boolean(BooleanExpression::PatternExists { patterns, .. }) => {
            if include_exists {
                out.extend(pattern_variables(patterns));
            }
            include_exists
        }
        ExprRef::Boolean(BooleanExpression::Exists(p)) => {
            out.insert(p.variable.as_str());
            true
        }
        ExprRef::Value(ValueExpression::Variable(v)) => {
            out.insert(v.as_str());
            true
        }
        ExprRef::Value(
            ValueExpression::Property(p)
            | ValueExpression::Literal(crate::ast::PropertyValue::Property(p)),
        ) => {
            out.insert(p.variable.as_str());
            true
        }
        ExprRef::Value(ValueExpression::Literal(crate::ast::PropertyValue::Variable(v))) => {
            out.insert(v.as_str());
            true
        }
        ExprRef::Value(ValueExpression::PatternComprehension { pattern, .. }) => {
            out.extend(pattern.start_node.variable.as_deref());
            for seg in &pattern.segments {
                out.extend(seg.relationship.variable.as_deref());
                out.extend(seg.end_node.variable.as_deref());
            }
            true
        }
        _ => true,
    });
}

/// The variables written in `expr`'s pattern predicates, which `boolean_variables` skips.
pub(crate) fn exists_variables<'a>(expr: &'a BooleanExpression, out: &mut HashSet<&'a str>) {
    crate::ast::visit_booleans(expr, &mut |b| {
        if let BooleanExpression::PatternExists {
            patterns,
            where_clause,
        } = b
        {
            out.extend(pattern_variables(patterns));
            if let Some(w) = where_clause {
                boolean_variables(w, out);
            }
        }
    });
}

/// The node and relationship variables written in `patterns`.
pub(crate) fn pattern_variables(patterns: &[GraphPattern]) -> HashSet<&str> {
    let mut out = HashSet::new();
    for pattern in patterns {
        match pattern {
            GraphPattern::Node(n) => out.extend(n.variable.as_deref()),
            GraphPattern::Path(p) => {
                out.extend(p.start_node.variable.as_deref());
                for s in &p.segments {
                    out.extend(s.relationship.variable.as_deref());
                    out.extend(s.end_node.variable.as_deref());
                }
            }
        }
    }
    out
}

/// A MATCH clause's patterns as nodes (in first-mention order) and edges.
struct PatternGraph {
    /// One entry per variable, merging labels and inline properties from every mention.
    nodes: Vec<NodePattern>,
    edges: Vec<Edge>,
}

struct Edge {
    from: String,
    relationship: RelationshipPattern,
    to: String,
}

impl PatternGraph {
    /// `None` for shapes this rewrite does not handle: anonymous or multi-label bare node
    /// patterns, variable-length segments, or repeated mentions of a variable with
    /// overlapping inline property keys or conflicting labels.
    fn from_patterns(patterns: &[GraphPattern]) -> Option<Self> {
        let mut graph = Self {
            nodes: Vec::new(),
            edges: Vec::new(),
        };
        // Reserve explicit node and relationship names so generated `_anon_<n>` names
        // can never collide with and merge into a user-written variable.
        let mut reserved: HashSet<String> = pattern_variables(patterns)
            .into_iter()
            .map(str::to_lowercase)
            .collect();
        for pattern in patterns {
            let path = match pattern {
                GraphPattern::Node(node) => {
                    if node.variable.is_none() || node.labels.len() > 1 {
                        return None;
                    }
                    graph.add_node(node, &mut reserved)?;
                    continue;
                }
                GraphPattern::Path(path) => path,
            };
            let mut from = graph.add_node(&path.start_node, &mut reserved)?;
            for segment in &path.segments {
                if segment.relationship.length.is_some() {
                    return None;
                }
                let to = graph.add_node(&segment.end_node, &mut reserved)?;
                graph.edges.push(Edge {
                    from,
                    relationship: segment.relationship.clone(),
                    to: to.clone(),
                });
                from = to;
            }
        }
        Some(graph)
    }

    /// Register a mention of a node and return its variable, naming anonymous nodes
    /// without colliding with any name in `reserved`.
    ///
    /// Returns `None` when a repeated mention repeats an inline property key already present
    /// on this variable or specifies a conflicting label, because merging into a single
    /// `NodePattern` cannot preserve both constraints.
    fn add_node(&mut self, node: &NodePattern, reserved: &mut HashSet<String>) -> Option<String> {
        let variable = match &node.variable {
            Some(v) => v.clone(),
            None => {
                let mut n = self.nodes.len();
                let candidate = loop {
                    let name = format!("_anon_{n}");
                    if !reserved.contains(&name) {
                        break name;
                    }
                    n += 1;
                };
                reserved.insert(candidate.clone());
                candidate
            }
        };
        match self
            .nodes
            .iter_mut()
            .find(|n| n.variable.as_deref() == Some(&variable))
        {
            Some(existing) => {
                if !existing.labels.is_empty()
                    && !node.labels.is_empty()
                    && !existing.labels[0].eq_ignore_ascii_case(&node.labels[0])
                {
                    return None;
                }
                if node
                    .properties
                    .keys()
                    .any(|key| existing.properties.contains_key(key))
                {
                    return None;
                }
                if existing.labels.is_empty() {
                    existing.labels = node.labels.clone();
                }
                existing.properties.extend(node.properties.clone());
            }
            None => self.nodes.push(NodePattern {
                variable: Some(variable.clone()),
                ..node.clone()
            }),
        }
        Some(variable)
    }

    fn is_connected(&self) -> bool {
        let Some(first) = self.nodes.first().and_then(|n| n.variable.as_deref()) else {
            return true;
        };
        let mut reached: HashSet<&str> = HashSet::from([first]);
        let mut changed = true;
        while changed {
            changed = false;
            for edge in &self.edges {
                let (a, b) = (edge.from.as_str(), edge.to.as_str());
                if reached.contains(a) != reached.contains(b) {
                    reached.insert(a);
                    reached.insert(b);
                    changed = true;
                }
            }
        }
        reached.len() == self.nodes.len()
    }

    /// Pick the `(start_variable, edge_order)` with the lowest estimated total work across
    /// all unfiltered starts and connected edge orders.
    ///
    /// Returns `None` when the pattern has fewer than two or more than
    /// [`MAX_COST_ORDER_EDGES`] edges, any node lacks a positive row count, or any edge
    /// lacks fan-out statistics. A single hop keeps its written direction, which scans the
    /// start table sequentially.
    fn cost_based_order<'a>(
        &'a self,
        filter: Option<&BooleanExpression>,
        fan_out: &FanOut,
        coverage: &FanOut,
        node_rows: &HashMap<String, usize>,
    ) -> Option<(&'a str, Vec<usize>)> {
        if !(2..=MAX_COST_ORDER_EDGES).contains(&self.edges.len()) {
            return None;
        }
        let rows_by_var: HashMap<&str, f64> = self
            .nodes
            .iter()
            .map(|n| {
                if n.labels.len() != 1 {
                    return None;
                }
                let r = *node_rows.get(&n.labels[0].to_lowercase())?;
                (r > 0).then_some((name(n), r as f64))
            })
            .collect::<Option<_>>()?;
        let terms = filter.map(conjuncts).unwrap_or_default();
        let can_filter = |rel: &RelationshipPattern| {
            let (Some(var), [kind]) = (&rel.variable, rel.types.as_slice()) else {
                return false;
            };
            // A repeated type needs edge identity, which rules out ScanFilteredEdges.
            rel.direction != RelationshipDirection::Undirected
                && rel.properties.is_empty()
                && terms.iter().any(|term| {
                    score_conjunct(term, var, None).is_some_and(|s| s > Selectivity::Weak)
                })
                && self
                    .edges
                    .iter()
                    .filter(|e| {
                        e.relationship
                            .types
                            .iter()
                            .any(|t| t.eq_ignore_ascii_case(kind))
                    })
                    .count()
                    == 1
        };
        let edge_stats: Vec<(f64, f64, f64, f64, bool)> = self
            .edges
            .iter()
            .map(|e| {
                Some((
                    hop_fan_out(fan_out, &e.relationship, true)?,
                    hop_fan_out(fan_out, &e.relationship, false)?,
                    hop_effective_fan_out(fan_out, Some(coverage), &e.relationship, true)?,
                    hop_effective_fan_out(fan_out, Some(coverage), &e.relationship, false)?,
                    can_filter(&e.relationship),
                ))
            })
            .collect::<Option<_>>()?;
        let ord_pairs = filter.map(ordering_pairs).unwrap_or_default();

        struct Search<'g, 's, 'f> {
            graph: &'g PatternGraph,
            rows_by_var: &'s HashMap<&'g str, f64>,
            edge_stats: &'s [(f64, f64, f64, f64, bool)],
            ord_pairs: &'f [(&'f str, &'f str)],
            best_cost: f64,
            best_start: &'g str,
            best_order: Vec<usize>,
        }

        impl<'g, 's, 'f> Search<'g, 's, 'f> {
            #[allow(clippy::too_many_arguments)]
            fn dfs(
                &mut self,
                start: &'g str,
                bound: &mut HashSet<&'g str>,
                used: &mut [bool],
                applied_ord: u64,
                rows: f64,
                cost: f64,
                order: &mut Vec<usize>,
            ) {
                if cost >= self.best_cost {
                    return;
                }
                if order.len() == self.graph.edges.len() {
                    self.best_cost = cost;
                    self.best_start = start;
                    self.best_order.clear();
                    self.best_order.extend_from_slice(order);
                    return;
                }
                let closing = self.graph.edges.iter().enumerate().find(|(i, e)| {
                    !used[*i] && bound.contains(e.from.as_str()) && bound.contains(e.to.as_str())
                });
                let candidates: Vec<usize> = if let Some((i, _)) = closing {
                    vec![i]
                } else {
                    self.graph
                        .edges
                        .iter()
                        .enumerate()
                        .filter(|(i, e)| {
                            !used[*i]
                                && (bound.contains(e.from.as_str())
                                    || bound.contains(e.to.as_str()))
                        })
                        .map(|(i, _)| i)
                        .collect()
                };
                for i in candidates {
                    let e = &self.graph.edges[i];
                    let from_bound = bound.contains(e.from.as_str());
                    let to_bound = bound.contains(e.to.as_str());
                    let (fan_t, fan_f, eff_t, eff_f, filtered) = self.edge_stats[i];
                    used[i] = true;
                    order.push(i);
                    if from_bound && to_bound {
                        let (list_len, dst) = if fan_t <= fan_f {
                            (fan_t, e.to.as_str())
                        } else {
                            (fan_f, e.from.as_str())
                        };
                        let dst_rows = self.rows_by_var[dst];
                        let sel = (list_len / dst_rows).clamp(1e-4, 1.0);
                        let new_rows = rows * sel;
                        let work = rows * (1.0 + 0.5 * list_len);
                        self.dfs(
                            start,
                            bound,
                            used,
                            applied_ord,
                            new_rows,
                            cost + work,
                            order,
                        );
                    } else {
                        let (dst, mult) = if from_bound {
                            (e.to.as_str(), if order.len() == 1 { eff_t } else { fan_t })
                        } else {
                            (
                                e.from.as_str(),
                                if order.len() == 1 { eff_f } else { fan_f },
                            )
                        };
                        let mut new_rows = rows * mult;
                        bound.insert(dst);
                        let mut new_applied = applied_ord;
                        for (k, (a, b)) in self.ord_pairs.iter().enumerate() {
                            if k < 64
                                && (new_applied & (1u64 << k)) == 0
                                && bound.contains(a)
                                && bound.contains(b)
                            {
                                new_rows *= 0.5;
                                new_applied |= 1u64 << k;
                            }
                        }
                        // Credit a filtered scan only at the start. Later CSR hops
                        // still visit each neighbour and build a full edge mask.
                        if order.len() == 1 && filtered {
                            new_rows *= 0.5;
                        }
                        self.dfs(
                            start,
                            bound,
                            used,
                            new_applied,
                            new_rows,
                            cost + new_rows,
                            order,
                        );
                        bound.remove(dst);
                    }
                    order.pop();
                    used[i] = false;
                }
            }
        }

        let mut search = Search {
            graph: self,
            rows_by_var: &rows_by_var,
            edge_stats: &edge_stats,
            ord_pairs: &ord_pairs,
            best_cost: f64::INFINITY,
            best_start: name(&self.nodes[0]),
            best_order: Vec::with_capacity(self.edges.len()),
        };
        let mut bound = HashSet::with_capacity(self.nodes.len());
        let mut used = vec![false; self.edges.len()];
        let mut order = Vec::with_capacity(self.edges.len());
        for node in &self.nodes {
            let s = name(node);
            let n0 = rows_by_var[s];
            bound.clear();
            bound.insert(s);
            order.clear();
            search.dfs(s, &mut bound, &mut used, 0, n0, n0, &mut order);
        }
        (search.best_order.len() == self.edges.len())
            .then_some((search.best_start, search.best_order))
    }

    fn emit_order(
        &self,
        start: &str,
        order: &[usize],
        fan_out: &FanOut,
    ) -> (Vec<GraphPattern>, bool) {
        let mut bound: HashSet<String> = HashSet::from([start.to_string()]);
        let mut paths = Vec::new();
        let first_mention = |variable: &str, bound: &HashSet<String>| -> NodePattern {
            let node = self.node(variable);
            if bound.contains(variable) {
                NodePattern {
                    properties: HashMap::new(),
                    ..node.clone()
                }
            } else {
                node.clone()
            }
        };
        let finish = |start_node: NodePattern, segments: Vec<PathSegment>| {
            GraphPattern::Path(PathPattern {
                start_node,
                segments,
                shortest: None,
                variable: None,
            })
        };

        let mut current = start.to_string();
        let mut start_node = self.node(start).clone();
        let mut segments = Vec::new();
        let mut orientation_changed = false;
        for &i in order {
            let edge = &self.edges[i];
            let prefer_current =
                edge.from == current || (edge.to != current && bound.contains(edge.from.as_str()));
            let both_bound = bound.contains(edge.from.as_str()) && bound.contains(edge.to.as_str());
            let (forward, edge_flipped) = if both_bound {
                match (
                    hop_fan_out(fan_out, &edge.relationship, true),
                    hop_fan_out(fan_out, &edge.relationship, false),
                ) {
                    (Some(from_out), Some(from_in)) if from_out != from_in => {
                        let forward = from_out < from_in;
                        (forward, !forward)
                    }
                    _ => (prefer_current, false),
                }
            } else {
                (prefer_current, !prefer_current)
            };
            orientation_changed |= edge_flipped;
            let (from, relationship, next) = if forward {
                (&edge.from, edge.relationship.clone(), &edge.to)
            } else {
                (&edge.to, reversed(&edge.relationship), &edge.from)
            };
            if *from != current {
                if !segments.is_empty() {
                    paths.push(finish(start_node, std::mem::take(&mut segments)));
                }
                start_node = first_mention(from, &bound);
            }
            let end_node = first_mention(next, &bound);
            bound.insert(next.clone());
            segments.push(PathSegment {
                relationship,
                end_node,
            });
            current = next.clone();
        }
        if !segments.is_empty() {
            paths.push(finish(start_node, segments));
        }
        (paths, orientation_changed)
    }

    /// Re-emit every edge as paths that each start at an already-bound variable,
    /// beginning at `start`, taking edges in the order [`Self::next_edge`] picks. A path
    /// keeps extending while the next edge leaves its last node. Also returns the edges'
    /// indices in the order taken and whether any edge's chosen orientation changed from
    /// how it was written.
    ///
    /// Endpoint coverage weighting is applied only to the initial expansion from an
    /// unfiltered node scan (`start_unfiltered && order.is_empty()`), where every node of
    /// the label is scanned once so `fan_out * coverage = edges / node_rows` estimates the
    /// first hop's output cardinality. Subsequent expansions and filtered starts retain
    /// conditional mean fan-out, because reached or filtered subsets can have a very
    /// different participation rate from the label as a whole.
    fn traverse_from(
        &self,
        start: &str,
        start_unfiltered: bool,
        fan_out: Option<&FanOut>,
        coverage: Option<&FanOut>,
    ) -> (Vec<GraphPattern>, Vec<usize>, bool) {
        let mut bound: HashSet<String> = HashSet::from([start.to_string()]);
        let mut used = vec![false; self.edges.len()];
        let mut order = Vec::new();
        let mut paths = Vec::new();
        // Inline properties are applied where a node is first bound, once.
        let first_mention = |variable: &str, bound: &HashSet<String>| -> NodePattern {
            let node = self.node(variable);
            if bound.contains(variable) {
                NodePattern {
                    properties: HashMap::new(),
                    ..node.clone()
                }
            } else {
                node.clone()
            }
        };
        let finish = |start_node: NodePattern, segments: Vec<PathSegment>| {
            GraphPattern::Path(PathPattern {
                start_node,
                segments,
                shortest: None,
                variable: None,
            })
        };

        let mut current = start.to_string();
        let mut start_node = self.node(start).clone();
        let mut segments = Vec::new();
        let mut orientation_changed = false;
        while let Some(i) = self.next_edge(
            &current,
            &bound,
            &used,
            fan_out,
            coverage.filter(|_| start_unfiltered && order.is_empty()),
        ) {
            used[i] = true;
            order.push(i);
            let edge = &self.edges[i];
            // Walk closing edges from the lower conditional fan-out endpoint so a hub's
            // adjacency list is never scanned when the other end is cheap. Otherwise, or
            // on a tie / missing stats, walk from the current node when the edge touches it.
            let prefer_current =
                edge.from == current || (edge.to != current && bound.contains(edge.from.as_str()));
            let both_bound = bound.contains(edge.from.as_str()) && bound.contains(edge.to.as_str());
            let (forward, edge_flipped) = if both_bound {
                match fan_out.and_then(|f| {
                    Some((
                        hop_fan_out(f, &edge.relationship, true)?,
                        hop_fan_out(f, &edge.relationship, false)?,
                    ))
                }) {
                    Some((from_out, from_in)) if from_out != from_in => {
                        let forward = from_out < from_in;
                        (forward, !forward)
                    }
                    _ => (prefer_current, false),
                }
            } else {
                (prefer_current, !prefer_current)
            };
            orientation_changed |= edge_flipped;
            let (from, relationship, next) = if forward {
                (&edge.from, edge.relationship.clone(), &edge.to)
            } else {
                (&edge.to, reversed(&edge.relationship), &edge.from)
            };
            if *from != current {
                if !segments.is_empty() {
                    paths.push(finish(start_node, std::mem::take(&mut segments)));
                }
                start_node = first_mention(from, &bound);
            }
            let end_node = first_mention(next, &bound);
            bound.insert(next.clone());
            segments.push(PathSegment {
                relationship,
                end_node,
            });
            current = next.clone();
        }
        if !segments.is_empty() {
            paths.push(finish(start_node, segments));
        }
        (paths, order, orientation_changed)
    }

    /// The next unused edge with a bound end.
    ///
    /// With fan-out statistics: a closing edge (both ends bound) first, since it only
    /// removes rows, ordered among ready closing edges by the smaller of its two
    /// conditional mean fan-outs (unstatsed closing edges after statsed ones, still before
    /// all open hops); then the open edge with the smallest mean fan-out from its bound
    /// end (weighted by `coverage` when provided for an unfiltered initial scan, conditional
    /// fan-out otherwise), so rows multiply as late as possible. Without them, or on a tie:
    /// an edge leaving the current node, then textual order.
    fn next_edge(
        &self,
        current: &str,
        bound: &HashSet<String>,
        used: &[bool],
        fan_out: Option<&FanOut>,
        coverage: Option<&FanOut>,
    ) -> Option<usize> {
        let rank = |e: &Edge| {
            let (from, to) = (
                bound.contains(e.from.as_str()),
                bound.contains(e.to.as_str()),
            );
            let (tier, cost) = match fan_out {
                None => (1u8, 0.0),
                Some(f) if from && to => (
                    0u8,
                    hop_fan_out(f, &e.relationship, true)
                        .zip(hop_fan_out(f, &e.relationship, false))
                        .map_or(f64::INFINITY, |(from_out, from_in)| from_out.min(from_in)),
                ),
                // An edge without statistics goes after every edge with them.
                Some(f) => (
                    1u8,
                    hop_effective_fan_out(f, coverage, &e.relationship, from)
                        .unwrap_or(f64::INFINITY),
                ),
            };
            (tier, cost, e.from != current && e.to != current)
        };
        self.edges
            .iter()
            .enumerate()
            .filter(|(i, e)| {
                !used[*i] && (bound.contains(e.from.as_str()) || bound.contains(e.to.as_str()))
            })
            .map(|(i, e)| (rank(e), i))
            .min_by(|((ta, ca, na), ia), ((tb, cb, nb), ib)| {
                ta.cmp(tb)
                    .then_with(|| ca.total_cmp(cb))
                    .then(na.cmp(nb))
                    .then(ia.cmp(ib))
            })
            .map(|(_, i)| i)
    }

    fn node(&self, variable: &str) -> &NodePattern {
        self.nodes
            .iter()
            .find(|n| n.variable.as_deref() == Some(variable))
            .expect("every edge endpoint is a registered node")
    }
}

/// The same relationship pattern read from its other end.
pub(crate) fn reversed(relationship: &RelationshipPattern) -> RelationshipPattern {
    let direction = match relationship.direction {
        RelationshipDirection::Outgoing => RelationshipDirection::Incoming,
        RelationshipDirection::Incoming => RelationshipDirection::Outgoing,
        RelationshipDirection::Undirected => RelationshipDirection::Undirected,
    };
    RelationshipPattern {
        direction,
        ..relationship.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::parse_cypher_query;

    fn config() -> GraphConfig {
        GraphConfig::builder()
            .node_table("Forum", "id")
            .node_table("Person", "id")
            .node_table("Tag", "id")
            .node_table("Tagclass", "id")
            .rel_table("hasMember", "Forum", "Person", "src", "dst")
            .rel_table("forumHasTag", "Forum", "Tag", "src", "dst")
            .rel_table("hasType", "Tag", "Tagclass", "src", "dst")
            .build()
            .unwrap()
    }

    fn reorder(cypher: &str) -> Option<String> {
        let ast = parse_cypher_query(cypher).unwrap();
        let crate::ast::ReadingClause::Match(clause) = &ast.reading_clauses[0] else {
            panic!("expected MATCH");
        };
        let filter = ast.where_clause.as_ref().map(|w| &w.expression);
        reorder_patterns(&clause.patterns, filter, &config(), None, None, None)
            .map(|ps| describe(&ps))
    }

    /// `a>b,b<c` style summary: start variable then each hop's direction and end.
    fn describe(patterns: &[GraphPattern]) -> String {
        patterns
            .iter()
            .map(|p| {
                let GraphPattern::Path(path) = p else {
                    unreachable!()
                };
                let mut s = path.start_node.variable.clone().unwrap();
                for seg in &path.segments {
                    s.push(match seg.relationship.direction {
                        RelationshipDirection::Outgoing => '>',
                        RelationshipDirection::Incoming => '<',
                        RelationshipDirection::Undirected => '-',
                    });
                    s.push_str(seg.end_node.variable.as_deref().unwrap());
                }
                s
            })
            .collect::<Vec<_>>()
            .join(",")
    }

    #[test]
    fn starts_at_the_filtered_end_and_reverses_segments() {
        let q = "MATCH (f:Forum)-[:forumHasTag]->(:Tag)-[:hasType]->(tc:Tagclass) \
                 WHERE tc.name = 'Athlete' RETURN f.id";
        assert_eq!(reorder(q).as_deref(), Some("tc<_anon_1<f"));
    }

    #[test]
    fn id_equality_beats_other_equality_and_patterns_restart_from_bound_nodes() {
        let q = "MATCH (f:Forum)-[:hasMember]->(p:Person), (f)-[:forumHasTag]->(t:Tag) \
                 WHERE p.id = 7 AND t.name = 'x' RETURN f.id";
        assert_eq!(reorder(q).as_deref(), Some("p<f>t"));
    }

    #[test]
    fn keeps_text_order_when_nothing_beats_the_first_node() {
        assert_eq!(
            reorder("MATCH (a:Person)-[:hasMember]->(b:Person) RETURN b.id"),
            None
        );
        assert_eq!(
            reorder(
                "MATCH (f:Forum)-[:hasMember]->(p:Person) WHERE f.id = 1 AND p.id = 2 RETURN f"
            ),
            None
        );
        // Conjuncts over two variables say nothing about either one.
        assert_eq!(
            reorder("MATCH (f:Forum)-[:hasMember]->(p:Person) WHERE p.id = f.id RETURN f"),
            None
        );
    }

    #[test]
    fn inline_properties_follow_their_node() {
        let q = "MATCH (f:Forum)-[:forumHasTag]->(t:Tag {name: 'x'}) RETURN f.id";
        let ast = parse_cypher_query(q).unwrap();
        let crate::ast::ReadingClause::Match(clause) = &ast.reading_clauses[0] else {
            panic!();
        };
        let out = reorder_patterns(&clause.patterns, None, &config(), None, None, None).unwrap();
        let GraphPattern::Path(path) = &out[0] else {
            panic!()
        };
        assert_eq!(path.start_node.variable.as_deref(), Some("t"));
        assert!(path.start_node.properties.contains_key("name"));
        assert!(path.segments[0].end_node.properties.is_empty());
    }

    #[test]
    fn closing_edges_and_unsupported_shapes() {
        // A cycle: the closing edge is emitted between two bound variables.
        let q = "MATCH (a:Person)-[:hasMember]->(f:Forum), (f)-[:forumHasTag]->(t:Tag), \
                 (a)-[:hasType]->(t) WHERE t.name = 'x' RETURN a";
        assert_eq!(reorder(q).as_deref(), Some("t<f<a>t"));
        // Variable-length segments and disconnected patterns are left alone.
        assert_eq!(
            reorder("MATCH (a:Person)-[:hasMember*1..2]->(b:Person) WHERE b.id = 1 RETURN a"),
            None
        );
        assert_eq!(
            reorder("MATCH (a:Person)-[:hasMember]->(b:Forum), (c:Tag)-[:hasType]->(d:Tagclass) WHERE d.id = 1 RETURN a"),
            None
        );
    }

    #[test]
    fn filtered_middle_relationship_starts_the_walk() {
        let ast = parse_cypher_query(
            "MATCH (p:Person)<-[:hasMember]-(f:Forum)-[r:forumHasTag]->(t:Tag)-[:hasType]->(c:Tagclass) WHERE r.weight < 1 RETURN count(*)",
        ).unwrap();
        let crate::ast::ReadingClause::Match(clause) = &ast.reading_clauses[0] else {
            panic!("expected MATCH");
        };
        let graph = PatternGraph::from_patterns(&clause.patterns).unwrap();
        let mut fan = FanOut::new();
        for forward in [true, false] {
            fan.insert(("hasmember".into(), forward), 1.0);
            fan.insert(("forumhastag".into(), forward), 12.0);
            fan.insert(("hastype".into(), forward), 1.0);
        }
        let rows = ["person", "forum", "tag", "tagclass"]
            .map(|v| (v.to_string(), 1000))
            .into();
        let mut coverage: FanOut = fan.keys().map(|k| (k.clone(), 1.0)).collect();
        // A reverse hop can have higher conditional fan-out even with one
        // edge per node overall, as on the sparse benchmark graph.
        fan.insert(("hasmember".into(), true), 1.6);
        coverage.insert(("hasmember".into(), true), 1.0 / 1.6);
        let filter = ast.where_clause.as_ref().map(|w| &w.expression);
        let order = |predicate, coverage: &FanOut| {
            graph
                .cost_based_order(predicate, &fan, coverage, &rows)
                .unwrap()
                .1
        };
        assert_ne!(order(None, &coverage)[0], 1);
        assert_eq!(order(filter, &coverage)[0], 1);
        // Reusing the type requires edge identity, so the scan cannot replace the hop.
        let mut repeated = PatternGraph::from_patterns(&clause.patterns).unwrap();
        repeated.edges[2].relationship.types = vec!["forumHasTag".into()];
        assert_eq!(
            repeated
                .cost_based_order(filter, &fan, &coverage, &rows)
                .unwrap()
                .1[0],
            0
        );
        // An even sparser first hop still wins.
        for forward in [true, false] {
            coverage.insert(("hasmember".into(), forward), 0.01);
        }
        assert_eq!(order(filter, &coverage)[0], 0);
    }

    #[test]
    fn hops_follow_closing_edges_then_the_smallest_fan_out() {
        // Mean fan-out per (type, outgoing): a forum has 50 members and 2 tags, a person
        // belongs to 3 forums, a tag has one class.
        let fan_out: FanOut = [
            (("hasmember".to_string(), true), 50.0),
            (("hasmember".to_string(), false), 3.0),
            (("forumhastag".to_string(), true), 2.0),
            (("forumhastag".to_string(), false), 40.0),
            (("hastype".to_string(), true), 1.0),
        ]
        .into();
        let reorder = |cypher: &str| {
            let ast = parse_cypher_query(cypher).unwrap();
            let crate::ast::ReadingClause::Match(clause) = &ast.reading_clauses[0] else {
                panic!("expected MATCH");
            };
            reorder_patterns(
                &clause.patterns,
                None,
                &config(),
                Some(&fan_out),
                None,
                None,
            )
            .map(|ps| describe(&ps))
        };
        // The start stays at the anchor; its tags (2) come before its members (50).
        let star = "MATCH (f:Forum {id: 1})-[:hasMember]->(p:Person), (f)-[:forumHasTag]->(t:Tag) RETURN p, t";
        assert_eq!(reorder(star).as_deref(), Some("f>t,f>p"));
        // Once `t` is bound, the second edge between `f` and `t` closes before the
        // cheaper hop to the tag class (1), oriented from `f` (2) rather than `t` (40).
        let cycle =
            "MATCH (f:Forum {id: 1})-[:forumHasTag]->(t:Tag), (t)-[:hasType]->(c:Tagclass), \
                     (f)-[:forumHasTag]->(t) RETURN c";
        assert_eq!(reorder(cycle).as_deref(), Some("f>t,f>t>c"));
        // Already cheapest first: the text is kept.
        let kept = "MATCH (f:Forum {id: 1})-[:forumHasTag]->(t:Tag), (f)-[:hasMember]->(p:Person) RETURN p";
        assert_eq!(reorder(kept), None);
    }

    #[test]
    fn coverage_breaks_fan_out_ties_and_preserves_none_fallback() {
        // Q30 shape: conditional out-degree is 1.0 for every edge, but only half of
        // comments reply to a post (`replyOfPost` coverage = 0.5 vs 1.0).
        let q = "MATCH (c:Comment)-[:commentHasCreator]->(creator:Person), \
                 (c)-[:replyOfPost]->(post:Post), \
                 (post)-[:postHasCreator]->(creator) \
                 RETURN count(c)";
        let ast = parse_cypher_query(q).unwrap();
        let crate::ast::ReadingClause::Match(clause) = &ast.reading_clauses[0] else {
            panic!("expected MATCH");
        };
        let fan_out: FanOut = [
            (("commenthascreator".to_string(), true), 1.0),
            (("commenthascreator".to_string(), false), 100.0),
            (("replyofpost".to_string(), true), 1.0),
            (("replyofpost".to_string(), false), 10.0),
            (("posthascreator".to_string(), true), 1.0),
            (("posthascreator".to_string(), false), 100.0),
        ]
        .into();
        let coverage: FanOut = [
            (("commenthascreator".to_string(), true), 1.0),
            (("replyofpost".to_string(), true), 0.5),
            (("posthascreator".to_string(), true), 1.0),
        ]
        .into();

        // With coverage: picks c>post (0.5) first, then post>creator (1.0, touches current),
        // then closes c>creator (-1.0), oriented from the lower conditional fan-out end `c`
        // (1.0 < 100.0) rather than `creator<c`.
        assert_eq!(
            reorder_patterns(
                &clause.patterns,
                None,
                &config(),
                Some(&fan_out),
                Some(&coverage),
                None,
            )
            .map(|ps| describe(&ps))
            .as_deref(),
            Some("c>post>creator,c>creator")
        );

        // Without coverage (None): all outgoing fan-outs tie at 1.0, so textual order
        // wins (`order.is_sorted()` -> returns None, keeping the query as written).
        assert_eq!(
            reorder_patterns(
                &clause.patterns,
                None,
                &config(),
                Some(&fan_out),
                None,
                None
            ),
            None
        );

        // Missing coverage entry defaults to 1.0, preserving the same tie-break as None.
        let empty_coverage = FanOut::new();
        assert_eq!(
            reorder_patterns(
                &clause.patterns,
                None,
                &config(),
                Some(&fan_out),
                Some(&empty_coverage),
                None,
            ),
            None
        );
    }

    #[test]
    fn closing_edge_walks_from_lower_fan_out_endpoint_and_keeps_ties() {
        let q = "MATCH (c:Comment)-[:commentHasCreator]->(creator:Person), \
                 (c)-[:replyOfPost]->(post:Post), \
                 (post)-[:postHasCreator]->(creator) \
                 RETURN count(c)";
        let ast = parse_cypher_query(q).unwrap();
        let crate::ast::ReadingClause::Match(clause) = &ast.reading_clauses[0] else {
            panic!("expected MATCH");
        };
        let coverage: FanOut = [
            (("commenthascreator".to_string(), true), 1.0),
            (("replyofpost".to_string(), true), 0.5),
            (("posthascreator".to_string(), true), 1.0),
        ]
        .into();

        // Low outgoing fan-out (1.0) beats high incoming fan-out (200.0) on closing edge.
        let asymmetric: FanOut = [
            (("commenthascreator".to_string(), true), 1.0),
            (("commenthascreator".to_string(), false), 200.0),
            (("replyofpost".to_string(), true), 1.0),
            (("replyofpost".to_string(), false), 10.0),
            (("posthascreator".to_string(), true), 1.0),
            (("posthascreator".to_string(), false), 100.0),
        ]
        .into();
        assert_eq!(
            reorder_patterns(
                &clause.patterns,
                None,
                &config(),
                Some(&asymmetric),
                Some(&coverage),
                None,
            )
            .map(|ps| describe(&ps))
            .as_deref(),
            Some("c>post>creator,c>creator")
        );

        // Tied conditional fan-out preserves `prefer_current` (`creator<c`).
        let tied: FanOut = [
            (("commenthascreator".to_string(), true), 1.0),
            (("commenthascreator".to_string(), false), 1.0),
            (("replyofpost".to_string(), true), 1.0),
            (("replyofpost".to_string(), false), 10.0),
            (("posthascreator".to_string(), true), 1.0),
            (("posthascreator".to_string(), false), 100.0),
        ]
        .into();
        assert_eq!(
            reorder_patterns(
                &clause.patterns,
                None,
                &config(),
                Some(&tied),
                Some(&coverage),
                None,
            )
            .map(|ps| describe(&ps))
            .as_deref(),
            Some("c>post>creator<c")
        );

        // Missing incoming direction on the closing edge also preserves `prefer_current`.
        let missing_incoming: FanOut = [
            (("commenthascreator".to_string(), true), 1.0),
            (("replyofpost".to_string(), true), 1.0),
            (("replyofpost".to_string(), false), 10.0),
            (("posthascreator".to_string(), true), 1.0),
            (("posthascreator".to_string(), false), 100.0),
        ]
        .into();
        assert_eq!(
            reorder_patterns(
                &clause.patterns,
                None,
                &config(),
                Some(&missing_incoming),
                Some(&coverage),
                None,
            )
            .map(|ps| describe(&ps))
            .as_deref(),
            Some("c>post>creator<c")
        );
    }

    #[test]
    fn undirected_effective_fan_out_multiplies_each_direction_by_its_coverage() {
        let fan_out: FanOut = [
            (("knows".to_string(), true), 10.0),
            (("knows".to_string(), false), 20.0),
        ]
        .into();
        let coverage: FanOut = [
            (("knows".to_string(), true), 0.5),
            (("knows".to_string(), false), 0.25),
        ]
        .into();
        let rel = RelationshipPattern {
            variable: None,
            types: vec!["knows".to_string()],
            direction: RelationshipDirection::Undirected,
            length: None,
            properties: HashMap::new(),
        };
        // 10.0 * 0.5 + 20.0 * 0.25 = 5.0 + 5.0 = 10.0
        assert_eq!(
            hop_effective_fan_out(&fan_out, Some(&coverage), &rel, true),
            Some(10.0)
        );
        // Without coverage: 10.0 + 20.0 = 30.0 (and hop_fan_out is unchanged).
        assert_eq!(hop_fan_out(&fan_out, &rel, true), Some(30.0));
        // Missing fan-out stays None (so next_edge treats it as f64::INFINITY).
        let empty = FanOut::new();
        assert_eq!(
            hop_effective_fan_out(&empty, Some(&coverage), &rel, true),
            None
        );
    }

    #[test]
    fn coverage_applies_only_to_initial_unfiltered_scan() {
        // Dense has conditional fan-out 1.0 (coverage 1.0 -> effective 1.0).
        // Sparse has conditional fan-out 500.5 (coverage 0.0002 -> effective 0.1001).
        let fan_out: FanOut = [
            (("p".to_string(), true), 1.0),
            (("p".to_string(), false), 500.5),
            (("dense".to_string(), true), 1.0),
            (("dense".to_string(), false), 1.0),
            (("sparse".to_string(), true), 500.5),
            (("sparse".to_string(), false), 1.0),
        ]
        .into();
        let coverage: FanOut = [
            (("p".to_string(), true), 0.1),
            (("dense".to_string(), true), 0.9999),
            (("sparse".to_string(), true), 0.0002),
        ]
        .into();
        let run = |cypher: &str| {
            let ast = parse_cypher_query(cypher).unwrap();
            let crate::ast::ReadingClause::Match(clause) = &ast.reading_clauses[0] else {
                panic!("expected MATCH");
            };
            let filter = ast.where_clause.as_ref().map(|w| &w.expression);
            reorder_patterns(
                &clause.patterns,
                filter,
                &config(),
                Some(&fan_out),
                Some(&coverage),
                None,
            )
            .map(|ps| describe(&ps))
        };

        // Unfiltered query reaching b after hop P: second expansion must use conditional
        // fan-out (Dense 1.0 < Sparse 500.5), keeping Dense first and reordering Sparse first.
        assert_eq!(
            run("MATCH (a:N)-[:P]->(b:N)-[:Dense]->(d:N), (b)-[:Sparse]->(c:N) RETURN a, c, d"),
            None
        );
        assert_eq!(
            run("MATCH (a:N)-[:P]->(b:N)-[:Sparse]->(c:N), (b)-[:Dense]->(d:N) RETURN a, c, d")
                .as_deref(),
            Some("a>b>d,b>c")
        );

        // Filtered start at b (inline property or WHERE): must use conditional fan-out.
        assert_eq!(
            run("MATCH (b:N {id: 0})-[:Dense]->(d:N), (b)-[:Sparse]->(c:N) RETURN c, d"),
            None
        );
        assert_eq!(
            run("MATCH (b:N)-[:Dense]->(d:N), (b)-[:Sparse]->(c:N) WHERE b.id = 0 RETURN c, d"),
            None
        );
        assert_eq!(
            run("MATCH (b:N {id: 0})-[:Sparse]->(c:N), (b)-[:Dense]->(d:N) RETURN c, d").as_deref(),
            Some("b>d,b>c")
        );

        // Unfiltered start at b: initial full label scan uses coverage (Sparse 0.1001 < Dense 0.9999).
        assert_eq!(
            run("MATCH (b:N)-[:Dense]->(d:N), (b)-[:Sparse]->(c:N) RETURN b, c, d").as_deref(),
            Some("b>c,b>d")
        );
    }

    #[test]
    fn repeated_inline_property_keys_and_conflicting_labels_skip_rewrite() {
        let fan_out: FanOut = [
            (("r".to_string(), true), 1.0),
            (("s".to_string(), true), 1.0),
            (("hasmember".to_string(), true), 50.0),
            (("hastype".to_string(), true), 1.0),
        ]
        .into();
        let coverage: FanOut = [
            (("r".to_string(), true), 1.0),
            (("s".to_string(), true), 0.5),
        ]
        .into();
        let run = |cypher: &str| {
            let ast = parse_cypher_query(cypher).unwrap();
            let crate::ast::ReadingClause::Match(clause) = &ast.reading_clauses[0] else {
                panic!("expected MATCH");
            };
            reorder_patterns(
                &clause.patterns,
                None,
                &config(),
                Some(&fan_out),
                Some(&coverage),
                None,
            )
            .map(|ps| describe(&ps))
        };

        // Repeated inline property key on the same variable must not overwrite the first constraint.
        assert_eq!(
            run("MATCH (n:N {id: 2})-[:R]->(x:N), (n:N {id: 1})-[:S]->(y:N) RETURN n.id"),
            None
        );
        assert_eq!(
            run("MATCH (a:N)-[:R]->(n:N {id: 2}), (n:N {id: 1})-[:S]->(y:N) RETURN n.id"),
            None
        );
        // Conflicting labels on the same variable must be left for the planner to reject.
        assert_eq!(
            run("MATCH (n:Forum)-[:hasMember]->(p:Person), (n:Tag)-[:hasType]->(tc:Tagclass) RETURN n"),
            None
        );
        // Distinct property keys on repeated mentions of the same variable still merge and reorder.
        assert_eq!(
            run("MATCH (a:Forum)-[:hasMember]->(p:Person {name: 'x'}), (p:Person {id: 1})-[:hasType]->(t:Tag) RETURN p")
                .as_deref(),
            Some("p>t,p<a")
        );
    }

    #[test]
    fn closing_edge_orientation_works_even_when_edge_order_is_sorted() {
        let fan_out: FanOut = [
            (("commenthascreator".to_string(), true), 1.0),
            (("commenthascreator".to_string(), false), 200.0),
            (("replyofpost".to_string(), true), 1.0),
            (("replyofpost".to_string(), false), 10.0),
            (("posthascreator".to_string(), true), 1.0),
            (("posthascreator".to_string(), false), 100.0),
        ]
        .into();
        let coverage: FanOut = [
            (("commenthascreator".to_string(), true), 1.0),
            (("replyofpost".to_string(), true), 0.5),
            (("posthascreator".to_string(), true), 1.0),
        ]
        .into();
        let run = |cypher: &str, f: &FanOut| {
            let ast = parse_cypher_query(cypher).unwrap();
            let crate::ast::ReadingClause::Match(clause) = &ast.reading_clauses[0] else {
                panic!("expected MATCH");
            };
            reorder_patterns(
                &clause.patterns,
                None,
                &config(),
                Some(f),
                Some(&coverage),
                None,
            )
            .map(|ps| describe(&ps))
        };

        // Chained spelling: edges are already in [0, 1, 2] order, but the closing edge
        // `<-[:commentHasCreator]-(c)` is written from the high-degree `creator` end.
        // Rewriting must flip it to `c>creator` instead of returning None.
        let chained = "MATCH (c:Comment)-[:replyOfPost]->(post:Post)\
                       -[:postHasCreator]->(creator:Person)<-[:commentHasCreator]-(c) \
                       RETURN count(c)";
        assert_eq!(
            run(chained, &fan_out).as_deref(),
            Some("c>post>creator,c>creator")
        );

        // Comma spelling already walking the closing edge from `c`: kept as written (None).
        let already_cheap = "MATCH (c:Comment)-[:replyOfPost]->(post:Post)\
                             -[:postHasCreator]->(creator:Person), \
                             (c)-[:commentHasCreator]->(creator) RETURN count(c)";
        assert_eq!(run(already_cheap, &fan_out), None);

        // Reversed asymmetry: if `creator` were cheaper, the comma spelling flips to `creator<c`.
        let reversed_asym: FanOut = [
            (("commenthascreator".to_string(), true), 200.0),
            (("commenthascreator".to_string(), false), 1.0),
            (("replyofpost".to_string(), true), 1.0),
            (("replyofpost".to_string(), false), 10.0),
            (("posthascreator".to_string(), true), 1.0),
            (("posthascreator".to_string(), false), 100.0),
        ]
        .into();
        assert_eq!(
            run(already_cheap, &reversed_asym).as_deref(),
            Some("c>post>creator<c")
        );

        // Tied or missing closing-edge stats on sorted phrasings keep the text as written.
        let tied: FanOut = [
            (("commenthascreator".to_string(), true), 1.0),
            (("commenthascreator".to_string(), false), 1.0),
            (("replyofpost".to_string(), true), 1.0),
            (("replyofpost".to_string(), false), 10.0),
            (("posthascreator".to_string(), true), 1.0),
            (("posthascreator".to_string(), false), 100.0),
        ]
        .into();
        assert_eq!(run(chained, &tied), None);
        assert_eq!(run(already_cheap, &tied), None);
    }

    /// `a>[:R]b,b<[:S]c` summary including relationship types.
    fn describe_with_types(patterns: &[GraphPattern]) -> String {
        patterns
            .iter()
            .map(|p| {
                let GraphPattern::Path(path) = p else {
                    unreachable!()
                };
                let mut s = path.start_node.variable.clone().unwrap();
                for seg in &path.segments {
                    let dir = match seg.relationship.direction {
                        RelationshipDirection::Outgoing => '>',
                        RelationshipDirection::Incoming => '<',
                        RelationshipDirection::Undirected => '-',
                    };
                    let types = seg.relationship.types.join("|");
                    s.push(dir);
                    s.push_str(&format!("[:{types}]"));
                    s.push_str(seg.end_node.variable.as_deref().unwrap());
                }
                s
            })
            .collect::<Vec<_>>()
            .join(",")
    }

    #[test]
    fn anonymous_nodes_never_collide_with_explicit_anon_variables() {
        let q = "MATCH (c:Comment)-[:CREATED_BY]->(:Person)-[:KNOWS]->(_anon_1:Person) \
                 WHERE _anon_1.id = 2 RETURN c.id, _anon_1.id";
        let ast = parse_cypher_query(q).unwrap();
        let crate::ast::ReadingClause::Match(clause) = &ast.reading_clauses[0] else {
            panic!("expected MATCH");
        };
        let graph = PatternGraph::from_patterns(&clause.patterns).unwrap();
        assert_eq!(graph.nodes.len(), 3, "anonymous node merged with _anon_1");
        assert_eq!(graph.edges.len(), 2);

        let filter = ast.where_clause.as_ref().map(|w| &w.expression);
        assert_eq!(
            reorder_patterns(&clause.patterns, filter, &config(), None, None, None)
                .map(|ps| describe_with_types(&ps))
                .as_deref(),
            Some("_anon_1<[:KNOWS]_anon_2<[:CREATED_BY]c")
        );
    }

    #[test]
    fn multiple_ready_closing_edges_order_by_min_fan_out() {
        let q = "MATCH (a:Forum {id: 1})-[:hasMember]->(b:Person), \
                 (a)-[:forumHasTag]->(b), (a)-[:hasType]->(b), \
                 (b)-[:open]->(c:Tag) RETURN c";
        let ast = parse_cypher_query(q).unwrap();
        let crate::ast::ReadingClause::Match(clause) = &ast.reading_clauses[0] else {
            panic!("expected MATCH");
        };
        let fan_out: FanOut = [
            (("hasmember".to_string(), true), 1.0),
            (("hasmember".to_string(), false), 10.0),
            (("forumhastag".to_string(), true), 500.0),
            (("forumhastag".to_string(), false), 200.0),
            (("hastype".to_string(), true), 100.0),
            (("hastype".to_string(), false), 1.0),
            (("open".to_string(), true), 0.5),
            (("open".to_string(), false), 1.0),
        ]
        .into();

        // Cheap closing edge `hasType` (written second; min 1.0, oriented from `b`) runs
        // before expensive closing edge `forumHasTag` (min 200.0, oriented from `b`), and
        // both precede open hop `open` (0.5).
        assert_eq!(
            reorder_patterns(
                &clause.patterns,
                None,
                &config(),
                Some(&fan_out),
                None,
                None
            )
            .map(|ps| describe_with_types(&ps))
            .as_deref(),
            Some("a>[:hasMember]b<[:hasType]a,b<[:forumHasTag]a,b>[:open]c")
        );

        // When `hasType` lacks stats, known-stats closing edge `forumHasTag` runs first,
        // and the unstatsed closing edge still precedes the open hop `open`.
        let mut missing_hastype = fan_out.clone();
        missing_hastype.remove(&("hastype".to_string(), true));
        missing_hastype.remove(&("hastype".to_string(), false));
        assert_eq!(
            reorder_patterns(
                &clause.patterns,
                None,
                &config(),
                Some(&missing_hastype),
                None,
                None,
            )
            .map(|ps| describe_with_types(&ps))
            .as_deref(),
            Some("a>[:hasMember]b<[:forumHasTag]a>[:hasType]b>[:open]c")
        );
    }

    fn implied(predicate: &str) -> Vec<BooleanExpression> {
        let ast =
            parse_cypher_query(&format!("MATCH (a), (b) WHERE {predicate} RETURN a")).unwrap();
        implied_by_disjunctions(&ast.where_clause.unwrap().expression)
    }

    fn parsed(predicates: &[&str]) -> Vec<BooleanExpression> {
        predicates
            .iter()
            .map(|p| {
                let ast =
                    parse_cypher_query(&format!("MATCH (a), (b) WHERE {p} RETURN a")).unwrap();
                ast.where_clause.unwrap().expression
            })
            .collect()
    }

    #[test]
    fn disjunctions_imply_one_predicate_per_dropped_variable() {
        // Either direction of an edge between a and b: each end narrows on its own.
        assert_eq!(
            implied("(a.id = $x AND b.id = $y) OR (a.id = $y AND b.id = $x)"),
            parsed(&["b.id = $y OR b.id = $x", "a.id = $x OR a.id = $y"]),
        );
        // A top-level conjunct beside the OR is untouched; only the OR is weakened.
        assert_eq!(
            implied("a.age > 1 AND ((a.id = 1 AND b.id = 2) OR (a.id IN [3, 4] AND b.id = 5))"),
            parsed(&["b.id = 2 OR b.id = 5", "a.id = 1 OR a.id IN [3, 4]"]),
        );
        // Dropping a leaves every branch a conjunct on b; dropping b empties one branch.
        assert_eq!(
            implied("(a.id = 1 AND b.id = 2) OR b.id = 3"),
            parsed(&["b.id = 2 OR b.id = 3"]),
        );
        // A subquery conjunct is never copied, but the rest of its branch still implies.
        assert_eq!(
            implied("(a.id = 1 AND EXISTS { (a)-[:R]->(b) }) OR (a.id = 2 AND b.id = 3)"),
            parsed(&["a.id = 1 OR a.id = 2"]),
        );
    }

    #[test]
    fn disjunctions_that_imply_nothing_new() {
        // A branch left with no conjunct implies nothing.
        assert!(implied("a.id = 1 OR b.id = 2").is_empty());
        // Nothing to drop: the implied predicate would be the OR itself.
        assert!(implied("(a.id = 1 AND a.age = 2) OR a.id = 3").is_empty());
        assert!(implied("a.id = 1 AND b.id = 2").is_empty());
    }

    #[test]
    fn unfiltered_cost_order_avoids_hub_expansion_for_t3_and_q2() {
        let run = |cypher: &str,
                   fan_out: &FanOut,
                   coverage: &FanOut,
                   node_rows: Option<&HashMap<String, usize>>| {
            let ast = parse_cypher_query(cypher).unwrap();
            let crate::ast::ReadingClause::Match(clause) = &ast.reading_clauses[0] else {
                panic!("expected MATCH");
            };
            let filter = ast.where_clause.as_ref().map(|w| &w.expression);
            reorder_patterns(
                &clause.patterns,
                filter,
                &config(),
                Some(fan_out),
                Some(coverage),
                node_rows,
            )
            .map(|ps| describe(&ps))
        };

        // triangles/t3 shape: without node_rows, greedy picks p1-knows-p2 -> p1-likes-m (huge).
        // With node_rows, cost order keeps p1->m->p2 and closes with p2-knows-p1.
        let t3 = "MATCH (p1:Person)-[:likes]->(m:Post)-[:hasCreator]->(p2:Person)-[:knows]-(p1) \
                  RETURN count(*)";
        let t3_fan_out: FanOut = [
            (("likes".to_string(), true), 40.96),
            (("likes".to_string(), false), 5.58),
            (("hascreator".to_string(), true), 1.0),
            (("hascreator".to_string(), false), 104.93),
            (("knows".to_string(), true), 12.07),
            (("knows".to_string(), false), 10.76),
        ]
        .into();
        let t3_cov: FanOut = [
            (("likes".to_string(), true), 0.94),
            (("likes".to_string(), false), 0.07),
            (("hascreator".to_string(), true), 1.0),
            (("hascreator".to_string(), false), 0.94),
            (("knows".to_string(), true), 0.73),
            (("knows".to_string(), false), 0.81),
        ]
        .into();
        let t3_rows: HashMap<String, usize> =
            [("person".to_string(), 1639), ("post".to_string(), 161074)].into();
        assert_eq!(
            run(t3, &t3_fan_out, &t3_cov, None).as_deref(),
            Some("p1-p2,p1>m>p2")
        );
        assert_eq!(run(t3, &t3_fan_out, &t3_cov, Some(&t3_rows)), None);

        // lsqb/q2 shape: with node_rows, starts at Post (0.62 -> 107k) with 1.0 fan-out hops
        // instead of Person -knows- Person -> Post (3.67M).
        let q2 = "MATCH (person1:Person)-[:knows]-(person2:Person), \
                  (person1)<-[:cCreator]-(comment:Comment)-[:replyOf]->(post:Post)-[:pCreator]->(person2) \
                  RETURN count(*)";
        let q2_fan_out: FanOut = [
            (("knows".to_string(), true), 13.57),
            (("knows".to_string(), false), 12.91),
            (("ccreator".to_string(), true), 1.0),
            (("ccreator".to_string(), false), 129.11),
            (("replyof".to_string(), true), 1.0),
            (("replyof".to_string(), false), 5.14),
            (("pcreator".to_string(), true), 1.0),
            (("pcreator".to_string(), false), 105.21),
        ]
        .into();
        let q2_cov: FanOut = [
            (("knows".to_string(), true), 0.79),
            (("knows".to_string(), false), 0.83),
            (("ccreator".to_string(), true), 1.0),
            (("ccreator".to_string(), false), 0.98),
            (("replyof".to_string(), true), 0.50),
            (("replyof".to_string(), false), 0.12),
            (("pcreator".to_string(), true), 1.0),
            (("pcreator".to_string(), false), 0.96),
        ]
        .into();
        let q2_rows: HashMap<String, usize> = [
            ("person".to_string(), 1700),
            ("post".to_string(), 172438),
            ("comment".to_string(), 215488),
        ]
        .into();
        assert_eq!(
            run(q2, &q2_fan_out, &q2_cov, Some(&q2_rows)).as_deref(),
            Some("post<comment>person1,post>person2-person1")
        );

        // Single-hop unfiltered patterns keep their written direction (avoid trading a
        // sequential scan for a random gather on the larger table).
        let one_hop = "MATCH (comment:Comment)-[:ccreator]->(p:Person) RETURN count(*)";
        assert_eq!(run(one_hop, &q2_fan_out, &q2_cov, Some(&q2_rows)), None);
    }
}
