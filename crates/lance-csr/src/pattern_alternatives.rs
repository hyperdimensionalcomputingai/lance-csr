// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Relationship-type alternation (`-[:A|B]->`) and multi-label nodes (`(m:Post:Comment)`).
//!
//! A MATCH clause that uses either is rewritten into branches with exactly one type per
//! relationship and at most one label per node. Only combinations consistent with the
//! configured endpoint labels ([`RelationshipMapping::source_label`]) are kept: in LDBC,
//! `(:Post:Comment)<-[:replyOfPost|replyOfComment]-(c)` gives two branches, not four.
//! The planner plans each branch as an ordinary pattern (so each keeps the CSR and
//! re-rooting) and UNION ALLs them. As in Kuzu, a multi-label node means "any of these
//! labels". Combinations that the configuration cannot pin down are an error rather
//! than a guess, because joining an edge type to the wrong node table can silently match
//! wrong rows whenever two labels share ids. A clause whose labels rule out every
//! combination matches nothing; [`can_match`] checks that for every pattern, branched or not.
//!
//! A variable-length segment with several types (`-[:hasType|isSubclassOf*1..20]->`) is
//! first unrolled into one fixed-length path per sequence of types whose endpoint labels
//! chain (LDBC IC12: `hasType` from the Tag, then only `isSubclassOf` between Tagclasses),
//! and each of those paths then goes through the same branching.
//!
//! [`RelationshipMapping::source_label`]: crate::config::RelationshipMapping::source_label

use std::collections::HashMap;

use crate::ast::{
    BooleanExpression, CypherQuery, GraphPattern, NodePattern, OrderByClause, PathPattern,
    PathSegment, ReadingClause, RelationshipDirection, RelationshipPattern, ValueExpression,
    WithClause,
};
use crate::case_insensitive::EqIgnoreCase;
use crate::config::GraphConfig;
use crate::error::{GraphError, Result};

/// Branch limit, so a pattern full of alternatives can't explode the plan.
pub(crate) const MAX_BRANCHES: usize = 64;

/// A copy of `query` in which each relationship type with several pairs of node labels is
/// the alternation of those pairs, under their planning names. `view` is `config`'s
/// [`GraphConfig::planning_view`], in which each such name is a type of its own.
pub(crate) fn split_pairs(
    query: &CypherQuery,
    config: &GraphConfig,
    view: &GraphConfig,
) -> Result<CypherQuery> {
    let mut query = query.clone();
    let mut unknown = None;
    relationships_in_query(&mut query, &mut |rel| {
        let mut types: Vec<String> = Vec::with_capacity(rel.types.len());
        for kind in std::mem::take(&mut rel.types) {
            let mappings = config.relationship_mappings_for_type(&kind);
            if mappings.is_empty() && view.get_relationship_mapping(&kind).is_some() {
                // A planning name is not a type that a query can write.
                unknown.get_or_insert(kind);
            } else if mappings.len() < 2 {
                types.push(kind);
            } else {
                for mapping in mappings {
                    let name = config.relationship_plan_type(mapping);
                    if !types.iter().any(|t| t == name) {
                        types.push(name.to_owned());
                    }
                }
            }
        }
        rel.types = types;
    });
    match unknown {
        Some(kind) => Err(plan_error(crate::error::unknown_relationship_type_message(
            &kind,
        ))),
        None => Ok(query),
    }
}

type VisitRelationship<'a> = &'a mut dyn FnMut(&mut RelationshipPattern);

/// Visit every relationship pattern of `query`, also those inside expressions.
fn relationships_in_query(query: &mut CypherQuery, f: VisitRelationship) {
    fn clauses(clauses: &mut [ReadingClause], f: VisitRelationship) {
        for clause in clauses {
            match clause {
                ReadingClause::Match(m) => {
                    relationships_in_patterns(&mut m.patterns, f);
                    if let Some(w) = &mut m.where_clause {
                        relationships_in_boolean(&mut w.expression, f);
                    }
                }
                ReadingClause::Unwind(u) => relationships_in_value(&mut u.expression, f),
            }
        }
    }
    fn order(order_by: &mut Option<OrderByClause>, f: VisitRelationship) {
        for item in order_by.iter_mut().flat_map(|o| &mut o.items) {
            relationships_in_value(&mut item.expression, f);
        }
    }
    fn with(clause: &mut WithClause, f: VisitRelationship) {
        for item in &mut clause.items {
            relationships_in_value(&mut item.expression, f);
        }
        order(&mut clause.order_by, f);
        if let Some(w) = &mut clause.where_clause {
            relationships_in_boolean(&mut w.expression, f);
        }
    }
    clauses(&mut query.reading_clauses, f);
    clauses(&mut query.post_with_reading_clauses, f);
    for w in query
        .where_clause
        .iter_mut()
        .chain(&mut query.post_with_where_clause)
    {
        relationships_in_boolean(&mut w.expression, f);
    }
    if let Some(clause) = &mut query.with_clause {
        with(clause, f);
    }
    for stage in &mut query.further_with_stages {
        with(&mut stage.with_clause, f);
        clauses(&mut stage.reading_clauses, f);
        if let Some(w) = &mut stage.where_clause {
            relationships_in_boolean(&mut w.expression, f);
        }
    }
    for item in &mut query.return_clause.items {
        relationships_in_value(&mut item.expression, f);
    }
    order(&mut query.order_by, f);
    for branch in &mut query.union_branches {
        relationships_in_query(&mut branch.query, f);
    }
}

fn relationships_in_patterns(patterns: &mut [GraphPattern], f: VisitRelationship) {
    for pattern in patterns {
        if let GraphPattern::Path(path) = pattern {
            for segment in &mut path.segments {
                f(&mut segment.relationship);
            }
        }
    }
}

fn relationships_in_boolean(expr: &mut BooleanExpression, f: VisitRelationship) {
    use BooleanExpression as B;
    match expr {
        B::Comparison { left, right, .. } => {
            relationships_in_value(left, f);
            relationships_in_value(right, f);
        }
        B::And(a, b) | B::Or(a, b) => {
            relationships_in_boolean(a, f);
            relationships_in_boolean(b, f);
        }
        B::Not(inner) => relationships_in_boolean(inner, f),
        B::PatternExists {
            patterns,
            where_clause,
        } => {
            relationships_in_patterns(patterns, f);
            if let Some(w) = where_clause {
                relationships_in_boolean(w, f);
            }
        }
        B::In { expression, list } => {
            relationships_in_value(expression, f);
            for item in list {
                relationships_in_value(item, f);
            }
        }
        B::Member { expression, list } => {
            relationships_in_value(expression, f);
            relationships_in_value(list, f);
        }
        B::Like { expression, .. }
        | B::ILike { expression, .. }
        | B::Contains { expression, .. }
        | B::StartsWith { expression, .. }
        | B::EndsWith { expression, .. }
        | B::IsNull(expression)
        | B::IsNotNull(expression) => relationships_in_value(expression, f),
        B::Exists(_) => {}
    }
}

fn relationships_in_value(expr: &mut ValueExpression, f: VisitRelationship) {
    use ValueExpression as V;
    match expr {
        V::ScalarFunction { args, .. } | V::AggregateFunction { args, .. } => {
            for arg in args {
                relationships_in_value(arg, f);
            }
        }
        V::Arithmetic { left, right, .. }
        | V::VectorDistance { left, right, .. }
        | V::VectorSimilarity { left, right, .. } => {
            relationships_in_value(left, f);
            relationships_in_value(right, f);
        }
        V::Case { whens, otherwise } => {
            for (condition, then) in whens {
                relationships_in_boolean(condition, f);
                relationships_in_value(then, f);
            }
            if let Some(e) = otherwise {
                relationships_in_value(e, f);
            }
        }
        V::Boolean(b) => relationships_in_boolean(b, f),
        V::Map(entries) => {
            for (_, value) in entries {
                relationships_in_value(value, f);
            }
        }
        V::Field { base, .. } => relationships_in_value(base, f),
        V::PatternComprehension {
            pattern,
            filter,
            map,
        } => {
            for segment in &mut pattern.segments {
                f(&mut segment.relationship);
            }
            if let Some(b) = filter {
                relationships_in_boolean(b, f);
            }
            relationships_in_value(map, f);
        }
        V::ListComprehension {
            list, filter, map, ..
        } => {
            relationships_in_value(list, f);
            if let Some(b) = filter {
                relationships_in_boolean(b, f);
            }
            if let Some(m) = map {
                relationships_in_value(m, f);
            }
        }
        V::Reduce {
            initial,
            list,
            expression,
            ..
        } => {
            relationships_in_value(initial, f);
            relationships_in_value(list, f);
            relationships_in_value(expression, f);
        }
        V::ListPredicate {
            list, predicate, ..
        } => {
            relationships_in_value(list, f);
            relationships_in_value(predicate, f);
        }
        V::Variable(_)
        | V::LocalVariable(_)
        | V::Property(_)
        | V::Literal(_)
        | V::Parameter(_)
        | V::VectorLiteral(_) => {}
    }
}

/// Drop the pairs of a type that no walk of a variable-length or shortest-path segment can use, given the
/// labels of its ends: `(a:Person)-[:KNOWS*1..3]->(b:Person)` needs only the pairs a Person
/// can get to a Person by. Types written in the query are kept. Expects the output of
/// [`infer_labels`], which can infer more from what is left when this returns true.
pub(crate) fn prune_pairs(
    patterns: &mut [GraphPattern],
    config: &GraphConfig,
    bound: &HashMap<String, String>,
) -> bool {
    if !config.has_multi_pair_relationships() {
        return false;
    }
    let mut changed = false;
    for pattern in patterns {
        let GraphPattern::Path(path) = pattern else {
            continue;
        };
        for i in 0..path.segments.len() {
            let rel = &path.segments[i].relationship;
            if (rel.length.is_none() && path.shortest.is_none()) || rel.types.len() < 2 {
                continue;
            }
            let start = match i {
                0 => &path.start_node,
                _ => &path.segments[i - 1].end_node,
            };
            let end = &path.segments[i].end_node;
            let Some((starts, ends)) =
                possible_labels(start, config, bound).zip(possible_labels(end, config, bound))
            else {
                continue;
            };
            let Some(used) =
                participating_types(config, rel, hop_bounds(path, rel), &starts, &ends)
            else {
                continue;
            };
            let kept: Vec<String> = rel
                .types
                .iter()
                .zip(used)
                .filter(|(kind, used)| *used || !config.is_relationship_branch(kind))
                .map(|(kind, _)| kind.clone())
                .collect();
            if !kept.is_empty() && kept.len() < rel.types.len() {
                path.segments[i].relationship.types = kept;
                changed = true;
            }
        }
    }
    changed
}

/// For each type of `rel`, whether a walk within its hop range can use it between the given
/// labels. `None` when a type has no endpoint labels or planning rejects the range.
fn participating_types(
    config: &GraphConfig,
    rel: &RelationshipPattern,
    [min, max]: [u32; 2],
    starts: &[&str],
    ends: &[&str],
) -> Option<Vec<bool>> {
    if min > max || min > crate::MAX_VARIABLE_LENGTH_HOPS {
        return None;
    }
    let mut steps = Vec::new();
    for (i, kind) in rel.types.iter().enumerate() {
        let (source, target) = endpoints(config, kind)?;
        let (source, target) = (source.to_lowercase(), target.to_lowercase());
        if rel.direction != RelationshipDirection::Incoming {
            steps.push((source.clone(), target.clone(), i));
        }
        if rel.direction != RelationshipDirection::Outgoing {
            steps.push((target, source, i));
        }
    }
    // A longer walk through a type repeats a label on one side of it, so a shorter one exists.
    let labels = u32::try_from(config.iter_node_mappings().len()).ok()?;
    let last = max.min(min.saturating_add(labels.saturating_mul(2).saturating_add(1))) as usize;
    let lower = |labels: &[&str]| labels.iter().map(|l| l.to_lowercase()).collect::<Vec<_>>();
    let ends = lower(ends);
    // Labels from which the walk can still finish, by the number of hops taken.
    let mut finishing = vec![Vec::<String>::new(); last + 1];
    for depth in (0..=last).rev() {
        if depth >= min as usize {
            finishing[depth].clone_from(&ends);
        }
        if depth < last {
            for (from, to, _) in &steps {
                if finishing[depth + 1].contains(to) && !finishing[depth].contains(from) {
                    finishing[depth].push(from.clone());
                }
            }
        }
    }
    let mut used = vec![false; rel.types.len()];
    let mut frontier = lower(starts);
    for after in &finishing[1..] {
        let mut next: Vec<String> = Vec::new();
        for (from, to, i) in &steps {
            if frontier.contains(from) && after.contains(to) {
                used[*i] = true;
                if !next.contains(to) {
                    next.push(to.clone());
                }
            }
        }
        frontier = next;
    }
    Some(used)
}

fn zero_hop(rel: &RelationshipPattern) -> bool {
    rel.length
        .as_ref()
        .is_some_and(|r| r.min == Some(0) && r.max == Some(0))
}

/// The configured endpoint labels of a relationship type, when it has both.
fn endpoints<'a>(config: &'a GraphConfig, kind: &str) -> Option<(&'a str, &'a str)> {
    let mapping = config.get_relationship_mapping(kind)?;
    mapping
        .source_label
        .as_deref()
        .zip(mapping.target_label.as_deref())
}

/// Hop range of one segment; a shortest path without an upper bound has none.
fn hop_bounds(path: &PathPattern, rel: &RelationshipPattern) -> [u32; 2] {
    let [min, max] = rel.hop_range();
    let unbounded =
        path.shortest.is_some() && rel.length.as_ref().is_some_and(|range| range.max.is_none());
    [min, if unbounded { u32::MAX } else { max }]
}

/// Whether some walk of `min..=max` hops over `types` can lead from a node labelled one of
/// `starts` to one labelled one of `ends`, by the configured endpoint labels. Zero hops stay
/// on the same node, so they need a common label. True when the labels cannot decide it: a
/// type without endpoint labels, or a range that planning rejects.
pub(crate) fn can_connect<T: AsRef<str>>(
    config: &GraphConfig,
    types: &[T],
    direction: &RelationshipDirection,
    [min, max]: [u32; 2],
    starts: &[&str],
    ends: &[&str],
) -> bool {
    if types.is_empty() || min > max || min > crate::MAX_VARIABLE_LENGTH_HOPS {
        return true;
    }
    let contains = |labels: &[&str], label: &str| labels.iter().any(|l| l.eq_ignore_case(label));
    let mut steps: Vec<(&str, &str)> = Vec::new();
    for kind in types {
        let Some((source, target)) = endpoints(config, kind.as_ref()) else {
            return true;
        };
        if *direction != RelationshipDirection::Incoming {
            steps.push((source, target));
        }
        if *direction != RelationshipDirection::Outgoing {
            steps.push((target, source));
        }
    }
    // Past the minimum, one more hop per label reaches every label there is to reach.
    let labels = u32::try_from(config.iter_node_mappings().len()).unwrap_or(u32::MAX);
    let last = max.min(min.saturating_add(labels));
    let mut frontier = starts.to_vec();
    for depth in 0..=last {
        if depth >= min && frontier.iter().any(|label| contains(ends, label)) {
            return true;
        }
        let mut next: Vec<&str> = Vec::new();
        for &(from, to) in &steps {
            if contains(&frontier, from) && !contains(&next, to) {
                next.push(to);
            }
        }
        if next.is_empty() {
            return false;
        }
        frontier = next;
    }
    false
}

/// The labels `node` may have: its earlier binding, else as written, else every configured
/// label. `None` when planning must report the node instead: an ambiguous or unmapped label,
/// or written labels that contradict the binding.
pub(crate) fn possible_labels<'a>(
    node: &'a NodePattern,
    config: &'a GraphConfig,
    bound: &'a HashMap<String, String>,
) -> Option<Vec<&'a str>> {
    let mapped = |label: &str| config.get_node_mapping(label).is_some();
    if let Some(label) = node.variable.as_ref().and_then(|v| bound.get(v)) {
        let agrees = node.labels.is_empty() || node.labels.iter().any(|l| l.eq_ignore_case(label));
        return (agrees && mapped(label)).then(|| vec![label.as_str()]);
    }
    if node.labels.is_empty() {
        return Some(all_labels(config));
    }
    node.labels
        .iter()
        .map(|label| mapped(label).then_some(label.as_str()))
        .collect()
}

fn all_labels(config: &GraphConfig) -> Vec<&str> {
    config
        .iter_node_mappings()
        .map(|(_, mapping)| mapping.label.as_str())
        .collect()
}

/// Whether the node labels of every relationship in `patterns` can match the endpoint labels
/// of its types, in its direction and hop range. False means the clause matches nothing.
/// Expects the output of [`infer_labels`].
pub(crate) fn can_match(
    patterns: &[GraphPattern],
    config: &GraphConfig,
    bound: &HashMap<String, String>,
) -> bool {
    patterns.iter().all(|pattern| {
        let GraphPattern::Path(path) = pattern else {
            return true;
        };
        let mut end = &path.start_node;
        path.segments.iter().all(|segment| {
            let start = std::mem::replace(&mut end, &segment.end_node);
            let rel = &segment.relationship;
            match possible_labels(start, config, bound).zip(possible_labels(end, config, bound)) {
                Some((starts, ends)) => can_connect(
                    config,
                    &rel.types,
                    &rel.direction,
                    hop_bounds(path, rel),
                    &starts,
                    &ends,
                ),
                None => true,
            }
        })
    })
}

/// Give each undirected single hop the only direction its node labels allow. Joining both
/// directions by id would also match an edge backwards, reading each of its keys as a node
/// of the other label.
pub(crate) fn orient_undirected(
    patterns: &mut [GraphPattern],
    config: &GraphConfig,
    bound: &HashMap<String, String>,
) {
    use RelationshipDirection::{Incoming, Outgoing, Undirected};
    for pattern in patterns {
        let GraphPattern::Path(path) = pattern else {
            continue;
        };
        // Path operators already follow edges by label.
        if path.variable.is_some() || path.shortest.is_some() {
            continue;
        }
        let mut start = &path.start_node;
        for segment in &mut path.segments {
            let rel = &mut segment.relationship;
            let end = &segment.end_node;
            if rel.direction == Undirected && rel.types.len() == 1 && rel.hop_range() == [1, 1] {
                let labels =
                    possible_labels(start, config, bound).zip(possible_labels(end, config, bound));
                if let Some((starts, ends)) = labels {
                    let fits = |direction| {
                        can_connect(config, &rel.types, &direction, [1, 1], &starts, &ends)
                    };
                    match (fits(Outgoing), fits(Incoming)) {
                        (true, false) => rel.direction = Outgoing,
                        (false, true) => rel.direction = Incoming,
                        _ => {}
                    }
                }
            }
            start = end;
        }
    }
}

/// With one endpoint known, infer the other only if every allowed fixed-hop orientation agrees.
fn fixed_neighbor_label(
    config: &GraphConfig,
    rel: &RelationshipPattern,
    from_left: bool,
    known: &str,
) -> Option<String> {
    let mut neighbor: Option<&str> = None;
    for kind in &rel.types {
        let (source, target) = endpoints(config, kind)?;
        for (forward, left, right) in [(true, source, target), (false, target, source)] {
            if (forward && rel.direction == RelationshipDirection::Incoming)
                || (!forward && rel.direction == RelationshipDirection::Outgoing)
            {
                continue;
            }
            let (from, to) = if from_left {
                (left, right)
            } else {
                (right, left)
            };
            if from.eq_ignore_case(known) {
                if neighbor.is_some_and(|label| !label.eq_ignore_case(to)) {
                    return None;
                }
                neighbor = Some(to);
            }
        }
    }
    neighbor.map(str::to_owned)
}

/// Every node occurrence of a pattern, in written order.
fn nodes_mut(pattern: &mut GraphPattern) -> Vec<&mut NodePattern> {
    match pattern {
        GraphPattern::Node(node) => vec![node],
        GraphPattern::Path(path) => std::iter::once(&mut path.start_node)
            .chain(path.segments.iter_mut().map(|s| &mut s.end_node))
            .collect(),
    }
}

/// `patterns` with labels filled in for unlabeled nodes that the configured endpoint labels
/// pin down: `(friend)<-[:postHasCreator]-(post)` makes `post` a Post when
/// `postHasCreator` goes from Post to Person. Labels flow along paths and between
/// patterns through shared variables; `bound` holds labels from earlier clauses. Nodes
/// next to alternatives whose labels differ are left for [`expand`] to branch on.
pub fn infer_labels(
    patterns: &[GraphPattern],
    config: &GraphConfig,
    bound: &HashMap<String, String>,
) -> Vec<GraphPattern> {
    let mut patterns = patterns.to_vec();
    // An omitted relationship type ranges over the configured graph, not a fictitious Node table.
    let mut types: Vec<_> = config
        .iter_relationship_mappings()
        .map(|(_, mapping)| config.relationship_plan_type(mapping).to_owned())
        .collect();
    types.sort();
    for pattern in &mut patterns {
        if let GraphPattern::Path(path) = pattern {
            for segment in &mut path.segments {
                if segment.relationship.types.is_empty() {
                    segment.relationship.types = types.clone();
                }
            }
        }
    }
    // Labels written on one occurrence of a variable hold for all of them, so they win over
    // the labels a relationship type would suggest.
    let mut written: HashMap<String, Vec<String>> = HashMap::new();
    for node in patterns.iter_mut().flat_map(nodes_mut) {
        if let Some(v) = node.variable.as_ref().filter(|_| !node.labels.is_empty()) {
            written
                .entry(v.clone())
                .or_insert_with(|| node.labels.clone());
        }
    }
    for node in patterns.iter_mut().flat_map(nodes_mut) {
        let labels = node.variable.as_ref().and_then(|v| {
            (node.labels.is_empty() && !bound.contains_key(v)).then(|| written.get(v))?
        });
        if let Some(labels) = labels {
            node.labels = labels.clone();
        }
    }
    let mut known: HashMap<String, String> = bound
        .iter()
        .filter(|(_, l)| config.get_node_mapping(l).is_some())
        .map(|(v, l)| (v.clone(), l.clone()))
        .collect();
    // The label one end of `rel` has, if every type agrees: `source` side or target side.
    let end_label = |rel: &RelationshipPattern, source: bool| -> Option<String> {
        let mut labels = rel.types.iter().map(|t| {
            let m = config.get_relationship_mapping(t)?;
            if source {
                m.source_label.clone()
            } else {
                m.target_label.clone()
            }
        });
        let first = labels.next()??;
        labels.all(|l| l.as_ref() == Some(&first)).then_some(first)
    };
    let mut use_positive_hop_labels = false;
    loop {
        let mut changed = false;
        let mut deferred = false;
        for pattern in &mut patterns {
            let GraphPattern::Path(path) = pattern else {
                continue;
            };
            let rels: Vec<RelationshipPattern> = path
                .segments
                .iter()
                .map(|s| s.relationship.clone())
                .collect();
            let mut nodes: Vec<&mut NodePattern> = std::iter::once(&mut path.start_node)
                .chain(path.segments.iter_mut().map(|s| &mut s.end_node))
                .collect();
            let label_of =
                |n: &NodePattern, known: &HashMap<String, String>| match n.labels.as_slice() {
                    [l] => Some(l.clone()),
                    [] => n.variable.as_ref().and_then(|v| known.get(v).cloned()),
                    _ => None,
                };
            for (i, rel) in rels.iter().enumerate() {
                if rel.types.is_empty() {
                    continue;
                }
                // A node that no positive hop can leave is also where a zero-hop match ends.
                if let Some(range) = rel.length.as_ref().filter(|r| r.min == Some(0)) {
                    let backward = match rel.direction {
                        RelationshipDirection::Outgoing => RelationshipDirection::Incoming,
                        RelationshipDirection::Incoming => RelationshipDirection::Outgoing,
                        RelationshipDirection::Undirected => RelationshipDirection::Undirected,
                    };
                    for (from, to, direction) in [(i, i + 1, &rel.direction), (i + 1, i, &backward)]
                    {
                        let Some(label) = label_of(nodes[from], &known) else {
                            continue;
                        };
                        let max = range.max.unwrap_or(u32::MAX);
                        let node = &mut nodes[to];
                        if !node.labels.is_empty()
                            || label_of(node, &known).is_some()
                            || (max > 0
                                && can_connect(
                                    config,
                                    &rel.types,
                                    direction,
                                    [1, max],
                                    &[label.as_str()],
                                    &all_labels(config),
                                ))
                        {
                            continue;
                        }
                        match &node.variable {
                            Some(v) => {
                                known.insert(v.clone(), label);
                            }
                            None => node.labels = vec![label],
                        }
                        changed = true;
                    }
                }
                if rel.length.as_ref().is_some_and(|r| r.min == Some(0)) {
                    if rel.types.len() > 1 && rel.direction != RelationshipDirection::Undirected {
                        continue; // trail_label_branches considers identity and positive paths.
                    }
                    // Fixed hops elsewhere can pin this node to a label reachable only at
                    // depth zero. Use the single-type inference after those constraints settle.
                    if !use_positive_hop_labels {
                        deferred = true;
                        continue;
                    }
                }
                // (left side, right side) as written.
                let (left, right) = match rel.direction {
                    RelationshipDirection::Outgoing => {
                        (end_label(rel, true), end_label(rel, false))
                    }
                    RelationshipDirection::Incoming => {
                        (end_label(rel, false), end_label(rel, true))
                    }
                    RelationshipDirection::Undirected => {
                        let (s, t) = (end_label(rel, true), end_label(rel, false));
                        if s == t {
                            (s.clone(), t)
                        } else {
                            (None, None)
                        }
                    }
                };
                let constrained = |label: Option<String>, from: usize, from_left: bool| {
                    label.or_else(|| {
                        if rel.length.is_some() {
                            return None;
                        }
                        let known = label_of(nodes[from], &known)?;
                        fixed_neighbor_label(config, rel, from_left, &known)
                    })
                };
                let left = constrained(left, i + 1, false);
                let right = constrained(right, i, true);
                for (slot, label) in [(i, left), (i + 1, right)] {
                    let Some(label) = label else { continue };
                    let node = &mut nodes[slot];
                    if !node.labels.is_empty() || label_of(node, &known).is_some() {
                        continue;
                    }
                    match &node.variable {
                        Some(v) => {
                            known.insert(v.clone(), label);
                        }
                        None => node.labels = vec![label],
                    }
                    changed = true;
                }
            }
            // Written labels of named nodes inform the other patterns.
            for node in nodes {
                if let (Some(v), [l]) = (&node.variable, node.labels.as_slice()) {
                    changed |= known.insert(v.clone(), l.clone()).is_none();
                }
            }
        }
        if !changed {
            if deferred {
                use_positive_hop_labels = true;
                continue;
            }
            break;
        }
    }
    // Write inferred labels onto the unlabeled occurrences of named, unbound variables.
    for pattern in &mut patterns {
        for node in nodes_mut(pattern) {
            if let Some(v) = &node.variable {
                if node.labels.is_empty() && !bound.contains_key(v) {
                    if let Some(l) = known.get(v) {
                        node.labels = vec![l.clone()];
                    }
                }
            }
        }
    }
    patterns
}

/// Branch on alternatives and fixed-hop unlabeled endpoints that mappings can resolve.
pub fn needs_expansion(
    patterns: &[GraphPattern],
    retain_variable: bool,
    config: &GraphConfig,
) -> bool {
    let nodes_multi = |n: &NodePattern| n.labels.len() > 1;
    patterns.iter().any(|p| match p {
        GraphPattern::Node(n) => nodes_multi(n),
        GraphPattern::Path(path) => {
            let unresolved = path.start_node.labels.is_empty()
                || path.segments.iter().any(|s| s.end_node.labels.is_empty());
            let fixed_endpoints = path.segments.iter().all(|s| {
                s.relationship.length.is_none()
                    && !s.relationship.types.is_empty()
                    && s.relationship.types.iter().all(|kind| {
                        config
                            .get_relationship_mapping(kind)
                            .is_some_and(|mapping| {
                                mapping.source_label.is_some() && mapping.target_label.is_some()
                            })
                    })
            });
            nodes_multi(&path.start_node)
                || (unresolved && fixed_endpoints)
                || path.segments.iter().any(|s| {
                    (s.relationship.types.len() > 1
                        && !(retain_variable && s.relationship.length.is_some()))
                        || nodes_multi(&s.end_node)
                })
        }
    })
}

/// One relationship occurrence: the node slots at its two ends, as written.
struct Rel {
    left: usize,
    right: usize,
    direction: RelationshipDirection,
    types: Vec<String>,
    range: [u32; 2],
}

/// The single-type, single-label branches of a clause.
#[derive(Debug)]
pub struct Expansion {
    pub branches: Vec<Vec<GraphPattern>>,
    /// False when no combination of types and labels is consistent: the clause matches
    /// nothing, and `branches` only give the columns its variables would have.
    pub matchable: bool,
}

/// Rewrite `patterns` into its consistent single-type, single-label branches.
///
/// `bound` holds labels of variables bound by earlier clauses; they are fixed.
pub fn expand(
    patterns: &[GraphPattern],
    config: &GraphConfig,
    bound: &HashMap<String, String>,
    retain_variable: bool,
) -> Result<Expansion> {
    if let Some(unrolled) = if retain_variable {
        None
    } else {
        unroll_variable_length_alternation(patterns, config, bound)?
    } {
        let mut branches = Vec::new();
        let mut unmatched = Vec::new();
        for variant in unrolled.branches {
            let expansion = expand(&variant, config, bound, retain_variable)?;
            if unrolled.matchable && expansion.matchable {
                branches.extend(expansion.branches);
            } else {
                unmatched.extend(expansion.branches);
            }
            if branches.len() + unmatched.len() > MAX_BRANCHES {
                return Err(too_many());
            }
        }
        let matchable = !branches.is_empty();
        return Ok(Expansion {
            branches: if matchable { branches } else { unmatched },
            matchable,
        });
    }
    // Node slots: one per named variable, one per anonymous node occurrence.
    let mut allowed: Vec<Option<Vec<String>>> = Vec::new();
    let mut named: HashMap<String, usize> = HashMap::new();
    let mut occurrence_slots: Vec<usize> = Vec::new();
    let mut slot = |node: &NodePattern, allowed: &mut Vec<Option<Vec<String>>>| -> usize {
        let id = match &node.variable {
            Some(v) => *named.entry(v.clone()).or_insert_with(|| {
                allowed.push(bound.get(v).map(|l| vec![l.clone()]));
                allowed.len() - 1
            }),
            None => {
                allowed.push(None);
                allowed.len() - 1
            }
        };
        if !node.labels.is_empty() {
            allowed[id] = Some(match allowed[id].take() {
                None => node.labels.clone(),
                Some(prev) => prev
                    .into_iter()
                    .filter(|l| node.labels.iter().any(|n| n.eq_ignore_case(l)))
                    .collect(),
            });
        }
        occurrence_slots.push(id);
        id
    };
    let mut rels = Vec::new();
    for pattern in patterns {
        match pattern {
            GraphPattern::Node(n) => {
                slot(n, &mut allowed);
            }
            GraphPattern::Path(path) => {
                let mut left = slot(&path.start_node, &mut allowed);
                for segment in &path.segments {
                    let rel = &segment.relationship;
                    let right = slot(&segment.end_node, &mut allowed);
                    if !(zero_hop(rel) || retain_variable && rel.length.is_some()) {
                        rels.push(Rel {
                            left,
                            right,
                            direction: rel.direction.clone(),
                            types: rel.types.clone(),
                            range: hop_bounds(path, rel),
                        });
                    }
                    left = right;
                }
            }
        }
    }

    let endpoints =
        |t: &str| endpoints(config, t).map(|(src, dst)| (src.to_string(), dst.to_string()));
    // Candidate labels per slot: as written, else every endpoint label adjacent types allow.
    let candidates: Vec<Vec<Option<String>>> = allowed
        .iter()
        .enumerate()
        .map(|(id, allowed)| match allowed {
            Some(labels) => labels.iter().cloned().map(Some).collect(),
            None => {
                let mut labels: Vec<Option<String>> = Vec::new();
                for rel in rels.iter().filter(|r| r.left == id || r.right == id) {
                    for (src, dst) in rel.types.iter().filter_map(|t| endpoints(t)) {
                        for label in end_labels(rel, id, src, dst) {
                            if !labels.iter().flatten().any(|l| l.eq_ignore_case(&label)) {
                                labels.push(Some(label));
                            }
                        }
                    }
                }
                if labels.is_empty() {
                    labels.push(None); // unlabeled, as written
                }
                labels
            }
        })
        .collect();
    for (id, labels) in candidates.iter().enumerate() {
        if labels.is_empty() {
            return Err(plan_error(
                "a node's labels contradict an earlier binding".into(),
            ));
        }
        // Several candidates must be told apart by endpoint labels on every adjacent type.
        if labels.len() > 1 {
            for rel in rels.iter().filter(|r| r.left == id || r.right == id) {
                if let Some(t) = rel.types.iter().find(|t| endpoints(t).is_none()) {
                    return Err(plan_error(format!(
                        "relationship type '{t}' needs endpoint labels (GraphConfig rel_table's \
                         from_table and to_table) to be planned next to a node that can \
                         have several labels"
                    )));
                }
            }
        }
    }

    let total = rels
        .iter()
        .map(|r| r.types.len())
        .chain(candidates.iter().map(Vec::len))
        .try_fold(1usize, |acc, n| acc.checked_mul(n))
        .filter(|&n| n <= MAX_BRANCHES)
        .ok_or_else(too_many)?;

    let mut branches = Vec::new();
    for combo in 0..total {
        // Mixed-radix decode: relationship types first, then slot labels.
        let mut rest = combo;
        let mut pick = |n: usize| {
            let i = rest % n;
            rest /= n;
            i
        };
        let types: Vec<&str> = rels
            .iter()
            .map(|r| r.types[pick(r.types.len())].as_str())
            .collect();
        let labels: Vec<Option<&str>> = candidates
            .iter()
            .map(|c| c[pick(c.len())].as_deref())
            .collect();
        let slot_labels =
            |slot: usize| labels[slot].map_or_else(|| all_labels(config), |label| vec![label]);
        let consistent = rels.iter().zip(&types).all(|(rel, t)| {
            can_connect(
                config,
                &[*t],
                &rel.direction,
                rel.range,
                &slot_labels(rel.left),
                &slot_labels(rel.right),
            )
        });
        if consistent {
            branches.push(rewrite(
                patterns,
                &occurrence_slots,
                &labels,
                &types,
                retain_variable,
            )?);
        }
    }
    if !branches.is_empty() {
        return Ok(Expansion {
            branches,
            matchable: true,
        });
    }
    // An ambiguous binding (`Post|Comment`) or unmapped label cannot be ruled out.
    if rels.iter().any(|r| r.types.is_empty())
        || candidates
            .iter()
            .flatten()
            .flatten()
            .any(|label| config.get_node_mapping(label).is_none())
    {
        return Err(inconsistent_endpoints());
    }
    // Enough branches to show every candidate type and label once.
    let count = rels
        .iter()
        .map(|r| r.types.len())
        .chain(candidates.iter().map(Vec::len))
        .max()
        .unwrap_or(1);
    for i in 0..count {
        let types: Vec<&str> = rels
            .iter()
            .map(|r| r.types[i.min(r.types.len() - 1)].as_str())
            .collect();
        let labels: Vec<Option<&str>> = candidates
            .iter()
            .map(|c| c[i.min(c.len() - 1)].as_deref())
            .collect();
        branches.push(rewrite(
            patterns,
            &occurrence_slots,
            &labels,
            &types,
            retain_variable,
        )?);
    }
    Ok(Expansion {
        branches,
        matchable: false,
    })
}

/// Resolve ambiguous boundary labels before planning a directed variable-length segment.
/// Each label pair keeps one whole segment, including its relationship-uniqueness check.
pub(crate) fn trail_label_branches(
    patterns: &[GraphPattern],
    config: &GraphConfig,
    bound: &HashMap<String, String>,
) -> Result<Option<Vec<Vec<GraphPattern>>>> {
    let labels = |node: &NodePattern| {
        if node.labels.is_empty() {
            node.variable
                .as_ref()
                .and_then(|v| bound.get(v))
                .cloned()
                .into_iter()
                .collect()
        } else {
            node.labels.clone()
        }
    };
    for (p, pattern) in patterns.iter().enumerate() {
        let GraphPattern::Path(path) = pattern else {
            continue;
        };
        for (i, segment) in path.segments.iter().enumerate() {
            let rel = &segment.relationship;
            let Some(range) = &rel.length else {
                continue;
            };
            if rel.types.len() < 2
                || rel.direction == RelationshipDirection::Undirected
                || rel.variable.is_some()
                || path.shortest.is_some()
            {
                continue;
            }
            let left = if i == 0 {
                &path.start_node
            } else {
                &path.segments[i - 1].end_node
            };
            let (starts, ends) = (labels(left), labels(&segment.end_node));
            if starts.len() == 1 && ends.len() == 1 {
                continue;
            }
            let fits = |labels: &[String], name: &str| {
                labels.is_empty() || labels.iter().any(|l| l.eq_ignore_case(name))
            };
            let mut steps = Vec::new();
            for kind in &rel.types {
                let Some((a, b)) = endpoints(config, kind) else {
                    return Ok(None); // Let the unroller report the missing mapping.
                };
                steps.push(if rel.direction == RelationshipDirection::Incoming {
                    (b, a)
                } else {
                    (a, b)
                });
            }
            // Only the reachable label pairs matter here. Several type sequences for the
            // same pair share one branch and one used-edge history during execution.
            let mut frontier: std::collections::BTreeSet<_> = config
                .iter_node_mappings()
                .map(|(_, n)| n.label.as_str())
                .filter(|l| fits(&starts, l))
                .map(|l| (l, l))
                .collect();
            let mut pairs = std::collections::BTreeSet::new();
            let same_node = left.variable.is_some() && left.variable == segment.end_node.variable;
            let max = range.max.unwrap_or(crate::MAX_VARIABLE_LENGTH_HOPS);
            if max > crate::MAX_VARIABLE_LENGTH_HOPS {
                return Ok(None);
            }
            for depth in 0..=max {
                if depth >= range.min.unwrap_or(1) {
                    pairs.extend(frontier.iter().copied().filter(|(from, to)| {
                        fits(&ends, to) && (!same_node || from.eq_ignore_case(to))
                    }));
                }
                if depth < max {
                    frontier = frontier
                        .iter()
                        .flat_map(|&(start, at)| {
                            steps
                                .iter()
                                .filter(move |(from, _)| at.eq_ignore_case(from))
                                .map(move |&(_, to)| (start, to))
                        })
                        .collect();
                }
            }
            if pairs.len() > MAX_BRANCHES {
                return Err(too_many());
            }
            let mut branches = Vec::new();
            for (start, end) in pairs {
                let mut path = path.clone();
                let left = if i == 0 {
                    &mut path.start_node
                } else {
                    &mut path.segments[i - 1].end_node
                };
                left.labels = vec![start.to_string()];
                path.segments[i].end_node.labels = vec![end.to_string()];
                let mut branch = patterns.to_vec();
                branch[p] = GraphPattern::Path(path);
                branches.push(branch);
            }
            if !branches.is_empty() {
                return Ok(Some(branches));
            }
        }
    }
    Ok(None)
}

/// The first variable-length segment with several types, replaced by each fixed-length path
/// it can match: per hop count in its range, every sequence of types whose endpoint labels
/// chain from the segment's start node to its end node. `None` when there is no such
/// segment. Every type needs endpoint labels, since they decide which types may follow.
/// When no sequence chains, the result is not matchable and has one hop per type, for the
/// columns of the segment's ends.
fn unroll_variable_length_alternation(
    patterns: &[GraphPattern],
    config: &GraphConfig,
    bound: &HashMap<String, String>,
) -> Result<Option<Expansion>> {
    let found = patterns
        .iter()
        .enumerate()
        .find_map(|(p, pattern)| match pattern {
            GraphPattern::Path(path) => path
                .segments
                .iter()
                .position(|s| s.relationship.length.is_some() && s.relationship.types.len() > 1)
                .map(|i| (p, path, i)),
            GraphPattern::Node(_) => None,
        });
    let Some((p, path, i)) = found else {
        return Ok(None);
    };
    let rel = &path.segments[i].relationship;
    if rel.variable.is_some() {
        return Err(unsupported(UNSUPPORTED_ALTERNATION));
    }
    let node_labels = |node: &NodePattern| -> Vec<String> {
        match node.variable.as_ref().and_then(|v| bound.get(v)) {
            Some(label) => vec![label.clone()],
            None => node.labels.clone(),
        }
    };
    let left = if i == 0 {
        &path.start_node
    } else {
        &path.segments[i - 1].end_node
    };
    let range = rel
        .length
        .as_ref()
        .ok_or_else(|| GraphError::internal("a variable-length segment"))?;
    let min = range.min.unwrap_or(1);
    let starts = node_labels(left);
    let ends = node_labels(&path.segments[i].end_node);
    let mut sequences =
        alternation_sequences(&rel.types, &rel.direction, range, &starts, &ends, config)?;
    // An ambiguous binding can hide real hops. Do not replace it with just an identity.
    if sequences.is_empty()
        && starts
            .iter()
            .chain(&ends)
            .any(|label| config.get_node_mapping(label).is_none())
    {
        return Err(inconsistent_endpoints());
    }
    let matchable = min == 0 || !sequences.is_empty();
    if !matchable {
        // The label is that of an intermediate node, which a single hop does not have.
        sequences = rel
            .types
            .iter()
            .map(|kind| vec![(kind.clone(), String::new())])
            .collect();
    }
    let mut variants = Vec::new();
    if min == 0 {
        let mut identity = path.clone();
        identity.segments[i].relationship.types = vec![rel.types[0].clone()];
        identity.segments[i].relationship.length = Some(crate::ast::LengthRange {
            min: Some(0),
            max: Some(0),
        });
        let mut variant = patterns.to_vec();
        variant[p] = GraphPattern::Path(identity);
        variants.push(variant);
    }
    variants.extend(sequences.into_iter().map(|sequence| {
        let last = sequence.len() - 1;
        let hops = sequence
            .into_iter()
            .enumerate()
            .map(|(h, (t, label))| PathSegment {
                relationship: RelationshipPattern {
                    types: vec![t],
                    length: None,
                    ..rel.clone()
                },
                end_node: if h == last {
                    path.segments[i].end_node.clone()
                } else {
                    NodePattern {
                        variable: None,
                        labels: vec![label],
                        properties: HashMap::new(),
                    }
                },
            });
        let mut unrolled = path.clone();
        unrolled.segments.splice(i..=i, hops);
        let mut variant = patterns.to_vec();
        variant[p] = GraphPattern::Path(unrolled);
        variant
    }));
    Ok(Some(Expansion {
        branches: variants,
        matchable,
    }))
}

#[derive(Clone)]
pub(crate) struct TrailStep {
    pub kind: String,
    pub to: String,
    pub direction: RelationshipDirection,
}

/// Hop sequences, or why they were not enumerated.
pub(crate) enum Enumerated {
    Found(Vec<Vec<TrailStep>>),
    /// More sequences than the budget allows.
    OverBudget,
    /// This relationship type has no endpoint labels to choose the types that may follow.
    Unlabeled(String),
}

/// Enumerate oriented sequences, keeping only prefixes which can reach a permitted
/// finish in the remaining hops. The cap applies to viable branches, including on
/// graphs where many type combinations lead to a dead end.
pub(crate) fn segment_sequences(
    config: &GraphConfig,
    types: &[String],
    direction: &RelationshipDirection,
    [min, max]: [u32; 2],
    [starts, finishes]: [&[&str]; 2],
    budget: usize,
    allow_unmapped: bool,
) -> Result<Enumerated> {
    use RelationshipDirection::{Incoming, Outgoing, Undirected};
    let fits = |names: &[&str], label: &str| {
        names.is_empty() || names.iter().any(|n| n.eq_ignore_case(label))
    };
    let mut steps = Vec::new();
    for kind in types {
        let mapping = config
            .get_relationship_mapping(kind)
            .ok_or_else(|| plan_error(crate::error::unknown_relationship_type_message(kind)))?;
        let Some((src, dst)) = mapping
            .source_label
            .as_deref()
            .zip(mapping.target_label.as_deref())
        else {
            let (true, [_], [start], [end]) = (allow_unmapped, types, starts, finishes) else {
                return Ok(Enumerated::Unlabeled(kind.clone()));
            };
            // Without configured endpoints, intermediate nodes use the starting table.
            let mut sequences = Vec::new();
            for depth in min..=max {
                if depth == 0 && !start.eq_ignore_case(end) {
                    continue;
                }
                let step = TrailStep {
                    kind: kind.clone(),
                    to: (*start).into(),
                    direction: direction.clone(),
                };
                let mut path = vec![step; depth as usize];
                if let Some(last) = path.last_mut() {
                    last.to = (*end).into();
                }
                sequences.push(path);
            }
            return Ok(Enumerated::Found(sequences));
        };
        match direction {
            Outgoing => steps.push((src, dst, kind, Outgoing)),
            Incoming => steps.push((dst, src, kind, Incoming)),
            Undirected if src.eq_ignore_case(dst) => steps.push((src, dst, kind, Undirected)),
            Undirected => {
                steps.push((src, dst, kind, Outgoing));
                steps.push((dst, src, kind, Incoming));
            }
        }
    }
    let mut viable = vec![Vec::<&str>::new(); max as usize + 1];
    let accepts = |label: &str, depth: u32| depth >= min && fits(finishes, label);
    for depth in (0..max as usize).rev() {
        for &(from, to, _, _) in &steps {
            if (accepts(to, depth as u32 + 1)
                || viable[depth + 1]
                    .iter()
                    .any(|label| label.eq_ignore_case(to)))
                && !viable[depth].contains(&from)
            {
                viable[depth].push(from);
            }
        }
    }
    let mut sequences = Vec::new();
    if min == 0 && starts.iter().any(|s| fits(finishes, s)) {
        sequences.push(Vec::new());
    }
    let mut pending: Vec<Vec<TrailStep>> = vec![Vec::new()];
    while let Some(prefix) = pending.pop() {
        let depth = prefix.len() as u32;
        if let Some(last) = prefix.last() {
            if accepts(&last.to, depth) {
                if sequences.len() == budget {
                    return Ok(Enumerated::OverBudget);
                }
                sequences.push(prefix.clone());
            }
        }
        if depth == max {
            continue;
        }
        for (from, to, kind, walk) in &steps {
            let starts_here = prefix
                .last()
                .map_or_else(|| fits(starts, from), |last| last.to.eq_ignore_case(from));
            // Mapping labels are case-insensitive even when two tables were configured
            // using different spellings of the same endpoint.
            if starts_here
                && (accepts(to, depth + 1)
                    || viable[depth as usize + 1]
                        .iter()
                        .any(|label| label.eq_ignore_case(to)))
            {
                let mut next = prefix.clone();
                next.push(TrailStep {
                    kind: (*kind).clone(),
                    to: (*to).into(),
                    direction: walk.clone(),
                });
                pending.push(next);
            }
        }
    }
    Ok(Enumerated::Found(sequences))
}

const UNSUPPORTED_ALTERNATION: &str =
    "relationship-type alternation in an undirected or named variable-length pattern";

/// The valid hop sequences of a directed variable-length segment with several types, as
/// (type, label reached) per hop in traversal order, from a node labelled one of `starts`
/// to one labelled one of `finishes` (any label when empty). Each type's endpoint labels
/// must chain from the label before it. Zero hops are not a sequence: callers add that
/// identity themselves. Every type needs endpoint labels, since they decide which types
/// may follow.
pub(crate) fn alternation_sequences(
    types: &[String],
    direction: &RelationshipDirection,
    range: &crate::ast::LengthRange,
    starts: &[String],
    finishes: &[String],
    config: &GraphConfig,
) -> Result<Vec<Vec<(String, String)>>> {
    if *direction == RelationshipDirection::Undirected {
        return Err(unsupported(UNSUPPORTED_ALTERNATION));
    }
    let min = range.min.unwrap_or(1);
    let max = range.max.unwrap_or(crate::MAX_VARIABLE_LENGTH_HOPS);
    if max > crate::MAX_VARIABLE_LENGTH_HOPS {
        return Err(unsupported(&format!(
            "variable-length paths longer than {} hops",
            crate::MAX_VARIABLE_LENGTH_HOPS
        )));
    }
    let starts: Vec<_> = starts.iter().map(String::as_str).collect();
    let finishes: Vec<_> = finishes.iter().map(String::as_str).collect();
    let options = segment_sequences(
        config,
        types,
        direction,
        [min.max(1), max],
        [&starts, &finishes],
        MAX_BRANCHES,
        false,
    )?;
    match options {
        Enumerated::Found(paths) => Ok(paths
            .into_iter()
            .map(|steps| steps.into_iter().map(|s| (s.kind, s.to)).collect())
            .collect()),
        Enumerated::OverBudget => Err(too_many()),
        Enumerated::Unlabeled(kind) => Err(plan_error(format!(
            "relationship type '{kind}' needs endpoint labels (GraphConfig rel_table's \
             from_table and to_table) for alternation in a variable-length pattern"
        ))),
    }
}

fn inconsistent_endpoints() -> GraphError {
    plan_error(
        "no combination of relationship types and labels in this pattern is consistent \
         with the configured endpoint labels"
            .into(),
    )
}

pub(crate) fn too_many() -> GraphError {
    plan_error(format!(
        "pattern has more than {MAX_BRANCHES} combinations of relationship types and labels"
    ))
}

/// The labels slot `id` may take at its end of `rel`, given the type's endpoints.
fn end_labels(rel: &Rel, id: usize, src: String, dst: String) -> Vec<String> {
    let (left, right) = match rel.direction {
        RelationshipDirection::Outgoing => (vec![src], vec![dst]),
        RelationshipDirection::Incoming => (vec![dst], vec![src]),
        RelationshipDirection::Undirected => (vec![src.clone(), dst.clone()], vec![src, dst]),
    };
    if rel.left == id {
        left
    } else {
        right
    }
}

/// `patterns` with each node occurrence given its slot's label and each relationship its type.
fn rewrite(
    patterns: &[GraphPattern],
    occurrence_slots: &[usize],
    labels: &[Option<&str>],
    types: &[&str],
    retain_variable: bool,
) -> Result<Vec<GraphPattern>> {
    let mut occurrences = occurrence_slots.iter();
    let mut types = types.iter();
    let mut relabel = |node: &NodePattern| -> Result<NodePattern> {
        let slot = occurrences
            .next()
            .ok_or_else(|| GraphError::internal("one slot per node occurrence"))?;
        Ok(NodePattern {
            labels: labels[*slot]
                .map(|l| vec![l.to_string()])
                .unwrap_or_default(),
            ..node.clone()
        })
    };
    patterns
        .iter()
        .map(|p| {
            Ok(match p {
                GraphPattern::Node(n) => GraphPattern::Node(relabel(n)?),
                GraphPattern::Path(path) => {
                    let mut path = path.clone();
                    path.start_node = relabel(&path.start_node)?;
                    for segment in &mut path.segments {
                        if !(zero_hop(&segment.relationship)
                            || retain_variable && segment.relationship.length.is_some())
                        {
                            let kind = types
                                .next()
                                .ok_or_else(|| GraphError::internal("one type per relationship"))?;
                            segment.relationship.types = vec![kind.to_string()];
                        }
                        segment.end_node = relabel(&segment.end_node)?;
                    }
                    GraphPattern::Path(path)
                }
            })
        })
        .collect()
}

fn plan_error(message: String) -> GraphError {
    GraphError::PlanError {
        message,
        location: snafu::Location::new(file!(), line!(), column!()),
    }
}

fn unsupported(feature: &str) -> GraphError {
    GraphError::UnsupportedFeature {
        feature: feature.to_string(),
        location: snafu::Location::new(file!(), line!(), column!()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::RelationshipMapping;
    use crate::parser::parse_cypher_query;

    fn several_pairs() -> GraphConfig {
        let mut b = GraphConfig::builder();
        for label in ["Person", "Company", "City"] {
            b = b.node_table(label, "id");
        }
        for (kind, from, to, table) in [
            ("IN", "Person", "City", "a_in"),
            ("IN", "Company", "City", "b_in"),
            ("IN", "City", "City", "c_in"),
            ("KNOWS", "Person", "Person", "knows"),
        ] {
            b = b.rel_table_with_table(kind, from, to, "src", "dst", Some(table.into()));
        }
        b.build().unwrap()
    }

    #[test]
    fn several_pair_types_are_split_everywhere_in_a_copy() {
        let config = several_pairs();
        let view = config.planning_view().unwrap();
        let query = parse_cypher_query(
            "MATCH (x)-[:IN]->(c:City) WHERE EXISTS { (x)-[:in]->(:City) } \
             WITH x, c WHERE (x)-[:IN]->(c) \
             RETURN [(c)<-[:IN|KNOWS]-(y) | y.id] AS ids",
        )
        .unwrap();
        let mut seen = Vec::new();
        let mut split = split_pairs(&query, &config, &view).unwrap();
        relationships_in_query(&mut split, &mut |rel| seen.push(rel.types.clone()));
        let pairs = ["IN_pair1", "IN_pair2", "IN_pair3"].map(String::from);
        assert_eq!(seen.len(), 4);
        for types in &seen {
            assert_eq!(types[..3], pairs, "{types:?}");
        }
        assert!(seen.iter().any(|types| types.len() == 4));
        assert_eq!(query.get_relationship_types(), ["IN"]);
    }

    #[test]
    fn planning_and_dataset_names_are_not_types() {
        let config = several_pairs();
        let view = config.planning_view().unwrap();
        let query = |kind: &str| {
            parse_cypher_query(&format!("MATCH (a)-[:{kind}]->(b) RETURN count(*)")).unwrap()
        };
        let error = split_pairs(&query("in_PAIR1"), &config, &view).unwrap_err();
        assert!(error.to_string().contains("doesn't exist"), "{error}");
        // A dataset name stays as written, and planning knows no such type.
        let split = split_pairs(&query("a_in"), &config, &view).unwrap();
        assert_eq!(split.get_relationship_types(), ["a_in"]);
        assert!(view.get_relationship_mapping("a_in").is_none());
    }

    #[test]
    fn end_labels_pick_the_pairs_of_a_variable_length_segment() {
        let config = several_pairs();
        let view = config.planning_view().unwrap();
        let bound = HashMap::new();
        for (pattern, expected) in [
            ("(a:City)-[:IN*1..3]->(b:City)", vec!["IN_pair3"]),
            ("(a:City)-[:IN*1..3]->(b)", vec!["IN_pair3"]),
            ("(a:Person)-[:IN*1..1]->(b:City)", vec!["IN_pair1"]),
            (
                "(a:Person)-[:IN*1..2]->(b:City)",
                vec!["IN_pair1", "IN_pair3"],
            ),
            (
                "(a:City)<-[:IN*1..2]-(b:Company)",
                vec!["IN_pair2", "IN_pair3"],
            ),
            (
                "(a)-[:IN*1..2]->(b:City)",
                vec!["IN_pair1", "IN_pair2", "IN_pair3"],
            ),
        ] {
            let query = parse_cypher_query(&format!("MATCH {pattern} RETURN count(*)")).unwrap();
            let query = split_pairs(&query, &config, &view).unwrap();
            let ReadingClause::Match(m) = &query.reading_clauses[0] else {
                panic!("not a MATCH")
            };
            let mut patterns = infer_labels(&m.patterns, &view, &bound);
            prune_pairs(&mut patterns, &view, &bound);
            let GraphPattern::Path(path) = &patterns[0] else {
                panic!("not a path")
            };
            assert_eq!(path.segments[0].relationship.types, expected, "{pattern}");
        }
    }

    #[test]
    fn untyped_patterns_take_every_pair() {
        let view = several_pairs().planning_view().unwrap();
        let query = parse_cypher_query("MATCH (a)-[r]->(b) RETURN count(*)").unwrap();
        let ReadingClause::Match(m) = &query.reading_clauses[0] else {
            panic!("not a MATCH")
        };
        let patterns = infer_labels(&m.patterns, &view, &HashMap::new());
        let GraphPattern::Path(path) = &patterns[0] else {
            panic!("not a path")
        };
        assert_eq!(
            path.segments[0].relationship.types,
            ["IN_pair1", "IN_pair2", "IN_pair3", "KNOWS"]
        );
    }

    fn ldbc_config() -> GraphConfig {
        let mut b = GraphConfig::builder();
        for label in ["Person", "Post", "Comment"] {
            b = b.node_table(label, "id");
        }
        for (t, s, d) in [
            ("postHasCreator", "Post", "Person"),
            ("commentHasCreator", "Comment", "Person"),
            ("replyOfPost", "Comment", "Post"),
            ("replyOfComment", "Comment", "Comment"),
        ] {
            b = b.rel_table(t, s, d, "src", "dst");
        }
        // Without endpoint labels, which only a hand-built mapping can leave out.
        b.with_relationship_mapping(RelationshipMapping {
            relationship_type: "knows".into(),
            table: None,
            source_id_field: "src".into(),
            target_id_field: "dst".into(),
            type_field: None,
            property_fields: Vec::new(),
            filter_conditions: None,
            source_label: None,
            target_label: None,
        })
        .build()
        .unwrap()
    }

    fn expansion(query: &str) -> Result<Expansion> {
        let ast = parse_cypher_query(query).unwrap();
        let ReadingClause::Match(m) = &ast.reading_clauses[0] else {
            panic!("not a MATCH")
        };
        expand(&m.patterns, &ldbc_config(), &HashMap::new(), false)
    }

    fn branches(query: &str) -> Result<Vec<String>> {
        let out = expansion(query)?;
        assert!(out.matchable, "{query}");
        Ok(out.branches.iter().map(|b| describe(b)).collect())
    }

    fn matchable(pattern: &str) -> bool {
        let ast = parse_cypher_query(&format!("MATCH {pattern} RETURN count(*)")).unwrap();
        let ReadingClause::Match(m) = &ast.reading_clauses[0] else {
            panic!("not a MATCH")
        };
        let (config, bound) = (ldbc_config(), HashMap::new());
        can_match(&infer_labels(&m.patterns, &config, &bound), &config, &bound)
    }

    #[test]
    fn endpoint_labels_decide_whether_a_pattern_can_match() {
        for (pattern, expected) in [
            ("(a:Post)-[:postHasCreator]->(b:Person)", true),
            ("(a:post)-[:POSTHASCREATOR]->(b:PERSON)", true),
            ("(a:Comment)-[:postHasCreator]->(b:Person)", false),
            ("(a:Post)-[:postHasCreator]->(b:Comment)", false),
            ("(a:Person)-[:postHasCreator]->(b:Post)", false),
            ("(a:Person)<-[:postHasCreator]-(b:Post)", true),
            ("(a:Person)-[:postHasCreator]-(b:Post)", true),
            ("(a:Comment)-[:postHasCreator]-(b:Person)", false),
            ("(:Comment)-[:postHasCreator]->()", false),
            ("(a)-[:postHasCreator]->(a)", false),
            ("(a:Comment), (a)-[:postHasCreator]->(b)", false),
            ("(a:Comment)-[:postHasCreator|commentHasCreator]->(b)", true),
            ("(a:Person)-[:postHasCreator|commentHasCreator]->(b)", false),
            // Zero hops stay on one node, whatever the type.
            ("(a:Comment)-[:postHasCreator*0..2]->(b:Comment)", true),
            ("(a:Comment)-[:postHasCreator*0..2]->(b)", true),
            ("(a)<-[:postHasCreator*0..2]-(b:Comment)", true),
            ("(a:Comment)-[:postHasCreator*0..2]->(b:Person)", false),
            ("(a:Post)-[:postHasCreator*2..5]->(b:Person)", false),
            ("(a:Post)-[:postHasCreator*2..2]-(b:Post)", true),
            ("(a:Post)-[:postHasCreator*3..3]-(b:Post)", false),
            (
                "(a:Comment)-[:replyOfComment|replyOfPost*2..3]->(b:Post)",
                true,
            ),
            ("(a:Post)-[:replyOfComment|replyOfPost*1..3]->(b)", false),
            (
                "shortestPath((a:Comment)-[:postHasCreator*1..3]->(b:Person))",
                false,
            ),
            // Nothing to check without endpoint labels or a mapped node label.
            ("(a:Post)-[:knows]->(b:Comment)", true),
            ("(a:Ghost)-[:postHasCreator]->(b:Person)", true),
        ] {
            assert_eq!(matchable(pattern), expected, "{pattern}");
        }
    }

    #[test]
    fn ambiguous_and_contradictory_bindings_are_left_to_planning() {
        let config = ldbc_config();
        let node = |labels: &[&str]| NodePattern {
            variable: Some("m".into()),
            labels: labels.iter().map(|l| l.to_string()).collect(),
            properties: HashMap::new(),
        };
        let bound = |label: &str| HashMap::from([("m".to_string(), label.to_string())]);
        assert_eq!(
            possible_labels(&node(&[]), &config, &bound("Post|Comment")),
            None
        );
        assert_eq!(
            possible_labels(&node(&["Person"]), &config, &bound("Post")),
            None
        );
        assert_eq!(
            possible_labels(&node(&[]), &config, &bound("Post")),
            Some(vec!["Post"])
        );
        let ast = parse_cypher_query(
            "MATCH (p:Person)<-[:postHasCreator|commentHasCreator]-(m) RETURN m",
        )
        .unwrap();
        let ReadingClause::Match(m) = &ast.reading_clauses[0] else {
            panic!("not a MATCH")
        };
        assert!(expand(&m.patterns, &config, &bound("Post|Comment"), false).is_err());
    }

    #[test]
    fn undirected_hop_takes_the_only_direction_its_labels_allow() {
        let config = ldbc_config();
        for (pattern, expected) in [
            (
                "(a:Person)-[:postHasCreator]-(b:Post)",
                RelationshipDirection::Incoming,
            ),
            (
                "(a:Post)-[:postHasCreator]-(b:Person)",
                RelationshipDirection::Outgoing,
            ),
            (
                "(a:Comment)-[:replyOfComment]-(b:Comment)",
                RelationshipDirection::Undirected,
            ),
            (
                "(a:Post)-[:knows]-(b:Person)",
                RelationshipDirection::Undirected,
            ),
        ] {
            let ast = parse_cypher_query(&format!("MATCH {pattern} RETURN a")).unwrap();
            let ReadingClause::Match(m) = &ast.reading_clauses[0] else {
                panic!("not a MATCH")
            };
            let mut patterns = m.patterns.clone();
            orient_undirected(&mut patterns, &config, &HashMap::new());
            let GraphPattern::Path(path) = &patterns[0] else {
                panic!("not a path")
            };
            assert_eq!(
                path.segments[0].relationship.direction, expected,
                "{pattern}"
            );
        }
    }

    /// Compact "label-type-label..." form of one branch's first path.
    fn describe(patterns: &[GraphPattern]) -> String {
        let label = |n: &NodePattern| n.labels.first().cloned().unwrap_or("_".into());
        match &patterns[0] {
            GraphPattern::Node(n) => label(n),
            GraphPattern::Path(p) => p.segments.iter().fold(label(&p.start_node), |acc, s| {
                format!("{acc}-{}-{}", s.relationship.types[0], label(&s.end_node))
            }),
        }
    }

    #[test]
    fn alternation_pairs_types_with_their_endpoint_labels() {
        let mut got = branches(
            "MATCH (p:Person)<-[:postHasCreator|commentHasCreator]-(m)\
             <-[:replyOfPost|replyOfComment]-(c:Comment) RETURN c",
        )
        .unwrap();
        got.sort();
        assert_eq!(
            got,
            [
                "Person-commentHasCreator-Comment-replyOfComment-Comment",
                "Person-postHasCreator-Post-replyOfPost-Comment",
            ]
        );
    }

    #[test]
    fn multi_label_node_alone_is_a_union_of_scans() {
        assert_eq!(
            branches("MATCH (m:Post:Comment) RETURN m").unwrap(),
            ["Post", "Comment"]
        );
    }

    #[test]
    fn written_labels_restrict_the_branches() {
        assert_eq!(
            branches("MATCH (p:Person)<-[:postHasCreator|commentHasCreator]-(m:Post) RETURN m")
                .unwrap(),
            ["Person-postHasCreator-Post"]
        );
    }

    #[test]
    fn missing_endpoints_and_variable_length_alternation_are_errors() {
        // `knows` has no endpoint labels, so the multi-label end can't be resolved.
        assert!(branches("MATCH (a:Person)-[:knows]->(m:Post:Comment) RETURN m").is_err());
        // The branch unroller cannot handle undirected trails with unresolved endpoint labels.
        assert!(branches("MATCH (a)-[:replyOfPost|replyOfComment*1..2]-(m) RETURN m").is_err());
    }

    #[test]
    fn inconsistent_labels_expand_to_unmatchable_branches() {
        for query in [
            // postHasCreator never starts at a Comment.
            "MATCH (p:Person)<-[:postHasCreator|postHasCreator]-(m:Comment) RETURN m",
            // Each hop fits, but no label of `m` fits both.
            "MATCH (p:Person)<-[:postHasCreator]-(m)-[:replyOfPost|replyOfComment]->(q) RETURN m",
            // Only Comments reply, so no sequence starts at a Post.
            "MATCH (m:Post)-[:replyOfPost|replyOfComment*1..2]->(q) RETURN q",
        ] {
            let out = expansion(query).unwrap();
            assert!(!out.matchable, "{query}");
            assert!(!out.branches.is_empty(), "{query}");
        }
    }

    #[test]
    fn variable_length_alternation_unrolls_chaining_type_sequences() {
        // Comment -replyOfComment-> Comment ... -replyOfPost-> Post: only sequences of
        // replyOfComment hops ending in one replyOfPost reach a Post.
        let mut got =
            branches("MATCH (c:Comment)-[:replyOfComment|replyOfPost*1..3]->(p:Post) RETURN p")
                .unwrap();
        got.sort();
        assert_eq!(
            got,
            [
                "Comment-replyOfComment-Comment-replyOfComment-Comment-replyOfPost-Post",
                "Comment-replyOfComment-Comment-replyOfPost-Post",
                "Comment-replyOfPost-Post",
            ]
        );
    }
}
