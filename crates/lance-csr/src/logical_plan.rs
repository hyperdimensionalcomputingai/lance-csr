// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Logical planning for graph queries
//!
//! This module implements the logical planning phase of the query pipeline:
//! Parse → Semantic Analysis → **Logical Plan** → Physical Plan
//!
//! Logical plans describe WHAT operations to perform, not HOW to perform them.

use crate::case_insensitive::{qualify_column, EqIgnoreCase};
use crate::error::{GraphError, Result};
use crate::{ast::*, GraphConfig};
use serde::{Deserialize, Serialize};
use snafu::Location;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

type EdgeOccurrences = HashMap<(usize, usize), String>;

/// A logical plan operator - describes what operation to perform
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum LogicalOperator {
    /// One row with no bound variables, for queries without reading clauses.
    SingleRow,
    /// No rows, with the columns of `input`, which is never run: a MATCH whose node labels
    /// cannot match its relationships' endpoint labels.
    Empty {
        input: Box<LogicalOperator>,
        /// Node bindings in scope on entry, including aliases introduced by WITH.
        bound_labels: HashMap<String, String>,
    },
    /// Language-level UNION; unlike pattern alternation, branches must share output schema.
    QueryUnion {
        left: Box<LogicalOperator>,
        right: Box<LogicalOperator>,
        all: bool,
    },
    /// Scan all nodes with a specific label
    ScanByLabel {
        variable: String,
        label: String,
        properties: HashMap<String, PropertyValue>,
    },

    /// Unwind a list into a sequence of rows
    Unwind {
        /// The input operator
        input: Option<Box<LogicalOperator>>,
        /// The expression to unwind (must yield a list)
        expression: ValueExpression,
        /// The alias for the unwound element
        alias: String,
        /// Set when the list holds node ids of this label (`collect(node)`): each unwound
        /// id is joined back to its node table, so `alias` is a node again.
        label: Option<String>,
    },

    /// Apply a filter predicate (WHERE clause)
    Filter {
        input: Box<LogicalOperator>,
        predicate: BooleanExpression,
    },

    /// Traverse relationships (the core graph operation)
    ///
    /// Represents a single-hop relationship traversal: (source)-[rel]->(target)
    Expand {
        /// The input operator (typically a node scan or previous expand)
        input: Box<LogicalOperator>,
        /// Variable name for the source node (e.g., "a" in (a)-[]->(b))
        source_variable: String,
        /// Variable name for the target node (e.g., "b" in (a)-[]->(b))
        target_variable: String,
        /// Label of the target node (e.g., "Person", "Book")
        /// This is essential for looking up the correct schema during planning
        target_label: String,
        /// Types of relationships to traverse (e.g., ["KNOWS", "FRIEND_OF"])
        relationship_types: Vec<String>,
        /// Direction of traversal (Outgoing, Incoming, or Undirected)
        direction: RelationshipDirection,
        /// Optional variable name for the relationship itself (e.g., "r" in -[r]->)
        relationship_variable: Option<String>,
        /// Property filters to apply on the relationship
        properties: HashMap<String, PropertyValue>,
        /// Property filters to apply on the target node
        target_properties: HashMap<String, PropertyValue>,
        /// Internal column name carrying this hop's physical edge occurrence ID,
        /// emitted to enforce openCypher relationship uniqueness across parallel edges.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        edge_occurrence: Option<String>,
    },

    /// Variable-length path expansion (*1..2 syntax)
    ///
    /// Represents multi-hop relationship traversals: (source)-[rel*min..max]->(target)
    /// Uses iterative CSR traversal when indexed, otherwise fixed-length branches and a union.
    VariableLengthExpand {
        /// The input operator (typically a node scan)
        input: Box<LogicalOperator>,
        /// Variable name for the source node
        source_variable: String,
        /// Variable name for the target node (reachable in min..max hops)
        target_variable: String,
        /// The label of the final node, which may differ from intermediate nodes.
        target_label: String,
        /// Types of relationships to traverse in each hop
        relationship_types: Vec<String>,
        /// Direction of traversal for each hop
        direction: RelationshipDirection,
        /// Optional variable name for the relationship pattern
        relationship_variable: Option<String>,
        /// Minimum number of hops (defaults to 1 if None)
        min_length: Option<u32>,
        /// Maximum number of hops (defaults to system max if None)
        max_length: Option<u32>,
        /// Property filters every relationship along the path must match
        properties: HashMap<String, PropertyValue>,
        /// Property filters to apply on target nodes
        target_properties: HashMap<String, PropertyValue>,
    },

    /// Project specific columns (RETURN clause)
    Project {
        input: Box<LogicalOperator>,
        projections: Vec<ProjectionItem>,
    },

    /// Join multiple disconnected patterns
    Join {
        left: Box<LogicalOperator>,
        right: Box<LogicalOperator>,
        join_type: JoinType,
    },

    /// Apply DISTINCT
    Distinct { input: Box<LogicalOperator> },

    /// Distinct outer bindings for an optional pattern. For each listed edge, only
    /// the listed properties and its internal table/type columns affect the matches.
    OptionalEdgeSeed {
        input: Box<LogicalOperator>,
        fields: BTreeMap<String, BTreeSet<String>>,
    },

    /// Apply ORDER BY
    Sort {
        input: Box<LogicalOperator>,
        sort_items: Vec<SortItem>,
    },

    /// Apply SKIP/OFFSET
    Offset {
        input: Box<LogicalOperator>,
        offset: u64,
    },

    /// Apply LIMIT
    Limit {
        input: Box<LogicalOperator>,
        count: u64,
    },

    /// UNION ALL of the branches of one MATCH clause that uses relationship-type
    /// alternation or multi-label nodes (see `pattern_alternatives`). Branches bind the
    /// same variables, possibly with different labels; columns a branch lacks are null.
    Union { inputs: Vec<LogicalOperator> },

    /// A named path retaining actual relationship occurrences and typed node records.
    PathMatch {
        input: Box<LogicalOperator>,
        path: PathPattern,
        /// Preserve typed node identities for untyped relationship queries.
        node_values: bool,
        /// A condition each relationship of the path must meet, over its properties
        /// named as variables (`r.day > 5` is `day > 5`); see `take_relationships_condition`.
        relationship_condition: Option<BooleanExpression>,
        /// Optional monotonic/span ordering across consecutive relationships (CSR route).
        #[serde(default)]
        step_order: Option<crate::path_match::StepOrder>,
        /// `path` is the written pattern read from its end; the path value is emitted in
        /// the written order.
        reversed: bool,
    },

    /// `shortestPath` / `allShortestPaths` between two variables bound in `input`; adds
    /// `<path_variable>__length` and `<path_variable>__nodes` (node ids, source first).
    ShortestPath {
        input: Box<LogicalOperator>,
        source_variable: String,
        target_variable: String,
        relationship_type: String,
        direction: RelationshipDirection,
        min_hops: u32,
        max_hops: u32,
        all: bool,
        path_variable: String,
        /// A local predicate that every edge must satisfy before shortest-path selection.
        #[serde(default)]
        relationship_condition: Option<BooleanExpression>,
    },

    /// OPTIONAL MATCH: LEFT JOIN of `input` with `optional` (which is planned on top of
    /// `input`'s distinct shared variables). Keys name node id columns, scalar columns,
    /// or whole relationship bindings whose columns are resolved against the input schema.
    OptionalMatch {
        input: Box<LogicalOperator>,
        optional: Box<LogicalOperator>,
        keys: Vec<String>,
    },

    /// `[variable IN list WHERE keep | map]` for each row of `input`, into the column
    /// `output`. The list is unnested with element positions (an empty or null list keeps
    /// its row), `element` is planned over those element rows (its leaf is
    /// [`LogicalOperator::ComprehensionElement`]; EXISTS marks of `keep` join onto it), and
    /// the kept values are collected back per row in position order. With `label`, the
    /// list holds node ids and each element is joined to its node.
    ListComprehension {
        input: Box<LogicalOperator>,
        list: ValueExpression,
        variable: String,
        label: Option<String>,
        element: Box<LogicalOperator>,
        keep: Option<BooleanExpression>,
        map: ValueExpression,
        output: String,
        /// Count retained elements without building an ordered list.
        #[serde(default)]
        count_only: bool,
    },

    /// The element rows of the enclosing [`LogicalOperator::ListComprehension`].
    ComprehensionElement,

    /// A pattern predicate that walks anonymous single-type hops from the bound node
    /// `start`, ending anywhere or at the bound node `end`. Marks each row of `input` with
    /// `mark` (`true`, or null when no path exists) by walking the CSR from that row when
    /// every hop has one; otherwise `fallback`, the relational marking, is planned instead.
    PathExists {
        input: Box<LogicalOperator>,
        start: String,
        /// Relationship type, direction and target label of each hop, in order from `start`.
        hops: Vec<(String, RelationshipDirection, String)>,
        end: Option<String>,
        mark: String,
        fallback: Box<LogicalOperator>,
    },
}

/// Projection item for SELECT/RETURN clauses
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProjectionItem {
    pub expression: ValueExpression,
    pub alias: Option<String>,
}

/// Join types for combining multiple patterns
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum JoinType {
    Inner,
    Left,
    Right,
    Full,
    Cross,
}

/// Sort specification for ORDER BY
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SortItem {
    pub expression: ValueExpression,
    pub direction: SortDirection,
}

/// Mean neighbours per key, by (lowercase relationship type, outgoing): edges divided by
/// the distinct source ids (outgoing) or target ids (incoming). Planning estimates only.
pub type FanOut = HashMap<(String, bool), f64>;

/// Logical plan builder - converts AST to logical plan
pub struct LogicalPlanner<'a> {
    /// Track variables in scope
    variables: HashMap<String, String>, // variable -> label
    config: &'a GraphConfig,
    fan_out: Option<&'a FanOut>,
    coverage: Option<&'a FanOut>,
    node_rows: Option<&'a HashMap<String, usize>>,
    adjacency: Option<&'a crate::csr_expand::AdjacencyCatalog>,
    /// Mark columns created for EXISTS subqueries so far (names `__exists_<n>`).
    exists_marks: usize,
    /// Aliases holding lists of node ids (`collect(node) AS friends`), with the label.
    node_lists: HashMap<String, String>,
    /// List comprehensions planned so far (output columns `__list_<n>`).
    comprehensions: usize,
    /// Edge occurrence columns created for relationship uniqueness so far.
    edge_occurrences: usize,
    /// The node label of each path variable's nodes, for `nodes(path)`.
    path_labels: HashMap<String, String>,
    /// The types each relationship variable was first written with.
    relationship_types: HashMap<String, Vec<String>>,
    rich_paths: bool,
    /// Untyped MATCH results need per-row identities across endpoint label alternatives.
    wildcard_relationships: bool,
    /// The rows a projection or WHERE started from, while its EXISTS marks and
    /// comprehensions are being added: each is seeded from these, not from the rows with
    /// the previous ones joined on, so planned copies grow linearly, not exponentially.
    seed_source: Option<LogicalOperator>,
    /// Variables the current MATCH branches give different labels: a property one label
    /// lacks is a missing column in that branch's scan, so their conditions stay above
    /// the union, where it is null.
    mixed_labels: HashSet<String>,
    /// The labels behind each combined name that [`Self::combined_label`] made, and whether
    /// it only gives the columns of a pattern that matches nothing.
    combined_labels: HashMap<String, (Vec<String>, bool)>,
    /// Planning a clause already known to match nothing, for its columns only.
    unmatchable: bool,
    /// The whole-entity columns of each RETURN planned, UNION branches included.
    entity_returns: Vec<ReturnedEntities>,
}

/// The whole nodes and relationships one RETURN gives.
#[derive(Default)]
struct ReturnedEntities {
    /// Node columns, by lowercase name, with their field metadata.
    nodes: crate::path_value::EntityColumns,
    relationships: Vec<ReturnedRelationship>,
}

struct ReturnedRelationship {
    /// The lowercase column prefix, without `__`.
    output: String,
    /// The relationship type, when there is only one.
    label: Option<String>,
    /// Endpoint fields, each with its role (`source` or `target`).
    endpoints: Vec<(String, &'static str)>,
}

impl<'a> LogicalPlanner<'a> {
    pub fn new(config: &'a GraphConfig) -> Self {
        Self {
            variables: HashMap::new(),
            config,
            fan_out: None,
            coverage: None,
            node_rows: None,
            adjacency: None,
            exists_marks: 0,
            node_lists: HashMap::new(),
            comprehensions: 0,
            edge_occurrences: 0,
            path_labels: HashMap::new(),
            relationship_types: HashMap::new(),
            rich_paths: false,
            wildcard_relationships: false,
            seed_source: None,
            mixed_labels: HashSet::new(),
            combined_labels: HashMap::new(),
            unmatchable: false,
            entity_returns: Vec::new(),
        }
    }

    /// Use `fan_out` to pick where a path that continues earlier rows starts.
    pub fn with_fan_out(mut self, fan_out: Option<&'a FanOut>) -> Self {
        self.fan_out = fan_out;
        self
    }

    /// Use `coverage` to weight the initial expansion from an unfiltered node scan by
    /// `fan_out * coverage`.
    pub fn with_coverage(mut self, coverage: Option<&'a FanOut>) -> Self {
        self.coverage = coverage;
        self
    }

    /// Use `node_rows` (lowercased label -> row count) for cost-based ordering of
    /// unfiltered patterns.
    pub(crate) fn with_node_rows(mut self, node_rows: Option<&'a HashMap<String, usize>>) -> Self {
        self.node_rows = node_rows;
        self
    }

    pub(crate) fn with_adjacency(
        mut self,
        adjacency: Option<&'a crate::csr_expand::AdjacencyCatalog>,
    ) -> Self {
        self.adjacency = adjacency;
        self
    }

    /// Decide at graph planning time so a residual shape keeps its ordinary expansions,
    /// with the same relationship aliases, projections and input scope as any other MATCH.
    fn can_plan_shared_trail(&self, path: &PathPattern) -> bool {
        use crate::csr_expand::{TrailWalk, WalkSegmentSpec};
        use crate::pattern_alternatives::{segment_sequences, Enumerated, MAX_BRANCHES};

        if self.wildcard_relationships || !path.needs_trail_across_segments() {
            return false;
        }
        let label = |node: &NodePattern| {
            let label = node
                .variable
                .as_ref()
                .and_then(|v| self.variables.get(v))
                .or_else(|| (node.labels.len() == 1).then(|| &node.labels[0]))?;
            self.config
                .get_node_mapping(label)
                .map(|mapping| mapping.label.as_str())
        };
        let Some(start) = label(&path.start_node) else {
            return false;
        };
        let mut specs = Vec::with_capacity(path.segments.len());
        for segment in &path.segments {
            let rel = &segment.relationship;
            let Some(end_label) = label(&segment.end_node) else {
                return false;
            };
            if rel.variable.is_some() || rel.types.is_empty() {
                return false;
            }
            let [min, max] = rel.hop_range();
            if min > max || max > crate::MAX_VARIABLE_LENGTH_HOPS {
                return false;
            }
            specs.push(WalkSegmentSpec {
                types: &rel.types,
                direction: &rel.direction,
                end_label,
                min,
                max,
                tie: None,
            });
        }
        // Check actual typed sequences: a long heterogeneous range can still have only one branch.
        let mut budget = MAX_BRANCHES;
        let mut from = start;
        for spec in &specs {
            match segment_sequences(
                self.config,
                spec.types,
                spec.direction,
                [spec.min, spec.max],
                [&[from], &[spec.end_label]],
                budget,
                false,
            ) {
                Ok(Enumerated::Found(sequences)) if sequences.is_empty() => return true,
                Ok(Enumerated::Found(sequences)) => budget /= sequences.len(),
                _ => {
                    return self.adjacency.is_some_and(|catalog| {
                        path.segments
                            .iter()
                            .all(|s| s.relationship.properties.is_empty())
                            && TrailWalk::new(self.config, catalog, start, &specs).is_some()
                    })
                }
            }
            from = spec.end_label;
        }
        true
    }

    fn retain_variable_alternation(
        &self,
        patterns: &[GraphPattern],
        bounded_undirected: bool,
    ) -> bool {
        if patterns
            .iter()
            .all(|p| matches!(p, GraphPattern::Path(path) if path.variable.is_some()))
        {
            return true;
        }
        let labels = |n: &NodePattern| -> Vec<String> {
            n.variable
                .as_ref()
                .and_then(|v| self.variables.get(v))
                .map(|l| vec![l.clone()])
                .unwrap_or_else(|| n.labels.clone())
        };
        patterns.iter().all(|p| {
            let GraphPattern::Path(path) = p else {
                return true;
            };
            let mut previous = &path.start_node;
            path.segments.iter().all(|segment| {
                let start = previous;
                previous = &segment.end_node;
                let rel = &segment.relationship;
                let Some(range) = &rel.length else {
                    return true;
                };
                if rel.types.len() <= 1 {
                    return true;
                }
                if rel.variable.is_some()
                    || (rel.direction == RelationshipDirection::Undirected
                        && (!bounded_undirected || !rel.properties.is_empty()))
                    || (range.min == Some(1) && range.max == Some(1))
                {
                    return false;
                }
                let (starts, ends) = (labels(start), labels(&segment.end_node));
                let (Some(first), Some(last)) = (starts.first(), ends.first()) else {
                    return false;
                };
                // A previous UNION can bind a variable to several tables. The trail operator
                // requires a concrete table at each end; expansion reports unresolved labels.
                if self.config.get_node_mapping(first).is_none()
                    || self.config.get_node_mapping(last).is_none()
                {
                    return false;
                }
                let [min, max] = rel.hop_range();
                let csr = max <= crate::MAX_VARIABLE_LENGTH_HOPS
                    && rel.properties.is_empty()
                    && self.adjacency.is_some_and(|catalog| {
                        starts
                            .iter()
                            .chain(&ends)
                            .all(|l| catalog.nodes(l).is_some())
                            && crate::csr_expand::TrailWalk::single_segment(
                                self.config,
                                catalog,
                                &rel.types,
                                &rel.direction,
                                first,
                                last,
                                min,
                                max,
                            )
                            .is_some()
                    });
                // Without the CSR walk, the planner joins the valid type sequences itself
                // when both ends have one label (otherwise the unroller handles the segment).
                csr || (rel.direction != RelationshipDirection::Undirected
                    && starts.len() == 1
                    && ends.len() == 1
                    && rel.types.iter().all(|t| {
                        self.config
                            .get_relationship_mapping(t)
                            .is_some_and(|m| m.source_label.is_some() && m.target_label.is_some())
                    }))
            })
        })
    }

    /// For a path that continues earlier rows, the path read from the other end when that
    /// is the better start: always when only the far end is bound (expansion must start
    /// from a bound node), and, with both ends bound, when the far end's first hop has the
    /// smaller fan-out (LDBC IC5: from `forum`, about 11 posts each, not `friend`, about
    /// 100). `None` keeps the written order: start already right, no estimates, or a
    /// variable-length segment.
    fn cheaper_orientation(&self, path: &PathPattern) -> Option<PathPattern> {
        if path.variable.is_some() || path.shortest.is_some() {
            return None;
        }
        let bound = |n: &NodePattern| {
            n.variable
                .as_ref()
                .is_some_and(|v| self.variables.contains_key(v))
        };
        let (first, last) = (path.segments.first()?, path.segments.last()?);
        if !bound(&last.end_node)
            || path
                .segments
                .iter()
                .any(|s| s.relationship.length.is_some())
        {
            return None;
        }
        if !bound(&path.start_node) {
            return Some(Self::reversed_path(path));
        }
        let fan_out = self.fan_out?;
        let hop = crate::pattern_order::hop_fan_out;
        let from_start = hop(fan_out, &first.relationship, true)?;
        let from_end = hop(fan_out, &last.relationship, false)?;
        (from_end < from_start).then(|| Self::reversed_path(path))
    }

    /// Whether to walk a single path from its written end: when only that end is bound, or
    /// when its conditions in `filter` or inline are more selective than the start's. A
    /// variable-length relationship variable is a list in written order, so a path with one
    /// is walked as written.
    fn read_from_end(&self, path: &PathPattern, filter: Option<&BooleanExpression>) -> bool {
        let bound = |n: &NodePattern| {
            n.variable
                .as_ref()
                .is_some_and(|v| self.variables.contains_key(v))
        };
        let Some(last) = path.segments.last() else {
            return false;
        };
        path.shortest.is_none()
            && !bound(&path.start_node)
            && !path
                .segments
                .iter()
                .any(|s| s.relationship.length.is_some() && s.relationship.variable.is_some())
            && (bound(&last.end_node)
                || crate::pattern_order::prefer_trail_end(
                    &path.start_node,
                    &last.end_node,
                    filter,
                    self.config,
                ))
    }

    /// The same path read backwards: nodes in reverse order, each relationship flipped.
    fn reversed_path(path: &PathPattern) -> PathPattern {
        let mut nodes: Vec<&NodePattern> = std::iter::once(&path.start_node)
            .chain(path.segments.iter().map(|s| &s.end_node))
            .collect();
        nodes.reverse();
        let segments = path
            .segments
            .iter()
            .rev()
            .zip(nodes.iter().skip(1))
            .map(|(segment, end)| PathSegment {
                relationship: crate::pattern_order::reversed(&segment.relationship),
                end_node: (*end).clone(),
            })
            .collect();
        PathPattern {
            start_node: nodes[0].clone(),
            segments,
            shortest: path.shortest.clone(),
            variable: path.variable.clone(),
        }
    }

    /// The columns of `schema`, the planned query's output, that hold part of a whole
    /// node or relationship, with their field metadata. Under UNION a column keeps only
    /// the metadata every branch gives it.
    pub(crate) fn entity_columns(
        &self,
        schema: &datafusion::common::DFSchema,
    ) -> crate::path_value::EntityColumns {
        let mut returns = self.entity_returns.iter().map(|returned| {
            let mut columns = returned.nodes.clone();
            // A relationship returns every column of its dataset, not only configured ones.
            // Longer prefixes go last, so `r_` (`r___src`) wins over `r` (`r__`) for its columns.
            let mut relationships: Vec<_> = returned.relationships.iter().collect();
            relationships.sort_by_key(|r| r.output.len());
            for ReturnedRelationship {
                output,
                label,
                endpoints,
            } in relationships
            {
                let prefix = format!("{output}__");
                for field in schema.fields() {
                    let name = field.name().to_lowercase();
                    let Some(property) = name.strip_prefix(&prefix) else {
                        continue;
                    };
                    let role = endpoints
                        .iter()
                        .find(|(column, _)| column.eq_ignore_ascii_case(property))
                        .map(|(_, role)| *role);
                    let metadata = crate::path_value::entity_column_metadata(
                        "relationship",
                        output,
                        label.as_deref(),
                        property,
                        role,
                    );
                    columns.insert(name.clone(), metadata);
                }
            }
            columns
        });
        let mut columns = returns.next().unwrap_or_default();
        for other in returns {
            columns.retain(|name, metadata| {
                let Some(other) = other.get(name) else {
                    return false;
                };
                metadata.retain(|key, value| other.get(key) == Some(value));
                true
            });
        }
        columns
    }

    /// Convert a Cypher AST to a logical plan
    pub fn plan(&mut self, query: &CypherQuery) -> Result<LogicalOperator> {
        let mut query = query.clone();
        drop_unread_path_variables(&mut query);
        bind_shortest_filters(&mut query);
        let query = &query;
        let mut untyped = Vec::new();
        let mut named_trail = false;
        let mut untyped_trail = false;
        query.for_each_query(&mut |scope| {
            // Each UNION arm starts fresh. WITH carries only its projected bindings.
            let mut typed = HashSet::new();
            let mut stage = |projection: Option<&WithClause>, clauses: &[ReadingClause]| {
                if let Some(with) = projection {
                    typed = with
                        .items
                        .iter()
                        .filter_map(|item| {
                            let ValueExpression::Variable(var) = &item.expression else {
                                return None;
                            };
                            typed
                                .contains(&var.to_lowercase())
                                .then(|| item.alias.as_ref().unwrap_or(var).to_lowercase())
                        })
                        .collect();
                }
                for clause in clauses {
                    let ReadingClause::Match(m) = clause else {
                        continue;
                    };
                    let mut candidates = Vec::new();
                    for pattern in &m.patterns {
                        let GraphPattern::Path(path) = pattern else {
                            continue;
                        };
                        if path.needs_trail_across_segments()
                            && path
                                .segments
                                .iter()
                                .any(|s| s.relationship.variable.is_some())
                        {
                            named_trail = true;
                            untyped_trail |= path
                                .segments
                                .iter()
                                .any(|s| s.relationship.types.is_empty());
                        }
                        for segment in &path.segments {
                            let rel = &segment.relationship;
                            if rel.types.is_empty() {
                                candidates.push(rel);
                            } else if let Some(var) = &rel.variable {
                                typed.insert(var.to_lowercase());
                            }
                        }
                    }
                    // A MATCH can write the type after its first use of the variable.
                    untyped.extend(
                        candidates
                            .into_iter()
                            .filter(|r| {
                                r.variable
                                    .as_ref()
                                    .is_none_or(|v| !typed.contains(&v.to_lowercase()))
                            })
                            .cloned(),
                    );
                }
            };
            stage(None, &scope.reading_clauses);
            stage(scope.with_clause.as_ref(), &scope.post_with_reading_clauses);
            for later in &scope.further_with_stages {
                stage(Some(&later.with_clause), &later.reading_clauses);
            }
        });
        // An untyped relationship otherwise takes every configured type (`infer_labels`),
        // and branching pins each branch's labels, so it plans as typed alternation.
        // For a fully typed residual trail elsewhere, preserve its existing route:
        // an unrelated untyped hop only needs records if the query reads them.
        let branch_kinds: &[_] = if named_trail { &[] } else { &untyped };
        self.wildcard_relationships = !untyped.is_empty()
            && (untyped_trail
                || untyped.iter().any(|r| r.length.is_some())
                || reads_entity_whole(query, branch_kinds)
                || self
                    .config
                    .iter_relationship_mappings()
                    .any(|(_, m)| m.source_label.is_none() || m.target_label.is_none()));
        self.rich_paths = crate::path_value::needs_values(query, self.config);
        self.plan_query(query)
    }

    fn plan_query(&mut self, query: &CypherQuery) -> Result<LogicalOperator> {
        // Plan main MATCH clauses; promote top-level `var.id = lit|$param` conjuncts into
        // the node's inline properties so `{id: x}` and `WHERE v.id = x` share one plan.
        let promoted = promote_pk_equalities(
            &query.reading_clauses,
            query.where_clause.as_ref().map(|w| &w.expression),
            self.config,
        );
        let (reading_clauses, where_expr) = match &promoted {
            Some((clauses, expr)) => (clauses.as_slice(), expr.as_ref()),
            None => (
                query.reading_clauses.as_slice(),
                query.where_clause.as_ref().map(|w| &w.expression),
            ),
        };
        // Only a standalone MATCH has no later clause (including WITH) that
        // could push a selective filter onto the written start of a trail.
        let mut plan = match reading_clauses {
            [ReadingClause::Match(clause)]
                if !clause.optional
                    && clause.where_clause.is_none()
                    && query.where_clause.is_none()
                    && query.with_clause.is_none() =>
            {
                self.plan_match_clause_with_base(None, clause, None, true)?
            }
            _ => self.plan_reading_clauses(None, reading_clauses, where_expr)?,
        };

        // Apply WHERE clause if present (before WITH)
        if let Some(where_expr) = where_expr {
            plan = self.filter(plan, where_expr)?;
        }

        // Apply WITH clause if present (intermediate projection/aggregation)
        if let Some(with_clause) = &query.with_clause {
            plan = self.plan_with_clause(with_clause, plan)?;
        }

        // Plan post-WITH MATCH clauses
        if !query.post_with_reading_clauses.is_empty() {
            let post_where = query.post_with_where_clause.as_ref().map(|w| &w.expression);
            plan = self.plan_reading_clauses(
                Some(plan),
                &query.post_with_reading_clauses,
                post_where,
            )?;
        }

        // Apply post-WITH WHERE clause if present
        if let Some(post_where) = &query.post_with_where_clause {
            plan = self.filter(plan, &post_where.expression)?;
        }

        // Later WITH stages chain the same way as the first.
        for stage in &query.further_with_stages {
            plan = self.plan_with_clause(&stage.with_clause, plan)?;
            if !stage.reading_clauses.is_empty() {
                let stage_where = stage.where_clause.as_ref().map(|w| &w.expression);
                plan =
                    self.plan_reading_clauses(Some(plan), &stage.reading_clauses, stage_where)?;
            }
            if let Some(where_clause) = &stage.where_clause {
                plan = self.filter(plan, &where_clause.expression)?;
            }
        }

        // Apply RETURN clause
        plan = self.plan_return_clause(&query.return_clause, plan)?;

        // Apply ORDER BY if present
        if let Some(order_by) = &query.order_by {
            plan = LogicalOperator::Sort {
                input: Box::new(plan),
                sort_items: self.sort_items(order_by),
            };
        }

        // Apply SKIP/OFFSET if present
        if let Some(skip) = &query.skip {
            plan = LogicalOperator::Offset {
                input: Box::new(plan),
                offset: skip.value()?,
            };
        }

        // Apply LIMIT if present
        if let Some(limit) = &query.limit {
            plan = LogicalOperator::Limit {
                input: Box::new(plan),
                count: limit.value()?,
            };
        }

        for branch in &query.union_branches {
            let mut planner = LogicalPlanner::new(self.config)
                .with_fan_out(self.fan_out)
                .with_coverage(self.coverage)
                .with_node_rows(self.node_rows)
                .with_adjacency(self.adjacency);
            planner.rich_paths = self.rich_paths;
            planner.wildcard_relationships = self.wildcard_relationships;
            let right = planner.plan_query(&branch.query)?;
            self.entity_returns.append(&mut planner.entity_returns);
            plan = LogicalOperator::QueryUnion {
                left: Box::new(plan),
                right: Box::new(right),
                all: branch.all,
            };
        }
        Ok(plan)
    }

    fn plan_reading_clauses(
        &mut self,
        base_plan: Option<LogicalOperator>,
        reading_clauses: &[ReadingClause],
        filter: Option<&BooleanExpression>,
    ) -> Result<LogicalOperator> {
        let mut plan = base_plan;

        if reading_clauses.is_empty() && plan.is_none() {
            plan = Some(LogicalOperator::SingleRow);
        }

        let mut i = 0;
        while i < reading_clauses.len() {
            if let ReadingClause::Match(first) = &reading_clauses[i] {
                if !first.optional && first.where_clause.is_none() {
                    let mut j = i + 1;
                    while j < reading_clauses.len() {
                        match &reading_clauses[j] {
                            ReadingClause::Match(next)
                                if !next.optional && next.where_clause.is_none() =>
                            {
                                j += 1;
                            }
                            _ => break,
                        }
                    }
                    if j > i + 1 {
                        let reordered = reorder_match_clauses(&reading_clauses[i..j], filter);
                        for clause in reordered {
                            plan = Some(self.plan_reading_clause_with_base(
                                plan,
                                &ReadingClause::Match(clause),
                                filter,
                            )?);
                        }
                        i = j;
                        continue;
                    }
                }
            }
            plan = Some(self.plan_reading_clause_with_base(plan, &reading_clauses[i], filter)?);
            i += 1;
        }

        plan.ok_or_else(|| GraphError::PlanError {
            message: "Failed to plan clauses".to_string(),
            location: snafu::Location::new(file!(), line!(), column!()),
        })
    }

    /// Plan a single READING clause, optionally starting from an existing base plan
    fn plan_reading_clause_with_base(
        &mut self,
        base: Option<LogicalOperator>,
        clause: &ReadingClause,
        filter: Option<&BooleanExpression>,
    ) -> Result<LogicalOperator> {
        match clause {
            ReadingClause::Match(match_clause) if match_clause.optional => {
                self.plan_optional_match(base, match_clause, None, None)
            }
            ReadingClause::Match(match_clause) => {
                let plan = self.plan_match_clause_with_base(base, match_clause, filter, false)?;
                Ok(match &match_clause.where_clause {
                    Some(w) => self.filter(plan, &w.expression)?,
                    None => plan,
                })
            }
            ReadingClause::Unwind(unwind_clause) => {
                self.plan_unwind_clause_with_base(base, unwind_clause)
            }
        }
    }

    /// Plan an UNWIND clause
    fn plan_unwind_clause_with_base(
        &mut self,
        base: Option<LogicalOperator>,
        unwind_clause: &UnwindClause,
    ) -> Result<LogicalOperator> {
        let label = match &unwind_clause.expression {
            ValueExpression::Variable(list) => self.node_lists.get(list).cloned(),
            _ => None,
        };
        let mut expression = unwind_clause.expression.clone();
        // Comprehensions become operators on the input rows, as in WITH and RETURN.
        let base = if crate::ast::needs_relational_evaluation(&expression) {
            let input = base.unwrap_or(LogicalOperator::SingleRow);
            let saved = self.seed_source.replace(input.clone());
            let rewritten = self.rewrite_exists_in_value(input, &mut expression);
            self.seed_source = saved;
            Some(rewritten?)
        } else {
            base
        };
        // A list of node ids unwinds to nodes; anything else to plain values.
        let kind = label.clone().unwrap_or_else(|| "Unwound".to_string());
        self.variables.insert(unwind_clause.alias.clone(), kind);
        self.resolve_value(&mut expression);

        Ok(LogicalOperator::Unwind {
            input: base.map(Box::new),
            expression,
            alias: unwind_clause.alias.clone(),
            label,
        })
    }

    /// Resolve node variables to ids in scalar expressions while retaining path values.
    /// Path functions and null checks are lowered according to the path representation.
    /// Bare WITH and RETURN items, which carry whole nodes, are not resolved.
    fn resolve_value(&self, expr: &mut ValueExpression) {
        match expr {
            ValueExpression::Variable(var) => {
                let property = match self.variables.get(var).map(String::as_str) {
                    Some("Path") if !self.rich_paths => Some("length".to_string()),
                    Some("Path") => None,
                    Some(label) => self
                        .config
                        .get_node_mapping(label)
                        .map(|m| m.id_field.clone()),
                    None => None,
                };
                if let Some(property) = property {
                    *expr = ValueExpression::Property(PropertyRef {
                        variable: var.clone(),
                        property,
                    });
                }
            }
            ValueExpression::ScalarFunction { name, args }
                if name.eq_ignore_ascii_case("labels") =>
            {
                if let ValueExpression::Variable(var) = &args[0] {
                    if let Some(mapping) = self
                        .variables
                        .get(var)
                        .and_then(|label| self.config.get_node_mapping(label))
                    {
                        *expr = ValueExpression::Case {
                            whens: vec![(
                                BooleanExpression::IsNull(ValueExpression::Property(PropertyRef {
                                    variable: var.clone(),
                                    property: mapping.id_field.clone(),
                                })),
                                ValueExpression::Literal(PropertyValue::Null),
                            )],
                            otherwise: Some(Box::new(ValueExpression::ScalarFunction {
                                name: "__list".to_string(),
                                args: vec![ValueExpression::Literal(PropertyValue::String(
                                    mapping.label.clone(),
                                ))],
                            })),
                        };
                        return;
                    }
                }
                args.iter_mut().for_each(|arg| self.resolve_value(arg));
            }
            // keys(node/relationship) binds the entity's property columns, not its ID.
            ValueExpression::ScalarFunction { name, args }
                if name.eq_ignore_ascii_case("keys")
                    && matches!(args.as_slice(), [ValueExpression::Variable(_)]) => {}
            // Path functions take the path variable itself.
            ValueExpression::ScalarFunction { name, args }
                if matches!(
                    name.to_lowercase().as_str(),
                    "length" | "nodes" | "relationships" | "__path_node_records"
                ) => {}
            ValueExpression::ScalarFunction { args, .. }
            | ValueExpression::AggregateFunction { args, .. } => {
                args.iter_mut().for_each(|a| self.resolve_value(a))
            }
            ValueExpression::Arithmetic { left, right, .. } => {
                self.resolve_value(left);
                self.resolve_value(right);
            }
            ValueExpression::Case { whens, otherwise } => {
                for (condition, then) in whens {
                    self.resolve_boolean(condition);
                    self.resolve_value(then);
                }
                if let Some(e) = otherwise {
                    self.resolve_value(e);
                }
            }
            ValueExpression::Reduce {
                initial,
                list,
                expression,
                ..
            } => {
                self.resolve_value(initial);
                self.resolve_value(list);
                self.resolve_value(expression);
            }
            ValueExpression::ListPredicate {
                list, predicate, ..
            } => {
                self.resolve_value(list);
                self.resolve_value(predicate);
            }
            ValueExpression::Boolean(b) => self.resolve_boolean(b),
            // A node inside a map keeps its properties (see `bind_value`), not just its id.
            ValueExpression::Map(entries) => entries
                .iter_mut()
                .filter(|(_, v)| !matches!(v, ValueExpression::Variable(_)))
                .for_each(|(_, v)| self.resolve_value(v)),
            ValueExpression::Field { base, .. } => self.resolve_value(base),
            _ => {}
        }
    }

    /// [`Self::resolve_value`] for every value in a predicate.
    fn resolve_boolean(&self, expr: &mut BooleanExpression) {
        match expr {
            BooleanExpression::Comparison { left, right, .. } => {
                self.resolve_value(left);
                self.resolve_value(right);
            }
            BooleanExpression::And(a, b) | BooleanExpression::Or(a, b) => {
                self.resolve_boolean(a);
                self.resolve_boolean(b);
            }
            BooleanExpression::Not(inner) => self.resolve_boolean(inner),
            BooleanExpression::In { expression, list } => {
                self.resolve_value(expression);
                list.iter_mut().for_each(|v| self.resolve_value(v));
            }
            BooleanExpression::Member { expression, list } => {
                self.resolve_value(expression);
                self.resolve_value(list);
            }
            BooleanExpression::Like { expression, .. }
            | BooleanExpression::ILike { expression, .. }
            | BooleanExpression::Contains { expression, .. }
            | BooleanExpression::StartsWith { expression, .. }
            | BooleanExpression::EndsWith { expression, .. }
            | BooleanExpression::IsNull(expression)
            | BooleanExpression::IsNotNull(expression) => self.resolve_value(expression),
            BooleanExpression::Exists(_) | BooleanExpression::PatternExists { .. } => {}
        }
    }

    /// Sort items with node and path values resolved (see [`Self::resolve_value`]).
    fn sort_items(&self, order_by: &OrderByClause) -> Vec<SortItem> {
        order_by
            .items
            .iter()
            .map(|item| {
                let mut expression = item.expression.clone();
                self.resolve_value(&mut expression);
                SortItem {
                    expression,
                    direction: item.direction.clone(),
                }
            })
            .collect()
    }

    /// Plan a single MATCH clause, optionally starting from an existing base plan.
    ///
    /// A clause that starts a plan may be re-rooted at its most selective node, using
    /// `filter` (the query's WHERE clause); see [`crate::pattern_order`]. A clause that
    /// continues an existing plan is planned as written.
    fn plan_match_clause_with_base(
        &mut self,
        base: Option<LogicalOperator>,
        match_clause: &MatchClause,
        filter: Option<&BooleanExpression>,
        unfiltered_root: bool,
    ) -> Result<LogicalOperator> {
        if match_clause.patterns.is_empty() {
            return Err(GraphError::PlanError {
                message: "MATCH clause must have at least one pattern".to_string(),
                location: snafu::Location::new(file!(), line!(), column!()),
            });
        }
        // When continuing a UNION (e.g. from `:Post:Comment`), distribute this MATCH
        // into each branch where shared combined-label variables resolve concretely,
        // preserving per-clause relationship uniqueness without expanding products.
        if let Some(LogicalOperator::Union { inputs }) = base.as_ref() {
            let combined_shared: Vec<String> =
                crate::pattern_order::pattern_variables(&match_clause.patterns)
                    .into_iter()
                    .filter_map(|v| {
                        self.variables
                            .iter()
                            .find(|(k, lbl)| {
                                k.eq_ignore_ascii_case(v) && self.combined_labels.contains_key(*lbl)
                            })
                            .map(|(k, _)| k.clone())
                    })
                    .collect();
            if !combined_shared.is_empty() {
                if let Some(distributed) = self.plan_on_union_branches(
                    inputs.clone(),
                    &combined_shared,
                    |planner, branch| {
                        planner.plan_match_clause_with_base(
                            Some(branch),
                            match_clause,
                            filter,
                            false,
                        )
                    },
                )? {
                    return Ok(distributed);
                }
            }
        }
        let typed = self.reuse_relationship_types(&match_clause.patterns)?;
        let mut inferred = MatchClause {
            patterns: crate::pattern_alternatives::infer_labels(
                &typed,
                self.config,
                &self.variables,
            ),
            ..match_clause.clone()
        };
        if !self.unmatchable
            && !crate::pattern_alternatives::can_match(
                &inferred.patterns,
                self.config,
                &self.variables,
            )
        {
            return self.plan_unmatchable(|planner| {
                planner.plan_match_clause_with_base(base, match_clause, filter, false)
            });
        }
        while crate::pattern_alternatives::prune_pairs(
            &mut inferred.patterns,
            self.config,
            &self.variables,
        ) {
            inferred.patterns = crate::pattern_alternatives::infer_labels(
                &inferred.patterns,
                self.config,
                &self.variables,
            );
        }
        crate::pattern_alternatives::orient_undirected(
            &mut inferred.patterns,
            self.config,
            &self.variables,
        );
        if let Some(branches) = crate::pattern_alternatives::trail_label_branches(
            &inferred.patterns,
            self.config,
            &self.variables,
        )? {
            return self.plan_match_branches(base, branches, filter);
        }
        if let [GraphPattern::Path(path)] = inferred.patterns.as_slice() {
            if path.needs_trail_across_segments() {
                let reverse = self.read_from_end(path, filter)
                    || (unfiltered_root
                        && self.can_plan_shared_trail(path)
                        && crate::pattern_order::cheaper_trail_end(
                            path,
                            self.fan_out,
                            self.coverage,
                            self.node_rows,
                        ));
                let reversed = reverse.then(|| Self::reversed_path(path));
                let oriented = reversed.as_ref().unwrap_or(path);
                if self.can_plan_shared_trail(oriented) {
                    return self.plan_inventory_path(base, oriented, None, None, filter, false);
                }
            }
        }
        let bounded_undirected = match_clause.is_bounded_undirected_alternation();
        let match_clause = &inferred;
        let retain_variable =
            self.retain_variable_alternation(&match_clause.patterns, bounded_undirected);
        let inventory_alternation = bounded_undirected && !retain_variable;
        if !inventory_alternation
            && crate::pattern_alternatives::needs_expansion(
                &match_clause.patterns,
                retain_variable,
                self.config,
            )
        {
            let expansion = crate::pattern_alternatives::expand(
                &match_clause.patterns,
                self.config,
                &self.variables,
                retain_variable,
            )?;
            let branches = expansion.branches;
            if !expansion.matchable {
                return self.plan_unmatchable(|planner| {
                    planner.plan_match_branches(base, branches, filter)
                });
            }
            return self.plan_match_branches(base, branches, filter);
        }

        let reordered = base
            .is_none()
            .then(|| {
                crate::pattern_order::reorder_patterns(
                    &match_clause.patterns,
                    filter,
                    self.config,
                    self.fan_out,
                    self.coverage,
                    self.node_rows,
                )
            })
            .flatten();
        let oriented: Option<Vec<GraphPattern>> = base
            .is_some()
            .then(|| {
                let flipped: Vec<Option<PathPattern>> = match_clause
                    .patterns
                    .iter()
                    .map(|p| match p {
                        GraphPattern::Path(path) => self.cheaper_orientation(path),
                        GraphPattern::Node(_) => None,
                    })
                    .collect();
                flipped.iter().any(Option::is_some).then(|| {
                    match_clause
                        .patterns
                        .iter()
                        .zip(flipped)
                        .map(|(p, rev)| rev.map_or_else(|| p.clone(), GraphPattern::Path))
                        .collect()
                })
            })
            .flatten();
        // A named or variable-length path, which neither of the above re-roots.
        let from_end: Option<Vec<GraphPattern>> = match match_clause.patterns.as_slice() {
            [GraphPattern::Path(path)]
                if (path.variable.is_some()
                    || path
                        .segments
                        .iter()
                        .any(|s| s.relationship.length.is_some()))
                    && self.read_from_end(path, filter) =>
            {
                Some(vec![GraphPattern::Path(Self::reversed_path(path))])
            }
            _ => None,
        };
        let patterns = from_end
            .as_deref()
            .or(reordered.as_deref())
            .or(oriented.as_deref())
            .unwrap_or(&match_clause.patterns);
        // Resolve each pattern's execution route once so `distinct_relationships` and the
        // planning loop stay in exact lockstep (and `can_plan_shared_trail` runs at most once).
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum PathRoute {
            Node,
            Standard,
            Shortest,
            InventoryNamed,
            InventorySynthetic,
            SharedTrail,
        }
        let routes: Vec<PathRoute> = patterns
            .iter()
            .map(|pattern| match pattern {
                GraphPattern::Node(_) => PathRoute::Node,
                GraphPattern::Path(path) if path.variable.is_some() || inventory_alternation => {
                    PathRoute::InventoryNamed
                }
                GraphPattern::Path(path) if path.shortest.is_some() => PathRoute::Shortest,
                GraphPattern::Path(path)
                    if self.wildcard_relationships
                        || (self.rich_paths
                            && path
                                .segments
                                .iter()
                                .any(|s| s.relationship.variable.is_some())) =>
                {
                    PathRoute::InventorySynthetic
                }
                GraphPattern::Path(path)
                    if patterns.len() > 1 && self.can_plan_shared_trail(path) =>
                {
                    PathRoute::SharedTrail
                }
                GraphPattern::Path(_) => PathRoute::Standard,
            })
            .collect();
        let handled_by_path_op: Vec<bool> = routes
            .iter()
            .map(|r| {
                matches!(
                    r,
                    PathRoute::InventoryNamed
                        | PathRoute::InventorySynthetic
                        | PathRoute::SharedTrail
                )
            })
            .collect();
        let distinct = self.distinct_relationships(patterns, &handled_by_path_op);
        let (patterns, edge_occurrences, distinct_predicate) = match &distinct {
            Some((renamed, occs, pred)) => (
                renamed.as_deref().unwrap_or(patterns),
                Some(occs),
                Some(pred),
            ),
            None => (patterns, None, None),
        };

        let mut plan = base;
        for (pattern_idx, (pattern, route)) in patterns.iter().zip(routes).enumerate() {
            match (pattern, route) {
                (GraphPattern::Node(node), _) => {
                    let already_bound = node
                        .variable
                        .as_deref()
                        .is_some_and(|v| self.variables.contains_key(v));

                    if !already_bound {
                        let right =
                            self.plan_node_scan(node, self.node_variable(node, patterns))?;
                        plan = Some(match plan.take() {
                            None => right,
                            Some(left) => LogicalOperator::Join {
                                left: Box::new(left),
                                right: Box::new(right),
                                join_type: JoinType::Cross,
                            },
                        });
                    }
                }
                (GraphPattern::Path(path), PathRoute::InventoryNamed) => {
                    let condition = filter.and_then(|f| {
                        take_relationships_condition(
                            path.variable.as_deref()?,
                            &mut crate::pattern_order::conjuncts(f),
                        )
                    });
                    let reversed = from_end.is_some();
                    let step_order = filter.and_then(|f| path_step_order(path, f));
                    plan =
                        Some(self.plan_inventory_path(
                            plan, path, condition, step_order, filter, reversed,
                        )?)
                }
                (GraphPattern::Path(path), PathRoute::Shortest) => {
                    plan = Some(self.plan_shortest_path(plan, path)?)
                }
                (GraphPattern::Path(path), PathRoute::InventorySynthetic) => {
                    let mut path = path.clone();
                    path.variable = Some(format!("_path_value_{}", self.variables.len()));
                    plan = Some(self.plan_inventory_path(plan, &path, None, None, filter, false)?);
                }
                (GraphPattern::Path(path), PathRoute::SharedTrail) => {
                    plan = Some(self.plan_inventory_path(plan, path, None, None, filter, false)?);
                }
                (GraphPattern::Path(path), _) => {
                    plan =
                        Some(self.plan_path(plan, path, patterns, edge_occurrences, pattern_idx)?)
                }
            }
        }

        let plan = plan.ok_or_else(|| GraphError::PlanError {
            message: "Failed to plan MATCH clause".to_string(),
            location: snafu::Location::new(file!(), line!(), column!()),
        })?;
        match distinct_predicate {
            Some(predicate) => self.filter(plan, predicate),
            None => Ok(plan),
        }
    }

    /// The plan of a clause that matches nothing: what `plan` would give, without its rows.
    /// Planning it as usual binds its variables and still reports anything unsupported.
    fn plan_unmatchable(
        &mut self,
        plan: impl FnOnce(&mut Self) -> Result<LogicalOperator>,
    ) -> Result<LogicalOperator> {
        let bound_labels = self
            .variables
            .iter()
            .filter(|(_, label)| self.config.get_node_mapping(label).is_some())
            .map(|(name, label)| (name.clone(), label.clone()))
            .collect();
        let outer = std::mem::replace(&mut self.unmatchable, true);
        let planned = plan(self);
        self.unmatchable = outer;
        Ok(LogicalOperator::Empty {
            input: Box::new(planned?),
            bound_labels,
        })
    }

    /// A relationship variable written again without a type (`(c)-[r]->(d)`) takes the types
    /// it was first written with, so its endpoints get labels and it plans as the same edge.
    fn reuse_relationship_types(&mut self, patterns: &[GraphPattern]) -> Result<Vec<GraphPattern>> {
        fn relationships(patterns: &mut [GraphPattern]) -> Vec<&mut RelationshipPattern> {
            patterns
                .iter_mut()
                .filter_map(|p| match p {
                    GraphPattern::Path(path) => Some(path),
                    GraphPattern::Node(_) => None,
                })
                .flat_map(|path| path.segments.iter_mut())
                .map(|s| &mut s.relationship)
                .collect()
        }
        let mut patterns = patterns.to_vec();
        // Whether each variable seen in this clause was variable-length.
        let mut seen: HashMap<String, bool> = HashMap::new();
        for rel in relationships(&mut patterns) {
            if rel.length.is_some() && rel.types.len() > 1 {
                let mut unique = HashSet::new();
                rel.types
                    .retain(|kind| unique.insert(kind.to_ascii_lowercase()));
            }
            let Some(var) = rel.variable.as_ref() else {
                continue;
            };
            let variable_length = rel.length.is_some();
            if let Some(earlier_variable_length) = seen.insert(var.to_lowercase(), variable_length)
            {
                if variable_length || earlier_variable_length {
                    return Err(GraphError::UnsupportedFeature {
                        feature: format!(
                            "reusing relationship variable '{var}' in a variable-length segment"
                        ),
                        location: Location::new(file!(), line!(), column!()),
                    });
                }
            }
        }
        for rel in relationships(&mut patterns) {
            if let Some(var) = rel.variable.as_ref().filter(|_| !rel.types.is_empty()) {
                self.relationship_types
                    .entry(var.to_lowercase())
                    .or_insert_with(|| rel.types.clone());
            }
        }
        for rel in relationships(&mut patterns) {
            if rel.types.is_empty() {
                if let Some(types) = rel
                    .variable
                    .as_ref()
                    .and_then(|v| self.relationship_types.get(&v.to_lowercase()))
                {
                    rel.types = types.clone();
                }
            }
        }
        Ok(patterns)
    }

    /// openCypher binds each relationship at most once per MATCH. For colliding
    /// single-hop expansions, assigns internal physical edge occurrence columns and
    /// compares them directly so parallel edges between the same nodes remain distinct.
    /// Pairs involving a path operator or multi-type hop still compare endpoint node ids.
    fn distinct_relationships(
        &mut self,
        patterns: &[GraphPattern],
        handled_by_path_op: &[bool],
    ) -> Option<(
        Option<Vec<GraphPattern>>,
        EdgeOccurrences,
        BooleanExpression,
    )> {
        struct HopRef<'a> {
            pattern_idx: usize,
            seg_idx: usize,
            start_is_source: bool,
            undirected: bool,
            types: &'a [String],
            variable: &'a Option<String>,
            path_op: Option<usize>,
        }
        let mut hops = Vec::new();
        for (pattern_idx, pattern) in patterns.iter().enumerate() {
            let GraphPattern::Path(path) = pattern else {
                continue;
            };
            if path.shortest.is_some() {
                continue;
            }
            let path_op = handled_by_path_op[pattern_idx].then_some(pattern_idx);
            for (seg_idx, segment) in path.segments.iter().enumerate() {
                let rel = &segment.relationship;
                if rel.length.is_none() && !rel.types.is_empty() {
                    hops.push(HopRef {
                        pattern_idx,
                        seg_idx,
                        start_is_source: rel.direction != RelationshipDirection::Incoming,
                        undirected: rel.direction == RelationshipDirection::Undirected,
                        types: &rel.types,
                        variable: &rel.variable,
                        path_op,
                    });
                }
            }
        }

        let mut occurrences: EdgeOccurrences = HashMap::new();
        let mut var_to_occ: HashMap<String, String> = HashMap::new();
        let mut seen_pairs: HashSet<(String, String)> = HashSet::new();
        let mut occ_for =
            |planner: &mut Self, pattern_idx: usize, seg_idx: usize, var: &Option<String>| {
                if let Some(existing) = occurrences.get(&(pattern_idx, seg_idx)) {
                    return existing.clone();
                }
                if let Some(name) = var.as_ref().and_then(|v| var_to_occ.get(&v.to_lowercase())) {
                    let name = name.clone();
                    occurrences.insert((pattern_idx, seg_idx), name.clone());
                    return name;
                }
                let name = format!(
                    "{}{}",
                    crate::path_value::EDGE_OCCURRENCE_PREFIX,
                    planner.edge_occurrences
                );
                planner.edge_occurrences += 1;
                if let Some(v) = var {
                    var_to_occ.insert(v.to_lowercase(), name.clone());
                }
                occurrences.insert((pattern_idx, seg_idx), name.clone());
                name
            };

        let mut renamed: Option<(Vec<GraphPattern>, HashMap<String, String>)> = None;
        let var_count = self.variables.len();
        let endpoint_eq = |renamed: &mut Option<(Vec<GraphPattern>, HashMap<String, String>)>,
                           base_labels: &HashMap<String, String>,
                           h1: &HopRef,
                           h2: &HopRef| {
            let (named, labels) = renamed.get_or_insert_with(|| {
                let mut copy = patterns.to_vec();
                let mut labels = base_labels.clone();
                let mut anonymous = 0;
                for pattern in &mut copy {
                    let GraphPattern::Path(path) = pattern else {
                        continue;
                    };
                    let mut name = |node: &mut NodePattern| {
                        let var = node
                            .variable
                            .get_or_insert_with(|| {
                                anonymous += 1;
                                format!("_rel_end_{var_count}_{anonymous}")
                            })
                            .clone();
                        if let Some(label) = node.labels.first() {
                            labels.entry(var.clone()).or_insert_with(|| label.clone());
                        }
                        var
                    };
                    name(&mut path.start_node);
                    for segment in &mut path.segments {
                        name(&mut segment.end_node);
                    }
                }
                (copy, labels)
            });
            let pair = |h: &HopRef| {
                let GraphPattern::Path(path) = &named[h.pattern_idx] else {
                    return None;
                };
                let start = if h.seg_idx == 0 {
                    &path.start_node
                } else {
                    &path.segments[h.seg_idx - 1].end_node
                };
                let end = &path.segments[h.seg_idx].end_node;
                let (s, e) = (start.variable.as_ref()?, end.variable.as_ref()?);
                Some(if h.start_is_source {
                    (s.clone(), e.clone())
                } else {
                    (e.clone(), s.clone())
                })
            };
            let (s1, d1) = pair(h1)?;
            let (s2, d2) = pair(h2)?;
            // Endpoints of different labels are never the same node.
            let eq = |a: &String, b: &String| {
                let (la, lb) = (labels.get(a)?, labels.get(b)?);
                la.eq_ignore_case(lb)
                    .then(|| BooleanExpression::Comparison {
                        left: ValueExpression::Variable(a.clone()),
                        operator: ComparisonOperator::Equal,
                        right: ValueExpression::Variable(b.clone()),
                    })
            };
            let both = |a: Option<BooleanExpression>, b: Option<BooleanExpression>| {
                Some(BooleanExpression::And(Box::new(a?), Box::new(b?)))
            };
            let forward = both(eq(&s1, &s2), eq(&d1, &d2));
            // An undirected hop may have walked its edge either way round.
            let backward = (h1.undirected || h2.undirected)
                .then(|| both(eq(&s1, &d2), eq(&d1, &s2)))
                .flatten();
            match (forward, backward) {
                (Some(f), Some(b)) => Some(BooleanExpression::Or(Box::new(f), Box::new(b))),
                (Some(e), None) | (None, Some(e)) => Some(e),
                (None, None) => None,
            }
        };

        let mut predicate: Option<BooleanExpression> = None;
        for (i, h1) in hops.iter().enumerate() {
            for h2 in &hops[i + 1..] {
                let overlap = h1
                    .types
                    .iter()
                    .any(|a| h2.types.iter().any(|b| a.eq_ignore_ascii_case(b)));
                let shared = h1
                    .variable
                    .as_deref()
                    .zip(h2.variable.as_deref())
                    .is_some_and(|(a, b)| a.eq_ignore_ascii_case(b));
                if !overlap || shared || (h1.path_op.is_some() && h1.path_op == h2.path_op) {
                    continue;
                }
                let same = if h1.path_op.is_none()
                    && h2.path_op.is_none()
                    && h1.types.len() == 1
                    && h2.types.len() == 1
                {
                    let o1 = occ_for(self, h1.pattern_idx, h1.seg_idx, h1.variable);
                    let o2 = occ_for(self, h2.pattern_idx, h2.seg_idx, h2.variable);
                    if o1 == o2 {
                        continue;
                    }
                    let pair = if o1 < o2 {
                        (o1.clone(), o2.clone())
                    } else {
                        (o2.clone(), o1.clone())
                    };
                    if !seen_pairs.insert(pair) {
                        continue;
                    }
                    BooleanExpression::Comparison {
                        left: ValueExpression::Variable(o1),
                        operator: ComparisonOperator::Equal,
                        right: ValueExpression::Variable(o2),
                    }
                } else {
                    let Some(same) = endpoint_eq(&mut renamed, &self.variables, h1, h2) else {
                        continue;
                    };
                    same
                };
                let differ = BooleanExpression::Not(Box::new(same));
                predicate = Some(match predicate {
                    Some(p) => BooleanExpression::And(Box::new(p), Box::new(differ)),
                    None => differ,
                });
            }
        }
        predicate.map(|p| (renamed.map(|(named, _)| named), occurrences, p))
    }

    /// `input` filtered by `predicate`, after turning any EXISTS in it into mark columns.
    fn filter(
        &mut self,
        input: LogicalOperator,
        predicate: &BooleanExpression,
    ) -> Result<LogicalOperator> {
        let mut predicate = crate::pattern_order::implied_by_disjunctions(predicate)
            .into_iter()
            .fold(predicate.clone(), |p, implied| {
                BooleanExpression::And(Box::new(p), Box::new(implied))
            });
        let saved = self.seed_source.replace(input.clone());
        let input = self.rewrite_exists(input, &mut predicate);
        self.seed_source = saved;
        let input = input?;
        self.resolve_boolean(&mut predicate);
        Ok(LogicalOperator::Filter {
            input: Box::new(input),
            predicate,
        })
    }

    /// Replace every pattern EXISTS in `expr` with `__exists_<n> IS NOT NULL`, adding to
    /// `input` the LEFT JOIN that computes that mark: the pattern planned on top of the
    /// distinct shared variables (as for OPTIONAL MATCH, so it can use the CSR), one row
    /// per distinct binding of them with `true` as the mark. A row with no match gets a
    /// null mark, so `NOT EXISTS` is true for it, as Cypher requires.
    fn rewrite_exists(
        &mut self,
        mut input: LogicalOperator,
        expr: &mut BooleanExpression,
    ) -> Result<LogicalOperator> {
        match expr {
            BooleanExpression::And(a, b) | BooleanExpression::Or(a, b) => {
                input = self.rewrite_exists(input, a)?;
                self.rewrite_exists(input, b)
            }
            BooleanExpression::Not(inner) => self.rewrite_exists(input, inner),
            BooleanExpression::Comparison { left, right, .. } => {
                input = self.rewrite_exists_in_value(input, left)?;
                self.rewrite_exists_in_value(input, right)
            }
            BooleanExpression::PatternExists {
                patterns,
                where_clause,
            } => {
                self.exists_marks += 1;
                let mark = format!("__exists_{}", self.exists_marks);
                let walk = self.exists_walk(patterns, where_clause.as_deref());
                let original = walk.is_some().then(|| input.clone());
                let mut inner = MatchClause {
                    patterns: patterns.clone(),
                    optional: true,
                    where_clause: where_clause.as_ref().map(|w| WhereClause {
                        expression: (**w).clone(),
                    }),
                };
                bind_match_filter(&mut inner.patterns, &mut inner.where_clause);
                // The pattern's own new variables and relationship bindings are local to the subquery.
                let before = self.variables.clone();
                let before_rels = self.relationship_types.clone();
                let seed = self.seed_source.clone();
                let planned = self.plan_optional_match(Some(input), &inner, seed, None);
                self.variables = before;
                self.relationship_types = before_rels;
                let LogicalOperator::OptionalMatch {
                    input,
                    optional,
                    keys,
                } = planned?
                else {
                    return Err(GraphError::internal(
                        "plan_optional_match returns an OptionalMatch",
                    ));
                };
                let shared: Vec<String> = keys
                    .iter()
                    .map(|k| k.split("__").next().unwrap_or(k).to_string())
                    .collect();
                let mut projections: Vec<ProjectionItem> = shared
                    .iter()
                    .map(|var| ProjectionItem {
                        expression: ValueExpression::Variable(var.clone()),
                        alias: None,
                    })
                    .collect();
                projections.push(ProjectionItem {
                    expression: ValueExpression::Literal(PropertyValue::Boolean(true)),
                    alias: Some(mark.clone()),
                });
                let marked = LogicalOperator::Distinct {
                    input: Box::new(LogicalOperator::Project {
                        input: optional,
                        projections,
                    }),
                };
                *expr = BooleanExpression::IsNotNull(ValueExpression::Variable(mark.clone()));
                let fallback = LogicalOperator::OptionalMatch {
                    input,
                    optional: Box::new(marked),
                    keys,
                };
                Ok(match (walk, original) {
                    (Some((start, hops, end)), Some(original)) => LogicalOperator::PathExists {
                        input: Box::new(original),
                        start,
                        hops,
                        end,
                        mark,
                        fallback: Box::new(fallback),
                    },
                    _ => fallback,
                })
            }
            BooleanExpression::In { expression, list } => {
                input = self.rewrite_exists_in_value(input, expression)?;
                for item in list.iter_mut() {
                    input = self.rewrite_exists_in_value(input, item)?;
                }
                Ok(input)
            }
            BooleanExpression::Member { expression, list } => {
                input = self.rewrite_exists_in_value(input, expression)?;
                self.rewrite_exists_in_value(input, list)
            }
            BooleanExpression::Like { expression, .. }
            | BooleanExpression::ILike { expression, .. }
            | BooleanExpression::Contains { expression, .. }
            | BooleanExpression::StartsWith { expression, .. }
            | BooleanExpression::EndsWith { expression, .. }
            | BooleanExpression::IsNull(expression)
            | BooleanExpression::IsNotNull(expression) => {
                self.rewrite_exists_in_value(input, expression)
            }
            BooleanExpression::Exists(_) => Ok(input),
        }
    }

    /// `(start, hops, end)` when a pattern predicate is one path from a bound node through
    /// anonymous nodes, over anonymous relationships of one type (and pair) each, ending at an
    /// anonymous or bound node, with endpoint labels that chain. Hops have distinct types,
    /// so no two can bind the same relationship.
    #[allow(clippy::type_complexity)]
    fn exists_walk(
        &self,
        patterns: &[GraphPattern],
        where_clause: Option<&BooleanExpression>,
    ) -> Option<(
        String,
        Vec<(String, RelationshipDirection, String)>,
        Option<String>,
    )> {
        let ([GraphPattern::Path(path)], None) = (patterns, where_clause) else {
            return None;
        };
        let bound_label = |variable: &str| {
            self.variables
                .get(variable)
                .filter(|label| !self.combined_labels.contains_key(*label))
        };
        let fits = |node: &NodePattern, label: &str| {
            node.properties.is_empty()
                && node.labels.len() <= 1
                && node.labels.iter().all(|l| l.eq_ignore_case(label))
        };
        let start = path.start_node.variable.clone()?;
        let mut label = bound_label(&start)?.clone();
        if path.variable.is_some() || !fits(&path.start_node, &label) {
            return None;
        }
        let mut hops: Vec<(String, RelationshipDirection, String)> = Vec::new();
        let mut end = None;
        for (i, segment) in path.segments.iter().enumerate() {
            let rel = &segment.relationship;
            // Of a type's pairs, only those that can join the two nodes; a type written in
            // the query is kept.
            let end_node = &segment.end_node;
            let usable = |kind: &str| {
                if !self.config.is_relationship_branch(kind) {
                    return true;
                }
                let Some((source, target)) = self
                    .config
                    .get_relationship_mapping(kind)
                    .and_then(|m| m.source_label.as_deref().zip(m.target_label.as_deref()))
                else {
                    return true;
                };
                let joins = |from: &str, to: &str| {
                    let bound_end = end_node.variable.as_deref().and_then(bound_label);
                    from.eq_ignore_case(&label)
                        && end_node.labels.iter().all(|l| l.eq_ignore_case(to))
                        && bound_end.is_none_or(|l| l.eq_ignore_case(to))
                };
                match rel.direction {
                    RelationshipDirection::Outgoing => joins(source, target),
                    RelationshipDirection::Incoming => joins(target, source),
                    RelationshipDirection::Undirected => {
                        joins(source, target) || joins(target, source)
                    }
                }
            };
            let mut kinds = rel.types.iter().filter(|kind| usable(kind));
            let (Some(rel_type), None) = (kinds.next(), kinds.next()) else {
                return None;
            };
            if rel.variable.is_some()
                || !rel.properties.is_empty()
                || rel.length.is_some()
                || hops
                    .iter()
                    .any(|(t, _, _)| t.eq_ignore_ascii_case(rel_type))
            {
                return None;
            }
            let mapping = self.config.get_relationship_mapping(rel_type)?;
            let (source, target) = (
                mapping.source_label.as_deref()?,
                mapping.target_label.as_deref()?,
            );
            let (from, to) = match rel.direction {
                RelationshipDirection::Outgoing => (source, target),
                RelationshipDirection::Incoming => (target, source),
                RelationshipDirection::Undirected if source.eq_ignore_case(target) => {
                    (source, target)
                }
                RelationshipDirection::Undirected => return None,
            };
            if !from.eq_ignore_case(&label) || !fits(&segment.end_node, to) {
                return None;
            }
            label = to.to_string();
            hops.push((rel_type.clone(), rel.direction.clone(), to.to_string()));
            if let Some(variable) = &segment.end_node.variable {
                // Only the last node may be bound, and an unbound one would be new.
                let last = i + 1 == path.segments.len();
                if !last || !bound_label(variable)?.eq_ignore_case(to) {
                    return None;
                }
                end = Some(variable.clone());
            }
        }
        (!hops.is_empty()).then_some((start, hops, end))
    }

    /// [`Self::rewrite_exists`] for the conditions of a CASE inside a value.
    fn rewrite_exists_in_value(
        &mut self,
        mut input: LogicalOperator,
        expr: &mut ValueExpression,
    ) -> Result<LogicalOperator> {
        match expr {
            ValueExpression::ScalarFunction { name, args }
                if name.eq_ignore_ascii_case("labels")
                    && matches!(args.as_slice(), [ValueExpression::Variable(var)] if self.variables.get(var).is_some_and(|label| self.combined_labels.contains_key(label))) =>
            {
                Err(GraphError::UnsupportedFeature {
                    feature: "labels() on a mixed-label binding is not supported".to_string(),
                    location: Location::new(file!(), line!(), column!()),
                })
            }
            ValueExpression::Case { whens, otherwise } => {
                for (condition, then) in whens.iter_mut() {
                    input = self.rewrite_exists(input, condition)?;
                    input = self.rewrite_exists_in_value(input, then)?;
                }
                match otherwise {
                    Some(e) => self.rewrite_exists_in_value(input, e),
                    None => Ok(input),
                }
            }
            // The unmapped comprehension retains every passing element, including
            // nulls and duplicates. Its size needs a filtered count, not ARRAY_AGG.
            // Keep mapped comprehensions unchanged so their evaluation/errors remain.
            ValueExpression::ScalarFunction { name, args }
                if name.eq_ignore_ascii_case("size")
                    && matches!(
                        args.as_slice(),
                        [ValueExpression::ListComprehension { map: None, .. }]
                    ) =>
            {
                let mut lowered = self.rewrite_exists_in_value(input, &mut args[0])?;
                let LogicalOperator::ListComprehension { count_only, .. } = &mut lowered else {
                    return Err(GraphError::internal(
                        "a list comprehension lowers to its own operator",
                    ));
                };
                *count_only = true;
                *expr = args.remove(0);
                Ok(lowered)
            }
            ValueExpression::ScalarFunction { args, .. }
            | ValueExpression::AggregateFunction { args, .. } => {
                for arg in args.iter_mut() {
                    input = self.rewrite_exists_in_value(input, arg)?;
                }
                Ok(input)
            }
            ValueExpression::Arithmetic { left, right, .. } => {
                input = self.rewrite_exists_in_value(input, left)?;
                self.rewrite_exists_in_value(input, right)
            }
            ValueExpression::Reduce {
                initial,
                list,
                expression,
                ..
            } => {
                input = self.rewrite_exists_in_value(input, initial)?;
                input = self.rewrite_exists_in_value(input, list)?;
                self.rewrite_exists_in_value(input, expression)
            }
            ValueExpression::ListPredicate {
                kind,
                variable,
                list,
                predicate,
            } if crate::ast::needs_relational_evaluation(predicate) => {
                input = self.rewrite_exists_in_value(input, list)?;
                let original_list = (**list).clone();
                let mut map = (**predicate).clone();
                // The relational comprehension supplies this iterator as a column. Restore
                // inner lambda bindings after replacing references to the outer iterator.
                crate::ast::transform_value(&mut map, &mut |value| match value {
                    ValueExpression::LocalVariable(name) if name == variable => {
                        *value = ValueExpression::Variable(name.clone());
                    }
                    ValueExpression::Field { base, field } if matches!(base.as_ref(), ValueExpression::Variable(name) if name == variable) =>
                    {
                        *value = ValueExpression::Property(PropertyRef::new(
                            variable.clone(),
                            field.clone(),
                        ));
                    }
                    ValueExpression::Reduce {
                        accumulator,
                        variable,
                        expression,
                        ..
                    } => {
                        crate::ast::mark_locals(expression, &[accumulator, variable]);
                    }
                    ValueExpression::ListPredicate {
                        variable,
                        predicate,
                        ..
                    } => {
                        crate::ast::mark_locals(predicate, &[variable]);
                    }
                    _ => {}
                });
                let mut comprehension = ValueExpression::ListComprehension {
                    variable: variable.clone(),
                    list: list.clone(),
                    filter: None,
                    map: Some(Box::new(map)),
                };
                input = self.rewrite_exists_in_value(input, &mut comprehension)?;
                *expr = ValueExpression::Case {
                    whens: vec![(
                        BooleanExpression::IsNull(original_list),
                        ValueExpression::Literal(PropertyValue::Null),
                    )],
                    otherwise: Some(Box::new(ValueExpression::ScalarFunction {
                        name: format!("__predicate_{kind}"),
                        args: vec![comprehension],
                    })),
                };
                Ok(input)
            }
            ValueExpression::ListPredicate {
                list, predicate, ..
            } => {
                input = self.rewrite_exists_in_value(input, list)?;
                self.rewrite_exists_in_value(input, predicate)
            }
            ValueExpression::Boolean(b) => self.rewrite_exists(input, b),
            ValueExpression::Map(entries) => {
                for (_, v) in entries.iter_mut() {
                    input = self.rewrite_exists_in_value(input, v)?;
                }
                Ok(input)
            }
            ValueExpression::Field { base, .. } => self.rewrite_exists_in_value(input, base),
            ValueExpression::PatternComprehension {
                pattern,
                filter,
                map,
            } => {
                // As an EXISTS mark, but collecting `map` per binding of the shared
                // variables instead of marking `true`.
                self.comprehensions += 1;
                let column = format!("__pattern_{}", self.comprehensions);
                let inner = MatchClause {
                    patterns: vec![GraphPattern::Path((**pattern).clone())],
                    optional: true,
                    where_clause: filter.as_ref().map(|w| WhereClause {
                        expression: (**w).clone(),
                    }),
                };
                let before = self.variables.clone();
                let before_rels = self.relationship_types.clone();
                let planned = (|| -> Result<(LogicalOperator, ValueExpression)> {
                    let seed = self.seed_source.clone();
                    let planned = self.plan_optional_match(Some(input), &inner, seed, Some(map))?;
                    let mut value = (**map).clone();
                    let LogicalOperator::OptionalMatch {
                        input,
                        optional,
                        keys,
                    } = planned
                    else {
                        return Err(GraphError::internal(
                            "plan_optional_match returns an OptionalMatch",
                        ));
                    };
                    let saved = self.seed_source.replace((*optional).clone());
                    let optional = self.rewrite_exists_in_value(*optional, &mut value);
                    self.seed_source = saved;
                    let optional = optional?;
                    self.resolve_value(&mut value);
                    let mut projections: Vec<ProjectionItem> = keys
                        .iter()
                        .map(|k| ProjectionItem {
                            expression: ValueExpression::Variable(
                                k.split("__").next().unwrap_or(k).to_string(),
                            ),
                            alias: None,
                        })
                        .collect();
                    projections.push(ProjectionItem {
                        expression: ValueExpression::AggregateFunction {
                            name: "collect".to_string(),
                            args: vec![value],
                            distinct: false,
                        },
                        alias: Some(column.clone()),
                    });
                    let collected = LogicalOperator::Project {
                        input: Box::new(optional),
                        projections,
                    };
                    let joined = LogicalOperator::OptionalMatch {
                        input,
                        optional: Box::new(collected),
                        keys,
                    };
                    // No match: the left join gives null, which is an empty list.
                    let result = ValueExpression::ScalarFunction {
                        name: "coalesce".to_string(),
                        args: vec![
                            ValueExpression::Variable(column.clone()),
                            ValueExpression::ScalarFunction {
                                name: "__list".to_string(),
                                args: vec![],
                            },
                        ],
                    };
                    Ok((joined, result))
                })();
                self.variables = before;
                self.relationship_types = before_rels;
                let (joined, result) = planned?;
                *expr = result;
                Ok(joined)
            }
            ValueExpression::ListComprehension {
                variable,
                list,
                filter,
                map,
            } => {
                input = self.rewrite_exists_in_value(input, list)?;
                self.resolve_value(list);
                if self.rich_paths {
                    if let ValueExpression::ScalarFunction { name, .. } = list.as_mut() {
                        if name.eq_ignore_ascii_case("nodes") {
                            *name = "__path_node_records".into();
                        }
                    }
                }
                let label = match list.as_ref() {
                    ValueExpression::Variable(l) => self.node_lists.get(l).cloned(),
                    ValueExpression::ScalarFunction { name, args }
                        if name.eq_ignore_ascii_case("nodes") =>
                    {
                        match args.as_slice() {
                            [ValueExpression::Variable(p)] => self.path_labels.get(p).cloned(),
                            _ => None,
                        }
                    }
                    _ => None,
                };
                self.comprehensions += 1;
                let output = format!("__list_{}", self.comprehensions);
                // The variable is local: an element of the list, a node when it has a label.
                let before = self.variables.clone();
                let before_rels = self.relationship_types.clone();
                let saved_seed = self.seed_source.clone();
                let kind = label.clone().unwrap_or_else(|| "Unwound".to_string());
                self.variables.insert(variable.clone(), kind);
                let lowered = (|| -> Result<LogicalOperator> {
                    let mut element = LogicalOperator::ComprehensionElement;
                    self.seed_source = Some(LogicalOperator::ComprehensionElement);
                    let mut keep = filter.as_deref().cloned();
                    if let Some(k) = &mut keep {
                        element = self.rewrite_exists(element, k)?;
                        self.resolve_boolean(k);
                    }
                    let mut value = map
                        .as_deref()
                        .cloned()
                        .unwrap_or_else(|| ValueExpression::Variable(variable.clone()));
                    element = self.rewrite_exists_in_value(element, &mut value)?;
                    self.resolve_value(&mut value);
                    Ok(LogicalOperator::ListComprehension {
                        input: Box::new(input),
                        list: (**list).clone(),
                        variable: variable.clone(),
                        label,
                        element: Box::new(element),
                        keep,
                        map: value,
                        output: output.clone(),
                        count_only: false,
                    })
                })();
                self.variables = before;
                self.relationship_types = before_rels;
                self.seed_source = saved_seed;
                *expr = ValueExpression::Variable(output);
                lowered
            }
            _ => Ok(input),
        }
    }

    /// A `shortestPath` pattern: end nodes not bound yet are scanned (and cross-joined with
    /// the rows so far), then the search runs per row between the two bound ids.
    fn plan_shortest_path(
        &mut self,
        base: Option<LogicalOperator>,
        path: &PathPattern,
    ) -> Result<LogicalOperator> {
        let spec = path
            .shortest
            .as_ref()
            .ok_or_else(|| GraphError::internal("a shortest-path pattern"))?;
        let unsupported = |what: &str| GraphError::UnsupportedFeature {
            feature: format!("shortestPath {what}"),
            location: Location::new(file!(), line!(), column!()),
        };
        let [segment] = path.segments.as_slice() else {
            return Err(unsupported("over more than one relationship pattern"));
        };
        let rel = &segment.relationship;
        let [rel_type] = rel.types.as_slice() else {
            return Err(unsupported("needs exactly one relationship type"));
        };
        if rel.variable.is_some() || !rel.properties.is_empty() {
            return Err(unsupported("with a relationship variable or properties"));
        }
        // The search stops at the shortest depth, so a longer minimum would drop real paths.
        if rel
            .length
            .as_ref()
            .and_then(|l| l.min)
            .is_some_and(|min| min > 1)
        {
            return Err(unsupported("with a minimum length above 1"));
        }
        let mut plan = base;
        let mut ends = Vec::with_capacity(2);
        for node in [&path.start_node, &segment.end_node] {
            let Some(var) = &node.variable else {
                return Err(unsupported("with an unnamed end node"));
            };
            if !self.variables.contains_key(var) {
                let scan = self.plan_node_scan(node, var.clone())?;
                plan = Some(match plan {
                    None => scan,
                    Some(p) => LogicalOperator::Join {
                        left: Box::new(p),
                        right: Box::new(scan),
                        join_type: JoinType::Cross,
                    },
                });
            }
            ends.push(var.clone());
        }
        let path_variable = spec
            .variable
            .clone()
            .unwrap_or_else(|| format!("_path_{}", self.variables.len()));
        // Not a node: the marker keeps it in WITH scope and matches no node mapping.
        self.variables
            .insert(path_variable.clone(), "Path".to_string());
        if let Some(label) = self.variables.get(&ends[0]).cloned() {
            self.path_labels.insert(path_variable.clone(), label);
        }
        let length = rel.length.as_ref();
        if self.rich_paths {
            return Ok(LogicalOperator::PathMatch {
                input: Box::new(plan.ok_or_else(|| GraphError::internal("both ends planned"))?),
                path: path.clone(),
                node_values: self.wildcard_relationships,
                relationship_condition: spec.relationship_condition.as_deref().cloned(),
                step_order: None,
                reversed: false,
            });
        }
        // The search compares ids alone, so it must not leave a node of a label the type
        // does not connect: only the zero-hop path can match there.
        let max_hops = length.and_then(|l| l.max).unwrap_or(u32::MAX);
        let max_hops = if length.is_some_and(|l| l.min == Some(0))
            && max_hops > 0
            && crate::pattern_alternatives::possible_labels(
                &path.start_node,
                self.config,
                &self.variables,
            )
            .zip(crate::pattern_alternatives::possible_labels(
                &segment.end_node,
                self.config,
                &self.variables,
            ))
            .is_some_and(|(starts, finishes)| {
                !crate::pattern_alternatives::can_connect(
                    self.config,
                    &rel.types,
                    &rel.direction,
                    [1, max_hops],
                    &starts,
                    &finishes,
                )
            }) {
            0
        } else {
            max_hops
        };
        Ok(LogicalOperator::ShortestPath {
            input: Box::new(plan.ok_or_else(|| GraphError::internal("both ends planned"))?),
            source_variable: ends[0].clone(),
            target_variable: ends[1].clone(),
            relationship_type: rel_type.clone(),
            direction: rel.direction.clone(),
            min_hops: length.and_then(|l| l.min).unwrap_or(1),
            max_hops,
            all: spec.all,
            path_variable,
            relationship_condition: spec.relationship_condition.as_deref().cloned(),
        })
    }

    /// Plan the optional pattern from its distinct outer bindings, apply its WHERE, then
    /// left-join the matches back to the input. Nodes correlate by id. A reused edge
    /// carries its bound columns so the hop can read its endpoints without scanning it again.
    // shortcut: `base` is planned and run twice (left side and seed), since DataFusion
    // plans are trees; fine for the small inputs OPTIONAL MATCH usually sees.
    fn plan_optional_match(
        &mut self,
        base: Option<LogicalOperator>,
        clause: &MatchClause,
        seed_source: Option<LogicalOperator>,
        mapped_value: Option<&ValueExpression>,
    ) -> Result<LogicalOperator> {
        let unsupported = |what: &str| GraphError::UnsupportedFeature {
            feature: format!("OPTIONAL MATCH {what}"),
            location: Location::new(file!(), line!(), column!()),
        };
        let first_clause = base.is_none();
        let base = base.unwrap_or(LogicalOperator::SingleRow);
        let mut shared = Vec::new();
        for pattern in &clause.patterns {
            let nodes: Vec<&NodePattern> = match pattern {
                GraphPattern::Node(n) => vec![n],
                GraphPattern::Path(p) => std::iter::once(&p.start_node)
                    .chain(p.segments.iter().map(|s| &s.end_node))
                    .collect(),
            };
            for var in nodes.into_iter().filter_map(|n| n.variable.as_ref()) {
                if self.variables.contains_key(var) && !shared.contains(var) {
                    shared.push(var.clone());
                }
            }
        }
        let mut keys = Vec::with_capacity(shared.len());
        for var in &shared {
            let label = self.variables[var].clone();
            if self.config.get_node_mapping(&label).is_none() {
                // When `base` is a UNION of alternation branches (e.g., `:Post:Comment`),
                // distribute OPTIONAL MATCH into each branch where `var` has a concrete label.
                if self.combined_labels.contains_key(&label) {
                    if let LogicalOperator::Union { inputs } = base {
                        if let Some(distributed) =
                            self.plan_on_union_branches(inputs, &shared, |planner, branch| {
                                planner.plan_optional_match(
                                    Some(branch),
                                    clause,
                                    None,
                                    mapped_value,
                                )
                            })?
                        {
                            return Ok(distributed);
                        }
                    }
                }
                return Err(unsupported(&format!(
                    "from '{var}', whose label '{label}' is ambiguous"
                )));
            }
            let mapping = self.config.get_node_mapping(&label).expect("checked above");
            keys.push(qualify_column(var, &mapping.id_field));
        }
        let mut carried = shared.clone();
        let mut edge_fields = BTreeMap::new();
        let mut patterns = clause.patterns.clone();
        let mut has_bound_edge = false;
        for pattern in &mut patterns {
            let GraphPattern::Path(path) = pattern else {
                continue;
            };
            for segment in &mut path.segments {
                let rel = &mut segment.relationship;
                let Some(var) = &rel.variable else { continue };
                let kinds =
                    crate::datafusion_planner::analysis::bound_relationship_types(&base, var);
                if !kinds.is_empty() {
                    // Different branches can bind different types to a wildcard.
                    if rel.types.is_empty() {
                        rel.types.clone_from(&kinds);
                    }
                    if carried.iter().chain(&keys).any(|v| v.eq_ignore_case(var)) {
                        continue;
                    }
                    keys.push(var.to_lowercase());
                    has_bound_edge = true;
                    // The path inventory emits its own relationship record. Correlate
                    // it after the walk, so a shared document is visited once per seed.
                    if self.rich_paths || self.wildcard_relationships {
                        continue;
                    }
                    carried.push(var.clone());
                    if let Some(fields) =
                        self.optional_edge_fields(var, &kinds, clause, mapped_value)
                    {
                        edge_fields.insert(qualify_column(var, ""), fields);
                    }
                }
            }
        }
        // The seed also carries the earlier scalars its WHERE reads (`friend IN friends`).
        if !first_clause {
            if let Some(w) = &clause.where_clause {
                let mut names = std::collections::HashSet::new();
                crate::pattern_order::boolean_variables(&w.expression, &mut names);
                // A pattern predicate can read earlier variables too (`(post)-->()<--(person)`).
                let mut in_patterns = std::collections::HashSet::new();
                crate::pattern_order::exists_variables(&w.expression, &mut in_patterns);
                names.extend(
                    in_patterns
                        .into_iter()
                        .filter(|n| self.variables.contains_key(*n)),
                );
                let local = crate::pattern_order::pattern_variables(&clause.patterns);
                let mut scalars: Vec<String> = names
                    .into_iter()
                    .filter(|n| !local.contains(*n) && !shared.iter().any(|v| v == *n))
                    .map(str::to_string)
                    .collect();
                scalars.sort();
                for variable in &scalars {
                    // Binding variables distinguish iterator contexts. Untracked aggregate
                    // captures can be re-evaluated in a different order by the seed plan.
                    if !self.variables.contains_key(variable) && !shared.is_empty() {
                        continue;
                    }
                    keys.push(
                        self.variables
                            .get(variable)
                            .and_then(|label| self.config.get_node_mapping(label))
                            .map(|mapping| qualify_column(variable, &mapping.id_field))
                            .unwrap_or_else(|| variable.to_lowercase()),
                    );
                }
                carried.extend(scalars);
            }
        }
        if !first_clause && carried.is_empty() && keys.is_empty() {
            return Err(unsupported("without a variable bound by an earlier clause"));
        }
        let mut projections: Vec<_> = carried
            .iter()
            .map(|var| ProjectionItem {
                expression: ValueExpression::Variable(var.clone()),
                alias: None,
            })
            .collect();
        if has_bound_edge && self.wildcard_relationships {
            // A wildcard inventory can carry a node as a single Arrow record.
            // Its walk also needs the configured id as a flat boundary column.
            for (var, key) in shared.iter().zip(&keys) {
                let property = &self
                    .config
                    .get_node_mapping(&self.variables[var])
                    .expect("shared node mapping checked above")
                    .id_field;
                projections.push(ProjectionItem {
                    expression: ValueExpression::Property(PropertyRef {
                        variable: var.clone(),
                        property: property.clone(),
                    }),
                    alias: Some(key.clone()),
                });
            }
        }
        let seed = if carried.is_empty() {
            // shortcut: a path-record reuse with no shared node walks every edge
            // of the candidate type before the occurrence join.
            LogicalOperator::SingleRow
        } else {
            let projected = Box::new(LogicalOperator::Project {
                input: Box::new(seed_source.unwrap_or_else(|| base.clone())),
                projections,
            });
            if !has_bound_edge {
                LogicalOperator::Distinct { input: projected }
            } else {
                LogicalOperator::OptionalEdgeSeed {
                    input: projected,
                    fields: edge_fields,
                }
            }
        };
        let inner = MatchClause {
            patterns,
            optional: false,
            where_clause: None,
        };
        let optional_base = if first_clause { None } else { Some(seed) };
        let mut optional = self.plan_match_clause_with_base(optional_base, &inner, None, false)?;
        if let Some(w) = &clause.where_clause {
            optional = self.filter(optional, &w.expression)?;
        }
        Ok(LogicalOperator::OptionalMatch {
            input: Box::new(base),
            optional: Box::new(optional),
            keys,
        })
    }

    /// The fixed edge columns that determine this optional match. For more complex
    /// expressions keep the whole binding, as for WITH. Unread quotes or vectors
    /// should not become grouping and join keys for an endpoint lookup.
    fn optional_edge_fields(
        &self,
        var: &str,
        kinds: &[String],
        clause: &MatchClause,
        mapped: Option<&ValueExpression>,
    ) -> Option<BTreeSet<String>> {
        let mut fields = BTreeSet::new();
        for kind in kinds {
            let mapping = self.config.get_relationship_mapping(kind)?;
            fields.insert(mapping.source_id_field.to_lowercase());
            fields.insert(mapping.target_id_field.to_lowercase());
            fields.extend(mapping.type_field.iter().map(|s| s.to_lowercase()));
        }
        for pattern in &clause.patterns {
            if let GraphPattern::Path(path) = pattern {
                if path.variable.is_some() || path.shortest.is_some() {
                    return None;
                }
                for segment in &path.segments {
                    let rel = &segment.relationship;
                    if rel.length.is_some() {
                        return None;
                    }
                    if rel.variable.as_ref().is_some_and(|v| v.eq_ignore_case(var)) {
                        fields.extend(rel.properties.keys().map(|s| s.to_lowercase()));
                    }
                }
            }
        }
        let mut read = |value: &ValueExpression| match value {
            ValueExpression::Property(p) | ValueExpression::Literal(PropertyValue::Property(p)) => {
                if p.variable.eq_ignore_case(var) {
                    fields.insert(p.property.to_lowercase());
                }
                true
            }
            ValueExpression::Literal(PropertyValue::Variable(_)) => false,
            ValueExpression::Literal(_) | ValueExpression::Parameter(_) => true,
            _ => false,
        };
        fn read_predicate(
            predicate: &BooleanExpression,
            read: &mut impl FnMut(&ValueExpression) -> bool,
        ) -> bool {
            use BooleanExpression::*;
            match predicate {
                Comparison { left, right, .. } => read(left) && read(right),
                And(a, b) | Or(a, b) => read_predicate(a, read) && read_predicate(b, read),
                Not(inner) => read_predicate(inner, read),
                IsNull(value) | IsNotNull(value) => read(value),
                _ => false,
            }
        }
        if clause
            .where_clause
            .as_ref()
            .is_some_and(|w| !read_predicate(&w.expression, &mut read))
        {
            return None;
        }
        if mapped.is_some_and(|value| !read(value)) {
            return None;
        }
        Some(fields)
    }

    /// Plan each single-type, single-label branch like an ordinary MATCH and UNION ALL them.
    // shortcut: a `base` from earlier clauses is planned (and run) once per branch; fine for
    // the few branches alternation produces, revisit if bases get expensive.
    fn plan_match_branches(
        &mut self,
        base: Option<LogicalOperator>,
        branches: Vec<Vec<GraphPattern>>,
        filter: Option<&BooleanExpression>,
    ) -> Result<LogicalOperator> {
        let before = self.variables.clone();
        let mut written: HashMap<&str, &[String]> = HashMap::new();
        let mut mixed = self.mixed_labels.clone();
        for node in branches.iter().flatten().flat_map(|p| match p {
            GraphPattern::Node(node) => vec![node],
            GraphPattern::Path(path) => std::iter::once(&path.start_node)
                .chain(path.segments.iter().map(|s| &s.end_node))
                .collect(),
        }) {
            if let Some(v) = node.variable.as_deref() {
                if *written.entry(v).or_insert(&node.labels) != node.labels.as_slice() {
                    mixed.insert(v.to_string());
                }
            }
        }
        let outer = std::mem::replace(&mut self.mixed_labels, mixed);
        let mut inputs = Vec::new();
        let mut labels: HashMap<String, Vec<String>> = HashMap::new();
        let result: Result<()> = (|| {
            for patterns in branches {
                self.variables = before.clone();
                let clause = MatchClause {
                    patterns,
                    optional: false,
                    where_clause: None,
                };
                inputs.push(self.plan_match_clause_with_base(
                    base.clone(),
                    &clause,
                    filter,
                    false,
                )?);
                for (var, label) in &self.variables {
                    let seen = labels.entry(var.clone()).or_default();
                    if !seen.contains(label) {
                        seen.push(label.clone());
                    }
                }
            }
            Ok(())
        })();
        self.mixed_labels = outer;
        result?;
        fn empty_branch(input: &LogicalOperator) -> bool {
            match input {
                LogicalOperator::Empty { .. } => true,
                LogicalOperator::Union { inputs } => inputs.iter().all(empty_branch),
                _ => false,
            }
        }
        let schema_only = self.unmatchable || inputs.iter().all(empty_branch);
        // A combined name matches no node mapping, so later traversals cannot guess a table.
        self.variables = labels
            .into_iter()
            .map(|(var, labels)| (var, self.combined_label(labels, schema_only)))
            .collect();
        Ok(match <[_; 1]>::try_from(inputs) {
            Ok([only]) => only,
            Err(inputs) => LogicalOperator::Union { inputs },
        })
    }

    /// The one label, or a name for several that is neither a node label nor the name of
    /// other labels. Schema-only and live bindings never share a name.
    fn combined_label(&mut self, mut labels: Vec<String>, schema_only: bool) -> String {
        if labels.len() == 1 {
            return labels.remove(0);
        }
        let mut name = labels.join("|");
        let entry = (labels, schema_only);
        while self.config.get_node_mapping(&name).is_some()
            || self
                .combined_labels
                .get(&name)
                .is_some_and(|other| *other != entry)
        {
            name.push('|');
        }
        self.combined_labels.insert(name.clone(), entry);
        name
    }

    /// The labels of a combined name, or the label itself.
    fn member_labels<'l>(&'l self, label: &'l String) -> &'l [String] {
        self.combined_labels
            .get(label)
            .map_or(std::slice::from_ref(label), |(members, _)| {
                members.as_slice()
            })
    }

    fn node_variable(&self, node: &NodePattern, patterns: &[GraphPattern]) -> String {
        node.variable.clone().unwrap_or_else(|| {
            // A later endpoint can already own this column name in any case.
            let names = crate::pattern_order::pattern_variables(patterns);
            let mut n = self.variables.len();
            loop {
                let name = format!("_node_{n}");
                if !names.iter().any(|v| v.eq_ignore_ascii_case(&name))
                    && !self.variables.keys().any(|v| v.eq_ignore_ascii_case(&name))
                {
                    return name;
                }
                n += 1;
            }
        })
    }

    fn plan_node_scan(&mut self, node: &NodePattern, variable: String) -> Result<LogicalOperator> {
        // Validate label consistency if variable already exists
        self.validate_variable_label(&variable, &node.labels)?;

        // Reuse existing label or derive from AST (default to "Node")
        let label = self
            .variables
            .get(&variable)
            .cloned()
            .or_else(|| node.labels.first().cloned())
            .unwrap_or_else(|| "Node".to_string());

        // Register variable with its label
        self.variables.insert(variable.clone(), label.clone());

        Ok(LogicalOperator::ScanByLabel {
            variable,
            label,
            properties: node.properties.clone(),
        })
    }

    /// Validate that a node's explicit label (if any) matches the already-registered
    /// label for this variable. Returns `Ok(())` if the variable is new or if labels
    /// are consistent, and an error if they conflict.
    fn validate_variable_label(&self, variable: &str, ast_labels: &[String]) -> Result<()> {
        if let Some(existing_label) = self.variables.get(variable) {
            if let Some(ast_label) = ast_labels.first() {
                if !ast_label.eq_ignore_case(existing_label) {
                    return Err(GraphError::PlanError {
                        message: format!(
                            "Variable '{}' already has label '{}', cannot redefine as '{}'",
                            variable, existing_label, ast_label
                        ),
                        location: snafu::Location::new(file!(), line!(), column!()),
                    });
                }
            }
        }
        Ok(())
    }

    /// Plan a full path pattern, respecting the starting variable if provided
    fn plan_path(
        &mut self,
        base: Option<LogicalOperator>,
        path: &PathPattern,
        patterns: &[GraphPattern],
        edge_occurrences: Option<&EdgeOccurrences>,
        pattern_idx: usize,
    ) -> Result<LogicalOperator> {
        // Establish a base plan. A path that continues earlier rows from a node they don't
        // bind starts with a scan of that node, crossed with those rows.
        let start_bound = path
            .start_node
            .variable
            .as_ref()
            .is_some_and(|v| self.variables.contains_key(v));
        let (mut plan, mut current_src) = match base {
            Some(p) if start_bound => {
                let var = path
                    .start_node
                    .variable
                    .clone()
                    .ok_or_else(|| GraphError::internal("bound start is named"))?;
                self.validate_variable_label(&var, &path.start_node.labels)?;
                let predicate = path
                    .start_node
                    .properties
                    .iter()
                    .map(|(key, value)| BooleanExpression::Comparison {
                        left: ValueExpression::Property(PropertyRef {
                            variable: var.clone(),
                            property: key.clone(),
                        }),
                        operator: ComparisonOperator::Equal,
                        right: ValueExpression::Literal(value.clone()),
                    })
                    .reduce(|a, b| BooleanExpression::And(Box::new(a), Box::new(b)));
                let input = match predicate {
                    Some(predicate) => self.filter(p, &predicate)?,
                    None => p,
                };
                (input, var)
            }
            base => {
                let var = self.node_variable(&path.start_node, patterns);
                let scan = self.plan_node_scan(&path.start_node, var.clone())?;
                let plan = match base {
                    Some(p) => LogicalOperator::Join {
                        left: Box::new(p),
                        right: Box::new(scan),
                        join_type: JoinType::Cross,
                    },
                    None => scan,
                };
                (plan, var)
            }
        };

        // For each segment, add an expand
        for (seg_idx, segment) in path.segments.iter().enumerate() {
            // Determine / register target variable
            let target_variable = self.node_variable(&segment.end_node, patterns);

            // Validate label consistency for already-registered variables
            self.validate_variable_label(&target_variable, &segment.end_node.labels)?;

            // Reuse existing label or derive from AST (default to "Node")
            let target_label = self
                .variables
                .get(&target_variable)
                .cloned()
                .or_else(|| segment.end_node.labels.first().cloned())
                .unwrap_or_else(|| "Node".to_string());

            self.variables
                .insert(target_variable.clone(), target_label.clone());

            // Optimize fixed-length var-length expansions (*1 or *1..1) as single-hop Expand.
            let next_plan = match segment.relationship.length.as_ref() {
                Some(length_range)
                    if !(length_range.min == Some(1) && length_range.max == Some(1)) =>
                {
                    LogicalOperator::VariableLengthExpand {
                        input: Box::new(plan),
                        source_variable: current_src.clone(),
                        target_variable: target_variable.clone(),
                        target_label: target_label.clone(),
                        relationship_types: segment.relationship.types.clone(),
                        direction: segment.relationship.direction.clone(),
                        relationship_variable: segment.relationship.variable.clone(),
                        min_length: length_range.min,
                        max_length: length_range.max,
                        properties: segment.relationship.properties.clone(),
                        target_properties: segment.end_node.properties.clone(),
                    }
                }
                _ => LogicalOperator::Expand {
                    input: Box::new(plan),
                    source_variable: current_src.clone(),
                    target_variable: target_variable.clone(),
                    target_label: target_label.clone(),
                    relationship_types: segment.relationship.types.clone(),
                    direction: segment.relationship.direction.clone(),
                    relationship_variable: segment.relationship.variable.clone(),
                    properties: segment.relationship.properties.clone(),
                    target_properties: segment.end_node.properties.clone(),
                    edge_occurrence: edge_occurrences
                        .and_then(|map| map.get(&(pattern_idx, seg_idx)).cloned()),
                },
            };

            plan = next_plan;
            current_src = target_variable;
        }

        Ok(plan)
    }

    fn plan_inventory_path(
        &mut self,
        base: Option<LogicalOperator>,
        path: &PathPattern,
        relationship_condition: Option<BooleanExpression>,
        step_order: Option<crate::path_match::StepOrder>,
        filter: Option<&BooleanExpression>,
        reversed: bool,
    ) -> Result<LogicalOperator> {
        let mut path = path.clone();
        let start = path
            .start_node
            .variable
            .get_or_insert_with(|| format!("_path_node_{}", self.variables.len()))
            .clone();
        let base = if self.variables.contains_key(&start) {
            self.validate_variable_label(&start, &path.start_node.labels)?;
            base.ok_or_else(|| GraphError::internal("bound variables have input rows"))?
        } else {
            let mut scan = self.plan_node_scan(&path.start_node, start.clone())?;
            // DataFusion cannot push a WHERE on the start node through PathMatch.
            if let Some(start_only) = filter
                .filter(|_| !self.mixed_labels.contains(&start))
                .and_then(|f| crate::pattern_order::conjuncts_on(f, &start))
            {
                scan = self.filter(scan, &start_only)?;
            }
            match base {
                Some(input) => LogicalOperator::Join {
                    left: Box::new(input),
                    right: Box::new(scan),
                    join_type: JoinType::Cross,
                },
                None => scan,
            }
        };
        for segment in &mut path.segments {
            let variable: &String = segment
                .end_node
                .variable
                .get_or_insert_with(|| format!("_path_node_{}", self.variables.len()));
            self.validate_variable_label(variable, &segment.end_node.labels)?;
            let label = self
                .variables
                .get(variable)
                .cloned()
                .or_else(|| segment.end_node.labels.first().cloned())
                .ok_or_else(|| GraphError::UnsupportedFeature {
                    feature: "path boundary needs a resolved node label".into(),
                    location: Location::new(file!(), line!(), column!()),
                })?;
            self.variables.insert(variable.clone(), label);
        }
        if let Some(variable) = &path.variable {
            self.variables.insert(variable.clone(), "Path".into());
        }
        Ok(LogicalOperator::PathMatch {
            input: Box::new(base),
            path,
            node_values: self.wildcard_relationships,
            relationship_condition,
            step_order,
            reversed,
        })
    }

    fn rewrite_items_exists(
        &mut self,
        mut input: LogicalOperator,
        items: &mut [ReturnItem],
    ) -> Result<LogicalOperator> {
        let saved = self.seed_source.replace(input.clone());
        let result = (|| {
            for item in items {
                input = self.rewrite_exists_in_value(input, &mut item.expression)?;
            }
            Ok(input)
        })();
        self.seed_source = saved;
        result
    }

    /// Plan RETURN clause (Project)
    fn plan_return_clause(
        &mut self,
        return_clause: &ReturnClause,
        input: LogicalOperator,
    ) -> Result<LogicalOperator> {
        let mut projections: Vec<ProjectionItem> = Vec::new();
        let mut items = return_clause.items.clone();
        let input = self.rewrite_items_exists(input, &mut items)?;

        let mut entities = ReturnedEntities::default();
        for item in &items {
            let alias = &item.alias;
            match &item.expression {
                ValueExpression::Variable(var) => {
                    match self.variables.get(var) {
                        Some(label)
                            if self.wildcard_relationships
                                && label != "Unwound"
                                && label != "Path" =>
                        {
                            projections.push(ProjectionItem {
                                expression: item.expression.clone(),
                                alias: alias.clone(),
                            });
                        }
                        // if it is a node variable, expand to all properties
                        Some(label) if label != "Unwound" && label != "Path" => {
                            // Flat columns would lose which table each row's node is from.
                            if let Some((_, false)) = self.combined_labels.get(label) {
                                return Err(GraphError::UnsupportedFeature {
                                    feature: format!(
                                        "RETURN of whole node '{var}', whose label is ambiguous; \
                                         return its properties instead"
                                    ),
                                    location: Location::new(file!(), line!(), column!()),
                                });
                            }
                            let members = self.member_labels(label);
                            let output = alias.as_ref().map_or(var.clone(), |a| a.to_lowercase());
                            // Several labels only give columns, and share those they have
                            // in common.
                            let mut seen = HashSet::new();
                            for member in members {
                                let mapping =
                                    self.config.get_node_mapping(member).ok_or_else(|| {
                                        GraphError::PlanError {
                                            message: crate::error::unknown_node_label_message(
                                                label,
                                            ),
                                            location: Location::new(file!(), line!(), column!()),
                                        }
                                    })?;
                                for prop in std::iter::once(&mapping.id_field)
                                    .chain(&mapping.property_fields)
                                {
                                    if members.len() > 1 && !seen.insert(prop.to_lowercase()) {
                                        continue;
                                    }
                                    entities.nodes.insert(
                                        format!("{output}.{prop}").to_lowercase(),
                                        crate::path_value::entity_column_metadata(
                                            "node",
                                            &output,
                                            (members.len() == 1).then_some(member.as_str()),
                                            prop,
                                            (prop == &mapping.id_field).then_some("key"),
                                        ),
                                    );
                                    projections.push(ProjectionItem {
                                        expression: ValueExpression::Property(PropertyRef {
                                            variable: var.clone(),
                                            property: prop.clone(),
                                        }),
                                        alias: alias
                                            .clone()
                                            .map(|name| format!("{}.{}", name, prop)),
                                    });
                                }
                            }
                        }
                        _ => {
                            if let Some(types) = self.relationship_types.get(&var.to_lowercase()) {
                                let endpoints = types
                                    .iter()
                                    .flat_map(|t| self.config.relationship_mappings_for_type(t))
                                    .flat_map(|mapping| {
                                        [
                                            (mapping.source_id_field.clone(), "source"),
                                            (mapping.target_id_field.clone(), "target"),
                                        ]
                                    })
                                    .collect();
                                entities.relationships.push(ReturnedRelationship {
                                    output: alias.as_ref().unwrap_or(var).to_lowercase(),
                                    label: (types.len() == 1).then(|| types[0].clone()),
                                    endpoints,
                                });
                            }
                            projections.push(ProjectionItem {
                                expression: item.expression.clone(),
                                alias: alias.clone(),
                            });
                        }
                    }
                }
                _ => {
                    let mut expression = item.expression.clone();
                    self.resolve_value(&mut expression);
                    projections.push(ProjectionItem {
                        expression,
                        alias: alias.clone(),
                    });
                }
            }
        }

        self.entity_returns.push(entities);

        // RETURN aliases shadow input entities in ORDER BY, after every item is bound.
        // Whole-node aliases expand to `alias.property`, so keep their entity binding.
        self.variables.retain(|variable, _| {
            !projections.iter().any(|projection| {
                projection
                    .alias
                    .as_ref()
                    .is_some_and(|alias| alias.eq_ignore_ascii_case(variable))
            })
        });

        let mut plan = LogicalOperator::Project {
            input: Box::new(input),
            projections,
        };

        // Add DISTINCT if needed
        if return_clause.distinct {
            plan = LogicalOperator::Distinct {
                input: Box::new(plan),
            };
        }

        Ok(plan)
    }

    /// Plan WITH clause - intermediate projection/aggregation with optional ORDER BY and LIMIT
    /// Distribute a `MATCH` or `OPTIONAL MATCH` across UNION branches when shared
    /// variables have combined labels (such as `Post|Comment`) and every branch binds
    /// them to concrete node labels.
    fn plan_on_union_branches(
        &mut self,
        inputs: Vec<LogicalOperator>,
        shared: &[String],
        mut plan_branch: impl FnMut(&mut Self, LogicalOperator) -> Result<LogicalOperator>,
    ) -> Result<Option<LogicalOperator>> {
        let mut branch_labels = Vec::with_capacity(inputs.len());
        for branch in &inputs {
            let Ok(analysis) = crate::datafusion_planner::analysis::analyze(branch) else {
                return Ok(None);
            };
            let ok = shared.iter().all(|v| {
                analysis
                    .var_to_label
                    .get(&v.to_lowercase())
                    .is_some_and(|l| self.config.get_node_mapping(l).is_some())
            });
            if !ok {
                return Ok(None);
            }
            branch_labels.push(analysis.var_to_label);
        }
        let before_vars = self.variables.clone();
        let before_rels = self.relationship_types.clone();
        let before_mixed = self.mixed_labels.clone();
        let before_lists = self.node_lists.clone();
        let before_paths = self.path_labels.clone();
        let mut out = Vec::with_capacity(inputs.len());
        let mut merged_vars: HashMap<String, Vec<String>> = HashMap::new();
        let mut merged_rels: HashMap<String, Vec<String>> = HashMap::new();
        let mut merged_lists: Option<HashMap<String, String>> = None;
        let mut merged_paths: Option<HashMap<String, String>> = None;
        let res: Result<()> = (|| {
            for (branch, local_vars) in inputs.into_iter().zip(branch_labels) {
                self.variables = before_vars
                    .iter()
                    .map(|(k, v)| {
                        let resolved = if self.combined_labels.contains_key(v) {
                            local_vars
                                .get(&k.to_lowercase())
                                .cloned()
                                .unwrap_or_else(|| v.clone())
                        } else {
                            v.clone()
                        };
                        (k.clone(), resolved)
                    })
                    .collect();
                self.relationship_types = before_rels.clone();
                self.node_lists = before_lists.clone();
                self.path_labels = before_paths.clone();
                let planned = plan_branch(self, branch)?;
                for (k, v) in &self.variables {
                    let seen = merged_vars.entry(k.clone()).or_default();
                    if !seen.contains(v) {
                        seen.push(v.clone());
                    }
                }
                for (k, vs) in &self.relationship_types {
                    let seen = merged_rels.entry(k.clone()).or_default();
                    for v in vs {
                        if !seen.contains(v) {
                            seen.push(v.clone());
                        }
                    }
                }
                merge_consistent(&mut merged_lists, &self.node_lists);
                merge_consistent(&mut merged_paths, &self.path_labels);
                out.push(planned);
            }
            Ok(())
        })();
        self.mixed_labels = before_mixed;
        if let Err(e) = res {
            self.variables = before_vars;
            self.relationship_types = before_rels;
            self.node_lists = before_lists;
            self.path_labels = before_paths;
            return Err(e);
        }
        self.variables = merged_vars
            .into_iter()
            .map(|(k, ls)| (k, self.combined_label(ls, false)))
            .collect();
        self.relationship_types = merged_rels;
        self.node_lists = merged_lists.unwrap_or(before_lists);
        self.path_labels = merged_paths.unwrap_or(before_paths);
        Ok(Some(match <[_; 1]>::try_from(out) {
            Ok([only]) => only,
            Err(inputs) => LogicalOperator::Union { inputs },
        }))
    }

    /// Distribute a grouping `WITH` across UNION branches when a grouping key variable
    /// has mutually disjoint concrete labels across branches (e.g., `Post` vs `Comment`),
    /// preserving the UNION so a subsequent `OPTIONAL MATCH` can stay per-branch.
    fn try_distribute_with_on_union(
        &mut self,
        with_clause: &WithClause,
        inputs: &[LogicalOperator],
    ) -> Result<Option<LogicalOperator>> {
        if with_clause.distinct || with_clause.order_by.is_some() || with_clause.limit.is_some() {
            return Ok(None);
        }
        let has_agg = with_clause.items.iter().any(|item| {
            crate::datafusion_planner::expression::contains_aggregate(&item.expression)
        });
        if !has_agg {
            return Ok(None);
        }
        // Check if any grouping variable has a combined label with distinct concrete labels per branch.
        let group_vars: Vec<&str> = with_clause
            .items
            .iter()
            .filter_map(|item| match &item.expression {
                ValueExpression::Variable(v) => Some(v.as_str()),
                _ => None,
            })
            .collect();
        let combined_keys: Vec<&str> = group_vars
            .into_iter()
            .filter(|v| {
                self.variables
                    .iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case(v))
                    .is_some_and(|(_, l)| self.combined_labels.contains_key(l))
            })
            .collect();
        if combined_keys.is_empty() {
            return Ok(None);
        }
        // Renaming a combined-label variable (`WITH x AS y`) must stay above the union so
        // the alias keeps its mixed-label identity (distinguishing equal ids across tables).
        if with_clause.items.iter().any(|item| {
            item.alias.is_some()
                && matches!(
                    &item.expression,
                    ValueExpression::Variable(v)
                        if combined_keys.iter().any(|k| k.eq_ignore_ascii_case(v))
                )
        }) {
            return Ok(None);
        }
        let mut branch_analyses = Vec::with_capacity(inputs.len());
        for branch in inputs {
            let Ok(analysis) = crate::datafusion_planner::analysis::analyze(branch) else {
                return Ok(None);
            };
            branch_analyses.push(analysis.var_to_label);
        }
        let disjoint = combined_keys.iter().any(|k| {
            let key = k.to_lowercase();
            // A nullable grouping key (e.g. from an unmatched OPTIONAL MATCH) would emit a
            // separate NULL group per branch instead of combining them above the UNION.
            if inputs.iter().any(|branch| is_nullable_in(branch, &key)) {
                return false;
            }
            let mut seen = HashSet::new();
            branch_analyses.iter().all(|m| {
                m.get(&key).is_some_and(|l| {
                    self.config.get_node_mapping(l).is_some() && seen.insert(l.to_lowercase())
                })
            })
        });
        if !disjoint {
            return Ok(None);
        }
        let before_vars = self.variables.clone();
        let before_rels = self.relationship_types.clone();
        let before_lists = self.node_lists.clone();
        let before_paths = self.path_labels.clone();
        let before_mixed = self.mixed_labels.clone();
        let mut out = Vec::with_capacity(inputs.len());
        let mut merged_vars: HashMap<String, Vec<String>> = HashMap::new();
        let mut merged_rels: HashMap<String, Vec<String>> = HashMap::new();
        let mut merged_lists: Option<HashMap<String, String>> = None;
        let mut merged_paths: Option<HashMap<String, String>> = None;
        let res: Result<()> = (|| {
            for (branch, local_vars) in inputs.iter().zip(branch_analyses) {
                self.variables = before_vars
                    .iter()
                    .map(|(k, v)| {
                        let resolved = if self.combined_labels.contains_key(v) {
                            local_vars
                                .get(&k.to_lowercase())
                                .cloned()
                                .unwrap_or_else(|| v.clone())
                        } else {
                            v.clone()
                        };
                        (k.clone(), resolved)
                    })
                    .collect();
                self.relationship_types = before_rels.clone();
                self.node_lists = before_lists.clone();
                self.path_labels = before_paths.clone();
                let planned = self.plan_with_clause_inner(with_clause, branch.clone())?;
                for (k, v) in &self.variables {
                    let seen = merged_vars.entry(k.clone()).or_default();
                    if !seen.contains(v) {
                        seen.push(v.clone());
                    }
                }
                for (k, vs) in &self.relationship_types {
                    let seen = merged_rels.entry(k.clone()).or_default();
                    for v in vs {
                        if !seen.contains(v) {
                            seen.push(v.clone());
                        }
                    }
                }
                merge_consistent(&mut merged_lists, &self.node_lists);
                merge_consistent(&mut merged_paths, &self.path_labels);
                out.push(planned);
            }
            Ok(())
        })();
        self.mixed_labels = before_mixed;
        if let Err(e) = res {
            self.variables = before_vars;
            self.relationship_types = before_rels;
            self.node_lists = before_lists;
            self.path_labels = before_paths;
            return Err(e);
        }
        self.variables = merged_vars
            .into_iter()
            .map(|(k, ls)| (k, self.combined_label(ls, false)))
            .collect();
        self.relationship_types = merged_rels;
        self.node_lists = merged_lists.unwrap_or(before_lists);
        self.path_labels = merged_paths.unwrap_or(before_paths);
        Ok(Some(match <[_; 1]>::try_from(out) {
            Ok([only]) => only,
            Err(inputs) => LogicalOperator::Union { inputs },
        }))
    }

    fn plan_with_clause(
        &mut self,
        with_clause: &WithClause,
        input: LogicalOperator,
    ) -> Result<LogicalOperator> {
        let input = match input {
            LogicalOperator::Union { inputs } => {
                if let Some(distributed) =
                    self.try_distribute_with_on_union(with_clause, &inputs)?
                {
                    return Ok(distributed);
                }
                LogicalOperator::Union { inputs }
            }
            other => other,
        };
        self.plan_with_clause_inner(with_clause, input)
    }

    fn plan_with_clause_inner(
        &mut self,
        with_clause: &WithClause,
        mut input: LogicalOperator,
    ) -> Result<LogicalOperator> {
        if let Some(filter) = &with_clause.where_clause {
            push_with_order(&mut input, with_clause, &filter.expression);
        }
        // WITH creates a projection (like RETURN), but its output must stay addressable by
        // later clauses: an unaliased `b.name` keeps the internal name `b__name`, and a
        // bare node variable passes all its columns through (see `build_simple_project`).
        let mut projections = Vec::with_capacity(with_clause.items.len());
        let mut items = with_clause.items.clone();
        let input = self.rewrite_items_exists(input, &mut items)?;
        let mut relationship_types = HashMap::new();
        for item in &items {
            let alias = match (&item.alias, &item.expression) {
                (Some(alias), ValueExpression::Variable(var)) => {
                    // `WITH b AS x` renames a node: x keeps b's label.
                    if let Some(label) = self.variables.get(var).cloned() {
                        self.variables.insert(alias.clone(), label);
                    }
                    if let Some(label) = self.path_labels.get(var).cloned() {
                        self.path_labels.insert(alias.clone(), label);
                    }
                    Some(alias.clone())
                }
                (Some(alias), _) => Some(alias.clone()),
                (None, ValueExpression::Property(prop)) => {
                    Some(qualify_column(&prop.variable, &prop.property))
                }
                // A carried scalar (`WITH a, bCount`) keeps its own name, lowercased like every
                // alias, so later clauses find it (RETURN's display names keep the written case).
                (None, ValueExpression::Variable(var)) => Some(var.clone()),
                (None, _) => None,
            };
            if let (Some(alias), ValueExpression::Variable(var)) = (&alias, &item.expression) {
                if let Some(types) = self.relationship_types.get(&var.to_lowercase()) {
                    relationship_types.insert(alias.to_lowercase(), types.clone());
                }
            }
            let mut expression = item.expression.clone();
            if !matches!(expression, ValueExpression::Variable(_)) {
                self.resolve_value(&mut expression);
            }
            projections.push(ProjectionItem { expression, alias });
        }
        self.relationship_types = relationship_types;
        // Which outputs are lists of node ids: `collect(node)`, or such a list carried on.
        let mut node_lists = HashMap::new();
        for item in &items {
            let label = match &item.expression {
                ValueExpression::AggregateFunction { name, args, .. }
                    if name.eq_ignore_ascii_case("collect") =>
                {
                    match args.as_slice() {
                        [ValueExpression::Variable(v)] => self
                            .variables
                            .get(v)
                            .filter(|l| self.config.get_node_mapping(l).is_some())
                            .cloned(),
                        _ => None,
                    }
                }
                ValueExpression::Variable(v) => self.node_lists.get(v).cloned(),
                _ => None,
            };
            let name = match (&item.alias, &item.expression) {
                (Some(alias), _) => Some(alias.clone()),
                (None, ValueExpression::Variable(v)) => Some(v.clone()),
                _ => None,
            };
            if let (Some(label), Some(name)) = (label, name) {
                node_lists.insert(name, label);
            }
        }
        self.node_lists = node_lists;
        // WITH ends the scope of everything it does not project: a later MATCH reusing a
        // dropped name binds a new variable instead of expecting columns that are gone.
        let kept: Vec<&str> = with_clause
            .items
            .iter()
            .filter_map(|item| match (&item.alias, &item.expression) {
                (Some(alias), ValueExpression::Variable(_)) => Some(alias.as_str()),
                (None, ValueExpression::Variable(var)) => Some(var.as_str()),
                _ => None,
            })
            .collect();
        self.variables.retain(|var, _| kept.contains(&var.as_str()));
        self.path_labels
            .retain(|var, _| kept.contains(&var.as_str()));

        let mut plan = LogicalOperator::Project {
            input: Box::new(input),
            projections,
        };
        if with_clause.distinct {
            plan = LogicalOperator::Distinct {
                input: Box::new(plan),
            };
        }

        // Apply ORDER BY within WITH if present
        if let Some(order_by) = &with_clause.order_by {
            plan = LogicalOperator::Sort {
                input: Box::new(plan),
                sort_items: self.sort_items(order_by),
            };
        }

        // Apply LIMIT within WITH if present
        if let Some(limit) = &with_clause.limit {
            plan = LogicalOperator::Limit {
                input: Box::new(plan),
                count: limit.value()?,
            };
        }

        if let Some(where_clause) = &with_clause.where_clause {
            plan = self.filter(plan, &where_clause.expression)?;
        }

        Ok(plan)
    }
}

/// Reorder a maximal run of consecutive non-optional `MATCH` clauses (without inline `WHERE`)
/// while keeping every clause separate, preserving openCypher's per-clause edge uniqueness.
///
/// Redundant bare node clauses `(x:L)` whose variable already appears in a path clause have
/// their label and inline properties folded into that variable's mentions in the run.
fn reorder_match_clauses(
    run: &[ReadingClause],
    filter: Option<&BooleanExpression>,
) -> Vec<MatchClause> {
    let unchanged = || -> Vec<MatchClause> {
        run.iter()
            .map(|c| match c {
                ReadingClause::Match(m) => m.clone(),
                _ => unreachable!("plan_reading_clauses passes runs of MATCH clauses only"),
            })
            .collect()
    };
    let mut clauses = unchanged();
    // Bail out if any clause uses shortestPath, named paths, or variable-length hops.
    let eligible = clauses.iter().all(|c| {
        c.patterns.iter().all(|p| match p {
            GraphPattern::Node(n) => n.variable.is_some() && n.labels.len() <= 1,
            GraphPattern::Path(path) => {
                path.variable.is_none()
                    && path.shortest.is_none()
                    && path
                        .segments
                        .iter()
                        .all(|s| s.relationship.length.is_none())
            }
        })
    });
    if !eligible {
        return clauses;
    }

    // Collect node variables appearing inside any path clause.
    let mut path_vars: HashSet<String> = HashSet::new();
    for c in &clauses {
        for p in &c.patterns {
            if let GraphPattern::Path(path) = p {
                for n in std::iter::once(&path.start_node)
                    .chain(path.segments.iter().map(|s| &s.end_node))
                {
                    if let Some(v) = &n.variable {
                        path_vars.insert(v.to_lowercase());
                    }
                }
            }
        }
    }

    // Fold redundant bare node clauses `(x:L {k: v})` into path mentions of `x`.
    let mut folded_labels: HashMap<String, Vec<String>> = HashMap::new();
    let mut folded_props: HashMap<String, HashMap<String, PropertyValue>> = HashMap::new();
    let mut kept_clauses = Vec::with_capacity(clauses.len());
    for mut c in clauses.drain(..) {
        let mut new_patterns = Vec::with_capacity(c.patterns.len());
        let mut conflict = false;
        for p in c.patterns.drain(..) {
            if let GraphPattern::Node(ref n) = p {
                if let Some(v) = &n.variable {
                    let key = v.to_lowercase();
                    if path_vars.contains(&key) {
                        if !n.labels.is_empty() {
                            if let Some(prev) = folded_labels.get(&key) {
                                if prev != &n.labels {
                                    conflict = true;
                                }
                            } else {
                                folded_labels.insert(key.clone(), n.labels.clone());
                            }
                        }
                        let entry = folded_props.entry(key).or_default();
                        for (k, val) in &n.properties {
                            if entry.contains_key(k) {
                                conflict = true;
                            } else {
                                entry.insert(k.clone(), val.clone());
                            }
                        }
                        if conflict {
                            return unchanged();
                        }
                        continue;
                    }
                }
            }
            new_patterns.push(p);
        }
        if !new_patterns.is_empty() {
            c.patterns = new_patterns;
            kept_clauses.push(c);
        }
    }
    // A path mention with another label, or with a folded key already set, would drop the
    // bare clause's constraint when merged; keep the clauses as written instead.
    let folding_conflicts = kept_clauses.iter().flat_map(|c| &c.patterns).any(|p| {
        let GraphPattern::Path(path) = p else {
            return false;
        };
        std::iter::once(&path.start_node)
            .chain(path.segments.iter().map(|s| &s.end_node))
            .any(|n| {
                let Some(key) = n.variable.as_ref().map(|v| v.to_lowercase()) else {
                    return false;
                };
                let label_differs = folded_labels.get(&key).is_some_and(|ls| {
                    !n.labels.is_empty()
                        && (n.labels.len() != ls.len()
                            || n.labels
                                .iter()
                                .zip(ls)
                                .any(|(a, b)| !a.eq_ignore_ascii_case(b)))
                });
                let key_repeated = folded_props.get(&key).is_some_and(|props| {
                    n.properties
                        .keys()
                        .any(|k| props.keys().any(|pk| pk.eq_ignore_ascii_case(k)))
                });
                label_differs || key_repeated
            })
    });
    if folding_conflicts {
        return unchanged();
    }
    if !folded_labels.is_empty() {
        for c in &mut kept_clauses {
            for p in &mut c.patterns {
                let nodes: Vec<&mut NodePattern> = match p {
                    GraphPattern::Node(n) => vec![n],
                    GraphPattern::Path(path) => std::iter::once(&mut path.start_node)
                        .chain(path.segments.iter_mut().map(|s| &mut s.end_node))
                        .collect(),
                };
                for n in nodes {
                    let Some(v) = n.variable.as_ref() else {
                        continue;
                    };
                    if n.labels.is_empty() {
                        if let Some(ls) = folded_labels.get(&v.to_lowercase()) {
                            n.labels = ls.clone();
                        }
                    }
                }
            }
        }
    }
    // Also propagate explicit single labels across clauses so the chosen start clause
    // has concrete labels for its variables (e.g. `person1:Person` on the KNOWS triangle).
    let mut known_labels: HashMap<String, Vec<String>> = HashMap::new();
    for c in &kept_clauses {
        for p in &c.patterns {
            let nodes: Vec<&NodePattern> = match p {
                GraphPattern::Node(n) => vec![n],
                GraphPattern::Path(path) => std::iter::once(&path.start_node)
                    .chain(path.segments.iter().map(|s| &s.end_node))
                    .collect(),
            };
            for n in nodes {
                if let Some(v) = &n.variable {
                    if n.labels.len() == 1 {
                        known_labels
                            .entry(v.to_lowercase())
                            .or_insert_with(|| n.labels.clone());
                    }
                }
            }
        }
    }
    for c in &mut kept_clauses {
        for p in &mut c.patterns {
            let nodes: Vec<&mut NodePattern> = match p {
                GraphPattern::Node(n) => vec![n],
                GraphPattern::Path(path) => std::iter::once(&mut path.start_node)
                    .chain(path.segments.iter_mut().map(|s| &mut s.end_node))
                    .collect(),
            };
            for n in nodes {
                if n.labels.is_empty() {
                    if let Some(v) = &n.variable {
                        if let Some(ls) = known_labels.get(&v.to_lowercase()) {
                            n.labels = ls.clone();
                        }
                    }
                }
            }
        }
    }
    let apply_folded_props = |clauses: &mut [MatchClause]| {
        if folded_props.is_empty() {
            return;
        }
        let mut applied_props: HashSet<String> = HashSet::new();
        for c in clauses {
            for p in &mut c.patterns {
                let nodes: Vec<&mut NodePattern> = match p {
                    GraphPattern::Node(n) => vec![n],
                    GraphPattern::Path(path) => std::iter::once(&mut path.start_node)
                        .chain(path.segments.iter_mut().map(|s| &mut s.end_node))
                        .collect(),
                };
                for n in nodes {
                    let Some(v) = n.variable.as_ref() else {
                        continue;
                    };
                    let key = v.to_lowercase();
                    if !applied_props.contains(&key) {
                        if let Some(props) = folded_props.get(&key) {
                            for (k, val) in props {
                                n.properties.entry(k.clone()).or_insert_with(|| val.clone());
                            }
                            applied_props.insert(key);
                        }
                    }
                }
            }
        }
    };
    if kept_clauses.len() <= 1 {
        apply_folded_props(&mut kept_clauses);
        return kept_clauses;
    }

    // Score each clause: (vars, has_cycle, has_filter_or_inline_prop).
    let stats: Vec<(HashSet<String>, bool, bool)> = kept_clauses
        .iter()
        .map(|c| {
            let mut vars = HashSet::new();
            let mut anon_nodes = 0usize;
            let mut edges = 0usize;
            let mut selective = false;
            for p in &c.patterns {
                let nodes: Vec<&NodePattern> = match p {
                    GraphPattern::Node(n) => vec![n],
                    GraphPattern::Path(path) => {
                        edges += path.segments.len();
                        std::iter::once(&path.start_node)
                            .chain(path.segments.iter().map(|s| &s.end_node))
                            .collect()
                    }
                };
                for n in nodes {
                    if !n.properties.is_empty() {
                        selective = true;
                    }
                    if let Some(v) = &n.variable {
                        let key = v.to_lowercase();
                        if folded_props.contains_key(&key) {
                            selective = true;
                        }
                        vars.insert(key);
                        if let Some(f) = filter {
                            if crate::pattern_order::conjuncts_on(f, v).is_some() {
                                selective = true;
                            }
                        }
                    } else {
                        anon_nodes += 1;
                    }
                }
            }
            // For a connected component, edges >= total distinct nodes guarantees at least one cycle.
            let has_cycle = edges >= vars.len() + anon_nodes && edges > 0;
            (vars, has_cycle, selective)
        })
        .collect();

    // Start with the most selective clause; break ties by preferring cyclic clauses.
    let first_idx = (0..kept_clauses.len())
        .max_by_key(|&i| (stats[i].2, stats[i].1, std::cmp::Reverse(i)))
        .unwrap_or(0);
    let mut order = Vec::with_capacity(kept_clauses.len());
    let mut used = vec![false; kept_clauses.len()];
    used[first_idx] = true;
    order.push(first_idx);
    let mut bound = stats[first_idx].0.clone();

    while order.len() < kept_clauses.len() {
        let next = (0..kept_clauses.len())
            .filter(|&i| !used[i])
            .max_by_key(|&i| {
                let shared = stats[i].0.intersection(&bound).count();
                (
                    shared >= 2,
                    shared > 0,
                    stats[i].1,
                    stats[i].2,
                    std::cmp::Reverse(i),
                )
            })
            .expect("remaining clause exists");
        used[next] = true;
        order.push(next);
        bound.extend(stats[next].0.iter().cloned());
    }
    let mut slots: Vec<Option<MatchClause>> = kept_clauses.into_iter().map(Some).collect();
    let mut reordered: Vec<MatchClause> = order
        .into_iter()
        .map(|i| slots[i].take().expect("each clause index is taken once"))
        .collect();
    // Apply folded properties AFTER reordering so they land on the binding mention.
    apply_folded_props(&mut reordered);
    reordered
}

/// Whether `query` reads a node or relationship variable whole (`RETURN a`, `collect(r)`)
/// rather than only its properties. An untyped relationship's route returns those as
/// records with every label's properties; typed alternation returns columns. A direct
/// type or labels call on an unshadowed fixed-length relationship needs only its type.
fn reads_entity_whole(query: &CypherQuery, untyped: &[RelationshipPattern]) -> bool {
    let mut kinds: HashSet<_> = untyped
        .iter()
        .filter_map(|r| r.variable.as_ref().map(|v| v.to_lowercase()))
        .collect();
    let mut bound = HashSet::new();

    fn record_path(path: &PathPattern, bound: &mut HashSet<String>, kinds: &mut HashSet<String>) {
        if let Some(v) = &path.variable {
            let lower = v.to_lowercase();
            bound.insert(lower.clone());
            kinds.remove(&lower);
        }
        if let Some(v) = path.shortest.as_ref().and_then(|s| s.variable.as_ref()) {
            let lower = v.to_lowercase();
            bound.insert(lower.clone());
            kinds.remove(&lower);
        }
        if let Some(v) = &path.start_node.variable {
            let lower = v.to_lowercase();
            bound.insert(lower.clone());
            kinds.remove(&lower);
        }
        for seg in &path.segments {
            if let Some(v) = &seg.relationship.variable {
                let lower = v.to_lowercase();
                bound.insert(lower.clone());
                if seg.relationship.length.is_some() {
                    kinds.remove(&lower);
                }
            }
            if let Some(v) = &seg.end_node.variable {
                let lower = v.to_lowercase();
                bound.insert(lower.clone());
                kinds.remove(&lower);
            }
        }
    }

    fn record_patterns(
        patterns: &[GraphPattern],
        bound: &mut HashSet<String>,
        kinds: &mut HashSet<String>,
    ) {
        for pattern in patterns {
            match pattern {
                GraphPattern::Node(n) => {
                    if let Some(v) = &n.variable {
                        let lower = v.to_lowercase();
                        bound.insert(lower.clone());
                        kinds.remove(&lower);
                    }
                }
                GraphPattern::Path(path) => record_path(path, bound, kinds),
            }
        }
    }

    fn record_aliases(
        expr: &ValueExpression,
        bound: &mut HashSet<String>,
        kinds: &mut HashSet<String>,
    ) {
        match expr {
            ValueExpression::PatternComprehension { pattern, .. } => {
                record_path(pattern, bound, kinds);
            }
            ValueExpression::ListComprehension { variable, .. }
            | ValueExpression::ListPredicate { variable, .. } => {
                kinds.remove(&variable.to_lowercase());
            }
            ValueExpression::Reduce {
                accumulator,
                variable,
                ..
            } => {
                kinds.remove(&accumulator.to_lowercase());
                kinds.remove(&variable.to_lowercase());
            }
            _ => {}
        }
    }

    query.for_each_query(&mut |scope| {
        for clause in scope.all_reading_clauses() {
            match clause {
                ReadingClause::Match(m) => record_patterns(&m.patterns, &mut bound, &mut kinds),
                ReadingClause::Unwind(u) => {
                    kinds.remove(&u.alias.to_lowercase());
                }
            }
        }
        for with in scope
            .with_clause
            .iter()
            .chain(scope.further_with_stages.iter().map(|s| &s.with_clause))
        {
            for item in &with.items {
                if let Some(alias) = &item.alias {
                    kinds.remove(&alias.to_lowercase());
                }
            }
        }
        for item in &scope.return_clause.items {
            if let Some(alias) = &item.alias {
                kinds.remove(&alias.to_lowercase());
            }
        }
        scope.for_each_scope_expr(&mut |expr| {
            crate::ast::walk_expr(expr, &mut |node| {
                match node {
                    crate::ast::ExprRef::Value(v) => record_aliases(v, &mut bound, &mut kinds),
                    crate::ast::ExprRef::Boolean(BooleanExpression::PatternExists {
                        patterns,
                        ..
                    }) => record_patterns(patterns, &mut bound, &mut kinds),
                    _ => {}
                }
                true
            });
        });
    });

    let mut whole = false;
    query.for_each_query(&mut |scope| {
        scope.for_each_scope_expr(&mut |expr| {
            if whole {
                return;
            }
            crate::ast::walk_expr(expr, &mut |node| {
                if whole {
                    return false;
                }
                match node {
                    crate::ast::ExprRef::Value(ValueExpression::ScalarFunction { name, args })
                        if (name.eq_ignore_ascii_case("type")
                            || name.eq_ignore_ascii_case("labels"))
                            && matches!(args.as_slice(), [ValueExpression::Variable(n)] if kinds.contains(&n.to_lowercase())) =>
                    {
                        false
                    }
                    crate::ast::ExprRef::Value(ValueExpression::Variable(n))
                        if bound.contains(&n.to_lowercase()) =>
                    {
                        whole = true;
                        false
                    }
                    _ => true,
                }
            });
        });
    });
    whole
}

/// True when two distinct segments of `path` have overlapping (or untyped) relationship
/// types, so dropping the path name would fall back to `distinct_relationships`'s
/// endpoint-ID comparison and collapse parallel edges between the same nodes.
fn path_needs_edge_identity(path: &PathPattern) -> bool {
    let segs = &path.segments;
    for (i, a) in segs.iter().enumerate() {
        for b in &segs[i + 1..] {
            let shared = a.relationship.variable.is_some()
                && a.relationship.variable == b.relationship.variable;
            if shared {
                continue;
            }
            let overlap = a.relationship.types.is_empty()
                || b.relationship.types.is_empty()
                || a.relationship.types.iter().any(|ta| {
                    b.relationship
                        .types
                        .iter()
                        .any(|tb| ta.eq_ignore_ascii_case(tb))
                });
            if overlap {
                return true;
            }
        }
    }
    false
}

/// Unname every named path (`p = ...`) whose variable nothing in its query reads, so it
/// plans as the same pattern unnamed. A path value costs an inventory of the label's
/// nodes, read in full, that `count(*)` or a property return never looks at. Paths with
/// overlapping relationship segments keep their identity-aware route so parallel edges
/// remain distinct. Each UNION branch is its own scope. Shortest paths keep their name.
fn drop_unread_path_variables(query: &mut CypherQuery) {
    for branch in &mut query.union_branches {
        drop_unread_path_variables(&mut branch.query);
    }
    let has_named = query.all_reading_clauses().any(|clause| match clause {
        ReadingClause::Match(m) => m
            .patterns
            .iter()
            .any(|p| matches!(p, GraphPattern::Path(path) if path.shortest.is_none() && path.variable.is_some())),
        ReadingClause::Unwind(_) => false,
    });
    if !has_named {
        return;
    }
    let mut read_vars: HashSet<String> = HashSet::new();
    query.for_each_scope_expr(&mut |expr| {
        let mut vars = HashSet::new();
        crate::pattern_order::all_referenced_variables(expr, &mut vars);
        read_vars.extend(vars.into_iter().map(str::to_lowercase));
    });
    let clauses = query
        .reading_clauses
        .iter_mut()
        .chain(&mut query.post_with_reading_clauses)
        .chain(
            query
                .further_with_stages
                .iter_mut()
                .flat_map(|stage| &mut stage.reading_clauses),
        );
    for clause in clauses {
        if let ReadingClause::Match(m) = clause {
            for pattern in &mut m.patterns {
                if let GraphPattern::Path(path) = pattern {
                    if path.shortest.is_none()
                        && !path_needs_edge_identity(path)
                        && path
                            .variable
                            .as_ref()
                            .is_some_and(|name| !read_vars.contains(&name.to_lowercase()))
                    {
                        path.variable = None;
                    }
                }
            }
        }
    }
}

/// Bind only predicates belonging to the MATCH that defines the path. A later
/// MATCH or WITH must filter the path already selected. Do this before deciding
/// whether relationships(p) requires full path records.
fn bind_shortest_filters(query: &mut CypherQuery) {
    fn stage(clauses: &mut [ReadingClause], tail: &mut Option<WhereClause>) {
        let len = clauses.len();
        for (i, clause) in clauses.iter_mut().enumerate() {
            let ReadingClause::Match(m) = clause else {
                continue;
            };
            // The parser stores a final, non-optional MATCH's WHERE on the stage.
            let slot = if i + 1 == len && !m.optional && tail.is_some() {
                &mut *tail
            } else {
                &mut m.where_clause
            };
            bind_match_filter(&mut m.patterns, slot);
        }
    }
    stage(&mut query.reading_clauses, &mut query.where_clause);
    stage(
        &mut query.post_with_reading_clauses,
        &mut query.post_with_where_clause,
    );
    for next in &mut query.further_with_stages {
        stage(&mut next.reading_clauses, &mut next.where_clause);
    }
    for branch in &mut query.union_branches {
        bind_shortest_filters(&mut branch.query);
    }
}

fn bind_match_filter(patterns: &mut [GraphPattern], slot: &mut Option<WhereClause>) {
    for pattern in patterns {
        let GraphPattern::Path(path) = pattern else {
            continue;
        };
        let Some(spec) = &mut path.shortest else {
            continue;
        };
        let Some(variable) = spec.variable.as_deref() else {
            continue;
        };
        let Some(filter) = slot.as_ref() else { break };
        let mut terms = crate::pattern_order::conjuncts(&filter.expression);
        if let Some(condition) = take_relationships_condition(variable, &mut terms) {
            spec.relationship_condition = Some(Box::new(condition));
            // Only the remaining terms can still require path records.
            *slot = terms
                .into_iter()
                .cloned()
                .reduce(|l, r| BooleanExpression::And(Box::new(l), Box::new(r)))
                .map(|expression| WhereClause { expression });
        }
    }
}

/// Remove and combine the edge-local conditions on the named path `p` from its
/// `all(r IN relationships(p) WHERE x)` and `none(... WHERE x)` conjuncts,
/// with `r.key` written as the variable `key`. The path operator checks it on each edge
/// it reaches, so a failing edge ends its branch instead of being found after the whole
/// path is built.
/// Only predicates on `r`'s properties, parameters and literals qualify.
fn take_relationships_condition(
    variable: &str,
    terms: &mut Vec<&BooleanExpression>,
) -> Option<BooleanExpression> {
    let mut condition = None;
    terms.retain(|conjunct| {
        let BooleanExpression::Comparison {
            left,
            operator: ComparisonOperator::Equal,
            right,
        } = conjunct
        else {
            return true;
        };
        // all(...) parses as a value compared with true.
        let all = match (left, right) {
            (all, ValueExpression::Literal(PropertyValue::Boolean(true)))
            | (ValueExpression::Literal(PropertyValue::Boolean(true)), all) => all,
            _ => return true,
        };
        let ValueExpression::ListPredicate {
            kind,
            variable: element,
            list,
            predicate,
        } = all
        else {
            return true;
        };
        let over_path = matches!(list.as_ref(), ValueExpression::ScalarFunction { name, args }
            if name.eq_ignore_ascii_case("relationships")
                && matches!(args.as_slice(), [ValueExpression::Variable(p)] if p.eq_ignore_ascii_case(variable)));
        if !over_path || !matches!(kind.as_str(), "all" | "none") {
            return true;
        }
        let mut predicate = match predicate.as_ref() {
            ValueExpression::Boolean(predicate) => predicate.as_ref().clone(),
            // A bare value is a condition that it is true, as in WHERE.
            value => BooleanExpression::Comparison {
                left: value.clone(),
                operator: ComparisonOperator::Equal,
                right: ValueExpression::Literal(PropertyValue::Boolean(true)),
            },
        };
        // Nothing from outside the predicate: no pattern, node, row or path variables.
        let mut outer = HashSet::new();
        crate::pattern_order::boolean_variables(&predicate, &mut outer);
        let mut has_pattern = false;
        crate::ast::visit_booleans(&predicate, &mut |b| {
            has_pattern |= matches!(b, BooleanExpression::PatternExists { .. });
        });
        if !outer.is_empty() || has_pattern {
            return true;
        }
        crate::ast::transform_boolean_values(&mut predicate, &mut |value| {
            if let ValueExpression::Field { base, field } = value {
                if matches!(base.as_ref(), ValueExpression::LocalVariable(v) if v == element) {
                    *value = ValueExpression::Variable(field.clone());
                }
            }
        });
        // Any local left is `r` itself, or a nested comprehension's element.
        let mut local = false;
        crate::ast::visit_boolean_values(&predicate, &mut |value| {
            local |= matches!(value, ValueExpression::LocalVariable(_));
        });
        if local {
            return true;
        }
        if kind == "none" {
            predicate = BooleanExpression::Not(Box::new(predicate));
        }
        condition = Some(match condition.take() {
            Some(c) => BooleanExpression::And(Box::new(c), Box::new(predicate)),
            None => predicate,
        });
        false
    });
    condition
}

/// A projection of the path's relationships, either intact or mapped to one property.
struct StepList<'a> {
    name: &'a str,
    property: Option<&'a str>,
}

/// Only cross row-preserving projections. Keep the WHERE to check the written path.
fn push_with_order(input: &mut LogicalOperator, clause: &WithClause, filter: &BooleanExpression) {
    let mut node = input;
    while let LogicalOperator::Filter { input, .. } = node {
        node = input;
    }
    let LogicalOperator::PathMatch {
        path, step_order, ..
    } = node
    else {
        return;
    };
    let Some(var) = path.variable.as_deref() else {
        return;
    };
    if path.shortest.is_some()
        || step_order.is_some()
        || clause.limit.is_some()
        || clause.distinct
        || clause
            .items
            .iter()
            .any(|i| crate::datafusion_planner::expression::contains_aggregate(&i.expression))
    {
        return;
    }
    *step_order = clause.items.iter().find_map(|item| {
        let name = item.alias.as_deref()?;
        let (list, property) = match &item.expression {
            ValueExpression::ListComprehension { variable, list, filter: None, map: Some(map) } => {
                let ValueExpression::Property(p) = map.as_ref() else { return None };
                if !p.variable.eq_ignore_ascii_case(variable) { return None }
                (list.as_ref(), Some(p.property.as_str()))
            }
            value => (value, None),
        };
        let ValueExpression::ScalarFunction { name: func, args } = list else { return None };
        if !func.eq_ignore_ascii_case("relationships")
            || !matches!(args.as_slice(), [ValueExpression::Variable(p)] if p.eq_ignore_ascii_case(var))
        {
            return None;
        }
        extract_step_order(var, filter, Some(StepList { name, property }))
    });
}

/// Extract monotonic adjacent-step ordering (`all(i IN range(0, length(p) - 2) WHERE
/// relationships(p)[i + 1].col <op> relationships(p)[i].col)`) and an optional matching
/// path-span bound (`relationships(p)[length(p) - 1].col - relationships(p)[0].col < bound`)
/// so `PathMatchExec` can prune failing transitions during traversal. The ends may also be
/// written `last(relationships(p))` and `head(relationships(p))`, and both sides may be
/// wrapped in `to_epoch_ms(...)` or `date_part('epoch', ...)`.
fn path_step_order(
    path: &PathPattern,
    filter: &BooleanExpression,
) -> Option<crate::path_match::StepOrder> {
    let path_var = path
        .variable
        .as_deref()
        .filter(|_| path.shortest.is_none())?;
    extract_step_order(path_var, filter, None)
}

fn extract_step_order(
    path_var: &str,
    filter: &BooleanExpression,
    projected: Option<StepList<'_>>,
) -> Option<crate::path_match::StepOrder> {
    let is_len_of = |expr: &ValueExpression| {
        if let Some(list) = &projected {
            return matches!(expr, ValueExpression::ScalarFunction { name, args }
                if name.eq_ignore_ascii_case("size")
                    && matches!(args.as_slice(), [ValueExpression::Variable(v)] if v.eq_ignore_ascii_case(list.name)));
        }
        matches!(
            expr,
            ValueExpression::ScalarFunction { name, args }
                if name.eq_ignore_ascii_case("length")
                    && matches!(args.as_slice(), [ValueExpression::Variable(p)] if p.eq_ignore_ascii_case(path_var))
        )
    };
    let is_int = |expr: &ValueExpression, expected: i64| matches!(expr, ValueExpression::Literal(PropertyValue::Integer(v)) if *v == expected);
    let is_var = |expr: &ValueExpression, expected: &str| {
        matches!(
            expr,
            ValueExpression::LocalVariable(v) | ValueExpression::Variable(v)
                if v.eq_ignore_ascii_case(expected)
        )
    };
    // Match `relationships(p)[idx].col` and return `(idx, col)`, reading `head(...)` as
    // index `0` and `last(...)` as index `length(p) - 1`.
    fn rel_prop<'a>(
        expr: &'a ValueExpression,
        path_var: &str,
    ) -> Option<(Cow<'a, ValueExpression>, &'a str)> {
        let ValueExpression::Field { base, field } = expr else {
            return None;
        };
        let ValueExpression::ScalarFunction { name, args } = base.as_ref() else {
            return None;
        };
        let path_args = match args.first()? {
            ValueExpression::ScalarFunction { name, args }
                if name.eq_ignore_ascii_case("relationships")
                    && matches!(args.as_slice(), [ValueExpression::Variable(p)] if p.eq_ignore_ascii_case(path_var)) =>
            {
                args
            }
            _ => return None,
        };
        let int = |v| ValueExpression::Literal(PropertyValue::Integer(v));
        let index = match (name.to_ascii_lowercase().as_str(), args.as_slice()) {
            ("__index", [_, index]) => Cow::Borrowed(index),
            ("head", [_]) => Cow::Owned(int(0)),
            ("last", [_]) => Cow::Owned(ValueExpression::Arithmetic {
                left: Box::new(ValueExpression::ScalarFunction {
                    name: "length".to_string(),
                    args: path_args.clone(),
                }),
                operator: ArithmeticOperator::Subtract,
                right: Box::new(int(1)),
            }),
            _ => return None,
        };
        Some((index, field.as_str()))
    }
    #[derive(PartialEq)]
    enum SpanUnit {
        Raw,
        EpochMs,
        EpochSeconds,
    }
    fn unwrap_epoch(expr: &ValueExpression) -> (&ValueExpression, SpanUnit) {
        if let ValueExpression::ScalarFunction { name, args } = expr {
            match args.as_slice() {
                [value] if name.eq_ignore_ascii_case("to_epoch_ms") => {
                    return (value, SpanUnit::EpochMs);
                }
                [ValueExpression::Literal(PropertyValue::String(part)), value]
                    if name.eq_ignore_ascii_case("date_part")
                        && part.eq_ignore_ascii_case("epoch") =>
                {
                    return (value, SpanUnit::EpochSeconds);
                }
                _ => {}
            }
        }
        (expr, SpanUnit::Raw)
    }
    let is_idx_plus_one = |expr: &ValueExpression, iter_var: &str| {
        matches!(
            expr,
            ValueExpression::Arithmetic {
                left,
                operator: ArithmeticOperator::Add,
                right,
            } if (is_var(left, iter_var) && is_int(right, 1))
                || (is_int(left, 1) && is_var(right, iter_var))
        )
    };
    let is_len_minus = |expr: &ValueExpression, k: i64| {
        matches!(
            expr,
            ValueExpression::Arithmetic {
                left,
                operator: ArithmeticOperator::Subtract,
                right,
            } if is_len_of(left) && is_int(right, k)
        )
    };

    let conjuncts = crate::pattern_order::conjuncts(filter);
    let mut order: Option<crate::path_match::StepOrder> = None;
    for conjunct in &conjuncts {
        let BooleanExpression::Comparison {
            left,
            operator: ComparisonOperator::Equal,
            right,
        } = conjunct
        else {
            continue;
        };
        let all = match (left, right) {
            (all, ValueExpression::Literal(PropertyValue::Boolean(true)))
            | (ValueExpression::Literal(PropertyValue::Boolean(true)), all) => all,
            _ => continue,
        };
        let ValueExpression::ListPredicate {
            kind,
            variable: iter_var,
            list,
            predicate,
        } = all
        else {
            continue;
        };
        if kind != "all" {
            continue;
        }
        let ValueExpression::ScalarFunction { name, args } = list.as_ref() else {
            continue;
        };
        if !name.eq_ignore_ascii_case("range")
            || args.len() != 2
            || !is_int(&args[0], 0)
            || !is_len_minus(&args[1], 2)
        {
            continue;
        }
        let ValueExpression::Boolean(body) = predicate.as_ref() else {
            continue;
        };
        let BooleanExpression::Comparison {
            left: lhs,
            operator: op,
            right: rhs,
        } = body.as_ref()
        else {
            continue;
        };
        let step = |expr| {
            let Some(list) = &projected else {
                return rel_prop(expr, path_var);
            };
            let (base, field) = match (expr, list.property) {
                (ValueExpression::Field { base, field }, None) => (base.as_ref(), field.as_str()),
                (base, Some(field)) => (base, field),
                _ => return None,
            };
            let ValueExpression::ScalarFunction { name, args } = base else {
                return None;
            };
            let [ValueExpression::Variable(v), index] = args.as_slice() else {
                return None;
            };
            (name == "__index" && v.eq_ignore_ascii_case(list.name))
                .then_some((Cow::Borrowed(index), field))
        };
        let (Some((li, lc)), Some((ri, rc))) = (step(lhs), step(rhs)) else {
            continue;
        };
        if !lc.eq_ignore_ascii_case(rc) {
            continue;
        }
        let (ascending, strict) = if is_idx_plus_one(&li, iter_var) && is_var(&ri, iter_var) {
            match op {
                ComparisonOperator::GreaterThan => (true, true),
                ComparisonOperator::GreaterThanOrEqual => (true, false),
                ComparisonOperator::LessThan => (false, true),
                ComparisonOperator::LessThanOrEqual => (false, false),
                _ => continue,
            }
        } else if is_var(&li, iter_var) && is_idx_plus_one(&ri, iter_var) {
            match op {
                ComparisonOperator::LessThan => (true, true),
                ComparisonOperator::LessThanOrEqual => (true, false),
                ComparisonOperator::GreaterThan => (false, true),
                ComparisonOperator::GreaterThanOrEqual => (false, false),
                _ => continue,
            }
        } else {
            continue;
        };
        order = Some(crate::path_match::StepOrder {
            column: lc.to_string(),
            ascending,
            strict,
            max_span: None,
        });
        break;
    }

    let mut order = order?;
    if projected.is_some() {
        return Some(order);
    }
    // Attach a matching monotonic span bound if present.
    for conjunct in &conjuncts {
        let BooleanExpression::Comparison {
            left,
            operator: op,
            right,
        } = conjunct
        else {
            continue;
        };
        let (diff, bound_expr, strict) = match op {
            ComparisonOperator::LessThan => (left, right, true),
            ComparisonOperator::LessThanOrEqual => (left, right, false),
            _ => continue,
        };
        let ValueExpression::Literal(PropertyValue::Integer(bound)) = bound_expr else {
            continue;
        };
        if *bound < 0 {
            continue;
        }
        let ValueExpression::Arithmetic {
            left: end_expr,
            operator: ArithmeticOperator::Subtract,
            right: start_expr,
        } = diff
        else {
            continue;
        };
        let (end_inner, end_unit) = unwrap_epoch(end_expr);
        let (start_inner, start_unit) = unwrap_epoch(start_expr);
        if end_unit != start_unit {
            continue;
        }
        let (Some((ei, ec)), Some((si, sc))) = (
            rel_prop(end_inner, path_var),
            rel_prop(start_inner, path_var),
        ) else {
            continue;
        };
        if !ec.eq_ignore_ascii_case(&order.column) || !sc.eq_ignore_ascii_case(&order.column) {
            continue;
        }
        let matches_dir = if order.ascending {
            is_len_minus(&ei, 1) && is_int(&si, 0)
        } else {
            is_int(&ei, 0) && is_len_minus(&si, 1)
        };
        if !matches_dir {
            continue;
        }
        order.max_span = match end_unit {
            SpanUnit::Raw => Some((*bound, strict, false)),
            SpanUnit::EpochMs => Some((*bound, strict, true)),
            // `date_part('epoch', ...)` is a rounded Float64, so a span just past the bound
            // can still pass the WHERE. One extra second keeps the pruning safe.
            SpanUnit::EpochSeconds => bound
                .checked_add(1)
                .and_then(|seconds| seconds.checked_mul(1_000))
                .map(|ms| (ms, strict, true)),
        };
        if order.max_span.is_some() {
            break;
        }
    }
    Some(order)
}

/// Merge a per-branch label map (`node_lists` or `path_labels`), keeping only entries
/// present with identical values across every branch.
fn merge_consistent(
    merged: &mut Option<HashMap<String, String>>,
    branch: &HashMap<String, String>,
) {
    match merged {
        None => *merged = Some(branch.clone()),
        Some(acc) => acc.retain(|k, v| branch.get(k) == Some(v)),
    }
}

/// Whether `var` can be `NULL` in rows emitted by `plan` (e.g. bound on the optional side
/// of a `LEFT JOIN` / `OPTIONAL MATCH`).
fn is_nullable_in(plan: &LogicalOperator, var: &str) -> bool {
    let binds = |op: &LogicalOperator| {
        crate::datafusion_planner::analysis::analyze(op)
            .is_ok_and(|a| a.var_to_label.contains_key(&var.to_lowercase()))
    };
    match plan {
        LogicalOperator::Join {
            left,
            right,
            join_type,
        } => match join_type {
            JoinType::Left => is_nullable_in(left, var) || (!binds(left) && binds(right)),
            JoinType::Right => (!binds(right) && binds(left)) || is_nullable_in(right, var),
            JoinType::Full => binds(left) || binds(right),
            JoinType::Inner | JoinType::Cross => {
                is_nullable_in(left, var) || is_nullable_in(right, var)
            }
        },
        LogicalOperator::OptionalMatch {
            input, optional, ..
        } => is_nullable_in(input, var) || (!binds(input) && binds(optional)),
        LogicalOperator::Union { inputs } => inputs.iter().any(|i| is_nullable_in(i, var)),
        LogicalOperator::QueryUnion { left, right, .. } => {
            is_nullable_in(left, var) || is_nullable_in(right, var)
        }
        LogicalOperator::Filter { input, .. }
        | LogicalOperator::Project { input, .. }
        | LogicalOperator::Distinct { input }
        | LogicalOperator::OptionalEdgeSeed { input, .. }
        | LogicalOperator::Sort { input, .. }
        | LogicalOperator::Limit { input, .. }
        | LogicalOperator::Offset { input, .. }
        | LogicalOperator::Expand { input, .. }
        | LogicalOperator::VariableLengthExpand { input, .. }
        | LogicalOperator::PathMatch { input, .. }
        | LogicalOperator::ShortestPath { input, .. }
        | LogicalOperator::ListComprehension { input, .. }
        | LogicalOperator::PathExists { input, .. }
        | LogicalOperator::Empty { input, .. } => is_nullable_in(input, var),
        LogicalOperator::Unwind { input, .. } => {
            input.as_ref().is_some_and(|i| is_nullable_in(i, var))
        }
        LogicalOperator::ScanByLabel { .. }
        | LogicalOperator::SingleRow
        | LogicalOperator::ComprehensionElement => false,
    }
}

/// Promote top-level `AND` conjuncts of the form `var.id = <int|str|$param>` from `WHERE`
/// into the matching non-optional node pattern's inline properties, removing the promoted
/// conjuncts from `WHERE`.
///
/// Variables shared across multiple non-optional `MATCH` clauses are left in `WHERE` so
/// `reorder_match_clauses` cannot move another clause ahead of the promoted property and
/// trigger a reused-variable target-property error.
///
/// This makes `{id: x}` and `WHERE v.id = x` produce identical logical and physical plans
/// (including O(1) `NodeLookupExec` for primary-key lookups).
fn promote_pk_equalities(
    reading_clauses: &[ReadingClause],
    where_expr: Option<&BooleanExpression>,
    config: &GraphConfig,
) -> Option<(Vec<ReadingClause>, Option<BooleanExpression>)> {
    let expr = where_expr?;
    if !matches!(
        reading_clauses.first(),
        Some(ReadingClause::Match(m)) if !m.optional && m.where_clause.is_none()
    ) {
        return None;
    }

    // Collect single-label nodes bound in non-optional MATCH clauses and check whether
    // each variable already has an inline id property, conflicting/multiple labels, or
    // appears across multiple non-optional MATCH clauses.
    let mut node_labels: HashMap<String, Option<String>> = HashMap::new();
    let mut conflicted: HashSet<String> = HashSet::new();
    let mut inline_keys: HashMap<String, Vec<String>> = HashMap::new();
    let mut var_clauses: HashMap<String, HashSet<usize>> = HashMap::new();
    let mut record_node = |clause_idx: usize, node: &NodePattern| {
        let Some(raw_var) = node.variable.as_deref() else {
            return;
        };
        let var = raw_var.to_lowercase();
        var_clauses
            .entry(var.clone())
            .or_default()
            .insert(clause_idx);
        if !node.properties.is_empty() {
            inline_keys
                .entry(var.clone())
                .or_default()
                .extend(node.properties.keys().cloned());
        }
        if conflicted.contains(&var) {
            return;
        }
        if node.labels.len() > 1 {
            conflicted.insert(var);
            return;
        }
        let label = node.labels.first().cloned();
        match node_labels.get(&var) {
            None => {
                node_labels.insert(var, label);
            }
            Some(Some(existing)) => {
                if let Some(new_label) = label {
                    if !existing.eq_ignore_ascii_case(&new_label) {
                        conflicted.insert(var);
                    }
                }
            }
            Some(None) => {
                if let Some(new_label) = label {
                    node_labels.insert(var, Some(new_label));
                }
            }
        }
    };
    for (clause_idx, clause) in reading_clauses.iter().enumerate() {
        if let ReadingClause::Match(m) = clause {
            if m.optional || m.where_clause.is_some() {
                continue;
            }
            for pattern in &m.patterns {
                match pattern {
                    GraphPattern::Node(n) => record_node(clause_idx, n),
                    GraphPattern::Path(p) => {
                        record_node(clause_idx, &p.start_node);
                        for seg in &p.segments {
                            record_node(clause_idx, &seg.end_node);
                        }
                    }
                }
            }
        }
    }
    let has_inline_id: HashSet<String> = node_labels
        .iter()
        .filter(|(var, label)| {
            if conflicted.contains(*var) || var_clauses.get(*var).is_some_and(|cs| cs.len() > 1) {
                return true;
            }
            let Some(lbl) = label.as_deref() else {
                return false;
            };
            let Some(mapping) = config.get_node_mapping(lbl) else {
                return false;
            };
            inline_keys.get(*var).is_some_and(|keys| {
                keys.iter()
                    .any(|k| k.eq_ignore_ascii_case(&mapping.id_field))
            })
        })
        .map(|(var, _)| var.clone())
        .collect();

    // Extract eligible `var.id = lit` conjuncts (at most one per variable).
    let all = crate::pattern_order::conjuncts(expr);
    let mut promoted: HashMap<String, (String, PropertyValue)> = HashMap::new();
    let mut remaining: Vec<BooleanExpression> = Vec::new();
    let mut any_promoted = false;

    let pk_eq = |c: &BooleanExpression| -> Option<(String, String, PropertyValue)> {
        let BooleanExpression::Comparison {
            left,
            operator: ComparisonOperator::Equal,
            right,
        } = c
        else {
            return None;
        };
        let (prop, value) = match (left, right) {
            (ValueExpression::Property(p), v) | (v, ValueExpression::Property(p)) => (p, v),
            _ => return None,
        };
        let value = match value {
            ValueExpression::Parameter(name) => PropertyValue::Parameter(name.clone()),
            ValueExpression::Literal(
                v @ (PropertyValue::Integer(_)
                | PropertyValue::String(_)
                | PropertyValue::Parameter(_)),
            ) => v.clone(),
            _ => return None,
        };
        Some((prop.variable.to_lowercase(), prop.property.clone(), value))
    };

    for c in all {
        if let Some((var, prop, val)) = pk_eq(c) {
            if !has_inline_id.contains(&var) && !promoted.contains_key(&var) {
                if let Some(Some(label)) = node_labels.get(&var) {
                    if config
                        .get_node_mapping(label)
                        .is_some_and(|m| m.id_field.eq_ignore_ascii_case(&prop))
                    {
                        promoted.insert(var, (prop, val));
                        any_promoted = true;
                        continue;
                    }
                }
            }
        }
        remaining.push(c.clone());
    }
    if !any_promoted {
        return None;
    }

    let mut clauses = reading_clauses.to_vec();
    let mut applied: HashSet<String> = HashSet::new();
    let mut apply_node = |node: &mut NodePattern| {
        let Some(raw_var) = node.variable.as_deref() else {
            return;
        };
        let var = raw_var.to_lowercase();
        if applied.contains(&var) {
            return;
        }
        if let Some((prop, val)) = promoted.get(&var) {
            node.properties.insert(prop.clone(), val.clone());
            applied.insert(var);
        }
    };
    for clause in &mut clauses {
        if let ReadingClause::Match(m) = clause {
            if m.optional || m.where_clause.is_some() {
                continue;
            }
            for pattern in &mut m.patterns {
                match pattern {
                    GraphPattern::Node(n) => apply_node(n),
                    GraphPattern::Path(p) => {
                        apply_node(&mut p.start_node);
                        for seg in &mut p.segments {
                            apply_node(&mut seg.end_node);
                        }
                    }
                }
            }
        }
    }

    let residual = remaining
        .into_iter()
        .reduce(|l, r| BooleanExpression::And(Box::new(l), Box::new(r)));
    Some((clauses, residual))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{parser::parse_cypher_query, NodeMapping};

    #[test]
    fn bare_node_fold_keeps_clauses_when_a_path_mention_conflicts() {
        let fold = |q: &str| {
            let ast = parse_cypher_query(q).unwrap();
            reorder_match_clauses(&ast.reading_clauses, None)
        };
        // A different label or an already-set key would lose the bare clause's constraint.
        for q in [
            "MATCH (x:Person) MATCH (x:Post)-[:R]->(y) RETURN y",
            "MATCH (x {id: 1}) MATCH (x {id: 2})-[:R]->(y) RETURN y",
            "MATCH (x {id: 1}) MATCH (x {ID: 2})-[:R]->(y) RETURN y",
            "MATCH (x {id: 1}) MATCH (x)-[:R]->(y), (x {id: 2})-[:R]->(z) RETURN y",
        ] {
            assert_eq!(fold(q).len(), 2, "{q}");
        }
        // A compatible bare clause folds into the path mention.
        let folded = fold("MATCH (x:Person {id: 1}) MATCH (x)-[:R]->(y) RETURN y");
        assert_eq!(folded.len(), 1);
        let GraphPattern::Path(path) = &folded[0].patterns[0] else {
            panic!("expected a path");
        };
        assert_eq!(path.start_node.labels, vec!["Person".to_string()]);
        assert!(path.start_node.properties.contains_key("id"));
    }

    #[test]
    fn unwind_lowers_list_comprehension() {
        let config = GraphConfig::default();
        let query =
            parse_cypher_query("UNWIND [x IN [1, 2, 3] WHERE x > 1] AS y RETURN y").unwrap();
        let LogicalOperator::Project { input, .. } =
            LogicalPlanner::new(&config).plan(&query).unwrap()
        else {
            panic!("expected projection");
        };
        let LogicalOperator::Unwind {
            input: Some(input),
            expression,
            ..
        } = *input
        else {
            panic!("expected unwind");
        };
        assert_eq!(expression, ValueExpression::Variable("__list_1".into()));
        assert!(matches!(*input, LogicalOperator::ListComprehension { .. }));
    }

    #[test]
    fn return_alias_shadows_node_only_after_projection() {
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .build()
            .unwrap();
        let query =
            parse_cypher_query("MATCH (p:Person) RETURN p.name AS P, p.id AS id ORDER BY p")
                .unwrap();
        let LogicalOperator::Sort { input, sort_items } =
            LogicalPlanner::new(&config).plan(&query).unwrap()
        else {
            panic!("expected sort");
        };
        assert_eq!(
            sort_items[0].expression,
            ValueExpression::Variable("p".into())
        );
        let LogicalOperator::Project { projections, .. } = *input else {
            panic!("expected projection");
        };
        assert_eq!(
            projections[1].expression,
            ValueExpression::Property(PropertyRef {
                variable: "p".into(),
                property: "id".into(),
            })
        );

        let query = parse_cypher_query("MATCH (p:Person) RETURN p AS p ORDER BY p").unwrap();
        let LogicalOperator::Sort { sort_items, .. } =
            LogicalPlanner::new(&config).plan(&query).unwrap()
        else {
            panic!("expected sort");
        };
        assert_eq!(sort_items[0].expression, projections[1].expression);
    }

    #[test]
    fn test_relationship_query_logical_plan_structure() {
        let query_text = r#"MATCH (p:Person {name: "Alice"})-[:KNOWS]->(f:Person) WHERE f.age > 30 RETURN f.name"#;

        // Parse the query
        let ast = parse_cypher_query(query_text).unwrap();

        // Plan to logical operators
        let config = GraphConfig::default();
        let mut planner = LogicalPlanner::new(&config);
        let logical_plan = planner.plan(&ast).unwrap();

        // Verify the overall structure is a projection
        match &logical_plan {
            LogicalOperator::Project { input, projections } => {
                // Verify projection is f.name
                assert_eq!(projections.len(), 1);
                match &projections[0].expression {
                    ValueExpression::Property(prop_ref) => {
                        assert_eq!(prop_ref.variable, "f");
                        assert_eq!(prop_ref.property, "name");
                    }
                    _ => panic!("Expected property reference for f.name"),
                }

                // Verify input is a filter for f.age > 30
                match input.as_ref() {
                    LogicalOperator::Filter {
                        predicate,
                        input: filter_input,
                    } => {
                        // Verify the predicate is f.age > 30
                        match predicate {
                            BooleanExpression::Comparison {
                                left,
                                operator,
                                right,
                            } => {
                                match left {
                                    ValueExpression::Property(prop_ref) => {
                                        assert_eq!(prop_ref.variable, "f");
                                        assert_eq!(prop_ref.property, "age");
                                    }
                                    _ => panic!("Expected property reference for f.age"),
                                }
                                assert_eq!(*operator, ComparisonOperator::GreaterThan);
                                match right {
                                    ValueExpression::Literal(PropertyValue::Integer(val)) => {
                                        assert_eq!(*val, 30);
                                    }
                                    _ => panic!("Expected integer literal 30"),
                                }
                            }
                            _ => panic!("Expected comparison expression"),
                        }

                        // Verify the input to the filter is an expand operation
                        match filter_input.as_ref() {
                            LogicalOperator::Expand {
                                input: expand_input,
                                source_variable,
                                target_variable,
                                relationship_types,
                                direction,
                                ..
                            } => {
                                assert_eq!(source_variable, "p");
                                assert_eq!(target_variable, "f");
                                assert_eq!(relationship_types, &vec!["KNOWS".to_string()]);
                                assert_eq!(*direction, RelationshipDirection::Outgoing);

                                // Verify the input to expand is a scan with properties for p.name = 'Alice'
                                match expand_input.as_ref() {
                                    LogicalOperator::ScanByLabel {
                                        variable,
                                        label,
                                        properties,
                                    } => {
                                        assert_eq!(variable, "p");
                                        assert_eq!(label, "Person");

                                        // Verify the properties contain name = "Alice"
                                        assert_eq!(properties.len(), 1);
                                        match properties.get("name") {
                                            Some(PropertyValue::String(val)) => {
                                                assert_eq!(val, "Alice");
                                            }
                                            _ => {
                                                panic!("Expected name property with value 'Alice'")
                                            }
                                        }
                                    }
                                    _ => panic!("Expected ScanByLabel with properties for Person"),
                                }
                            }
                            _ => panic!("Expected Expand operation"),
                        }
                    }
                    _ => panic!("Expected Filter for f.age > 30"),
                }
            }
            _ => panic!("Expected Project at the top level"),
        }
    }

    #[test]
    fn test_simple_node_query_logical_plan() {
        let query_text = "MATCH (n:Person) RETURN n.name";

        let ast = parse_cypher_query(query_text).unwrap();
        let config = GraphConfig::default();
        let mut planner = LogicalPlanner::new(&config);
        let logical_plan = planner.plan(&ast).unwrap();

        // Should be: Project { input: ScanByLabel }
        match &logical_plan {
            LogicalOperator::Project { input, projections } => {
                assert_eq!(projections.len(), 1);
                match input.as_ref() {
                    LogicalOperator::ScanByLabel {
                        variable, label, ..
                    } => {
                        assert_eq!(variable, "n");
                        assert_eq!(label, "Person");
                    }
                    _ => panic!("Expected ScanByLabel"),
                }
            }
            _ => panic!("Expected Project"),
        }
    }

    #[test]
    fn test_node_with_properties_logical_plan() {
        let query_text = "MATCH (n:Person {age: 25}) RETURN n.name";

        let ast = parse_cypher_query(query_text).unwrap();
        let config = GraphConfig::default();
        let mut planner = LogicalPlanner::new(&config);
        let logical_plan = planner.plan(&ast).unwrap();

        // Should be: Project { input: ScanByLabel with properties }
        // Properties from MATCH clause are pushed down to the scan level
        match &logical_plan {
            LogicalOperator::Project { input, .. } => {
                match input.as_ref() {
                    LogicalOperator::ScanByLabel {
                        variable,
                        label,
                        properties,
                    } => {
                        assert_eq!(variable, "n");
                        assert_eq!(label, "Person");

                        // Verify the properties are in the scan
                        assert_eq!(properties.len(), 1);
                        match properties.get("age") {
                            Some(PropertyValue::Integer(25)) => {}
                            _ => panic!("Expected age property with value 25"),
                        }
                    }
                    _ => panic!("Expected ScanByLabel with properties"),
                }
            }
            _ => panic!("Expected Project"),
        }
    }

    #[test]
    fn test_variable_length_path_logical_plan() {
        let query_text = "MATCH (a:Person)-[:KNOWS*1..2]->(b:Person) RETURN b.name";

        let ast = parse_cypher_query(query_text).unwrap();
        let config = GraphConfig::default();
        let mut planner = LogicalPlanner::new(&config);
        let logical_plan = planner.plan(&ast).unwrap();

        // Should be: Project { input: VariableLengthExpand { input: ScanByLabel } }
        match &logical_plan {
            LogicalOperator::Project { input, .. } => match input.as_ref() {
                LogicalOperator::VariableLengthExpand {
                    input: expand_input,
                    source_variable,
                    target_variable,
                    relationship_types,
                    min_length,
                    max_length,
                    ..
                } => {
                    assert_eq!(source_variable, "a");
                    assert_eq!(target_variable, "b");
                    assert_eq!(relationship_types, &vec!["KNOWS".to_string()]);
                    assert_eq!(*min_length, Some(1));
                    assert_eq!(*max_length, Some(2));

                    match expand_input.as_ref() {
                        LogicalOperator::ScanByLabel {
                            variable, label, ..
                        } => {
                            assert_eq!(variable, "a");
                            assert_eq!(label, "Person");
                        }
                        _ => panic!("Expected ScanByLabel"),
                    }
                }
                _ => panic!("Expected VariableLengthExpand"),
            },
            _ => panic!("Expected Project"),
        }
    }

    #[test]
    fn test_where_clause_logical_plan() {
        // Note: Current parser only supports simple comparisons, not AND/OR
        let query_text = r#"MATCH (n:Person) WHERE n.age > 25 RETURN n.name"#;

        let ast = parse_cypher_query(query_text).unwrap();
        let config = GraphConfig::default();
        let mut planner = LogicalPlanner::new(&config);
        let logical_plan = planner.plan(&ast).unwrap();

        // Should be: Project { input: Filter { input: ScanByLabel } }
        match &logical_plan {
            LogicalOperator::Project { input, .. } => {
                match input.as_ref() {
                    LogicalOperator::Filter {
                        predicate,
                        input: scan_input,
                    } => {
                        // Verify it's a simple comparison: n.age > 25
                        match predicate {
                            BooleanExpression::Comparison {
                                left,
                                operator,
                                right: _,
                            } => {
                                match left {
                                    ValueExpression::Property(prop_ref) => {
                                        assert_eq!(prop_ref.variable, "n");
                                        assert_eq!(prop_ref.property, "age");
                                    }
                                    _ => panic!("Expected property reference for age"),
                                }
                                assert_eq!(*operator, ComparisonOperator::GreaterThan);
                            }
                            _ => panic!("Expected comparison expression"),
                        }

                        match scan_input.as_ref() {
                            LogicalOperator::ScanByLabel { .. } => {}
                            _ => panic!("Expected ScanByLabel"),
                        }
                    }
                    _ => panic!("Expected Filter"),
                }
            }
            _ => panic!("Expected Project"),
        }
    }

    #[test]
    fn test_multiple_node_patterns_join_in_match() {
        let query_text = "MATCH (a:Person), (b:Company) RETURN a.name, b.name";

        let ast = parse_cypher_query(query_text).unwrap();
        let config = GraphConfig::default();
        let mut planner = LogicalPlanner::new(&config);
        let logical_plan = planner.plan(&ast).unwrap();

        // Expect: Project { input: Join { left: Scan(a:Person), right: Scan(b:Company) } }
        match &logical_plan {
            LogicalOperator::Project { input, projections } => {
                assert_eq!(projections.len(), 2);
                match input.as_ref() {
                    LogicalOperator::Join {
                        left,
                        right,
                        join_type,
                    } => {
                        assert!(matches!(join_type, JoinType::Cross));
                        match left.as_ref() {
                            LogicalOperator::ScanByLabel {
                                variable, label, ..
                            } => {
                                assert_eq!(variable, "a");
                                assert_eq!(label, "Person");
                            }
                            _ => panic!("Expected left ScanByLabel for a:Person"),
                        }
                        match right.as_ref() {
                            LogicalOperator::ScanByLabel {
                                variable, label, ..
                            } => {
                                assert_eq!(variable, "b");
                                assert_eq!(label, "Company");
                            }
                            _ => panic!("Expected right ScanByLabel for b:Company"),
                        }
                    }
                    _ => panic!("Expected Join after Project"),
                }
            }
            _ => panic!("Expected Project at top level"),
        }
    }

    #[test]
    fn test_shared_variable_chained_paths_in_match() {
        let query_text =
            "MATCH (a:Person)-[:KNOWS]->(b:Person), (b)-[:LIKES]->(c:Thing) RETURN c.name";

        let ast = parse_cypher_query(query_text).unwrap();
        let config = GraphConfig::default();
        let mut planner = LogicalPlanner::new(&config);
        let logical_plan = planner.plan(&ast).unwrap();

        // Expect: Project { input: Expand (b->c) { input: Expand (a->b) { input: Scan(a) } } }
        match &logical_plan {
            LogicalOperator::Project { input, .. } => match input.as_ref() {
                LogicalOperator::Expand {
                    source_variable: src2,
                    target_variable: tgt2,
                    input: inner2,
                    ..
                } => {
                    assert_eq!(src2, "b");
                    assert_eq!(tgt2, "c");
                    match inner2.as_ref() {
                        LogicalOperator::Expand {
                            source_variable: src1,
                            target_variable: tgt1,
                            input: inner1,
                            ..
                        } => {
                            assert_eq!(src1, "a");
                            assert_eq!(tgt1, "b");
                            match inner1.as_ref() {
                                LogicalOperator::ScanByLabel {
                                    variable, label, ..
                                } => {
                                    assert_eq!(variable, "a");
                                    assert_eq!(label, "Person");
                                }
                                _ => panic!("Expected ScanByLabel for a:Person"),
                            }
                        }
                        _ => panic!("Expected first Expand a->b"),
                    }
                }
                _ => panic!("Expected second Expand b->c at top of input"),
            },
            _ => panic!("Expected Project at top level"),
        }
    }

    #[test]
    fn test_fixed_length_variable_path_is_expand() {
        let query_text = "MATCH (a:Person)-[:KNOWS*1..1]->(b:Person) RETURN b.name";

        let ast = parse_cypher_query(query_text).unwrap();
        let config = GraphConfig::default();
        let mut planner = LogicalPlanner::new(&config);
        let logical_plan = planner.plan(&ast).unwrap();

        match &logical_plan {
            LogicalOperator::Project { input, .. } => match input.as_ref() {
                LogicalOperator::Expand {
                    source_variable,
                    target_variable,
                    ..
                } => {
                    assert_eq!(source_variable, "a");
                    assert_eq!(target_variable, "b");
                }
                _ => panic!("Expected Expand for fixed-length *1..1"),
            },
            _ => panic!("Expected Project at top level"),
        }
    }

    #[test]
    fn test_distinct_and_order_limit_wrapping() {
        // DISTINCT should wrap Project with Distinct
        let q1 = "MATCH (n:Person) RETURN DISTINCT n.name";
        let ast1 = parse_cypher_query(q1).unwrap();
        let config = GraphConfig::default();
        let mut planner = LogicalPlanner::new(&config);
        let logical1 = planner.plan(&ast1).unwrap();
        match logical1 {
            LogicalOperator::Distinct { input } => match *input {
                LogicalOperator::Project { .. } => {}
                _ => panic!("Expected Project under Distinct"),
            },
            _ => panic!("Expected Distinct at top level"),
        }

        // ORDER BY + LIMIT should be Limit(Sort(Project(..)))
        let q2 = "MATCH (n:Person) RETURN n.name ORDER BY n.name LIMIT 10";
        let ast2 = parse_cypher_query(q2).unwrap();
        let mut planner2 = LogicalPlanner::new(&config);
        let logical2 = planner2.plan(&ast2).unwrap();
        match logical2 {
            LogicalOperator::Limit { input, count } => {
                assert_eq!(count, 10);
                match *input {
                    LogicalOperator::Sort { input: inner, .. } => match *inner {
                        LogicalOperator::Project { .. } => {}
                        _ => panic!("Expected Project under Sort"),
                    },
                    _ => panic!("Expected Sort under Limit"),
                }
            }
            _ => panic!("Expected Limit at top level"),
        }
    }

    #[test]
    fn test_order_skip_limit_wrapping() {
        // ORDER BY + SKIP + LIMIT should be Limit(Offset(Sort(Project(..))))
        let q = "MATCH (n:Person) RETURN n.name ORDER BY n.name SKIP 5 LIMIT 10";
        let ast = parse_cypher_query(q).unwrap();
        let config = GraphConfig::default();
        let mut planner = LogicalPlanner::new(&config);
        let logical = planner.plan(&ast).unwrap();
        match logical {
            LogicalOperator::Limit { input, count } => {
                assert_eq!(count, 10);
                match *input {
                    LogicalOperator::Offset {
                        input: inner,
                        offset,
                    } => {
                        assert_eq!(offset, 5);
                        match *inner {
                            LogicalOperator::Sort { input: inner2, .. } => match *inner2 {
                                LogicalOperator::Project { .. } => {}
                                _ => panic!("Expected Project under Sort"),
                            },
                            _ => panic!("Expected Sort under Offset"),
                        }
                    }
                    _ => panic!("Expected Offset under Limit"),
                }
            }
            _ => panic!("Expected Limit at top level"),
        }
    }

    #[test]
    fn test_skip_only_wrapping() {
        // SKIP only should be Offset(Project(..))
        let q = "MATCH (n:Person) RETURN n.name SKIP 3";
        let ast = parse_cypher_query(q).unwrap();
        let config = GraphConfig::default();
        let mut planner = LogicalPlanner::new(&config);
        let logical = planner.plan(&ast).unwrap();
        match logical {
            LogicalOperator::Offset { input, offset } => {
                assert_eq!(offset, 3);
                match *input {
                    LogicalOperator::Project { .. } => {}
                    _ => panic!("Expected Project under Offset"),
                }
            }
            _ => panic!("Expected Offset at top level"),
        }
    }

    #[test]
    fn test_relationship_properties_pushed_into_expand() {
        let q = "MATCH (a)-[:KNOWS {since: 2020}]->(b) RETURN b.name";
        let ast = parse_cypher_query(q).unwrap();
        let config = GraphConfig::default();
        let mut planner = LogicalPlanner::new(&config);
        let logical = planner.plan(&ast).unwrap();
        match logical {
            LogicalOperator::Project { input, .. } => match *input {
                LogicalOperator::Expand { properties, .. } => match properties.get("since") {
                    Some(PropertyValue::Integer(2020)) => {}
                    _ => panic!("Expected relationship property since=2020 in Expand"),
                },
                _ => panic!("Expected Expand under Project"),
            },
            _ => panic!("Expected Project at top level"),
        }
    }

    #[test]
    fn test_multiple_match_clauses_cross_join() {
        let q = "MATCH (a:Person) MATCH (b:Company) RETURN a.name, b.name";
        let ast = parse_cypher_query(q).unwrap();
        let config = GraphConfig::default();
        let mut planner = LogicalPlanner::new(&config);
        let logical = planner.plan(&ast).unwrap();
        match logical {
            LogicalOperator::Project { input, .. } => match *input {
                LogicalOperator::Join {
                    left,
                    right,
                    join_type,
                } => {
                    assert!(matches!(join_type, JoinType::Cross));
                    match (*left, *right) {
                        (
                            LogicalOperator::ScanByLabel {
                                variable: va,
                                label: la,
                                ..
                            },
                            LogicalOperator::ScanByLabel {
                                variable: vb,
                                label: lb,
                                ..
                            },
                        ) => {
                            assert_eq!(va, "a");
                            assert_eq!(la, "Person");
                            assert_eq!(vb, "b");
                            assert_eq!(lb, "Company");
                        }
                        _ => panic!("Expected two scans under Join"),
                    }
                }
                _ => panic!("Expected Join under Project"),
            },
            _ => panic!("Expected Project at top level"),
        }
    }

    #[test]
    fn test_same_type_hops_bind_distinct_relationships() {
        let config = GraphConfig::builder()
            .node_table("P", "id")
            .rel_table("R", "P", "P", "src", "dst")
            .rel_table("S", "P", "P", "src", "dst")
            .build()
            .unwrap();
        let filtered = |q: &str| {
            let logical = LogicalPlanner::new(&config)
                .plan(&parse_cypher_query(q).unwrap())
                .unwrap();
            let LogicalOperator::Project { input, .. } = logical else {
                panic!("Expected Project at top level");
            };
            match *input {
                LogicalOperator::Filter { predicate, .. } => Some(predicate),
                _ => None,
            }
        };
        assert_eq!(
            filtered("MATCH (a:P)-[:R]->(b:P)<-[:R]-(c:P) RETURN a"),
            Some(BooleanExpression::Not(Box::new(
                BooleanExpression::Comparison {
                    left: ValueExpression::Variable(format!(
                        "{}0",
                        crate::path_value::EDGE_OCCURRENCE_PREFIX
                    )),
                    operator: ComparisonOperator::Equal,
                    right: ValueExpression::Variable(format!(
                        "{}1",
                        crate::path_value::EDGE_OCCURRENCE_PREFIX
                    )),
                }
            )))
        );
        // Anonymous endpoints still produce an edge-occurrence inequality.
        assert!(filtered("MATCH (a:P)-[:R]->(:P)<-[:R]-(c:P) RETURN a").is_some());
        // Different types, one shared variable, or separate MATCH clauses never collide.
        assert_eq!(
            filtered("MATCH (a:P)-[:R]->(b:P)<-[:S]-(c:P) RETURN a"),
            None
        );
        assert_eq!(
            filtered("MATCH (a:P)-[r:R]->(b:P), (c:P)-[r:R]->(d:P) RETURN a"),
            None
        );
        // Case-insensitive reuse never emits NOT (occ = occ).
        assert_eq!(
            filtered("MATCH (a:P)-[r:R]->(b:P), (c:P)-[R:R]->(d:P) RETURN a"),
            None
        );
        // Reused variable colliding with a third hop emits a single NOT (occ0 = occ1).
        assert!(matches!(
            filtered("MATCH (a:P)-[r:R]->(b:P), (b)-[r:R]->(c:P), (c)-[:R]->(d:P) RETURN a"),
            Some(BooleanExpression::Not(_))
        ));
        assert_eq!(
            filtered("MATCH (a:P)-[:R]->(b:P) MATCH (c:P)-[:R]->(b) RETURN a"),
            None
        );
    }

    #[test]
    fn test_variable_only_node_default_label() {
        let q = "MATCH (x) RETURN x.name";
        let ast = parse_cypher_query(q).unwrap();
        let config = GraphConfig::default();
        let mut planner = LogicalPlanner::new(&config);
        let logical = planner.plan(&ast).unwrap();
        match logical {
            LogicalOperator::Project { input, .. } => match *input {
                LogicalOperator::ScanByLabel {
                    variable, label, ..
                } => {
                    assert_eq!(variable, "x");
                    assert_eq!(label, "Node");
                }
                _ => panic!("Expected ScanByLabel under Project"),
            },
            _ => panic!("Expected Project at top level"),
        }
    }

    #[test]
    fn test_multi_label_node_is_a_union_of_its_labels() {
        // Upstream silently scanned only the first label.
        let q = "MATCH (n:Person:Employee) RETURN n.name";
        let ast = parse_cypher_query(q).unwrap();
        let config = GraphConfig::default();
        let mut planner = LogicalPlanner::new(&config);
        let logical = planner.plan(&ast).unwrap();
        let LogicalOperator::Project { input, .. } = logical else {
            panic!("Expected Project at top level");
        };
        let LogicalOperator::Union { inputs } = *input else {
            panic!("Expected Union under Project");
        };
        let labels: Vec<_> = inputs
            .iter()
            .map(|op| match op {
                LogicalOperator::ScanByLabel { label, .. } => label.as_str(),
                other => panic!("Expected ScanByLabel, got {other:?}"),
            })
            .collect();
        assert_eq!(labels, ["Person", "Employee"]);
    }

    #[test]
    fn test_open_ended_and_partial_var_length_ranges() {
        // * (unbounded)
        let q1 = "MATCH (a)-[:R*]->(b:Node) RETURN b.name";
        let ast1 = parse_cypher_query(q1).unwrap();
        let config = GraphConfig::default();
        let mut planner1 = LogicalPlanner::new(&config);
        let plan1 = planner1.plan(&ast1).unwrap();
        match plan1 {
            LogicalOperator::Project { input, .. } => match *input {
                LogicalOperator::VariableLengthExpand {
                    min_length,
                    max_length,
                    ..
                } => {
                    assert_eq!(min_length, None);
                    assert_eq!(max_length, None);
                }
                _ => panic!("Expected VariableLengthExpand for *"),
            },
            _ => panic!("Expected Project at top level"),
        }

        // *2.. (min only)
        let q2 = "MATCH (a)-[:R*2..]->(b) RETURN b.name";
        let ast2 = parse_cypher_query(q2).unwrap();
        let mut planner2 = LogicalPlanner::new(&config);
        let plan2 = planner2.plan(&ast2).unwrap();
        match plan2 {
            LogicalOperator::Project { input, .. } => match *input {
                LogicalOperator::VariableLengthExpand {
                    min_length,
                    max_length,
                    ..
                } => {
                    assert_eq!(min_length, Some(2));
                    assert_eq!(max_length, None);
                }
                _ => panic!("Expected VariableLengthExpand for *2.."),
            },
            _ => panic!("Expected Project at top level"),
        }

        // *..3 (max only)
        let q3 = "MATCH (a)-[:R*..3]->(b) RETURN b.name";
        let ast3 = parse_cypher_query(q3).unwrap();
        let mut planner3 = LogicalPlanner::new(&config);
        let plan3 = planner3.plan(&ast3).unwrap();
        match plan3 {
            LogicalOperator::Project { input, .. } => match *input {
                LogicalOperator::VariableLengthExpand {
                    min_length,
                    max_length,
                    ..
                } => {
                    assert_eq!(min_length, None);
                    assert_eq!(max_length, Some(3));
                }
                _ => panic!("Expected VariableLengthExpand for *..3"),
            },
            _ => panic!("Expected Project at top level"),
        }
    }

    #[test]
    fn test_variable_reuse_across_patterns() {
        let query_text =
            "MATCH (a:Person)-[:KNOWS]->(shared:Person), (shared)-[:KNOWS]->(b:Person) RETURN b.name";

        let ast = parse_cypher_query(query_text).unwrap();
        let config = GraphConfig::default();
        let mut planner = LogicalPlanner::new(&config);
        let logical_plan = planner.plan(&ast).unwrap();

        // Expect: Project { Filter(distinct KNOWS) { Expand(shared->b) { Expand(a->shared) } } }
        let LogicalOperator::Project { input, .. } = &logical_plan else {
            panic!("Expected Project at top level");
        };
        let LogicalOperator::Filter { input, .. } = input.as_ref() else {
            panic!("Expected relationship uniqueness Filter");
        };
        match input.as_ref() {
            LogicalOperator::Expand {
                input: inner,
                source_variable,
                target_variable,
                ..
            } => {
                assert_eq!(source_variable, "shared");
                assert_eq!(target_variable, "b");

                match inner.as_ref() {
                    LogicalOperator::Expand {
                        source_variable: first_src,
                        target_variable: first_dst,
                        ..
                    } => {
                        assert_eq!(first_src, "a");
                        assert_eq!(first_dst, "shared");
                    }
                    _ => panic!("Expected first Expand (a->shared)"),
                }
            }
            _ => panic!("Expected second Expand (shared->b)"),
        }
    }

    #[test]
    fn mismatched_endpoint_labels_plan_as_empty() {
        let works_at = |labelled: bool| {
            let mapping =
                crate::config::RelationshipMapping::new("WORKS_AT", "person_id", "company_id");
            GraphConfig::builder()
                .node_table("Person", "id")
                .node_table("Company", "id")
                .node_table("City", "id")
                .with_relationship_mapping(if labelled {
                    mapping.with_endpoints("Person", "Company")
                } else {
                    mapping
                })
                .build()
                .unwrap()
        };
        for (pattern, empty) in [
            ("(x:City)-[:WORKS_AT]->(c:Company)", true),
            ("(x:Person)-[:WORKS_AT]->(c:City)", true),
            ("(x:Company)<-[:WORKS_AT]-(c:City)", true),
            ("(x:City)-[:WORKS_AT]-(c:Company)", true),
            ("(x:City)-[:WORKS_AT*1..2]->(c:Company)", true),
            ("(x:City)-[:WORKS_AT*0..2]->(c:City)", false),
            ("(x:Person)-[:WORKS_AT]->(c:Company)", false),
        ] {
            let query = parse_cypher_query(&format!("MATCH {pattern} RETURN x.name, c.name"));
            let query = query.unwrap();
            for labelled in [true, false] {
                let config = works_at(labelled);
                let plan = LogicalPlanner::new(&config).plan(&query).unwrap();
                let LogicalOperator::Project { input, .. } = plan else {
                    panic!("expected projection");
                };
                assert_eq!(
                    matches!(*input, LogicalOperator::Empty { .. }),
                    empty && labelled,
                    "{pattern}, endpoint labels: {labelled}"
                );
            }
        }
    }

    #[test]
    fn test_variable_reuse_with_conflicting_labels() {
        let config = GraphConfig::default();
        for query in [
            "MATCH (a:Person)-[:KNOWS]->(shared:Person), (shared:Company)-[:EMPLOYS]->(b:Person) RETURN b.name",
            "MATCH (shared:Person) MATCH (shared:Company)-[:A|B*1..2]-(b:Company) RETURN b.name",
        ] {
            let ast = parse_cypher_query(query).unwrap();
            let err = LogicalPlanner::new(&config).plan(&ast).unwrap_err();
            assert!(
                err.to_string().contains(
                    "Variable 'shared' already has label 'Person', cannot redefine as 'Company'"
                ),
                "Expected label conflict for {query}, got: {err}"
            );
        }
    }

    #[test]
    fn test_return_node_variable() {
        let query_text = "MATCH (a:Person) RETURN a";

        let ast = parse_cypher_query(query_text).unwrap();
        let config = GraphConfig::builder()
            .with_node_mapping(NodeMapping {
                label: "Person".to_string(),
                id_field: "id".to_string(),
                property_fields: vec!["name".to_string(), "age".to_string()],
                filter_conditions: None,
            })
            .build()
            .unwrap();
        let mut planner = LogicalPlanner::new(&config);
        let logical_plan = planner.plan(&ast).unwrap();

        match &logical_plan {
            LogicalOperator::Project { projections, .. } => {
                assert_eq!(projections.len(), 3);
                match &projections[0].expression {
                    ValueExpression::Property(prop_ref) => {
                        assert_eq!(prop_ref.variable, "a");
                        assert_eq!(prop_ref.property, "id");
                    }
                    _ => panic!("Expected property reference for a.id"),
                }
                match &projections[1].expression {
                    ValueExpression::Property(prop_ref) => {
                        assert_eq!(prop_ref.variable, "a");
                        assert_eq!(prop_ref.property, "name");
                    }
                    _ => panic!("Expected property reference for a.name"),
                }
                match &projections[2].expression {
                    ValueExpression::Property(prop_ref) => {
                        assert_eq!(prop_ref.variable, "a");
                        assert_eq!(prop_ref.property, "age");
                    }
                    _ => panic!("Expected property reference for a.age"),
                }
            }
            _ => panic!("Expected Project at the top level"),
        }
    }

    #[test]
    fn test_return_node_variable_with_alias() {
        let query_text = "MATCH (a:Person) RETURN a AS b";

        let ast = parse_cypher_query(query_text).unwrap();
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .build()
            .unwrap();
        let mut planner = LogicalPlanner::new(&config);
        let logical_plan = planner.plan(&ast).unwrap();

        match &logical_plan {
            LogicalOperator::Project { projections, .. } => {
                assert_eq!(projections.len(), 1);
                match &projections[0].expression {
                    ValueExpression::Property(prop_ref) => {
                        assert_eq!(prop_ref.variable, "a");
                        assert_eq!(prop_ref.property, "id");
                    }
                    _ => panic!("Expected property reference for a.id"),
                }
                match &projections[0].alias {
                    Some(alias) => assert_eq!(alias, "b.id"),
                    None => panic!("Expected alias for a.id as b.id"),
                }
            }
            _ => panic!("Expected Project at the top level"),
        }
    }

    #[test]
    fn test_return_node_variable_no_label() {
        let query_text = "MATCH (a:Person) RETURN a";

        let ast = parse_cypher_query(query_text).unwrap();
        let config = GraphConfig::default();
        let mut planner = LogicalPlanner::new(&config);
        let err = planner.plan(&ast).unwrap_err();
        let err_msg = err.to_string();

        assert!(
            err_msg.contains("Node label 'Person' doesn't exist"),
            "Expected error about missing label 'Person', got: {}",
            err_msg
        );
    }

    #[test]
    fn test_return_unlabeled_node_asks_for_label() {
        let ast = parse_cypher_query("MATCH (n) RETURN n").unwrap();
        let config = GraphConfig::default();
        let err = LogicalPlanner::new(&config).plan(&ast).unwrap_err();
        assert!(
            err.to_string().contains("A node pattern has no label"),
            "got: {err}"
        );
    }

    /// Relationship types of the Expands under `op`, innermost (first executed) first.
    fn expand_order(op: &LogicalOperator, out: &mut Vec<String>) {
        match op {
            LogicalOperator::Expand {
                input,
                relationship_types,
                ..
            } => {
                expand_order(input, out);
                out.push(relationship_types[0].clone());
            }
            LogicalOperator::Filter { input, .. }
            | LogicalOperator::Project { input, .. }
            | LogicalOperator::Distinct { input }
            | LogicalOperator::OptionalEdgeSeed { input, .. }
            | LogicalOperator::Sort { input, .. }
            | LogicalOperator::Limit { input, .. }
            | LogicalOperator::Offset { input, .. } => expand_order(input, out),
            LogicalOperator::OptionalMatch { optional, .. } => expand_order(optional, out),
            _ => {}
        }
    }

    #[test]
    fn undirected_alternation_plans_one_inventory_without_a_path_variable() {
        let config = GraphConfig::builder()
            .node_table("N", "id")
            .rel_table("A", "N", "N", "src", "dst")
            .rel_table("B", "N", "N", "src", "dst")
            .build()
            .unwrap();
        let ast = parse_cypher_query("MATCH (s:N)-[:A|B*1..3]-(q:N) RETURN q.id").unwrap();
        let plan = LogicalPlanner::new(&config).plan(&ast).unwrap();
        let LogicalOperator::Project { input, .. } = plan else {
            panic!("expected projection");
        };
        assert!(
            matches!(*input, LogicalOperator::PathMatch { path, .. } if path.variable.is_none())
        );
    }

    /// The relationship condition of the first PathMatch in a plan, as DataFusion shows it.
    fn path_relationship_condition(query: &str) -> Option<String> {
        fn find(plan: &LogicalOperator) -> Option<&Option<BooleanExpression>> {
            match plan {
                LogicalOperator::PathMatch {
                    relationship_condition,
                    ..
                } => Some(relationship_condition),
                LogicalOperator::Project { input, .. } | LogicalOperator::Filter { input, .. } => {
                    find(input)
                }
                _ => None,
            }
        }
        let config = GraphConfig::builder()
            .node_table("N", "id")
            .rel_table("R", "N", "N", "src", "dst")
            .build()
            .unwrap();
        let plan = LogicalPlanner::new(&config)
            .plan(&parse_cypher_query(query).unwrap())
            .unwrap();
        find(&plan)
            .expect("a path match")
            .as_ref()
            .map(|c| crate::datafusion_planner::expression::to_df_boolean_expr(c).to_string())
    }

    #[test]
    fn all_and_none_relationship_conditions_filter_each_path_edge() {
        let condition = path_relationship_condition(
            "MATCH p = (a:N {id: 0})-[:R*1..3]->(b:N) \
             WHERE a.id = 0 AND all(r IN relationships(p) WHERE r.day >= 5 AND (r.kind IN ['x', $k] OR r.ok)) \
             AND none(r IN relationships(p) WHERE r.w > 1) \
             RETURN count(*)",
        );
        assert_eq!(
            condition.as_deref(),
            Some(
                "day >= Int64(5) AND (kind IN ([Utf8(\"x\"), $k]) OR ok = Boolean(true)) \
                 AND NOT w > Int64(1)"
            )
        );
    }

    #[test]
    fn shortest_path_filters_before_choosing_the_path() {
        let condition = path_relationship_condition(
            "MATCH p = shortestPath((a:N {id: 1})-[:R*]->(b:N {id: 3})) WHERE all(e IN relationships(p) WHERE e.day > 5) RETURN relationships(p)",
        );
        assert_eq!(condition.as_deref(), Some("day > Int64(5)"));
    }

    #[test]
    fn shortest_path_keeps_only_unbound_conjuncts() {
        let mut query = parse_cypher_query(
            "MATCH p = shortestPath((a:N)-[:R*]->(b:N)) \
             WHERE a.id = 1 AND all(e IN relationships(p) WHERE e.day > 5) \
             AND b.id = 3 AND none(e IN relationships(p) WHERE e.day > 8) RETURN length(p)",
        )
        .unwrap();
        bind_shortest_filters(&mut query);
        let remaining = query.where_clause.unwrap();
        let expected =
            parse_cypher_query("MATCH (a:N), (b:N) WHERE a.id = 1 AND b.id = 3 RETURN a.id")
                .unwrap();
        assert_eq!(
            remaining.expression,
            expected.where_clause.unwrap().expression
        );
    }

    #[test]
    fn other_path_predicates_leave_the_relationships_unfiltered() {
        for predicate in [
            "any(r IN relationships(p) WHERE r.day = 5)",
            "single(r IN relationships(p) WHERE r.day = 5)",
            "all(r IN relationships(p) WHERE r.day = 5) OR a.id = 1",
            "NOT all(r IN relationships(p) WHERE r.day = 5)",
            "all(r IN relationships(p) WHERE r.day = a.id)",
            "all(r IN relationships(p) WHERE r IS NOT NULL)",
            "all(r IN nodes(p) WHERE r.day = 5)",
        ] {
            let condition = path_relationship_condition(&format!(
                "MATCH p = (a:N)-[:R*1..3]->(b:N) WHERE {predicate} RETURN count(*)"
            ));
            assert_eq!(condition, None, "{predicate}");
        }
    }

    #[test]
    fn continued_path_starts_from_the_bound_end_with_smaller_fan_out() {
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .node_table("Post", "id")
            .node_table("Forum", "id")
            .rel_table("postHasCreator", "Post", "Person", "src", "dst")
            .rel_table("containerOf", "Forum", "Post", "src", "dst")
            .build()
            .unwrap();
        let q = "MATCH (friend:Person), (forum:Forum) WITH friend, forum \
                 OPTIONAL MATCH (friend)<-[:postHasCreator]-(post:Post)<-[:containerOf]-(forum) \
                 RETURN count(post.id) AS n";
        let ast = parse_cypher_query(q).unwrap();
        let first_hop = |creator_in: f64, container_out: f64| {
            let fan_out: FanOut = [
                (("posthascreator".to_string(), false), creator_in),
                (("posthascreator".to_string(), true), 1.0),
                (("containerof".to_string(), true), container_out),
                (("containerof".to_string(), false), 1.0),
            ]
            .into_iter()
            .collect();
            let plan = LogicalPlanner::new(&config)
                .with_fan_out(Some(&fan_out))
                .plan(&ast)
                .unwrap();
            let mut order = Vec::new();
            expand_order(&plan, &mut order);
            order[0].clone()
        };
        // Forums hold ~11 posts, people create ~100: start from the forum.
        assert_eq!(first_hop(100.0, 11.0), "containerOf");
        // The other way round keeps the written order.
        assert_eq!(first_hop(11.0, 100.0), "postHasCreator");
    }

    #[test]
    fn continued_path_bound_only_at_its_far_end_starts_there() {
        // After `WITH DISTINCT b`, `a` is a new variable: expansion must start from `b`.
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .rel_table("KNOWS", "Person", "Person", "src", "dst")
            .build()
            .unwrap();
        let q = "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH DISTINCT b \
                 MATCH (a:Person)-[:KNOWS]->(b) RETURN a.id, b.id";
        let plan = LogicalPlanner::new(&config)
            .plan(&parse_cypher_query(q).unwrap())
            .unwrap();
        let text = format!("{plan:?}");
        let last_expand = text.rfind("Expand {").unwrap();
        assert!(
            text[last_expand..].contains("source_variable: \"b\""),
            "{plan:#?}"
        );
    }

    fn computer_plan(query: &str) -> LogicalOperator {
        let config = GraphConfig::builder()
            .node_table("Computer", "host_id")
            .rel_table("AUTH", "Computer", "Computer", "src", "dst")
            .build()
            .unwrap();
        LogicalPlanner::new(&config)
            .plan(&parse_cypher_query(query).unwrap())
            .unwrap()
    }

    /// The variable a plan's traversal starts from, and whether its scan is narrowed by
    /// inline properties or a filter directly on it.
    fn start_scan(plan: &LogicalOperator) -> (String, bool) {
        match plan {
            LogicalOperator::ScanByLabel {
                variable,
                properties,
                ..
            } => (variable.clone(), !properties.is_empty()),
            LogicalOperator::Filter { input, .. } => match input.as_ref() {
                LogicalOperator::ScanByLabel { variable, .. } => (variable.clone(), true),
                other => start_scan(other),
            },
            LogicalOperator::Project { input, .. }
            | LogicalOperator::PathMatch { input, .. }
            | LogicalOperator::Expand { input, .. }
            | LogicalOperator::VariableLengthExpand { input, .. } => start_scan(input),
            LogicalOperator::OptionalMatch {
                input, optional, ..
            } => match input.as_ref() {
                LogicalOperator::SingleRow => start_scan(optional),
                _ => start_scan(input),
            },
            other => panic!("unexpected operator {other:?}"),
        }
    }

    #[test]
    fn unfiltered_fixed_trail_starts_at_the_cheaper_end() {
        let config = GraphConfig::builder()
            .node_table("N", "id")
            .rel_table("S", "N", "N", "src", "dst")
            .rel_table("T", "N", "N", "src", "dst")
            .build()
            .unwrap();
        let start = |pattern: &str,
                     fan: &FanOut,
                     coverage: Option<&FanOut>,
                     rows: Option<&HashMap<String, usize>>| {
            let ast = parse_cypher_query(&format!("{pattern} RETURN a.id")).unwrap();
            let plan = LogicalPlanner::new(&config)
                .with_fan_out(Some(fan))
                .with_coverage(coverage)
                .with_node_rows(rows)
                .plan(&ast)
                .unwrap();
            start_scan(&plan).0
        };
        let forward = "MATCH (a:N)-[:S]->(b:N)-[:S]->(c:N)-[:T]->(d:N)";
        let reverse = "MATCH (d:N)<-[:T]-(c:N)<-[:S]-(b:N)<-[:S]-(a:N)";
        let rows = [("n".into(), 100)].into();
        let mut fan = [
            (("s".into(), true), 1.0),
            (("s".into(), false), 1.0),
            (("t".into(), false), 12.0),
            (("t".into(), true), 12.0),
        ]
        .into();
        assert_eq!(start(forward, &fan, None, Some(&rows)), "a");
        assert_eq!(start(reverse, &fan, None, Some(&rows)), "a");
        assert_eq!(
            start(
                &format!("{reverse} WHERE d.id = 1"),
                &fan,
                None,
                Some(&rows)
            ),
            "d"
        );
        let anchored = format!("{reverse} WHERE d.id = 1");
        let local = start(
            &format!("{anchored} OPTIONAL MATCH (a)-[:T]->(e:N)"),
            &fan,
            None,
            Some(&rows),
        );
        let optional = start(&format!("OPTIONAL {anchored}"), &fan, None, Some(&rows));
        assert_eq!((local.as_str(), optional.as_str()), ("d", "d"));
        assert_eq!(
            start(
                &format!("{reverse} WITH a, d WHERE d.id = 1"),
                &fan,
                None,
                Some(&rows)
            ),
            "d"
        );
        assert_eq!(start(reverse, &fan, None, None), "d");
        fan.remove(&("s".into(), true));
        assert_eq!(start(reverse, &fan, None, Some(&rows)), "d");
        fan.insert(("s".into(), true), 1.0);
        fan.insert(("t".into(), false), 1.0);
        assert_eq!(start(reverse, &fan, None, Some(&rows)), "d"); // Tie.

        // First-hop coverage breaks a conditional fan-out tie, without applying to hop 2.
        let coverage: FanOut = [(("s".into(), true), 0.2), (("t".into(), false), 1.0)].into();
        assert_eq!(start(reverse, &fan, Some(&coverage), Some(&rows)), "a");
        fan.insert(("s".into(), true), 2.0);
        fan.insert(("s".into(), false), 2.0);
        let coverage: FanOut = [(("s".into(), true), 0.5), (("t".into(), false), 1.0)].into();
        assert_eq!(start(reverse, &fan, Some(&coverage), Some(&rows)), "d"); // Tie after hop 1.
    }

    /// The same anchored path, written eight ways, starts at the anchor every time.
    #[test]
    fn anchored_paths_start_at_the_anchor_however_written() {
        let pattern = "(c:Computer{start})-[:AUTH*1..2]->(d:Computer{end})";
        for named in [false, true] {
            for (anchor, start, end, filter) in [
                ("c", " {host_id: 7}", "", ""),
                ("c", "", "", " WHERE c.host_id = 7"),
                ("d", "", " {host_id: 7}", ""),
                ("d", "", "", " WHERE d.host_id = 7"),
            ] {
                // `count(p)` reads the path, so it stays named.
                let query = format!(
                    "MATCH {}{}{filter} RETURN count({}) AS n",
                    if named { "p = " } else { "" },
                    pattern.replace("{start}", start).replace("{end}", end),
                    if named { "p" } else { "*" },
                );
                let plan = computer_plan(&query);
                let (variable, narrowed) = start_scan(&plan);
                assert_eq!(variable, anchor, "{query}");
                // Unnamed hops let DataFusion push the WHERE down; PathMatch does not.
                assert!(narrowed || !named, "{query}");
                let reversed = format!("{plan:?}").contains("reversed: true");
                assert_eq!(reversed, named && anchor == "d", "{query}");
            }
        }
    }

    /// Conjuncts that read more than the start node, or hold a pattern, stay above.
    #[test]
    fn named_path_start_filter_keeps_only_start_conjuncts() {
        let plan = computer_plan(
            "MATCH p = (c:Computer)-[:AUTH*1..2]->(d:Computer) \
             WHERE c.host_id = 7 AND c.host_id < d.host_id AND (c)-[:AUTH]->(:Computer) \
             RETURN count(p) AS n",
        );
        fn scan_has_only_start_host_id(plan: &LogicalOperator) -> bool {
            match plan {
                LogicalOperator::ScanByLabel { properties, .. } => {
                    properties.get("host_id") == Some(&PropertyValue::Integer(7))
                }
                LogicalOperator::Filter { input, predicate }
                    if matches!(input.as_ref(), LogicalOperator::ScanByLabel { .. }) =>
                {
                    let text = format!("{predicate:?}");
                    text.contains("host_id")
                        && !text.contains("\"d\"")
                        && !text.contains("PatternExists")
                }
                LogicalOperator::Filter { input, .. }
                | LogicalOperator::Project { input, .. }
                | LogicalOperator::PathMatch { input, .. }
                | LogicalOperator::PathExists { input, .. } => scan_has_only_start_host_id(input),
                other => panic!("unexpected operator {other:?}"),
            }
        }
        assert!(scan_has_only_start_host_id(&plan), "{plan:?}");
    }

    /// A MATCH after WITH uses the stage's WHERE to choose its start, as the first does.
    #[test]
    fn match_after_with_uses_its_where_to_choose_the_start() {
        for (path, read, expected) in [
            ("p = ", "p", "reversed: true"),
            ("", "*", "source_variable: \"d\""),
        ] {
            let query = format!(
                "MATCH (x:Computer {{host_id: 1}}) WITH x \
                 MATCH {path}(c:Computer)-[:AUTH*1..2]->(d:Computer) WHERE d.host_id = 7 \
                 RETURN x.host_id, count({read}) AS n"
            );
            let plan = format!("{:?}", computer_plan(&query));
            assert!(plan.contains(expected), "{query}: {plan}");
        }
    }

    /// A path name nothing reads is dropped, so the path plans as the unnamed pattern;
    /// any read of it, in this scope only, keeps the path value.
    #[test]
    fn unread_path_names_plan_as_the_unnamed_pattern() {
        let path = "(c:Computer {host_id: 7})-[:AUTH*1..2]->(d:Computer)";
        let unnamed = format!(
            "{:?}",
            computer_plan(&format!("MATCH {path} RETURN count(*)"))
        );
        for (query, named) in [
            (format!("MATCH p = {path} RETURN count(*)"), false),
            (format!("MATCH p = {path} RETURN d.host_id"), false),
            (format!("MATCH p = {path} RETURN p"), true),
            (format!("MATCH p = {path} WHERE length(p) = 2 RETURN count(*)"), true),
            (format!("MATCH p = {path} WITH p RETURN count(*)"), true),
            (format!("MATCH p = {path} WITH d MATCH (d)-[:AUTH]->(e:Computer) RETURN count(*)"), false),
            // A string literal equal to the path name is not a variable read, so the path drops its name.
            (format!("MATCH p = {path} WHERE d.name = 'p' RETURN count(*)"), false),
            // Correlated reads inside projected EXISTS and CASE WHEN EXISTS keep the path name.
            (
                format!(
                    "MATCH p = {path} \
                     RETURN EXISTS {{ MATCH (d)-[:AUTH]->(e:Computer) WHERE length(p) = 1 }} AS v"
                ),
                true,
            ),
            (
                format!(
                    "MATCH p = {path} \
                     RETURN CASE WHEN EXISTS {{ MATCH (d)-[:AUTH]->(e:Computer) WHERE length(p) = 1 }} \
                     THEN 1 ELSE 0 END AS v"
                ),
                true,
            ),
            // Overlapping relationship segments keep the identity-aware route so parallel edges stay distinct.
            (
                "MATCH p = (c:Computer)-[:AUTH]->(d:Computer)<-[:AUTH]-(c) RETURN count(*)"
                    .to_string(),
                true,
            ),
            // Each UNION branch is its own scope.
            (
                format!("MATCH p = {path} RETURN 1 AS x UNION ALL MATCH p = {path} RETURN length(p) AS x"),
                true,
            ),
        ] {
            let plan = format!("{:?}", computer_plan(&query));
            assert_eq!(plan.contains("PathMatch"), named, "{query}: {plan}");
        }
        let plan = format!(
            "{:?}",
            computer_plan(&format!("MATCH p = {path} RETURN count(*)"))
        );
        assert_eq!(plan, unnamed);
        // Only the branch that reads its path keeps it.
        let union = format!(
            "MATCH p = {path} RETURN 1 AS x UNION ALL MATCH p = {path} RETURN length(p) AS x"
        );
        assert_eq!(
            format!("{:?}", computer_plan(&union))
                .matches("PathMatch")
                .count(),
            1
        );
    }

    /// An untyped relationship plans as typed alternation, unless the query reads a node
    /// or relationship whole or a configured type has no endpoint labels.
    #[test]
    fn untyped_relationships_plan_as_typed_alternation() {
        let labeled = GraphConfig::builder()
            .node_table("A", "id")
            .node_table("B", "id")
            .rel_table("T", "A", "A", "src", "dst")
            .rel_table("L", "A", "B", "src", "dst")
            .build()
            .unwrap();
        let unlabeled = GraphConfig::builder()
            .node_table("A", "id")
            .rel_table("T", "A", "A", "src", "dst")
            .with_relationship_mapping(crate::config::RelationshipMapping::new("U", "src", "dst"))
            .build()
            .unwrap();
        let plan = |config: &GraphConfig, query: &str| {
            let query = parse_cypher_query(query).unwrap();
            format!("{:?}", LogicalPlanner::new(config).plan(&query).unwrap())
        };
        for (config, query, records) in [
            (&labeled, "MATCH (a:A)-[r]->(b) RETURN a.id, b.id", false),
            (&labeled, "MATCH (a:A)-[r]->(b) RETURN type(r)", false),
            (&labeled, "MATCH (a:A)-[r]->(b) RETURN labels(r)", false),
            (
                &labeled,
                "MATCH (a:A)-[r:T]->(b) WITH a,r MATCH (a)-[r]->(c) RETURN c.id",
                false,
            ),
            (
                &labeled,
                "MATCH (a:A)-[r:T]->(b) WITH a,r AS R MATCH (a)-[R]->(c) RETURN c.id",
                false,
            ),
            (
                &labeled,
                "MATCH (a:A)-[r:T]->(b) WITH a MATCH (a)-[r]->(c) RETURN r",
                true,
            ),
            (
                &labeled,
                "MATCH (:A)-[r]->(:A)<-[:T*1..2]-(c:A) RETURN c.id, type(r)",
                true,
            ),
            (
                &labeled,
                "MATCH (:A)-[r]->(b:A) MATCH (b)<-[:T*1..2]-(c:A) RETURN c.id, type(r)",
                false,
            ),
            (&labeled, "MATCH (a)-[]-(b:B) RETURN a.id", false),
            (
                &labeled,
                "MATCH (:A)-[r:T]->(:A)<-[:T*1..2]-(c:A) MATCH (c)-[s]->(d:A) RETURN c.id, d.id",
                false,
            ),
            (
                &labeled,
                "MATCH (:A)-[r:T]->(:A)<-[:T*1..2]-(c:A) MATCH (c)-[s]->(d:A) RETURN type(s)",
                true,
            ),
            (&labeled, "MATCH (a:A)-[]->(b) RETURN b", true),
            (&labeled, "MATCH (a:A)-[r]->(b) RETURN r", true),
            (&labeled, "MATCH (a:A)-[r]->(b) RETURN type(r), R", true),
            (&labeled, "MATCH (a:A)-[*1..2]->(b) RETURN b.id", true),
            (&unlabeled, "MATCH (a:A)-[r]->(b:A) RETURN a.id", true),
            (&unlabeled, "MATCH (a:A)-[r]->(b:A) RETURN labels(r)", true),
        ] {
            let plan = plan(config, query);
            assert_eq!(plan.contains("PathMatch"), records, "{query}: {plan}");
        }
    }

    #[test]
    fn reorder_match_clauses_applies_folded_props_to_binding_mention() {
        let ast = parse_cypher_query(
            "MATCH (x:Person {id: 1}) MATCH (a:Person)-[:R]->(b:Person) MATCH (x)-[:R]->(c:Person) RETURN a, c",
        )
        .unwrap();
        let reordered = reorder_match_clauses(&ast.reading_clauses, None);
        assert_eq!(reordered.len(), 2);
        let GraphPattern::Path(first) = &reordered[0].patterns[0] else {
            panic!("expected path clause first");
        };
        assert_eq!(first.start_node.variable.as_deref(), Some("x"));
        assert_eq!(first.start_node.labels, vec!["Person".to_string()]);
        assert!(
            first.start_node.properties.contains_key("id"),
            "folded id must land on the binding mention after reordering"
        );
    }

    #[test]
    fn promote_pk_equalities_skips_variable_shared_across_match_clauses() {
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .rel_table("R", "Person", "Person", "src", "dst")
            .build()
            .unwrap();
        let ast = parse_cypher_query(
            "MATCH (x:Person) MATCH (y:Person)-[:R]->(X) WHERE x.id = 1 RETURN y",
        )
        .unwrap();
        assert!(
            promote_pk_equalities(
                &ast.reading_clauses,
                ast.where_clause.as_ref().map(|w| &w.expression),
                &config,
            )
            .is_none(),
            "shared variable across non-optional MATCH clauses must stay in WHERE"
        );
        // Full planning must succeed without a reused-variable target-property error.
        LogicalPlanner::new(&config).plan(&ast).unwrap();

        let single =
            parse_cypher_query("MATCH (x:Person)-[:R]->(y:Person) WHERE x.id = 1 RETURN y")
                .unwrap();
        let (clauses, residual) = promote_pk_equalities(
            &single.reading_clauses,
            single.where_clause.as_ref().map(|w| &w.expression),
            &config,
        )
        .expect("single-clause PK equality should be promoted");
        assert!(residual.is_none());
        let ReadingClause::Match(m) = &clauses[0] else {
            panic!("expected MATCH");
        };
        let GraphPattern::Path(p) = &m.patterns[0] else {
            panic!("expected path");
        };
        assert!(p.start_node.properties.contains_key("id"));
    }

    #[test]
    fn is_nullable_in_detects_optional_and_union_nullability() {
        let scan = |label: &str, variable: &str| LogicalOperator::ScanByLabel {
            variable: variable.to_string(),
            label: label.to_string(),
            properties: HashMap::new(),
        };
        let optional = LogicalOperator::OptionalMatch {
            input: Box::new(scan("Person", "p")),
            optional: Box::new(scan("Post", "x")),
            keys: vec!["p".to_string()],
        };
        assert!(!is_nullable_in(&optional, "p"));
        assert!(is_nullable_in(&optional, "x"));
        let left_join = LogicalOperator::Join {
            left: Box::new(scan("Person", "p")),
            right: Box::new(scan("Post", "x")),
            join_type: JoinType::Left,
        };
        assert!(!is_nullable_in(&left_join, "p"));
        assert!(is_nullable_in(&left_join, "x"));

        let right_join = LogicalOperator::Join {
            left: Box::new(scan("Person", "p")),
            right: Box::new(scan("Post", "x")),
            join_type: JoinType::Right,
        };
        assert!(is_nullable_in(&right_join, "p"));
        assert!(!is_nullable_in(&right_join, "x"));

        let full_join = LogicalOperator::Join {
            left: Box::new(scan("Person", "p")),
            right: Box::new(scan("Post", "x")),
            join_type: JoinType::Full,
        };
        assert!(is_nullable_in(&full_join, "p"));
        assert!(is_nullable_in(&full_join, "x"));

        let union = LogicalOperator::Union {
            inputs: vec![left_join, scan("Comment", "x")],
        };
        assert!(is_nullable_in(&union, "X"));
    }

    #[test]
    fn union_with_does_not_distribute_nullable_grouping_key() {
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .node_table("Post", "id")
            .node_table("Comment", "id")
            .rel_table("T1", "Person", "Post", "src", "dst")
            .rel_table("T2", "Person", "Comment", "src", "dst")
            .rel_table("HAS_POST", "Post", "Post", "src", "dst")
            .rel_table("HAS_COMMENT", "Comment", "Comment", "src", "dst")
            .build()
            .unwrap();
        let query = parse_cypher_query(
            "MATCH (p:Person)-[:T1|T2]->(q) \
             OPTIONAL MATCH (q)-[:HAS_POST|HAS_COMMENT]->(x) \
             WITH x, count(*) AS n \
             RETURN x.id, n",
        )
        .unwrap();
        let plan = LogicalPlanner::new(&config).plan(&query).unwrap();
        // Outer RETURN projection wraps the WITH aggregation, which must sit directly
        // above the Union so NULL groups merge across branches.
        let LogicalOperator::Project { input, .. } = &plan else {
            panic!("expected outer Project: {plan:?}");
        };
        let LogicalOperator::Project {
            input: with_input,
            projections,
        } = input.as_ref()
        else {
            panic!("expected WITH Project above Union: {plan:?}");
        };
        assert!(
            matches!(with_input.as_ref(), LogicalOperator::Union { .. }),
            "WITH must stay above Union for nullable grouping key: {plan:?}"
        );
        assert!(
            projections
                .iter()
                .any(|p| matches!(p.expression, ValueExpression::AggregateFunction { .. })),
            "expected aggregation in WITH projection: {projections:?}"
        );
    }

    #[test]
    fn rebind_mixed_label_variable_across_match_clauses() {
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .node_table("Post", "id")
            .node_table("Comment", "id")
            .node_table("Tag", "id")
            .rel_table_with_table(
                "HAS_CREATOR",
                "Post",
                "Person",
                "src",
                "dst",
                Some("post_creator".to_string()),
            )
            .rel_table_with_table(
                "HAS_CREATOR",
                "Comment",
                "Person",
                "src",
                "dst",
                Some("comment_creator".to_string()),
            )
            .rel_table_with_table(
                "HAS_TAG",
                "Post",
                "Tag",
                "src",
                "dst",
                Some("post_tag".to_string()),
            )
            .rel_table_with_table(
                "HAS_TAG",
                "Comment",
                "Tag",
                "src",
                "dst",
                Some("comment_tag".to_string()),
            )
            .build()
            .unwrap();
        let query = parse_cypher_query(
            "MATCH (p:Person)<-[:HAS_CREATOR]-(m:Post:Comment)-[:HAS_TAG]->(t1:Tag) \
             MATCH (m)-[:HAS_TAG]->(t2:Tag) \
             RETURN p.id, t1.id, t2.id",
        )
        .unwrap();
        let view = config.planning_view().unwrap();
        let query = crate::pattern_alternatives::split_pairs(&query, &config, &view).unwrap();
        let plan = LogicalPlanner::new(&view).plan(&query).unwrap();
        let LogicalOperator::Project { input, .. } = &plan else {
            panic!("expected outer Project: {plan:?}");
        };
        let LogicalOperator::Union { inputs } = input.as_ref() else {
            panic!("expected Union over Post and Comment branches: {plan:?}");
        };
        assert_eq!(inputs.len(), 2, "{plan:?}");
    }

    #[test]
    fn with_order_follows_only_the_projected_relationships() {
        for (list, suffix, comparison, expected) in [
            ("[e IN relationships(p) | e.day]", "", "<", true),
            ("relationships(p)", ".day", "<=", true),
            (
                "[e IN relationships(p) WHERE e.day > 0 | e.day]",
                "",
                "<",
                false,
            ),
            ("[e IN relationships(p) | e.day + 1]", "", "<", false),
        ] {
            for (src, dst) in [(" {host_id: 1}", ""), ("", " {host_id: 2}")] {
                let query = format!("MATCH p = (c:Computer{src})-[:AUTH*1..3]->(d:Computer{dst}) \
                    WHERE all(e IN relationships(p) WHERE e.day > 0) \
                    WITH p, {list} AS ts, [n IN nodes(p) | n.host_id] AS ids \
                    WHERE all(i IN range(0, size(ts) - 2) WHERE ts[i]{suffix} {comparison} ts[i+1]{suffix}) \
                    AND size(ids) > 1 RETURN length(p)");
                let plan = format!("{:?}", computer_plan(&query));
                assert_eq!(
                    plan.contains("step_order: Some"),
                    expected,
                    "{query}: {plan}"
                );
                assert_eq!(plan.contains("reversed: true"), !dst.is_empty(), "{query}");
                if expected {
                    assert_eq!(plan.contains("strict: true"), comparison == "<");
                    let limited = query.replace("AS ids WHERE", "AS ids LIMIT 1 WHERE");
                    assert!(!format!("{:?}", computer_plan(&limited)).contains("step_order: Some"));
                }
            }
        }
        let shortest = computer_plan(
            "MATCH (c:Computer {host_id: 1}), (d:Computer {host_id: 2}) \
            MATCH p = shortestPath((c)-[:AUTH*1..3]->(d)) \
            WITH p, [e IN relationships(p) | e.day] AS ts \
            WHERE all(i IN range(0, size(ts) - 2) WHERE ts[i] < ts[i+1]) RETURN length(p)",
        );
        assert!(!format!("{shortest:?}").contains("step_order: Some"));
    }

    #[test]
    fn path_step_order_extracts_monotonic_and_span_predicates() {
        let ast = parse_cypher_query(
            "MATCH p = (a:Account)-[:Transfer*2..4]->(b:Account) \
             WHERE all(e IN relationships(p) WHERE e.amount >= 15000.0) \
               AND all(i IN range(0, length(p) - 2) WHERE relationships(p)[i + 1].ts > relationships(p)[i].ts) \
               AND to_epoch_ms(relationships(p)[length(p) - 1].ts) - to_epoch_ms(relationships(p)[0].ts) < 86400000 \
             RETURN count(*) AS n",
        )
        .unwrap();
        let ReadingClause::Match(m) = &ast.reading_clauses[0] else {
            panic!("expected MATCH");
        };
        let GraphPattern::Path(path) = &m.patterns[0] else {
            panic!("expected Path");
        };
        let filter = &ast.where_clause.as_ref().unwrap().expression;
        let order = path_step_order(path, filter).expect("expected StepOrder");
        assert_eq!(order.column, "ts");
        assert!(order.ascending);
        assert!(order.strict);
        assert_eq!(order.max_span, Some((86_400_000, true, true)));

        // Descending inclusive without span bound.
        let desc_ast = parse_cypher_query(
            "MATCH p = (a:Account)-[:Transfer*2..3]->(b:Account) \
             WHERE all(i IN range(0, length(p) - 2) WHERE relationships(p)[i + 1].ts <= relationships(p)[i].ts) \
             RETURN count(*) AS n",
        )
        .unwrap();
        let ReadingClause::Match(dm) = &desc_ast.reading_clauses[0] else {
            panic!("expected MATCH");
        };
        let GraphPattern::Path(dpath) = &dm.patterns[0] else {
            panic!("expected Path");
        };
        let desc_order =
            path_step_order(dpath, &desc_ast.where_clause.as_ref().unwrap().expression).unwrap();
        assert!(!desc_order.ascending);
        assert!(!desc_order.strict);
        assert_eq!(desc_order.max_span, None);

        // Non-monotonic predicate falls back to None.
        let non_mono = parse_cypher_query(
            "MATCH p = (a:Account)-[:Transfer*2..3]->(b:Account) \
             WHERE to_epoch_ms(relationships(p)[length(p) - 1].ts) - to_epoch_ms(relationships(p)[0].ts) < 86400000 \
             RETURN count(*) AS n",
        )
        .unwrap();
        let ReadingClause::Match(nm) = &non_mono.reading_clauses[0] else {
            panic!("expected MATCH");
        };
        let GraphPattern::Path(npath) = &nm.patterns[0] else {
            panic!("expected Path");
        };
        assert!(
            path_step_order(npath, &non_mono.where_clause.as_ref().unwrap().expression).is_none()
        );

        // Zero-arg scalar function followed by field access must not panic in rel_prop.
        let zero_arg = parse_cypher_query(
            "MATCH p = (a:Account)-[:Transfer*2..3]->(b:Account) \
             WHERE all(i IN range(0, length(p) - 2) WHERE relationships(p)[i + 1].ts > relationships(p)[i].ts) \
               AND date().year < 3000 \
             RETURN count(*) AS n",
        )
        .unwrap();
        let ReadingClause::Match(zm) = &zero_arg.reading_clauses[0] else {
            panic!("expected MATCH");
        };
        let GraphPattern::Path(zpath) = &zm.patterns[0] else {
            panic!("expected Path");
        };
        assert_eq!(
            path_step_order(zpath, &zero_arg.where_clause.as_ref().unwrap().expression)
                .unwrap()
                .max_span,
            None
        );
    }

    #[test]
    fn path_step_order_reads_head_last_and_epoch_seconds() {
        let max_span = |step: &str, span: &str| {
            let ast = parse_cypher_query(&format!(
                "MATCH p = (a:Account)-[:Transfer*2..3]->(b:Account) \
                 WHERE all(i IN range(0, length(p) - 2) WHERE relationships(p)[i + 1].ts {step} relationships(p)[i].ts) \
                   AND {span} \
                 RETURN count(*) AS n",
            ))
            .unwrap();
            let ReadingClause::Match(m) = &ast.reading_clauses[0] else {
                panic!("expected MATCH");
            };
            let GraphPattern::Path(path) = &m.patterns[0] else {
                panic!("expected Path");
            };
            path_step_order(path, &ast.where_clause.as_ref().unwrap().expression)
                .expect("expected StepOrder")
                .max_span
        };
        let last = "last(relationships(p)).ts";
        let head = "head(relationships(p)).ts";
        let epoch = |end: &str, start: &str| {
            format!("date_part('epoch', {end}) - date_part('EPOCH', {start})")
        };

        // Seconds become milliseconds, with one second of slack for Float64 rounding.
        let seconds = Some((86_401_000, true, true));
        assert_eq!(
            max_span(">", &format!("{} < 86400", epoch(last, head))),
            seconds
        );
        assert_eq!(
            max_span(
                ">",
                &format!(
                    "{} < 86400",
                    epoch(
                        "relationships(p)[length(p) - 1].ts",
                        "relationships(p)[0].ts"
                    )
                )
            ),
            seconds
        );
        assert_eq!(
            max_span(">", &format!("{} <= 86400", epoch(last, head))),
            Some((86_401_000, false, true))
        );
        // A descending path spans from its first relationship to its last.
        assert_eq!(
            max_span("<", &format!("{} < 86400", epoch(head, last))),
            seconds
        );
        assert_eq!(
            max_span(
                ">",
                &format!("to_epoch_ms({last}) - to_epoch_ms({head}) < 5")
            ),
            Some((5, true, true))
        );
        assert_eq!(
            max_span(">", &format!("{last} - {head} < 5")),
            Some((5, true, false))
        );

        // Not a span of the ordered steps, or not one that fits in milliseconds.
        for span in [
            format!("{} < 86400", epoch(head, last)),
            format!("date_part('epoch', {last}) - to_epoch_ms({head}) < 86400"),
            format!("date_part('day', {last}) - date_part('day', {head}) < 5"),
            format!("{} < {}", epoch(last, head), i64::MAX),
        ] {
            assert_eq!(max_span(">", &span), None, "{span}");
        }
    }
}
