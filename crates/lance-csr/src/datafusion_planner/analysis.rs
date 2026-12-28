// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Query Analysis Phase
//!
//! Assigns unique IDs to relationship instances and collects variable-to-label mappings

use crate::ast::RelationshipDirection;
use crate::case_insensitive::EqIgnoreCase;
use crate::error::Result;
use crate::logical_plan::*;
use std::collections::{HashMap, HashSet};

/// Analysis result containing all metadata needed for planning
#[derive(Debug, Clone, Default)]
pub struct QueryAnalysis {
    /// Variable → Label mappings (e.g., "n" → "Person")
    pub var_to_label: HashMap<String, String>,

    /// Relationship instances with unique IDs to avoid column conflicts
    pub relationship_instances: Vec<RelationshipInstance>,

    /// All datasets required for this query
    pub required_datasets: HashSet<String>,

    /// Sorted inline property keys read by colliding `Expand` hops of each relationship
    /// type, used to order `row_number()` deterministically when a catalog has no row IDs.
    pub rel_filter_fields: HashMap<String, std::collections::BTreeSet<String>>,
}

/// Represents a single relationship expansion with a unique instance ID
#[derive(Debug, Clone)]
pub struct RelationshipInstance {
    pub id: usize, // Unique instance number
    pub rel_type: String,
    pub source_var: String,
    pub target_var: String,
    pub direction: RelationshipDirection,
    pub alias: String, // e.g., "friend_of_1", "friend_of_2"
}

/// Planning context that tracks state during plan building
pub struct PlanningContext<'a> {
    pub analysis: &'a QueryAnalysis,
    /// Variables whose fixed-length type is read, including names introduced by WITH.
    pub(crate) requested_types: Option<&'a HashSet<String>>,
    pub(crate) path_sources: crate::path_inventory::SourceBatches,
    pub(crate) relationship_instance_idx: HashMap<String, usize>,
    /// Element rows of the list comprehensions being built, innermost last.
    pub(crate) comprehension_elements: Vec<datafusion::logical_expr::LogicalPlan>,
    /// Building the input of an [`LogicalOperator::Empty`], for its columns only.
    pub(crate) unmatchable: bool,
}

impl<'a> PlanningContext<'a> {
    pub fn new(analysis: &'a QueryAnalysis) -> Self {
        Self {
            analysis,
            requested_types: None,
            path_sources: Default::default(),
            relationship_instance_idx: HashMap::new(),
            comprehension_elements: Vec::new(),
            unmatchable: false,
        }
    }

    /// Plan a branch with its local labels and the enclosing query's context.
    pub(crate) fn with_analysis<'b>(&self, analysis: &'b QueryAnalysis) -> PlanningContext<'b>
    where
        'a: 'b,
    {
        PlanningContext {
            analysis,
            requested_types: self.requested_types,
            path_sources: self.path_sources.clone(),
            relationship_instance_idx: self.relationship_instance_idx.clone(),
            comprehension_elements: self.comprehension_elements.clone(),
            unmatchable: self.unmatchable,
        }
    }

    /// Skip the relationship instances that `planned` would take beyond `built`, as when
    /// `built` is planned in place of `planned`, which contains it.
    pub(crate) fn skip_relationship_instances(
        &mut self,
        planned: &crate::logical_plan::LogicalOperator,
        built: &crate::logical_plan::LogicalOperator,
    ) -> Result<()> {
        let count = |op| -> Result<HashMap<String, usize>> {
            let mut counts = HashMap::new();
            for instance in analyze(op)?.relationship_instances {
                *counts.entry(instance.rel_type).or_default() += 1;
            }
            Ok(counts)
        };
        let built = count(built)?;
        for (rel_type, n) in count(planned)? {
            let skip = n - built.get(&rel_type).copied().unwrap_or(0);
            if skip > 0 {
                let idx = self.relationship_instance_idx.entry(rel_type);
                match idx {
                    std::collections::hash_map::Entry::Occupied(mut e) => *e.get_mut() += skip,
                    std::collections::hash_map::Entry::Vacant(e) => {
                        e.insert(skip - 1);
                    }
                }
            }
        }
        Ok(())
    }

    /// Get the next relationship instance for a given type (returns a clone)
    pub fn next_relationship_instance(&mut self, rel_type: &str) -> Result<RelationshipInstance> {
        let idx = self
            .relationship_instance_idx
            .entry(rel_type.to_string())
            .and_modify(|i| *i += 1)
            .or_insert(0);

        self.analysis
            .relationship_instances
            .iter()
            .filter(|r| r.rel_type == rel_type)
            .nth(*idx)
            .cloned()
            .ok_or_else(|| crate::error::GraphError::PlanError {
                message: format!("No relationship instance found for: {}", rel_type),
                location: snafu::Location::new(file!(), line!(), column!()),
            })
    }
}

/// Analyze the logical plan to extract metadata
/// The label a variable-length target resolves to: its own label, or the source's
/// when the pattern left it unlabeled (the planner's `"Node"` default), so
/// `(a:Person)-[:KNOWS*1..2]->(b)` makes `b` a Person, as single-label graphs expect.
// shortcut: an explicit `(b:Node)` is indistinguishable from the default; make the default an Option if a graph ever needs a real `Node` label on a variable-length target.
pub(crate) fn variable_length_target_label(
    target_label: &str,
    source_label: Option<&String>,
) -> String {
    match source_label {
        Some(source) if target_label == "Node" => source.clone(),
        _ => target_label.to_string(),
    }
}

pub fn analyze(logical_plan: &LogicalOperator) -> Result<QueryAnalysis> {
    analyze_with_types(logical_plan, &mut HashSet::new())
}

pub(crate) fn analyze_with_types(
    logical_plan: &LogicalOperator,
    types: &mut HashSet<String>,
) -> Result<QueryAnalysis> {
    let mut analysis = QueryAnalysis::default();
    let mut rel_counter: HashMap<String, usize> = HashMap::new();

    let mut demand = TypeDemand {
        requested: std::mem::take(types),
        hops_above: Vec::new(),
    };
    analyze_operator(logical_plan, &mut analysis, &mut rel_counter, &mut demand)?;
    *types = demand.requested;
    Ok(analysis)
}

/// Which relationship variables need a type column, gathered from the root down.
struct TypeDemand {
    requested: HashSet<String>,
    /// Relationship variables of the hops above the visited operator, in lowercase and
    /// under the names they have there (WITH can rename or drop them).
    hops_above: Vec<String>,
}

/// Record consumers before visiting their input, so each WITH rename can carry
/// demand back to the original hop in the existing analysis walk.
fn note_relationship_types(op: &LogicalOperator, demand: &mut TypeDemand) {
    let TypeDemand {
        requested,
        hops_above,
    } = demand;
    use crate::ast::{visit_boolean_values, visit_value, ValueExpression as V};
    let mut note = |value: &V| {
        if let V::ScalarFunction { name, args } = value {
            if name.eq_ignore_ascii_case("type") || name.eq_ignore_ascii_case("labels") {
                if let [V::Variable(variable)] = args.as_slice() {
                    requested.insert(variable.to_lowercase());
                }
            }
        }
    };
    match op {
        LogicalOperator::Filter { predicate, .. } => visit_boolean_values(predicate, &mut note),
        LogicalOperator::Sort { sort_items, .. } => {
            for item in sort_items {
                visit_value(&item.expression, &mut note);
            }
        }
        LogicalOperator::Project { projections, .. } => {
            for item in projections {
                visit_value(&item.expression, &mut note);
            }
            if !requested.is_empty() {
                for item in projections {
                    if let (V::Variable(from), Some(to)) = (&item.expression, &item.alias) {
                        if requested.contains(&to.to_lowercase()) {
                            requested.insert(from.to_lowercase());
                        }
                    }
                }
            }
            if !hops_above.is_empty() {
                let above = std::mem::take(hops_above);
                for item in projections {
                    if let V::Variable(from) = &item.expression {
                        if above.contains(&item.alias.as_ref().unwrap_or(from).to_lowercase()) {
                            hops_above.push(from.to_lowercase());
                        }
                    }
                }
            }
        }
        LogicalOperator::Expand {
            relationship_variable: Some(variable),
            ..
        } => {
            hops_above.push(variable.to_lowercase());
        }
        // Only a union gives a variable several types. A hop above that meets such a
        // variable again compares each row's own type.
        LogicalOperator::Union { .. } => {
            for variable in hops_above.iter() {
                if !requested.contains(variable) && bound_relationship_types(op, variable).len() > 1
                {
                    requested.insert(variable.clone());
                }
            }
        }
        LogicalOperator::Unwind { expression, .. } => visit_value(expression, &mut note),
        LogicalOperator::ListComprehension {
            list, keep, map, ..
        } => {
            visit_value(list, &mut note);
            visit_value(map, &mut note);
            if let Some(predicate) = keep {
                visit_boolean_values(predicate, &mut note);
            }
        }
        _ => {}
    }
}

/// The relationship types that `op` may already have bound `variable` to, following WITH
/// renames. A hop that meets the variable again does not bind it, so the first hop decides.
/// Empty when no hop binds it.
pub(crate) fn bound_relationship_types(op: &LogicalOperator, variable: &str) -> Vec<String> {
    use crate::ast::ValueExpression;
    let found = match op {
        LogicalOperator::Expand {
            input,
            relationship_types,
            relationship_variable,
            ..
        } => {
            let earlier = bound_relationship_types(input, variable);
            if earlier.is_empty()
                && relationship_variable
                    .as_deref()
                    .is_some_and(|v| v.eq_ignore_case(variable))
            {
                relationship_types.clone()
            } else {
                earlier
            }
        }
        LogicalOperator::Project { input, projections } => projections
            .iter()
            .find_map(|item| match &item.expression {
                ValueExpression::Variable(from)
                    if item.alias.as_ref().unwrap_or(from).eq_ignore_case(variable) =>
                {
                    Some(bound_relationship_types(input, from))
                }
                _ => None,
            })
            .unwrap_or_default(),
        LogicalOperator::PathMatch { input, path, .. } => {
            let earlier = bound_relationship_types(input, variable);
            if !earlier.is_empty() {
                return earlier;
            }
            path.segments
                .iter()
                .find(|s| {
                    s.relationship.length.is_none()
                        && s.relationship
                            .variable
                            .as_deref()
                            .is_some_and(|v| v.eq_ignore_case(variable))
                })
                .map(|s| s.relationship.types.clone())
                .unwrap_or_default()
        }
        LogicalOperator::Union { inputs } => inputs
            .iter()
            .flat_map(|input| bound_relationship_types(input, variable))
            .collect(),
        LogicalOperator::Join { left, right, .. }
        | LogicalOperator::QueryUnion { left, right, .. } => [left, right]
            .into_iter()
            .flat_map(|side| bound_relationship_types(side, variable))
            .collect(),
        LogicalOperator::OptionalMatch {
            input, optional, ..
        } => {
            let earlier = bound_relationship_types(input, variable);
            if earlier.is_empty() {
                bound_relationship_types(optional, variable)
            } else {
                earlier
            }
        }
        LogicalOperator::Unwind { input, .. } => input
            .as_ref()
            .map(|input| bound_relationship_types(input, variable))
            .unwrap_or_default(),
        LogicalOperator::Filter { input, .. }
        | LogicalOperator::Empty { input, .. }
        | LogicalOperator::Sort { input, .. }
        | LogicalOperator::Limit { input, .. }
        | LogicalOperator::Offset { input, .. }
        | LogicalOperator::Distinct { input }
        | LogicalOperator::OptionalEdgeSeed { input, .. }
        | LogicalOperator::VariableLengthExpand { input, .. }
        | LogicalOperator::ShortestPath { input, .. }
        | LogicalOperator::ListComprehension { input, .. }
        | LogicalOperator::PathExists { input, .. } => bound_relationship_types(input, variable),
        LogicalOperator::ScanByLabel { .. }
        | LogicalOperator::ComprehensionElement
        | LogicalOperator::SingleRow => Vec::new(),
    };
    let mut types: Vec<String> = Vec::new();
    for kind in found {
        if !types.iter().any(|t| t.eq_ignore_case(&kind)) {
            types.push(kind);
        }
    }
    types
}

/// Recursively analyze operators to build QueryAnalysis
fn analyze_operator(
    op: &LogicalOperator,
    analysis: &mut QueryAnalysis,
    rel_counter: &mut HashMap<String, usize>,
    types: &mut TypeDemand,
) -> Result<()> {
    // Sibling inputs each start from the hops above their own parent.
    let depth = types.hops_above.len();
    // Expands only push a name. Only a projection can rename or drop inherited names.
    let projected = matches!(op, LogicalOperator::Project { .. }).then(|| types.hops_above.clone());
    note_relationship_types(op, types);
    match op {
        LogicalOperator::ScanByLabel {
            variable, label, ..
        } => {
            analysis
                .var_to_label
                .insert(variable.clone(), label.clone());
            analysis.required_datasets.insert(label.clone());
        }
        LogicalOperator::Expand {
            input,
            source_variable,
            target_variable,
            target_label,
            relationship_types,
            direction,
            relationship_variable,
            properties,
            edge_occurrence,
            ..
        } => {
            // Recursively analyze input first
            analyze_operator(input, analysis, rel_counter, types)?;

            // Register the target variable with its label from the logical plan
            analysis
                .var_to_label
                .insert(target_variable.clone(), target_label.clone());

            // Assign unique instance ID for this relationship
            if let Some(rel_type) = relationship_types.first() {
                if edge_occurrence.is_some() && !properties.is_empty() {
                    let fields = analysis
                        .rel_filter_fields
                        .entry(rel_type.to_lowercase())
                        .or_default();
                    fields.extend(properties.keys().map(|k| k.to_ascii_lowercase()));
                }
                let instance_id = rel_counter
                    .entry(rel_type.clone())
                    .and_modify(|c| *c += 1)
                    .or_insert(1);

                // Use relationship variable if provided, otherwise use type_instanceId
                let alias = if let Some(rel_var) = relationship_variable {
                    rel_var.clone()
                } else {
                    format!("{}_{}", rel_type.to_lowercase(), instance_id)
                };

                analysis.relationship_instances.push(RelationshipInstance {
                    id: *instance_id,
                    rel_type: rel_type.clone(),
                    source_var: source_variable.clone(),
                    target_var: target_variable.clone(),
                    direction: direction.clone(),
                    alias,
                });

                analysis.required_datasets.insert(rel_type.clone());
            }
        }
        LogicalOperator::VariableLengthExpand {
            input,
            source_variable,
            target_variable,
            target_label,
            relationship_types,
            direction,
            relationship_variable,
            ..
        } => {
            // Recursively analyze input first
            analyze_operator(input, analysis, rel_counter, types)?;

            let label = variable_length_target_label(
                target_label,
                analysis.var_to_label.get(source_variable),
            );
            analysis.var_to_label.insert(target_variable.clone(), label);

            // Both the CSR operator and the join fallback consume one instance per segment.
            // The fallback's per-hop columns are local to each branch.
            if let Some(kind) = relationship_types.first() {
                let id = rel_counter.entry(kind.clone()).or_default();
                *id += 1;
                let name = relationship_variable
                    .clone()
                    .unwrap_or_else(|| kind.to_lowercase());
                analysis.relationship_instances.push(RelationshipInstance {
                    id: *id,
                    rel_type: kind.clone(),
                    source_var: source_variable.clone(),
                    target_var: target_variable.clone(),
                    direction: direction.clone(),
                    alias: format!("{name}_{id}"),
                });
            }
            analysis
                .required_datasets
                .extend(relationship_types.iter().cloned());
        }
        LogicalOperator::Filter { input, .. }
        | LogicalOperator::Empty { input, .. }
        | LogicalOperator::Project { input, .. }
        | LogicalOperator::Sort { input, .. }
        | LogicalOperator::Limit { input, .. }
        | LogicalOperator::Offset { input, .. }
        | LogicalOperator::Distinct { input }
        | LogicalOperator::OptionalEdgeSeed { input, .. } => {
            analyze_operator(input, analysis, rel_counter, types)?;
        }
        LogicalOperator::Join { left, right, .. }
        | LogicalOperator::QueryUnion { left, right, .. } => {
            analyze_operator(left, analysis, rel_counter, types)?;
            analyze_operator(right, analysis, rel_counter, types)?;
        }
        LogicalOperator::Unwind {
            input,
            alias,
            label,
            ..
        } => {
            if let Some(op) = input {
                analyze_operator(op, analysis, rel_counter, types)?;
            }
            if let Some(label) = label {
                analysis.var_to_label.insert(alias.clone(), label.clone());
                analysis.required_datasets.insert(label.clone());
            }
        }
        LogicalOperator::PathMatch { input, path, .. } => {
            analyze_operator(input, analysis, rel_counter, types)?;
            for node in
                std::iter::once(&path.start_node).chain(path.segments.iter().map(|s| &s.end_node))
            {
                if let (Some(variable), Some(label)) = (&node.variable, node.labels.first()) {
                    analysis
                        .var_to_label
                        .insert(variable.clone(), label.clone());
                }
            }
        }
        LogicalOperator::ShortestPath { input, .. } => {
            analyze_operator(input, analysis, rel_counter, types)?;
        }
        // Same order as `build_optional_match` builds them: input, then the optional side.
        LogicalOperator::OptionalMatch {
            input, optional, ..
        } => {
            analyze_operator(input, analysis, rel_counter, types)?;
            analyze_operator(optional, analysis, rel_counter, types)?;
        }
        // Branch labels may differ; `build_union` re-derives them per branch.
        LogicalOperator::Union { inputs } => {
            for input in inputs {
                analyze_operator(input, analysis, rel_counter, types)?;
            }
        }
        // Same order as `build_list_comprehension`: the rows, then the element plan.
        LogicalOperator::ListComprehension {
            input,
            variable,
            label,
            element,
            ..
        } => {
            analyze_operator(input, analysis, rel_counter, types)?;
            if let Some(label) = label {
                analysis
                    .var_to_label
                    .insert(variable.clone(), label.clone());
                analysis.required_datasets.insert(label.clone());
            }
            analyze_operator(element, analysis, rel_counter, types)?;
        }
        // The fallback holds the input; the builder keeps its relationship instances
        // in step whichever of the two it plans.
        LogicalOperator::PathExists { fallback, .. } => {
            analyze_operator(fallback, analysis, rel_counter, types)?;
        }
        LogicalOperator::ComprehensionElement | LogicalOperator::SingleRow => {}
    }
    if let Some(inherited) = projected {
        types.hops_above = inherited;
    } else {
        types.hops_above.truncate(depth);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ast::RelationshipDirection;
    use crate::logical_plan::LogicalOperator;
    use std::collections::HashMap;

    #[test]
    fn test_query_analysis_single_hop() {
        // Test that analysis correctly identifies relationship instances
        let scan_a = LogicalOperator::ScanByLabel {
            variable: "a".to_string(),
            label: "Person".to_string(),
            properties: Default::default(),
        };
        let expand = LogicalOperator::Expand {
            input: Box::new(scan_a),
            source_variable: "a".to_string(),
            target_variable: "b".to_string(),
            target_label: "Person".to_string(),
            relationship_types: vec!["KNOWS".to_string()],
            direction: RelationshipDirection::Outgoing,
            relationship_variable: None,
            properties: Default::default(),
            target_properties: Default::default(),
            edge_occurrence: None,
        };

        let cfg = crate::config::GraphConfig::builder()
            .node_table("Person", "id")
            .rel_table("KNOWS", "Person", "Person", "src_id", "dst_id")
            .build()
            .unwrap();
        let _planner = crate::datafusion_planner::DataFusionPlanner::new(cfg);
        let analysis = analyze(&expand).unwrap();

        // Should have two variable mappings: a and b both map to Person
        assert_eq!(analysis.var_to_label.len(), 2);
        assert_eq!(analysis.var_to_label.get("a"), Some(&"Person".to_string()));
        assert_eq!(analysis.var_to_label.get("b"), Some(&"Person".to_string()));

        // Should have one relationship instance
        assert_eq!(analysis.relationship_instances.len(), 1);
        assert_eq!(analysis.relationship_instances[0].rel_type, "KNOWS");
        assert_eq!(analysis.relationship_instances[0].alias, "knows_1");
        assert_eq!(analysis.relationship_instances[0].id, 1);
    }

    #[test]
    fn test_query_analysis_two_hop() {
        // Test that two-hop queries get unique relationship instances
        let scan_a = LogicalOperator::ScanByLabel {
            variable: "a".to_string(),
            label: "Person".to_string(),
            properties: Default::default(),
        };
        let expand1 = LogicalOperator::Expand {
            input: Box::new(scan_a),
            source_variable: "a".to_string(),
            target_variable: "b".to_string(),
            target_label: "Person".to_string(),
            relationship_types: vec!["KNOWS".to_string()],
            direction: RelationshipDirection::Outgoing,
            relationship_variable: None,
            properties: Default::default(),
            target_properties: Default::default(),
            edge_occurrence: None,
        };
        let expand2 = LogicalOperator::Expand {
            input: Box::new(expand1),
            source_variable: "b".to_string(),
            target_variable: "c".to_string(),
            target_label: "Person".to_string(),
            relationship_types: vec!["KNOWS".to_string()],
            direction: RelationshipDirection::Outgoing,
            relationship_variable: None,
            properties: Default::default(),
            target_properties: Default::default(),
            edge_occurrence: None,
        };

        let cfg = crate::config::GraphConfig::builder()
            .node_table("Person", "id")
            .rel_table("KNOWS", "Person", "Person", "src_id", "dst_id")
            .build()
            .unwrap();
        let _planner = crate::datafusion_planner::DataFusionPlanner::new(cfg);
        let analysis = analyze(&expand2).unwrap();

        // Should have two relationship instances with UNIQUE aliases
        assert_eq!(analysis.relationship_instances.len(), 2);
        assert_eq!(analysis.relationship_instances[0].alias, "knows_1");
        assert_eq!(analysis.relationship_instances[1].alias, "knows_2");

        // Both should be KNOWS but with different IDs
        assert_eq!(analysis.relationship_instances[0].rel_type, "KNOWS");
        assert_eq!(analysis.relationship_instances[1].rel_type, "KNOWS");
        assert_eq!(analysis.relationship_instances[0].id, 1);
        assert_eq!(analysis.relationship_instances[1].id, 2);
    }

    #[test]
    fn only_reused_union_hops_request_a_type_column() {
        let hop = |input, variable: &str, kind: &str| LogicalOperator::Expand {
            input: Box::new(input),
            source_variable: "a".to_string(),
            target_variable: "b".to_string(),
            target_label: "Person".to_string(),
            relationship_types: vec![kind.to_string()],
            direction: RelationshipDirection::Outgoing,
            relationship_variable: Some(variable.to_string()),
            properties: Default::default(),
            target_properties: Default::default(),
            edge_occurrence: None,
        };
        let union = || LogicalOperator::Union {
            inputs: ["X", "Y"]
                .map(|kind| hop(LogicalOperator::SingleRow, "r", kind))
                .into(),
        };
        let with = |from: &str, to: &str| LogicalOperator::Project {
            input: Box::new(union()),
            projections: vec![ProjectionItem {
                expression: crate::ast::ValueExpression::Variable(from.to_string()),
                alias: Some(to.to_string()),
            }],
        };
        let single = || hop(LogicalOperator::SingleRow, "r", "X");
        for (plan, expected) in [
            (union(), vec![]),
            (hop(single(), "r", "X"), vec![]),
            (hop(union(), "other", "X"), vec![]),
            (hop(union(), "R", "X"), vec!["r"]),
            (hop(with("r", "s"), "S", "X"), vec!["r"]),
            // WITH dropped the earlier `r`, so this hop binds a new one.
            (hop(with("a", "a"), "r", "X"), vec![]),
        ] {
            let mut types = HashSet::new();
            analyze_with_types(&plan, &mut types).unwrap();
            assert_eq!(
                types,
                expected.into_iter().map(String::from).collect(),
                "{plan:?}"
            );
        }
    }

    #[test]
    fn test_varlength_expand_analysis_registers_instances() {
        // Internal hop aliases are private to the segment.
        let scan_a = LogicalOperator::ScanByLabel {
            variable: "a".to_string(),
            label: "Person".to_string(),
            properties: Default::default(),
        };
        let vlexpand = LogicalOperator::VariableLengthExpand {
            input: Box::new(scan_a),
            source_variable: "a".to_string(),
            target_variable: "b".to_string(),
            target_label: "Person".to_string(),
            relationship_types: vec!["KNOWS".to_string()],
            direction: RelationshipDirection::Outgoing,
            relationship_variable: None,
            min_length: Some(1),
            max_length: Some(2),
            properties: Default::default(),
            target_properties: HashMap::new(),
        };

        let cfg = crate::config::GraphConfig::builder()
            .node_table("Person", "id")
            .rel_table(
                "KNOWS",
                "Person",
                "Person",
                "src_person_id",
                "dst_person_id",
            )
            .build()
            .unwrap();
        let _planner = crate::datafusion_planner::DataFusionPlanner::new(cfg);
        let analysis = analyze(&vlexpand).unwrap();

        // One public instance regardless of the number of internal hops.
        let knows_instances: Vec<_> = analysis
            .relationship_instances
            .iter()
            .filter(|r| r.rel_type == "KNOWS")
            .collect();

        assert_eq!(knows_instances.len(), 1);
    }

    #[test]
    fn test_planning_context_tracks_instances() {
        // Test that PlanningContext correctly iterates through instances
        let instances = vec![
            RelationshipInstance {
                id: 1,
                rel_type: "KNOWS".to_string(),
                source_var: "a".to_string(),
                target_var: "b".to_string(),
                direction: RelationshipDirection::Outgoing,
                alias: "knows_1".to_string(),
            },
            RelationshipInstance {
                id: 2,
                rel_type: "KNOWS".to_string(),
                source_var: "b".to_string(),
                target_var: "c".to_string(),
                direction: RelationshipDirection::Outgoing,
                alias: "knows_2".to_string(),
            },
        ];

        let analysis = QueryAnalysis {
            var_to_label: HashMap::new(),
            relationship_instances: instances,
            required_datasets: HashSet::new(),
            rel_filter_fields: HashMap::new(),
        };

        let mut ctx = PlanningContext::new(&analysis);

        // First call should return first instance
        let inst1 = ctx.next_relationship_instance("KNOWS").unwrap();
        assert_eq!(inst1.alias, "knows_1");

        // Second call should return second instance
        let inst2 = ctx.next_relationship_instance("KNOWS").unwrap();
        assert_eq!(inst2.alias, "knows_2");

        // Third call should error (no more instances)
        assert!(ctx.next_relationship_instance("KNOWS").is_err());
    }
}
