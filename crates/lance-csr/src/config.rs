// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Graph configuration for mapping Lance datasets to property graphs

use crate::case_insensitive::EqIgnoreCase;
use crate::error::{GraphError, Result};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};

/// Configuration for mapping Lance datasets to property graphs
///
/// Node labels and relationship types are case-insensitive. Node mappings are keyed by lowercase
/// label, relationship mappings by lowercase dataset name ([`RelationshipMapping::table_name`]).
/// A relationship type has one mapping per pair of node labels it connects.
/// Build a config with [`GraphConfigBuilder`], which normalizes keys, and read
/// it through the lookup and iterator accessors. Deserialization goes through the builder too,
/// so a deserialized config is validated like a built one.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(try_from = "GraphConfigBuilder")]
pub struct GraphConfig {
    /// Node labels (lowercase) to their field configurations
    node_mappings: HashMap<String, NodeMapping>,

    /// Relationship dataset names (lowercase) to their field configurations
    relationship_mappings: HashMap<String, RelationshipMapping>,

    /// Type (lowercase) to dataset keys. Only built when a mapping names a separate table.
    #[serde(skip)]
    relationship_tables: HashMap<String, Vec<String>>,

    /// Dataset key to the name planning gives that pair, for types with several pairs. No
    /// relationship type has such a name; only [`Self::planning_view`] resolves them.
    #[serde(skip)]
    relationship_branches: BTreeMap<String, String>,

    /// Default node ID field if not specified in mappings
    pub default_node_id_field: String,

    /// Default relationship type field if not specified in mappings
    pub default_relationship_type_field: String,
}

/// Configuration for mapping node labels to dataset fields
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NodeMapping {
    /// The node label (e.g., "Person", "Product")
    pub label: String,
    /// Field name that serves as the node identifier
    pub id_field: String,
    /// Optional fields that define node properties
    pub property_fields: Vec<String>,
    /// Optional filter conditions for this node type
    pub filter_conditions: Option<String>,
}

/// Configuration for mapping relationship types to dataset fields
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RelationshipMapping {
    /// The relationship type (e.g., "KNOWS", "PURCHASED")
    pub relationship_type: String,
    /// Dataset holding the edges; `None` means the one named like the type
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    /// Field containing the source node ID
    pub source_id_field: String,
    /// Field containing the target node ID
    pub target_id_field: String,
    /// Optional field containing the relationship type
    pub type_field: Option<String>,
    /// Optional fields that define relationship properties
    pub property_fields: Vec<String>,
    /// Optional filter conditions for this relationship type
    pub filter_conditions: Option<String>,
    /// Node labels at the source and target end, like `FROM Post TO Person` in a Kuzu
    /// REL table. A pattern whose node labels differ from them matches nothing, and they
    /// decide which label goes with which type for relationship-type alternation
    /// (`[:A|B]`) or multi-label nodes. Without both, neither can be checked.
    #[serde(default)]
    pub source_label: Option<String>,
    #[serde(default)]
    pub target_label: Option<String>,
}

impl Default for GraphConfig {
    fn default() -> Self {
        Self {
            node_mappings: HashMap::new(),
            relationship_mappings: HashMap::new(),
            relationship_tables: HashMap::new(),
            relationship_branches: BTreeMap::new(),
            default_node_id_field: "id".to_string(),
            default_relationship_type_field: "type".to_string(),
        }
    }
}

impl GraphConfig {
    /// Create a new builder for GraphConfig
    pub fn builder() -> GraphConfigBuilder {
        GraphConfigBuilder::new()
    }

    /// Get node mapping for a given label (case-insensitive)
    ///
    /// Looks up the node mapping using case-insensitive comparison.
    /// For example, "Person", "PERSON", and "person" all refer to the same label.
    pub fn get_node_mapping(&self, label: &str) -> Option<&NodeMapping> {
        self.node_mappings.get(&label.to_lowercase())
    }

    /// Get relationship mapping for a given type (case-insensitive)
    ///
    /// Looks up the relationship mapping using case-insensitive comparison.
    /// For example, "FOLLOWS", "follows", and "Follows" all refer to the same type.
    ///
    /// `None` for an unknown type, and for a type that connects several pairs of node
    /// labels, which has no single mapping: use [`Self::relationship_mappings_for_type`].
    pub fn get_relationship_mapping(&self, rel_type: &str) -> Option<&RelationshipMapping> {
        let rel_type = rel_type.to_lowercase();
        let table = if self.relationship_tables.is_empty() {
            &rel_type
        } else {
            match self.relationship_tables.get(&rel_type)?.as_slice() {
                [table] => table,
                _ => return None,
            }
        };
        self.relationship_mappings.get(table)
    }

    /// Every mapping of a relationship type (case-insensitive), one per pair of node labels
    /// it connects, ordered by dataset name. Empty for an unknown type.
    pub fn relationship_mappings_for_type(&self, rel_type: &str) -> Vec<&RelationshipMapping> {
        let rel_type = rel_type.to_lowercase();
        if self.relationship_tables.is_empty() {
            return self
                .relationship_mappings
                .get(&rel_type)
                .into_iter()
                .collect();
        }
        self.relationship_tables
            .get(&rel_type)
            .into_iter()
            .flatten()
            .filter_map(|table| self.relationship_mappings.get(table))
            .collect()
    }

    /// Whether some relationship type connects several pairs of node labels.
    pub fn has_multi_pair_relationships(&self) -> bool {
        !self.relationship_branches.is_empty()
    }

    /// The name planning knows a mapping by: its type, or for one of several pairs of a
    /// type, the name of that pair. Fan-out estimates are keyed by it, in lowercase.
    pub(crate) fn relationship_plan_type<'a>(
        &'a self,
        mapping: &'a RelationshipMapping,
    ) -> &'a str {
        if self.relationship_branches.is_empty() {
            return &mapping.relationship_type;
        }
        self.relationship_branches
            .get(&mapping.table_name().to_lowercase())
            .unwrap_or(&mapping.relationship_type)
    }

    /// Whether `name` is what planning calls one of several pairs of a type.
    pub(crate) fn is_relationship_branch(&self, name: &str) -> bool {
        self.relationship_branches
            .values()
            .any(|branch| branch.eq_ignore_case(name))
    }

    /// This configuration with each pair of a several-pair type as a type of its own, under
    /// its planning name, in place of the type. `None` when no type has several pairs.
    pub(crate) fn planning_view(&self) -> Option<Self> {
        if !self.has_multi_pair_relationships() {
            return None;
        }
        let mut view = self.clone();
        view.relationship_tables
            .retain(|_, tables| tables.len() == 1);
        for (table, branch) in &self.relationship_branches {
            view.relationship_tables
                .insert(branch.to_lowercase(), vec![table.clone()]);
        }
        Some(view)
    }

    /// Resolve a query type for a catalog lookup without allocating on the default path.
    pub(crate) fn table_for_type<'a>(&'a self, rel_type: &'a str) -> &'a str {
        if self.relationship_tables.is_empty() {
            return rel_type;
        }
        match self.get_relationship_mapping(rel_type) {
            Some(m) if m.table.is_some() || self.is_relationship_branch(rel_type) => m.table_name(),
            _ => rel_type,
        }
    }

    /// Look up a mapping by physical dataset, including when it has a different type.
    pub(crate) fn relationship_mapping_of_table(
        &self,
        table: &str,
    ) -> Option<&RelationshipMapping> {
        self.relationship_mappings.get(&table.to_lowercase())
    }

    /// An explicitly named Lance dataset is one SQL identifier, even when it contains a dot.
    /// Other sources keep their existing DataFusion table-reference semantics.
    pub(crate) fn dataset_reference(&self, normalized: &str) -> datafusion::common::TableReference {
        if !self.relationship_tables.is_empty()
            && self
                .relationship_mappings
                .get(normalized)
                .is_some_and(|m| m.table.is_some())
        {
            datafusion::common::TableReference::bare(normalized)
        } else {
            normalized.into()
        }
    }

    /// Iterate over normalized node labels and their mappings without allowing mutation.
    pub fn iter_node_mappings(&self) -> impl ExactSizeIterator<Item = (&String, &NodeMapping)> {
        self.node_mappings.iter()
    }

    /// Iterate over normalized relationship dataset names and their mappings without allowing
    /// mutation. The type is the mapping's `relationship_type`.
    pub fn iter_relationship_mappings(
        &self,
    ) -> impl ExactSizeIterator<Item = (&String, &RelationshipMapping)> {
        self.relationship_mappings.iter()
    }

    /// The lowercase relationship type names, once per type, in no particular order.
    pub fn iter_relationship_types(&self) -> Box<dyn ExactSizeIterator<Item = &String> + '_> {
        if self.relationship_tables.is_empty() {
            Box::new(self.relationship_mappings.keys())
        } else {
            Box::new(self.relationship_tables.keys())
        }
    }

    /// Validate the configuration
    ///
    /// Checks for:
    /// - Empty ID fields
    /// - Non-normalized keys (must be lowercase)
    /// - Case-insensitive duplicates
    pub fn validate(&self) -> Result<()> {
        // Validate node mappings
        for (label, mapping) in &self.node_mappings {
            // Check that keys are normalized (lowercase)
            if label != &label.to_lowercase() {
                return Err(GraphError::ConfigError {
                    message: format!(
                        "Node mapping key '{}' is not normalized. \
                         Keys must be lowercase. Use GraphConfigBuilder to ensure proper normalization.",
                        label
                    ),
                    location: snafu::Location::new(file!(), line!(), column!()),
                });
            }

            if mapping.id_field.is_empty() {
                return Err(GraphError::ConfigError {
                    message: format!("Node mapping for '{}' has empty id_field", label),
                    location: snafu::Location::new(file!(), line!(), column!()),
                });
            }
        }

        // Validate relationship mappings
        for (rel_type, mapping) in &self.relationship_mappings {
            // Check that keys are normalized (lowercase)
            if rel_type != &rel_type.to_lowercase() {
                return Err(GraphError::ConfigError {
                    message: format!(
                        "Relationship mapping key '{}' is not normalized. \
                         Keys must be lowercase. Use GraphConfigBuilder to ensure proper normalization.",
                        rel_type
                    ),
                    location: snafu::Location::new(file!(), line!(), column!()),
                });
            }

            if let Some(table) = &mapping.table {
                if table.is_empty() || &table.to_lowercase() != rel_type {
                    return Err(GraphError::ConfigError {
                        message: format!(
                            "Relationship mapping key '{}' does not match its table '{}'",
                            rel_type, table
                        ),
                        location: snafu::Location::new(file!(), line!(), column!()),
                    });
                }
            }

            if mapping.source_id_field.is_empty() || mapping.target_id_field.is_empty() {
                return Err(GraphError::ConfigError {
                    message: format!(
                        "Relationship mapping for '{}' has empty source or target id field",
                        rel_type
                    ),
                    location: snafu::Location::new(file!(), line!(), column!()),
                });
            }

            for label in [&mapping.source_label, &mapping.target_label]
                .into_iter()
                .flatten()
            {
                if self.get_node_mapping(label).is_none() {
                    return Err(GraphError::ConfigError {
                        message: format!(
                            "Relationship '{}' names endpoint label '{}', which has no node mapping",
                            rel_type, label
                        ),
                        location: snafu::Location::new(file!(), line!(), column!()),
                    });
                }
            }
        }

        Ok(())
    }
}

/// Builder for GraphConfig
#[derive(Debug, Default, Clone, Deserialize)]
#[serde(default)]
pub struct GraphConfigBuilder {
    node_mappings: HashMap<String, NodeMapping>,
    relationship_mappings: HashMap<String, RelationshipMapping>,
    default_node_id_field: Option<String>,
    default_relationship_type_field: Option<String>,
    /// The first label or type registered twice with different mappings; `build` reports it.
    #[serde(skip)]
    conflict: Option<String>,
}

/// Insert `mapping` under the lowercase form of `name`. A second, different registration of
/// the same name records a conflict instead of replacing the first; an identical one, after
/// `respell` gives its names the first one's spelling, changes nothing. `hint` ends the
/// conflict's message.
fn register<M: Clone + PartialEq + std::fmt::Debug>(
    mappings: &mut HashMap<String, M>,
    conflict: &mut Option<String>,
    kind: &str,
    name: String,
    mapping: M,
    respell: fn(&mut M, &M),
    hint: fn(&M, &M) -> &'static str,
) {
    let key = name.to_lowercase();
    let Some(first) = mappings.get(&key) else {
        mappings.insert(key, mapping);
        return;
    };
    let mut same_case = mapping.clone();
    respell(&mut same_case, first);
    if same_case != *first {
        conflict.get_or_insert_with(|| {
            format!(
                "{kind} '{name}' is registered twice with different mappings \
                 (names are case-insensitive): first {first:?}, then {mapping:?}{}",
                hint(&same_case, first)
            )
        });
    }
}

impl GraphConfigBuilder {
    /// Create a new builder
    pub fn new() -> Self {
        Self::default()
    }

    /// A node table: the nodes labelled `label`, one per row of the dataset of the same
    /// name, identified by its `primary_key` column.
    ///
    /// Labels are case-insensitive. Registering a label again with a different mapping
    /// ("Person" and then "person" with another key, say) makes [`Self::build`] fail.
    pub fn node_table<S: Into<String>>(self, label: S, primary_key: S) -> Self {
        self.with_node_mapping(NodeMapping::new(label, primary_key))
    }

    /// A relationship table: edges of type `rel_type` from `from_table` nodes to
    /// `to_table` nodes, one per row of the dataset of the same name, with the source
    /// node's key in column `src` and the target node's key in column `dst`. Both node
    /// tables must be defined by the time [`Self::build`] runs. A type that connects several
    /// pairs of node tables is registered once per pair, each with its own dataset: see
    /// [`Self::rel_table_with_table`].
    pub fn rel_table<S: Into<String>>(
        self,
        rel_type: S,
        from_table: S,
        to_table: S,
        src: S,
        dst: S,
    ) -> Self {
        self.rel_table_with_table(rel_type, from_table, to_table, src, dst, None)
    }

    /// [`Self::rel_table`] reading the dataset `table`, or the one named after the type when
    /// `None`. A type may be registered for several pairs of node tables, each with its own
    /// dataset, at most one of them the dataset named after the type. Registering the same pair of
    /// a type twice makes [`Self::build`] fail.
    pub fn rel_table_with_table<S: Into<String>>(
        self,
        rel_type: S,
        from_table: S,
        to_table: S,
        src: S,
        dst: S,
        table: Option<String>,
    ) -> Self {
        self.with_relationship_mapping(RelationshipMapping {
            relationship_type: rel_type.into(), // Keep original case for display
            table,
            source_id_field: src.into(),
            target_id_field: dst.into(),
            type_field: None,
            property_fields: Vec::new(),
            filter_conditions: None,
            source_label: Some(from_table.into()),
            target_label: Some(to_table.into()),
        })
    }

    /// Add a node mapping with additional configuration. A different mapping for a label
    /// already registered makes [`Self::build`] fail.
    pub fn with_node_mapping(mut self, mapping: NodeMapping) -> Self {
        register(
            &mut self.node_mappings,
            &mut self.conflict,
            "Node label",
            mapping.label.clone(),
            mapping,
            |m, first| m.label.clone_from(&first.label),
            |_, _| "",
        );
        self
    }

    /// Add a relationship mapping with additional configuration. A different mapping for a
    /// dataset already registered, or for a pair of node labels the type already connects,
    /// makes [`Self::build`] fail.
    pub fn with_relationship_mapping(mut self, mapping: RelationshipMapping) -> Self {
        // A declared endpoint pair may be registered only once.
        let dataset = mapping.table_name();
        if let (Some(source), Some(target), Some(first)) = (
            &mapping.source_label,
            &mapping.target_label,
            self.relationship_mappings.get(&dataset.to_lowercase()),
        ) {
            if first
                .relationship_type
                .eq_ignore_case(&mapping.relationship_type)
                && first
                    .source_label
                    .as_ref()
                    .is_some_and(|s| s.eq_ignore_case(source))
                && first
                    .target_label
                    .as_ref()
                    .is_some_and(|t| t.eq_ignore_case(target))
            {
                self.conflict.get_or_insert_with(|| format!(
                    "Relationship type '{}' is registered twice for the same pair of node tables, '{}' and '{}', in dataset '{}'",
                    mapping.relationship_type, source, target, dataset
                ));
                return self;
            }
        }
        let kind = match mapping.table {
            Some(_) => "Relationship table",
            None => "Relationship type",
        };
        register(
            &mut self.relationship_mappings,
            &mut self.conflict,
            kind,
            mapping.table_name().to_string(),
            mapping,
            |m, first| {
                let lower = first.relationship_type.to_lowercase();
                if m.relationship_type.to_lowercase() == lower {
                    m.relationship_type.clone_from(&first.relationship_type);
                    // Explicit names are bare identifiers; implicit names may be qualified.
                    if let (Some(table), Some(first_table)) = (&mut m.table, &first.table) {
                        table.clone_from(first_table);
                    }
                }
            },
            |m, first| {
                if m.relationship_type == first.relationship_type
                    && (m.source_label != first.source_label
                        || m.target_label != first.target_label)
                {
                    ". Both would read the same dataset: give the second pair its own \
                     dataset with table="
                } else {
                    ""
                }
            },
        );
        self
    }

    /// Set the default node ID field
    pub fn with_default_node_id_field<S: Into<String>>(mut self, field: S) -> Self {
        self.default_node_id_field = Some(field.into());
        self
    }

    /// Set the default relationship type field
    pub fn with_default_relationship_type_field<S: Into<String>>(mut self, field: S) -> Self {
        self.default_relationship_type_field = Some(field.into());
        self
    }

    /// Build the GraphConfig
    pub fn build(mut self) -> Result<GraphConfig> {
        if let Some(message) = self.conflict {
            return Err(config_error(message));
        }
        // Kept in dataset order, so nothing depends on the registration order.
        let mut relationship_tables: HashMap<String, Vec<String>> = HashMap::new();
        if self
            .relationship_mappings
            .values()
            .any(|m| m.table.is_some())
        {
            for (table, mapping) in &self.relationship_mappings {
                relationship_tables
                    .entry(mapping.relationship_type.to_lowercase())
                    .or_default()
                    .push(table.clone());
            }
        }
        for tables in relationship_tables.values_mut() {
            tables.sort_unstable();
        }
        let mut relationship_branches = BTreeMap::new();
        let mut several: Vec<_> = relationship_tables
            .iter()
            .filter(|(_, tables)| tables.len() > 1)
            .collect();
        several.sort_unstable();
        let mut taken: HashSet<String> = relationship_tables.keys().cloned().collect();
        for (_, tables) in several {
            let spelling = check_pairs(&self.relationship_mappings, tables)?;
            let mut names = 1..;
            for table in tables {
                let name = names
                    .by_ref()
                    .map(|n| format!("{spelling}_pair{n}"))
                    .find(|name| taken.insert(name.to_lowercase()))
                    .ok_or_else(|| GraphError::internal("an unused pair name"))?;
                relationship_branches.insert(table.clone(), name);
                if let Some(mapping) = self.relationship_mappings.get_mut(table) {
                    mapping.relationship_type.clone_from(&spelling);
                }
            }
        }
        let config = GraphConfig {
            node_mappings: self.node_mappings,
            relationship_mappings: self.relationship_mappings,
            relationship_tables,
            relationship_branches,
            default_node_id_field: self
                .default_node_id_field
                .unwrap_or_else(|| "id".to_string()),
            default_relationship_type_field: self
                .default_relationship_type_field
                .unwrap_or_else(|| "type".to_string()),
        };

        config.validate()?;
        Ok(config)
    }
}

fn config_error(message: String) -> GraphError {
    GraphError::ConfigError {
        message,
        location: snafu::Location::new(file!(), line!(), column!()),
    }
}

/// Check the mappings in `tables` as the pairs of one relationship type: each has both
/// endpoint labels, and no two have the same ones. Returns the spelling of the type they
/// share, that of the mapping whose dataset is named after it when there is one.
fn check_pairs(
    mappings: &HashMap<String, RelationshipMapping>,
    tables: &[String],
) -> Result<String> {
    let mut pairs: HashMap<(String, String), &str> = HashMap::new();
    let mut spelling: Option<&RelationshipMapping> = None;
    for (key, mapping) in tables.iter().filter_map(|t| mappings.get_key_value(t)) {
        let kind = &mapping.relationship_type;
        if mapping.table_name().to_lowercase() != *key {
            return Err(config_error(format!(
                "Relationship mapping key '{key}' does not match its table '{}'",
                mapping.table_name()
            )));
        }
        let Some((source, target)) = mapping
            .source_label
            .as_ref()
            .zip(mapping.target_label.as_ref())
        else {
            return Err(config_error(format!(
                "Relationship type '{kind}' is registered twice with different mappings (tables \
                 {}), so each needs the node tables it connects; table '{key}' has none",
                tables
                    .iter()
                    .map(|t| format!("'{t}'"))
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        };
        let pair = (source.to_lowercase(), target.to_lowercase());
        if let Some(other) = pairs.insert(pair, key.as_str()) {
            return Err(config_error(format!(
                "Relationship type '{kind}' is registered twice for the same pair of node \
                 tables, '{source}' and '{target}' (names are case-insensitive): tables \
                 '{other}' and '{key}'"
            )));
        }
        if spelling.is_none() || mapping.table.is_none() {
            spelling = Some(mapping);
        }
    }
    spelling
        .map(|m| m.relationship_type.clone())
        .ok_or_else(|| GraphError::internal("a relationship type with mappings"))
}

impl TryFrom<GraphConfigBuilder> for GraphConfig {
    type Error = GraphError;

    fn try_from(builder: GraphConfigBuilder) -> Result<Self> {
        builder.build()
    }
}

impl NodeMapping {
    /// Create a new node mapping
    pub fn new<S: Into<String>>(label: S, id_field: S) -> Self {
        Self {
            label: label.into(),
            id_field: id_field.into(),
            property_fields: Vec::new(),
            filter_conditions: None,
        }
    }

    /// Add property fields to the mapping
    pub fn with_properties(mut self, fields: Vec<String>) -> Self {
        self.property_fields = fields;
        self
    }

    /// Add filter conditions for this node type
    pub fn with_filter<S: Into<String>>(mut self, filter: S) -> Self {
        self.filter_conditions = Some(filter.into());
        self
    }
}

impl RelationshipMapping {
    /// Create a new relationship mapping
    pub fn new<S: Into<String>>(rel_type: S, source_field: S, target_field: S) -> Self {
        Self {
            relationship_type: rel_type.into(),
            table: None,
            source_id_field: source_field.into(),
            target_id_field: target_field.into(),
            type_field: None,
            property_fields: Vec::new(),
            filter_conditions: None,
            source_label: None,
            target_label: None,
        }
    }

    /// Name of the dataset holding the edges: `table`, or else the relationship type
    pub fn table_name(&self) -> &str {
        self.table.as_deref().unwrap_or(&self.relationship_type)
    }

    /// Set the node labels this relationship type connects
    pub fn with_endpoints<S: Into<String>>(mut self, source_label: S, target_label: S) -> Self {
        self.source_label = Some(source_label.into());
        self.target_label = Some(target_label.into());
        self
    }

    /// Set the type field for this relationship
    pub fn with_type_field<S: Into<String>>(mut self, type_field: S) -> Self {
        self.type_field = Some(type_field.into());
        self
    }

    /// Add property fields to the mapping
    pub fn with_properties(mut self, fields: Vec<String>) -> Self {
        self.property_fields = fields;
        self
    }

    /// Add filter conditions for this relationship type
    pub fn with_filter<S: Into<String>>(mut self, filter: S) -> Self {
        self.filter_conditions = Some(filter.into());
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn relationship_dataset_round_trip_preserves_logical_and_physical_names() {
        let mut knows = RelationshipMapping::new("KNOWS", "src", "dst");
        knows.table = Some("Friend_Edges".into());
        let config = GraphConfig::builder()
            .with_relationship_mapping(knows)
            .build()
            .unwrap();
        let json = serde_json::to_value(config).unwrap();
        assert_eq!(
            json["relationship_mappings"]["friend_edges"]["table"],
            "Friend_Edges"
        );
        let restored: GraphConfig = serde_json::from_value(json).unwrap();
        assert_eq!(
            restored
                .get_relationship_mapping("Knows")
                .unwrap()
                .table_name(),
            "Friend_Edges"
        );
        assert!(restored.get_relationship_mapping("friend_edges").is_none());
    }

    #[test]
    fn deserialized_aliased_config_rejects_a_repeated_logical_type() {
        let knows = RelationshipMapping::new("KNOWS", "src", "dst");
        let mut other = knows.clone();
        other.table = Some("friend_edges".into());
        let input = serde_json::json!({
            "relationship_mappings": {"a": knows, "friend_edges": other}
        });
        assert!(serde_json::from_value::<GraphConfig>(input).is_err());
    }

    #[test]
    fn duplicate_dotted_relationship_preserves_the_table_override() {
        let implicit = RelationshipMapping::new("friend.edges", "src", "dst");
        let mut explicit = implicit.clone();
        explicit.table = Some("friend.edges".into());

        let build = |first, second| {
            GraphConfig::builder()
                .with_relationship_mapping(first)
                .with_relationship_mapping(second)
                .build()
        };
        let mixed = [
            build(implicit.clone(), explicit.clone()),
            build(explicit.clone(), implicit.clone()),
        ];
        assert!(
            mixed
                .iter()
                .all(|r| matches!(r, Err(GraphError::ConfigError { .. }))),
            "mixed registrations must conflict in both orders: {mixed:?}"
        );

        assert!(build(implicit.clone(), implicit).is_ok());
        let mut other_case = explicit.clone();
        other_case.table = Some("FRIEND.EDGES".into());
        // Low-level mappings without a declared pair retain their idempotent registration.
        assert!(build(explicit, other_case).is_ok());
    }

    type Pair<'a> = (&'a str, &'a str, &'a str, Option<&'a str>);

    fn pairs(registrations: &[Pair]) -> Result<GraphConfig> {
        let mut builder = GraphConfig::builder()
            .node_table("Person", "id")
            .node_table("Company", "id")
            .node_table("City", "id");
        for &(kind, from, to, table) in registrations {
            builder = builder.rel_table_with_table(
                kind,
                from,
                to,
                "src",
                "dst",
                table.map(str::to_owned),
            );
        }
        builder.build()
    }

    const PERSON: Pair = ("LOCATED_IN", "Person", "City", Some("Person_Located_In"));
    const COMPANY: Pair = ("LOCATED_IN", "Company", "City", Some("company_located_in"));

    #[test]
    fn one_type_connects_several_pairs_whatever_the_registration_order() {
        for order in [[PERSON, COMPANY], [COMPANY, PERSON]] {
            let config = pairs(&order).unwrap();
            assert!(config.has_multi_pair_relationships());
            let tables: Vec<_> = config
                .relationship_mappings_for_type("located_in")
                .into_iter()
                .map(|m| (m.table_name(), config.relationship_plan_type(m)))
                .collect();
            assert_eq!(
                tables,
                [
                    ("company_located_in", "LOCATED_IN_pair1"),
                    ("Person_Located_In", "LOCATED_IN_pair2"),
                ]
            );
            // No single mapping, and no dataset or planning name is a type.
            for name in ["LOCATED_IN", "person_located_in", "LOCATED_IN_pair1"] {
                assert!(config.get_relationship_mapping(name).is_none(), "{name}");
            }
            assert!(config
                .relationship_mappings_for_type("person_located_in")
                .is_empty());
            let view = config.planning_view().unwrap();
            assert!(view.relationship_mappings_for_type("LOCATED_IN").is_empty());
            assert_eq!(view.table_for_type("located_in_PAIR2"), "Person_Located_In");

            let json = serde_json::to_string(&config).unwrap();
            let restored: GraphConfig = serde_json::from_str(&json).unwrap();
            assert_eq!(
                restored.relationship_mappings_for_type("LOCATED_IN").len(),
                2
            );
            assert_eq!(
                serde_json::to_value(restored).unwrap(),
                serde_json::from_str::<serde_json::Value>(&json).unwrap()
            );
        }
        let single = pairs(&[PERSON]).unwrap();
        assert!(!single.has_multi_pair_relationships());
        assert!(single.planning_view().is_none());
        assert_eq!(single.relationship_mappings_for_type("LOCATED_IN").len(), 1);
    }

    #[test]
    fn one_pair_may_keep_the_dataset_named_after_the_type() {
        let default = ("Located_In", "Person", "City", None);
        for order in [[default, COMPANY], [COMPANY, default]] {
            let config = pairs(&order).unwrap();
            let mappings = config.relationship_mappings_for_type("LOCATED_IN");
            assert_eq!(mappings.len(), 2);
            // One spelling for the type; the default dataset keeps its name.
            assert!(mappings.iter().all(|m| m.relationship_type == "Located_In"));
            assert!(config.get_relationship_mapping("located_in").is_none());
            let view = config.planning_view().unwrap();
            let branch = config.relationship_plan_type(mappings[1]);
            assert_eq!(view.table_for_type(branch), "Located_In");
        }
    }

    #[test]
    fn planning_names_avoid_the_configured_types() {
        let config = pairs(&[
            PERSON,
            COMPANY,
            ("located_in_PAIR1", "Person", "Person", None),
        ])
        .unwrap();
        let names: Vec<_> = config
            .relationship_mappings_for_type("LOCATED_IN")
            .into_iter()
            .map(|m| config.relationship_plan_type(m))
            .collect();
        assert_eq!(names, ["LOCATED_IN_pair2", "LOCATED_IN_pair3"]);
        assert!(config
            .get_relationship_mapping("LOCATED_IN_pair1")
            .is_some());
    }

    #[test]
    fn pairs_of_a_type_must_differ_in_nodes_and_dataset() {
        let error = |registrations: &[Pair]| pairs(registrations).unwrap_err().to_string();
        let message = error(&[
            ("LOCATED_IN", "Person", "City", None),
            ("LOCATED_IN", "Company", "City", None),
        ]);
        assert!(message.contains("registered twice"), "{message}");
        assert!(message.contains("table="), "{message}");
        for registrations in [
            [PERSON, PERSON],
            [PERSON, ("located_in", "PERSON", "city", Some("other"))],
            [("LOCATED_IN", "Person", "City", None), PERSON],
        ] {
            let message = error(&registrations);
            assert!(message.contains("same pair"), "{message}");
        }
        // Two pairs, one dataset.
        let message = error(&[
            PERSON,
            ("LOCATED_IN", "Company", "City", Some("person_located_in")),
        ]);
        assert!(message.contains("table="), "{message}");
    }

    #[test]
    fn two_mappings_cannot_share_a_type_or_a_dataset() {
        let mapping = |rel_type: &str, table: &str| {
            let mut mapping = RelationshipMapping::new(rel_type, "src", "dst");
            mapping.table = Some(table.to_owned());
            mapping
        };
        for second in [
            mapping("knows", "other_edges"),
            mapping("WORKS_AT", "Friend_Edges"),
        ] {
            assert!(GraphConfig::builder()
                .with_relationship_mapping(mapping("KNOWS", "friend_edges"))
                .with_relationship_mapping(second)
                .build()
                .is_err());
        }
    }

    #[test]
    fn test_mapping_iterators_keep_normalized_keys_and_original_labels() {
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .rel_table("KNOWS", "Person", "Person", "src", "dst")
            .build()
            .unwrap();
        let (key, node) = config.iter_node_mappings().next().unwrap();
        assert_eq!(key, "person");
        assert_eq!(node.label, "Person");
        assert!(std::ptr::eq(
            node,
            config.get_node_mapping("PERSON").unwrap()
        ));
        let (key, relationship) = config.iter_relationship_mappings().next().unwrap();
        assert_eq!(key, "knows");
        assert_eq!(relationship.relationship_type, "KNOWS");
        assert!(std::ptr::eq(
            relationship,
            config.get_relationship_mapping("KnOwS").unwrap()
        ));
    }

    #[test]
    fn test_graph_config_builder() {
        let config = GraphConfig::builder()
            .node_table("Person", "person_id")
            .node_table("Company", "company_id")
            .rel_table("WORKS_FOR", "Person", "Company", "person_id", "company_id")
            .build()
            .unwrap();

        assert_eq!(config.iter_node_mappings().len(), 2);
        assert_eq!(config.iter_relationship_mappings().len(), 1);

        let person_mapping = config.get_node_mapping("Person").unwrap();
        assert_eq!(person_mapping.id_field, "person_id");

        let works_for_mapping = config.get_relationship_mapping("WORKS_FOR").unwrap();
        assert_eq!(works_for_mapping.source_id_field, "person_id");
        assert_eq!(works_for_mapping.target_id_field, "company_id");
        assert_eq!(works_for_mapping.source_label.as_deref(), Some("Person"));
        assert_eq!(works_for_mapping.target_label.as_deref(), Some("Company"));
    }

    #[test]
    fn rel_table_endpoints_must_be_node_tables() {
        let result = GraphConfig::builder()
            .node_table("Person", "id")
            .rel_table("WORKS_FOR", "Person", "Company", "src", "dst")
            .build();
        let message = result.unwrap_err().to_string();
        assert!(message.contains("Company"), "{message}");
    }

    #[test]
    fn test_validation_empty_id_field() {
        let mut config = GraphConfig::default();
        config.node_mappings.insert(
            "Person".to_string(),
            NodeMapping {
                label: "Person".to_string(),
                id_field: "".to_string(),
                property_fields: Vec::new(),
                filter_conditions: None,
            },
        );

        assert!(config.validate().is_err());
    }

    #[test]
    fn deserialization_validates_through_the_builder() {
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .rel_table("KNOWS", "Person", "Person", "src", "dst")
            .build()
            .unwrap();
        let json = serde_json::to_string(&config).unwrap();
        let restored: GraphConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(restored.get_node_mapping("PERSON").unwrap().label, "Person");
        assert!(restored.get_relationship_mapping("knows").is_some());

        let unnormalized = json.replace("\"person\":", "\"Person\":");
        let message = serde_json::from_str::<GraphConfig>(&unnormalized)
            .unwrap_err()
            .to_string();
        assert!(message.contains("not normalized"), "{message}");
    }

    #[test]
    fn test_node_mapping_with_properties() {
        let mapping = NodeMapping::new("Person", "id")
            .with_properties(vec!["name".to_string(), "age".to_string()])
            .with_filter("age > 18".to_string());

        assert_eq!(mapping.property_fields.len(), 2);
        assert!(mapping.filter_conditions.is_some());
    }

    #[test]
    fn test_case_insensitive_node_label_lookup() {
        // Test that node label lookups are case-insensitive
        let config = GraphConfig::builder()
            .node_table("Person", "person_id")
            .node_table("Company", "company_id")
            .build()
            .unwrap();

        // All case variations should work
        assert!(config.get_node_mapping("Person").is_some());
        assert!(config.get_node_mapping("person").is_some());
        assert!(config.get_node_mapping("PERSON").is_some());
        assert!(config.get_node_mapping("PeRsOn").is_some());

        assert!(config.get_node_mapping("Company").is_some());
        assert!(config.get_node_mapping("company").is_some());
        assert!(config.get_node_mapping("COMPANY").is_some());

        // Non-existent labels should return None
        assert!(config.get_node_mapping("Unknown").is_none());
        assert!(config.get_node_mapping("unknown").is_none());

        // Verify we get the same mapping regardless of case
        let mapping1 = config.get_node_mapping("Person").unwrap();
        let mapping2 = config.get_node_mapping("person").unwrap();
        let mapping3 = config.get_node_mapping("PERSON").unwrap();

        assert_eq!(mapping1.id_field, mapping2.id_field);
        assert_eq!(mapping2.id_field, mapping3.id_field);
        assert_eq!(mapping1.id_field, "person_id");
    }

    #[test]
    fn test_case_insensitive_relationship_type_lookup() {
        // Test that relationship type lookups are case-insensitive
        let config = GraphConfig::builder()
            .node_table("Person", "person_id")
            .node_table("Company", "company_id")
            .rel_table("FOLLOWS", "Person", "Person", "src_id", "dst_id")
            .rel_table("WORKS_FOR", "Person", "Company", "person_id", "company_id")
            .build()
            .unwrap();

        // All case variations should work
        assert!(config.get_relationship_mapping("FOLLOWS").is_some());
        assert!(config.get_relationship_mapping("follows").is_some());
        assert!(config.get_relationship_mapping("Follows").is_some());

        assert!(config.get_relationship_mapping("WORKS_FOR").is_some());
        assert!(config.get_relationship_mapping("works_for").is_some());
        assert!(config.get_relationship_mapping("Works_For").is_some());

        // Non-existent types should return None
        assert!(config.get_relationship_mapping("UNKNOWN").is_none());
        assert!(config.get_relationship_mapping("unknown").is_none());

        // Verify we get the same mapping regardless of case
        let mapping1 = config.get_relationship_mapping("FOLLOWS").unwrap();
        let mapping2 = config.get_relationship_mapping("follows").unwrap();
        let mapping3 = config.get_relationship_mapping("Follows").unwrap();

        assert_eq!(mapping1.source_id_field, mapping2.source_id_field);
        assert_eq!(mapping2.source_id_field, mapping3.source_id_field);
        assert_eq!(mapping1.source_id_field, "src_id");
    }

    #[test]
    fn duplicate_registrations_must_match() {
        // A label registered again with another key, in any case, fails.
        let err = GraphConfig::builder()
            .node_table("Person", "id")
            .node_table("person", "badge")
            .build()
            .unwrap_err()
            .to_string();
        assert!(err.contains("'person'"), "{err}");
        assert!(err.contains("\"id\"") && err.contains("\"badge\""), "{err}");

        // A type registered again with other endpoints fails.
        let err = GraphConfig::builder()
            .node_table("Entity", "k")
            .node_table("Conflict", "k")
            .node_table("Document", "k")
            .rel_table("CITED_IN", "Entity", "Document", "src", "dst")
            .rel_table("CITED_IN", "Conflict", "Document", "src", "dst")
            .build()
            .unwrap_err()
            .to_string();
        assert!(err.contains("'CITED_IN'"), "{err}");
        assert!(err.contains("Entity") && err.contains("Conflict"), "{err}");

        // The same node mapping twice, even in another case, is kept once.
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .node_table("PERSON", "id")
            .rel_table("KNOWS", "Person", "Person", "src", "dst")
            .build()
            .unwrap();
        assert_eq!(config.iter_node_mappings().len(), 1);
        assert_eq!(config.get_node_mapping("person").unwrap().label, "Person");
        assert_eq!(config.iter_relationship_mappings().len(), 1);
    }
}
