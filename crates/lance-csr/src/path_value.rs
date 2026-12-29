// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The lance-csr Authors

//! Arrow values for paths and their entities. Properties live in a marked child so
//! user property names cannot collide with identity or endpoint metadata.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Int64Array, ListArray, StructArray, UInt32Array};
use arrow::buffer::OffsetBuffer;
use arrow::compute::take;
use arrow_schema::{DataType, Field, FieldRef, Fields};
use datafusion::common::Result;

use crate::case_insensitive::EqIgnoreCase;

pub(crate) const PROPERTIES: &str = "__lance_csr_properties";
pub(crate) const IDENTITY: &str = "__lance_csr_identity";
pub(crate) const START: &str = "__lance_csr_start";
pub(crate) const END: &str = "__lance_csr_end";
const ENTITY: &str = "lance_csr.entity";
/// Reserved prefix for the configured type carried beside a flat relationship.
pub(crate) const RELATIONSHIP_TYPE_PREFIX: &str = "__lance_csr_type__";

pub(crate) fn relationship_type_column(variable: &str) -> String {
    format!("{RELATIONSHIP_TYPE_PREFIX}{}", variable.to_lowercase())
}

/// Reserved prefixes for the table a variable's row comes from, carried beside a node or
/// relationship that MATCH alternatives read from different tables. Ids repeat across
/// tables, so a row is identified by both.
const NODE_TABLE_PREFIX: &str = "__lance_csr_node__";
const EDGE_TABLE_PREFIX: &str = "__lance_csr_edge__";
/// Reserved prefix for a hop's physical edge occurrence ID, carried internally to
/// enforce openCypher relationship uniqueness across parallel edges.
pub(crate) const EDGE_OCCURRENCE_PREFIX: &str = "__lance_csr_edge_occ__";

pub(crate) fn node_table_column(variable: &str) -> String {
    format!("{NODE_TABLE_PREFIX}{}", variable.to_lowercase())
}

pub(crate) fn edge_table_column(variable: &str) -> String {
    format!("{EDGE_TABLE_PREFIX}{}", variable.to_lowercase())
}

/// Whether a column is carried for planning alone, and never a result.
pub(crate) fn is_internal_column(name: &str) -> bool {
    [
        RELATIONSHIP_TYPE_PREFIX,
        NODE_TABLE_PREFIX,
        EDGE_TABLE_PREFIX,
        EDGE_OCCURRENCE_PREFIX,
    ]
    .iter()
    .any(|prefix| name.starts_with(prefix))
}

/// Field metadata of a node's or relationship's flat result columns, by lowercase column
/// name (see [`entity_column_metadata`]).
pub(crate) type EntityColumns = HashMap<String, HashMap<String, String>>;

/// The metadata naming the node or relationship a flat result column belongs to. `role` is
/// `key`, `source` or `target`; `label` is left out when it is not fixed.
pub(crate) fn entity_column_metadata(
    kind: &str,
    variable: &str,
    label: Option<&str>,
    property: &str,
    role: Option<&str>,
) -> HashMap<String, String> {
    let mut metadata = HashMap::from([
        (ENTITY.to_string(), kind.to_string()),
        ("lance_csr.variable".to_string(), variable.to_string()),
        ("lance_csr.property".to_string(), property.to_string()),
    ]);
    if let Some(label) = label {
        metadata.insert("lance_csr.label".into(), label.into());
    }
    if let Some(role) = role {
        metadata.insert(format!("lance_csr.{role}"), "true".into());
    }
    metadata
}

/// `schema` with `columns`' metadata added to the fields they name. Only the schema
/// changes, so batches take it without copying data.
pub(crate) fn tag_entity_columns(
    schema: &arrow_schema::SchemaRef,
    columns: &EntityColumns,
) -> arrow_schema::SchemaRef {
    let fields =
        schema
            .fields()
            .iter()
            .map(|field| match columns.get(&field.name().to_lowercase()) {
                Some(tags) => {
                    let mut metadata = field.metadata().clone();
                    metadata.extend(tags.iter().map(|(k, v)| (k.clone(), v.clone())));
                    Arc::new(field.as_ref().clone().with_metadata(metadata))
                }
                None => field.clone(),
            });
    Arc::new(arrow_schema::Schema::new_with_metadata(
        fields.collect::<Fields>(),
        schema.metadata().clone(),
    ))
}

pub(crate) fn entity_kind(data_type: &DataType) -> Option<&str> {
    let DataType::Struct(fields) = data_type else {
        return None;
    };
    fields.first()?.metadata().get(ENTITY).map(String::as_str)
}

/// Widen marked entity properties across MATCH alternatives, including inside path
/// lists and relationship endpoints. Ordinary columns keep the first branch's type.
pub(crate) fn merge_branch_field(left: &FieldRef, right: &FieldRef) -> Result<FieldRef> {
    if left.data_type() == right.data_type() {
        return Ok(left.clone());
    }
    let data_type = match (left.data_type(), right.data_type()) {
        (DataType::Struct(a), DataType::Struct(b))
            if left.metadata().contains_key(ENTITY)
                && left.metadata().get(ENTITY) == right.metadata().get(ENTITY) =>
        {
            DataType::Struct(crate::path_inventory::property_fields([a, b])?)
        }
        (DataType::Struct(a), DataType::Struct(b))
            if a.len() == b.len() && a.iter().zip(b).all(|(l, r)| l.name() == r.name()) =>
        {
            let children = a.iter().zip(b).map(|(l, r)| merge_branch_field(l, r));
            DataType::Struct(children.collect::<Result<Fields>>()?)
        }
        (DataType::List(a), DataType::List(b)) => DataType::List(merge_branch_field(a, b)?),
        _ => return Ok(left.clone()),
    };
    Ok(Arc::new(left.as_ref().clone().with_data_type(data_type)))
}

pub(crate) fn entity_type(
    properties: Fields,
    kind: &str,
    node_type: Option<&DataType>,
) -> DataType {
    let mut fields = vec![
        Field::new(PROPERTIES, DataType::Struct(properties), false)
            .with_metadata(HashMap::from([(ENTITY.into(), kind.into())])),
        Field::new(
            IDENTITY,
            DataType::Struct(
                vec![
                    Field::new("label", DataType::Utf8, false),
                    Field::new("id", DataType::Int64, false),
                ]
                .into(),
            ),
            false,
        ),
    ];
    if let Some(node_type) = node_type {
        fields.push(Field::new(START, node_type.clone(), true));
        fields.push(Field::new(END, node_type.clone(), true));
    }
    DataType::Struct(fields.into())
}

pub(crate) fn path_type(node_type: DataType, relationship_type: DataType) -> DataType {
    let list = |t| DataType::List(Arc::new(Field::new("item", t, true)));
    DataType::Struct(
        vec![
            Field::new("length", DataType::Int64, false),
            Field::new("nodes", list(DataType::Int64), false),
            Field::new("node_records", list(node_type), false),
            Field::new("relationships", list(relationship_type), false),
        ]
        .into(),
    )
}

pub(crate) fn struct_array(data_type: &DataType, columns: Vec<ArrayRef>) -> StructArray {
    let DataType::Struct(fields) = data_type else {
        unreachable!("entity/path struct")
    };
    StructArray::new(fields.clone(), columns, None)
}

/// Ordered row references, independent of property equality or edge endpoints.
#[derive(Debug, Clone)]
pub(crate) struct PathRows {
    pub nodes: Vec<u32>,
    pub edges: Vec<u32>,
    /// Node positions at the written segment boundaries (variable segments may have many hops).
    pub boundaries: Vec<usize>,
}

pub(crate) fn paths_array(
    paths: &[PathRows],
    nodes: &StructArray,
    edges: &StructArray,
) -> Result<ArrayRef> {
    let node_rows =
        UInt32Array::from_iter_values(paths.iter().flat_map(|p| p.nodes.iter().copied()));
    let edge_rows =
        UInt32Array::from_iter_values(paths.iter().flat_map(|p| p.edges.iter().copied()));
    let selected_nodes = take(nodes, &node_rows, None)?;
    let selected_edges = take(edges, &edge_rows, None)?;
    let ids = selected_nodes
        .as_struct()
        .column(1)
        .as_struct()
        .column(1)
        .clone();
    let list = |values: ArrayRef, lengths: Vec<usize>| -> ArrayRef {
        Arc::new(ListArray::new(
            Arc::new(Field::new("item", values.data_type().clone(), true)),
            OffsetBuffer::from_lengths(lengths),
            values,
            None,
        ))
    };
    let node_lengths: Vec<_> = paths.iter().map(|p| p.nodes.len()).collect();
    let edge_lengths: Vec<_> = paths.iter().map(|p| p.edges.len()).collect();
    let data_type = path_type(nodes.data_type().clone(), edges.data_type().clone());
    Ok(Arc::new(struct_array(
        &data_type,
        vec![
            Arc::new(Int64Array::from_iter_values(
                paths.iter().map(|p| p.edges.len() as i64),
            )),
            list(ids, node_lengths.clone()),
            list(selected_nodes, node_lengths),
            list(selected_edges, edge_lengths),
        ],
    )))
}

/// Homogeneous length/nodes queries, including WITH aliases, keep their CSR plan.
/// Returned path values, relationship access and containers need actual path records.
pub(crate) fn needs_values(
    query: &crate::ast::CypherQuery,
    config: &crate::config::GraphConfig,
) -> bool {
    use crate::ast::{BooleanExpression as B, GraphPattern, ReadingClause, ValueExpression as V};
    let mut names = HashSet::new();
    for clause in query.all_reading_clauses() {
        if let ReadingClause::Match(m) = clause {
            for pattern in &m.patterns {
                if let GraphPattern::Path(path) = pattern {
                    if path.variable.is_some() {
                        return true;
                    }
                    if path.shortest.is_some() {
                        // Numeric keys alone cannot distinguish nodes in different labels,
                        // even when both endpoints have the same label on an undirected path.
                        let crosses_labels = path.segments.iter().any(|segment| {
                            segment.relationship.types.iter().any(|kind| {
                                config
                                    .get_relationship_mapping(kind)
                                    .is_some_and(|mapping| {
                                        mapping
                                            .source_label
                                            .as_deref()
                                            .zip(mapping.target_label.as_deref())
                                            .is_some_and(|(source, target)| {
                                                !source.eq_ignore_case(target)
                                            })
                                    })
                            })
                        });
                        let different_ends = path
                            .start_node
                            .labels
                            .first()
                            .zip(path.segments.last().and_then(|s| s.end_node.labels.first()))
                            .is_some_and(|(source, target)| !source.eq_ignore_case(target));
                        if crosses_labels || different_ends {
                            return true;
                        }
                        if let Some(name) = path.shortest.as_ref().and_then(|s| s.variable.as_ref())
                        {
                            names.insert(name.to_lowercase());
                        }
                    }
                }
            }
        }
    }
    // A bare WITH only renames/carries a path; inspect its eventual consumers instead.
    let with_clauses = query
        .with_clause
        .iter()
        .chain(query.further_with_stages.iter().map(|s| &s.with_clause));
    for with in with_clauses.clone() {
        for item in &with.items {
            if let (V::Variable(name), Some(alias)) = (&item.expression, &item.alias) {
                if names.contains(&name.to_lowercase()) {
                    names.insert(alias.to_lowercase());
                }
            }
        }
    }
    if query
        .union_branches
        .iter()
        .any(|branch| needs_values(&branch.query, config))
    {
        return true;
    }
    let bare_with_vars: HashSet<*const V> = with_clauses
        .flat_map(|w| &w.items)
        .filter(
            |item| matches!(&item.expression, V::Variable(n) if names.contains(&n.to_lowercase())),
        )
        .map(|item| &item.expression as *const V)
        .collect();
    let mut needed = false;
    query.for_each_scope_expr(&mut |expr| {
        if needed {
            return;
        }
        if matches!(expr, crate::ast::ExprRef::Value(v) if bare_with_vars.contains(&(v as *const V)))
        {
            return;
        }
        crate::ast::walk_expr(expr, &mut |node| {
            if needed {
                return false;
            }
            match node {
                crate::ast::ExprRef::Value(V::ScalarFunction { name, args })
                    if matches!(name.to_lowercase().as_str(), "length" | "nodes")
                        && matches!(args.as_slice(), [V::Variable(n)] if names.contains(&n.to_lowercase())) =>
                {
                    false
                }
                crate::ast::ExprRef::Value(V::ScalarFunction { name, .. })
                    if matches!(
                        name.to_lowercase().as_str(),
                        "relationships" | "startnode" | "endnode"
                    ) =>
                {
                    needed = true;
                    false
                }
                crate::ast::ExprRef::Value(V::Variable(name))
                    if names.contains(&name.to_lowercase()) =>
                {
                    needed = true;
                    false
                }
                crate::ast::ExprRef::Boolean(
                    B::IsNull(V::Variable(n)) | B::IsNotNull(V::Variable(n)),
                ) if names.contains(&n.to_lowercase()) => false,
                _ => true,
            }
        });
    });
    needed
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn branch_alignment_rejects_conflicting_entity_properties() {
        let node = |data_type| {
            let properties = vec![Field::new("value", data_type, true)].into();
            Arc::new(Field::new("n", entity_type(properties, "node", None), true))
        };
        let error = merge_branch_field(&node(DataType::Utf8), &node(DataType::Int64)).unwrap_err();
        assert!(error
            .to_string()
            .contains("conflicting Arrow types for property 'value'"));
    }

    #[test]
    fn direct_shortest_queries_keep_the_csr_route() {
        let config = crate::config::GraphConfig::builder()
            .node_table("Person", "id")
            .node_table("Place", "id")
            .rel_table("R", "Person", "Person", "src", "dst")
            .rel_table("LIVES", "Person", "Place", "src", "dst")
            .build()
            .unwrap();
        let prefix = "MATCH p = shortestPath((a:Person)-[:R*]-(b:Person)) ";
        for (suffix, rich) in [
            ("RETURN length(p), nodes(p)", false),
            ("RETURN p IS NULL, p IS NOT NULL", false),
            (
                "RETURN CASE p IS NULL WHEN true THEN -1 ELSE length(p) END",
                false,
            ),
            (
                "RETURN CASE WHEN p IS NOT NULL THEN length(p) ELSE -1 END",
                false,
            ),
            (
                "WITH p AS q WHERE q IS NOT NULL OR NOT q IS NULL RETURN length(q)",
                false,
            ),
            ("RETURN p, p IS NULL", true),
            ("RETURN relationships(p) IS NULL", true),
            ("RETURN [n IN nodes(p) | n.id]", false),
            ("WITH p RETURN nodes(p)", false),
            (
                "WITH p AS q WITH q AS r RETURN [n IN nodes(r) | n.id]",
                false,
            ),
            ("WITH p AS q RETURN q", true),
            ("WITH p AS q RETURN relationships(q)", true),
            (
                "WITH p AS q WITH collect(q) AS ps UNWIND ps AS r RETURN nodes(r)",
                true,
            ),
            ("RETURN p", true),
            ("RETURN relationships(p)", true),
            ("RETURN length(head(collect(p)))", true),
            ("WITH collect(p) AS ps UNWIND ps AS p RETURN nodes(p)", true),
            (
                "WHERE EXISTS { MATCH (b)-[:R]->(c:Person) WHERE length(p) = 1 } RETURN length(p)",
                false,
            ),
            (
                "WHERE EXISTS { MATCH (b)-[:R]->(c:Person) WHERE size(relationships(p)) = 1 } RETURN length(p)",
                true,
            ),
            (
                "RETURN EXISTS { MATCH (b)-[:R]->(c:Person) WHERE size(relationships(p)) = 1 } AS v",
                true,
            ),
        ] {
            let query = crate::parser::parse_cypher_query(&format!("{prefix}{suffix}")).unwrap();
            assert_eq!(needs_values(&query, &config), rich, "{suffix}");
        }
    }

    #[test]
    fn cross_label_shortest_paths_need_typed_identity() {
        let config = crate::config::GraphConfig::builder()
            .node_table("Person", "id")
            .node_table("Place", "id")
            .rel_table("LIVES", "Person", "Place", "src", "dst")
            .build()
            .unwrap();
        for ends in ["(b:Place)", "(b:Person)", "(b)"] {
            let query = crate::parser::parse_cypher_query(&format!(
                "MATCH p = shortestPath((a:Person)-[:LIVES*0..]-{ends}) RETURN nodes(p)"
            ))
            .unwrap();
            assert!(needs_values(&query, &config));
        }
        let query = crate::parser::parse_cypher_query(
            "RETURN 0 AS n UNION MATCH p = shortestPath((a:Person)-[:LIVES*0..]->(b:Place)) RETURN length(p) AS n",
        )
        .unwrap();
        assert!(needs_values(&query, &config));
    }
}
