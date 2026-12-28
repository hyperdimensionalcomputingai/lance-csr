// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Scan Operations
//!
//! Helpers for constructing table scans with qualified columns

use super::analysis::{PlanningContext, RelationshipInstance};
use crate::ast::{PropertyValue, RelationshipDirection};
use crate::case_insensitive::qualify_column;
use crate::config::RelationshipMapping;
use crate::error::Result;
use datafusion::common::Column;
use datafusion::functions_window::expr_fn::row_number;
use datafusion::logical_expr::{
    col, BinaryExpr, Expr, ExprFunctionExt, LogicalPlan, LogicalPlanBuilder, Operator,
};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// An internal output column identifying the edge walked by this hop.
pub(super) struct TrailIdentity<'a> {
    pub output: &'a str,
    pub stored: Option<&'a str>,
    pub filter_fields: Vec<String>,
}

/// Bind a property filter to its physical field spelling before scan aliasing.
pub(super) fn source_column(schema: &arrow_schema::Schema, name: &str) -> Expr {
    let physical = schema
        .fields()
        .iter()
        .find(|field| field.name().eq_ignore_ascii_case(name))
        .map_or(name, |field| field.name().as_str());
    col(Column::new_unqualified(physical))
}

// Forward declare DataFusionPlanner to add methods to it
use super::DataFusionPlanner;

impl DataFusionPlanner {
    /// Scan a node table source, apply inline property filters, and qualify columns as `var__col`.
    pub(crate) fn scan_node_source(
        &self,
        source: Arc<dyn datafusion::logical_expr::TableSource>,
        label: &str,
        variable: &str,
        properties: &HashMap<String, PropertyValue>,
    ) -> Result<LogicalPlan> {
        let schema = source.schema();
        let normalized_label = label.to_lowercase();
        let mut builder = LogicalPlanBuilder::scan(&normalized_label, source, None)
            .map_err(|e| self.plan_error(&format!("Failed to scan node source '{}'", label), e))?;

        if !properties.is_empty() {
            let filter_exprs: Vec<Expr> = properties
                .iter()
                .map(|(k, v)| {
                    let lit_expr = self
                        .unresolved_value_expr(&crate::ast::ValueExpression::Literal(v.clone()));
                    Expr::BinaryExpr(BinaryExpr {
                        left: Box::new(source_column(&schema, k)),
                        op: Operator::Eq,
                        right: Box::new(lit_expr),
                    })
                })
                .collect();
            let combined_filter = datafusion::logical_expr::utils::conjunction(filter_exprs)
                .ok_or_else(|| crate::error::GraphError::internal("non-empty property filters"))?;
            builder = builder
                .filter(combined_filter)
                .map_err(|e| self.plan_error("Failed to apply property filters", e))?;
        }

        let qualified_exprs: Vec<Expr> = schema
            .fields()
            .iter()
            .map(|field| {
                let qualified_name = qualify_column(variable, field.name());
                col(Column::new_unqualified(field.name())).alias(&qualified_name)
            })
            .collect();

        builder
            .project(qualified_exprs)
            .map_err(|e| self.plan_error("Failed to project qualified columns", e))?
            .build()
            .map_err(|e| self.plan_error("Failed to build scan plan", e))
    }

    /// Build a qualified node scan with property filters and column aliasing.
    ///
    /// When the node has an in-memory `NodeRows` index (unique primary key) and `properties`
    /// pins `id_field` to a single value or parameter, use an O(1) `NodeLookupNode` seeded
    /// from one row instead of scanning the table.
    pub(crate) fn build_scan(
        &self,
        _ctx: &PlanningContext,
        variable: &str,
        label: &str,
        properties: &HashMap<String, PropertyValue>,
    ) -> Result<LogicalPlan> {
        if let Some(cat) = &self.catalog {
            if let Some(source) = cat.node_source(label) {
                if let Some(plan) =
                    self.try_build_pk_lookup(label, variable, properties, &source)?
                {
                    return Ok(plan);
                }
                return self.scan_node_source(source, label, variable, properties);
            } else {
                return Err(crate::error::GraphError::ConfigError {
                    message: crate::error::unknown_node_label_message(label),
                    location: snafu::Location::new(file!(), line!(), column!()),
                });
            }
        }

        // No catalog attached - create empty source fallback for flexibility
        let empty_source = Arc::new(crate::SimpleTableSource::empty());
        let normalized_label = label.to_lowercase();
        LogicalPlanBuilder::scan(&normalized_label, empty_source, None)
            .map_err(|e| {
                self.plan_error(&format!("Failed to create table scan for '{}'", label), e)
            })?
            .build()
            .map_err(|e| self.plan_error("Failed to build scan plan", e))
    }

    fn try_build_pk_lookup(
        &self,
        label: &str,
        variable: &str,
        properties: &HashMap<String, PropertyValue>,
        source: &Arc<dyn datafusion::logical_expr::TableSource>,
    ) -> Result<Option<LogicalPlan>> {
        use crate::csr_expand::{is_supported_id_type, NodeLookupNode};
        use datafusion::logical_expr::Extension;

        let (Some(catalog), Some(mapping)) =
            (self.adjacency.as_ref(), self.config.get_node_mapping(label))
        else {
            return Ok(None);
        };
        let Some(rows) = catalog.nodes(label) else {
            return Ok(None);
        };
        let Some((pk_key, pk_value)) = properties
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(&mapping.id_field))
        else {
            return Ok(None);
        };
        if !matches!(
            pk_value,
            PropertyValue::Integer(_) | PropertyValue::String(_) | PropertyValue::Parameter(_)
        ) {
            return Ok(None);
        }
        let schema = source.schema();
        let Some(id_field) = schema
            .fields()
            .iter()
            .find(|f| f.name().eq_ignore_ascii_case(&mapping.id_field))
        else {
            return Ok(None);
        };
        if !is_supported_id_type(id_field.data_type()) {
            return Ok(None);
        }

        let key_col = "__root_lookup_key";
        let seed = if let PropertyValue::Parameter(name) = pk_value {
            let param_key = name.trim_start_matches('$').to_lowercase();
            let Some(pt) = self.parameter_types.get(&param_key) else {
                return Ok(None);
            };
            if pt != id_field.data_type() && !(pt.is_integer() && id_field.data_type().is_integer())
            {
                return Ok(None);
            }
            LogicalPlan::Extension(Extension {
                node: Arc::new(crate::csr_expand::ParamRowNode::try_new(
                    param_key,
                    key_col.to_string(),
                    id_field.data_type().clone(),
                )?),
            })
        } else {
            if matches!(pk_value, PropertyValue::String(_))
                && !matches!(
                    id_field.data_type(),
                    arrow_schema::DataType::Utf8
                        | arrow_schema::DataType::LargeUtf8
                        | arrow_schema::DataType::Utf8View
                )
            {
                return Ok(None);
            }
            if let PropertyValue::Integer(value) = pk_value {
                // A literal outside the key type (or a non-integer key) keeps the scan, whose
                // equality filter compares without narrowing and matches nothing.
                let fits = datafusion::common::ScalarValue::Int64(Some(*value))
                    .cast_to_with_options(
                        id_field.data_type(),
                        &arrow::compute::CastOptions {
                            safe: true,
                            ..Default::default()
                        },
                    )
                    .is_ok_and(|cast| !cast.is_null());
                if !id_field.data_type().is_integer() || !fits {
                    return Ok(None);
                }
            }
            let id_expr =
                self.unresolved_value_expr(&crate::ast::ValueExpression::Literal(pk_value.clone()));
            LogicalPlanBuilder::empty(true)
                .project(vec![datafusion::logical_expr::cast(
                    id_expr,
                    id_field.data_type().clone(),
                )
                .alias(key_col)])
                .and_then(|b| b.build())
                .map_err(|e| self.plan_error("Failed to build root lookup seed", e))?
        };

        let wanted: Vec<(String, String)> = schema
            .fields()
            .iter()
            .map(|f| (qualify_column(variable, f.name()), f.name().clone()))
            .collect();
        let lookup = NodeLookupNode::try_new(
            seed,
            key_col.to_string(),
            variable.to_string(),
            rows.clone(),
            &wanted,
        )?;
        let mut builder = LogicalPlanBuilder::from(LogicalPlan::Extension(Extension {
            node: Arc::new(lookup),
        }));

        // An unknown id produces a row of nulls from NodeLookup; drop it to match a scan.
        let id_col_name = qualify_column(variable, id_field.name());
        let mut filters = vec![col(Column::new_unqualified(&id_col_name)).is_not_null()];
        for (k, v) in properties {
            if k == pk_key {
                continue;
            }
            let Some(f) = schema
                .fields()
                .iter()
                .find(|f| f.name().eq_ignore_ascii_case(k))
            else {
                return Ok(None);
            };
            let lit_expr =
                self.unresolved_value_expr(&crate::ast::ValueExpression::Literal(v.clone()));
            filters.push(Expr::BinaryExpr(BinaryExpr {
                left: Box::new(col(Column::new_unqualified(qualify_column(
                    variable,
                    f.name(),
                )))),
                op: Operator::Eq,
                right: Box::new(lit_expr),
            }));
        }
        let combined =
            datafusion::logical_expr::utils::conjunction(filters).expect("at least id IS NOT NULL");
        builder = builder
            .filter(combined)
            .map_err(|e| self.plan_error("Failed to filter root lookup", e))?;

        let proj: Vec<Expr> = wanted
            .iter()
            .map(|(name, _)| col(Column::new_unqualified(name)))
            .collect();
        builder
            .project(proj)
            .and_then(|b| b.build())
            .map(Some)
            .map_err(|e| self.plan_error("Failed to project root lookup", e))
    }

    /// Build a qualified relationship scan with property filters.
    ///
    /// Carry the stored occurrence through filtering and reversal. A custom provider
    /// without addresses numbers rows within the original, directed endpoint pair.
    pub(super) fn build_relationship_scan(
        &self,
        rel_instance: &RelationshipInstance,
        rel_source: Arc<dyn datafusion::logical_expr::TableSource>,
        relationship_properties: &HashMap<String, PropertyValue>,
        rel_map: &RelationshipMapping,
        direction: &RelationshipDirection,
        identity: Option<TrailIdentity<'_>>,
    ) -> Result<LogicalPlan> {
        let rel_schema = rel_source.schema();
        let normalized_table = rel_map.table_name().to_lowercase();
        let mut rel_builder = LogicalPlanBuilder::scan(
            self.config.dataset_reference(&normalized_table),
            rel_source,
            None,
        )
        .map_err(|e| {
            self.plan_error(
                &format!("Failed to scan relationship '{}'", rel_instance.rel_type),
                e,
            )
        })?;

        let occurrence = match &identity {
            Some(id) if id.stored.is_none() => {
                let name = (0..)
                    .map(|i| format!("#trail occurrence {i}"))
                    .find(|name| rel_schema.field_with_name(name).is_err())
                    .expect("an unused occurrence column");
                let (src, dst) = Self::endpoint_columns(&rel_schema, rel_map)?;
                let (src, dst) = (
                    source_column(&rel_schema, &src),
                    source_column(&rel_schema, &dst),
                );
                // Equal keys are interchangeable only when all these hops' predicates
                // treat the rows alike. Give both scans the same order before filtering.
                let mut number = row_number().partition_by(vec![src.clone(), dst.clone()]);
                if !id.filter_fields.is_empty() {
                    let order = id
                        .filter_fields
                        .iter()
                        .map(|f| source_column(&rel_schema, f).sort(true, false))
                        .collect();
                    number = number.order_by(order);
                }
                let rank = number
                    .build()
                    .map_err(|e| self.plan_error("Failed to number parallel edges", e))?
                    .alias(&name);
                let mut fields: Vec<Expr> = rel_schema
                    .fields()
                    .iter()
                    .map(|f| source_column(&rel_schema, f.name()))
                    .collect();
                let key = datafusion::functions::core::expr_fn::named_struct(vec![
                    datafusion::logical_expr::lit("src"),
                    src,
                    datafusion::logical_expr::lit("dst"),
                    dst,
                    datafusion::logical_expr::lit("ordinal"),
                    col(Column::new_unqualified(&name)),
                ]);
                fields.push(key.alias(&name));
                rel_builder = rel_builder
                    .window(vec![rank])
                    .and_then(|b| b.project(fields))
                    .map_err(|e| self.plan_error("Failed to identify parallel edges", e))?;
                Some(name)
            }
            _ => None,
        };
        // Apply relationship property filters (e.g., -[r {since: 2020}]->)
        for (k, v) in relationship_properties.iter() {
            let lit_expr =
                self.unresolved_value_expr(&crate::ast::ValueExpression::Literal(v.clone()));
            let filter_expr = Expr::BinaryExpr(BinaryExpr {
                left: Box::new(source_column(&rel_schema, k)),
                op: Operator::Eq,
                right: Box::new(lit_expr),
            });
            rel_builder = rel_builder.filter(filter_expr).map_err(|e| {
                self.plan_error(
                    &format!("Failed to apply relationship filter on '{}'", k),
                    e,
                )
            })?;
        }

        let scan_schema = rel_builder.schema().inner().clone();
        rel_builder = self.with_reversed_edges(rel_builder, &scan_schema, rel_map, direction)?;

        // Use unique alias from rel_instance to avoid column conflicts
        let rel_qualified_exprs: Vec<Expr> = scan_schema
            .fields()
            .iter()
            .map(|field| {
                if let Some(id) = &identity {
                    if id.stored.or(occurrence.as_deref()) == Some(field.name().as_str()) {
                        return col(Column::new_unqualified(field.name())).alias(id.output);
                    }
                }
                let qualified_name = qualify_column(&rel_instance.alias, field.name());
                col(Column::new_unqualified(field.name())).alias(&qualified_name)
            })
            .collect();

        rel_builder = rel_builder
            .project(rel_qualified_exprs)
            .map_err(|e| self.plan_error("Failed to project relationship columns", e))?;
        rel_builder
            .build()
            .map_err(|e| self.plan_error("Failed to build relationship scan", e))
    }

    /// The physical names of a relationship's source and target id columns.
    pub(super) fn endpoint_columns(
        rel_schema: &arrow_schema::SchemaRef,
        rel_map: &RelationshipMapping,
    ) -> Result<(String, String)> {
        let field = |name: &str| {
            rel_schema
                .fields()
                .iter()
                .find(|f| f.name().eq_ignore_ascii_case(name))
                .map(|f| f.name().clone())
                .ok_or_else(|| crate::error::GraphError::PlanError {
                    message: format!("Relationship column '{}' not found", name),
                    location: snafu::Location::new(file!(), line!(), column!()),
                })
        };
        Ok((
            field(&rel_map.source_id_field)?,
            field(&rel_map.target_id_field)?,
        ))
    }

    /// For an undirected pattern, append a reversed copy of every edge (source and
    /// target swapped) to the relationship scan. The joins then treat an undirected
    /// pattern exactly like an outgoing one, and each edge matches from both ends,
    /// as Cypher requires. Self-loops are left out of the copy so they match once.
    /// Upstream joined undirected patterns on the outgoing keys only, which silently
    /// dropped every match that needed an incoming edge.
    fn with_reversed_edges(
        &self,
        builder: LogicalPlanBuilder,
        rel_schema: &arrow_schema::SchemaRef,
        rel_map: &RelationshipMapping,
        direction: &RelationshipDirection,
    ) -> Result<LogicalPlanBuilder> {
        if *direction != RelationshipDirection::Undirected {
            return Ok(builder);
        }
        let (src, dst) = Self::endpoint_columns(rel_schema, rel_map)?;
        let swapped: Vec<Expr> = rel_schema
            .fields()
            .iter()
            .map(|f| match f.name() {
                n if *n == src => col(Column::new_unqualified(&dst)).alias(&src),
                n if *n == dst => col(Column::new_unqualified(&src)).alias(&dst),
                n => col(Column::new_unqualified(n)),
            })
            .collect();
        let reversed = builder
            .clone()
            .filter(col(Column::new_unqualified(&src)).not_eq(col(Column::new_unqualified(&dst))))
            .and_then(|b| b.project(swapped))
            .and_then(|b| b.build())
            .map_err(|e| self.plan_error("Failed to reverse undirected edges", e))?;
        builder
            .union(reversed)
            .map_err(|e| self.plan_error("Failed to union undirected edges", e))
    }

    /// Get the expected qualified column names for variable-length path results
    ///
    /// Derives the column set from actual source and target node schemas rather than
    /// using fragile prefix matching. This prevents accidentally including intermediate
    /// node columns or missing renamed properties.
    pub(crate) fn get_expected_varlength_columns(
        &self,
        ctx: &PlanningContext,
        source_variable: &str,
        target_variable: &str,
    ) -> Result<HashSet<String>> {
        let mut expected = HashSet::new();

        let Some(cat) = &self.catalog else {
            return Ok(expected);
        };

        // Get source node label and schema
        if let Some(source_label) = ctx.analysis.var_to_label.get(source_variable) {
            if let Some(source) = cat.node_source(source_label) {
                for field in source.schema().fields() {
                    expected.insert(qualify_column(source_variable, field.name()));
                }
            }
        }

        // Get target node label and schema
        if let Some(target_label) = ctx.analysis.var_to_label.get(target_variable) {
            if let Some(target) = cat.node_source(target_label) {
                for field in target.schema().fields() {
                    expected.insert(qualify_column(target_variable, field.name()));
                }
            }
        }

        Ok(expected)
    }
}

#[cfg(test)]
mod tests {
    use crate::ast::{PropertyRef, PropertyValue, ValueExpression};
    use crate::datafusion_planner::{
        test_fixtures::{make_catalog, person_config, person_scan},
        DataFusionPlanner, GraphPhysicalPlanner,
    };
    use crate::logical_plan::{LogicalOperator, ProjectionItem};

    #[tokio::test]
    async fn test_mixed_case_physical_fields_and_inline_filter() {
        use arrow_array::{Int64Array, RecordBatch, StringArray};
        use datafusion::execution::context::SessionContext;
        use std::sync::Arc;

        let ctx = SessionContext::new();
        ctx.register_batch(
            "person",
            RecordBatch::try_from_iter(vec![
                ("ID", Arc::new(Int64Array::from(vec![1, 2])) as _),
                (
                    "firstName",
                    Arc::new(StringArray::from(vec!["Bill", "Alice"])) as _,
                ),
            ])
            .unwrap(),
        )
        .unwrap();
        let config = person_config();
        for query in [
            "MATCH (p:Person {FIRSTNAME: 'Alice'}) RETURN p.id AS id",
            "MATCH (p:Person) WHERE p.firstName = 'Alice' RETURN p.ID AS id",
        ] {
            let result = crate::query::CypherQuery::new(query)
                .unwrap()
                .with_config(config.clone())
                .execute_with_context(ctx.clone())
                .await
                .unwrap();
            assert_eq!(result.num_rows(), 1);
            assert_eq!(
                result
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                2
            );
        }
    }

    #[test]
    fn test_df_planner_inline_property_filter() {
        let mut props = std::collections::HashMap::new();
        props.insert(
            "name".to_string(),
            PropertyValue::String("Alice".to_string()),
        );

        let mut scan = person_scan("n");
        if let LogicalOperator::ScanByLabel { properties, .. } = &mut scan {
            *properties = props;
        }

        let planner = DataFusionPlanner::with_catalog(person_config(), make_catalog());
        let df_plan = planner.plan(&scan).unwrap();

        let s = format!("{:?}", df_plan);
        assert!(s.contains("Filter"), "plan missing Filter: {}", s);
        assert!(s.contains("TableScan"), "plan missing TableScan: {}", s);
        assert!(
            s.contains("Person") || s.contains("person"),
            "plan missing table name: {}",
            s
        );
    }

    #[test]
    fn test_scan_aliasing_projects_variable_prefixed_columns() {
        // MATCH (n:Person) RETURN n.name
        let scan = person_scan("n");
        let project = LogicalOperator::Project {
            input: Box::new(scan),
            projections: vec![ProjectionItem {
                expression: ValueExpression::Property(PropertyRef {
                    variable: "n".into(),
                    property: "name".into(),
                }),
                alias: None,
            }],
        };

        let cfg = crate::config::GraphConfig::builder()
            .node_table("Person", "id")
            .build()
            .unwrap();
        let planner = DataFusionPlanner::with_catalog(cfg, make_catalog());
        let df_plan = planner.plan(&project).unwrap();

        let s = format!("{:?}", df_plan);
        assert!(s.contains("Projection"), "plan missing Projection: {}", s);
        assert!(
            s.contains("n__name"),
            "missing qualified projected column n__name: {}",
            s
        );
    }

    #[test]
    fn test_temp_variable_with_underscores_in_source() {
        // Test that temporary variables work correctly when source variable contains underscores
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
        let planner = DataFusionPlanner::with_catalog(cfg, make_catalog());

        // Create a scan with a variable name containing underscores
        let scan = LogicalOperator::ScanByLabel {
            variable: "foo_bar".to_string(), // Variable with underscores
            label: "Person".to_string(),
            properties: Default::default(),
        };

        let var_expand = LogicalOperator::VariableLengthExpand {
            input: Box::new(scan),
            source_variable: "foo_bar".to_string(), // Will generate _temp_foo_bar_1
            target_variable: "baz".to_string(),
            target_label: "Person".to_string(),
            relationship_types: vec!["KNOWS".to_string()],
            direction: crate::ast::RelationshipDirection::Outgoing,
            min_length: Some(2),
            max_length: Some(2),
            relationship_variable: None,
            properties: Default::default(),
            target_properties: Default::default(),
        };

        let result = planner.plan(&var_expand);

        // Should succeed - the temp variable parsing should handle underscores correctly
        assert!(
            result.is_ok(),
            "Should handle source variables with underscores: {:?}",
            result.err()
        );
    }

    #[test]
    fn test_scan_missing_node_label_with_catalog_fails_fast() {
        // Test that when a catalog is attached, scanning a non-existent label fails fast
        // This catches typos and configuration issues at planning time
        let cfg = crate::config::GraphConfig::builder()
            .node_table("Person", "id")
            .build()
            .unwrap();
        let planner = DataFusionPlanner::with_catalog(cfg, make_catalog());

        let scan = LogicalOperator::ScanByLabel {
            variable: "x".to_string(),
            label: "NonExistentLabel".to_string(), // This label doesn't exist in catalog
            properties: Default::default(),
        };

        let result = planner.plan(&scan);

        // Should return ConfigError with helpful message
        assert!(
            result.is_err(),
            "Should fail when catalog exists but label is missing"
        );
        match result {
            Err(crate::error::GraphError::ConfigError { message, .. }) => {
                assert!(
                    message.contains("NonExistentLabel"),
                    "Error should mention the missing label"
                );
                assert!(
                    message.contains("doesn't exist"),
                    "Error should indicate label not found"
                );
            }
            _ => panic!("Expected ConfigError for missing node label"),
        }
    }

    #[test]
    fn test_scan_without_catalog_uses_empty_source() {
        // Test that when no catalog is attached, scanning creates an empty source fallback
        // This allows DataFusionPlanner::new() to work without requiring a catalog
        let cfg = crate::config::GraphConfig::builder()
            .node_table("Person", "id")
            .build()
            .unwrap();
        let planner = DataFusionPlanner::new(cfg); // No catalog attached

        let scan = LogicalOperator::ScanByLabel {
            variable: "x".to_string(),
            label: "AnyLabel".to_string(), // Any label works without catalog
            properties: Default::default(),
        };

        let result = planner.plan(&scan);

        // Should succeed with empty source fallback
        assert!(
            result.is_ok(),
            "Should succeed with empty source when no catalog attached"
        );
    }

    #[test]
    fn test_expand_with_missing_relationship() {
        let cfg = crate::config::GraphConfig::builder()
            .node_table("Person", "id")
            .rel_table("KNOWS", "Person", "Person", "src_id", "dst_id")
            .build()
            .unwrap();
        let planner = DataFusionPlanner::with_catalog(cfg, make_catalog());

        let scan = LogicalOperator::ScanByLabel {
            variable: "a".to_string(),
            label: "Person".to_string(),
            properties: Default::default(),
        };

        let expand = LogicalOperator::Expand {
            input: Box::new(scan),
            source_variable: "a".to_string(),
            target_variable: "b".to_string(),
            target_label: "Person".to_string(),
            relationship_types: vec!["NONEXISTENT_REL".to_string()], // Doesn't exist
            direction: crate::ast::RelationshipDirection::Outgoing,
            relationship_variable: None,
            properties: Default::default(),
            target_properties: Default::default(),
            edge_occurrence: None,
        };

        // An unknown type is an error that names it, not a hop that is dropped.
        let err = planner.plan(&expand).unwrap_err().to_string();
        assert!(
            err.contains("Relationship type 'NONEXISTENT_REL' doesn't exist"),
            "{err}"
        );
    }
}
