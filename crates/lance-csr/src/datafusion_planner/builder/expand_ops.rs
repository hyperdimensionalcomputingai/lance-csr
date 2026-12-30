// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Graph traversal operations: Expand and Variable-Length Expand

use crate::ast::RelationshipDirection;
use crate::case_insensitive::{qualify_column, EqIgnoreCase};
use crate::datafusion_planner::analysis::{bound_relationship_types, PlanningContext};
use crate::datafusion_planner::join_ops::{SourceJoinParams, TargetJoinParams};
use crate::datafusion_planner::DataFusionPlanner;
use crate::error::Result;
use crate::logical_plan::*;
use datafusion::logical_expr::{col, lit, Expr, JoinType, LogicalPlan, LogicalPlanBuilder};
use std::collections::HashMap;
use std::sync::Arc;

/// A relationship variable that an earlier hop bound, met again in a pattern.
struct BoundRelationship<'a> {
    variable: &'a str,
    rel_map: &'a crate::config::RelationshipMapping,
    rel_schema: arrow_schema::SchemaRef,
    /// When this hop's type matches the bound one. `None`: never, so it matches nothing.
    same_type: Option<Expr>,
}

impl DataFusionPlanner {
    /// Build a relationship expansion (graph traversal) as a series of joins
    #[allow(clippy::too_many_arguments)]
    pub(super) fn build_expand(
        &self,
        ctx: &mut PlanningContext,
        input: &LogicalOperator,
        filtered: Option<&str>,
        source_variable: &str,
        target_variable: &str,
        target_label: &str,
        relationship_types: &[String],
        direction: &RelationshipDirection,
        relationship_variable: Option<&str>,
        relationship_properties: &HashMap<String, crate::ast::PropertyValue>,
        target_properties: &HashMap<String, crate::ast::PropertyValue>,
        edge_occurrence: Option<&str>,
    ) -> Result<LogicalPlan> {
        // A filter below an expansion can belong to a previous MATCH with its
        // own selective start. Only carry this hint down consecutive hops.
        let below = filtered.filter(|_| matches!(input, LogicalOperator::Expand { .. }));
        let left_plan = self.build_with_filter(ctx, input, below)?;
        let plan = self.expand_plan(
            ctx,
            input,
            left_plan,
            filtered,
            source_variable,
            target_variable,
            target_label,
            relationship_types,
            direction,
            relationship_variable,
            relationship_properties,
            target_properties,
            edge_occurrence,
        )?;
        self.with_relationship_type(ctx, plan, relationship_variable, relationship_types)
    }

    /// `plan` plus the configured type of the fixed-length relationship `variable`, when
    /// the query reads its `type()` or `labels()`: one literal per hop, null where the hop
    /// matched nothing (an outer expansion leaves its endpoint null). Other plans, and
    /// hops whose type column an earlier binding of the same edge already holds, are
    /// returned unchanged.
    pub(crate) fn with_relationship_type(
        &self,
        ctx: &PlanningContext,
        plan: LogicalPlan,
        variable: Option<&str>,
        relationship_types: &[String],
    ) -> Result<LogicalPlan> {
        use datafusion::common::Column;
        let Some(variable) = variable else {
            return Ok(plan);
        };
        if !ctx
            .requested_types
            .is_some_and(|vars| vars.contains(&variable.to_lowercase()))
        {
            return Ok(plan);
        }
        let column = crate::path_value::relationship_type_column(variable);
        let schema = plan.schema();
        if schema.has_column_with_unqualified_name(&column) {
            return Ok(plan);
        }
        let [kind] = relationship_types else {
            return Err(crate::error::GraphError::internal(
                "a fixed-length branch must have one relationship type",
            ));
        };
        let Some(mapping) = self.config.get_relationship_mapping(kind) else {
            return Ok(plan);
        };
        // Both endpoints of a matched edge are present; an outer row lacks its neighbour.
        let Some(guard) = [&mapping.source_id_field, &mapping.target_id_field]
            .map(|field| qualify_column(variable, field))
            .into_iter()
            .filter(|name| schema.has_column_with_unqualified_name(name))
            .map(|name| col(Column::new_unqualified(name)).is_not_null())
            .reduce(Expr::and)
        else {
            return Ok(plan);
        };
        let label = datafusion::logical_expr::when(guard, lit(mapping.relationship_type.clone()))
            .end()
            .map_err(|e| self.plan_error("Failed to build relationship type", e))?;
        let mut exprs: Vec<Expr> = schema
            .iter()
            .map(|(qualifier, field)| Expr::Column(Column::new(qualifier.cloned(), field.name())))
            .collect();
        exprs.push(label.alias(column));
        LogicalPlanBuilder::from(plan)
            .project(exprs)
            .and_then(|b| b.build())
            .map_err(|e| self.plan_error("Failed to add relationship type", e))
    }

    /// One relationship hop on top of `left_plan`, the plan of `input`: a CSR expansion when
    /// one applies, otherwise relationship scan + joins. Shared by matched and optional hops.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn expand_plan(
        &self,
        ctx: &mut PlanningContext,
        input: &LogicalOperator,
        left_plan: LogicalPlan,
        filtered: Option<&str>,
        source_variable: &str,
        target_variable: &str,
        target_label: &str,
        relationship_types: &[String],
        direction: &RelationshipDirection,
        relationship_variable: Option<&str>,
        relationship_properties: &HashMap<String, crate::ast::PropertyValue>,
        target_properties: &HashMap<String, crate::ast::PropertyValue>,
        edge_occurrence: Option<&str>,
    ) -> Result<LogicalPlan> {
        // Get the unique relationship instance for this expand operation
        let Some(cat) = &self.catalog else {
            // Fallback: pass-through if catalog not available
            return Ok(left_plan);
        };

        let Some(rel_type) = relationship_types.first() else {
            return Ok(left_plan);
        };

        let rel_instance = ctx.next_relationship_instance(rel_type)?;
        let rel_map = self.get_relationship_mapping(rel_type)?;

        // Resolves the `_temp_` variables of variable-length paths too.
        let Ok((_, node_map)) = self.get_target_node_mapping(ctx, source_variable) else {
            return Ok(left_plan);
        };

        let Some(rel_source) = cat.relationship_source(rel_map.table_name()) else {
            return Ok(left_plan);
        };

        if let Some(var) = relationship_variable {
            let schema = left_plan.schema();
            let has =
                |field: &str| schema.has_column_with_unqualified_name(&qualify_column(var, field));
            // A bound variable has columns, so only its reuse has to look for its types.
            let prefix = qualify_column(var, "");
            let has_columns = schema
                .fields()
                .iter()
                .any(|f| f.name().starts_with(&prefix));
            let bound_types = if has_columns {
                bound_relationship_types(input, var)
            } else {
                Vec::new()
            };
            // Each type can have its own endpoint column names.
            let is_bound = bound_types
                .iter()
                .chain(std::iter::once(rel_type))
                .filter_map(|kind| self.config.get_relationship_mapping(kind))
                .any(|mapping| has(&mapping.source_id_field));
            if is_bound {
                let same_type = if has(&rel_map.source_id_field) && has(&rel_map.target_id_field) {
                    self.same_bound_type(schema, var, &bound_types, rel_type, rel_map)?
                } else {
                    None
                };
                let bound = BoundRelationship {
                    variable: var,
                    rel_map,
                    rel_schema: rel_source.schema(),
                    same_type,
                };
                return self.join_bound_relationship(
                    ctx,
                    cat,
                    left_plan,
                    &bound,
                    source_variable,
                    target_variable,
                    target_label,
                    direction,
                    relationship_properties,
                    target_properties,
                );
            }
        }

        // Inline relationship property filters are applied by the relationship scan,
        // so they keep the join.
        let csr_eligible = relationship_properties.is_empty() && relationship_types.len() == 1;

        // Join relationship with target node using the explicit target_label (case-insensitive)
        let target_node_map = self.config.get_node_mapping(target_label).ok_or_else(|| {
            crate::error::GraphError::ConfigError {
                message: format!("No mapping found for target label: {}", target_label),
                location: snafu::Location::new(file!(), line!(), column!()),
            }
        })?;

        // Inline target property filters are applied by the target scan, so they keep the join.
        let target_lookup = if csr_eligible && target_properties.is_empty() {
            self.csr_target_lookup(
                cat,
                &left_plan,
                target_variable,
                target_label,
                target_node_map,
            )
        } else {
            None
        };
        // Only replace a bare source scan and an unbound target. Inline predicates
        // and closing edges need their original scans or equality checks.
        if filtered.is_some()
            && filtered == relationship_variable
            && edge_occurrence.is_none()
            && target_lookup.is_some()
            && !matches!(direction, RelationshipDirection::Undirected)
            && matches!(input, LogicalOperator::ScanByLabel { properties, label, .. }
                if properties.is_empty() && label.eq_ignore_case(&node_map.label))
        {
            let seed = self.build_relationship_scan(
                &rel_instance,
                rel_source.clone(),
                relationship_properties,
                rel_map,
                direction,
                None,
            )?;
            let from = Self::get_source_join_key(direction, rel_map);
            let to = Self::get_target_join_key(direction, rel_map);
            let ends = [
                (from, source_variable, node_map),
                (to, target_variable, target_node_map),
            ];
            if let Some(plan) = self.lookup_endpoints(seed, &rel_instance.alias, ends)? {
                return Ok(plan);
            }
        }
        let fused_target = target_lookup.is_some();
        // A target bound earlier in the pattern makes this a closing edge (a cycle):
        // the CSR keeps only neighbours equal to that id instead of expanding them all.
        let bound_target = qualify_column(target_variable, &target_node_map.id_field);
        let closing = csr_eligible
            && target_properties.is_empty()
            && left_plan
                .schema()
                .field_with_unqualified_name(&bound_target)
                .is_ok_and(|f| crate::csr_expand::is_supported_id_type(f.data_type()));
        let occurrence_source = if edge_occurrence.is_some() {
            cat.relationship_occurrence_source(rel_map.table_name())?
        } else {
            None
        };
        let edge_scan = match &target_lookup {
            Some(target) if relationship_variable.is_some() && edge_occurrence.is_none() => self
                .build_edge_scan(
                    input,
                    &rel_instance,
                    rel_source.clone(),
                    rel_map,
                    direction,
                    source_variable,
                    target,
                )?,
            _ => None,
        };
        let csr_plan = if csr_eligible && (edge_occurrence.is_none() || occurrence_source.is_some())
        {
            self.try_build_csr_expand(
                &left_plan,
                &rel_instance.alias,
                rel_map,
                &qualify_column(source_variable, &node_map.id_field),
                &rel_source.schema(),
                direction,
                target_lookup,
                relationship_variable.is_some(),
                edge_occurrence,
                edge_scan,
            )?
        } else {
            None
        };

        let builder = match csr_plan {
            // The CSR node already fetched the target rows: no target join.
            Some(plan) if fused_target => return Ok(plan),
            Some(plan) if closing => return Self::with_closing_column(plan, bound_target),
            Some(plan) => LogicalPlanBuilder::from(plan),
            None => {
                let (scan_source, stored) = match occurrence_source {
                    Some((source, id)) => (source, Some(id)),
                    None => (rel_source, None),
                };
                let identity = edge_occurrence.map(|output| {
                    let filter_fields = if stored.is_none() {
                        let schema = scan_source.schema();
                        ctx.analysis
                            .rel_filter_fields
                            .get(&rel_instance.rel_type.to_lowercase())
                            .map(|keys| {
                                keys.iter()
                                    .filter(|key| {
                                        schema
                                            .fields()
                                            .iter()
                                            .find(|f| f.name().eq_ignore_ascii_case(key))
                                            .is_some_and(|f| {
                                                use arrow_schema::DataType;
                                                f.data_type().is_primitive()
                                                    || matches!(
                                                        f.data_type(),
                                                        DataType::Boolean
                                                            | DataType::Utf8
                                                            | DataType::LargeUtf8
                                                            | DataType::Utf8View
                                                            | DataType::Binary
                                                            | DataType::LargeBinary
                                                            | DataType::BinaryView
                                                    )
                                            })
                                    })
                                    .cloned()
                                    .collect()
                            })
                            .unwrap_or_default()
                    } else {
                        Vec::new()
                    };
                    (output, stored, filter_fields)
                });
                // Build relationship scan with qualified columns and property filters
                let rel_scan = self.build_relationship_scan(
                    &rel_instance,
                    scan_source,
                    relationship_properties,
                    rel_map,
                    direction,
                    identity.as_ref().map(|(output, stored, filter_fields)| {
                        crate::datafusion_planner::scan_ops::TrailIdentity {
                            output,
                            stored: stored.as_deref(),
                            filter_fields: filter_fields.clone(),
                        }
                    }),
                )?;

                // Join source node with relationship
                let source_params = SourceJoinParams {
                    source_variable,
                    rel_qualifier: &rel_instance.alias,
                    node_id_field: &node_map.id_field,
                    rel_map,
                    direction,
                };
                self.join_source_to_relationship(left_plan, rel_scan, &source_params)?
            }
        };

        let target_params = TargetJoinParams {
            target_variable,
            target_label,
            rel_qualifier: &rel_instance.alias,
            node_map: target_node_map,
            rel_map,
            direction,
            target_properties,
        };
        self.join_relationship_to_target(builder, cat, &target_params)
    }

    // DataFusion can push the relationship predicate below both lookups. A dangling
    // endpoint yields a null ID, which an inner MATCH must drop.
    fn lookup_endpoints(
        &self,
        mut plan: LogicalPlan,
        alias: &str,
        ends: [(&str, &str, &crate::config::NodeMapping); 2],
    ) -> Result<Option<LogicalPlan>> {
        use crate::csr_expand::{is_supported_id_type, NodeLookupNode};
        use datafusion::common::Column;
        for (endpoint, var, mapping) in ends {
            let key = qualify_column(alias, endpoint);
            let Some(rows) = self
                .adjacency
                .as_ref()
                .and_then(|a| a.nodes(&mapping.label))
            else {
                return Ok(None);
            };
            if !plan
                .schema()
                .field_with_unqualified_name(&key)
                .is_ok_and(|f| is_supported_id_type(f.data_type()))
            {
                return Ok(None);
            }
            let wanted = rows
                .schema()
                .fields()
                .iter()
                .map(|f| (qualify_column(var, f.name()), f.name().clone()))
                .collect::<Vec<_>>();
            let lookup =
                NodeLookupNode::try_new(plan, key, var.to_string(), rows.clone(), &wanted)?;
            plan = LogicalPlanBuilder::from(LogicalPlan::Extension(
                datafusion::logical_expr::Extension {
                    node: Arc::new(lookup),
                },
            ))
            .filter(
                col(Column::new_unqualified(qualify_column(
                    var,
                    &mapping.id_field,
                )))
                .is_not_null(),
            )?
            .build()?;
        }
        Ok(Some(plan))
    }

    /// The condition that a bound relationship is of `rel_type`; `None` when it never is.
    /// Alternatives bind one variable to several types, so then each row carries its own:
    /// the table for pairs of one type (see `with_tables`), else the type column.
    fn same_bound_type(
        &self,
        schema: &datafusion::common::DFSchema,
        variable: &str,
        bound_types: &[String],
        rel_type: &str,
        rel_map: &crate::config::RelationshipMapping,
    ) -> Result<Option<Expr>> {
        use crate::path_value::{edge_table_column, relationship_type_column};
        use datafusion::common::Column;
        if !bound_types.is_empty() && !bound_types.iter().any(|kind| kind.eq_ignore_case(rel_type))
        {
            return Ok(None);
        }
        if bound_types.len() < 2 {
            return Ok(Some(lit(true)));
        }
        let table = edge_table_column(variable);
        let kind = relationship_type_column(variable);
        let (column, value) = if schema.has_column_with_unqualified_name(&table) {
            (table, rel_type.to_lowercase())
        } else if schema.has_column_with_unqualified_name(&kind) {
            (kind, rel_map.relationship_type.clone())
        } else {
            return Err(crate::error::GraphError::UnsupportedFeature {
                feature: format!(
                    "reusing relationship variable '{variable}', which several relationship \
                     types or node table pairs can bind, in this position"
                ),
                location: snafu::Location::new(file!(), line!(), column!()),
            });
        };
        Ok(Some(col(Column::new_unqualified(column)).eq(lit(value))))
    }

    /// A hop over a relationship variable the input already binds: the same edge again, so
    /// its endpoint columns must equal the two nodes' ids, and no relationship is scanned.
    // shortcut: an undirected binding holds its edge as walked, so a later directed reuse
    // compares against that orientation; upgrade by keeping the stored endpoints too.
    #[allow(clippy::too_many_arguments)]
    fn join_bound_relationship(
        &self,
        ctx: &PlanningContext,
        cat: &Arc<dyn crate::GraphSourceCatalog>,
        left_plan: LogicalPlan,
        bound: &BoundRelationship,
        source_variable: &str,
        target_variable: &str,
        target_label: &str,
        direction: &RelationshipDirection,
        relationship_properties: &HashMap<String, crate::ast::PropertyValue>,
        target_properties: &HashMap<String, crate::ast::PropertyValue>,
    ) -> Result<LogicalPlan> {
        let (_, source_map) = self.get_target_node_mapping(ctx, source_variable)?;
        let target_map = self.config.get_node_mapping(target_label).ok_or_else(|| {
            crate::error::GraphError::ConfigError {
                message: format!("No mapping found for target label: {}", target_label),
                location: snafu::Location::new(file!(), line!(), column!()),
            }
        })?;
        let rel_column = |name: &str| {
            let physical = bound
                .rel_schema
                .fields()
                .iter()
                .find(|f| f.name().eq_ignore_ascii_case(name))
                .map_or(name, |f| f.name());
            col(qualify_column(bound.variable, physical))
        };
        let source = col(qualify_column(source_variable, &source_map.id_field));
        let target_key = qualify_column(target_variable, &target_map.id_field);
        let target = col(&target_key);
        let ends = |from: Expr, to: Expr| source.clone().eq(from).and(target.clone().eq(to));
        let condition = match &bound.same_type {
            // The bound types may not have this type's columns.
            None => lit(false),
            Some(same_type) => {
                let (src, dst) = (
                    rel_column(&bound.rel_map.source_id_field),
                    rel_column(&bound.rel_map.target_id_field),
                );
                let mut condition = match direction {
                    RelationshipDirection::Outgoing => ends(src, dst),
                    RelationshipDirection::Incoming => ends(dst, src),
                    RelationshipDirection::Undirected => {
                        ends(src.clone(), dst.clone()).or(ends(dst, src))
                    }
                }
                .and(same_type.clone());
                for (k, v) in relationship_properties {
                    let value = self
                        .unresolved_value_expr(&crate::ast::ValueExpression::Literal(v.clone()));
                    condition = condition.and(rel_column(k).eq(value));
                }
                condition
            }
        };

        let builder = LogicalPlanBuilder::from(left_plan);
        let target_bound = builder
            .schema()
            .field_with_unqualified_name(&target_key)
            .is_ok();
        let builder = if target_bound {
            if !target_properties.is_empty() {
                return Err(crate::error::GraphError::PlanError {
                    message: format!(
                        "Property filters on reused variable '{}' are not yet supported",
                        target_variable
                    ),
                    location: snafu::Location::new(file!(), line!(), column!()),
                });
            }
            builder.filter(condition)
        } else {
            let target_source = cat.node_source(target_label).ok_or_else(|| {
                crate::error::GraphError::ConfigError {
                    message: format!("No node source for target label: {}", target_label),
                    location: snafu::Location::new(file!(), line!(), column!()),
                }
            })?;
            let scan = self.build_target_scan(
                target_source,
                target_label,
                target_variable,
                target_properties,
            )?;
            builder.join_on(scan, JoinType::Inner, [condition])
        };
        builder
            .and_then(|b| b.build())
            .map_err(|e| self.plan_error("Failed to plan bound relationship", e))
    }

    /// The relationship table's rows whose two ends exist, with the ends' ids: a directed
    /// hop from every node of a label, read edge by edge. `None` for any other `input`.
    #[allow(clippy::too_many_arguments)]
    fn build_edge_scan(
        &self,
        input: &LogicalOperator,
        rel_instance: &crate::datafusion_planner::RelationshipInstance,
        rel_source: Arc<dyn datafusion::logical_expr::TableSource>,
        rel_map: &crate::config::RelationshipMapping,
        direction: &RelationshipDirection,
        source_variable: &str,
        target: &crate::csr_expand::TargetLookup,
    ) -> Result<Option<LogicalPlan>> {
        let source_rows = match input {
            LogicalOperator::ScanByLabel {
                label, properties, ..
            } if properties.is_empty() && *direction != RelationshipDirection::Undirected => {
                self.adjacency.as_ref().and_then(|a| a.nodes(label))
            }
            _ => None,
        };
        let Some(source_rows) = source_rows else {
            return Ok(None);
        };
        let ends = [
            (source_variable, source_rows),
            (target.variable.as_str(), &target.rows),
        ];
        let keys = [
            Self::get_source_join_key(direction, rel_map),
            Self::get_target_join_key(direction, rel_map),
        ];
        let mut plan = self.build_relationship_scan(
            rel_instance,
            rel_source,
            &HashMap::new(),
            rel_map,
            direction,
            None,
        )?;
        for ((variable, rows), key) in ends.into_iter().zip(keys) {
            let id = rows.id_name();
            let id_column = qualify_column(variable, id);
            let lookup = crate::csr_expand::NodeLookupNode::try_new(
                plan,
                qualify_column(&rel_instance.alias, key),
                variable.to_string(),
                rows.clone(),
                &[(id_column.clone(), id.to_string())],
            )?;
            plan = LogicalPlanBuilder::from(LogicalPlan::Extension(
                datafusion::logical_expr::Extension {
                    node: Arc::new(lookup),
                },
            ))
            .filter(col(id_column).is_not_null())
            .and_then(|b| b.build())
            .map_err(|e| self.plan_error("Failed to build relationship scan", e))?;
        }
        Ok(Some(plan))
    }

    /// Replace "relationship scan + source join" with a CSR lookup, if an adjacency
    /// exists for this relationship and direction and every id column is an integer.
    ///
    /// The node outputs the two endpoint columns under the names the relationship
    /// scan would use, so the target join that follows is unchanged. A named
    /// relationship (`named`) also gets its other columns, fetched by edge row.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_build_csr_expand(
        &self,
        left_plan: &LogicalPlan,
        rel_alias: &str,
        rel_map: &crate::config::RelationshipMapping,
        key_column: &str,
        rel_schema: &arrow_schema::SchemaRef,
        direction: &RelationshipDirection,
        target: Option<crate::csr_expand::TargetLookup>,
        named: bool,
        edge_row: Option<&str>,
        edge_scan: Option<LogicalPlan>,
    ) -> Result<Option<LogicalPlan>> {
        use crate::csr_expand::{is_supported_id_type, CsrExpandNode, EdgeLookup};
        use datafusion::logical_expr::Extension;

        let Some(catalog) = self.adjacency.as_ref() else {
            return Ok(None);
        };
        let table = rel_map.table_name();
        let Some(adjacency) = catalog.neighbors(table, direction) else {
            return Ok(None);
        };
        let rel_field = |name: &str| {
            rel_schema
                .fields()
                .iter()
                .find(|f| f.name().eq_ignore_ascii_case(name))
                .cloned()
        };
        let key_field = rel_field(Self::get_source_join_key(direction, rel_map));
        let neighbor_field = rel_field(Self::get_target_join_key(direction, rel_map));
        let source_key = left_plan
            .schema()
            .field_with_unqualified_name(key_column)
            .ok();
        let (Some(key_field), Some(neighbor_field), Some(source_key)) =
            (key_field, neighbor_field, source_key)
        else {
            return Ok(None);
        };
        if ![
            key_field.data_type(),
            neighbor_field.data_type(),
            source_key.data_type(),
        ]
        .iter()
        .all(|t| is_supported_id_type(t))
        {
            return Ok(None);
        }
        let edge = if named {
            let names: Vec<&str> = rel_schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect();
            let edge = catalog.edges(table).and_then(|rows| {
                EdgeLookup::new(
                    rel_alias,
                    rows.clone(),
                    &names,
                    [key_field.name(), neighbor_field.name()],
                )
            });
            if edge.is_none() {
                return Ok(None);
            }
            edge
        } else {
            None
        };

        let output = |f: &arrow_schema::Field| {
            f.clone()
                .with_name(qualify_column(rel_alias, f.name()))
                .with_nullable(true)
        };
        let mut node = CsrExpandNode::with_endpoints(
            left_plan.clone(),
            key_column.to_string(),
            [
                Some(output(&key_field)),
                Some(output(&neighbor_field)),
                edge_row.map(|name| {
                    arrow_schema::Field::new(name, arrow_schema::DataType::UInt64, false)
                }),
            ],
            adjacency,
            target,
            edge,
        )?
        .with_direction(direction.clone());
        node.edge_scan = edge_scan.map(Arc::new);
        Ok(Some(LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        })))
    }

    /// A pattern predicate walked on the CSR from each row of `input` (see
    /// [`LogicalOperator::PathExists`]), or its relational `fallback` when a hop has no
    /// CSR or an endpoint is not an integer id column of `input`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn build_path_exists(
        &self,
        ctx: &mut PlanningContext,
        input: &LogicalOperator,
        start: &str,
        hops: &[(String, RelationshipDirection, String)],
        end: Option<&str>,
        mark: &str,
        fallback: &LogicalOperator,
    ) -> Result<LogicalPlan> {
        use crate::csr_expand::{is_supported_id_type, Hop, PathExistsNode};

        let neighbors: Option<Vec<Hop>> = self.adjacency.as_ref().and_then(|catalog| {
            hops.iter()
                .map(|(rel_type, direction, label)| {
                    let table = self.config.table_for_type(rel_type);
                    let neighbors = catalog.neighbors(table, direction);
                    let nodes = catalog.nodes(label).cloned();
                    neighbors
                        .zip(nodes)
                        .map(|(neighbors, nodes)| Hop::new(neighbors, nodes))
                })
                .collect()
        });
        let start_id = self.id_column(ctx, start);
        let end_id = end.map(|end| self.id_column(ctx, end));
        let (Some(neighbors), Some(start_id), None | Some(Some(_))) =
            (neighbors, start_id, &end_id)
        else {
            return self.build_operator(ctx, fallback);
        };
        let end_id = end_id.flatten();
        let instances = ctx.relationship_instance_idx.clone();
        let plan = self.build_operator(ctx, input)?;
        let is_id = |column: &String| {
            plan.schema()
                .field_with_unqualified_name(column)
                .is_ok_and(|f| is_supported_id_type(f.data_type()))
        };
        if !is_id(&start_id) || !end_id.as_ref().is_none_or(is_id) {
            // The fallback plans the input again, taking the same instances.
            ctx.relationship_instance_idx = instances;
            return self.build_operator(ctx, fallback);
        }
        ctx.skip_relationship_instances(fallback, input)?;
        let node = PathExistsNode::try_new(plan, start_id, end_id, neighbors, mark.to_string())?;
        Ok(LogicalPlan::Extension(
            datafusion::logical_expr::Extension {
                node: Arc::new(node),
            },
        ))
    }

    /// Mark a freshly built CSR expansion as a closing edge on `bound_target`.
    pub(super) fn with_closing_column(
        plan: LogicalPlan,
        bound_target: String,
    ) -> Result<LogicalPlan> {
        use crate::csr_expand::CsrExpandNode;
        use datafusion::logical_expr::Extension;

        let LogicalPlan::Extension(ext) = &plan else {
            return Ok(plan);
        };
        let Some(node) = ext.node.as_any().downcast_ref::<CsrExpandNode>() else {
            return Ok(plan);
        };
        let node = node.clone().with_closing_column(bound_target);
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        }))
    }

    /// A fused target lookup for `target_variable`, if a node index exists for its
    /// label and the variable is not already bound (reuse needs the join's filter).
    pub(super) fn csr_target_lookup(
        &self,
        cat: &Arc<dyn crate::GraphSourceCatalog>,
        left_plan: &LogicalPlan,
        target_variable: &str,
        label: &str,
        target_node_map: &crate::config::NodeMapping,
    ) -> Option<crate::csr_expand::TargetLookup> {
        let rows = self.adjacency.as_ref()?.nodes(label)?.clone();
        let bound = qualify_column(target_variable, &target_node_map.id_field);
        if left_plan
            .schema()
            .field_with_unqualified_name(&bound)
            .is_ok()
        {
            return None;
        }
        let fields = cat
            .node_source(label)?
            .schema()
            .fields()
            .iter()
            .map(|f| {
                f.as_ref()
                    .clone()
                    .with_name(qualify_column(target_variable, f.name()))
            })
            .collect();
        Some(crate::csr_expand::TargetLookup::new(
            target_variable.to_string(),
            rows,
            fields,
        ))
    }

    /// shortestPath searches over `i64` keys: a string or float key would cast to null and
    /// silently match nothing, so its relationship and end-node keys must be integers.
    pub(crate) fn require_integer_shortest_path_keys(&self, rel_type: &str) -> Result<()> {
        let rel_map = self.get_relationship_mapping(rel_type)?;
        let catalog = self.get_catalog()?;
        let mut keys = Vec::new();
        if let Some(source) = catalog.relationship_source(rel_map.table_name()) {
            let schema = source.schema();
            for name in [&rel_map.source_id_field, &rel_map.target_id_field] {
                keys.push((schema.clone(), name.clone()));
            }
        }
        for label in [&rel_map.source_label, &rel_map.target_label]
            .into_iter()
            .flatten()
        {
            if let (Some(mapping), Some(source)) = (
                self.config.get_node_mapping(label),
                catalog.node_source(label),
            ) {
                keys.push((source.schema(), mapping.id_field.clone()));
            }
        }
        for (schema, name) in keys {
            let Some(field) = schema
                .fields()
                .iter()
                .find(|f| f.name().eq_ignore_case(&name))
            else {
                continue;
            };
            let data_type = field.data_type();
            if !crate::csr_expand::is_supported_id_type(data_type)
                && *data_type != arrow_schema::DataType::UInt64
            {
                return Err(crate::error::GraphError::UnsupportedFeature {
                    feature: format!(
                        "shortestPath over the non-integer key '{name}' ({data_type}); \
                         it needs integer node keys"
                    ),
                    location: snafu::Location::new(file!(), line!(), column!()),
                });
            }
        }
        Ok(())
    }

    /// A [`crate::shortest_path::ShortestPathNode`] over `input`: the CSR when the engine has
    /// one for this type and direction, else a scan of the relationship's endpoint columns.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn build_shortest_path(
        &self,
        ctx: &mut PlanningContext,
        input: &LogicalOperator,
        [source_variable, target_variable]: [&str; 2],
        rel_type: &str,
        direction: &RelationshipDirection,
        (min_hops, max_hops): (u32, u32),
        all: bool,
        path_variable: &str,
        relationship_condition: Option<&crate::ast::BooleanExpression>,
    ) -> Result<LogicalPlan> {
        use crate::csr_expand::Neighbors;
        use crate::shortest_path::{SearchDirection, ShortestPathNode, ShortestPathSpec};
        use datafusion::logical_expr::Extension;

        self.require_integer_shortest_path_keys(rel_type)?;
        let input_plan = self.build_operator(ctx, input)?;
        let rel_map = self.get_relationship_mapping(rel_type)?;
        let table = rel_map.table_name();
        let (_, source_map) = self.get_target_node_mapping(ctx, source_variable)?;
        let (_, target_map) = self.get_target_node_mapping(ctx, target_variable)?;
        let search = match direction {
            RelationshipDirection::Outgoing => SearchDirection::Outgoing,
            RelationshipDirection::Incoming => SearchDirection::Incoming,
            RelationshipDirection::Undirected => SearchDirection::Undirected,
        };
        // The snapshot CSR includes rejected edges. Reuse the scan-backed BFS
        // over the filtered endpoint pairs instead.
        let adjacency = self
            .adjacency
            .as_ref()
            .filter(|_| relationship_condition.is_none())
            .and_then(|cat| match search {
                SearchDirection::Outgoing => cat.get(table, true).cloned().map(Neighbors::directed),
                SearchDirection::Incoming => {
                    cat.get(table, false).cloned().map(Neighbors::directed)
                }
                SearchDirection::Undirected => cat
                    .get(table, true)
                    .zip(cat.get(table, false))
                    .map(|(out, inc)| Neighbors::undirected(out.clone(), inc.clone())),
            });
        let reverse_adjacency = self
            .adjacency
            .as_ref()
            .filter(|_| adjacency.is_some())
            .and_then(|cat| match search {
                SearchDirection::Outgoing => {
                    cat.get(table, false).cloned().map(Neighbors::directed)
                }
                SearchDirection::Incoming => cat.get(table, true).cloned().map(Neighbors::directed),
                SearchDirection::Undirected => None, // Forward neighbours already visit both ends.
            });
        let source = self
            .get_catalog()?
            .relationship_source(table)
            .ok_or_else(|| crate::error::GraphError::ConfigError {
                message: format!("No table source found for relationship: {rel_type}"),
                location: snafu::Location::new(file!(), line!(), column!()),
            })?;
        let schema = source.schema();
        let field = |name: &str| {
            schema
                .fields()
                .iter()
                .position(|f| f.name().eq_ignore_ascii_case(name))
                .ok_or_else(|| crate::error::GraphError::ConfigError {
                    message: format!("Relationship column '{name}' not found"),
                    location: snafu::Location::new(file!(), line!(), column!()),
                })
        };
        let (src, dst) = (
            field(&rel_map.source_id_field)?,
            field(&rel_map.target_id_field)?,
        );
        let edges = if let Some(condition) = relationship_condition {
            let mut scan = LogicalPlanBuilder::scan(
                self.config.dataset_reference(&table.to_lowercase()),
                source,
                None,
            )?;
            let expr = crate::datafusion_planner::expression::to_df_boolean_expr(condition);
            let expr = crate::path_match::on_known_fields(&expr, schema.fields())?;
            let predicate = self.resolve_expr(expr, scan.schema())?;
            scan = scan.filter(predicate)?;
            let endpoints = [src, dst].map(|i| {
                col(datafusion::common::Column::new_unqualified(
                    schema.field(i).name(),
                ))
            });
            // The compact search compares ids within one label. Like the path
            // inventory, exclude dangling edges before they can form a shortcut.
            let nodes =
                self.build_scan(ctx, source_variable, &source_map.label, &HashMap::new())?;
            let id = col(datafusion::common::Column::new_unqualified(qualify_column(
                source_variable,
                &source_map.id_field,
            )));
            // Every interior node of a directed path is a destination. Only
            // undirected walks can pass through a node with two outgoing edges.
            let checks = match search {
                SearchDirection::Undirected => &endpoints[..],
                _ => &endpoints[1..],
            };
            for endpoint in checks {
                scan = scan.join_on(
                    nodes.clone(),
                    JoinType::LeftSemi,
                    [endpoint.clone().eq(id.clone())],
                )?;
            }
            Some(scan.project(endpoints)?.build()?)
        } else if adjacency.is_none() {
            Some(
                LogicalPlanBuilder::scan(
                    self.config.dataset_reference(&table.to_lowercase()),
                    source,
                    Some(vec![src, dst]),
                )?
                .build()?,
            )
        } else {
            None
        };
        let spec = ShortestPathSpec {
            source_column: qualify_column(source_variable, &source_map.id_field),
            target_column: qualify_column(target_variable, &target_map.id_field),
            direction: search,
            min_hops,
            max_hops,
            all,
            length_column: qualify_column(path_variable, "length"),
            nodes_column: qualify_column(path_variable, "nodes"),
            edge_source: schema.field(src).name().clone(),
            edge_target: schema.field(dst).name().clone(),
        };
        let node = ShortestPathNode::try_new(input_plan, edges, adjacency, spec)?
            .with_reverse_adjacency(reverse_adjacency);
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        }))
    }

    /// Use one iterative CSR expansion when indexed; otherwise union the fixed-length plans.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn build_variable_length_expand(
        &self,
        ctx: &mut PlanningContext,
        input: &LogicalOperator,
        source_variable: &str,
        target_variable: &str,
        relationship_types: &[String],
        direction: &RelationshipDirection,
        min_length: Option<u32>,
        max_length: Option<u32>,
        relationship_properties: &HashMap<String, crate::ast::PropertyValue>,
        target_properties: &HashMap<String, crate::ast::PropertyValue>,
    ) -> Result<LogicalPlan> {
        let min_hops = min_length.unwrap_or(1);
        let max_hops = max_length.unwrap_or(crate::MAX_VARIABLE_LENGTH_HOPS);

        // Validate range
        if min_hops > max_hops {
            return Err(crate::error::GraphError::InvalidPattern {
                message: format!(
                    "Invalid variable-length range: min {} > max {}",
                    min_hops, max_hops
                ),
                location: snafu::Location::new(file!(), line!(), column!()),
            });
        }

        if max_hops > crate::MAX_VARIABLE_LENGTH_HOPS {
            return Err(crate::error::GraphError::UnsupportedFeature {
                feature: format!(
                    "Variable-length paths with max length > {} (got {})",
                    crate::MAX_VARIABLE_LENGTH_HOPS,
                    max_hops
                ),
                location: snafu::Location::new(file!(), line!(), column!()),
            });
        }

        // Build the input plan (source node scan)
        let input_plan = self.build_operator(ctx, input)?;

        // Derive expected column names from source and target node schemas
        // This ensures we only project columns that actually belong to source/target nodes
        let mut expected_columns =
            self.get_expected_varlength_columns(ctx, source_variable, target_variable)?;
        // Everything the input carries (other nodes, scalars from a WITH) passes through.
        expected_columns.extend(
            input_plan
                .schema()
                .fields()
                .iter()
                .map(|f| f.name().clone()),
        );

        // The CSR walk cannot filter relationship properties, so a property map falls
        // back to the fixed-length plans, which filter every hop.
        let csr_plan = if relationship_properties.is_empty() {
            self.try_build_csr_traversal(
                ctx,
                input_plan.clone(),
                source_variable,
                target_variable,
                relationship_types,
                direction,
                min_hops,
                max_hops,
                target_properties,
            )?
        } else {
            None
        };
        let plan = match csr_plan {
            Some(plan) => plan,
            None => {
                let (start_label, _) = self.get_target_node_mapping(ctx, source_variable)?;
                let (end_label, _) = self.get_target_node_mapping(ctx, target_variable)?;
                let first = relationship_types.first().ok_or_else(|| {
                    crate::error::GraphError::internal("a variable-length relationship type")
                })?;
                ctx.next_relationship_instance(first)?;
                let segment = super::trail_joins::ChainSegment {
                    types: relationship_types,
                    direction,
                    range: [min_hops, max_hops],
                    properties: relationship_properties,
                    end: target_variable,
                    end_label: &end_label,
                };
                self.build_trail_chain(
                    &input_plan,
                    [source_variable, &start_label],
                    &[segment],
                    target_properties,
                )?
                .ok_or_else(|| {
                    crate::error::GraphError::internal(
                        "a single trail segment has no further fallback",
                    )
                })?
            }
        };
        let projection: Vec<_> = plan
            .schema()
            .fields()
            .iter()
            .filter(|f| expected_columns.contains(f.name().as_str()))
            .map(|f| col(f.name()))
            .collect();
        LogicalPlanBuilder::from(plan)
            .project(projection)
            .and_then(|p| p.build())
            .map_err(|e| self.plan_error("Failed to project variable-length paths", e))
    }

    #[allow(clippy::too_many_arguments)]
    fn try_build_csr_traversal(
        &self,
        ctx: &mut PlanningContext,
        input: LogicalPlan,
        source_variable: &str,
        target_variable: &str,
        types: &[String],
        direction: &RelationshipDirection,
        min_hops: u32,
        max_hops: u32,
        target_properties: &HashMap<String, crate::ast::PropertyValue>,
    ) -> Result<Option<LogicalPlan>> {
        use crate::csr_expand::CsrExpandNode;
        use datafusion::logical_expr::Extension;
        if max_hops == 0 {
            return Ok(None);
        }
        let Some(catalog) = &self.adjacency else {
            return Ok(None);
        };
        let (source_label, source_map) = self.get_target_node_mapping(ctx, source_variable)?;
        let (target_label, target_map) = self.get_target_node_mapping(ctx, target_variable)?;
        let Some(walk) = crate::csr_expand::TrailWalk::single_segment(
            &self.config,
            catalog,
            types,
            direction,
            &source_label,
            &target_label,
            min_hops,
            max_hops,
        ) else {
            return Ok(None);
        };
        let rel_type = &types[0];
        let rel_map = self.get_relationship_mapping(rel_type)?;
        let source_key = qualify_column(source_variable, &source_map.id_field);
        if !input
            .schema()
            .field_with_unqualified_name(&source_key)
            .is_ok_and(|f| crate::csr_expand::is_supported_id_type(f.data_type()))
        {
            return Ok(None);
        }
        // An unreachable type may be written first and have no index. The traversal
        // already selected its participating CSR steps. Joins also handle an identity-only plan.
        let Some(adjacency) = walk.first_neighbors().cloned() else {
            return Ok(None);
        };
        let cat = self.get_catalog()?;
        let target = target_properties
            .is_empty()
            .then(|| {
                self.csr_target_lookup(cat, &input, target_variable, &target_label, target_map)
            })
            .flatten();
        let fused = target.is_some();
        let bound_target = qualify_column(target_variable, &target_map.id_field);
        let closing = input
            .schema()
            .field_with_unqualified_name(&bound_target)
            .is_ok();
        let alias = ctx.next_relationship_instance(rel_type)?.alias.clone();
        let output = |name| {
            arrow_schema::Field::new(
                qualify_column(&alias, name),
                arrow_schema::DataType::Int64,
                true,
            )
        };
        let mut node = CsrExpandNode::try_new(
            input,
            source_key,
            output(Self::get_source_join_key(direction, rel_map)),
            output(Self::get_target_join_key(direction, rel_map)),
            adjacency,
            target,
            None,
        )?
        .with_traversal(walk);
        if closing && target_properties.is_empty() {
            node = node.with_closing_column(bound_target);
        }
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        });
        if fused || (closing && target_properties.is_empty()) {
            return Ok(Some(plan));
        }
        self.join_relationship_to_target(
            LogicalPlanBuilder::from(plan),
            cat,
            &TargetJoinParams {
                target_variable,
                target_label: &target_label,
                rel_qualifier: &alias,
                node_map: target_map,
                rel_map,
                direction,
                target_properties,
            },
        )
        .map(Some)
    }
}

#[cfg(test)]
mod tests {
    use crate::ast::{
        BooleanExpression, ComparisonOperator, PropertyRef, PropertyValue, ValueExpression,
    };
    use crate::datafusion_planner::{
        test_fixtures::{make_catalog, person_knows_config, person_scan},
        DataFusionPlanner, GraphPhysicalPlanner,
    };
    use crate::logical_plan::{LogicalOperator, ProjectionItem};
    use std::collections::HashMap;

    #[test]
    fn test_df_planner_expand_creates_join_filter() {
        // MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b.name
        let scan_a = person_scan("a");
        let expand = LogicalOperator::Expand {
            input: Box::new(scan_a),
            source_variable: "a".to_string(),
            target_variable: "b".to_string(),
            target_label: "Person".to_string(),
            relationship_types: vec!["KNOWS".to_string()],
            direction: crate::ast::RelationshipDirection::Outgoing,
            relationship_variable: None,
            properties: Default::default(),
            target_properties: Default::default(),
            edge_occurrence: None,
        };
        let project = LogicalOperator::Project {
            input: Box::new(expand),
            projections: vec![ProjectionItem {
                expression: ValueExpression::Property(PropertyRef {
                    variable: "b".into(),
                    property: "name".into(),
                }),
                alias: None,
            }],
        };

        let cfg = person_knows_config();
        let planner = DataFusionPlanner::with_catalog(cfg, make_catalog());
        let df_plan = planner.plan(&project).unwrap();

        let s = format!("{:?}", df_plan);
        assert!(
            s.contains("Join(") && s.contains("Inner"),
            "plan missing Inner Join: {}",
            s
        );
        assert!(
            s.contains("TableScan") && s.contains("person"),
            "plan missing person scan: {}",
            s
        );
        assert!(
            s.contains("TableScan") && (s.contains("KNOWS") || s.contains("knows")),
            "plan missing relationship scan: {}",
            s
        );
    }

    #[test]
    fn test_varlength_expand_placeholder_builds() {
        // MATCH (a:Person)-[:KNOWS*1..2]->(b:Person) RETURN a.name
        let scan_a = person_scan("a");
        let vlexpand = LogicalOperator::VariableLengthExpand {
            input: Box::new(scan_a),
            source_variable: "a".into(),
            target_variable: "b".into(),
            target_label: "Person".to_string(),
            relationship_types: vec!["KNOWS".into()],
            direction: crate::ast::RelationshipDirection::Outgoing,
            relationship_variable: Some("r".into()),
            min_length: Some(1),
            max_length: Some(2),
            properties: Default::default(),
            target_properties: HashMap::new(),
        };
        let project = LogicalOperator::Project {
            input: Box::new(vlexpand),
            projections: vec![ProjectionItem {
                expression: ValueExpression::Property(PropertyRef {
                    variable: "a".into(),
                    property: "name".into(),
                }),
                alias: None,
            }],
        };
        let planner = DataFusionPlanner::with_catalog(person_knows_config(), make_catalog());
        let df_plan = planner.plan(&project).unwrap();
        let s = format!("{:?}", df_plan);
        assert!(
            s.contains("Join(") && s.contains("Inner"),
            "missing Inner Join: {}",
            s
        );
    }

    #[test]
    fn test_varlength_expand_single_hop() {
        // MATCH (a:Person)-[:KNOWS*1..1]->(b:Person) - equivalent to single hop
        let scan_a = person_scan("a");
        let vlexpand = LogicalOperator::VariableLengthExpand {
            input: Box::new(scan_a),
            source_variable: "a".into(),
            target_variable: "b".into(),
            target_label: "Person".to_string(),
            relationship_types: vec!["KNOWS".into()],
            direction: crate::ast::RelationshipDirection::Outgoing,
            relationship_variable: None,
            min_length: Some(1),
            max_length: Some(1),
            properties: Default::default(),
            target_properties: HashMap::new(),
        };
        let project = LogicalOperator::Project {
            input: Box::new(vlexpand),
            projections: vec![ProjectionItem {
                expression: ValueExpression::Property(PropertyRef {
                    variable: "b".into(),
                    property: "name".into(),
                }),
                alias: None,
            }],
        };
        let planner = DataFusionPlanner::with_catalog(person_knows_config(), make_catalog());
        let df_plan = planner.plan(&project).unwrap();
        let s = format!("{:?}", df_plan);

        // Should have joins but no UNION (only 1 hop)
        assert!(s.contains("Join("));
        // Single hop shouldn't have Union
        assert!(!s.contains("Union"));
    }

    #[test]
    fn test_varlength_expand_with_union() {
        // MATCH (a:Person)-[:KNOWS*2..3]->(b:Person) - should have UNION
        let scan_a = person_scan("a");
        let vlexpand = LogicalOperator::VariableLengthExpand {
            input: Box::new(scan_a),
            source_variable: "a".into(),
            target_variable: "b".into(),
            target_label: "Person".to_string(),
            relationship_types: vec!["KNOWS".into()],
            direction: crate::ast::RelationshipDirection::Outgoing,
            relationship_variable: None,
            min_length: Some(2),
            max_length: Some(3),
            properties: Default::default(),
            target_properties: HashMap::new(),
        };
        let project = LogicalOperator::Project {
            input: Box::new(vlexpand),
            projections: vec![ProjectionItem {
                expression: ValueExpression::Property(PropertyRef {
                    variable: "b".into(),
                    property: "name".into(),
                }),
                alias: None,
            }],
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
        let planner = DataFusionPlanner::with_catalog(cfg, make_catalog());
        let df_plan = planner.plan(&project).unwrap();
        let s = format!("{:?}", df_plan);

        // Should have UNION for multiple hop counts
        assert!(s.contains("Union") || s.contains("union"));
        assert!(s.contains("Join("));
    }

    #[test]
    fn test_varlength_expand_unlabeled_type_zero_hop_target_filter() {
        // MATCH (a:Person)-[:KNOWS*0..2]->(b:Person {name: 'Bob'}) with KNOWS mapped
        // without endpoint labels: a chain of one segment still plans every length,
        // the zero-hop identity included, and filters the target on each branch.
        let vlexpand = LogicalOperator::VariableLengthExpand {
            input: Box::new(person_scan("a")),
            source_variable: "a".into(),
            target_variable: "b".into(),
            target_label: "Person".to_string(),
            relationship_types: vec!["KNOWS".into()],
            direction: crate::ast::RelationshipDirection::Outgoing,
            relationship_variable: None,
            min_length: Some(0),
            max_length: Some(2),
            properties: Default::default(),
            target_properties: HashMap::from([(
                "name".to_string(),
                PropertyValue::String("Bob".into()),
            )]),
        };
        let project = LogicalOperator::Project {
            input: Box::new(vlexpand),
            projections: vec![ProjectionItem {
                expression: ValueExpression::Property(PropertyRef {
                    variable: "b".into(),
                    property: "name".into(),
                }),
                alias: None,
            }],
        };
        let cfg = crate::config::GraphConfig::builder()
            .node_table("Person", "id")
            .with_relationship_mapping(crate::config::RelationshipMapping::new(
                "KNOWS",
                "src_person_id",
                "dst_person_id",
            ))
            .build()
            .unwrap();
        let planner = DataFusionPlanner::with_catalog(cfg, make_catalog());
        let s = format!("{:?}", planner.plan(&project).unwrap());
        // Zero, one and two hops: three branches, each filtering its target scan.
        assert!(s.contains("Union"), "{s}");
        assert!(s.matches("Bob").count() >= 3, "{s}");
    }

    #[test]
    fn test_varlength_expand_default_min() {
        // MATCH (a:Person)-[:KNOWS*..3]->(b:Person) - min defaults to 1
        let scan_a = LogicalOperator::ScanByLabel {
            variable: "a".into(),
            label: "Person".into(),
            properties: Default::default(),
        };
        let vlexpand = LogicalOperator::VariableLengthExpand {
            input: Box::new(scan_a),
            source_variable: "a".into(),
            target_variable: "b".into(),
            target_label: "Person".to_string(),
            relationship_types: vec!["KNOWS".into()],
            direction: crate::ast::RelationshipDirection::Outgoing,
            relationship_variable: None,
            min_length: None, // Should default to 1
            max_length: Some(3),
            properties: Default::default(),
            target_properties: HashMap::new(),
        };
        let project = LogicalOperator::Project {
            input: Box::new(vlexpand),
            projections: vec![ProjectionItem {
                expression: ValueExpression::Property(PropertyRef {
                    variable: "b".into(),
                    property: "name".into(),
                }),
                alias: None,
            }],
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
        let planner = DataFusionPlanner::with_catalog(cfg, make_catalog());
        let df_plan = planner.plan(&project).unwrap();
        let s = format!("{:?}", df_plan);

        // Should build successfully with default min
        assert!(s.contains("Join("));
    }

    #[test]
    fn test_varlength_expand_default_max() {
        // MATCH (a:Person)-[:KNOWS*2..]->(b:Person) - max defaults to 20
        let scan_a = LogicalOperator::ScanByLabel {
            variable: "a".into(),
            label: "Person".into(),
            properties: Default::default(),
        };
        let vlexpand = LogicalOperator::VariableLengthExpand {
            input: Box::new(scan_a),
            source_variable: "a".into(),
            target_variable: "b".into(),
            target_label: "Person".to_string(),
            relationship_types: vec!["KNOWS".into()],
            direction: crate::ast::RelationshipDirection::Outgoing,
            relationship_variable: None,
            min_length: Some(2),
            max_length: None, // Should default to MAX_VARIABLE_LENGTH_HOPS (20)
            properties: Default::default(),
            target_properties: HashMap::new(),
        };
        let project = LogicalOperator::Project {
            input: Box::new(vlexpand),
            projections: vec![ProjectionItem {
                expression: ValueExpression::Property(PropertyRef {
                    variable: "b".into(),
                    property: "name".into(),
                }),
                alias: None,
            }],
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
        let planner = DataFusionPlanner::with_catalog(cfg, make_catalog());
        let df_plan = planner.plan(&project).unwrap();
        let s = format!("{:?}", df_plan);

        // Should build successfully with default max
        assert!(s.contains("Union") || s.contains("union"));
        assert!(s.contains("Join("));
    }

    #[test]
    fn test_varlength_expand_invalid_range() {
        // MATCH (a:Person)-[:KNOWS*3..2]->(b:Person) - min > max should error
        let scan_a = LogicalOperator::ScanByLabel {
            variable: "a".into(),
            label: "Person".into(),
            properties: Default::default(),
        };
        let vlexpand = LogicalOperator::VariableLengthExpand {
            input: Box::new(scan_a),
            source_variable: "a".into(),
            target_variable: "b".into(),
            target_label: "Person".to_string(),
            relationship_types: vec!["KNOWS".into()],
            direction: crate::ast::RelationshipDirection::Outgoing,
            relationship_variable: None,
            min_length: Some(3),
            max_length: Some(2), // Invalid: min > max
            properties: Default::default(),
            target_properties: HashMap::new(),
        };
        let project = LogicalOperator::Project {
            input: Box::new(vlexpand),
            projections: vec![ProjectionItem {
                expression: ValueExpression::Property(PropertyRef {
                    variable: "b".into(),
                    property: "name".into(),
                }),
                alias: None,
            }],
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
        let planner = DataFusionPlanner::with_catalog(cfg, make_catalog());
        let result = planner.plan(&project);

        // Should return error
        assert!(result.is_err());
        let err_msg = format!("{:?}", result.unwrap_err());
        assert!(err_msg.contains("Invalid variable-length range"));
    }

    #[test]
    fn test_varlength_expand_exceeds_max() {
        // MATCH (a:Person)-[:KNOWS*1..25]->(b:Person) - exceeds MAX (20)
        let scan_a = LogicalOperator::ScanByLabel {
            variable: "a".into(),
            label: "Person".into(),
            properties: Default::default(),
        };
        let vlexpand = LogicalOperator::VariableLengthExpand {
            input: Box::new(scan_a),
            source_variable: "a".into(),
            target_variable: "b".into(),
            target_label: "Person".to_string(),
            relationship_types: vec!["KNOWS".into()],
            direction: crate::ast::RelationshipDirection::Outgoing,
            relationship_variable: None,
            min_length: Some(1),
            max_length: Some(25), // Exceeds MAX_VARIABLE_LENGTH_HOPS
            properties: Default::default(),
            target_properties: HashMap::new(),
        };
        let project = LogicalOperator::Project {
            input: Box::new(vlexpand),
            projections: vec![ProjectionItem {
                expression: ValueExpression::Property(PropertyRef {
                    variable: "b".into(),
                    property: "name".into(),
                }),
                alias: None,
            }],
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
        let planner = DataFusionPlanner::with_catalog(cfg, make_catalog());
        let result = planner.plan(&project);

        // Should return error
        assert!(result.is_err());
        let err_msg = format!("{:?}", result.unwrap_err());
        assert!(err_msg.contains("Variable-length paths with max length > 20"));
    }

    #[test]
    fn test_varlength_expand_with_filter() {
        // MATCH (a:Person)-[:KNOWS*1..2]->(b:Person) WHERE b.age > 30 RETURN b.name
        let scan_a = LogicalOperator::ScanByLabel {
            variable: "a".into(),
            label: "Person".into(),
            properties: Default::default(),
        };
        let vlexpand = LogicalOperator::VariableLengthExpand {
            input: Box::new(scan_a),
            source_variable: "a".into(),
            target_variable: "b".into(),
            target_label: "Person".to_string(),
            relationship_types: vec!["KNOWS".into()],
            direction: crate::ast::RelationshipDirection::Outgoing,
            relationship_variable: None,
            min_length: Some(1),
            max_length: Some(2),
            properties: Default::default(),
            target_properties: HashMap::new(),
        };
        let filter = LogicalOperator::Filter {
            input: Box::new(vlexpand),
            predicate: BooleanExpression::Comparison {
                left: ValueExpression::Property(PropertyRef {
                    variable: "b".into(),
                    property: "age".into(),
                }),
                operator: ComparisonOperator::GreaterThan,
                right: ValueExpression::Literal(PropertyValue::Integer(30)),
            },
        };
        let project = LogicalOperator::Project {
            input: Box::new(filter),
            projections: vec![ProjectionItem {
                expression: ValueExpression::Property(PropertyRef {
                    variable: "b".into(),
                    property: "name".into(),
                }),
                alias: None,
            }],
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
        let planner = DataFusionPlanner::with_catalog(cfg, make_catalog());
        let df_plan = planner.plan(&project).unwrap();
        let s = format!("{:?}", df_plan);

        // Should have filter and joins
        assert!(s.contains("Filter") || s.contains("filter"));
        assert!(s.contains("Join("));
    }
}
