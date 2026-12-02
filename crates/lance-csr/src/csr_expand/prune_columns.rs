// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Drop the columns that extension nodes add when nothing above them reads them.
//!
//! DataFusion's projection pushdown narrows an extension node's inputs but never its
//! own outputs, so without this pass a CSR hop would fetch every target column per row.
//! The pass walks the plan top down, the way DataFusion's `OptimizeProjections` does:
//! each node receives the indices of its output columns its parent reads, prunes the
//! columns it adds outside that set, and passes its children the columns it reads
//! itself. A column's use is decided at the node that reads it, so a column of the same
//! name elsewhere in the plan (a lookup's `b__name` above an aggregate that drops the
//! hop's `b__name`) no longer keeps it alive.

use super::*;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::JoinType;
use datafusion::logical_expr::Distinct;

type DFResult<T> = datafusion::common::Result<T>;

/// Optimizer rule: drop fused target columns, node lookup columns, path values and
/// shortest-path node lists that nothing in the plan reads.
#[derive(Debug, Default)]
pub struct PruneCsrTargetColumns;

impl OptimizerRule for PruneCsrTargetColumns {
    fn name(&self) -> &str {
        "prune_csr_target_columns"
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> DFResult<Transformed<LogicalPlan>> {
        prune_plan(plan)
    }
}

/// `plan` with every column the result does not depend on dropped from its extension
/// nodes. The root keeps its whole schema.
fn prune_plan(plan: LogicalPlan) -> DFResult<Transformed<LogicalPlan>> {
    let all = all_columns(&plan);
    prune(plan, &all)
}

fn all_columns(plan: &LogicalPlan) -> Vec<usize> {
    (0..plan.schema().fields().len()).collect()
}

/// `plan`, whose parent reads the output columns at `required`, with the unread
/// columns its extension nodes add dropped.
#[recursive::recursive]
fn prune(plan: LogicalPlan, required: &[usize]) -> DFResult<Transformed<LogicalPlan>> {
    match prune_outputs(&plan, required)? {
        // A lookup none of whose columns is read was replaced by its input, which may
        // itself be an extension node: visit it as a new node.
        Some(Pruned::Removed(input, required)) => {
            Ok(Transformed::yes(prune(input, &required)?.data))
        }
        Some(Pruned::Narrowed(node, required)) => {
            Ok(Transformed::yes(prune_inputs(node, &required)?.data))
        }
        None => prune_inputs(plan, required),
    }
}

/// `plan` with its children (and the plans of its subquery expressions) pruned to the
/// columns `plan` reads when its parent reads `required`.
fn prune_inputs(plan: LogicalPlan, required: &[usize]) -> DFResult<Transformed<LogicalPlan>> {
    let mut requirements = child_requirements(&plan, required)?.into_iter();
    let children = plan.map_children(|child| {
        let required = requirements.next().unwrap_or_else(|| all_columns(&child));
        prune(child, &required)
    })?;
    // Only columns no parent reads were dropped below, so the node's own schema just
    // loses them. Extension nodes were already rebuilt by `map_children`.
    let plan = if children.transformed && !matches!(children.data, LogicalPlan::Extension(_)) {
        children.map_data(LogicalPlan::recompute_schema)?
    } else {
        children
    };
    // A subquery's output is compared or tested whole, so its root keeps every column.
    plan.transform_data(|plan| plan.map_subqueries(prune_plan))
}

/// An extension node with some of the columns it adds dropped.
enum Pruned {
    /// The node that replaces it, and the parent's columns as indices into its schema.
    Narrowed(LogicalPlan, Vec<usize>),
    /// The node added only unread columns and is gone: its input, and the parent's
    /// columns as indices into the input's schema.
    Removed(LogicalPlan, Vec<usize>),
}

/// When `plan` is an extension node that adds columns outside `required`, the node
/// without them. Each node drops only columns it adds itself and keeps any its own
/// operation depends on; columns it passes through from its input are never dropped
/// here, only by pruning the input.
fn prune_outputs(plan: &LogicalPlan, required: &[usize]) -> DFResult<Option<Pruned>> {
    let LogicalPlan::Extension(ext) = plan else {
        return Ok(None);
    };
    let schema = plan.schema();
    // Every name in one schema is unique among its unqualified fields, and the columns
    // these nodes add are unqualified, so names identify them.
    let used: HashSet<String> = required
        .iter()
        .map(|&i| schema.field(i).name().clone())
        .collect();
    let node = ext.node.as_any();
    let (pruned, removed) = if let Some(csr) = node.downcast_ref::<CsrExpandNode>() {
        (csr.with_output_columns(&used).map(extension), false)
    } else if let Some(lookup) = node.downcast_ref::<NodeLookupNode>() {
        match lookup.pruned(&used) {
            Some(Ok(lookup)) => (Some(extension(lookup)), false),
            Some(Err(input)) => (Some(input), true),
            None => (None, false),
        }
    } else if let Some(path) = node.downcast_ref::<crate::path_match::PathMatchNode>() {
        (path.without_unused_path(&used)?.map(extension), false)
    } else if let Some(shortest) = node.downcast_ref::<crate::shortest_path::ShortestPathNode>() {
        (shortest.without_unused_nodes(&used).map(extension), false)
    } else {
        // Other extension nodes keep their outputs.
        (None, false)
    };
    let Some(pruned) = pruned else {
        return Ok(None);
    };
    let pruned_schema = pruned.schema();
    let required = required
        .iter()
        .map(|&i| {
            let (qualifier, field) = schema.qualified_field(i);
            let column = Column::new(qualifier.cloned(), field.name());
            pruned_schema.maybe_index_of_column(&column).ok_or_else(|| {
                datafusion::common::internal_datafusion_err!(
                    "pruning {} dropped the column {column}, which its parent reads",
                    ext.node.name()
                )
            })
        })
        .collect::<DFResult<Vec<_>>>()?;
    Ok(Some(if removed {
        Pruned::Removed(pruned, required)
    } else {
        Pruned::Narrowed(pruned, required)
    }))
}

fn extension<T: UserDefinedLogicalNodeCore>(node: T) -> LogicalPlan {
    LogicalPlan::Extension(Extension {
        node: Arc::new(node),
    })
}

/// For each child of `plan`, the indices of its output columns that `plan` reads when
/// its parent reads `required`: the ones it passes up, plus those its expressions
/// (and the outer references of their subqueries) name. Nodes that use their inputs
/// positionally or whole (`UNION`, `DISTINCT`, unknown operators) read every column.
fn child_requirements(plan: &LogicalPlan, required: &[usize]) -> DFResult<Vec<Vec<usize>>> {
    let inputs = plan.inputs();
    let with_expressions = |mut indices: Vec<usize>, input: &LogicalPlan| -> DFResult<Vec<usize>> {
        let schema = input.schema();
        plan.apply_expressions(|expr| {
            add_columns(expr, schema, &mut indices)?;
            Ok(TreeNodeRecursion::Continue)
        })?;
        indices.sort_unstable();
        indices.dedup();
        Ok(indices)
    };
    let below =
        |width: usize| -> Vec<usize> { required.iter().copied().filter(|&i| i < width).collect() };
    let every_input =
        || -> Vec<Vec<usize>> { inputs.iter().map(|input| all_columns(input)).collect() };
    Ok(match plan {
        // The output is the input, column for column.
        LogicalPlan::Filter(_)
        | LogicalPlan::Sort(_)
        | LogicalPlan::Limit(_)
        | LogicalPlan::Repartition(_)
        | LogicalPlan::SubqueryAlias(_) => vec![with_expressions(required.to_vec(), inputs[0])?],
        // The output is the expressions, all of which this pass keeps: grouping and
        // the rows a projection emits stay as they are.
        LogicalPlan::Projection(_)
        | LogicalPlan::Aggregate(_)
        | LogicalPlan::Distinct(Distinct::On(_)) => vec![with_expressions(vec![], inputs[0])?],
        // The input's columns, then one per window expression.
        LogicalPlan::Window(window) => {
            let width = window.input.schema().fields().len();
            vec![with_expressions(below(width), inputs[0])?]
        }
        LogicalPlan::Join(join) => {
            let left_width = join.left.schema().fields().len();
            let right_width = join.right.schema().fields().len();
            let (left, right) = match join.join_type {
                JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full => (
                    below(left_width),
                    required
                        .iter()
                        .filter_map(|&i| i.checked_sub(left_width))
                        .collect(),
                ),
                JoinType::LeftSemi | JoinType::LeftAnti => (required.to_vec(), vec![]),
                JoinType::RightSemi | JoinType::RightAnti => (vec![], required.to_vec()),
                // The mark column takes its qualifier from the other side, so that side
                // keeps its schema.
                JoinType::LeftMark => (below(left_width), all_columns(&join.right)),
                JoinType::RightMark => (all_columns(&join.left), below(right_width)),
            };
            vec![
                with_expressions(left, join.left.as_ref())?,
                with_expressions(right, join.right.as_ref())?,
            ]
        }
        // The node says which input columns its outputs need, as DataFusion's own
        // projection pushdown asks it; without an answer, it reads every column.
        LogicalPlan::Extension(ext) => match ext.node.necessary_children_exprs(required) {
            Some(needed) if needed.len() == inputs.len() => needed
                .into_iter()
                .zip(inputs.iter().copied())
                .map(|(needed, input)| with_expressions(needed, input))
                .collect::<DFResult<_>>()?,
            _ => every_input(),
        },
        _ => every_input(),
    })
}

/// Add to `indices` the columns of `schema` that `expr` names, including the outer
/// references of its subqueries, which are evaluated against this node's input.
fn add_columns(expr: &Expr, schema: &DFSchema, indices: &mut Vec<usize>) -> DFResult<()> {
    expr.apply(|e| {
        let outer = match e {
            Expr::Column(c) | Expr::OuterReferenceColumn(_, c) => {
                indices.extend(schema.maybe_index_of_column(c));
                return Ok(TreeNodeRecursion::Continue);
            }
            Expr::ScalarSubquery(subquery) => &subquery.outer_ref_columns,
            Expr::Exists(exists) => &exists.subquery.outer_ref_columns,
            Expr::InSubquery(in_subquery) => &in_subquery.subquery.outer_ref_columns,
            Expr::SetComparison(comparison) => &comparison.subquery.outer_ref_columns,
            _ => return Ok(TreeNodeRecursion::Continue),
        };
        for column in outer {
            add_columns(column, schema, indices)?;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::StringArray;
    use datafusion::logical_expr::{exists, out_ref_col, Projection};
    use datafusion::prelude::{col, lit};

    fn people() -> Arc<NodeRows> {
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![10, 20])) as ArrayRef),
            (
                "name",
                Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
            ),
            ("age", Arc::new(Int64Array::from(vec![30, 40])) as ArrayRef),
        ])
        .unwrap();
        Arc::new(NodeRows::from_batch(batch, "id").unwrap().unwrap())
    }

    /// One row binding `<variable>__id`.
    fn ids(variable: &str) -> LogicalPlan {
        LogicalPlanBuilder::values(vec![vec![lit(10_i64)]])
            .unwrap()
            .project(vec![col("column1").alias(format!("{variable}__id"))])
            .unwrap()
            .build()
            .unwrap()
    }

    /// `input` plus `<variable>__name` and `<variable>__age`, looked up by id.
    fn lookup(input: LogicalPlan, variable: &str) -> LogicalPlan {
        let node = NodeLookupNode::try_new(
            input,
            format!("{variable}__id"),
            variable.to_string(),
            people(),
            &[
                (format!("{variable}__name"), "name".to_string()),
                (format!("{variable}__age"), "age".to_string()),
            ],
        )
        .unwrap();
        extension(node)
    }

    fn project(input: LogicalPlan, columns: &[&str]) -> LogicalPlan {
        LogicalPlanBuilder::from(input)
            .project(columns.iter().map(|c| col(*c)))
            .unwrap()
            .build()
            .unwrap()
    }

    /// The columns each lookup in `plan` fetches, outermost first.
    fn lookups(plan: &LogicalPlan) -> Vec<Vec<String>> {
        let mut found = vec![];
        plan.apply(|node| {
            if let LogicalPlan::Extension(ext) = node {
                if let Some(lookup) = ext.node.as_any().downcast_ref::<NodeLookupNode>() {
                    found.push(lookup.fields().iter().map(|f| f.name().clone()).collect());
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        found
    }

    fn pruned(plan: LogicalPlan) -> LogicalPlan {
        let schema = plan.schema().clone();
        let pruned = prune_plan(plan).unwrap().data;
        assert_eq!(pruned.schema(), &schema, "the root schema is unchanged");
        pruned
    }

    #[tokio::test]
    async fn hop_emits_each_relationship_endpoint_only_when_read() {
        let edges = super::super::tests::edge_stream(vec![Some(10)], vec![Some(20)]);
        let adjacency = Adjacency::build(edges, "src", "dst").await.unwrap();
        let hop = CsrExpandNode::try_new(
            ids("a"),
            "a__id".into(),
            Field::new("r__src", DataType::Int64, true),
            Field::new("r__dst", DataType::Int64, true),
            Neighbors::directed(Arc::new(adjacency)),
            None,
            None,
        )
        .unwrap();
        for outputs in [
            vec!["a__id"],
            vec!["r__src"],
            vec!["r__dst"],
            vec!["r__src", "r__dst"],
        ] {
            let plan = pruned(project(extension(hop.clone()), &outputs));
            let mut expected = vec!["a__id"];
            expected.extend(outputs.into_iter().filter(|name| *name != "a__id"));
            assert_eq!(plan.inputs()[0].schema().field_names(), expected);
        }
    }

    #[test]
    fn drops_lookup_columns_the_parent_does_not_read() {
        let plan = project(lookup(ids("b"), "b"), &["b__id", "b__name"]);
        assert_eq!(lookups(&pruned(plan)), vec![vec!["b__name".to_string()]]);
    }

    #[test]
    fn keeps_the_root_schema() {
        let plan = lookup(ids("b"), "b");
        assert_eq!(
            lookups(&pruned(plan)),
            vec![vec!["b__name".to_string(), "b__age".to_string()]]
        );
    }

    #[test]
    fn a_column_read_above_an_aggregate_does_not_keep_one_below_it() {
        // The inner lookup's columns end at the aggregate; the outer lookup fetches
        // `b__name` again by id.
        let grouped = LogicalPlanBuilder::from(lookup(ids("b"), "b"))
            .aggregate(vec![col("b__id")], Vec::<Expr>::new())
            .unwrap()
            .build()
            .unwrap();
        let plan = project(lookup(grouped, "b"), &["b__name"]);
        assert_eq!(lookups(&pruned(plan)), vec![vec!["b__name".to_string()]]);
    }

    #[test]
    fn a_projection_with_no_columns_keeps_its_rows() {
        let plan = LogicalPlan::Projection(
            Projection::try_new(vec![], Arc::new(lookup(ids("b"), "b"))).unwrap(),
        );
        let pruned = pruned(plan);
        assert!(lookups(&pruned).is_empty());
        let LogicalPlan::Projection(projection) = &pruned else {
            panic!("expected the projection: {pruned}");
        };
        assert!(projection.expr.is_empty());
    }

    #[test]
    fn union_inputs_keep_every_column() {
        let union = LogicalPlanBuilder::from(lookup(ids("b"), "b"))
            .union(lookup(ids("b"), "b"))
            .unwrap()
            .build()
            .unwrap();
        let both = vec!["b__name".to_string(), "b__age".to_string()];
        assert_eq!(
            lookups(&pruned(project(union, &["b__id"]))),
            vec![both.clone(), both]
        );
    }

    #[test]
    fn distinct_reads_every_column() {
        let distinct = LogicalPlanBuilder::from(lookup(ids("b"), "b"))
            .distinct()
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(
            lookups(&pruned(project(distinct, &["b__id"]))),
            vec![vec!["b__name".to_string(), "b__age".to_string()]]
        );
    }

    #[test]
    fn join_requirements_go_to_their_side() {
        let join = LogicalPlanBuilder::from(lookup(ids("b"), "b"))
            .join(
                lookup(ids("c"), "c"),
                JoinType::Inner,
                (vec!["b__id"], vec!["c__id"]),
                None,
            )
            .unwrap()
            .build()
            .unwrap();
        // The right lookup fetches nothing read, so it is dropped.
        assert_eq!(
            lookups(&pruned(project(join, &["b__name"]))),
            vec![vec!["b__name".to_string()]]
        );
    }

    #[test]
    fn filters_and_sorts_add_the_columns_they_read() {
        let plan = LogicalPlanBuilder::from(lookup(ids("b"), "b"))
            .filter(col("b__age").gt(lit(18_i64)))
            .unwrap()
            .sort(vec![col("b__name").sort(true, false)])
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(
            lookups(&pruned(project(plan, &["b__id"]))),
            vec![vec!["b__name".to_string(), "b__age".to_string()]]
        );
    }

    #[test]
    fn correlated_subqueries_keep_their_outer_columns() {
        let subquery = LogicalPlanBuilder::values(vec![vec![lit("a")]])
            .unwrap()
            .filter(out_ref_col(DataType::Utf8, "b__name").eq(col("column1")))
            .unwrap()
            .build()
            .unwrap();
        let plan = LogicalPlanBuilder::from(lookup(ids("b"), "b"))
            .filter(exists(Arc::new(subquery)))
            .unwrap()
            .build()
            .unwrap();
        assert_eq!(
            lookups(&pruned(project(plan, &["b__id"]))),
            vec![vec!["b__name".to_string()]]
        );
    }

    #[test]
    fn lookups_inside_subqueries_are_pruned() {
        let inner = project(lookup(ids("c"), "c"), &["c__id", "c__age"]);
        let plan = LogicalPlanBuilder::from(ids("b"))
            .filter(exists(Arc::new(inner)))
            .unwrap()
            .build()
            .unwrap();
        let pruned = pruned(plan);
        let mut found = vec![];
        pruned
            .apply_with_subqueries(|node| {
                found.extend(lookups_here(node));
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        assert_eq!(found, vec![vec!["c__age".to_string()]]);
    }

    fn lookups_here(node: &LogicalPlan) -> Option<Vec<String>> {
        let LogicalPlan::Extension(ext) = node else {
            return None;
        };
        let lookup = ext.node.as_any().downcast_ref::<NodeLookupNode>()?;
        Some(lookup.fields().iter().map(|f| f.name().clone()).collect())
    }
}
