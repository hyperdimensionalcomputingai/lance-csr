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
//!
//! A top-k sort (`ORDER BY ... LIMIT`) above the hops also moves the wide target
//! columns (strings, lists) that only the RETURN or WITH projection reads: the hops
//! fetch ids, and a [`NodeLookupNode`] after the sort fetches those columns for the
//! rows it keeps (see [`late_lookup`]).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Column, DFSchema, JoinType};
use datafusion::logical_expr::{
    Distinct, Expr, Extension, LogicalPlan, Projection, Sort, SortExpr, UserDefinedLogicalNodeCore,
};
use datafusion::optimizer::{OptimizerConfig, OptimizerRule};

use super::*;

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
            match late_lookup_above_reducing_hop(&node, &required)? {
                Some(plan) => Ok(Transformed::yes(plan)),
                None => Ok(Transformed::yes(prune_inputs(node, &required)?.data)),
            }
        }
        None => match late_lookup(&plan, required)? {
            Some(plan) => Ok(Transformed::yes(plan)),
            None => match late_lookup_above_reducing_hop(&plan, required)? {
                Some(plan) => Ok(Transformed::yes(plan)),
                None => prune_inputs(plan, required),
            },
        },
    }
}

/// Projection pushdown can discard intermediate node ids before a trail
/// filter. Bypass column selections directly on hops while planning a top-k
/// lookup so the sort can retain those ids instead of carrying wide values.
/// Stop at any other operator, especially projections that rebind variables.
#[recursive::recursive]
fn expose_hop_keys(plan: LogicalPlan) -> DFResult<Transformed<LogicalPlan>> {
    match &plan {
        LogicalPlan::Projection(p)
            if p.expr.iter().all(|e| matches!(e, Expr::Column(_)))
                && matches!(p.input.as_ref(), LogicalPlan::Extension(ext) if ext.node.as_any().is::<CsrExpandNode>()) =>
        {
            Ok(Transformed::yes(
                expose_hop_keys(p.input.as_ref().clone())?.data,
            ))
        }
        LogicalPlan::Filter(_) => plan
            .map_children(expose_hop_keys)?
            .map_data(LogicalPlan::recompute_schema),
        LogicalPlan::Extension(ext) if ext.node.as_any().is::<CsrExpandNode>() => {
            plan.map_children(expose_hop_keys)
        }
        _ => Ok(Transformed::no(plan)),
    }
}

/// True when `plan` is a chain of `Filter` and `CsrExpandNode` operators.
fn is_csr_filter_chain(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Extension(ext) => ext.node.as_any().is::<CsrExpandNode>(),
        LogicalPlan::Filter(filter) => is_csr_filter_chain(&filter.input),
        _ => false,
    }
}

/// True when `hop` can drop input rows via a pushed filter or closing edge (and is not
/// an outer expansion or degree count, both of which keep every input row).
fn is_reducing_hop(hop: &CsrExpandNode) -> bool {
    !hop.outer
        && hop.degrees.is_none()
        && (hop.target_filter.is_some()
            || hop.edge_filter.is_some()
            || hop.closing_column.is_some())
}

/// Attach one [`NodeLookupNode`] per distinct lookup key to `plan` for every column in
/// `moved` that is no longer present in `plan`'s schema. Returns `None` when nothing
/// needs to be fetched.
fn wrap_with_lookups(
    mut plan: LogicalPlan,
    moved: Vec<(String, &LateColumn)>,
) -> DFResult<Option<LogicalPlan>> {
    // One lookup per node; a column still present is read below this operator.
    let mut lookups: Vec<Vec<&LateColumn>> = Vec::new();
    for (name, late) in moved {
        if plan.schema().index_of_column_by_name(None, &name).is_some() {
            continue;
        }
        match lookups.iter_mut().find(|node| node[0].key == late.key) {
            Some(node) => node.push(late),
            None => lookups.push(vec![late]),
        }
    }
    if lookups.is_empty() {
        return Ok(None);
    }
    for mut columns in lookups {
        columns.sort_unstable_by_key(|c| c.column);
        let lookup = NodeLookupNode::with_fields(
            plan,
            columns[0].key.clone(),
            columns[0].variable.clone(),
            columns[0].rows.clone(),
            columns.iter().map(|c| c.field.clone()).collect(),
            columns.iter().map(|c| c.column).collect(),
        )
        .map_err(|e| datafusion::common::DataFusionError::Plan(e.to_string()))?;
        plan = extension(lookup);
    }
    Ok(Some(plan))
}

/// Wrap `plan` in a `Projection` producing `output_exprs` unless its schema already
/// matches them column for column.
fn restore_projection(plan: LogicalPlan, output_exprs: Vec<Expr>) -> DFResult<LogicalPlan> {
    let same_schema = plan.schema().fields().len() == output_exprs.len()
        && plan
            .schema()
            .columns()
            .into_iter()
            .zip(&output_exprs)
            .all(|(col, expr)| matches!(expr, Expr::Column(e) if e == &col));
    if same_schema {
        Ok(plan)
    } else {
        Ok(LogicalPlan::Projection(Projection::try_new(
            output_exprs,
            Arc::new(plan),
        )?))
    }
}

fn output_column_exprs(schema: &DFSchema, indices: &[usize]) -> Vec<Expr> {
    indices
        .iter()
        .map(|&i| {
            let (qualifier, field) = schema.qualified_field(i);
            Expr::Column(Column::new(qualifier.cloned(), field.name()))
        })
        .collect()
}

/// `plan`, a top-k sort (`ORDER BY ... LIMIT`) of either a projection (as RETURN and
/// WITH plan it) or a direct `CsrExpand` / `Filter` chain, with the wide target columns
/// read above the sort and not by the sort itself fetched after the sort instead of by
/// the CSR hops below it. The hops then carry only ids through every later expansion,
/// and a [`NodeLookupNode`] per node reads the kept rows. When a projection sits below
/// the sort, it moves above the sort and runs on the kept rows too, so its sort keys
/// must rename input columns (`d__id AS d.id`). When no projection intervenes, a
/// trailing projection restores the original column order. `None` when no column moves.
fn late_lookup(plan: &LogicalPlan, required: &[usize]) -> DFResult<Option<LogicalPlan>> {
    let LogicalPlan::Sort(sort) = plan else {
        return Ok(None);
    };
    if sort.fetch.is_none() {
        return Ok(None);
    }
    let (keys, output_exprs, raw_input) = match sort.input.as_ref() {
        LogicalPlan::Projection(projection) => {
            let Some(keys) = keys_below_projection(sort, projection)? else {
                return Ok(None);
            };
            (keys, projection.expr.clone(), projection.input.as_ref())
        }
        other if is_csr_filter_chain(other) => {
            let output_exprs = output_column_exprs(other.schema(), required);
            (sort.expr.clone(), output_exprs, other)
        }
        _ => return Ok(None),
    };
    let expanded = expose_hop_keys(raw_input.clone())?;
    let input = &expanded.data;
    let schema = input.schema();
    let (mut reads, mut sorted) = (Vec::new(), Vec::new());
    for expr in &output_exprs {
        add_columns(expr, schema, &mut reads)?;
    }
    for key in &keys {
        add_columns(&key.expr, schema, &mut sorted)?;
    }
    reads.sort_unstable();
    reads.dedup();
    if !reads
        .iter()
        .any(|i| !sorted.contains(i) && wide(schema.field(*i).data_type()))
    {
        return Ok(None);
    }
    let mut wide = HashMap::new();
    hop_wide_columns(input, &mut wide);
    let moved: Vec<(String, &LateColumn)> = reads
        .iter()
        .filter(|i| !sorted.contains(i))
        .filter_map(|&i| {
            let name = schema.field(i).name();
            let late = wide.get(name)?.as_ref()?;
            Some((name.clone(), late))
        })
        .filter(|(_, late)| schema.index_of_column_by_name(None, &late.key).is_some())
        .collect();
    if moved.is_empty() {
        return Ok(None);
    }
    // The sort keys, the columns that stay and the lookups' keys.
    let mut needed: Vec<usize> = reads
        .iter()
        .chain(&sorted)
        .copied()
        .filter(|i| {
            !moved
                .iter()
                .any(|(name, _)| name == schema.field(*i).name())
        })
        .chain(
            moved
                .iter()
                .filter_map(|(_, late)| schema.index_of_column_by_name(None, &late.key)),
        )
        .collect();
    needed.sort_unstable();
    needed.dedup();
    let plan = LogicalPlan::Sort(Sort {
        expr: keys,
        input: Arc::new(prune(input.clone(), &needed)?.data),
        fetch: sort.fetch,
    });
    let Some(plan) = wrap_with_lookups(plan, moved)? else {
        return Ok(None);
    };
    Ok(Some(restore_projection(plan, output_exprs)?))
}

/// For a reducing [`CsrExpandNode`] (one with a pushed `target_filter`, `edge_filter`,
/// or `closing_column`), hoist wide target columns that belong to *ancestor* CSR hops
/// into a [`NodeLookupNode`] above this hop. Columns read by this hop itself, by any
/// operator below it, or added by this hop's own target lookup stay inline.
fn late_lookup_above_reducing_hop(
    plan: &LogicalPlan,
    required: &[usize],
) -> DFResult<Option<LogicalPlan>> {
    let LogicalPlan::Extension(ext) = plan else {
        return Ok(None);
    };
    let Some(hop) = ext.node.as_any().downcast_ref::<CsrExpandNode>() else {
        return Ok(None);
    };
    if !is_reducing_hop(hop) {
        return Ok(None);
    }
    let orig_schema = UserDefinedLogicalNodeCore::schema(hop);
    let orig_input_width = hop.input.schema().fields().len();
    if !required
        .iter()
        .any(|&i| i < orig_input_width && wide(orig_schema.field(i).data_type()))
    {
        return Ok(None);
    }
    let expanded = expose_hop_keys(hop.input.clone())?;
    let input = &expanded.data;
    let input_schema = input.schema();
    let mut wide = HashMap::new();
    hop_wide_columns(input, &mut wide);
    if wide.is_empty() {
        return Ok(None);
    }
    // Columns of `input_schema` that this hop reads itself.
    let mut hop_reads = Vec::new();
    for col_name in std::iter::once(hop.key_column.as_str()).chain(hop.closing_column.as_deref()) {
        if let Some(idx) = input_schema.index_of_column_by_name(None, col_name) {
            hop_reads.push(idx);
        }
    }
    for expr in hop.target_filter.iter().chain(&hop.edge_filter) {
        add_columns(expr, input_schema, &mut hop_reads)?;
    }
    hop_reads.sort_unstable();
    hop_reads.dedup();
    let mut moved: Vec<(String, &LateColumn)> = Vec::new();
    for &i in required {
        if i >= orig_input_width {
            continue;
        }
        let name = orig_schema.field(i).name();
        let Some(Some(late)) = wide.get(name) else {
            continue;
        };
        let Some(input_idx) = input_schema.index_of_column_by_name(None, name) else {
            continue;
        };
        if hop_reads.contains(&input_idx) {
            continue;
        }
        if input_schema
            .index_of_column_by_name(None, &late.key)
            .is_some()
        {
            moved.push((name.clone(), late));
        }
    }
    if moved.is_empty() {
        return Ok(None);
    }
    let mut needed: Vec<usize> = required
        .iter()
        .copied()
        .filter(|&i| i < orig_input_width)
        .filter_map(|i| input_schema.index_of_column_by_name(None, orig_schema.field(i).name()))
        .filter(|&idx| {
            !moved
                .iter()
                .any(|(name, _)| name == input_schema.field(idx).name())
        })
        .chain(hop_reads)
        .chain(
            moved
                .iter()
                .filter_map(|(_, late)| input_schema.index_of_column_by_name(None, &late.key)),
        )
        .collect();
    needed.sort_unstable();
    needed.dedup();
    let pruned_input = prune(input.clone(), &needed)?.data;
    let new_hop = extension(UserDefinedLogicalNodeCore::with_exprs_and_inputs(
        hop,
        UserDefinedLogicalNodeCore::expressions(hop),
        vec![pruned_input],
    )?);
    let Some(plan) = wrap_with_lookups(new_hop, moved)? else {
        return Ok(None);
    };
    let output_exprs = output_column_exprs(orig_schema, required);
    Ok(Some(restore_projection(plan, output_exprs)?))
}

/// `sort`'s keys over `projection`'s input: each column a key names must be one the
/// projection only renames. `None` when a key reads a computed output.
fn keys_below_projection(sort: &Sort, projection: &Projection) -> DFResult<Option<Vec<SortExpr>>> {
    let mut keys = Vec::with_capacity(sort.expr.len());
    for key in &sort.expr {
        let mut renamed = true;
        let expr = key.expr.clone().transform(|e| {
            let Expr::Column(column) = &e else {
                return Ok(Transformed::no(e));
            };
            match &projection.expr[projection.schema.index_of_column(column)?] {
                Expr::Column(source) => Ok(Transformed::yes(Expr::Column(source.clone()))),
                Expr::Alias(alias) if matches!(alias.expr.as_ref(), Expr::Column(_)) => {
                    Ok(Transformed::yes(alias.expr.as_ref().clone()))
                }
                _ => {
                    renamed = false;
                    Ok(Transformed::no(e))
                }
            }
        })?;
        if !renamed {
            return Ok(None);
        }
        keys.push(SortExpr {
            expr: expr.data,
            ..key.clone()
        });
    }
    Ok(Some(keys))
}

/// A wide target column a CSR hop fetches, as a lookup after a top-k sort would fetch
/// it instead.
struct LateColumn {
    variable: String,
    rows: Arc<NodeRows>,
    /// The hop's output field (`d__note`), whose nullability the lookup keeps, and its
    /// column index in `rows`.
    field: Field,
    column: usize,
    /// The target's id column (`d__id`), the lookup's key.
    key: String,
}

/// Worth fetching late: values without a fixed width (strings, binaries, lists) and
/// fixed-size lists. Copying a number through a hop costs about as much as looking it
/// up again.
fn wide(data_type: &DataType) -> bool {
    !(data_type.is_primitive() || matches!(data_type, DataType::Boolean | DataType::Null))
}

/// Add to `found` the wide target columns the CSR hops in `plan` fetch, by output name
/// (`d__note`); `None` for a name two nodes add. A variable bound again after WITH
/// reuses its column names, so `b__name` may come from a scan or lookup of another
/// label rather than from the hop.
#[recursive::recursive]
fn hop_wide_columns(plan: &LogicalPlan, found: &mut HashMap<String, Option<LateColumn>>) {
    let hop = match plan {
        LogicalPlan::Extension(ext) => ext.node.as_any().downcast_ref::<CsrExpandNode>(),
        _ => None,
    };
    match hop.and_then(|h| h.target.as_ref().filter(|_| h.degrees.is_none())) {
        None => {
            let input_names: HashSet<&str> = plan
                .inputs()
                .iter()
                .flat_map(|i| i.schema().fields().iter().map(|f| f.name().as_str()))
                .collect();
            for field in plan.schema().fields() {
                if !input_names.contains(field.name().as_str()) {
                    found.insert(field.name().clone(), None);
                }
            }
        }
        Some(target) => {
            let rows = &target.rows;
            let key = qualify_column(&target.variable, rows.schema.field(rows.id_index).name());
            for (&c, field) in target.columns.iter().zip(&target.fields) {
                if c == rows.id_index || !wide(field.data_type()) {
                    continue;
                }
                let late = LateColumn {
                    variable: target.variable.clone(),
                    rows: rows.clone(),
                    field: field.clone(),
                    column: c,
                    key: key.clone(),
                };
                found
                    .entry(field.name().clone())
                    .and_modify(|seen| *seen = None)
                    .or_insert(Some(late));
            }
        }
    }
    for input in plan.inputs() {
        hop_wide_columns(input, found);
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
    use datafusion::prelude::{col, ident, lit};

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

    /// A hop from `a` to `b` that fetches every column of [`people`] for `b`.
    async fn hop_to_b() -> LogicalPlan {
        let edges = super::super::tests::edge_stream(vec![Some(10)], vec![Some(20)]);
        let adjacency = Adjacency::build(edges, "src", "dst").await.unwrap();
        let rows = people();
        let fields = rows
            .schema
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_name(format!("b__{}", f.name())))
            .collect();
        extension(
            CsrExpandNode::try_new(
                ids("a"),
                "a__id".into(),
                Field::new("r__src", DataType::Int64, true),
                Field::new("r__dst", DataType::Int64, true),
                Neighbors::directed(Arc::new(adjacency)),
                Some(TargetLookup::new("b".into(), rows, fields)),
                None,
            )
            .unwrap(),
        )
    }

    /// `RETURN b.name, b.id ORDER BY <key> [LIMIT <limit>]` over `input`, as the
    /// planner builds it.
    fn return_sorted(input: LogicalPlan, key: &str, limit: Option<usize>) -> LogicalPlan {
        LogicalPlanBuilder::from(input)
            .project(vec![
                col("b__name").alias("b.name"),
                col("b__id").alias("b.id"),
            ])
            .unwrap()
            .sort_with_limit(vec![ident(key).sort(true, false)], limit)
            .unwrap()
            .build()
            .unwrap()
    }

    /// The columns the hops in `plan` add.
    fn hop_columns(plan: &LogicalPlan) -> Vec<String> {
        let mut found = vec![];
        plan.apply(|node| {
            if let LogicalPlan::Extension(ext) = node {
                if let Some(hop) = ext.node.as_any().downcast_ref::<CsrExpandNode>() {
                    found.extend(hop.added_columns().cloned());
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        found
    }

    #[tokio::test]
    async fn a_top_k_sort_looks_wide_columns_up_after_it() {
        let plan = pruned(return_sorted(hop_to_b().await, "b.id", Some(1)));
        assert_eq!(lookups(&plan), vec![vec!["b__name".to_string()]]);
        assert_eq!(hop_columns(&plan), ["b__id"]);
        let LogicalPlan::Projection(top) = &plan else {
            panic!("the projection moves above the sort")
        };
        assert!(matches!(top.input.as_ref(), LogicalPlan::Extension(_)));
    }

    #[tokio::test]
    async fn a_passthrough_projection_does_not_pin_wide_hop_columns() {
        let projected = LogicalPlanBuilder::from(hop_to_b().await)
            .project(vec![col("b__id"), col("b__name")])
            .unwrap()
            .build()
            .unwrap();
        let plan = pruned(return_sorted(projected, "b.id", Some(1)));
        assert_eq!(lookups(&plan), vec![vec!["b__name".to_string()]]);
        assert_eq!(hop_columns(&plan), ["b__id"]);
        assert!(!prune_plan(plan).unwrap().transformed);
    }

    #[tokio::test]
    async fn columns_the_sort_or_a_filter_below_it_reads_stay_with_the_hop() {
        let hop = hop_to_b().await;
        let filtered = LogicalPlanBuilder::from(hop.clone())
            .filter(col("b__name").eq(lit("a")))
            .unwrap()
            .build()
            .unwrap();
        for plan in [
            return_sorted(hop.clone(), "b.name", Some(1)),
            // A sort without a limit keeps every row.
            return_sorted(hop, "b.id", None),
            return_sorted(filtered, "b.id", Some(1)),
        ] {
            let plan = pruned(plan);
            assert!(lookups(&plan).is_empty());
            assert!(hop_columns(&plan).contains(&"b__name".to_string()));
            // Re-running pruning on the already-pruned plan must report no transformation.
            assert!(!prune_plan(plan).unwrap().transformed);
        }

        // When no wide column moves and b__id is not read above the sort, b__id is dropped.
        let filtered = LogicalPlanBuilder::from(hop_to_b().await)
            .filter(col("b__name").eq(lit("a")))
            .unwrap()
            .project(vec![
                col("b__name").alias("b.name"),
                col("a__id").alias("a.id"),
            ])
            .unwrap()
            .sort_with_limit(vec![ident("a.id").sort(true, false)], Some(1))
            .unwrap()
            .build()
            .unwrap();
        let plan = pruned(filtered);
        assert!(lookups(&plan).is_empty());
        assert_eq!(hop_columns(&plan), ["b__name"]);
        assert!(!prune_plan(plan).unwrap().transformed);
    }

    async fn hop_from_b_to_c(input: LogicalPlan) -> CsrExpandNode {
        let edges = super::super::tests::edge_stream(vec![Some(20)], vec![Some(10)]);
        let adjacency = Adjacency::build(edges, "src", "dst").await.unwrap();
        let rows = people();
        let fields = rows
            .schema
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_name(format!("c__{}", f.name())))
            .collect();
        CsrExpandNode::try_new(
            input,
            "b__id".into(),
            Field::new("s__src", DataType::Int64, true),
            Field::new("s__dst", DataType::Int64, true),
            Neighbors::directed(Arc::new(adjacency)),
            Some(TargetLookup::new("c".into(), rows, fields)),
            None,
        )
        .unwrap()
    }

    #[tokio::test]
    async fn a_top_k_sort_without_projection_looks_wide_columns_up_after_it() {
        // Direct Sort(fetch) over CsrExpandNode.
        let sort = LogicalPlanBuilder::from(hop_to_b().await)
            .sort_with_limit(vec![col("b__id").sort(true, false)], Some(1))
            .unwrap()
            .build()
            .unwrap();
        let expected_fields = sort.schema().field_names();
        let plan = pruned(sort);
        assert_eq!(plan.schema().field_names(), expected_fields);
        assert_eq!(lookups(&plan), vec![vec!["b__name".to_string()]]);
        assert!(!hop_columns(&plan).contains(&"b__name".to_string()));
        assert!(!prune_plan(plan.clone()).unwrap().transformed);

        // Execute the direct Sort input explicitly. A Cypher RETURN can insert a projection.
        let batches = crate::engine::build_session_context(Some(1))
            .execute_logical_plan(plan)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 1);
        assert_eq!(
            batches[0]
                .column_by_name("b__name")
                .unwrap()
                .as_string::<i32>()
                .value(0),
            "b"
        );

        // Sort(fetch) over Filter(b__age > 20) -> CsrExpandNode.
        let filtered_other = LogicalPlanBuilder::from(hop_to_b().await)
            .filter(col("b__age").gt(lit(20_i64)))
            .unwrap()
            .sort_with_limit(vec![col("b__id").sort(true, false)], Some(1))
            .unwrap()
            .build()
            .unwrap();
        let expected_fields = filtered_other.schema().field_names();
        let plan = pruned(filtered_other);
        assert_eq!(plan.schema().field_names(), expected_fields);
        assert_eq!(lookups(&plan), vec![vec!["b__name".to_string()]]);
        let cols = hop_columns(&plan);
        assert!(!cols.contains(&"b__name".to_string()));
        assert!(cols.contains(&"b__age".to_string()));
        assert!(!prune_plan(plan).unwrap().transformed);

        // Sort(fetch) over Filter(b__name = "a") -> CsrExpandNode keeps b__name inline.
        let filtered_wide = LogicalPlanBuilder::from(hop_to_b().await)
            .filter(col("b__name").eq(lit("a")))
            .unwrap()
            .sort_with_limit(vec![col("b__id").sort(true, false)], Some(1))
            .unwrap()
            .build()
            .unwrap();
        let plan = pruned(filtered_wide);
        assert!(lookups(&plan).is_empty());
        assert!(hop_columns(&plan).contains(&"b__name".to_string()));
        assert!(!prune_plan(plan).unwrap().transformed);
    }

    #[tokio::test]
    async fn a_reducing_hop_hoists_ancestor_wide_columns() {
        // target_filter on c hoists b__name above c while leaving c__name inline.
        let mut with_target_filter = hop_from_b_to_c(hop_to_b().await).await;
        with_target_filter.target_filter = Some(col("c__age").gt(lit(20_i64)));
        let plan = pruned(extension(with_target_filter));
        assert_eq!(lookups(&plan), vec![vec!["b__name".to_string()]]);
        let cols = hop_columns(&plan);
        assert!(!cols.contains(&"b__name".to_string()));
        assert!(cols.contains(&"c__name".to_string()));
        assert!(!prune_plan(plan).unwrap().transformed);

        // closing_column on c hoists b__name above c while leaving c__name inline.
        let closing = hop_from_b_to_c(hop_to_b().await)
            .await
            .with_closing_column("a__id".into());
        let plan = pruned(extension(closing));
        assert_eq!(lookups(&plan), vec![vec!["b__name".to_string()]]);
        let cols = hop_columns(&plan);
        assert!(!cols.contains(&"b__name".to_string()));
        assert!(cols.contains(&"c__name".to_string()));
        assert!(!prune_plan(plan).unwrap().transformed);

        // edge_filter on c hoists b__name above c while leaving c__name inline.
        let mut with_edge_filter = hop_from_b_to_c(hop_to_b().await).await;
        with_edge_filter.edge_filter = Some(lit(true));
        let plan = pruned(extension(with_edge_filter));
        assert_eq!(lookups(&plan), vec![vec!["b__name".to_string()]]);
        let cols = hop_columns(&plan);
        assert!(!cols.contains(&"b__name".to_string()));
        assert!(cols.contains(&"c__name".to_string()));
        assert!(!prune_plan(plan).unwrap().transformed);

        // Parent reading only [a__id, b__name, c__id] narrows c AND still hoists b__name.
        let mut narrowed = hop_from_b_to_c(hop_to_b().await).await;
        narrowed.target_filter = Some(col("c__age").gt(lit(20_i64)));
        let plan = pruned(project(extension(narrowed), &["a__id", "b__name", "c__id"]));
        assert_eq!(plan.schema().field_names(), ["a__id", "b__name", "c__id"]);
        assert_eq!(lookups(&plan), vec![vec!["b__name".to_string()]]);
        let cols = hop_columns(&plan);
        assert!(cols.contains(&"b__id".to_string()));
        assert!(!cols.contains(&"b__name".to_string()));
        assert!(!cols.contains(&"c__name".to_string()));
        assert!(!prune_plan(plan).unwrap().transformed);

        // Filter reading b__name below c keeps b__name inline.
        let filtered_b = LogicalPlanBuilder::from(hop_to_b().await)
            .filter(col("b__name").eq(lit("a")))
            .unwrap()
            .build()
            .unwrap();
        let closing_after_filter = hop_from_b_to_c(filtered_b)
            .await
            .with_closing_column("a__id".into());
        let plan = pruned(extension(closing_after_filter));
        assert!(lookups(&plan).is_empty());
        assert!(hop_columns(&plan).contains(&"b__name".to_string()));
        assert!(!prune_plan(plan).unwrap().transformed);

        // Non-reducing hop (no filter, no closing column) leaves b__name inline.
        let plain = hop_from_b_to_c(hop_to_b().await).await;
        let plan = pruned(extension(plain));
        assert!(lookups(&plan).is_empty());
        assert!(hop_columns(&plan).contains(&"b__name".to_string()));
        assert!(!prune_plan(plan).unwrap().transformed);

        // Outer hop keeps every input row, so it leaves b__name inline.
        let mut outer = hop_from_b_to_c(hop_to_b().await).await;
        outer.target_filter = Some(col("c__age").gt(lit(20_i64)));
        let plan = pruned(CsrExpandNode::outer_plan(&extension(outer)).unwrap());
        assert!(lookups(&plan).is_empty());
        assert!(hop_columns(&plan).contains(&"b__name".to_string()));
        assert!(!prune_plan(plan).unwrap().transformed);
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

    #[tokio::test]
    async fn shortest_path_prunes_unread_hop_columns_below_it() {
        let edges = super::super::tests::edge_stream(vec![Some(10)], vec![Some(20)]);
        let adjacency = Neighbors::directed(Arc::new(
            Adjacency::build(edges, "src", "dst").await.unwrap(),
        ));
        let spec = crate::shortest_path::ShortestPathSpec {
            source_column: "a__id".into(),
            target_column: "b__id".into(),
            direction: crate::shortest_path::SearchDirection::Outgoing,
            min_hops: 1,
            max_hops: 3,
            all: false,
            length_column: "p__len".into(),
            nodes_column: "p__nodes".into(),
            edge_source: "src".into(),
            edge_target: "dst".into(),
        };

        // CSR variant: returning only p__len prunes b__name, b__age, and p__nodes.
        let sp = crate::shortest_path::ShortestPathNode::try_new(
            hop_to_b().await,
            None,
            Some(adjacency),
            spec.clone(),
        )
        .unwrap();
        let plan = pruned(project(extension(sp), &["p__len"]));
        assert_eq!(hop_columns(&plan), ["b__id"]);
        let sp_schema = plan.inputs()[0].schema().field_names();
        assert_eq!(sp_schema, ["a__id", "b__id", "p__len"]);

        // Edge-scan variant: keeps only src and dst from the edge scan, while pruning b__name/b__age.
        let edge_scan = LogicalPlanBuilder::empty(false)
            .project(vec![
                lit(1_i64).alias("src"),
                lit(2_i64).alias("dst"),
                lit("extra").alias("weight"),
            ])
            .unwrap()
            .build()
            .unwrap();
        let sp_scan = crate::shortest_path::ShortestPathNode::try_new(
            hop_to_b().await,
            Some(edge_scan),
            None,
            spec,
        )
        .unwrap();
        let len_col = UserDefinedLogicalNodeCore::schema(&sp_scan).fields().len() - 2;
        let needed = UserDefinedLogicalNodeCore::necessary_children_exprs(&sp_scan, &[len_col]);
        let sp_in0 = UserDefinedLogicalNodeCore::inputs(&sp_scan)[0].schema();
        assert_eq!(
            needed,
            Some(vec![
                vec![
                    sp_in0.index_of_column_by_name(None, "a__id").unwrap(),
                    sp_in0.index_of_column_by_name(None, "b__id").unwrap(),
                ],
                vec![0, 1],
            ])
        );
        let plan = pruned(project(extension(sp_scan), &["p__len"]));
        assert_eq!(hop_columns(&plan), ["b__id"]);
    }

    #[tokio::test]
    async fn path_match_prunes_unread_hop_columns_and_keeps_inventory_scans() {
        let people_rows = people();
        let node_schema = people_rows.schema.clone();
        let edge_schema = Arc::new(arrow::datatypes::Schema::new(vec![
            Field::new("src", DataType::Int64, false),
            Field::new("dst", DataType::Int64, false),
            Field::new("since", DataType::Int64, true),
        ]));
        let node_scan = LogicalPlanBuilder::empty(false)
            .project(vec![
                lit(1_i64).alias("id"),
                lit("alice").alias("name"),
                lit(30_i64).alias("age"),
            ])
            .unwrap()
            .build()
            .unwrap();
        let edge_scan = LogicalPlanBuilder::empty(false)
            .project(vec![
                lit(1_i64).alias("src"),
                lit(2_i64).alias("dst"),
                lit(2020_i64).alias("since"),
            ])
            .unwrap()
            .build()
            .unwrap();
        let spec = crate::path_match::PathSpec {
            variable: Some("p".into()),
            node_values: false,
            nodes: vec![crate::path_inventory::NodeSource {
                label: "Person".into(),
                id: "id".into(),
                schema: node_schema,
            }],
            edges: vec![crate::path_inventory::EdgeSource {
                label: "KNOWS".into(),
                table: "knows".into(),
                source_label: 0,
                target_label: 0,
                source_id: "src".into(),
                target_id: "dst".into(),
                schema: edge_schema,
                rows: None,
            }],
            bindings: vec![
                crate::path_match::Binding {
                    variable: "b".into(),
                    label: 0,
                    id_column: "b__id".into(),
                },
                crate::path_match::Binding {
                    variable: "c".into(),
                    label: 0,
                    id_column: "c__id".into(),
                },
            ],
            steps: vec![crate::path_match::Step {
                types: vec![0],
                direction: crate::ast::RelationshipDirection::Outgoing,
                min: 1,
                max: 2,
                relationship: None,
            }],
            shortest: None,
            csr: None,
            reversed: false,
        };
        let node = crate::path_match::PathMatchNode::try_new(
            vec![hop_to_b().await, node_scan, edge_scan],
            spec,
            Default::default(),
            &[HashMap::new(), HashMap::new(), HashMap::new()],
            None,
            None,
            false,
        )
        .unwrap();
        let p_col = UserDefinedLogicalNodeCore::schema(&node)
            .index_of_column_by_name(None, "p")
            .unwrap();
        // Driving input keeps only b__id; inventory scans keep all 3 of their columns.
        let needed = UserDefinedLogicalNodeCore::necessary_children_exprs(&node, &[p_col]).unwrap();
        assert_eq!(needed.len(), 3);
        let pm_in0 = UserDefinedLogicalNodeCore::inputs(&node)[0].schema();
        assert_eq!(
            needed[0],
            vec![pm_in0.index_of_column_by_name(None, "b__id").unwrap()]
        );
        assert_eq!(needed[1], vec![0, 1, 2]);
        assert_eq!(needed[2], vec![0, 1, 2]);

        let plan = pruned(project(extension(node), &["p"]));
        assert_eq!(hop_columns(&plan), ["b__id"]);
        // PathMatchNode rebuilt its schema after its driving input narrowed.
        let pm_fields = plan.inputs()[0].schema().field_names();
        assert!(!pm_fields.iter().any(|f| f == "b__name" || f == "b__age"));
        assert!(pm_fields.iter().any(|f| f == "b__id"));
        assert!(pm_fields.iter().any(|f| f == "p"));
    }

    fn lookups_here(node: &LogicalPlan) -> Option<Vec<String>> {
        let LogicalPlan::Extension(ext) = node else {
            return None;
        };
        let lookup = ext.node.as_any().downcast_ref::<NodeLookupNode>()?;
        Some(lookup.fields().iter().map(|f| f.name().clone()).collect())
    }
}
