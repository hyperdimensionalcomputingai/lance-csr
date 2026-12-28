// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The lance-csr Authors

//! Cypher scalar semantics: strict argument kinds, Unicode characters, and nulls.
//! List operations reuse DataFusion's Arrow kernels; string slicing differs from SQL.

use std::sync::Arc;

use arrow::array::{
    new_null_array, Array, AsArray, Datum, Int64Array, ListBuilder, StringArray, StringBuilder,
};
use arrow::compute::kernels::comparison;
use arrow::compute::{cast, cast_with_options, CastOptions};
use arrow_schema::{DataType, Field};
use datafusion::common::{exec_err, plan_err, ScalarValue};
use datafusion::error::Result;
use datafusion::functions_nested::{extract, length, range, reverse};
use datafusion::logical_expr::{
    ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};

#[derive(Debug, PartialEq, Eq, Hash)]
struct CypherScalar {
    name: String,
    signature: Signature,
}

fn anchor_regex(pattern: &str) -> String {
    // Preserve leading inline flags such as `(?i)` or `(?is)` before `^(?:...)`.
    let mut split = 0;
    let mut rest = pattern;
    while let Some(after) = rest.strip_prefix("(?") {
        if let Some(end) = after.find(')') {
            let flags = &after[..end];
            if !flags.is_empty()
                && flags
                    .bytes()
                    .all(|b| matches!(b, b'i' | b'm' | b's' | b'U' | b'u' | b'x' | b'R' | b'-'))
            {
                split += 2 + end + 1;
                rest = &after[end + 1..];
                continue;
            }
        }
        break;
    }
    format!("{}^(?:{})$", &pattern[..split], rest)
}

fn is_string(t: &DataType) -> bool {
    matches!(t, DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
}

fn list_field(t: &DataType) -> Option<&Arc<Field>> {
    match t {
        DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => Some(f),
        _ => None,
    }
}

impl ScalarUDFImpl for CypherScalar {
    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, types: &[DataType]) -> Result<DataType> {
        for (i, t) in types.iter().enumerate() {
            let valid = match self.name.as_str() {
                "__string_contains"
                | "__string_starts_with"
                | "__string_ends_with"
                | "__string_regex" => true,
                "range" => t.is_integer(),
                "__predicate_all" | "__predicate_any" | "__predicate_none"
                | "__predicate_single" => list_field(t)
                    .is_some_and(|f| matches!(f.data_type(), DataType::Boolean | DataType::Null)),
                "keys" | "__entity_keys" => matches!(t, DataType::Struct(_)),
                "labels" => matches!(
                    crate::path_value::entity_kind(t),
                    Some("node" | "relationship")
                ),
                "type" | "startnode" | "endnode" | "__edge_occurrence" => {
                    crate::path_value::entity_kind(t) == Some("relationship")
                }
                "size" | "reverse" => is_string(t) || list_field(t).is_some(),
                "last" | "tail" => list_field(t).is_some(),
                "left" | "right" | "substring" if i > 0 => t.is_integer(),
                _ => is_string(t),
            };
            if !valid && !t.is_null() {
                return plan_err!("{} does not accept {t} for argument {}", self.name, i + 1);
            }
        }
        Ok(match self.name.as_str() {
            "__edge_occurrence" => DataType::Struct(
                vec![
                    Field::new("type", DataType::Utf8, true),
                    Field::new("row", DataType::Int64, true),
                    Field::new("source_label", DataType::Utf8, true),
                    Field::new("target_label", DataType::Utf8, true),
                ]
                .into(),
            ),
            "startnode" | "endnode" => match &types[0] {
                DataType::Struct(fields) => fields[2].data_type().clone(),
                _ => DataType::Null,
            },
            "__predicate_all"
            | "__predicate_any"
            | "__predicate_none"
            | "__predicate_single"
            | "__string_contains"
            | "__string_starts_with"
            | "__string_ends_with"
            | "__string_regex" => DataType::Boolean,
            "size" => DataType::Int64,
            "range" => DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
            "split" | "keys" | "__entity_keys" | "labels" => {
                DataType::List(Arc::new(Field::new("item", DataType::Utf8, true)))
            }
            "last" => list_field(&types[0])
                .map(|f| f.data_type().clone())
                .unwrap_or(DataType::Null),
            "tail" => match &types[0] {
                DataType::FixedSizeList(f, _) => DataType::List(f.clone()),
                t => t.clone(),
            },
            "reverse" if list_field(&types[0]).is_some() => types[0].clone(),
            _ => DataType::Utf8,
        })
    }

    fn invoke_with_args(&self, mut args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let output_type = args.return_type().clone();
        if matches!(
            self.name.as_str(),
            "__string_contains" | "__string_starts_with" | "__string_ends_with" | "__string_regex"
        ) && args
            .args
            .iter()
            .any(|a| !is_string(&a.data_type()) && !a.data_type().is_null())
        {
            return Ok(ColumnarValue::Array(new_null_array(
                &DataType::Boolean,
                args.number_rows,
            )));
        }
        if args.args[0].data_type().is_null() && self.name != "range" {
            return Ok(ColumnarValue::Array(new_null_array(
                &output_type,
                args.number_rows,
            )));
        }
        if self.name == "__edge_occurrence" {
            let array = args.args.remove(0).into_array(args.number_rows)?;
            let edge = array.as_struct();
            let identity = edge.column(1).as_struct();
            let endpoint_label = |column| {
                edge.column(column)
                    .as_struct()
                    .column(1)
                    .as_struct()
                    .column(0)
                    .clone()
            };
            let DataType::Struct(fields) = output_type else {
                unreachable!("edge occurrence is a struct")
            };
            let occurrence = arrow::array::StructArray::try_new(
                fields,
                vec![
                    identity.column(0).clone(),
                    identity.column(1).clone(),
                    endpoint_label(2),
                    endpoint_label(3),
                ],
                edge.nulls().cloned(),
            )?;
            return Ok(ColumnarValue::Array(Arc::new(occurrence)));
        }
        if matches!(self.name.as_str(), "startnode" | "endnode") {
            let input = args.args[0].to_array(args.number_rows)?;
            let column = input
                .as_struct()
                .column(if self.name == "startnode" { 2 } else { 3 });
            let nulls = arrow::buffer::NullBuffer::union(
                input.logical_nulls().as_ref(),
                column.logical_nulls().as_ref(),
            );
            return Ok(ColumnarValue::Array(arrow::array::make_array(
                column.to_data().into_builder().nulls(nulls).build()?,
            )));
        }
        if matches!(self.name.as_str(), "labels" | "type") {
            let input = args.args[0].to_array(args.number_rows)?;
            let labels = input
                .as_struct()
                .column(1)
                .as_struct()
                .column(0)
                .as_string::<i32>();
            // The identity is required on every present entity. An outer join can
            // still null the parent struct while its child buffers retain values.
            if self.name == "type" {
                return Ok(ColumnarValue::Array(Arc::new(StringArray::new(
                    labels.offsets().clone(),
                    labels.values().clone(),
                    input.logical_nulls(),
                ))));
            }
            let mut result = ListBuilder::new(StringBuilder::new());
            for row in 0..input.len() {
                if input.is_valid(row) {
                    result.values().append_value(labels.value(row));
                }
                result.append(input.is_valid(row));
            }
            return Ok(ColumnarValue::Array(Arc::new(result.finish())));
        }
        if let Some(kind) = self.name.strip_prefix("__predicate_") {
            let input = args.args[0].to_array(args.number_rows)?;
            let mut result = arrow::array::BooleanBuilder::with_capacity(input.len());
            for row in 0..input.len() {
                if input.is_null(row) {
                    result.append_null();
                    continue;
                }
                let values = match input.data_type() {
                    DataType::List(_) => input.as_list::<i32>().value(row),
                    DataType::LargeList(_) => input.as_list::<i64>().value(row),
                    DataType::FixedSizeList(_, _) => input.as_fixed_size_list().value(row),
                    other => return exec_err!("{} expects a list, got {other}", self.name),
                };
                let values = cast(&values, &DataType::Boolean)?;
                result.append_option(super::list_folds::predicate_result(
                    kind,
                    values.as_boolean(),
                    0,
                    values.len(),
                )?);
            }
            return Ok(ColumnarValue::Array(Arc::new(result.finish())));
        }
        if matches!(self.name.as_str(), "keys" | "__entity_keys") {
            let input = args.args[0].to_array(args.number_rows)?;
            let typed_entity = crate::path_value::entity_kind(input.data_type()).is_some();
            let map = if typed_entity {
                input.as_struct().column(0).as_struct()
            } else {
                input.as_struct()
            };
            let nulls: Vec<_> = map
                .columns()
                .iter()
                .map(|column| column.logical_nulls())
                .collect();
            let entity = self.name == "__entity_keys" || typed_entity;
            let mut result = ListBuilder::new(StringBuilder::new());
            for row in 0..input.len() {
                let missing = |i: usize| nulls[i].as_ref().is_some_and(|nulls| nulls.is_null(row));
                if input.is_null(row) || (entity && (0..map.num_columns()).all(missing)) {
                    result.append(false);
                    continue;
                }
                for (i, field) in map.fields().iter().enumerate() {
                    if !entity || !missing(i) {
                        result.values().append_value(field.name());
                    }
                }
                result.append(true);
            }
            return Ok(ColumnarValue::Array(Arc::new(result.finish())));
        }
        if self.name == "range" {
            let mut columns = Vec::with_capacity(args.args.len());
            for arg in &mut args.args {
                let column = cast_with_options(
                    &arg.to_array(args.number_rows)?,
                    &DataType::Int64,
                    &CastOptions {
                        safe: false,
                        ..Default::default()
                    },
                )?;
                columns.push(column.clone());
                *arg = ColumnarValue::Array(column);
            }
            check_range_lengths(&columns)?;
            return range::gen_series_udf().invoke_with_args(args);
        }
        if list_field(&args.args[0].data_type()).is_some() {
            let udf = match self.name.as_str() {
                "size" => length::array_length_udf(),
                "reverse" => reverse::array_reverse_udf(),
                "last" => {
                    if let DataType::FixedSizeList(field, _) = args.args[0].data_type() {
                        args.args[0] = ColumnarValue::Array(cast(
                            &args.args[0].to_array(args.number_rows)?,
                            &DataType::List(field),
                        )?);
                    }
                    args.args
                        .push(ColumnarValue::Scalar(ScalarValue::Int64(Some(-1))));
                    extract::array_element_udf()
                }
                "tail" => {
                    args.args[0] = ColumnarValue::Array(cast(
                        &args.args[0].to_array(args.number_rows)?,
                        &output_type,
                    )?);
                    args.args.extend(
                        [2, -1].map(|n| ColumnarValue::Scalar(ScalarValue::Int64(Some(n)))),
                    );
                    extract::array_slice_udf()
                }
                other => return exec_err!("unknown list function {other}"),
            };
            let rows = args.number_rows;
            args.arg_fields = args
                .args
                .iter()
                .map(|arg| Arc::new(Field::new("arg", arg.data_type(), true)))
                .collect();
            args.return_field = Arc::new(Field::new(
                udf.name(),
                udf.return_type(
                    &args
                        .args
                        .iter()
                        .map(ColumnarValue::data_type)
                        .collect::<Vec<_>>(),
                )?,
                true,
            ));
            let result = udf.invoke_with_args(args)?;
            return if self.name == "size" {
                Ok(ColumnarValue::Array(cast(
                    &result.to_array(rows)?,
                    &DataType::Int64,
                )?))
            } else {
                Ok(result)
            };
        }
        if self.name == "__string_regex" {
            let text = cast(&args.args[0].to_array(args.number_rows)?, &DataType::Utf8)?;
            let anchored: ColumnarValue = match &args.args[1] {
                ColumnarValue::Scalar(p) => {
                    let s = p.cast_to(&DataType::Utf8)?;
                    match s {
                        ScalarValue::Utf8(Some(pat)) => {
                            ColumnarValue::Scalar(ScalarValue::Utf8(Some(anchor_regex(&pat))))
                        }
                        _ => ColumnarValue::Scalar(ScalarValue::Utf8(None)),
                    }
                }
                ColumnarValue::Array(p) => {
                    let arr = cast(p, &DataType::Utf8)?;
                    let anchored: StringArray = arr
                        .as_string::<i32>()
                        .iter()
                        .map(|opt| opt.map(anchor_regex))
                        .collect();
                    ColumnarValue::Array(Arc::new(anchored))
                }
            };
            args.args = vec![ColumnarValue::Array(text), anchored];
            args.arg_fields = vec![
                Arc::new(Field::new("str", DataType::Utf8, true)),
                Arc::new(Field::new("pattern", DataType::Utf8, true)),
            ];
            return datafusion::functions::regex::regexp_like().invoke_with_args(args);
        }
        if matches!(
            self.name.as_str(),
            "__string_contains" | "__string_starts_with" | "__string_ends_with"
        ) {
            // Arrow's kernels build one substring searcher per batch, and a literal
            // pattern stays a scalar instead of being repeated for every row.
            let text = cast(&args.args[0].to_array(args.number_rows)?, &DataType::Utf8)?;
            let pattern: Box<dyn Datum> = match &args.args[1] {
                ColumnarValue::Scalar(p) => Box::new(p.cast_to(&DataType::Utf8)?.to_scalar()?),
                ColumnarValue::Array(p) => Box::new(cast(p, &DataType::Utf8)?),
            };
            let result = match self.name.as_str() {
                "__string_contains" => comparison::contains(&text, pattern.as_ref()),
                "__string_starts_with" => comparison::starts_with(&text, pattern.as_ref()),
                _ => comparison::ends_with(&text, pattern.as_ref()),
            }?;
            return Ok(ColumnarValue::Array(Arc::new(result)));
        }
        let arrays = args
            .args
            .iter()
            .enumerate()
            .map(|(i, arg)| {
                let t = if i > 0 && matches!(self.name.as_str(), "left" | "right" | "substring") {
                    DataType::Int64
                } else {
                    DataType::Utf8
                };
                cast(&arg.to_array(args.number_rows)?, &t)
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let strings = arrays[0].as_string::<i32>();
        if self.name == "size" {
            return Ok(ColumnarValue::Array(Arc::new(
                strings
                    .iter()
                    .map(|s| s.map(|s| s.chars().count() as i64))
                    .collect::<Int64Array>(),
            )));
        }
        if self.name == "split" {
            let delimiters = arrays[1].as_string::<i32>();
            let mut result = ListBuilder::new(StringBuilder::new());
            for (s, delimiter) in strings.iter().zip(delimiters.iter()) {
                match (s, delimiter) {
                    (Some(s), Some(delimiter)) => {
                        if s.is_empty() {
                            result.values().append_value("");
                        } else if delimiter.is_empty() {
                            for c in s.chars() {
                                result.values().append_value(c.to_string());
                            }
                        } else {
                            for part in s.split(delimiter) {
                                result.values().append_value(part);
                            }
                        }
                        result.append(true);
                    }
                    _ => result.append(false),
                }
            }
            return Ok(ColumnarValue::Array(Arc::new(result.finish())));
        }
        let result = strings
            .iter()
            .enumerate()
            .map(|(row, s)| {
                let Some(s) = s else { return Ok(None) };
                let value = match self.name.as_str() {
                    "trim" => s.trim().to_string(),
                    "ltrim" => s.trim_start().to_string(),
                    "rtrim" => s.trim_end().to_string(),
                    "reverse" => s.chars().rev().collect(),
                    "replace" => {
                        if arrays[1].is_null(row) || arrays[2].is_null(row) {
                            return Ok(None);
                        }
                        s.replace(
                            arrays[1].as_string::<i32>().value(row),
                            arrays[2].as_string::<i32>().value(row),
                        )
                    }
                    "left" | "right" | "substring" => {
                        let index = |i: usize| -> Result<usize> {
                            if arrays[i].is_null(row) {
                                return exec_err!(
                                    "{} requires a non-null integer for argument {}",
                                    self.name,
                                    i + 1
                                );
                            }
                            let n = arrays[i]
                                .as_primitive::<arrow::datatypes::Int64Type>()
                                .value(row);
                            if n < 0 {
                                return exec_err!(
                                    "{} requires a non-negative integer for argument {}",
                                    self.name,
                                    i + 1
                                );
                            }
                            Ok(n as usize)
                        };
                        let n = index(1)?;
                        let (start, count) = match self.name.as_str() {
                            "left" => (0, n),
                            "right" => (s.chars().count().saturating_sub(n), n),
                            _ => (
                                n,
                                if arrays.len() == 3 {
                                    index(2)?
                                } else {
                                    usize::MAX
                                },
                            ),
                        };
                        s.chars().skip(start).take(count).collect()
                    }
                    other => return exec_err!("unknown string function {other}"),
                };
                Ok(Some(value))
            })
            .collect::<Result<StringArray>>()?;
        Ok(ColumnarValue::Array(Arc::new(result)))
    }
}

/// The most values one `range()` call may produce (80 MB of integers): a slip such as
/// `range(1, 10000000000)` fails at once instead of exhausting the process's memory.
const MAX_RANGE_LENGTH: i128 = 10_000_000;

/// `columns` are range's start, stop and step as Int64 (the planner adds the step of 1).
fn check_range_lengths(columns: &[arrow::array::ArrayRef]) -> Result<()> {
    use arrow::datatypes::Int64Type;
    let [start, stop, step] = columns else {
        return Ok(()); // DataFusion's own arity error follows.
    };
    let [start, stop, step] = [start, stop, step].map(|c| c.as_primitive::<Int64Type>());
    for row in 0..start.len() {
        if start.is_null(row) || stop.is_null(row) || step.is_null(row) {
            continue;
        }
        let (from, to, by) = (
            i128::from(start.value(row)),
            i128::from(stop.value(row)),
            i128::from(step.value(row)),
        );
        let length = match by {
            0 => 0, // DataFusion rejects a zero step.
            by if by > 0 && to >= from => (to - from) / by + 1,
            by if by < 0 && from >= to => (from - to) / -by + 1,
            _ => 0,
        };
        if length > MAX_RANGE_LENGTH {
            return exec_err!(
                "range({from}, {to}, {by}) would produce {length} values, more than the limit of \
                 {MAX_RANGE_LENGTH}"
            );
        }
    }
    Ok(())
}

pub(super) fn call(name: &str, args: Vec<Expr>) -> Expr {
    ScalarUDF::new_from_impl(CypherScalar {
        name: name.to_lowercase(),
        signature: Signature::any(args.len(), Volatility::Immutable),
    })
    .call(args)
}

/// SQL equivalents for the list operations supported before Cypher-specific wrappers.
pub(crate) fn sql_expr(
    function: &datafusion::logical_expr::expr::ScalarFunction,
    schema: &datafusion::common::DFSchema,
) -> Result<Option<Expr>> {
    use datafusion::logical_expr::{expr_fn::cast, ExprSchemable};

    if !function.func.inner().is::<CypherScalar>() {
        return Ok(None);
    }
    let args = &function.args;
    Ok(match function.name() {
        "__string_contains" | "__string_starts_with" | "__string_ends_with" => {
            if args.iter().any(|a| {
                a.get_type(schema)
                    .is_ok_and(|t| !is_string(&t) && !t.is_null())
            }) {
                Some(datafusion::logical_expr::lit(ScalarValue::Boolean(None)))
            } else {
                let function = match function.name() {
                    "__string_contains" => datafusion::functions::string::contains(),
                    "__string_starts_with" => datafusion::functions::string::starts_with(),
                    _ => datafusion::functions::string::ends_with(),
                };
                Some(function.call(args.clone()))
            }
        }
        "size" if list_field(&args[0].get_type(schema)?).is_some() => Some(cast(
            length::array_length_udf().call(args.clone()),
            DataType::Int64,
        )),
        "range" => Some(
            range::gen_series_udf().call(
                args.iter()
                    .cloned()
                    .map(|arg| cast(arg, DataType::Int64))
                    .collect(),
            ),
        ),
        _ => None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{config::GraphConfig, query::CypherQuery};
    use arrow::array::{ArrayRef, RecordBatch};
    use std::collections::HashMap;

    #[tokio::test]
    async fn range_rejects_unsigned_overflow() {
        let batch = RecordBatch::try_from_iter(vec![
            ("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
            (
                "large",
                Arc::new(arrow::array::UInt64Array::from(vec![1_u64 << 63])) as ArrayRef,
            ),
        ])
        .unwrap();
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .build()
            .unwrap();
        for expression in [
            "range(p.large, 1)",
            "range(1, p.large)",
            "range(1, 2, p.large)",
        ] {
            let error = CypherQuery::new(&format!("MATCH (p:Person) RETURN {expression} AS value"))
                .unwrap()
                .with_config(config.clone())
                .execute(HashMap::from([("Person".to_string(), batch.clone())]), None)
                .await
                .unwrap_err();
            assert!(error.to_string().contains("cast"), "{expression}: {error}");
        }
    }

    async fn run(expression: &str) -> crate::error::Result<RecordBatch> {
        let batch =
            RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef)])
                .unwrap();
        CypherQuery::new(&format!("RETURN {expression} AS value"))?
            .with_config(
                GraphConfig::builder()
                    .node_table("Person", "id")
                    .build()
                    .unwrap(),
            )
            .execute(HashMap::from([("Person".to_string(), batch)]), None)
            .await
    }

    #[tokio::test]
    async fn cypher_entity_map_keys() {
        for (expression, expected) in [
            ("keys({x: null, y: 1})", vec!["x", "y"]),
            ("keys({})", vec![]),
        ] {
            let out = run(expression).await.unwrap();
            let keys = out.column(0).as_list::<i32>().value(0);
            assert_eq!(
                keys.as_string::<i32>()
                    .iter()
                    .map(Option::unwrap)
                    .collect::<Vec<_>>(),
                expected
            );
        }
        for expression in ["keys(null)", "labels(null)", "type(null)"] {
            assert_eq!(
                run(expression)
                    .await
                    .unwrap()
                    .column(0)
                    .logical_null_count(),
                1
            );
        }
        for expression in ["keys(1)", "labels(1)", "type(1)", "type({label: 'r'})"] {
            assert!(run(expression).await.is_err());
        }
    }

    #[tokio::test]
    async fn relationship_labels_follow_the_edge_across_type_alternatives() {
        let config = GraphConfig::builder()
            .node_table("Person", "id")
            .rel_table("Knows", "Person", "Person", "src", "dst")
            .rel_table("Likes", "Person", "Person", "src", "dst")
            .build()
            .unwrap();
        let ids = |values| Arc::new(Int64Array::from(values)) as ArrayRef;
        let nodes = RecordBatch::try_from_iter([("id", ids(vec![1_i64, 2]))]).unwrap();
        let edge =
            RecordBatch::try_from_iter([("src", ids(vec![1])), ("dst", ids(vec![2]))]).unwrap();
        let result = CypherQuery::new(
            "MATCH (:Person)-[r:knows|likes]->(:Person) WITH r AS e \
             RETURN labels(e) AS labels, type(e) AS kind ORDER BY kind",
        )
        .unwrap()
        .with_config(config)
        .execute(
            HashMap::from([
                ("Person".into(), nodes),
                ("Knows".into(), edge.clone()),
                ("Likes".into(), edge),
            ]),
            None,
        )
        .await
        .unwrap();
        assert_eq!(result.num_rows(), 2);
        for (row, expected) in ["Knows", "Likes"].into_iter().enumerate() {
            let labels = result.column(0).as_list::<i32>().value(row);
            assert_eq!(
                labels.as_string::<i32>().iter().collect::<Vec<_>>(),
                [Some(expected)]
            );
            assert_eq!(result.column(1).as_string::<i32>().value(row), expected);
        }
    }

    #[tokio::test]
    async fn cypher_scalar_unicode_and_slicing() {
        for (expression, expected) in [
            ("left('a猫😀z', 3)", "a猫😀"),
            ("right('a猫😀z', 2)", "😀z"),
            ("substring('a猫😀z', 1, 2)", "猫😀"),
            ("substring('a猫😀z', 2)", "😀z"),
            ("substring('x', 99, 2)", ""),
            ("right('x', 0)", ""),
            ("left('x', 99)", "x"),
            ("reverse('a猫😀z')", "z😀猫a"),
            ("trim('  猫  ')", "猫"),
            ("lTrim('  猫  ')", "猫  "),
            ("rTrim('  猫  ')", "  猫"),
            ("replace('a猫a', 'a', '😀')", "😀猫😀"),
        ] {
            let out = run(expression).await.unwrap();
            assert_eq!(
                out.column(0).as_string::<i32>().value(0),
                expected,
                "{expression}"
            );
        }
        let out = run("size('a猫😀z')").await.unwrap();
        assert_eq!(
            out.column(0)
                .as_primitive::<arrow::datatypes::Int64Type>()
                .value(0),
            4
        );
    }

    #[tokio::test]
    async fn cypher_scalar_list_operations() {
        for (expression, expected) in [
            ("reverse([1, 2, 3])", vec![3, 2, 1]),
            ("tail([1, 2, 3])", vec![2, 3]),
            ("tail([1])", vec![]),
            ("range(5, 1, -2)", vec![5, 3, 1]),
            ("range(1, 5, -2)", vec![]),
            ("range(0, 4, 2)", vec![0, 2, 4]),
        ] {
            let out = run(expression).await.unwrap();
            let values = out.column(0).as_list::<i32>().value(0);
            let values: Vec<_> = values
                .as_primitive::<arrow::datatypes::Int64Type>()
                .values()
                .to_vec();
            assert_eq!(values, expected, "{expression}");
        }
        for (expression, expected) in [("last([1, 2, 3])", 3), ("size([[1, 2], [3]])", 2)] {
            let out = run(expression).await.unwrap();
            assert_eq!(
                out.column(0)
                    .as_primitive::<arrow::datatypes::Int64Type>()
                    .value(0),
                expected
            );
        }
        for (expression, expected) in [
            ("split('a,,b,', ',')", vec!["a", "", "b", ""]),
            ("split('猫😀', '')", vec!["猫", "😀"]),
            ("split('', ',')", vec![""]),
        ] {
            let out = run(expression).await.unwrap();
            let values = out.column(0).as_list::<i32>().value(0);
            assert_eq!(
                values
                    .as_string::<i32>()
                    .iter()
                    .map(Option::unwrap)
                    .collect::<Vec<_>>(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn cypher_scalar_nulls_and_invalid_arguments() {
        for expression in [
            "abs(null)",
            "round(null)",
            "size(null)",
            "reverse(null)",
            "last(null)",
            "tail(null)",
            "last([])",
            "left(null, null)",
            "substring(null, -1)",
            "replace('x', null, '')",
            "split('x', null)",
            "range(null, 3)",
        ] {
            let out = run(expression).await.unwrap();
            assert_eq!(out.column(0).logical_null_count(), 1, "{expression}");
        }
        for expression in [
            "left('x', -1)",
            "right('x', null)",
            "substring('x', -1)",
            "substring('x', 0, null)",
            "range(1, 3, 0)",
            "range(1.5, 3)",
            "abs('1')",
            "size(1)",
            "reverse(1)",
            "tail('abc')",
            "last(2)",
            "left('x', 1.5)",
            "split('x', 1)",
            "round(1, 2)",
            "substring('x')",
            "range(1)",
        ] {
            assert!(run(expression).await.is_err(), "{expression} should fail");
        }
        for expression in [
            "range(1, 10000001)",
            "range(10000000000, 0, -1)",
            "range(-9223372036854775808, 9223372036854775807)",
        ] {
            let error = run(expression).await.unwrap_err().to_string();
            assert!(
                error.contains("more than the limit"),
                "{expression}: {error}"
            );
        }
    }
}
