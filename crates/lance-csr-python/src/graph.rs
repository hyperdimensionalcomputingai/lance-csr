// Copyright 2024 Lance Developers.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Graph query functionality for Lance datasets

use std::collections::HashMap;
use std::sync::Arc;

use arrow::ffi_stream::ArrowArrayStreamReader;
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::{Schema, SchemaRef};
use futures::StreamExt;
use lance_csr::{
    ast::{DistanceMetric as RustDistanceMetric, GraphPattern, ReadingClause},
    engine::{
        CypherEngine as RustCypherEngine, EngineOptions, EngineSource, PersistCsr,
        MAX_TARGET_PARTITIONS,
    },
    CypherQuery as RustCypherQuery, ExecutionStrategy as RustExecutionStrategy,
    GraphConfig as RustGraphConfig, GraphError as RustGraphError, SqlDialect as RustSqlDialect,
    SqlEngine as RustSqlEngine, SqlQuery as RustSqlQuery, VectorSearch as RustVectorSearch,
};
use pyo3::{
    exceptions::{PyNotImplementedError, PyRuntimeError, PyTypeError, PyValueError},
    prelude::*,
    types::{PyBool, PyDict, PyFloat, PyInt, PyList},
    IntoPyObject,
};
use serde_json::Value as JsonValue;

use crate::executor::{
    wait_cancelled, CancelHandle, QueryDeadline, FORKED_MESSAGE, QUERY_CANCELLED_MESSAGE,
    QUERY_TIMEOUT_MESSAGE,
};
use crate::namespace::{PyDirNamespace, PyLanceNamespace};
use crate::RT;

#[pyclass(name = "ExecutionStrategy", module = "lance_csr.graph", from_py_object)]
#[derive(Clone, Copy)]
pub enum ExecutionStrategy {
    /// Use DataFusion query planner (default, full feature support)
    DataFusion,
    /// Use Lance native executor (not yet implemented)
    LanceNative,
}

impl From<ExecutionStrategy> for RustExecutionStrategy {
    fn from(strategy: ExecutionStrategy) -> Self {
        match strategy {
            ExecutionStrategy::DataFusion => Self::DataFusion,
            ExecutionStrategy::LanceNative => Self::LanceNative,
        }
    }
}

#[pyclass(name = "SqlDialect", module = "lance_csr.graph", from_py_object)]
#[derive(Clone, Copy)]
pub enum SqlDialect {
    /// Generic SQL (DataFusion default dialect)
    Default,
    /// Spark SQL dialect
    Spark,
    /// PostgreSQL dialect
    PostgreSql,
    /// MySQL dialect
    MySql,
    /// SQLite dialect
    Sqlite,
}

impl From<SqlDialect> for RustSqlDialect {
    fn from(dialect: SqlDialect) -> Self {
        match dialect {
            SqlDialect::Default => Self::Default,
            SqlDialect::Spark => Self::Spark,
            SqlDialect::PostgreSql => Self::PostgreSql,
            SqlDialect::MySql => Self::MySql,
            SqlDialect::Sqlite => Self::Sqlite,
        }
    }
}

#[pyclass(name = "DistanceMetric", module = "lance_csr.graph", from_py_object)]
#[derive(Clone, Copy)]
pub enum DistanceMetric {
    /// L2 (Euclidean) distance - smaller is more similar
    L2,
    /// Cosine distance - smaller is more similar (1 - cosine_similarity)
    Cosine,
    /// Dot product distance - for normalized vectors, larger is more similar
    Dot,
}

impl From<DistanceMetric> for RustDistanceMetric {
    fn from(metric: DistanceMetric) -> Self {
        match metric {
            DistanceMetric::L2 => Self::L2,
            DistanceMetric::Cosine => Self::Cosine,
            DistanceMetric::Dot => Self::Dot,
        }
    }
}

#[pyclass(name = "VectorSearch", module = "lance_csr.graph", from_py_object)]
#[derive(Clone)]
pub struct VectorSearch {
    inner: RustVectorSearch,
    /// Flag to enable vector-first Lance ANN execution path.
    /// This is stored separately because RustVectorSearch doesn't have this concept.
    use_lance_index: bool,
}

#[pymethods]
impl VectorSearch {
    #[new]
    fn new(column: &str) -> Self {
        Self {
            inner: RustVectorSearch::new(column),
            use_lance_index: false,
        }
    }

    fn query_vector(&self, vector: Vec<f32>) -> Self {
        Self {
            inner: self.inner.clone().query_vector(vector),
            use_lance_index: self.use_lance_index,
        }
    }

    fn metric(&self, metric: DistanceMetric) -> Self {
        Self {
            inner: self.inner.clone().metric(metric.into()),
            use_lance_index: self.use_lance_index,
        }
    }

    fn top_k(&self, k: usize) -> Self {
        Self {
            inner: self.inner.clone().top_k(k),
            use_lance_index: self.use_lance_index,
        }
    }

    fn include_distance(&self, include: bool) -> Self {
        Self {
            inner: self.inner.clone().include_distance(include),
            use_lance_index: self.use_lance_index,
        }
    }

    fn distance_column_name(&self, name: &str) -> Self {
        Self {
            inner: self.inner.clone().distance_column_name(name),
            use_lance_index: self.use_lance_index,
        }
    }

    fn use_lance_index(&self, enabled: bool) -> Self {
        Self {
            inner: self.inner.clone(),
            use_lance_index: enabled,
        }
    }

    fn search(&self, py: Python, table: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        let batch = python_any_to_record_batch(table)?;
        let batch = normalize_record_batch(batch)?;

        let inner = self.inner.clone();
        let result = RT
            .block_on(Some(py), inner.search(&batch))?
            .map_err(graph_error_to_pyerr)?;

        record_batch_to_python_table(py, &result)
    }

    fn __repr__(&self) -> String {
        "VectorSearch(...)".to_string()
    }
}

/// Convert GraphError to PyErr
pub(crate) fn graph_error_to_pyerr(err: RustGraphError) -> PyErr {
    match &err {
        RustGraphError::ParseError { .. }
        | RustGraphError::ConfigError { .. }
        | RustGraphError::PlanError { .. }
        | RustGraphError::InvalidPattern { .. } => PyValueError::new_err(err.to_string()),
        RustGraphError::UnsupportedFeature { .. } | RustGraphError::UnsupportedClause { .. } => {
            PyNotImplementedError::new_err(err.to_string())
        }
        _ => PyRuntimeError::new_err(err.to_string()),
    }
}

#[pyclass(name = "GraphConfig", module = "lance_csr.graph", from_py_object)]
#[derive(Clone)]
pub struct GraphConfig {
    inner: RustGraphConfig,
}

#[pymethods]
impl GraphConfig {
    #[staticmethod]
    fn builder() -> GraphConfigBuilder {
        GraphConfigBuilder::new()
    }

    fn node_labels(&self) -> Vec<String> {
        // Extract from the config's node mappings
        self.inner
            .iter_node_mappings()
            .map(|(name, _)| name.clone())
            .collect()
    }

    fn relationship_types(&self) -> Vec<String> {
        self.inner.iter_relationship_types().cloned().collect()
    }

    fn __repr__(&self) -> String {
        format!(
            "GraphConfig(nodes={:?}, relationships={:?})",
            self.node_labels(),
            self.relationship_types()
        )
    }
}

#[pyclass(
    name = "GraphConfigBuilder",
    module = "lance_csr.graph",
    from_py_object
)]
#[derive(Clone)]
pub struct GraphConfigBuilder {
    inner: lance_csr::config::GraphConfigBuilder,
}

#[pymethods]
impl GraphConfigBuilder {
    #[new]
    fn new() -> Self {
        Self {
            inner: RustGraphConfig::builder(),
        }
    }

    fn node_table(&self, label: &str, primary_key: &str) -> Self {
        Self {
            inner: self.inner.clone().node_table(label, primary_key),
        }
    }

    #[pyo3(signature = (rel_type, from_table, to_table, src, dst, *, table=None))]
    fn rel_table(
        &self,
        rel_type: &str,
        from_table: &str,
        to_table: &str,
        src: &str,
        dst: &str,
        table: Option<String>,
    ) -> Self {
        Self {
            inner: self
                .inner
                .clone()
                .rel_table_with_table(rel_type, from_table, to_table, src, dst, table),
        }
    }

    fn build(&self) -> PyResult<GraphConfig> {
        let config = self.inner.clone().build().map_err(graph_error_to_pyerr)?;
        Ok(GraphConfig { inner: config })
    }
}

#[pyclass(name = "CypherQuery", module = "lance_csr.graph", from_py_object)]
#[derive(Clone)]
pub struct CypherQuery {
    inner: RustCypherQuery,
}

#[pymethods]
impl CypherQuery {
    #[new]
    fn new(query_text: &str) -> PyResult<Self> {
        let query = RustCypherQuery::new(query_text).map_err(graph_error_to_pyerr)?;
        Ok(Self { inner: query })
    }

    fn with_config(&self, config: &GraphConfig) -> Self {
        Self {
            inner: self.inner.clone().with_config(config.inner.clone()),
        }
    }

    fn with_parameter(&self, key: &str, value: &Bound<'_, PyAny>) -> PyResult<Self> {
        // Convert Python value to JSON
        let json_value = python_to_json(value)?;
        Ok(Self {
            inner: self.inner.clone().with_parameter(key, json_value),
        })
    }

    fn query_text(&self) -> &str {
        self.inner.query_text()
    }

    fn parameters(&self, py: Python) -> PyResult<Py<PyDict>> {
        let dict = PyDict::new(py);
        for (key, value) in self.inner.parameters() {
            let py_value = json_to_python(py, value)?;
            dict.set_item(key, py_value)?;
        }
        Ok(dict.unbind())
    }

    #[pyo3(signature = (datasets, dialect=None))]
    fn to_sql(
        &self,
        py: Python,
        datasets: &Bound<'_, PyDict>,
        dialect: Option<SqlDialect>,
    ) -> PyResult<String> {
        let sql_dialect = dialect.map(|d| d.into());

        // Convert datasets to Arrow batch lists without concatenating chunks
        let arrow_datasets = python_datasets_to_batch_lists(datasets)?;

        // Clone for async move
        let inner_query = self.inner.clone();

        // Execute via runtime
        let sql = RT
            .block_on(
                Some(py),
                inner_query.to_sql_batches(arrow_datasets, sql_dialect),
            )?
            .map_err(graph_error_to_pyerr)?;

        Ok(sql)
    }

    #[pyo3(signature = (datasets, strategy=None, *, timeout=None))]
    fn execute(
        &self,
        py: Python,
        datasets: &Bound<'_, PyDict>,
        strategy: Option<ExecutionStrategy>,
        timeout: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let deadline = QueryDeadline::new(timeout)?;
        deadline.check()?;
        // Convert datasets to Arrow batch lists while holding the GIL (zero-copy)
        let arrow_datasets = python_datasets_to_batch_lists(datasets)?;

        // Convert Python strategy to Rust strategy
        let rust_strategy = strategy.map(|s| s.into());

        // Clone the inner query for use in the async block
        let inner_query = self.inner.clone();

        // Use RT.block_on with Some(py) like the scanner to_pyarrow method
        let result_batch = RT
            .block_on_until(
                Some(py),
                deadline,
                inner_query.execute_batches(arrow_datasets, rust_strategy),
            )?
            .map_err(graph_error_to_pyerr)?;

        record_batch_to_python_table(py, &result_batch)
    }

    #[pyo3(signature = (namespace, strategy=None))]
    fn execute_with_namespace(
        &self,
        py: Python,
        namespace: &Bound<'_, PyDirNamespace>,
        strategy: Option<ExecutionStrategy>,
    ) -> PyResult<Py<PyAny>> {
        let rust_strategy = strategy.map(|s| s.into());
        let inner_query = self.inner.clone();
        let namespace_arc = namespace.borrow().inner.clone();

        let result_batch = RT
            .block_on(
                Some(py),
                inner_query.execute_with_namespace_arc(namespace_arc, rust_strategy),
            )?
            .map_err(graph_error_to_pyerr)?;

        record_batch_to_python_table(py, &result_batch)
    }

    fn explain(&self, py: Python, datasets: &Bound<'_, PyDict>) -> PyResult<String> {
        // Convert datasets to Arrow batch lists without concatenating chunks
        let arrow_datasets = python_datasets_to_batch_lists(datasets)?;

        // Clone for async move
        let inner_query = self.inner.clone();

        // Execute via runtime
        let plan = RT
            .block_on(Some(py), inner_query.explain_batches(arrow_datasets))?
            .map_err(graph_error_to_pyerr)?;

        Ok(plan)
    }

    fn variables(&self) -> Vec<String> {
        self.inner.variables()
    }

    fn node_labels(&self) -> Vec<String> {
        self.inner.ast().get_node_labels()
    }

    fn relationship_types(&self) -> Vec<String> {
        self.inner.ast().get_relationship_types()
    }

    fn execute_with_vector_rerank(
        &self,
        py: Python,
        datasets: &Bound<'_, PyDict>,
        vector_search: &VectorSearch,
    ) -> PyResult<Py<PyAny>> {
        if vector_search.use_lance_index {
            if let Some(result) =
                try_execute_with_lance_index(py, &self.inner, datasets, vector_search)?
            {
                return record_batch_to_python_table(py, &result);
            }
        }

        // Convert datasets to Arrow batch lists without concatenating chunks
        let arrow_datasets = python_datasets_to_batch_lists(datasets)?;

        // Clone for async move
        let inner_query = self.inner.clone();
        let vs = vector_search.inner.clone();

        // Execute via runtime
        let result = RT
            .block_on(
                Some(py),
                inner_query.execute_batches_with_vector_rerank(arrow_datasets, vs),
            )?
            .map_err(graph_error_to_pyerr)?;

        record_batch_to_python_table(py, &result)
    }

    fn __repr__(&self) -> String {
        format!("CypherQuery(\"{}\")", self.inner.query_text())
    }
}

// Helper functions to convert between Python and JSON values
fn python_to_json(value: &Bound<'_, PyAny>) -> PyResult<JsonValue> {
    python_to_json_value(value, 0)
}

/// Match serde_json's nesting bound and reject cycles before exhausting the Rust stack.
fn python_to_json_value(value: &Bound<'_, PyAny>, depth: usize) -> PyResult<JsonValue> {
    if depth >= 128 {
        return Err(PyValueError::new_err(
            "Parameter nesting exceeds 128 levels (possibly a cyclic container)",
        ));
    }
    if value.is_none() {
        Ok(JsonValue::Null)
    } else if let Ok(b) = value.extract::<bool>() {
        Ok(JsonValue::Bool(b))
    } else if value.is_instance_of::<PyInt>() {
        let i = value.extract::<i64>().map_err(|_| {
            PyValueError::new_err("Integer parameters must fit signed 64-bit values")
        })?;
        Ok(JsonValue::Number(i.into()))
    } else if let Ok(i) = value.extract::<i64>() {
        Ok(JsonValue::Number(i.into()))
    } else if value.is_instance_of::<PyFloat>() || is_inexact_real(value)? {
        let f = value.extract::<f64>()?;
        Ok(JsonValue::Number(
            serde_json::Number::from_f64(f)
                .ok_or_else(|| PyValueError::new_err("Invalid float value"))?,
        ))
    } else if let Ok(s) = value.extract::<String>() {
        Ok(JsonValue::String(s))
    } else if let Ok(values) = value.cast::<PyList>() {
        let values = values
            .iter()
            .map(|v| python_to_json_value(&v, depth + 1))
            .collect::<PyResult<Vec<_>>>()?;
        Ok(JsonValue::Array(values))
    } else if let Ok(values) = value.cast::<PyDict>() {
        let mut map = serde_json::Map::new();
        for (key, value) in values.iter() {
            let key = key
                .extract::<String>()
                .map_err(|_| PyValueError::new_err("Map parameter keys must be strings"))?;
            map.insert(key, python_to_json_value(&value, depth + 1)?);
        }
        Ok(JsonValue::Object(map))
    } else if value.hasattr("isoformat")? {
        // datetime and date: ISO 8601 text, which DataFusion casts when comparing with
        // timestamp and date columns.
        Ok(JsonValue::String(
            value.call_method0("isoformat")?.extract::<String>()?,
        ))
    } else {
        Err(PyValueError::new_err(format!(
            "Unsupported parameter type: {}",
            value.get_type().name()?
        )))
    }
}

/// A float other than Python's own, such as `numpy.float32`. `Decimal` isn't a
/// `numbers.Real` and `Fraction` is exact (`Rational`): converting either to a float could
/// silently change the value, so they are refused.
fn is_inexact_real(value: &Bound<'_, PyAny>) -> PyResult<bool> {
    let numbers = value.py().import("numbers")?;
    Ok(value.is_instance(&numbers.getattr("Real")?)?
        && !value.is_instance(&numbers.getattr("Rational")?)?)
}

fn json_to_python(py: Python, value: &JsonValue) -> PyResult<Py<PyAny>> {
    match value {
        JsonValue::Null => Ok(py.None()),
        JsonValue::Bool(b) => {
            use pyo3::types::PyBool;
            Ok(PyBool::new(py, *b).to_owned().into())
        }
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(i.into_pyobject(py)?.unbind().into())
            } else if let Some(f) = n.as_f64() {
                Ok(f.into_pyobject(py)?.unbind().into())
            } else {
                Ok(n.to_string().into_pyobject(py)?.unbind().into())
            }
        }
        JsonValue::String(s) => Ok(s.as_str().into_pyobject(py)?.unbind().into()),
        JsonValue::Array(values) => {
            let values = values
                .iter()
                .map(|v| json_to_python(py, v))
                .collect::<PyResult<Vec<_>>>()?;
            Ok(PyList::new(py, values)?.into_any().unbind())
        }
        JsonValue::Object(values) => {
            let map = PyDict::new(py);
            for (key, value) in values {
                map.set_item(key, json_to_python(py, value)?)?;
            }
            Ok(map.into_any().unbind())
        }
    }
}

// Helper functions for Arrow conversion

/// Convert a single Python dataset value to Arrow batches without concatenating chunks.
fn python_dataset_to_batches(value: &Bound<'_, PyAny>) -> PyResult<(SchemaRef, Vec<RecordBatch>)> {
    let (schema, batches) = if value.hasattr("to_table")? {
        let table = value.call_method0("to_table")?;
        python_any_to_batches(&table)?
    } else {
        python_any_to_batches(value)?
    };
    let schema = normalize_schema(&schema);
    let batches = batches
        .into_iter()
        .map(|b| normalize_record_batch_with_schema(b, &schema))
        .collect::<PyResult<Vec<_>>>()?;
    Ok((schema, batches))
}

fn python_datasets_to_batch_lists(
    datasets: &Bound<'_, PyDict>,
) -> PyResult<HashMap<String, (SchemaRef, Vec<RecordBatch>)>> {
    python_datasets_to_batch_lists_impl(datasets, None)
}

fn python_datasets_to_batch_lists_with_override(
    datasets: &Bound<'_, PyDict>,
    override_label: &str,
    override_entry: (SchemaRef, Vec<RecordBatch>),
) -> PyResult<HashMap<String, (SchemaRef, Vec<RecordBatch>)>> {
    python_datasets_to_batch_lists_impl(datasets, Some((override_label, override_entry)))
}

fn python_datasets_to_batch_lists_impl(
    datasets: &Bound<'_, PyDict>,
    mut override_entry: Option<(&str, (SchemaRef, Vec<RecordBatch>))>,
) -> PyResult<HashMap<String, (SchemaRef, Vec<RecordBatch>)>> {
    let mut arrow_datasets = HashMap::new();
    for (key, value) in datasets.iter() {
        let table_name: String = key.extract()?;

        if let Some((override_label, _)) = &override_entry {
            if table_name == *override_label {
                if let Some((_, entry)) = override_entry.take() {
                    arrow_datasets.insert(table_name, entry);
                    continue;
                }
            }
        }

        let entry = python_dataset_to_batches(&value)?;
        arrow_datasets.insert(table_name, entry);
    }
    Ok(arrow_datasets)
}

fn try_execute_with_lance_index(
    py: Python,
    query: &RustCypherQuery,
    datasets: &Bound<'_, PyDict>,
    vector_search: &VectorSearch,
) -> PyResult<Option<RecordBatch>> {
    // Only use vector-first path for simple queries without filters.
    // Queries with WITH/WHERE clauses need the standard rerank path to ensure correct semantics.
    let ast = query.ast();
    if ast.with_clause.is_some()
        || ast.where_clause.is_some()
        || ast.post_with_where_clause.is_some()
    {
        return Ok(None);
    }

    let query_vector = match vector_search.inner.get_query_vector() {
        Some(vec) => vec.to_vec(),
        None => {
            return Err(PyValueError::new_err(
                "VectorSearch.query_vector is required when use_lance_index is enabled",
            ))
        }
    };

    let (alias, column) = split_vector_column(vector_search.inner.column());
    let label = resolve_vector_label(query, alias.as_deref())?;
    let Some(label) = label else {
        return Ok(None);
    };

    let Some(dataset_value) = datasets.get_item(&label)? else {
        return Ok(None);
    };

    if !is_lance_dataset(&dataset_value)? {
        return Ok(None);
    }

    let metric_str = match vector_search.inner.get_metric() {
        RustDistanceMetric::L2 => "l2",
        RustDistanceMetric::Cosine => "cosine",
        RustDistanceMetric::Dot => "dot",
    };

    // Build the `nearest` dict for Lance's to_table() ANN query.
    // Setting use_index=true tells Lance to use the ANN index if available,
    // otherwise it falls back to flat (brute-force) search.
    let nearest = PyDict::new(py);
    nearest.set_item("column", column)?;
    nearest.set_item("k", vector_search.inner.get_top_k())?;
    nearest.set_item("q", query_vector)?;
    nearest.set_item("metric", metric_str)?;
    nearest.set_item("use_index", true)?;

    let kwargs = PyDict::new(py);
    kwargs.set_item("nearest", nearest)?;

    let table = dataset_value.call_method("to_table", (), Some(&kwargs))?;
    let override_entry = python_dataset_to_batches(&table)?;

    let arrow_datasets =
        python_datasets_to_batch_lists_with_override(datasets, &label, override_entry)?;

    let inner_query = query.clone();
    let result = RT
        .block_on(Some(py), inner_query.execute_batches(arrow_datasets, None))?
        .map_err(graph_error_to_pyerr)?;

    Ok(Some(result))
}

fn split_vector_column(column: &str) -> (Option<String>, &str) {
    let mut parts = column.splitn(2, '.');
    let first = parts.next().unwrap_or(column);
    if let Some(rest) = parts.next() {
        (Some(first.to_string()), rest)
    } else {
        (None, column)
    }
}

fn resolve_vector_label(query: &RustCypherQuery, alias: Option<&str>) -> PyResult<Option<String>> {
    let alias_map = alias_map_from_query(query);
    if let Some(alias) = alias {
        return Ok(alias_map.get(alias).cloned());
    }
    if alias_map.len() == 1 {
        return Ok(alias_map.values().next().cloned());
    }
    Ok(None)
}

fn alias_map_from_query(query: &RustCypherQuery) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let ast = query.ast();
    for clause in ast
        .reading_clauses
        .iter()
        .chain(ast.post_with_reading_clauses.iter())
        .chain(
            ast.further_with_stages
                .iter()
                .flat_map(|stage| stage.reading_clauses.iter()),
        )
    {
        if let ReadingClause::Match(match_clause) = clause {
            for pattern in &match_clause.patterns {
                collect_aliases_from_pattern(pattern, &mut map);
            }
        }
    }
    map
}

fn collect_aliases_from_pattern(pattern: &GraphPattern, map: &mut HashMap<String, String>) {
    match pattern {
        GraphPattern::Node(node) => {
            if let (Some(var), Some(label)) = (node.variable.as_ref(), node.labels.first()) {
                map.entry(var.clone()).or_insert_with(|| label.clone());
            }
        }
        GraphPattern::Path(path) => {
            if let (Some(var), Some(label)) = (
                path.start_node.variable.as_ref(),
                path.start_node.labels.first(),
            ) {
                map.entry(var.clone()).or_insert_with(|| label.clone());
            }
            for segment in &path.segments {
                if let (Some(var), Some(label)) = (
                    segment.end_node.variable.as_ref(),
                    segment.end_node.labels.first(),
                ) {
                    map.entry(var.clone()).or_insert_with(|| label.clone());
                }
            }
        }
    }
}

fn normalize_schema(schema: &SchemaRef) -> SchemaRef {
    if schema.metadata().is_empty() {
        return schema.clone();
    }
    let fields = schema
        .fields()
        .iter()
        .map(|field| (**field).clone())
        .collect::<Vec<_>>();
    Arc::new(Schema::new(fields))
}

fn normalize_record_batch(batch: RecordBatch) -> PyResult<RecordBatch> {
    let schema = normalize_schema(&batch.schema());
    normalize_record_batch_with_schema(batch, &schema)
}

fn normalize_record_batch_with_schema(
    batch: RecordBatch,
    schema: &SchemaRef,
) -> PyResult<RecordBatch> {
    if batch.schema().metadata().is_empty() && batch.schema() == *schema {
        return Ok(batch);
    }
    // DataFusion expects stable, metadata-free schemas across optimization passes.
    // Rebuild the schema without the PyArrow-specific metadata to avoid mismatches.
    let columns = batch.columns().to_vec();
    RecordBatch::try_new(schema.clone(), columns).map_err(|e| {
        PyRuntimeError::new_err(format!("Failed to strip metadata from Arrow batch: {}", e))
    })
}

/// True for `lance.LanceDataset` and its subclasses.
fn is_lance_dataset(value: &Bound<'_, PyAny>) -> PyResult<bool> {
    // pylance is optional: without it the caller can't hold a LanceDataset to pass in.
    match value.py().import("lance") {
        Ok(lance) => value.is_instance(&lance.getattr("LanceDataset")?),
        Err(_) => Ok(false),
    }
}

fn python_any_to_record_batch(value: &Bound<'_, PyAny>) -> PyResult<RecordBatch> {
    let (schema, batches) = python_any_to_batches(value)?;
    if batches.is_empty() {
        return Ok(RecordBatch::new_empty(schema));
    }
    if batches.len() == 1 {
        return Ok(batches.into_iter().next().expect("checked len == 1"));
    }
    arrow::compute::concat_batches(&schema, &batches)
        .map_err(|e| PyRuntimeError::new_err(format!("Failed to concatenate batches: {}", e)))
}

fn python_any_to_batches(value: &Bound<'_, PyAny>) -> PyResult<(SchemaRef, Vec<RecordBatch>)> {
    use arrow::pyarrow::FromPyArrow;

    if let Ok(batch) = RecordBatch::from_pyarrow_bound(value) {
        let schema = batch.schema();
        return Ok((schema, vec![batch]));
    }

    let mut reader = ArrowArrayStreamReader::from_pyarrow_bound(value)?;
    let schema = reader.schema();
    let mut batches = Vec::new();
    while let Some(batch) = reader
        .next()
        .transpose()
        .map_err(|e| PyRuntimeError::new_err(format!("Failed to read Arrow batch: {}", e)))?
    {
        batches.push(batch);
    }

    Ok((schema, batches))
}

fn record_batch_to_python_table(
    py: Python,
    batch: &arrow_array::RecordBatch,
) -> PyResult<Py<PyAny>> {
    use arrow::pyarrow::ToPyArrow;
    use pyo3::types::PyList;

    // Convert RecordBatch -> PyArrow.RecordBatch
    let py_rb = batch.to_pyarrow(py)?;

    // Build pyarrow.Table from batches
    let pa = py.import("pyarrow")?;
    let table_cls = pa.getattr("Table")?;
    let batches = PyList::new(py, [py_rb])?;
    let table = table_cls.call_method1("from_batches", (batches,))?;
    Ok(table.unbind())
}

/// Convert one Python input value into an engine source without reading its rows.
fn python_value_to_source(
    py: Python,
    name: &str,
    value: &Bound<'_, PyAny>,
) -> PyResult<EngineSource> {
    if !is_lance_dataset(value)? {
        let (schema, batches) = python_dataset_to_batches(value)?;
        return Ok(EngineSource::from_batches(schema, batches));
    }
    // Runtime-only per-base ObjectStoreParams have no FFI transfer in pylance, so
    // reopening by URI would lose them; refuse rather than read with the wrong identity.
    if value
        .getattr("_base_store_params")
        .map(|v| !v.is_none())
        .unwrap_or(false)
    {
        return Err(PyValueError::new_err(format!(
            "Dataset '{}' was opened with _base_store_params; lance-csr cannot preserve \
             runtime-only base store parameters across the Python/Rust boundary",
            name
        )));
    }
    let version: u64 = value.getattr("version")?.extract()?;
    let ns_client = value
        .getattr("_namespace_client")
        .ok()
        .filter(|v| !v.is_none());
    let raw_table_id = value.getattr("_table_id").ok().filter(|v| !v.is_none());
    if let Some(ns_client) = ns_client {
        let table_id: Option<Vec<String>> = raw_table_id.and_then(|v| v.extract().ok());
        let Some(table_id) =
            table_id.filter(|id| !id.is_empty() && id.iter().all(|s| !s.is_empty()))
        else {
            return Err(PyValueError::new_err(format!(
                "Dataset '{}' was opened with _namespace_client without a valid _table_id; \
                 cannot preserve namespace identity",
                name
            )));
        };
        let namespace = Arc::new(PyLanceNamespace::new(&ns_client)?);
        // Open lazily through the caller's namespace client, pinned to the exact version,
        // with native managed-versioning and credential renewal support.
        return RT
            .block_on(
                Some(py),
                EngineSource::open_namespace_table(namespace, table_id, Some(version)),
            )?
            .map_err(graph_error_to_pyerr);
    }
    if raw_table_id.is_some() {
        return Err(PyValueError::new_err(format!(
            "Dataset '{}' has _table_id without _namespace_client; \
             cannot preserve namespace identity",
            name
        )));
    }
    let uri: String = value.getattr("uri")?.extract()?;
    let storage_options: HashMap<String, String> = value
        .getattr("initial_storage_options")?
        .extract::<Option<HashMap<String, String>>>()?
        .unwrap_or_default();
    // Open the exact version the caller passed so the engine never silently jumps to latest.
    RT.block_on(
        Some(py),
        EngineSource::open_lance(uri, Some(version), storage_options),
    )?
    .map_err(graph_error_to_pyerr)
}

/// Convert a Python ``params`` dict into JSON values for the engine.
fn python_params(params: Option<&Bound<'_, PyDict>>) -> PyResult<HashMap<String, JsonValue>> {
    let mut parameters = HashMap::new();
    for (key, value) in params.into_iter().flat_map(|p| p.iter()) {
        parameters.insert(key.extract::<String>()?, python_to_json(&value)?);
    }
    Ok(parameters)
}

/// Blocking adapter from a DataFusion stream to Arrow's `RecordBatchReader`.
///
/// PyArrow calls `next()` from its C stream interface with the GIL released, so
/// blocking on the runtime here does not stall other Python threads. Ctrl-C is not
/// checked between batches; dropping the reader cancels the remaining work.
struct BlockingBatchReader {
    schema: arrow_schema::SchemaRef,
    stream: datafusion::physical_plan::SendableRecordBatchStream,
}

impl Iterator for BlockingBatchReader {
    type Item = Result<RecordBatch, arrow_schema::ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if RT.forked() {
            return Some(Err(forked_error()));
        }
        RT.runtime
            .block_on(self.stream.next())
            .map(|r| r.map_err(|e| arrow_schema::ArrowError::ExternalError(Box::new(e))))
    }
}

impl RecordBatchReader for BlockingBatchReader {
    fn schema(&self) -> arrow_schema::SchemaRef {
        self.schema.clone()
    }
}

/// A thread-safe cancellation signal passed to `execute_batches(..., cancel=token)`.
#[pyclass(name = "CancellationToken", module = "lance_csr.graph", frozen)]
pub struct CancellationToken {
    inner: CancelHandle,
}

#[pymethods]
impl CancellationToken {
    #[new]
    fn new() -> Self {
        Self {
            inner: CancelHandle::new(),
        }
    }

    fn cancel(&self) {
        self.inner.cancel();
    }

    #[getter]
    fn is_cancelled(&self) -> bool {
        self.inner.is_cancelled()
    }

    fn __repr__(&self) -> String {
        format!(
            "CancellationToken(cancelled={})",
            if self.inner.is_cancelled() {
                "True"
            } else {
                "False"
            }
        )
    }
}

/// A controlled reader owns its stream independently of calls into Arrow's C interface.
struct TimedBatchState {
    stream: Option<datafusion::physical_plan::SendableRecordBatchStream>,
    expired: bool,
    cancelled: bool,
}

enum StreamStop {
    TimedOut,
    Cancelled,
    Item(Option<datafusion::common::Result<RecordBatch>>),
}

struct DeadlineBatchReader {
    schema: arrow_schema::SchemaRef,
    state: Arc<tokio::sync::Mutex<TimedBatchState>>,
    deadline: QueryDeadline,
    cancel: Option<CancelHandle>,
    watchdog: tokio::task::JoinHandle<()>,
    finished: bool,
}

fn forked_error() -> arrow_schema::ArrowError {
    arrow_schema::ArrowError::ExternalError(Box::new(std::io::Error::other(FORKED_MESSAGE)))
}

fn stream_timeout_error() -> arrow_schema::ArrowError {
    arrow_schema::ArrowError::ExternalError(Box::new(std::io::Error::new(
        std::io::ErrorKind::TimedOut,
        QUERY_TIMEOUT_MESSAGE,
    )))
}

fn stream_cancelled_error() -> arrow_schema::ArrowError {
    arrow_schema::ArrowError::ExternalError(Box::new(std::io::Error::new(
        std::io::ErrorKind::Interrupted,
        QUERY_CANCELLED_MESSAGE,
    )))
}

impl Iterator for DeadlineBatchReader {
    type Item = Result<RecordBatch, arrow_schema::ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        if RT.forked() {
            return Some(Err(forked_error()));
        }
        let result = RT.runtime.block_on(async {
            let mut state = self.state.lock().await;
            if state.expired || (!state.cancelled && self.deadline.is_expired()) {
                state.stream.take();
                state.expired = true;
                return Some(Err(stream_timeout_error()));
            }
            let is_cancelled = self.cancel.as_ref().is_some_and(CancelHandle::is_cancelled);
            if state.cancelled || is_cancelled {
                state.stream.take();
                state.cancelled = true;
                return Some(Err(stream_cancelled_error()));
            }
            let stream = state.stream.as_mut()?;
            let result = tokio::select! {
                biased;
                _ = self.deadline.expired() => StreamStop::TimedOut,
                _ = wait_cancelled(self.cancel.as_ref()) => StreamStop::Cancelled,
                result = stream.next() => StreamStop::Item(result),
            };
            match result {
                StreamStop::TimedOut => {
                    state.stream.take();
                    state.expired = true;
                    Some(Err(stream_timeout_error()))
                }
                StreamStop::Cancelled => {
                    state.stream.take();
                    state.cancelled = true;
                    Some(Err(stream_cancelled_error()))
                }
                StreamStop::Item(result) => {
                    if self.deadline.is_expired() {
                        state.stream.take();
                        state.expired = true;
                        return Some(Err(stream_timeout_error()));
                    }
                    if self.cancel.as_ref().is_some_and(CancelHandle::is_cancelled) {
                        state.stream.take();
                        state.cancelled = true;
                        return Some(Err(stream_cancelled_error()));
                    }
                    if result.as_ref().is_none_or(|result| result.is_err()) {
                        state.stream.take();
                    }
                    result.map(|r| {
                        r.map_err(|e| arrow_schema::ArrowError::ExternalError(Box::new(e)))
                    })
                }
            }
        });
        if result.as_ref().is_none_or(|r| r.is_err()) {
            self.finished = true;
            self.watchdog.abort();
        }
        result
    }
}

impl RecordBatchReader for DeadlineBatchReader {
    fn schema(&self) -> arrow_schema::SchemaRef {
        self.schema.clone()
    }
}

impl Drop for DeadlineBatchReader {
    fn drop(&mut self) {
        self.watchdog.abort();
        if let Ok(mut state) = self.state.try_lock() {
            state.stream.take();
        }
    }
}

#[cfg(test)]
fn reader_with_deadline(
    stream: datafusion::physical_plan::SendableRecordBatchStream,
    deadline: QueryDeadline,
) -> Box<dyn RecordBatchReader + Send> {
    reader_with_controls(stream, deadline, None)
}

fn reader_with_controls(
    stream: datafusion::physical_plan::SendableRecordBatchStream,
    deadline: QueryDeadline,
    cancel: Option<CancelHandle>,
) -> Box<dyn RecordBatchReader + Send> {
    let schema = stream.schema();
    if deadline.instant().is_none() && cancel.is_none() {
        return Box::new(BlockingBatchReader { schema, stream });
    }
    let state = Arc::new(tokio::sync::Mutex::new(TimedBatchState {
        stream: Some(stream),
        expired: false,
        cancelled: false,
    }));
    let watched = state.clone();
    let watched_cancel = cancel.clone();
    let watchdog = RT.runtime.spawn(async move {
        let stop_timed_out = tokio::select! {
            biased;
            _ = deadline.expired() => true,
            _ = wait_cancelled(watched_cancel.as_ref()) => false,
        };
        let mut state = watched.lock().await;
        if state.stream.take().is_some() {
            if stop_timed_out {
                state.expired = true;
            } else {
                state.cancelled = true;
            }
        }
    });
    Box::new(DeadlineBatchReader {
        schema,
        state,
        deadline,
        cancel,
        watchdog,
        finished: false,
    })
}

/// The CSR arrays from `CypherEngine::export_graph`. Each array getter hands pyarrow
/// the Rust buffers through the Arrow C Data Interface, without copying.
#[pyclass(name = "GraphExport", module = "lance_csr.graph", frozen)]
pub struct GraphExport {
    inner: lance_csr::GraphExport,
}

fn to_pyarrow_array<'py>(
    py: Python<'py>,
    array: &dyn arrow::array::Array,
) -> PyResult<Bound<'py, PyAny>> {
    use arrow::pyarrow::ToPyArrow;
    array.to_data().to_pyarrow(py)
}

#[pymethods]
impl GraphExport {
    #[getter]
    fn num_nodes(&self) -> u64 {
        self.inner.num_nodes
    }

    #[getter]
    fn directed(&self) -> bool {
        self.inner.directed
    }

    #[getter]
    fn node_keys<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        to_pyarrow_array(py, &self.inner.node_keys)
    }

    /// In id order, which a `dict` keeps.
    #[getter]
    fn label_ranges<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let ranges = PyDict::new(py);
        for (label, start, end) in &self.inner.label_ranges {
            ranges.set_item(label, (start, end))?;
        }
        Ok(ranges)
    }

    #[getter]
    fn out_indptr<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        to_pyarrow_array(py, &self.inner.out_indptr)
    }

    #[getter]
    fn out_indices<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        to_pyarrow_array(py, &self.inner.out_indices)
    }

    #[getter]
    fn in_indptr<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        self.inner
            .in_indptr
            .as_ref()
            .map(|a| to_pyarrow_array(py, a))
            .transpose()
    }

    #[getter]
    fn in_indices<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        self.inner
            .in_indices
            .as_ref()
            .map(|a| to_pyarrow_array(py, a))
            .transpose()
    }

    #[getter]
    fn out_weights<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        self.inner
            .out_weights
            .as_ref()
            .map(|a| to_pyarrow_array(py, a))
            .transpose()
    }

    #[getter]
    fn in_weights<'py>(&self, py: Python<'py>) -> PyResult<Option<Bound<'py, PyAny>>> {
        self.inner
            .in_weights
            .as_ref()
            .map(|a| to_pyarrow_array(py, a))
            .transpose()
    }

    #[getter]
    fn dropped_edges(&self) -> u64 {
        self.inner.dropped_edges
    }

    fn __repr__(&self) -> String {
        format!(
            "GraphExport(num_nodes={}, edges={}, directed={})",
            self.inner.num_nodes,
            self.inner.out_indices.len(),
            if self.inner.directed { "True" } else { "False" }
        )
    }
}

#[pyclass(name = "CypherEngine", module = "lance_csr.graph")]
pub struct CypherEngine {
    inner: Arc<RustCypherEngine>,
}

#[pymethods]
impl CypherEngine {
    #[new]
    // `persist_csr` is a bool or "load"; None (left out) is False.
    #[pyo3(
        signature = (config, datasets, use_csr = false, *, target_partitions = None, persist_csr = None),
        text_signature = "(config, datasets, use_csr=False, *, target_partitions=None, persist_csr=False)"
    )]
    fn new(
        py: Python,
        config: &GraphConfig,
        datasets: &Bound<'_, PyAny>,
        use_csr: bool,
        target_partitions: Option<&Bound<'_, PyAny>>,
        persist_csr: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        let persist_csr = match persist_csr {
            None => PersistCsr::Off,
            Some(value) if value.is_instance_of::<PyBool>() => {
                if value.extract::<bool>()? {
                    PersistCsr::LoadAndStore
                } else {
                    PersistCsr::Off
                }
            }
            Some(value) if value.extract::<&str>().is_ok_and(|v| v == "load") => PersistCsr::Load,
            Some(_) => {
                return Err(PyValueError::new_err(
                    "persist_csr must be True, False or \"load\"",
                ))
            }
        };
        if persist_csr != PersistCsr::Off && !use_csr {
            return Err(PyValueError::new_err("persist_csr requires use_csr=True"));
        }
        let target_partitions = target_partitions
            .map(|value| {
                if value.is_instance_of::<PyBool>() || !value.is_instance_of::<PyInt>() {
                    return Err(PyTypeError::new_err(
                        "target_partitions must be an integer or None",
                    ));
                }
                // Out-of-range values that still fit a usize are rejected by the engine.
                value
                    .extract::<usize>()
                    .ok()
                    .filter(|value| *value > 0)
                    .ok_or_else(|| {
                        PyValueError::new_err(format!(
                            "target_partitions must be between 1 and {MAX_TARGET_PARTITIONS}"
                        ))
                    })
            })
            .transpose()?;
        let sources = if let Ok(namespace) = datasets.cast::<PyDirNamespace>() {
            let namespace = namespace.borrow().inner.clone();
            RT.block_on(
                Some(py),
                EngineSource::open_namespace_arc(namespace, &config.inner),
            )?
            .map_err(graph_error_to_pyerr)?
        } else {
            let datasets = datasets
                .cast::<PyDict>()
                .map_err(|_| PyTypeError::new_err("datasets must be a dict or a DirNamespace"))?;
            let mut sources = HashMap::new();
            for (key, value) in datasets.iter() {
                let name: String = key.extract()?;
                let source = python_value_to_source(py, &name, &value)?;
                sources.insert(name, source);
            }
            sources
        };
        let inner = RT
            .block_on(
                Some(py),
                RustCypherEngine::with_options(
                    config.inner.clone(),
                    sources,
                    EngineOptions {
                        use_csr,
                        target_partitions,
                        persist_csr,
                    },
                ),
            )?
            .map_err(graph_error_to_pyerr)?;
        Ok(Self {
            inner: Arc::new(inner),
        })
    }

    #[pyo3(signature = (query, params = None, *, timeout = None))]
    fn execute(
        &self,
        py: Python,
        query: &str,
        params: Option<&Bound<'_, PyDict>>,
        timeout: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let deadline = QueryDeadline::new(timeout)?;
        deadline.check()?;
        let params = python_params(params)?;
        let result_batch = RT
            .block_on_until(Some(py), deadline, self.inner.execute(query, params))?
            .map_err(graph_error_to_pyerr)?;
        record_batch_to_python_table(py, &result_batch)
    }

    #[pyo3(signature = (query, params = None, *, timeout = None, cancel = None))]
    fn execute_batches(
        &self,
        py: Python,
        query: &str,
        params: Option<&Bound<'_, PyDict>>,
        timeout: Option<f64>,
        cancel: Option<&CancellationToken>,
    ) -> PyResult<Py<PyAny>> {
        use arrow::pyarrow::IntoPyArrow;

        let deadline = QueryDeadline::new(timeout)?;
        let cancel = cancel.map(|token| token.inner.clone());
        deadline.check()?;
        if let Some(handle) = cancel.as_ref() {
            handle.check()?;
        }
        let params = python_params(params)?;
        let stream = RT
            .block_on_until_or_cancel(
                Some(py),
                deadline,
                cancel.clone(),
                self.inner.execute_stream(query, params),
            )?
            .map_err(graph_error_to_pyerr)?;
        deadline.check()?;
        if let Some(handle) = cancel.as_ref() {
            handle.check()?;
        }
        let reader = reader_with_controls(stream, deadline, cancel);
        Ok(reader.into_pyarrow(py)?.unbind())
    }

    #[pyo3(signature = (query, params = None, *, analyze = false))]
    fn explain(
        &self,
        py: Python,
        query: &str,
        params: Option<&Bound<'_, PyDict>>,
        analyze: bool,
    ) -> PyResult<String> {
        let params = python_params(params)?;
        if analyze {
            RT.block_on(Some(py), self.inner.explain_analyze(query, params))?
        } else {
            RT.block_on(Some(py), self.inner.explain(query, params))?
        }
        .map_err(graph_error_to_pyerr)
    }

    fn checkout_latest(&self, py: Python) -> PyResult<()> {
        RT.block_on(Some(py), self.inner.checkout_latest())?
            .map_err(graph_error_to_pyerr)
    }

    fn optimize_csr(&self, py: Python) -> PyResult<()> {
        RT.block_on(Some(py), self.inner.optimize_csr())?
            .map_err(graph_error_to_pyerr)
    }

    fn delete_stored_csr(&self, py: Python) -> PyResult<usize> {
        RT.block_on(Some(py), self.inner.delete_stored_csr())?
            .map_err(graph_error_to_pyerr)
    }

    fn node_index_stats(&self, py: Python) -> PyResult<Py<PyAny>> {
        let stats = PyDict::new(py);
        for (label, entry) in self.inner.node_index_stats() {
            let item = PyDict::new(py);
            item.set_item("rows", entry.rows)?;
            item.set_item("version", entry.version)?;
            item.set_item("build_ms", entry.build_ms)?;
            stats.set_item(label, item)?;
        }
        Ok(stats.into_any().unbind())
    }

    // Private: the facade turns it into warnings.
    #[pyo3(name = "_csr_skipped")]
    fn csr_skipped(&self) -> HashMap<String, String> {
        self.inner.csr_skipped()
    }

    fn csr_stats(&self, py: Python) -> PyResult<Py<PyAny>> {
        let stats = PyDict::new(py);
        for (rel_type, entry) in self.inner.csr_stats() {
            let item = PyDict::new(py);
            item.set_item("edges", entry.edges)?;
            item.set_item("delta_edges", entry.delta_edges)?;
            item.set_item("tombstones", entry.tombstones)?;
            item.set_item("unindexed_edges", entry.unindexed_edges)?;
            item.set_item("update", entry.update)?;
            item.set_item("version", entry.version)?;
            item.set_item("base_version", entry.base_version)?;
            item.set_item("build_ms", entry.build_ms)?;
            item.set_item("store_error", entry.store_error)?;
            stats.set_item(rel_type, item)?;
        }
        Ok(stats.into_any().unbind())
    }

    #[pyo3(signature = (*, cleanup_older_than=None))]
    fn optimize_datasets(
        &self,
        py: Python,
        cleanup_older_than: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let older_than = match cleanup_older_than {
            None => std::time::Duration::from_secs(7 * 24 * 3600),
            Some(value) => {
                let timedelta = py.import("datetime")?.getattr("timedelta")?;
                if !value.is_instance(&timedelta)? {
                    return Err(PyTypeError::new_err(
                        "cleanup_older_than must be a datetime.timedelta",
                    ));
                }
                let seconds: f64 = value.call_method0("total_seconds")?.extract()?;
                std::time::Duration::try_from_secs_f64(seconds)
                    .map_err(|_| PyValueError::new_err("cleanup_older_than must not be negative"))?
            }
        };
        let result = RT
            .block_on(Some(py), self.inner.optimize_datasets(older_than))?
            .map_err(graph_error_to_pyerr)?;
        let stats = PyDict::new(py);
        for (name, entry) in result {
            let item = PyDict::new(py);
            item.set_item("fragments_removed", entry.fragments_removed)?;
            item.set_item("fragments_added", entry.fragments_added)?;
            item.set_item("old_versions", entry.old_versions)?;
            item.set_item("bytes_removed", entry.bytes_removed)?;
            stats.set_item(name, item)?;
        }
        Ok(stats.into_any().unbind())
    }

    #[pyo3(signature = (
        rel_types=None, *, directed=true, weight=None, combine_edges="sum", default_weight=None
    ))]
    fn export_graph(
        &self,
        py: Python,
        rel_types: Option<Vec<String>>,
        directed: bool,
        weight: Option<Bound<'_, PyAny>>,
        combine_edges: &str,
        default_weight: Option<f64>,
    ) -> PyResult<GraphExport> {
        let combine = combine_edges
            .parse::<lance_csr::CombineEdges>()
            .map_err(graph_error_to_pyerr)?;
        let weights = match weight {
            None if default_weight.is_some() => {
                return Err(PyValueError::new_err(
                    "default_weight needs weight: name a weight column or a column per type",
                ))
            }
            None => None,
            Some(w) => {
                let (column, per_type) = if let Ok(name) = w.extract::<String>() {
                    (Some(name), Vec::new())
                } else if let Ok(dict) = w.cast::<PyDict>() {
                    let pairs = dict
                        .iter()
                        .map(|(k, v)| Ok((k.extract::<String>()?, v.extract::<String>()?)))
                        .collect::<PyResult<Vec<_>>>()
                        .map_err(|_| {
                            PyTypeError::new_err("weight dict must map type names to column names")
                        })?;
                    (None, pairs)
                } else {
                    return Err(PyTypeError::new_err(
                        "weight must be a column name or a dict of type name -> column name",
                    ));
                };
                Some(lance_csr::EdgeWeights {
                    column,
                    per_type,
                    default: default_weight,
                    combine,
                })
            }
        };
        let inner = RT
            .block_on(
                Some(py),
                self.inner
                    .export_graph(rel_types.as_deref(), directed, weights.as_ref()),
            )?
            .map_err(graph_error_to_pyerr)?;
        Ok(GraphExport { inner })
    }

    #[pyo3(signature = (
        query, params=None, *, directed=true, weight=None, combine_edges="sum", default_weight=None
    ))]
    #[allow(clippy::too_many_arguments)]
    fn export_subgraph(
        &self,
        py: Python,
        query: &str,
        params: Option<&Bound<'_, PyDict>>,
        directed: bool,
        weight: Option<String>,
        combine_edges: &str,
        default_weight: Option<f64>,
    ) -> PyResult<GraphExport> {
        let combine = combine_edges
            .parse::<lance_csr::CombineEdges>()
            .map_err(graph_error_to_pyerr)?;
        let weights =
            (weight.is_some() || default_weight.is_some()).then(|| lance_csr::EdgeWeights {
                column: weight,
                default: default_weight,
                combine,
                ..Default::default()
            });
        let params = python_params(params)?;
        let inner = RT
            .block_on(
                Some(py),
                self.inner
                    .export_subgraph(query, params, directed, weights.as_ref()),
            )?
            .map_err(graph_error_to_pyerr)?;
        Ok(GraphExport { inner })
    }

    #[pyo3(signature = (export, column, values, *, overwrite=false))]
    fn write_node_column(
        &self,
        py: Python,
        export: &GraphExport,
        column: &str,
        values: &Bound<'_, PyAny>,
        overwrite: bool,
    ) -> PyResult<()> {
        use arrow::pyarrow::FromPyArrow;
        let values = arrow::array::make_array(arrow::array::ArrayData::from_pyarrow_bound(values)?);
        RT.block_on(
            Some(py),
            self.inner
                .write_node_column(&export.inner, column, &values, overwrite),
        )?
        .map_err(graph_error_to_pyerr)
    }

    fn dataset_versions(&self) -> HashMap<String, u64> {
        self.inner.dataset_versions()
    }

    fn config(&self) -> GraphConfig {
        GraphConfig {
            inner: self.inner.config().clone(),
        }
    }

    fn execute_with_vector_rerank(
        &self,
        py: Python,
        query: &str,
        vector_search: &VectorSearch,
    ) -> PyResult<Py<PyAny>> {
        let result_batch = RT
            .block_on(
                Some(py),
                self.inner
                    .execute_with_vector_rerank(query, &vector_search.inner),
            )?
            .map_err(graph_error_to_pyerr)?;
        record_batch_to_python_table(py, &result_batch)
    }

    fn __repr__(&self) -> String {
        let config = self.inner.config();
        format!(
            "CypherEngine(nodes={}, relationships={})",
            config.iter_node_mappings().len(),
            config.iter_relationship_types().len()
        )
    }
}

#[pyclass(name = "SqlQuery", module = "lance_csr.graph")]
pub struct SqlQuery {
    inner: RustSqlQuery,
}

#[pymethods]
impl SqlQuery {
    #[new]
    fn new(sql: &str) -> Self {
        Self {
            inner: RustSqlQuery::new(sql),
        }
    }

    fn sql(&self) -> &str {
        self.inner.sql()
    }

    fn execute(&self, py: Python, datasets: &Bound<'_, PyDict>) -> PyResult<Py<PyAny>> {
        let arrow_datasets = python_datasets_to_batch_lists(datasets)?;
        let inner = self.inner.clone();

        let result_batch = RT
            .block_on(Some(py), inner.execute_batches(arrow_datasets))?
            .map_err(graph_error_to_pyerr)?;

        record_batch_to_python_table(py, &result_batch)
    }

    fn explain(&self, py: Python, datasets: &Bound<'_, PyDict>) -> PyResult<String> {
        let arrow_datasets = python_datasets_to_batch_lists(datasets)?;
        let inner = self.inner.clone();

        let plan = RT
            .block_on(Some(py), inner.explain_batches(arrow_datasets))?
            .map_err(graph_error_to_pyerr)?;

        Ok(plan)
    }

    fn __repr__(&self) -> String {
        format!("SqlQuery(\"{}\")", self.inner.sql())
    }
}

#[pyclass(name = "SqlEngine", module = "lance_csr.graph")]
pub struct SqlEngine {
    inner: RustSqlEngine,
}

#[pymethods]
impl SqlEngine {
    #[new]
    #[pyo3(signature = (datasets, config = None, use_csr = false))]
    fn new(
        py: Python,
        datasets: &Bound<'_, PyDict>,
        config: Option<&GraphConfig>,
        use_csr: bool,
    ) -> PyResult<Self> {
        if use_csr && config.is_none() {
            return Err(PyValueError::new_err("use_csr requires a config"));
        }
        let mut sources = HashMap::new();
        for (key, value) in datasets.iter() {
            let name: String = key.extract()?;
            let source = python_value_to_source(py, &name, &value)?;
            sources.insert(name, source);
        }
        let config = config.map(|c| c.inner.clone()).unwrap_or_default();
        let options = EngineOptions {
            use_csr,
            ..Default::default()
        };
        let inner = RT
            .block_on(
                Some(py),
                RustSqlEngine::with_graph(config, sources, options),
            )?
            .map_err(graph_error_to_pyerr)?;
        Ok(Self { inner })
    }

    #[staticmethod]
    fn from_engine(engine: &CypherEngine) -> Self {
        Self {
            inner: RustSqlEngine::from_engine(engine.inner.clone()),
        }
    }

    #[pyo3(signature = (sql, params = None, *, timeout = None))]
    fn execute(
        &self,
        py: Python,
        sql: &str,
        params: Option<&Bound<'_, PyDict>>,
        timeout: Option<f64>,
    ) -> PyResult<Py<PyAny>> {
        let deadline = QueryDeadline::new(timeout)?;
        deadline.check()?;
        let params = python_params(params)?;
        let result_batch = RT
            .block_on_until(Some(py), deadline, self.inner.execute(sql, params))?
            .map_err(graph_error_to_pyerr)?;
        record_batch_to_python_table(py, &result_batch)
    }

    #[pyo3(signature = (sql, params = None, *, timeout = None, cancel = None))]
    fn execute_batches(
        &self,
        py: Python,
        sql: &str,
        params: Option<&Bound<'_, PyDict>>,
        timeout: Option<f64>,
        cancel: Option<&CancellationToken>,
    ) -> PyResult<Py<PyAny>> {
        use arrow::pyarrow::IntoPyArrow;

        let deadline = QueryDeadline::new(timeout)?;
        let cancel = cancel.map(|token| token.inner.clone());
        deadline.check()?;
        if let Some(handle) = cancel.as_ref() {
            handle.check()?;
        }
        let params = python_params(params)?;
        let stream = RT
            .block_on_until_or_cancel(
                Some(py),
                deadline,
                cancel.clone(),
                self.inner.execute_stream(sql, params),
            )?
            .map_err(graph_error_to_pyerr)?;
        deadline.check()?;
        if let Some(handle) = cancel.as_ref() {
            handle.check()?;
        }
        let reader = reader_with_controls(stream, deadline, cancel);
        Ok(reader.into_pyarrow(py)?.unbind())
    }

    #[pyo3(signature = (sql, params = None, *, analyze = false))]
    fn explain(
        &self,
        py: Python,
        sql: &str,
        params: Option<&Bound<'_, PyDict>>,
        analyze: bool,
    ) -> PyResult<String> {
        let params = python_params(params)?;
        if analyze {
            RT.block_on(Some(py), self.inner.explain_analyze(sql, params))?
        } else {
            RT.block_on(Some(py), self.inner.explain(sql, params))?
        }
        .map_err(graph_error_to_pyerr)
    }

    fn checkout_latest(&self, py: Python) -> PyResult<()> {
        RT.block_on(Some(py), self.inner.checkout_latest())?
            .map_err(graph_error_to_pyerr)
    }

    // Private: the facade turns it into warnings.
    #[pyo3(name = "_csr_skipped")]
    fn csr_skipped(&self) -> HashMap<String, String> {
        self.inner.csr_skipped()
    }

    fn __repr__(&self) -> String {
        "SqlEngine(...)".to_string()
    }
}

/// Register graph functionality with the Python module
pub fn register_graph_module(py: Python, parent_module: &Bound<'_, PyModule>) -> PyResult<()> {
    let graph_module = PyModule::new(py, "graph")?;

    graph_module.add_class::<ExecutionStrategy>()?;
    graph_module.add_class::<SqlDialect>()?;
    graph_module.add_class::<DistanceMetric>()?;
    graph_module.add_class::<GraphConfig>()?;
    graph_module.add_class::<GraphConfigBuilder>()?;
    graph_module.add_class::<CypherQuery>()?;
    graph_module.add_class::<CypherEngine>()?;
    graph_module.add_class::<GraphExport>()?;
    graph_module.add_class::<SqlQuery>()?;
    graph_module.add_class::<SqlEngine>()?;
    graph_module.add_class::<VectorSearch>()?;
    graph_module.add_class::<PyDirNamespace>()?;
    graph_module.add_class::<CancellationToken>()?;

    parent_module.add_submodule(&graph_module)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::datasource::MemTable;
    use datafusion::execution::context::SessionContext;

    fn retained_stream() -> (
        datafusion::physical_plan::SendableRecordBatchStream,
        std::sync::Weak<arrow_array::Int64Array>,
    ) {
        let values = Arc::new(arrow_array::Int64Array::from(vec![1_i64]));
        let retained = Arc::downgrade(&values);
        let schema = Arc::new(Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(schema.clone(), vec![values]).unwrap();
        let stream = datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(vec![Ok(batch)]),
        );
        (Box::pin(stream), retained)
    }

    #[test]
    fn timed_reader_releases_unconsumed_stream_at_deadline() {
        let (stream, retained) = retained_stream();
        let mut reader = reader_with_deadline(stream, QueryDeadline::new(Some(0.02)).unwrap());
        let stop = std::time::Instant::now() + std::time::Duration::from_secs(1);
        while retained.upgrade().is_some() && std::time::Instant::now() < stop {
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        assert!(
            retained.upgrade().is_none(),
            "idle deadline must drop the owned stream"
        );
        assert!(reader
            .next()
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains(QUERY_TIMEOUT_MESSAGE));
        assert!(reader.next().is_none());
    }

    #[test]
    fn closing_timed_reader_releases_stream_before_deadline() {
        let (stream, retained) = retained_stream();
        let reader = reader_with_deadline(stream, QueryDeadline::new(Some(10.0)).unwrap());
        drop(reader);
        assert!(retained.upgrade().is_none());
    }

    #[test]
    fn timed_reader_releases_stream_after_an_execution_error() {
        let (stream, retained) = RT.runtime.block_on(async {
            let values = Arc::new(arrow_array::StringArray::from(vec!["2"]));
            let retained = Arc::downgrade(&values);
            let schema = Arc::new(Schema::new(vec![arrow_schema::Field::new(
                "value",
                arrow_schema::DataType::Utf8,
                false,
            )]));
            let bad = RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(arrow_array::StringArray::from(vec!["invalid"]))],
            )
            .unwrap();
            let remaining = RecordBatch::try_new(schema.clone(), vec![values]).unwrap();
            let ctx = SessionContext::new();
            ctx.register_table(
                "input",
                Arc::new(MemTable::try_new(schema, vec![vec![bad, remaining]]).unwrap()),
            )
            .unwrap();
            let stream = ctx
                .sql("SELECT CAST(value AS BIGINT) AS value FROM input")
                .await
                .unwrap()
                .execute_stream()
                .await
                .unwrap();
            (stream, retained)
        });
        let mut reader = reader_with_deadline(stream, QueryDeadline::new(Some(10.0)).unwrap());
        assert!(retained.upgrade().is_some());
        let error = reader.next().unwrap().unwrap_err().to_string();
        assert!(error.contains("invalid"), "{error}");
        assert!(!error.contains(QUERY_TIMEOUT_MESSAGE), "{error}");
        assert!(
            retained.upgrade().is_none(),
            "error must release the owned stream"
        );
        assert!(reader.next().is_none());
    }

    #[test]
    fn cancelled_reader_releases_unconsumed_stream() {
        let (stream, retained) = retained_stream();
        let cancel = CancelHandle::new();
        let mut reader = reader_with_controls(
            stream,
            QueryDeadline::new(None).unwrap(),
            Some(cancel.clone()),
        );
        assert!(retained.upgrade().is_some());
        cancel.cancel();
        cancel.cancel(); // idempotent
        let stop = std::time::Instant::now() + std::time::Duration::from_secs(1);
        while retained.upgrade().is_some() && std::time::Instant::now() < stop {
            std::thread::sleep(std::time::Duration::from_millis(2));
        }
        assert!(
            retained.upgrade().is_none(),
            "cancellation must drop the owned idle stream"
        );
        let error = reader.next().unwrap().unwrap_err().to_string();
        assert!(error.contains(QUERY_CANCELLED_MESSAGE), "{error}");
        assert!(reader.next().is_none());
    }

    #[test]
    fn cancel_wakes_pending_read_and_releases_stream() {
        let values = Arc::new(arrow_array::Int64Array::from(vec![1_i64]));
        let retained = Arc::downgrade(&values);
        let schema = Arc::new(Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let pending = futures::stream::unfold(values, |_retained| async move {
            std::future::pending::<()>().await;
            None
        });
        let stream: datafusion::physical_plan::SendableRecordBatchStream = Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(schema, pending),
        );
        let cancel = CancelHandle::new();
        let mut reader = reader_with_controls(
            stream,
            QueryDeadline::new(None).unwrap(),
            Some(cancel.clone()),
        );
        let signaler = std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(30));
            cancel.cancel();
        });
        let started = std::time::Instant::now();
        let error = reader.next().unwrap().unwrap_err().to_string();
        signaler.join().unwrap();
        assert!(started.elapsed() < std::time::Duration::from_secs(1));
        assert!(error.contains(QUERY_CANCELLED_MESSAGE), "{error}");
        assert!(retained.upgrade().is_none());
        assert!(reader.next().is_none());
    }

    #[test]
    fn expired_deadline_takes_precedence_over_cancel() {
        let (stream, retained) = retained_stream();
        let cancel = CancelHandle::new();
        let mut reader = reader_with_controls(
            stream,
            QueryDeadline::new(Some(0.0)).unwrap(),
            Some(cancel.clone()),
        );
        cancel.cancel();
        let error = reader.next().unwrap().unwrap_err().to_string();
        assert!(error.contains(QUERY_TIMEOUT_MESSAGE), "{error}");
        assert!(!error.contains(QUERY_CANCELLED_MESSAGE), "{error}");
        assert!(retained.upgrade().is_none());
        assert!(reader.next().is_none());
    }

    #[test]
    fn repeat_cancel_after_completion_is_noop() {
        let (stream, retained) = retained_stream();
        let cancel = CancelHandle::new();
        let mut reader = reader_with_controls(
            stream,
            QueryDeadline::new(Some(10.0)).unwrap(),
            Some(cancel.clone()),
        );
        assert!(reader.next().unwrap().is_ok());
        assert!(reader.next().is_none());
        assert!(retained.upgrade().is_none());
        cancel.cancel();
        cancel.cancel();
        assert!(cancel.is_cancelled());
        assert!(reader.next().is_none());
    }

    #[test]
    fn test_split_vector_column_with_alias() {
        let (alias, column) = split_vector_column("d.embedding");
        assert_eq!(alias, Some("d".to_string()));
        assert_eq!(column, "embedding");
    }

    #[test]
    fn test_split_vector_column_without_alias() {
        let (alias, column) = split_vector_column("embedding");
        assert_eq!(alias, None);
        assert_eq!(column, "embedding");
    }

    #[test]
    fn test_split_vector_column_with_multiple_dots() {
        // Should only split on the first dot
        let (alias, column) = split_vector_column("d.nested.embedding");
        assert_eq!(alias, Some("d".to_string()));
        assert_eq!(column, "nested.embedding");
    }

    #[test]
    fn test_split_vector_column_empty_string() {
        let (alias, column) = split_vector_column("");
        assert_eq!(alias, None);
        assert_eq!(column, "");
    }

    #[test]
    fn test_alias_map_from_simple_node_query() {
        let query = RustCypherQuery::new("MATCH (d:Document) RETURN d.name").unwrap();
        let map = alias_map_from_query(&query);
        assert_eq!(map.get("d"), Some(&"Document".to_string()));
    }

    #[test]
    fn test_alias_map_from_multiple_nodes() {
        let query =
            RustCypherQuery::new("MATCH (p:Person), (d:Document) RETURN p.name, d.title").unwrap();
        let map = alias_map_from_query(&query);
        assert_eq!(map.get("p"), Some(&"Person".to_string()));
        assert_eq!(map.get("d"), Some(&"Document".to_string()));
    }

    #[test]
    fn test_alias_map_from_path_query() {
        let query =
            RustCypherQuery::new("MATCH (p:Person)-[:KNOWS]->(f:Friend) RETURN p.name, f.name")
                .unwrap();
        let map = alias_map_from_query(&query);
        assert_eq!(map.get("p"), Some(&"Person".to_string()));
        assert_eq!(map.get("f"), Some(&"Friend".to_string()));
    }

    #[test]
    fn test_resolve_vector_label_with_alias() {
        let query = RustCypherQuery::new("MATCH (d:Document) RETURN d.name").unwrap();
        let result = resolve_vector_label(&query, Some("d")).unwrap();
        assert_eq!(result, Some("Document".to_string()));
    }

    #[test]
    fn test_resolve_vector_label_without_alias_single_node() {
        let query = RustCypherQuery::new("MATCH (d:Document) RETURN d.name").unwrap();
        // When no alias is provided and there's only one node, should return that label
        let result = resolve_vector_label(&query, None).unwrap();
        assert_eq!(result, Some("Document".to_string()));
    }

    #[test]
    fn test_resolve_vector_label_without_alias_multiple_nodes() {
        let query =
            RustCypherQuery::new("MATCH (p:Person), (d:Document) RETURN p.name, d.title").unwrap();
        // When no alias is provided and there are multiple nodes, should return None
        let result = resolve_vector_label(&query, None).unwrap();
        assert_eq!(result, None);
    }

    #[test]
    fn test_resolve_vector_label_unknown_alias() {
        let query = RustCypherQuery::new("MATCH (d:Document) RETURN d.name").unwrap();
        // When alias doesn't exist in the query, should return None
        let result = resolve_vector_label(&query, Some("x")).unwrap();
        assert_eq!(result, None);
    }
}
