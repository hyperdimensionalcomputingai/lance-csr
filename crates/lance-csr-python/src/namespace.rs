use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use lance_csr::DirNamespace;
use lance_namespace::models::{DescribeTableRequest, DescribeTableResponse};
use lance_namespace::{LanceNamespace, NamespaceError, Result as NamespaceResult};
use pyo3::prelude::*;

static NEXT_NAMESPACE_INSTANCE: AtomicU64 = AtomicU64::new(1);

#[pyclass(name = "DirNamespace", module = "lance_csr.graph")]
pub struct PyDirNamespace {
    pub(crate) inner: Arc<DirNamespace>,
}

#[pymethods]
impl PyDirNamespace {
    #[new]
    #[pyo3(signature = (base_uri, storage_options = None))]
    fn new(base_uri: String, storage_options: Option<HashMap<String, String>>) -> Self {
        let namespace =
            DirNamespace::new(base_uri).with_storage_options(storage_options.unwrap_or_default());
        Self {
            inner: Arc::new(namespace),
        }
    }

    #[getter]
    fn base_uri(&self) -> String {
        self.inner.base_uri().to_string()
    }

    #[getter]
    fn storage_options(&self) -> HashMap<String, String> {
        self.inner.storage_options().clone()
    }
}

/// Bridges a Python `lance_namespace.LanceNamespace` object into Rust's `LanceNamespace`
/// trait so `lance-csr` can resolve tables and refresh vended credentials without losing
/// the caller's identity or falling back to ambient credentials.
///
/// Each wrapper appends a monotonic instance suffix to `namespace_id()` so two isolated
/// callers with the same catalog ID never share a cached `ObjectStore`.
pub(crate) struct PyLanceNamespace {
    inner: Py<PyAny>,
    namespace_id: String,
}

impl fmt::Debug for PyLanceNamespace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PyLanceNamespace")
            .field("namespace_id", &self.namespace_id)
            .finish()
    }
}

impl PyLanceNamespace {
    pub(crate) fn new(namespace: &Bound<'_, PyAny>) -> PyResult<Self> {
        if !namespace.hasattr("describe_table")? {
            return Err(pyo3::exceptions::PyTypeError::new_err(
                "Namespace client must implement describe_table()",
            ));
        }
        let raw_id = if namespace.hasattr("namespace_id")? {
            namespace
                .call_method0("namespace_id")
                .and_then(|v| v.extract::<String>())
                .unwrap_or_else(|_| {
                    namespace
                        .get_type()
                        .name()
                        .map(|n| n.to_string())
                        .unwrap_or_else(|_| "python-namespace".to_string())
                })
        } else {
            namespace
                .get_type()
                .name()
                .map(|n| n.to_string())
                .unwrap_or_else(|_| "python-namespace".to_string())
        };
        let instance = NEXT_NAMESPACE_INSTANCE.fetch_add(1, Ordering::Relaxed);
        let namespace_id = format!("{raw_id}#{instance:x}");
        Ok(Self {
            inner: namespace.clone().unbind(),
            namespace_id,
        })
    }
}

fn map_py_namespace_err(py: Python<'_>, err: PyErr) -> NamespaceError {
    let type_name = err
        .get_type(py)
        .name()
        .map(|n| n.to_string())
        .unwrap_or_default();
    let message = format!("{type_name}: {}", err.value(py));
    match type_name.as_str() {
        "PermissionDeniedError" | "PermissionError" => NamespaceError::PermissionDenied { message },
        "UnauthenticatedError" => NamespaceError::Unauthenticated { message },
        "TableNotFoundError" => NamespaceError::TableNotFound { message },
        "TableVersionNotFoundError" => NamespaceError::TableVersionNotFound { message },
        "InvalidInputError" | "ValueError" => NamespaceError::InvalidInput { message },
        "ServiceUnavailableError" => NamespaceError::ServiceUnavailable { message },
        "ThrottlingError" => NamespaceError::Throttling {
            message,
            retry_after: None,
        },
        "UnsupportedOperationError" | "NotImplementedError" => {
            NamespaceError::Unsupported { message }
        }
        _ => NamespaceError::Internal { message },
    }
}

#[async_trait]
impl LanceNamespace for PyLanceNamespace {
    fn namespace_id(&self) -> String {
        self.namespace_id.clone()
    }

    async fn describe_table(
        &self,
        request: DescribeTableRequest,
    ) -> NamespaceResult<DescribeTableResponse> {
        let client = Python::attach(|py| self.inner.clone_ref(py));
        let table_id = request.id;
        let version = request.version;
        let vend_credentials = request.vend_credentials;

        let result = tokio::task::spawn_blocking(move || {
            Python::attach(|py| -> Result<DescribeTableResponse, NamespaceError> {
                let ns_mod = py
                    .import("lance_namespace")
                    .map_err(|e| map_py_namespace_err(py, e))?;
                let req_cls = ns_mod
                    .getattr("DescribeTableRequest")
                    .map_err(|e| map_py_namespace_err(py, e))?;
                let kwargs = pyo3::types::PyDict::new(py);
                if let Some(id) = table_id {
                    kwargs
                        .set_item("id", id)
                        .map_err(|e| map_py_namespace_err(py, e))?;
                }
                if let Some(v) = version {
                    kwargs
                        .set_item("version", v)
                        .map_err(|e| map_py_namespace_err(py, e))?;
                }
                if let Some(vend) = vend_credentials {
                    kwargs
                        .set_item("vend_credentials", vend)
                        .map_err(|e| map_py_namespace_err(py, e))?;
                }
                let py_req = req_cls
                    .call((), Some(&kwargs))
                    .map_err(|e| map_py_namespace_err(py, e))?;
                let py_resp = client
                    .bind(py)
                    .call_method1("describe_table", (py_req,))
                    .map_err(|e| map_py_namespace_err(py, e))?;

                let mut resp = DescribeTableResponse::new();
                resp.location = py_resp
                    .getattr("location")
                    .and_then(|v| v.extract::<Option<String>>())
                    .map_err(|e| map_py_namespace_err(py, e))?;
                resp.version = py_resp
                    .getattr("version")
                    .and_then(|v| v.extract::<Option<i64>>())
                    .map_err(|e| map_py_namespace_err(py, e))?;
                resp.storage_options = py_resp
                    .getattr("storage_options")
                    .and_then(|v| v.extract::<Option<HashMap<String, String>>>())
                    .map_err(|e| map_py_namespace_err(py, e))?;
                Ok(resp)
            })
        })
        .await
        .map_err(|e| NamespaceError::Internal {
            message: format!("Namespace describe_table task failed: {e}"),
        })?;

        result.map_err(Into::into)
    }
}
