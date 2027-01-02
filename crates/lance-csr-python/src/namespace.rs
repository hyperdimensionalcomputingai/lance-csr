use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use lance_csr::DirNamespace;
use lance_namespace::models::{
    DescribeTableRequest, DescribeTableResponse, DescribeTableVersionRequest,
    DescribeTableVersionResponse, ListTableVersionsRequest, ListTableVersionsResponse,
    TableVersion,
};
use lance_namespace::{LanceNamespace, NamespaceError, Result as NamespaceResult};
use pyo3::prelude::*;
use pyo3::types::PyDict;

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
/// trait so `lance-csr` can resolve tables, managed-version manifests and vended credentials
/// without losing the caller's identity or falling back to ambient credentials.
///
/// The Python client is held in an `Arc` so async trait methods never acquire the GIL on a
/// Tokio worker thread; all Python calls happen inside `tokio::task::spawn_blocking`.
/// Each wrapper assigns an opaque unique `namespace_id()` so distinct callers never share a
/// cached `ObjectStore` and no caller identity leaks into error messages.
pub(crate) struct PyLanceNamespace {
    inner: Arc<Py<PyAny>>,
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
        let instance = NEXT_NAMESPACE_INSTANCE.fetch_add(1, Ordering::Relaxed);
        // Preserve recognition of Lance's built-in non-vending DirectoryNamespace while
        // keeping every open isolated via Rust's ScopedNamespace wrapper.
        let is_builtin_dir = namespace
            .get_type()
            .name()
            .ok()
            .is_some_and(|n| n == "DirectoryNamespace");
        let namespace_id = if is_builtin_dir {
            format!("DirectoryNamespace {{ python-{instance:x} }}")
        } else {
            format!("python-namespace-{instance:x}")
        };
        Ok(Self {
            inner: Arc::new(namespace.clone().unbind()),
            namespace_id,
        })
    }
}

/// Map a Python namespace exception to a `NamespaceError` without echoing the raw
/// Python exception body, which could contain credentials, signed URLs or HTTP payloads.
fn map_py_namespace_err(py: Python<'_>, op: &str, err: PyErr) -> NamespaceError {
    let type_name = err
        .get_type(py)
        .name()
        .map(|n| n.to_string())
        .unwrap_or_else(|_| "Exception".to_string());
    match type_name.as_str() {
        "PermissionDeniedError" | "PermissionError" => NamespaceError::PermissionDenied {
            message: format!("Namespace {op} denied permission"),
        },
        "UnauthenticatedError" => NamespaceError::Unauthenticated {
            message: format!("Namespace {op} rejected authentication"),
        },
        "TableNotFoundError" => NamespaceError::TableNotFound {
            message: format!("Namespace {op} reported table not found"),
        },
        "TableVersionNotFoundError" => NamespaceError::TableVersionNotFound {
            message: format!("Namespace {op} reported table version not found"),
        },
        "TableBranchNotFoundError" => NamespaceError::TableBranchNotFound {
            message: format!("Namespace {op} reported table branch not found"),
        },
        "NamespaceNotFoundError" => NamespaceError::NamespaceNotFound {
            message: format!("Namespace {op} reported namespace not found"),
        },
        "InvalidInputError" | "ValueError" => NamespaceError::InvalidInput {
            message: format!("Namespace {op} rejected invalid input"),
        },
        "ServiceUnavailableError" => NamespaceError::ServiceUnavailable {
            message: format!("Namespace {op} service unavailable"),
        },
        "ThrottlingError" => NamespaceError::Throttling {
            message: format!("Namespace {op} request throttled"),
            retry_after: None,
        },
        "UnsupportedOperationError" | "NotImplementedError" => NamespaceError::Unsupported {
            message: format!("Namespace {op} is not supported by client"),
        },
        _ => NamespaceError::Internal {
            message: format!("Namespace {op} failed ({type_name})"),
        },
    }
}

fn set_opt_item<'py, T>(
    py: Python<'py>,
    op: &str,
    kwargs: &Bound<'py, PyDict>,
    key: &str,
    value: Option<T>,
) -> Result<(), NamespaceError>
where
    T: IntoPyObject<'py>,
{
    if let Some(val) = value {
        kwargs
            .set_item(key, val)
            .map_err(|e| map_py_namespace_err(py, op, e))?;
    }
    Ok(())
}

/// Extract an optional field from either a Python model attribute or a dict key.
fn extract_opt_field<'py, T>(
    py: Python<'py>,
    op: &str,
    obj: &Bound<'py, PyAny>,
    field: &str,
) -> Result<Option<T>, NamespaceError>
where
    T: FromPyObjectOwned<'py>,
{
    let value = if let Ok(dict) = obj.cast::<PyDict>() {
        dict.get_item(field)
            .map_err(|e| map_py_namespace_err(py, op, e))?
    } else if obj
        .hasattr(field)
        .map_err(|e| map_py_namespace_err(py, op, e))?
    {
        Some(
            obj.getattr(field)
                .map_err(|e| map_py_namespace_err(py, op, e))?,
        )
    } else {
        None
    };
    let Some(value) = value else {
        return Ok(None);
    };
    if value.is_none() {
        return Ok(None);
    }
    value
        .extract::<T>()
        .map(Some)
        .map_err(|e| map_py_namespace_err(py, op, e.into()))
}

fn extract_required_field<'py, T>(
    py: Python<'py>,
    op: &str,
    obj: &Bound<'py, PyAny>,
    field: &str,
) -> Result<T, NamespaceError>
where
    T: FromPyObjectOwned<'py>,
{
    extract_opt_field(py, op, obj, field)?.ok_or_else(|| NamespaceError::Internal {
        message: format!("Namespace {op} response missing required field '{field}'"),
    })
}

fn extract_table_version(
    py: Python<'_>,
    op: &str,
    obj: &Bound<'_, PyAny>,
) -> Result<TableVersion, NamespaceError> {
    let version: i64 = extract_required_field(py, op, obj, "version")?;
    let manifest_path: String = extract_required_field(py, op, obj, "manifest_path")?;
    let mut tv = TableVersion::new(version, manifest_path);
    tv.manifest_size = extract_opt_field(py, op, obj, "manifest_size")?;
    tv.e_tag = extract_opt_field(py, op, obj, "e_tag")?;
    tv.timestamp_millis = extract_opt_field(py, op, obj, "timestamp_millis")?;
    tv.metadata = extract_opt_field(py, op, obj, "metadata")?;
    Ok(tv)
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
        let client = Arc::clone(&self.inner);
        let result = tokio::task::spawn_blocking(move || {
            Python::attach(|py| -> Result<DescribeTableResponse, NamespaceError> {
                const OP: &str = "describe_table";
                let ns_mod = py
                    .import("lance_namespace")
                    .map_err(|e| map_py_namespace_err(py, OP, e))?;
                let req_cls = ns_mod
                    .getattr("DescribeTableRequest")
                    .map_err(|e| map_py_namespace_err(py, OP, e))?;
                let kwargs = PyDict::new(py);
                set_opt_item(py, OP, &kwargs, "id", request.id)?;
                set_opt_item(py, OP, &kwargs, "version", request.version)?;
                set_opt_item(py, OP, &kwargs, "tag", request.tag)?;
                set_opt_item(py, OP, &kwargs, "branch", request.branch)?;
                set_opt_item(py, OP, &kwargs, "with_table_uri", request.with_table_uri)?;
                set_opt_item(
                    py,
                    OP,
                    &kwargs,
                    "load_detailed_metadata",
                    request.load_detailed_metadata,
                )?;
                set_opt_item(py, OP, &kwargs, "check_declared", request.check_declared)?;
                set_opt_item(
                    py,
                    OP,
                    &kwargs,
                    "vend_credentials",
                    request.vend_credentials,
                )?;
                set_opt_item(py, OP, &kwargs, "context", request.context)?;
                let py_req = req_cls
                    .call((), Some(&kwargs))
                    .map_err(|e| map_py_namespace_err(py, OP, e))?;
                let py_resp = client
                    .bind(py)
                    .call_method1(OP, (py_req,))
                    .map_err(|e| map_py_namespace_err(py, OP, e))?;

                let mut resp = DescribeTableResponse::new();
                resp.location = extract_opt_field(py, OP, &py_resp, "location")?;
                resp.version = extract_opt_field(py, OP, &py_resp, "version")?;
                resp.storage_options = extract_opt_field(py, OP, &py_resp, "storage_options")?;
                resp.managed_versioning =
                    extract_opt_field(py, OP, &py_resp, "managed_versioning")?;
                resp.table = extract_opt_field(py, OP, &py_resp, "table")?;
                resp.namespace = extract_opt_field(py, OP, &py_resp, "namespace")?;
                resp.table_uri = extract_opt_field(py, OP, &py_resp, "table_uri")?;
                resp.properties = extract_opt_field(py, OP, &py_resp, "properties")?;
                resp.metadata = extract_opt_field(py, OP, &py_resp, "metadata")?;
                resp.context = extract_opt_field(py, OP, &py_resp, "context")?;
                resp.is_only_declared = extract_opt_field(py, OP, &py_resp, "is_only_declared")?;
                Ok(resp)
            })
        })
        .await
        .map_err(|e| NamespaceError::Internal {
            message: format!("Namespace describe_table task failed: {e}"),
        })?;

        result.map_err(Into::into)
    }

    async fn list_table_versions(
        &self,
        request: ListTableVersionsRequest,
    ) -> NamespaceResult<ListTableVersionsResponse> {
        let client = Arc::clone(&self.inner);
        let result = tokio::task::spawn_blocking(move || {
            Python::attach(|py| -> Result<ListTableVersionsResponse, NamespaceError> {
                const OP: &str = "list_table_versions";
                let bound = client.bind(py);
                if !bound
                    .hasattr(OP)
                    .map_err(|e| map_py_namespace_err(py, OP, e))?
                {
                    return Err(NamespaceError::Unsupported {
                        message: "Namespace client does not implement list_table_versions"
                            .to_string(),
                    });
                }
                let ns_mod = py
                    .import("lance_namespace")
                    .map_err(|e| map_py_namespace_err(py, OP, e))?;
                let req_cls = ns_mod
                    .getattr("ListTableVersionsRequest")
                    .map_err(|e| map_py_namespace_err(py, OP, e))?;
                let kwargs = PyDict::new(py);
                set_opt_item(py, OP, &kwargs, "id", request.id)?;
                set_opt_item(py, OP, &kwargs, "branch", request.branch)?;
                set_opt_item(py, OP, &kwargs, "page_token", request.page_token)?;
                set_opt_item(py, OP, &kwargs, "limit", request.limit)?;
                set_opt_item(py, OP, &kwargs, "descending", request.descending)?;
                set_opt_item(py, OP, &kwargs, "context", request.context)?;
                let py_req = req_cls
                    .call((), Some(&kwargs))
                    .map_err(|e| map_py_namespace_err(py, OP, e))?;
                let py_resp = bound
                    .call_method1(OP, (py_req,))
                    .map_err(|e| map_py_namespace_err(py, OP, e))?;

                let py_versions = if let Ok(dict) = py_resp.cast::<PyDict>() {
                    dict.get_item("versions")
                        .map_err(|e| map_py_namespace_err(py, OP, e))?
                        .ok_or_else(|| NamespaceError::Internal {
                            message: "Namespace list_table_versions response missing 'versions'"
                                .to_string(),
                        })?
                } else {
                    py_resp
                        .getattr("versions")
                        .map_err(|e| map_py_namespace_err(py, OP, e))?
                };
                let mut versions = Vec::new();
                for item in py_versions
                    .try_iter()
                    .map_err(|e| map_py_namespace_err(py, OP, e))?
                {
                    let item = item.map_err(|e| map_py_namespace_err(py, OP, e))?;
                    versions.push(extract_table_version(py, OP, &item)?);
                }
                let mut resp = ListTableVersionsResponse::new(versions);
                resp.page_token = extract_opt_field(py, OP, &py_resp, "page_token")?;
                resp.context = extract_opt_field(py, OP, &py_resp, "context")?;
                Ok(resp)
            })
        })
        .await
        .map_err(|e| NamespaceError::Internal {
            message: format!("Namespace list_table_versions task failed: {e}"),
        })?;

        result.map_err(Into::into)
    }

    async fn describe_table_version(
        &self,
        request: DescribeTableVersionRequest,
    ) -> NamespaceResult<DescribeTableVersionResponse> {
        let client = Arc::clone(&self.inner);
        let result = tokio::task::spawn_blocking(move || {
            Python::attach(
                |py| -> Result<DescribeTableVersionResponse, NamespaceError> {
                    const OP: &str = "describe_table_version";
                    let bound = client.bind(py);
                    if !bound
                        .hasattr(OP)
                        .map_err(|e| map_py_namespace_err(py, OP, e))?
                    {
                        return Err(NamespaceError::Unsupported {
                            message: "Namespace client does not implement describe_table_version"
                                .to_string(),
                        });
                    }
                    let ns_mod = py
                        .import("lance_namespace")
                        .map_err(|e| map_py_namespace_err(py, OP, e))?;
                    let req_cls = ns_mod
                        .getattr("DescribeTableVersionRequest")
                        .map_err(|e| map_py_namespace_err(py, OP, e))?;
                    let kwargs = PyDict::new(py);
                    set_opt_item(py, OP, &kwargs, "id", request.id)?;
                    set_opt_item(py, OP, &kwargs, "version", request.version)?;
                    set_opt_item(py, OP, &kwargs, "branch", request.branch)?;
                    set_opt_item(py, OP, &kwargs, "context", request.context)?;
                    let py_req = req_cls
                        .call((), Some(&kwargs))
                        .map_err(|e| map_py_namespace_err(py, OP, e))?;
                    let py_resp = bound
                        .call_method1(OP, (py_req,))
                        .map_err(|e| map_py_namespace_err(py, OP, e))?;

                    let py_ver = if let Ok(dict) = py_resp.cast::<PyDict>() {
                        dict.get_item("version")
                            .map_err(|e| map_py_namespace_err(py, OP, e))?
                            .ok_or_else(|| NamespaceError::Internal {
                                message:
                                    "Namespace describe_table_version response missing 'version'"
                                        .to_string(),
                            })?
                    } else {
                        py_resp
                            .getattr("version")
                            .map_err(|e| map_py_namespace_err(py, OP, e))?
                    };
                    let version = extract_table_version(py, OP, &py_ver)?;
                    let mut resp = DescribeTableVersionResponse::new(version);
                    resp.context = extract_opt_field(py, OP, &py_resp, "context")?;
                    Ok(resp)
                },
            )
        })
        .await
        .map_err(|e| NamespaceError::Internal {
            message: format!("Namespace describe_table_version task failed: {e}"),
        })?;

        result.map_err(Into::into)
    }
}
