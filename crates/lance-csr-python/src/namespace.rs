use std::collections::HashMap;
use std::sync::Arc;

use lance_csr::DirNamespace;
use pyo3::prelude::*;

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
