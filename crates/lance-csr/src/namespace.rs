// SPDX-License-Identifier: Apache-2.0

//! [`DirNamespace`], a Lance namespace for a directory of datasets: the table `person` under
//! `s3://bucket/graph` is `s3://bucket/graph/person.lance`.
//!
//! [`crate::CypherQuery::execute_with_namespace`] accepts any `LanceNamespace`, so Lance's own
//! `DirectoryNamespace` and REST namespaces work as well. Those can also pin a table version,
//! which this one never does.

use std::collections::HashMap;

use async_trait::async_trait;
use lance_namespace::models::{DescribeTableRequest, DescribeTableResponse};
use lance_namespace::{Error as NamespaceError, LanceNamespace, Result};

/// A namespace that resolves table names relative to a base directory or URI.
#[derive(Debug, Clone)]
pub struct DirNamespace {
    base_uri: String,
    storage_options: HashMap<String, String>,
}

impl DirNamespace {
    /// Create a new directory-backed namespace rooted at `base_uri`.
    ///
    /// The URI is normalized so that it does not end with a trailing slash.
    pub fn new(base_uri: impl Into<String>) -> Self {
        let uri = base_uri.into();
        let clean_uri = uri.trim_end_matches('/').to_string();
        Self {
            base_uri: clean_uri,
            storage_options: HashMap::new(),
        }
    }

    /// Open every table with these object-store options (credentials, region, endpoint),
    /// as Lance's `storage_options`. Without them, the environment's defaults apply.
    pub fn with_storage_options(mut self, storage_options: HashMap<String, String>) -> Self {
        self.storage_options = storage_options;
        self
    }

    /// Return the normalized base URI.
    pub fn base_uri(&self) -> &str {
        &self.base_uri
    }

    /// The object-store options every table opens with.
    pub fn storage_options(&self) -> &HashMap<String, String> {
        &self.storage_options
    }
}

#[async_trait]
impl LanceNamespace for DirNamespace {
    fn namespace_id(&self) -> String {
        format!("DirNamespace {{ base_uri: '{}' }}", self.base_uri)
    }

    async fn describe_table(&self, request: DescribeTableRequest) -> Result<DescribeTableResponse> {
        let id = request.id.ok_or_else(|| {
            NamespaceError::invalid_input(
                "DirNamespace requires the table identifier to be provided",
            )
        })?;

        if id.len() != 1 {
            return Err(NamespaceError::invalid_input(format!(
                "DirNamespace expects identifiers with a single component, got {:?}",
                id
            )));
        }

        let table_name = &id[0];
        // A name is one path segment: `../other` or `a/b` would open a table outside the root.
        if table_name.is_empty()
            || table_name.contains(['/', '\\'])
            || table_name == "."
            || table_name == ".."
        {
            return Err(NamespaceError::invalid_input(format!(
                "DirNamespace table names can't be empty or contain a path separator, got {table_name:?}"
            )));
        }
        let location = format!("{}/{}.lance", self.base_uri, table_name);

        let mut response = DescribeTableResponse::new();
        response.location = Some(location);
        response.storage_options =
            (!self.storage_options.is_empty()).then(|| self.storage_options.clone());
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn describe_table_refuses_names_outside_the_root() {
        let namespace = DirNamespace::new("/data/tenant_a");
        for name in ["../tenant_b/person", "a/b", "a\\b", "..", ".", ""] {
            let mut request = DescribeTableRequest::new();
            request.id = Some(vec![name.to_string()]);
            assert!(namespace.describe_table(request).await.is_err(), "{name:?}");
        }
        let mut request = DescribeTableRequest::new();
        request.id = Some(vec!["Device Type..v2".to_string()]);
        let response = namespace.describe_table(request).await.unwrap();
        assert_eq!(
            response.location.as_deref(),
            Some("/data/tenant_a/Device Type..v2.lance")
        );
    }

    #[tokio::test]
    async fn describe_table_returns_clean_location() {
        let namespace = DirNamespace::new("s3://bucket/path/");
        let mut request = DescribeTableRequest::new();
        request.id = Some(vec!["users".to_string()]);

        let response = namespace.describe_table(request).await.unwrap();
        assert_eq!(
            response.location.as_deref(),
            Some("s3://bucket/path/users.lance")
        );
    }

    #[tokio::test]
    async fn describe_table_returns_storage_options() {
        let options = HashMap::from([("region".to_string(), "eu-west-1".to_string())]);
        let mut request = DescribeTableRequest::new();
        request.id = Some(vec!["users".to_string()]);
        let plain = DirNamespace::new("s3://bucket/path");
        let response = plain.describe_table(request.clone()).await.unwrap();
        assert_eq!(response.storage_options, None);
        let namespace = plain.with_storage_options(options.clone());
        let response = namespace.describe_table(request).await.unwrap();
        assert_eq!(response.storage_options, Some(options));
    }

    #[tokio::test]
    async fn describe_table_rejects_missing_identifier() {
        let namespace = DirNamespace::new("file:///tmp");
        let request = DescribeTableRequest::new();

        let err = namespace.describe_table(request).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("DirNamespace requires the table identifier"),
            "unexpected error: {err}"
        );
    }

    #[tokio::test]
    async fn describe_table_rejects_multi_component_identifier() {
        let namespace = DirNamespace::new("memory://namespace");
        let mut request = DescribeTableRequest::new();
        request.id = Some(vec!["foo".into(), "bar".into()]);

        let err = namespace.describe_table(request).await.unwrap_err();
        assert!(
            err.to_string()
                .contains("expects identifiers with a single component"),
            "unexpected error: {err}"
        );
    }
}
