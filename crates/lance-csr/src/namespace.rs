// SPDX-License-Identifier: Apache-2.0

//! [`DirNamespace`], a Lance namespace for a directory of datasets: the table `person` under
//! `s3://bucket/graph` is `s3://bucket/graph/person.lance`.
//!
//! [`crate::CypherQuery::execute_with_namespace`] accepts any `LanceNamespace`, so Lance's own
//! `DirectoryNamespace` and REST namespaces work as well. Those can also pin a table version,
//! which this one never does.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use async_trait::async_trait;
use lance::dataset::builder::DatasetBuilder;
use lance::dataset::Dataset;
use lance_namespace::models::{
    CreateTableVersionRequest, CreateTableVersionResponse, DescribeNamespaceRequest,
    DescribeNamespaceResponse, DescribeTableRequest, DescribeTableResponse,
    DescribeTableVersionRequest, DescribeTableVersionResponse, GetTableTagVersionRequest,
    GetTableTagVersionResponse, ListTableBranchesRequest, ListTableBranchesResponse,
    ListTableTagsRequest, ListTableTagsResponse, ListTableVersionsRequest,
    ListTableVersionsResponse, ListTablesRequest, ListTablesResponse, TableExistsRequest,
};
use lance_namespace::{Error as NamespaceError, LanceNamespace, Result};

use crate::error::{GraphError, Result as GraphResult};

static NEXT_SCOPED_NAMESPACE_ID: AtomicU64 = AtomicU64::new(1);

const EXPIRES_AT_MILLIS_KEY: &str = "expires_at_millis";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CloudScheme {
    Aws,
    Azure,
    Gcp,
}

fn cloud_scheme(uri: &str) -> Option<CloudScheme> {
    let (scheme, _) = uri.split_once("://")?;
    match scheme.to_ascii_lowercase().as_str() {
        "s3" | "s3a" | "s3n" | "s3+ddb" => Some(CloudScheme::Aws),
        "az" | "abfs" | "abfss" => Some(CloudScheme::Azure),
        "gs" | "gcs" => Some(CloudScheme::Gcp),
        _ => None,
    }
}

fn has_non_empty(opts: &HashMap<String, String>, keys: &[&str]) -> bool {
    opts.iter().any(|(k, v)| {
        !v.trim().is_empty() && keys.iter().any(|wanted| k.eq_ignore_ascii_case(wanted))
    })
}

fn has_explicit_non_vended_auth(scheme: CloudScheme, opts: &HashMap<String, String>) -> bool {
    let is_true = |keys: &[&str]| {
        opts.iter().any(|(k, v)| {
            keys.iter().any(|wanted| k.eq_ignore_ascii_case(wanted))
                && v.trim().eq_ignore_ascii_case("true")
        })
    };
    match scheme {
        CloudScheme::Aws => {
            is_true(&["aws_skip_signature", "skip_signature"])
                || opts.iter().any(|(k, v)| {
                    k.eq_ignore_ascii_case("aws_provider_scheme")
                        && matches!(v.trim().to_ascii_lowercase().as_str(), "ecs" | "irsa")
                })
        }
        CloudScheme::Azure => is_true(&["azure_skip_signature", "skip_signature"]),
        CloudScheme::Gcp => is_true(&["google_skip_signature", "skip_signature"]),
    }
}

/// Match Lance 15's dynamic cloud credential requirements so a remote namespace response
/// without usable credentials fails closed instead of falling back to ambient credentials.
fn has_usable_cloud_credentials(scheme: CloudScheme, opts: &HashMap<String, String>) -> bool {
    match scheme {
        CloudScheme::Aws => {
            has_non_empty(opts, &["aws_access_key_id", "access_key_id"])
                && has_non_empty(opts, &["aws_secret_access_key", "secret_access_key"])
        }
        CloudScheme::Azure => has_non_empty(
            opts,
            &[
                "azure_storage_sas_token",
                "azure_storage_sas_key",
                "sas_token",
                "sas_key",
                "azure_storage_token",
                "bearer_token",
                "token",
                "azure_storage_account_key",
                "azure_storage_access_key",
                "azure_storage_master_key",
                "access_key",
                "master_key",
                "account_key",
                "azure_client_secret",
            ],
        ),
        CloudScheme::Gcp => has_non_empty(
            opts,
            &[
                "google_storage_token",
                "google_service_account",
                "google_service_account_key",
                "google_service_account_path",
                "service_account",
                "service_account_key",
                "google_application_credentials",
            ],
        ),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NonVendingKind {
    None,
    /// `lance_csr::DirNamespace`: always static/non-vending (may hold static region/endpoint).
    Dir,
    /// Lance's `DirectoryNamespace`: non-vending only when unmanaged and returning `storage_options = None`.
    Directory,
}

fn non_vending_kind(namespace: &dyn LanceNamespace) -> NonVendingKind {
    let id = namespace.namespace_id();
    if id.starts_with("DirNamespace { ") {
        NonVendingKind::Dir
    } else if id.starts_with("DirectoryNamespace { ") {
        NonVendingKind::Directory
    } else {
        NonVendingKind::None
    }
}

#[derive(Clone)]
struct CapturedDescribe {
    location: String,
    version: Option<i64>,
    storage_options: HashMap<String, String>,
}

/// Per-open namespace wrapper that gives each dataset open a unique opaque `namespace_id()`
/// (preventing cross-caller `ObjectStore` cache sharing in Lance), lets
/// `DatasetBuilder::from_namespace` perform a single `describe_table` call while still
/// capturing `location`, `version` and `storage_options`, and refuses silent fallback to
/// ambient cloud credentials on initial open and renewal.
struct ScopedNamespace {
    inner: Arc<dyn LanceNamespace>,
    scoped_id: String,
    non_vending: NonVendingKind,
    initial_version: Option<i64>,
    initial_done: AtomicBool,
    expected_cloud_scheme: Mutex<Option<CloudScheme>>,
    captured: Mutex<Option<CapturedDescribe>>,
}

impl fmt::Debug for ScopedNamespace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScopedNamespace")
            .field("scoped_id", &self.scoped_id)
            .finish()
    }
}

impl ScopedNamespace {
    fn new(inner: Arc<dyn LanceNamespace>, initial_version: Option<i64>) -> Self {
        let id = NEXT_SCOPED_NAMESPACE_ID.fetch_add(1, Ordering::Relaxed);
        let non_vending = non_vending_kind(inner.as_ref());
        Self {
            inner,
            scoped_id: format!("lance-csr-open-{id:x}"),
            non_vending,
            initial_version,
            initial_done: AtomicBool::new(false),
            expected_cloud_scheme: Mutex::new(None),
            captured: Mutex::new(None),
        }
    }

    fn take_captured(&self) -> Option<CapturedDescribe> {
        self.captured
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
    }
}

#[async_trait]
impl LanceNamespace for ScopedNamespace {
    fn namespace_id(&self) -> String {
        self.scoped_id.clone()
    }

    async fn describe_table(
        &self,
        mut request: DescribeTableRequest,
    ) -> Result<DescribeTableResponse> {
        request.vend_credentials = Some(true);
        let is_initial = !self.initial_done.swap(true, Ordering::AcqRel);
        if is_initial && request.version.is_none() {
            request.version = self.initial_version;
        }
        let mut response = self.inner.describe_table(request).await?;
        if is_initial {
            if let Some(location) = response.location.clone() {
                let raw_storage_options = response.storage_options.clone().unwrap_or_default();
                if let Some(scheme) = cloud_scheme(&location) {
                    let managed = response.managed_versioning == Some(true);
                    let allow_ambient = !managed
                        && match self.non_vending {
                            NonVendingKind::Dir => true,
                            NonVendingKind::Directory => response.storage_options.is_none(),
                            NonVendingKind::None => false,
                        };
                    if !allow_ambient {
                        let opts = response.storage_options.as_mut();
                        let explicit_non_vended = opts
                            .as_deref()
                            .is_some_and(|o| has_explicit_non_vended_auth(scheme, o));
                        if !explicit_non_vended {
                            let usable = opts
                                .as_deref()
                                .is_some_and(|o| has_usable_cloud_credentials(scheme, o));
                            if !usable {
                                return Err(lance_namespace::NamespaceError::Unauthenticated {
                                    message: "Namespace did not vend usable credentials for \
                                              remote table location; refusing ambient fallback"
                                        .to_string(),
                                }
                                .into());
                            }
                            *self
                                .expected_cloud_scheme
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner) = Some(scheme);
                            // Defense in depth: pin AWS to token credentials so Lance cannot
                            // fall through to DefaultCredentialsChain.
                            if scheme == CloudScheme::Aws {
                                if let Some(opts_mut) = response.storage_options.as_mut() {
                                    if !opts_mut
                                        .keys()
                                        .any(|k| k.eq_ignore_ascii_case("aws_provider_scheme"))
                                    {
                                        opts_mut.insert(
                                            "aws_provider_scheme".to_string(),
                                            "token".to_string(),
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
                let captured = CapturedDescribe {
                    location,
                    version: response.version,
                    storage_options: raw_storage_options,
                };
                *self.captured.lock().unwrap_or_else(PoisonError::into_inner) = Some(captured);
            }
        } else {
            let expected_scheme = *self
                .expected_cloud_scheme
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(scheme) = expected_scheme {
                let valid_renewal = response.storage_options.as_ref().is_some_and(|opts| {
                    has_usable_cloud_credentials(scheme, opts)
                        || has_explicit_non_vended_auth(scheme, opts)
                });
                if !valid_renewal {
                    return Err(lance_namespace::NamespaceError::Unauthenticated {
                        message: "Namespace credential renewal did not return usable credentials; \
                                  refusing stale or ambient fallback"
                            .to_string(),
                    }
                    .into());
                }
            }
        }
        Ok(response)
    }

    async fn list_table_versions(
        &self,
        request: ListTableVersionsRequest,
    ) -> Result<ListTableVersionsResponse> {
        self.inner.list_table_versions(request).await
    }

    async fn describe_table_version(
        &self,
        request: DescribeTableVersionRequest,
    ) -> Result<DescribeTableVersionResponse> {
        self.inner.describe_table_version(request).await
    }

    async fn create_table_version(
        &self,
        request: CreateTableVersionRequest,
    ) -> Result<CreateTableVersionResponse> {
        self.inner.create_table_version(request).await
    }

    async fn list_table_tags(
        &self,
        request: ListTableTagsRequest,
    ) -> Result<ListTableTagsResponse> {
        self.inner.list_table_tags(request).await
    }

    async fn get_table_tag_version(
        &self,
        request: GetTableTagVersionRequest,
    ) -> Result<GetTableTagVersionResponse> {
        self.inner.get_table_tag_version(request).await
    }

    async fn list_table_branches(
        &self,
        request: ListTableBranchesRequest,
    ) -> Result<ListTableBranchesResponse> {
        self.inner.list_table_branches(request).await
    }

    async fn table_exists(&self, request: TableExistsRequest) -> Result<()> {
        self.inner.table_exists(request).await
    }

    async fn describe_namespace(
        &self,
        request: DescribeNamespaceRequest,
    ) -> Result<DescribeNamespaceResponse> {
        self.inner.describe_namespace(request).await
    }

    async fn list_tables(&self, request: ListTablesRequest) -> Result<ListTablesResponse> {
        self.inner.list_tables(request).await
    }
}

fn ns_config_error(message: impl Into<String>) -> GraphError {
    GraphError::ConfigError {
        message: message.into(),
        location: snafu::Location::new(file!(), line!(), column!()),
    }
}

/// Remove userinfo, query parameters and fragments from a URI so signed URLs or
/// embedded credentials are never echoed in error messages.
pub(crate) fn redact_uri(uri: &str) -> String {
    let without_query = uri.split(['?', '#']).next().unwrap_or(uri);
    if let Some(scheme_end) = without_query.find("://") {
        let rest = &without_query[scheme_end + 3..];
        let authority_end = rest.find('/').unwrap_or(rest.len());
        let authority = &rest[..authority_end];
        if let Some(at_pos) = authority.rfind('@') {
            return format!("{}://{}", &without_query[..scheme_end], &rest[at_pos + 1..]);
        }
    }
    without_query.to_string()
}

/// Scrub query strings (such as pre-signed URL tokens), embedded URL credentials,
/// bearer tokens and sensitive `key=value` parameters from an error string.
pub(crate) fn redact_error_message(message: &str) -> String {
    const SENSITIVE_KEYS: &[&str] = &[
        "aws_secret_access_key=",
        "aws_session_token=",
        "x-amz-security-token=",
        "x-amz-signature=",
        "access_token=",
        "refresh_token=",
        "api_key=",
        "apikey=",
        "secret_key=",
        "password=",
        "passwd=",
        "secret=",
        "token=",
        "signature=",
    ];

    let mut out = String::with_capacity(message.len());
    let mut rest = message;
    while !rest.is_empty() {
        let bytes = rest.as_bytes();
        // Redact `Bearer <token>` (case-insensitive) without slicing mid-UTF-8 character.
        if bytes
            .get(..7)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"bearer "))
        {
            out.push_str("Bearer <redacted>");
            rest = &rest[7..];
            let token_end = rest
                .find(|c: char| {
                    c.is_whitespace() || matches!(c, '"' | '\'' | ',' | ')' | ']' | '}')
                })
                .unwrap_or(rest.len());
            rest = &rest[token_end..];
            continue;
        }
        // Redact sensitive `key=value` pairs (case-insensitive, word-boundary start).
        let at_word_start = out
            .chars()
            .next_back()
            .is_none_or(|c| !c.is_ascii_alphanumeric() && c != '_');
        if at_word_start {
            if let Some(&key) = SENSITIVE_KEYS.iter().find(|k| {
                bytes
                    .get(..k.len())
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case(k.as_bytes()))
            }) {
                out.push_str(&rest[..key.len()]);
                out.push_str("<redacted>");
                rest = &rest[key.len()..];
                let val_end = rest
                    .find(|c: char| {
                        c.is_whitespace()
                            || matches!(c, '"' | '\'' | ',' | ')' | ']' | '}' | '&' | ';')
                    })
                    .unwrap_or(rest.len());
                rest = &rest[val_end..];
                continue;
            }
        }
        // Redact URLs starting right here (`scheme://...`) so earlier text is never skipped.
        if let Some(scheme_len) = url_scheme_prefix_len(rest) {
            let after_scheme = &rest[scheme_len + 3..];
            let url_end = after_scheme
                .find(|c: char| {
                    c.is_whitespace() || matches!(c, '"' | '\'' | ')' | ']' | '}' | ',' | '>')
                })
                .unwrap_or(after_scheme.len());
            let full_end = scheme_len + 3 + url_end;
            let url = &rest[..full_end];
            if url.contains('?') || url.contains('@') {
                out.push_str(&redact_uri(url));
            } else {
                out.push_str(url);
            }
            rest = &rest[full_end..];
            continue;
        }
        let next = rest.chars().next().map_or(1, char::len_utf8);
        out.push_str(&rest[..next]);
        rest = &rest[next..];
    }
    out
}

/// If `s` begins with a valid URI scheme followed by `://`, return the scheme length.
fn url_scheme_prefix_len(s: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    if !bytes.first().is_some_and(u8::is_ascii_alphabetic) {
        return None;
    }
    let mut i = 1;
    while i < bytes.len()
        && (bytes[i].is_ascii_alphanumeric() || matches!(bytes[i], b'+' | b'-' | b'.'))
    {
        i += 1;
    }
    bytes.get(i..i + 3).filter(|sep| *sep == b"://").map(|_| i)
}

/// Resolve `table_id` through `namespace` using Lance's native `DatasetBuilder::from_namespace`
/// so both credential vending (`StorageOptionsAccessor`) and catalogue-managed versioning
/// (`ExternalManifestCommitHandler` / `LanceNamespaceExternalManifestStore`) are installed from
/// one `describe_table` call.
///
/// Pinning priority: explicit `requested_version`, then `DescribeTableResponse.version`, then
/// the namespace's latest version. Each open gets an isolated `namespace_id()` so distinct
/// callers never share a cached `ObjectStore`.
pub(crate) async fn open_namespace_dataset(
    namespace: Arc<dyn LanceNamespace>,
    table_id: &[String],
    requested_version: Option<u64>,
) -> GraphResult<(String, HashMap<String, String>, Dataset)> {
    if table_id.is_empty() || table_id.iter().any(String::is_empty) {
        return Err(ns_config_error(
            "Namespace table identifier must contain at least one non-empty component",
        ));
    }
    let table_name = table_id.join(".");
    let initial_version = requested_version
        .map(i64::try_from)
        .transpose()
        .map_err(|_| {
            ns_config_error(format!(
                "Requested version for table '{table_name}' exceeds maximum supported version"
            ))
        })?;

    let scoped = Arc::new(ScopedNamespace::new(namespace, initial_version));
    let mut builder = DatasetBuilder::from_namespace(scoped.clone(), table_id.to_vec())
        .await
        .map_err(|e| {
            ns_config_error(format!(
                "Namespace failed to resolve table '{table_name}': {}",
                redact_error_message(&e.to_string())
            ))
        })?;

    let captured = scoped
        .take_captured()
        .filter(|c| !c.location.trim().is_empty())
        .ok_or_else(|| {
            ns_config_error(format!(
                "Namespace did not provide a location for table '{table_name}'"
            ))
        })?;
    let response_version = captured
        .version
        .map(u64::try_from)
        .transpose()
        .map_err(|_| {
            ns_config_error(format!(
                "Namespace returned a negative version for table '{table_name}'"
            ))
        })?;
    let effective_version = requested_version.or(response_version);
    if let Some(version) = effective_version {
        builder = builder.with_version(version);
    }

    let safe_location = redact_uri(&captured.location);
    let dataset = builder.load().await.map_err(|e| {
        ns_config_error(format!(
            "Failed to open dataset for table '{table_name}' at {safe_location}: {}",
            redact_error_message(&e.to_string())
        ))
    })?;

    if let Some(expected) = effective_version {
        let actual = dataset.manifest().version;
        if actual != expected {
            return Err(ns_config_error(format!(
                "Namespace opened table '{table_name}' at version {actual}, expected pinned version {expected}"
            )));
        }
    }

    Ok((captured.location, captured.storage_options, dataset))
}

/// Legacy borrowed namespace resolution for `EngineSource::open_namespace(&dyn LanceNamespace, _)`.
///
/// Because a borrowed reference cannot be retained for manifest resolution or credential renewal,
/// this explicitly rejects `managed_versioning = true` and expiring vended credentials
/// (`expires_at_millis`), directing callers to `EngineSource::open_namespace_arc` or
/// `EngineSource::open_namespace_table`.
pub(crate) async fn open_borrowed_namespace_table(
    namespace: &dyn LanceNamespace,
    table_name: &str,
) -> GraphResult<(String, HashMap<String, String>, Dataset)> {
    let mut request = DescribeTableRequest::new();
    request.id = Some(vec![table_name.to_string()]);
    request.vend_credentials = Some(true);
    let response = namespace.describe_table(request).await.map_err(|e| {
        ns_config_error(format!(
            "Namespace failed to resolve table '{table_name}': {}",
            redact_error_message(&e.to_string())
        ))
    })?;
    if response.managed_versioning == Some(true) {
        return Err(ns_config_error(format!(
            "Table '{table_name}' uses managed_versioning; borrowed EngineSource::open_namespace \
             cannot retain the namespace client. Use EngineSource::open_namespace_arc or \
             EngineSource::open_namespace_table instead"
        )));
    }
    let storage_options = response.storage_options.unwrap_or_default();
    if storage_options
        .keys()
        .any(|k| k.eq_ignore_ascii_case(EXPIRES_AT_MILLIS_KEY))
    {
        return Err(ns_config_error(format!(
            "Table '{table_name}' returned expiring vended credentials; borrowed \
             EngineSource::open_namespace cannot retain the namespace client for renewal. \
             Use EngineSource::open_namespace_arc or EngineSource::open_namespace_table instead"
        )));
    }
    let location = response
        .location
        .filter(|loc| !loc.trim().is_empty())
        .ok_or_else(|| {
            ns_config_error(format!(
                "Namespace did not provide a location for table '{table_name}'"
            ))
        })?;
    let response_version = response
        .version
        .map(u64::try_from)
        .transpose()
        .map_err(|_| {
            ns_config_error(format!(
                "Namespace returned a negative version for table '{table_name}'"
            ))
        })?;
    let safe_location = redact_uri(&location);
    let dataset = crate::engine::open_lance_dataset(&location, response_version, &storage_options)
        .await
        .map_err(|e| {
            ns_config_error(format!(
                "Failed to open dataset for table '{table_name}' at {safe_location}: {}",
                redact_error_message(&e.to_string())
            ))
        })?;
    Ok((location, storage_options, dataset))
}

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

    #[test]
    fn redact_uri_and_error_message_strip_secrets() {
        assert_eq!(
            redact_uri("https://user:pass@storage.example/bucket/t.lance?X-Amz-Signature=abc#frag"),
            "https://storage.example/bucket/t.lance"
        );
        assert_eq!(
            redact_uri("s3://bucket/path/table.lance"),
            "s3://bucket/path/table.lance"
        );
        let msg = "Error: Bearer eyJbefore-url failed GET https://s3.example/t?X-Amz-Signature=secret123 in 812µs with aws_secret_access_key=super-aws-key and Bearer eyJafter.jwt";
        let clean = redact_error_message(msg);
        assert!(!clean.contains("eyJbefore-url"), "{clean}");
        assert!(!clean.contains("secret123"), "{clean}");
        assert!(!clean.contains("super-aws-key"), "{clean}");
        assert!(!clean.contains("eyJafter"), "{clean}");
        assert!(clean.contains("https://s3.example/t"), "{clean}");
        assert!(clean.contains("812µs"), "{clean}");
        assert!(clean.contains("Bearer <redacted>"), "{clean}");
    }
}
