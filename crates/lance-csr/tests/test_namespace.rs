// SPDX-License-Identifier: Apache-2.0

//! Integration tests for generalized namespace-backed Lance tables:
//! - Catalogue-managed versioning (`managed_versioning = true`) where v2 is only discoverable
//!   through `list_table_versions` / `describe_table_version`
//! - Version pinning priority, hierarchical table IDs, and borrowed `open_namespace` guardrails
//! - Instrumented S3-compatible loopback store enforcing distinct grants, token renewal during
//!   multi-batch reads, failed renewal, same-ID caller isolation, and error redaction
//! - Lazy construction with `use_csr = false` (zero physical data-file reads before execution)
//! - Atomic multi-table `checkout_latest()`, unfinished streams, rotated credentials with
//!   unchanged data, changed location with unchanged version, and drop-and-recreate

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use arrow_array::{Array, Int64Array, RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use futures::StreamExt;
use lance::dataset::{Dataset, WriteMode, WriteParams};
use lance_csr::engine::{EngineOptions, PersistCsr};
use lance_csr::{CypherEngine, CypherQuery, EngineSource, GraphConfig, SqlEngine};
use lance_namespace::models::{
    DescribeTableRequest, DescribeTableResponse, DescribeTableVersionRequest,
    DescribeTableVersionResponse, ListTableVersionsRequest, ListTableVersionsResponse,
    TableVersion,
};
use lance_namespace::{LanceNamespace, NamespaceError, Result as NamespaceResult};
use tempfile::TempDir;

// ---------------------------------------------------------------------------
// Synthetic dataset helpers
// ---------------------------------------------------------------------------

fn person_batch(ids: &[i64], names: &[&str], ages: &[i64], wide_cols: usize) -> RecordBatch {
    let mut fields = vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
        Field::new("age", DataType::Int64, false),
    ];
    let mut arrays: Vec<Arc<dyn Array>> = vec![
        Arc::new(Int64Array::from(ids.to_vec())),
        Arc::new(StringArray::from(names.to_vec())),
        Arc::new(Int64Array::from(ages.to_vec())),
    ];
    let payload = "x".repeat(256);
    for c in 0..wide_cols {
        fields.push(Field::new(format!("wide_{c}"), DataType::Utf8, false));
        let col: Vec<String> = ids.iter().map(|id| format!("{payload}-{c}-{id}")).collect();
        arrays.push(Arc::new(StringArray::from(col)));
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

fn edge_batch(src: &[i64], dst: &[i64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("src", DataType::Int64, false),
        Field::new("dst", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(src.to_vec())),
            Arc::new(Int64Array::from(dst.to_vec())),
        ],
    )
    .unwrap()
}

async fn write_lance(path: &Path, batch: RecordBatch, mode: WriteMode) {
    let schema = batch.schema();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    let params = WriteParams {
        mode,
        ..Default::default()
    };
    Dataset::write(reader, path.to_str().unwrap(), Some(params))
        .await
        .unwrap();
}

fn find_manifest_file(table_dir: &Path, version: u64) -> PathBuf {
    let versions_dir = table_dir.join("_versions");
    let entries: Vec<PathBuf> = std::fs::read_dir(&versions_dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().and_then(|e| e.to_str()) == Some("manifest"))
        .collect();
    // V1 naming is `<version>.manifest`; V2 naming is `<u64::MAX - version>.manifest`.
    let v1_name = format!("{version}.manifest");
    let v2_name = format!("{:020}.manifest", u64::MAX - version);
    entries
        .into_iter()
        .find(|p| {
            let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
            name == v1_name || name == v2_name
        })
        .unwrap_or_else(|| panic!("manifest for version {version} not found in {versions_dir:?}"))
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn single_i64(batch: &RecordBatch) -> i64 {
    batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

fn sorted_strings(batch: &RecordBatch, col: usize) -> Vec<String> {
    let arr = batch
        .column(col)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let mut vals: Vec<String> = (0..arr.len()).map(|i| arr.value(i).to_string()).collect();
    vals.sort();
    vals
}

fn graph_config() -> GraphConfig {
    GraphConfig::builder()
        .node_table("Person", "id")
        .rel_table("KNOWS", "Person", "Person", "src", "dst")
        .build()
        .unwrap()
}

// ---------------------------------------------------------------------------
// Managed-versioning test namespace (v2 hidden outside `_versions/`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct ManagedTableEntry {
    location: String,
    pinned_version: Option<i64>,
    versions: Vec<TableVersion>,
    managed_versioning: bool,
    storage_options: Option<HashMap<String, String>>,
    denied: bool,
}

#[derive(Debug)]
struct ManagedTestNamespace {
    id: String,
    tables: Mutex<HashMap<Vec<String>, ManagedTableEntry>>,
    ops: Mutex<Vec<String>>,
}

impl ManagedTestNamespace {
    fn new(id: &str) -> Self {
        Self {
            id: id.to_string(),
            tables: Mutex::new(HashMap::new()),
            ops: Mutex::new(Vec::new()),
        }
    }

    fn insert(&self, table_id: Vec<String>, entry: ManagedTableEntry) {
        self.tables.lock().unwrap().insert(table_id, entry);
    }

    fn update(&self, table_id: &[String], f: impl FnOnce(&mut ManagedTableEntry)) {
        let mut guard = self.tables.lock().unwrap();
        let entry = guard.get_mut(table_id).expect("table exists");
        f(entry);
    }

    fn ops(&self) -> Vec<String> {
        self.ops.lock().unwrap().clone()
    }

    fn clear_ops(&self) {
        self.ops.lock().unwrap().clear();
    }
}

#[async_trait]
impl LanceNamespace for ManagedTestNamespace {
    fn namespace_id(&self) -> String {
        self.id.clone()
    }

    async fn describe_table(
        &self,
        request: DescribeTableRequest,
    ) -> NamespaceResult<DescribeTableResponse> {
        let id = request.id.clone().unwrap_or_default();
        self.ops.lock().unwrap().push(format!(
            "describe_table:{}:{:?}",
            id.join("/"),
            request.version
        ));
        let entry = self
            .tables
            .lock()
            .unwrap()
            .get(&id)
            .cloned()
            .ok_or_else(|| {
                lance::Error::from(NamespaceError::TableNotFound {
                    message: format!("table {id:?} not found"),
                })
            })?;
        if entry.denied {
            return Err(NamespaceError::PermissionDenied {
                message: format!("denied access to {id:?}"),
            }
            .into());
        }
        let mut resp = DescribeTableResponse::new();
        resp.location = Some(entry.location);
        resp.version = entry.pinned_version;
        resp.managed_versioning = Some(entry.managed_versioning);
        resp.storage_options = entry.storage_options;
        Ok(resp)
    }

    async fn list_table_versions(
        &self,
        request: ListTableVersionsRequest,
    ) -> NamespaceResult<ListTableVersionsResponse> {
        let id = request.id.clone().unwrap_or_default();
        self.ops
            .lock()
            .unwrap()
            .push(format!("list_table_versions:{}", id.join("/")));
        let entry = self
            .tables
            .lock()
            .unwrap()
            .get(&id)
            .cloned()
            .ok_or_else(|| {
                lance::Error::from(NamespaceError::TableNotFound {
                    message: format!("table {id:?} not found"),
                })
            })?;
        if entry.denied {
            return Err(NamespaceError::PermissionDenied {
                message: "denied".to_string(),
            }
            .into());
        }
        let mut versions = entry.versions;
        if request.descending == Some(true) {
            versions.sort_by_key(|a| std::cmp::Reverse(a.version));
        } else {
            versions.sort_by_key(|a| a.version);
        }
        if let Some(limit) = request.limit {
            versions.truncate(limit.max(0) as usize);
        }
        Ok(ListTableVersionsResponse::new(versions))
    }

    async fn describe_table_version(
        &self,
        request: DescribeTableVersionRequest,
    ) -> NamespaceResult<DescribeTableVersionResponse> {
        let id = request.id.clone().unwrap_or_default();
        self.ops.lock().unwrap().push(format!(
            "describe_table_version:{}:{:?}",
            id.join("/"),
            request.version
        ));
        let entry = self
            .tables
            .lock()
            .unwrap()
            .get(&id)
            .cloned()
            .ok_or_else(|| {
                lance::Error::from(NamespaceError::TableNotFound {
                    message: format!("table {id:?} not found"),
                })
            })?;
        if entry.denied {
            return Err(NamespaceError::PermissionDenied {
                message: "denied".to_string(),
            }
            .into());
        }
        let wanted = request.version;
        let tv = match wanted {
            Some(v) => entry.versions.into_iter().find(|tv| tv.version == v),
            None => entry.versions.into_iter().max_by_key(|tv| tv.version),
        }
        .ok_or_else(|| {
            lance::Error::from(NamespaceError::TableVersionNotFound {
                message: format!("version {wanted:?} not found"),
            })
        })?;
        Ok(DescribeTableVersionResponse::new(tv))
    }
}

/// Build a table whose v1 manifest lives in `_versions/` (visible to storage listing)
/// and whose v2 manifest has been moved into `catalog_manifests/` (only visible through the
/// catalogue's `managed_versioning = true` version endpoints).
async fn build_hidden_v2_table(table_dir: &Path) -> (String, String) {
    write_lance(
        table_dir,
        person_batch(&[1, 2], &["Alice", "Bob"], &[25, 35], 0),
        WriteMode::Create,
    )
    .await;
    write_lance(
        table_dir,
        person_batch(&[3], &["Carol"], &[45], 0),
        WriteMode::Append,
    )
    .await;

    let v1_path = find_manifest_file(table_dir, 1);
    let v2_orig = find_manifest_file(table_dir, 2);
    let managed_dir = table_dir.join("catalog_manifests");
    std::fs::create_dir_all(&managed_dir).unwrap();
    let v2_hidden = managed_dir.join("v2.manifest");
    std::fs::rename(&v2_orig, &v2_hidden).unwrap();

    // Object-store relative paths for local filesystem root (`/` stripped).
    let rel = |p: &Path| p.to_str().unwrap().trim_start_matches('/').to_string();
    (rel(&v1_path), rel(&v2_hidden))
}

// ---------------------------------------------------------------------------
// Minimal in-process S3-compatible loopback server with grant enforcement
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
struct Grant {
    access_key: String,
    token: String,
    active: bool,
    expires_at_ms: Option<u64>,
}

#[derive(Debug, Clone)]
struct RecordedRead {
    token: String,
    is_data: bool,
    bytes: usize,
}

#[derive(Default)]
struct S3State {
    grants: Vec<Grant>,
    reads: Vec<RecordedRead>,
    rejected: usize,
    /// Optional per-data-GET delay when a specific token is used, to deterministically span
    /// credential expiry across a multi-batch stream.
    slow_token: Option<(String, Duration)>,
}

struct TestS3Server {
    endpoint: String,
    bucket: String,
    state: Arc<Mutex<S3State>>,
    stop: Arc<AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl TestS3Server {
    fn start(root: PathBuf, bucket: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind loopback");
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let endpoint = format!("http://127.0.0.1:{}", addr.port());
        let state = Arc::new(Mutex::new(S3State::default()));
        let stop = Arc::new(AtomicBool::new(false));
        let bucket_owned = bucket.to_string();

        let state_bg = state.clone();
        let slow_gate_bg = Arc::new(Mutex::new(()));
        let stop_bg = stop.clone();
        let bucket_bg = bucket_owned.clone();

        let handle = std::thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let root = root.clone();
                        let state = state_bg.clone();
                        let slow_gate = slow_gate_bg.clone();
                        let bucket = bucket_bg.clone();
                        std::thread::spawn(move || {
                            let _ =
                                handle_s3_connection(stream, &root, &bucket, &state, &slow_gate);
                        });
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });

        Self {
            endpoint,
            bucket: bucket_owned,
            state,
            stop,
            handle: Some(handle),
        }
    }

    fn add_grant(&self, access_key: &str, token: &str, expires_at_ms: Option<u64>) {
        self.state.lock().unwrap().grants.push(Grant {
            access_key: access_key.to_string(),
            token: token.to_string(),
            active: true,
            expires_at_ms,
        });
    }

    fn revoke_token(&self, token: &str) {
        for grant in &mut self.state.lock().unwrap().grants {
            if grant.token == token {
                grant.active = false;
            }
        }
    }

    fn set_slow_token(&self, token: Option<(&str, Duration)>) {
        self.state.lock().unwrap().slow_token = token.map(|(t, d)| (t.to_string(), d));
    }

    fn storage_options_for(
        &self,
        access_key: &str,
        secret_key: &str,
        token: &str,
        expires_at_ms: Option<u64>,
        refresh_offset_ms: Option<u64>,
    ) -> HashMap<String, String> {
        let mut opts = HashMap::from([
            ("aws_endpoint".to_string(), self.endpoint.clone()),
            ("aws_allow_http".to_string(), "true".to_string()),
            ("aws_region".to_string(), "us-east-1".to_string()),
            (
                "aws_virtual_hosted_style_request".to_string(),
                "false".to_string(),
            ),
            ("aws_access_key_id".to_string(), access_key.to_string()),
            ("aws_secret_access_key".to_string(), secret_key.to_string()),
            ("aws_session_token".to_string(), token.to_string()),
        ]);
        if let Some(exp) = expires_at_ms {
            opts.insert("expires_at_millis".to_string(), exp.to_string());
        }
        if let Some(off) = refresh_offset_ms {
            opts.insert("refresh_offset_millis".to_string(), off.to_string());
        }
        opts
    }

    fn s3_uri(&self, key_prefix: &str) -> String {
        format!(
            "s3://{}/{}",
            self.bucket,
            key_prefix.trim_start_matches('/')
        )
    }

    fn reset_reads(&self) {
        let mut st = self.state.lock().unwrap();
        st.reads.clear();
        st.rejected = 0;
    }

    fn data_reads(&self) -> (usize, usize) {
        let st = self.state.lock().unwrap();
        let count = st.reads.iter().filter(|r| r.is_data).count();
        let bytes = st.reads.iter().filter(|r| r.is_data).map(|r| r.bytes).sum();
        (count, bytes)
    }

    fn tokens_seen(&self) -> Vec<String> {
        self.state
            .lock()
            .unwrap()
            .reads
            .iter()
            .map(|r| r.token.clone())
            .collect()
    }

    fn rejected_count(&self) -> usize {
        self.state.lock().unwrap().rejected
    }
}

impl Drop for TestS3Server {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(b) = u8::from_str_radix(hex, 16) {
                    out.push(b);
                    i += 3;
                    continue;
                }
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn parse_access_key(auth: &str) -> Option<&str> {
    let idx = auth.find("Credential=")?;
    let rest = &auth[idx + "Credential=".len()..];
    rest.split('/').next()
}

fn collect_files(root: &Path, dir: &Path, out: &mut Vec<(String, u64)>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            collect_files(root, &path, out);
        } else if let Ok(meta) = path.metadata() {
            if let Ok(rel) = path.strip_prefix(root) {
                let key = rel.to_string_lossy().replace('\\', "/");
                out.push((key, meta.len()));
            }
        }
    }
}

fn write_http(
    stream: &mut std::net::TcpStream,
    status: &str,
    content_type: &str,
    extra_headers: &[(&str, String)],
    body: &[u8],
    send_body: bool,
) -> std::io::Result<()> {
    write!(
        stream,
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    )?;
    for (k, v) in extra_headers {
        write!(stream, "{k}: {v}\r\n")?;
    }
    write!(stream, "\r\n")?;
    if send_body {
        stream.write_all(body)?;
    }
    stream.flush()
}

fn handle_s3_connection(
    mut stream: std::net::TcpStream,
    root: &Path,
    bucket: &str,
    state: &Arc<Mutex<S3State>>,
    slow_gate: &Arc<Mutex<()>>,
) -> std::io::Result<()> {
    stream.set_nonblocking(false)?;
    stream.set_read_timeout(Some(Duration::from_secs(5)))?;

    let mut reader = BufReader::new(stream.try_clone()?);
    let mut request_line = String::new();
    if reader.read_line(&mut request_line)? == 0 {
        return Ok(());
    }
    let parts: Vec<&str> = request_line.split_whitespace().collect();
    if parts.len() < 2 {
        return Ok(());
    }
    let method = parts[0];
    let target = parts[1];

    let mut headers: HashMap<String, String> = HashMap::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line)? == 0 {
            break;
        }
        let trimmed = line.trim_end_matches(['\r', '\n']);
        if trimmed.is_empty() {
            break;
        }
        if let Some((k, v)) = trimmed.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }

    // Authorize against active non-expired grants.
    let auth_key = headers
        .get("authorization")
        .and_then(|v| parse_access_key(v))
        .unwrap_or("");
    let sec_token = headers
        .get("x-amz-security-token")
        .map(String::as_str)
        .unwrap_or("");

    let now = now_millis();
    let authorized = {
        let mut st = state.lock().unwrap();
        let ok = st.grants.iter().any(|g| {
            g.active
                && g.access_key == auth_key
                && g.token == sec_token
                && g.expires_at_ms.is_none_or(|exp| now <= exp)
        });
        if !ok {
            st.rejected += 1;
        }
        ok
    };
    if !authorized {
        let body = b"<Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>";
        return write_http(
            &mut stream,
            "403 Forbidden",
            "application/xml",
            &[],
            body,
            method != "HEAD",
        );
    }

    let (raw_path, query) = target.split_once('?').unwrap_or((target, ""));
    let path = percent_decode(raw_path);
    let bucket_prefix = format!("/{bucket}");
    let key = path
        .strip_prefix(&bucket_prefix)
        .unwrap_or("")
        .trim_start_matches('/');

    // ListObjectsV2: GET /<bucket>?list-type=2...
    if method == "GET" && key.is_empty() && query.contains("list-type=2") {
        let mut prefix = String::new();
        for pair in query.split('&') {
            if let Some((k, v)) = pair.split_once('=') {
                if k == "prefix" {
                    prefix = percent_decode(v);
                }
            }
        }
        let mut files = Vec::new();
        collect_files(root, root, &mut files);
        files.sort_by(|a, b| a.0.cmp(&b.0));
        files.retain(|(k, _)| k.starts_with(&prefix));

        let mut xml = String::from(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\
             <ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">",
        );
        xml.push_str(&format!("<Name>{bucket}</Name>"));
        xml.push_str(&format!("<KeyCount>{}</KeyCount>", files.len()));
        xml.push_str("<IsTruncated>false</IsTruncated>");
        for (k, size) in &files {
            xml.push_str(&format!(
                "<Contents><Key>{k}</Key>\
                 <LastModified>2026-01-01T00:00:00.000Z</LastModified>\
                 <ETag>\"0\"</ETag><Size>{size}</Size></Contents>"
            ));
        }
        xml.push_str("</ListBucketResult>");
        state.lock().unwrap().reads.push(RecordedRead {
            token: sec_token.to_string(),
            is_data: false,
            bytes: 0,
        });
        return write_http(
            &mut stream,
            "200 OK",
            "application/xml",
            &[],
            xml.as_bytes(),
            true,
        );
    }

    let file_path = root.join(key);
    let Ok(bytes) = std::fs::read(&file_path) else {
        let body = b"<Error><Code>NoSuchKey</Code><Message>Not Found</Message></Error>";
        return write_http(
            &mut stream,
            "404 Not Found",
            "application/xml",
            &[],
            body,
            method != "HEAD",
        );
    };

    let total = bytes.len();
    let is_data = key.contains("/data/");

    if is_data && method == "GET" {
        let delay = state
            .lock()
            .unwrap()
            .slow_token
            .as_ref()
            .and_then(|(t, d)| (t == sec_token).then_some(*d));
        if let Some(d) = delay {
            let _guard = slow_gate.lock().unwrap();
            std::thread::sleep(d);
        }
    }

    if method == "HEAD" {
        let extra = vec![
            ("ETag", format!("\"{total}\"")),
            ("Last-Modified", "Thu, 01 Jan 2026 00:00:00 GMT".to_string()),
        ];
        return write_http(
            &mut stream,
            "200 OK",
            "application/octet-stream",
            &extra,
            &bytes,
            false,
        );
    }

    if let Some(range_hdr) = headers.get("range") {
        if let Some(spec) = range_hdr.strip_prefix("bytes=") {
            let (start_s, end_s) = spec.split_once('-').unwrap_or((spec, ""));
            let start: usize = start_s.parse().unwrap_or(0);
            let end: usize = if end_s.is_empty() {
                total.saturating_sub(1)
            } else {
                end_s.parse::<usize>().unwrap_or(total - 1).min(total - 1)
            };
            if start <= end && end < total {
                let slice = &bytes[start..=end];
                state.lock().unwrap().reads.push(RecordedRead {
                    token: sec_token.to_string(),
                    is_data,
                    bytes: slice.len(),
                });
                let extra = vec![
                    ("Content-Range", format!("bytes {start}-{end}/{total}")),
                    ("ETag", format!("\"{total}\"")),
                    ("Accept-Ranges", "bytes".to_string()),
                ];
                return write_http(
                    &mut stream,
                    "206 Partial Content",
                    "application/octet-stream",
                    &extra,
                    slice,
                    true,
                );
            }
        }
    }

    state.lock().unwrap().reads.push(RecordedRead {
        token: sec_token.to_string(),
        is_data,
        bytes: total,
    });
    let extra = vec![
        ("ETag", format!("\"{total}\"")),
        ("Accept-Ranges", "bytes".to_string()),
    ];
    write_http(
        &mut stream,
        "200 OK",
        "application/octet-stream",
        &extra,
        &bytes,
        true,
    )
}

// ---------------------------------------------------------------------------
// 1. Managed-versioning regression + pinning + legacy borrowed guardrails
// ---------------------------------------------------------------------------

#[tokio::test]
async fn managed_versioning_discovers_v2_only_through_catalogue() {
    let tmp = TempDir::new().unwrap();
    let table_dir = tmp.path().join("person.lance");
    let (v1_manifest, v2_manifest) = build_hidden_v2_table(&table_dir).await;

    // Control: ordinary URI storage discovery only sees v1 because v2's manifest is outside `_versions/`.
    let uri_source = EngineSource::open_lance(table_dir.to_str().unwrap(), None, HashMap::new())
        .await
        .unwrap();
    assert_eq!(uri_source.lance_version(), Some(1));

    let ns = Arc::new(ManagedTestNamespace::new("managed-cat"));
    let table_id = vec![
        "org".to_string(),
        "archive".to_string(),
        "person".to_string(),
    ];
    ns.insert(
        table_id.clone(),
        ManagedTableEntry {
            location: table_dir.to_str().unwrap().to_string(),
            pinned_version: None,
            versions: vec![
                TableVersion::new(1, v1_manifest.clone()),
                TableVersion::new(2, v2_manifest.clone()),
            ],
            managed_versioning: true,
            storage_options: None,
            denied: false,
        },
    );

    // Pinned reader stays at v1 and records describe_table + describe_table_version(1).
    let pinned_src = EngineSource::open_namespace_table(ns.clone(), table_id.clone(), Some(1))
        .await
        .unwrap();
    assert_eq!(pinned_src.lance_version(), Some(1));
    let pinned_ops = ns.ops();
    assert_eq!(
        pinned_ops
            .iter()
            .filter(|op| op.starts_with("describe_table:"))
            .count(),
        1,
        "must issue only one describe_table call: {pinned_ops:?}"
    );
    assert!(
        pinned_ops
            .iter()
            .any(|op| op == "describe_table_version:org/archive/person:Some(1)"),
        "expected describe_table_version(1), got: {pinned_ops:?}"
    );

    let config = GraphConfig::builder()
        .node_table("Person", "id")
        .build()
        .unwrap();
    let engine = CypherEngine::new(
        config.clone(),
        HashMap::from([("Person".to_string(), pinned_src)]),
        false,
    )
    .await
    .unwrap();
    assert_eq!(
        single_i64(
            &engine
                .execute("MATCH (p:Person) RETURN count(p) AS n", HashMap::new())
                .await
                .unwrap()
        ),
        2
    );

    // Explicit checkout_latest() discovers v2 through list_table_versions.
    ns.clear_ops();
    engine.checkout_latest().await.unwrap();
    assert_eq!(engine.dataset_versions()["Person"], 2);
    assert_eq!(
        single_i64(
            &engine
                .execute("MATCH (p:Person) RETURN count(p) AS n", HashMap::new())
                .await
                .unwrap()
        ),
        3
    );
    let refresh_ops = ns.ops();
    assert!(
        refresh_ops
            .iter()
            .any(|op| op == "list_table_versions:org/archive/person"),
        "expected list_table_versions on refresh, got: {refresh_ops:?}"
    );

    // Fresh unpinned open discovers v2 directly with one describe_table call.
    ns.clear_ops();
    let latest_src = EngineSource::open_namespace_table(ns.clone(), table_id.clone(), None)
        .await
        .unwrap();
    assert_eq!(latest_src.lance_version(), Some(2));
    let unpinned_ops = ns.ops();
    assert_eq!(
        unpinned_ops
            .iter()
            .filter(|op| op.starts_with("describe_table:"))
            .count(),
        1
    );
    assert!(unpinned_ops
        .iter()
        .any(|op| op == "list_table_versions:org/archive/person"));

    // Pinning priority: catalogue pin applies when explicit version is None,
    // while explicit version overrides catalogue pin.
    ns.update(&table_id, |e| e.pinned_version = Some(1));
    let cat_pinned = EngineSource::open_namespace_table(ns.clone(), table_id.clone(), None)
        .await
        .unwrap();
    assert_eq!(cat_pinned.lance_version(), Some(1));

    let explicit_override =
        EngineSource::open_namespace_table(ns.clone(), table_id.clone(), Some(2))
            .await
            .unwrap();
    assert_eq!(explicit_override.lance_version(), Some(2));

    // Unavailable version fails closed.
    let err = EngineSource::open_namespace_table(ns.clone(), table_id.clone(), Some(99))
        .await
        .err()
        .expect("missing version must fail");
    assert!(matches!(err, lance_csr::GraphError::ConfigError { .. }));

    // open_namespace_arc and one-shot execute_with_namespace_arc also honour managed_versioning.
    let flat_ns = Arc::new(ManagedTestNamespace::new("managed-flat"));
    flat_ns.insert(
        vec!["Person".to_string()],
        ManagedTableEntry {
            location: table_dir.to_str().unwrap().to_string(),
            pinned_version: None,
            versions: vec![
                TableVersion::new(1, v1_manifest),
                TableVersion::new(2, v2_manifest),
            ],
            managed_versioning: true,
            storage_options: None,
            denied: false,
        },
    );
    let arc_sources = EngineSource::open_namespace_arc(flat_ns.clone(), &config)
        .await
        .unwrap();
    assert_eq!(arc_sources["Person"].lance_version(), Some(2));

    let one_shot = CypherQuery::new("MATCH (p:Person) RETURN count(p) AS n")
        .unwrap()
        .with_config(config.clone())
        .execute_with_namespace_arc(flat_ns.clone(), None)
        .await
        .unwrap();
    assert_eq!(single_i64(&one_shot), 3);

    // Borrowed EngineSource::open_namespace explicitly rejects managed_versioning=true
    // and expiring vended credentials (`expires_at_millis`).
    let managed_err = EngineSource::open_namespace(flat_ns.as_ref(), &config)
        .await
        .err()
        .expect("borrowed open_namespace must reject managed_versioning=true");
    assert!(
        managed_err.to_string().contains("managed_versioning"),
        "unexpected error: {managed_err}"
    );

    flat_ns.update(&["Person".to_string()], |e| {
        e.managed_versioning = false;
        e.storage_options = Some(HashMap::from([(
            "expires_at_millis".to_string(),
            (now_millis() + 60_000).to_string(),
        )]));
    });
    let expiring_err = EngineSource::open_namespace(flat_ns.as_ref(), &config)
        .await
        .err()
        .expect("borrowed open_namespace must reject expiring credentials");
    assert!(
        expiring_err.to_string().contains("expiring"),
        "unexpected error: {expiring_err}"
    );
}

// ---------------------------------------------------------------------------
// 2. Lazy construction: zero data-file reads before execution (SQL + Cypher)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn lazy_namespace_construction_reads_zero_data_files_with_integer_edges() {
    let tmp = TempDir::new().unwrap();
    let person_path = tmp.path().join("person.lance");
    let knows_path = tmp.path().join("knows.lance");

    let ids: Vec<i64> = (0..100).collect();
    let names_owned: Vec<String> = ids.iter().map(|i| format!("p{i}")).collect();
    let names: Vec<&str> = names_owned.iter().map(String::as_str).collect();
    let ages: Vec<i64> = ids.iter().map(|i| 20 + (i % 50)).collect();
    write_lance(
        &person_path,
        person_batch(&ids, &names, &ages, 12),
        WriteMode::Create,
    )
    .await;
    let src: Vec<i64> = (0..99).collect();
    let dst: Vec<i64> = (1..100).collect();
    write_lance(&knows_path, edge_batch(&src, &dst), WriteMode::Create).await;

    let server = TestS3Server::start(tmp.path().to_path_buf(), "bucket");
    server.add_grant("AKIA_LAZY", "tok-lazy", None);
    let opts = server.storage_options_for("AKIA_LAZY", "secret-lazy", "tok-lazy", None, None);

    let ns = Arc::new(ManagedTestNamespace::new("lazy-ns"));
    ns.insert(
        vec!["person".to_string()],
        ManagedTableEntry {
            location: server.s3_uri("person.lance"),
            pinned_version: None,
            versions: vec![],
            managed_versioning: false,
            storage_options: Some(opts.clone()),
            denied: false,
        },
    );
    ns.insert(
        vec!["knows".to_string()],
        ManagedTableEntry {
            location: server.s3_uri("knows.lance"),
            pinned_version: None,
            versions: vec![],
            managed_versioning: false,
            storage_options: Some(opts),
            denied: false,
        },
    );

    server.reset_reads();
    let p_src = EngineSource::open_namespace_table(ns.clone(), vec!["person".into()], None)
        .await
        .unwrap();
    let k_src = EngineSource::open_namespace_table(ns.clone(), vec!["knows".into()], None)
        .await
        .unwrap();

    let cfg = graph_config();
    let plain_sql = SqlEngine::new(HashMap::from([
        ("person".to_string(), p_src.clone()),
        ("knows".to_string(), k_src.clone()),
    ]))
    .await
    .unwrap();
    let graph_sql = SqlEngine::with_graph(
        cfg.clone(),
        HashMap::from([
            ("Person".to_string(), p_src.clone()),
            ("KNOWS".to_string(), k_src.clone()),
        ]),
        EngineOptions {
            use_csr: false,
            target_partitions: None,
            persist_csr: PersistCsr::Off,
        },
    )
    .await
    .unwrap();
    let cypher = CypherEngine::with_options(
        cfg.clone(),
        HashMap::from([("Person".to_string(), p_src), ("KNOWS".to_string(), k_src)]),
        EngineOptions {
            use_csr: false,
            target_partitions: None,
            persist_csr: PersistCsr::Off,
        },
    )
    .await
    .unwrap();

    // Critical assertion: zero physical data-file reads before executing any query.
    let (data_reads_before, data_bytes_before) = server.data_reads();
    assert_eq!(
        data_reads_before, 0,
        "expected zero data-file reads during lazy construction, got {data_reads_before}"
    );
    assert_eq!(data_bytes_before, 0);

    // Check native Lance scan with projection and filter pushdown.
    let plan = plain_sql
        .explain("SELECT id, name FROM person WHERE age = 25", HashMap::new())
        .await
        .unwrap();
    assert!(
        plan.contains("LanceRead") || plan.contains("LanceScan"),
        "{plan}"
    );
    assert!(
        !plan.contains("wide_0"),
        "unexpected wide column in plan: {plan}"
    );

    // Parity against local URI control.
    let uri_p = EngineSource::open_lance(person_path.to_str().unwrap(), None, HashMap::new())
        .await
        .unwrap();
    let uri_k = EngineSource::open_lance(knows_path.to_str().unwrap(), None, HashMap::new())
        .await
        .unwrap();
    let uri_cypher = CypherEngine::new(
        cfg,
        HashMap::from([("Person".into(), uri_p), ("KNOWS".into(), uri_k)]),
        false,
    )
    .await
    .unwrap();

    let cypher_q = "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.age = 25 RETURN a.name AS s, b.name AS d ORDER BY a.id";
    let ns_res = cypher.execute(cypher_q, HashMap::new()).await.unwrap();
    let uri_res = uri_cypher.execute(cypher_q, HashMap::new()).await.unwrap();
    assert_eq!(sorted_strings(&ns_res, 0), sorted_strings(&uri_res, 0));
    assert_eq!(sorted_strings(&ns_res, 1), sorted_strings(&uri_res, 1));

    let graph_sql_res = graph_sql
        .execute(
            "SELECT s, d FROM GRAPH_TABLE (MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.age = 25 COLUMNS (a.name AS s, b.name AS d))",
            HashMap::new(),
        )
        .await
        .unwrap();
    assert_eq!(
        sorted_strings(&graph_sql_res, 0),
        sorted_strings(&uri_res, 0)
    );

    let (data_reads_after, data_bytes_after) = server.data_reads();
    assert!(data_reads_after > 0 && data_bytes_after > 0);
}

// ---------------------------------------------------------------------------
// 3. Expiry, mid-stream renewal, failed renewal, same-ID caller isolation,
//    redacted errors
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct RotatingGrantNamespace {
    id: String,
    location: String,
    endpoint_opts: Mutex<Option<HashMap<String, String>>>,
    next_opts: Mutex<Option<HashMap<String, String>>>,
    fail_with: Mutex<Option<String>>,
    describe_calls: Mutex<usize>,
}

#[async_trait]
impl LanceNamespace for RotatingGrantNamespace {
    fn namespace_id(&self) -> String {
        self.id.clone()
    }

    async fn describe_table(
        &self,
        _request: DescribeTableRequest,
    ) -> NamespaceResult<DescribeTableResponse> {
        *self.describe_calls.lock().unwrap() += 1;
        if let Some(msg) = self.fail_with.lock().unwrap().clone() {
            return Err(NamespaceError::PermissionDenied { message: msg }.into());
        }
        let mut current = self.endpoint_opts.lock().unwrap();
        let mut next = self.next_opts.lock().unwrap();
        if let Some(replacement) = next.take() {
            *current = Some(replacement);
        }
        let mut resp = DescribeTableResponse::new();
        resp.location = Some(self.location.clone());
        resp.storage_options = current.clone();
        Ok(resp)
    }
}

#[tokio::test]
async fn s3_grant_renewal_during_stream_caller_isolation_and_redaction() {
    let tmp = TempDir::new().unwrap();
    let person_path = tmp.path().join("person.lance");

    // Write multiple fragments so streaming reads span batches.
    for frag in 0..8i64 {
        let ids: Vec<i64> = (frag * 20..(frag + 1) * 20).collect();
        let names_owned: Vec<String> = ids.iter().map(|i| format!("p{i}")).collect();
        let names: Vec<&str> = names_owned.iter().map(String::as_str).collect();
        let ages: Vec<i64> = ids.iter().map(|i| 20 + (i % 40)).collect();
        let mode = if frag == 0 {
            WriteMode::Create
        } else {
            WriteMode::Append
        };
        write_lance(&person_path, person_batch(&ids, &names, &ages, 16), mode).await;
    }

    let server = TestS3Server::start(tmp.path().to_path_buf(), "bucket");
    let exp1 = now_millis() + 900;
    let exp2 = now_millis() + 60_000;
    server.add_grant("AKIA_A", "tok-a-1", Some(exp1 + 1_000));
    server.add_grant("AKIA_A", "tok-a-2", Some(exp2));

    let opts1 =
        server.storage_options_for("AKIA_A", "secret-a-1", "tok-a-1", Some(exp1), Some(450));
    let opts2 =
        server.storage_options_for("AKIA_A", "secret-a-2", "tok-a-2", Some(exp2), Some(500));

    let ns_a = Arc::new(RotatingGrantNamespace {
        id: "shared-catalog-id".to_string(),
        location: server.s3_uri("person.lance"),
        endpoint_opts: Mutex::new(Some(opts1)),
        next_opts: Mutex::new(None),
        fail_with: Mutex::new(None),
        describe_calls: Mutex::new(0),
    });

    let src_a = EngineSource::open_namespace_table(ns_a.clone(), vec!["person".into()], None)
        .await
        .unwrap();
    let pinned_version = src_a.lance_version().unwrap();
    assert_eq!(pinned_version, 8);

    let sql_a = SqlEngine::new(HashMap::from([("person".to_string(), src_a)]))
        .await
        .unwrap();

    // Append v9 on storage while engine stays pinned to v8.
    write_lance(
        &person_path,
        person_batch(&[999], &["extra"], &[50], 16),
        WriteMode::Append,
    )
    .await;

    // Queue tok-a-2 for automatic mid-stream renewal and pace tok-a-1 data GETs so
    // fragment reads deterministically cross the refresh window inside a single stream.
    *ns_a.next_opts.lock().unwrap() = Some(opts2);
    server.set_slow_token(Some(("tok-a-1", Duration::from_millis(120))));

    let mut stream = sql_a
        .execute_stream("SELECT id, wide_0 FROM person", HashMap::new())
        .await
        .unwrap();
    let mut total_rows = 0;
    while let Some(batch) = stream.next().await {
        total_rows += batch.unwrap().num_rows();
    }
    server.set_slow_token(None);
    // Renewal preserved the pinned version (8 fragments * 20 = 160 rows, NOT 161).
    assert_eq!(total_rows, 160);

    // Ensure the refresh window has definitely passed before revoking tok-a-1, then run a
    // real data scan (sum, not metadata count) to confirm tok-a-2 serves reads on pinned v8.
    let wait_until = exp1.saturating_sub(400);
    let now = now_millis();
    if now < wait_until {
        tokio::time::sleep(Duration::from_millis(wait_until - now + 50)).await;
    }
    server.revoke_token("tok-a-1");
    let expected_sum: i64 = (0..160i64).map(|i| 20 + (i % 40)).sum();
    let follow_up = sql_a
        .execute("SELECT sum(age) AS total FROM person", HashMap::new())
        .await
        .unwrap();
    assert_eq!(single_i64(&follow_up), expected_sum);
    assert!(
        *ns_a.describe_calls.lock().unwrap() >= 2,
        "expected credential renewal describe_table call"
    );
    let tokens = server.tokens_seen();
    assert!(tokens.iter().any(|t| t == "tok-a-1"), "tokens: {tokens:?}");
    assert!(tokens.iter().any(|t| t == "tok-a-2"), "tokens: {tokens:?}");

    // Failed mid-lifecycle renewal: short-lived token expires while namespace denies renewal.
    let exp_short = now_millis() + 400;
    server.add_grant("AKIA_FAIL", "tok-fail-1", Some(exp_short));
    let opts_fail = server.storage_options_for(
        "AKIA_FAIL",
        "secret-fail-1",
        "tok-fail-1",
        Some(exp_short),
        Some(200),
    );
    let ns_fail_renew = Arc::new(RotatingGrantNamespace {
        id: "shared-catalog-id".to_string(),
        location: server.s3_uri("person.lance"),
        endpoint_opts: Mutex::new(Some(opts_fail)),
        next_opts: Mutex::new(None),
        fail_with: Mutex::new(None),
        describe_calls: Mutex::new(0),
    });
    let src_fail =
        EngineSource::open_namespace_table(ns_fail_renew.clone(), vec!["person".into()], None)
            .await
            .unwrap();
    let sql_fail = SqlEngine::new(HashMap::from([("person".to_string(), src_fail)]))
        .await
        .unwrap();
    *ns_fail_renew.fail_with.lock().unwrap() = Some("renewal denied".to_string());
    tokio::time::sleep(Duration::from_millis(500)).await;
    server.revoke_token("tok-fail-1");
    let renew_err = sql_fail
        .execute("SELECT sum(age) AS total FROM person", HashMap::new())
        .await
        .expect_err("expired token with denied renewal must fail closed");
    assert!(!renew_err.to_string().contains("secret-fail-1"));

    // Same-ID caller isolation: Caller B uses the exact same namespace_id ("shared-catalog-id")
    // and endpoint/table, with a distinct grant that is then revoked.
    server.reset_reads();
    server.add_grant("AKIA_B", "tok-b-valid", None);
    let opts_b = server.storage_options_for("AKIA_B", "secret-b", "tok-b-valid", None, None);
    let ns_b = Arc::new(RotatingGrantNamespace {
        id: "shared-catalog-id".to_string(),
        location: server.s3_uri("person.lance"),
        endpoint_opts: Mutex::new(Some(opts_b)),
        next_opts: Mutex::new(None),
        fail_with: Mutex::new(None),
        describe_calls: Mutex::new(0),
    });
    let src_b = EngineSource::open_namespace_table(ns_b.clone(), vec!["person".into()], None)
        .await
        .unwrap();
    let sql_b = SqlEngine::new(HashMap::from([("person".to_string(), src_b)]))
        .await
        .unwrap();
    let _ = sql_b
        .execute("SELECT count(*) AS n FROM person", HashMap::new())
        .await
        .unwrap();
    let b_tokens = server.tokens_seen();
    assert!(b_tokens.iter().all(|t| t == "tok-b-valid"));
    assert!(!b_tokens.iter().any(|t| t.starts_with("tok-a")));

    // Revoking Caller B's grant fails closed (never served from Caller A's cached ObjectStore).
    server.revoke_token("tok-b-valid");
    let err_b = EngineSource::open_namespace_table(ns_b.clone(), vec!["person".into()], None)
        .await
        .err()
        .expect("revoked grant must fail closed");
    assert!(server.rejected_count() > 0);
    assert!(!err_b.to_string().contains("secret-b"));

    // Ambient credential fallback regression (no forced aws_provider_scheme=token):
    // Configure valid synthetic ambient AWS credentials accepted by the loopback S3 server.
    struct EnvGuard(Vec<(&'static str, Option<String>)>);
    impl EnvGuard {
        fn set(vars: &[(&'static str, &str)]) -> Self {
            let saved = vars
                .iter()
                .map(|(k, v)| {
                    let prev = std::env::var(k).ok();
                    std::env::set_var(k, v);
                    (*k, prev)
                })
                .collect();
            Self(saved)
        }
    }
    impl Drop for EnvGuard {
        fn drop(&mut self) {
            for (k, prev) in &self.0 {
                match prev {
                    Some(v) => std::env::set_var(k, v),
                    None => std::env::remove_var(k),
                }
            }
        }
    }

    server.add_grant("AKIA_AMBIENT", "tok-ambient", None);
    let endpoint_only = HashMap::from([
        ("aws_endpoint".to_string(), server.endpoint.clone()),
        ("aws_allow_http".to_string(), "true".to_string()),
        ("aws_region".to_string(), "us-east-1".to_string()),
        (
            "aws_virtual_hosted_style_request".to_string(),
            "false".to_string(),
        ),
    ]);
    let _ambient_env = EnvGuard::set(&[
        ("AWS_ACCESS_KEY_ID", "AKIA_AMBIENT"),
        ("AWS_SECRET_ACCESS_KEY", "secret-ambient"),
        ("AWS_SESSION_TOKEN", "tok-ambient"),
        ("AWS_ENDPOINT", &server.endpoint),
        ("AWS_ALLOW_HTTP", "true"),
        ("AWS_REGION", "us-east-1"),
        ("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "false"),
    ]);

    // Control 1: URI-based open still works with ambient credentials.
    server.reset_reads();
    let uri_ambient =
        EngineSource::open_lance(server.s3_uri("person.lance"), None, endpoint_only.clone())
            .await
            .expect("URI open must keep working with ambient AWS credentials");
    let uri_sql = SqlEngine::new(HashMap::from([("person".to_string(), uri_ambient)]))
        .await
        .unwrap();
    let _ = uri_sql
        .execute("SELECT sum(age) AS total FROM person", HashMap::new())
        .await
        .unwrap();
    assert!(
        server.tokens_seen().iter().any(|t| t == "tok-ambient"),
        "URI open should have exercised synthetic ambient credentials"
    );

    // Control 2: Legitimate non-vending DirNamespace still works with ambient credentials.
    server.reset_reads();
    let dir_cfg = GraphConfig::builder()
        .node_table("person", "id")
        .build()
        .unwrap();
    let dir_ns = Arc::new(
        lance_csr::DirNamespace::new(server.s3_uri("")).with_storage_options(endpoint_only.clone()),
    );
    let dir_sources = EngineSource::open_namespace_arc(dir_ns, &dir_cfg)
        .await
        .expect("non-vending DirNamespace must keep working with ambient credentials");
    let dir_engine = CypherEngine::new(dir_cfg, dir_sources, false)
        .await
        .unwrap();
    let _ = dir_engine
        .execute(
            "MATCH (p:person) RETURN sum(p.age) AS total",
            HashMap::new(),
        )
        .await
        .unwrap();
    assert!(server.tokens_seen().iter().any(|t| t == "tok-ambient"));

    // Initial open without usable credentials (NO aws_provider_scheme=token):
    // Both Some(endpoint_only) and None must fail closed without touching ambient credentials.
    server.reset_reads();
    let ns_no_keys = Arc::new(RotatingGrantNamespace {
        id: "shared-catalog-id".to_string(),
        location: server.s3_uri("person.lance"),
        endpoint_opts: Mutex::new(Some(endpoint_only.clone())),
        next_opts: Mutex::new(None),
        fail_with: Mutex::new(None),
        describe_calls: Mutex::new(0),
    });
    assert!(
        EngineSource::open_namespace_table(ns_no_keys, vec!["person".into()], None)
            .await
            .is_err(),
        "vending namespace returning storage_options without credentials must fail closed"
    );
    let ns_none_opts = Arc::new(RotatingGrantNamespace {
        id: "shared-catalog-id".to_string(),
        location: server.s3_uri("person.lance"),
        endpoint_opts: Mutex::new(None),
        next_opts: Mutex::new(None),
        fail_with: Mutex::new(None),
        describe_calls: Mutex::new(0),
    });
    assert!(
        EngineSource::open_namespace_table(ns_none_opts, vec!["person".into()], None)
            .await
            .is_err(),
        "vending namespace returning storage_options=None on S3 must fail closed"
    );
    assert!(
        !server.tokens_seen().iter().any(|t| t == "tok-ambient"),
        "initial open must never fall back to ambient credentials"
    );

    // Renewal returning a successful DescribeTableResponse without usable credentials
    // (both Some(endpoint_only) and None) must fail closed without using ambient or stale creds.
    for (label, empty_renewal_opts) in [
        ("endpoint_only", Some(endpoint_only.clone())),
        ("none", None),
    ] {
        let exp_r = now_millis() + 400;
        let tok_name = format!("tok-renew-empty-{label}");
        server.add_grant("AKIA_RENEW", &tok_name, Some(exp_r));
        let init_opts =
            server.storage_options_for("AKIA_RENEW", "secret-r", &tok_name, Some(exp_r), Some(200));
        let ns_empty_renew = Arc::new(RotatingGrantNamespace {
            id: "shared-catalog-id".to_string(),
            location: server.s3_uri("person.lance"),
            endpoint_opts: Mutex::new(Some(init_opts)),
            next_opts: Mutex::new(None),
            fail_with: Mutex::new(None),
            describe_calls: Mutex::new(0),
        });
        let src_r =
            EngineSource::open_namespace_table(ns_empty_renew.clone(), vec!["person".into()], None)
                .await
                .unwrap();
        let sql_r = SqlEngine::new(HashMap::from([("person".to_string(), src_r)]))
            .await
            .unwrap();
        // Switch namespace to return a successful DescribeTableResponse without credentials.
        *ns_empty_renew.endpoint_opts.lock().unwrap() = empty_renewal_opts;
        tokio::time::sleep(Duration::from_millis(500)).await;
        server.revoke_token(&tok_name);
        server.reset_reads();
        let err = sql_r
            .execute("SELECT sum(age) AS total FROM person", HashMap::new())
            .await
            .expect_err("renewal without usable credentials must fail closed");
        assert!(!err.to_string().contains("secret-ambient"));
        assert!(
            !server.tokens_seen().iter().any(|t| t == "tok-ambient"),
            "renewal ({label}) must never fall back to ambient credentials"
        );
    }

    // Failed renewal fails closed and redacts secrets & signed URLs in errors.
    let signed_secret = "X-Amz-Signature=super-secret-sig-999";
    let bearer_secret = "eyJ-super-secret-bearer";
    *ns_a.fail_with.lock().unwrap() = Some(format!(
        "denied on https://storage.example/t.lance?{signed_secret} with Bearer {bearer_secret}"
    ));
    let err_redacted =
        EngineSource::open_namespace_table(ns_a.clone(), vec!["person".into()], None)
            .await
            .err()
            .expect("denied describe_table must fail");
    let err_text = err_redacted.to_string();
    assert!(
        !err_text.contains(signed_secret),
        "leaked signed URL: {err_text}"
    );
    assert!(
        !err_text.contains(bearer_secret),
        "leaked bearer token: {err_text}"
    );
}

// ---------------------------------------------------------------------------
// 4. Refresh: unfinished stream, multi-table atomic failure, rotated creds,
//    changed location with unchanged version, and drop-and-recreate
// ---------------------------------------------------------------------------

#[tokio::test]
async fn checkout_latest_atomic_multi_table_rotation_relocation_and_recreate() {
    let tmp = TempDir::new().unwrap();
    let person_path = tmp.path().join("person.lance");
    let person_relocated = tmp.path().join("person_relocated.lance");
    let knows_path = tmp.path().join("knows.lance");

    // Multi-fragment person table so an unfinished stream holds open work across refreshes.
    for i in 0..4i64 {
        let mode = if i == 0 {
            WriteMode::Create
        } else {
            WriteMode::Append
        };
        write_lance(
            &person_path,
            person_batch(&[i + 1], &[&format!("v1_{i}")], &[30 + i], 8),
            mode,
        )
        .await;
    }
    write_lance(&knows_path, edge_batch(&[1, 2], &[2, 3]), WriteMode::Create).await;
    // Relocated table also at version 1 with distinct data!
    write_lance(
        &person_relocated,
        person_batch(&[100, 101], &["reloc_a", "reloc_b"], &[40, 41], 8),
        WriteMode::Create,
    )
    .await;

    let server = TestS3Server::start(tmp.path().to_path_buf(), "bucket");
    server.add_grant("AKIA_R1", "tok-r1", None);
    server.add_grant("AKIA_R2", "tok-r2", None);
    let opts1 = server.storage_options_for("AKIA_R1", "sec-r1", "tok-r1", None, None);
    let opts2 = server.storage_options_for("AKIA_R2", "sec-r2", "tok-r2", None, None);

    let ns = Arc::new(ManagedTestNamespace::new("refresh-ns"));
    ns.insert(
        vec!["Person".into()],
        ManagedTableEntry {
            location: server.s3_uri("person.lance"),
            pinned_version: None,
            versions: vec![],
            managed_versioning: false,
            storage_options: Some(opts1.clone()),
            denied: false,
        },
    );
    ns.insert(
        vec!["KNOWS".into()],
        ManagedTableEntry {
            location: server.s3_uri("knows.lance"),
            pinned_version: None,
            versions: vec![],
            managed_versioning: false,
            storage_options: Some(opts1),
            denied: false,
        },
    );

    let cfg = graph_config();
    let sources = EngineSource::open_namespace_arc(ns.clone(), &cfg)
        .await
        .unwrap();
    let engine = CypherEngine::with_options(
        cfg,
        sources,
        EngineOptions {
            use_csr: false,
            target_partitions: Some(1),
            persist_csr: PersistCsr::Off,
        },
    )
    .await
    .unwrap();
    assert_eq!(engine.dataset_versions()["Person"], 4);

    // Hold a genuinely unfinished stream on the original snapshot (4 rows).
    let mut unfinished = engine
        .execute_stream("MATCH (p:Person) RETURN p.id AS id", HashMap::new())
        .await
        .unwrap();
    let first_batch = unfinished.next().await.unwrap().unwrap();
    let first_rows = first_batch.num_rows();
    assert!(
        first_rows > 0 && first_rows < 4,
        "expected partial stream, got {first_rows}"
    );

    // Append v5 to Person, but deny KNOWS -> multi-table refresh must fail atomically with
    // zero partial publication (Person stays at v4).
    write_lance(
        &person_path,
        person_batch(&[5], &["v5_row"], &[35], 8),
        WriteMode::Append,
    )
    .await;
    ns.update(&["KNOWS".into()], |e| e.denied = true);
    assert!(engine.checkout_latest().await.is_err());
    assert_eq!(engine.dataset_versions()["Person"], 4);

    // Re-allow KNOWS and rotate credentials -> checkout_latest() publishes v5 cleanly.
    ns.update(&["KNOWS".into()], |e| e.denied = false);
    engine.checkout_latest().await.unwrap();
    assert_eq!(engine.dataset_versions()["Person"], 5);

    // Unfinished stream started before both failed and successful refreshes still yields original 4 rows.
    let mut remaining_rows = 0;
    while let Some(batch) = unfinished.next().await {
        remaining_rows += batch.unwrap().num_rows();
    }
    assert_eq!(first_rows + remaining_rows, 4);

    // Rotated credentials with UNCHANGED data: revoke tok-r1, switch namespace to tok-r2,
    // checkout_latest() must swap the handle even though data version/timestamp is unchanged.
    ns.update(&["Person".into()], |e| {
        e.storage_options = Some(opts2.clone())
    });
    ns.update(&["KNOWS".into()], |e| {
        e.storage_options = Some(opts2.clone())
    });
    server.revoke_token("tok-r1");
    server.reset_reads();
    engine.checkout_latest().await.unwrap();
    assert_eq!(
        single_i64(
            &engine
                .execute("MATCH (p:Person) RETURN count(p) AS n", HashMap::new())
                .await
                .unwrap()
        ),
        5
    );
    assert!(server.tokens_seen().iter().any(|t| t == "tok-r2"));

    // Changed location with unchanged version (pin both locations to v1):
    // First pin Person to person_relocated (v1, 2 rows), then point to a third v1 location (1 row).
    ns.update(&["Person".into()], |e| {
        e.location = server.s3_uri("person_relocated.lance");
    });
    engine.checkout_latest().await.unwrap();
    assert_eq!(engine.dataset_versions()["Person"], 1);
    assert_eq!(
        sorted_strings(
            &engine
                .execute("MATCH (p:Person) RETURN p.name AS name", HashMap::new())
                .await
                .unwrap(),
            0
        ),
        vec!["reloc_a", "reloc_b"]
    );

    // Drop and recreate at the same location (still version 1, different data!).
    std::fs::remove_dir_all(&person_relocated).unwrap();
    write_lance(
        &person_relocated,
        person_batch(&[200], &["recreated_v1"], &[60], 8),
        WriteMode::Create,
    )
    .await;
    engine.checkout_latest().await.unwrap();
    assert_eq!(engine.dataset_versions()["Person"], 1);
    assert_eq!(
        sorted_strings(
            &engine
                .execute("MATCH (p:Person) RETURN p.name AS name", HashMap::new())
                .await
                .unwrap(),
            0
        ),
        vec!["recreated_v1"]
    );
}
