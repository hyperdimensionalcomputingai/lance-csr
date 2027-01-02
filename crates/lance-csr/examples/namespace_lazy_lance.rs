// SPDX-License-Identifier: Apache-2.0

//! Native Rust example for namespace-backed Lance tables.
//!
//! Demonstrates:
//! - Unmanaged directory namespace opens with `EngineSource::open_namespace_arc`
//!   (preferred over the legacy borrowed `EngineSource::open_namespace` because it retains
//!   ownership for `checkout_latest()`, credential renewal and managed versioning).
//! - Catalogue-managed versioning (`managed_versioning = true`) with hierarchical `table_id`s,
//!   version pinning (`Some(1)`), and explicit `checkout_latest()` refresh discovering v2.
//! - Explicit rejection when passing a managed or expiring-credential namespace to the legacy
//!   borrowed `EngineSource::open_namespace` API.
//!
//! Run from the repository root:
//!
//! ```bash
//! cargo run -p lance-csr --example namespace_lazy_lance
//! ```

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field, Schema};
use async_trait::async_trait;
use lance::dataset::{Dataset, WriteMode, WriteParams};
use lance_csr::engine::{EngineOptions, PersistCsr};
use lance_csr::{CypherEngine, DirNamespace, EngineSource, GraphConfig, SqlEngine};
use lance_namespace::models::{
    DescribeTableRequest, DescribeTableResponse, DescribeTableVersionRequest,
    DescribeTableVersionResponse, ListTableVersionsRequest, ListTableVersionsResponse,
    TableVersion,
};
use lance_namespace::{LanceNamespace, NamespaceError, Result as NamespaceResult};
use tempfile::TempDir;

#[derive(Debug)]
struct ManagedCatalog {
    location: String,
    versions: Vec<TableVersion>,
}

#[async_trait]
impl LanceNamespace for ManagedCatalog {
    fn namespace_id(&self) -> String {
        "example-managed-catalog".to_string()
    }

    async fn describe_table(
        &self,
        _request: DescribeTableRequest,
    ) -> NamespaceResult<DescribeTableResponse> {
        let mut resp = DescribeTableResponse::new();
        resp.location = Some(self.location.clone());
        resp.managed_versioning = Some(true);
        Ok(resp)
    }

    async fn list_table_versions(
        &self,
        request: ListTableVersionsRequest,
    ) -> NamespaceResult<ListTableVersionsResponse> {
        let mut versions = self.versions.clone();
        if request.descending == Some(true) {
            versions.sort_by_key(|a| std::cmp::Reverse(a.version));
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
        let wanted = request.version;
        let version = match wanted {
            Some(v) => self.versions.iter().find(|tv| tv.version == v).cloned(),
            None => self.versions.iter().max_by_key(|tv| tv.version).cloned(),
        }
        .ok_or_else(|| {
            lance::Error::from(NamespaceError::TableVersionNotFound {
                message: format!("version {wanted:?} not found"),
            })
        })?;
        Ok(DescribeTableVersionResponse::new(version))
    }
}

async fn write_batch(path: &Path, batch: RecordBatch, mode: WriteMode) {
    let schema = batch.schema();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    let params = WriteParams {
        mode,
        ..Default::default()
    };
    Dataset::write(reader, path.to_str().expect("utf8 path"), Some(params))
        .await
        .expect("write dataset");
}

fn find_manifest(table_dir: &Path, version: u64) -> PathBuf {
    let v1 = format!("{version}.manifest");
    let v2 = format!("{:020}.manifest", u64::MAX - version);
    std::fs::read_dir(table_dir.join("_versions"))
        .expect("read _versions")
        .map(|e| e.expect("entry").path())
        .find(|p| {
            let name = p.file_name().and_then(|n| n.to_str()).unwrap_or("");
            name == v1 || name == v2
        })
        .expect("manifest exists")
}

fn count_from(batch: &RecordBatch) -> i64 {
    batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("Int64 count")
        .value(0)
}

#[tokio::main]
async fn main() -> lance_csr::Result<()> {
    let tmp = TempDir::new().expect("tempdir");
    let person_path = tmp.path().join("Person.lance");
    let knows_path = tmp.path().join("KNOWS.lance");

    let person_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let people_v1 = RecordBatch::try_new(
        person_schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(StringArray::from(vec!["Alice", "Bob"])),
        ],
    )
    .expect("people_v1");
    write_batch(&person_path, people_v1, WriteMode::Create).await;

    let knows_schema = Arc::new(Schema::new(vec![
        Field::new("src", DataType::Int64, false),
        Field::new("dst", DataType::Int64, false),
    ]));
    let knows = RecordBatch::try_new(
        knows_schema,
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![2])),
        ],
    )
    .expect("knows");
    write_batch(&knows_path, knows, WriteMode::Create).await;

    let config = GraphConfig::builder()
        .node_table("Person", "id")
        .rel_table("KNOWS", "Person", "Person", "src", "dst")
        .build()?;

    // 1. Unmanaged namespace using `open_namespace_arc` (retains namespace for refresh).
    let dir_ns = Arc::new(DirNamespace::new(tmp.path().to_string_lossy().into_owned()));
    let sources = EngineSource::open_namespace_arc(dir_ns, &config).await?;
    let engine = CypherEngine::with_options(
        config.clone(),
        sources,
        EngineOptions {
            use_csr: false,
            target_partitions: None,
            persist_csr: PersistCsr::Off,
        },
    )
    .await?;

    let rows = engine
        .execute(
            "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name AS src, b.name AS dst",
            HashMap::new(),
        )
        .await?;
    let src_col = rows
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("src");
    let dst_col = rows
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("dst");
    println!(
        "Unmanaged namespace edge: {} -> {}",
        src_col.value(0),
        dst_col.value(0)
    );

    // Append v2 and move its manifest out of `_versions/` to demonstrate managed versioning.
    let people_v2 = RecordBatch::try_new(
        person_schema,
        vec![
            Arc::new(Int64Array::from(vec![3])),
            Arc::new(StringArray::from(vec!["Carol"])),
        ],
    )
    .expect("people_v2");
    write_batch(&person_path, people_v2, WriteMode::Append).await;

    let v1_manifest = find_manifest(&person_path, 1);
    let v2_orig = find_manifest(&person_path, 2);
    let managed_dir = person_path.join("catalog_manifests");
    std::fs::create_dir_all(&managed_dir).expect("mkdir catalog_manifests");
    let v2_hidden = managed_dir.join("v2.manifest");
    std::fs::rename(&v2_orig, &v2_hidden).expect("move v2 manifest");

    // 2. Managed namespace: pinned to v1, then explicitly refreshed to catalogue-only v2.
    let rel = |p: &Path| {
        p.to_str()
            .expect("utf8")
            .trim_start_matches('/')
            .to_string()
    };
    let managed_ns = Arc::new(ManagedCatalog {
        location: person_path.to_str().expect("utf8").to_string(),
        versions: vec![
            TableVersion::new(1, rel(&v1_manifest)),
            TableVersion::new(2, rel(&v2_hidden)),
        ],
    });
    let table_id = vec!["org".into(), "archive".into(), "person".into()];
    let pinned = EngineSource::open_namespace_table(managed_ns.clone(), table_id, Some(1)).await?;
    let sql = SqlEngine::new(HashMap::from([("person".to_string(), pinned)])).await?;

    let c1 = sql
        .execute("SELECT count(*) AS n FROM person", HashMap::new())
        .await?;
    println!("Managed pinned v1 count: {}", count_from(&c1));

    sql.checkout_latest().await?;
    let c2 = sql
        .execute("SELECT count(*) AS n FROM person", HashMap::new())
        .await?;
    println!(
        "Managed after checkout_latest (v2) count: {}",
        count_from(&c2)
    );

    // 3. Migration note: legacy borrowed `EngineSource::open_namespace` rejects managed tables.
    let single_cfg = GraphConfig::builder().node_table("Person", "id").build()?;
    if let Err(err) = EngineSource::open_namespace(managed_ns.as_ref(), &single_cfg).await {
        println!("Legacy borrowed open_namespace rejected managed table as expected: {err}");
    }

    Ok(())
}
