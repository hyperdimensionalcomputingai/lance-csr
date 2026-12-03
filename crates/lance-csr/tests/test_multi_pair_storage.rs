// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! One relationship type over several datasets: how the engine opens, indexes, reports and
//! exports them.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchIterator, StringArray};
use datafusion::datasource::{DefaultTableSource, MemTable};
use datafusion::execution::context::SessionContext;
use lance::dataset::{Dataset, WriteMode, WriteParams};
use lance_csr::graph_export::EdgeWeights;
use lance_csr::{
    CypherEngine, CypherQuery, DirNamespace, EngineSource, GraphConfig, GraphError, InMemoryCatalog,
};

/// `LOCATED_IN` from Person and from Company to City. The company pair has its own endpoint
/// column names. `reversed` registers the pairs the other way round.
fn config(reversed: bool) -> GraphConfig {
    let builder = GraphConfig::builder()
        .node_table("Person", "id")
        .node_table("Company", "id")
        .node_table("City", "id");
    let mut pairs = [
        ("Person", "src", "dst", "person_located_in"),
        ("Company", "company", "city", "company_located_in"),
    ];
    if reversed {
        pairs.reverse();
    }
    pairs
        .into_iter()
        .fold(builder, |b, (from, src, dst, table)| {
            b.rel_table_with_table(
                "LOCATED_IN",
                from,
                "City",
                src,
                dst,
                Some(table.to_string()),
            )
        })
        .build()
        .unwrap()
}

fn ints(values: &[i64]) -> ArrayRef {
    Arc::new(Int64Array::from(values.to_vec()))
}

fn strings(values: &[&str]) -> ArrayRef {
    Arc::new(StringArray::from(values.to_vec()))
}

fn batch(columns: Vec<(&str, ArrayRef)>) -> RecordBatch {
    RecordBatch::try_from_iter(columns).unwrap()
}

/// Person 1, 2, Company 1 and City 1, 2: the ids overlap. The property columns of the two
/// relationship datasets are in different positions and spelled in different cases.
fn tables() -> HashMap<String, RecordBatch> {
    HashMap::from([
        ("Person".to_string(), batch(vec![("id", ints(&[1, 2]))])),
        ("Company".to_string(), batch(vec![("id", ints(&[1]))])),
        ("City".to_string(), batch(vec![("id", ints(&[1, 2]))])),
        (
            "person_located_in".to_string(),
            batch(vec![
                ("src", ints(&[1, 2])),
                ("dst", ints(&[1, 1])),
                ("since", ints(&[2019, 2020])),
                ("note", strings(&["a", "b"])),
            ]),
        ),
        (
            "company_located_in".to_string(),
            batch(vec![
                ("Note", strings(&["c"])),
                ("city", ints(&[1])),
                ("since", ints(&[2004])),
                ("company", ints(&[1])),
            ]),
        ),
    ])
}

async fn write(uri: &str, batch: RecordBatch, mode: WriteMode) {
    let schema = batch.schema();
    let params = WriteParams {
        mode,
        ..Default::default()
    };
    Dataset::write(
        RecordBatchIterator::new([Ok(batch)], schema),
        uri,
        Some(params),
    )
    .await
    .unwrap();
}

/// Open `tables` in memory, or from Lance datasets in `dir`.
async fn open(
    tables: HashMap<String, RecordBatch>,
    dir: Option<&std::path::Path>,
    use_csr: bool,
) -> lance_csr::Result<CypherEngine> {
    let config = config(false);
    let sources = match dir {
        None => tables
            .into_iter()
            .map(|(name, batch)| (name, EngineSource::Arrow(batch)))
            .collect(),
        Some(dir) => {
            for (name, batch) in tables {
                let uri = dir.join(format!("{name}.lance")).display().to_string();
                write(&uri, batch, WriteMode::Create).await;
            }
            let namespace = DirNamespace::new(dir.display().to_string());
            EngineSource::open_namespace(&namespace, &config).await?
        }
    };
    CypherEngine::new(config, sources, use_csr).await
}

#[tokio::test]
async fn every_pair_is_opened_indexed_and_reported() {
    for lazy in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let engine = open(tables(), lazy.then(|| dir.path()), true)
            .await
            .unwrap();
        let stats = engine.csr_stats();
        assert_eq!(stats.len(), 2, "{stats:?}");
        assert_eq!(stats["LOCATED_IN (person_located_in)"].edges, 2);
        assert_eq!(stats["LOCATED_IN (company_located_in)"].edges, 1);
        assert!(engine.csr_skipped().is_empty());
        engine.checkout_latest().await.unwrap();
        assert_eq!(engine.csr_stats(), stats);
    }
}

#[tokio::test]
async fn a_pair_without_a_csr_does_not_hide_the_other() {
    let mut tables = tables();
    tables.insert(
        "company_located_in".to_string(),
        batch(vec![
            ("company", strings(&["1"])),
            ("city", strings(&["1"])),
            ("since", ints(&[2004])),
            ("note", strings(&["c"])),
        ]),
    );
    let engine = open(tables, None, true).await.unwrap();
    let stats = engine.csr_stats();
    assert_eq!(
        stats.keys().collect::<Vec<_>>(),
        ["LOCATED_IN (person_located_in)"]
    );
    let skipped = engine.csr_skipped();
    let message = &skipped["LOCATED_IN (company_located_in)"];
    assert_eq!(skipped.len(), 1);
    assert!(
        message.contains("endpoints company: Utf8, city: Utf8"),
        "{message}"
    );
}

#[tokio::test]
async fn checkout_latest_updates_only_the_changed_pair() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(tables(), Some(dir.path()), true).await.unwrap();
    let before = engine.csr_stats();
    let uri = dir.path().join("company_located_in.lance");
    write(
        &uri.display().to_string(),
        tables().remove("company_located_in").unwrap(),
        WriteMode::Append,
    )
    .await;
    engine.checkout_latest().await.unwrap();
    let after = engine.csr_stats();
    let (person, company) = (
        "LOCATED_IN (person_located_in)",
        "LOCATED_IN (company_located_in)",
    );
    assert_eq!(after[person], before[person]);
    assert_eq!(after[company].edges, 2);
    assert_eq!(after[company].version, Some(2));
}

#[tokio::test]
async fn pairs_must_have_the_same_properties() {
    let company = |columns: Vec<(&'static str, ArrayRef)>| {
        let mut all = vec![("company", ints(&[1])), ("city", ints(&[1]))];
        all.extend(columns);
        batch(all)
    };
    let cases = [
        // A missing property, an extra one, and one with another type.
        company(vec![("since", ints(&[2004]))]),
        company(vec![
            ("since", ints(&[2004])),
            ("note", strings(&["c"])),
            ("extra", ints(&[1])),
        ]),
        company(vec![
            ("since", strings(&["2004"])),
            ("note", strings(&["c"])),
        ]),
        // The person pair's endpoint name is an ordinary property here.
        company(vec![
            ("since", ints(&[2004])),
            ("note", strings(&["c"])),
            ("src", ints(&[1])),
        ]),
    ];
    for bad in cases {
        for lazy in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let mut tables = tables();
            tables.insert("company_located_in".to_string(), bad.clone());
            let Err(error) = open(tables, lazy.then(|| dir.path()), false).await else {
                panic!("opened with {:?}", bad.schema());
            };
            assert!(matches!(error, GraphError::ConfigError { .. }), "{error}");
            let message = error.to_string();
            for part in [
                "LOCATED_IN",
                "person_located_in",
                "company_located_in",
                "same property columns",
            ] {
                assert!(message.contains(part), "{message}");
            }
        }
    }
}

/// `Person` edges only, so the check can't depend on the pairs a query reads.
fn person_query() -> CypherQuery {
    CypherQuery::new("MATCH (p:Person)-[:LOCATED_IN]->(c:City) RETURN p.id")
        .unwrap()
        .with_config(config(false))
}

fn mem_table(batch: RecordBatch) -> Arc<MemTable> {
    Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap())
}

/// The tables in a caller's own catalog, without the relationship datasets in `hidden`.
fn catalog(tables: &HashMap<String, RecordBatch>, hidden: &[&str]) -> Arc<InMemoryCatalog> {
    let mut catalog = InMemoryCatalog::new();
    for (name, batch) in tables {
        let source = Arc::new(DefaultTableSource::new(mem_table(batch.clone())));
        catalog = catalog.with_node_source(name, source.clone());
        if !hidden.contains(&name.as_str()) {
            catalog = catalog.with_relationship_source(name, source);
        }
    }
    Arc::new(catalog)
}

/// Run or explain `person_query` every way that needs no engine.
async fn run_standalone(
    tables: HashMap<String, RecordBatch>,
) -> Vec<(&'static str, lance_csr::Result<()>)> {
    let query = person_query();
    let dir = tempfile::tempdir().unwrap();
    let ctx = SessionContext::new();
    for (name, batch) in &tables {
        let uri = dir.path().join(format!("{name}.lance"));
        write(&uri.display().to_string(), batch.clone(), WriteMode::Create).await;
        ctx.register_table(name.to_lowercase(), mem_table(batch.clone()))
            .unwrap();
    }
    let namespace = DirNamespace::new(dir.path().display().to_string());
    let catalog = catalog(&tables, &[]);
    vec![
        (
            "memory",
            query.execute(tables.clone(), None).await.map(drop),
        ),
        (
            "memory explain",
            query.explain(tables.clone()).await.map(drop),
        ),
        ("to_sql", query.to_sql(tables, None).await.map(drop)),
        (
            "namespace",
            query
                .execute_with_namespace(namespace, None)
                .await
                .map(drop),
        ),
        (
            "context",
            query.execute_with_context(ctx.clone()).await.map(drop),
        ),
        (
            "catalog",
            query
                .execute_with_catalog_and_context(catalog.clone(), ctx.clone())
                .await
                .map(drop),
        ),
        (
            "catalog stream",
            query
                .execute_stream_with_catalog_and_context(catalog.clone(), ctx.clone())
                .await
                .map(drop),
        ),
        (
            "catalog explain",
            query
                .explain_with_catalog_and_context(catalog.clone(), ctx.clone())
                .await
                .map(drop),
        ),
        (
            "catalog explain analyze",
            query
                .explain_analyze_with_catalog_and_context(catalog, ctx)
                .await
                .map(drop),
        ),
    ]
}

#[tokio::test]
async fn standalone_queries_check_the_properties_of_every_pair() {
    for (path, result) in run_standalone(tables()).await {
        assert!(result.is_ok(), "{path}: {result:?}");
    }
    let mut bad = tables();
    bad.insert(
        "company_located_in".to_string(),
        batch(vec![
            ("company", ints(&[1])),
            ("city", ints(&[1])),
            ("since", strings(&["2004"])),
            ("note", strings(&["c"])),
        ]),
    );
    for (path, result) in run_standalone(bad).await {
        let error = result.expect_err(path);
        assert!(
            matches!(error, GraphError::ConfigError { .. }),
            "{path}: {error}"
        );
        let message = error.to_string();
        assert!(
            message.contains("same property columns"),
            "{path}: {message}"
        );
    }
}

#[tokio::test]
async fn a_catalog_that_hides_a_schema_is_not_checked() {
    let mut tables = tables();
    tables.insert(
        "company_located_in".to_string(),
        batch(vec![("company", ints(&[1])), ("city", ints(&[1]))]),
    );
    let query = CypherQuery::new("MATCH (p:Person) RETURN p.id")
        .unwrap()
        .with_config(config(false));
    for (hidden, checked) in [(vec![], true), (vec!["company_located_in"], false)] {
        let result = query
            .execute_with_catalog_and_context(catalog(&tables, &hidden), SessionContext::new())
            .await;
        assert_eq!(result.is_err(), checked, "{result:?}");
    }
}

#[tokio::test]
async fn property_names_match_by_unicode_lowercase() {
    let mut tables = tables();
    for (table, endpoints, property) in [
        ("person_located_in", ["src", "dst"], "\u{c4}LTER"),
        ("company_located_in", ["company", "city"], "\u{e4}lter"),
    ] {
        tables.insert(
            table.to_string(),
            batch(vec![
                (endpoints[0], ints(&[1])),
                (endpoints[1], ints(&[1])),
                (property, ints(&[7])),
            ]),
        );
    }
    let result = person_query().execute(tables.clone(), None).await.unwrap();
    assert_eq!(result.num_rows(), 1);
    open(tables, None, true).await.unwrap();
}

#[tokio::test]
async fn csr_names_stay_apart_from_types_spelled_like_them() {
    let literal = "LOCATED_IN (person_located_in)";
    let config = [
        ("LOCATED_IN", "Person", "City", "person_located_in"),
        ("LOCATED_IN", "Company", "City", "company_located_in"),
        (literal, "Person", "Person", "other_edges"),
    ]
    .into_iter()
    .fold(
        GraphConfig::builder()
            .node_table("Person", "id")
            .node_table("Company", "id")
            .node_table("City", "id"),
        |b, (kind, from, to, table)| {
            b.rel_table_with_table(kind, from, to, "src", "dst", Some(table.to_string()))
        },
    )
    .build()
    .unwrap();
    let edges = |n: usize| {
        let ids = vec![1; n];
        EngineSource::Arrow(batch(vec![("src", ints(&ids)), ("dst", ints(&ids))]))
    };
    let mut sources: HashMap<_, _> = ["Person", "Company", "City"]
        .map(|label| {
            let source = EngineSource::Arrow(batch(vec![("id", ints(&[1]))]));
            (label.to_string(), source)
        })
        .into();
    sources.insert("other_edges".to_string(), edges(1));
    sources.insert("person_located_in".to_string(), edges(2));
    sources.insert("company_located_in".to_string(), edges(3));
    let engine = CypherEngine::new(config, sources, true).await.unwrap();
    let stats = engine.csr_stats();
    assert_eq!(stats.len(), 3, "{stats:?}");
    // The single-pair type keeps its own name.
    assert_eq!(stats[literal].edges, 1);
    assert_eq!(stats[&format!("{literal} #2")].edges, 2);
    assert_eq!(stats["LOCATED_IN (company_located_in)"].edges, 3);
}

#[tokio::test]
async fn checkout_latest_rejects_diverging_properties() {
    let dir = tempfile::tempdir().unwrap();
    let engine = open(tables(), Some(dir.path()), true).await.unwrap();
    let before = engine.csr_stats();
    let uri = dir.path().join("company_located_in.lance");
    write(
        &uri.display().to_string(),
        batch(vec![("company", ints(&[1])), ("city", ints(&[1]))]),
        WriteMode::Overwrite,
    )
    .await;
    let error = engine.checkout_latest().await.unwrap_err();
    assert!(matches!(error, GraphError::ConfigError { .. }), "{error}");
    // The old snapshot stays in use.
    assert_eq!(engine.csr_stats(), before);
}

#[tokio::test]
async fn export_takes_every_pair_and_keeps_overlapping_ids_apart() {
    let types = ["located_in".to_string()];
    for reversed in [false, true] {
        let sources = tables()
            .into_iter()
            .map(|(name, batch)| (name, EngineSource::Arrow(batch)))
            .collect();
        let engine = CypherEngine::new(config(reversed), sources, false)
            .await
            .unwrap();
        for selection in [None, Some(types.as_slice())] {
            let weights = EdgeWeights {
                per_type: vec![("LOCATED_IN".to_string(), "since".to_string())],
                ..EdgeWeights::default()
            };
            let graph = engine
                .export_graph(selection, true, Some(&weights))
                .await
                .unwrap();
            assert_eq!(
                graph.label_ranges,
                [
                    ("City".to_string(), 0, 2),
                    ("Company".to_string(), 2, 3),
                    ("Person".to_string(), 3, 5),
                ]
            );
            assert_eq!(graph.node_keys.values(), &[1, 2, 1, 1, 2]);
            assert_eq!(graph.out_indptr.values(), &[0, 0, 0, 1, 2, 3]);
            assert_eq!(graph.out_indices.values(), &[0, 0, 0]);
            assert_eq!(
                graph.out_weights.unwrap().values(),
                &[2004.0, 2019.0, 2020.0]
            );
            assert_eq!(graph.dropped_edges, 0);
        }
        // A dataset name is not a relationship type.
        let dataset = ["person_located_in".to_string()];
        assert!(engine
            .export_graph(Some(&dataset), true, None)
            .await
            .is_err());
    }
}
