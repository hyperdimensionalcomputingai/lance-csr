use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, RecordBatchIterator, StringArray};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use lance::dataset::{Dataset, WriteMode, WriteParams};
use lance_csr::{CypherEngine, EngineSource, GraphConfig, GraphError};

fn config() -> GraphConfig {
    GraphConfig::builder()
        .node_table("Person", "id")
        .rel_table("KNOWS", "Person", "Person", "src_id", "dst_id")
        .build()
        .unwrap()
}

fn people() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4])),
            Arc::new(StringArray::from(vec!["Alice", "Bob", "Carol", "David"])),
        ],
    )
    .unwrap()
}

fn knows(edges: &[(i64, i64)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("src_id", DataType::Int64, false),
        Field::new("dst_id", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values(edges.iter().map(|e| e.0))),
            Arc::new(Int64Array::from_iter_values(edges.iter().map(|e| e.1))),
        ],
    )
    .unwrap()
}

fn names(batch: &RecordBatch) -> Vec<String> {
    let column = batch
        .column_by_name("name")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    (0..column.len())
        .map(|i| column.value(i).to_string())
        .collect()
}

async fn write(batch: RecordBatch, uri: &str, mode: WriteMode) {
    let schema = batch.schema();
    let reader = RecordBatchIterator::new(vec![Ok(batch)], schema);
    let params = WriteParams {
        mode,
        ..Default::default()
    };
    Dataset::write(reader, uri, Some(params)).await.unwrap();
}

const TWO_HOPS: &str =
    "MATCH (a:Person {name: 'Alice'})-[:KNOWS]->()-[:KNOWS]->(c:Person) RETURN c.name AS name ORDER BY name";

fn friendship_config(table: &str) -> GraphConfig {
    let mut mapping = lance_csr::RelationshipMapping::new("KNOWS", "src_id", "dst_id")
        .with_endpoints("Person", "Person");
    mapping.table = Some(table.into());
    GraphConfig::builder()
        .node_table("Person", "id")
        .with_relationship_mapping(mapping)
        .build()
        .unwrap()
}

#[tokio::test]
async fn relationship_dataset_can_differ_from_its_cypher_type() {
    // Source maps use the same case-insensitive names as the configuration.
    let config = friendship_config("Frïend_edges");
    for use_csr in [false, true] {
        let sources = HashMap::from([
            ("Person".to_string(), EngineSource::Arrow(people())),
            (
                "FRÏEND_EDGES".to_string(),
                EngineSource::Arrow(knows(&[(1, 2), (2, 3)])),
            ),
        ]);
        let engine = CypherEngine::new(config.clone(), sources, use_csr)
            .await
            .unwrap();
        for query in [
            "MATCH (:Person {id: 1})-[r:knows]->(p:Person) RETURN type(r) AS name",
            "MATCH (:Person {id: 1})-[r]->(p:Person) RETURN type(r) AS name",
        ] {
            assert_eq!(
                names(&engine.execute(query, HashMap::new()).await.unwrap()),
                ["KNOWS"]
            );
        }
        assert_eq!(
            names(&engine.execute(TWO_HOPS, HashMap::new()).await.unwrap()),
            ["Carol"]
        );
        for (query, expected) in [
            ("MATCH (:Person {id: 1})-[:KNOWS*1..2]->(b:Person) RETURN b.name AS name ORDER BY name", vec!["Bob", "Carol"]),
            ("MATCH p=(:Person {id: 1})-[:KNOWS*1..2]->(b:Person) WHERE length(p) = 2 RETURN b.name AS name", vec!["Carol"]),
            ("MATCH p=shortestPath((a:Person {id: 1})-[:KNOWS*1..3]->(b:Person {id: 3})) RETURN b.name AS name", vec!["Carol"]),
            ("MATCH (a:Person) WHERE EXISTS { MATCH (a)-[:KNOWS]->(:Person) } RETURN a.name AS name ORDER BY name", vec!["Alice", "Bob"]),
        ] {
            assert_eq!(names(&engine.execute(query, HashMap::new()).await.unwrap()), expected, "{query}");
        }
        if use_csr {
            assert_eq!(engine.csr_stats()["KNOWS"].edges, 2);
            let plan = engine.explain(TWO_HOPS, HashMap::new()).await.unwrap();
            assert!(plan.contains("CsrExpandExec"), "{plan}");
        }
        let types = ["KNOWS".into()];
        for selection in [None, Some(types.as_slice())] {
            let graph = engine.export_graph(selection, true, None).await.unwrap();
            assert_eq!(graph.out_indices.values(), &[1, 2]);
        }
    }
}

#[tokio::test]
async fn alias_opens_the_physical_namespace_table_and_persists_csr_there() {
    use lance_csr::engine::EngineOptions;
    use lance_csr::{CypherQuery, DirNamespace, PersistCsr};

    let dir = tempfile::tempdir().unwrap();
    for (name, batch) in [
        ("Person", people()),
        ("friend.edges", knows(&[(1, 2), (2, 3)])),
    ] {
        let path = dir.path().join(format!("{name}.lance"));
        write(batch, path.to_str().unwrap(), WriteMode::Create).await;
    }
    let ns = DirNamespace::new(dir.path().to_str().unwrap().to_owned());
    let config = friendship_config("friend.edges");
    let query = CypherQuery::new(TWO_HOPS)
        .unwrap()
        .with_config(config.clone());
    let rows = query
        .execute_with_namespace(ns.clone(), None)
        .await
        .unwrap();
    assert_eq!(names(&rows), ["Carol"]);

    let sources = EngineSource::open_namespace(&ns, &config).await.unwrap();
    let options = EngineOptions {
        use_csr: true,
        persist_csr: PersistCsr::LoadAndStore,
        ..Default::default()
    };
    let engine = CypherEngine::with_options(config, sources, options)
        .await
        .unwrap();
    assert_eq!(
        names(&engine.execute(TWO_HOPS, HashMap::new()).await.unwrap()),
        ["Carol"]
    );
    assert_eq!(engine.dataset_versions()["friend.edges"], 1);
    assert_eq!(engine.delete_stored_csr().await.unwrap(), 1);
}

#[tokio::test]
async fn to_sql_quotes_the_physical_relationship_dataset() {
    let query =
        lance_csr::CypherQuery::new("MATCH (:Person {id: 1})-[:KNOWS]->(b:Person) RETURN b.name")
            .unwrap()
            .with_config(friendship_config("friend.edges"));
    let sql = query
        .to_sql(
            HashMap::from([
                ("Person".into(), people()),
                ("friend.edges".into(), knows(&[(1, 2), (2, 3)])),
            ]),
            None,
        )
        .await
        .unwrap();
    assert!(sql.contains("\"friend.edges\""), "{sql}");
}

#[tokio::test]
async fn arrow_input_with_csr() {
    let sources = HashMap::from([
        ("Person".to_string(), EngineSource::Arrow(people())),
        (
            "KNOWS".to_string(),
            EngineSource::Arrow(knows(&[(1, 2), (2, 3), (2, 4)])),
        ),
    ]);
    let engine = CypherEngine::new(config(), sources, true).await.unwrap();

    let batch = engine.execute(TWO_HOPS, HashMap::new()).await.unwrap();
    assert_eq!(names(&batch), ["Carol", "David"]);

    let plan = engine.explain(TWO_HOPS, HashMap::new()).await.unwrap();
    assert!(plan.contains("CsrExpandExec"), "{plan}");

    let csr = &engine.csr_stats()["KNOWS"];
    assert_eq!((csr.edges, csr.update, csr.version), (3, "build", None));
    assert_eq!(engine.node_index_stats()["Person"].rows, 4);
    assert!(engine.dataset_versions().is_empty());
}

#[tokio::test]
async fn parameters_and_streaming() {
    let sources = HashMap::from([
        ("Person".to_string(), EngineSource::Arrow(people())),
        ("KNOWS".to_string(), EngineSource::Arrow(knows(&[(1, 2)]))),
    ]);
    let engine = CypherEngine::new(config(), sources, false).await.unwrap();
    let query = "MATCH (p:Person) WHERE p.id >= $min RETURN p.name AS name ORDER BY name";
    let params = HashMap::from([("min".to_string(), serde_json::json!(3))]);

    let batches: Vec<RecordBatch> = engine
        .execute_stream(query, params)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    let streamed: Vec<String> = batches.iter().flat_map(names).collect();
    assert_eq!(streamed, ["Carol", "David"]);
    assert!(engine.csr_stats().is_empty());
}

#[tokio::test]
async fn lance_input_is_pinned_until_checkout_latest() {
    let dir = tempfile::tempdir().unwrap();
    let person_uri = dir.path().join("person.lance");
    let knows_uri = dir.path().join("knows.lance");
    let (person_uri, knows_uri) = (person_uri.to_str().unwrap(), knows_uri.to_str().unwrap());
    write(people(), person_uri, WriteMode::Create).await;
    write(knows(&[(1, 2), (2, 3)]), knows_uri, WriteMode::Create).await;

    let sources = HashMap::from([
        (
            "Person".to_string(),
            EngineSource::open_lance(person_uri, None, HashMap::new())
                .await
                .unwrap(),
        ),
        (
            "KNOWS".to_string(),
            EngineSource::open_lance(knows_uri, None, HashMap::new())
                .await
                .unwrap(),
        ),
    ]);
    let engine = CypherEngine::new(config(), sources, true).await.unwrap();
    assert_eq!(
        names(&engine.execute(TWO_HOPS, HashMap::new()).await.unwrap()),
        ["Carol"]
    );

    // A write after construction stays invisible until checkout_latest().
    write(knows(&[(2, 4)]), knows_uri, WriteMode::Append).await;
    assert_eq!(
        names(&engine.execute(TWO_HOPS, HashMap::new()).await.unwrap()),
        ["Carol"]
    );

    engine.checkout_latest().await.unwrap();
    assert_eq!(
        names(&engine.execute(TWO_HOPS, HashMap::new()).await.unwrap()),
        ["Carol", "David"]
    );
    let csr = &engine.csr_stats()["KNOWS"];
    assert_eq!((csr.edges, csr.version), (3, Some(2)));
    assert_eq!(engine.dataset_versions()["Person"], 1);
}

#[tokio::test]
async fn optimize_csr_folds_the_delta_into_the_base() {
    let dir = tempfile::tempdir().unwrap();
    let person_uri = dir.path().join("person.lance");
    let knows_uri = dir.path().join("knows.lance");
    let (person_uri, knows_uri) = (person_uri.to_str().unwrap(), knows_uri.to_str().unwrap());
    write(people(), person_uri, WriteMode::Create).await;
    // A base large enough that one appended edge stays under the 25% rebuild threshold.
    let base: Vec<_> = [(1, 2), (2, 3)].into_iter().chain([(3, 4); 8]).collect();
    write(knows(&base), knows_uri, WriteMode::Create).await;
    let mut sources = HashMap::new();
    for (name, uri) in [("Person", person_uri), ("KNOWS", knows_uri)] {
        let source = EngineSource::open_lance(uri, None, HashMap::new());
        sources.insert(name.to_string(), source.await.unwrap());
    }
    let engine = CypherEngine::new(config(), sources, true).await.unwrap();

    write(knows(&[(2, 4)]), knows_uri, WriteMode::Append).await;
    engine.checkout_latest().await.unwrap();
    let csr = engine.csr_stats()["KNOWS"].clone();
    assert_eq!(
        (csr.update, csr.delta_edges, csr.unindexed_edges),
        ("delta", 1, 1)
    );
    assert_eq!((csr.version, csr.base_version), (Some(2), Some(1)));

    engine.optimize_csr().await.unwrap();
    let csr = engine.csr_stats()["KNOWS"].clone();
    assert_eq!((csr.update, csr.edges, csr.delta_edges), ("rebuild", 11, 0));
    assert_eq!((csr.tombstones, csr.unindexed_edges), (0, 0));
    assert_eq!((csr.version, csr.base_version), (Some(2), Some(2)));
    assert_eq!(
        names(&engine.execute(TWO_HOPS, HashMap::new()).await.unwrap()),
        ["Carol", "David"]
    );

    // Nothing left to fold: the CSR is reused as it is.
    engine.optimize_csr().await.unwrap();
    assert_eq!(engine.csr_stats()["KNOWS"].build_ms, csr.build_ms);
}

#[tokio::test]
async fn construction_errors_are_config_errors() {
    let empty = CypherEngine::new(config(), HashMap::new(), false).await;
    assert!(matches!(empty, Err(GraphError::ConfigError { .. })));

    let sources = HashMap::from([
        ("Person".to_string(), EngineSource::Arrow(people())),
        ("KNOWS".to_string(), EngineSource::Arrow(people())),
    ]);
    let missing = CypherEngine::new(config(), sources, false).await;
    match missing {
        Err(GraphError::ConfigError { message, .. }) => assert!(message.contains("src_id")),
        other => panic!("expected a ConfigError, got {:?}", other.err()),
    }
}

/// A pattern predicate in an OPTIONAL MATCH's WHERE may read a variable bound earlier
/// (`person`) that its own pattern doesn't mention; each row counts its own person's tags.
#[tokio::test]
async fn optional_match_where_pattern_reads_an_earlier_variable() {
    let config = GraphConfig::builder()
        .node_table("Person", "id")
        .node_table("Post", "id")
        .node_table("Tag", "id")
        .rel_table("KNOWS", "Person", "Person", "src", "dst")
        .rel_table("CREATED", "Post", "Person", "src", "dst")
        .rel_table("HAS_TAG", "Post", "Tag", "src", "dst")
        .rel_table("INTEREST", "Person", "Tag", "src", "dst")
        .build()
        .unwrap();
    let ids = |ids: Vec<i64>| {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(ids))]).unwrap()
    };
    let edges = |pairs: &[(i64, i64)]| {
        let schema = Arc::new(Schema::new(vec![
            Field::new("src", DataType::Int64, false),
            Field::new("dst", DataType::Int64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from_iter_values(pairs.iter().map(|p| p.0))),
                Arc::new(Int64Array::from_iter_values(pairs.iter().map(|p| p.1))),
            ],
        )
        .unwrap()
    };
    // Person 1 is interested in tags 100 and 101, person 5 in 102. Post 12 matches
    // person 1 through two tags but counts once; friend 4 has no posts.
    let sources = [
        ("Person", ids(vec![1, 2, 3, 4, 5])),
        ("Post", ids(vec![10, 11, 12, 13])),
        ("Tag", ids(vec![100, 101, 102])),
        ("KNOWS", edges(&[(1, 2), (1, 3), (1, 4), (5, 2)])),
        ("CREATED", edges(&[(10, 2), (11, 2), (12, 3), (13, 3)])),
        (
            "HAS_TAG",
            edges(&[(10, 100), (10, 102), (11, 102), (12, 100), (12, 101)]),
        ),
        ("INTEREST", edges(&[(1, 100), (1, 101), (5, 102)])),
    ];
    let query = "MATCH (person:Person)-[:KNOWS]->(friend:Person) \
                 WITH DISTINCT friend, person \
                 OPTIONAL MATCH (friend)<-[:CREATED]-(post:Post) \
                 WHERE (post)-[:HAS_TAG]->(:Tag)<-[:INTEREST]-(person) \
                 RETURN person.id AS p, friend.id AS f, count(post) AS n ORDER BY p, f";
    for use_csr in [false, true] {
        let sources = sources
            .iter()
            .map(|(name, batch)| (name.to_string(), EngineSource::Arrow(batch.clone())))
            .collect();
        let engine = CypherEngine::new(config.clone(), sources, use_csr)
            .await
            .unwrap();
        let result = engine.execute(query, HashMap::new()).await.unwrap();
        let column = |i: usize| {
            let c = result.column(i).as_any().downcast_ref::<Int64Array>();
            c.unwrap().values().to_vec()
        };
        assert_eq!(column(0), [1, 1, 1, 5], "use_csr={use_csr}");
        assert_eq!(column(1), [2, 3, 4, 2], "use_csr={use_csr}");
        assert_eq!(column(2), [1, 1, 0, 2], "use_csr={use_csr}");
    }
}

/// Pattern predicates walked on the CSR (`PathExists`) give the same rows as the
/// relational marking the engine plans without a CSR.
#[tokio::test]
async fn path_exists_matches_the_join_plan() {
    let config = GraphConfig::builder()
        .node_table("Person", "id")
        .node_table("Post", "id")
        .node_table("Tag", "id")
        .rel_table("KNOWS", "Person", "Person", "src", "dst")
        .rel_table("CREATED", "Post", "Person", "src", "dst")
        .rel_table("HAS_TAG", "Post", "Tag", "src", "dst")
        .rel_table("INTEREST", "Person", "Tag", "src", "dst")
        .build()
        .unwrap();
    let ids = |ids: Vec<i64>| {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(ids))]).unwrap()
    };
    let edges = |pairs: Vec<(i64, i64)>| {
        let schema = Arc::new(Schema::new(vec![
            Field::new("src", DataType::Int64, false),
            Field::new("dst", DataType::Int64, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from_iter_values(pairs.iter().map(|p| p.0))),
                Arc::new(Int64Array::from_iter_values(pairs.iter().map(|p| p.1))),
            ],
        )
        .unwrap()
    };
    // Persons 1-8 with a self-loop, a duplicate and mutual edges; person 8 knows nobody.
    // Edges to missing nodes (99, 299, 98) match nothing, as nodes join to their tables.
    let knows = vec![
        (1, 2),
        (2, 1),
        (1, 3),
        (3, 3),
        (3, 4),
        (3, 4),
        (4, 5),
        (5, 6),
        (6, 1),
        (7, 2),
        (8, 99),
    ];
    let created: Vec<_> = (100..116).map(|p| (p, 1 + p % 7)).collect();
    // Posts 112-115 have no tags.
    let has_tag: Vec<_> = (100..112)
        .flat_map(|p| [(p, 200 + p % 5), (p, 200 + p % 3)])
        .chain([(113, 299)])
        .collect();
    let interest = vec![
        (1, 200),
        (2, 201),
        (2, 204),
        (3, 202),
        (5, 203),
        (6, 200),
        (6, 204),
        (98, 203),
    ];
    let sources = [
        ("Person", ids((1..=8).collect())),
        ("Post", ids((100..116).collect())),
        ("Tag", ids((200..205).collect())),
        ("KNOWS", edges(knows)),
        ("CREATED", edges(created)),
        ("HAS_TAG", edges(has_tag)),
        ("INTEREST", edges(interest)),
    ];
    let queries = [
        // (query, walked on the CSR)
        (
            "MATCH (a:Person) WHERE (a)-[:KNOWS]->(:Person) RETURN a.id AS a",
            true,
        ),
        (
            "MATCH (a:Person) WHERE NOT (a)<-[:KNOWS]-() RETURN a.id AS a",
            true,
        ),
        (
            "MATCH (a:Person), (b:Person) WHERE a.id < b.id AND NOT (a)-[:KNOWS]-(b) \
             RETURN a.id AS a, b.id AS b",
            true,
        ),
        (
            "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE (a)<-[:KNOWS]-(b) \
             RETURN a.id AS a, b.id AS b",
            true,
        ),
        (
            "MATCH (p:Post), (person:Person) \
             WHERE (p)-[:HAS_TAG]->(:Tag)<-[:INTEREST]-(person) RETURN p.id AS p, person.id AS q",
            true,
        ),
        (
            "MATCH (person:Person)-[:KNOWS]->(friend:Person) WITH DISTINCT friend, person \
             OPTIONAL MATCH (friend)<-[:CREATED]-(post:Post) \
             WITH friend, person, collect(post) AS posts \
             RETURN person.id AS p, friend.id AS f, size(posts) AS n, \
             size([x IN posts WHERE (x)-[:HAS_TAG]->()<-[:INTEREST]-(person)]) AS c",
            true,
        ),
        (
            "MATCH (person:Person)-[:KNOWS]->(friend:Person) WITH DISTINCT friend, person \
             OPTIONAL MATCH (friend)<-[:CREATED]-(post:Post) \
             WITH friend, person, post, \
             CASE WHEN (post)-[:HAS_TAG]->()<-[:INTEREST]-(person) THEN 1 END AS common \
             RETURN person.id AS p, friend.id AS f, count(post) AS n, count(common) AS c",
            true,
        ),
        (
            "MATCH (person:Person)-[:KNOWS]->(friend:Person) WITH DISTINCT friend, person \
             OPTIONAL MATCH (friend)<-[:CREATED]-(post:Post) \
             WHERE (post)-[:HAS_TAG]->(:Tag)<-[:INTEREST]-(person) \
             RETURN person.id AS p, friend.id AS f, count(post) AS n",
            true,
        ),
        // Not walked: one type twice, a named middle node, a WHERE inside the pattern.
        (
            "MATCH (a:Person) WHERE (a)-[:KNOWS]->()-[:KNOWS]->(:Person) RETURN a.id AS a",
            false,
        ),
        (
            "MATCH (a:Person) WHERE (a)<-[:CREATED]-(m:Post)-[:HAS_TAG]->(:Tag) RETURN a.id AS a",
            false,
        ),
    ];
    let mut engines = Vec::new();
    for use_csr in [false, true] {
        let sources = sources
            .iter()
            .map(|(name, batch)| (name.to_string(), EngineSource::Arrow(batch.clone())))
            .collect();
        engines.push(
            CypherEngine::new(config.clone(), sources, use_csr)
                .await
                .unwrap(),
        );
    }
    for (query, walked) in queries {
        let mut rows = Vec::new();
        for engine in &engines {
            let batch = engine.execute(query, HashMap::new()).await.unwrap();
            let mut lines: Vec<String> = arrow::util::pretty::pretty_format_batches(&[batch])
                .unwrap()
                .to_string()
                .lines()
                .map(str::to_string)
                .collect();
            lines.sort();
            rows.push(lines);
        }
        assert_eq!(rows[0], rows[1], "{query}");
        assert!(rows[0].len() > 4, "no rows from {query}");
        let plan = engines[1].explain(query, HashMap::new()).await.unwrap();
        assert_eq!(plan.contains("PathExistsExec"), walked, "{query}\n{plan}");
        let plan = engines[0].explain(query, HashMap::new()).await.unwrap();
        assert!(!plan.contains("PathExistsExec"), "{query}\n{plan}");
    }
}

#[tokio::test]
async fn named_path_endpoint_labels_ignore_case() {
    let project = RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int64Array::from(vec![1])) as arrow_array::ArrayRef,
    )])
    .unwrap();
    // WORKS_ON spells its source label "person" while KNOWS spells it "Person".
    let cfg = GraphConfig::builder()
        .node_table("Person", "id")
        .node_table("Project", "id")
        .rel_table("KNOWS", "Person", "Person", "src_id", "dst_id")
        .rel_table("WORKS_ON", "person", "Project", "src_id", "dst_id")
        .build()
        .unwrap();
    for use_csr in [false, true] {
        let engine = CypherEngine::new(
            cfg.clone(),
            HashMap::from([
                ("Person".into(), EngineSource::Arrow(people())),
                ("Project".into(), EngineSource::Arrow(project.clone())),
                ("KNOWS".into(), EngineSource::Arrow(knows(&[(1, 2)]))),
                ("WORKS_ON".into(), EngineSource::Arrow(knows(&[(2, 1)]))),
            ]),
            use_csr,
        )
        .await
        .unwrap();
        let batch = engine
            .execute(
                "MATCH p = (a:Person)-[:KNOWS]->(b:Person)-[:WORKS_ON]->(c:Project) RETURN length(p) AS n",
                HashMap::new(),
            )
            .await
            .unwrap();
        let n = batch
            .column_by_name("n")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(n.values(), &[2], "use_csr={use_csr}");
    }
}

#[tokio::test]
async fn named_paths_build_path_values_only_when_read() {
    let cfg = GraphConfig::builder()
        .node_table("Person", "id")
        .rel_table("KNOWS", "Person", "Person", "src_id", "dst_id")
        .build()
        .unwrap();
    let edges = [(1, 2), (2, 3), (3, 1), (1, 3), (3, 4), (2, 2)];
    let path = "MATCH p = (a:Person {id: 1})-[:KNOWS*1..3]->(b:Person)";
    // (return clause, the path operator's output: none when the query never names `p`
    // again and plans as the unnamed pattern, endpoints when it only carries `p`)
    let cases = [
        ("RETURN count(*) AS n", None),
        ("RETURN count(b.id) AS n", None),
        ("WITH b, p RETURN count(b) AS n", Some("endpoints")),
        ("RETURN count(p) AS n", Some("p")),
        ("RETURN count(length(p)) AS n", Some("p")),
        ("RETURN count(nodes(p)) AS n", Some("p")),
        ("RETURN count(relationships(p)) AS n", Some("p")),
        ("WITH p AS q RETURN count(q) AS n", Some("p")),
    ];
    for use_csr in [false, true] {
        let engine = CypherEngine::new(
            cfg.clone(),
            HashMap::from([
                ("Person".into(), EngineSource::Arrow(people())),
                ("KNOWS".into(), EngineSource::Arrow(knows(&edges))),
            ]),
            use_csr,
        )
        .await
        .unwrap();
        let count = |query: String| {
            let engine = &engine;
            async move {
                let batch = engine.execute(&query, HashMap::new()).await.unwrap();
                let n = batch.column_by_name("n").unwrap();
                n.as_any().downcast_ref::<Int64Array>().unwrap().value(0)
            }
        };
        let expected = count(format!("{path} RETURN count(p) AS n")).await;
        assert!(expected > 4, "use_csr={use_csr}");
        for (ret, node) in cases {
            let query = format!("{path} {ret}");
            assert_eq!(
                count(query.clone()).await,
                expected,
                "use_csr={use_csr} {query}"
            );
            let plan = engine.explain(&query, HashMap::new()).await.unwrap();
            let walk = if use_csr {
                "csr walk"
            } else {
                "edge inventory"
            };
            let found = match node {
                Some(node) => plan.contains(&format!("PathMatchExec: {node} {walk}")),
                None => !plan.contains("PathMatchExec"),
            };
            assert!(found, "use_csr={use_csr} {query}\n{plan}");
        }
    }
}

#[tokio::test]
async fn anonymous_patterns_keep_mixed_label_identity_and_query_semantics() {
    use arrow_array::{cast::AsArray, StructArray};
    for use_csr in [false, true] {
        let project = RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(Int64Array::from(vec![1])) as arrow_array::ArrayRef,
            ),
            (
                "title",
                Arc::new(StringArray::from(vec!["Project one"])) as arrow_array::ArrayRef,
            ),
        ])
        .unwrap();
        let cfg = GraphConfig::builder()
            .node_table("Person", "id")
            .node_table("Project", "id")
            .rel_table("KNOWS", "Person", "Person", "src_id", "dst_id")
            .rel_table("WORKS_ON", "Person", "Project", "src_id", "dst_id")
            .build()
            .unwrap();
        let engine = CypherEngine::new(
            cfg,
            HashMap::from([
                ("Person".into(), EngineSource::Arrow(people())),
                ("Project".into(), EngineSource::Arrow(project)),
                (
                    "KNOWS".into(),
                    EngineSource::Arrow(knows(&[(1, 2), (1, 2), (1, 1)])),
                ),
                ("WORKS_ON".into(), EngineSource::Arrow(knows(&[(1, 1)]))),
            ]),
            use_csr,
        )
        .await
        .unwrap();
        for query in [
            "MATCH (a)-[]-(b) RETURN a,b",
            "MATCH (a)-[r]-(b) RETURN a,r,b",
            "MATCH p = (a)-[]-(b) RETURN p",
        ] {
            let batch = engine.execute(query, HashMap::new()).await.unwrap();
            assert_eq!(batch.num_rows(), 7, "{query}");
            if let Some(column) = batch.column_by_name("a") {
                let entity = column.as_any().downcast_ref::<StructArray>().unwrap();
                let identity = entity
                    .column_by_name("__lance_csr_identity")
                    .unwrap()
                    .as_struct();
                let labels = identity.column_by_name("label").unwrap().as_string::<i32>();
                assert!((0..labels.len()).any(|row| labels.value(row) == "Person"));
                assert!((0..labels.len()).any(|row| labels.value(row) == "Project"));
            }
        }
        for (query, expected) in [
            ("MATCH (a)-[]-(b) RETURN count(*) AS total", 7),
            (
                "MATCH (a)-[]-(b) WHERE a.name = 'Alice' RETURN count(*) AS total",
                4,
            ),
        ] {
            let batch = engine.execute(query, HashMap::new()).await.unwrap();
            assert_eq!(
                batch
                    .column_by_name("total")
                    .unwrap()
                    .as_primitive::<arrow_array::types::Int64Type>()
                    .value(0),
                expected
            );
        }
        let alias = engine
            .execute(
                "MATCH (a)-[]-(b) WITH a AS friend RETURN friend",
                HashMap::new(),
            )
            .await
            .unwrap();
        assert_eq!(alias.num_rows(), 7);
        assert!(matches!(
            alias.schema().field(0).data_type(),
            DataType::Struct(_)
        ));
        let limit = engine
            .execute(
                "MATCH p = (a)-[]-(b) RETURN p SKIP 2 LIMIT 3",
                HashMap::new(),
            )
            .await
            .unwrap();
        assert_eq!(limit.num_rows(), 3);
    }
}

#[tokio::test]
async fn string_predicate_parameters_preserve_literals_nulls_and_cached_values() {
    use serde_json::json;
    let batch = RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5])) as arrow_array::ArrayRef,
        ),
        (
            "name",
            Arc::new(StringArray::from(vec![
                Some("Ada_%\\Zoë"),
                Some("Ada"),
                Some("ada"),
                None,
                Some(""),
            ])) as arrow_array::ArrayRef,
        ),
    ])
    .unwrap();
    let engine = CypherEngine::new(
        config(),
        HashMap::from([
            ("Person".into(), EngineSource::Arrow(batch)),
            ("KNOWS".into(), EngineSource::Arrow(knows(&[]))),
        ]),
        false,
    )
    .await
    .unwrap();
    for (operator, needle, expected) in [
        ("CONTAINS", json!("Ada"), 2),
        ("CONTAINS", json!("ada"), 1),
        ("CONTAINS", json!("%"), 1),
        ("CONTAINS", json!("_"), 1),
        ("CONTAINS", json!("\\"), 1),
        ("CONTAINS", json!("Zoë"), 1),
        ("CONTAINS", json!(""), 4),
        ("CONTAINS", json!(null), 0),
        ("CONTAINS", json!(42), 0),
        ("CONTAINS", json!("' OR true //"), 0),
        ("STARTS WITH", json!("Ada"), 2),
        ("STARTS WITH", json!(""), 4),
        ("STARTS WITH", json!(null), 0),
        ("ENDS WITH", json!("Zoë"), 1),
        ("ENDS WITH", json!(""), 4),
        ("ENDS WITH", json!(null), 0),
    ] {
        let text = format!(
            "MATCH (p:Person) WHERE p.name {operator} $needle RETURN p.name AS name ORDER BY p.id"
        );
        let batches: Vec<_> = engine
            .execute_stream(&text, HashMap::from([("needle".into(), needle.clone())]))
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            expected,
            "{operator} {needle}"
        );
    }
    // Literal metacharacters are text, as for bound operands, rather than SQL LIKE wildcards.
    for (pattern, expected) in [("%", 1), ("_", 1), ("", 4)] {
        let text =
            format!("MATCH (p:Person) WHERE p.name CONTAINS '{pattern}' RETURN p.name AS name");
        let batches: Vec<_> = engine
            .execute_stream(&text, HashMap::new())
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            expected
        );
    }
    let text = "MATCH (p:Person) WITH p WHERE p.name STARTS WITH left($needle, $n) RETURN p.name AS name ORDER BY p.id SKIP $skip LIMIT $take";
    let batches: Vec<_> = engine
        .execute_stream(
            text,
            HashMap::from([
                ("needle".into(), json!("Ada")),
                ("n".into(), json!(1)),
                ("skip".into(), json!(1)),
                ("take".into(), json!(1)),
            ]),
        )
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(batches.iter().flat_map(names).collect::<Vec<_>>(), ["Ada"]);
    assert!(engine
        .execute_stream(
            "MATCH (p:Person) WHERE p.name CONTAINS $missing RETURN p",
            HashMap::new()
        )
        .await
        .is_err());
}

#[tokio::test]
async fn parameterized_key_map_with_declared_property_projection() {
    let config = GraphConfig::builder()
        .with_node_mapping(
            lance_csr::NodeMapping::new("Person", "id").with_properties(vec!["name".into()]),
        )
        .build()
        .unwrap();
    let engine = CypherEngine::new(
        config,
        HashMap::from([("Person".into(), EngineSource::Arrow(people()))]),
        false,
    )
    .await
    .unwrap();
    let batches: Vec<_> = engine
        .execute_stream(
            "MATCH (p:Person {id:$id}) RETURN p.name AS name",
            HashMap::from([("id".into(), serde_json::json!(1))]),
        )
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap();
    assert_eq!(
        batches.iter().flat_map(names).collect::<Vec<_>>(),
        ["Alice"]
    );
}

/// Returned properties keep their source field's metadata (here an Arrow extension
/// name) across hops, on the CSR and on the join plan.
#[tokio::test]
async fn returned_properties_keep_field_metadata() {
    let tag = |batch: RecordBatch, column: &str, name: &str| {
        let schema = batch.schema();
        let fields = schema.fields().iter().map(|f| {
            let f = f.as_ref().clone();
            if f.name() == column {
                f.with_metadata(HashMap::from([(
                    "ARROW:extension:name".into(),
                    name.into(),
                )]))
            } else {
                f
            }
        });
        batch
            .with_schema(Arc::new(Schema::new(fields.collect::<Vec<_>>())))
            .unwrap()
    };
    let people = tag(people(), "name", "test.name");
    let knows = tag(knows(&[(1, 2), (2, 3)]), "dst_id", "test.dst");
    let queries = [
        ("MATCH (p:Person) RETURN p.name AS name", "test.name"),
        (
            "MATCH (:Person)-[:KNOWS]->(b:Person) RETURN b.name AS name",
            "test.name",
        ),
        (
            "MATCH (:Person)-[:KNOWS]->(b:Person) RETURN b.name",
            "test.name",
        ),
        (
            "MATCH (:Person)-[:KNOWS*1..2]->(b:Person) RETURN b.name AS name",
            "test.name",
        ),
        (
            "MATCH (:Person)-[k:KNOWS]->(:Person) RETURN k.dst_id AS dst",
            "test.dst",
        ),
    ];
    for use_csr in [false, true] {
        let sources = HashMap::from([
            ("Person".to_string(), EngineSource::Arrow(people.clone())),
            ("KNOWS".to_string(), EngineSource::Arrow(knows.clone())),
        ]);
        let engine = CypherEngine::new(config(), sources, use_csr).await.unwrap();
        for (query, expected) in queries {
            let batch = engine.execute(query, HashMap::new()).await.unwrap();
            let metadata = batch.schema().field(0).metadata().clone();
            assert_eq!(
                metadata.get("ARROW:extension:name").map(String::as_str),
                Some(expected),
                "use_csr={use_csr}: {query}"
            );
        }
    }
}

/// A typed relationship is planned as flat columns, so `collect(r)` gathers its properties
/// as maps. An unmatched OPTIONAL relationship is skipped, as Cypher's collect skips nulls.
#[tokio::test]
async fn collect_typed_relationship() {
    use arrow::util::display::array_value_to_string;
    let cases = [
        (
            "MATCH (a:Person)-[r:KNOWS]->(b) WITH r ORDER BY r.src_id \
             RETURN collect(r) AS edges",
            vec!["[{src_id: 1, dst_id: 2}, {src_id: 1, dst_id: 2}, {src_id: 3, dst_id: 4}]"],
        ),
        (
            "MATCH (a:Person)-[r:KNOWS]->(b) RETURN size(collect(DISTINCT r)) AS edges",
            vec!["2"],
        ),
        (
            "MATCH (a:Person) OPTIONAL MATCH (a)-[r:KNOWS]->(b) \
             WITH a, collect(r) AS edges RETURN size(edges) AS edges ORDER BY a.id",
            vec!["2", "0", "1", "0"],
        ),
    ];
    for use_csr in [false, true] {
        let sources = HashMap::from([
            ("Person".to_string(), EngineSource::Arrow(people())),
            (
                "KNOWS".to_string(),
                EngineSource::Arrow(knows(&[(1, 2), (1, 2), (3, 4)])),
            ),
        ]);
        let engine = CypherEngine::new(config(), sources, use_csr).await.unwrap();
        for (query, expected) in &cases {
            let result = engine.execute(query, HashMap::new()).await.unwrap();
            let edges = result.column_by_name("edges").unwrap();
            let values: Vec<_> = (0..edges.len())
                .map(|i| array_value_to_string(edges, i).unwrap())
                .collect();
            assert_eq!(&values, expected, "use_csr={use_csr}: {query}");
        }
    }
}

/// The search compares keys as i64 and stops at the shortest depth, so string keys and a
/// minimum above 1 are refused instead of silently matching nothing.
#[tokio::test]
async fn shortest_path_refuses_string_keys_and_long_minimums() {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Utf8, false)]));
    let users = RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(vec!["u1", "u2", "u3"]))],
    )
    .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("src_id", DataType::Utf8, false),
        Field::new("dst_id", DataType::Utf8, false),
    ]));
    let follows = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(StringArray::from(vec!["u1", "u2"])),
            Arc::new(StringArray::from(vec!["u2", "u3"])),
        ],
    )
    .unwrap();
    let sources = HashMap::from([
        ("Person".to_string(), EngineSource::Arrow(users)),
        ("KNOWS".to_string(), EngineSource::Arrow(follows)),
    ]);
    let engine = CypherEngine::new(config(), sources, false).await.unwrap();
    for returned in ["length(p) AS l", "nodes(p) AS ns"] {
        let query = format!(
            "MATCH p=shortestPath((a:Person {{id: 'u1'}})-[:KNOWS*]->(b:Person {{id: 'u3'}})) \
             RETURN {returned}"
        );
        let err = engine.execute(&query, HashMap::new()).await.unwrap_err();
        assert!(
            matches!(err, GraphError::UnsupportedFeature { .. })
                && err.to_string().contains("non-integer key"),
            "{returned}: {err}"
        );
    }

    // 1 -> 2 directly, and 1 -> 3 -> 4 -> 2: a minimum of 2 would have to skip the first.
    let sources = HashMap::from([
        ("Person".to_string(), EngineSource::Arrow(people())),
        (
            "KNOWS".to_string(),
            EngineSource::Arrow(knows(&[(1, 2), (1, 3), (3, 4), (4, 2)])),
        ),
    ]);
    let engine = CypherEngine::new(config(), sources, false).await.unwrap();
    let err = engine
        .execute(
            "MATCH p=shortestPath((a:Person {id: 1})-[:KNOWS*2..5]->(b:Person {id: 2})) \
             RETURN length(p) AS l",
            HashMap::new(),
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("minimum length above 1"), "{err}");
    let batch = engine
        .execute(
            "MATCH p=shortestPath((a:Person {id: 1})-[:KNOWS*1..5]->(b:Person {id: 2})) \
             RETURN b.name AS name",
            HashMap::new(),
        )
        .await
        .unwrap();
    assert_eq!(names(&batch), ["Bob"]);
}

#[tokio::test]
async fn list_indexes_count_negative_positions_from_the_end() {
    let sources = HashMap::from([
        ("Person".to_string(), EngineSource::Arrow(people())),
        ("KNOWS".to_string(), EngineSource::Arrow(knows(&[(1, 2)]))),
    ]);
    let engine = CypherEngine::new(config(), sources, false).await.unwrap();
    let batch = engine
        .execute(
            "RETURN [10, 20, 30][0] AS a, [10, 20, 30][2] AS b, [10, 20, 30][3] AS c, \
             [10, 20, 30][-1] AS d, [10, 20, 30][-3] AS e, [10, 20, 30][-4] AS f",
            HashMap::new(),
        )
        .await
        .unwrap();
    let value = |name: &str| {
        let column = batch.column_by_name(name).unwrap();
        let column = arrow::compute::cast(column, &DataType::Int64).unwrap();
        let column = column.as_any().downcast_ref::<Int64Array>().unwrap();
        column.is_valid(0).then(|| column.value(0))
    };
    let got: Vec<_> = ["a", "b", "c", "d", "e", "f"].map(value).into();
    assert_eq!(got, [Some(10), Some(30), None, Some(30), Some(10), None]);
}

#[tokio::test]
async fn order_by_a_comprehension_is_an_error_not_a_panic() {
    let sources = HashMap::from([
        ("Person".to_string(), EngineSource::Arrow(people())),
        ("KNOWS".to_string(), EngineSource::Arrow(knows(&[(1, 2)]))),
    ]);
    let engine = CypherEngine::new(config(), sources, false).await.unwrap();
    for query in [
        "MATCH (n:Person) RETURN n.name AS name ORDER BY size([x IN [1, 2, 3] WHERE x > n.id])",
        "MATCH (n:Person) WITH n ORDER BY size([(n)-[:KNOWS]->(m) | m]) RETURN n.name AS name",
        "MATCH (n:Person) RETURN n.name AS name ORDER BY exists((n)-[:KNOWS]->())",
    ] {
        let err = engine.execute(query, HashMap::new()).await.unwrap_err();
        assert!(err.to_string().contains("in ORDER BY"), "{query}: {err}");
    }
    let batch = engine
        .execute(
            "MATCH (n:Person) RETURN n.name AS name, size([x IN [1, 2, 3] WHERE x > n.id]) AS s \
             ORDER BY s, name",
            HashMap::new(),
        )
        .await
        .unwrap();
    assert_eq!(names(&batch), ["Carol", "David", "Bob", "Alice"]);
}

fn int_edges(src: Vec<i64>, dst: Vec<i64>) -> EngineSource {
    EngineSource::Arrow(
        RecordBatch::try_from_iter([
            ("src", Arc::new(Int64Array::from(src)) as ArrayRef),
            ("dst", Arc::new(Int64Array::from(dst)) as ArrayRef),
        ])
        .unwrap(),
    )
}

#[tokio::test]
async fn conflicting_inline_properties_on_same_variable_return_no_rows() {
    let config = GraphConfig::builder()
        .node_table("N", "id")
        .rel_table("R", "N", "N", "src", "dst")
        .rel_table("S", "N", "N", "src", "dst")
        .build()
        .unwrap();
    let nodes = RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int64Array::from(vec![1_i64, 2])) as ArrayRef,
    )])
    .unwrap();
    let sources = HashMap::from([
        ("N".to_string(), EngineSource::Arrow(nodes)),
        ("R".to_string(), int_edges(vec![1, 2], vec![2, 1])),
        ("S".to_string(), int_edges(vec![1], vec![2])),
    ]);
    let engine = CypherEngine::new(config, sources, true).await.unwrap();

    for query in [
        "MATCH (n:N {id: 2})-[:R]->(x:N), (n:N {id: 1})-[:S]->(y:N) RETURN n.id",
        "MATCH (a:N)-[:R]->(n:N {id: 2}), (n:N {id: 1})-[:S]->(y:N) RETURN n.id",
    ] {
        let batch = engine.execute(query, HashMap::new()).await.unwrap();
        assert_eq!(
            batch.num_rows(),
            0,
            "{query} must preserve both constraints"
        );
    }
}

#[tokio::test]
async fn coverage_only_applies_to_initial_unfiltered_scan_not_hub_after_hop_or_filter() {
    let config = GraphConfig::builder()
        .node_table("N", "id")
        .rel_table("P", "N", "N", "src", "dst")
        .rel_table("Dense", "N", "N", "src", "dst")
        .rel_table("Sparse", "N", "N", "src", "dst")
        .build()
        .unwrap();
    let nodes = RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int64Array::from((0_i64..1000).collect::<Vec<_>>())) as ArrayRef,
    )])
    .unwrap();
    // Hub 0 has 100 incoming P edges, 100 outgoing Sparse edges, and no Dense edge.
    // Node 1 has 1 incoming P edge, 1 Dense edge, and 1 Sparse edge.
    // Globally: Dense has fan-out 1.0 (coverage 0.999); Sparse has fan-out 50.5 (coverage 0.002).
    let mut hub = vec![0_i64; 100];
    hub.push(1);
    let sources = HashMap::from([
        ("N".to_string(), EngineSource::Arrow(nodes)),
        ("P".to_string(), int_edges((2..103).collect(), hub.clone())),
        (
            "Dense".to_string(),
            int_edges((1..1000).collect(), (0..999).collect()),
        ),
        ("Sparse".to_string(), int_edges(hub, (2..103).collect())),
    ]);
    let engine = CypherEngine::new(config, sources, true).await.unwrap();

    let csr_lines = |plan: &str| -> Vec<String> {
        // DataFusion plans print bottom-to-top; reverse so index 0 is the first expansion.
        let mut lines: Vec<String> = plan
            .lines()
            .filter(|l| l.contains("CsrExpandExec"))
            .map(str::to_string)
            .collect();
        lines.reverse();
        lines
    };

    // Unfiltered query reaching the hub through P: the second hop must use conditional
    // fan-out and expand Dense (1.0) before Sparse (50.5).
    let after_hop =
        "MATCH (a:N)-[:P]->(b:N)-[:Dense]->(d:N), (b)-[:Sparse]->(c:N) RETURN a.id, c.id, d.id";
    let res = engine.execute(after_hop, HashMap::new()).await.unwrap();
    assert_eq!(res.num_rows(), 1);
    let plan = engine.explain(after_hop, HashMap::new()).await.unwrap();
    let expands = csr_lines(&plan);
    assert_eq!(expands.len(), 3, "{plan}");
    assert!(expands[0].contains("take=b["), "{expands:?}");
    assert!(expands[1].contains("take=d["), "{expands:?}");
    assert!(expands[2].contains("take=c["), "{expands:?}");

    // Filtered start at the hub: must also use conditional fan-out and expand Dense first.
    let filtered_hub =
        "MATCH (b:N {id: 0})-[:Dense]->(d:N), (b)-[:Sparse]->(c:N) RETURN c.id, d.id";
    let res = engine.execute(filtered_hub, HashMap::new()).await.unwrap();
    assert_eq!(res.num_rows(), 0);
    let plan = engine.explain(filtered_hub, HashMap::new()).await.unwrap();
    let expands = csr_lines(&plan);
    assert_eq!(expands.len(), 2, "{plan}");
    assert!(expands[0].contains("take=d["), "{expands:?}");
    assert!(expands[1].contains("take=c["), "{expands:?}");

    // Unfiltered start on N: the initial expansion scans all of N, so coverage weighting
    // applies and expands Sparse (0.101) before Dense (0.999).
    let unfiltered_start =
        "MATCH (b:N)-[:Dense]->(d:N), (b)-[:Sparse]->(c:N) RETURN b.id, c.id, d.id";
    let res = engine
        .execute(unfiltered_start, HashMap::new())
        .await
        .unwrap();
    assert_eq!(res.num_rows(), 1);
    let plan = engine
        .explain(unfiltered_start, HashMap::new())
        .await
        .unwrap();
    let expands = csr_lines(&plan);
    assert_eq!(expands.len(), 2, "{plan}");
    assert!(expands[0].contains("take=c["), "{expands:?}");
    assert!(expands[1].contains("take=d["), "{expands:?}");
}

#[tokio::test]
async fn closing_edge_orientation_is_independent_of_query_phrasing() {
    let config = GraphConfig::builder()
        .node_table("Person", "id")
        .node_table("Comment", "id")
        .node_table("Post", "id")
        .rel_table("commentHasCreator", "Comment", "Person", "src", "dst")
        .rel_table("postHasCreator", "Post", "Person", "src", "dst")
        .rel_table("replyOfPost", "Comment", "Post", "src", "dst")
        .build()
        .unwrap();
    // 40 comments created by 2 persons (incoming fan-out 20.0, outgoing fan-out 1.0).
    // Half the comments (0..20) reply to posts (coverage 0.5).
    let people = RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int64Array::from(vec![0_i64, 1])) as ArrayRef,
    )])
    .unwrap();
    let comments = RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int64Array::from((0_i64..40).collect::<Vec<_>>())) as ArrayRef,
    )])
    .unwrap();
    let posts = RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int64Array::from((0_i64..20).collect::<Vec<_>>())) as ArrayRef,
    )])
    .unwrap();
    let comment_creators: Vec<i64> = (0_i64..40).map(|i| i % 2).collect();
    let post_creators: Vec<i64> = (0_i64..20)
        .map(|i| if i < 10 { i % 2 } else { (i + 1) % 2 })
        .collect();
    let sources = HashMap::from([
        ("Person".to_string(), EngineSource::Arrow(people)),
        ("Comment".to_string(), EngineSource::Arrow(comments)),
        ("Post".to_string(), EngineSource::Arrow(posts)),
        (
            "commentHasCreator".to_string(),
            int_edges((0..40).collect(), comment_creators),
        ),
        (
            "postHasCreator".to_string(),
            int_edges((0..20).collect(), post_creators),
        ),
        (
            "replyOfPost".to_string(),
            int_edges((0..20).collect(), (0..20).collect()),
        ),
    ]);
    let engine = CypherEngine::new(config, sources, true).await.unwrap();

    for pattern in [
        "(c:Comment)-[:commentHasCreator]->(creator:Person), (c)-[:replyOfPost]->(post:Post)-[:postHasCreator]->(creator)",
        "(c:Comment)-[:replyOfPost]->(post:Post)-[:postHasCreator]->(creator:Person)<-[:commentHasCreator]-(c)",
        "(c:Comment)-[:replyOfPost]->(post:Post)-[:postHasCreator]->(creator:Person), (c)-[:commentHasCreator]->(creator)",
    ] {
        let query = format!("MATCH {pattern} RETURN COUNT(DISTINCT c.id) AS n");
        let batch = engine.execute(&query, HashMap::new()).await.unwrap();
        let count = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0);
        assert_eq!(count, 10, "{query}");

        let plan = engine.explain(&query, HashMap::new()).await.unwrap();
        let mut expands: Vec<&str> = plan
            .lines()
            .filter(|l| l.contains("CsrExpandExec"))
            .collect();
        expands.reverse();
        assert_eq!(expands.len(), 3, "{query}:\n{plan}");
        // Cost-based ordering starts from Person (2 rows) -> Post (20) -> Comment (20),
        // then closes commentHasCreator from the lower fan-out Comment end (1.0 < 20.0).
        assert!(expands[0].contains("take=post["), "{query}: {expands:?}");
        assert!(expands[1].contains("take=c["), "{query}: {expands:?}");
        assert!(
            expands[2].contains("key=c__id") && expands[2].contains("match=creator__id"),
            "{query}: expected closing edge to walk from c to creator, got {expands:?}"
        );
    }
}

#[tokio::test]
async fn anonymous_nodes_avoid_explicit_names_regardless_of_case() {
    let config = GraphConfig::builder()
        .node_table("Comment", "id")
        .node_table("Person", "id")
        .rel_table("CREATED_BY", "Comment", "Person", "src", "dst")
        .rel_table("KNOWS", "Person", "Person", "src", "dst")
        .build()
        .unwrap();
    let comments = RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int64Array::from(vec![10_i64, 11, 12])) as ArrayRef,
    )])
    .unwrap();
    let people = RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int64Array::from(vec![1_i64, 2])) as ArrayRef,
    )])
    .unwrap();
    let sources = HashMap::from([
        ("Comment".to_string(), EngineSource::Arrow(comments)),
        ("Person".to_string(), EngineSource::Arrow(people)),
        (
            "CREATED_BY".to_string(),
            int_edges(vec![10, 11, 12], vec![1, 1, 1]),
        ),
        ("KNOWS".to_string(), int_edges(vec![1], vec![2])),
    ]);
    let engine = CypherEngine::new(config, sources, true).await.unwrap();

    // A filter on the far end reorders the path. Both routes generate internal names.
    for (alias, filtered) in [
        ("_anon_1", true),
        ("_node_1", false),
        ("_ANON_1", true),
        ("_Node_1", false),
    ] {
        let filter = if filtered {
            format!("WHERE {alias}.id = 2")
        } else {
            String::new()
        };
        let query = format!(
            "MATCH (c:Comment)-[:CREATED_BY]->(:Person)-[:KNOWS]->({alias}:Person) \
                             {filter} RETURN c.id, {alias}.id"
        );
        let batch = engine.execute(&query, HashMap::new()).await.unwrap();
        let c_ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let p_ids = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let mut rows: Vec<(i64, i64)> = (0..batch.num_rows())
            .map(|i| (c_ids.value(i), p_ids.value(i)))
            .collect();
        rows.sort_unstable();
        assert_eq!(rows, vec![(10, 2), (11, 2), (12, 2)], "{query}");
    }
}

#[tokio::test]
async fn mixed_label_root_hop_count_uses_degrees_in_place() {
    let config = GraphConfig::builder()
        .node_table("Comment", "id")
        .node_table("Person", "id")
        .rel_table("commentHasCreator", "Comment", "Person", "src", "dst")
        .build()
        .unwrap();
    // Comment (6 rows) is larger than Person (2 rows); each person has >= 2 comments so
    // `try_build_root_hop_count` folds `count(c.id)` into an in-place CSR degree lookup.
    let comments = RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int64Array::from((0_i64..6).collect::<Vec<_>>())) as ArrayRef,
    )])
    .unwrap();
    let people = RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int64Array::from(vec![1_i64, 2])) as ArrayRef,
    )])
    .unwrap();
    let sources = HashMap::from([
        ("Comment".to_string(), EngineSource::Arrow(comments)),
        ("Person".to_string(), EngineSource::Arrow(people)),
        (
            "commentHasCreator".to_string(),
            int_edges((0..6).collect(), vec![1, 1, 1, 1, 2, 2]),
        ),
    ]);
    let engine = CypherEngine::new(config, sources, true).await.unwrap();
    let query = "MATCH (c:Comment)-[:commentHasCreator]->(p:Person) RETURN p.id, count(c.id) AS n";
    let plan = engine.explain(query, HashMap::new()).await.unwrap();
    assert!(
        plan.contains("degrees="),
        "expected degrees= in plan:\n{plan}"
    );

    let batch = engine.execute(query, HashMap::new()).await.unwrap();
    let p_ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let counts = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let mut rows: Vec<(i64, i64)> = (0..batch.num_rows())
        .map(|i| (p_ids.value(i), counts.value(i)))
        .collect();
    rows.sort_unstable();
    assert_eq!(rows, vec![(1, 4), (2, 2)]);
}
