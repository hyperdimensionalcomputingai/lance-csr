use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use lance_csr::config::GraphConfig;
use lance_csr::{CypherQuery, ExecutionStrategy, NodeMapping, RelationshipMapping};

fn config() -> GraphConfig {
    let mut knows =
        RelationshipMapping::new("KNOWS", "src_id", "dst_id").with_endpoints("Person", "Person");
    knows.property_fields = vec!["since".to_string()];
    GraphConfig::builder()
        .with_node_mapping(NodeMapping {
            label: "Person".to_string(),
            id_field: "id".to_string(),
            property_fields: vec!["name".to_string()],
            filter_conditions: None,
        })
        .with_relationship_mapping(knows)
        .build()
        .unwrap()
}

fn datasets() -> HashMap<String, RecordBatch> {
    let people = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(StringArray::from(vec!["Alice", "Bob", "Carol"])),
        ],
    )
    .unwrap();
    let knows = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("src_id", DataType::Int64, false),
            Field::new("dst_id", DataType::Int64, false),
            Field::new("since", DataType::Int64, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Int64Array::from(vec![2, 3])),
            Arc::new(Int64Array::from(vec![2020, 2021])),
        ],
    )
    .unwrap();
    HashMap::from([("Person".to_string(), people), ("KNOWS".to_string(), knows)])
}

async fn run(query: &str) -> RecordBatch {
    CypherQuery::new(query)
        .unwrap()
        .with_config(config())
        .execute(datasets(), Some(ExecutionStrategy::DataFusion))
        .await
        .unwrap()
}

/// Each column's metadata, as `key=value` pairs sorted for comparison.
async fn tags(query: &str) -> Vec<(String, Vec<String>)> {
    run(query)
        .await
        .schema()
        .fields()
        .iter()
        .map(|field| {
            let mut tags: Vec<_> = field
                .metadata()
                .iter()
                .map(|(k, v)| format!("{}={v}", k.trim_start_matches("lance_csr.")))
                .collect();
            tags.sort();
            (field.name().clone(), tags)
        })
        .collect()
}

fn column(name: &str, tags: &[&str]) -> (String, Vec<String>) {
    let mut tags: Vec<_> = tags.iter().map(|t| t.to_string()).collect();
    tags.sort();
    (name.to_string(), tags)
}

#[tokio::test]
async fn tags_returned_nodes_and_relationships() {
    assert_eq!(
        tags("MATCH (p:Person)-[r:KNOWS]->(f) RETURN p, r, f.name AS name").await,
        vec![
            column(
                "p.id",
                &[
                    "entity=node",
                    "variable=p",
                    "label=Person",
                    "property=id",
                    "key=true"
                ]
            ),
            column(
                "p.name",
                &["entity=node", "variable=p", "label=Person", "property=name"]
            ),
            column(
                "r__src_id",
                &[
                    "entity=relationship",
                    "variable=r",
                    "label=KNOWS",
                    "property=src_id",
                    "source=true"
                ],
            ),
            column(
                "r__dst_id",
                &[
                    "entity=relationship",
                    "variable=r",
                    "label=KNOWS",
                    "property=dst_id",
                    "target=true"
                ],
            ),
            column(
                "r__since",
                &[
                    "entity=relationship",
                    "variable=r",
                    "label=KNOWS",
                    "property=since"
                ]
            ),
            column("name", &[]),
        ]
    );
}

#[tokio::test]
async fn follows_aliases_through_with() {
    let columns =
        tags("MATCH (p:Person)-[r:KNOWS]->() WITH p AS friend, r AS k RETURN friend AS person, k")
            .await;
    assert_eq!(
        columns[0],
        column(
            "person.id",
            &[
                "entity=node",
                "variable=person",
                "label=Person",
                "property=id",
                "key=true"
            ]
        )
    );
    assert_eq!(
        columns[2],
        column(
            "k__src_id",
            &[
                "entity=relationship",
                "variable=k",
                "label=KNOWS",
                "property=src_id",
                "source=true"
            ],
        )
    );
}

#[tokio::test]
async fn leaves_properties_and_mixed_unions_untagged() {
    for query in [
        "MATCH (p:Person) RETURN p.id, p.name",
        "MATCH (p:Person) RETURN p UNION MATCH (p:Person) RETURN p.id, p.name",
    ] {
        assert!(
            tags(query).await.iter().all(|(_, tags)| tags.is_empty()),
            "{query}"
        );
    }
    assert_eq!(
        tags("MATCH (p:Person) RETURN p UNION MATCH (p:Person) RETURN p").await[0],
        column(
            "p.id",
            &[
                "entity=node",
                "variable=p",
                "label=Person",
                "property=id",
                "key=true"
            ]
        )
    );
}
