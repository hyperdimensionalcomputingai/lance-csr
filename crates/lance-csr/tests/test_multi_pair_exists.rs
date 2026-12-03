// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Pattern predicates over a relationship type with several endpoint pairs.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch};
use lance_csr::{CypherEngine, EngineSource, GraphConfig};

fn table(columns: &[(&str, &[i64])]) -> EngineSource {
    let columns = columns
        .iter()
        .map(|(name, ids)| (*name, Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef));
    EngineSource::Arrow(RecordBatch::try_from_iter(columns).unwrap())
}

async fn engine(use_csr: bool) -> CypherEngine {
    let mut builder = GraphConfig::builder();
    for label in ["Person", "Company", "City"] {
        builder = builder.node_table(label, "id");
    }
    for (from, dataset) in [
        ("Person", "person_in"),
        ("Company", "company_in"),
        ("City", "city_in"),
    ] {
        builder =
            builder.rel_table_with_table("IN", from, "City", "src", "dst", Some(dataset.into()));
    }
    // The ids overlap, so reading the wrong pair's edges changes the rows.
    let sources = HashMap::from([
        ("Person".to_string(), table(&[("id", &[1, 2, 3])])),
        ("Company".to_string(), table(&[("id", &[1, 2])])),
        ("City".to_string(), table(&[("id", &[1, 2, 3, 4])])),
        (
            "person_in".to_string(),
            table(&[("src", &[1, 2]), ("dst", &[1, 2])]),
        ),
        (
            "company_in".to_string(),
            table(&[("src", &[2]), ("dst", &[1])]),
        ),
        (
            "city_in".to_string(),
            table(&[("src", &[1]), ("dst", &[3])]),
        ),
    ]);
    CypherEngine::new(builder.build().unwrap(), sources, use_csr)
        .await
        .unwrap()
}

#[tokio::test]
async fn known_ends_walk_the_one_usable_pair() {
    let engines = [engine(false).await, engine(true).await];
    // (pattern and predicate, ids, walked on the CSR)
    let cases: [(&str, &[i64], bool); 8] = [
        ("(n:Person) WHERE NOT (n)-[:IN]->(:City)", &[3], true),
        ("(n:Company) WHERE NOT (n)-[:in]->(:city)", &[1], true),
        ("(n:Person) WHERE NOT (n)-[:IN]->()", &[3], true),
        ("(n:City) WHERE NOT (n)<-[:IN]-(:Company)", &[2, 3, 4], true),
        (
            "(n:Person), (c:City) WHERE c.id = 1 AND NOT (n)-[:IN]->(c)",
            &[2, 3],
            true,
        ),
        (
            "(n:Person) WHERE NOT (n)-[:IN]->()-[:IN]->(:City)",
            &[2, 3],
            true,
        ),
        // Several pairs are usable, and an undirected hop between two labels is not walked.
        ("(n:City) WHERE NOT (n)<-[:IN]-()", &[4], false),
        ("(n:Person) WHERE NOT (n)-[:IN]-(:City)", &[3], false),
    ];
    for (pattern, expected, walked) in cases {
        let query = format!("MATCH {pattern} RETURN n.id AS id ORDER BY id");
        for (engine, use_csr) in engines.iter().zip([false, true]) {
            let batch = engine.execute(&query, HashMap::new()).await.unwrap();
            let ids = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            assert_eq!(ids.values(), expected, "use_csr={use_csr} {query}");
            let plan = engine.explain(&query, HashMap::new()).await.unwrap();
            assert_eq!(
                plan.contains("PathExistsExec"),
                walked && use_csr,
                "use_csr={use_csr} {query}\n{plan}"
            );
        }
    }
}
