// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{cast::AsArray, Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use lance_csr::{CypherEngine, EngineSource, GraphConfig};

async fn engines() -> (CypherEngine, CypherEngine) {
    let config = GraphConfig::builder()
        .node_table("Item", "id")
        .rel_table("LINK", "Item", "Item", "src", "dst")
        .build()
        .unwrap();

    // Small fixture with repeated intermediate targets, nullable wide columns,
    // and varying ranks/weights.
    let items = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("rank", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
            Field::new("note", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3, 4, 5, 6])),
            Arc::new(Int64Array::from(vec![10, 20, 30, 1, 2, 1])),
            Arc::new(StringArray::from(vec![
                Some("alpha"),
                Some("beta"),
                None,
                Some("delta"),
                Some("beta"),
                Some("zeta"),
            ])),
            Arc::new(StringArray::from(vec![
                Some("n1"),
                Some("n2"),
                Some("n3"),
                None,
                Some("n5"),
                Some("n6"),
            ])),
        ],
    )
    .unwrap();

    // Multiple paths visit node 2 and node 3 repeatedly, plus a 3-cycle 1->2->3->1
    // and edge weights to exercise pushed edge filters.
    let links = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("src", DataType::Int64, false),
            Field::new("dst", DataType::Int64, false),
            Field::new("weight", DataType::Int64, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1, 1, 2, 2, 3, 3, 3, 4, 5, 6])),
            Arc::new(Int64Array::from(vec![2, 5, 3, 4, 1, 4, 6, 6, 3, 1])),
            Arc::new(Int64Array::from(vec![5, 5, 7, 12, 15, 20, 3, 11, 8, 9])),
        ],
    )
    .unwrap();

    let make = |use_csr: bool| {
        let config = config.clone();
        let sources = HashMap::from([
            ("Item".to_string(), EngineSource::Arrow(items.clone())),
            ("LINK".to_string(), EngineSource::Arrow(links.clone())),
        ]);
        async move { CypherEngine::new(config, sources, use_csr).await.unwrap() }
    };
    (make(false).await, make(true).await)
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Cell {
    Int(Option<i64>),
    Str(Option<String>),
}

fn rows(batch: &RecordBatch) -> Vec<Vec<Cell>> {
    let mut out = Vec::with_capacity(batch.num_rows());
    for row in 0..batch.num_rows() {
        let mut cells = Vec::with_capacity(batch.num_columns());
        for col in batch.columns() {
            let cell = match col.data_type() {
                DataType::Int64 => {
                    let arr = col.as_primitive::<arrow_array::types::Int64Type>();
                    Cell::Int(if arr.is_null(row) {
                        None
                    } else {
                        Some(arr.value(row))
                    })
                }
                DataType::Utf8 => {
                    let arr = col.as_string::<i32>();
                    Cell::Str(if arr.is_null(row) {
                        None
                    } else {
                        Some(arr.value(row).to_string())
                    })
                }
                other => panic!("unexpected column type in test: {other}"),
            };
            cells.push(cell);
        }
        out.push(cells);
    }
    out
}

async fn assert_matches_join(
    join: &CypherEngine,
    csr: &CypherEngine,
    query: &str,
    ordered: bool,
) -> String {
    let expected = join.execute(query, HashMap::new()).await.unwrap();
    let actual = csr.execute(query, HashMap::new()).await.unwrap();

    // Exact column names, order, and types (root PK NodeLookupExec on the CSR path
    // yields a nullable ID column before its IS NOT NULL filter).
    let exp_schema = expected.schema();
    let exp_fields: Vec<_> = exp_schema
        .fields()
        .iter()
        .map(|f| (f.name().as_str(), f.data_type().clone()))
        .collect();
    let act_schema = actual.schema();
    let act_fields: Vec<_> = act_schema
        .fields()
        .iter()
        .map(|f| (f.name().as_str(), f.data_type().clone()))
        .collect();
    assert_eq!(act_fields, exp_fields, "schema mismatch for: {query}");

    let mut exp_rows = rows(&expected);
    let mut act_rows = rows(&actual);
    if !ordered {
        exp_rows.sort();
        act_rows.sort();
    }
    assert_eq!(act_rows, exp_rows, "rows mismatch for: {query}");

    csr.explain(query, HashMap::new()).await.unwrap()
}

#[tokio::test]
async fn late_lookup_above_target_filter_preserves_values_nulls_and_multiplicity() {
    let (join, csr) = engines().await;

    // Repeated intermediate IDs (b=2, c=3), multiple wide cols from same node (b.name, b.note),
    // wide cols from different ancestor hops (b.note, c.note), and nullable values (c.name = NULL, d.note = NULL).
    let query = "MATCH (a:Item)-[:LINK]->(b:Item)-[:LINK]->(c:Item)-[:LINK]->(d:Item) \
                 WHERE a.id = 1 AND d.rank = 1 \
                 RETURN a.id, b.name, b.note, c.name, c.note, d.id, d.note";
    let plan = assert_matches_join(&join, &csr, query, false).await;
    assert!(
        plan.contains("NodeLookupExec"),
        "expected NodeLookupExec above reducing hop:\n{plan}"
    );
}

#[tokio::test]
async fn late_lookup_above_edge_filter_and_closing_edge() {
    let (join, csr) = engines().await;

    // Edge filter on the final hop (r3.weight >= 10).
    let edge_filter = "MATCH (a:Item)-[:LINK]->(b:Item)-[:LINK]->(c:Item)-[r3:LINK]->(d:Item) \
         WHERE r3.weight >= 10 \
         RETURN a.id, b.name, b.note, c.note, d.id";
    let plan = assert_matches_join(&join, &csr, edge_filter, false).await;
    assert!(
        plan.contains("NodeLookupExec"),
        "expected NodeLookupExec above edge-filtered hop:\n{plan}"
    );

    // Closing edge (c)-[:LINK]->(a) with ancestor wide properties.
    let closing = "MATCH (a:Item)-[:LINK]->(b:Item)-[:LINK]->(c:Item)-[:LINK]->(a) \
                   RETURN a.id, b.name, b.note, c.name, c.note";
    let plan = assert_matches_join(&join, &csr, closing, false).await;
    assert!(
        plan.contains("NodeLookupExec"),
        "expected NodeLookupExec above closing hop:\n{plan}"
    );
}

#[tokio::test]
async fn late_lookup_empty_results_and_filtered_wide_property() {
    let (join, csr) = engines().await;

    // Empty result set with late-looked-up wide columns.
    let empty = "MATCH (a:Item)-[:LINK]->(b:Item)-[:LINK]->(c:Item)-[:LINK]->(d:Item) \
                 WHERE a.id = 1 AND d.rank = 999 \
                 RETURN b.name, b.note, c.note, d.id";
    let plan = assert_matches_join(&join, &csr, empty, false).await;
    assert!(plan.contains("NodeLookupExec"), "{plan}");

    // Filter reads b.name while b.note and c.note remain eligible for late lookup.
    let partial = "MATCH (a:Item)-[:LINK]->(b:Item)-[:LINK]->(c:Item)-[:LINK]->(d:Item) \
                   WHERE b.name = 'beta' AND d.rank = 1 \
                   RETURN a.id, b.name, b.note, c.note, d.id";
    let plan = assert_matches_join(&join, &csr, partial, false).await;
    assert!(
        plan.contains("NodeLookupExec"),
        "expected NodeLookupExec for eligible wide columns:\n{plan}"
    );
}

#[tokio::test]
async fn late_lookup_top_k_sort_and_variable_rebinding() {
    let (join, csr) = engines().await;

    // Top-k sort with explicit ORDER BY and nullable/wide columns.
    let top_k = "MATCH (a:Item)-[:LINK]->(b:Item)-[:LINK]->(c:Item) \
                 RETURN a.id, b.name, b.note, c.id, c.note \
                 ORDER BY c.id, a.id, b.note \
                 LIMIT 4";
    let plan = assert_matches_join(&join, &csr, top_k, true).await;
    assert!(
        plan.contains("NodeLookupExec: key=b__id, take=b[b__name]"),
        "{plan}"
    );
    assert!(
        plan.contains("NodeLookupExec: key=c__id, take=c[c__note]"),
        "{plan}"
    );

    // Top-k sort via WITH before a second clause.
    let with_top_k = "MATCH (a:Item)-[:LINK]->(b:Item) \
                      WITH a.id AS aid, b.id AS bid, b.name AS bname, b.note AS bnote \
                      ORDER BY bid, aid \
                      LIMIT 3 \
                      RETURN aid, bid, bname, bnote \
                      ORDER BY bid, aid";
    let plan = assert_matches_join(&join, &csr, with_top_k, true).await;
    assert!(
        plan.contains("NodeLookupExec: key=b__id, take=b[b__name, b__note]"),
        "{plan}"
    );

    // Variable rebinding across WITH where `b` is bound again in the second MATCH.
    let rebound = "MATCH (a:Item)-[:LINK]->(b:Item) \
                   WITH a, b.note AS first_note, b.id AS mid_id \
                   MATCH (x:Item)-[:LINK]->(b:Item) \
                   WHERE x.id = mid_id AND b.rank = 1 \
                   RETURN a.id, first_note, x.id, b.id, b.note";
    assert_matches_join(&join, &csr, rebound, false).await;
}
