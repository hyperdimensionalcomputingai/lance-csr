// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, ArrayRef, AsArray, Int64Array, RecordBatch, UInt32Array};
use arrow::compute::take;
use arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::Column;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::logical_expr::Expr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use lance::dataset::Dataset;

use super::*;
use crate::csr_index::{CsrIndex, PackedU64};

pub(crate) fn edge_stream(
    src: Vec<Option<i64>>,
    dst: Vec<Option<i64>>,
) -> SendableRecordBatchStream {
    let schema = Arc::new(Schema::new(vec![
        Field::new("src", DataType::Int64, true),
        Field::new("dst", DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(src)),
            Arc::new(Int64Array::from(dst)),
        ],
    )
    .unwrap();
    Box::pin(RecordBatchStreamAdapter::new(
        schema,
        futures::stream::iter(vec![Ok(batch)]),
    ))
}

#[tokio::test]
async fn build_keeps_duplicates_skips_nulls_and_handles_large_ids() {
    let big = 1_i64 << 40;
    let stream = edge_stream(
        vec![Some(big), Some(big), Some(7), None, Some(7)],
        vec![Some(1), Some(1), Some(-3), Some(5), None],
    );
    let adj = Adjacency::build(stream, "SRC", "dst").await.unwrap();
    assert_eq!(adj.num_edges(), 3);
    assert_eq!(neighbors(&adj, big), vec![1, 1]);
    assert_eq!(neighbors(&adj, 7), vec![-3]);
    assert!(neighbors(&adj, 42).is_empty());
}

/// The same base in each source layout it allows: per-source ranges, vertex
/// positions with offsets, and 64-key bitmaps for ascending keys with one edge each.
fn layouts(keys: &[i64], offsets: &[u64], neighbours: &[u64]) -> Vec<Adjacency> {
    let rows = PackedU64::pack(&(0..neighbours.len() as u64).collect::<Vec<_>>());
    let csr = || {
        CsrIndex::from_packed(
            offsets.to_vec().into(),
            neighbours.to_vec().into(),
            rows.clone(),
        )
        .unwrap()
    };
    let ranges = CsrBase::with_layout(keys, csr(), false).unwrap();
    assert!(matches!(
        ranges.sources,
        Sources::Ranges(_) | Sources::Direct { .. }
    ));
    // The layout for over four billion edges, without allocating them.
    let wide = CsrBase {
        sources: Sources::Wide {
            positions: keys
                .iter()
                .enumerate()
                .map(|(i, &k)| (k, i as u64))
                .collect(),
            offsets: offsets.to_vec().into(),
        },
        neighbors: Targets::Wide(neighbours.to_vec().into()),
        edge_rows: rows.clone(),
        max_degree: 0,
    };
    let bitmaps = CsrBase::with_layout(keys, csr(), true).unwrap();
    let allowed =
        keys.windows(2).all(|w| w[0] < w[1]) && offsets.windows(2).all(|w| w[1] - w[0] == 1);
    assert_eq!(
        matches!(bitmaps.sources, Sources::Bitmap(_)),
        allowed,
        "bitmaps need ascending keys with one edge each"
    );
    [ranges, wide, bitmaps]
        .into_iter()
        .map(Adjacency::over)
        .collect()
}

#[test]
fn source_layouts_agree_and_round_trip() {
    let one_each: Vec<i64> = vec![-129, -65, -64, -1, 0, 5, 63, 64, 127, 128, 1 << 45];
    for (keys, offsets, neighbours) in [
        (vec![], vec![0], vec![]),
        // Unsorted, as a base numbered in table order.
        (
            vec![i64::MIN, 7, i64::MAX, -9],
            vec![0, 0, 2, 2, 3],
            vec![u64::MAX, u64::MAX, 7],
        ),
        // Ascending, but with empty sources and duplicate edges: no bitmaps.
        (
            vec![i64::MIN, -9, 7, 63, 64, 65, i64::MAX],
            vec![0, 0, 2, 2, 3, 3, 4, 6],
            vec![u64::MAX, u64::MAX, 7, 1, 2, 3],
        ),
        (
            one_each.clone(),
            (0..=one_each.len() as u64).collect(),
            (100..100 + one_each.len() as u64).collect(),
        ),
    ] {
        let all = layouts(&keys, &offsets, &neighbours);
        assert_eq!(
            matches!(all[2].base.sources, Sources::Bitmap(_)),
            keys.is_empty() || keys == one_each
        );
        let probes: Vec<i64> = keys
            .iter()
            .flat_map(|&k| [k, k.wrapping_add(1), k.wrapping_sub(1), k ^ 64])
            .chain([42, 0, -1])
            .collect();
        // Remove every third edge and append to an existing and a new source.
        let removed = rows((0..neighbours.len() as u64).step_by(3));
        let added: Vec<(i64, i64, u64)> = keys
            .first()
            .map(|&k| (k, 11, 1000))
            .into_iter()
            .chain([(4242, 12, 1001)])
            .collect();
        let expected = &all[0];
        let expected_changed = expected.with_changes(&added, &removed);
        for original in &all {
            assert_eq!(original.num_sources(), keys.len());
            let (stored_keys, stored) = original.base_parts();
            let restored = Adjacency::from_base(&stored_keys, stored).unwrap();
            let changed = original.with_changes(&added, &removed);
            assert_eq!(changed.num_edges(), expected_changed.num_edges());
            for &key in probes.iter().chain([&4242]) {
                assert_eq!(neighbors(original, key), neighbors(expected, key));
                assert_eq!(neighbors(&restored, key), neighbors(expected, key));
                assert_eq!(neighbors(&changed, key), neighbors(&expected_changed, key));
                assert_eq!(
                    original
                        .base
                        .edge_rows
                        .iter(original.base_range(key))
                        .collect::<Vec<_>>(),
                    restored
                        .base
                        .edge_rows
                        .iter(restored.base_range(key))
                        .collect::<Vec<_>>()
                );
            }
        }
        // Bitmap bases save their keys in ascending order, so a load can choose bitmaps again.
        if matches!(all[2].base.sources, Sources::Bitmap(_)) {
            assert_eq!(all[2].base_parts().0, keys);
        }
    }
}

#[test]
fn bitmaps_are_chosen_only_for_many_clustered_keys() {
    let n = BITMAP_MIN_SOURCES as i64;
    let dense: Vec<i64> = (0..n).collect();
    assert!(wants_bitmap(&dense));
    assert!(!wants_bitmap(&dense[1..]), "too few sources");
    // One key per run of 64, as random or timestamp keys give.
    assert!(!wants_bitmap(&(0..n).map(|i| i * 64).collect::<Vec<_>>()));
    // Runs of eight keys with gaps between, as clustered ids give.
    let clustered: Vec<i64> = (0..n).map(|i| (i / 8) * 1024 + i % 8).collect();
    assert!(wants_bitmap(&clustered));
    let offsets: Vec<u64> = (0..=n as u64).collect();
    let csr = CsrIndex::from_packed(
        offsets.into(),
        vec![0; n as usize].into(),
        PackedU64::pack(&vec![0; n as usize]),
    )
    .unwrap();
    let adjacency = Adjacency::from_base(&clustered, csr).unwrap();
    assert!(matches!(adjacency.base.sources, Sources::Bitmap(_)));
    // The same keys with two edges each keep a range per source.
    let offsets: Vec<u64> = (0..=n as u64).map(|i| i * 2).collect();
    let csr = CsrIndex::from_packed(
        offsets.into(),
        vec![0; 2 * n as usize].into(),
        PackedU64::pack(&vec![0; 2 * n as usize]),
    )
    .unwrap();
    let adjacency = Adjacency::from_base(&clustered, csr).unwrap();
    assert!(matches!(adjacency.base.sources, Sources::Ranges(_)));
}

#[tokio::test]
async fn compact_targets_and_direct_sources_preserve_boundaries_and_deltas() {
    let end = i64::from(u32::MAX) - 2;
    let stream = edge_stream(
        vec![Some(-2), Some(-4), Some(-2)],
        vec![Some(end), Some(-2), Some(end)],
    );
    let base = Adjacency::build(stream, "src", "dst").await.unwrap();
    assert!(matches!(base.base.sources, Sources::Direct { .. }));
    assert!(matches!(base.base.neighbors, Targets::Narrow { .. }));
    let (keys, packed) = base.base_parts();
    assert_eq!(keys, [-4, -2]);
    let restored = Adjacency::from_base(&keys, packed).unwrap();
    assert_eq!(restored.num_sources(), 2);
    for k in [-5, -3, -1, i64::MIN, i64::MAX] {
        assert!(neighbors(&restored, k).is_empty());
    }
    let updated = restored.with_changes(&[(-3, i64::MAX, 4), (-2, i64::MIN, 5)], &rows([0]));
    assert_eq!(neighbors(&updated, -4), [-2]);
    assert_eq!(neighbors(&updated, -3), [i64::MAX]);
    assert_eq!(neighbors(&updated, -2), [i64::MIN, end]);
    assert_eq!(neighbors(&restored, -2), [end, end]);
    let wide_stream = edge_stream(vec![Some(0), Some(1)], vec![Some(end + 1), Some(-2)]);
    let wide = Adjacency::build(wide_stream, "src", "dst").await.unwrap();
    assert!(matches!(wide.base.neighbors, Targets::Wide(_)));
}

#[test]
fn packed_ranges_preserve_the_full_u32_boundary() {
    let end = u64::from(u32::MAX);
    let base = CsrBase {
        sources: Sources::Ranges(
            [(1, ((end - 1) << 32) | end), (2, end), (3, 0)]
                .into_iter()
                .collect(),
        ),
        neighbors: Targets::Wide(Vec::new().into()),
        edge_rows: PackedU64::pack(&[]),
        max_degree: 0,
    };
    assert_eq!(base.range(1), (end - 1) as usize..end as usize);
    assert_eq!(base.range(2), 0..end as usize);
    assert_eq!(base.range(3), 0..0);
}

#[tokio::test]
async fn build_numbers_sources_in_table_order() {
    let stream = edge_stream(
        vec![Some(70), Some(-3), Some(70), Some(i64::MIN), Some(5)],
        vec![Some(1), Some(2), Some(3), Some(4), Some(5)],
    );
    let adj = Adjacency::build(stream, "src", "dst").await.unwrap();
    let (keys, csr) = adj.base_parts();
    assert_eq!(keys, vec![70, -3, i64::MIN, 5]);
    assert_eq!(csr.neighbors(0), &[1, 3]);
    assert_eq!(csr.edge_rows(0).collect::<Vec<_>>(), vec![0, 2]);
}

#[tokio::test]
async fn build_numbers_sources_in_key_order_for_bitmaps() {
    // One edge per source, enough clustered keys for bitmaps, listed in descending order.
    let n = BITMAP_MIN_SOURCES as i64;
    let src: Vec<_> = (0..n).rev().map(Some).collect();
    let dst: Vec<_> = (0..n).rev().map(|key| Some(key + 7)).collect();
    let adj = Adjacency::build(edge_stream(src, dst), "src", "dst")
        .await
        .unwrap();
    assert!(matches!(adj.base.sources, Sources::Bitmap(_)));
    for key in [0, 1, 63, 64, n / 2, n - 1] {
        let mut found = Vec::new();
        adj.for_each_neighbor(key, |to| found.push(to as i64));
        assert_eq!(found, vec![key + 7]);
    }
    let mut missing = 0;
    adj.for_each_neighbor(n, |_| missing += 1);
    assert_eq!(missing, 0);
}

#[tokio::test]
async fn undirected_neighbors_visit_both_directions_and_self_loops_once() {
    let edges = || {
        edge_stream(
            vec![Some(1), Some(1), Some(3)],
            vec![Some(2), Some(3), Some(3)],
        )
    };
    let out = Adjacency::build(edges(), "src", "dst").await.unwrap();
    let inc = Adjacency::build(edges(), "dst", "src").await.unwrap();
    let both = Neighbors::undirected(Arc::new(out), Arc::new(inc));
    let collect = |key| {
        let mut v = Vec::new();
        both.for_each_neighbor(key, |n| v.push(n as i64));
        v
    };
    assert_eq!(collect(1), vec![2, 3]);
    assert_eq!(collect(2), vec![1]);
    assert_eq!(collect(3), vec![3, 1]);
}

/// Rows of an in-memory edge table, by index.
fn rows(indices: impl IntoIterator<Item = u64>) -> RemovedRows {
    let mut removed = RemovedRows::default();
    removed.rows(0, indices.into_iter().map(|i| i as u32));
    removed
}

fn neighbors(adj: &Adjacency, key: i64) -> Vec<i64> {
    let mut out = Vec::new();
    adj.for_each_neighbor(key, |n| out.push(n as i64));
    out.sort_unstable();
    out
}

#[tokio::test]
async fn changes_layer_over_shared_base_with_multiset_tombstones() {
    let base = Adjacency::build(
        edge_stream(
            vec![Some(1), Some(1), Some(1)],
            vec![Some(2), Some(2), Some(3)],
        ),
        "src",
        "dst",
    )
    .await
    .unwrap();
    // Remove one of the two 1->2 edges, add 1->4 and a new source 9->1.
    let next = base.with_changes(&[(1, 4, 3), (9, 1, 4)], &rows([0]));
    assert_eq!(neighbors(&next, 1), vec![2, 3, 4]);
    assert_eq!(neighbors(&next, 9), vec![1]);
    assert_eq!(
        (next.num_edges(), next.delta_edges(), next.tombstones()),
        (4, 2, 1)
    );
    assert_eq!(next.unindexed_edges(), 2);
    // Removing an appended edge cancels it; the original is untouched.
    let later = next.with_changes(&[], &rows([4]));
    assert!(neighbors(&later, 9).is_empty());
    assert_eq!((later.tombstones(), later.unindexed_edges()), (2, 1));
    assert_eq!(neighbors(&base, 1), vec![2, 2, 3]);
    assert!(Arc::ptr_eq(&base.base, &later.base));
}

#[tokio::test]
async fn resumed_neighbors_cross_the_base_and_delta_boundary() {
    let base = Adjacency::build(
        edge_stream(vec![Some(1), Some(1)], vec![Some(10), Some(11)]),
        "src",
        "dst",
    )
    .await
    .unwrap();
    let next = base
        .with_changes(&[(1, 12, 2), (1, 12, 3), (1, 13, 4)], &rows([]))
        .with_changes(&[], &rows([1, 2]));
    // Row 1 is a base edge, row 2 an appended one.
    assert_eq!((next.tombstones(), next.unindexed_edges()), (2, 2));
    for (mut offset, expected) in [
        (0, vec![10, 12, 13]),
        (1, vec![12, 13]),
        (2, vec![12, 13]),
        (3, vec![12, 13]),
        (4, vec![13]),
        (5, vec![]),
        (6, vec![]),
    ] {
        assert_eq!(
            next.neighbors_from(1, &mut offset).collect::<Vec<_>>(),
            expected
        );
    }
    assert_eq!(neighbors(&base, 1), vec![10, 11]);
}

#[tokio::test]
async fn debug_output_does_not_grow_with_edges() {
    let n = 10_000;
    let adj = Adjacency::build(
        edge_stream((0..n).map(Some).collect(), (0..n).map(Some).collect()),
        "src",
        "dst",
    )
    .await
    .unwrap();
    assert!(format!("{:?}", adj).len() < 100);
}

#[test]
fn node_rows_reject_duplicate_ids_and_skip_nulls() {
    let schema = Arc::new(Schema::new(vec![Field::new("ID", DataType::Int32, true)]));
    let batch = |ids: Vec<Option<i32>>| {
        RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow::array::Int32Array::from(ids))],
        )
        .unwrap()
    };
    let rows = NodeRows::from_batch(batch(vec![Some(5), None, Some(7)]), "id")
        .unwrap()
        .unwrap();
    assert_eq!(
        (rows.num_rows(), rows.position(7), rows.position(9)),
        (2, Some(2), None)
    );
    assert!(NodeRows::from_batch(batch(vec![Some(5), Some(5)]), "id")
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn many_small_changes_match_a_reference_multiset() {
    let mut adj = Adjacency::build(edge_stream(vec![Some(0)], vec![Some(0)]), "src", "dst")
        .await
        .unwrap();
    // (neighbour, row) pairs; row 0 is the base edge.
    let mut live = vec![(0_i64, 0_u64)];
    for step in 1..=200_i64 {
        let removed = match step % 3 {
            0 => rows(live.pop().map(|(_, row)| row)),
            _ => rows([]),
        };
        let row = 2 * step as u64;
        adj = adj.with_changes(&[(0, step, row - 1), (0, step, row)], &removed);
        live.extend([(step, row - 1), (step, row)]);
    }
    let mut expected: Vec<i64> = live.into_iter().map(|(n, _)| n).collect();
    expected.sort_unstable();
    assert_eq!(neighbors(&adj, 0), expected);
    assert_eq!(adj.num_edges() as usize, expected.len());
}

#[tokio::test]
async fn expansion_repeats_rows_per_neighbor_and_resumes_between_chunks() {
    let adj = Adjacency::build(
        edge_stream(vec![Some(1), Some(1)], vec![Some(2), Some(3)]),
        "src",
        "dst",
    )
    .await
    .unwrap();
    let input_schema = Arc::new(Schema::new(vec![Field::new(
        "a__id",
        DataType::Int32,
        true,
    )]));
    let input = RecordBatch::try_new(
        input_schema,
        vec![Arc::new(arrow::array::Int32Array::from(vec![
            Some(1),
            None,
            Some(9),
        ]))],
    )
    .unwrap();
    let out_schema = Arc::new(Schema::new(vec![
        Field::new("a__id", DataType::Int32, true),
        Field::new("r__src", DataType::Int32, true),
        Field::new("r__dst", DataType::Int32, true),
        Field::new("edge_row", DataType::UInt64, false),
    ]));
    let adj = Neighbors::directed(Arc::new(adj));
    let mut expansion = BatchExpansion::try_new(input.clone(), 0, None).unwrap();
    expansion.edge_rows = true;
    let chunk = expansion.next_chunk(&adj, None, 8192).await;
    let out = materialize(
        &input,
        chunk,
        (Some(0), true, true),
        None,
        None,
        None,
        (&EdgeScanState::default(), u64::MAX),
        None,
        None,
        &out_schema,
        None,
    )
    .await
    .unwrap();
    assert_eq!(out.num_rows(), 2);
    let dst = out.column(2).as_primitive::<arrow::datatypes::Int32Type>();
    assert_eq!(dst.values().to_vec(), vec![2, 3]);
    let ids = out.column(3).as_primitive::<arrow::datatypes::UInt64Type>();
    assert_eq!(ids.values().as_ref(), &[0, 1]);
    assert!(expansion.next_chunk(&adj, None, 8192).await.rows.is_empty());
    // Output is split at `batch_size` rows.
    let mut expansion = BatchExpansion::try_new(input, 0, None).unwrap();
    assert_eq!(
        expansion.next_chunk(&adj, None, 1).await.neighbor_values,
        vec![2]
    );
    assert_eq!(expansion.row, 0);
    assert_eq!(expansion.position.forward, 1);
    assert_eq!(
        expansion.next_chunk(&adj, None, 1).await.neighbor_values,
        vec![3]
    );
    assert!(expansion.next_chunk(&adj, None, 1).await.rows.is_empty());
}

#[tokio::test]
async fn cancellation_without_edges_in_variable_paths_yields_between_source_rows() {
    let config = crate::config::GraphConfig::builder()
        .node_table("Person", "id")
        .rel_table("KNOWS", "Person", "Person", "src", "dst")
        .build()
        .unwrap();
    let nodes =
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef)])
            .unwrap();
    let mut catalog = AdjacencyCatalog::default();
    catalog.insert_nodes(
        "Person",
        Arc::new(NodeRows::from_batch(nodes, "id").unwrap().unwrap()),
    );
    catalog.insert(
        "KNOWS",
        true,
        Arc::new(
            Adjacency::build(edge_stream(vec![], vec![]), "src", "dst")
                .await
                .unwrap(),
        ),
    );
    let walk = TrailWalk::single_segment(
        &config,
        &catalog,
        &["KNOWS".into()],
        &crate::ast::RelationshipDirection::Outgoing,
        "Person",
        "Person",
        1,
        1,
    )
    .unwrap();
    let input = RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int64Array::from(vec![1; 100_000])) as ArrayRef,
    )])
    .unwrap();
    let mut expansion = BatchExpansion::try_new(input, 0, None).unwrap();
    let mut next = Box::pin(expansion.next_path_chunk(&walk, None, 1));
    assert!(futures::poll!(next.as_mut()).is_pending());
    drop(next);
    assert!(expansion.row > 0 && expansion.row <= 1024);
    assert!(expansion
        .next_path_chunk(&walk, None, 1)
        .await
        .rows
        .is_empty());
}

#[tokio::test]
async fn cancellation_without_edges_yields_while_skipping_source_rows() {
    let adjacency = Neighbors::directed(Arc::new(
        Adjacency::build(edge_stream(vec![Some(1)], vec![Some(2)]), "src", "dst")
            .await
            .unwrap(),
    ));
    for missing in [Some(99), None] {
        let input = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from(vec![missing; 100_000])) as ArrayRef,
        )])
        .unwrap();
        let mut expansion = BatchExpansion::try_new(input, 0, None).unwrap();
        let mut next = Box::pin(expansion.next_chunk(&adjacency, None, 1));
        assert!(futures::poll!(next.as_mut()).is_pending());
        drop(next);
        assert!(expansion.row > 0 && expansion.row <= 1024);
        assert!(expansion
            .next_chunk(&adjacency, None, 1)
            .await
            .rows
            .is_empty());
    }
}

#[tokio::test]
async fn expansion_yields_before_scanning_all_rejected_neighbors() {
    let adj = Neighbors::directed(Arc::new(
        Adjacency::build(
            edge_stream(vec![Some(1); 100_000], (2..100_002).map(Some).collect()),
            "src",
            "dst",
        )
        .await
        .unwrap(),
    ));
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("bound", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(Int64Array::from(vec![-1])),
        ],
    )
    .unwrap();
    let mut expansion = BatchExpansion::try_new(batch, 0, Some(1)).unwrap();
    let mut next = Box::pin(expansion.next_chunk(&adj, None, 1));
    assert!(futures::poll!(next.as_mut()).is_pending());
    drop(next);
    assert!(expansion.position.forward <= 1024);
    assert!(expansion.position.forward > 0);
}

#[tokio::test]
async fn expansion_yields_and_resumes_through_a_long_tombstone_run() {
    let n = 5_000;
    let base = Adjacency::build(
        edge_stream(vec![Some(1); n], (2..n as i64 + 2).map(Some).collect()),
        "src",
        "dst",
    )
    .await
    .unwrap();
    // Every edge but the last.
    let adjacency = Neighbors::directed(Arc::new(base.with_changes(&[], &rows(0..n as u64 - 1))));
    let input =
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![1])) as ArrayRef)])
            .unwrap();
    let mut expansion = BatchExpansion::try_new(input, 0, None).unwrap();
    let mut next = Box::pin(expansion.next_chunk(&adjacency, None, 1));
    assert!(futures::poll!(next.as_mut()).is_pending());
    drop(next);
    assert_eq!(expansion.position.forward, 1024);
    assert_eq!(
        expansion
            .next_chunk(&adjacency, None, 1)
            .await
            .neighbor_values,
        vec![n as i64 + 1]
    );
    assert!(expansion
        .next_chunk(&adjacency, None, 1)
        .await
        .rows
        .is_empty());
}

#[tokio::test]
async fn high_degree_expansion_visits_only_the_first_chunk() {
    let n = 100_000;
    let base = Adjacency::build(
        edge_stream(vec![Some(0); n], (1..=n as i64).map(Some).collect()),
        "src",
        "dst",
    )
    .await
    .unwrap();
    // Odd neighbours: rows 0, 2, 4, ...
    let removed = rows((0..n as u64).step_by(2));
    let adj = Neighbors::directed(Arc::new(base.with_changes(&[], &removed)));
    let input =
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![0])) as ArrayRef)])
            .unwrap();
    let mut expansion = BatchExpansion::try_new(input, 0, None).unwrap();
    let chunk = expansion.next_chunk(&adj, None, 32).await;
    assert_eq!(
        chunk.neighbor_values,
        (2..=64).step_by(2).collect::<Vec<_>>()
    );
    assert_eq!(chunk.rows.len(), 32);
    // The rest of the hub, including its tombstones, has not been visited.
    assert_eq!(expansion.row, 0);
    assert_eq!(expansion.position.forward, 64);
    assert_eq!(
        expansion.next_chunk(&adj, None, 32).await.neighbor_values[0],
        66
    );
    assert_eq!(neighbors(&base, 0).len(), n);
}

#[tokio::test]
async fn chunk_boundaries_preserve_closing_edges_and_missing_target_rows() {
    let adjacency = Adjacency::build(
        edge_stream(vec![Some(1); 4], vec![Some(2), Some(2), Some(3), Some(999)]),
        "src",
        "dst",
    )
    .await
    .unwrap();
    let adjacency = Neighbors::directed(Arc::new(adjacency));
    let input = RecordBatch::try_from_iter([
        (
            "key",
            Arc::new(Int64Array::from(vec![Some(1), Some(1), None, Some(1)])) as ArrayRef,
        ),
        (
            "bound",
            Arc::new(Int64Array::from(vec![Some(2), None, Some(2), Some(3)])) as ArrayRef,
        ),
    ])
    .unwrap();
    let nodes =
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![2])) as ArrayRef)])
            .unwrap();
    let target = TargetLookup::new(
        "b".to_string(),
        Arc::new(NodeRows::from_batch(nodes, "id").unwrap().unwrap()),
        vec![Field::new("b__id", DataType::Int64, false)],
    );
    let mut expansion = BatchExpansion::try_new(input, 0, Some(1)).unwrap();
    for _ in 0..2 {
        let chunk = expansion.next_chunk(&adjacency, Some(&target), 1).await;
        assert_eq!(chunk.rows, vec![0]);
        assert_eq!(chunk.neighbor_values, vec![2]);
        assert_eq!(chunk.target_positions, vec![0]);
    }
    assert!(expansion
        .next_chunk(&adjacency, Some(&target), 1)
        .await
        .rows
        .is_empty());
}

#[tokio::test]
async fn closing_edges_read_the_shorter_end_with_the_same_rows() {
    // Hub 1 points at 2..=300 and a second time at 5; 7 points at 5.
    let mut src: Vec<Option<i64>> = vec![Some(1); 299];
    let mut dst: Vec<Option<i64>> = (2..=300).map(Some).collect();
    src.extend([Some(1), Some(7)]);
    dst.extend([Some(5), Some(5)]);
    let out = Adjacency::build(edge_stream(src.clone(), dst.clone()), "src", "dst");
    let out = Arc::new(out.await.unwrap());
    assert_eq!(out.max_degree_bound(), 300);
    let appended = out.with_changes(&[(7, 9, 301)], &RemovedRows::default());
    assert_eq!(appended.max_degree_bound(), usize::MAX);
    let inc = Arc::new(
        Adjacency::build(edge_stream(src, dst), "dst", "src")
            .await
            .unwrap(),
    );
    // (key, bound target): two hub rows the back list shortens, a non-hub row, a
    // missing target, and a reversed pair with no edge that way.
    let input = RecordBatch::try_from_iter([
        (
            "key",
            Arc::new(Int64Array::from(vec![1, 1, 7, 1, 5])) as ArrayRef,
        ),
        (
            "bound",
            Arc::new(Int64Array::from(vec![5, 3, 5, 9999, 1])) as ArrayRef,
        ),
    ])
    .unwrap();
    let expand = |adjacency: Neighbors| {
        let input = input.clone();
        async move {
            let mut expansion = BatchExpansion::try_new(input, 0, Some(1)).unwrap();
            expansion.edge_rows = true;
            let chunk = expansion.next_chunk(&adjacency, None, 8192).await;
            let mut rows: Vec<_> = (0..chunk.rows.len())
                .map(|i| {
                    let neighbor = chunk.neighbor_values[i];
                    (
                        chunk.rows[i],
                        expansion.keys.value(chunk.rows[i] as usize),
                        neighbor,
                        chunk.edge_rows[i],
                    )
                })
                .collect();
            rows.sort_unstable();
            rows
        }
    };

    let scanned = expand(Neighbors::directed(out.clone())).await;
    let pairs = |rows: &[(u32, i64, i64, u64)]| -> Vec<(u32, i64)> {
        rows.iter().map(|r| (r.0, r.2)).collect()
    };
    assert_eq!(pairs(&scanned), vec![(0, 5), (0, 5), (1, 3), (2, 5)]);
    let shortened = Neighbors::directed(out.clone()).with_back(Some(inc.clone()));
    assert_eq!(expand(shortened).await, scanned);

    // Undirected: either end's two lists hold the same edges.
    let both = expand(Neighbors::undirected(out, inc)).await;
    let expected = vec![(0, 5), (0, 5), (1, 3), (2, 5), (4, 1), (4, 1)];
    assert_eq!(pairs(&both), expected);
    assert_eq!(both[..4], scanned[..]);
}

#[tokio::test]
async fn closing_edges_between_two_hubs_use_an_index_with_the_same_rows() {
    // Hub 1 points at 2..=400 and a second time at 7; 600..=1000 also point at 7, so
    // both ends of 1 -> 7 have long lists and neither is read from the other end.
    let mut src: Vec<Option<i64>> = vec![Some(1); 400];
    let mut dst: Vec<Option<i64>> = (2..=400).map(Some).chain([Some(7)]).collect();
    src.extend((600..=1000).map(Some));
    dst.extend(std::iter::repeat_n(Some(7), 401));
    let out = Adjacency::build(edge_stream(src.clone(), dst.clone()), "src", "dst");
    let out = Arc::new(out.await.unwrap());
    let inc = Arc::new(
        Adjacency::build(edge_stream(src, dst), "dst", "src")
            .await
            .unwrap(),
    );
    // The first row scans hub 1, the second indexes it, the rest look rows up.
    let input = RecordBatch::try_from_iter([
        (
            "key",
            Arc::new(Int64Array::from(vec![1, 1, 1, 1, 1])) as ArrayRef,
        ),
        (
            "bound",
            Arc::new(Int64Array::from(vec![7, 7, 7, 3, 9999])) as ArrayRef,
        ),
    ])
    .unwrap();
    let expand = |adjacency: Neighbors, batch_size: usize| {
        let input = input.clone();
        async move {
            let mut expansion = BatchExpansion::try_new(input, 0, Some(1)).unwrap();
            expansion.edge_rows = true;
            let mut rows = Vec::new();
            loop {
                let chunk = expansion.next_chunk(&adjacency, None, batch_size).await;
                if chunk.rows.is_empty() {
                    break;
                }
                rows.extend(
                    (0..chunk.rows.len())
                        .map(|i| (chunk.rows[i], chunk.neighbor_values[i], chunk.edge_rows[i])),
                );
            }
            (rows, expansion.hubs.get(&(false, 1)).cloned())
        }
    };

    let (scanned, unindexed) = expand(Neighbors::directed(out.clone()), 8192).await;
    assert!(unindexed.is_none());
    let pairs: Vec<_> = scanned.iter().map(|r| (r.0, r.1)).collect();
    assert_eq!(
        pairs,
        [(0, 7), (0, 7), (1, 7), (1, 7), (2, 7), (2, 7), (3, 3)]
    );
    let hubs = || Neighbors::directed(out.clone()).with_back(Some(inc.clone()));
    let (indexed, index) = expand(hubs(), 8192).await;
    assert!(matches!(index, Some(Some(_))));
    assert_eq!(indexed, scanned);
    // One row at a time: a row's indexed edges resume where they paused.
    assert_eq!(expand(hubs(), 1).await.0, scanned);
}

#[tokio::test]
async fn resumed_neighbors_keep_duplicate_deletions_and_self_loops_exact() {
    let edges = || edge_stream(vec![Some(1); 4], vec![Some(1), Some(2), Some(2), Some(3)]);
    let base = Adjacency::build(edges(), "src", "dst").await.unwrap();
    // Rows: 0 = 1->1, 1 and 2 = 1->2, 3 = 1->3.
    let next = base.with_changes(&[(1, 2, 4), (1, 4, 5)], &rows([1, 3]));
    let later = next.with_changes(&[(1, 3, 6)], &rows([2, 4]));
    assert_eq!(neighbors(&later, 1), vec![1, 3, 4]);
    assert_eq!(neighbors(&next, 1), vec![1, 2, 2, 4]);
    assert_eq!(neighbors(&base, 1), vec![1, 2, 2, 3]);

    let reverse = Adjacency::build(edges(), "dst", "src").await.unwrap();
    let both = Neighbors::undirected(Arc::new(base), Arc::new(reverse));
    let mut position = NeighborPosition::default();
    let mut got = Vec::new();
    while let Some(n) = both.neighbors_from(1, &mut position).next() {
        got.push(n);
    }
    assert_eq!(got, vec![1, 2, 2, 3]);
    let mut position = NeighborPosition::default();
    assert_eq!(both.neighbors_from(2, &mut position).next(), Some(1));
    assert_eq!(both.neighbors_from(2, &mut position).next(), Some(1));
    assert_eq!(both.neighbors_from(2, &mut position).next(), None);
}

#[tokio::test]
async fn materialization_reuses_filter_columns_for_memory_and_lance() {
    use arrow::array::{RecordBatchIterator, StringArray};
    use datafusion::logical_expr::{col, lit};
    use std::sync::atomic::Ordering;

    let nodes = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int64Array::from(vec![10, 20, 30, 40])) as ArrayRef,
        ),
        (
            "age",
            Arc::new(Int64Array::from(vec![Some(2), None, Some(5), Some(1)])) as ArrayRef,
        ),
        (
            "name",
            Arc::new(StringArray::from(vec!["ten", "twenty", "thirty", "forty"])) as ArrayRef,
        ),
        (
            "unused",
            Arc::new(StringArray::from(vec!["unused payload"; 4])) as ArrayRef,
        ),
    ])
    .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("nodes.lance");
    let reader = RecordBatchIterator::new(vec![Ok(nodes.clone())], nodes.schema());
    let dataset = Dataset::write(
        reader,
        path.to_str().unwrap(),
        None::<lance::dataset::WriteParams>,
    )
    .await
    .unwrap();
    let sources = [
        NodeRows::from_batch(nodes.clone(), "id").unwrap().unwrap(),
        NodeRows::from_lance(Arc::new(dataset), "id")
            .await
            .unwrap()
            .unwrap(),
    ];
    let input =
        RecordBatch::try_from_iter([("a__id", Arc::new(Int64Array::from(vec![999])) as ArrayRef)])
            .unwrap();
    let state = datafusion::execution::context::SessionContext::new().state();
    for source in sources {
        let source = Arc::new(source);
        for selected in [vec![0, 1, 2], vec![0, 1], vec![2], vec![]] {
            let fields: Vec<_> = selected
                .iter()
                .map(|&i| {
                    let f = nodes.schema().field(i).clone();
                    Field::new(
                        format!("b__{}", f.name()),
                        f.data_type().clone(),
                        f.is_nullable(),
                    )
                })
                .collect();
            let target = TargetLookup {
                variable: "b".into(),
                rows: source.clone(),
                columns: selected.clone(),
                fields: fields.clone(),
            };
            let schema = Arc::new(Schema::new(
                [
                    Field::new("a__id", DataType::Int64, false),
                    Field::new("edge__src", DataType::Int64, false),
                    Field::new("edge__dst", DataType::Int64, false),
                ]
                .into_iter()
                .chain(fields)
                .collect::<Vec<_>>(),
            ));
            for threshold in [2, 99] {
                source.fetched_cells.store(0, Ordering::Relaxed);
                let predicate = col("b__age")
                    .gt_eq(lit(threshold))
                    .and(col("b__id").gt_eq(lit(10)));
                let filter = target.compile_filter(&predicate, &state).unwrap();
                let neighbors = vec![30, 10, 20, 30, 40, 10];
                let expanded = ExpandedRows {
                    rows: vec![0; 6],
                    target_positions: neighbors
                        .iter()
                        .map(|&n| source.position(n).unwrap())
                        .collect(),
                    neighbor_values: neighbors,
                    edge_rows: vec![],
                };
                let out = materialize(
                    &input,
                    expanded,
                    (Some(0), true, false),
                    Some(&target),
                    None,
                    None,
                    (&EdgeScanState::default(), u64::MAX),
                    Some(&filter),
                    None,
                    &schema,
                    None,
                )
                .await
                .unwrap();
                let expected_rows: Vec<u32> = if threshold == 2 {
                    vec![2, 0, 2, 0]
                } else {
                    vec![]
                };
                assert_eq!(out.num_rows(), expected_rows.len());
                for (i, &column) in selected.iter().enumerate() {
                    let expected = take(
                        nodes.column(column),
                        &UInt32Array::from(expected_rows.clone()),
                        None,
                    )
                    .unwrap();
                    assert_eq!(out.column(3 + i).to_data(), expected.to_data());
                }
                // Only age is read for six candidates; only name needs a later read.
                let projection_cells = if selected.contains(&2) {
                    expected_rows.len()
                } else {
                    0
                };
                assert_eq!(
                    source.fetched_cells.load(Ordering::Relaxed),
                    6 + projection_cells
                );
            }
        }
    }
}

#[test]
fn edge_mask_marks_rows_per_fragment() {
    let mut mask = EdgeMask::default();
    mask.extend([5, 64, (3 << 32) | 130].into_iter());
    assert!(mask.contains(5) && mask.contains(64) && mask.contains((3 << 32) | 130));
    assert!(!mask.contains(6) && !mask.contains(130) && !mask.contains((3 << 32) | 5));
    assert!(!mask.contains((9 << 32) | 5) && !mask.contains(1 << 20));
}

#[tokio::test]
async fn relationship_filter_runs_per_chunk_or_as_a_mask() {
    use arrow::array::RecordBatchIterator;
    use datafusion::logical_expr::{col, lit};

    // Rows: 1->2 (since 10), 1->3 (20), 1->2 (30), 2->3 (40).
    let edges = RecordBatch::try_from_iter([
        (
            "note",
            Arc::new(arrow::array::StringArray::from(vec!["a", "b", "c", "d"])) as ArrayRef,
        ),
        (
            "amount",
            Arc::new(Int64Array::from(vec![Some(1), None, Some(3), Some(4)])) as ArrayRef,
        ),
        (
            "src",
            Arc::new(Int64Array::from(vec![1, 1, 1, 2])) as ArrayRef,
        ),
        (
            "dst",
            Arc::new(Int64Array::from(vec![2, 3, 2, 3])) as ArrayRef,
        ),
        (
            "since",
            Arc::new(Int64Array::from(vec![10, 20, 30, 40])) as ArrayRef,
        ),
    ])
    .unwrap();
    let stream = || {
        Box::pin(RecordBatchStreamAdapter::new(
            edges.schema(),
            futures::stream::iter(vec![Ok(edges.clone())]),
        ))
    };
    let adjacency = Neighbors::directed(Arc::new(
        Adjacency::build(stream(), "src", "dst").await.unwrap(),
    ));
    let rows = Arc::new(EdgeRows::from_batch(edges.clone()));
    let edge =
        EdgeLookup::new("r", rows.clone(), &["src", "dst", "since"], ["src", "dst"]).unwrap();
    let state = datafusion::execution::context::SessionContext::new().state();
    let filter = edge
        .compile_filter(&col("r__since").gt(lit(15_i64)), &state)
        .unwrap();
    let input =
        RecordBatch::try_from_iter([("a__id", Arc::new(Int64Array::from(vec![1])) as ArrayRef)])
            .unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("a__id", DataType::Int64, true),
        Field::new("r__src", DataType::Int64, true),
        Field::new("r__dst", DataType::Int64, true),
        Field::new("r__since", DataType::Int64, true),
    ]));
    let since = |batch: &RecordBatch| {
        let mut v = batch
            .column(3)
            .as_primitive::<Int64Type>()
            .values()
            .to_vec();
        v.sort_unstable();
        v
    };

    // Per chunk: the filter column is fetched by edge row, then the rest for survivors.
    let mut expansion = BatchExpansion::try_new(input.clone(), 0, None).unwrap();
    expansion.edge_rows = true;
    let chunk = expansion.next_chunk(&adjacency, None, 8192).await;
    assert_eq!(chunk.edge_rows.len(), 3);
    let out = materialize(
        &input,
        chunk,
        (Some(0), true, false),
        None,
        None,
        Some(&edge),
        (&EdgeScanState::default(), u64::MAX),
        None,
        Some(&filter),
        &schema,
        None,
    )
    .await
    .unwrap();
    assert_eq!(since(&out), vec![20, 30]);

    // As a mask: failing edges are skipped during expansion, before any take.
    let mask = Arc::new(rows.mask(&filter).await.unwrap());
    assert!(!mask.contains(0) && mask.contains(1) && mask.contains(2) && mask.contains(3));
    let mut expansion = BatchExpansion::try_new(input.clone(), 0, None).unwrap();
    expansion.edge_rows = true;
    expansion.edge_mask = Some(mask);
    let chunk = expansion.next_chunk(&adjacency, None, 8192).await;
    assert_eq!(chunk.edge_rows, vec![1, 2]);
    let out = materialize(
        &input,
        chunk,
        (Some(0), true, false),
        None,
        None,
        Some(&edge),
        (&EdgeScanState::default(), u64::MAX),
        None,
        None,
        &schema,
        None,
    )
    .await
    .unwrap();
    assert_eq!(since(&out), vec![20, 30]);

    // From Lance, across fragments: the mask holds exactly the passing row addresses.
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("edges.lance");
    let reader = RecordBatchIterator::new(vec![Ok(edges.clone())], edges.schema());
    let params = lance::dataset::WriteParams {
        max_rows_per_file: 2,
        ..Default::default()
    };
    let dataset = Dataset::write(reader, path.to_str().unwrap(), Some(params))
        .await
        .unwrap();
    assert_eq!(dataset.get_fragments().len(), 2);
    let lance_rows = EdgeRows::from_lance(Arc::new(dataset));
    let mask = lance_rows.mask(&filter).await.unwrap();
    let (first, second) = (0_u64, 1_u64 << 32);
    assert!(!mask.contains(first) && mask.contains(first + 1));
    assert!(mask.contains(second) && mask.contains(second + 1));

    // A pre-mask take spans two fragments. The output precedes the filter in
    // schema order and includes a null. A string stays on a second take.
    let rows = Arc::new(lance_rows);
    for (cols, takes) in [
        (&["amount"][..], 1),
        (&["note", "amount"][..], 2),
        (&["amount", "since"][..], 2),
    ] {
        rows.takes.store(0, std::sync::atomic::Ordering::Relaxed);
        let lookup = EdgeLookup::new("r", rows.clone(), cols, ["src", "dst"]).unwrap();
        let mut expansion = BatchExpansion::try_new(input.clone(), 0, None).unwrap();
        expansion.edge_rows = true;
        let mut chunk = expansion.next_chunk(&adjacency, None, 8192).await;
        chunk.edge_rows = vec![first + 1, first, second];
        let mut fields = schema.fields()[..3].to_vec();
        fields.extend(lookup.fields.iter().cloned().map(Arc::new));
        let out = materialize(
            &input,
            chunk,
            (Some(0), true, false),
            None,
            None,
            Some(&lookup),
            (&EdgeScanState::default(), u64::MAX),
            None,
            Some(&filter),
            &Arc::new(Schema::new(fields)),
            None,
        )
        .await
        .unwrap();
        assert_eq!(
            out.column_by_name("r__amount")
                .unwrap()
                .as_primitive::<Int64Type>()
                .iter()
                .collect::<Vec<_>>(),
            vec![None, Some(3)]
        );
        if cols.contains(&"note") {
            assert_eq!(
                out.column(3).as_string::<i32>().iter().collect::<Vec<_>>(),
                vec![Some("b"), Some("c")]
            );
        }
        assert_eq!(rows.takes.load(std::sync::atomic::Ordering::Relaxed), takes);
    }
}

#[tokio::test]
async fn target_columns_read_once_match_fetches_by_row_id() {
    use arrow::array::{RecordBatchIterator, StringArray};

    let nodes = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int64Array::from((0..7).collect::<Vec<i64>>())) as ArrayRef,
        ),
        (
            "name",
            Arc::new(StringArray::from(vec![
                Some("a"),
                None,
                Some("c"),
                Some("d"),
                Some("e"),
                Some("f"),
                Some("g"),
            ])) as ArrayRef,
        ),
        (
            "age",
            Arc::new(Int64Array::from(vec![70, 71, 72, 73, 74, 75, 76])) as ArrayRef,
        ),
    ])
    .unwrap();
    assert!(NodeRows::from_batch(nodes.clone(), "id")
        .unwrap()
        .unwrap()
        .scan_columns(&[1])
        .await
        .unwrap()
        .is_none());
    // Three fragments and a deletion, so row ids are neither dense nor offsets.
    for stable in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("nodes.lance");
        let reader = RecordBatchIterator::new(vec![Ok(nodes.clone())], nodes.schema());
        let params = lance::dataset::WriteParams {
            max_rows_per_file: 3,
            enable_stable_row_ids: stable,
            ..Default::default()
        };
        let mut dataset = Dataset::write(reader, path.to_str().unwrap(), Some(params))
            .await
            .unwrap();
        dataset.delete("id = 1").await.unwrap();
        let rows = NodeRows::from_lance(Arc::new(dataset), "id")
            .await
            .unwrap()
            .unwrap();
        let scanned = rows.scan_columns(&[1, 2]).await.unwrap().unwrap();
        let positions: Vec<u64> = [6, 0, 4, 6, 3]
            .iter()
            .map(|&id| rows.position(id).unwrap())
            .collect();
        for columns in [vec![1, 2], vec![2], vec![]] {
            let expected = rows.take(&positions, &columns).await.unwrap();
            let got = scanned.take(&positions, &columns).unwrap();
            assert_eq!(got.len(), expected.len());
            for (got, expected) in got.iter().zip(&expected) {
                assert_eq!(got.to_data(), expected.to_data(), "stable ids: {stable}");
            }
        }
        assert!(scanned.take(&[u64::MAX], &[2]).is_err());
        assert!(scanned
            .take(&[], &[1, 2])
            .unwrap()
            .iter()
            .all(|a| a.is_empty()));
    }
}

#[tokio::test]
async fn multi_batch_memory_tables_match_single_batch() {
    use arrow::array::StringArray;

    let make = |ids: Vec<i64>, names: Vec<&str>| {
        RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(ids)) as ArrayRef),
            ("name", Arc::new(StringArray::from(names)) as ArrayRef),
        ])
        .unwrap()
    };
    let b0 = make(vec![10, 20], vec!["a", "b"]);
    let b_empty = make(vec![], vec![]);
    let b1 = make(vec![30, 40, 50], vec!["c", "d", "e"]);
    let schema = b0.schema();
    let nodes = NodeRows::from_batches(
        schema.clone(),
        vec![b0.clone(), b_empty.clone(), b1.clone()],
        "id",
    )
    .unwrap()
    .unwrap();
    assert_eq!(nodes.num_rows(), 5);
    let positions: Vec<u64> = [50, 10, 30, 50, 20]
        .iter()
        .map(|&id| nodes.position(id).unwrap())
        .collect();
    assert_eq!(positions, vec![4, 0, 2, 4, 1]);
    let taken = nodes.take(&positions, &[1]).await.unwrap();
    let got: Vec<&str> = taken[0]
        .as_string::<i32>()
        .iter()
        .map(|v| v.unwrap())
        .collect();
    assert_eq!(got, vec!["e", "a", "c", "e", "b"]);
    assert!(nodes.take(&[5], &[1]).await.is_err());

    let edges = EdgeRows::from_batches(schema, vec![b0, b_empty, b1]);
    let all = edges.read_all().await.unwrap();
    assert_eq!(all.num_rows(), 5);
    let edge_taken = edges.take(&[4, 1], &[0, 1]).await.unwrap();
    assert_eq!(
        edge_taken[0].as_primitive::<Int64Type>().values(),
        &[50, 20]
    );
}

#[tokio::test]
async fn edge_columns_read_once_match_fetches_by_row_address() {
    use arrow::array::{RecordBatchIterator, StringArray};

    let ints = |values: Vec<i64>| Arc::new(Int64Array::from(values)) as ArrayRef;
    let edges = RecordBatch::try_from_iter([
        ("src", ints((0..7).collect())),
        ("dst", ints((10..17).collect())),
        (
            "since",
            Arc::new(Int64Array::from(vec![
                Some(70),
                Some(71),
                None,
                Some(73),
                Some(74),
                Some(75),
                Some(76),
            ])) as ArrayRef,
        ),
        ("weight", ints((80..87).collect())),
        (
            "note",
            Arc::new(StringArray::from(vec!["a", "b", "c", "d", "e", "f", "g"])) as ArrayRef,
        ),
    ])
    .unwrap();
    let in_memory = EdgeRows::from_batch(edges.clone());
    assert!(in_memory.scan_columns(&[2]).await.unwrap().is_none());
    // Three fragments and a deletion, so row addresses are neither dense nor row numbers.
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("edges.lance");
    let reader = RecordBatchIterator::new(vec![Ok(edges.clone())], edges.schema());
    let params = lance::dataset::WriteParams {
        max_rows_per_file: 3,
        ..Default::default()
    };
    let mut dataset = Dataset::write(reader, path.to_str().unwrap(), Some(params))
        .await
        .unwrap();
    dataset.delete("src = 1").await.unwrap();
    let rows = EdgeRows::from_lance(Arc::new(dataset));
    // A string is not fixed-width: it stays on per-chunk takes, alone or with others.
    assert!(rows.scan_columns(&[4]).await.unwrap().is_none());
    assert!(rows.scan_columns(&[2, 4]).await.unwrap().is_none());
    let scanned = rows.scan_columns(&[2, 3]).await.unwrap().unwrap();
    // src 6, 0, 4, 6, 3, as (fragment, offset) addresses.
    let addresses = [2 << 32, 0, (1 << 32) | 1, 2 << 32, 1 << 32];
    let expected = rows.take(&addresses, &[2, 3]).await.unwrap();
    let got = scanned.take(&addresses).unwrap();
    assert_eq!(got.len(), 2);
    for (got, expected) in got.iter().zip(&expected) {
        assert_eq!(got.to_data(), expected.to_data());
    }
    assert_eq!(
        got[1].as_primitive::<Int64Type>().values(),
        &[86, 80, 84, 86, 83]
    );
    // The deleted row, a missing offset and a missing fragment.
    for missing in [1, 7, 9 << 32] {
        assert!(scanned.take(&[missing]).is_err());
    }

    // The switch: fetches below the threshold take their own rows, the fetch that
    // reaches it reads the columns, and a string column never does.
    let rows = Arc::new(rows);
    let edge = |names: &[&str]| EdgeLookup::new("r", rows.clone(), names, ["src", "dst"]);
    let (numbers, text) = (
        edge(&["since", "weight"]).unwrap(),
        edge(&["note"]).unwrap(),
    );
    let state = EdgeScanState::default();
    assert!(state.read_once(&numbers, 2, 5).await.unwrap().is_none());
    let read = state.read_once(&numbers, 3, 5).await.unwrap().unwrap();
    assert_eq!(
        read.take(&addresses).unwrap()[1].to_data(),
        got[1].to_data()
    );
    assert!(state
        .read_once(&numbers, 0, u64::MAX)
        .await
        .unwrap()
        .is_some());
    let state = EdgeScanState::default();
    assert!(state.read_once(&text, 9, 5).await.unwrap().is_none());
    assert!(state.read_once(&text, 9, 5).await.unwrap().is_none());
}

#[tokio::test]
async fn degree_bound_counts_base_and_appended_edges_in_both_directions() {
    let ints = |values: Vec<i64>| Arc::new(Int64Array::from(values)) as ArrayRef;
    let edges =
        RecordBatch::try_from_iter([("src", ints(vec![1, 1, 2])), ("dst", ints(vec![2, 3, 1]))])
            .unwrap();
    let stream = || {
        Box::pin(RecordBatchStreamAdapter::new(
            edges.schema(),
            futures::stream::iter(vec![Ok(edges.clone())]),
        ))
    };
    let forward = Arc::new(Adjacency::build(stream(), "src", "dst").await.unwrap());
    let reverse = Arc::new(Adjacency::build(stream(), "dst", "src").await.unwrap());
    assert_eq!(forward.degree_bound(1), 2);
    assert_eq!(forward.degree_bound(3), 0);
    let directed = Neighbors::directed(forward.clone());
    assert_eq!([1, 2, 9].map(|key| directed.degree_bound(key)), [2, 1, 0]);
    let undirected = Neighbors::undirected(forward, reverse);
    assert_eq!([1, 2, 3].map(|key| undirected.degree_bound(key)), [3, 2, 1]);
}

#[tokio::test]
async fn edge_filter_keeps_the_same_rows_per_edge_and_by_mask() {
    use arrow::array::RecordBatchIterator;
    let edges = RecordBatch::try_from_iter([
        (
            "src",
            Arc::new(Int64Array::from((0..7).collect::<Vec<_>>())) as ArrayRef,
        ),
        (
            "day",
            Arc::new(Int64Array::from(vec![5, 1, 5, 5, 2, 5, 3])) as ArrayRef,
        ),
    ])
    .unwrap();
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("edges.lance");
    let reader = RecordBatchIterator::new(vec![Ok(edges.clone())], edges.schema());
    let params = lance::dataset::WriteParams {
        max_rows_per_file: 3,
        ..Default::default()
    };
    let mut dataset = Dataset::write(reader, path.to_str().unwrap(), Some(params))
        .await
        .unwrap();
    dataset.delete("src = 3").await.unwrap();
    let state = datafusion::prelude::SessionContext::new().state();
    let filter = Expr::Column(Column::from_name("day")).eq(datafusion::prelude::lit(5_i64));
    // Rows 0, 1, 2 in fragment 0; 4, 5 in fragment 1 (3 deleted); 6 in fragment 2.
    let addresses = [0, 1, 2, (1 << 32) | 1, (1 << 32) | 2, 2 << 32];
    let expected = [true, false, true, false, true, false];
    for rows in [
        EdgeRows::from_lance(Arc::new(dataset.clone())),
        EdgeRows::from_batch(edges.clone()),
    ] {
        let compiled =
            CompiledFilter::new(&filter, &HashMap::new(), rows.schema(), &state).unwrap();
        let addresses: Vec<u64> = if rows.in_memory() {
            vec![0, 1, 2, 4, 5, 6]
        } else {
            addresses.to_vec()
        };
        // Per edge: the threshold is never reached.
        let lazy = EdgeFilterState::default();
        for (row, keep) in addresses.iter().zip(expected) {
            assert_eq!(
                lazy.keep(&rows, &[*row], &compiled, u64::MAX)
                    .await
                    .unwrap(),
                [keep]
            );
        }
        assert!(lazy.0.get().is_none());
        // By mask: the first check crosses the threshold.
        let masked = EdgeFilterState::default();
        assert_eq!(
            masked.keep(&rows, &addresses, &compiled, 1).await.unwrap(),
            expected
        );
        assert!(masked.0.get().is_some());
    }
}

#[tokio::test]
async fn build_pair_matches_separate_builds_with_row_addresses() {
    use arrow::array::{RecordBatchIterator, UInt64Array};
    use arrow::buffer::Buffer;

    fn collect_candidates<const ROWS: bool>(adj: &Adjacency, key: i64) -> Vec<(u64, u64)> {
        adj.candidates_from::<ROWS>(key, &mut 0).flatten().collect()
    }

    fn assert_direction_eq(actual: &Adjacency, expected: &Adjacency, keys: &[i64], label: &str) {
        assert_eq!(
            actual.num_sources(),
            expected.num_sources(),
            "{label}: num_sources"
        );
        assert_eq!(
            actual.num_edges(),
            expected.num_edges(),
            "{label}: num_edges"
        );
        assert_eq!(
            actual.persist_layout(),
            expected.persist_layout(),
            "{label}: persist_layout"
        );
        for &key in keys {
            assert_eq!(
                collect_candidates::<true>(actual, key),
                collect_candidates::<true>(expected, key),
                "{label}: candidates with rows for key={key}"
            );
            assert_eq!(
                collect_candidates::<false>(actual, key),
                collect_candidates::<false>(expected, key),
                "{label}: candidates without rows for key={key}"
            );
        }
    }

    fn assert_pair_and_format4_eq(
        pair_out: &Adjacency,
        pair_inc: &Adjacency,
        sep_out: &Adjacency,
        sep_inc: &Adjacency,
        keys: &[i64],
        label: &str,
    ) {
        assert_direction_eq(pair_out, sep_out, keys, &format!("{label} forward"));
        assert_direction_eq(pair_inc, sep_inc, keys, &format!("{label} reverse"));

        let fields: EndpointFields = [(0, "src".to_string()), (1, "dst".to_string())];
        let encoded =
            crate::csr_store::encode(1, "src", "dst", &fields, &[], pair_out, pair_inc).unwrap();
        let reloaded = crate::csr_store::decode(Buffer::from(encoded), "src", "dst").unwrap();
        assert_direction_eq(
            &reloaded.outgoing,
            sep_out,
            keys,
            &format!("{label} format4 forward"),
        );
        assert_direction_eq(
            &reloaded.incoming,
            sep_inc,
            keys,
            &format!("{label} format4 reverse"),
        );
    }

    let schema_with_addr = Arc::new(Schema::new(vec![
        Field::new("src", DataType::Int64, true),
        Field::new("dst", DataType::Int64, true),
        Field::new(ROW_ADDR, DataType::UInt64, false),
    ]));
    let batch_with_addr = |rows: &[(Option<i64>, Option<i64>, u64)]| {
        RecordBatch::try_new(
            schema_with_addr.clone(),
            vec![
                Arc::new(Int64Array::from_iter(rows.iter().map(|&(s, _, _)| s))),
                Arc::new(Int64Array::from_iter(rows.iter().map(|&(_, d, _)| d))),
                Arc::new(UInt64Array::from_iter_values(
                    rows.iter().map(|&(_, _, r)| r),
                )),
            ],
        )
        .unwrap()
    };
    let make_stream = |batches: Vec<RecordBatch>| {
        let schema = batches
            .first()
            .map_or_else(|| schema_with_addr.clone(), RecordBatch::schema);
        Box::pin(RecordBatchStreamAdapter::new(
            schema,
            futures::stream::iter(batches.into_iter().map(Ok)),
        )) as SendableRecordBatchStream
    };

    // 1. Multi-batch Arrow input with signed extremes, parallel self-loops, nulls,
    //    empty intermediate batch, and nonzero fragment-style row addresses.
    let frag0 = 0_u64;
    let frag2 = 2_u64 << 32;
    let frag7 = 7_u64 << 32;
    let multi_batches = vec![
        batch_with_addr(&[
            (Some(2), Some(1), frag2 | 10),
            (Some(2), Some(1), frag2 | 11),
            (Some(1), Some(1), frag2 | 12),
            (Some(1), Some(1), frag0 | 4),
            (None, Some(4), frag2 | 13),
            (Some(3), None, frag2 | 14),
        ]),
        batch_with_addr(&[]),
        batch_with_addr(&[
            (Some(i64::MIN), Some(i64::MIN), frag7 | 30),
            (Some(i64::MIN), Some(i64::MIN), frag7 | 10),
            (Some(i64::MIN), Some(i64::MAX), frag7 | 20),
            (Some(i64::MAX), Some(i64::MAX), frag7 | 40),
            (Some(i64::MAX), Some(i64::MIN), frag0 | 5),
            (None, None, frag7 | 99),
            (Some(0), Some(0), frag7 | 50),
            (Some(0), Some(0), frag7 | 25),
        ]),
    ];
    let probe_keys = [i64::MIN, -1, 0, 1, 2, 3, 4, i64::MAX];

    let mut scratch = AdjacencyScratch::default();
    for (addr_col, label) in [
        (Some(ROW_ADDR), "multi-batch rowaddr"),
        (None, "multi-batch positional"),
    ] {
        let (pair_out, pair_inc) = Adjacency::build_pair_with_scratch(
            make_stream(multi_batches.clone()),
            "src",
            "dst",
            addr_col,
            Some(14),
            &mut scratch,
        )
        .await
        .unwrap();
        let (helper_out, helper_inc) = Adjacency::build_pair_with_address_column(
            make_stream(multi_batches.clone()),
            "src",
            "dst",
            addr_col,
        )
        .await
        .unwrap();
        let sep_out = Adjacency::build_with_address_column(
            make_stream(multi_batches.clone()),
            "src",
            "dst",
            addr_col,
        )
        .await
        .unwrap();
        let sep_inc = Adjacency::build_with_address_column(
            make_stream(multi_batches.clone()),
            "dst",
            "src",
            addr_col,
        )
        .await
        .unwrap();
        assert_pair_and_format4_eq(&pair_out, &pair_inc, &sep_out, &sep_inc, &probe_keys, label);
        assert_pair_and_format4_eq(
            &helper_out,
            &helper_inc,
            &sep_out,
            &sep_inc,
            &probe_keys,
            &format!("{label} helper"),
        );
    }

    // 2. Zero-edge tables (empty stream, empty batch, and all-null batch), reusing the
    //    populated scratch workspace to confirm no stale edges leak across builds.
    let zero_cases: [(&str, Vec<RecordBatch>); 3] = [
        ("empty stream", vec![]),
        ("zero-row batch", vec![batch_with_addr(&[])]),
        (
            "all-null batch",
            vec![batch_with_addr(&[
                (None, Some(1), 1),
                (Some(2), None, 2),
                (None, None, 3),
            ])],
        ),
    ];
    for (label, batches) in zero_cases {
        let (pair_out, pair_inc) = Adjacency::build_pair_with_scratch(
            make_stream(batches.clone()),
            "src",
            "dst",
            Some(ROW_ADDR),
            Some(0),
            &mut scratch,
        )
        .await
        .unwrap();
        let sep_out = Adjacency::build_with_address_column(
            make_stream(batches.clone()),
            "src",
            "dst",
            Some(ROW_ADDR),
        )
        .await
        .unwrap();
        let sep_inc = Adjacency::build_with_address_column(
            make_stream(batches),
            "dst",
            "src",
            Some(ROW_ADDR),
        )
        .await
        .unwrap();
        assert_pair_and_format4_eq(&pair_out, &pair_inc, &sep_out, &sep_inc, &probe_keys, label);
    }

    // 3. Real Lance dataset with nonzero fragment IDs, tombstones, delta rebuilds,
    //    Lance restore, and on-disk Format 4 csr_store save/load equivalence.
    let lance_schema = Arc::new(Schema::new(vec![
        Field::new("src", DataType::Int64, true),
        Field::new("dst", DataType::Int64, true),
        Field::new("tag", DataType::Int64, false),
    ]));
    let lance_batch = |rows: &[(Option<i64>, Option<i64>, i64)]| {
        RecordBatch::try_new(
            lance_schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter(rows.iter().map(|&(s, _, _)| s))),
                Arc::new(Int64Array::from_iter(rows.iter().map(|&(_, d, _)| d))),
                Arc::new(Int64Array::from_iter_values(
                    rows.iter().map(|&(_, _, t)| t),
                )),
            ],
        )
        .unwrap()
    };
    async fn lance_scan(
        ds: &Dataset,
    ) -> futures::stream::BoxStream<'static, crate::error::Result<RecordBatch>> {
        use futures::StreamExt;
        let mut scanner = ds.scan();
        scanner.project(&["src", "dst"]).unwrap();
        scanner.with_row_address();
        scanner
            .try_into_stream()
            .await
            .unwrap()
            .map(|b| b.map_err(|e| exec_error(e.to_string())))
            .boxed()
    }
    async fn verify_lance_version(
        ds: &Dataset,
        scratch: &mut AdjacencyScratch,
        label: &str,
    ) -> (Adjacency, Adjacency, Adjacency, Adjacency) {
        let expected_edges = ds.count_rows(None).await.ok();
        let (pair_out, pair_inc) = Adjacency::build_pair_with_scratch(
            lance_scan(ds).await,
            "src",
            "dst",
            Some(ROW_ADDR),
            expected_edges,
            scratch,
        )
        .await
        .unwrap();
        let sep_out = Adjacency::build_with_address_column(
            lance_scan(ds).await,
            "src",
            "dst",
            Some(ROW_ADDR),
        )
        .await
        .unwrap();
        let sep_inc = Adjacency::build_with_address_column(
            lance_scan(ds).await,
            "dst",
            "src",
            Some(ROW_ADDR),
        )
        .await
        .unwrap();
        let keys = [i64::MIN, -5, 0, 1, 2, 3, 10, i64::MAX];
        assert_direction_eq(&pair_out, &sep_out, &keys, &format!("{label} forward"));
        assert_direction_eq(&pair_inc, &sep_inc, &keys, &format!("{label} reverse"));

        crate::csr_store::save(ds, "src", "dst", &pair_out, &pair_inc)
            .await
            .unwrap();
        let stored = crate::csr_store::load(ds, "src", "dst").await.unwrap();
        assert_eq!(stored.version, ds.manifest().version);
        assert_direction_eq(
            &stored.outgoing,
            &sep_out,
            &keys,
            &format!("{label} stored format4 forward"),
        );
        assert_direction_eq(
            &stored.incoming,
            &sep_inc,
            &keys,
            &format!("{label} stored format4 reverse"),
        );
        (pair_out, pair_inc, sep_out, sep_inc)
    }

    let dir = tempfile::tempdir().unwrap();
    let uri = dir.path().join("edges.lance").display().to_string();
    let v1_batch = lance_batch(&[
        (Some(1), Some(1), 1),
        (Some(1), Some(1), 2),
        (Some(1), Some(2), 3),
        (Some(2), Some(3), 4),
        (Some(i64::MIN), Some(i64::MAX), 5),
        (Some(i64::MAX), Some(i64::MIN), 6),
        (Some(-5), Some(-5), 7),
        (None, Some(3), 8),
        (Some(3), None, 9),
    ]);
    let mut ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(v1_batch)], lance_schema.clone()),
        &uri,
        Some(lance::dataset::WriteParams {
            max_rows_per_file: 3,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    assert!(
        ds.get_fragments().len() >= 3,
        "expected nonzero fragment IDs"
    );
    let v1_version = ds.manifest().version;
    let v1_fragments: Vec<_> = ds
        .get_fragments()
        .into_iter()
        .map(|f| f.metadata().clone())
        .collect();
    let v1_fields = endpoint_fields(&ds, "src", "dst").unwrap();
    let (v1_pair_out, v1_pair_inc, _, _) =
        verify_lance_version(&ds, &mut scratch, "lance v1").await;

    // v2: delete rows across fragments (tombstones) and check delta vs fresh rebuild.
    ds.delete("tag IN (2, 5, 7)").await.unwrap();
    let delta_v2 = edge_changes_since(&v1_fragments, &v1_fields, &ds, "src", "dst")
        .await
        .unwrap()
        .unwrap();
    let delta_out = v1_pair_out.with_changes(&delta_v2.added, &delta_v2.removed);
    let rev_added: Vec<_> = delta_v2.added.iter().map(|&(s, d, r)| (d, s, r)).collect();
    let delta_inc = v1_pair_inc.with_changes(&rev_added, &delta_v2.removed);
    let (_, _, v2_sep_out, v2_sep_inc) =
        verify_lance_version(&ds, &mut scratch, "lance v2 tombstones").await;
    let lance_keys = [i64::MIN, -5, 0, 1, 2, 3, 10, i64::MAX];
    for &key in &lance_keys {
        assert_eq!(
            collect_candidates::<true>(&delta_out, key),
            collect_candidates::<true>(&v2_sep_out, key),
            "lance v2 delta forward key={key}"
        );
        assert_eq!(
            collect_candidates::<true>(&delta_inc, key),
            collect_candidates::<true>(&v2_sep_inc, key),
            "lance v2 delta reverse key={key}"
        );
    }

    // v3: append new fragment + trigger full rebuild via build_pair_with_scratch.
    let v3_append = lance_batch(&[
        (Some(10), Some(1), 10),
        (Some(10), Some(10), 11),
        (Some(10), Some(10), 12),
    ]);
    let ds = Dataset::write(
        RecordBatchIterator::new(vec![Ok(v3_append)], lance_schema.clone()),
        &uri,
        Some(lance::dataset::WriteParams {
            mode: lance::dataset::WriteMode::Append,
            max_rows_per_file: 3,
            ..Default::default()
        }),
    )
    .await
    .unwrap();
    let v3_fragments: Vec<_> = ds
        .get_fragments()
        .into_iter()
        .map(|f| f.metadata().clone())
        .collect();
    let (v3_pair_out, v3_pair_inc, _, _) =
        verify_lance_version(&ds, &mut scratch, "lance v3 delta rebuild").await;

    // v4: restore v1 (deleted rows return and appended fragment disappears).
    let mut restored_ds = ds.checkout_version(v1_version).await.unwrap();
    restored_ds.restore().await.unwrap();
    let restored_ds = Dataset::open(&uri).await.unwrap();
    let delta_restore = edge_changes_since(&v3_fragments, &v1_fields, &restored_ds, "src", "dst")
        .await
        .unwrap()
        .unwrap();
    let restored_delta_out = v3_pair_out.with_changes(&delta_restore.added, &delta_restore.removed);
    let rev_restore_added: Vec<_> = delta_restore
        .added
        .iter()
        .map(|&(s, d, r)| (d, s, r))
        .collect();
    let restored_delta_inc = v3_pair_inc.with_changes(&rev_restore_added, &delta_restore.removed);
    let (_, _, v4_sep_out, v4_sep_inc) =
        verify_lance_version(&restored_ds, &mut scratch, "lance v4 restore").await;
    for &key in &lance_keys {
        assert_eq!(
            collect_candidates::<true>(&restored_delta_out, key),
            collect_candidates::<true>(&v4_sep_out, key),
            "lance v4 restore delta forward key={key}"
        );
        assert_eq!(
            collect_candidates::<true>(&restored_delta_inc, key),
            collect_candidates::<true>(&v4_sep_inc, key),
            "lance v4 restore delta reverse key={key}"
        );
    }
}

#[tokio::test]
async fn csr_expand_node_rejects_invalid_input_counts() {
    use datafusion::common::{DFSchema, DataFusionError};
    use datafusion::logical_expr::{EmptyRelation, LogicalPlan, UserDefinedLogicalNodeCore};

    let input_schema = Arc::new(
        DFSchema::try_from(Schema::new(vec![Field::new(
            "a__id",
            DataType::Int64,
            false,
        )]))
        .unwrap(),
    );
    let input = LogicalPlan::EmptyRelation(EmptyRelation {
        produce_one_row: false,
        schema: input_schema,
    });
    let adj = Neighbors::directed(Arc::new(
        Adjacency::build(edge_stream(vec![Some(1)], vec![Some(2)]), "src", "dst")
            .await
            .unwrap(),
    ));
    let node = CsrExpandNode::try_new(
        input.clone(),
        "a__id".to_string(),
        Field::new("r__src", DataType::Int64, false),
        Field::new("r__dst", DataType::Int64, false),
        adj,
        None,
        None,
    )
    .unwrap();

    for (count, inputs) in [(0, vec![]), (2, vec![input.clone(), input.clone()])] {
        let err =
            UserDefinedLogicalNodeCore::with_exprs_and_inputs(&node, vec![], inputs).unwrap_err();
        assert!(
            matches!(err, DataFusionError::Internal(_)),
            "expected Internal error for {count} inputs, got {err:?}"
        );
        assert!(
            err.to_string().contains(&format!("got {count}")),
            "unexpected error message: {err}"
        );
    }
    assert!(UserDefinedLogicalNodeCore::with_exprs_and_inputs(&node, vec![], vec![input]).is_ok());
}

#[tokio::test]
#[allow(deprecated)]
async fn csr_expand_exec_rejects_invalid_child_counts() {
    use datafusion::common::DataFusionError;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::ExecutionPlan;

    let input_schema = Arc::new(Schema::new(vec![Field::new(
        "a__id",
        DataType::Int64,
        false,
    )]));
    let output_schema = Arc::new(Schema::new(vec![
        Field::new("a__id", DataType::Int64, false),
        Field::new("r__src", DataType::Int64, false),
        Field::new("r__dst", DataType::Int64, false),
    ]));
    let child: Arc<dyn ExecutionPlan> = Arc::new(EmptyExec::new(input_schema));
    let adj = Neighbors::directed(Arc::new(
        Adjacency::build(edge_stream(vec![Some(1)], vec![Some(2)]), "src", "dst")
            .await
            .unwrap(),
    ));
    let exec = Arc::new(CsrExpandExec::new(
        child.clone(),
        "a__id".to_string(),
        [true, true, false],
        adj,
        None,
        None,
        None,
        None,
        None,
        None,
        false,
        false,
        output_schema,
    ));

    for (count, children) in [(0, vec![]), (2, vec![child.clone(), child.clone()])] {
        let err = exec.clone().with_new_children(children).unwrap_err();
        assert!(
            matches!(err, DataFusionError::Internal(_)),
            "expected Internal error for {count} children, got {err:?}"
        );
        assert!(
            err.to_string().contains(&format!("got {count}")),
            "unexpected error message: {err}"
        );
    }
    assert!(exec.with_new_children(vec![child]).is_ok());
}

#[test]
fn assemble_fetched_columns_reports_mismatches() {
    use datafusion::common::DataFusionError;

    let neighbor_values = Int64Array::from(vec![10, 20]);
    let cast_id = |dt: &DataType| arrow::compute::cast(&neighbor_values, dt);
    let reused_name: ArrayRef = Arc::new(arrow::array::StringArray::from(vec!["x", "y"]));
    let fetched_score: ArrayRef = Arc::new(Int64Array::from(vec![100, 200]));
    let fields = vec![
        Field::new("b__id", DataType::Int64, false),
        Field::new("b__name", DataType::Utf8, true),
        Field::new("b__score", DataType::Int64, true),
    ];

    let ok = assemble_fetched_columns(
        "target lookup",
        "b",
        &[0, 1, 2],
        &fields,
        Some((0, &cast_id)),
        &[(1, reused_name.clone())],
        vec![fetched_score.clone()],
    )
    .unwrap();
    assert_eq!(ok.len(), 3);
    assert_eq!(
        ok[0].as_primitive::<arrow::datatypes::Int64Type>().values(),
        &[10, 20]
    );
    assert_eq!(
        ok[2].as_primitive::<arrow::datatypes::Int64Type>().values(),
        &[100, 200]
    );

    // Missing fetched column returns Internal with operation, variable, column name and index.
    let err = assemble_fetched_columns(
        "target lookup",
        "b",
        &[0, 1, 2],
        &fields,
        Some((0, &cast_id)),
        &[(1, reused_name.clone())],
        vec![],
    )
    .unwrap_err();
    assert!(matches!(err, DataFusionError::Internal(_)));
    let msg = err.to_string();
    assert!(msg.contains("target lookup"), "unexpected error: {msg}");
    assert!(msg.contains("'b'"), "unexpected error: {msg}");
    assert!(msg.contains("'b__score'"), "unexpected error: {msg}");
    assert!(msg.contains("index 2"), "unexpected error: {msg}");

    // Extra fetched column returns Internal.
    let err = assemble_fetched_columns(
        "edge lookup",
        "r",
        &[1],
        &fields[1..2],
        None,
        &[],
        vec![reused_name.clone(), fetched_score.clone()],
    )
    .unwrap_err();
    assert!(matches!(err, DataFusionError::Internal(_)));
    let msg = err.to_string();
    assert!(msg.contains("edge lookup"), "unexpected error: {msg}");
    assert!(msg.contains("expected 1, got 2"), "unexpected error: {msg}");

    // Column/field count mismatch returns Internal.
    let err = assemble_fetched_columns(
        "target filter",
        "b",
        &[0, 1],
        &fields,
        Some((0, &cast_id)),
        &[],
        vec![],
    )
    .unwrap_err();
    assert!(matches!(err, DataFusionError::Internal(_)));
}
