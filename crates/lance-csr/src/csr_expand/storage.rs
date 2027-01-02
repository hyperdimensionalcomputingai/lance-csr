// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Indexed node and edge row storage, adaptive scan/filter caches, and lookups.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use arrow::array::{
    new_empty_array, Array, ArrayRef, AsArray, Int64Array, RecordBatch, UInt64Array,
};
use arrow::compute::{interleave, take};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{Column, DFSchema};
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::PhysicalExpr;
use futures::StreamExt;
use lance::dataset::{Dataset, ProjectionRequest};

use super::{
    cooperative_yield, exec_error, int64_column, is_supported_id_type, AdaptiveOnce, FastMap,
    Neighbors, ROW_ADDR,
};
use crate::case_insensitive::qualify_column;
use crate::error::{GraphError, Result};

/// Estimated allocated bytes of a `FastMap<i64, u64>` (`hashbrown` buckets × 17 B).
fn map_bytes(entries: usize) -> usize {
    let min_buckets = entries.saturating_mul(8).div_ceil(7).max(8);
    let buckets = min_buckets
        .checked_next_power_of_two()
        .unwrap_or(usize::MAX);
    buckets.saturating_mul(17)
}

/// Dense key span when a `Vec` of `elem_size`-byte slots is no larger than `FastMap<i64, u64>`.
fn slots_span(min: i64, max: i64, count: usize, elem_size: usize) -> Option<usize> {
    if count == 0 {
        return None;
    }
    let span = usize::try_from(max.abs_diff(min)).ok()?.checked_add(1)?;
    let bytes = span.checked_mul(elem_size)?;
    (bytes <= map_bytes(count)).then_some(span)
}

/// Node id -> Lance row id (or in-memory row index).
enum Positions {
    Map(FastMap<i64, u64>),
    /// Dense array indexed by `id - min`; `u32::MAX` marks an absent id.
    Slots {
        min: i64,
        rows: Vec<u32>,
    },
    /// Dense array indexed by `id - min` for wide `u64` row ids; `u64::MAX` marks an absent id.
    Slots64 {
        min: i64,
        rows: Vec<u64>,
    },
}

impl Positions {
    fn from_pairs(pairs: &[(i64, u64)]) -> Option<Self> {
        let (mut min, mut max) = (i64::MAX, i64::MIN);
        let mut narrow = true;
        let mut fits_u64 = true;
        for &(key, row) in pairs {
            min = min.min(key);
            max = max.max(key);
            narrow &= row < u64::from(u32::MAX);
            fits_u64 &= row != u64::MAX;
        }
        if narrow {
            if let Some(span) = slots_span(min, max, pairs.len(), std::mem::size_of::<u32>()) {
                let mut rows = vec![u32::MAX; span];
                for &(key, row) in pairs {
                    let slot = &mut rows[key.abs_diff(min) as usize];
                    if *slot != u32::MAX {
                        return None;
                    }
                    *slot = row as u32;
                }
                return Some(Self::Slots { min, rows });
            }
        } else if fits_u64 {
            if let Some(span) = slots_span(min, max, pairs.len(), std::mem::size_of::<u64>()) {
                let mut rows = vec![u64::MAX; span];
                for &(key, row) in pairs {
                    let slot = &mut rows[key.abs_diff(min) as usize];
                    if *slot != u64::MAX {
                        return None;
                    }
                    *slot = row;
                }
                return Some(Self::Slots64 { min, rows });
            }
        }
        let mut map = FastMap::with_capacity_and_hasher(pairs.len(), Default::default());
        for &(key, row) in pairs {
            if map.insert(key, row).is_some() {
                return None;
            }
        }
        Some(Self::Map(map))
    }

    #[inline(always)]
    fn get(&self, key: i64) -> Option<u64> {
        match self {
            Self::Map(map) => map.get(&key).copied(),
            Self::Slots { min, rows } => {
                if key < *min {
                    return None;
                }
                let i = usize::try_from(key.abs_diff(*min)).ok()?;
                let row = *rows.get(i)?;
                (row != u32::MAX).then_some(u64::from(row))
            }
            Self::Slots64 { min, rows } => {
                if key < *min {
                    return None;
                }
                let i = usize::try_from(key.abs_diff(*min)).ok()?;
                let row = *rows.get(i)?;
                (row != u64::MAX).then_some(row)
            }
        }
    }
}

#[cfg(test)]
mod position_tests {
    use super::Positions;

    #[test]
    fn slots_and_map_handle_holes_duplicates_and_wide_boundaries() {
        let dense = Positions::from_pairs(&[(-3, 10), (0, 20), (2, 30)]).unwrap();
        assert!(matches!(dense, Positions::Slots { .. }));
        assert_eq!(dense.get(-4), None);
        assert_eq!(dense.get(-3), Some(10));
        assert_eq!(dense.get(-1), None);
        assert_eq!(dense.get(2), Some(30));
        assert_eq!(dense.get(3), None);
        assert_eq!(dense.get(i64::MIN), None);
        assert_eq!(dense.get(i64::MAX), None);

        // Duplicate keys reject in Slots, Slots64, and Map layouts.
        assert!(Positions::from_pairs(&[(1, 0), (1, 1)]).is_none());
        assert!(
            Positions::from_pairs(&[(1, u64::from(u32::MAX)), (1, (1u64 << 32) | 1)]).is_none()
        );
        assert!(Positions::from_pairs(&[(i64::MIN, 0), (i64::MAX, 1), (i64::MAX, 2)]).is_none());

        // Dense keys with row positions >= u32::MAX (e.g. multi-fragment _rowid) use Slots64.
        let wide_row = u64::from(u32::MAX);
        let wide_dense = Positions::from_pairs(&[(-1, wide_row)]).unwrap();
        assert!(matches!(wide_dense, Positions::Slots64 { .. }));
        assert_eq!(wide_dense.get(-1), Some(wide_row));
        assert_eq!(wide_dense.get(0), None);

        // u64::MAX stays in Map so u64::MAX remains an unambiguous empty sentinel in Slots64.
        let sentinel = Positions::from_pairs(&[(-1, u64::MAX)]).unwrap();
        assert!(matches!(sentinel, Positions::Map(_)));
        assert_eq!(sentinel.get(-1), Some(u64::MAX));

        // Sparse keys stay in Map.
        let sparse = Positions::from_pairs(&[(i64::MIN, 1), (i64::MAX, 2)]).unwrap();
        assert!(matches!(sparse, Positions::Map(_)));
        assert_eq!(sparse.get(i64::MIN), Some(1));
        assert_eq!(sparse.get(i64::MAX), Some(2));
    }

    #[test]
    fn slots64_handles_multi_fragment_rowids_holes_and_density_gate() {
        let r0 = 1u64 << 32;
        let r1 = (2u64 << 32) | 5;
        let r2 = (3u64 << 32) | 9;
        let dense = Positions::from_pairs(&[(-2, r0), (0, r1), (3, r2)]).unwrap();
        assert!(matches!(dense, Positions::Slots64 { .. }));
        assert_eq!(dense.get(-3), None);
        assert_eq!(dense.get(-2), Some(r0));
        assert_eq!(dense.get(-1), None);
        assert_eq!(dense.get(0), Some(r1));
        assert_eq!(dense.get(1), None);
        assert_eq!(dense.get(2), None);
        assert_eq!(dense.get(3), Some(r2));
        assert_eq!(dense.get(4), None);
        assert_eq!(dense.get(i64::MIN), None);
        assert_eq!(dense.get(i64::MAX), None);

        // 2 entries => map_bytes(2) = 8 * 17 = 136 B.
        // span = 18: 18 * 4 = 72 <= 136 (Slots), 18 * 8 = 144 > 136 (Map for wide rows).
        let narrow_border = Positions::from_pairs(&[(0, 1), (17, 2)]).unwrap();
        assert!(matches!(narrow_border, Positions::Slots { .. }));
        let wide_border = Positions::from_pairs(&[(0, r0), (17, r1)]).unwrap();
        assert!(matches!(wide_border, Positions::Map(_)));
        assert_eq!(wide_border.get(0), Some(r0));
        assert_eq!(wide_border.get(17), Some(r1));
    }

    #[tokio::test]
    async fn dense_lance_index_uses_the_width_of_the_actual_row_ids() {
        use super::{Dataset, Int64Array, NodeRows, RecordBatch};
        use arrow::record_batch::RecordBatchIterator;
        use lance::dataset::WriteParams;
        use std::sync::Arc;

        let nodes = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from_iter_values(0..8)) as super::ArrayRef,
        )])
        .unwrap();
        for (fragments, stable) in [(1, false), (4, false), (4, true)] {
            let dir = tempfile::tempdir().unwrap();
            let reader = RecordBatchIterator::new([Ok(nodes.clone())], nodes.schema());
            let params = WriteParams {
                max_rows_per_file: nodes.num_rows() / fragments,
                enable_stable_row_ids: stable,
                ..Default::default()
            };
            let dataset = Dataset::write(
                reader,
                dir.path().join("nodes.lance").to_str().unwrap(),
                Some(params),
            )
            .await
            .unwrap();
            assert_eq!(dataset.get_fragments().len(), fragments);
            let rows = NodeRows::from_lance(Arc::new(dataset), "id")
                .await
                .unwrap()
                .unwrap();
            if fragments == 1 || stable {
                assert_eq!(rows.position(7), Some(7));
                assert!(matches!(rows.positions, Positions::Slots { .. }));
            } else {
                assert_eq!(rows.position(7), Some((3_u64 << 32) | 1));
                assert!(matches!(rows.positions, Positions::Slots64 { .. }));
            }
        }
    }

    #[test]
    fn resolve_chunk_compacts_slots64_with_nonzero_start() {
        use super::{MemoryTable, NodeRows, TableData};
        use arrow::datatypes::{DataType, Field, Schema};
        use std::sync::Arc;

        let r0 = 1u64 << 32;
        let r1 = (2u64 << 32) | 5;
        let r2 = (3u64 << 32) | 9;
        let positions = Positions::from_pairs(&[(-2, r0), (0, r1), (3, r2)]).unwrap();
        assert!(matches!(positions, Positions::Slots64 { .. }));

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let node_rows = NodeRows {
            positions,
            count: 3,
            data: TableData::Memory(MemoryTable::from_batches(vec![])),
            schema,
            id_index: 0,
            fetched_cells: std::sync::atomic::AtomicUsize::new(0),
        };

        // Prefix entries [0..2] must stay untouched when start = 2.
        let mut rows = vec![10, 11, 20, 21, 22, 23, 24, 25, 26, 27, 28];
        let mut neighbors = vec![99, 100, -3, -2, -1, 0, 0, 4, i64::MIN, i64::MAX, 3];
        let mut target_positions = vec![777];
        node_rows.resolve_chunk::<false>(
            &mut rows,
            &mut neighbors,
            &mut vec![],
            &mut target_positions,
            2,
        );

        assert_eq!(rows, vec![10, 11, 21, 23, 24, 28]);
        assert_eq!(neighbors, vec![99, 100, -2, 0, 0, 3]);
        assert_eq!(target_positions, vec![777, r0, r1, r1, r2]);
    }

    #[test]
    fn resolve_chunk_compacts_edge_rows_across_layouts() {
        use super::{MemoryTable, NodeRows, TableData};
        use arrow::datatypes::{DataType, Field, Schema};
        use std::sync::Arc;

        let cases = [
            // Slots (compact u32 row offsets, small key span)
            vec![(0, 10u64), (2, 20u64), (5, 30u64)],
            // Slots64 (wide u64 row addresses, small key span)
            vec![
                (0, 1u64 << 32),
                (2, (2u64 << 32) | 5),
                (5, (3u64 << 32) | 9),
            ],
            // Map (huge key span)
            vec![(0, 100u64), (2, 200u64), (100_000_000, 300u64)],
        ];
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));

        for (case_idx, pairs) in cases.into_iter().enumerate() {
            let last_key = pairs[2].0;
            let positions = Positions::from_pairs(&pairs).unwrap();
            let node_rows = NodeRows {
                positions,
                count: 3,
                data: TableData::Memory(MemoryTable::from_batches(vec![])),
                schema: schema.clone(),
                id_index: 0,
                fetched_cells: std::sync::atomic::AtomicUsize::new(0),
            };
            let mut rows = vec![10, 11, 20, 21, 22, 23, 24, 25];
            let mut neighbors = vec![99, 100, -1, 0, 2, 2, 999_999, last_key];
            let mut edge_rows = vec![1, 2, 30, 40, 50, 51, 60, 70];
            let mut target_positions = vec![777];

            node_rows.resolve_chunk::<true>(
                &mut rows,
                &mut neighbors,
                &mut edge_rows,
                &mut target_positions,
                2,
            );

            assert_eq!(rows, vec![10, 11, 21, 22, 23, 25], "case {case_idx}");
            assert_eq!(
                neighbors,
                vec![99, 100, 0, 2, 2, last_key],
                "case {case_idx}"
            );
            assert_eq!(edge_rows, vec![1, 2, 40, 50, 51, 70], "case {case_idx}");
            assert_eq!(
                target_positions,
                vec![777, pairs[0].1, pairs[1].1, pairs[1].1, pairs[2].1],
                "case {case_idx}"
            );
        }
    }
}

/// Rows of one node table, addressable by node id, for the fused target lookup.
pub struct NodeRows {
    /// Node id -> Lance row id, or row index into the in-memory batch.
    positions: Positions,
    count: usize,
    data: TableData,
    pub(super) schema: SchemaRef,
    /// Index of the id column in `schema`; its values are reconstructed, never fetched.
    pub(super) id_index: usize,
    #[cfg(test)]
    pub(super) fetched_cells: std::sync::atomic::AtomicUsize,
}

/// One or more Arrow batches addressed by flat row index (`0..num_rows`), without
/// copying multi-chunk tables into a single contiguous batch.
struct MemoryTable {
    batches: Vec<RecordBatch>,
    /// Starting row index of each non-empty batch in `batches`.
    starts: Vec<u64>,
    num_rows: usize,
}

impl MemoryTable {
    fn from_batch(batch: RecordBatch) -> Self {
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            Self {
                batches: Vec::new(),
                starts: Vec::new(),
                num_rows: 0,
            }
        } else {
            Self {
                batches: vec![batch],
                starts: vec![0],
                num_rows,
            }
        }
    }

    fn from_batches(batches: Vec<RecordBatch>) -> Self {
        let mut non_empty = Vec::with_capacity(batches.len());
        let mut starts = Vec::with_capacity(batches.len());
        let mut offset = 0u64;
        for batch in batches {
            let rows = batch.num_rows();
            if rows > 0 {
                starts.push(offset);
                offset += rows as u64;
                non_empty.push(batch);
            }
        }
        Self {
            batches: non_empty,
            starts,
            num_rows: offset as usize,
        }
    }

    fn take(&self, positions: &[u64], columns: &[usize]) -> Result<Vec<ArrayRef>> {
        if let [batch] = self.batches.as_slice() {
            let indices = UInt64Array::from(positions.to_vec());
            return columns
                .iter()
                .map(|&c| take(batch.column(c).as_ref(), &indices, None))
                .collect::<std::result::Result<_, _>>()
                .map_err(|e| exec_error(format!("Failed to take rows: {}", e)));
        }
        let mut indices = Vec::with_capacity(positions.len());
        let total = self.num_rows as u64;
        for &pos in positions {
            if pos >= total {
                return Err(exec_error(format!(
                    "Row position {} out of bounds for {} rows",
                    pos, total
                )));
            }
            let chunk = self.starts.partition_point(|&s| s <= pos) - 1;
            let local = (pos - self.starts[chunk]) as usize;
            indices.push((chunk, local));
        }
        columns
            .iter()
            .map(|&c| {
                let arrays: Vec<&dyn Array> =
                    self.batches.iter().map(|b| b.column(c).as_ref()).collect();
                interleave(&arrays, &indices)
            })
            .collect::<std::result::Result<_, _>>()
            .map_err(|e| exec_error(format!("Failed to take rows: {}", e)))
    }
}

/// A table whose rows are fetched by position.
enum TableData {
    /// Pinned dataset; positions are Lance row ids (node tables) or row addresses
    /// (relationship tables), which stay valid for this version.
    Lance(Arc<Dataset>),
    Memory(MemoryTable),
}

impl TableData {
    /// Fetch `columns` (ascending schema indices) of the rows at `positions`, in
    /// row order with duplicates kept. Lance positions are row addresses when
    /// `addresses` is set, row ids otherwise.
    async fn take(
        &self,
        schema: &Schema,
        positions: &[u64],
        columns: &[usize],
        addresses: bool,
    ) -> Result<Vec<ArrayRef>> {
        if columns.is_empty() {
            return Ok(vec![]);
        }
        if positions.is_empty() {
            return Ok(columns
                .iter()
                .map(|&c| new_empty_array(schema.field(c).data_type()))
                .collect());
        }
        let take_error = |e: lance::Error| exec_error(format!("Failed to take rows: {}", e));
        match self {
            Self::Lance(dataset) => {
                let names = columns.iter().map(|&c| schema.field(c).name());
                // Lance returns projected columns in schema order, which `columns` follows.
                let projection = ProjectionRequest::from_columns(names, dataset.schema());
                let batch = if addresses {
                    let plan = projection
                        .into_projection_plan(dataset.clone())
                        .map_err(take_error)?;
                    lance::dataset::TakeBuilder::try_new_from_addresses(
                        dataset.clone(),
                        positions.to_vec(),
                        Arc::new(plan),
                    )
                    .map_err(take_error)?
                    .execute()
                    .await
                } else {
                    dataset.take_rows(positions, projection).await
                }
                .map_err(take_error)?;
                Ok(batch.columns().to_vec())
            }
            Self::Memory(table) => table.take(positions, columns),
        }
    }
}

impl NodeRows {
    /// Index a Lance node table by scanning only its id column with row ids.
    ///
    /// Returns `None` when ids are not integers or are not unique: a duplicate id
    /// matches several rows in the join, which a single position cannot reproduce.
    pub async fn from_lance(dataset: Arc<Dataset>, id_column: &str) -> Result<Option<Self>> {
        let mut scratch = Vec::new();
        Self::from_lance_with_scratch(dataset, id_column, &mut scratch).await
    }

    /// Like [`Self::from_lance`], reusing `pairs` across node labels to avoid allocator churn.
    pub(crate) async fn from_lance_with_scratch(
        dataset: Arc<Dataset>,
        id_column: &str,
        pairs: &mut Vec<(i64, u64)>,
    ) -> Result<Option<Self>> {
        let schema: SchemaRef = Arc::new(Schema::from(dataset.schema()));
        let Some((id_index, id_name)) = supported_id_column(&schema, id_column) else {
            return Ok(None);
        };
        let lance_err = |e: lance::Error| exec_error(format!("Failed to scan node ids: {}", e));
        let mut scanner = dataset.scan();
        scanner.project(&[id_name.as_str()]).map_err(lance_err)?;
        scanner.with_row_id();
        let expected = dataset.count_rows(None).await.unwrap_or(0);
        let mut stream = scanner.try_into_stream().await.map_err(lance_err)?;
        pairs.clear();
        if pairs.capacity() < expected {
            pairs.reserve_exact(expected - pairs.len());
        }
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(lance_err)?;
            let ids = int64_column(&batch, &id_name)?;
            let row_ids = batch
                .column_by_name(lance::dataset::ROW_ID)
                .ok_or_else(|| exec_error("Node scan returned no row ids".to_string()))?
                .as_primitive::<arrow::datatypes::UInt64Type>();
            for i in 0..ids.len() {
                if ids.is_valid(i) {
                    pairs.push((ids.value(i), row_ids.value(i)));
                }
            }
        }
        let count = pairs.len();
        let Some(positions) = Positions::from_pairs(pairs) else {
            return Ok(None);
        };
        Ok(Some(Self {
            positions,
            count,
            data: TableData::Lance(dataset),
            schema,
            id_index,
            #[cfg(test)]
            fetched_cells: std::sync::atomic::AtomicUsize::new(0),
        }))
    }

    /// Index an in-memory node table. Same `None` rules as [`Self::from_lance`].
    pub fn from_batch(batch: RecordBatch, id_column: &str) -> Result<Option<Self>> {
        let schema = batch.schema();
        Self::from_batches(schema, vec![batch], id_column)
    }

    /// Index an in-memory node table split across batches without concatenating them.
    pub fn from_batches(
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
        id_column: &str,
    ) -> Result<Option<Self>> {
        let Some((id_index, id_name)) = supported_id_column(&schema, id_column) else {
            return Ok(None);
        };
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        let (mut min, mut max) = (i64::MAX, i64::MIN);
        let mut count = 0usize;
        for batch in &batches {
            let ids = int64_column(batch, &id_name)?;
            for i in 0..ids.len() {
                if ids.is_valid(i) {
                    let id = ids.value(i);
                    min = min.min(id);
                    max = max.max(id);
                    count += 1;
                }
            }
        }
        let narrow = (total_rows as u64) < u64::from(u32::MAX);
        let positions = if narrow {
            if let Some(span) = slots_span(min, max, count, std::mem::size_of::<u32>()) {
                let mut rows = vec![u32::MAX; span];
                let mut offset = 0u64;
                for batch in &batches {
                    let ids = int64_column(batch, &id_name)?;
                    for i in 0..ids.len() {
                        if ids.is_valid(i) {
                            let slot = &mut rows[ids.value(i).abs_diff(min) as usize];
                            if *slot != u32::MAX {
                                return Ok(None);
                            }
                            *slot = (offset + i as u64) as u32;
                        }
                    }
                    offset += batch.num_rows() as u64;
                }
                Positions::Slots { min, rows }
            } else {
                let mut map = FastMap::with_capacity_and_hasher(count, Default::default());
                let mut offset = 0u64;
                for batch in &batches {
                    let ids = int64_column(batch, &id_name)?;
                    if !insert_unique(&mut map, &ids, |i| offset + i as u64) {
                        return Ok(None);
                    }
                    offset += batch.num_rows() as u64;
                }
                Positions::Map(map)
            }
        } else {
            let mut map = FastMap::with_capacity_and_hasher(count, Default::default());
            let mut offset = 0u64;
            for batch in &batches {
                let ids = int64_column(batch, &id_name)?;
                if !insert_unique(&mut map, &ids, |i| offset + i as u64) {
                    return Ok(None);
                }
                offset += batch.num_rows() as u64;
            }
            Positions::Map(map)
        };
        Ok(Some(Self {
            positions,
            count,
            schema,
            data: TableData::Memory(MemoryTable::from_batches(batches)),
            id_index,
            #[cfg(test)]
            fetched_cells: std::sync::atomic::AtomicUsize::new(0),
        }))
    }

    pub fn num_rows(&self) -> usize {
        self.count
    }

    pub(crate) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// The id column's name.
    pub(crate) fn id_name(&self) -> &str {
        self.schema.field(self.id_index).name()
    }

    pub(crate) fn in_memory(&self) -> bool {
        matches!(self.data, TableData::Memory(_))
    }

    #[inline(always)]
    pub(crate) fn position(&self, id: i64) -> Option<u64> {
        self.positions.get(id)
    }

    /// Resolve target positions for `neighbors[start..]`, compacting `rows`, `neighbors`,
    /// and (when `ROWS`) `edge_rows` in place if any neighbor is absent from this node table.
    ///
    /// Dispatches on [`Positions`] once per chunk rather than per edge.
    pub(super) fn resolve_chunk<const ROWS: bool>(
        &self,
        rows: &mut Vec<u32>,
        neighbors: &mut Vec<i64>,
        edge_rows: &mut Vec<u64>,
        target_positions: &mut Vec<u64>,
        start: usize,
    ) {
        let len = neighbors.len();
        target_positions.reserve(len - start);
        let mut write = start;
        match &self.positions {
            Positions::Map(map) => {
                for read in start..len {
                    let id = neighbors[read];
                    if let Some(&pos) = map.get(&id) {
                        if write != read {
                            rows[write] = rows[read];
                            neighbors[write] = id;
                            if ROWS {
                                edge_rows[write] = edge_rows[read];
                            }
                        }
                        target_positions.push(pos);
                        write += 1;
                    }
                }
            }
            Positions::Slots { min, rows: slots } => {
                let min = *min;
                let max_idx = slots.len() as u64;
                for read in start..len {
                    let id = neighbors[read];
                    if id >= min {
                        let idx = id.abs_diff(min);
                        if idx < max_idx {
                            let pos = slots[idx as usize];
                            if pos != u32::MAX {
                                if write != read {
                                    rows[write] = rows[read];
                                    neighbors[write] = id;
                                    if ROWS {
                                        edge_rows[write] = edge_rows[read];
                                    }
                                }
                                target_positions.push(u64::from(pos));
                                write += 1;
                            }
                        }
                    }
                }
            }
            Positions::Slots64 { min, rows: slots } => {
                let min = *min;
                let max_idx = slots.len() as u64;
                for read in start..len {
                    let id = neighbors[read];
                    if id >= min {
                        let idx = id.abs_diff(min);
                        if idx < max_idx {
                            let pos = slots[idx as usize];
                            if pos != u64::MAX {
                                if write != read {
                                    rows[write] = rows[read];
                                    neighbors[write] = id;
                                    if ROWS {
                                        edge_rows[write] = edge_rows[read];
                                    }
                                }
                                target_positions.push(pos);
                                write += 1;
                            }
                        }
                    }
                }
            }
        }
        rows.truncate(write);
        neighbors.truncate(write);
        if ROWS {
            edge_rows.truncate(write);
        }
    }

    /// Fetch `columns` (ascending schema indices) of the rows at `positions`, in
    /// row order with duplicates kept. Returns one array per requested column.
    pub(super) async fn take(&self, positions: &[u64], columns: &[usize]) -> Result<Vec<ArrayRef>> {
        #[cfg(test)]
        if !columns.is_empty() {
            self.fetched_cells.fetch_add(
                positions.len() * columns.len(),
                std::sync::atomic::Ordering::Relaxed,
            );
        }
        self.data
            .take(&self.schema, positions, columns, false)
            .await
    }

    /// `columns` (ascending schema indices) of every row, from one sequential read.
    /// `None` for an in-memory table, which already gathers without I/O, or when the
    /// scanned columns plus row-id map would exceed [`TARGET_SCAN_BYTES`].
    pub(super) async fn scan_columns(&self, columns: &[usize]) -> Result<Option<TargetColumns>> {
        let TableData::Lance(dataset) = &self.data else {
            return Ok(None);
        };
        // Row-id map alone is ~16 bytes per entry; skip the scan early if that exceeds budget.
        let est_index_bytes = self.num_rows().saturating_mul(16);
        if est_index_bytes > TARGET_SCAN_BYTES {
            return Ok(None);
        }
        let scan_error = |e: lance::Error| exec_error(format!("Failed to scan nodes: {}", e));
        let names: Vec<&str> = columns
            .iter()
            .map(|&c| self.schema.field(c).name().as_str())
            .collect();
        let mut scanner = dataset.scan();
        scanner.project(&names).map_err(scan_error)?;
        scanner.with_row_id();
        let mut stream = scanner.try_into_stream().await.map_err(scan_error)?;
        let mut index: FastMap<u64, (u32, u32)> =
            FastMap::with_capacity_and_hasher(self.num_rows(), Default::default());
        let mut parts: Vec<Vec<ArrayRef>> = vec![Vec::new(); columns.len()];
        let mut bytes = est_index_bytes;
        let mut chunk_idx = 0usize;
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(scan_error)?;
            if batch.num_rows() == 0 {
                continue;
            }
            let Ok(chunk) = u32::try_from(chunk_idx) else {
                return Ok(None);
            };
            let row_ids = batch
                .column_by_name(lance::dataset::ROW_ID)
                .ok_or_else(|| exec_error("Node scan returned no row ids".into()))?
                .as_primitive::<arrow::datatypes::UInt64Type>();
            for (local, &row_id) in row_ids.values().iter().enumerate() {
                let Ok(local) = u32::try_from(local) else {
                    return Ok(None);
                };
                index.insert(row_id, (chunk, local));
            }
            for (part, name) in parts.iter_mut().zip(&names) {
                let col = batch
                    .column_by_name(name)
                    .cloned()
                    .ok_or_else(|| exec_error("Node scan lost a column".into()))?;
                bytes = bytes.saturating_add(col.get_array_memory_size());
                if bytes > TARGET_SCAN_BYTES {
                    return Ok(None);
                }
                part.push(col);
            }
            chunk_idx += 1;
            cooperative_yield().await;
        }
        let arrays = columns.iter().copied().zip(parts).collect();
        Ok(Some(TargetColumns {
            schema: self.schema.clone(),
            index,
            columns: arrays,
        }))
    }
}

/// Byte budget for one adaptive [`TargetColumns`] scan, matching [`EDGE_SCAN_BYTES`].
/// Past it, chunks fall back to per-batch `take_rows` instead of caching whole columns.
const TARGET_SCAN_BYTES: usize = EDGE_SCAN_BYTES as usize;

/// A target table's columns read once, sequentially, for a hop that fetches a large
/// share of it; later fetches gather from memory instead of reading pages again.
pub(super) struct TargetColumns {
    schema: SchemaRef,
    /// Lance row id -> `(chunk index, row offset in chunk)`.
    index: FastMap<u64, (u32, u32)>,
    /// Schema index -> column chunks kept as read (no `concat` copy).
    columns: Vec<(usize, Vec<ArrayRef>)>,
}

impl TargetColumns {
    /// Same contract as [`NodeRows::take`], for columns this read covers.
    pub(super) fn take(&self, positions: &[u64], columns: &[usize]) -> Result<Vec<ArrayRef>> {
        if positions.is_empty() {
            return Ok(columns
                .iter()
                .map(|&c| new_empty_array(self.schema.field(c).data_type()))
                .collect());
        }
        let single_chunk = self
            .columns
            .first()
            .is_some_and(|(_, chunks)| chunks.len() == 1);
        if single_chunk {
            let indices = positions
                .iter()
                .map(|p| self.index.get(p).map(|&(_, local)| u64::from(local)))
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| exec_error("Node row missing from its own snapshot".into()))?;
            let indices = UInt64Array::from(indices);
            return columns
                .iter()
                .map(|c| {
                    let (_, chunks) = self
                        .columns
                        .iter()
                        .find(|(column, _)| column == c)
                        .ok_or_else(|| exec_error("Target column was not read".into()))?;
                    take(chunks[0].as_ref(), &indices, None)
                        .map_err(|e| exec_error(format!("Failed to take rows: {}", e)))
                })
                .collect();
        }
        let indices = positions
            .iter()
            .map(|p| {
                self.index
                    .get(p)
                    .map(|&(chunk, local)| (chunk as usize, local as usize))
            })
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| exec_error("Node row missing from its own snapshot".into()))?;
        columns
            .iter()
            .map(|c| {
                let (_, chunks) = self
                    .columns
                    .iter()
                    .find(|(column, _)| column == c)
                    .ok_or_else(|| exec_error("Target column was not read".into()))?;
                let refs: Vec<&dyn Array> = chunks.iter().map(|a| a.as_ref()).collect();
                interleave(&refs, &indices)
                    .map_err(|e| exec_error(format!("Failed to take rows: {}", e)))
            })
            .collect()
    }
}

/// Shared by an operator's partitions: target rows fetched so far, and the target
/// columns once that count made one sequential read worthwhile. `None` once set
/// means the table is in memory and gathers directly.
#[derive(Default)]
pub(super) struct TargetScanState(pub(super) AdaptiveOnce<Option<Arc<TargetColumns>>>);

impl fmt::Debug for TargetScanState {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("TargetScanState")
            .field("scanned", &self.0.get().is_some_and(Option::is_some))
            .finish()
    }
}

/// Switch from fetching target columns per chunk to one read of the needed columns
/// once the fetched target rows pass 1/`TARGET_SCAN_FRACTION` of the node table and
/// one batch (a scan's setup outweighs one small take), as
/// [`EDGE_MASK_FRACTION`] does for relationship filters. The read columns stay in
/// memory for the rest of the query.
// shortcut: fixed share and no memory budget (the engine sets no DataFusion memory pool); add a reservation and fall back to per-chunk fetches if one is configured.
const TARGET_SCAN_FRACTION: u64 = 8;

/// Fetched rows of `rows` after which [`TargetScanState::read_once`] reads the columns
/// whole. Fetching at most one batch makes at most one take: never worth a scan.
pub(super) fn read_once_after(rows: &NodeRows, batch_size: usize) -> u64 {
    (rows.num_rows() as u64 / TARGET_SCAN_FRACTION).max(batch_size as u64 + 1)
}

impl TargetScanState {
    pub(super) async fn read_once(
        &self,
        rows: &NodeRows,
        columns: &[usize],
        fetched: u64,
        scan_after: u64,
    ) -> datafusion::common::Result<Option<Arc<TargetColumns>>> {
        if self.0.should_build(fetched, scan_after) {
            self.0
                .get_or_try_init(|| async {
                    let cols = rows
                        .scan_columns(columns)
                        .await
                        .map_err(|e| datafusion::common::DataFusionError::External(Box::new(e)))?;
                    Ok::<_, datafusion::common::DataFusionError>(cols.map(Arc::new))
                })
                .await?;
        }
        Ok(self.0.get().cloned().flatten())
    }
}

/// Fetch a target's columns from the read-once columns when present, else by row id.
pub(super) async fn take_target(
    target: &TargetLookup,
    scanned: Option<&TargetColumns>,
    positions: &[u64],
    columns: &[usize],
) -> datafusion::common::Result<Vec<ArrayRef>> {
    match scanned {
        Some(scanned) if !columns.is_empty() => scanned.take(positions, columns),
        _ => target.rows.take(positions, columns).await,
    }
    .map_err(|e| datafusion::common::DataFusionError::External(Box::new(e)))
}

// Summary only, for the same reason as `Adjacency`.
impl fmt::Debug for NodeRows {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("NodeRows")
            .field("rows", &self.count)
            .finish()
    }
}

/// Index and actual name of the id column, if it exists (case-insensitively) with a supported type.
fn supported_id_column(schema: &Schema, id_column: &str) -> Option<(usize, String)> {
    schema
        .fields()
        .iter()
        .enumerate()
        .find(|(_, f)| f.name().eq_ignore_ascii_case(id_column))
        .filter(|(_, f)| is_supported_id_type(f.data_type()))
        .map(|(i, f)| (i, f.name().clone()))
}

/// Insert non-null ids; false if any id repeats.
fn insert_unique(
    positions: &mut FastMap<i64, u64>,
    ids: &Int64Array,
    position_of: impl Fn(usize) -> u64,
) -> bool {
    for i in 0..ids.len() {
        if ids.is_valid(i) && positions.insert(ids.value(i), position_of(i)).is_some() {
            return false;
        }
    }
    true
}

/// Rows of one relationship table, fetched by the edge rows an [`Adjacency`] stores.
/// Must be the same snapshot the adjacency describes.
pub struct EdgeRows {
    data: TableData,
    schema: SchemaRef,
    #[cfg(test)]
    pub(super) takes: std::sync::atomic::AtomicUsize,
}

impl EdgeRows {
    /// Rows of a pinned Lance dataset, by row address.
    pub fn from_lance(dataset: Arc<Dataset>) -> Self {
        Self {
            #[cfg(test)]
            takes: Default::default(),
            schema: Arc::new(Schema::from(dataset.schema())),
            data: TableData::Lance(dataset),
        }
    }

    /// Rows of an in-memory table, by row index.
    pub fn from_batch(batch: RecordBatch) -> Self {
        Self {
            #[cfg(test)]
            takes: Default::default(),
            schema: batch.schema(),
            data: TableData::Memory(MemoryTable::from_batch(batch)),
        }
    }

    /// Rows of an in-memory table split across batches without concatenating them.
    pub fn from_batches(schema: SchemaRef, batches: Vec<RecordBatch>) -> Self {
        Self {
            #[cfg(test)]
            takes: Default::default(),
            schema,
            data: TableData::Memory(MemoryTable::from_batches(batches)),
        }
    }
}

impl EdgeRows {
    pub(super) fn in_memory(&self) -> bool {
        matches!(self.data, TableData::Memory(_))
    }

    pub(crate) fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    /// Every row, with a [`ROW_ADDR`] column holding the position [`Adjacency`] stores
    /// for it (row address on Lance, row index in memory), so a full read and a CSR walk
    /// name each edge the same way.
    pub(crate) async fn read_all(&self) -> Result<RecordBatch> {
        let (batch, addresses): (RecordBatch, ArrayRef) = match &self.data {
            TableData::Memory(table) => {
                let batch = match table.batches.as_slice() {
                    [] => RecordBatch::new_empty(self.schema.clone()),
                    [single] => single.clone(),
                    many => arrow::compute::concat_batches(&self.schema, many)
                        .map_err(|e| exec_error(e.to_string()))?,
                };
                let addresses = Arc::new(arrow::array::UInt64Array::from_iter_values(
                    0..batch.num_rows() as u64,
                ));
                (batch, addresses)
            }
            TableData::Lance(dataset) => {
                let scan_error =
                    |e: lance::Error| exec_error(format!("Failed to scan edges: {}", e));
                let mut scanner = dataset.scan();
                scanner.with_row_address();
                let mut stream = scanner.try_into_stream().await.map_err(scan_error)?;
                let mut read = Vec::new();
                while let Some(batch) = stream.next().await {
                    read.push(batch.map_err(scan_error)?);
                    cooperative_yield().await;
                }
                let schema = read.first().map_or_else(
                    || {
                        let mut fields: Vec<Field> = self
                            .schema
                            .fields()
                            .iter()
                            .map(|f| f.as_ref().clone())
                            .collect();
                        fields.push(Field::new(ROW_ADDR, DataType::UInt64, true));
                        Arc::new(Schema::new(fields))
                    },
                    |b| b.schema(),
                );
                let read = arrow::compute::concat_batches(&schema, &read)
                    .map_err(|e| exec_error(e.to_string()))?;
                let index = read
                    .schema()
                    .index_of(ROW_ADDR)
                    .map_err(|e| exec_error(e.to_string()))?;
                let addresses = read.column(index).clone();
                let mut columns = read.columns().to_vec();
                columns.remove(index);
                let batch = RecordBatch::try_new(self.schema.clone(), columns)
                    .map_err(|e| exec_error(e.to_string()))?;
                (batch, addresses)
            }
        };
        let mut fields: Vec<Field> = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect();
        fields.push(Field::new(ROW_ADDR, DataType::UInt64, false));
        let mut columns = batch.columns().to_vec();
        columns.push(addresses);
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .map_err(|e| exec_error(e.to_string()))
    }

    pub(crate) async fn take(&self, rows: &[u64], columns: &[usize]) -> Result<Vec<ArrayRef>> {
        #[cfg(test)]
        if !rows.is_empty() && !columns.is_empty() {
            self.takes
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        self.data.take(&self.schema, rows, columns, true).await
    }

    /// The rows passing `filter`, from one sequential read of its columns.
    pub(super) async fn mask(&self, filter: &CompiledFilter) -> Result<EdgeMask> {
        let mut mask = EdgeMask::default();
        let df_error = |e: datafusion::common::DataFusionError| exec_error(e.to_string());
        match &self.data {
            TableData::Memory(table) => {
                for (batch, &start) in table.batches.iter().zip(&table.starts) {
                    let columns = filter.columns.iter().map(|&c| batch.column(c).clone());
                    let keep = filter.keep(columns.collect()).map_err(df_error)?;
                    mask.extend(
                        keep.iter()
                            .enumerate()
                            .filter(|(_, &k)| k)
                            .map(|(i, _)| start + i as u64),
                    );
                }
            }
            TableData::Lance(dataset) => {
                let scan_error =
                    |e: lance::Error| exec_error(format!("Failed to scan edges: {}", e));
                let names: Vec<&str> = filter
                    .schema
                    .fields()
                    .iter()
                    .map(|f| f.name().as_str())
                    .collect();
                let mut scanner = dataset.scan();
                scanner.project(&names).map_err(scan_error)?;
                scanner.with_row_address();
                let mut stream = scanner.try_into_stream().await.map_err(scan_error)?;
                while let Some(batch) = stream.next().await {
                    let batch = batch.map_err(scan_error)?;
                    let columns = names
                        .iter()
                        .map(|n| batch.column_by_name(n).cloned())
                        .collect::<Option<Vec<_>>>()
                        .ok_or_else(|| exec_error("Edge scan lost a filter column".into()))?;
                    let addresses = batch
                        .column_by_name(ROW_ADDR)
                        .ok_or_else(|| exec_error("Edge scan returned no row addresses".into()))?
                        .as_primitive::<arrow::datatypes::UInt64Type>()
                        .clone();
                    let keep = filter.keep(columns).map_err(df_error)?;
                    mask.extend(
                        keep.iter()
                            .zip(addresses.values())
                            .filter(|(&k, _)| k)
                            .map(|(_, &a)| a),
                    );
                    cooperative_yield().await;
                }
            }
        }
        Ok(mask)
    }

    /// Read one orderable column whole into a row-address -> value map (skipping nulls).
    pub(crate) async fn order_values(
        &self,
        column: usize,
        extract: impl Fn(&ArrayRef) -> Option<Vec<Option<i64>>>,
    ) -> Result<HashMap<u64, i64, ahash::RandomState>> {
        let mut map = HashMap::default();
        match &self.data {
            TableData::Memory(table) => {
                for (batch, &start) in table.batches.iter().zip(&table.starts) {
                    let values = extract(batch.column(column))
                        .ok_or_else(|| exec_error("Unsupported step order column type".into()))?;
                    for (i, val) in values.into_iter().enumerate() {
                        if let Some(v) = val {
                            map.insert(start + i as u64, v);
                        }
                    }
                }
            }
            TableData::Lance(dataset) => {
                let scan_error =
                    |e: lance::Error| exec_error(format!("Failed to scan edges: {}", e));
                let name = self.schema.field(column).name().as_str();
                let mut scanner = dataset.scan();
                scanner.project(&[name]).map_err(scan_error)?;
                scanner.with_row_address();
                let mut stream = scanner.try_into_stream().await.map_err(scan_error)?;
                while let Some(batch) = stream.next().await {
                    let batch = batch.map_err(scan_error)?;
                    let arr = batch
                        .column_by_name(name)
                        .ok_or_else(|| exec_error("Edge scan lost order column".into()))?
                        .clone();
                    let addresses = batch
                        .column_by_name(ROW_ADDR)
                        .ok_or_else(|| exec_error("Edge scan returned no row addresses".into()))?
                        .as_primitive::<arrow::datatypes::UInt64Type>()
                        .clone();
                    let values = extract(&arr)
                        .ok_or_else(|| exec_error("Unsupported step order column type".into()))?;
                    for (addr, val) in addresses.values().iter().zip(values) {
                        if let Some(v) = val {
                            map.insert(*addr, v);
                        }
                    }
                    cooperative_yield().await;
                }
            }
        }
        Ok(map)
    }

    /// `columns` (schema indices) of every row, from one sequential read. `None` when
    /// gathering per chunk is the better plan: an in-memory table, a column that is
    /// not fixed-width, or a read over [`EDGE_SCAN_BYTES`].
    pub(super) async fn scan_columns(&self, columns: &[usize]) -> Result<Option<EdgeColumns>> {
        let TableData::Lance(dataset) = &self.data else {
            return Ok(None);
        };
        let scan_error = |e: lance::Error| exec_error(format!("Failed to scan edges: {}", e));
        let fields = columns.iter().map(|&c| self.schema.field(c));
        let Some(width) = fields
            .map(|f| f.data_type().primitive_width())
            .sum::<Option<usize>>()
        else {
            return Ok(None);
        };
        let rows = dataset.count_rows(None).await.map_err(scan_error)?;
        if (rows as u64).saturating_mul(width as u64) > EDGE_SCAN_BYTES {
            return Ok(None);
        }
        let names: Vec<&str> = columns
            .iter()
            .map(|&c| self.schema.field(c).name().as_str())
            .collect();
        let mut scanner = dataset.scan();
        scanner.project(&names).map_err(scan_error)?;
        scanner.with_row_address();
        let mut stream = scanner.try_into_stream().await.map_err(scan_error)?;
        let mut read = EdgeColumns::default();
        let mut parts: Vec<Vec<ArrayRef>> = vec![Vec::new(); columns.len()];
        let mut position = 0_u32;
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(scan_error)?;
            let addresses = batch
                .column_by_name(ROW_ADDR)
                .ok_or_else(|| exec_error("Edge scan returned no row addresses".into()))?
                .as_primitive::<arrow::datatypes::UInt64Type>();
            // Within the byte budget, so positions fit `u32`.
            read.extend(addresses.values(), position);
            position += batch.num_rows() as u32;
            for (part, name) in parts.iter_mut().zip(&names) {
                part.push(
                    batch
                        .column_by_name(name)
                        .cloned()
                        .ok_or_else(|| exec_error("Edge scan lost a column".into()))?,
                );
            }
            cooperative_yield().await;
        }
        read.columns = parts
            .iter()
            .zip(columns)
            .map(|(part, &c)| {
                let part: Vec<&dyn Array> = part.iter().map(|a| a.as_ref()).collect();
                if part.is_empty() {
                    Ok(new_empty_array(self.schema.field(c).data_type()))
                } else {
                    arrow::compute::concat(&part).map_err(|e| exec_error(e.to_string()))
                }
            })
            .collect::<Result<_>>()?;
        Ok(Some(read))
    }
}

/// The edge rows that pass a relationship filter: one bitset per fragment id, indexed
/// by the row's offset in it (row index for in-memory input, fragment 0). Indexed by
/// fragment id rather than hashed: it is checked once per expanded edge.
#[derive(Default)]
pub(super) struct EdgeMask {
    fragments: Vec<Vec<u64>>,
}

impl EdgeMask {
    pub(super) fn extend(&mut self, rows: impl Iterator<Item = u64>) {
        for row in rows {
            let (fragment, offset) = ((row >> 32) as usize, row as u32 as usize);
            if self.fragments.len() <= fragment {
                self.fragments.resize_with(fragment + 1, Vec::new);
            }
            let bits = &mut self.fragments[fragment];
            if bits.len() <= offset / 64 {
                bits.resize(offset / 64 + 1, 0);
            }
            bits[offset / 64] |= 1 << (offset % 64);
        }
    }

    #[inline]
    pub(super) fn contains(&self, row: u64) -> bool {
        let offset = row as u32 as usize;
        self.fragments
            .get((row >> 32) as usize)
            .and_then(|bits| bits.get(offset / 64))
            .is_some_and(|word| word >> (offset % 64) & 1 == 1)
    }
}

/// Shared by an operator's partitions: edges expanded before the relationship filter
/// ran, and the filter's mask once that count made a full read worthwhile.
#[derive(Default)]
pub(crate) struct EdgeFilterState(pub(super) AdaptiveOnce<Arc<EdgeMask>>);

impl EdgeFilterState {
    /// Count `checked` more edges and, once the count reaches `mask_after`, read
    /// `filter`'s columns whole into a mask. Returns the mask when there is one; the
    /// check that crosses the threshold already uses it.
    pub(super) async fn mask_if_due(
        &self,
        rows: &EdgeRows,
        filter: &CompiledFilter,
        checked: u64,
        mask_after: u64,
    ) -> Result<Option<&Arc<EdgeMask>>> {
        if self.0.should_build(checked, mask_after) {
            self.0
                .get_or_try_init(|| async {
                    Ok::<_, GraphError>(Arc::new(rows.mask(filter).await?))
                })
                .await?;
        }
        Ok(self.0.get())
    }

    /// Which of `edge_rows` pass `filter`: the filter columns of just these rows, until
    /// [`Self::mask_if_due`] switches to the mask.
    pub(crate) async fn keep(
        &self,
        rows: &EdgeRows,
        edge_rows: &[u64],
        filter: &CompiledFilter,
        mask_after: u64,
    ) -> Result<Vec<bool>> {
        let checked = edge_rows.len() as u64;
        if let Some(mask) = self.mask_if_due(rows, filter, checked, mask_after).await? {
            return Ok(edge_rows.iter().map(|&r| mask.contains(r)).collect());
        }
        let columns = rows.take(edge_rows, &filter.columns).await?;
        filter.keep(columns).map_err(|e| exec_error(e.to_string()))
    }
}

/// Shared by an operator's partitions: order values read lazily per row until enough
/// edges have been checked to justify a single sequential scan of the column.
#[derive(Default)]
pub(crate) struct EdgeOrderState(
    pub(super) AdaptiveOnce<Arc<HashMap<u64, i64, ahash::RandomState>>>,
);

impl EdgeOrderState {
    pub(crate) async fn values(
        &self,
        rows: &EdgeRows,
        column: usize,
        edge_rows: &[u64],
        mask_after: u64,
        extract: impl Fn(&ArrayRef) -> Option<Vec<Option<i64>>>,
    ) -> Result<Vec<Option<i64>>> {
        let checked = edge_rows.len() as u64;
        if self.0.should_build(checked, mask_after) {
            self.0
                .get_or_try_init(|| async {
                    Ok::<_, GraphError>(Arc::new(rows.order_values(column, &extract).await?))
                })
                .await?;
        }
        if let Some(map) = self.0.get() {
            return Ok(edge_rows.iter().map(|r| map.get(r).copied()).collect());
        }
        let cols = rows.take(edge_rows, &[column]).await?;
        let arr = cols
            .first()
            .ok_or_else(|| exec_error("Missing step order column".into()))?;
        extract(arr).ok_or_else(|| exec_error("Unsupported step order column type".into()))
    }
}

/// When a named path's [`EdgeFilterState`] switches to a whole-column mask, by the same
/// rule as [`CsrExpandExec`]: never in memory, where each check gathers from loaded
/// arrays; the shared mask only beats scattered Lance reads.
pub(crate) fn mask_after(rows: &EdgeRows, neighbors: &Neighbors) -> u64 {
    if rows.in_memory() {
        u64::MAX
    } else {
        (neighbors.num_edges() / EDGE_MASK_FRACTION).max(1)
    }
}

impl fmt::Debug for EdgeFilterState {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("EdgeFilterState")
            .field("masked", &self.0.get().is_some())
            .finish()
    }
}

impl fmt::Debug for EdgeOrderState {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("EdgeOrderState")
            .field("cached", &self.0.get().is_some())
            .finish()
    }
}

/// For a Lance relationship table, switch from fetching filter columns per expanded
/// edge to one read of the whole column once the expanded edges pass
/// 1/`EDGE_MASK_FRACTION` of the relationship's edges. A batch of scattered rows from
/// a large Lance table touches most of the column's pages, so each batch fetched before
/// the switch costs about one full read. In-memory tables never switch.
// shortcut: fixed share, measured on IC5 (half of a 1.6M-edge table) and IC11; tune if hops in between regress.
pub(super) const EDGE_MASK_FRACTION: u64 = 256;

/// A named relationship's output columns read once, sequentially, for a hop that
/// fetches many of its edges; later chunks gather from memory instead of taking
/// scattered rows. Indexed like [`EdgeMask`], by fragment id then row offset.
#[derive(Default)]
pub(super) struct EdgeColumns {
    /// Per fragment id, by row offset: the row's position in `columns`' arrays
    /// (`u32::MAX` for an offset with no row).
    fragments: Vec<Vec<u32>>,
    /// The read columns, in the order they were asked for.
    columns: Vec<ArrayRef>,
}

impl EdgeColumns {
    /// Record `addresses` as rows `first..` of the read.
    fn extend(&mut self, addresses: &[u64], first: u32) {
        for (&address, position) in addresses.iter().zip(first..) {
            let (fragment, offset) = ((address >> 32) as usize, address as u32 as usize);
            if self.fragments.len() <= fragment {
                self.fragments.resize_with(fragment + 1, Vec::new);
            }
            let positions = &mut self.fragments[fragment];
            if positions.len() <= offset {
                positions.resize(offset + 1, u32::MAX);
            }
            positions[offset] = position;
        }
    }

    /// Same contract as [`EdgeRows::take`], for every column of the read.
    pub(super) fn take(&self, rows: &[u64]) -> Result<Vec<ArrayRef>> {
        let indices = rows
            .iter()
            .map(|&row| {
                self.fragments
                    .get((row >> 32) as usize)
                    .and_then(|positions| positions.get(row as u32 as usize))
                    .copied()
                    .filter(|&position| position != u32::MAX)
            })
            .collect::<Option<Vec<u32>>>()
            .ok_or_else(|| exec_error("Edge row missing from its own snapshot".into()))?;
        let indices = arrow::array::UInt32Array::from(indices);
        self.columns
            .iter()
            .map(|array| {
                take(array.as_ref(), &indices, None)
                    .map_err(|e| exec_error(format!("Failed to take rows: {}", e)))
            })
            .collect()
    }
}

/// Shared by an operator's partitions: edges whose columns were fetched so far, and
/// those columns once that count made one read worthwhile. `None` once set means
/// [`EdgeRows::scan_columns`] declined, and chunks keep fetching their own rows.
#[derive(Default)]
pub(super) struct EdgeScanState(pub(super) AdaptiveOnce<Option<Arc<EdgeColumns>>>);

impl EdgeScanState {
    /// Count `fetched` more edges of `edge`, read its output columns whole once the count
    /// reaches `scan_after`, and return that read when there is one. The fetch that
    /// crosses the threshold already uses the read.
    pub(super) async fn read_once(
        &self,
        edge: &EdgeLookup,
        fetched: u64,
        scan_after: u64,
    ) -> Result<Option<Arc<EdgeColumns>>> {
        if !edge.columns.is_empty() && self.0.should_build(fetched, scan_after) {
            self.0
                .get_or_try_init(|| async {
                    Ok::<_, GraphError>(edge.rows.scan_columns(&edge.columns).await?.map(Arc::new))
                })
                .await?;
        }
        Ok(self.0.get().cloned().flatten())
    }
}

impl fmt::Debug for EdgeScanState {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("EdgeScanState")
            .field("scanned", &self.0.get().is_some_and(Option::is_some))
            .finish()
    }
}

/// The most a read-once of relationship columns may hold in memory. Only fixed-width
/// columns are read whole: a wide value (a string, an embedding, an image) is stored for
/// direct access, where a take is the right read and a whole column may not fit.
// shortcut: fixed budget (the engine sets no DataFusion memory pool); past it every chunk takes its own rows, so read per fragment if hops over larger tables need this.
const EDGE_SCAN_BYTES: u64 = 256 << 20;

// Summary only, for the same reason as `Adjacency`.
impl fmt::Debug for EdgeRows {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("EdgeRows")
            .field("columns", &self.schema.fields().len())
            .finish()
    }
}

/// A named relationship's columns other than its endpoints, fetched from `rows`.
#[derive(Clone)]
pub struct EdgeLookup {
    pub(super) variable: String,
    pub(super) rows: Arc<EdgeRows>,
    /// Endpoint column names, output by the expansion itself.
    pub(super) endpoints: [String; 2],
    /// Output fields, named as the relationship scan would name them (`{variable}__{column}`).
    pub(super) fields: Vec<Field>,
    /// For each output field, its column index in `rows` (ascending).
    pub(super) columns: Vec<usize>,
}

impl EdgeLookup {
    /// Every column of `rows` except `endpoints`, or `None` if `rows` lacks one of
    /// `names` (the relationship columns the planner expects).
    pub fn new(
        variable: &str,
        rows: Arc<EdgeRows>,
        names: &[&str],
        endpoints: [&str; 2],
    ) -> Option<Self> {
        let mut columns: Vec<usize> = names
            .iter()
            .filter(|n| !endpoints.iter().any(|e| e.eq_ignore_ascii_case(n)))
            .map(|n| rows.schema.index_of(n).ok())
            .collect::<Option<_>>()?;
        columns.sort_unstable();
        let fields = columns
            .iter()
            .map(|&c| {
                let f = rows.schema.field(c);
                f.clone().with_name(qualify_column(variable, f.name()))
            })
            .collect();
        Some(Self {
            variable: variable.to_string(),
            rows,
            endpoints: endpoints.map(str::to_string),
            fields,
            columns,
        })
    }

    /// Qualified output name (`k__since`) -> the table's own column name, for every
    /// non-endpoint column, including ones pruned from the output.
    pub(super) fn raw_columns(&self) -> HashMap<String, String> {
        self.rows
            .schema
            .fields()
            .iter()
            .filter(|f| {
                !self
                    .endpoints
                    .iter()
                    .any(|e| e.eq_ignore_ascii_case(f.name()))
            })
            .map(|f| (qualify_column(&self.variable, f.name()), f.name().clone()))
            .collect()
    }

    pub(super) fn compile_filter(
        &self,
        filter: &Expr,
        state: &dyn Session,
    ) -> datafusion::common::Result<CompiledFilter> {
        CompiledFilter::new(filter, &self.raw_columns(), &self.rows.schema, state)
    }

    pub(super) fn describe_columns(&self) -> String {
        let names: Vec<_> = self.fields.iter().map(|f| f.name().as_str()).collect();
        format!("[{}]", names.join(", "))
    }
}

impl fmt::Debug for EdgeLookup {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("EdgeLookup")
            .field("variable", &self.variable)
            .field("columns", &self.describe_columns())
            .finish()
    }
}

/// A fused target lookup: the target variable's columns, fetched from `rows`.
#[derive(Clone)]
pub struct TargetLookup {
    pub variable: String,
    pub rows: Arc<NodeRows>,
    /// Output fields, named as the target scan would name them (`{variable}__{column}`).
    pub(super) fields: Vec<Field>,
    /// For each output field, its column index in `rows` (ascending).
    pub(super) columns: Vec<usize>,
}

/// A moved target or relationship filter compiled for one query: evaluated on just
/// the columns it reads, for the candidate rows of each batch.
#[derive(Debug, Clone)]
pub(crate) struct CompiledFilter {
    pub(super) predicate: Arc<dyn PhysicalExpr>,
    /// Table column indices the predicate reads, ascending (`schema`'s order).
    pub(super) columns: Vec<usize>,
    pub(super) schema: SchemaRef,
}

impl CompiledFilter {
    /// Compile `filter`, an expression over qualified columns such as `b__name`,
    /// against `table`'s own columns; `raw` maps each qualified name to its column.
    pub(crate) fn new(
        filter: &Expr,
        raw: &HashMap<String, String>,
        table: &Schema,
        state: &dyn Session,
    ) -> datafusion::common::Result<Self> {
        let filter = filter
            .clone()
            .transform(|e| match &e {
                Expr::Column(c) => match raw.get(&c.name) {
                    Some(name) => Ok(Transformed::yes(Expr::Column(Column::from_name(name)))),
                    None => Ok(Transformed::no(e)),
                },
                _ => Ok(Transformed::no(e)),
            })?
            .data;
        let mut columns: Vec<usize> = filter
            .column_refs()
            .iter()
            .map(|c| table.index_of(&c.name))
            .collect::<std::result::Result<_, _>>()?;
        columns.sort_unstable();
        columns.dedup();
        let schema = Arc::new(table.project(&columns)?);
        let df_schema = DFSchema::try_from(schema.as_ref().clone())?;
        let mut coercer =
            datafusion::optimizer::analyzer::type_coercion::TypeCoercionRewriter::new(&df_schema);
        let filter = filter.rewrite(&mut coercer)?.data;
        let predicate = state.create_physical_expr(filter, &df_schema)?;
        Ok(Self {
            predicate,
            columns,
            schema,
        })
    }

    /// Which rows of `columns` (one array per filter column) pass; null counts as false.
    pub(super) fn keep(&self, columns: Vec<ArrayRef>) -> datafusion::common::Result<Vec<bool>> {
        let candidates = RecordBatch::try_new(self.schema.clone(), columns)?;
        let mask = self
            .predicate
            .evaluate(&candidates)?
            .into_array(candidates.num_rows())?;
        let mask = mask.as_boolean();
        Ok((0..mask.len())
            .map(|i| mask.is_valid(i) && mask.value(i))
            .collect())
    }
}

// Summary only, like `Adjacency`: DataFusion formats extension nodes with `{:?}`.
impl fmt::Debug for TargetLookup {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("TargetLookup")
            .field("variable", &self.variable)
            .field("columns", &self.describe_columns())
            .finish()
    }
}

impl TargetLookup {
    /// Qualified output name of the target node's id column, if still projected.
    pub(super) fn id_column(&self) -> Option<&str> {
        self.columns
            .iter()
            .position(|&c| c == self.rows.id_index)
            .map(|i| self.fields[i].name().as_str())
    }

    /// Qualified output name (`b__name`) -> the node table's own column name, for
    /// every column of the table, including ones pruned from the output.
    pub(super) fn raw_columns(&self) -> HashMap<String, String> {
        self.rows
            .schema
            .fields()
            .iter()
            .map(|f| (qualify_column(&self.variable, f.name()), f.name().clone()))
            .collect()
    }

    /// Compile `filter` (an expression over qualified target columns such as
    /// `b__name`) against the target table's own columns, for per-batch evaluation.
    pub(super) fn compile_filter(
        &self,
        filter: &Expr,
        state: &dyn Session,
    ) -> datafusion::common::Result<CompiledFilter> {
        CompiledFilter::new(filter, &self.raw_columns(), &self.rows.schema, state)
    }

    /// `[b__id*, b__name]`: output columns, `*` marking the id rebuilt from neighbour values.
    pub(super) fn describe_columns(&self) -> String {
        let names: Vec<String> = self
            .columns
            .iter()
            .zip(&self.fields)
            .map(|(&c, f)| {
                let mark = if c == self.rows.id_index { "*" } else { "" };
                format!("{}{}", f.name(), mark)
            })
            .collect();
        format!("[{}]", names.join(", "))
    }

    /// All target columns; [`PruneCsrTargetColumns`] later drops unused ones.
    pub fn new(variable: String, rows: Arc<NodeRows>, fields: Vec<Field>) -> Self {
        let columns = (0..fields.len()).collect();
        Self {
            variable,
            rows,
            fields,
            columns,
        }
    }
}
