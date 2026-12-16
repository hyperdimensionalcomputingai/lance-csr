// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! CSR adjacency structures, incremental delta diffs, and catalog lookups.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::Arc;

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::buffer::ScalarBuffer;
use futures::StreamExt;
use lance::dataset::Dataset;
use lance_table::format::Fragment;
use rayon::prelude::ParallelSliceMut;

use super::{exec_error, int64_column, lance_error, EdgeRows, FastMap, NodeRows, ROW_ADDR};
#[cfg(test)]
use crate::csr_index::CsrIndex;
use crate::csr_index::PackedU64;
use crate::error::Result;

/// Minimum slice length for parallel in-place CSR build sorting.
///
/// Below this, serial sorting avoids Rayon task-dispatch overhead.
const PARALLEL_SORT_MIN_LEN: usize = 65_536;

fn sort_unstable_by_key_auto<T, K, F>(slice: &mut [T], key: F)
where
    T: Send,
    K: Ord,
    F: Fn(&T) -> K + Sync,
{
    if slice.len() >= PARALLEL_SORT_MIN_LEN {
        slice.par_sort_unstable_by_key(key);
    } else {
        slice.sort_unstable_by_key(key);
    }
}

/// Neighbour lookup for one relationship type in one direction.
///
/// An immutable CSR base, shared between snapshots via `Arc`, plus one delta applied
/// by [`Adjacency::with_changes`]: appended edges per source key, and tombstones as
/// sorted offsets into each source's base-plus-appended neighbours. Offsets let
/// readers skip deleted occurrences without copying per-source deletion state.
/// Identical edges remain distinct occurrences. Each neighbour carries the row its
/// edge came from (a Lance row address, or a row index for in-memory input), so
/// relationship columns can be fetched by row, and deleted edges are found by row
/// without reading the old dataset version. Edge rows are packed (see
/// [`crate::csr_index::PackedU64`]), so the base holds about 10 bytes per edge, not 16.
///
/// # Design note for future changes (read before "optimizing" the delta)
///
/// `with_changes` copies the whole delta (not the base) on every `checkout_latest()`,
/// so its cost grows with the delta accumulated since the last full build, not just with
/// the new commit. This is deliberate. Snapshots must stay immutable because
/// in-flight queries keep using the previous one, so the delta cannot be mutated in
/// place. The copy is bounded: the engine rebuilds once the delta exceeds
/// `CSR_REBUILD_FRACTION` (25%) of the base.
/// Deletions additionally scan each affected source's neighbours once to resolve
/// occurrence offsets; queries can then resume without allocating deletion maps.
///
/// Measured at 10M edges (`python/benchmarks/csr_delta_accumulated.py`, 20 × 1%
/// appends): `checkout_latest()` grows from about 11 ms to about 80 ms as the delta reaches 20%,
/// against 1.2–1.6 s for a full rebuild. Two alternatives were tried or assessed
/// and rejected:
/// - shared, immutable delta layers merged like a binary counter: median
///   `checkout_latest()` 74 → 32 ms, but merge cascades spiked to 298 ms, lookups got 5–25% slower, and
///   the code was about 60 lines larger;
/// - a persistent hash map (`imbl`): no spikes and one lookup, but about five new
///   crates and `unsafe` code to trust.
///
/// Revisit if calls to `checkout_latest()` become frequent on graphs far larger than 10M edges, or if
/// the rebuild threshold is raised.
pub struct Adjacency {
    pub(super) base: Arc<CsrBase>,
    /// Appended `(neighbour, edge row)` pairs per source key.
    added: FastMap<i64, Vec<(u64, u64)>>,
    removed: FastMap<i64, Vec<usize>>,
    added_count: u64,
    removed_count: u64,
    /// Tombstones that remove appended edges rather than base ones.
    removed_added_count: u64,
}

pub(super) struct CsrBase {
    pub(super) sources: Sources,
    pub(super) neighbors: Targets,
    pub(super) edge_rows: PackedU64,
    /// The most edges any source has.
    pub(super) max_degree: usize,
}

/// Target endpoint values stored losslessly: 32-bit offsets from the minimum when the
/// direction's target range fits in `u32`, else full 64-bit values.
pub(super) enum Targets {
    Wide(ScalarBuffer<u64>),
    Narrow { min: i64, deltas: ScalarBuffer<u32> },
}

impl Targets {
    #[cfg(test)]
    fn from_wide(values: ScalarBuffer<u64>) -> Self {
        let Some((min, max)) = target_bounds(values.iter().copied()) else {
            return Self::Wide(values);
        };
        if max.abs_diff(min) <= u64::from(u32::MAX) {
            let base = min as u64;
            let deltas: Vec<u32> = values
                .iter()
                .map(|&v| v.wrapping_sub(base) as u32)
                .collect();
            return Self::Narrow {
                min,
                deltas: deltas.into(),
            };
        }
        Self::Wide(values)
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Wide(values) => values.len(),
            Self::Narrow { deltas, .. } => deltas.len(),
        }
    }

    #[inline(always)]
    pub(super) fn get(&self, i: usize) -> u64 {
        match self {
            Self::Wide(values) => values[i],
            Self::Narrow { min, deltas } => (*min as u64).wrapping_add(u64::from(deltas[i])),
        }
    }

    #[cfg(test)]
    fn unpack(&self) -> ScalarBuffer<u64> {
        match self {
            Self::Wide(values) => values.clone(),
            Self::Narrow { min, deltas } => {
                let base = *min as u64;
                deltas
                    .iter()
                    .map(|&d| base.wrapping_add(u64::from(d)))
                    .collect::<Vec<_>>()
                    .into()
            }
        }
    }
}

fn target_bounds(values: impl Iterator<Item = u64>) -> Option<(i64, i64)> {
    let mut bounds: Option<(i64, i64)> = None;
    for v in values {
        let s = v as i64;
        bounds = Some(match bounds {
            None => (s, s),
            Some((lo, hi)) => (lo.min(s), hi.max(s)),
        });
    }
    bounds
}

/// Estimated allocated bytes of a `Sources::Ranges` hash map (`hashbrown` buckets × 17 B).
pub(crate) fn ranges_bytes(keys: usize) -> usize {
    let min_buckets = keys.saturating_mul(8).div_ceil(7).max(8);
    let buckets = min_buckets
        .checked_next_power_of_two()
        .unwrap_or(usize::MAX);
    buckets.saturating_mul(17)
}

/// Dense source span when a flat `u32` offset array is no larger than `Sources::Ranges`.
/// Only call with unique keys in strictly increasing order.
fn direct_span(keys: &[i64]) -> Option<usize> {
    let span = usize::try_from(keys.last()?.abs_diff(*keys.first()?))
        .ok()?
        .checked_add(1)?;
    let direct_bytes = span
        .checked_add(1)?
        .checked_mul(std::mem::size_of::<u32>())?;
    (direct_bytes <= ranges_bytes(keys.len())).then_some(span)
}

/// Source key -> its neighbours' positions in the base.
pub(super) enum Sources {
    /// Direct offset array for dense ascending source keys; holes have equal adjacent offsets.
    Direct {
        min: i64,
        offsets: ScalarBuffer<u32>,
        count: usize,
    },
    /// One entry per source: the start and end, 32 bits each.
    Ranges(FastMap<i64, u64>),
    /// One entry per source: its vertex position. For bases too large for `Ranges`.
    Wide {
        positions: FastMap<i64, u64>,
        offsets: ScalarBuffer<u64>,
    },
    /// One entry per run of 64 consecutive key values that holds a source
    /// (`key >> 6`): a 64-bit bitmap with one bit per key in the run, set for each
    /// source, and the vertex position of the first source. A key's position is
    /// that plus the number of set bits below the key's own, so
    /// positions must follow key order. Only for bases where every source has
    /// exactly one edge: a source's position is then its neighbour's.
    Bitmap(FastMap<i64, (u64, u32)>),
}

/// `Bitmap` is chosen from this many sources. Below it the per-source map fits in
/// cache and was 1.1 to 1.4 times faster in lookups (SF1 keys, 8K to 440K sources).
pub(super) const BITMAP_MIN_SOURCES: usize = 1_000_000;
/// `Bitmap` needs this many sources per occupied run of 64. At one (random or
/// timestamp keys) it is larger than `Ranges` and slower; from four it was under half
/// the size and about as fast or faster on synthetic keys at 1M and 4M sources.
const BITMAP_MIN_FILL: usize = 4;

/// Whether `keys`, ascending, are numerous and clustered enough for [`Sources::Bitmap`].
pub(super) fn wants_bitmap(keys: &[i64]) -> bool {
    keys.len() >= BITMAP_MIN_SOURCES && {
        let runs = 1 + keys.windows(2).filter(|w| w[0] >> 6 != w[1] >> 6).count();
        keys.len() >= BITMAP_MIN_FILL * runs
    }
}

fn wants_bitmap_u64(keys: &[u64]) -> bool {
    keys.len() >= BITMAP_MIN_SOURCES && {
        let runs = 1 + keys
            .windows(2)
            .filter(|w| (w[0] as i64) >> 6 != (w[1] as i64) >> 6)
            .count();
        keys.len() >= BITMAP_MIN_FILL * runs
    }
}

/// How a persisted direction's source index is stored in a Format 4 CSR file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) enum PersistedSources {
    /// Dense direct sources: `source_a` holds per-slot `u32` degrees (`span` entries,
    /// zero at holes), `source_b` is empty.
    Direct { min: i64, count: usize },
    /// One edge per source in position order: `source_a` holds `keys` (`u64`), `source_b` is empty.
    Unit,
    /// General sources with `<= u32::MAX` edges: `source_a` holds `keys` (`u64`),
    /// `source_b` holds per-source `u32` degrees.
    Compact,
    /// General sources with `> u32::MAX` edges: `source_a` holds `keys` (`u64`),
    /// `source_b` holds `offsets` (`u64`).
    Wide,
}

/// Metadata describing one persisted direction's compact arrays.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct DirectionLayout {
    pub sources: PersistedSources,
    /// Minimum target key when targets are stored as `u32` deltas; `None` for wide `u64` targets.
    pub target_min: Option<i64>,
    pub edges: usize,
}

/// One persisted array before IPC serialization, sharing the in-memory CSR buffer when possible.
pub(crate) enum PersistedArray {
    U32(ScalarBuffer<u32>),
    U64(ScalarBuffer<u64>),
}

/// All compact arrays for one persisted direction.
pub(crate) struct PersistedDirection {
    pub source_a: PersistedArray,
    pub source_b: PersistedArray,
    pub targets: PersistedArray,
    pub edge_rows: [ScalarBuffer<u64>; 3],
}

/// Reusable build workspace shared across [`Adjacency::build_with_scratch`] and
/// [`Adjacency::build_pair_with_scratch`] calls.
///
/// Reusing these buffers across relationship tables avoids repeated geometric `Vec`
/// doubling and large-allocation allocator churn during engine startup.
#[derive(Default)]
pub(crate) struct AdjacencyScratch {
    edges: Vec<(i64, u64, u64)>,
    keys: Vec<i64>,
    sources: Vec<(u64, usize)>,
    offsets: Vec<u64>,
    rows: Vec<u64>,
}

impl AdjacencyScratch {
    fn clear(&mut self) {
        self.edges.clear();
        self.keys.clear();
        self.sources.clear();
        self.offsets.clear();
        self.rows.clear();
    }
}

impl CsrBase {
    /// `keys` are the source keys in vertex position order. `None` if a key repeats.
    #[cfg(test)]
    fn new(keys: &[i64], csr: CsrIndex) -> Option<Self> {
        let ascending = keys.windows(2).all(|w| w[0] < w[1]);
        Self::with_layout(keys, csr, ascending && wants_bitmap(keys))
    }

    /// As [`Self::new`], with `bitmap` asking for [`Sources::Bitmap`] where the base
    /// allows it: ascending keys, one edge per source, and positions that fit in 32
    /// bits. Sources with several edges would need an offset each, and that second
    /// read made lookups up to 1.6 times slower than `Ranges` on synthetic keys.
    #[cfg(test)]
    pub(super) fn with_layout(keys: &[i64], csr: CsrIndex, bitmap: bool) -> Option<Self> {
        let (offsets, neighbors, edge_rows) = csr.packed();
        Self::from_slices(
            keys,
            offsets,
            Targets::from_wide(neighbors.clone()),
            edge_rows.clone(),
            bitmap,
            Some(offsets),
        )
    }

    fn from_slices(
        keys: &[i64],
        offsets: &[u64],
        neighbors: Targets,
        edge_rows: PackedU64,
        bitmap: bool,
        wide_offsets: Option<&ScalarBuffer<u64>>,
    ) -> Option<Self> {
        if keys.len() + 1 != offsets.len() {
            return None;
        }
        let compact = neighbors.len() <= u32::MAX as usize;
        let ascending = keys.windows(2).all(|w| w[0] < w[1]);
        let one_each = || offsets.windows(2).all(|w| w[1] - w[0] == 1);
        let non_empty = || offsets.windows(2).all(|w| w[0] < w[1]);
        let sources = if bitmap && compact && ascending && one_each() {
            let mut bitmaps: FastMap<i64, (u64, u32)> = FastMap::default();
            for (position, &key) in keys.iter().enumerate() {
                bitmaps.entry(key >> 6).or_insert((0, position as u32)).0 |= 1 << (key & 63);
            }
            bitmaps.shrink_to_fit();
            Sources::Bitmap(bitmaps)
        } else if let Some(span) = direct_span(keys).filter(|_| compact && ascending && non_empty())
        {
            let min = keys[0];
            let mut starts = Vec::with_capacity(span + 1);
            for (&key, &start) in keys.iter().zip(offsets.iter()) {
                starts.resize(key.abs_diff(min) as usize + 1, start as u32);
            }
            starts.push(neighbors.len() as u32);
            Sources::Direct {
                min,
                offsets: starts.into(),
                count: keys.len(),
            }
        } else {
            let mut positions = FastMap::with_capacity_and_hasher(keys.len(), Default::default());
            positions.extend(keys.iter().enumerate().map(|(i, &k)| (k, i as u64)));
            if positions.len() != keys.len() {
                return None;
            }
            if compact {
                for position in positions.values_mut() {
                    let v = *position as usize;
                    *position = (offsets[v] << 32) | offsets[v + 1];
                }
                Sources::Ranges(positions)
            } else {
                Sources::Wide {
                    positions,
                    offsets: wide_offsets
                        .cloned()
                        .unwrap_or_else(|| offsets.to_vec().into()),
                }
            }
        };
        let max_degree = offsets.windows(2).map(|w| w[1] - w[0]).max().unwrap_or(0) as usize;
        Some(Self {
            sources,
            neighbors,
            edge_rows,
            max_degree,
        })
    }

    /// Positions of `key`'s neighbours; empty if it has none.
    #[inline(always)]
    pub(super) fn range(&self, key: i64) -> std::ops::Range<usize> {
        match &self.sources {
            Sources::Direct { min, offsets, .. } => {
                if key < *min {
                    return 0..0;
                }
                let i = key.abs_diff(*min);
                if i >= (offsets.len() - 1) as u64 {
                    return 0..0;
                }
                let i = i as usize;
                offsets[i] as usize..offsets[i + 1] as usize
            }
            Sources::Ranges(ranges) => ranges
                .get(&key)
                .map_or(0..0, |&v| (v >> 32) as usize..(v as u32) as usize),
            Sources::Wide { positions, offsets } => positions.get(&key).map_or(0..0, |&v| {
                offsets[v as usize] as usize..offsets[v as usize + 1] as usize
            }),
            Sources::Bitmap(bitmaps) => {
                let Some(&(bits, first)) = bitmaps.get(&(key >> 6)) else {
                    return 0..0;
                };
                let bit = 1u64 << (key & 63);
                let position = first as usize + (bits & (bit - 1)).count_ones() as usize;
                // No branch on whether the key exists: a missing key gets an empty
                // range at a position that is still in bounds.
                position..position + usize::from(bits & bit != 0)
            }
        }
    }

    fn num_sources(&self) -> usize {
        match &self.sources {
            Sources::Direct { count, .. } => *count,
            Sources::Ranges(map) | Sources::Wide { positions: map, .. } => map.len(),
            Sources::Bitmap(_) => self.neighbors.len(),
        }
    }

    /// Every source key with its neighbours' positions, in no particular order.
    fn entries(&self) -> Box<dyn Iterator<Item = (i64, std::ops::Range<usize>)> + '_> {
        match &self.sources {
            Sources::Direct { min, offsets, .. } => Box::new(
                offsets
                    .windows(2)
                    .enumerate()
                    .filter(|(_, w)| w[0] != w[1])
                    .map(|(i, w)| (min.wrapping_add(i as i64), w[0] as usize..w[1] as usize)),
            ),
            Sources::Ranges(ranges) => Box::new(
                ranges
                    .iter()
                    .map(|(&k, &v)| (k, (v >> 32) as usize..(v as u32) as usize)),
            ),
            Sources::Wide { positions, offsets } => Box::new(positions.iter().map(|(&k, &v)| {
                (
                    k,
                    offsets[v as usize] as usize..offsets[v as usize + 1] as usize,
                )
            })),
            Sources::Bitmap(bitmaps) => {
                Box::new(bitmaps.iter().flat_map(|(&block, &(bits, first))| {
                    (0..64)
                        .filter(move |i| (bits >> i) & 1 == 1)
                        .enumerate()
                        .map(move |(nth, i)| {
                            let position = first as usize + nth;
                            ((block << 6) | i, position..position + 1)
                        })
                }))
            }
        }
    }
}

impl Adjacency {
    /// Build from a stream of relationship batches, reading edges `from -> to`.
    ///
    /// Column names match case-insensitively. Edges with a null endpoint are
    /// skipped: they can never satisfy the equality join they replace. Each edge's
    /// row is read from a `_rowaddr` column when the stream has one (a Lance scan);
    /// otherwise rows are numbered by their position in the stream.
    pub async fn build<E: fmt::Display>(
        stream: impl futures::Stream<Item = std::result::Result<RecordBatch, E>> + Unpin,
        from: &str,
        to: &str,
    ) -> Result<Self> {
        Self::build_with_address_column(stream, from, to, Some(ROW_ADDR)).await
    }

    /// Use stream positions for in-memory input, even if a user column is named `_rowaddr`.
    pub(crate) async fn build_with_address_column<E: fmt::Display>(
        stream: impl futures::Stream<Item = std::result::Result<RecordBatch, E>> + Unpin,
        from: &str,
        to: &str,
        address_column: Option<&str>,
    ) -> Result<Self> {
        let mut scratch = AdjacencyScratch::default();
        Self::build_with_scratch(stream, from, to, address_column, None, &mut scratch).await
    }

    async fn read_edges_into_scratch<E: fmt::Display>(
        mut stream: impl futures::Stream<Item = std::result::Result<RecordBatch, E>> + Unpin,
        from: &str,
        to: &str,
        address_column: Option<&str>,
        expected_edges: Option<usize>,
        scratch: &mut AdjacencyScratch,
    ) -> Result<()> {
        scratch.clear();
        if let Some(expected) = expected_edges {
            if scratch.edges.capacity() < expected {
                scratch.edges.reserve_exact(expected - scratch.edges.len());
            }
        }
        let mut position = 0u64;
        while let Some(batch) = stream.next().await {
            let batch = batch.map_err(|e| exec_error(format!("Failed to read edges: {}", e)))?;
            let from_col = int64_column(&batch, from)?;
            let to_col = int64_column(&batch, to)?;
            let addresses = address_column
                .and_then(|name| batch.column_by_name(name))
                .map(|c| c.as_primitive::<arrow::datatypes::UInt64Type>().clone());
            for i in 0..batch.num_rows() {
                if from_col.is_null(i) || to_col.is_null(i) {
                    continue;
                }
                let row = addresses
                    .as_ref()
                    .map_or(position + i as u64, |a| a.value(i));
                scratch
                    .edges
                    .push((from_col.value(i), to_col.value(i) as u64, row));
            }
            position += batch.num_rows() as u64;
        }
        Ok(())
    }

    /// Build using reusable temporary buffers and an optional row-count hint.
    pub(crate) async fn build_with_scratch<E: fmt::Display>(
        stream: impl futures::Stream<Item = std::result::Result<RecordBatch, E>> + Unpin,
        from: &str,
        to: &str,
        address_column: Option<&str>,
        expected_edges: Option<usize>,
        scratch: &mut AdjacencyScratch,
    ) -> Result<Self> {
        Self::read_edges_into_scratch(stream, from, to, address_column, expected_edges, scratch)
            .await?;
        Ok(Self::from_scratch(scratch))
    }

    /// Consume a relationship stream once and build both `(from -> to, to -> from)`
    /// adjacencies using a single reusable workspace and an optional row-count hint.
    pub(crate) async fn build_pair_with_scratch<E: fmt::Display>(
        stream: impl futures::Stream<Item = std::result::Result<RecordBatch, E>> + Unpin,
        from: &str,
        to: &str,
        address_column: Option<&str>,
        expected_edges: Option<usize>,
        scratch: &mut AdjacencyScratch,
    ) -> Result<(Self, Self)> {
        Self::read_edges_into_scratch(stream, from, to, address_column, expected_edges, scratch)
            .await?;
        let outgoing = Self::from_scratch(scratch);
        for edge in &mut scratch.edges {
            let src = edge.0;
            edge.0 = edge.1 as i64;
            edge.1 = src as u64;
        }
        let incoming = Self::from_scratch(scratch);
        Ok((outgoing, incoming))
    }

    /// Consume a relationship stream once and build both `(from -> to, to -> from)`
    /// adjacencies from the same endpoint pairs.
    pub(crate) async fn build_pair_with_address_column<E: fmt::Display>(
        stream: impl futures::Stream<Item = std::result::Result<RecordBatch, E>> + Unpin,
        from: &str,
        to: &str,
        address_column: Option<&str>,
    ) -> Result<(Self, Self)> {
        let mut scratch = AdjacencyScratch::default();
        Self::build_pair_with_scratch(stream, from, to, address_column, None, &mut scratch).await
    }

    fn from_scratch(scratch: &mut AdjacencyScratch) -> Self {
        let edges = &mut scratch.edges;
        // Grouped by source, each source's edges in table order.
        sort_unstable_by_key_auto(edges, |&(key, _, row)| (key, row));
        // Each source's first row and where its edges start, in key order.
        scratch.keys.clear();
        scratch.sources.clear();
        for (i, &(key, _, row)) in edges.iter().enumerate() {
            if scratch.keys.last() != Some(&key) {
                scratch.keys.push(key);
                scratch.sources.push((row, i));
            }
        }
        // `Sources::Bitmap` and `Sources::Direct` need keys in ascending order. Other bases
        // number sources in the order the table first lists them: a scan of the source nodes
        // usually follows that order and then reads the neighbours in sequence. Key order
        // made a whole-relationship scan of 4M random ids 28% slower.
        let compact = u32::try_from(edges.len()).is_ok();
        let bitmap = scratch.keys.len() == edges.len() && compact && wants_bitmap(&scratch.keys);
        let direct = !bitmap && compact && direct_span(&scratch.keys).is_some();
        if !bitmap && !direct {
            sort_unstable_by_key_auto(&mut scratch.sources, |&(first_row, _)| first_row);
        }
        let needed_offsets = scratch.sources.len() + 1;
        scratch.offsets.clear();
        if scratch.offsets.capacity() < needed_offsets {
            scratch.offsets.reserve_exact(needed_offsets);
        }
        scratch.rows.clear();
        if scratch.rows.capacity() < edges.len() {
            scratch.rows.reserve_exact(edges.len());
        }
        let narrow_min = target_bounds(edges.iter().map(|&(_, to, _)| to))
            .filter(|&(lo, hi)| hi.abs_diff(lo) <= u64::from(u32::MAX))
            .map(|(lo, _)| lo);
        let neighbors = if let Some(min) = narrow_min {
            let base = min as u64;
            let mut deltas: Vec<u32> = Vec::with_capacity(edges.len());
            for (slot, &(_, start)) in scratch.sources.iter().enumerate() {
                let key = edges[start].0;
                scratch.keys[slot] = key;
                scratch.offsets.push(deltas.len() as u64);
                for &(_, to, row) in edges[start..].iter().take_while(|e| e.0 == key) {
                    deltas.push(to.wrapping_sub(base) as u32);
                    scratch.rows.push(row);
                }
            }
            scratch.offsets.push(deltas.len() as u64);
            Targets::Narrow {
                min,
                deltas: deltas.into(),
            }
        } else {
            let mut wide: Vec<u64> = Vec::with_capacity(edges.len());
            for (slot, &(_, start)) in scratch.sources.iter().enumerate() {
                let key = edges[start].0;
                scratch.keys[slot] = key;
                scratch.offsets.push(wide.len() as u64);
                for &(_, to, row) in edges[start..].iter().take_while(|e| e.0 == key) {
                    wide.push(to);
                    scratch.rows.push(row);
                }
            }
            scratch.offsets.push(wide.len() as u64);
            Targets::Wide(wide.into())
        };
        let edge_rows = PackedU64::pack(&scratch.rows);
        let base = CsrBase::from_slices(
            &scratch.keys,
            &scratch.offsets,
            neighbors,
            edge_rows,
            bitmap,
            None,
        )
        .expect("keys are distinct");
        Self::over(base)
    }

    /// A new adjacency sharing this base, with `removed` edge rows tombstoned and
    /// `added` edges (`(from, to, row)` in this adjacency's direction) appended, on
    /// top of the existing delta.
    ///
    /// Removals apply to the edges present before this call, so a rewritten fragment
    /// can drop its old rows and add new ones under the same fragment id. `self` is
    /// unchanged, so snapshots still using it keep their answers. The base is never copied.
    // shortcut: copies the accumulated delta on each `checkout_latest()`; bounded by the engine's 25% rebuild threshold. Upgrade to a persistent map if `checkout_latest()` gets frequent on much larger graphs.
    pub fn with_changes(&self, added: &[(i64, i64, u64)], removed: &RemovedRows) -> Self {
        let mut next = Self {
            base: self.base.clone(),
            added: self.added.clone(),
            removed: self.removed.clone(),
            added_count: self.added_count + added.len() as u64,
            removed_count: self.removed_count,
            removed_added_count: self.removed_added_count,
        };
        if !removed.is_empty() {
            // A row doesn't say which source holds it, so every live slot is checked.
            // A source with no base edges has nothing to remove unless edges were
            // appended to it.
            let base = self.base.entries().filter(|(_, range)| !range.is_empty());
            let added_only = self
                .added
                .keys()
                .filter(|&&k| self.base.range(k).is_empty())
                .map(|&k| (k, 0..0));
            for (key, base_range) in base.chain(added_only) {
                let base_len = base_range.len();
                let added_rows = self.added.get(&key).map_or(&[][..], Vec::as_slice);
                let prior = self.removed.get(&key).map_or(&[][..], Vec::as_slice);
                let mut prior = prior.iter().copied().peekable();
                let mut positions = Vec::new();
                let rows = self
                    .base
                    .edge_rows
                    .iter(base_range)
                    .chain(added_rows.iter().map(|&(_, r)| r));
                for (position, row) in rows.enumerate() {
                    if prior.peek() == Some(&position) {
                        prior.next();
                    } else if removed.contains(row) {
                        positions.push(position);
                    }
                }
                if !positions.is_empty() {
                    next.removed_count += positions.len() as u64;
                    next.removed_added_count +=
                        positions.iter().filter(|&&p| p >= base_len).count() as u64;
                    let tombstones = next.removed.entry(key).or_default();
                    tombstones.extend(positions);
                    tombstones.sort_unstable();
                }
            }
        }
        for &(from, to, row) in added {
            next.added.entry(from).or_default().push((to as u64, row));
        }
        next
    }

    /// An adjacency with no delta over a stored base: `keys` are the source keys in
    /// CSR position order, as [`Self::base_parts`] returns them. `None` if a key
    /// repeats.
    #[cfg(test)]
    pub(crate) fn from_base(keys: &[i64], csr: CsrIndex) -> Option<Self> {
        CsrBase::new(keys, csr).map(Self::over)
    }

    pub(super) fn over(base: CsrBase) -> Self {
        Self {
            base: Arc::new(base),
            added: FastMap::default(),
            removed: FastMap::default(),
            added_count: 0,
            removed_count: 0,
            removed_added_count: 0,
        }
    }

    /// Layout metadata for Format 4 persistence without materializing any arrays.
    pub(crate) fn persist_layout(&self) -> DirectionLayout {
        let sources = match &self.base.sources {
            Sources::Direct { min, count, .. } => PersistedSources::Direct {
                min: *min,
                count: *count,
            },
            Sources::Bitmap(_) => PersistedSources::Unit,
            Sources::Ranges(_) => PersistedSources::Compact,
            Sources::Wide { .. } => PersistedSources::Wide,
        };
        let target_min = match &self.base.neighbors {
            Targets::Narrow { min, .. } => Some(*min),
            Targets::Wide(_) => None,
        };
        DirectionLayout {
            sources,
            target_min,
            edges: self.base.neighbors.len(),
        }
    }

    /// Compact base arrays for Format 4 persistence, sharing in-memory `Narrow`,
    /// `Wide` offset, and `PackedU64` buffers without copying or unpacking them.
    /// `Direct` and `Compact` store per-source `u32` degrees instead of cumulative
    /// offsets because degrees compress 3–6x better under zstd.
    pub(crate) fn persist_parts(&self) -> PersistedDirection {
        let edges = self.base.neighbors.len();
        let empty_u32 = || PersistedArray::U32(ScalarBuffer::from(Vec::<u32>::new()));
        let (source_a, source_b) = match &self.base.sources {
            Sources::Direct { offsets, .. } => {
                let degrees: Vec<u32> = offsets.windows(2).map(|w| w[1] - w[0]).collect();
                (PersistedArray::U32(degrees.into()), empty_u32())
            }
            Sources::Bitmap(bitmaps) => {
                let mut keys = vec![0u64; edges];
                for (&block, &(bits, first)) in bitmaps {
                    let mut remaining = bits;
                    let mut pos = first as usize;
                    while remaining != 0 {
                        let bit = remaining.trailing_zeros() as i64;
                        keys[pos] = ((block << 6) | bit) as u64;
                        pos += 1;
                        remaining &= remaining - 1;
                    }
                }
                (PersistedArray::U64(keys.into()), empty_u32())
            }
            Sources::Ranges(ranges) => {
                let mut entries: Vec<(u32, u32, i64)> = ranges
                    .iter()
                    .map(|(&key, &v)| ((v >> 32) as u32, v as u32, key))
                    .collect();
                entries.sort_unstable();
                let mut keys = Vec::with_capacity(entries.len());
                let mut degrees = Vec::with_capacity(entries.len());
                for (start, end, key) in entries {
                    keys.push(key as u64);
                    degrees.push(end - start);
                }
                (
                    PersistedArray::U64(keys.into()),
                    PersistedArray::U32(degrees.into()),
                )
            }
            Sources::Wide { positions, offsets } => {
                let mut keys = vec![0u64; positions.len()];
                for (&key, &pos) in positions {
                    keys[pos as usize] = key as u64;
                }
                (
                    PersistedArray::U64(keys.into()),
                    PersistedArray::U64(offsets.clone()),
                )
            }
        };
        let targets = match &self.base.neighbors {
            Targets::Narrow { deltas, .. } => PersistedArray::U32(deltas.clone()),
            Targets::Wide(values) => PersistedArray::U64(values.clone()),
        };
        PersistedDirection {
            source_a,
            source_b,
            targets,
            edge_rows: self.base.edge_rows.parts(),
        }
    }

    /// Reconstruct an adjacency directly from validated Format 4 persisted buffers.
    pub(crate) fn from_persisted_parts(
        layout: DirectionLayout,
        source_a: PersistedArray,
        source_b: PersistedArray,
        targets: PersistedArray,
        edge_rows: [ScalarBuffer<u64>; 3],
    ) -> Option<Self> {
        let neighbors = match (layout.target_min, targets) {
            (Some(min), PersistedArray::U32(deltas)) if deltas.len() == layout.edges => {
                Targets::Narrow { min, deltas }
            }
            (None, PersistedArray::U64(values)) if values.len() == layout.edges => {
                Targets::Wide(values)
            }
            _ => return None,
        };
        let edge_rows = PackedU64::from_parts(layout.edges, edge_rows)?;
        let (sources, max_degree) = match (layout.sources, source_a, source_b) {
            (
                PersistedSources::Direct { min, count },
                PersistedArray::U32(degrees),
                PersistedArray::U32(unused),
            ) => {
                if !unused.is_empty()
                    || count == 0
                    || degrees.is_empty()
                    || layout.edges > u32::MAX as usize
                    || degrees[0] == 0
                    || *degrees.last()? == 0
                    || i64::MAX.abs_diff(min) < (degrees.len() - 1) as u64
                {
                    return None;
                }
                let mut offsets = Vec::with_capacity(degrees.len() + 1);
                offsets.push(0u32);
                let mut acc = 0u32;
                let mut non_empty = 0usize;
                let mut max_degree = 0usize;
                for &deg in degrees.iter() {
                    acc = acc.checked_add(deg)?;
                    offsets.push(acc);
                    if deg > 0 {
                        non_empty += 1;
                        max_degree = max_degree.max(deg as usize);
                    }
                }
                if acc as usize != layout.edges || non_empty != count {
                    return None;
                }
                (
                    Sources::Direct {
                        min,
                        offsets: offsets.into(),
                        count,
                    },
                    max_degree,
                )
            }
            (PersistedSources::Unit, PersistedArray::U64(keys), PersistedArray::U32(unused)) => {
                if !unused.is_empty()
                    || keys.len() != layout.edges
                    || layout.edges > u32::MAX as usize
                {
                    return None;
                }
                let max_degree = usize::from(!keys.is_empty());
                let ascending = keys.windows(2).all(|w| (w[0] as i64) < (w[1] as i64));
                let sources = if ascending && wants_bitmap_u64(&keys) {
                    let mut bitmaps: FastMap<i64, (u64, u32)> = FastMap::default();
                    for (position, &raw) in keys.iter().enumerate() {
                        let key = raw as i64;
                        bitmaps.entry(key >> 6).or_insert((0, position as u32)).0 |=
                            1 << (key & 63);
                    }
                    bitmaps.shrink_to_fit();
                    Sources::Bitmap(bitmaps)
                } else {
                    let mut ranges =
                        FastMap::with_capacity_and_hasher(keys.len(), Default::default());
                    for (i, &raw) in keys.iter().enumerate() {
                        let start = i as u64;
                        ranges.insert(raw as i64, (start << 32) | (start + 1));
                    }
                    if ranges.len() != keys.len() {
                        return None;
                    }
                    Sources::Ranges(ranges)
                };
                (sources, max_degree)
            }
            (
                PersistedSources::Compact,
                PersistedArray::U64(keys),
                PersistedArray::U32(degrees),
            ) => {
                if layout.edges > u32::MAX as usize || keys.len() != degrees.len() {
                    return None;
                }
                let mut acc = 0u32;
                let mut max_degree = 0usize;
                let mut ranges = FastMap::with_capacity_and_hasher(keys.len(), Default::default());
                for (&raw, &deg) in keys.iter().zip(degrees.iter()) {
                    let end = acc.checked_add(deg)?;
                    ranges.insert(raw as i64, (u64::from(acc) << 32) | u64::from(end));
                    acc = end;
                    max_degree = max_degree.max(deg as usize);
                }
                if acc as usize != layout.edges || ranges.len() != keys.len() {
                    return None;
                }
                (Sources::Ranges(ranges), max_degree)
            }
            (PersistedSources::Wide, PersistedArray::U64(keys), PersistedArray::U64(offsets)) => {
                if keys.len() + 1 != offsets.len()
                    || offsets[0] != 0
                    || *offsets.last()? != layout.edges as u64
                {
                    return None;
                }
                let mut max_degree = 0usize;
                for w in offsets.windows(2) {
                    if w[0] > w[1] {
                        return None;
                    }
                    max_degree = max_degree.max((w[1] - w[0]) as usize);
                }
                let mut positions =
                    FastMap::with_capacity_and_hasher(keys.len(), Default::default());
                for (i, &raw) in keys.iter().enumerate() {
                    positions.insert(raw as i64, i as u64);
                }
                if positions.len() != keys.len() {
                    return None;
                }
                (Sources::Wide { positions, offsets }, max_degree)
            }
            _ => return None,
        };
        Some(Self::over(CsrBase {
            sources,
            neighbors,
            edge_rows,
            max_degree,
        }))
    }

    /// The base CSR: its source keys in CSR position order, and the index over them.
    /// The delta is not included. The offsets are rebuilt, as the base doesn't keep them.
    #[cfg(test)]
    pub(crate) fn base_parts(&self) -> (Vec<i64>, CsrIndex) {
        // Position order: by start, an empty range before the one that starts where
        // it does, and equal ranges by key, as `Sources::Bitmap` numbers them.
        let mut entries: Vec<_> = self
            .base
            .entries()
            .map(|(key, range)| (range.start, range.end, key))
            .collect();
        entries.sort_unstable();
        let offsets: Vec<u64> = entries
            .iter()
            .map(|&(start, _, _)| start as u64)
            .chain(std::iter::once(self.base.neighbors.len() as u64))
            .collect();
        let keys = entries.into_iter().map(|(_, _, key)| key).collect();
        let csr = CsrIndex::from_packed(
            offsets.into(),
            self.base.neighbors.unpack(),
            self.base.edge_rows.clone(),
        )
        .expect("base ranges partition the neighbour array");
        (keys, csr)
    }

    /// Call `f` for each target endpoint value reachable from `key`, duplicates included.
    pub fn for_each_neighbor(&self, key: i64, f: impl FnMut(u64)) {
        self.neighbors_from(key, &mut 0).for_each(f);
    }

    /// Positions of `key`'s neighbours in the base.
    #[inline(always)]
    pub(super) fn base_range(&self, key: i64) -> std::ops::Range<usize> {
        self.base.range(key)
    }

    /// `key`'s edges, counting removed ones: an upper bound that costs two lookups.
    pub(super) fn degree_bound(&self, key: i64) -> usize {
        self.base_range(key).len() + self.added.get(&key).map_or(0, Vec::len)
    }

    /// An upper bound on any source's edges, or `usize::MAX` once edges were appended.
    pub(super) fn max_degree_bound(&self) -> usize {
        if self.added_count == 0 {
            self.base.max_degree
        } else {
            usize::MAX
        }
    }

    /// Resume at an occurrence offset, borrowing all neighbour and deletion storage.
    #[inline(always)]
    pub(super) fn neighbors_from<'a>(
        &'a self,
        key: i64,
        offset: &'a mut usize,
    ) -> impl Iterator<Item = u64> + 'a {
        self.candidates_from::<false>(key, offset)
            .flatten()
            .map(|(n, _)| n)
    }

    /// True when this adjacency has no appended edges or tombstones outside `base`.
    #[inline(always)]
    pub(super) fn has_no_delta(&self) -> bool {
        self.added_count == 0 && self.removed_count == 0
    }

    /// `(neighbour, edge row)` per occurrence, `None` for a tombstone: tombstones stay
    /// visible to cancellation without repeating lookups for every edge. Without
    /// `ROWS` the edge row is 0 and never loaded, so plain hops pay nothing for it.
    #[inline(always)]
    pub(super) fn candidates_from<'a, const ROWS: bool>(
        &'a self,
        key: i64,
        offset: &'a mut usize,
    ) -> impl Iterator<Item = Option<(u64, u64)>> + 'a {
        let base = self.base_range(key);
        let added = if self.added_count == 0 {
            &[][..]
        } else {
            self.added.get(&key).map_or(&[][..], Vec::as_slice)
        };
        let removed = if self.removed_count == 0 {
            &[][..]
        } else {
            self.removed.get(&key).map_or(&[][..], Vec::as_slice)
        };
        let mut removed = if removed.is_empty() {
            removed
        } else {
            &removed[removed.partition_point(|&position| position < *offset)..]
        };
        let added_offset = offset.saturating_sub(base.len());
        let rest = base.start + (*offset).min(base.len())..base.end;
        let base = &self.base;
        // Never advanced without `ROWS`, so plain hops don't unpack edge rows.
        let mut base_rows = base.edge_rows.iter(if ROWS { rest.clone() } else { 0..0 });
        rest.map(move |i| {
            (
                base.neighbors.get(i),
                if ROWS {
                    base_rows.next().unwrap_or(0)
                } else {
                    0
                },
            )
        })
        .chain(
            added
                .get(added_offset..)
                .unwrap_or_default()
                .iter()
                .map(|&(n, row)| (n, if ROWS { row } else { 0 })),
        )
        .map(move |slot| {
            let position = *offset;
            *offset += 1;
            if removed.first() == Some(&position) {
                removed = &removed[1..];
                None
            } else {
                Some(slot)
            }
        })
    }

    /// Live edges: base + appended - removed.
    pub fn num_edges(&self) -> u64 {
        self.base_edges() + self.added_count - self.removed_count
    }

    pub fn base_edges(&self) -> u64 {
        self.base.neighbors.len() as u64
    }

    /// Distinct source endpoints in the base (deltas excluded): an estimate for planning.
    pub fn num_sources(&self) -> usize {
        self.base.num_sources()
    }

    /// Appended edges held outside the base.
    pub fn delta_edges(&self) -> u64 {
        self.added_count
    }

    /// Removed edges recorded as tombstones.
    pub fn tombstones(&self) -> u64 {
        self.removed_count
    }

    /// Live edges outside the base: appended and not since removed.
    pub fn unindexed_edges(&self) -> u64 {
        self.added_count - self.removed_added_count
    }
}

// Summary only: DataFusion formats extension nodes with `{:?}` during physical
// planning, so a derived Debug would print every edge on every query.
impl fmt::Debug for Adjacency {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("Adjacency")
            .field("sources", &self.base.num_sources())
            .field("edges", &self.num_edges())
            .field("delta_edges", &self.added_count)
            .field("tombstones", &self.removed_count)
            .finish()
    }
}

/// Edge rows gone since an adjacency was built, by row address: fragment id in the
/// high 32 bits, offset in the low 32 (row index for in-memory input, fragment 0).
#[derive(Debug, Default, PartialEq)]
pub struct RemovedRows {
    /// Fragment id -> newly deleted offsets, or `None` when the whole fragment is gone.
    fragments: FastMap<u32, Option<HashSet<u32>>>,
}

impl RemovedRows {
    /// Every row of fragment `id`.
    pub fn fragment(&mut self, id: u32) {
        self.fragments.insert(id, None);
    }

    /// Rows `offsets` of fragment `id`.
    pub fn rows(&mut self, id: u32, offsets: impl IntoIterator<Item = u32>) {
        let mut iter = offsets.into_iter().peekable();
        if iter.peek().is_none() {
            return;
        }
        if let Some(rows) = self
            .fragments
            .entry(id)
            .or_insert_with(|| Some(HashSet::new()))
        {
            rows.extend(iter);
        }
    }

    #[inline]
    fn contains(&self, row: u64) -> bool {
        match self.fragments.get(&((row >> 32) as u32)) {
            None => false,
            Some(None) => true,
            Some(Some(offsets)) => offsets.contains(&(row as u32)),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.fragments.is_empty()
    }
}

/// Edges added and rows removed between two versions of a relationship table.
/// `added` holds `(source, target, row address)` in table orientation, skipping
/// null endpoints.
#[derive(Debug, Default, PartialEq)]
pub struct EdgeChanges {
    pub added: Vec<(i64, i64, u64)>,
    pub removed: RemovedRows,
}

impl EdgeChanges {
    pub fn is_empty(&self) -> bool {
        self.added.is_empty() && self.removed.is_empty()
    }
}

/// Diff two versions of a relationship table by fragment, reading only what changed.
///
/// Per fragment id: only in `new` -> its rows are added; only in `old` -> its rows
/// are removed; endpoint data files or overlays differ (rewrite, in-place column
/// update) -> its old rows are removed and its new rows added; only the deletion
/// file differs -> newly deleted rows are removed when `old`'s deletions are a
/// subset of `new`'s, otherwise (e.g. a Lance restore cleared, shrank, or changed
/// deleted rows, or `old`'s deletion file was cleaned up) the fragment's old rows
/// are removed and its live rows in `new` are added. Fragments whose endpoint data
/// and deletions are unchanged are skipped, so non-endpoint schema changes cost
/// nothing.
///
/// Removals are row addresses, matched against the rows an adjacency stores, so
/// the diff still works after `old`'s files are cleaned up (falling back to
/// replacing a fragment whose old deletion file is no longer readable).
///
/// Returns `None` when a diff is not meaningful (an endpoint column was dropped,
/// re-created or retyped); the caller should rebuild, as it should on errors.
pub async fn edge_changes(
    old: &Dataset,
    new: &Dataset,
    src: &str,
    dst: &str,
) -> Result<Option<EdgeChanges>> {
    let Some(old_fields) = endpoint_fields(old, src, dst) else {
        return Ok(None);
    };
    let old_frags: Vec<Fragment> = old
        .get_fragments()
        .into_iter()
        .map(|f| f.metadata().clone())
        .collect();
    edge_changes_since(&old_frags, &old_fields, new, src, dst).await
}

/// Lance field id and type of a relationship table's two endpoint columns.
pub(crate) type EndpointFields = [(i32, String); 2];

pub(crate) fn endpoint_fields(ds: &Dataset, src: &str, dst: &str) -> Option<EndpointFields> {
    let field = |name: &str| {
        ds.schema()
            .field(name)
            .map(|f| (f.id, f.data_type().to_string()))
    };
    Some([field(src)?, field(dst)?])
}

/// [`edge_changes`] from a version known only by its fragments and endpoint fields,
/// as a stored CSR records them.
pub(crate) async fn edge_changes_since(
    old_fragments: &[Fragment],
    old_fields: &EndpointFields,
    new: &Dataset,
    src: &str,
    dst: &str,
) -> Result<Option<EdgeChanges>> {
    if endpoint_fields(new, src, dst).as_ref() != Some(old_fields) {
        return Ok(None);
    }
    let fields: Vec<i32> = old_fields.iter().map(|(id, _)| *id).collect();
    let touches = |f: &[i32]| f.iter().any(|id| fields.contains(id));
    // The parts of a fragment that determine its endpoint values.
    let endpoint_data = |frag: &Fragment| {
        let files: Vec<_> = frag.files.iter().filter(|d| touches(&d.fields)).collect();
        let overlays: Vec<_> = frag
            .overlays
            .iter()
            .filter(|o| touches(&o.data_file.fields))
            .collect();
        format!("{:?}{:?}", files, overlays)
    };

    let old_frags: HashMap<u64, Fragment> =
        old_fragments.iter().map(|f| (f.id, f.clone())).collect();
    let new_frags: HashMap<u64, Fragment> = new
        .get_fragments()
        .into_iter()
        .map(|f| (f.id() as u64, f.metadata().clone()))
        .collect();

    let mut changes = EdgeChanges::default();
    let mut added_whole = Vec::new();
    let mut new_arc: Option<Arc<Dataset>> = None;
    for (&id, old_frag) in &old_frags {
        let Some(new_frag) = new_frags.get(&id) else {
            changes.removed.fragment(id as u32);
            continue;
        };
        if endpoint_data(old_frag) != endpoint_data(new_frag) {
            changes.removed.fragment(id as u32);
            added_whole.push(new_frag.clone());
        } else if old_frag.deletion_file != new_frag.deletion_file {
            let incremental = match (&old_frag.deletion_file, &new_frag.deletion_file) {
                // First deletions on this fragment: no previously deleted row can reappear.
                (None, Some(_)) => {
                    let deleted = match new.get_fragment(id as usize) {
                        Some(frag) => frag.get_deletion_vector().await.map_err(lance_error)?,
                        None => None,
                    };
                    if let Some(dv) = deleted {
                        changes.removed.rows(id as u32, dv.iter());
                    }
                    true
                }
                // Both versions have deletion files: only take the incremental path when
                // we can prove `old ⊆ new`.
                (Some(old_df), Some(new_df))
                    if !matches!(
                        (old_df.num_deleted_rows, new_df.num_deleted_rows),
                        (Some(old_n), Some(new_n)) if old_n > new_n
                    ) =>
                {
                    let new_dv = match new.get_fragment(id as usize) {
                        Some(frag) => frag.get_deletion_vector().await.map_err(lance_error)?,
                        None => None,
                    };
                    // `old`'s deletion file may have been removed by cleanup_old_versions();
                    // fall back to replacing the fragment if it cannot be read.
                    let ds = new_arc.get_or_insert_with(|| Arc::new(new.clone())).clone();
                    let old_result =
                        lance::dataset::fragment::FileFragment::new(ds, old_frag.clone())
                            .get_deletion_vector()
                            .await;
                    match (old_result, new_dv) {
                        (Ok(Some(old_dv)), Some(new_dv))
                            if old_dv.len() <= new_dv.len()
                                && old_dv.iter().all(|row| new_dv.contains(row)) =>
                        {
                            changes.removed.rows(
                                id as u32,
                                new_dv.iter().filter(|row| !old_dv.contains(*row)),
                            );
                            true
                        }
                        _ => false,
                    }
                }
                // Deletion file disappeared (for example after a Lance restore) or shrank.
                (Some(_), None) | (Some(_), Some(_)) => false,
                (None, None) => true,
            };
            if !incremental {
                changes.removed.fragment(id as u32);
                added_whole.push(new_frag.clone());
            }
        }
    }
    for (id, new_frag) in &new_frags {
        if !old_frags.contains_key(id) {
            added_whole.push(new_frag.clone());
        }
    }
    if !added_whole.is_empty() {
        changes.added = scan_edges(new, added_whole, src, dst).await?;
    }
    Ok(Some(changes))
}

/// Live `(src, dst, row address)` rows of `fragments` in `ds`. Null endpoints are skipped.
async fn scan_edges(
    ds: &Dataset,
    fragments: Vec<Fragment>,
    src: &str,
    dst: &str,
) -> Result<Vec<(i64, i64, u64)>> {
    let mut scanner = ds.scan();
    scanner.with_fragments(fragments);
    scanner.project(&[src, dst]).map_err(lance_error)?;
    scanner.with_row_address();
    let mut stream = scanner.try_into_stream().await.map_err(lance_error)?;
    let mut out = Vec::new();
    while let Some(batch) = stream.next().await {
        let batch = batch.map_err(lance_error)?;
        let (s, d) = (int64_column(&batch, src)?, int64_column(&batch, dst)?);
        let addrs = batch
            .column_by_name(ROW_ADDR)
            .ok_or_else(|| exec_error("Edge scan returned no row addresses".into()))?
            .as_primitive::<arrow::datatypes::UInt64Type>();
        for i in 0..batch.num_rows() {
            if s.is_valid(i) && d.is_valid(i) {
                out.push((s.value(i), d.value(i), addrs.value(i)));
            }
        }
    }
    Ok(out)
}

/// Adjacencies and node indexes available to the planner.
///
/// Adjacencies are keyed by direction and lowercase relationship table name
/// ([`crate::RelationshipMapping::table_name`]); node indexes by lowercase node label.
#[derive(Debug, Clone, Default)]
pub struct AdjacencyCatalog {
    entries: HashMap<(String, bool), Arc<Adjacency>>,
    nodes: HashMap<String, Arc<NodeRows>>,
    edges: HashMap<String, Arc<EdgeRows>>,
}

impl AdjacencyCatalog {
    /// Rows of `table`, matching the edge rows of its adjacencies.
    pub fn insert_edges(&mut self, table: &str, rows: Arc<EdgeRows>) {
        self.edges.insert(table.to_lowercase(), rows);
    }

    pub fn edges(&self, table: &str) -> Option<&Arc<EdgeRows>> {
        self.edges.get(&table.to_lowercase())
    }

    pub fn insert(&mut self, table: &str, outgoing: bool, adjacency: Arc<Adjacency>) {
        self.entries
            .insert((table.to_lowercase(), outgoing), adjacency);
    }

    pub fn get(&self, table: &str, outgoing: bool) -> Option<&Arc<Adjacency>> {
        self.entries.get(&(table.to_lowercase(), outgoing))
    }

    pub fn insert_nodes(&mut self, label: &str, rows: Arc<NodeRows>) {
        self.nodes.insert(label.to_lowercase(), rows);
    }

    pub fn nodes(&self, label: &str) -> Option<&Arc<NodeRows>> {
        self.nodes.get(&label.to_lowercase())
    }

    /// Resolve a relationship table's CSR adjacency for `direction`, attaching the
    /// opposite direction on directed hops so closing edges can read the shorter end.
    pub(crate) fn neighbors(
        &self,
        table: &str,
        direction: &crate::ast::RelationshipDirection,
    ) -> Option<Neighbors> {
        let directed = |outgoing: bool| {
            self.get(table, outgoing)
                .cloned()
                .map(|a| Neighbors::directed(a).with_back(self.get(table, !outgoing).cloned()))
        };
        match direction {
            crate::ast::RelationshipDirection::Outgoing => directed(true),
            crate::ast::RelationshipDirection::Incoming => directed(false),
            crate::ast::RelationshipDirection::Undirected => self
                .get(table, true)
                .zip(self.get(table, false))
                .map(|(out, inc)| Neighbors::undirected(out.clone(), inc.clone())),
        }
    }
}

/// The neighbours one expansion follows: one adjacency for a directed pattern, or
/// the outgoing and incoming adjacencies of the same relationship type for an
/// undirected one. Undirected expansion visits outgoing neighbours, then incoming
/// ones, skipping self-loops the second time so each edge matches once from each
/// end and a self-loop once: the same rows as the join path's reversed-edge scan.
#[derive(Debug, Clone)]
pub struct Neighbors {
    forward: Arc<Adjacency>,
    reverse: Option<Arc<Adjacency>>,
    /// A directed hop's edges keyed by their other end (see [`Self::flipped`]).
    back: Option<Arc<Adjacency>>,
}

/// Occurrence offsets are sufficient to pause even a high-degree source row.
#[derive(Clone, Copy, Default)]
pub(crate) struct NeighborPosition {
    pub(super) forward: usize,
    pub(super) reverse: usize,
}

impl Neighbors {
    pub fn directed(adjacency: Arc<Adjacency>) -> Self {
        Self {
            forward: adjacency,
            reverse: None,
            back: None,
        }
    }

    pub fn undirected(outgoing: Arc<Adjacency>, incoming: Arc<Adjacency>) -> Self {
        Self {
            forward: outgoing,
            reverse: Some(incoming),
            back: None,
        }
    }

    /// The same directed hop, with `back` (the adjacency of the other direction) kept
    /// for closing edges.
    pub(crate) fn with_back(mut self, back: Option<Arc<Adjacency>>) -> Self {
        self.back = back;
        self
    }

    /// These edges listed from their other end, with the same edge rows: for a closing
    /// edge, whose two ends are both bound, either end's list holds its edges.
    pub(super) fn flipped(&self) -> Option<Neighbors> {
        match &self.reverse {
            // Undirected: each end's outgoing and incoming lists cover the same edges.
            Some(_) => Some(self.clone()),
            None => self.back.clone().map(Neighbors::directed),
        }
    }

    pub fn for_each_neighbor(&self, key: i64, f: impl FnMut(u64)) {
        self.neighbors_from(key, &mut NeighborPosition::default())
            .for_each(f);
    }

    #[inline(always)]
    pub(crate) fn neighbors_from<'a>(
        &'a self,
        key: i64,
        position: &'a mut NeighborPosition,
    ) -> impl Iterator<Item = u64> + 'a {
        self.candidates_from::<false>(key, position)
            .flatten()
            .map(|(n, _)| n)
    }

    /// `(neighbour, edge row)` candidates, with edge rows only when `ROWS`. Borrow each
    /// adjacency once while exposing tombstones and suppressed self-loops as work.
    #[inline(always)]
    pub(crate) fn candidates_from<'a, const ROWS: bool>(
        &'a self,
        key: i64,
        position: &'a mut NeighborPosition,
    ) -> impl Iterator<Item = Option<(u64, u64)>> + 'a {
        let forward = self
            .forward
            .candidates_from::<ROWS>(key, &mut position.forward);
        let reverse = self
            .reverse
            .as_ref()
            .map(|r| r.candidates_from::<ROWS>(key, &mut position.reverse));
        forward.chain(
            reverse
                .into_iter()
                .flatten()
                .map(move |candidate| candidate.filter(|&(n, _)| n as i64 != key)),
        )
    }

    /// An upper bound on the edges a hop from `key` visits.
    pub(super) fn degree_bound(&self, key: i64) -> usize {
        let reverse = self.reverse.as_ref().map_or(0, |r| r.degree_bound(key));
        self.forward.degree_bound(key) + reverse
    }

    /// An upper bound on the edges a hop from any key visits.
    pub(super) fn max_degree_bound(&self) -> usize {
        let reverse = self.reverse.as_ref().map_or(0, |r| r.max_degree_bound());
        self.forward.max_degree_bound().saturating_add(reverse)
    }

    /// Edges visited over all keys (self-loops count once per direction in this estimate).
    pub fn num_edges(&self) -> u64 {
        self.forward.num_edges() + self.reverse.as_ref().map_or(0, |r| r.num_edges())
    }

    /// Base CSR when this hop is directed and has no delta outside `base`.
    #[inline(always)]
    pub(super) fn directed_base(&self) -> Option<&CsrBase> {
        if self.reverse.is_none() && self.forward.has_no_delta() {
            Some(&self.forward.base)
        } else {
            None
        }
    }

    pub(super) fn is_undirected(&self) -> bool {
        self.reverse.is_some()
    }

    /// Mean neighbours per source key over the base CSRs: a planning estimate.
    pub(super) fn mean_degree(&self) -> f64 {
        let degree = |a: &Adjacency| a.base_edges() as f64 / a.num_sources().max(1) as f64;
        degree(&self.forward) + self.reverse.as_deref().map_or(0.0, degree)
    }

    pub(crate) fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.forward, &other.forward)
            && match (&self.reverse, &other.reverse) {
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                (None, None) => true,
                _ => false,
            }
    }
}

#[cfg(test)]
mod parallel_sort_tests {
    use super::*;

    fn build_serial_reference(edges: &[(i64, u64, u64)]) -> Adjacency {
        let mut sorted = edges.to_vec();
        sorted.sort_unstable_by_key(|&(key, _, row)| (key, row));
        let mut keys = Vec::new();
        let mut sources = Vec::new();
        for (i, &(key, _, row)) in sorted.iter().enumerate() {
            if keys.last() != Some(&key) {
                keys.push(key);
                sources.push((row, i));
            }
        }
        let compact = u32::try_from(sorted.len()).is_ok();
        let bitmap = keys.len() == sorted.len() && compact && wants_bitmap(&keys);
        let direct = !bitmap && compact && direct_span(&keys).is_some();
        if !bitmap && !direct {
            sources.sort_unstable_by_key(|&(first_row, _)| first_row);
        }
        let mut offsets = Vec::with_capacity(sources.len() + 1);
        let mut rows = Vec::with_capacity(sorted.len());
        let narrow_min = target_bounds(sorted.iter().map(|&(_, to, _)| to))
            .filter(|&(lo, hi)| hi.abs_diff(lo) <= u64::from(u32::MAX))
            .map(|(lo, _)| lo);
        let neighbors = if let Some(min) = narrow_min {
            let base = min as u64;
            let mut deltas = Vec::with_capacity(sorted.len());
            for (slot, &(_, start)) in sources.iter().enumerate() {
                let key = sorted[start].0;
                keys[slot] = key;
                offsets.push(deltas.len() as u64);
                for &(_, to, row) in sorted[start..].iter().take_while(|e| e.0 == key) {
                    deltas.push(to.wrapping_sub(base) as u32);
                    rows.push(row);
                }
            }
            offsets.push(deltas.len() as u64);
            Targets::Narrow {
                min,
                deltas: deltas.into(),
            }
        } else {
            let mut wide = Vec::with_capacity(sorted.len());
            for (slot, &(_, start)) in sources.iter().enumerate() {
                let key = sorted[start].0;
                keys[slot] = key;
                offsets.push(wide.len() as u64);
                for &(_, to, row) in sorted[start..].iter().take_while(|e| e.0 == key) {
                    wide.push(to);
                    rows.push(row);
                }
            }
            offsets.push(wide.len() as u64);
            Targets::Wide(wide.into())
        };
        let edge_rows = PackedU64::pack(&rows);
        let base = CsrBase::from_slices(&keys, &offsets, neighbors, edge_rows, bitmap, None)
            .expect("keys are distinct");
        Adjacency::over(base)
    }

    fn assert_persisted_array_eq(a: &PersistedArray, b: &PersistedArray) {
        match (a, b) {
            (PersistedArray::U32(x), PersistedArray::U32(y)) => assert_eq!(x.as_ref(), y.as_ref()),
            (PersistedArray::U64(x), PersistedArray::U64(y)) => assert_eq!(x.as_ref(), y.as_ref()),
            _ => panic!("mismatched PersistedArray width"),
        }
    }

    fn assert_adjacency_identical(actual: &Adjacency, expected: &Adjacency, probe_keys: &[i64]) {
        assert_eq!(actual.persist_layout(), expected.persist_layout());
        assert_eq!(actual.num_sources(), expected.num_sources());
        assert_eq!(actual.base_edges(), expected.base_edges());
        assert_eq!(actual.max_degree_bound(), expected.max_degree_bound());

        let actual_parts = actual.persist_parts();
        let expected_parts = expected.persist_parts();
        assert_persisted_array_eq(&actual_parts.source_a, &expected_parts.source_a);
        assert_persisted_array_eq(&actual_parts.source_b, &expected_parts.source_b);
        assert_persisted_array_eq(&actual_parts.targets, &expected_parts.targets);
        for (a, e) in actual_parts
            .edge_rows
            .iter()
            .zip(expected_parts.edge_rows.iter())
        {
            assert_eq!(a.as_ref(), e.as_ref());
        }

        for &key in probe_keys {
            let mut got = Vec::new();
            let mut want = Vec::new();
            actual
                .candidates_from::<true>(key, &mut 0)
                .flatten()
                .for_each(|x| got.push(x));
            expected
                .candidates_from::<true>(key, &mut 0)
                .flatten()
                .for_each(|x| want.push(x));
            assert_eq!(got, want, "mismatch for key={key}");
        }

        // Format 4 persistence round-trip preserves identical neighbors and edge rows.
        let reloaded = Adjacency::from_persisted_parts(
            actual.persist_layout(),
            actual_parts.source_a,
            actual_parts.source_b,
            actual_parts.targets,
            actual_parts.edge_rows,
        )
        .expect("Format 4 parts must reload cleanly");
        for &key in probe_keys {
            let mut got = Vec::new();
            let mut want = Vec::new();
            reloaded
                .candidates_from::<true>(key, &mut 0)
                .flatten()
                .for_each(|x| got.push(x));
            expected
                .candidates_from::<true>(key, &mut 0)
                .flatten()
                .for_each(|x| want.push(x));
            assert_eq!(got, want, "Format 4 reload mismatch for key={key}");
        }
    }

    #[test]
    fn sort_helper_matches_serial_below_and_above_threshold() {
        for len in [
            0,
            1,
            17,
            PARALLEL_SORT_MIN_LEN - 1,
            PARALLEL_SORT_MIN_LEN + 137,
        ] {
            let mut state = 0x9e37_79b9_7f4a_7c15_u64;
            let mut input: Vec<(i64, u64)> = (0..len)
                .map(|i| {
                    state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                    let key = (state as i64) % 4096;
                    (key, i as u64)
                })
                .collect();
            let mut expected = input.clone();
            sort_unstable_by_key_auto(&mut input, |&(k, r)| (k, r));
            expected.sort_unstable_by_key(|&(k, r)| (k, r));
            assert_eq!(input, expected, "mismatch at len={len}");
        }
    }

    #[test]
    fn parallel_csr_build_matches_serial_for_sparse_sources_and_edge_cases() {
        // Exceed PARALLEL_SORT_MIN_LEN for both `edges` and sparse `scratch.sources`
        // (wide signed stride forces `Sources::Ranges`, exercising the auxiliary source sort).
        let n_sources = PARALLEL_SORT_MIN_LEN + 64;
        let mut edges = Vec::with_capacity(n_sources + 20);
        let mut state = 0xd1b5_4a32_d192_ed03_u64;
        for i in 0..n_sources {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            // Sparse signed keys across fragments so neither Bitmap nor Direct triggers.
            let src = ((i as i64) * 1_000_003).wrapping_sub(50_000_000_000);
            let dst = (state as i64) % 100_000;
            let frag = ((i % 4) as u64) << 32;
            let row = frag | ((n_sources - i) as u64);
            edges.push((src, dst as u64, row));
        }
        // Add signed extremes, parallel self-loops, and ties on source key with distinct rows.
        let base_row = 5_u64 << 32;
        edges.extend_from_slice(&[
            (i64::MIN, i64::MIN as u64, base_row | 30),
            (i64::MIN, i64::MIN as u64, base_row | 10),
            (i64::MIN, i64::MAX as u64, base_row | 20),
            (i64::MAX, i64::MAX as u64, base_row | 40),
            (i64::MAX, i64::MIN as u64, base_row | 5),
            (0, 0, base_row | 100),
            (0, 0, base_row | 50),
            (0, 42, base_row | 75),
        ]);
        // Deterministic shuffle so input is out of order.
        for i in (1..edges.len()).rev() {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            let j = (state as usize) % (i + 1);
            edges.swap(i, j);
        }

        let mut scratch = AdjacencyScratch::default();
        scratch.edges.extend_from_slice(&edges);
        let actual = Adjacency::from_scratch(&mut scratch);
        let expected = build_serial_reference(&edges);

        assert_eq!(actual.persist_layout().sources, PersistedSources::Compact);
        let probes = [
            i64::MIN,
            i64::MAX,
            0,
            -50_000_000_000,
            ((n_sources as i64 - 1) * 1_000_003).wrapping_sub(50_000_000_000),
            123_456_789,
        ];
        assert_adjacency_identical(&actual, &expected, &probes);
    }

    #[test]
    fn parallel_csr_build_matches_serial_for_already_sorted_and_below_threshold() {
        // Already-sorted dense graph above threshold (Direct + Narrow layout).
        let n = PARALLEL_SORT_MIN_LEN + 128;
        let sorted_edges: Vec<(i64, u64, u64)> = (0..n)
            .map(|i| {
                let src = (i / 2) as i64;
                let dst = ((i * 7) % 10_000) as u64;
                (src, dst, i as u64)
            })
            .collect();
        let mut scratch = AdjacencyScratch::default();
        scratch.edges.extend_from_slice(&sorted_edges);
        let actual = Adjacency::from_scratch(&mut scratch);
        let expected = build_serial_reference(&sorted_edges);
        assert!(matches!(
            actual.persist_layout().sources,
            PersistedSources::Direct { .. }
        ));
        assert_adjacency_identical(&actual, &expected, &[0, 1, 1024, (n / 2 - 1) as i64, -1]);

        // Below threshold (serial branch) with parallel self-loops and ties.
        let small_edges = vec![
            (10, 10, 4),
            (10, 10, 1),
            (10, 20, 2),
            (-5, i64::MAX as u64, 3),
        ];
        scratch.clear();
        scratch.edges.extend_from_slice(&small_edges);
        let small_actual = Adjacency::from_scratch(&mut scratch);
        let small_expected = build_serial_reference(&small_edges);
        assert_adjacency_identical(&small_actual, &small_expected, &[-5, 10, 99]);
    }
}
