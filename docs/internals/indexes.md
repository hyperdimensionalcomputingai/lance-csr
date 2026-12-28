# Indexes and updates

The [custom operators](operators.md) read two in-memory indexes. Both are built from the underlying Lance dataset
and point back into it, so neither holds a copy of node or relationship properties.
[The CSR index](../csr.md) covers user-facing options and lifecycle; this page covers how the indexes are laid out
and updated incrementally.

```text
                    Lance datasets (pinned version)
         ┌───────────────────────────┬───────────────────────────┐
         │  KNOWS (src, dst, since)  │  Person (id, name, age)   │
         └─────────────┬─────────────┴─────────────┬─────────────┘
     scan src, dst,    │                           │   scan id + row id
     _rowaddr          ▼                           ▼
 ┌─────────────────────────────────────┐   ┌───────────────────────────┐
 │ Adjacency (per type, per direction) │   │ NodeRows (per label)      │
 │   key -> neighbour range            │   │   id -> Lance row id      │
 │   neighbours [2, 3, 4, 4]  raw keys │   │   (unique integer ids)    │
 │   edge rows  [row addresses]        │   └─────────────┬─────────────┘
 │   + delta: appended edges,          │                 │
 │            tombstones               │                 │
 └──────────────────┬──────────────────┘                 │
                    │ neighbours(a.id)                   │ take_rows(positions, columns)
                    └─────────────► CsrExpandExec ◄──────┘
```

## The adjacency

`Adjacency` (in `csr_expand/adjacency.rs`, over the store in `csr_index.rs`) holds one relationship type in one direction;
each type has an outgoing and an incoming one. It is built from the relationship table alone:

- source endpoint values map to their neighbour ranges through one of the [source layouts](#source-layouts);
- neighbours store the raw target endpoint values, not node-table positions, so no node-table scan is needed and
  node-table writes never invalidate the adjacency;
- each neighbour also records the row its edge came from: its Lance row address (fragment id in the high 32 bits,
  offset in the low 32), or its row number for in-memory input.

The edge row is what lets a hop fetch relationship properties with `take`, and what lets `checkout_latest()` find deleted edges
without reading the old dataset version. Edges with a null endpoint are skipped: they could never satisfy the equality
join the CSR replaces.

### Source layouts

A hop starts by finding a source key's neighbours, so each adjacency holds an index from source key to a range
of the neighbour array. A full build picks one of four layouts for that direction:

| Layout | Holds | Chosen when |
| --- | --- | --- |
| Direct | A flat `u32` offset array indexed by `key - min` (holes have equal adjacent offsets). | The direction fits in 32-bit offsets, keys are ascending, and the array is no larger than `Ranges`. |
| Bitmap | A hash-map entry per run of 64 consecutive key values that contains a source (`key >> 6`): a 64-bit bitmap with one bit per key in the run, set for each source, and the position of the first source. A key's position is that plus the number of set bits below its own. | Every source has exactly one edge, and the direction has at least a million sources and at least four sources per occupied run of 64. |
| Ranges | A hash-map entry per source: the start and end of its range, 32 bits each. No offset array is kept. | Any other direction with up to `u32::MAX` edges. |
| Wide | A hash-map entry per source holding its position, plus 64-bit offsets. | The direction has more than `u32::MAX` edges. |

The bitmap layout keeps nothing per source: with one edge each, a source's position is also its neighbour's.
That is the shape of a many-to-one relationship read from the "many" side, such as a comment's creator, where a
per-source entry is the largest part of the index. Sources with several edges would each need an offset as well,
and reading it made lookups up to 1.6 times slower than ranges on synthetic keys, so those directions keep direct
offsets or ranges.

The bitmap layout is smaller because clustered keys share an entry, but each lookup does more work than a
per-source entry. It only pays off once the per-source map is too large to stay in the CPU cache, which is why
small directions keep direct offsets or ranges. Keys with one or two sources per run of 64, such as random or
timestamp-based ids, would make it larger than ranges, so they keep ranges too. The choice is made from each
direction's own keys, not from the numeric range of the node keys, and negative keys work in every layout.

Sources are numbered, and their neighbours laid out, in the order the edge table first lists them. The direct and
bitmap layouts are the exceptions: they need key order. A query that reads a whole relationship scans the source
nodes in table order, and an edge table is often written in that same order, so the scan then reads the neighbours
in sequence. Numbering every direction by key instead made such a scan 28% slower on a synthetic graph with 4M
random ids, whose tables don't follow key order.

Deltas still hold appended edges and tombstones separately; rebuilding chooses the layout again. Full builds scan each
relationship table once, build the outgoing direction, swap endpoints in place inside the same temporary scratch
workspace to build the incoming direction, and reuse that workspace across relationship types so large build buffers are
not reallocated per direction or table. The public Rust `CsrIndex` continues to expose ordinary offsets.

### Neighbours and packed edge rows { #packed-edge-rows }

Unpacked, the neighbour and the edge row take 16 bytes per edge in each direction. Edge rows are stored packed, by
`PackedU64`: in blocks of 128 values, a block keeps its minimum and a bit width, and its values as bit-packed offsets
from that minimum. Neighbouring slots mostly come from nearby rows of the same fragment, so a block needs few bits; on
GDC SF1 edge rows take about 2 bytes per edge in each direction instead of 8, which cut the CSR's arrays from 613 to
419 MiB. Any position stays directly readable,
which traversal needs to resume partway through a list, and reading a range loads each block's header once. Plain
hops never unpack edge rows; only hops that name their relationship, and deletes applied by `checkout_latest()`, do.

Neighbours use one of two plain arrays per direction:

- **Narrow (`u32`):** when the direction's signed target range `max - min` fits in `u32`, each neighbour is stored
  as a 32-bit offset from `min` (4 bytes per edge).
- **Wide (`u64`):** when target keys span more than `u32::MAX` (for example, sparse hashed or timestamp ids),
  neighbours stay a plain `u64` array (8 bytes per edge).

Bit-packing neighbours block by block like edge rows was rejected: every hop reads neighbours, and lookup-heavy
queries got slower (custom Q30, which makes one lookup per comment into lists of one neighbour, slowed by about
22% when each lookup read a block base, header, and word). On plain delta-free directed hops, `CsrExpandExec`
hoists the source, target, and node-position layout dispatch outside the inner per-row loop.

## The node index

`NodeRows` maps each key of one node label to its Lance row id, or to its row index for an in-memory table. It is built
by scanning only the id column, reusing a single temporary buffer across labels. When all row positions fit below
`u32::MAX` and a flat `u32` array indexed by `key - min` fits within the estimated size of a `FastMap<i64, u64>`
(`map_bytes(count)`), `NodeRows` stores `Slots` (`Vec<u32>`, with `u32::MAX` marking holes). Otherwise, when no row
position equals `u64::MAX` and a flat `u64` array (`span * 8 <= map_bytes(count)`) fits within that estimate, it stores
`Slots64` (`Vec<u64>`, with `u64::MAX` marking holes). Otherwise it keeps `Map` (`FastMap<i64, u64>`). In-memory multi-batch Arrow
inputs stay as zero-copy chunks rather than being concatenated into one batch. A label whose ids aren't integers, or
aren't unique, gets no node index: a duplicate id matches several rows in a join, which a single position can't
reproduce. The node index depends only on its node table, so edge commits update only the adjacency and node commits
rebuild only the node index.

## How `checkout_latest()` diffs Lance versions { #how-checkout-latest-diffs-lance-versions }

`checkout_latest()` compares the pinned and latest versions of each relationship dataset fragment by fragment, from their
manifests:

| Fragment | Result |
| --- | --- |
| Only in the new version | Its rows are added |
| Only in the old version | Its rows are removed |
| Endpoint data files or overlays differ (a rewrite or an in-place column update) | Its old rows are removed and its new rows added |
| Only the deletion file differs | Newly deleted rows are removed when the old deletions are a subset of the new ones; if deletions disappeared, shrank, changed membership (for example after a Lance restore), or the old deletion file is no longer readable, the fragment's old rows are removed and its live rows are added |
| Endpoint data and deletions unchanged | Skipped, so schema changes to other columns cost nothing |

Removals are row addresses, matched against the edge rows the adjacency already stores, so compaction and
`cleanup_old_versions()` don't force a rebuild for fragments without an older deletion file to compare against. When a
fragment has deletion files in both versions, `checkout_latest()` reads the older deletion file to confirm the deleted
set only grew; if `cleanup_old_versions()` already removed it, the diff falls back to replacing that fragment from the
new version. If an endpoint column was dropped, recreated or retyped, the diff isn't meaningful and the adjacency is
rebuilt. [Keeping the CSR current](../csr.md#keeping-the-csr-current) shows the full decision, including the 25% rebuild
threshold.

## The delta

The base CSR is immutable and shared between snapshots through an `Arc`. `checkout_latest()` applies changes as a delta on top
of it: appended edges per source key, and tombstones stored as sorted offsets into each source's neighbours. Offsets
let readers skip deleted occurrences without copying deletion state for each query. Identical edges stay distinct
occurrences.

Each `checkout_latest()` call copies the whole delta, never the base. Snapshots must stay immutable because running queries keep using
the previous one, so the delta can't be mutated in place. The copy is bounded because the engine rebuilds once the
delta passes 25% of the base. Measured at 10 million edges with `python/benchmarks/csr_delta_accumulated.py` (twenty
appends of 1% each), a call grows from about 11 ms to about 80 ms as the delta reaches 20%, against 1.2 to 1.6 s
for a full rebuild.

??? note "Alternatives that were tried and rejected"

    - **Shared, immutable delta layers merged like a binary counter.** The median call fell from 74 to 32 ms, but merge
      cascades spiked to 298 ms, lookups got 5 to 25% slower, and the code was about 60 lines larger.
    - **A persistent hash map (`imbl`).** No spikes and one lookup, but about five new crates and `unsafe` code to
      trust.

    Revisit this if calls to `checkout_latest()` become frequent on graphs far larger than 10 million edges, or if the rebuild threshold
    is raised.

The base and delta map onto Lance's own index design: the delta plays the part of Lance's unindexed rows, and
`optimize_csr()` the part of `optimize_indices()`. [Rebuilding the CSR with `optimize_csr()`](../csr.md#rebuilding-the-csr) has the
full comparison.

## Stored CSR files

With `persist_csr=True` (see [Storing the CSR](../csr.md#storing-the-csr)), `csr_store.rs` writes the base of both
adjacencies after every full build of a Lance relationship dataset, to `_lance_csr/<version>.arrow` at the dataset's
root. The file preserves each direction's compact in-memory layout without unpacking 32-bit target deltas to 64 bits.
It is an Arrow IPC file with one `UInt32` column, `values`, and twelve record batches of different lengths, one array
each, six per direction (outgoing first), with 64-bit arrays stored as little-endian `u32` pairs:

| Batch | Holds |
| --- | --- |
| 1 | Source array A: per-slot `u32` degrees for `Direct`, or source keys (`i64` bit-cast) in CSR position order for `Unit`, `Compact`, and `Wide` |
| 2 | Source array B: empty for `Direct` and `Unit`, per-source `u32` degrees for `Compact`, or `u64` offsets for `Wide` |
| 3 | Neighbours: `u32` target deltas when narrow, or `u64` target values when wide |
| 4 to 6 | Packed edge rows: block bases, block headers (start bit and width), bit-packed words |

Storing per-source `u32` degrees for `Direct` and `Compact` instead of cumulative offsets lets zstd compress them
several times smaller, and a load reconstructs the offsets or ranges in a single checked pass. Narrow target deltas
and packed edge-row arrays share their in-memory buffers on save and load without copying on little-endian hosts.

The arrays only make sense to `csr_store.rs`, which validates every one before use; reading the file with pyarrow gives
the raw parts, not neighbour lists. The schema metadata records the format (currently format 4), the dataset version,
the endpoint column names, their Lance field ids and types, each direction's source and target layout, and the
fragments the base was built from. The delta is never stored.

When an engine starts, it reads the newest file at or before the pinned version. It then diffs that file's fragments against the pinned version, as `checkout_latest()` diffs two versions (see
[How `checkout_latest()` diffs Lance versions](#how-checkout-latest-diffs-lance-versions)), so the file's own version doesn't need to
exist any more. An empty diff uses the file as it is; otherwise the changes become the delta, under the same 25%
threshold. Rebuilds after startup (from `checkout_latest()` or `optimize_csr()`) don't look for a file, since the stored base
is the one the engine already holds, but they do store the new one.

Every batch is compressed with zstd, Arrow IPC's own buffer compression, on top of the packing. A load decompresses
the arrays, checks them, and builds each direction's [source layout](#source-layouts) directly. Files written in an
older format carry an older format number, are ignored, and the next full build replaces them. That work is CPU-bound, so
each load decodes on Tokio's blocking pool and relationship types load concurrently, up to one per core, while the
node indexes scan on the engine's task. At most 10 load at once: each holds its compressed file and decode buffers
until it finishes, so peak memory would otherwise grow with the core count. Deltas and full builds gain nothing from overlapping there, so they still run
one type at a time, and each `build_ms` measures one build. Writes go through the dataset's object store with `put_if_absent`, which
publishes the whole file at once on local disk and object storage; the compressed file is encoded in memory first.
Encoding takes seconds on large graphs, so the store first writes and deletes an empty `.write-probe` in
`_lance_csr`: read-only storage fails immediately at the probe, before encoding begins. With `persist_csr="load"`
nothing is written at all.
