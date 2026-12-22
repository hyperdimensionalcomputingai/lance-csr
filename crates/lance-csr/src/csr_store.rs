// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright The Lance Authors

//! Persisted CSR files, for engines built with `persist_csr`.
//!
//! The base CSR of a relationship dataset is stored inside the dataset's own
//! directory, one Arrow IPC file per dataset version: `_lance_csr/<version>.arrow`.
//! Lance's `cleanup_old_versions()` deletes only the files it recognises (data,
//! index, deletion and transaction files, temporary manifests), so it leaves this
//! folder alone.
//!
//! The file preserves the base CSR's compact in-memory layout: direct 32-bit degrees,
//! unit-degree keys, compact 32-bit degrees, or wide 64-bit offsets; 32-bit target
//! deltas or 64-bit target values; and the packed edge-row arrays (see
//! [`crate::csr_index::PackedU64`]). The schema has one `UInt32` column, `values`, and
//! the file is a sequence of [`ARRAYS`]-many record batches of different lengths, one
//! array each, for the outgoing then the incoming direction (64-bit arrays are stored as
//! little-endian `u32` pairs without copying on little-endian hosts). Every batch is
//! zstd-compressed. The arrays are not meant to be read on their own; this module is
//! their only reader.
//!
//! The schema metadata records the dataset version, the endpoint columns and fields,
//! each direction's compact layout, and the fragments the base was built from, so
//! [`edge_changes_since`] can bring an older file up to date. A file is used only if it
//! parses, every array is well formed and its endpoint fields match; anything else is
//! ignored and the CSR is rebuilt.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::{Array, AsArray, RecordBatch, UInt32Array};
use arrow::buffer::{Buffer, ScalarBuffer};
use arrow::datatypes::{DataType, Field, Schema, UInt32Type};
use arrow::ipc::convert::fb_to_schema;
use arrow::ipc::reader::{read_footer_length, FileDecoder};
use arrow::ipc::root_as_footer;
use arrow::ipc::writer::{FileWriter, IpcWriteOptions};
use arrow::ipc::CompressionType;
use lance::dataset::Dataset;
use lance_table::format::Fragment;
use object_store::path::Path;

use crate::csr_expand::{
    endpoint_fields, ranges_bytes, Adjacency, DirectionLayout, EndpointFields, PersistedArray,
    PersistedDirection, PersistedSources,
};
use crate::error::{GraphError, Result};

/// Folder at the dataset root that holds the files.
const DIR: &str = "_lance_csr";
/// Bumped whenever the layout changes; files of another format are ignored.
const FORMAT: &str = "4";
/// Arrays per direction: two source arrays, targets, then the bases, headers and words
/// of the packed edge rows.
const ARRAYS: usize = 6;

const KEY_FORMAT: &str = "lance_csr.format";
const KEY_VERSION: &str = "lance_csr.version";
const KEY_ENDPOINTS: &str = "lance_csr.endpoints";
const KEY_FIELDS: &str = "lance_csr.fields";
const KEY_FRAGMENTS: &str = "lance_csr.fragments";
const KEY_LAYOUTS: &str = "lance_csr.layouts";

/// A base CSR read from a file, with what is needed to bring it up to date.
pub(crate) struct StoredCsr {
    /// Dataset version the base was built from.
    pub version: u64,
    pub fragments: Vec<Fragment>,
    pub fields: EndpointFields,
    pub outgoing: Adjacency,
    pub incoming: Adjacency,
}

fn store_error(message: String) -> GraphError {
    GraphError::ExecutionError {
        message,
        location: snafu::Location::new(file!(), line!(), column!()),
    }
}

/// `<dataset base>/_lance_csr`. Lance exposes `<base>/data` but not the base itself.
fn dir(ds: &Dataset) -> Path {
    let data = ds.data_dir();
    let parts: Vec<_> = data.parts().collect();
    Path::from_iter(parts[..parts.len().saturating_sub(1)].iter().cloned()).join(DIR)
}

fn file_path(ds: &Dataset, version: u64) -> Path {
    dir(ds).join(format!("{version}.arrow"))
}

/// Versions of the files in `_lance_csr`, unsorted.
async fn stored_versions(ds: &Dataset) -> Vec<u64> {
    let Ok(store) = ds.object_store(None).await else {
        return Vec::new();
    };
    // A missing folder lists as empty or fails, depending on the store.
    store
        .read_dir(dir(ds))
        .await
        .unwrap_or_default()
        .iter()
        .filter_map(|name| name.strip_suffix(".arrow")?.parse().ok())
        .collect()
}

/// The newest stored base at or before `ds`'s version for columns `src -> dst`, or
/// `None` when there is none or it can't be used.
pub(crate) async fn load(ds: &Dataset, src: &str, dst: &str) -> Option<StoredCsr> {
    let current = ds.manifest().version;
    let version = stored_versions(ds)
        .await
        .into_iter()
        .filter(|&v| v <= current)
        .max()?;
    let store = ds.object_store(None).await.ok()?;
    let bytes = store.read_one_all(&file_path(ds, version)).await.ok()?;
    // CPU-bound (zstd and the key map): off the async task, so several types decode at once.
    let (src, dst) = (src.to_owned(), dst.to_owned());
    let decoded = tokio::task::spawn_blocking(move || decode(Buffer::from(bytes), &src, &dst));
    // A decode that panics on a corrupt file is ignored like any other unusable file, so the
    // CSR is rebuilt instead of the panic reaching the query.
    match decoded.await {
        Ok(Ok(stored)) if stored.version == version => Some(stored),
        Ok(Ok(_)) => None,
        Ok(Err(e)) => {
            log::warn!("Ignoring stored CSR {version} of {}: {e}", ds.uri());
            None
        }
        Err(e) => {
            log::warn!(
                "Ignoring stored CSR {version} of {}: decoding failed: {e}",
                ds.uri()
            );
            None
        }
    }
}

/// Write the base CSR of `ds` at its pinned version, then delete older files.
///
/// `outgoing` and `incoming` must have no delta: they are the full build of `ds`.
pub(crate) async fn save(
    ds: &Dataset,
    src: &str,
    dst: &str,
    outgoing: &Adjacency,
    incoming: &Adjacency,
) -> Result<()> {
    let version = ds.manifest().version;
    let fields = endpoint_fields(ds, src, dst)
        .ok_or_else(|| store_error(format!("No endpoint columns {src}, {dst}")))?;
    let fragments: Vec<Fragment> = ds
        .get_fragments()
        .into_iter()
        .map(|f| f.metadata().clone())
        .collect();
    let store = ds
        .object_store(None)
        .await
        .map_err(|e| store_error(format!("Lance: {e}")))?;
    // Encoding takes seconds on large graphs: find out first that the folder takes writes
    // (read-only storage or credentials fail here). A probe left behind is never listed.
    let probe = dir(ds).join(".write-probe");
    store
        .put(&probe, &[])
        .await
        .map_err(|e| store_error(format!("Failed to write {probe}: {e}")))?;
    let _ = store.delete(&probe).await;
    let bytes = encode(version, src, dst, &fields, &fragments, outgoing, incoming)?;

    let path = file_path(ds, version);
    // shortcut: the compressed file is held whole in memory before the upload (150 MiB for SF1); write it through a multipart upload if files get much larger.
    let payload = object_store::PutPayload::from(bytes);
    let put = store.put_if_absent(&path, payload.clone()).await;
    let put = match put {
        // An earlier file for this version wasn't usable (we only save after a build),
        // or another process just wrote the same content; replace it either way.
        Err(object_store::Error::AlreadyExists { .. }) => {
            store
                .delete(&path)
                .await
                .map_err(|e| store_error(format!("Lance: {e}")))?;
            store.put_if_absent(&path, payload).await
        }
        other => other,
    };
    put.map_err(|e| store_error(format!("Failed to write {path}: {e}")))?;

    for old in stored_versions(ds)
        .await
        .into_iter()
        .filter(|&v| v < version)
    {
        // Best effort: a file left behind is ignored once a newer one exists.
        let _ = store.delete(&file_path(ds, old)).await;
    }
    Ok(())
}

/// Delete every stored CSR file of `ds`, and the folder where the store allows it.
/// Returns how many files were deleted.
pub(crate) async fn delete_all(ds: &Dataset) -> Result<usize> {
    let store = ds
        .object_store(None)
        .await
        .map_err(|e| store_error(format!("Lance: {e}")))?;
    let mut deleted = 0;
    for version in stored_versions(ds).await {
        store
            .delete(&file_path(ds, version))
            .await
            .map_err(|e| store_error(format!("Failed to delete a stored CSR: {e}")))?;
        deleted += 1;
    }
    // Object stores have no folders; on local disk this drops the now empty one.
    let _ = store.remove_dir_all(dir(ds)).await;
    Ok(deleted)
}

pub(crate) fn encode(
    version: u64,
    src: &str,
    dst: &str,
    fields: &EndpointFields,
    fragments: &[Fragment],
    outgoing: &Adjacency,
    incoming: &Adjacency,
) -> Result<Vec<u8>> {
    let failed = |e: arrow::error::ArrowError| store_error(format!("Failed to encode CSR: {e}"));
    let layouts = [outgoing.persist_layout(), incoming.persist_layout()];
    let metadata = HashMap::from([
        (KEY_FORMAT.to_string(), FORMAT.to_string()),
        (KEY_VERSION.to_string(), version.to_string()),
        (KEY_ENDPOINTS.to_string(), to_json(&[src, dst])?),
        (KEY_FIELDS.to_string(), to_json(fields)?),
        (KEY_FRAGMENTS.to_string(), to_json(fragments)?),
        (KEY_LAYOUTS.to_string(), to_json(&layouts)?),
    ]);
    let schema = Arc::new(Schema::new_with_metadata(
        vec![Field::new("values", DataType::UInt32, false)],
        metadata,
    ));
    let options = IpcWriteOptions::default()
        .try_with_compression(Some(CompressionType::ZSTD))
        .map_err(failed)?;
    let mut bytes = Vec::new();
    let mut writer =
        FileWriter::try_new_with_options(&mut bytes, &schema, options).map_err(failed)?;
    for adjacency in [outgoing, incoming] {
        for array in direction_arrays(adjacency.persist_parts()) {
            let column = Arc::new(UInt32Array::new(array, None));
            let batch = RecordBatch::try_new(schema.clone(), vec![column]).map_err(failed)?;
            writer.write(&batch).map_err(failed)?;
        }
    }
    writer.finish().map_err(failed)?;
    drop(writer);
    Ok(bytes)
}

/// The [`ARRAYS`] compact arrays of one direction as `UInt32` buffers, sharing the
/// in-memory buffers without copying on little-endian hosts.
fn direction_arrays(parts: PersistedDirection) -> [ScalarBuffer<u32>; ARRAYS] {
    let [rb, rm, rw] = parts.edge_rows;
    [
        persisted_to_u32(parts.source_a),
        persisted_to_u32(parts.source_b),
        persisted_to_u32(parts.targets),
        u64_to_u32_buffer(&rb),
        u64_to_u32_buffer(&rm),
        u64_to_u32_buffer(&rw),
    ]
}

fn persisted_to_u32(array: PersistedArray) -> ScalarBuffer<u32> {
    match array {
        PersistedArray::U32(buf) => buf,
        PersistedArray::U64(buf) => u64_to_u32_buffer(&buf),
    }
}

fn u64_to_u32_buffer(buf: &ScalarBuffer<u64>) -> ScalarBuffer<u32> {
    if buf.is_empty() {
        return ScalarBuffer::from(Vec::<u32>::new());
    }
    #[cfg(target_endian = "little")]
    {
        let raw = buf.inner();
        let bytes = buf.len().saturating_mul(std::mem::size_of::<u64>());
        if raw.as_ptr().align_offset(std::mem::align_of::<u32>()) == 0 && raw.len() >= bytes {
            return ScalarBuffer::new(raw.clone(), 0, buf.len() * 2);
        }
    }
    let mut out = Vec::with_capacity(buf.len() * 2);
    for &v in buf.iter() {
        out.push(v as u32);
        out.push((v >> 32) as u32);
    }
    out.into()
}

fn u32_to_u64_buffer(buf: ScalarBuffer<u32>) -> Option<ScalarBuffer<u64>> {
    if !buf.len().is_multiple_of(2) {
        return None;
    }
    let count = buf.len() / 2;
    if count == 0 {
        return Some(ScalarBuffer::from(Vec::<u64>::new()));
    }
    #[cfg(target_endian = "little")]
    {
        let raw = buf.inner();
        let bytes = count.saturating_mul(std::mem::size_of::<u64>());
        if raw.as_ptr().align_offset(std::mem::align_of::<u64>()) == 0 && raw.len() >= bytes {
            return Some(ScalarBuffer::new(raw.clone(), 0, count));
        }
    }
    let out: Vec<u64> = buf
        .as_chunks::<2>()
        .0
        .iter()
        .map(|w| u64::from(w[0]) | (u64::from(w[1]) << 32))
        .collect();
    Some(out.into())
}

pub(crate) fn decode(bytes: Buffer, src: &str, dst: &str) -> Result<StoredCsr> {
    let bad = |what: &str| store_error(format!("malformed CSR file: {what}"));
    let ipc = |e: arrow::error::ArrowError| store_error(format!("malformed CSR file: {e}"));
    if bytes.len() < 10 {
        return Err(bad("too short"));
    }
    let trailer = bytes.len() - 10;
    let footer_len =
        read_footer_length(bytes[trailer..].try_into().expect("10 bytes")).map_err(ipc)?;
    let footer = root_as_footer(
        &bytes[trailer
            .checked_sub(footer_len)
            .ok_or_else(|| bad("footer"))?..trailer],
    )
    .map_err(|e| store_error(format!("malformed CSR file: {e}")))?;
    let schema = Arc::new(fb_to_schema(
        footer.schema().ok_or_else(|| bad("no schema"))?,
    ));
    let meta = |key: &str| schema.metadata().get(key).ok_or_else(|| bad(key));
    if meta(KEY_FORMAT)? != FORMAT {
        return Err(bad("unknown format"));
    }
    let endpoints: [String; 2] = from_json(meta(KEY_ENDPOINTS)?)?;
    if endpoints != [src, dst] {
        return Err(bad("built for other endpoint columns"));
    }
    let version = meta(KEY_VERSION)?.parse().map_err(|_| bad(KEY_VERSION))?;
    let fields = from_json(meta(KEY_FIELDS)?)?;
    let fragments = from_json(meta(KEY_FRAGMENTS)?)?;
    let [out_layout, in_layout]: [DirectionLayout; 2] = from_json(meta(KEY_LAYOUTS)?)?;

    let blocks = footer.recordBatches().ok_or_else(|| bad("no batches"))?;
    if blocks.len() != 2 * ARRAYS {
        return Err(bad("wrong number of arrays"));
    }
    let max_bytes = max_array_bytes(&[out_layout, in_layout]);
    let decoder = FileDecoder::new(schema, footer.version());
    let mut arrays = Vec::with_capacity(blocks.len());
    for block in blocks.iter() {
        // Every field comes from the file: a negative or huge one must not wrap around.
        let range = usize::try_from(block.offset()).ok().and_then(|offset| {
            let length = usize::try_from(block.bodyLength())
                .ok()?
                .checked_add(usize::try_from(block.metaDataLength()).ok()?)?;
            (offset.checked_add(length)? <= bytes.len()).then_some((offset, length))
        });
        let Some((offset, length)) = range else {
            return Err(bad("array out of range"));
        };
        let data = bytes.slice_with_length(offset, length);
        let meta_len = usize::try_from(block.metaDataLength()).unwrap_or(usize::MAX);
        check_buffer_lengths(&data, meta_len, max_bytes).ok_or_else(|| bad("array length"))?;
        let batch = decoder
            .read_record_batch(block, &data)
            .map_err(ipc)?
            .ok_or_else(|| bad("empty batch"))?;
        let column = batch.column(0).as_primitive_opt::<UInt32Type>();
        let column = column
            .filter(|c| c.null_count() == 0)
            .ok_or_else(|| bad("array type"))?;
        arrays.push(column.values().clone());
    }
    let incoming = arrays.split_off(ARRAYS);
    Ok(StoredCsr {
        version,
        fragments,
        fields,
        outgoing: decode_direction(out_layout, arrays).ok_or_else(|| bad("outgoing arrays"))?,
        incoming: decode_direction(in_layout, incoming).ok_or_else(|| bad("incoming arrays"))?,
    })
}

/// The most bytes one array can hold under these layouts: two `u32` words per edge (a `u64`
/// array or offsets), plus a `Direct` source array no larger than `Sources::Ranges`.
fn max_array_bytes(layouts: &[DirectionLayout]) -> usize {
    layouts
        .iter()
        .map(|layout| {
            let direct = match layout.sources {
                PersistedSources::Direct { count, .. } => ranges_bytes(count),
                _ => 0,
            };
            layout
                .edges
                .saturating_add(1)
                .saturating_mul(8)
                .saturating_add(direct)
                .saturating_add(64)
        })
        .max()
        .unwrap_or(64)
}

/// `Some` when no compressed buffer of this IPC block claims more than `max` bytes. Arrow
/// allocates each buffer's stored length before decompressing it, so a damaged length (one
/// flipped byte turns "stored raw", -1, into petabytes) would abort the process there.
fn check_buffer_lengths(block: &[u8], meta_len: usize, max: usize) -> Option<()> {
    // The metadata is an optional 0xFFFFFFFF continuation, an i32 length, then the message.
    let at = if block.get(0..4)? == [0xff; 4] { 4 } else { 0 };
    let message_len =
        usize::try_from(i32::from_le_bytes(block.get(at..at + 4)?.try_into().ok()?)).ok()?;
    let message = block.get(at + 4..(at + 4).checked_add(message_len)?)?;
    let message = arrow::ipc::root_as_message(message).ok()?;
    let batch = message.header_as_record_batch()?;
    if batch.compression().is_none() {
        return Some(());
    }
    let body = block.get(meta_len..)?;
    for buffer in batch.buffers()?.iter() {
        if buffer.length() == 0 {
            continue;
        }
        let offset = usize::try_from(buffer.offset()).ok()?;
        let prefix = body.get(offset..offset.checked_add(8)?)?;
        let stored = i64::from_le_bytes(prefix.try_into().ok()?);
        if stored != -1 && usize::try_from(stored).ok()? > max {
            return None;
        }
    }
    Some(())
}

fn decode_direction(layout: DirectionLayout, arrays: Vec<ScalarBuffer<u32>>) -> Option<Adjacency> {
    let [b0, b1, b2, b3, b4, b5]: [ScalarBuffer<u32>; ARRAYS] = arrays.try_into().ok()?;
    let (source_a, source_b) = match layout.sources {
        PersistedSources::Direct { .. } => (PersistedArray::U32(b0), PersistedArray::U32(b1)),
        PersistedSources::Unit | PersistedSources::Compact => (
            PersistedArray::U64(u32_to_u64_buffer(b0)?),
            PersistedArray::U32(b1),
        ),
        PersistedSources::Wide => (
            PersistedArray::U64(u32_to_u64_buffer(b0)?),
            PersistedArray::U64(u32_to_u64_buffer(b1)?),
        ),
    };
    let targets = match layout.target_min {
        Some(_) => PersistedArray::U32(b2),
        None => PersistedArray::U64(u32_to_u64_buffer(b2)?),
    };
    let edge_rows = [
        u32_to_u64_buffer(b3)?,
        u32_to_u64_buffer(b4)?,
        u32_to_u64_buffer(b5)?,
    ];
    Adjacency::from_persisted_parts(layout, source_a, source_b, targets, edge_rows)
}

fn from_json<T: serde::de::DeserializeOwned>(text: &str) -> Result<T> {
    serde_json::from_str(text).map_err(|e| store_error(format!("malformed CSR file: {e}")))
}

fn to_json<T: serde::Serialize + ?Sized>(value: &T) -> Result<String> {
    serde_json::to_string(value).map_err(|e| store_error(format!("Failed to encode CSR: {e}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::Int64Array;
    use arrow::datatypes::Schema;

    async fn build_pair(edges: &[(i64, i64)]) -> (Adjacency, Adjacency) {
        let schema = Arc::new(Schema::new(vec![
            Field::new("src", DataType::Int64, false),
            Field::new("dst", DataType::Int64, false),
        ]));
        let src = Arc::new(Int64Array::from_iter_values(edges.iter().map(|&(s, _)| s)));
        let dst = Arc::new(Int64Array::from_iter_values(edges.iter().map(|&(_, d)| d)));
        let batch = RecordBatch::try_new(schema, vec![src, dst]).unwrap();
        let out = Adjacency::build_with_address_column(
            futures::stream::iter([Ok::<_, String>(batch.clone())]),
            "src",
            "dst",
            None,
        )
        .await
        .unwrap();
        let inc = Adjacency::build_with_address_column(
            futures::stream::iter([Ok::<_, String>(batch)]),
            "dst",
            "src",
            None,
        )
        .await
        .unwrap();
        (out, inc)
    }

    fn collect_neighbors(adj: &Adjacency, keys: &[i64]) -> Vec<(i64, Vec<u64>)> {
        keys.iter()
            .map(|&k| {
                let mut ns = Vec::new();
                adj.for_each_neighbor(k, |n| ns.push(n));
                (k, ns)
            })
            .collect()
    }

    fn dummy_fields() -> EndpointFields {
        [(0, "src".to_string()), (1, "dst".to_string())]
    }

    #[test]
    fn u64_u32_buffer_roundtrip_including_slices() {
        let full: ScalarBuffer<u64> = vec![0u64, 1, 0x0123_4567_89ab_cdef, u64::MAX, 42].into();
        let sliced = full.slice(1, 3);
        let as_u32 = u64_to_u32_buffer(&sliced);
        assert_eq!(as_u32.len(), 6);
        let back = u32_to_u64_buffer(as_u32).unwrap();
        assert_eq!(back.as_ref(), sliced.as_ref());
        assert!(u32_to_u64_buffer(ScalarBuffer::from(vec![1u32, 2, 3])).is_none());
    }

    #[tokio::test]
    async fn format4_roundtrips_dense_sparse_negative_and_empty() {
        // Dense Direct + Narrow, plus negative keys and holes.
        let dense_edges = vec![(-10, 100), (-10, 102), (-8, 101), (-7, 100)];
        let (out, inc) = build_pair(&dense_edges).await;
        assert!(matches!(
            out.persist_layout().sources,
            PersistedSources::Direct { min: -10, count: 3 }
        ));
        assert_eq!(out.persist_layout().target_min, Some(100));

        let encoded = encode(7, "src", "dst", &dummy_fields(), &[], &out, &inc).unwrap();
        let decoded = decode(Buffer::from(encoded), "src", "dst").unwrap();
        assert_eq!(decoded.version, 7);
        assert_eq!(
            collect_neighbors(&decoded.outgoing, &[-11, -10, -9, -8, -7, -6]),
            collect_neighbors(&out, &[-11, -10, -9, -8, -7, -6])
        );
        assert_eq!(
            collect_neighbors(&decoded.incoming, &[99, 100, 101, 102, 103]),
            collect_neighbors(&inc, &[99, 100, 101, 102, 103])
        );

        // Sparse Ranges + Wide targets (> u32::MAX span).
        let sparse_edges = vec![
            (i64::MIN, i64::MAX),
            (i64::MIN, 0),
            (1_000_000_000_000, -1),
            (9_000_000_000_000, i64::MIN),
        ];
        let (out, inc) = build_pair(&sparse_edges).await;
        assert_eq!(out.persist_layout().sources, PersistedSources::Compact);
        assert_eq!(out.persist_layout().target_min, None);

        let encoded = encode(2, "src", "dst", &dummy_fields(), &[], &out, &inc).unwrap();
        let decoded = decode(Buffer::from(encoded), "src", "dst").unwrap();
        let probe = [
            i64::MIN,
            -1,
            0,
            1_000_000_000_000,
            9_000_000_000_000,
            i64::MAX,
        ];
        assert_eq!(
            collect_neighbors(&decoded.outgoing, &probe),
            collect_neighbors(&out, &probe)
        );
        assert_eq!(
            collect_neighbors(&decoded.incoming, &probe),
            collect_neighbors(&inc, &probe)
        );

        // Empty graph.
        let (out, inc) = build_pair(&[]).await;
        let encoded = encode(1, "src", "dst", &dummy_fields(), &[], &out, &inc).unwrap();
        let decoded = decode(Buffer::from(encoded), "src", "dst").unwrap();
        assert_eq!(decoded.outgoing.num_sources(), 0);
        assert_eq!(decoded.incoming.num_sources(), 0);
    }

    /// A file damaged at any byte never aborts the process: before the size check, one byte
    /// made Arrow allocate petabytes. Arrow's decoder may still panic on some damage, which
    /// `load` treats like any other unusable file.
    #[tokio::test]
    async fn damaged_files_never_abort() {
        let (out, inc) = build_pair(&[(1, 2), (1, 3), (2, 3), (5, 1)]).await;
        let encoded = encode(3, "src", "dst", &dummy_fields(), &[], &out, &inc).unwrap();
        assert!(decode(Buffer::from(encoded.clone()), "src", "dst").is_ok());
        let mut refused = 0;
        for i in 0..encoded.len() {
            for byte in [0x00, 0x80, 0xff] {
                let mut damaged = encoded.clone();
                damaged[i] = byte;
                let decoded =
                    std::panic::catch_unwind(|| decode(Buffer::from(damaged), "src", "dst"));
                refused += usize::from(!matches!(decoded, Ok(Ok(_))));
            }
        }
        assert!(refused > 0);
    }

    #[test]
    fn from_persisted_parts_rejects_malformed_layouts() {
        let empty_rows = || {
            [
                ScalarBuffer::from(Vec::<u64>::new()),
                ScalarBuffer::from(Vec::<u64>::new()),
                ScalarBuffer::from(Vec::<u64>::new()),
            ]
        };
        let two_rows = crate::csr_index::PackedU64::pack(&[0, 1]).parts();

        // Direct with leading/trailing zero degree rejected.
        let bad_direct = DirectionLayout {
            sources: PersistedSources::Direct { min: 0, count: 2 },
            target_min: Some(0),
            edges: 2,
        };
        assert!(Adjacency::from_persisted_parts(
            bad_direct,
            PersistedArray::U32(vec![0, 1, 1].into()),
            PersistedArray::U32(Vec::<u32>::new().into()),
            PersistedArray::U32(vec![10, 20].into()),
            two_rows.clone(),
        )
        .is_none());

        // Direct with wrong non-empty count rejected.
        assert!(Adjacency::from_persisted_parts(
            bad_direct,
            PersistedArray::U32(vec![2].into()),
            PersistedArray::U32(Vec::<u32>::new().into()),
            PersistedArray::U32(vec![10, 20].into()),
            two_rows.clone(),
        )
        .is_none());

        // Direct with overflowing degree sum rejected.
        assert!(Adjacency::from_persisted_parts(
            bad_direct,
            PersistedArray::U32(vec![u32::MAX, 1].into()),
            PersistedArray::U32(Vec::<u32>::new().into()),
            PersistedArray::U32(vec![10, 20].into()),
            two_rows.clone(),
        )
        .is_none());

        // Compact with duplicate keys rejected.
        let compact = DirectionLayout {
            sources: PersistedSources::Compact,
            target_min: Some(0),
            edges: 2,
        };
        assert!(Adjacency::from_persisted_parts(
            compact,
            PersistedArray::U64(vec![5, 5].into()),
            PersistedArray::U32(vec![1, 1].into()),
            PersistedArray::U32(vec![1, 2].into()),
            two_rows.clone(),
        )
        .is_none());

        // Unit with mismatched edge count rejected.
        let unit = DirectionLayout {
            sources: PersistedSources::Unit,
            target_min: None,
            edges: 2,
        };
        assert!(Adjacency::from_persisted_parts(
            unit,
            PersistedArray::U64(vec![5].into()),
            PersistedArray::U32(Vec::<u32>::new().into()),
            PersistedArray::U64(vec![1, 2].into()),
            two_rows,
        )
        .is_none());

        // Direct with zero count rejected.
        let empty_direct = DirectionLayout {
            sources: PersistedSources::Direct { min: 0, count: 0 },
            target_min: None,
            edges: 0,
        };
        assert!(Adjacency::from_persisted_parts(
            empty_direct,
            PersistedArray::U32(vec![0, 0].into()),
            PersistedArray::U32(Vec::<u32>::new().into()),
            PersistedArray::U64(Vec::<u64>::new().into()),
            empty_rows(),
        )
        .is_none());
    }
}
