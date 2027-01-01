# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Benchmark keeping string business IDs while traversing integer CSR keys.

Generates a deterministic Entity/Document/MENTIONS graph with Unicode string IDs
and repeat edges, builds separate derived tables with monotonic int64 traversal
keys (preserving string IDs on node tables for parameters and results), and
measures in a fresh subprocess per (storage, mode):

- preparation time to build the string-to-integer map and derived tables;
- Arrow in-memory bytes and Lance on-disk bytes (original vs derived + map);
- startup time and peak RSS (at startup and after queries);
- warm median/p95 query latency for an anchored neighbour lookup, a two-hop
  co-occurrence query, and a broad aggregation.

Results are verified for exact equality including multiplicity across modes.

    uv run --with lance-csr --with pylance --with numpy \\
        python python/benchmarks/string_id_csr.py --data /tmp/string-id-csr-bench
"""

from __future__ import annotations

import argparse
import hashlib
import json
import resource
import shutil
import statistics
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path

QUERIES = {
    "anchored_neighbour": (
        "MATCH (d:Document {doc_id: $doc_id})-[:MENTIONS]->(e:Entity) "
        "RETURN e.entity_id AS entity_id"
    ),
    "two_hop_cooccurrence": (
        "MATCH (e1:Entity {entity_id: $entity_id})<-[:MENTIONS]-(d:Document)"
        "-[:MENTIONS]->(e2:Entity) "
        "WHERE e1.entity_id <> e2.entity_id "
        "RETURN e2.entity_id AS entity_id"
    ),
    "broad_aggregation": (
        "MATCH (d:Document)-[:MENTIONS]->(e:Entity) "
        "RETURN e.entity_id AS entity_id, count(*) AS mentions"
    ),
}


def dir_size_bytes(path: Path) -> int:
    return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())


def result_digest(table) -> str:
    counts = Counter(tuple(row.values()) for row in table.to_pylist())
    payload = json.dumps(
        sorted(counts.items()), ensure_ascii=False, separators=(",", ":")
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def summary(samples: list[float]) -> dict[str, float]:
    ordered = sorted(samples)
    p95 = ordered[min(len(ordered) - 1, round(0.95 * (len(ordered) - 1)))]
    return {"median_ms": statistics.median(ordered) * 1e3, "p95_ms": p95 * 1e3}


def make_string_ids(prefix: str, count: int) -> list[str]:
    tags = ("café", "東京", "naïve", "αβγ", "müller")
    return [f"{prefix}:{tags[i % len(tags)]}-{i:07d}" for i in range(count)]


def prepare_fixture(
    root: Path, docs: int, entities: int, mentions: int, seed: int
) -> dict:
    import lance
    import numpy as np
    import pyarrow as pa

    if root.exists():
        shutil.rmtree(root)
    root.mkdir(parents=True, exist_ok=True)
    orig_dir = root / "original"
    derived_dir = root / "derived"
    map_dir = root / "maps"
    orig_dir.mkdir()
    derived_dir.mkdir()
    map_dir.mkdir()

    rng = np.random.default_rng(seed)

    # 1. Generate original string-key tables with Unicode IDs and repeat edges.
    entity_ids = make_string_ids("ent", entities)
    doc_ids = make_string_ids("doc", docs)
    entity_table = pa.table(
        {
            "entity_id": pa.array(entity_ids, type=pa.string()),
            "name": pa.array(
                [f"Entity {i}" for i in range(entities)], type=pa.string()
            ),
        }
    )
    doc_table = pa.table(
        {
            "doc_id": pa.array(doc_ids, type=pa.string()),
            "title": pa.array([f"Document {i}" for i in range(docs)], type=pa.string()),
        }
    )
    doc_idx = rng.integers(0, docs, size=mentions, dtype=np.int64)
    ent_idx = rng.integers(0, entities, size=mentions, dtype=np.int64)
    # Force duplicate (doc, entity) pairs to preserve repeat-edge multiplicity.
    if mentions >= 20:
        doc_idx[:10] = doc_idx[0]
        ent_idx[:10] = ent_idx[0]
    mention_doc_ids = [doc_ids[i] for i in doc_idx.tolist()]
    mention_ent_ids = [entity_ids[i] for i in ent_idx.tolist()]
    positions = rng.integers(0, 1000, size=mentions, dtype=np.int32)
    mention_table = pa.table(
        {
            "doc_id": pa.array(mention_doc_ids, type=pa.string()),
            "entity_id": pa.array(mention_ent_ids, type=pa.string()),
            "position": pa.array(positions, type=pa.int32()),
        }
    )

    # 2. Measure preparation: explicit dict map, validation, and derived Arrow tables.
    t_prep_start = time.perf_counter()
    entity_map: dict[str, int] = {}
    entity_keys: list[int] = []
    for raw in entity_table["entity_id"].to_pylist():
        if raw is None or raw in entity_map:
            raise ValueError(f"Invalid or duplicate Entity ID: {raw!r}")
        key = len(entity_map)
        entity_map[raw] = key
        entity_keys.append(key)

    doc_map: dict[str, int] = {}
    doc_keys: list[int] = []
    for raw in doc_table["doc_id"].to_pylist():
        if raw is None or raw in doc_map:
            raise ValueError(f"Invalid or duplicate Document ID: {raw!r}")
        key = len(doc_map)
        doc_map[raw] = key
        doc_keys.append(key)

    mention_doc_keys: list[int] = []
    for raw in mention_table["doc_id"].to_pylist():
        key = doc_map.get(raw)
        if key is None:
            raise ValueError(f"Missing Document endpoint: {raw!r}")
        mention_doc_keys.append(key)

    mention_entity_keys: list[int] = []
    for raw in mention_table["entity_id"].to_pylist():
        key = entity_map.get(raw)
        if key is None:
            raise ValueError(f"Missing Entity endpoint: {raw!r}")
        mention_entity_keys.append(key)

    derived_entity = entity_table.append_column(
        "entity_key", pa.array(entity_keys, type=pa.int64())
    )
    derived_doc = doc_table.append_column(
        "doc_key", pa.array(doc_keys, type=pa.int64())
    )
    derived_mention = pa.table(
        {
            "doc_key": pa.array(mention_doc_keys, type=pa.int64()),
            "entity_key": pa.array(mention_entity_keys, type=pa.int64()),
            "position": mention_table["position"],
        }
    )
    entity_map_table = pa.table(
        {
            "id": pa.array(list(entity_map.keys()), type=pa.string()),
            "key": pa.array(list(entity_map.values()), type=pa.int64()),
        }
    )
    doc_map_table = pa.table(
        {
            "id": pa.array(list(doc_map.keys()), type=pa.string()),
            "key": pa.array(list(doc_map.values()), type=pa.int64()),
        }
    )
    prep_arrow_ms = (time.perf_counter() - t_prep_start) * 1e3

    # Write original Lance datasets.
    lance.write_dataset(entity_table, orig_dir / "entity.lance", mode="overwrite")
    lance.write_dataset(doc_table, orig_dir / "document.lance", mode="overwrite")
    lance.write_dataset(mention_table, orig_dir / "mentions.lance", mode="overwrite")

    # Measure writing derived Lance datasets + durable mapping tables.
    t_write_start = time.perf_counter()
    lance.write_dataset(derived_entity, derived_dir / "entity.lance", mode="overwrite")
    lance.write_dataset(derived_doc, derived_dir / "document.lance", mode="overwrite")
    lance.write_dataset(
        derived_mention, derived_dir / "mentions.lance", mode="overwrite"
    )
    lance.write_dataset(
        entity_map_table, map_dir / "entity_map.lance", mode="overwrite"
    )
    lance.write_dataset(doc_map_table, map_dir / "doc_map.lance", mode="overwrite")
    prep_lance_write_ms = (time.perf_counter() - t_write_start) * 1e3

    anchor_doc_id = doc_ids[int(doc_idx[0])]
    anchor_entity_id = entity_ids[int(ent_idx[0])]

    meta = {
        "docs": docs,
        "entities": entities,
        "mentions": mentions,
        "seed": seed,
        "anchor_doc_id": anchor_doc_id,
        "anchor_entity_id": anchor_entity_id,
        "prep_arrow_ms": round(prep_arrow_ms, 2),
        "prep_lance_write_ms": round(prep_lance_write_ms, 2),
        "arrow_bytes": {
            "original": entity_table.nbytes + doc_table.nbytes + mention_table.nbytes,
            "derived": derived_entity.nbytes
            + derived_doc.nbytes
            + derived_mention.nbytes,
            "maps": entity_map_table.nbytes + doc_map_table.nbytes,
            "original_mentions": mention_table.nbytes,
            "derived_mentions": derived_mention.nbytes,
        },
        "lance_bytes": {
            "original": dir_size_bytes(orig_dir),
            "derived": dir_size_bytes(derived_dir),
            "maps": dir_size_bytes(map_dir),
            "original_mentions": dir_size_bytes(orig_dir / "mentions.lance"),
            "derived_mentions": dir_size_bytes(derived_dir / "mentions.lance"),
        },
    }
    (root / "meta.json").write_text(json.dumps(meta, indent=2))
    return meta


def run_child(root: Path, storage: str, mode: str, repeats: int) -> dict:
    import lance
    from lance_csr import CypherEngine, GraphConfig

    meta = json.loads((root / "meta.json").read_text())
    is_csr = mode == "int_csr"
    base_dir = root / ("derived" if is_csr else "original")

    if is_csr:
        config = (
            GraphConfig.builder()
            .node_table("Entity", "entity_key")
            .node_table("Document", "doc_key")
            .rel_table("MENTIONS", "Document", "Entity", "doc_key", "entity_key")
            .build()
        )
    else:
        config = (
            GraphConfig.builder()
            .node_table("Entity", "entity_id")
            .node_table("Document", "doc_id")
            .rel_table("MENTIONS", "Document", "Entity", "doc_id", "entity_id")
            .build()
        )

    def load_datasets() -> dict:
        ds = {
            "Entity": lance.dataset(base_dir / "entity.lance"),
            "Document": lance.dataset(base_dir / "document.lance"),
            "MENTIONS": lance.dataset(base_dir / "mentions.lance"),
        }
        if storage == "arrow":
            return {name: d.to_table() for name, d in ds.items()}
        return ds

    def read_vm_rss_mib() -> float:
        try:
            for line in Path("/proc/self/status").read_text().splitlines():
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024.0
        except OSError:
            pass
        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0

    before_rss_mib = read_vm_rss_mib()
    datasets = load_datasets()
    t0 = time.perf_counter()
    engine = CypherEngine(config, datasets, use_csr=is_csr)
    startup_ms = (time.perf_counter() - t0) * 1e3
    startup_rss_mib = read_vm_rss_mib()
    startup_peak_rss_mib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0

    params_by_query = {
        "anchored_neighbour": {"doc_id": meta["anchor_doc_id"]},
        "two_hop_cooccurrence": {"entity_id": meta["anchor_entity_id"]},
        "broad_aggregation": None,
    }

    results: dict[str, dict] = {}
    for qname, cypher in QUERIES.items():
        params = params_by_query[qname]
        plan = engine.explain(cypher, params=params)
        # Warm-up run and capture correctness digest.
        warm = engine.execute(cypher, params=params)
        digest = result_digest(warm)
        rows = warm.num_rows

        samples: list[float] = []
        for _ in range(repeats):
            ts = time.perf_counter()
            out = engine.execute(cypher, params=params)
            samples.append(time.perf_counter() - ts)
            assert out.num_rows == rows

        results[qname] = {
            **summary(samples),
            "rows": rows,
            "digest": digest,
            "has_csr": "CsrExpandExec" in plan,
            "has_hash_join": "HashJoinExec" in plan,
        }

    peak_rss_mib = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
    return {
        "storage": storage,
        "mode": mode,
        "startup_ms": round(startup_ms, 2),
        "before_rss_mib": round(before_rss_mib, 1),
        "startup_rss_mib": round(startup_rss_mib, 1),
        "startup_rss_delta_mib": round(startup_rss_mib - before_rss_mib, 1),
        "startup_peak_rss_mib": round(startup_peak_rss_mib, 1),
        "peak_rss_mib": round(peak_rss_mib, 1),
        "csr_stats": engine.csr_stats(),
        "node_index_stats": engine.node_index_stats(),
        "queries": results,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--data", type=Path, required=True, help="Directory for fixture data"
    )
    parser.add_argument("--docs", type=int, default=50_000)
    parser.add_argument("--entities", type=int, default=20_000)
    parser.add_argument("--mentions", type=int, default=500_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--repeats", type=int, default=9)
    parser.add_argument("--child", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--storage", choices=["arrow", "lance"], help=argparse.SUPPRESS)
    parser.add_argument(
        "--mode", choices=["string_join", "int_csr"], help=argparse.SUPPRESS
    )
    args = parser.parse_args()

    if args.child:
        print(json.dumps(run_child(args.data, args.storage, args.mode, args.repeats)))
        return

    meta = prepare_fixture(
        args.data, args.docs, args.entities, args.mentions, args.seed
    )
    runs: list[dict] = []
    for storage in ("arrow", "lance"):
        for mode in ("string_join", "int_csr"):
            proc = subprocess.run(
                [
                    sys.executable,
                    __file__,
                    "--child",
                    "--data",
                    str(args.data),
                    "--storage",
                    storage,
                    "--mode",
                    mode,
                    "--repeats",
                    str(args.repeats),
                ],
                check=True,
                capture_output=True,
                text=True,
            )
            runs.append(json.loads(proc.stdout.strip().splitlines()[-1]))

    # Verify exact multiset equality across all 4 (storage, mode) runs.
    for qname in QUERIES:
        digests = {
            (r["storage"], r["mode"]): r["queries"][qname]["digest"] for r in runs
        }
        assert len(set(digests.values())) == 1, f"{qname} digest mismatch: {digests}"

    output = {"meta": meta, "runs": runs}
    print(json.dumps(output, indent=2))


if __name__ == "__main__":
    main()
