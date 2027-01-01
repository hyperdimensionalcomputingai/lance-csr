"""
Keep string business IDs in queries and results while traversing integer CSR keys.

Demonstrates how to build a stable, explicit string-to-integer key map and separate
derived tables for ``CypherEngine(..., use_csr=True)``. Compares an anchored
neighbour lookup, a two-hop co-occurrence query, and a broad aggregation against
the original string-key join path.

Run from the repository root:
  uv run --with lance-csr python examples/string_id_csr.py
"""

from __future__ import annotations

import warnings
from collections import Counter
from dataclasses import dataclass, field

import pyarrow as pa
from lance_csr import CypherEngine, GraphConfig


@dataclass
class StringKeyMap:
    """Explicit, monotonic mapping from string business IDs to unique int64 keys.

    Unlike physical row positions (which shift on rewrites, compaction, or reordering)
    or unchecked hashes (which can collide silently), this table assigns a durable
    integer key to each validated string ID.
    """

    label: str
    _to_key: dict[str, int] = field(default_factory=dict)
    _next_key: int = 0

    def clone(self) -> StringKeyMap:
        return StringKeyMap(
            label=self.label,
            _to_key=dict(self._to_key),
            _next_key=self._next_key,
        )

    def register(
        self, ids: pa.Array | pa.ChunkedArray, *, allow_existing: bool = False
    ) -> pa.Array:
        """Assign or look up int64 keys for a batch of node business IDs.

        Raises ``ValueError`` for null IDs, duplicates inside the batch, or IDs
        already present when ``allow_existing`` is False.
        """
        if ids.null_count > 0:
            raise ValueError(f"{self.label}: null node ID encountered")

        seen_in_batch: set[str] = set()
        keys: list[int] = []
        for raw in ids.to_pylist():
            if not isinstance(raw, str):
                raise TypeError(
                    f"{self.label}: expected string ID, got {type(raw).__name__}"
                )
            if raw in seen_in_batch:
                raise ValueError(f"{self.label}: duplicate node ID in batch: {raw!r}")
            seen_in_batch.add(raw)

            existing = self._to_key.get(raw)
            if existing is not None:
                if not allow_existing:
                    raise ValueError(f"{self.label}: node ID already mapped: {raw!r}")
                keys.append(existing)
            else:
                key = self._next_key
                self._to_key[raw] = key
                self._next_key += 1
                keys.append(key)

        return pa.array(keys, type=pa.int64())

    def lookup_endpoints(
        self, ids: pa.Array | pa.ChunkedArray, *, role: str
    ) -> pa.Array:
        """Map string relationship endpoints to existing int64 node keys.

        Raises ``ValueError`` for null endpoints or IDs missing from the node map.
        """
        if ids.null_count > 0:
            raise ValueError(f"{role}: null relationship endpoint encountered")

        keys: list[int] = []
        for raw in ids.to_pylist():
            key = self._to_key.get(raw)
            if key is None:
                raise ValueError(
                    f"{role}: missing endpoint ID {raw!r} for label {self.label}"
                )
            keys.append(key)
        return pa.array(keys, type=pa.int64())

    def to_arrow(self) -> pa.Table:
        """Export the mapping as a durable Arrow table for storage alongside Lance data."""
        items = sorted(self._to_key.items(), key=lambda pair: pair[1])
        return pa.table(
            {
                "id": pa.array([bid for bid, _ in items], type=pa.string()),
                "key": pa.array([key for _, key in items], type=pa.int64()),
            }
        )

    @classmethod
    def from_arrow(cls, label: str, table: pa.Table) -> StringKeyMap:
        """Restore a mapping from an Arrow table, validating uniqueness and nulls."""
        key_map = cls(label=label)
        ids = table["id"]
        keys = table["key"]
        if ids.null_count > 0 or keys.null_count > 0:
            raise ValueError(f"{label}: mapping table contains nulls")
        seen_keys: set[int] = set()
        for bid, key in zip(ids.to_pylist(), keys.to_pylist(), strict=True):
            if bid in key_map._to_key:
                raise ValueError(
                    f"{label}: duplicate business ID in mapping table: {bid!r}"
                )
            if key in seen_keys:
                raise ValueError(
                    f"{label}: duplicate integer key in mapping table: {key}"
                )
            seen_keys.add(key)
            key_map._to_key[bid] = key
            key_map._next_key = max(key_map._next_key, key + 1)
        return key_map


def build_derived_tables(
    entities: pa.Table,
    documents: pa.Table,
    mentions: pa.Table,
    entity_map: StringKeyMap,
    doc_map: StringKeyMap,
    *,
    allow_existing: bool = False,
) -> dict[str, pa.Table]:
    """Build separate CSR-eligible tables while retaining original string business IDs."""
    entity_keys = entity_map.register(
        entities["entity_id"], allow_existing=allow_existing
    )
    doc_keys = doc_map.register(documents["doc_id"], allow_existing=allow_existing)
    mention_doc_keys = doc_map.lookup_endpoints(
        mentions["doc_id"], role="MENTIONS.doc_id"
    )
    mention_entity_keys = entity_map.lookup_endpoints(
        mentions["entity_id"], role="MENTIONS.entity_id"
    )

    return {
        "Entity": entities.append_column("entity_key", entity_keys),
        "Document": documents.append_column("doc_key", doc_keys),
        "MENTIONS": pa.table(
            {
                "doc_key": mention_doc_keys,
                "entity_key": mention_entity_keys,
                "position": mentions["position"],
            }
        ),
    }


def make_sample_tables() -> tuple[pa.Table, pa.Table, pa.Table]:
    """Create a small synthetic graph with Unicode IDs and repeated (parallel) edges."""
    entities = pa.table(
        {
            "entity_id": pa.array(
                [
                    "ent:café",
                    "ent:東京",
                    "ent:naïve",
                    "ent:αβγ",
                    "ent:🔍-search",
                    "ent:müller",
                ],
                type=pa.string(),
            ),
            "name": ["Café", "Tokyo", "Naïve", "AlphaBetaGamma", "Search", "Müller"],
        }
    )
    documents = pa.table(
        {
            "doc_id": pa.array(
                ["doc:résumé-2026", "doc:日本語-01", "doc:über-guide"],
                type=pa.string(),
            ),
            "title": ["Résumé 2026", "日本語ガイド", "Über Guide"],
        }
    )
    # Parallel edges: doc:résumé-2026 mentions ent:café twice at different positions.
    mentions = pa.table(
        {
            "doc_id": pa.array(
                [
                    "doc:résumé-2026",
                    "doc:résumé-2026",
                    "doc:résumé-2026",
                    "doc:résumé-2026",
                    "doc:日本語-01",
                    "doc:日本語-01",
                    "doc:日本語-01",
                    "doc:über-guide",
                    "doc:über-guide",
                ],
                type=pa.string(),
            ),
            "entity_id": pa.array(
                [
                    "ent:café",
                    "ent:café",
                    "ent:東京",
                    "ent:🔍-search",
                    "ent:東京",
                    "ent:naïve",
                    "ent:αβγ",
                    "ent:café",
                    "ent:müller",
                ],
                type=pa.string(),
            ),
            "position": pa.array([3, 17, 29, 41, 5, 19, 31, 8, 22], type=pa.int32()),
        }
    )
    return entities, documents, mentions


def as_multiset(table: pa.Table) -> Counter[tuple[object, ...]]:
    return Counter(tuple(row.values()) for row in table.to_pylist())


def demonstrate_stability_and_errors(
    entities: pa.Table,
    documents: pa.Table,
    mentions: pa.Table,
) -> tuple[StringKeyMap, StringKeyMap, dict[str, pa.Table]]:
    entity_map = StringKeyMap("Entity")
    doc_map = StringKeyMap("Document")
    derived = build_derived_tables(entities, documents, mentions, entity_map, doc_map)

    # 1. Stability across reordered inputs: restoring the map and re-processing
    # reversed rows assigns the exact same integer key to every business ID.
    restored_entity_map = StringKeyMap.from_arrow("Entity", entity_map.to_arrow())
    reversed_entities = entities.take(
        pa.array(list(reversed(range(entities.num_rows))))
    )
    reordered_keys = restored_entity_map.register(
        reversed_entities["entity_id"], allow_existing=True
    )
    original_pairs = dict(
        zip(
            derived["Entity"]["entity_id"].to_pylist(),
            derived["Entity"]["entity_key"].to_pylist(),
            strict=True,
        )
    )
    reordered_pairs = dict(
        zip(
            reversed_entities["entity_id"].to_pylist(),
            reordered_keys.to_pylist(),
            strict=True,
        )
    )
    assert original_pairs == reordered_pairs, "reordered input must keep identical keys"

    # 2. Stability across appends: new rows receive higher monotonic keys without
    # disturbing any existing ID.
    new_entities = pa.table(
        {"entity_id": pa.array(["ent:zürich"], type=pa.string()), "name": ["Zürich"]}
    )
    new_mentions = pa.table(
        {
            "doc_id": pa.array(["doc:über-guide", "doc:über-guide"], type=pa.string()),
            "entity_id": pa.array(["ent:zürich", "ent:café"], type=pa.string()),
            "position": pa.array([40, 55], type=pa.int32()),
        }
    )
    appended_entity_keys = entity_map.register(new_entities["entity_id"])
    assert appended_entity_keys.to_pylist() == [entities.num_rows]
    assert entity_map.to_arrow().filter(
        pa.compute.equal(entity_map.to_arrow()["id"], "ent:café")
    )["key"].to_pylist() == [original_pairs["ent:café"]]

    # Combine initial + appended rows for the query comparison.
    all_entities = pa.concat_tables([entities, new_entities])
    all_mentions = pa.concat_tables([mentions, new_mentions])
    combined_derived = {
        "Entity": pa.concat_tables(
            [
                derived["Entity"],
                new_entities.append_column("entity_key", appended_entity_keys),
            ]
        ),
        "Document": derived["Document"],
        "MENTIONS": pa.concat_tables(
            [
                derived["MENTIONS"],
                pa.table(
                    {
                        "doc_key": doc_map.lookup_endpoints(
                            new_mentions["doc_id"], role="MENTIONS.doc_id"
                        ),
                        "entity_key": entity_map.lookup_endpoints(
                            new_mentions["entity_id"], role="MENTIONS.entity_id"
                        ),
                        "position": new_mentions["position"],
                    }
                ),
            ]
        ),
    }

    # 3. Explicit error handling: duplicate keys, missing endpoints, and nulls.
    error_cases = [
        (
            "duplicate key in batch",
            lambda: entity_map.clone().register(pa.array(["ent:dup", "ent:dup"])),
        ),
        (
            "duplicate key across append",
            lambda: entity_map.clone().register(pa.array(["ent:café"])),
        ),
        (
            "missing relationship endpoint",
            lambda: entity_map.lookup_endpoints(
                pa.array(["ent:does-not-exist"]), role="MENTIONS.entity_id"
            ),
        ),
        (
            "null node key",
            lambda: entity_map.clone().register(
                pa.array(["ent:ok", None], type=pa.string())
            ),
        ),
        (
            "null relationship endpoint",
            lambda: entity_map.lookup_endpoints(
                pa.array(["ent:café", None], type=pa.string()),
                role="MENTIONS.entity_id",
            ),
        ),
    ]
    print("Error handling checks:")
    for label, fn in error_cases:
        try:
            fn()
        except ValueError as exc:
            print(f"  [OK] {label}: {exc}")
        else:
            raise AssertionError(f"Expected ValueError for {label}")

    return (
        entity_map,
        doc_map,
        {
            "string_datasets": {
                "Entity": all_entities,
                "Document": documents,
                "MENTIONS": all_mentions,
            },
            "int_datasets": combined_derived,
        },
    )


def main() -> None:
    entities, documents, mentions = make_sample_tables()
    _entity_map, _doc_map, bundles = demonstrate_stability_and_errors(
        entities, documents, mentions
    )

    string_config = (
        GraphConfig.builder()
        .node_table("Entity", "entity_id")
        .node_table("Document", "doc_id")
        .rel_table("MENTIONS", "Document", "Entity", "doc_id", "entity_id")
        .build()
    )
    int_config = (
        GraphConfig.builder()
        .node_table("Entity", "entity_key")
        .node_table("Document", "doc_key")
        .rel_table("MENTIONS", "Document", "Entity", "doc_key", "entity_key")
        .build()
    )

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        string_engine = CypherEngine(
            string_config, bundles["string_datasets"], use_csr=True
        )
    for w in caught:
        print(f"\nString-key engine warning: {w.message}")

    int_engine = CypherEngine(int_config, bundles["int_datasets"], use_csr=True)
    print("String-key csr_stats:", string_engine.csr_stats())
    print("Int-key csr_stats keys:", sorted(int_engine.csr_stats()))
    print("Int-key node_index_stats keys:", sorted(int_engine.node_index_stats()))

    queries = {
        "anchored_neighbour": (
            (
                "MATCH (d:Document {doc_id: $doc_id})-[:MENTIONS]->(e:Entity) "
                "RETURN e.entity_id AS entity_id"
            ),
            {"doc_id": "doc:résumé-2026"},
        ),
        "two_hop_cooccurrence": (
            (
                "MATCH (e1:Entity {entity_id: $entity_id})<-[:MENTIONS]-(d:Document)"
                "-[:MENTIONS]->(e2:Entity) "
                "WHERE e1.entity_id <> e2.entity_id "
                "RETURN e2.entity_id AS entity_id"
            ),
            {"entity_id": "ent:café"},
        ),
        "broad_aggregation": (
            (
                "MATCH (d:Document)-[:MENTIONS]->(e:Entity) "
                "RETURN e.entity_id AS entity_id, count(*) AS mentions"
            ),
            None,
        ),
    }

    print("\nPlan and result verification (including multiplicity):")
    for name, (cypher, params) in queries.items():
        str_plan = string_engine.explain(cypher, params=params)
        int_plan = int_engine.explain(cypher, params=params)

        assert "CsrExpandExec" not in str_plan, (
            f"{name}: string path unexpectedly used CSR"
        )
        assert "HashJoinExec" in str_plan, (
            f"{name}: string path did not use HashJoinExec"
        )
        assert "CsrExpandExec" in int_plan, (
            f"{name}: integer path did not use CsrExpandExec"
        )

        str_res = string_engine.execute(cypher, params=params)
        int_res = int_engine.execute(cypher, params=params)
        str_ms = as_multiset(str_res)
        int_ms = as_multiset(int_res)
        assert str_ms == int_ms, f"{name}: mismatch!\n  string={str_ms}\n  int={int_ms}"

        print(f"  [OK] {name}: {str_res.num_rows} rows (equal multiset)")
        print(f"       results: {sorted(str_ms.items())}")
        csr_lines = [
            line.strip(" |")
            for line in int_plan.splitlines()
            if "CsrExpandExec" in line
        ]
        for line in csr_lines:
            print(f"       int plan: {line}")


if __name__ == "__main__":
    main()
