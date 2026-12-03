# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The lance-csr Authors

"""One Cypher relationship type backed by separate endpoint pairs (#257)."""

import lance
import pyarrow as pa
import pytest
from lance_csr import CypherEngine, CypherQuery, GraphConfig

TABLES = {
    "Entity": pa.table({"k": [1], "name": ["Holder"]}),
    "Conflict": pa.table({"k": [1], "name": ["Conflicting claims"]}),
    "Document": pa.table({"k": [4], "name": ["Opinion"]}),
    "entity_citations": pa.table({"src": [1], "dst": [4], "page": [8]}),
    "conflict_citations": pa.table({"src": [1], "dst": [4], "page": [17]}),
}
PAIRS = (("Entity", "entity_citations"), ("Conflict", "conflict_citations"))


def citation_config(pairs):
    builder = GraphConfig.builder()
    for label in ("Entity", "Conflict", "Document"):
        builder = builder.node_table(label, "k")
    for label, table in pairs:
        builder = builder.rel_table(
            "CITED_IN", label, "Document", "src", "dst", table=table
        )
    return builder.build()


@pytest.fixture(params=["memory", "lazy"])
def datasets(request, tmp_path):
    if request.param == "memory":
        return TABLES
    return {
        name: lance.write_dataset(table, tmp_path / name)
        for name, table in TABLES.items()
    }


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize(
    "pairs", [PAIRS, PAIRS[::-1]], ids=["entity_first", "conflict_first"]
)
def test_citations_keep_their_source_and_page(datasets, use_csr, pairs):
    config = citation_config(pairs)
    engine = CypherEngine(config, datasets, use_csr=use_csr)
    query = (
        "MATCH (s)-[c:CITED_IN]->(:Document {k: 4}) "
        "RETURN s.name AS source, c.page AS page, type(c) AS kind ORDER BY page"
    )
    assert engine.execute(query).to_pylist() == [
        {"source": "Holder", "page": 8, "kind": "CITED_IN"},
        {"source": "Conflicting claims", "page": 17, "kind": "CITED_IN"},
    ]
    assert config.relationship_types() == ["cited_in"]
    parsed = CypherQuery(query).with_config(config)
    assert parsed.relationship_types() == ["CITED_IN"]
    assert parsed.execute(datasets).to_pylist() == engine.execute(query).to_pylist()

    paths = (
        engine.execute("MATCH p = (s)-[:CITED_IN]->(:Document {k: 4}) RETURN p")
        .column("p")
        .to_pylist()
    )
    assert sorted(
        (
            p["node_records"][0]["__lance_csr_identity"]["label"],
            p["relationships"][0]["__lance_csr_identity"]["label"],
            p["relationships"][0]["__lance_csr_properties"]["page"],
        )
        for p in paths
    ) == [("Conflict", "CITED_IN", 17), ("Entity", "CITED_IN", 8)]

    assert engine.execute(
        "MATCH (s)-[:CITED_IN]->(:Document {k: 4}) RETURN count(DISTINCT s) AS n"
    ).to_pylist() == [{"n": 2}]
    for label, name in (("Entity", "Holder"), ("Conflict", "Conflicting claims")):
        query = f"MATCH (s:{label})-[:CITED_IN]->(:Document) RETURN s.name AS source"
        assert engine.execute(query).to_pylist() == [{"source": name}]
    for pattern in ("(:Document)<-[c:CITED_IN]-(s)", "(:Document)-[c:CITED_IN]-(s)"):
        assert engine.execute(
            f"MATCH {pattern} RETURN s.name AS source, c.page AS page ORDER BY page"
        ).to_pylist() == [
            {"source": "Holder", "page": 8},
            {"source": "Conflicting claims", "page": 17},
        ]

    # The two edges each have row zero in their own dataset. They form one legal
    # two-edge trail through Document, even though both sources have key 1.
    assert engine.execute(
        "MATCH (:Entity {k: 1})-[:CITED_IN*1..2]-(s:Conflict) RETURN s.name AS source"
    ).to_pylist() == [{"source": "Conflicting claims"}]
    trail = engine.execute(
        "MATCH p = (:Entity)-[:CITED_IN*2]-(:Conflict) RETURN p"
    ).to_pylist()
    assert len(trail) == 1
    edges = trail[0]["p"]["relationships"]
    assert [
        (
            edge["__lance_csr_start"]["__lance_csr_identity"]["label"],
            edge["__lance_csr_end"]["__lance_csr_identity"]["label"],
            edge["__lance_csr_identity"]["label"],
            edge["__lance_csr_properties"]["page"],
        )
        for edge in edges
    ] == [
        ("Entity", "Document", "CITED_IN", 8),
        ("Conflict", "Document", "CITED_IN", 17),
    ]


BOTH = [
    {"source": "Holder", "page": 8},
    {"source": "Conflicting claims", "page": 17},
]
REUSE = " RETURN x.name AS source, c.page AS page ORDER BY page"


@pytest.mark.parametrize("use_csr", [False, True])
def test_reused_variable_case_cannot_cross_node_tables(use_csr):
    engine = CypherEngine(citation_config(PAIRS), TABLES, use_csr=use_csr)
    first = "MATCH (s:Entity)-[c:CITED_IN]->(:Document) "
    assert (
        engine.execute(
            first + "MATCH (x:Conflict)-[C:CITED_IN]->(:Document) RETURN x.name"
        ).num_rows
        == 0
    )


@pytest.mark.parametrize("use_csr", [False, True])
def test_distinct_sources_with_unicode_primary_key(use_csr):
    tables = dict(TABLES)
    tables["Entity"] = pa.table({"ÄID": [1, 2], "name": ["A", "B"]})
    tables["Conflict"] = pa.table({"ÄID": [1], "name": ["C"]})
    tables["entity_citations"] = pa.table(
        {"src": [1, 2], "dst": [4, 4], "page": [8, 9]}
    )
    builder = GraphConfig.builder().node_table("Document", "k")
    for label, table in PAIRS:
        builder = builder.node_table(label, "ÄID").rel_table(
            "CITED_IN", label, "Document", "src", "dst", table=table
        )
    engine = CypherEngine(builder.build(), tables, use_csr=use_csr)
    assert engine.execute(
        "MATCH (s)-[:CITED_IN]->(:Document) RETURN count(DISTINCT s) AS n"
    ).to_pylist() == [{"n": 3}]


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize("pairs", [PAIRS, PAIRS[::-1]])
@pytest.mark.parametrize("own_columns", [False, True])
def test_reused_relationship_variable_keeps_its_pair(use_csr, pairs, own_columns):
    # The edges have equal endpoint ids, so only the pair tells them apart.
    tables = dict(TABLES)
    columns = {"entity_citations": ("src", "dst"), "conflict_citations": ("src", "dst")}
    if own_columns:
        columns["conflict_citations"] = ("claim", "doc")
        tables["conflict_citations"] = pa.table(
            {"claim": [1], "doc": [4], "page": [17]}
        )
    builder = GraphConfig.builder()
    for label in ("Entity", "Conflict", "Document"):
        builder = builder.node_table(label, "k")
    for label, table in pairs:
        builder = builder.rel_table(
            "CITED_IN", label, "Document", *columns[table], table=table
        )
    engine = CypherEngine(builder.build(), tables, use_csr=use_csr)

    first = "MATCH (s)-[c:CITED_IN]->(d:Document) "
    for query in (
        first + "MATCH (x)-[c]->(y)",
        first + "MATCH (y)<-[c:CITED_IN]-(x)",
        first + "MATCH (x)-[c]->(d)",
        first + "WITH c MATCH (x)-[c]->(y)",
        "MATCH (s)-[c:CITED_IN]->(d:Document), (x)-[c]->(y)",
    ):
        assert engine.execute(query + REUSE).to_pylist() == BOTH, query
    for label, row in zip(("Entity", "Conflict"), BOTH, strict=True):
        for query in (
            first + f"MATCH (x:{label})-[c]->(y)",
            f"MATCH (s:{label})-[c:CITED_IN]->(d) MATCH (x)-[c]->(y)",
        ):
            assert engine.execute(query + REUSE).to_pylist() == [row], query
    query = "MATCH (s:Entity)-[c:CITED_IN]->(d) MATCH (x:Conflict)-[c]->(y)"
    assert engine.execute(query + REUSE).to_pylist() == []


@pytest.mark.parametrize("use_csr", [False, True])
def test_reused_alternation_variable_keeps_its_type(use_csr):
    builder = GraphConfig.builder()
    for label in ("Entity", "Conflict", "Document"):
        builder = builder.node_table(label, "k")
    for label, table in PAIRS:
        builder = builder.rel_table(table, label, "Document", "src", "dst")
    engine = CypherEngine(builder.build(), TABLES, use_csr=use_csr)
    first = "MATCH (s)-[c:entity_citations|conflict_citations]->(d:Document)"
    for query in (first + " MATCH (x)-[c]->(y)", first + ", (x)-[c]->(y)"):
        assert engine.execute(query + REUSE).to_pylist() == BOTH, query


@pytest.mark.parametrize("use_csr", [False, True])
def test_named_paths_and_negated_patterns_use_every_pair(use_csr):
    tables = dict(TABLES)
    tables["Document"] = pa.table({"k": [4, 5], "name": ["Opinion", "Uncited"]})
    # Only the second pair cites the opinion.
    tables["entity_citations"] = TABLES["entity_citations"].slice(0, 0)
    engine = CypherEngine(citation_config(PAIRS), tables, use_csr=use_csr)
    assert engine.execute(
        "MATCH p = (s)-[:CITED_IN]->(:Document) "
        "RETURN s.name AS source, length(p) AS hops"
    ).to_pylist() == [{"source": "Conflicting claims", "hops": 1}]
    assert engine.execute(
        "MATCH (d:Document) WHERE NOT (d)<-[:CITED_IN]-() RETURN d.name AS name"
    ).to_pylist() == [{"name": "Uncited"}]
    assert engine.execute(
        "MATCH (s:Entity) WHERE NOT (s)-[:CITED_IN]->(:Document) RETURN s.name AS name"
    ).to_pylist() == [{"name": "Holder"}]
    assert (
        engine.execute(
            "MATCH (s:Conflict) WHERE NOT (s)-[:CITED_IN]->(:Document) "
            "RETURN s.name AS name"
        ).to_pylist()
        == []
    )


@pytest.mark.parametrize("use_csr", [False, True])
def test_default_dataset_can_gain_a_second_pair(datasets, use_csr):
    config = citation_config((("Entity", None), PAIRS[1]))
    sources = dict(datasets)
    sources["CITED_IN"] = sources.pop("entity_citations")
    engine = CypherEngine(config, sources, use_csr=use_csr)
    assert engine.execute(
        "MATCH (s)-[r]->(:Document) RETURN type(r) AS kind, r.page AS p ORDER BY p"
    ).to_pylist() == [{"kind": "CITED_IN", "p": 8}, {"kind": "CITED_IN", "p": 17}]


def test_missing_second_dataset_requests_table_override():
    with pytest.raises(ValueError, match="table="):
        citation_config((("Entity", None), ("Conflict", None)))


@pytest.mark.parametrize("second", [("Entity", "other_edges"), PAIRS[0]])
def test_same_endpoint_pair_is_rejected(second):
    with pytest.raises(ValueError):
        citation_config((PAIRS[0], second))


def test_same_pair_twice_without_table_is_rejected():
    with pytest.raises(ValueError, match="same pair"):
        citation_config((("Entity", None), ("Entity", None)))
