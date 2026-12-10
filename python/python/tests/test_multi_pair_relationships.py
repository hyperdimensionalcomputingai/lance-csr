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


@pytest.fixture(scope="module", params=["memory", "lazy"])
def datasets(request, tmp_path_factory):
    if request.param == "memory":
        return TABLES
    root = tmp_path_factory.mktemp("multi_pair_relationships")
    return {
        name: lance.write_dataset(table, root / name) for name, table in TABLES.items()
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
        first + "OPTIONAL MATCH (x)-[c]->(d)",
        first + "WITH c, d OPTIONAL MATCH (x)-[c]->(d) WITH c, x",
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
    first = "MATCH (s:Entity)-[c:CITED_IN]->(d) "
    for pattern in ("[c]", "[C:CITED_IN]"):
        query = first + f"MATCH (x:Conflict)-{pattern}->(y)"
        assert engine.execute(query + REUSE).to_pylist() == [], query


@pytest.mark.parametrize("use_csr", [False, True])
def test_optional_reuses_the_bound_citation(use_csr):
    # Both source tables use id 1. Parallel citations also share their endpoint ids.
    tables = dict(TABLES)
    tables["entity_citations"] = pa.table(
        {"src": [1, 1, 1], "dst": [4, 4, 4], "page": [8, 9, 9]}
    )
    tables["conflict_citations"] = pa.table(
        {"src": [1, 1], "dst": [4, 4], "page": [9, 17]}
    )
    for _, table in PAIRS:
        edges = tables[table]
        tables[table] = edges.append_column(
            "quote", pa.array(["quoted text"] * len(edges))
        )
    engine = CypherEngine(citation_config(PAIRS), tables, use_csr=use_csr)
    first = "MATCH (s)-[c:CITED_IN]->(d:Document) OPTIONAL MATCH (x)-[c]->(d) "
    result = (
        "RETURN s.name AS source, c.page AS page, x.name AS found ORDER BY page, source"
    )
    sources = [
        ("Holder", 8),
        ("Conflicting claims", 9),
        ("Holder", 9),
        ("Holder", 9),
        ("Conflicting claims", 17),
    ]
    for condition, narrow in (
        ("", True),
        ("WHERE c.page = 8 ", True),
        ("WHERE c.page = 8 AND (x.name = 'Holder' OR x.name IS NULL) ", True),
        ("WHERE coalesce(c.page, 0) = 8 ", False),
    ):
        query = first + condition + result
        # Simple predicates keep the unread quote out of the join. The function
        # exercises the full-binding fallback with the same parallel citations.
        assert ("__optional__c__quote" not in engine.explain(query)) == narrow
        assert engine.execute(query).to_pylist() == [
            {
                "source": name,
                "page": page,
                "found": name if not condition or page == 8 else None,
            }
            for name, page in sources
        ]
    # A named path represents c as an occurrence record. Both citation tables
    # have a row zero, and the duplicate rows on page nine are distinct edges.
    for endpoint in ("d", "other:Document"):
        query = (
            "MATCH p = (s)-[c:CITED_IN]->(d:Document) "
            f"OPTIONAL MATCH (x)-[c]->({endpoint}) "
            "RETURN length(p) AS hops, s.name AS source, c.page AS page, "
            "x.name AS found ORDER BY page, source"
        )
        assert engine.execute(query).to_pylist() == [
            {"hops": 1, "source": name, "page": page, "found": name}
            for name, page in sources
        ]
    query = (
        "MATCH p=(s)-[c:CITED_IN]->(d:Document) WITH p, s, c, d "
        "OPTIONAL MATCH (x)-[c]->(d) WHERE c.page = 8 "
        "RETURN s.name AS source, c.page AS page, x.name AS found "
        "ORDER BY page, source"
    )
    assert engine.execute(query).to_pylist() == [
        {"source": name, "page": page, "found": name if page == 8 else None}
        for name, page in sources
    ]


@pytest.mark.parametrize("use_csr", [False, True])
def test_reused_alternation_variable_keeps_its_type(use_csr):
    builder = GraphConfig.builder()
    for label in ("Entity", "Conflict", "Document"):
        builder = builder.node_table(label, "k")
    for label, table in PAIRS:
        builder = builder.rel_table(table, label, "Document", "src", "dst")
    engine = CypherEngine(builder.build(), TABLES, use_csr=use_csr)
    first = "MATCH (s)-[c:entity_citations|conflict_citations]->(d:Document)"
    for query in (
        first + " MATCH (x)-[c]->(y)",
        first + ", (x)-[c]->(y)",
        first + " OPTIONAL MATCH (x)-[c]->(d)",
    ):
        assert engine.execute(query + REUSE).to_pylist() == BOTH, query


def test_missing_second_dataset_requests_table_override():
    with pytest.raises(ValueError, match="table="):
        citation_config((("Entity", None), ("Conflict", None)))
