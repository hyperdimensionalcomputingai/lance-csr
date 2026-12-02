# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""A key identifies a node only within its registered table."""

import pyarrow as pa
import pytest
from lance_csr import CypherEngine, GraphConfig


@pytest.fixture(params=[False, True], ids=["joins", "csr"])
def engine(request):
    builder = GraphConfig.builder()
    tables = {}
    for label, name in [("Person", "Alice"), ("Company", "Acme"), ("City", "Paris")]:
        builder = builder.node_table(label, "id")
        tables[label] = pa.table({"id": [1], "name": [name]})
    tables["Company"] = tables["Company"].append_column("revenue", pa.array([100]))
    for kind, src, dst in [
        ("WORKS_AT", "Person", "Company"),
        ("BASED_IN", "Company", "City"),
    ]:
        builder = builder.rel_table(kind, src, dst, "src", "dst")
        tables[kind] = pa.table({"src": [1], "dst": [1]})
    return CypherEngine(builder.build(), tables, use_csr=request.param)


@pytest.mark.parametrize(
    "pattern",
    [
        "(x:City)-[:WORKS_AT]->(c:Company)",
        "(c:Company)<-[:WORKS_AT]-(x:City)",
        "(x:City)-[:WORKS_AT]-(c:Company)",
        "(x:Person)-[:WORKS_AT]->(c:City)",
        "(x:Company)-[:WORKS_AT]->(c:Person)",
        "(x:City)-[:WORKS_AT|BASED_IN]->(c:Person)",
        "(x:City)-[:WORKS_AT*1..2]->(c:Company)",
        "p = (x:City)-[:WORKS_AT]->(c:Company)",
        "p = shortestPath((x:City)-[:WORKS_AT*1..3]->(c:Company))",
        "p = allShortestPaths((x:City)-[:WORKS_AT*1..3]->(c:Company))",
        "(x:Person)-[:WORKS_AT]->(:City)-[:BASED_IN]->(c:City)",
    ],
)
def test_wrong_endpoint_returns_no_rows(engine, pattern):
    result = engine.execute(f"MATCH {pattern} RETURN x.name AS x, c.name AS c")
    assert result.column_names == ["x", "c"]
    assert result.to_pylist() == []


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("MATCH (:City)-[:WORKS_AT]->() RETURN count(*) AS n", [{"n": 0}]),
        ("MATCH p = (:City)-[:WORKS_AT]->(:Company) RETURN nodes(p) AS stops", []),
        (
            "MATCH (x:City) OPTIONAL MATCH (x)-[r:WORKS_AT]->(c) "
            "RETURN x.name AS city, c.name AS employer, type(r) AS kind",
            [{"city": "Paris", "employer": None, "kind": None}],
        ),
        (
            "MATCH (x:City) WITH x AS place "
            "OPTIONAL MATCH (place)-[:WORKS_AT]->(c:Company) RETURN count(c) AS n",
            [{"n": 0}],
        ),
        (
            "MATCH (x:City) WHERE EXISTS { (x)-[:WORKS_AT]->(:Company) } "
            "RETURN x.name AS city",
            [],
        ),
        (
            "MATCH (x:City) WHERE NOT EXISTS { (x)-[:WORKS_AT]->(:Company) } "
            "RETURN x.name AS city",
            [{"city": "Paris"}],
        ),
        (
            "MATCH (a:City), (b:Company) OPTIONAL MATCH "
            "p = shortestPath((a)-[:WORKS_AT*1..3]->(b)) "
            "RETURN a.name AS city, length(p) AS hops",
            [{"city": "Paris", "hops": None}],
        ),
        (
            "MATCH (a:Person)-[:WORKS_AT]->(b:Company) RETURN a.name AS a, b.name AS b",
            [{"a": "Alice", "b": "Acme"}],
        ),
        (
            "MATCH (a:company)-[:works_at]-(b:person) RETURN a.name AS a, b.name AS b",
            [{"a": "Acme", "b": "Alice"}],
        ),
        (
            "MATCH (a:Company)-[:WORKS_AT|BASED_IN]->(b:City) "
            "RETURN a.name AS a, b.name AS b",
            [{"a": "Acme", "b": "Paris"}],
        ),
        (
            "MATCH (a:Person)-[:WORKS_AT]->()-[:BASED_IN]->(b:City) "
            "RETURN a.name AS a, b.name AS b",
            [{"a": "Alice", "b": "Paris"}],
        ),
        (
            "MATCH (a:City)-[:WORKS_AT*0..1]->(b:City) RETURN a.name AS a, b.name AS b",
            [{"a": "Paris", "b": "Paris"}],
        ),
        (
            "MATCH (a:person) MATCH (a)-[:WORKS_AT*0..1]->(b) "
            "MATCH (b)-[:BASED_IN]->(c:City) RETURN c.name AS city",
            [{"city": "Paris"}],
        ),
    ],
)
def test_endpoint_labels_preserve_clause_semantics(engine, query, expected):
    assert engine.execute(query).to_pylist() == expected


def test_unknown_node_table_still_needs_a_label(engine):
    with pytest.raises(ValueError, match="no label"):
        engine.execute("MATCH (n) RETURN n")


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize(
    "creators", ["authorOfPost|authorOfComment", "authorOfComment|authorOfPost"]
)
@pytest.mark.parametrize("min_hops", [0, 1])
def test_variable_length_alternation_rejects_ambiguous_bound_label(
    use_csr, creators, min_hops
):
    config = GraphConfig.builder()
    tables = {}
    for label, node_id in [("Person", 1), ("Post", 1), ("Comment", 10)]:
        config = config.node_table(label, "id")
        tables[label] = pa.table({"id": [node_id]})
    for kind, source, target, src, dst in [
        ("authorOfPost", "Post", "Person", [1], [1]),
        ("authorOfComment", "Comment", "Person", [10], [1]),
        ("replyToPost", "Comment", "Post", [10], [1]),
        ("replyToComment", "Comment", "Comment", [], []),
    ]:
        config = config.rel_table(kind, source, target, "src", "dst")
        tables[kind] = pa.table(
            {"src": pa.array(src, pa.int64()), "dst": pa.array(dst, pa.int64())}
        )
    engine = CypherEngine(config.build(), tables, use_csr=use_csr)
    query = (
        f"MATCH (:Person)<-[:{creators}]-(m) "
        f"MATCH (m)-[:replyToPost|replyToComment*{min_hops}..2]->(q:Post) "
        "RETURN m.id, q.id"
    )
    with pytest.raises(
        ValueError, match="no (combination|sequence) of relationship types"
    ):
        engine.execute(query)


@pytest.mark.parametrize("use_csr", [False, True])
def test_shortest_path_on_an_unrelated_table_keeps_only_identity(use_csr):
    config = (
        GraphConfig.builder()
        .node_table("Person", "id")
        .node_table("City", "id")
        .rel_table("KNOWS", "Person", "Person", "src", "dst")
        .build()
    )
    table = pa.table({"id": [1, 2]})
    engine = CypherEngine(
        config,
        {"Person": table, "City": table, "KNOWS": pa.table({"src": [1], "dst": [2]})},
        use_csr=use_csr,
    )
    query = (
        "MATCH (a:City), (b:City) MATCH p = shortestPath((a)-[:KNOWS*0..3]->(b)) "
        "RETURN a.id AS a, b.id AS b, length(p) AS hops ORDER BY a, b"
    )
    assert engine.execute(query).to_pylist() == [
        {"a": 1, "b": 1, "hops": 0},
        {"a": 2, "b": 2, "hops": 0},
    ]


def test_optional_match_keeps_the_target_property_type(engine):
    result = engine.execute(
        "MATCH (x:City) OPTIONAL MATCH (x)-[:WORKS_AT]->(c) RETURN c.revenue AS revenue"
    )
    assert result.schema.field("revenue").type == pa.int64()
    assert result.to_pylist() == [{"revenue": None}]


@pytest.mark.parametrize(
    "pattern",
    [
        "(a)-[:WORKS_AT*0..1]->(b)<-[:BASED_IN]-(c)",
        "(c)-[:BASED_IN]->(b)<-[:WORKS_AT*0..1]-(a)",
    ],
)
def test_adjacent_hop_resolves_zero_hop_label_in_either_order(engine, pattern):
    query = f"MATCH {pattern} RETURN a.name AS a, b.name AS b, c.name AS c"
    assert engine.execute(query).to_pylist() == [
        {"a": "Paris", "b": "Paris", "c": "Acme"}
    ]


@pytest.mark.parametrize("first", ["-[:BASED_IN]-", "<-[:BASED_IN|WORKS_AT]-"])
def test_known_endpoint_disambiguates_a_neighbor_before_zero_hop(engine, first):
    query = (
        f"MATCH (a:City){first}(b)-[:WORKS_AT*0..1]->(c) "
        "RETURN a.name AS a, b.name AS b, c.name AS c"
    )
    assert engine.execute(query).to_pylist() == [
        {"a": "Paris", "b": "Acme", "c": "Acme"}
    ]


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize("city_key", [1, "paris"])
def test_impossible_paths_allow_unrelated_key_and_property_types(use_csr, city_key):
    config = (
        GraphConfig.builder()
        .node_table("Person", "id")
        .node_table("Company", "id")
        .node_table("City", "id")
        .rel_table("WORKS_AT", "Person", "Company", "src", "dst")
        .build()
    )
    engine = CypherEngine(
        config,
        {
            "Person": pa.table({"id": [1]}),
            "Company": pa.table({"id": [1], "code": ["AC"]}),
            "City": pa.table({"id": [city_key], "code": [75000]}),
            "WORKS_AT": pa.table({"src": [1], "dst": [1]}),
        },
        use_csr=use_csr,
    )
    for query in [
        "MATCH (x:City)-[:WORKS_AT]->(c:Company) RETURN x.code AS code",
        "MATCH p = (x:City)-[:WORKS_AT]->(c:Company) RETURN nodes(p) AS stops",
        "MATCH p = shortestPath((x:City)-[:WORKS_AT*1..3]->(c:Company)) RETURN x.code",
    ]:
        assert engine.execute(query).to_pylist() == []


@pytest.mark.parametrize("use_csr", [False, True])
def test_undirected_cross_table_edge_uses_only_its_registered_orientation(use_csr):
    # Reading both ID columns in both directions would invent (Bob, Acme).
    config = (
        GraphConfig.builder()
        .node_table("Person", "id")
        .node_table("Company", "id")
        .rel_table("WORKS_AT", "Person", "Company", "src", "dst")
        .build()
    )
    engine = CypherEngine(
        config,
        {
            "Person": pa.table({"id": [1, 2], "name": ["Alice", "Bob"]}),
            "Company": pa.table({"id": [1, 2], "name": ["Acme", "Beta"]}),
            "WORKS_AT": pa.table({"src": [1], "dst": [2]}),
        },
        use_csr=use_csr,
    )
    for pattern in [
        "(p:Person)-[:WORKS_AT]-(c:Company)",
        "(c:Company)-[:WORKS_AT]-(p:Person)",
    ]:
        query = f"MATCH {pattern} RETURN p.name AS person, c.name AS company"
        assert engine.execute(query).to_pylist() == [
            {"person": "Alice", "company": "Beta"}
        ]
    reused = (
        "MATCH (c:Company)-[r:WORKS_AT]-(p:Person) "
        "MATCH (x)-[r]->(y) RETURN x.name AS person, y.name AS company"
    )
    assert engine.execute(reused).to_pylist() == [
        {"person": "Alice", "company": "Beta"}
    ]
