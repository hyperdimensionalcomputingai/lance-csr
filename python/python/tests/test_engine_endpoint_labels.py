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
        "(x:City)-[:WORKS_AT|BASED_IN*1..2]->(c:Person)",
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
            "MATCH (a:Person) MATCH (a:person)-[:WORKS_AT]->(c) "
            "RETURN a.name AS employee, c.name AS employer",
            [{"employee": "Alice", "employer": "Acme"}],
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


@pytest.mark.parametrize(
    ("projection", "key"),
    [
        ("RETURN b", "b.id"),
        ("RETURN DISTINCT b", "b.id"),
        ("WITH b AS middle RETURN middle", "middle.id"),
    ],
)
def test_impossible_cycle_returns_no_whole_nodes(engine, projection, key):
    cycle = "(a)-[:WORKS_AT|BASED_IN]->(b)-[:WORKS_AT|BASED_IN]->(a)"
    result = engine.execute(f"MATCH {cycle} {projection}")
    assert result.schema.field(key).type == pa.int64()
    assert result.to_pylist() == []


def test_optional_impossible_cycle_keeps_the_outer_row(engine):
    result = engine.execute(
        "MATCH (x:City) OPTIONAL MATCH (x), "
        "(a)-[:WORKS_AT|BASED_IN]->(b)-[:WORKS_AT|BASED_IN]->(a) "
        "RETURN x.name AS city, b"
    )
    assert result.to_pylist() == [{"city": "Paris", "b.id": None}]


@pytest.mark.parametrize("use_csr", [False, True])
def test_nested_empty_alternatives_can_project_the_middle_node(use_csr):
    config = GraphConfig.builder()
    tables = {}
    for label in ["P", "C", "D"]:
        config = config.node_table(label, "id")
        tables[label] = pa.table({"id": [1]})
    for kind, source, target in [("F", "P", "C"), ("G", "C", "P"), ("H", "C", "D")]:
        config = config.rel_table(kind, source, target, "src", "dst")
        tables[kind] = pa.table({"src": [1], "dst": [1]})
    engine = CypherEngine(config.build(), tables, use_csr=use_csr)
    # The P↔C cycle takes two hops. There is no three-hop cycle, and D has no exit.
    hop = "-[:F|G|H*1..1]->"
    empty = engine.execute(f"MATCH (a){hop}(b){hop}(c){hop}(a) RETURN b")
    assert empty.schema.field("b.id").type == pa.int64()
    assert empty.to_pylist() == []
    live = engine.execute(f"MATCH (a){hop}(b){hop}(a) RETURN b.id AS id")
    assert live.to_pylist() == [{"id": 1}, {"id": 1}]


@pytest.mark.parametrize("distinct", [True, False], ids=["distinct", "union"])
def test_deduplication_cannot_merge_nodes_from_different_tables(engine, distinct):
    match = "MATCH (a)-[:WORKS_AT|BASED_IN]->(b)"
    assert engine.execute(f"{match} RETURN b.id AS id").to_pylist() == [
        {"id": 1},
        {"id": 1},
    ]
    query = (
        f"{match} RETURN DISTINCT b"
        if distinct
        else f"{match} RETURN b UNION {match} RETURN b"
    )
    with pytest.raises(
        (ValueError, NotImplementedError), match="(?i)mixed|multiple|ambiguous"
    ):
        engine.execute(query)


@pytest.mark.parametrize("use_csr", [False, True])
def test_whole_node_projection_uses_the_actual_branch_tables(use_csr):
    config = GraphConfig.builder()
    tables = {}
    # A pipe is legal in a table name. A fourth, unrelated table even has
    # the same spelling as the two destination labels joined with a pipe.
    for label, key in [
        ("Person", "pid"),
        ("Com|pany", "cid"),
        ("City", "tid"),
        ("Com|pany|City", "unrelated"),
    ]:
        config = config.node_table(label, key)
        tables[label] = pa.table({key: [1]})
    for kind, source, target in [
        ("R", "Person", "Com|pany"),
        ("S", "Com|pany", "City"),
        ("T", "Com|pany|City", "Person"),
    ]:
        config = config.rel_table(kind, source, target, "src", "dst")
        tables[kind] = pa.table({"src": [1], "dst": [1]})
    engine = CypherEngine(config.build(), tables, use_csr=use_csr)

    # `b` is never in the unrelated table, so a later hop must not read it.
    assert (
        engine.execute(
            "MATCH (a)-[:R|S]->(b) MATCH (b)-[:T]->(c) RETURN c.pid"
        ).to_pylist()
        == []
    )

    path = "(a)-[:R|S]->(b)"
    matched = engine.execute("MATCH (a:Person)-[:R|S]->(b)-[:R|S]->(c) RETURN b")
    assert matched.to_pylist() == [{"b.cid": 1}]
    empty = engine.execute(f"MATCH {path}-[:R|S]->(a) RETURN b")
    assert set(empty.column_names) == {"b.pid", "b.cid", "b.tid"}
    assert empty.to_pylist() == []
    literal = engine.execute("MATCH (b:`Com|pany`) RETURN labels(b) AS labels")
    assert literal.to_pylist() == [{"labels": ["Com|pany"]}]


@pytest.fixture(params=[False, True], ids=["joins", "csr"])
def unicode_engine(request):
    config = (
        GraphConfig.builder()
        .node_table("Ä", "id")
        .node_table("B", "id")
        .rel_table("R", "Ä", "B", "src", "dst")
        .rel_table("S", "ä", "B", "src", "dst")
        .build()
    )
    return CypherEngine(
        config,
        {
            "Ä": pa.table({"id": [1, 3]}),
            "B": pa.table({"id": [2]}),
            "R": pa.table({"src": [1], "dst": [2]}),
            "S": pa.table({"src": [3], "dst": [2]}),
        },
        use_csr=request.param,
    )


@pytest.mark.parametrize(
    "pattern",
    [
        "MATCH (a:ä)-[:R]->(b:B)",
        "MATCH (b:B)<-[:R]-(a:ä)",
        "MATCH (b:B)-[:R]-(a:ä)",
        "MATCH (a:ä)-[:R*1..2]->(b:B)",
        "MATCH (a:Ä) MATCH (a:ä)-[:R]->(b:B)",
        "MATCH (a:Ä) MATCH (a:ä)-[:R]->(b:B) WHERE labels(a) = ['Ä']",
        "MATCH p=shortestPath((a:ä)-[:R*1..2]->(b:B)) WHERE length(p) = 1",
        "MATCH p=(a:ä)-[:R]->(b:B) WHERE length(p) = 1",
    ],
)
def test_endpoint_labels_use_registry_unicode_casing(unicode_engine, pattern):
    result = unicode_engine.execute(f"{pattern} RETURN a.id AS src, b.id AS dst")
    assert result.to_pylist() == [{"src": 1, "dst": 2}]


@pytest.mark.parametrize("edge", ["-[:R|S*1..2]->", "-[:R|S]-"])
def test_equivalent_endpoint_spellings_preserve_both_edges(unicode_engine, edge):
    query = f"MATCH (a:ä){edge}(b:B) RETURN a.id AS id ORDER BY id"
    assert unicode_engine.execute(query).to_pylist() == [{"id": 1}, {"id": 3}]


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize(
    "creators", ["authorOfPost|authorOfComment", "authorOfComment|authorOfPost"]
)
@pytest.mark.parametrize("min_hops", [0, 1])
def test_variable_length_alternation_resolves_ambiguous_bound_label(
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
    expected = (
        [{"m.id": 1, "q.id": 1}, {"m.id": 10, "q.id": 1}]
        if min_hops == 0
        else [{"m.id": 10, "q.id": 1}]
    )
    rows = sorted(
        engine.execute(query).to_pylist(), key=lambda row: (row["m.id"], row["q.id"])
    )
    assert rows == expected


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


@pytest.mark.parametrize("use_csr", [False, True])
def test_impossible_untyped_hop_can_return_a_node_with_conflicting_properties(use_csr):
    config = GraphConfig.builder()
    tables = {}
    for label, code in [("Person", "P"), ("City", 77), ("Company", "CO")]:
        config = config.node_table(label, "id")
        tables[label] = pa.table({"id": [1], "code": [code]})
    for kind, source in [("A", "City"), ("B", "Company")]:
        config = config.rel_table(kind, source, "Person", "src", "dst")
        tables[kind] = pa.table({"src": [1], "dst": [1]})
    engine = CypherEngine(config.build(), tables, use_csr=use_csr)
    assert engine.execute("MATCH (x:Person)-[r]->(:Person) RETURN x").to_pylist() == []


@pytest.mark.parametrize("use_csr", [False, True])
def test_impossible_named_path_keeps_each_relationship_property_type(use_csr):
    config = (
        GraphConfig.builder()
        .node_table("Person", "id")
        .node_table("Company", "id")
        .node_table("City", "id")
        .rel_table("WORKS_AT", "Person", "Company", "src", "dst")
        .rel_table("BASED_IN", "Company", "City", "src", "dst")
        .build()
    )
    tables = {label: pa.table({"id": [1]}) for label in ["Person", "Company", "City"]}
    for kind, since in [("WORKS_AT", "2020"), ("BASED_IN", 2020)]:
        tables[kind] = pa.table({"src": [1], "dst": [1], "since": [since]})
    engine = CypherEngine(config, tables, use_csr=use_csr)
    result = engine.execute(
        "MATCH p=(:City)-[w:WORKS_AT]->(:Company)-[b:BASED_IN]->(:City) "
        "RETURN length(p), w.since AS employment, b.since AS location"
    )
    assert result.schema.field("employment").type == pa.string()
    assert result.schema.field("location").type == pa.int64()
    assert result.to_pylist() == []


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
