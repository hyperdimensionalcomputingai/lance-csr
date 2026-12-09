# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The lance-csr Authors

"""Relationship identity: one MATCH binds each relationship at most once (relationship
isomorphism), and a relationship variable written again is that same relationship."""

import pyarrow as pa
import pytest
from lance_csr import CypherEngine, GraphConfig

CONFIG = (
    GraphConfig.builder()
    .node_table("Person", "id")
    .rel_table("KNOWS", "Person", "Person", "src", "dst")
    .build()
)
PEOPLE = pa.table({"id": [1, 2, 3, 4], "name": ["A", "B", "C", "D"]})
# A->B and C->B: two edges into B.
KNOWS = pa.table({"src": [1, 3], "dst": [2, 2]})
RETURN = " RETURN a.name AS a, c.name AS c ORDER BY a, c"
DISTINCT = [{"a": "A", "c": "C"}, {"a": "C", "c": "A"}]


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("MATCH (a:Person)-[r1:KNOWS]->(b:Person)<-[r2:KNOWS]-(c:Person)", DISTINCT),
        ("MATCH (a:Person)-[:KNOWS]->(:Person)<-[:KNOWS]-(c:Person)", DISTINCT),
        ("MATCH (a:Person)-[:KNOWS]->(b:Person), (c:Person)-[:KNOWS]->(b)", DISTINCT),
        ("MATCH (a:Person)-[:KNOWS]-(b:Person)-[:KNOWS]-(c:Person)", DISTINCT),
        (
            "MATCH p = (a:Person)-[r1:KNOWS]->(b:Person)<-[r2:KNOWS]-(c:Person)",
            DISTINCT,
        ),
        # Separate MATCH clauses may bind the same relationship again.
        (
            "MATCH (a:Person)-[:KNOWS]->(b:Person) MATCH (c:Person)-[:KNOWS]->(b)",
            [{"a": a, "c": c} for a in "AC" for c in "AC"],
        ),
    ],
)
def test_one_match_binds_each_relationship_once(use_csr, query, expected):
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": KNOWS}, use_csr=use_csr)
    assert engine.execute(query + RETURN).to_pylist() == expected


# A->B (w 10) and B->C (w 20).
CHAIN = pa.table({"src": [1, 2], "dst": [2, 3], "w": [10, 20]})
BOUND_EDGE = "MATCH (n:Person) MATCH (a:Person)-[r:KNOWS]->(b) "
SAME = "MATCH (a:Person)-[r:KNOWS]->(b:Person), "
ENDS = " RETURN a.name AS a, b.name AS b, c.name AS c, d.name AS d ORDER BY a, c"
AB, BC = ("A", "B"), ("B", "C")


def ends(*rows):
    return [{"a": a, "b": b, "c": c, "d": d} for (a, b), (c, d) in rows]


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize(
    ("query", "expected"),
    [
        (SAME + "(c:Person)-[r]->(d:Person)" + ENDS, ends((AB, AB), (BC, BC))),
        (SAME + "(c)-[r:KNOWS]->(d)" + ENDS, ends((AB, AB), (BC, BC))),
        (SAME + "(d:Person)<-[r]-(c:Person)" + ENDS, ends((AB, AB), (BC, BC))),
        (
            SAME + "(c:Person)-[r]-(d:Person)" + ENDS,
            ends((AB, AB), (AB, AB[::-1]), (BC, BC), (BC, BC[::-1])),
        ),
        (
            "MATCH (a:Person)-[r:KNOWS]->(b:Person) MATCH (c)-[r]->(d)" + ENDS,
            ends((AB, AB), (BC, BC)),
        ),
        (SAME + "(b)-[r]->(a) RETURN a.name AS a", []),
        (SAME + "(c)-[r {w: 10}]->(d) RETURN a.name AS a", [{"a": "A"}]),
        (SAME + "(c)-[r]->(d) RETURN r.w AS w ORDER BY w", [{"w": 10}, {"w": 20}]),
    ],
)
def test_reused_relationship_variable_is_the_same_edge(use_csr, query, expected):
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": CHAIN}, use_csr=use_csr)
    assert engine.execute(query).to_pylist() == expected


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize("edge", ["r", "r:KNOWS"])
def test_optional_keeps_the_bound_relationship(use_csr, edge):
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": CHAIN}, use_csr=use_csr)
    query = BOUND_EDGE + f"WITH n, r OPTIONAL MATCH (n)-[{edge}]->(x) "
    # Each of the four people is paired with both edges before the optional hop.
    # Only the edge's own source can supply x. The other rows keep their edge.
    rows = engine.execute(
        query + "RETURN x.id AS target, collect(r.w) AS w ORDER BY target"
    ).to_pylist()
    assert {row["target"]: sorted(row["w"]) for row in rows} == {
        2: [10],
        3: [20],
        None: [10, 10, 10, 20, 20, 20],
    }
    (counts,) = engine.execute(
        query + "RETURN type(r) AS kind, labels(r) AS labels, "
        "count(r) AS rows, count(DISTINCT r) AS edges"
    ).to_pylist()
    assert counts == {"kind": "KNOWS", "labels": ["KNOWS"], "rows": 8, "edges": 2}


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize(
    ("clause", "original", "alias"),
    [("MATCH", "r", "edge"), ("OPTIONAL MATCH", "friendship edge", "friendship")],
)
def test_renamed_relationship_cannot_be_reused_in_a_pattern(
    use_csr, clause, original, alias
):
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": CHAIN}, use_csr=use_csr)
    with pytest.raises(NotImplementedError) as error:
        engine.execute(
            f"MATCH (n:Person) MATCH (a:Person)-[`{original}`:KNOWS]->(b) "
            f"WITH n, `{original}` AS {alias} {clause} p=(n)-[{alias}]->(x) RETURN p"
        )
    assert str(error.value) == (
        "Unsupported Cypher feature: "
        "A relationship alias from `WITH` can’t be used in a later pattern. "
        f"Keep `{original}` in `WITH` and use it as the relationship variable."
    )


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize("projection", ["r", "r AS R"])
def test_relationship_reuse_ignores_case(use_csr, projection):
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": CHAIN}, use_csr=use_csr)
    first = BOUND_EDGE + f"WITH n, {projection} "
    tail = " (n)-[R]->(x) RETURN x.id AS x ORDER BY x"
    matched = [{"x": 2}, {"x": 3}]
    assert engine.execute(first + "MATCH" + tail).to_pylist() == matched
    assert (
        engine.execute(first + "OPTIONAL MATCH" + tail).to_pylist()
        == matched + [{"x": None}] * 6
    )


@pytest.mark.parametrize("use_csr", [False, True])
def test_renamed_relationship_can_be_used_as_a_value(use_csr):
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": CHAIN}, use_csr=use_csr)
    first = "MATCH (:Person)-[r:KNOWS]->(:Person) WITH r AS edge WHERE edge.w > 10 "
    assert engine.execute(first + "RETURN edge").to_pylist() == [
        {"edge__src": 2, "edge__dst": 3, "edge__w": 20}
    ]
    (row,) = engine.execute(
        first + "RETURN type(edge) AS kind, collect(edge) AS edges, count(edge) AS n"
    ).to_pylist()
    assert row == {"kind": "KNOWS", "edges": [{"src": 2, "dst": 3, "w": 20}], "n": 1}


@pytest.mark.parametrize("use_csr", [False, True])
def test_dropped_relationship_alias_can_bind_a_different_type(use_csr):
    config = (
        GraphConfig.builder()
        .node_table("Person", "id")
        .rel_table("KNOWS", "Person", "Person", "src", "dst")
        .rel_table("FOLLOWS", "Person", "Person", "src", "dst")
        .build()
    )
    engine = CypherEngine(
        config,
        {
            "Person": PEOPLE,
            "KNOWS": CHAIN,
            "FOLLOWS": pa.table({"src": [4], "dst": [2]}),
        },
        use_csr=use_csr,
    )
    query = BOUND_EDGE + (
        "WITH n, r AS edge WITH n MATCH (n)-[edge]->(x) "
        "RETURN DISTINCT n.id AS n ORDER BY n"
    )
    assert engine.execute(query).to_pylist() == [{"n": 1}, {"n": 2}, {"n": 4}]


@pytest.mark.parametrize("use_csr", [False, True])
def test_optional_shares_only_a_nullable_relationship(use_csr):
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": KNOWS}, use_csr=use_csr)
    query = (
        "MATCH (a:Person) OPTIONAL MATCH (a)-[r:KNOWS]->(b) "
        "WITH a.name AS name, r OPTIONAL MATCH (x)-[r]->(y) "
        "RETURN name, x.name AS found ORDER BY name"
    )
    assert engine.execute(query).to_pylist() == [
        {"name": name, "found": name if name in ("A", "C") else None} for name in "ABCD"
    ]


@pytest.mark.parametrize("use_csr", [False, True])
def test_optional_reuse_preserves_all_wildcard_types(use_csr):
    config = (
        GraphConfig.builder()
        .node_table("Person", "id")
        .rel_table("KNOWS", "Person", "Person", "src", "dst")
        .rel_table("FOLLOWS", "Person", "Person", "src", "dst")
        .build()
    )
    engine = CypherEngine(
        config,
        {
            "Person": PEOPLE,
            "KNOWS": KNOWS,
            "FOLLOWS": pa.table({"src": [4], "dst": [2]}),
        },
        use_csr=use_csr,
    )
    for prefix in ("MATCH ", "MATCH p = "):
        query = (
            prefix + "(s:Person)-[r]->(d:Person) OPTIONAL MATCH (x)-[r]->(d) "
            "RETURN s.id AS s, x.id AS x ORDER BY s"
        )
        assert engine.execute(query).to_pylist() == [
            {"s": i, "x": i} for i in (1, 3, 4)
        ]
    # r_ and r have overlapping physical column prefixes.
    query = (
        "MATCH (r_:Person)-[r:KNOWS]->(b) OPTIONAL MATCH (r_)-[r]->(b) "
        "RETURN r_.id AS source ORDER BY source"
    )
    assert engine.execute(query).to_pylist() == [{"source": 1}, {"source": 3}]


def test_reused_relationship_variable_rejects_variable_length():
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": CHAIN})
    with pytest.raises(Exception, match="variable-length segment"):
        engine.execute(SAME + "(c)-[r*1..2]->(d) RETURN c")


@pytest.mark.parametrize("use_csr", [False, True])
def test_wildcard_walk_from_carried_node(use_csr):
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": CHAIN}, use_csr=use_csr)
    rows = engine.execute(
        "MATCH (:Person)-[:KNOWS]->(b) WITH b MATCH (b)-[fresh]->(x) "
        "RETURN b.id AS source, x.id AS target, type(fresh) AS kind"
    ).to_pylist()
    assert rows == [{"source": 2, "target": 3, "kind": "KNOWS"}]


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize(
    ("query", "typed_rows"),
    [
        (
            "MATCH ()-[r:KNOWS]->() RETURN 0 AS n, type(r) AS kind "
            "UNION ALL MATCH ()-[R]->() RETURN size([R]) AS n, type(R) AS kind",
            2,
        ),
        (
            "MATCH ()-[r:KNOWS]->() WITH count(r) AS n "
            "MATCH ()-[R]->() RETURN size([R]) AS n, type(R) AS kind",
            0,
        ),
        ("MATCH ()-[R]->() RETURN size([r]) AS n, type(r) AS kind", 0),
    ],
)
def test_fresh_wildcard_can_reuse_a_typed_name(use_csr, query, typed_rows):
    config = (
        GraphConfig.builder()
        .node_table("Person", "id")
        .rel_table("KNOWS", "Person", "Person", "src", "dst")
        .rel_table("LIKES", "Person", "Person", "src", "dst")
        .build()
    )
    likes = pa.table({"src": [2], "dst": [4]})
    engine = CypherEngine(
        config, {"Person": PEOPLE, "KNOWS": CHAIN, "LIKES": likes}, use_csr=use_csr
    )
    rows = engine.execute(query).to_pylist()
    assert sorted((row["n"], row["kind"]) for row in rows) == [
        (0, "KNOWS")
    ] * typed_rows + [
        (1, "KNOWS"),
        (1, "KNOWS"),
        (1, "LIKES"),
    ]


@pytest.mark.parametrize("use_csr", [False, True])
def test_wildcard_walk_from_optional_node_record(use_csr):
    config = (
        GraphConfig.builder()
        .node_table("Person", "k")
        .node_table("Document", "k")
        .rel_table("CITES", "Person", "Document", "src", "dst")
        .rel_table("NEXT", "Document", "Document", "src", "dst")
        .build()
    )
    engine = CypherEngine(
        config,
        {
            "Person": pa.table({"k": [1, 2]}),
            "Document": pa.table({"k": [1, 3]}),
            "CITES": pa.table({"src": [1], "dst": [1]}),
            "NEXT": pa.table({"src": [1], "dst": [3]}),
        },
        use_csr=use_csr,
    )
    rows = engine.execute(
        "MATCH (p:Person) OPTIONAL MATCH (p)-[:CITES]->(d) WITH d AS source "
        "MATCH (source)-[r]->(x) RETURN type(r) AS kind, x.k AS target"
    ).to_pylist()
    assert rows == [{"kind": "NEXT", "target": 3}]
