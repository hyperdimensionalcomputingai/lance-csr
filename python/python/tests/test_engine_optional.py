# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""OPTIONAL MATCH, and a WHERE between two reading clauses.

Uses the graph from ``test_engine_csr.py``: people 1-6 aged 20-70, with valid edges
1->2 (twice), 1->3, 2->3, 3->3 and 5->1. Expected answers are written out by hand.
"""

import pyarrow as pa
import pytest
from lance_csr import CypherEngine, GraphConfig
from test_engine_csr import CONFIG, KNOWS, PEOPLE

N = None
CASES = [
    # People without a match keep their row, with nulls.
    (
        "MATCH (a:Person) OPTIONAL MATCH (a)-[:KNOWS]->(b:Person) RETURN a.id, b.id",
        [(1, 2), (1, 2), (1, 3), (2, 3), (3, 3), (4, N), (5, 1), (6, N)],
    ),
    # The WHERE filters inside the optional part: a=5 keeps its row, with a null.
    (
        "MATCH (a:Person) OPTIONAL MATCH (a)-[:KNOWS]->(b:Person) WHERE b.age > 30 "
        "RETURN a.id, b.id",
        [(1, 3), (2, 3), (3, 3), (4, N), (5, N), (6, N)],
    ),
    # The optional clause's own WHERE on the relationship, on both, and with OR.
    (
        "MATCH (a:Person) OPTIONAL MATCH (a)-[r:KNOWS]->(b:Person) "
        "WHERE r.since > 2002 RETURN a.id, b.id",
        [(1, N), (2, 3), (3, 3), (4, N), (5, 1), (6, N)],
    ),
    (
        "MATCH (a:Person) OPTIONAL MATCH (a)-[r:KNOWS]->(b:Person) "
        "WHERE r.since > 2002 AND b.age > 30 RETURN a.id, b.id",
        [(1, N), (2, 3), (3, 3), (4, N), (5, N), (6, N)],
    ),
    (
        "MATCH (a:Person) OPTIONAL MATCH (a)-[:KNOWS]->(b:Person) "
        "WHERE b.age < 25 OR b.age > 35 RETURN a.id, b.id",
        [(1, 3), (2, 3), (3, 3), (4, N), (5, 1), (6, N)],
    ),
    # A WHERE that also reads the earlier variable.
    (
        "MATCH (a:Person) OPTIONAL MATCH (a)-[:KNOWS]->(b:Person) WHERE b.age > a.age "
        "RETURN a.id, b.id",
        [(1, 2), (1, 2), (1, 3), (2, 3), (3, N), (4, N), (5, N), (6, N)],
    ),
    (
        "MATCH (a:Person) OPTIONAL MATCH (a)-[:KNOWS]->(b:Person) "
        "RETURN a.id, count(b.id) AS n",
        [(1, 3), (2, 1), (3, 1), (4, 0), (5, 1), (6, 0)],
    ),
    # count(r) counts matched relationships; DISTINCT folds the identical 1->2 edges.
    (
        "MATCH (a:Person) OPTIONAL MATCH (a)-[r:KNOWS]->(b:Person) "
        "RETURN a.id, count(r) AS n, count(DISTINCT r) AS d",
        [(1, 3, 2), (2, 1, 1), (3, 1, 1), (4, 0, 0), (5, 1, 1), (6, 0, 0)],
    ),
    (
        "MATCH (a:Person)-[r:KNOWS]->(b:Person) WITH r RETURN count(r) AS n",
        [(6,)],
    ),
    # A WHERE between MATCH and OPTIONAL MATCH filters the MATCH.
    (
        "MATCH (a:Person) WHERE a.id < 3 OPTIONAL MATCH (a)<-[:KNOWS]-(c:Person) "
        "RETURN a.id, c.id",
        [(1, 5), (2, 1), (2, 1)],
    ),
    (
        "MATCH (a:Person) WHERE a.id > 4 "
        "OPTIONAL MATCH (a)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) "
        "RETURN a.id, c.id",
        [(5, 2), (5, 2), (5, 3), (6, N)],
    ),
    (
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH DISTINCT b "
        "OPTIONAL MATCH (b)-[:KNOWS]->(c:Person {id: 1}) RETURN b.id, c.id",
        [(1, N), (2, N), (3, N)],
    ),
    # Repeated input rows each keep their own matches.
    (
        "MATCH (a:Person)-[:KNOWS]->(b:Person) "
        "OPTIONAL MATCH (b)-[:KNOWS]->(c:Person) RETURN b.id, c.id",
        [(1, 2), (1, 2), (1, 3), (2, 3), (2, 3), (3, 3), (3, 3), (3, 3)],
    ),
    # A WHERE after the OPTIONAL MATCH drops the null rows instead of nulling more.
    (
        "MATCH (a:Person) OPTIONAL MATCH (a)-[:KNOWS]->(b:Person) "
        "WITH a, b WHERE b.age > 30 RETURN a.id, b.id",
        [(1, 3), (2, 3), (3, 3)],
    ),
]


def rows(table):
    return sorted(
        (tuple(r.values()) for r in table.to_pylist()),
        key=lambda t: [(v is None, v) for v in t],
    )


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize(("query", "expected"), CASES)
def test_optional_match(use_csr, query, expected):
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": KNOWS}, use_csr=use_csr)
    got = engine.execute(query)
    assert rows(got) == sorted(expected, key=lambda t: [(v is None, v) for v in t])


def test_optional_hop_is_one_outer_csr_expansion():
    # One hop: an outer expansion of the input, with no second copy of it and no join.
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": KNOWS}, use_csr=True)
    plan = engine.explain(
        "MATCH (a:Person) OPTIONAL MATCH (a)-[:KNOWS]->(b:Person) RETURN a.id, b.id"
    )
    physical = plan[plan.index("physical_plan") :]
    assert "outer" in physical and "Join" not in physical
    # Its own WHERE on the optional node or relationship moves into that expansion.
    for where in ["b.age > 30", "r.since > 2002 AND b.age > 30"]:
        plan = engine.explain(
            "MATCH (a:Person) OPTIONAL MATCH (a)-[r:KNOWS]->(b:Person) "
            f"WHERE {where} RETURN a.id, b.id"
        )
        physical = plan[plan.index("physical_plan") :]
        assert "outer" in physical and "Join" not in physical, where
    # A WHERE that reads an earlier variable can't: it keeps the left join.
    plan = engine.explain(
        "MATCH (a:Person) OPTIONAL MATCH (a)-[:KNOWS]->(b:Person) WHERE b.age > a.age "
        "RETURN a.id, b.id"
    )
    physical = plan[plan.index("physical_plan") :]
    assert "outer" not in physical and "join_type=Left" in physical


def test_chained_optional_degree_histogram():
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": KNOWS}, use_csr=True)
    # A missing first hop feeds a null source to the second. Parallel first
    # hops each contribute their own count to the original person's group.
    query = (
        "MATCH (a:Person) OPTIONAL MATCH (a)-[:KNOWS]->(b:Person) "
        "OPTIONAL MATCH (b)-[:KNOWS]->(c:Person) "
        "WITH a, count(c) AS d RETURN d, count(*) AS n"
    )
    assert rows(engine.execute(query)) == [(0, 2), (1, 2), (3, 2)]
    assert "degrees=" in engine.explain(query).split("physical_plan", 1)[1]


def test_optional_match_needs_a_bound_variable():
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": KNOWS})
    with pytest.raises(Exception, match="OPTIONAL MATCH"):
        engine.execute("MATCH (a:Person) OPTIONAL MATCH (x:Person) RETURN a.id, x.id")


@pytest.mark.parametrize("use_csr", [False, True])
def test_filtered_optional_relationship_type(use_csr):
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": KNOWS}, use_csr=use_csr)
    match = "MATCH (a:Person) OPTIONAL MATCH (a)-[r:KNOWS]->(b:Person) "
    result = " RETURN a.id, type(r) AS kind, labels(r) AS labels"
    expected = [
        (1, None, None),
        (2, "KNOWS", ["KNOWS"]),
        (3, "KNOWS", ["KNOWS"]),
        (4, None, None),
        (5, None, None),
        (6, None, None),
    ]
    where = "WHERE r.since > 2002 AND b.age > 30"
    assert rows(engine.execute(match + where + result)) == expected
    if use_csr:
        plan = engine.explain(match + where + result).split("physical_plan", 1)[1]
        assert "outer" in plan and "Join" not in plan
    for kind in ["type(r)", "head(labels(r))"]:
        query = match + where + f" AND {kind} = $kind" + result
        assert rows(engine.execute(query, {"kind": "KNOWS"})) == expected
        assert rows(engine.execute(query, {"kind": "OTHER"})) == [
            (i, None, None) for i in range(1, 7)
        ]


def test_continued_path_expands_from_the_cheaper_bound_end():
    # People create 4 posts each, forums hold 1: the optional path, written from
    # `friend`, should expand from `forum` and check the creator at the end.
    config = (
        GraphConfig.builder()
        .node_table("Person", "id")
        .node_table("Post", "id")
        .node_table("Forum", "id")
        .rel_table("postHasCreator", "Post", "Person", "src", "dst")
        .rel_table("containerOf", "Forum", "Post", "src", "dst")
        .build()
    )
    i64 = pa.int64()
    datasets = {
        "Person": pa.table({"id": pa.array([1, 2], i64)}),
        "Post": pa.table({"id": pa.array(range(100, 108), i64)}),
        "Forum": pa.table({"id": pa.array([10, 11], i64)}),
        "postHasCreator": pa.table(
            {
                "src": pa.array(range(100, 108), i64),
                "dst": pa.array([1] * 4 + [2] * 4, i64),
            }
        ),
        "containerOf": pa.table(
            {"src": pa.array([10, 11], i64), "dst": pa.array([100, 106], i64)}
        ),
    }
    query = (
        "MATCH (friend:Person), (forum:Forum) WITH friend, forum "
        "OPTIONAL MATCH (friend)<-[:postHasCreator]-(post:Post)"
        "<-[:containerOf]-(forum) RETURN friend.id, forum.id, count(post.id) AS n"
    )
    for use_csr in (False, True):
        engine = CypherEngine(config, datasets, use_csr=use_csr)
        assert rows(engine.execute(query)) == [
            (1, 10, 1),
            (1, 11, 0),
            (2, 10, 0),
            (2, 11, 1),
        ]
    plan = engine.explain(query)
    assert "key=forum__id" in plan[plan.index("physical_plan") :]
