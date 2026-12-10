# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Chains of WITH clauses, WITH DISTINCT, and whole nodes carried through WITH.

Uses the graph from ``test_engine_csr.py``. Its valid edges are 1->2 (twice), 1->3,
2->3, 3->3 and 5->1. Expected answers are written out by hand.
"""

import re

import lance
import pyarrow as pa
import pytest
from lance_csr import CypherEngine
from test_engine_csr import CONFIG, KNOWS, PEOPLE

CASES = [
    # Group per node, then filter the groups in a second WITH.
    (
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH b, count(*) AS n "
        "WITH b, n WHERE n > 1 RETURN b.id, n",
        [(2, 2), (3, 3)],
    ),
    # A whole node through WITH, then matched on again.
    (
        "MATCH (a:Person {id: 1})-[:KNOWS]->(b:Person) WITH b "
        "MATCH (b)-[:KNOWS]->(c:Person) RETURN b.id, c.id",
        [(2, 3), (2, 3), (3, 3)],
    ),
    # WITH DISTINCT removes the duplicate paths to b before expanding again.
    (
        "MATCH (a:Person {id: 1})-[:KNOWS*1..2]->(b:Person) WITH DISTINCT b "
        "MATCH (b)-[:KNOWS]->(c:Person) RETURN b.id, c.id",
        [(2, 3), (3, 3)],
    ),
    (
        "MATCH (a:Person {id: 1})-[:KNOWS]->(b:Person) WITH DISTINCT b "
        "MATCH (b)-[:KNOWS]->(c:Person) WITH c, count(*) AS n RETURN c.id, n",
        [(3, 2)],
    ),
    (
        "MATCH (a:Person) WITH a WHERE a.age > 20 WITH a.id AS id "
        "WITH id WHERE id < 5 RETURN id",
        [(2,), (3,), (4,)],
    ),
    # WHERE right after WITH filters before the next MATCH.
    (
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH DISTINCT b WHERE b.age > 30 "
        "MATCH (b)-[:KNOWS]->(c:Person) RETURN b.id, c.id",
        [(3, 3)],
    ),
    # WITH drops `a`; the second MATCH binds a new `a` (all edges into 1, 2 or 3).
    (
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH DISTINCT b "
        "MATCH (a:Person)-[:KNOWS]->(b) RETURN a.id, b.id",
        [(1, 2), (1, 2), (1, 3), (2, 3), (3, 3), (5, 1)],
    ),
    # A camelCase scalar carried through a second WITH stays reachable.
    (
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH a, count(b) AS bCount "
        "WITH a, bCount RETURN a.id, bCount",
        [(1, 3), (2, 1), (3, 1), (5, 1)],
    ),
    # Renaming a node keeps its properties reachable under the new name.
    (
        "MATCH (a:Person {id: 1})-[:KNOWS]->(b:Person) WITH b AS x RETURN x.name",
        [("b",), ("b",), ("c",)],
    ),
    # An unaliased property stays addressable as `b.name` after WITH.
    (
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH b.name, a.id AS aid "
        "WHERE aid = 1 RETURN b.name, aid",
        [("b", 1), ("b", 1), ("c", 1)],
    ),
]


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize(("query", "expected"), CASES)
def test_with_chain(use_csr, query, expected):
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": KNOWS}, use_csr=use_csr)
    got = sorted(tuple(r.values()) for r in engine.execute(query).to_pylist())
    assert got == sorted(expected)


def test_camel_case_aggregate_alias_can_be_ordered_by():
    # Failed to plan before ("No field named edgecount"): aggregate aliases were kept as
    # written while the follow-up projection looked them up lowercased.
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": KNOWS})
    got = engine.execute(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) "
        "RETURN b.id AS id, count(*) AS edgeCount ORDER BY edgeCount DESC"
    )
    assert got.to_pylist() == [
        {"id": 3, "edgecount": 3},
        {"id": 2, "edgecount": 2},
        {"id": 1, "edgecount": 1},
    ]


def hop_takes_b_columns(plan):
    """Whether a CSR hop in the physical plan fetches b's name or age for every edge."""
    physical = plan.split("physical_plan")[-1]
    return re.search(r"CsrExpandExec.*take=b\[[^]]*b__(name|age)", physical) is not None


def test_grouped_node_columns_fetched_after_grouping():
    # With a node index (unique integer ids), `WITH b, ...` groups by b's id and looks
    # its other columns up afterwards; without one it groups by all of b's columns.
    query = (
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH b, count(*) AS n "
        "RETURN b.id AS id, b.name AS name, b.age AS age, n"
    )
    datasets = {"Person": PEOPLE, "KNOWS": KNOWS}
    csr = CypherEngine(CONFIG, datasets, use_csr=True)
    join = CypherEngine(CONFIG, datasets)
    plan = csr.explain(query)
    assert "NodeLookupExec: key=b__id" in plan
    # No hop under the aggregate takes b's other columns; the lookup fetches them.
    assert not hop_takes_b_columns(plan), plan
    assert "NodeLookup" not in join.explain(query)
    by_id = lambda t: sorted(t.to_pylist(), key=lambda r: r["id"])  # noqa: E731
    assert by_id(csr.execute(query)) == by_id(join.execute(query))


@pytest.mark.parametrize(
    ("query", "lookup"),
    [
        # Grouping by b's id and other properties groups by the id alone.
        (
            "MATCH (a:Person)-[:KNOWS]->(b:Person) "
            "RETURN b.id AS id, b.name AS name, count(a.id) AS n",
            True,
        ),
        (
            "MATCH (a:Person)-[:KNOWS]->(b:Person) "
            "RETURN b.name AS x, a.age AS age, b.id AS id, b.name AS y, count(*) AS n",
            True,
        ),
        (
            "MATCH (a:Person) OPTIONAL MATCH (a)-[:KNOWS]->(b:Person) "
            "RETURN b.id AS id, b.age AS age, count(*) AS n",
            True,
        ),
        # Without the id, two nodes may share the other properties: plain grouping.
        (
            "MATCH (a:Person)-[:KNOWS]->(b:Person) "
            "RETURN b.name AS name, count(*) AS n",
            False,
        ),
        (
            "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b.id AS id, count(*) AS n",
            False,
        ),
    ],
)
def test_grouped_node_properties_fetched_after_grouping(query, lookup):
    datasets = {"Person": PEOPLE, "KNOWS": KNOWS}
    csr = CypherEngine(CONFIG, datasets, use_csr=True)
    plan = csr.explain(query)
    assert ("NodeLookupExec: key=b__id" in plan) is lookup, plan
    if lookup:
        assert not hop_takes_b_columns(plan), plan
    rows = lambda t: sorted(map(str, t.to_pylist()))  # noqa: E731
    assert rows(csr.execute(query)) == rows(
        CypherEngine(CONFIG, datasets).execute(query)
    )


@pytest.mark.parametrize("use_csr", [False, True])
def test_unmatched_optional_node_groups_with_null_columns(use_csr):
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": KNOWS}, use_csr=use_csr)
    got = engine.execute(
        "MATCH (a:Person) OPTIONAL MATCH (a)-[:KNOWS]->(b:Person) "
        "WITH b, count(*) AS n RETURN b.id AS id, b.name AS name, n"
    ).to_pylist()
    rows = sorted((r["id"] or 0, r["name"], r["n"]) for r in got)
    # Persons 4 and 6 match nothing: one null b for both, with null columns.
    assert rows == [(0, None, 2), (1, "a", 1), (2, "b", 2), (3, "c", 3)]


def test_lookup_projected_away_is_dropped():
    # The OPTIONAL MATCH joins on b's id alone, so the lookup under the join's left
    # side fetches nothing anyone reads, even though b.name is used elsewhere.
    datasets = {"Person": PEOPLE, "KNOWS": KNOWS}
    query = (
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH b, collect(a.id) AS xs "
        "OPTIONAL MATCH (b)-[:KNOWS]->(c:Person) WHERE c.id IN xs "
        "WITH b, count(c) AS m RETURN b.name AS name, m"
    )
    csr = CypherEngine(CONFIG, datasets, use_csr=True)
    assert csr.explain(query).count("NodeLookupExec") == 2
    got = sorted((r["name"], r["m"]) for r in csr.execute(query).to_pylist())
    assert got == [("a", 0), ("b", 0), ("c", 1)]


@pytest.fixture(scope="module", params=[False, True], ids=["memory", "lance"])
def many_groups_engines(request, tmp_path_factory):
    # From Lance, with deleted rows, the lookup must still match the join path.
    lazy = request.param
    n = 20000
    people = pa.table(
        {
            "id": list(range(n)),
            "name": [None if i % 11 == 0 else f"p{i}" for i in range(n)],
            "age": [i % 90 for i in range(n)],
        }
    )
    knows = pa.table(
        {
            "src": pa.array([i % n for i in range(2 * n)], pa.int64()),
            "dst": pa.array([(i * 7 + 3) % n for i in range(2 * n)], pa.int64()),
        }
    )
    if lazy:
        root = tmp_path_factory.mktemp("engine_with")
        lance.write_dataset(people, root / "p.lance", max_rows_per_file=3000)
        lance.dataset(root / "p.lance").delete("id % 13 = 0")
        people = lance.dataset(root / "p.lance")
    datasets = {"Person": people, "KNOWS": knows}
    return (
        lazy,
        CypherEngine(CONFIG, datasets, use_csr=True),
        CypherEngine(CONFIG, datasets),
    )


@pytest.mark.parametrize(
    ("query", "lance_lookup"),
    [
        # More groups than one batch: from Lance, the columns are read whole once.
        (
            "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH b, collect(a.age) AS ages "
            "RETURN b.id AS id, b.name AS name, size(ages) AS n",
            True,
        ),
        # A few groups: from Lance, looked up by row id.
        (
            "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.id < 100 "
            "WITH b, collect(a.age) AS ages "
            "RETURN b.id AS id, b.name AS name, size(ages) AS n",
            True,
        ),
        # b's columns come from a scan, not a hop: from Lance, a lookup would read
        # them twice, so it keeps the plain grouping.
        (
            "MATCH (b:Person)-[:KNOWS]->(a:Person) WITH b, collect(a.age) AS ages "
            "RETURN b.id AS id, b.name AS name, size(ages) AS n",
            False,
        ),
        # The hop's b columns are also read before the grouping, by a WHERE or a
        # DISTINCT, so the hop keeps fetching them: from Lance, no second read.
        (
            "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE b.age > 10 "
            "WITH b, collect(a.age) AS ages "
            "RETURN b.id AS id, b.name AS name, size(ages) AS n",
            False,
        ),
        (
            "MATCH (a:Person)-[:KNOWS]->(b:Person) WITH DISTINCT a, b "
            "WITH b, collect(a.age) AS ages "
            "RETURN b.id AS id, b.name AS name, size(ages) AS n",
            False,
        ),
    ],
)
def test_node_lookup_over_many_groups(many_groups_engines, query, lance_lookup):
    lazy, csr, join = many_groups_engines
    plan = csr.explain(query)
    assert ("NodeLookupExec" in plan) is (lance_lookup or not lazy), plan
    by_id = lambda t: sorted(t.to_pylist(), key=lambda r: r["id"])  # noqa: E731
    assert by_id(csr.execute(query)) == by_id(join.execute(query))
