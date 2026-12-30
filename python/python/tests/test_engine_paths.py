# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""shortestPath / allShortestPaths, path functions, and list values.

Uses the graph from ``test_engine_csr.py``: people 1-6 named a-f, with valid edges 1->2
(twice), 1->3, 2->3, 3->3 and 5->1; 4->99 points at a missing person.
"""

from itertools import pairwise, product

import lance
import pyarrow as pa
import pytest
from lance_csr import CypherEngine, GraphConfig
from test_engine_csr import CONFIG, KNOWS, PEOPLE

CASES = [
    # Directed: 5->1->3 (2 hops) beats 5->1->2->3.
    (
        "MATCH (a:Person {id: 5}), (b:Person {id: 3}) "
        "MATCH p = shortestPath((a)-[:KNOWS*1..5]->(b)) RETURN length(p), nodes(p)",
        [(2, [5, 1, 3])],
    ),
    # Undirected, every shortest path: the duplicate 1->2 edge gives two paths 2-1-5,
    # as Cypher returns one path per distinct sequence of relationships.
    (
        "MATCH (a:Person {id: 2}), (b:Person {id: 5}) "
        "MATCH p = allShortestPaths((a)-[:KNOWS*1..5]-(b)) RETURN length(p), nodes(p)",
        [(2, [2, 1, 5]), (2, [2, 1, 5])],
    ),
    # No path: MATCH drops the row, OPTIONAL MATCH keeps it with a null path.
    (
        "MATCH (a:Person {id: 1}), (b:Person {id: 6}) "
        "MATCH p = shortestPath((a)-[:KNOWS*1..5]-(b)) RETURN length(p)",
        [],
    ),
    (
        "MATCH (a:Person {id: 1}), (b:Person {id: 6}) "
        "OPTIONAL MATCH p = shortestPath((a)-[:KNOWS*1..5]-(b)) "
        "RETURN coalesce(length(p), -1) AS l",
        [(-1,)],
    ),
    # The hop limit applies: 5 reaches 3 only in 2 hops.
    (
        "MATCH (a:Person {id: 5}), (b:Person {id: 3}) "
        "MATCH p = shortestPath((a)-[:KNOWS*1..1]->(b)) RETURN length(p)",
        [],
    ),
    # Lists: range (inclusive), size, indexing (0-based), list literals, toString.
    (
        "MATCH (a:Person {id: 5}), (b:Person {id: 3}) "
        "MATCH p = shortestPath((a)-[:KNOWS*1..5]->(b)) WITH nodes(p) AS ns "
        "UNWIND range(0, size(ns) - 2) AS i "
        "RETURN i, ns[i] AS x, ns[i + 1] AS y, [toString(ns[i]), 'to'] AS label",
        [(0, 5, 1, ["5", "to"]), (1, 1, 3, ["1", "to"])],
    ),
]


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize(("query", "expected"), CASES)
def test_paths(use_csr, query, expected):
    # Without the CSR, the search builds its adjacency from a scan of the relationship.
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": KNOWS}, use_csr=use_csr)
    assert (
        sorted(tuple(r.values()) for r in engine.execute(query).to_pylist()) == expected
    )


def test_collect_skips_nulls():
    people = pa.table({"id": [1, 2, 3], "nick": ["x", None, None], "team": [1, 1, 2]})
    config = CONFIG
    engine = CypherEngine(config, {"Person": people, "KNOWS": KNOWS})
    got = engine.execute(
        "MATCH (a:Person) RETURN a.team AS team, coalesce(collect(a.nick), []) AS nicks"
    )
    assert sorted((r["team"], r["nicks"]) for r in got.to_pylist()) == [
        (1, ["x"]),
        (2, []),
    ]


def test_search_without_csr_reads_every_edge_partition():
    # A 20,000-edge chain splits into several in-memory partitions; the hops searched
    # here live only in the last one. Reading just the first partition found no path.
    n = 20_000
    people = pa.table({"id": pa.array(range(n + 1), pa.int64())})
    knows = pa.table(
        {
            "src": pa.array(range(n), pa.int64()),
            "dst": pa.array(range(1, n + 1), pa.int64()),
        }
    )
    engine = CypherEngine(CONFIG, {"Person": people, "KNOWS": knows})
    got = engine.execute(
        f"MATCH (a:Person {{id: {n - 10}}}), (b:Person {{id: {n - 5}}}) "
        "MATCH p = shortestPath((a)-[:KNOWS*1..30]->(b)) RETURN length(p) AS l"
    )
    assert got.to_pylist() == [{"l": 5}]


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize("direction", ["outgoing", "incoming", "undirected"])
def test_all_shortest_paths_keeps_every_meeting_node(use_csr, direction):
    people = pa.table({"id": list(range(1, 10))})
    knows = pa.table(
        {
            "src": [1, 1, 1, 1, 2, 2, 3, 3, 4, 5, 5],
            "dst": [2, 2, 3, 9, 4, 4, 4, 4, 5, 5, 6],
        }
    )
    engine = CypherEngine(CONFIG, {"Person": people, "KNOWS": knows}, use_csr=use_csr)
    pattern = {
        "outgoing": "(a)-[:KNOWS*1..3]->(b)",
        "incoming": "(b)<-[:KNOWS*1..3]-(a)",
        "undirected": "(a)-[:KNOWS*1..3]-(b)",
    }[direction]
    got = engine.execute(
        "MATCH (a:Person {id: 1}), (b:Person {id: 5}) "
        f"MATCH p = allShortestPaths({pattern}) RETURN length(p) AS l, nodes(p) AS ns"
    ).to_pylist()
    paths = [[1, 2, 4, 5]] * 4 + [[1, 3, 4, 5]] * 2
    if direction == "incoming":
        paths = [p[::-1] for p in paths]
    assert sorted((r["l"], r["ns"]) for r in got) == sorted((3, p) for p in paths)

    length_only = (
        "MATCH (a:Person {id: 1}), (b:Person {id: 5}) "
        f"MATCH p = allShortestPaths({pattern}) RETURN length(p) AS l"
    )
    assert engine.execute(length_only).to_pylist() == [{"l": 3}] * len(paths)
    assert "length only" in engine.explain(length_only)


@pytest.mark.parametrize("use_csr", [False, True])
def test_all_shortest_paths_returns_every_tied_node_list(use_csr):
    # Each of the ten interior layers offers two choices, giving 1,024 paths.
    choices = [(i, i + 1) for i in range(1, 21, 2)]
    layers = [(0,), *choices, (21,)]
    edges = [edge for left, right in pairwise(layers) for edge in product(left, right)]
    src, dst = zip(*edges)
    engine = CypherEngine(
        CONFIG,
        {
            "Person": pa.table({"id": range(22)}),
            "KNOWS": pa.table({"src": src, "dst": dst}),
        },
        use_csr=use_csr,
    )
    result = engine.execute(
        "MATCH (a:Person {id: 0}), (b:Person {id: 21}) "
        "MATCH p = allShortestPaths((a)-[:KNOWS*]->(b)) RETURN nodes(p) AS ids"
    )
    assert sorted(result.column("ids").to_pylist()) == [
        [0, *path, 21] for path in product(*choices)
    ]


@pytest.mark.parametrize("use_csr", [False, True])
def test_shortest_paths_shares_a_source_across_targets(use_csr):
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": KNOWS}, use_csr=use_csr)
    got = engine.execute(
        "MATCH (a:Person {id: 5}), (b:Person) "
        "MATCH p = allShortestPaths((a)-[:KNOWS*1..3]->(b)) "
        "RETURN b.id AS target, length(p) AS l, nodes(p) AS ns"
    ).to_pylist()
    assert sorted((r["target"], r["l"], r["ns"]) for r in got) == [
        (1, 1, [5, 1]),
        (2, 2, [5, 1, 2]),
        (2, 2, [5, 1, 2]),
        (3, 2, [5, 1, 3]),
    ]


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize("lazy", [False, True])
def test_filtered_shortest_path(tmp_path, use_csr, lazy):
    # The direct edges fail the time window. The two parallel first hops
    # give distinct shortest paths through node 2.
    tables = {
        "Person": pa.table({"id": [1, 2, 3]}),
        "KNOWS": pa.table(
            {
                "src": [1, 1, 1, 1, 2, 1, 99],
                "dst": [3, 3, 2, 2, 3, 99, 3],
                "createTime": [0, None, 1, 2, 3, 2, 2],
            }
        ),
    }
    if lazy:
        tables = {
            k: lance.write_dataset(t, tmp_path / k, max_rows_per_file=2)
            for k, t in tables.items()
        }
    engine = CypherEngine(CONFIG, tables, use_csr=use_csr)
    path = "(a:Person {id: 1})-[:KNOWS*]->(b:Person {id: 3})"
    where = (
        " WHERE all(e IN relationships(p) WHERE "
        "$lo < e.createTime AND e.createTime < $hi)"
    )
    match = f"MATCH p = shortestPath({path})" + where
    query = (
        "OPTIONAL "
        + match
        + " RETURN CASE WHEN p IS NULL THEN -1 ELSE length(p) END AS hops"
    )
    for lo, hi, expected in [(0, 4, 2), (0, 3, -1), (-1, 4, 1), (2, 4, -1)]:
        assert engine.execute(query, {"lo": lo, "hi": hi}).to_pylist() == [
            {"hops": expected}
        ]
    params = {"lo": 0, "hi": 4}
    assert "ShortestPathExec" in engine.explain(query, params)
    assert engine.execute(match + " RETURN length(p)", {"lo": 0, "hi": 3}).num_rows == 0
    tied = f"MATCH p = allShortestPaths({path})" + where
    assert (
        engine.execute(tied + " RETURN nodes(p)", params).column(0).to_pylist()
        == [[1, 2, 3]] * 2
    )
    rich = tied + " RETURN [e IN relationships(p) | e.createTime] AS times"
    assert sorted(engine.execute(rich, params).column(0).to_pylist()) == [
        [1, 3],
        [2, 3],
    ]
    # The apparent route through 99 has no intermediate node.
    assert engine.execute(match + " RETURN nodes(p)", {"lo": 1, "hi": 3}).num_rows == 0
    for arrow in ["<-[:KNOWS*]-", "-[:KNOWS*]-"]:
        backwards = (
            f"MATCH p = shortestPath((a:Person {{id: 3}}){arrow}(b:Person {{id: 1}}))"
        )
        none = " WHERE none(e IN relationships(p) WHERE e.createTime <= 0)"
        assert engine.execute(backwards + none + " RETURN length(p)").column(
            0
        ).to_pylist() == [2]
    # Endpoint predicates and multiple independent edge conditions need no path records.
    plain = "MATCH p = shortestPath((a:Person)-[:KNOWS*]->(b:Person))"
    ids = " WHERE a.id = $a AND b.id = $b"
    lower = "all(e IN relationships(p) WHERE $lo < e.createTime)"
    upper = "all(e IN relationships(p) WHERE e.createTime < $hi)"
    bindings = dict(params, a=1, b=3)
    for clause in (
        match + " AND a.id = 1",
        plain + ids + " AND " + where.removeprefix(" WHERE "),
        f"{plain}{ids} AND {lower} AND {upper}",
        f"MATCH p = shortestPath({path}) WHERE {upper} AND {lower}",
    ):
        compact = clause + " RETURN length(p)"
        assert engine.execute(compact, bindings).column(0).to_pylist() == [2]
        assert "ShortestPathExec" in engine.explain(compact, bindings)
        assert engine.execute(compact, dict(bindings, hi=3)).num_rows == 0
    # Keep the node predicate, including when it rejects an otherwise valid path.
    assert (
        engine.execute(match + " AND a.id = 2 RETURN length(p)", params).num_rows == 0
    )
    # A predicate comparing an edge with a node must still see the chosen path.
    residual = match + " AND all(e IN relationships(p) WHERE e.createTime < b.id)"
    assert engine.execute(residual + " RETURN length(p)", params).num_rows == 0
    assert "PathMatchExec" in engine.explain(residual + " RETURN length(p)", params)
    pair = f"MATCH p = shortestPath({path}), q = shortestPath((a)-[:KNOWS*]->(b))"
    assert engine.execute(
        pair + where + " RETURN length(p) AS x, length(q) AS y", params
    ).to_pylist() == [{"x": 2, "y": 1}]
    both = (
        pair
        + where
        + " AND all(e IN relationships(q) WHERE $lo < e.createTime)"
        + " RETURN length(p) AS x, length(q) AS y"
    )
    assert engine.execute(both, params).to_pylist() == [{"x": 2, "y": 2}]
    assert "ShortestPathExec" in engine.explain(both, params)
    assert "PathMatchExec" not in engine.explain(both, params)
    later = f"MATCH p = shortestPath({path}) MATCH (a)" + where + " RETURN length(p)"
    assert engine.execute(later, params).num_rows == 0
    batched = "UNWIND [1] AS x " + match.replace("id: 1", "id: x") + " RETURN length(p)"
    assert engine.execute(batched, params).column(0).to_pylist() == [2]
    exists = (
        "MATCH (a:Person {id: 1}) WHERE EXISTS { "
        + match.replace("(a:Person {id: 1})", "(a)")
        + " } RETURN a.id"
    )
    assert engine.execute(exists, params).column(0).to_pylist() == [1]
    # A misspelled property is an error on both routes, not a missing path.
    for value in ["length(p)", "[e IN relationships(p) | e.createTime]"]:
        with pytest.raises(Exception, match="'creattime' not found"):
            typo = where.replace("createTime", "creatTime")
            engine.execute(
                f"OPTIONAL MATCH p = shortestPath({path}){typo} RETURN {value}", params
            )
    # A later WITH filter tests the already selected shortest path.
    post = f"MATCH p = shortestPath({path}) WITH p" + where + " RETURN length(p)"
    assert engine.execute(post, params).num_rows == 0


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize(("target", "hops", "missing"), [(3, 2, False), (6, -1, True)])
@pytest.mark.parametrize(
    "projection",
    [
        "RETURN CASE p IS NULL WHEN true THEN -1 ELSE length(p) END AS hops, "
        "p IS NULL AS missing",
        "RETURN CASE WHEN p IS NOT NULL THEN length(p) ELSE -1 END AS hops, "
        "p IS NULL AS missing",
        "WITH p AS q RETURN CASE q IS NULL WHEN true THEN -1 "
        "ELSE length(q) END AS hops, q IS NULL AS missing",
        "WITH p AS q WHERE q IS NOT NULL OR q IS NULL "
        "RETURN coalesce(length(q), -1) AS hops, q IS NULL AS missing",
    ],
)
def test_shortest_path_null_checks_keep_compact_plan(
    use_csr, target, hops, missing, projection
):
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": KNOWS}, use_csr=use_csr)
    query = (
        f"MATCH (a:Person {{id: 5}}), (b:Person {{id: {target}}}) "
        "OPTIONAL MATCH p = shortestPath((a)-[:KNOWS*1..5]-(b)) " + projection
    )
    assert engine.execute(query).to_pylist() == [{"hops": hops, "missing": missing}]
    plan = engine.explain(query)
    assert "ShortestPathExec" in plan
    assert "PathMatchExec" not in plan


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize(
    ("pattern", "expected"),
    [
        # 2->3 has day 6, so the walk from 1 stops at 2.
        ("(a:N {id: 1})-[:R*1..3 {day: 5}]->(b:N)", [2]),
        ("(a:N {id: 4})<-[:R*1..3 {day: 5}]-(b:N)", [3]),
        # Zero hops has no relationship to check, so 3 matches itself.
        ("(a:N {id: 3})-[:R*0..3 {day: 5}]-(b:N)", [3, 4]),
        ("p = (a:N {id: 1})-[:R*1..3 {day: 5}]->(b:N)", [2]),
    ],
)
def test_variable_length_property_map_filters_every_hop(use_csr, pattern, expected):
    config = (
        GraphConfig.builder()
        .node_table("N", "id")
        .rel_table("R", "N", "N", "src", "dst")
        .build()
    )
    nodes = pa.table({"id": [1, 2, 3, 4]})
    rels = pa.table({"src": [1, 2, 3], "dst": [2, 3, 4], "day": [5, 6, 5]})
    engine = CypherEngine(config, {"N": nodes, "R": rels}, use_csr=use_csr)
    result = engine.execute(f"MATCH {pattern} RETURN b.id AS b ORDER BY b")
    assert result.to_pydict() == {"b": expected}


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize(
    ("predicate", "expected"),
    [
        # 2->3 has day 6, so the walk from 1 stops at 2.
        ("all(r IN relationships(p) WHERE r.day = 5)", [2]),
        ("all(r IN relationships(p) WHERE r.day = $day AND r.ok)", [2]),
        ("all(r IN relationships(p) WHERE r.day = 6)", []),
        ("all(r IN relationships(p) WHERE r.day >= 5)", [2, 3, 4]),
        ("all(r IN relationships(p) WHERE r.day < $day + 1)", [2]),
        ("all(r IN relationships(p) WHERE r.day <> 6 AND r.ok)", [2]),
        ("all(r IN relationships(p) WHERE r.day IN [5, 7])", [2]),
        ("all(r IN relationships(p) WHERE r.day = 5 OR r.day = 6)", [2, 3, 4]),
        ("none(r IN relationships(p) WHERE r.day = 6)", [2]),
        # Not a condition on every relationship, so it is checked after the walk.
        ("any(r IN relationships(p) WHERE r.day = 6)", [3, 4]),
    ],
)
def test_all_relationships_predicate_filters_every_hop(use_csr, predicate, expected):
    config = (
        GraphConfig.builder()
        .node_table("N", "id")
        .rel_table("R", "N", "N", "src", "dst")
        .build()
    )
    nodes = pa.table({"id": [1, 2, 3, 4]})
    rels = pa.table(
        {"src": [1, 2, 3], "dst": [2, 3, 4], "day": [5, 6, 5], "ok": [True] * 3}
    )
    engine = CypherEngine(config, {"N": nodes, "R": rels}, use_csr=use_csr)
    query = (
        f"MATCH p = (a:N {{id: 1}})-[:R*1..3]->(b:N) WHERE {predicate} "
        "RETURN b.id AS b ORDER BY b"
    )
    assert engine.execute(query, {"day": 5}).to_pydict() == {"b": expected}


def test_shortest_path_distance_only_matches_materialized_and_preserves_multiplicity():
    # Covers Cypher planner length-only pruning, parallel-edge multiplicity,
    # zero-hop, unreachable / max_hops cutoff, and single- vs. multi-target parity.
    config = (
        GraphConfig.builder()
        .node_table("N", "id")
        .rel_table("R", "N", "N", "src", "dst")
        .build()
    )
    nodes = pa.table({"id": [1, 2, 3, 4, 5, 9, 99]})
    rels = pa.table(
        {
            "src": [1, 1, 1, 1, 2, 2, 3, 3, 4, 5],
            "dst": [2, 2, 3, 9, 4, 4, 4, 4, 5, 5],
        }
    )
    engine = CypherEngine(config, {"N": nodes, "R": rels}, use_csr=True)

    # Parallel edge 1->2 twice: shortestPath returns 1 row; allShortestPaths returns 2.
    q_one = (
        "MATCH (a:N {id: 1}), (b:N {id: 2}) "
        "MATCH p = shortestPath((a)-[:R*1..3]->(b)) RETURN length(p) AS l"
    )
    q_all = (
        "MATCH (a:N {id: 1}), (b:N {id: 2}) "
        "MATCH p = allShortestPaths((a)-[:R*1..3]->(b)) RETURN length(p) AS l"
    )
    assert "length only" in engine.explain(q_one)
    assert engine.execute(q_one).to_pydict() == {"l": [1]}
    assert engine.execute(q_all).to_pydict() == {"l": [1, 1]}

    for query_base in [
        "MATCH (a:N {id: 1}), (b:N) MATCH p = shortestPath((a)-[:R*0..3]->(b))",
        "MATCH (a:N {id: 1}), (b:N {id: 5}) MATCH p = shortestPath((a)-[:R*1..3]->(b))",
        "MATCH (a:N {id: 1}), (b:N {id: 5}) MATCH p = shortestPath((a)-[:R*1..2]->(b))",
        "MATCH (a:N {id: 1}), (b:N {id: 1}) MATCH p = shortestPath((a)-[:R*0..2]->(b))",
        (
            "MATCH (a:N {id: 1}), (b:N) "
            "OPTIONAL MATCH p = shortestPath((a)-[:R*1..3]->(b))"
        ),
    ]:
        len_only = engine.execute(
            f"{query_base} RETURN a.id AS a, b.id AS b, length(p) AS l ORDER BY a, b"
        ).to_pylist()
        materialized = engine.execute(
            f"{query_base} "
            "RETURN a.id AS a, b.id AS b, length(p) AS l, nodes(p) AS ns ORDER BY a, b"
        ).to_pylist()
        assert len_only == [
            {"a": r["a"], "b": r["b"], "l": r["l"]} for r in materialized
        ]
