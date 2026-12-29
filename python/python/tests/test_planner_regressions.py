# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The lance-csr Authors

"""Regression tests for planner path liveness, edge identity, and visitors."""

from collections import Counter

import pyarrow as pa
import pytest
from lance_csr import CypherEngine, CypherQuery
from test_multi_pair_relationships import PAIRS, TABLES, citation_config
from test_path_csr_walk import CONFIG, DATA


@pytest.mark.parametrize("use_csr", [False, True])
def test_unread_path_preserves_parallel_edges(use_csr: bool) -> None:
    engine = CypherEngine(CONFIG, DATA, use_csr=use_csr)
    for name in ("p0", "path"):
        query = f"MATCH {name} = (a:P)-[:R]->(b:P)<-[:R]-(a) WHERE a.name = 'p0'"
        for extra in (f" AND length({name}) = 2", ""):
            result = engine.execute(query + extra + " RETURN count(*) AS n")
            assert result.to_pylist() == [{"n": 6}], (name, extra)

    # With only one matching edge between two nodes, no pair of distinct edges exists.
    single_edge_data = {
        **DATA,
        "R": pa.table({"src": [0], "dst": [1], "w": [10]}),
    }
    single_engine = CypherEngine(CONFIG, single_edge_data, use_csr=use_csr)
    for name in ("p0", "path"):
        query = (
            f"MATCH {name} = (a:P)-[:R]->(b:P)<-[:R]-(a) "
            "WHERE a.name = 'p0' RETURN count(*) AS n"
        )
        assert single_engine.execute(query).to_pylist() == [{"n": 0}], name


@pytest.mark.parametrize("use_csr", [False, True])
def test_projected_exists_reads_outer_path(use_csr: bool) -> None:
    engine = CypherEngine(CONFIG, DATA, use_csr=use_csr)

    projected = (
        "MATCH p = (a:P {id: 1})-[:R*1..2]->(b:P) "
        "RETURN EXISTS { MATCH (b)-[:R]->(c:P) WHERE length(p) = 1 } AS v"
    )
    values = engine.execute(projected).column("v").to_pylist()
    assert Counter(values) == {True: 3, False: 10}

    case_projected = (
        "MATCH p = (a:P {id: 1})-[:R*1..2]->(b:P) "
        "RETURN CASE WHEN EXISTS { MATCH (b)-[:R]->(c:P) WHERE length(p) = 1 } "
        "THEN 1 ELSE 0 END AS v"
    )
    case_values = engine.execute(case_projected).column("v").to_pylist()
    assert Counter(case_values) == {1: 3, 0: 10}

    # Top-level WHERE control: only the 3 rows where EXISTS is true survive.
    where_control = (
        "MATCH p = (a:P {id: 1})-[:R*1..2]->(b:P) "
        "WHERE EXISTS { MATCH (b)-[:R]->(c:P) WHERE length(p) = 1 } "
        "RETURN count(*) AS n"
    )
    assert engine.execute(where_control).to_pylist() == [{"n": 3}]

    # A single-segment path mentioned only in a string literal can still drop its name.
    literal_only = (
        "MATCH p = (a:P {id: 1})-[:R*1..2]->(b:P) "
        "WHERE a.name = 'p' RETURN count(*) AS n"
    )
    assert "PathMatch" not in engine.explain(literal_only)


@pytest.mark.parametrize("use_csr", [False, True])
def test_multi_pair_projected_comprehension(use_csr: bool) -> None:
    config = citation_config(PAIRS)
    engine = CypherEngine(config, TABLES, use_csr=use_csr)

    projected = (
        "MATCH (s:Entity) RETURN size([(s)-[:CITED_IN]->(d:Document) | d.k]) > 0 AS v"
    )
    assert engine.execute(projected).to_pylist() == [{"v": True}]

    nested_case = (
        "MATCH (s:Entity) "
        "RETURN CASE WHEN size([(s)-[:CITED_IN]->(d:Document) | d.k]) > 0 "
        "THEN 1 ELSE 0 END AS v"
    )
    assert engine.execute(nested_case).to_pylist() == [{"v": 1}]

    # Planning preserves the query's public relationship type names.
    with_match = (
        "MATCH (s:Entity)-[r:CITED_IN]->(d:Document) "
        "RETURN type(r) AS kind, "
        "size([(s)-[:CITED_IN]->(d2:Document) | d2.k]) > 0 AS v"
    )
    parsed = CypherQuery(with_match).with_config(config)
    assert parsed.relationship_types() == ["CITED_IN"]
    assert parsed.execute(TABLES).to_pylist() == [{"kind": "CITED_IN", "v": True}]
    assert parsed.relationship_types() == ["CITED_IN"]


def test_pruning_reaches_through_shortest_path_and_path_match() -> None:
    csr = CypherEngine(CONFIG, DATA, use_csr=True)
    join = CypherEngine(CONFIG, DATA, use_csr=False)

    # Hop below shortestPath should drop b__name when only length(p) is returned.
    sp_query = (
        "MATCH (a:P {id: 0})-[:R]->(b:P), (c:P {id: 3}) "
        "MATCH p = shortestPath((b)-[:R*1..3]->(c)) "
        "RETURN length(p) AS len"
    )
    sp_plan = csr.explain(sp_query)
    sp_physical = sp_plan.split("physical_plan", 1)[1]
    assert "ShortestPathExec" in sp_physical
    assert "b__name" not in sp_physical
    assert "a__name" not in sp_physical

    # Hop below PathMatch should drop b__name when only length(p) is returned.
    pm_query = (
        "MATCH (a:P {id: 0})-[:R]->(b:P) "
        "MATCH p = (b)-[:R*1..2]->(c:P) "
        "RETURN length(p) AS len"
    )
    pm_plan = csr.explain(pm_query)
    pm_physical = pm_plan.split("physical_plan", 1)[1]
    assert "PathMatchExec" in pm_physical
    assert "b__name" not in pm_physical
    assert "a__name" not in pm_physical

    for query, expected in (
        (sp_query, Counter({1: 3, 2: 2})),
        (pm_query, Counter({1: 18, 2: 61})),
    ):
        for engine in (csr, join):
            lengths = engine.execute(query).column("len").to_pylist()
            assert Counter(lengths) == expected


def test_closing_variable_length_csr_hop_matches_join() -> None:
    csr = CypherEngine(CONFIG, DATA, use_csr=True)
    join = CypherEngine(CONFIG, DATA, use_csr=False)
    for query in (
        "MATCH (a:P {id: 0}), (b:P {id: 3}) "
        "MATCH (a)-[:R*1..3]->(b) RETURN count(*) AS n",
        "MATCH (a:P {id: 1}), (b:P {id: 1}) "
        "MATCH (a)-[:R*0..3]->(b) RETURN count(*) AS n",
        "MATCH (a:P {id: 0})-[:R]->(b:P) MATCH (a)-[:R*1..3]->(b) RETURN count(*) AS n",
    ):
        assert csr.execute(query).to_pylist() == join.execute(query).to_pylist(), query


@pytest.mark.parametrize("use_csr", [False, True])
def test_shortest_path_relationships_inside_exists(use_csr: bool) -> None:
    engine = CypherEngine(CONFIG, DATA, use_csr=use_csr)
    where_q = (
        "MATCH p = shortestPath((a:P {id: 0})-[:R*1..3]->(b:P {id: 3})) "
        "WHERE EXISTS { MATCH (b)-[:R]->(c:P) WHERE size(relationships(p)) = 2 } "
        "RETURN length(p) AS n"
    )
    projected_q = (
        "MATCH p = shortestPath((a:P {id: 0})-[:R*1..3]->(b:P {id: 3})) "
        "RETURN EXISTS { MATCH (b)-[:R]->(c:P) WHERE size(relationships(p)) = 2 } AS v"
    )
    assert engine.execute(where_q).to_pylist() == [{"n": 2}]
    assert engine.execute(projected_q).to_pylist() == [{"v": True}]


@pytest.mark.parametrize("use_csr", [False, True])
def test_unfiltered_trail_keeps_parallel_edges_when_reversed(use_csr: bool) -> None:
    # Two parallel S loops give two distinct ways to reach each R edge.
    data = {
        **DATA,
        "S": pa.table({"src": [0, 0], "dst": [0, 0]}),
        "R": pa.table({"src": [0] * 8, "dst": range(8)}),
    }
    engine = CypherEngine(CONFIG, data, use_csr=use_csr)
    query = (
        "MATCH (d:P)<-[:R]-(c:P)<-[:S]-(b:P)<-[:S]-(a:P) "
        "RETURN a.id AS src, d.id AS dst ORDER BY dst"
    )
    if use_csr:
        assert "CsrExpandExec: key=a__id" in engine.explain(query)
    assert engine.execute(query).to_pylist() == [
        {"src": 0, "dst": dst} for dst in range(8) for _ in range(2)
    ]


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize("loops", [1, 2, 3])
def test_fixed_chain_preserves_parallel_self_loops(use_csr: bool, loops: int) -> None:
    # The first edge reaches 1. Any ordered pair of distinct loop rows can follow.
    edges = pa.table({"src": [0] + [1] * loops, "dst": [1] * (loops + 1)})
    engine = CypherEngine(CONFIG, {**DATA, "R": edges}, use_csr=use_csr)
    suffix = " WHERE a.id = 0 RETURN a.id AS src, d.id AS dst"
    expected = [{"src": 0, "dst": 1}] * (loops * (loops - 1))
    for pattern in (
        "MATCH (a:P)-[:R]->(b:P)-[:R]->(c:P)-[:R]->(d:P)",
        "MATCH p = (a:P)-[:R*3..3]->(d:P)",
    ):
        assert engine.execute(pattern + suffix).to_pylist() == expected, pattern
