# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The lance-csr Authors

"""Fast checks for equivalent Cypher queries and execution strategies."""

import pyarrow as pa
import pytest
from lance_csr import CypherEngine
from result_checks import assert_limit, assert_result
from test_lazy_undirected_shortest_path import _engine
from test_multi_pair_relationships import PAIRS, TABLES, citation_config
from test_path_csr_walk import CONFIG, DATA, lance_tables
from test_plan_cache import make_engine
from test_two_hop_count import CONFIG as PEOPLE
from test_two_hop_count import graph


def test_result_contract():
    rows = pa.table({"items": [[{"k": None}], [{"k": 1}], [{"k": 1}]]})
    assert_result(rows.take([1, 2, 0]), rows)
    for bad in (rows.slice(0, 2), rows.take([1, 1, 2]), rows.rename_columns(["other"])):
        with pytest.raises(AssertionError):
            assert_result(bad, rows)
    with pytest.raises(AssertionError):
        assert_result(rows.take([1, 2, 0]), rows, ordered=True)


def test_limit_contract():
    full = pa.table({"rank": [2, 1, 2, 3], "id": list("abcd")})
    assert_limit(full.take([1, 2]), full, 2, order_by="rank")
    assert_limit(full.take([3, 0]), full, 2)
    for bad in (
        full.take([1]),
        full.take([1, 1]),
        pa.table({"rank": [1, 2], "id": ["b", "x"]}),
    ):
        with pytest.raises(AssertionError):
            assert_limit(bad, full, 2)
    for indices in ([1, 3], [0, 1]):
        with pytest.raises(AssertionError):
            assert_limit(full.take(indices), full, 2, order_by="rank")


def test_fixed_length_and_fresh_names(tmp_path):
    # Both hops are mandatory. A nullable optional path would invalidate this rewrite.
    pattern = "MATCH p = (a:P)-[:R]->(b:P)<-[:R]-(a) WHERE a.name = 'p0'"
    projection = " RETURN a.id AS source, b.id AS target"
    expected = CypherEngine(CONFIG, DATA).execute(pattern + projection)
    assert expected.to_pylist() == [{"source": 0, "target": 1}] * 6
    for data in (DATA, lance_tables(tmp_path, DATA, {})):
        for csr in (False, True):
            engine = CypherEngine(CONFIG, data, use_csr=csr)
            for match in (
                pattern,
                pattern + " AND length(p) = 2",
                pattern.replace("p =", "fresh ="),
            ):
                assert_result(engine.execute(match + projection), expected)


def test_seeded_reversal_and_limits(tmp_path):
    data = graph(285)
    projection = " RETURN a.id AS src, b.id AS dst, b.age AS age"
    forward = "MATCH (a:Person)-[:FOLLOWS]->(b:Person)" + projection
    # Reverse the spelling only. The edge and projected endpoints keep their roles.
    reverse = "MATCH (b:Person)<-[:FOLLOWS]-(a:Person)" + projection
    full = CypherEngine(PEOPLE, data, use_csr=False).execute(forward)
    assert len(full) > 5 and full["age"].null_count
    for tables in (data, lance_tables(tmp_path, data, {})):
        for csr in (False, True):
            engine = CypherEngine(PEOPLE, tables, use_csr=csr)
            plan = engine.explain(forward)
            assert ("CsrExpandExec" if csr else "HashJoinExec") in plan
            for query in (forward, reverse):
                assert_result(engine.execute(query), full)
            assert_limit(engine.execute(forward + " LIMIT 5"), full, 5)
            assert_limit(
                engine.execute(forward + " ORDER BY src LIMIT 5"),
                full,
                5,
                order_by="src",
            )


def test_citation_predicate_is_two_valued():
    # Both source tables have non-null pages, so CASE preserves its Boolean value.
    predicate = "r.page = 8"
    engine = CypherEngine(citation_config(PAIRS), TABLES)
    query = (
        "MATCH (s)-[r:CITED_IN]->(:Document) "
        "RETURN r.page AS page, {} AS v ORDER BY page"
    )
    direct = engine.execute(query.format(predicate))
    assert direct.to_pylist() == [{"page": 8, "v": True}, {"page": 17, "v": False}]
    assert_result(
        engine.execute(query.format(f"CASE WHEN {predicate} THEN true ELSE false END")),
        direct,
        ordered=True,
    )


@pytest.mark.parametrize("csr", [True, False])
def test_tied_shortest_path(tmp_path, csr):
    engine = _engine(
        tmp_path, [(1, 2), (1, 3), (2, 4), (3, 4)], lazy=False, use_csr=csr
    )
    result = engine.execute(
        "MATCH (a:P {id: 1}), (b:P {id: 4}) "
        "MATCH p = shortestPath((a)-[:R*1..3]->(b)) "
        "RETURN length(p) AS n, nodes(p) AS ids"
    )
    assert result.to_pylist() in (
        [{"n": 2, "ids": [1, 2, 4]}],
        [{"n": 2, "ids": [1, 3, 4]}],
    )


@pytest.mark.parametrize("csr", [True, False])
def test_cached_parameters_match_literal_plans(csr):
    cached_engine = make_engine(csr)
    query = (
        "MATCH (a:Person {id: 1})-[:KNOWS]->(b:Person) "
        "WHERE b.age >= $age RETURN b.id AS id ORDER BY id"
    )
    for age in (20, 35, 20):
        literal = make_engine(csr).execute(query.replace("$age", str(age)))
        assert_result(cached_engine.execute(query, {"age": age}), literal, ordered=True)
