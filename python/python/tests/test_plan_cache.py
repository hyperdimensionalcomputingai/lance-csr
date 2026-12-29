# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The lance-csr Authors

"""Repeated execution must bind current values before filters reach CSR scans."""

from concurrent.futures import ThreadPoolExecutor

import pyarrow as pa
import pytest
from lance_csr import CypherEngine, GraphConfig


@pytest.fixture(params=[False, True])
def engine(request):
    return make_engine(request.param)


def make_engine(use_csr):
    config = (
        GraphConfig.builder()
        .node_table("Person", "id")
        .rel_table("KNOWS", "Person", "Person", "src", "dst")
        .build()
    )
    return CypherEngine(
        config,
        {
            "Person": pa.table({"id": [1, 2, 3], "age": [20, 30, 40]}),
            "KNOWS": pa.table({"src": [1, 1, 2], "dst": [2, 3, 3], "day": [2, 8, 4]}),
        },
        use_csr=use_csr,
    )


@pytest.mark.parametrize("use_csr", [False, True])
def test_edge_filter_rebinds_with_parameterized_lookup(use_csr: bool) -> None:
    engine = make_engine(use_csr)
    query = (
        "MATCH (a:Person)-[r:KNOWS]->(b:Person) "
        "WHERE a.id = $start AND r.day < $day RETURN b.id AS id ORDER BY id"
    )
    for start, day, ids in [
        (1, 5, [2]),
        (2, 5, [3]),
        (1, 10, [2, 3]),
        (1, 1, []),
        (1, 5, [2]),
    ]:
        params = {"start": start, "day": day}
        expected = [{"id": value} for value in ids]
        assert engine.execute(query, params).to_pylist() == expected
        assert engine.execute_batches(query, params).read_all().to_pylist() == expected


def test_cached_target_filters_bind_each_value(engine):
    query = (
        "MATCH (a:Person)-[:KNOWS]->(b:Person) "
        "WHERE a.id = $start AND b.age >= $minimum RETURN b.id AS id ORDER BY id"
    )
    for minimum, ids in [(20, [2, 3]), (35, [3]), (45, []), (20, [2, 3])]:
        params = {"start": 1, "minimum": minimum}
        expected = [{"id": value} for value in ids]
        assert engine.execute(query, params).to_pylist() == expected
        assert engine.execute_batches(query, params).read_all().to_pylist() == expected


@pytest.mark.parametrize(
    ("relationship", "targets"),
    [
        ("-[:A]->", [(2, [2]), (3, [])]),
        ("-[:A*1..2]->", [(2, [2]), (3, [3])]),
        ("-[:A*1..2]-", [(3, [3]), (4, [4])]),
    ],
)
def test_pattern_comprehension_rebinds_target_id(relationship, targets):
    config = (
        GraphConfig.builder()
        .node_table("N", "id")
        .rel_table("A", "N", "N", "src", "dst")
        .build()
    )
    # 4 -> 1 -> 2 -> 3 makes the hop bound and direction observable from 1.
    engine = CypherEngine(
        config,
        {
            "N": pa.table({"id": [1, 2, 3, 4]}),
            "A": pa.table({"src": [4, 1, 2], "dst": [1, 2, 3]}),
        },
    )
    query = (
        "MATCH (s:N {id: 1}) RETURN "
        f"[(s){relationship}(q:N {{id: $t}}) | q.id] AS ids"
    )
    for target, expected in targets:
        assert engine.execute(query, {"t": target}).to_pylist() == [{"ids": expected}]


def test_cached_parameter_types_and_container_fallback(engine):
    query = "MATCH (p:Person) WHERE p.id = 1 RETURN $value AS value"
    for value in [1, 2, None, 1.5, "Ada", "Bob", True, False, [1, 2], [3], {"x": 1}]:
        assert engine.execute(query, {"value": value}).to_pylist() == [{"value": value}]
    membership = "MATCH (p:Person) WHERE p.id IN $ids RETURN p.id AS id ORDER BY id"
    for ids in [[1, 2], [3], []]:
        assert engine.execute(membership, {"ids": ids}).to_pylist() == [
            {"id": value} for value in ids
        ]


def test_unaliased_parameters_keep_existing_column_names(engine):
    query = "MATCH (p:Person) WHERE p.id = 1 RETURN $value"
    first = engine.execute(query, {"value": 1})
    second = engine.execute(query, {"value": 2})
    assert first.column_names == ["expr"]
    assert second.column_names == ["expr"]
    assert first.column(0).to_pylist() == [1]
    assert second.column(0).to_pylist() == [2]


def test_cached_queries_keep_concurrent_parameters_separate(engine):
    query = "MATCH (p:Person) WHERE p.id = $id RETURN p.age AS age"
    engine.execute(query, {"id": 1})

    def execute(person_id):
        return engine.execute(query, {"id": person_id}).to_pylist()

    ids = [1, 2, 3] * 8
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(execute, ids))
    assert results == [[{"age": 10 * (person_id + 1)}] for person_id in ids]


def test_cached_query_still_rejects_missing_or_wrong_types(engine):
    query = "MATCH (p:Person) WHERE p.id = $id RETURN p.age AS age"
    engine.execute(query, {"id": 1})
    with pytest.raises(ValueError, match="(?i)parameter"):
        engine.execute(query)
    with pytest.raises(ValueError, match="Type mismatch"):
        engine.execute(query, {"id": True})


@pytest.mark.parametrize(
    "query",
    [
        "MATCH (p:Person) RETURN p.id AS id ORDER BY id LIMIT $count",
        "MATCH (p:Person) WITH p ORDER BY p.id LIMIT $count RETURN p.id AS id",
        "MATCH (p:Person) WITH p WITH p ORDER BY p.id LIMIT $count RETURN p.id AS id",
    ],
)
def test_parameterized_limits_replan_each_count(engine, query):
    for count in [1, 3, 0, 2]:
        expected = [{"id": value} for value in range(1, count + 1)]
        assert engine.execute(query, {"count": count}).to_pylist() == expected
        assert (
            engine.execute_batches(query, {"count": count}).read_all().to_pylist()
            == expected
        )


def test_named_exists_matches_unnamed_with_current_parameters():
    config = (
        GraphConfig.builder()
        .node_table("N", "id")
        .rel_table("A", "N", "N", "src", "dst")
        .build()
    )
    engine = CypherEngine(
        config,
        {
            "N": pa.table({"id": [1, 2, 3]}),
            "A": pa.table({"src": [1, 2], "dst": [2, 3]}),
        },
    )
    unnamed = (
        "MATCH (s:N {id: 1}) WHERE EXISTS { MATCH (s)-[:A*1..2]->(:N {id: $t}) } "
        "RETURN s.id"
    )
    named = unnamed.replace("EXISTS { MATCH ", "EXISTS { MATCH p = ")
    for target, expected in [(2, [{"s.id": 1}]), (1, []), (3, [{"s.id": 1}])]:
        params = {"t": target}
        assert engine.execute(named, params).to_pylist() == expected
        assert engine.execute(unnamed, params).to_pylist() == expected


@pytest.mark.parametrize(
    "query",
    [
        "MATCH (p:Person {id: $id}) RETURN p.age AS age",
        "MATCH (p:Person) WHERE p.id = $id RETURN p.age AS age",
    ],
)
def test_cached_id_lookup_binds_each_value(engine, query):
    for value, ages in [(1, [20]), (3, [40]), (9, []), (2**40, []), (1, [20])]:
        expected = [{"age": age} for age in ages]
        assert engine.execute(query, {"id": value}).to_pylist() == expected


def test_id_lookup_out_of_range_for_key_type_matches_nothing():
    config = GraphConfig.builder().node_table("Person", "id").build()
    people = pa.table({"id": pa.array([1, 2], pa.int32()), "age": [20, 30]})
    engine = CypherEngine(config, {"Person": people}, use_csr=True)
    query = "MATCH (p:Person {id: $id}) RETURN p.age AS age"
    for value, ages in [(2, [30]), (2**40, []), (-(2**40), []), (1, [20])]:
        expected = [{"age": age} for age in ages]
        assert engine.execute(query, {"id": value}).to_pylist() == expected
        literal = f"MATCH (p:Person) WHERE p.id = {value} RETURN p.age AS age"
        assert engine.execute(literal).to_pylist() == expected
    assert "NodeLookupExec" in engine.explain(query, {"id": 2})
    # explain() substitutes the literal parameter, so out-of-range Int64 values
    # skip NodeLookupExec.
    assert "NodeLookupExec" not in engine.explain(query, {"id": 2**40})
    literal_oob = f"MATCH (p:Person) WHERE p.id = {2**40} RETURN p.age AS age"
    assert "NodeLookupExec" not in engine.explain(literal_oob)
