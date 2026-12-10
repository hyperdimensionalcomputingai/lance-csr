# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Aggregate predicates must preserve empty-input and null semantics."""

import lance
import pyarrow as pa
import pytest
from lance_csr import CypherEngine, CypherQuery, GraphConfig

CONFIG = (
    GraphConfig.builder()
    .node_table("Person", "id")
    .node_table("Post", "id")
    .rel_table("likePost", "Person", "Post", "src", "dst")
    .build()
)
TABLES = {
    "Person": pa.table(
        {
            "id": [1, 2, 3],
            "firstname": ["Bill", "Bill", "Other"],
            "lastname": ["Moore", "Moore", "Person"],
            "score": [None, 2, 2],
        }
    ),
    "Post": pa.table({"id": [1]}),
    "likePost": pa.table({"src": [1, 1, 2], "dst": [1, 1, 1]}),
}

CASES = [
    ("MATCH (p:Person) RETURN count(DISTINCT p.id) > 0 AS x", [{"x": True}]),
    (
        "MATCH (p:Person) WHERE p.id = 99 RETURN count(DISTINCT p.id) AS x",
        [{"x": 0}],
    ),
    (
        "MATCH (p:Person) WHERE p.id = 99 RETURN count(DISTINCT p.id) > 0 AS x",
        [{"x": False}],
    ),
    (
        "MATCH (p:Person) WHERE p.id = 1 RETURN count(DISTINCT p.id) > 0 AS x",
        [{"x": True}],
    ),
    (
        "MATCH (p:Person) WHERE p.id = 99 RETURN NOT (count(DISTINCT p.id) > 0) AS x",
        [{"x": True}],
    ),
    (
        "MATCH (p:Person) WHERE p.id = 99 "
        "RETURN CASE WHEN count(*) > 0 THEN 1 ELSE 0 END AS x",
        [{"x": 0}],
    ),
    (
        "MATCH (p:Person) WHERE p.id = 99 "
        "RETURN count(DISTINCT p.id) > 0 OR count(*) = 0 AS x",
        [{"x": True}],
    ),
    (
        "MATCH (p:Person) WHERE p.id = 99 RETURN sum(p.score) IS NULL AS x",
        [{"x": True}],
    ),
    (
        "MATCH (p:Person) WHERE p.id = 99 WITH count(DISTINCT p.id) > 0 AS x RETURN x",
        [{"x": False}],
    ),
    (
        "MATCH (p:Person) RETURN count(DISTINCT p.score) AS x, count(p.score) AS y",
        [{"x": 1, "y": 2}],
    ),
    (
        "MATCH (p:Post)<-[:likePost]-(p2:Person) "
        'WHERE p2.firstname = "Bill" AND p2.lastname = "Moore" AND p.id = 2 '
        "RETURN COUNT(DISTINCT p.id) > 0 AS liked",
        [{"liked": False}],
    ),
    (
        "MATCH (p:Post)<-[:likePost]-(p2:Person) "
        'WHERE p2.firstname = "Bill" AND p2.lastname = "Moore" AND p.id = 1 '
        "RETURN COUNT(DISTINCT p.id) AS liked",
        [{"liked": 1}],
    ),
]


@pytest.fixture(scope="module", params=["arrow", "lance"])
def engines(request, tmp_path_factory):
    if request.param == "arrow":
        sources = TABLES
    else:
        root = tmp_path_factory.mktemp("aggregate_predicates")
        sources = {
            name: lance.write_dataset(table, root / f"{name}.lance")
            for name, table in TABLES.items()
        }
    return {
        "join": CypherEngine(CONFIG, sources, use_csr=False),
        "csr": CypherEngine(CONFIG, sources, use_csr=True),
    }


def _check_result(result, expected):
    assert result.to_pylist() == expected
    for field, value in zip(result.schema, expected[0].values()):
        assert field.type == (pa.bool_() if isinstance(value, bool) else pa.int64())


@pytest.mark.parametrize(("query", "expected"), CASES)
def test_aggregate_predicates_legacy(query, expected):
    _check_result(CypherQuery(query).with_config(CONFIG).execute(TABLES), expected)


@pytest.mark.parametrize("mode", ["join", "csr", "stream-join", "stream-csr"])
@pytest.mark.parametrize(("query", "expected"), CASES)
def test_aggregate_predicates(engines, mode, query, expected):
    engine = engines["csr" if "csr" in mode else "join"]
    result = (
        engine.execute_batches(query).read_all()
        if mode.startswith("stream")
        else engine.execute(query)
    )
    _check_result(result, expected)


@pytest.mark.parametrize("use_csr", [False, True])
def test_cached_aggregate_predicates(engines, use_csr):
    engine = engines["csr" if use_csr else "join"]
    query = "MATCH (p:Person) WHERE p.id = $id RETURN count(DISTINCT p.id) > 0 AS x"
    for value, expected in [(1, True), (99, False), (2, True), (99, False)]:
        result = (
            engine.execute_batches(query, {"id": value}).read_all()
            if value == 99
            else engine.execute(query, {"id": value})
        )
        assert result.to_pylist() == [{"x": expected}]
