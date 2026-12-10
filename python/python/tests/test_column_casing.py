# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Catalog scans preserve physical spelling while Cypher names ignore case."""

import lance
import pyarrow as pa
import pytest
from lance_csr import CypherEngine, CypherQuery, GraphConfig

CONFIG = (
    GraphConfig.builder()
    .node_table("Person", "id")
    .rel_table("KNOWS", "Person", "Person", "sourceid", "targetid")
    .build()
)
TABLES = {
    "Person": pa.table(
        {
            "ID": [1, 2, 3],
            "firstName": ["Bill", "Alice", "Carol"],
            "isMarried": [True, False, None],
        }
    ),
    "KNOWS": pa.table(
        {"sourceID": [1, 2], "targetID": [2, 3], "createdAt": [2001, 2002]}
    ),
}

CASES = [
    (
        "MATCH (p:Person) RETURN p.isMarried AS married ORDER BY p.id",
        [{"married": True}, {"married": False}, {"married": None}],
    ),
    (
        "MATCH (p:PERSON) WHERE p.ISMARRIED = true RETURN p.FIRSTNAME AS name",
        [{"name": "Bill"}],
    ),
    ("MATCH (p:Person {firstName: 'Alice'}) RETURN p.id AS id", [{"id": 2}]),
    (
        "MATCH (p:Person) RETURN p.id AS id ORDER BY id",
        [{"id": 1}, {"id": 2}, {"id": 3}],
    ),
    (
        "MATCH (a:Person)-[r:KNOWS]->(b:Person) "
        "RETURN r.createdAt AS year ORDER BY year",
        [{"year": 2001}, {"year": 2002}],
    ),
    (
        "MATCH (a:Person)-[r:KNOWS {CREATEDAT: 2002}]->(b:Person) "
        "RETURN b.firstName AS name",
        [{"name": "Carol"}],
    ),
    (
        "MATCH (a:Person)-[:KNOWS]-(b:Person) WHERE a.id = 2 "
        "RETURN b.id AS id ORDER BY id",
        [{"id": 1}, {"id": 3}],
    ),
    (
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.id = 1 "
        "RETURN b.firstName AS name",
        [{"name": "Alice"}],
    ),
    (
        "MATCH (a:Person)-[:KNOWS]->(b:Person {FIRSTNAME: 'Alice'}) RETURN a.id AS id",
        [{"id": 1}],
    ),
    (
        "MATCH (a:Person)-[:KNOWS*1..2]->(b:Person) WHERE a.id = 1 "
        "RETURN b.firstName AS name ORDER BY name",
        [{"name": "Alice"}, {"name": "Carol"}],
    ),
    (
        "MATCH (a:Person) WHERE a.id = 3 "
        "OPTIONAL MATCH (a)-[:KNOWS]->(b:Person) RETURN b.firstName AS name",
        [{"name": None}],
    ),
    (
        "MATCH (p:Person) WITH p.firstName AS fullName "
        "RETURN fullName ORDER BY fullName",
        [{"fullname": "Alice"}, {"fullname": "Bill"}, {"fullname": "Carol"}],
    ),
    (
        "MATCH (p:Person) RETURN count(p.id) AS numPeople ORDER BY numPeople",
        [{"numpeople": 3}],
    ),
]


@pytest.fixture(scope="module", params=["arrow", "lance"])
def engines(request, tmp_path_factory):
    if request.param == "arrow":
        sources = TABLES
    else:
        root = tmp_path_factory.mktemp("column_casing")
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
    assert result.column_names == list(expected[0])
    assert TABLES["Person"].column_names == ["ID", "firstName", "isMarried"]


@pytest.mark.parametrize(("query", "expected"), CASES)
def test_physical_column_casing_legacy(query, expected):
    _check_result(CypherQuery(query).with_config(CONFIG).execute(TABLES), expected)


@pytest.mark.parametrize("mode", ["join", "csr", "stream-join", "stream-csr"])
@pytest.mark.parametrize(("query", "expected"), CASES)
def test_physical_column_casing(engines, mode, query, expected):
    engine = engines["csr" if "csr" in mode else "join"]
    result = (
        engine.execute_batches(query).read_all()
        if mode.startswith("stream")
        else engine.execute(query)
    )
    _check_result(result, expected)
