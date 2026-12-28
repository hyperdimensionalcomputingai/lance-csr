# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""A final semicolon terminates one query without enabling multiple statements."""

import pyarrow as pa
import pytest
from lance_csr import CypherEngine, CypherQuery, GraphConfig

CONFIG = GraphConfig.builder().node_table("Person", "id").build()
TABLES = {"Person": pa.table({"id": [1, 2]})}


@pytest.fixture(scope="module")
def engine():
    return CypherEngine(CONFIG, TABLES)


@pytest.mark.parametrize(
    ("query", "expected"),
    [
        ("RETURN 1 AS n;", [{"n": 1}]),
        ("RETURN null AS n;", [{"n": None}]),
        ("RETURN 1 AS n UNION ALL RETURN 1 AS n;", [{"n": 1}, {"n": 1}]),
        ("MATCH (p:Person) RETURN p.id AS id ORDER BY id LIMIT 1;", [{"id": 1}]),
        (
            "MATCH (p:Person) RETURN p.id AS id ORDER BY id SKIP 1 LIMIT 1 ; \n\t",
            [{"id": 2}],
        ),
        (
            "MATCH (p:Person) WITH p.id AS id RETURN id ORDER BY id;",
            [{"id": 1}, {"id": 2}],
        ),
        ("MATCH (p:Person) WHERE p.id = 1 RETURN 'a;b' AS text;", [{"text": "a;b"}]),
        ("MATCH (p:Person) RETURN count(*) AS n;", [{"n": 2}]),
        ("RETURN 1 AS n; // trailing comment", [{"n": 1}]),
        ("/* a; b */ RETURN '//;' AS text;", [{"text": "//;"}]),
    ],
)
def test_optional_query_semicolon(engine, query, expected):
    assert engine.execute(query).to_pylist() == expected


@pytest.mark.parametrize("mode", ["legacy", "stream"])
def test_optional_query_semicolon_entry_points(engine, mode):
    query = "MATCH (p:Person) RETURN p.id AS id ORDER BY id LIMIT 1;"
    result = (
        CypherQuery(query).with_config(CONFIG).execute(TABLES)
        if mode == "legacy"
        else engine.execute_batches(query).read_all()
    )
    assert result.to_pylist() == [{"id": 1}]


@pytest.mark.parametrize(
    "query",
    [
        ";",
        "MATCH (p:Person) RETURN p.id;;",
        "MATCH (p:Person) RETURN p.id; MATCH (p:Person) RETURN p.id",
        "MATCH (p:Person) RETURN p.id; garbage",
    ],
)
def test_semicolon_rejects_additional_statements(query):
    with pytest.raises(ValueError):
        CypherQuery(query)
