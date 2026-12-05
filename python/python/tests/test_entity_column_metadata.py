# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The lance-csr Authors

"""Flat columns of a returned node or relationship carry provenance metadata."""

import pyarrow as pa
import pytest
from lance_csr import CypherEngine, GraphConfig


@pytest.fixture(params=[False, True], ids=["scan", "csr"])
def engine(request):
    config = (
        GraphConfig.builder()
        .node_table("Person", "id")
        .rel_table("KNOWS", "Person", "Person", "src", "dst")
        .build()
    )
    datasets = {
        "Person": pa.table({"id": [1, 2], "name": ["a", "b"]}),
        "KNOWS": pa.table({"src": [1], "dst": [2], "since": [2020]}),
    }
    return CypherEngine(config, datasets, use_csr=request.param)


def tags(schema: pa.Schema) -> dict[str, dict[str, str]]:
    return {
        f.name: {
            k.decode().removeprefix("lance_csr."): v.decode()
            for k, v in (f.metadata or {}).items()
        }
        for f in schema
    }


def test_returned_entities_are_tagged(engine):
    query = (
        "MATCH (p:Person)-[r:KNOWS]->(f) WHERE p.id >= $min WITH f AS friend, r "
        "RETURN friend.name AS name, friend AS person, r"
    )
    node = {"entity": "node", "variable": "person", "label": "Person"}
    edge = {"entity": "relationship", "variable": "r", "label": "KNOWS"}
    expected = {
        "name": {},
        "person.id": {**node, "property": "id", "key": "true"},
        "r__src": {**edge, "property": "src", "source": "true"},
        "r__dst": {**edge, "property": "dst", "target": "true"},
        "r__since": {**edge, "property": "since"},
    }
    params = {"min": 1}
    assert tags(engine.execute(query, params).schema) == expected
    # The cached plan template and the batch stream carry the same metadata.
    assert tags(engine.execute(query, params).schema) == expected
    reader = engine.execute_batches(query, params)
    assert tags(reader.schema) == expected
    assert all(tags(batch.schema) == expected for batch in reader)
