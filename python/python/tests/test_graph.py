# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

import pyarrow as pa
import pytest
from lance_csr import CypherEngine, CypherQuery, DirNamespace, GraphConfig


@pytest.fixture
def graph_env(tmp_path):
    people_table = pa.table(
        {
            "person_id": [1, 2, 3, 4],
            "name": ["Alice", "Bob", "Carol", "David"],
            "age": [28, 34, 29, 42],
            "city": ["New York", "San Francisco", "New York", "Chicago"],
        }
    )

    companies_table = pa.table(
        {
            "company_id": [101, 102, 103],
            "company_name": ["TechCorp", "DataInc", "CloudSoft"],
            "industry": ["Technology", "Analytics", "Cloud"],
        }
    )

    employment_table = pa.table(
        {
            "person_id": [1, 2, 3, 4],
            "company_id": [101, 101, 102, 103],
            "position": ["Engineer", "Designer", "Manager", "Director"],
            "salary": [120000, 95000, 130000, 180000],
        }
    )

    friendship_table = pa.table(
        {
            "person1_id": [1, 1, 2, 3],
            "person2_id": [2, 3, 4, 4],
            "friendship_type": ["close", "casual", "close", "casual"],
            "years_known": [5, 2, 3, 1],
        }
    )

    config = (
        GraphConfig.builder()
        .node_table("Person", "person_id")
        .node_table("Company", "company_id")
        .rel_table("WORKS_FOR", "Person", "Company", "person_id", "company_id")
        .rel_table("FRIEND_OF", "Person", "Person", "person1_id", "person2_id")
        .build()
    )

    datasets = {
        "Person": people_table,
        "Company": companies_table,
        "WORKS_FOR": employment_table,
        "FRIEND_OF": friendship_table,
    }

    return config, datasets, people_table


def test_basic_node_selection(graph_env):
    config, datasets, _ = graph_env
    query = CypherQuery("MATCH (p:Person) RETURN p.name, p.age").with_config(config)
    result = query.execute({"Person": datasets["Person"]})
    data = result.to_pydict()

    assert set(data.keys()) == {"p.name", "p.age"}
    assert len(data["p.name"]) == 4
    assert "Alice" in set(data["p.name"])


def test_filtered_query(graph_env):
    config, datasets, _ = graph_env
    query = CypherQuery(
        "MATCH (p:Person) WHERE p.age > 30 RETURN p.name, p.age"
    ).with_config(config)
    result = query.execute({"Person": datasets["Person"]})
    data = result.to_pydict()

    assert len(data["p.name"]) == 2
    assert set(data["p.name"]) == {"Bob", "David"}
    assert all(age > 30 for age in data["p.age"])


def test_relationship_query(graph_env):
    config, datasets, _ = graph_env
    query = CypherQuery(
        "MATCH (p:Person)-[:WORKS_FOR]->(c:Company) "
        "RETURN p.person_id AS person_id, p.name AS name, c.company_id AS company_id"
    ).with_config(config)

    result = query.execute(
        {
            "Person": datasets["Person"],
            "Company": datasets["Company"],
            "WORKS_FOR": datasets["WORKS_FOR"],
        }
    )
    data = result.to_pydict()
    assert len(data["person_id"]) == 4
    assert data["person_id"] == [1, 2, 3, 4]
    assert data["company_id"] == [101, 101, 102, 103]


def test_friendship_direct_and_network(graph_env):
    config, datasets, _ = graph_env
    # Direct friends of Alice (person_id = 1)
    query_direct = CypherQuery(
        "MATCH (a:Person)-[:FRIEND_OF]->(b:Person) "
        "WHERE a.person_id = 1 "
        "RETURN b.person_id AS friend_id"
    ).with_config(config)

    result_direct = query_direct.execute(
        {
            "Person": datasets["Person"],
            "FRIEND_OF": datasets["FRIEND_OF"],
        }
    )
    data_direct = result_direct.to_pydict()
    assert set(data_direct["friend_id"]) == {2, 3}

    # Full friendship edges
    query_edges = CypherQuery(
        "MATCH (f:Person)-[r:FRIEND_OF]->(t:Person) "
        "RETURN f.person_id AS person1_id, t.person_id AS person2_id"
    ).with_config(config)

    result_edges = query_edges.execute(
        {
            "Person": datasets["Person"],
            "FRIEND_OF": datasets["FRIEND_OF"],
        }
    )
    data_edges = result_edges.to_pydict()
    got = set(zip(data_edges["person1_id"], data_edges["person2_id"]))
    assert got == {(1, 2), (1, 3), (2, 4), (3, 4)}


def test_two_hop_friends_of_friends(graph_env):
    config, datasets, _ = graph_env
    query = CypherQuery(
        "MATCH (a:Person)-[:FRIEND_OF]->(b:Person)-[:FRIEND_OF]->(c:Person) "
        "WHERE a.person_id = 1 "
        "RETURN a.person_id AS a_id, b.person_id AS b_id, c.person_id AS c_id"
    ).with_config(config)

    result = query.execute(
        {
            "Person": datasets["Person"],
            "FRIEND_OF": datasets["FRIEND_OF"],
        }
    )
    data = result.to_pydict()
    assert set(data["c_id"]) == {4}


def test_variable_length_path(graph_env):
    config, datasets, _ = graph_env
    query = CypherQuery(
        "MATCH (p1:Person)-[:FRIEND_OF*1..2]-(p2:Person) "
        "RETURN p1.person_id AS p1, p2.person_id AS p2"
    ).with_config(config)

    result = query.execute(
        {
            "Person": datasets["Person"],
            "FRIEND_OF": datasets["FRIEND_OF"],
        }
    )
    data = result.to_pydict()
    got = set(zip(data["p1"], data["p2"]))
    # Undirected: every edge from both ends, and 2-hop paths that don't reuse an edge
    # (so no (x, x) pairs). Upstream expected only the outgoing pairs.
    edges = {(1, 2), (1, 3), (2, 4), (3, 4)}
    two_hop = {(1, 4), (2, 3)}
    assert got == {p for a, b in edges | two_hop for p in [(a, b), (b, a)]}


def test_distinct_clause(graph_env):
    config, datasets, _ = graph_env
    query = CypherQuery(
        "MATCH (p:Person)-[:WORKS_FOR]->(c:Company) RETURN DISTINCT c.company_name"
    ).with_config(config)

    result = query.execute(
        {
            "Person": datasets["Person"],
            "Company": datasets["Company"],
            "WORKS_FOR": datasets["WORKS_FOR"],
        }
    )
    data = result.to_pydict()

    assert len(data["c.company_name"]) == 3
    assert set(data["c.company_name"]) == {"TechCorp", "DataInc", "CloudSoft"}


@pytest.mark.requires_lance
def test_execute_with_directory_namespace(graph_env, tmp_path):
    config, datasets, _ = graph_env

    from lance import write_dataset

    for name, table in datasets.items():
        write_dataset(table, tmp_path / f"{name}.lance")

    namespace = DirNamespace(str(tmp_path))

    query = CypherQuery("MATCH (p:Person) WHERE p.age > 30 RETURN p.name").with_config(
        config
    )

    result = query.execute_with_namespace(namespace)
    data = result.to_pydict()

    assert set(data["p.name"]) == {"Bob", "David"}


@pytest.mark.requires_lance
def test_engine_opens_directory_namespace(graph_env, tmp_path):
    config, datasets, _ = graph_env

    from lance import write_dataset

    for name, table in datasets.items():
        write_dataset(table, tmp_path / f"{name}.lance")

    namespace = DirNamespace(str(tmp_path))
    engine = CypherEngine(config, namespace, use_csr=True)
    query = "MATCH (p:Person)-[:WORKS_FOR]->(c:Company) RETURN p.name, c.company_name"
    expected = CypherEngine(config, datasets).execute(query)
    assert sorted(engine.execute(query).to_pylist(), key=str) == sorted(
        expected.to_pylist(), key=str
    )

    # Opened as Lance datasets: later writes appear after checkout_latest.
    write_dataset(
        pa.table({"person_id": [5], "name": ["Eve"], "age": [51], "city": ["Paris"]}),
        tmp_path / "Person.lance",
        mode="append",
    )
    count = "MATCH (p:Person) RETURN count(*) AS n"
    assert engine.execute(count).to_pylist() == [{"n": 4}]
    engine.checkout_latest()
    assert engine.execute(count).to_pylist() == [{"n": 5}]


def test_engine_namespace_names_a_missing_table(graph_env, tmp_path):
    config, _, _ = graph_env
    with pytest.raises(ValueError, match=r"table '(\w+)' at .*/\1\.lance"):
        CypherEngine(config, DirNamespace(str(tmp_path)))
    with pytest.raises(TypeError, match="dict or a DirNamespace"):
        CypherEngine(config, [])  # pyright: ignore[reportArgumentType]


def test_dir_namespace_storage_options():
    assert DirNamespace("s3://bucket/db").storage_options == {}
    options = {"region": "eu-west-1"}
    namespace = DirNamespace("s3://bucket/db/", storage_options=options)
    assert (namespace.base_uri, namespace.storage_options) == (
        "s3://bucket/db",
        options,
    )


def test_cypher_parameter_syntax(graph_env):
    """Test Cypher parameter syntax ($)."""
    config, datasets, _ = graph_env

    # 1. Test $param
    query_dollar = CypherQuery(
        "MATCH (p:Person) WHERE p.age > $age RETURN p.name"
    ).with_config(config)
    result = query_dollar.with_parameter("age", 30).execute(datasets)
    data = result.to_pydict()
    assert set(data["p.name"]) == {"Bob", "David"}

    # 2. Test multiple parameters
    query_multi = CypherQuery(
        "MATCH (p:Person) WHERE p.age > $min_age AND p.age < $max_age RETURN p.name"
    ).with_config(config)
    result = (
        query_multi.with_parameter("min_age", 25)
        .with_parameter("max_age", 35)
        .execute(datasets)
    )
    data = result.to_pydict()
    # Should get Alice (28), Carol (29), Bob (34)
    # David is 42 (excluded)
    assert set(data["p.name"]) == {"Alice", "Carol", "Bob"}


def test_cypher_query_multi_batch_and_empty_tables(graph_env):
    """CypherQuery and SqlQuery accept multi-batch and empty PyArrow tables."""
    config, datasets, _ = graph_env
    person_batches = datasets["Person"].to_batches(max_chunksize=1)
    assert len(person_batches) > 1
    chunked_person = pa.Table.from_batches(
        [
            person_batches[0],
            pa.RecordBatch.from_pydict(
                {"person_id": [], "name": [], "age": [], "city": []},
                schema=datasets["Person"].schema,
            ),
            *person_batches[1:],
        ]
    )
    rel_batches = datasets["FRIEND_OF"].to_batches(max_chunksize=1)
    chunked_rel = pa.Table.from_batches(rel_batches)

    query = CypherQuery(
        "MATCH (p1:Person)-[:FRIEND_OF]->(p2:Person) "
        "RETURN p1.name, p2.name ORDER BY p1.name, p2.name"
    ).with_config(config)

    expected = query.execute(
        {"Person": datasets["Person"], "FRIEND_OF": datasets["FRIEND_OF"]}
    )
    actual = query.execute({"Person": chunked_person, "FRIEND_OF": chunked_rel})
    assert actual.to_pylist() == expected.to_pylist()
    assert "physical_plan" in query.explain(
        {"Person": chunked_person, "FRIEND_OF": chunked_rel}
    )
    assert (
        "SELECT"
        in query.to_sql({"Person": chunked_person, "FRIEND_OF": chunked_rel}).upper()
    )

    empty_person = pa.Table.from_batches([], schema=datasets["Person"].schema)
    empty_rel = pa.Table.from_batches([], schema=datasets["FRIEND_OF"].schema)
    empty_result = query.execute({"Person": empty_person, "FRIEND_OF": empty_rel})
    assert empty_result.num_rows == 0

    from lance_csr import SqlQuery

    sql_out = SqlQuery("SELECT count(*) AS n FROM person").execute(
        {"person": chunked_person}
    )
    assert sql_out.to_pylist() == [{"n": len(datasets["Person"])}]
