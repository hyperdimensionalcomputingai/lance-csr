# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Wide node columns looked up after a top-k sort give the same answers.

When an `ORDER BY ... LIMIT` sits above CSR hops, the hops fetch only ids and a
node lookup after the sort fetches the string columns for the rows it keeps. Each
query below must answer as the plan without CSR hops does, row for row, from
in-memory tables and from Lance.
"""

import lance
import pyarrow as pa
import pytest
from lance_csr import CypherEngine, GraphConfig

CONFIG = (
    GraphConfig.builder()
    .node_table("Person", "id")
    .rel_table("KNOWS", "Person", "Person", "src", "dst")
    .build()
)

# Each person knows the next three: three hops from every person give 54,000 rows,
# several batches across several partitions.
N = 2_000
PEOPLE = pa.table(
    {
        "id": pa.array(range(N), pa.int64()),
        "name": [f"person-{i:04d}-" + "x" * (i % 50) for i in range(N)],
    }
)
KNOWS = pa.table(
    {
        "src": pa.array([i for i in range(N) for _ in range(3)], pa.int64()),
        "dst": pa.array([(i + k) % N for i in range(N) for k in (1, 2, 3)], pa.int64()),
    }
)

CHAIN = (
    "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person)-[:KNOWS]->(d:Person)"
)
QUERIES = {
    "top k": f"{CHAIN} RETURN b.name, d.name, d.id "
    "ORDER BY d.id DESC, c.id, b.id SKIP 5 LIMIT 20",
    # The sort reads the name, so it stays with its hop.
    "top k on a name": f"{CHAIN} RETURN b.name, d.id ORDER BY b.name, d.id LIMIT 10",
    "with then hop": f"{CHAIN} WITH b, d ORDER BY d.id, b.id LIMIT 15 "
    "MATCH (d)-[:KNOWS]->(e:Person) RETURN b.name, e.name ORDER BY b.name, e.name",
    # Unmatched rows have a null b.id, and the lookup gives them a null name.
    "optional": "MATCH (a:Person) WHERE a.id > 1990 "
    "OPTIONAL MATCH (a)-[:KNOWS]->(b:Person) WHERE b.id > 1995 "
    "RETURN a.id, b.name ORDER BY a.id, b.id LIMIT 30",
}


@pytest.fixture(params=["arrow", "lance"], scope="module")
def datasets(request, tmp_path_factory):
    if request.param == "arrow":
        return {"Person": PEOPLE, "KNOWS": KNOWS}
    path = tmp_path_factory.mktemp("late_lookup")
    return {
        "Person": lance.write_dataset(PEOPLE, path / "person.lance"),
        "KNOWS": lance.write_dataset(KNOWS, path / "knows.lance"),
    }


@pytest.mark.parametrize("name", QUERIES)
def test_late_lookup_answers_match_plain_joins(datasets, name):
    query = QUERIES[name]
    csr = CypherEngine(CONFIG, datasets, use_csr=True, target_partitions=4)
    plain = CypherEngine(CONFIG, datasets, use_csr=False, target_partitions=4)
    assert csr.execute(query).to_pylist() == plain.execute(query).to_pylist()


def test_top_k_looks_names_up_after_the_sort():
    query = QUERIES["top k"]
    datasets = {"Person": PEOPLE, "KNOWS": KNOWS}
    plan = CypherEngine(CONFIG, datasets, use_csr=True).explain(query)
    plan = plan[plan.index("physical_plan") :]
    assert plan.index("NodeLookupExec") < plan.index("SortExec"), plan
    assert "take=b[b__id*]" in plan, plan


def test_top_k_keeps_intermediate_ids_when_only_the_last_id_is_sorted(datasets):
    query = f"{CHAIN} RETURN b.name, c.name, d.name ORDER BY d.id LIMIT 10"
    plan = CypherEngine(CONFIG, datasets, use_csr=True).explain(query)
    above_sort, below_sort = plan[plan.index("physical_plan") :].split("SortExec", 1)
    for node in "bcd":
        assert f"NodeLookupExec: key={node}__id" in above_sort, plan
        assert f"{node}__name" not in below_sort, plan


def test_a_variable_bound_again_keeps_its_own_label():
    # b is a Person in the first part and a Company after WITH, so both b__name
    # columns share a name; the hop's must not be looked up for the company's.
    config = (
        GraphConfig.builder()
        .node_table("Person", "id")
        .node_table("Company", "id")
        .rel_table("KNOWS", "Person", "Person", "src", "dst")
        .rel_table("WORKS_AT", "Person", "Company", "src", "dst")
        .build()
    )
    datasets = {
        "Person": PEOPLE,
        "Company": pa.table(
            {"id": pa.array([0, 1], pa.int64()), "name": ["acme", "bolt"]}
        ),
        "KNOWS": KNOWS,
        "WORKS_AT": pa.table(
            {
                "src": pa.array(range(N), pa.int64()),
                "dst": pa.array([i % 2 for i in range(N)], pa.int64()),
            }
        ),
    }
    query = (
        "MATCH (x:Person)-[:KNOWS]->(b:Person) WITH x, b.name AS n "
        "MATCH (x)-[:WORKS_AT]->(b:Company) WITH b, n, count(*) AS c "
        "RETURN b.name, n, c ORDER BY c DESC, b.id, n LIMIT 5"
    )
    csr = CypherEngine(config, datasets, use_csr=True).execute(query).to_pylist()
    plain = CypherEngine(config, datasets, use_csr=False).execute(query).to_pylist()
    assert csr == plain
    assert {row["b.name"] for row in csr} <= {"acme", "bolt"}
