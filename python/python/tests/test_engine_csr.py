# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Experimental CSR single-hop expansion (``CypherEngine(..., use_csr=True)``).

Every query runs on a CSR engine and a join-path engine over the same data; the
sorted results must be identical.
"""

from collections import Counter
from itertools import chain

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


@pytest.mark.parametrize(
    ("pattern", "field", "expected"),
    [
        ("(:Person {id: 1})-[r:KNOWS]->(:Person)", "src", [1, 1, 1]),
        ("(:Person {id: 1})-[r:KNOWS]->(:Person)", "dst", [2, 2, 3]),
        ("(:Person {id: 3})<-[r:KNOWS]-(:Person)", "src", [1, 2, 3]),
        ("(:Person {id: 3})<-[r:KNOWS]-(:Person)", "dst", [3, 3, 3]),
    ],
)
def test_hop_returns_requested_relationship_endpoint(pattern, field, expected):
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": KNOWS}, use_csr=True)
    query = f"MATCH {pattern} RETURN r.{field} AS endpoint ORDER BY endpoint"
    assert "CsrExpandExec" in engine.explain(query)
    assert engine.execute(query).column("endpoint").to_pylist() == expected


@pytest.mark.parametrize("lazy", [False, True])
def test_filtered_middle_relationship(tmp_path, lazy):
    config = (
        GraphConfig.builder()
        .node_table("Person", "id")
        .rel_table("R", "Person", "Person", "src", "dst")
        .rel_table("S", "Person", "Person", "src", "dst")
        .build()
    )
    # Parallel matches, a null property, and missing nodes on both ends. S also
    # references the missing ids so later hops cannot mask a dropped id check.
    tables = {
        "Person": pa.table(
            {"id": [1, 2, 3], "name": ["A", None, "C"], "rank": [2, 4, 6]},
            schema=pa.schema(
                [
                    ("id", pa.int64()),
                    ("name", pa.string()),
                    pa.field("rank", pa.int64(), nullable=False),
                ]
            ),
        ),
        "R": pa.table(
            {
                "src": [1, 1, 1, 2, 3, 4, 1],
                "dst": [2, 2, 3, 1, 1, 2, 4],
                "weight": [1, 1, 3, 2, None, 1, 1],
            }
        ),
        "S": pa.table({"src": [1, 2, 3, 4, 2, 3], "dst": [2, 3, 1, 1, 4, 2]}),
    }
    if lazy:
        tables = {k: lance.write_dataset(v, tmp_path / k) for k, v in tables.items()}
    csr = CypherEngine(config, tables, use_csr=True)
    join = CypherEngine(config, tables)
    for hop in ("-[r:R]->", "<-[r:R]-"):
        pattern = f"MATCH (a:Person)-[:S]->(b:Person){hop}(c:Person)-[:S]->(d:Person)"
        query = (
            f"{pattern} WHERE r.weight < $limit "
            "RETURN a.id, b.name, r.src, r.dst, r.weight, c.name, d.id"
        )
        for limit in (2, 4, 0):
            params = {"limit": limit}
            result = csr.execute(query, params)
            assert rows(result) == rows(join.execute(query, params))
            if limit == 2:
                assert result.num_rows == 2
        count = f"{pattern} WHERE r.weight < 2 RETURN count(*) AS n"
        assert csr.execute(count).to_pylist() == [{"n": 2}]
        plan = csr.explain(count)
        assert "NodeLookupExec: key=r__" in plan
        assert plan.count("CsrExpandExec") == 2
        window = count.replace("r.weight < 2", "r.weight > 0 AND r.weight < 2")
        assert csr.execute(window).to_pylist() == [{"n": 2}]
        assert "NodeLookupExec: key=r__" in csr.explain(window)
        projected = window.replace("count(*) AS n", "b.name, c.name")
        assert rows(csr.execute(projected)) == rows(join.execute(projected))
        projection = csr.explain(projected)
        assert "NodeLookupExec: key=r__" in projection
        for line in projection.splitlines():
            if "NodeLookupExec:" in line:
                assert "__rank" not in line
        grouped = window.replace("count(*) AS n", "b.rank, count(*) AS n")
        assert rows(csr.execute(grouped)) == rows(join.execute(grouped))
        # A count only checks ids. It must not fetch either name.
        lookups = [line for line in plan.splitlines() if "NodeLookupExec:" in line]
        assert len(lookups) == 2
        assert all("__name" not in line for line in lookups)

    for pattern in (
        "(b:Person {id: 2})-[r:R]->(c:Person)-[:S]->(d:Person)",
        "(b:Person)-[r:R]-(c:Person)-[:S]->(d:Person)",
        "(b:Person)-[r:R]->(b)-[:S]->(d:Person)",
    ):
        query = f"MATCH {pattern} WHERE r.weight < 3 RETURN b.id, d.id"
        assert rows(csr.execute(query)) == rows(join.execute(query))

    # Repeated R needs the physical edge id. Each parallel edge may pair with
    # its sibling but never with itself.
    repeated = (
        "MATCH (a:Person)-[r:R]->(b:Person)<-[:R]-(a) "
        "WHERE r.weight < 2 RETURN count(*) AS n"
    )
    assert csr.execute(repeated).to_pylist() == [{"n": 2}]
    assert rows(csr.execute(repeated)) == rows(join.execute(repeated))


@pytest.mark.parametrize("lazy", [False, True])
def test_grouped_two_hop_counts(tmp_path, lazy):
    config = (
        GraphConfig.builder()
        .node_table("Person", "id")
        .rel_table("R", "Person", "Person", "src", "dst")
        .rel_table("S", "Person", "Person", "src", "dst")
        .build()
    )
    people = pa.table({"id": list(range(12)), "Name": [None, "shared", "shared"] * 4})
    pairs = [(a, b) for a in range(12) for b in range(12)] + [(0, 1)] * 3
    edges = pa.table(
        {
            "src": [a for a, _ in pairs] + [99],
            "dst": [b for _, b in pairs] + [0],
            "since": [2000 + (a + b) % 3 for a, b in pairs] + [2000],
        }
    )
    datasets = {"Person": people, "R": edges, "S": edges}
    if lazy:
        datasets = {
            name: lance.write_dataset(table, tmp_path / name, max_rows_per_file=40)
            for name, table in datasets.items()
        }
        for name in ["R", "S"]:
            datasets[name].delete("since = 2001")
            datasets[name] = lance.dataset(tmp_path / name)
    csr = CypherEngine(config, datasets, use_csr=True)
    join = CypherEngine(config, datasets)
    for pattern in [
        "(a:Person)-[:R]->(b:Person)-[:S]->(c:Person)",
        "(a:Person)-[:R]->(b:Person)-[:R]->(c:Person)",
        "(a:Person)-[:R]->(b:Person)<-[:R]-(c:Person)",
        "(a:Person)-[:R]-(b:Person)-[:R]-(c:Person)",
        "(b:Person)-[:R]->(a:Person), (b)-[:S]->(c:Person)",
        "(a:Person)-[r:R]->(b:Person)-[s:S]->(c:Person) "
        "WHERE r.since > 2000 AND s.since > 2000",
    ]:
        for group in [
            "a.id",
            "b.id",
            "c.id",
            "a.name",
            "b.name",
            "c.name",
            "b.id, b.name",
        ]:
            query = f"MATCH {pattern} RETURN {group}, count(*) AS n, count(c.id) AS nc"
            reference = query.replace("count(*)", "(count(*) + 0)").replace(
                "count(c.id)", "(count(c.id) + 0)"
            )
            assert "__paths" in csr.explain(query), query
            assert "__paths" not in csr.explain(reference), reference
            assert "degrees=" not in csr.explain(reference), reference
            expected = rows(join.execute(reference))
            assert rows(csr.execute(query)) == expected, query
            assert rows(csr.execute(reference)) == expected, query


def test_grouped_count_with_duplicate_middle_ids():
    people = pa.table({"id": [1, 2, 2, 3], "name": ["a", "b", "other", "c"]})
    edges = pa.table({"src": [1, 2] * 20, "dst": [2, 3] * 20})
    query = (
        "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) "
        "RETURN b.name, count(*) AS n"
    )
    datasets = {"Person": people, "KNOWS": edges}
    csr = CypherEngine(CONFIG, datasets, use_csr=True)
    join = CypherEngine(CONFIG, datasets)
    assert "__paths" not in csr.explain(query)
    assert rows(csr.execute(query)) == rows(join.execute(query))


PEOPLE = pa.table(
    {
        "id": [1, 2, 3, 4, 5, 6],
        "name": ["a", "b", "c", "d", "e", "f"],
        "age": [20, 30, 40, 50, 60, 70],
    }
)
# Duplicate edge (1->2 twice), self loop (3->3), null endpoints, a dangling edge
# to a missing node (4->99), and an isolated node (6).
KNOWS = pa.table(
    {
        "src": pa.array([1, 1, 1, 2, 3, 4, None, 5, 5], pa.int64()),
        "dst": pa.array([2, 2, 3, 3, 3, 99, 1, None, 1], pa.int64()),
        "since": [2001, 2001, 2002, 2003, 2004, 2005, 2006, 2007, 2008],
    }
)

QUERIES = [
    "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.name, b.name",
    "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.age > 25 RETURN a.id, b.id",
    "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE b.age >= 40 RETURN a.id, b.age",
    "MATCH (a:Person)<-[:KNOWS]-(b:Person) RETURN a.id, b.id",
    "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) RETURN a.id, c.id",
    "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN count(*) AS n",
    "MATCH (a:Person)-[:KNOWS]->(a) RETURN a.id",
    "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.id = 1 RETURN b.id, b.name, b.age",
    "MATCH (a:Person)<-[:KNOWS]-(b:Person) WHERE a.id = 3 RETURN b.name",
    "MATCH (a:Person)-[:KNOWS]->(b:Person {age: 40}) RETURN a.id",
    # Target filter moved into the CSR node (start is more selective than b).
    "MATCH (a:Person)-[:KNOWS]->(b:Person) "
    "WHERE a.id = 1 AND b.age >= 40 RETURN b.name",
    # Reuse a filter column in the projection, including reconstructed target ids.
    "MATCH (a:Person)-[:KNOWS]->(b:Person) "
    "WHERE a.id = 1 AND b.id >= 2 AND b.age >= 30 RETURN b.id, b.age, b.name",
    "MATCH (a:Person)-[:KNOWS]->(b:Person) "
    "WHERE a.id = 1 AND b.age > 100 RETURN b.age, b.name",
    # Closing edges: cycles back to an already-bound variable (duplicates included).
    "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(a) RETURN a.id, b.id",
    "MATCH (a:Person)-[:KNOWS]->(b:Person), (b)<-[:KNOWS]-(a) RETURN count(*) AS n",
    # Closing onto a variable whose id came from an earlier CSR take (LDBC Q30 shape).
    "MATCH (a:Person)-[:KNOWS]->(b:Person), (a)-[:KNOWS]->(c:Person)-[:KNOWS]->(b) "
    "RETURN count(*) AS n",
    # Variable-length paths: every hop is a CSR expansion (undirected ones included).
    "MATCH (a:Person)-[:KNOWS*1..2]->(b:Person) RETURN a.id, b.id",
    "MATCH (a:Person)<-[:KNOWS*2..2]-(b:Person) RETURN a.id, b.id",
    "MATCH (a:Person)-[:KNOWS*1..3]-(b:Person) WHERE a.id = 1 RETURN b.id, b.name",
    "MATCH (a:Person)-[:KNOWS*1..2]-(b:Person) RETURN count(*) AS n",
    "MATCH (a:Person)-[:KNOWS]-(b:Person) RETURN a.id, b.id",
    # Relationship variables: other columns are taken by edge row (duplicates included).
    "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a.id, r.since",
    "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN a.id, b.id, r.src, r.dst, r.since",
    "MATCH (a:Person)<-[r:KNOWS]-(b:Person) WHERE r.since > 2002 RETURN a.id, b.name",
    "MATCH (a:Person)-[r:KNOWS]-(b:Person) RETURN a.id, b.id, r.src, r.dst, r.since",
    "MATCH (a:Person)-[r:KNOWS]->(a) RETURN a.id, r.since",
    "MATCH (a:Person)-[r:KNOWS]->(b:Person) WHERE a.id = 1 RETURN r",
    "MATCH (a:Person)-[r:KNOWS]-(b:Person) "
    "RETURN count(r) AS n, count(DISTINCT r) AS d",
    "MATCH (a:Person)-[r:KNOWS]->(b:Person)-[s:KNOWS]->(c:Person) "
    "WHERE s.since > r.since RETURN a.id, c.id, r.since, s.since",
    "MATCH (a:Person)-[r:KNOWS]->(b:Person)<-[s:KNOWS]-(c:Person) "
    "RETURN a.id, c.id, r.since, s.since",
    "MATCH (a:Person)-[r:KNOWS]->(b:Person), (c:Person)-[r]->(d:Person) "
    "RETURN c.id, d.id, r.since",
    # Relationship-column filters move into the CSR node; mixed ones stay above it.
    "MATCH (a:Person)-[r:KNOWS]->(b:Person) WHERE r.since >= 2002 AND b.age > 30 "
    "RETURN a.id, b.id",
    "MATCH (a:Person)-[r:KNOWS]-(b:Person) WHERE r.since % 2 = 0 OR b.age = 30 "
    "RETURN a.id, b.id, r.since",
    "MATCH (a:Person)-[r:KNOWS]->(b:Person) WHERE r.since IS NULL RETURN a.id",
    # Inline relationship property filters keep the join path.
    "MATCH (a:Person)-[:KNOWS {since: 2001}]->(b:Person) RETURN a.id, b.id",
    "MATCH (a:Person)-[r:KNOWS {since: 2001}]->(b:Person) RETURN a.id, r.since",
]


def rows(table):
    return sorted(table.to_pylist(), key=lambda r: [str(v) for v in r.values()])


@pytest.fixture(scope="module", params=["arrow", "lance"])
def datasets(request, tmp_path_factory):
    if request.param == "arrow":
        return {"Person": PEOPLE, "KNOWS": KNOWS}
    root = tmp_path_factory.mktemp("engine_csr")
    return {
        "Person": lance.write_dataset(PEOPLE, root / "person.lance"),
        "KNOWS": lance.write_dataset(KNOWS, root / "knows.lance", max_rows_per_file=4),
    }


@pytest.fixture(scope="module")
def engines(datasets):
    return (
        CypherEngine(CONFIG, datasets, use_csr=True),
        CypherEngine(CONFIG, datasets),
    )


def test_target_columns_read_once_over_many_batches(tmp_path):
    # Fetches more target rows than one batch and an eighth of the node table, so the
    # expansion switches from per-batch takes to one read of the target columns.
    n = 3000
    people = pa.table(
        {
            "id": list(range(n)),
            "name": [None if i % 11 == 0 else f"p{i}" for i in range(n)],
            "age": [i % 90 for i in range(n)],
        }
    )
    knows = pa.table(
        {
            "src": pa.array([i % n for i in range(6 * n)], pa.int64()),
            "dst": pa.array([(i * 7 + 3) % n for i in range(6 * n)], pa.int64()),
        }
    )
    person = lance.write_dataset(people, tmp_path / "p.lance", max_rows_per_file=700)
    person.delete("id % 13 = 0")
    datasets = {"Person": lance.dataset(tmp_path / "p.lance"), "KNOWS": knows}
    csr = CypherEngine(CONFIG, datasets, use_csr=True)
    join = CypherEngine(CONFIG, datasets)
    for query in [
        "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.id, b.id, b.name, b.age",
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE b.age > 40 RETURN a.id, b.name",
        "MATCH (a:Person)<-[:KNOWS]-(b:Person) RETURN count(DISTINCT b.name) AS n",
    ]:
        assert rows(csr.execute(query)) == rows(join.execute(query)), query


@pytest.mark.parametrize("query", QUERIES)
def test_csr_matches_join_path(engines, query):
    csr, join = engines
    assert rows(csr.execute(query)) == rows(join.execute(query))


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize("rel", ["[:KNOWS]", "[:KNOWS*1..1]"])
def test_undirected_matches_edges_from_both_ends(datasets, use_csr, rel):
    # Each edge matches in both directions; the self loop 3->3 matches once.
    engine = CypherEngine(CONFIG, datasets, use_csr=use_csr)
    got = engine.execute(f"MATCH (a:Person)-{rel}-(b:Person) RETURN a.id, b.id")
    pairs = [(1, 2), (1, 2), (1, 3), (2, 3), (5, 1)]
    want = pairs + [(b, a) for a, b in pairs] + [(3, 3)]
    assert sorted(zip(*got.to_pydict().values())) == sorted(want)


@pytest.mark.parametrize("lazy", [False, True])
def test_optional_edge_count_prunes_payload(tmp_path, lazy):
    edges = pa.table(
        {
            "src": [1, 1, 1, 1],
            "dst": [2, 2, 3, 3],
            "amount": [4, 4, None, 9],
            "since": [1, 1, 2, None],
            "note": ["same", "same", None, "filtered"],
        }
    )
    data = {"Person": PEOPLE, "KNOWS": edges}
    if lazy:
        data = {
            k: lance.write_dataset(t, tmp_path / k, max_rows_per_file=2)
            for k, t in data.items()
        }
    csr = CypherEngine(CONFIG, data, use_csr=True)
    join = CypherEngine(CONFIG, data)
    for hop in ("(a)-[r:KNOWS]->(b:Person)", "(a)<-[r:KNOWS]-(b:Person)"):
        query = (
            f"MATCH (a:Person {{id: $id}}) OPTIONAL MATCH {hop} WHERE r.since >= 1 "
            "RETURN count(r) AS n, sum(r.amount) AS total"
        )
        for seed in [1, 2, 3]:
            params = {"id": seed}
            for value in ("count(r)", "count(DISTINCT r)", "count(r.amount)"):
                q = query.replace("count(r)", value)
                assert rows(csr.execute(q, params)) == rows(join.execute(q, params))
            count = query.removesuffix(", sum(r.amount) AS total")
            assert rows(csr.execute(count, params)) == rows(join.execute(count, params))
        plan = csr.explain(query, {"id": 1})
        line = next(s for s in plan.splitlines() if "CsrExpandExec:" in s)
        assert "edge=r[r__amount]" in line and "r__note" not in line


def test_csr_operator_used_only_for_supported_shapes(datasets):
    csr = CypherEngine(CONFIG, datasets, use_csr=True)
    join = CypherEngine(CONFIG, datasets)
    single = "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b.id"
    assert "CsrExpand" in csr.explain(single)
    assert "CsrExpand" not in join.explain(single)
    named = "MATCH (a:Person)-[r:KNOWS]->(b:Person) RETURN r.since"
    assert "edge=r[r__since]" in csr.explain(named)
    filtered = (
        "MATCH (a:Person)-[r:KNOWS]->(b:Person) WHERE r.since > 2002 RETURN b.age"
    )
    for projection in ("a.name", "b.age", "a.name, b.name"):
        query = filtered.replace("b.age", projection)
        assert "edge_filter=" in csr.explain(query)
        assert rows(csr.execute(query)) == rows(join.execute(query))
    ids = filtered.replace("b.age", "a.id, b.id")
    assert "NodeLookupExec: key=r__dst" in csr.explain(ids)
    bounded = ids.replace("WHERE", "WHERE a.age > 20 AND")
    assert "edge_filter=" in csr.explain(bounded)
    inline = "MATCH (a:Person)-[r:KNOWS {since: 2001}]->(b:Person) RETURN b.id"
    assert "CsrExpand" not in csr.explain(inline)


def test_explain_analyze_reports_csr_metrics(datasets):
    csr = CypherEngine(CONFIG, datasets, use_csr=True)
    query = "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b.id"
    plan = csr.explain(query, analyze=True)
    assert "physical_plan_with_metrics" in plan
    expand = next(line for line in plan.splitlines() if "CsrExpandExec" in line)
    assert f"output_rows={csr.execute(query).num_rows}" in expand
    assert "elapsed_compute=" in expand
    assert "output_rows=" not in csr.explain(query)


@pytest.mark.parametrize("lazy", [False, True])
def test_relationship_filter_over_many_batches(tmp_path, lazy):
    # Many small input batches. From Lance, the expansion passes the point where it
    # switches from per-batch filter fetches to one read of the filter column; in
    # memory it fetches per batch throughout.
    n = 300
    people = pa.table({"id": list(range(n)), "age": [i % 90 for i in range(n)]})
    knows = pa.table(
        {
            "src": pa.array([i % n for i in range(4 * n)], pa.int64()),
            "dst": pa.array([(i * 7 + 3) % n for i in range(4 * n)], pa.int64()),
            "since": [1990 + i % 40 for i in range(4 * n)],
        }
    )
    if lazy:
        people = lance.write_dataset(people, tmp_path / "p.lance", max_rows_per_file=7)
        knows = lance.write_dataset(knows, tmp_path / "k.lance", max_rows_per_file=50)
        lance.dataset(tmp_path / "k.lance").delete("since = 2001")
        knows = lance.dataset(tmp_path / "k.lance")
    datasets = {"Person": people, "KNOWS": knows}
    csr = CypherEngine(CONFIG, datasets, use_csr=True)
    join = CypherEngine(CONFIG, datasets)
    # A source predicate keeps these on the CSR path. Every age is non-negative.
    for query in [
        "MATCH (a:Person)-[r:KNOWS]->(b:Person) WHERE a.age >= 0 AND r.since > 2020 "
        "RETURN a.id, b.age, r.since",
        "MATCH (a:Person)<-[r:KNOWS]-(b:Person) WHERE r.since < 1995 AND a.age > 40 "
        "RETURN a.id, b.id",
        "MATCH (a:Person)-[r:KNOWS]->(b:Person) WHERE a.age >= 0 AND r.since = 2001 "
        "RETURN count(b.age) AS n",
    ]:
        assert "edge_filter=" in csr.explain(query)
        assert rows(csr.execute(query)) == rows(join.execute(query)), query


@pytest.mark.parametrize("arrow", ["->", "<-"])
def test_filtered_hop_scans_the_edge_table(tmp_path, arrow):
    # Person and City share ids, so an end checked against the wrong label shows up.
    # 1->20 is stored twice; one edge has no city, one no person and two a null end.
    config = (
        GraphConfig.builder()
        .node_table("Person", "id")
        .node_table("City", "id")
        .rel_table("LIVES", "Person", "City", "src", "dst")
        .rel_table("NEAR", "City", "City", "src", "dst")
        .build()
    )
    tables = {
        # A non-null id: the scan's is nullable, which every parent has to pick up.
        "Person": pa.table(
            {"id": [1, 2, 3], "age": [20, 30, 40]},
            schema=pa.schema(
                [pa.field("id", pa.int64(), nullable=False), ("age", pa.int64())]
            ),
        ),
        "City": pa.table({"id": [3, 20], "name": ["x", "y"]}),
        "LIVES": pa.table(
            {
                "src": pa.array([1, 1, 2, 3, 2, 20, None, 1], pa.int64()),
                "dst": pa.array([20, 20, 3, 3, 1, 20, 20, None], pa.int64()),
                "since": [5, 5, 6, 1, 7, 8, 9, 9],
            }
        ),
        "NEAR": pa.table({"src": [20, 3], "dst": [3, 20]}),
    }
    lazy = {n: lance.write_dataset(t, tmp_path / n) for n, t in tables.items()}
    hop = "(p:Person)-[r:LIVES]->(c:City)"
    if arrow == "<-":
        hop = "(c:City)<-[r:LIVES]-(p:Person)"
    for data in (tables, lazy):
        csr = CypherEngine(config, data, use_csr=True)
        join = CypherEngine(config, data)
        for tail, scans in [
            ("r.since >= $y RETURN count(*) AS n, sum(r.since) AS s", True),
            ("r.since >= $y RETURN p.id, c.id, r.src, r.since", True),
            ("r.since % 2 = 1 RETURN count(DISTINCT p) AS n", True),
            (
                "r.since >= $y RETURN p.id "
                f"UNION MATCH {hop} WHERE r.since < $y RETURN p.id",
                True,
            ),
            # Reading a node property or filtering on a node keeps the single hop.
            ("r.since >= $y RETURN p.age, r.since", False),
            ("r.since >= $y RETURN c.name, r.since", False),
            ("r.since >= $y AND r.since < 6 RETURN p.age, c.name", False),
            ("r.since >= $y AND p.age > 25 RETURN r.since", False),
            ("r.since >= $y AND c.name = 'y' RETURN r.since", False),
            ("p.id > 0 AND r.since >= $y RETURN r.since", False),
        ]:
            query, params = f"MATCH {hop} WHERE {tail}", {"y": 5}
            plan = csr.explain(query, params)
            assert ("CsrExpandExec" not in plan) == scans, query
            result = rows(csr.execute(query, params))
            assert result == rows(join.execute(query, params)), query
        query = f"MATCH {hop} WHERE r.since >= 5 RETURN r.since AS y ORDER BY y"
        assert csr.execute(query).column("y").to_pylist() == [5, 5, 6]
        # A later hop expands from the scan's rows.
        query = (
            f"MATCH {hop} WHERE r.since >= 5 WITH p, c "
            "MATCH (c)-[:NEAR]->(d:City) RETURN p.id, d.name"
        )
        assert csr.explain(query).count("CsrExpandExec") == 1
        assert rows(csr.execute(query)) == rows(join.execute(query))


def test_variable_length_hops_use_csr(datasets):
    csr = CypherEngine(CONFIG, datasets, use_csr=True)
    plan = csr.explain("MATCH (a:Person)-[:KNOWS*1..2]-(b:Person) RETURN b.id")
    lines = plan[plan.index("physical_plan") :].splitlines()
    expands = [line for line in lines if "CsrExpandExec" in line]
    assert len(expands) == 1 and "iterative hops=1..2" in expands[0]
    assert "undirected" in expands[0]
    assert "UnionExec" not in "\n".join(lines)
    assert "HashJoinExec" not in "\n".join(lines)


@pytest.mark.parametrize("use_csr", [False, True])
@pytest.mark.parametrize("hops", ["0..0", "0..2"])
def test_variable_length_zero_hop_is_identity(datasets, use_csr, hops):
    engine = CypherEngine(CONFIG, datasets, use_csr=use_csr)
    got = engine.execute(
        f"MATCH (a:Person {{id: 1}})-[:KNOWS*{hops}]->(b:Person) "
        "RETURN b.id AS id, b.name AS name"
    ).to_pylist()
    expected = [(1, "a")]
    if hops == "0..2":
        expected += [(2, "b")] * 2 + [(3, "c")] * 4
    assert sorted((r["id"], r["name"]) for r in got) == sorted(expected)


def test_variable_length_plan_does_not_grow_with_maximum(datasets):
    engine = CypherEngine(CONFIG, datasets, use_csr=True)
    for maximum in [2, 5, 20]:
        plan = engine.explain(
            f"MATCH (a:Person)-[:KNOWS*1..{maximum}]->(b:Person) RETURN b.id"
        )
        physical = plan[plan.index("physical_plan") :]
        assert physical.count("CsrExpandExec") == 1
        assert "UnionExec" not in physical
    with pytest.raises(NotImplementedError, match="20"):
        engine.execute("MATCH (a:Person)-[:KNOWS*1..21]->(b:Person) RETURN b.id")


def test_source_filter_pushed_below_csr(datasets):
    csr = CypherEngine(CONFIG, datasets, use_csr=True)
    plan = csr.explain(
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.age > 25 RETURN b.id"
    )
    lines = plan[plan.index("physical_plan") :].splitlines()
    csr_line = next(i for i, line in enumerate(lines) if "CsrExpand" in line)
    filters = [
        i
        for i, line in enumerate(lines)
        if ("FilterExec" in line or "full_filter" in line) and "age" in line
    ]
    # Children print below parents: the filter on `a` must sit under the expansion.
    assert filters and min(filters) > csr_line


def test_csr_stats_report_edges_and_source_version(tmp_path):
    knows = lance.write_dataset(KNOWS, tmp_path / "knows.lance")
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": knows}, use_csr=True)
    stats = engine.csr_stats()
    # Edges with a null endpoint are not indexed (they can never join).
    assert stats["KNOWS"]["edges"] == 7
    assert stats["KNOWS"]["version"] == 1
    assert stats["KNOWS"]["build_ms"] >= 0
    assert CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": knows}).csr_stats() == {}


def test_csr_tracks_edge_changes_but_not_node_changes(tmp_path):
    person = lance.write_dataset(PEOPLE, tmp_path / "person.lance")
    knows = lance.write_dataset(KNOWS, tmp_path / "knows.lance")
    engine = CypherEngine(CONFIG, {"Person": person, "KNOWS": knows}, use_csr=True)
    query = "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.id = 6 RETURN b.id"
    before = engine.csr_stats()

    # Node-table change only: the CSR depends on the edge table alone.
    lance.write_dataset(
        pa.table({"id": [7], "name": ["g"], "age": [80]}),
        tmp_path / "person.lance",
        mode="append",
    )
    engine.checkout_latest()
    assert engine.csr_stats() == before

    new_edge = pa.table(
        {
            "src": pa.array([6], pa.int64()),
            "dst": pa.array([1], pa.int64()),
            "since": [2009],
        }
    )
    lance.write_dataset(new_edge, tmp_path / "knows.lance", mode="append")
    assert engine.execute(query).num_rows == 0  # pinned snapshot
    engine.checkout_latest()
    after = engine.csr_stats()
    assert after["KNOWS"]["version"] == 2 and after["KNOWS"]["edges"] == 8
    assert engine.execute(query).column(0).to_pylist() == [1]


def test_no_warning_for_integer_endpoints_or_without_csr(recwarn):
    CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": KNOWS}, use_csr=True)
    strings = pa.table({"src": ["x"], "dst": ["y"]})
    CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": strings})
    assert not [w for w in recwarn if issubclass(w.category, RuntimeWarning)]


def test_checkout_latest_warns_when_a_csr_is_dropped(tmp_path):
    knows = lance.write_dataset(KNOWS, tmp_path / "knows.lance")
    engine = CypherEngine(CONFIG, {"Person": PEOPLE, "KNOWS": knows}, use_csr=True)
    strings = pa.table({"src": ["1"], "dst": ["2"]})
    lance.write_dataset(strings, tmp_path / "knows.lance", mode="overwrite")
    with pytest.warns(RuntimeWarning, match="KNOWS has no CSR index"):
        engine.checkout_latest()
    assert engine.csr_stats() == {}


def test_non_integer_ids_fall_back_to_join():
    people = pa.table({"id": ["x", "y"], "name": ["a", "b"]})
    knows = pa.table({"src": ["x"], "dst": ["y"]})
    with pytest.warns(
        RuntimeWarning, match=r"KNOWS has no CSR index \(endpoints src: Utf8, dst: Utf8"
    ):
        csr = CypherEngine(CONFIG, {"Person": people, "KNOWS": knows}, use_csr=True)
    query = "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b.name"
    assert "CsrExpand" not in csr.explain(query)
    assert csr.execute(query).column(0).to_pylist() == ["b"]
    assert csr.csr_stats() == {}


def test_execute_batches_with_csr(datasets):
    csr = CypherEngine(CONFIG, datasets, use_csr=True)
    query = "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.id, b.id"
    streamed = pa.Table.from_batches(list(csr.execute_batches(query)))
    assert rows(streamed) == rows(csr.execute(query))


def test_high_degree_stream_keeps_its_snapshot_across_deletions(tmp_path):
    n = 20_000
    content = "wide property " * 32
    people = pa.table({"id": range(n + 1), "content": [content] * (n + 1)})
    edges = pa.table({"src": [0] * n, "dst": [1, 1, *range(2, n)]})
    knows = lance.write_dataset(edges, tmp_path / "knows.lance")
    person = lance.write_dataset(people, tmp_path / "person.lance")
    engine = CypherEngine(CONFIG, {"Person": person, "KNOWS": knows}, use_csr=True)
    query = (
        "MATCH (a:Person)-[:KNOWS]->(b:Person) "
        "WHERE a.id = 0 RETURN b.id AS id, b.content AS content"
    )
    reader = engine.execute_batches(query)
    first = reader.read_next_batch()
    assert 0 < first.num_rows < n
    # A live reader retains the old adjacency, including both copies of 0->1.
    knows.delete("dst = 1")
    engine.checkout_latest()
    assert engine.csr_stats()["KNOWS"]["tombstones"] == 2
    counts = {}
    for batch in chain([first], reader):
        for row in batch.to_pylist():
            assert row["content"] == content
            counts[row["id"]] = counts.get(row["id"], 0) + 1
    assert counts == {1: 2, **dict.fromkeys(range(2, n), 1)}
    assert engine.execute(query).num_rows == n - 2

    reader = engine.execute_batches(query)
    reader.read_next_batch()
    reader.close()
    assert engine.execute(query).num_rows == n - 2


def physical_plan(engine, query):
    plan = engine.explain(query)
    return plan[plan.index("physical_plan") :]


def test_target_lookup_replaces_target_join(datasets):
    query = "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.id = 1 RETURN b.name"
    csr_plan = physical_plan(CypherEngine(CONFIG, datasets, use_csr=True), query)
    assert "CsrExpandExec" in csr_plan and "take=b" in csr_plan
    assert "HashJoinExec" not in csr_plan
    assert "HashJoinExec" in physical_plan(CypherEngine(CONFIG, datasets), query)


def test_cross_label_target_lookup(tmp_path):
    config = (
        GraphConfig.builder()
        .node_table("Person", "id")
        .node_table("Company", "cid")
        .rel_table("WORKS_AT", "Person", "Company", "pid", "cid")
        .build()
    )
    company = pa.table({"cid": pa.array([10, 20], pa.int32()), "cname": ["x", "y"]})
    works = pa.table({"pid": [1, 2, 2, 3], "cid": [10, 10, 20, 30]})
    datasets = {
        "Person": PEOPLE,
        "Company": lance.write_dataset(company, tmp_path / "company.lance"),
        "WORKS_AT": works,
    }
    query = "MATCH (p:Person)-[:WORKS_AT]->(c:Company) RETURN p.name, c.cid, c.cname"
    csr = CypherEngine(config, datasets, use_csr=True)
    assert "HashJoinExec" not in physical_plan(csr, query)
    assert rows(csr.execute(query)) == rows(
        CypherEngine(config, datasets).execute(query)
    )


def test_lance_node_table_with_deleted_rows(tmp_path):
    person = lance.write_dataset(PEOPLE, tmp_path / "person.lance", max_rows_per_file=2)
    person.delete("id = 2 OR id = 5")
    person = lance.dataset(tmp_path / "person.lance")
    datasets = {"Person": person, "KNOWS": KNOWS}
    csr = CypherEngine(CONFIG, datasets, use_csr=True)
    join = CypherEngine(CONFIG, datasets)
    for query in QUERIES:
        assert rows(csr.execute(query)) == rows(join.execute(query)), query


def test_duplicate_node_ids_fall_back_to_join():
    people = pa.table({"id": [1, 2, 2], "name": ["a", "b", "b2"], "age": [1, 2, 3]})
    datasets = {"Person": people, "KNOWS": KNOWS}
    query = "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.id = 1 RETURN b.name"
    csr = CypherEngine(CONFIG, datasets, use_csr=True)
    assert "HashJoinExec" in physical_plan(csr, query)
    assert rows(csr.execute(query)) == rows(
        CypherEngine(CONFIG, datasets).execute(query)
    )
    assert "Person" not in csr.node_index_stats()


def test_node_index_rebuilt_only_when_node_version_changes(tmp_path):
    person = lance.write_dataset(PEOPLE, tmp_path / "person.lance")
    knows = lance.write_dataset(KNOWS, tmp_path / "knows.lance")
    engine = CypherEngine(CONFIG, {"Person": person, "KNOWS": knows}, use_csr=True)
    before = engine.node_index_stats()
    assert before["Person"]["rows"] == 6 and before["Person"]["version"] == 1

    # Edge-only change: the node index is reused.
    edge = pa.table(
        {
            "src": pa.array([6], pa.int64()),
            "dst": pa.array([7], pa.int64()),
            "since": [1],
        }
    )
    lance.write_dataset(edge, tmp_path / "knows.lance", mode="append")
    engine.checkout_latest()
    assert engine.node_index_stats() == before
    query = "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE a.id = 6 RETURN b.name"
    assert engine.execute(query).num_rows == 0  # node 7 does not exist yet

    lance.write_dataset(
        pa.table({"id": [7], "name": ["g"], "age": [80]}),
        tmp_path / "person.lance",
        mode="append",
    )
    engine.checkout_latest()
    after = engine.node_index_stats()
    assert after["Person"]["version"] == 2 and after["Person"]["rows"] == 7
    assert engine.execute(query).column(0).to_pylist() == ["g"]


@pytest.mark.parametrize(
    ("query", "taken"),
    [
        # Counted per node in place, from b: nothing is taken but each a's row position.
        (
            "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN count(*) AS n",
            "take=a[], degrees=",
        ),
        ("MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b.id", "take=b[b__id*]"),
        ("MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b.name", "take=b[b__name]"),
        (
            # Equal filters on both ends keep the textual start, so `b` is taken; its
            # filter is evaluated on the Person table, so `b.age` is not taken per row.
            "MATCH (a:Person)-[:KNOWS]->(b:Person) "
            "WHERE a.age > 0 AND b.age > 30 RETURN b.id",
            "take=b[b__id*], filter=",
        ),
        (
            "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN b.id, b.age",
            "take=b[b__id*, b__age]",
        ),
        (
            "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person) RETURN c.name",
            "take=b[b__id*]",
        ),
    ],
)
def test_target_take_fetches_only_used_columns(engines, query, taken):
    csr, join = engines
    assert taken in physical_plan(csr, query)
    assert rows(csr.execute(query)) == rows(join.execute(query))


def test_target_filter_runs_before_the_take(datasets):
    csr = CypherEngine(CONFIG, datasets, use_csr=True)
    plan = physical_plan(
        csr,
        "MATCH (a:Person)-[:KNOWS]->(b:Person) "
        "WHERE a.id = 1 AND b.age >= 40 RETURN b.name",
    )
    expand = next(line for line in plan.splitlines() if "CsrExpandExec" in line)
    # The filter column is evaluated on the target table, not taken per row.
    assert "filter=" in expand and "take=b[b__name]" in expand
    assert "FilterExec" not in plan.split("CsrExpandExec")[0]


def test_closing_edge_checks_bound_target(datasets):
    csr = CypherEngine(CONFIG, datasets, use_csr=True)
    plan = physical_plan(
        csr, "MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(a) RETURN a.id"
    )
    assert "match=a__id" in plan


@pytest.mark.parametrize("lazy", [False, True])
def test_limit_stops_the_expansion(tmp_path, lazy):
    # 18,000 edges, more than one batch per partition, so a limit that reached only the
    # operator's output would still expand whole batches.
    n = 3000
    people = pa.table({"id": list(range(n)), "age": [i % 90 for i in range(n)]})
    knows = pa.table(
        {
            "src": pa.array([i % n for i in range(6 * n)], pa.int64()),
            "dst": pa.array([(i * 7 + 3) % (n + 5) for i in range(6 * n)], pa.int64()),
        }
    )
    datasets = {"Person": people, "KNOWS": knows}
    if lazy:
        datasets = {
            name: lance.write_dataset(table, tmp_path / name, max_rows_per_file=700)
            for name, table in datasets.items()
        }
    engine = CypherEngine(CONFIG, datasets, use_csr=True)
    queries = [
        "MATCH (a:Person)-[:KNOWS]->(b:Person) RETURN a.id, b.id, b.age",
        # A target filter keeps whole chunks; the limit only stops the stream.
        "MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE b.age > 80 RETURN a.id, b.id",
        "MATCH (a:Person)-[:KNOWS*1..2]->(b:Person) RETURN a.id, b.id",
        # Edges to the five missing ids leave sources unmatched, emitted with nulls.
        "MATCH (a:Person) OPTIONAL MATCH (a)-[:KNOWS]->(b:Person) RETURN a.id, b.id",
    ]
    for query in queries:
        every = Counter(tuple(r.values()) for r in engine.execute(query).to_pylist())
        for limit in [1, 10, 5000]:
            limited = engine.execute(f"{query} LIMIT {limit}").to_pylist()
            assert len(limited) == min(limit, every.total()), query
            assert not Counter(tuple(r.values()) for r in limited) - every, query
    plan = physical_plan(engine, f"{queries[0]} LIMIT 10")
    assert "fetch=10" in plan.split("CsrExpandExec", 1)[1].split("\n", 1)[0], plan
