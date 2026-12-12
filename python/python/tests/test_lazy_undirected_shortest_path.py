# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The lance-csr Authors

"""Regression tests for undirected shortestPath over Lance edge scans."""

from pathlib import Path

import lance
import pyarrow as pa
import pytest
from lance_csr import CypherEngine, GraphConfig


def _engine(
    tmp_path: Path,
    edges: list[tuple[int, int]],
    *,
    lazy: bool,
    use_csr: bool,
) -> CypherEngine:
    config = (
        GraphConfig.builder()
        .node_table("P", "id")
        .rel_table("R", "P", "P", "src", "dst")
        .build()
    )
    tables = {
        "P": pa.table({"id": sorted({v for pair in edges for v in pair})}),
        "R": pa.table(
            {
                "src": [src for src, _ in edges],
                "dst": [dst for _, dst in edges],
            }
        ),
    }
    data = (
        {k: lance.write_dataset(v, tmp_path / k) for k, v in tables.items()}
        if lazy
        else tables
    )
    return CypherEngine(config, data, use_csr=use_csr)


@pytest.mark.parametrize("lazy", [False, True], ids=["memory", "lance"])
@pytest.mark.parametrize("use_csr", [False, True], ids=["scan", "csr"])
@pytest.mark.parametrize("function", ["shortestPath", "allShortestPaths"])
@pytest.mark.parametrize(
    "edges",
    [[(2, 1)], [(2, 1), (1, 3), (1, 4), (3, 2)]],
    ids=["reverse-only", "alternative-route"],
)
def test_undirected_reverse_edge(
    tmp_path: Path,
    lazy: bool,
    use_csr: bool,
    function: str,
    edges: list[tuple[int, int]],
) -> None:
    engine = _engine(tmp_path, edges, lazy=lazy, use_csr=use_csr)
    len_query = (
        "MATCH (b:P {id: 1}), (c:P {id: 2}) "
        f"MATCH p = {function}((b)-[:R*1..3]-(c)) "
        "RETURN length(p) AS n"
    )
    assert engine.execute(len_query, timeout=1.0).to_pylist() == [{"n": 1}]

    nodes_query = (
        "MATCH (b:P {id: 1}), (c:P {id: 2}) "
        f"MATCH p = {function}((b)-[:R*1..3]-(c)) "
        "RETURN length(p) AS n, nodes(p) AS ids"
    )
    assert engine.execute(nodes_query, timeout=1.0).to_pylist() == [
        {"n": 1, "ids": [1, 2]}
    ]


@pytest.mark.parametrize("lazy", [False, True], ids=["memory", "lance"])
@pytest.mark.parametrize("use_csr", [False, True], ids=["scan", "csr"])
def test_directed_semantics_parallel_edges_and_self_loops(
    tmp_path: Path,
    lazy: bool,
    use_csr: bool,
) -> None:
    # Single edge 2 -> 1: incoming succeeds, outgoing returns no rows.
    single = _engine(tmp_path / "single", [(2, 1)], lazy=lazy, use_csr=use_csr)
    incoming = (
        "MATCH (b:P {id: 1}), (c:P {id: 2}) "
        "MATCH p = shortestPath((b)<-[:R*1..3]-(c)) "
        "RETURN length(p) AS n, nodes(p) AS ids"
    )
    outgoing = (
        "MATCH (b:P {id: 1}), (c:P {id: 2}) "
        "MATCH p = shortestPath((b)-[:R*1..3]->(c)) "
        "RETURN length(p) AS n"
    )
    assert single.execute(incoming, timeout=1.0).to_pylist() == [
        {"n": 1, "ids": [1, 2]}
    ]
    assert single.execute(outgoing, timeout=1.0).to_pylist() == []

    # Two parallel reverse edges 2 -> 1: allShortestPaths keeps multiplicity 2.
    parallel = _engine(
        tmp_path / "parallel", [(2, 1), (2, 1)], lazy=lazy, use_csr=use_csr
    )
    all_parallel = (
        "MATCH (b:P {id: 1}), (c:P {id: 2}) "
        "MATCH p = allShortestPaths((b)-[:R*1..3]-(c)) "
        "RETURN length(p) AS n, nodes(p) AS ids"
    )
    one_parallel = (
        "MATCH (b:P {id: 1}), (c:P {id: 2}) "
        "MATCH p = shortestPath((b)-[:R*1..3]-(c)) "
        "RETURN length(p) AS n, nodes(p) AS ids"
    )
    assert parallel.execute(all_parallel, timeout=1.0).to_pylist() == [
        {"n": 1, "ids": [1, 2]},
        {"n": 1, "ids": [1, 2]},
    ]
    assert parallel.execute(one_parallel, timeout=1.0).to_pylist() == [
        {"n": 1, "ids": [1, 2]}
    ]

    # Self-loop 1 -> 1 alongside 2 -> 1: self-loops do not break or duplicate matches,
    # and source == target has distance 0 (empty for *1..3, length 0 for *0..3).
    self_loop = _engine(tmp_path / "loop", [(1, 1), (2, 1)], lazy=lazy, use_csr=use_csr)
    loop_zero = (
        "MATCH (b:P {id: 1}), (c:P {id: 1}) "
        "MATCH p = allShortestPaths((b)-[:R*0..3]-(c)) "
        "RETURN length(p) AS n, nodes(p) AS ids"
    )
    loop_one = (
        "MATCH (b:P {id: 1}), (c:P {id: 1}) "
        "MATCH p = allShortestPaths((b)-[:R*1..3]-(c)) "
        "RETURN length(p) AS n, nodes(p) AS ids"
    )
    loop_to_two = (
        "MATCH (b:P {id: 1}), (c:P {id: 2}) "
        "MATCH p = allShortestPaths((b)-[:R*1..3]-(c)) "
        "RETURN length(p) AS n, nodes(p) AS ids"
    )
    assert self_loop.execute(loop_zero, timeout=1.0).to_pylist() == [
        {"n": 0, "ids": [1]}
    ]
    assert self_loop.execute(loop_one, timeout=1.0).to_pylist() == []
    assert self_loop.execute(loop_to_two, timeout=1.0).to_pylist() == [
        {"n": 1, "ids": [1, 2]}
    ]


def test_undirected_lance_edge_scan_runs_once(tmp_path: Path) -> None:
    edges = [(2, 1), (1, 3), (1, 4), (3, 2)]
    engine = _engine(tmp_path, edges, lazy=True, use_csr=False)
    query = (
        "MATCH (b:P {id: 1}), (c:P {id: 2}) "
        "MATCH p = allShortestPaths((b)-[:R*1..3]-(c)) "
        "RETURN length(p) AS n"
    )
    plan = engine.explain(query, analyze=True)
    # Exactly one edge scan executes for the undirected shortest path (4 rows, not 8).
    assert "ShortestPathExec" in plan
    assert "output_rows=4" in plan
