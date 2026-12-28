# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The lance-csr Authors

"""The shape benchmark's phrasings agree and reach the operators they measure."""

import importlib.util
import json
from pathlib import Path

import pytest

_path = Path(__file__).resolve().parents[2] / "benchmarks" / "shapes.py"
if not _path.exists():
    # The wheel tests run a copy of this folder outside the source tree.
    pytest.skip("needs python/benchmarks/shapes.py", allow_module_level=True)
_spec = importlib.util.spec_from_file_location("shapes", _path)
assert _spec and _spec.loader
shapes = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(shapes)


@pytest.fixture(scope="module")
def graph(tmp_path_factory):
    out = tmp_path_factory.mktemp("shapes")
    shapes.generate(out, "tiny", seed=0)
    return out


@pytest.mark.parametrize("mode", ["memory", "lazy"])
def test_every_query_runs_and_phrasings_agree(graph, mode):
    meta = json.loads((graph / "meta.json").read_text())
    results = {
        spec["name"]: shapes.child(graph, mode, spec["name"], timed=False)
        for group in shapes.groups(meta)
        for spec in group["queries"]
    }
    assert shapes.check(meta, results) == []
    # Each phrasing group answers something, so agreement is not vacuous.
    assert results["named_end_where"]["answer"] > 0
    assert results["hop_cheap_first"]["answer"] > 0
    assert results["tri_cheap_first"]["answer"] > 0
    assert results["chain_cheap_first"]["answer"] > 0
    assert results["extend_literal"]["rows"] > 0
    assert results["deg_match"]["rows"] > 0
    assert results["deg_optional"]["rows"] > 0
    assert results["deg_chained_opt"]["rows"] > 0
    assert results["cycle_10"]["answer"] == shapes.TRIANGLES
    assert results["both_hubs_10"]["answer"] == shapes.RING_PATHS
    assert results["predicate_100"]["answer"] == shapes.TRIANGLES

    # Every key divisible by the document count has one citation in each source table.
    per_pair = len(range(0, meta["accounts"], meta["citation_documents"]))
    assert (
        results["citation_pairs"]["rows"]
        == results["citation_union"]["rows"]
        == 2 * per_pair
    )

    engine = shapes.engine_for(graph, "account", mode, False)
    specs_by_name = {
        spec["name"]: spec for group in shapes.groups(meta) for spec in group["queries"]
    }
    for name in (
        "sparse_node_01pct",
        "sparse_rel_01pct",
        "hist_factorizable",
        "hist_rel_lt",
    ):
        table = shapes.execute_checked(engine, specs_by_name[name])
        assert table.column(0)[0].as_py() > 0

    # Both type(r) phrasings can agree on the same wrong label. Get the labels from
    # the individual edge tables and compare the full rows, including duplicates.
    reference = " UNION ALL ".join(
        f"MATCH (a:Account)-[:{kind}]->(b:Account) WHERE a.rank < 200 "
        f"RETURN a.id, b.id, '{kind}' AS kind"
        for kind in ("T", "S")
    )
    expected = engine.execute(reference)
    assert set(expected.column("kind").to_pylist()) == {"T", "S"}
    assert results["hop_type_untyped"]["answer"] == shapes.answer(
        expected, {"count": False}
    )


def test_generation_is_deterministic(tmp_path):
    first = shapes.generate(tmp_path / "a", "tiny", seed=3)
    second = shapes.generate(tmp_path / "b", "tiny", seed=3)
    assert first == second


@pytest.mark.parametrize(
    ("size", "historical"), [("tiny", 73), ("small", 83), ("large", 83)]
)
def test_shape_inventory(graph, size, historical):
    meta = json.loads((graph / "meta.json").read_text())
    levels = shapes.SIZES[size]["levels"]
    meta.update(levels=levels, ring={str(d): {"target": 0} for d in levels})
    specs = [s for g in shapes.groups(meta) for s in g["queries"]]
    assert len(specs) == historical + 24
    assert sum(s.get("timed", True) for s in specs) == historical + 12
    del meta["multigraph"]
    old = [s for g in shapes.groups(meta) for s in g["queries"]]
    assert specs[:historical] == old
