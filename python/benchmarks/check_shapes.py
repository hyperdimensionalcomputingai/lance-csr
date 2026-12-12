# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The lance-csr Authors

"""Opt-in scheduled correctness suite and single-seed replay."""

import argparse
import json
import os
import platform
import random
import shutil
import subprocess
import time
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory

import pyarrow as pa
import shapes
from lance_csr import CypherEngine, GraphConfig, __version__
from shape_reference import cross_check


def multigraph(seed, record):
    """Enumerate distinct physical occurrences, including parallel self-loops."""
    rng = random.Random(seed)
    pairs = [(0, 1), (0, 1), (2, 2), (3, 99)] + [
        (rng.randrange(6), rng.randrange(6)) for _ in range(12)
    ]
    values = [None] + [rng.randrange(10) for _ in range(5)]
    data = {
        "P": pa.table({"id": list(range(6)), "value": values}),
        "C": pa.table({"id": [0, 1], "value": [100, 101]}),
        "R": pa.table({"src": [x for x, y in pairs], "dst": [y for x, y in pairs]}),
        "L": pa.table({"src": [0, 1], "dst": [0, 1]}),
    }
    config = (
        GraphConfig.builder()
        .node_table("P", "id")
        .node_table("C", "id")
        .rel_table("R", "P", "P", "src", "dst")
        .rel_table("L", "P", "C", "src", "dst")
        .build()
    )
    expected = [
        (a, b, values[a])
        for i, (a, b) in enumerate(pairs)
        for j, edge in enumerate(pairs)
        if i != j and b < 6 and edge == (a, b)
    ]
    match = "MATCH p = (a:P)-[:R]->(b:P)<-[:R]-(a) "
    projection = "RETURN a.id AS src,b.id AS dst,a.value AS val"
    for csr in (True, False):
        engine = CypherEngine(config, data, use_csr=csr)
        for name, query, rows in [
            ("unread", match + projection, expected),
            ("length", match + "WHERE length(p)=2 " + projection, expected),
            (
                "overlap",
                "MATCH (a:P)-[:L]->(b:C) RETURN a.value AS x,b.value AS y",
                [(None, 100), (values[1], 101)],
            ),
        ]:
            result = dict(
                name=name,
                mode="memory",
                csr=csr,
                cypher=query,
                params={},
                reference="Python enumeration by edge occurrence and label",
                status="PASS",
            )
            try:
                shapes.check_rows(engine.execute(query), rows)
            except Exception as exc:
                result.update(
                    status="FAIL",
                    error=repr(exc),
                    fixture={k: v.to_pylist() for k, v in data.items()},
                )
            record(result, engine)


def run(output, size, seed, versions):
    tag = f"{size}-{seed}"
    failed = False

    def record(result, engine):
        nonlocal failed
        entry = dict(size=size, seed=seed, **result)
        if result["status"] == "FAIL":
            failed = True
            entry.update(versions)
            if engine is not None:
                try:
                    entry["plan"] = engine.explain(result["cypher"], result["params"])
                except Exception as exc:
                    entry["plan_error"] = repr(exc)
            path = (
                output / f"{tag}-{result['name']}-{result['mode']}-{result['csr']}.json"
            )
            path.write_text(json.dumps(entry, indent=2))
            print(f"FAIL {path}", flush=True)
        with (output / "cases.jsonl").open("a") as f:
            f.write(json.dumps(entry) + "\n")

    try:
        if size == "multigraph":
            multigraph(seed, record)
        else:
            with TemporaryDirectory() as directory:
                root = Path(directory)
                meta = shapes.generate(root, size, seed)
                (output / f"{tag}-fixture.json").write_text(json.dumps(meta, indent=2))
                try:
                    cross_check(root, meta, record)
                except Exception:
                    shutil.make_archive(str(output / f"{tag}-data"), "zip", root)
                    raise
    except Exception as exc:
        failed = True
        print(tag, repr(exc), flush=True)
        (output / f"{tag}-failure.json").write_text(
            json.dumps(
                dict(size=size, seed=seed, error=repr(exc), **versions), indent=2
            )
        )
    return failed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--size", choices=["weekly", *shapes.SIZES, "multigraph"], default="weekly"
    )
    parser.add_argument("--seed", type=int, default=0)
    parser.add_argument("--output", type=Path, default=Path("shape-results"))
    args = parser.parse_args()
    args.output.mkdir(exist_ok=True, parents=True)
    (args.output / "cases.jsonl").write_text("")
    versions = {
        "python": platform.python_version(),
        "ladybug": version("ladybug"),
        "lance": version("pylance"),
        "arrow": pa.__version__,
        "lance_csr": __version__,
        "commit": os.getenv("GITHUB_SHA")
        or subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
    }
    jobs = [(args.size, args.seed)]
    if args.size == "weekly":
        jobs = (
            [("tiny", i) for i in range(3)]
            + [("small", 0)]
            + [("multigraph", i) for i in range(100)]
        )
    start = time.monotonic()
    failures = [
        (size, seed) for size, seed in jobs if run(args.output, size, seed, versions)
    ]
    summary = dict(
        **versions, seconds=time.monotonic() - start, jobs=len(jobs), failures=failures
    )
    print(summary)
    (args.output / "summary.json").write_text(json.dumps(summary, indent=2))
    if failures:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
