# Shape correctness and timing

All commands below run from `python/` after `make install`. The shape suite uses
generated data. The two LDBC suites are independent.

| When | Data and cases | Purpose |
| --- | --- | --- |
| Regular pytest and relevant PRs | Fast equivalence checks plus all 97 tiny shapes at seed 0, memory and lazy | Catch common planning and execution regressions without timing or LadybugDB |
| On-demand timing | 83 historical small or large shapes and 12 additional shapes | Compare release wheels with the existing runner |
| Wednesday 05:17 UTC | 97 tiny shapes at seeds 0, 1 and 2, 107 small shapes at seed 0, both modes, plus 100 multigraph seeds | Compare full projections with LadybugDB and enumerate edge occurrences independently |
| Manual dispatch | Weekly run or one size and seed, including large | Replay a failure or expand coverage |

## Fast checks

```sh
uv run --no-sync pytest -q python/tests/test_query_equivalence.py python/tests/test_shape_benchmark.py
```

The regular tests use the existing Linux job. Wheel checks omit the benchmark
module when its source is absent. The additional timed groups are shortest paths,
correlated subqueries, compound traversals and path materialization. Each has
three cases. All 24 additions have known answers. The other 12 exercise path
liveness, edge identity, nullable matches and multi-pair citations. Time these
only by explicitly selecting their groups with
`--group liveness --group identity --group nullable --group pair_projection`.
Regenerate fixtures to enable the new cases. See [the comparison procedure](../../CONTRIBUTING.md)
for timing. The reference database never runs inside a timed child.

## Replay and weekly checks

```sh
uv run --no-sync pytest -q benchmarks/test_shape_reference.py
uv run --no-sync --with-requirements benchmarks/reference-requirements.txt \
  python benchmarks/check_shapes.py --size tiny --seed 2 --output /tmp/shape-replay
```

Use `--size multigraph --seed 17` for a single independently enumerated graph.
Omit size and seed for the weekly run. Use a fresh output directory per run.
The GitHub Actions workflow **Weekly shape correctness** offers the same choices.
The weekly suite processes every seed before exiting unsuccessfully if any failed.

Download the `shape-results` artefact. Read `summary.json` for versions, commit,
elapsed suite time and failed seeds. Each line in `cases.jsonl` records one
case and execution mode. For mismatches, open the matching JSON file for
the queries, settings, parameters, plan and sample row differences. Shape
failures include a zipped Lance fixture and generation metadata. Small random
multigraph failures include the tables inline. A setup failure can occur before
a query or plan exists. Check the seed's failure JSON and job log in that case.
Use the GitHub Actions job duration for total CI time including the build.

## What the reference checks

LadybugDB 0.24.1 loads each of the four graph schemas separately from the same
Arrow tables. All physical edge rows survive. A mapping is mandatory for each
case. The reference runs once per shape and seed and serves both storage modes.
The checker compares complete projected values by position, including nested
lists, nulls and repeated rows. It compares Arrow schemas between Lance-CSR modes.
For unordered limits it checks membership and multiplicity in the full candidate
set. For top-k it also checks the ordered key prefix, allowing ties.

LadybugDB defaults to walks. The probes verify nine walks and six trails on three
parallel edges, reuse across separate MATCH clauses, recursive TRAIL, zero hops,
reverse reachability and diamond multiplicity. Fixed paths use is_trail or distinct
relationship identities where reuse is possible. The split-cycle reference enumerates
the two possible segment boundaries. For the triangle query, closing by endpoint
key preserves parallel edges that a direct intersection can collapse. Ring predicates
count distinct starts because each start has exactly one first edge. Citation
queries use separate physical relationship types and UNION ALL. Each source has
one citation, so collecting its document key implements the projected list.
