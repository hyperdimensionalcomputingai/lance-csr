# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""Late text reads on a repeated selective fixed-length chain."""

from collections import Counter

import lance
import pyarrow as pa
import pytest
from lance_csr import CypherEngine, GraphConfig


@pytest.mark.parametrize("lazy", [False, True])
@pytest.mark.parametrize("degree,width", [(8, 512), (8, 32), (1, 512)])
def test_filtered_lookup(tmp_path, lazy, degree, width):
    config = (
        GraphConfig.builder()
        .node_table("N", "id")
        .rel_table("R", "N", "N", "src", "dst")
        .rel_table("S", "N", "N", "src", "dst")
        .build()
    )
    n = 5000
    note = [None if i % 19 == 0 else str(i).ljust(width) for i in range(n)]
    other = [str(i).rjust(width, "x") for i in range(n)]
    tables = {
        "N": pa.table({"id": range(n), "rank": range(n), "note": note, "other": other}),
        "R": pa.table({"src": [0] * (n + 1), "dst": [*range(n), 0]}),
        "S": pa.table(
            {
                "src": [i for i in range(n) for _ in range(degree)],
                "dst": [(i + j) % n for i in range(n) for j in range(degree)],
            }
        ),
    }
    if lazy:
        tables = {
            k: lance.write_dataset(table, tmp_path / k) for k, table in tables.items()
        }
    engine = CypherEngine(config, tables, use_csr=True)
    query = (
        "MATCH (a:N)-[:R]->(b:N)-[:S]->(c:N) "
        "WHERE a.id = 0 AND c.rank < $cut "
        "RETURN b.other AS extra, b.note AS value, c.id AS dest"
    )

    def deferred(cut):
        plan = engine.explain(query, {"cut": cut}, analyze=True)
        return "NodeLookupExec: key=b__id" in plan

    def rows(cut):
        table = engine.execute(query, {"cut": cut})
        return Counter(zip(*(col.to_pylist() for col in table.columns)))

    expected = Counter(
        (other[i], note[i], (i + j) % n)
        for i in [*range(n), 0]
        for j in range(degree)
        if (i + j) % n < 10
    )
    # A dense result must stay eager even after the first full execution.
    assert not deferred(n)
    assert not deferred(n)
    assert rows(10) == expected
    assert deferred(10) == (degree == 8 and width == 512)
    assert rows(10) == expected
    # A different binding of the same template must not inherit the decision.
    assert not deferred(n)
    assert engine.execute(query, {"cut": n}).num_rows == (n + 1) * degree
