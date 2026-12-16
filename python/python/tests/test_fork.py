# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The lance-csr Authors

"""A forked child gets an error instead of waiting forever on the parent's runtime."""

import os
import warnings

import pyarrow as pa
import pytest
from lance_csr import CypherEngine, GraphConfig

pytestmark = pytest.mark.skipif(not hasattr(os, "fork"), reason="needs os.fork")


def test_queries_in_a_forked_child_raise():
    config = GraphConfig.builder().node_table("Person", "id").build()
    engine = CypherEngine(config, {"Person": pa.table({"id": [1, 2, 3]})})
    query = "MATCH (p:Person) RETURN p.id AS id"
    reader = engine.execute_batches(query)
    read, write = os.pipe()
    with warnings.catch_warnings():
        # Python and lance warn that forking with threads can deadlock: the point here.
        warnings.simplefilter("ignore")
        pid = os.fork()
    if pid == 0:
        os.close(read)
        outcomes = []
        for call in (lambda: engine.execute(query), reader.read_next_batch):
            try:
                call()
                outcomes.append("ran")
            except Exception as error:
                forked = "before it forked" in str(error)
                outcomes.append("forked" if forked else repr(error))
        os.write(write, ",".join(outcomes).encode())
        os._exit(0)
    os.close(write)
    with os.fdopen(read) as pipe:
        outcome = pipe.read()
    os.waitpid(pid, 0)
    assert outcome == "forked,forked"
    assert engine.execute(query).num_rows == 3
