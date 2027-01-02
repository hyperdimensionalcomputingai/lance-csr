# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The lance-csr Authors

"""Cooperative cancellation for Cypher and SQL streaming queries."""

from __future__ import annotations

import json
import subprocess
import sys
import textwrap
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import lance
import pyarrow as pa
import pytest
from lance_csr import CancellationToken, CypherEngine, GraphConfig, SqlEngine

CONFIG = GraphConfig.builder().node_table("Person", "id").build()
TABLES = {"Person": pa.table({"id": list(range(20_000))})}
CYPHER_SCAN = "MATCH (p:Person) RETURN p.id AS id"
SQL_SCAN = "SELECT id FROM Person"


@pytest.fixture(scope="module")
def cypher_engine():
    return CypherEngine(CONFIG, TABLES)


@pytest.fixture(scope="module")
def sql_engine():
    return SqlEngine(TABLES)


def test_token_repr_and_idempotent_cancel():
    token = CancellationToken()
    assert token.is_cancelled is False
    assert "False" in repr(token)
    token.cancel()
    token.cancel()
    assert token.is_cancelled is True
    assert "True" in repr(token)


@pytest.mark.parametrize("engine_kind", ["cypher", "sql"])
def test_precancelled_token_raises_before_reader(
    cypher_engine, sql_engine, engine_kind
):
    token = CancellationToken()
    token.cancel()
    engine = cypher_engine if engine_kind == "cypher" else sql_engine
    query = CYPHER_SCAN if engine_kind == "cypher" else SQL_SCAN
    with pytest.raises(RuntimeError, match="Query cancelled"):
        engine.execute_batches(query, cancel=token)
    assert engine.execute(
        "RETURN 1 AS n" if engine_kind == "cypher" else "SELECT 1 AS n"
    ).to_pylist() == [{"n": 1}]


@pytest.mark.parametrize("engine_kind", ["cypher", "sql"])
def test_expired_timeout_takes_precedence_over_precancel(
    cypher_engine, sql_engine, engine_kind
):
    token = CancellationToken()
    token.cancel()
    engine = cypher_engine if engine_kind == "cypher" else sql_engine
    query = CYPHER_SCAN if engine_kind == "cypher" else SQL_SCAN
    with pytest.raises(TimeoutError, match="Query timeout exceeded"):
        engine.execute_batches(query, timeout=0, cancel=token)


def test_cancel_before_first_output_and_between_batches(tmp_path):
    dataset = lance.write_dataset(
        TABLES["Person"], tmp_path / "people.lance", max_rows_per_file=4000
    )
    cypher = CypherEngine(CONFIG, {"Person": dataset})
    sql = SqlEngine({"Person": dataset})

    # Cancel before first output (both Cypher and SQL).
    for engine, query in [(cypher, CYPHER_SCAN), (sql, SQL_SCAN)]:
        token = CancellationToken()
        reader = engine.execute_batches(query, cancel=token)
        assert isinstance(reader, pa.RecordBatchReader)
        token.cancel()
        token.cancel()
        with pytest.raises(pa.ArrowInvalid, match="Query cancelled"):
            reader.read_next_batch()
        with pytest.raises(StopIteration):
            reader.read_next_batch()
        reader.close()

    # Cancel between batches after reading the first batch.
    for engine, query in [(cypher, CYPHER_SCAN), (sql, SQL_SCAN)]:
        token = CancellationToken()
        reader = engine.execute_batches(query, cancel=token)
        first = reader.read_next_batch()
        assert 0 < first.num_rows < 20_000
        token.cancel()
        with pytest.raises(pa.ArrowInvalid, match="Query cancelled"):
            reader.read_all()
        with pytest.raises(StopIteration):
            reader.read_next_batch()
        reader.close()

    assert cypher.execute("RETURN 7 AS n").to_pylist() == [{"n": 7}]
    assert sql.execute("SELECT 7 AS n").to_pylist() == [{"n": 7}]


def test_cancel_after_completion_and_repeat_with_timeout(cypher_engine, sql_engine):
    for engine, query in [(cypher_engine, CYPHER_SCAN), (sql_engine, SQL_SCAN)]:
        token = CancellationToken()
        reader = engine.execute_batches(query, timeout=10.0, cancel=token)
        table = reader.read_all()
        assert table.num_rows == 20_000
        token.cancel()
        token.cancel()
        assert token.is_cancelled is True
        with pytest.raises(StopIteration):
            reader.read_next_batch()
        reader.close()


def test_cancel_with_timeout_repeat_leaves_timeout_precedence(cypher_engine):
    token = CancellationToken()
    reader = cypher_engine.execute_batches(CYPHER_SCAN, timeout=0.05, cancel=token)
    time.sleep(0.1)
    token.cancel()
    token.cancel()
    with pytest.raises(pa.ArrowInvalid, match="Query timeout exceeded"):
        reader.read_next_batch()
    with pytest.raises(StopIteration):
        reader.read_next_batch()
    reader.close()


def test_concurrent_unrelated_query_finishes_successfully(cypher_engine):
    cancel_token = CancellationToken()
    started = threading.Event()

    def run_cancelled() -> str:
        reader = cypher_engine.execute_batches(
            "MATCH (a:Person), (b:Person) WHERE a.id + b.id > 0 RETURN count(*) AS n",
            cancel=cancel_token,
            timeout=10.0,
        )
        started.set()
        try:
            reader.read_all()
            return "finished"
        except pa.ArrowInvalid as exc:
            return str(exc)
        finally:
            reader.close()

    def run_unrelated() -> int:
        reader = cypher_engine.execute_batches(CYPHER_SCAN)
        try:
            return reader.read_all().num_rows
        finally:
            reader.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        cancelled_future = pool.submit(run_cancelled)
        assert started.wait(timeout=5.0)
        time.sleep(0.02)
        cancel_token.cancel()
        cancel_token.cancel()
        unrelated_future = pool.submit(run_unrelated)
        cancelled_result = cancelled_future.result(timeout=10.0)
        unrelated_rows = unrelated_future.result(timeout=10.0)

    assert "Query cancelled" in cancelled_result
    assert unrelated_rows == 20_000
    assert cypher_engine.execute("RETURN 42 AS n").to_pylist() == [{"n": 42}]


@pytest.mark.parametrize("engine_kind", ["cypher", "sql"])
@pytest.mark.parametrize("bad_cancel", [True, "token"])
def test_invalid_cancel_type_raises_type_error(
    cypher_engine, sql_engine, engine_kind, bad_cancel
):
    engine = cypher_engine if engine_kind == "cypher" else sql_engine
    query = CYPHER_SCAN if engine_kind == "cypher" else SQL_SCAN
    with pytest.raises(TypeError, match="cancel must be CancellationToken"):
        engine.execute_batches(query, cancel=bad_cancel)


def test_guarded_subprocess_large_scan_and_blocking_aggregation(tmp_path):
    script = textwrap.dedent(
        """
        import json
        import sys
        import threading
        import time
        from pathlib import Path

        import lance
        import pyarrow as pa
        from lance_csr import CancellationToken, CypherEngine, GraphConfig, SqlEngine

        base = Path(sys.argv[1])
        n_rows = 200_000
        table = pa.table(
            {"id": list(range(n_rows)), "grp": [i % 1000 for i in range(n_rows)]}
        )
        dataset = lance.write_dataset(
            table, base / "big.lance", max_rows_per_file=20_000
        )
        config = GraphConfig.builder().node_table("Item", "id").build()
        cypher = CypherEngine(config, {"Item": dataset})
        sql = SqlEngine({"Item": dataset})

        results = {}

        # 1. Synthetic large scan cancelled between batches from a second thread.
        scan_token = CancellationToken()
        reader = sql.execute_batches("SELECT id, grp FROM Item", cancel=scan_token)
        t0 = time.monotonic()
        try:
            first = reader.read_next_batch()
            assert 0 < first.num_rows < n_rows
            signaler = threading.Thread(target=scan_token.cancel)
            signaler.start()
            signaler.join()
            try:
                reader.read_all()
                results["scan_outcome"] = "completed"
            except pa.ArrowInvalid as exc:
                results["scan_outcome"] = str(exc)
        finally:
            reader.close()
        results["scan_elapsed_ms"] = round((time.monotonic() - t0) * 1000.0, 2)

        # 2. Blocking aggregation cancelled before first output from a second thread.
        agg_token = CancellationToken()
        reader = cypher.execute_batches(
            "MATCH (a:Item), (b:Item) "
            "WHERE a.id < 20000 AND b.id < 20000 AND a.id + b.id > 0 "
            "RETURN count(*) AS cnt",
            cancel=agg_token,
            timeout=10.0,
        )
        t1 = time.monotonic()
        timer = threading.Timer(0.02, agg_token.cancel)
        timer.start()
        try:
            try:
                reader.read_all()
                results["agg_outcome"] = "completed"
            except pa.ArrowInvalid as exc:
                results["agg_outcome"] = str(exc)
        finally:
            timer.cancel()
            reader.close()
        results["agg_elapsed_ms"] = round((time.monotonic() - t1) * 1000.0, 2)

        # 3. Engine remains usable afterwards.
        results["reuse_cypher"] = cypher.execute("RETURN 9 AS n").to_pylist()[0]["n"]
        results["reuse_sql"] = (
            sql.execute("SELECT count(*) AS c FROM Item").to_pylist()[0]["c"]
        )
        print(json.dumps(results))
        """
    )
    proc = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path)],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert proc.returncode == 0, f"stdout={proc.stdout}\nstderr={proc.stderr}"
    data = json.loads(proc.stdout.strip().splitlines()[-1])
    assert "Query cancelled" in data["scan_outcome"]
    assert "Query cancelled" in data["agg_outcome"]
    assert data["reuse_cypher"] == 9
    assert data["reuse_sql"] == 200_000
    assert data["scan_elapsed_ms"] < 10_000
    assert data["agg_elapsed_ms"] < 10_000
