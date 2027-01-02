# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The Lance Authors

"""SqlEngine with a graph: GRAPH_TABLE on the CSR, parameters, Lance pushdown."""

import time

import lance
import pyarrow as pa
import pytest
from lance_csr import CypherEngine, GraphConfig, SqlEngine

PEOPLE = pa.table(
    {
        "id": [1, 2, 3, 4],
        "name": ["Alice", "Bob", "Carol", "Dan"],
        "age": [28, 34, 29, 42],
    }
)
KNOWS = pa.table({"src_id": [1, 1, 2, 3, 4], "dst_id": [2, 3, 3, 4, 1]})

CONFIG = (
    GraphConfig.builder()
    .node_table("Person", "id")
    .rel_table("KNOWS", "Person", "Person", "src_id", "dst_id")
    .build()
)

FRIENDS_OF_FRIENDS = """
    SELECT g.a, g.c, p.age
    FROM GRAPH_TABLE (
        MATCH (a:Person)-[:KNOWS]->(b:Person)-[:KNOWS]->(c:Person)
        WHERE a.age < $max_age
        COLUMNS (a.name AS a, c.name AS c, c.id AS c_id)
    ) g
    JOIN person p ON p.id = g.c_id
    WHERE p.age > $min_age
    ORDER BY g.a, g.c
"""


@pytest.fixture(params=["arrow", "lance"])
def datasets(request, tmp_path):
    tables = {"Person": PEOPLE, "KNOWS": KNOWS}
    if request.param == "arrow":
        return tables
    return {
        name: lance.write_dataset(table, tmp_path / f"{name}.lance")
        for name, table in tables.items()
    }


@pytest.mark.parametrize("use_csr", [True, False])
def test_explain_analyze_runs_the_query(datasets, use_csr):
    engine = SqlEngine(datasets, CONFIG, use_csr=use_csr)
    params = {"max_age": 40, "min_age": 28}
    plan = engine.explain(FRIENDS_OF_FRIENDS, params, analyze=True)
    assert "== Physical Plan with Metrics ==" in plan
    assert "output_rows=" in plan
    assert ("CsrExpandExec" in plan) == use_csr
    assert "output_rows=" not in engine.explain(FRIENDS_OF_FRIENDS, params)


@pytest.mark.parametrize("use_csr", [True, False])
def test_graph_table_with_parameters(datasets, use_csr):
    engine = SqlEngine(datasets, CONFIG, use_csr=use_csr)
    result = engine.execute(FRIENDS_OF_FRIENDS, {"max_age": 40, "MIN_AGE": 28})
    assert result.to_pylist() == [
        {"a": "Alice", "c": "Carol", "age": 29},
        {"a": "Alice", "c": "Dan", "age": 42},
        {"a": "Bob", "c": "Dan", "age": 42},
    ]
    # The cached template binds new values.
    result = engine.execute(FRIENDS_OF_FRIENDS, {"max_age": 30, "min_age": 0})
    assert [(r["a"], r["c"]) for r in result.to_pylist()] == [
        ("Alice", "Carol"),
        ("Alice", "Dan"),
        ("Carol", "Alice"),
    ]
    plan = engine.explain(FRIENDS_OF_FRIENDS, {"max_age": 30, "min_age": 0})
    assert ("CsrExpandExec" in plan) == use_csr


def test_use_csr_warns_about_a_relationship_type_without_a_csr(tmp_path, recwarn):
    knows = lance.write_dataset(KNOWS, tmp_path / "KNOWS.lance")
    engine = SqlEngine({"Person": PEOPLE, "KNOWS": knows}, CONFIG, use_csr=True)
    SqlEngine(
        {"Person": PEOPLE, "KNOWS": pa.table({"src_id": ["1"], "dst_id": ["2"]})},
        CONFIG,
    )
    assert not [w for w in recwarn if issubclass(w.category, RuntimeWarning)]

    strings = pa.table({"src_id": ["1"], "dst_id": ["2"]})
    lance.write_dataset(strings, tmp_path / "KNOWS.lance", mode="overwrite")
    with pytest.warns(RuntimeWarning, match="KNOWS has no CSR index"):
        engine.checkout_latest()
    with pytest.warns(RuntimeWarning, match=r"endpoints src_id: Utf8, dst_id: Utf8"):
        SqlEngine({"Person": PEOPLE, "KNOWS": strings}, CONFIG, use_csr=True)


def test_from_engine_shares_the_snapshot(datasets):
    cypher = CypherEngine(CONFIG, datasets, use_csr=True)
    engine = SqlEngine.from_engine(cypher)
    result = engine.execute(
        "SELECT count(*) AS n FROM graph_table("
        "'MATCH (a:Person)-[:KNOWS]->(b:Person) WHERE b.name = $name RETURN a.id')",
        {"name": "Carol"},
    )
    assert result.to_pylist() == [{"n": 2}]
    assert cypher.csr_stats()["KNOWS"]["edges"] == 5
    engine.checkout_latest()


def test_container_parameters_inside_graph_table(datasets):
    engine = SqlEngine(datasets, CONFIG)
    result = engine.execute(
        "SELECT * FROM GRAPH_TABLE (MATCH (a:Person) WHERE a.id IN $ids "
        "COLUMNS (a.name AS name)) ORDER BY name",
        {"ids": [3, 1]},
    )
    assert result.to_pylist() == [{"name": "Alice"}, {"name": "Carol"}]


def test_plain_sql_pushes_filters_into_lance(tmp_path):
    datasets = {
        "Person": lance.write_dataset(PEOPLE, tmp_path / "person.lance"),
        "KNOWS": lance.write_dataset(KNOWS, tmp_path / "knows.lance"),
    }
    query = "SELECT name FROM person WHERE age > $age ORDER BY name"
    for engine in (SqlEngine(datasets), SqlEngine(datasets, CONFIG)):
        result = engine.execute(query, {"age": 30})
        assert result.to_pylist() == [{"name": "Bob"}, {"name": "Dan"}]
        assert "full_filter=age > Int64(30)" in engine.explain(query, {"age": 30})


@pytest.mark.parametrize(
    "query",
    [
        "CREATE TABLE t AS SELECT 1",
        "INSERT INTO person VALUES (9, 'Eve', 1)",
        "SET datafusion.execution.batch_size = 1",
        "SELECT * FROM GRAPH_TABLE (MATCH (a:Person))",
        "SELECT * FROM person WHERE age > $missing",
    ],
)
def test_rejects_writes_bad_graph_tables_and_missing_values(query):
    engine = SqlEngine({"Person": PEOPLE, "KNOWS": KNOWS}, CONFIG)
    with pytest.raises(ValueError):
        engine.execute(query)


def test_graph_table_needs_a_config():
    engine = SqlEngine({"Person": PEOPLE})
    with pytest.raises(ValueError, match="GRAPH_TABLE needs a graph"):
        engine.execute("SELECT * FROM GRAPH_TABLE (MATCH (a:Person) COLUMNS (a.id))")
    with pytest.raises(ValueError, match="use_csr requires a config"):
        SqlEngine({"Person": PEOPLE}, use_csr=True)


def test_timeout():
    engine = SqlEngine({"Person": PEOPLE, "KNOWS": KNOWS}, CONFIG, use_csr=True)
    with pytest.raises(TimeoutError):
        engine.execute(FRIENDS_OF_FRIENDS, {"max_age": 40, "min_age": 0}, timeout=0)
    # Nested-loop joins (no equality to hash on) check the deadline while they run.
    big = pa.table({"x": list(range(2000))})
    slow = SqlEngine({"a": big, "b": big, "c": big})
    started = time.monotonic()
    with pytest.raises(TimeoutError):
        slow.execute(
            "SELECT count(*) FROM a JOIN b ON a.x < b.x JOIN c ON b.x < c.x",
            timeout=0.2,
        )
    assert time.monotonic() - started < 5
    with pytest.raises(ValueError):
        engine.execute("SELECT 1", timeout=-1)
    assert engine.execute("SELECT 1 AS n", timeout=5).to_pylist() == [{"n": 1}]


def test_execute_batches_streams_and_stops_early(tmp_path):
    big = pa.table({"id": list(range(20_000)), "val": list(range(20_000))})
    ds = lance.write_dataset(big, tmp_path / "big.lance")
    engine = SqlEngine({"big": ds})

    reader = engine.execute_batches("SELECT id, val FROM big")
    assert isinstance(reader, pa.RecordBatchReader)
    assert reader.schema.names == ["id", "val"]
    table = reader.read_all()
    assert table.num_rows == 20_000

    # Stopping early closes the reader without reading the rest.
    with engine.execute_batches("SELECT id FROM big") as early:
        first = early.read_next_batch()
        assert 0 < first.num_rows < 20_000

    # Read-only checks run before returning a reader.
    with pytest.raises(ValueError):
        engine.execute_batches("CREATE TABLE t AS SELECT 1")


def test_execute_batches_with_graph_table_params_and_timeout(datasets):
    engine = SqlEngine(datasets, CONFIG, use_csr=True)
    reader = engine.execute_batches(
        FRIENDS_OF_FRIENDS, {"max_age": 40, "MIN_AGE": 28}, timeout=5
    )
    assert reader.read_all().to_pylist() == [
        {"a": "Alice", "c": "Carol", "age": 29},
        {"a": "Alice", "c": "Dan", "age": 42},
        {"a": "Bob", "c": "Dan", "age": 42},
    ]
    with pytest.raises(TimeoutError):
        engine.execute_batches(
            FRIENDS_OF_FRIENDS, {"max_age": 40, "min_age": 0}, timeout=0
        )
    with pytest.raises(ValueError):
        engine.execute_batches("SELECT 1", timeout=-1)

    # A deadline expiring while iterating stops the stream and raises ArrowInvalid.
    big = pa.table({"x": list(range(2000))})
    slow = SqlEngine({"a": big, "b": big, "c": big})
    started = time.monotonic()
    with pytest.raises((TimeoutError, pa.ArrowInvalid), match="Query timeout exceeded"):
        with slow.execute_batches(
            "SELECT a.x FROM a JOIN b ON a.x < b.x JOIN c ON b.x < c.x",
            timeout=0.2,
        ) as timed:
            for _ in timed:
                pass
    assert time.monotonic() - started < 5


TOKEN_DOCS = pa.table(
    {
        "id": list(range(16)),
        "text": pa.array(
            [
                "archive",
                "the archive room",
                "archived",
                "rearchive",
                "Archive",
                "ARCHIVE",
                "archive,archive!",
                "foo/archive-bar",
                "café archive naïve",
                "café",
                "日本語 archive",
                "日本語",
                "",
                "   ",
                ".,;:",
                None,
            ],
            type=pa.string(),
        ),
    }
)


@pytest.fixture(scope="module")
def token_sources(tmp_path_factory):
    root = tmp_path_factory.mktemp("contains_tokens")
    unindexed = lance.write_dataset(TOKEN_DOCS, root / "unindexed.lance")
    indexed = lance.write_dataset(TOKEN_DOCS, root / "indexed.lance")
    indexed.create_scalar_index(
        "text", index_type="INVERTED", max_token_length=None, stem=False
    )
    return {
        "arrow": TOKEN_DOCS,
        "lance_unindexed": unindexed,
        "lance_indexed": indexed,
    }


@pytest.mark.parametrize(
    "query_term",
    [
        "archive",
        "Archive",
        "café",
        "日本語",
        "archive café",
        "archive archive",
        "the",
        "",
        "   ",
        None,
    ],
)
def test_contains_tokens_matches_lance_sql_reference(token_sources, query_term):
    ref_ds = token_sources["lance_unindexed"]
    if query_term is None:
        ref_sql = "SELECT id FROM dataset WHERE contains_tokens(text, NULL) ORDER BY id"
        sql_literal = (
            "SELECT id FROM documents WHERE contains_tokens(text, NULL) ORDER BY id"
        )
        cnt_literal = (
            "SELECT count(*) AS cnt FROM documents WHERE contains_tokens(text, NULL)"
        )
    else:
        escaped = query_term.replace("'", "''")
        ref_sql = (
            "SELECT id FROM dataset "
            f"WHERE contains_tokens(text, '{escaped}') ORDER BY id"
        )
        sql_literal = (
            "SELECT id FROM documents "
            f"WHERE contains_tokens(text, '{escaped}') ORDER BY id"
        )
        cnt_literal = (
            "SELECT count(*) AS cnt FROM documents "
            f"WHERE contains_tokens(text, '{escaped}')"
        )

    expected_ids = (
        ref_ds.sql(ref_sql)
        .build()
        .to_stream_reader()
        .read_all()
        .column("id")
        .to_pylist()
    )
    param_sql = "SELECT id FROM documents WHERE contains_tokens(text, $q) ORDER BY id"

    for mode, source in token_sources.items():
        engine = SqlEngine({"documents": source})
        got_literal = engine.execute(sql_literal).column("id").to_pylist()
        assert got_literal == expected_ids, f"mode={mode} literal term={query_term!r}"

        got_count = engine.execute(cnt_literal).column("cnt").to_pylist()
        assert got_count == [len(expected_ids)], (
            f"mode={mode} count term={query_term!r}"
        )

        got_param = (
            engine.execute(param_sql, {"q": query_term}).column("id").to_pylist()
        )
        assert got_param == expected_ids, f"mode={mode} param term={query_term!r}"

        with engine.execute_batches(param_sql, {"q": query_term}) as reader:
            got_stream = reader.read_all().column("id").to_pylist()
        assert got_stream == expected_ids, f"mode={mode} stream term={query_term!r}"


def test_contains_tokens_repeated_params_explain_and_read_only(token_sources):
    param_sql = "SELECT id FROM documents WHERE contains_tokens(text, $q) ORDER BY id"
    for mode, source in token_sources.items():
        engine = SqlEngine({"documents": source})
        # Repeated calls reuse the cached plan template with different bound values.
        assert engine.execute(param_sql, {"q": "archive"}).column("id").to_pylist() == [
            0,
            1,
            6,
            7,
            8,
            10,
        ]
        assert engine.execute(param_sql, {"q": "Archive"}).column("id").to_pylist() == [
            4
        ]
        assert engine.execute(param_sql, {"q": "café"}).column("id").to_pylist() == [
            8,
            9,
        ]
        assert engine.execute(param_sql, {"q": None}).column("id").to_pylist() == []

        plan = engine.explain(
            "SELECT count(*) FROM documents WHERE contains_tokens(text, 'archive')"
        )
        assert "contains_tokens" in plan, f"mode={mode} plan:\n{plan}"
        if mode != "arrow":
            assert "LanceRead" in plan, f"mode={mode} plan:\n{plan}"
            assert "full_filter=contains_tokens" in plan, f"mode={mode} plan:\n{plan}"
        if mode == "lance_indexed":
            assert "ScalarIndexQuery" in plan, f"mode={mode} plan:\n{plan}"

        # Read-only restriction still rejects DDL/DML containing contains_tokens.
        ddl = (
            "CREATE TABLE t AS SELECT * FROM documents "
            "WHERE contains_tokens(text, 'archive')"
        )
        with pytest.raises(ValueError):
            engine.execute(ddl)
        with pytest.raises(ValueError):
            engine.execute_batches(ddl)
