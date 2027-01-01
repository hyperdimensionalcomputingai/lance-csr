"""Tests for lazy Lance scans on namespace-opened datasets (issue #362)."""

from __future__ import annotations

import time
from typing import TYPE_CHECKING

import pyarrow as pa
import pytest
from lance_csr import CypherEngine, GraphConfig, SqlEngine

if TYPE_CHECKING:
    from pathlib import Path

lance = pytest.importorskip("lance")
lance_ns = pytest.importorskip("lance_namespace")
from lance.namespace import DirectoryNamespace  # noqa: E402

pytestmark = pytest.mark.requires_lance


CONFIG = (
    GraphConfig.builder()
    .node_table("Person", "id")
    .rel_table("KNOWS", "Person", "Person", "src", "dst")
    .build()
)


class ControlledNamespace(lance_ns.LanceNamespace):
    """Test LanceNamespace wrapping a DirectoryNamespace with auth & refresh hooks."""

    def __init__(
        self,
        root: str,
        *,
        ns_id: str = "controlled-test",
        allowed: bool = True,
        token: str = "secret-token-value",
        expires_in_secs: float | None = None,
        read_only: bool = True,
        fail_after: int | None = None,
    ) -> None:
        self._inner = DirectoryNamespace(root=root)
        self._ns_id = ns_id
        self.allowed = allowed
        self.token = token
        self.expires_in_secs = expires_in_secs
        self.read_only = read_only
        self.fail_after = fail_after
        self.calls = 0
        self.requests: list[lance_ns.DescribeTableRequest] = []

    def namespace_id(self) -> str:
        return self._ns_id

    def describe_table(
        self, request: lance_ns.DescribeTableRequest
    ) -> lance_ns.DescribeTableResponse:
        self.calls += 1
        self.requests.append(request)
        if not self.allowed:
            raise lance_ns.PermissionDeniedError(
                f"Access denied for caller on {request.id}"
            )
        if self.fail_after is not None and self.calls > self.fail_after:
            raise lance_ns.UnauthenticatedError("Credential refresh failed")
        resp = self._inner.describe_table(request)
        opts: dict[str, str] = {
            "test_caller_token": self.token,
            "test_access_mode": "read_only" if self.read_only else "read_write",
        }
        if self.expires_in_secs is not None:
            opts["expires_at_millis"] = str(
                int((time.time() + self.expires_in_secs) * 1000)
            )
        resp.storage_options = opts
        return resp


def _write_wide_graph(root: Path, n_people: int = 200) -> tuple[Path, Path]:
    person_path = root / "person.lance"
    knows_path = root / "knows.lance"
    payload = "x" * 256
    person_cols: dict[str, object] = {
        "id": list(range(n_people)),
        "name": [f"p{i}" for i in range(n_people)],
        "age": [20 + (i % 50) for i in range(n_people)],
    }
    for c in range(12):
        person_cols[f"wide_{c}"] = [f"{payload}-{c}-{i}" for i in range(n_people)]
    lance.write_dataset(pa.table(person_cols), person_path)
    lance.write_dataset(
        pa.table(
            {
                "src": [i for i in range(n_people - 1)],
                "dst": [i + 1 for i in range(n_people - 1)],
            }
        ),
        knows_path,
    )
    return person_path, knows_path


def _forbid_to_table(dataset, monkeypatch):
    def boom(*_args, **_kwargs):
        raise AssertionError("to_table() must not be called on lazy Lance inputs")

    monkeypatch.setattr(dataset, "to_table", boom)


@pytest.fixture(scope="module")
def wide_graph(tmp_path_factory):
    root = tmp_path_factory.mktemp("ns_lazy_wide")
    person_path, knows_path = _write_wide_graph(root)
    return root, person_path, knows_path


def test_construction_is_lazy_and_matches_uri_results(wide_graph, monkeypatch):
    root, person_path, knows_path = wide_graph
    ns = ControlledNamespace(str(root), read_only=True)

    uri_person = lance.dataset(person_path)
    uri_knows = lance.dataset(knows_path)
    ns_person = lance.dataset(namespace_client=ns, table_id=["person"])
    ns_knows = lance.dataset(namespace_client=ns, table_id=["knows"])

    _forbid_to_table(ns_person, monkeypatch)
    _forbid_to_table(ns_knows, monkeypatch)

    sql_uri = SqlEngine({"person": uri_person, "knows": uri_knows})
    sql_ns = SqlEngine({"person": ns_person, "knows": ns_knows})
    cypher_uri = CypherEngine(
        CONFIG, {"Person": uri_person, "KNOWS": uri_knows}, use_csr=False
    )
    cypher_ns = CypherEngine(
        CONFIG,
        {"Person": ns_person, "KNOWS": ns_knows},
        use_csr=False,
        persist_csr=False,
    )

    sql_query = (
        "SELECT a.name AS src, b.name AS dst "
        "FROM knows k "
        "JOIN person a ON a.id = k.src "
        "JOIN person b ON b.id = k.dst "
        "WHERE a.age = 25 "
        "ORDER BY a.id"
    )
    assert (
        sql_ns.execute(sql_query).to_pylist() == sql_uri.execute(sql_query).to_pylist()
    )

    cypher_query = (
        "MATCH (a:Person)-[:KNOWS]->(b:Person) "
        "WHERE a.age = 25 "
        "RETURN a.name AS src, b.name AS dst ORDER BY a.id"
    )
    assert (
        cypher_ns.execute(cypher_query).to_pylist()
        == cypher_uri.execute(cypher_query).to_pylist()
    )

    # Confirm native Lance scan with projection and filter pushdown.
    plan = sql_ns.explain("SELECT id, name FROM person WHERE age = 25")
    assert "LanceRead" in plan or "LanceScan" in plan
    assert "wide_0" not in plan
    assert "projection=[id, name]" in plan or "projection=[id, name, age]" in plan
    assert "age" in plan

    # No CSR persistence files should exist under the datasets.
    assert not (person_path / "_lance_csr").exists()
    assert not (knows_path / "_lance_csr").exists()

    # Requests issued by lance-csr (after pylance's own initial open calls)
    # explicitly ask for vended credentials.
    assert len(ns.requests) > 2
    assert all(req.vend_credentials is True for req in ns.requests[2:])


def test_isolated_callers_do_not_share_object_store_or_leak_secrets(wide_graph):
    root, _, _ = wide_graph
    secret = "super-secret-token-xyz-987"
    shared_id = "same-catalog-id"

    allowed_ns = ControlledNamespace(str(root), ns_id=shared_id, token=secret)
    person = lance.dataset(namespace_client=allowed_ns, table_id=["person"])
    sql_ok = SqlEngine({"person": person})
    assert sql_ok.execute("SELECT count(*) AS n FROM person").to_pylist() == [
        {"n": 200}
    ]

    # A second caller with the exact same namespace_id() is denied.
    denied_ns = ControlledNamespace(
        str(root), ns_id=shared_id, allowed=True, token=secret
    )
    denied_person = lance.dataset(namespace_client=denied_ns, table_id=["person"])
    denied_ns.allowed = False

    with pytest.raises((ValueError, RuntimeError)) as sql_err:
        SqlEngine({"person": denied_person})
    assert secret not in str(sql_err.value)

    with pytest.raises((ValueError, RuntimeError)) as cypher_err:
        CypherEngine(CONFIG, {"Person": denied_person}, use_csr=False)
    assert secret not in str(cypher_err.value)


def test_expired_and_failed_refresh_fail_closed(tmp_path):
    root = tmp_path / "refresh"
    root.mkdir()
    person_path, knows_path = _write_wide_graph(root, n_people=10)

    # First call succeeds in lance.dataset(), second call (in lance-csr open) fails.
    ns_fail_open = ControlledNamespace(
        str(root), fail_after=1, token="refresh-secret-abc"
    )
    person = lance.dataset(namespace_client=ns_fail_open, table_id=["person"])
    with pytest.raises((ValueError, RuntimeError)) as err:
        SqlEngine({"person": person})
    assert "refresh-secret-abc" not in str(err.value)

    # Opens cleanly, then fails on checkout_latest() refresh while keeping v1 intact.
    ns_refresh = ControlledNamespace(str(root), token="tok-v1", expires_in_secs=1.0)
    p_handle = lance.dataset(namespace_client=ns_refresh, table_id=["person"])
    k_handle = lance.dataset(namespace_client=ns_refresh, table_id=["knows"])
    engine = CypherEngine(
        CONFIG, {"Person": p_handle, "KNOWS": k_handle}, use_csr=False
    )
    assert engine.dataset_versions()["Person"] == 1
    calls_before_refresh = ns_refresh.calls

    # Append v2 while engine stays pinned to v1.
    lance.write_dataset(
        pa.table(
            {
                "id": [10],
                "name": ["p10"],
                "age": [30],
                **{f"wide_{c}": [f"new-{c}"] for c in range(12)},
            }
        ),
        person_path,
        mode="append",
    )

    # An open streaming reader stays pinned across checkout_latest().
    reader = engine.execute_batches("MATCH (p:Person) RETURN p.id AS id ORDER BY p.id")
    first_batch = reader.read_next_batch()
    assert first_batch.num_rows > 0

    # Fail refresh on checkout_latest(); engine must fail closed and keep v1.
    ns_refresh.fail_after = ns_refresh.calls
    with pytest.raises((ValueError, RuntimeError)):
        engine.checkout_latest()
    assert engine.dataset_versions()["Person"] == 1
    assert engine.execute("MATCH (p:Person) RETURN count(*) AS n").to_pylist() == [
        {"n": 10}
    ]

    # Once refresh recovers, checkout_latest() re-describes and advances to v2.
    ns_refresh.fail_after = None
    ns_refresh.token = "tok-v2"
    engine.checkout_latest()
    assert ns_refresh.calls > calls_before_refresh
    assert engine.dataset_versions()["Person"] == 2
    assert engine.execute("MATCH (p:Person) RETURN count(*) AS n").to_pylist() == [
        {"n": 11}
    ]

    # Reader opened before checkout_latest() still finishes on v1 (10 total rows).
    remaining_rows = sum(b.num_rows for b in reader)
    assert first_batch.num_rows + remaining_rows == 10


def test_base_store_params_rejected_without_materializing(wide_graph, monkeypatch):
    root, person_path, _ = wide_graph
    ds = lance.dataset(person_path, base_store_params={str(person_path): {}})
    _forbid_to_table(ds, monkeypatch)

    with pytest.raises(ValueError, match="_base_store_params"):
        SqlEngine({"person": ds})
    with pytest.raises(ValueError, match="_base_store_params"):
        CypherEngine(CONFIG, {"Person": ds}, use_csr=False)


def test_genuine_lance_open_error_is_not_masked_by_sql_engine(wide_graph, monkeypatch):
    _, person_path, _ = wide_graph
    ds = lance.dataset(person_path)
    _forbid_to_table(ds, monkeypatch)

    # Simulate a missing table / broken URI handle without silently calling to_table().
    class BrokenUriDataset(lance.LanceDataset):
        @property
        def uri(self) -> str:
            return str(person_path.parent / "does_not_exist.lance")

    ds.__class__ = BrokenUriDataset
    with pytest.raises((ValueError, RuntimeError)):
        SqlEngine({"person": ds})


def test_non_lance_to_table_caller_remains_supported():
    class CustomTable:
        def __init__(self, table: pa.Table) -> None:
            self._table = table

        def to_table(self) -> pa.Table:
            return self._table

    people = CustomTable(pa.table({"id": [1, 2], "name": ["Alice", "Bob"]}))
    engine = SqlEngine({"person": people})
    assert engine.execute("SELECT name FROM person ORDER BY id").to_pylist() == [
        {"name": "Alice"},
        {"name": "Bob"},
    ]
