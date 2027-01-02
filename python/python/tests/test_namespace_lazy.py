"""Tests for lazy Lance scans on namespace-opened datasets (issue #362)."""

from __future__ import annotations

import http.server
import re
import socketserver
import threading
import time
import urllib.parse
from typing import TYPE_CHECKING, Any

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


# ---------------------------------------------------------------------------
# Helpers: synthetic wide graph, hidden v2 manifest, loopback S3 server
# ---------------------------------------------------------------------------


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


def _find_manifest(table_dir: Path, version: int) -> Path:
    versions_dir = table_dir / "_versions"
    v1_name = f"{version}.manifest"
    v2_name = f"{(2**64 - 1) - version:020d}.manifest"
    for p in versions_dir.iterdir():
        if p.name in (v1_name, v2_name):
            return p
    raise FileNotFoundError(
        f"manifest for version {version} not found in {versions_dir}"
    )


def _forbid_to_table(dataset, monkeypatch):
    def boom(*_args, **_kwargs):
        raise AssertionError("to_table() must not be called on lazy Lance inputs")

    monkeypatch.setattr(dataset, "to_table", boom)


class _ThreadedHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class InstrumentedS3Server:
    """In-process loopback S3 server enforcing grants and counting data reads."""

    def __init__(self, root: Path, bucket: str = "bucket") -> None:
        self.root = root
        self.bucket = bucket
        self._lock = threading.Lock()
        self._slow_gate = threading.Lock()
        self.grants: list[dict[str, Any]] = []
        self.reads: list[dict[str, Any]] = []
        self.rejected = 0
        self.slow_token: tuple[str, float] | None = None

        server_self = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

            def _authorize(self) -> tuple[bool, str]:
                auth = self.headers.get("Authorization", "")
                m = re.search(r"Credential=([^/\s,]+)/", auth)
                access_key = m.group(1) if m else ""
                token = self.headers.get("x-amz-security-token", "")
                now_ms = int(time.time() * 1000)
                with server_self._lock:
                    ok = any(
                        g["active"]
                        and g["access_key"] == access_key
                        and g["token"] == token
                        and (g["expires_at_ms"] is None or now_ms <= g["expires_at_ms"])
                        for g in server_self.grants
                    )
                    if not ok:
                        server_self.rejected += 1
                    return ok, token

            def _send(
                self,
                status: int,
                content_type: str,
                body: bytes,
                extra: dict[str, str] | None = None,
                send_body: bool = True,
            ) -> None:
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Connection", "close")
                if extra:
                    for k, v in extra.items():
                        self.send_header(k, v)
                self.end_headers()
                if send_body:
                    self.wfile.write(body)

            def _handle(self, method: str) -> None:
                ok, token = self._authorize()
                if not ok:
                    self._send(
                        403,
                        "application/xml",
                        (
                            b"<Error><Code>AccessDenied</Code>"
                            b"<Message>Access Denied</Message></Error>"
                        ),
                        send_body=method != "HEAD",
                    )
                    return

                parsed = urllib.parse.urlsplit(self.path)
                path = urllib.parse.unquote(parsed.path)
                prefix_root = f"/{server_self.bucket}"
                key = (
                    path[len(prefix_root) :].lstrip("/")
                    if path.startswith(prefix_root)
                    else ""
                )
                qs = urllib.parse.parse_qs(parsed.query)

                if method == "GET" and key == "" and qs.get("list-type") == ["2"]:
                    prefix = qs.get("prefix", [""])[0]
                    files: list[tuple[str, int]] = []
                    for p in sorted(server_self.root.rglob("*")):
                        if p.is_file():
                            rel = p.relative_to(server_self.root).as_posix()
                            if rel.startswith(prefix):
                                files.append((rel, p.stat().st_size))
                    parts = [
                        '<?xml version="1.0" encoding="UTF-8"?>',
                        '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">',
                        f"<Name>{server_self.bucket}</Name>",
                        f"<KeyCount>{len(files)}</KeyCount>",
                        "<IsTruncated>false</IsTruncated>",
                    ]
                    for rel, size in files:
                        parts.append(
                            f"<Contents><Key>{rel}</Key>"
                            "<LastModified>2026-01-01T00:00:00.000Z</LastModified>"
                            f'<ETag>"0"</ETag><Size>{size}</Size></Contents>'
                        )
                    parts.append("</ListBucketResult>")
                    with server_self._lock:
                        server_self.reads.append(
                            {
                                "token": token,
                                "key": f"LIST:{prefix}",
                                "is_data": False,
                                "bytes": 0,
                            }
                        )
                    self._send(200, "application/xml", "".join(parts).encode())
                    return

                file_path = server_self.root / key
                if not file_path.is_file():
                    self._send(
                        404,
                        "application/xml",
                        (
                            b"<Error><Code>NoSuchKey</Code>"
                            b"<Message>Not Found</Message></Error>"
                        ),
                        send_body=method != "HEAD",
                    )
                    return

                data = file_path.read_bytes()
                total = len(data)
                is_data = "/data/" in key

                if is_data and method == "GET":
                    with server_self._lock:
                        slow = server_self.slow_token
                    if slow is not None and slow[0] == token:
                        with server_self._slow_gate:
                            time.sleep(slow[1])

                if method == "HEAD":
                    self._send(
                        200,
                        "application/octet-stream",
                        data,
                        extra={
                            "ETag": f'"{total}"',
                            "Last-Modified": "Thu, 01 Jan 2026 00:00:00 GMT",
                        },
                        send_body=False,
                    )
                    return

                range_hdr = self.headers.get("Range")
                if range_hdr and range_hdr.startswith("bytes="):
                    start_s, end_s = range_hdr[len("bytes=") :].split("-", 1)
                    start = int(start_s) if start_s else 0
                    end = min(int(end_s), total - 1) if end_s else total - 1
                    chunk = data[start : end + 1]
                    with server_self._lock:
                        server_self.reads.append(
                            {
                                "token": token,
                                "key": key,
                                "is_data": is_data,
                                "bytes": len(chunk),
                            }
                        )
                    self._send(
                        206,
                        "application/octet-stream",
                        chunk,
                        extra={
                            "Content-Range": f"bytes {start}-{end}/{total}",
                            "ETag": f'"{total}"',
                            "Accept-Ranges": "bytes",
                        },
                    )
                    return

                with server_self._lock:
                    server_self.reads.append(
                        {"token": token, "key": key, "is_data": is_data, "bytes": total}
                    )
                self._send(
                    200,
                    "application/octet-stream",
                    data,
                    extra={"ETag": f'"{total}"', "Accept-Ranges": "bytes"},
                )

            def do_GET(self) -> None:
                self._handle("GET")

            def do_HEAD(self) -> None:
                self._handle("HEAD")

        self._httpd = _ThreadedHTTPServer(("127.0.0.1", 0), Handler)
        self.endpoint = f"http://127.0.0.1:{self._httpd.server_address[1]}"
        self._thread = threading.Thread(target=self._httpd.serve_forever, daemon=True)
        self._thread.start()

    def close(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()

    def __enter__(self) -> InstrumentedS3Server:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def add_grant(
        self, access_key: str, token: str, *, expires_at_ms: int | None = None
    ) -> None:
        with self._lock:
            self.grants.append(
                {
                    "access_key": access_key,
                    "token": token,
                    "active": True,
                    "expires_at_ms": expires_at_ms,
                }
            )

    def revoke_token(self, token: str) -> None:
        with self._lock:
            for g in self.grants:
                if g["token"] == token:
                    g["active"] = False

    def storage_options(
        self,
        access_key: str,
        secret_key: str,
        token: str,
        *,
        expires_at_ms: int | None = None,
        refresh_offset_ms: int | None = None,
    ) -> dict[str, str]:
        opts = {
            "aws_endpoint": self.endpoint,
            "aws_allow_http": "true",
            "aws_region": "us-east-1",
            "aws_virtual_hosted_style_request": "false",
            "aws_access_key_id": access_key,
            "aws_secret_access_key": secret_key,
            "aws_session_token": token,
        }
        if expires_at_ms is not None:
            opts["expires_at_millis"] = str(expires_at_ms)
        if refresh_offset_ms is not None:
            opts["refresh_offset_millis"] = str(refresh_offset_ms)
        return opts

    def s3_uri(self, key_prefix: str) -> str:
        return f"s3://{self.bucket}/{key_prefix.lstrip('/')}"

    def reset_reads(self) -> None:
        with self._lock:
            self.reads.clear()
            self.rejected = 0

    def data_reads(self) -> tuple[int, int]:
        with self._lock:
            data = [r for r in self.reads if r["is_data"]]
            return len(data), sum(r["bytes"] for r in data)

    def tokens_seen(self) -> list[str]:
        with self._lock:
            return [r["token"] for r in self.reads]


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
        error_detail: str | None = None,
    ) -> None:
        self._inner = DirectoryNamespace(root=root)
        self._ns_id = ns_id
        self.allowed = allowed
        self.token = token
        self.expires_in_secs = expires_in_secs
        self.read_only = read_only
        self.fail_after = fail_after
        self.error_detail = error_detail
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
            detail = self.error_detail or f"Access denied for caller on {request.id}"
            raise lance_ns.PermissionDeniedError(detail)
        if self.fail_after is not None and self.calls > self.fail_after:
            detail = self.error_detail or "Credential refresh failed"
            raise lance_ns.UnauthenticatedError(detail)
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


class ManagedCatalogNamespace(lance_ns.LanceNamespace):
    """Catalogue-managed namespace whose v2 manifest is hidden outside `_versions/`."""

    def __init__(
        self, tables: dict[tuple[str, ...], dict[str, Any]], *, ns_id: str = "managed"
    ) -> None:
        self._tables = tables
        self._ns_id = ns_id
        self.ops: list[tuple[str, list[str] | None, Any]] = []

    def namespace_id(self) -> str:
        return self._ns_id

    def describe_table(
        self, request: lance_ns.DescribeTableRequest
    ) -> lance_ns.DescribeTableResponse:
        if isinstance(request, dict):
            request = lance_ns.DescribeTableRequest.model_validate(request)
        key = tuple(request.id or [])
        self.ops.append(("describe_table", request.id, request.version))
        entry = self._tables.get(key)
        if entry is None:
            raise lance_ns.TableNotFoundError(f"missing {key}")
        if entry.get("denied"):
            raise lance_ns.PermissionDeniedError(
                entry.get("error_detail", f"denied {key}")
            )
        if callable(entry.get("options_fn")):
            storage_options = entry["options_fn"]()
        else:
            storage_options = entry.get("storage_options")
        return lance_ns.DescribeTableResponse(
            location=entry["location"],
            version=entry.get("pinned_version"),
            storage_options=storage_options,
            managed_versioning=entry.get("managed_versioning", False),
        )

    def list_table_versions(
        self, request: lance_ns.ListTableVersionsRequest
    ) -> lance_ns.ListTableVersionsResponse:
        if isinstance(request, dict):
            request = lance_ns.ListTableVersionsRequest.model_validate(request)
        key = tuple(request.id or [])
        self.ops.append(("list_table_versions", request.id, request.descending))
        entry = self._tables.get(key)
        if entry is None:
            raise lance_ns.TableNotFoundError(f"missing {key}")
        if entry.get("denied"):
            raise lance_ns.PermissionDeniedError("denied")
        versions = list(entry.get("versions", []))
        versions.sort(key=lambda tv: tv.version, reverse=bool(request.descending))
        if request.limit is not None:
            versions = versions[: request.limit]
        return lance_ns.ListTableVersionsResponse(versions=versions)

    def describe_table_version(
        self, request: lance_ns.DescribeTableVersionRequest
    ) -> lance_ns.DescribeTableVersionResponse:
        if isinstance(request, dict):
            request = lance_ns.DescribeTableVersionRequest.model_validate(request)
        key = tuple(request.id or [])
        self.ops.append(("describe_table_version", request.id, request.version))
        entry = self._tables.get(key)
        if entry is None:
            raise lance_ns.TableNotFoundError(f"missing {key}")
        if entry.get("denied"):
            raise lance_ns.PermissionDeniedError("denied")
        versions = entry.get("versions", [])
        if request.version is None:
            chosen = max(versions, key=lambda tv: tv.version, default=None)
        else:
            chosen = next(
                (tv for tv in versions if tv.version == request.version), None
            )
        if chosen is None:
            raise lance_ns.TableVersionNotFoundError(
                f"version {request.version} missing"
            )
        return lance_ns.DescribeTableVersionResponse(version=chosen)


@pytest.fixture(scope="module")
def wide_graph(tmp_path_factory):
    root = tmp_path_factory.mktemp("ns_lazy_wide")
    person_path, knows_path = _write_wide_graph(root)
    return root, person_path, knows_path


# ---------------------------------------------------------------------------
# 1. Managed-versioning regression (v2 hidden from raw directory discovery)
# ---------------------------------------------------------------------------


def test_managed_versioning_discovers_hidden_v2_and_honours_v1_pin(tmp_path):
    table_dir = tmp_path / "person.lance"
    lance.write_dataset(
        pa.table({"id": [1, 2], "name": ["Alice", "Bob"], "age": [25, 35]}),
        table_dir,
    )
    lance.write_dataset(
        pa.table({"id": [3], "name": ["Carol"], "age": [45]}),
        table_dir,
        mode="append",
    )

    v1_manifest = _find_manifest(table_dir, 1)
    v2_orig = _find_manifest(table_dir, 2)
    managed_dir = table_dir / "catalog_manifests"
    managed_dir.mkdir()
    v2_hidden = managed_dir / "v2.manifest"
    v2_orig.rename(v2_hidden)

    # Control: ordinary URI discovery only sees v1.
    assert lance.dataset(table_dir).version == 1

    table_id = ["org", "archive", "person"]
    versions = [
        lance_ns.TableVersion(version=1, manifest_path=str(v1_manifest).lstrip("/")),
        lance_ns.TableVersion(version=2, manifest_path=str(v2_hidden).lstrip("/")),
    ]
    ns = ManagedCatalogNamespace(
        {
            tuple(table_id): {
                "location": str(table_dir),
                "managed_versioning": True,
                "versions": versions,
            }
        }
    )

    # Reader pinned to v1 stays at v1.
    ds_v1 = lance.dataset(namespace_client=ns, table_id=table_id, version=1)
    assert ds_v1.version == 1
    ns.ops.clear()

    sql_v1 = SqlEngine({"person": ds_v1})
    assert sql_v1.execute("SELECT count(*) AS n FROM person").to_pylist() == [{"n": 2}]
    assert any(op == "describe_table_version" and ver == 1 for op, _, ver in ns.ops)
    assert all(tid == table_id for _, tid, _ in ns.ops)

    # Explicit checkout_latest() invokes list_table_versions and advances to v2.
    ns.ops.clear()
    sql_v1.checkout_latest()
    assert sql_v1.execute("SELECT count(*) AS n FROM person").to_pylist() == [{"n": 3}]
    assert any(op == "list_table_versions" for op, _, _ in ns.ops)

    # Fresh unpinned open sees v2 in both SqlEngine and CypherEngine.
    ds_v2 = lance.dataset(namespace_client=ns, table_id=table_id)
    assert ds_v2.version == 2
    ns.ops.clear()
    cfg = GraphConfig.builder().node_table("Person", "id").build()
    cypher_v2 = CypherEngine(cfg, {"Person": ds_v2}, use_csr=False, persist_csr=False)
    assert cypher_v2.dataset_versions()["Person"] == 2
    assert cypher_v2.execute("MATCH (p:Person) RETURN count(p) AS n").to_pylist() == [
        {"n": 3}
    ]

    # A managed_versioning=True client missing describe_table_version fails closed.
    class BrokenManagedClient(lance_ns.LanceNamespace):
        def namespace_id(self) -> str:
            return "broken-managed"

        def describe_table(self, request):
            return lance_ns.DescribeTableResponse(
                location=str(table_dir), managed_versioning=True
            )

    broken_ds = lance.dataset(namespace_client=ns, table_id=table_id, version=2)
    broken_ds._namespace_client = BrokenManagedClient()
    with pytest.raises((ValueError, RuntimeError)):
        SqlEngine({"person": broken_ds})

    # Dict-returning managed client also works cleanly (matching pylance's dict models).
    class DictManagedClient(lance_ns.LanceNamespace):
        def namespace_id(self) -> str:
            return "dict-managed"

        def describe_table(self, request):
            return {"location": str(table_dir), "managed_versioning": True}

        def describe_table_version(self, request):
            return {
                "version": {
                    "version": 2,
                    "manifest_path": str(v2_hidden).lstrip("/"),
                }
            }

    dict_ds = lance.dataset(namespace_client=ns, table_id=table_id, version=2)
    dict_ds._namespace_client = DictManagedClient()
    dict_sql = SqlEngine({"person": dict_ds})
    assert dict_sql.execute("SELECT count(*) AS n FROM person").to_pylist() == [
        {"n": 3}
    ]


# ---------------------------------------------------------------------------
# 2. Lazy construction: zero data-file reads on wide nodes + integer edges
# ---------------------------------------------------------------------------


def test_construction_is_lazy_and_matches_uri_results(wide_graph, monkeypatch):
    root, person_path, knows_path = wide_graph
    with InstrumentedS3Server(root) as s3:
        s3.add_grant("AKIA_LAZY", "tok-lazy")
        opts = s3.storage_options("AKIA_LAZY", "sec-lazy", "tok-lazy")
        ns = ManagedCatalogNamespace(
            {
                ("org", "person"): {
                    "location": s3.s3_uri("person.lance"),
                    "storage_options": opts,
                },
                ("org", "knows"): {
                    "location": s3.s3_uri("knows.lance"),
                    "storage_options": opts,
                },
            }
        )

        uri_person = lance.dataset(person_path)
        uri_knows = lance.dataset(knows_path)
        ns_person = lance.dataset(namespace_client=ns, table_id=["org", "person"])
        ns_knows = lance.dataset(namespace_client=ns, table_id=["org", "knows"])

        _forbid_to_table(ns_person, monkeypatch)
        _forbid_to_table(ns_knows, monkeypatch)

        s3.reset_reads()
        sql_uri = SqlEngine({"person": uri_person, "knows": uri_knows})
        sql_ns = SqlEngine({"person": ns_person, "knows": ns_knows})
        graph_sql_ns = SqlEngine(
            {"Person": ns_person, "KNOWS": ns_knows}, config=CONFIG, use_csr=False
        )
        cypher_uri = CypherEngine(
            CONFIG, {"Person": uri_person, "KNOWS": uri_knows}, use_csr=False
        )
        cypher_ns = CypherEngine(
            CONFIG,
            {"Person": ns_person, "KNOWS": ns_knows},
            use_csr=False,
            persist_csr=False,
        )

        # Zero physical data-file reads before execution (even with integer edges).
        data_reads, data_bytes = s3.data_reads()
        assert data_reads == 0
        assert data_bytes == 0

        sql_query = (
            "SELECT a.name AS src, b.name AS dst "
            "FROM knows k "
            "JOIN person a ON a.id = k.src "
            "JOIN person b ON b.id = k.dst "
            "WHERE a.age = 25 "
            "ORDER BY a.id"
        )
        assert (
            sql_ns.execute(sql_query).to_pylist()
            == sql_uri.execute(sql_query).to_pylist()
        )

        cypher_query = (
            "MATCH (a:Person)-[:KNOWS]->(b:Person) "
            "WHERE a.age = 25 "
            "RETURN a.name AS src, b.name AS dst ORDER BY a.id"
        )
        expected_cypher = cypher_uri.execute(cypher_query).to_pylist()
        assert cypher_ns.execute(cypher_query).to_pylist() == expected_cypher
        assert (
            graph_sql_ns.execute(
                "SELECT src, dst FROM GRAPH_TABLE ("
                "MATCH (a:Person)-[:KNOWS]->(b:Person) "
                "WHERE a.age = 25 "
                "COLUMNS (a.id AS aid, a.name AS src, b.name AS dst)"
                ") ORDER BY aid"
            ).to_pylist()
            == expected_cypher
        )

        # Confirm native Lance scan with projection and filter pushdown.
        plan = sql_ns.explain("SELECT id, name FROM person WHERE age = 25")
        assert "LanceRead" in plan or "LanceScan" in plan
        assert "wide_0" not in plan
        assert "projection=[id, name]" in plan or "projection=[id, name, age]" in plan
        assert "age" in plan

        # Data files were read only after executing queries.
        data_reads_after, data_bytes_after = s3.data_reads()
        assert data_reads_after > 0 and data_bytes_after > 0

        # No CSR persistence files should exist under the datasets.
        assert not (person_path / "_lance_csr").exists()
        assert not (knows_path / "_lance_csr").exists()


# ---------------------------------------------------------------------------
# 3. Expiry, mid-stream renewal, failed renewal, same-ID caller isolation,
#    and redacted errors (no credentials, signed URLs, or raw exception body)
# ---------------------------------------------------------------------------


def test_s3_grant_renewal_isolation_and_redaction(tmp_path, monkeypatch):
    person_path = tmp_path / "person.lance"
    payload = "p" * 256
    for frag in range(6):
        ids = list(range(frag * 20, (frag + 1) * 20))
        cols: dict[str, object] = {
            "id": ids,
            "name": [f"n{i}" for i in ids],
            "age": [20 + (i % 40) for i in ids],
            **{f"wide_{c}": [f"{payload}-{c}-{i}" for i in ids] for c in range(12)},
        }
        lance.write_dataset(
            pa.table(cols), person_path, mode="create" if frag == 0 else "append"
        )

    with InstrumentedS3Server(tmp_path) as s3:
        now_ms = int(time.time() * 1000)
        exp1 = now_ms + 900
        exp2 = now_ms + 60_000
        s3.add_grant("AKIA_A", "tok-a-1", expires_at_ms=exp1 + 1_000)
        s3.add_grant("AKIA_A", "tok-a-2", expires_at_ms=exp2)

        current_opts = [
            s3.storage_options(
                "AKIA_A",
                "sec-a-1",
                "tok-a-1",
                expires_at_ms=exp1,
                refresh_offset_ms=450,
            )
        ]
        ns_a = ManagedCatalogNamespace(
            {
                ("person",): {
                    "location": s3.s3_uri("person.lance"),
                    "options_fn": lambda: current_opts[0],
                }
            },
            ns_id="same-catalog-id",
        )
        ds_a = lance.dataset(namespace_client=ns_a, table_id=["person"])
        assert ds_a.version == 6
        sql_a = SqlEngine({"person": ds_a})

        # Append v7 while engine stays pinned to v6.
        lance.write_dataset(
            pa.table(
                {
                    "id": [999],
                    "name": ["late"],
                    "age": [50],
                    **{f"wide_{c}": [f"late-{c}"] for c in range(12)},
                }
            ),
            person_path,
            mode="append",
        )

        # Queue tok-a-2 for mid-stream renewal and throttle tok-a-1 data GETs so
        # fragment reads span the refresh window inside one streaming query.
        current_opts[0] = s3.storage_options(
            "AKIA_A",
            "sec-a-2",
            "tok-a-2",
            expires_at_ms=exp2,
            refresh_offset_ms=500,
        )
        s3.slow_token = ("tok-a-1", 0.15)
        reader = sql_a.execute_batches("SELECT id, wide_0 FROM person")
        total_rows = sum(b.num_rows for b in reader)
        s3.slow_token = None
        assert total_rows == 120

        # Wait past the refresh window before revoking tok-a-1, then run a real data
        # scan (sum, not metadata count) to confirm tok-a-2 serves pinned v6.
        wait_until_ms = exp1 - 400
        now = int(time.time() * 1000)
        if now < wait_until_ms:
            time.sleep((wait_until_ms - now + 50) / 1000.0)
        s3.revoke_token("tok-a-1")
        expected_sum = sum(20 + (i % 40) for i in range(120))
        assert sql_a.execute("SELECT sum(age) AS total FROM person").to_pylist() == [
            {"total": expected_sum}
        ]
        tokens = s3.tokens_seen()
        assert "tok-a-1" in tokens
        assert "tok-a-2" in tokens

        # Failed renewal: short-lived token expires while namespace denies renewal.
        exp_short = int(time.time() * 1000) + 400
        s3.add_grant("AKIA_FAIL", "tok-fail-1", expires_at_ms=exp_short)
        ns_fail = ManagedCatalogNamespace(
            {
                ("person",): {
                    "location": s3.s3_uri("person.lance"),
                    "storage_options": s3.storage_options(
                        "AKIA_FAIL",
                        "sec-fail-1",
                        "tok-fail-1",
                        expires_at_ms=exp_short,
                        refresh_offset_ms=200,
                    ),
                }
            },
            ns_id="same-catalog-id",
        )
        ds_fail = lance.dataset(namespace_client=ns_fail, table_id=["person"])
        sql_fail = SqlEngine({"person": ds_fail})
        ns_fail._tables[("person",)]["denied"] = True
        ns_fail._tables[("person",)]["error_detail"] = "RAW_RENEW_BODY sec-fail-1"
        time.sleep(0.5)
        s3.revoke_token("tok-fail-1")
        with pytest.raises((ValueError, RuntimeError)) as renew_err:
            sql_fail.execute("SELECT sum(age) AS total FROM person")
        assert "sec-fail-1" not in str(renew_err.value)
        assert "RAW_RENEW_BODY" not in str(renew_err.value)

        # Same-ID caller isolation: Caller B shares ns_id, endpoint, and table.
        s3.reset_reads()
        s3.add_grant("AKIA_B", "tok-b-1")
        ns_b = ManagedCatalogNamespace(
            {
                ("person",): {
                    "location": s3.s3_uri("person.lance"),
                    "storage_options": s3.storage_options(
                        "AKIA_B", "sec-b-1", "tok-b-1"
                    ),
                }
            },
            ns_id="same-catalog-id",
        )
        ds_b = lance.dataset(namespace_client=ns_b, table_id=["person"])
        sql_b = SqlEngine({"person": ds_b})
        assert sql_b.execute("SELECT count(*) AS n FROM person").to_pylist() == [
            {"n": 121}
        ]
        b_tokens = s3.tokens_seen()
        assert b_tokens and all(t == "tok-b-1" for t in b_tokens)

        # Revoking Caller B's grant fails closed (never reuses Caller A's store).
        s3.revoke_token("tok-b-1")
        with pytest.raises((ValueError, RuntimeError)) as rev_err:
            SqlEngine({"person": ds_b})
        assert "sec-b-1" not in str(rev_err.value)
        assert s3.rejected > 0

        # Redacted errors: credentials, signed URLs, and raw exception bodies stay out.
        secret_tok = "super-secret-token-xyz-987"
        signed_url = "https://s3.example/bucket/t.lance?X-Amz-Signature=deadbeef999"
        raw_body = "INTERNAL_RAW_EXCEPTION_BODY_MARKER"
        ns_b._tables[("person",)]["denied"] = True
        ns_b._tables[("person",)]["error_detail"] = (
            f"{raw_body} token={secret_tok} url={signed_url}"
        )
        with pytest.raises((ValueError, RuntimeError)) as denied_err:
            SqlEngine({"person": ds_b})
        err_msg = str(denied_err.value)
        assert secret_tok not in err_msg
        assert "X-Amz-Signature" not in err_msg
        assert raw_body not in err_msg

        # Ambient credential fallback regression (no forced aws_provider_scheme=token):
        # Set valid synthetic ambient AWS credentials accepted by the loopback S3.
        s3.add_grant("AKIA_AMBIENT", "tok-ambient")
        endpoint_only = {
            "aws_endpoint": s3.endpoint,
            "aws_allow_http": "true",
            "aws_region": "us-east-1",
            "aws_virtual_hosted_style_request": "false",
        }
        monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIA_AMBIENT")
        monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "secret-ambient")
        monkeypatch.setenv("AWS_SESSION_TOKEN", "tok-ambient")
        monkeypatch.setenv("AWS_ENDPOINT", s3.endpoint)
        monkeypatch.setenv("AWS_ALLOW_HTTP", "true")
        monkeypatch.setenv("AWS_REGION", "us-east-1")
        monkeypatch.setenv("AWS_VIRTUAL_HOSTED_STYLE_REQUEST", "false")

        # Control: URI-based open still works with ambient credentials.
        s3.reset_reads()
        uri_ds = lance.dataset(s3.s3_uri("person.lance"), storage_options=endpoint_only)
        uri_sql = SqlEngine({"person": uri_ds})
        assert (
            uri_sql.execute("SELECT sum(age) AS total FROM person").to_pylist()[0][
                "total"
            ]
            > 0
        )
        assert "tok-ambient" in s3.tokens_seen()

        # Initial open: vending namespace returning successful DescribeTable without
        # usable credentials (both endpoint_only and None) fails closed without ambient.
        for no_cred_opts in (endpoint_only, None):
            s3.reset_reads()
            ns_no_creds = ManagedCatalogNamespace(
                {
                    ("person",): {
                        "location": s3.s3_uri("person.lance"),
                        "storage_options": no_cred_opts,
                    }
                },
                ns_id="vending-no-creds",
            )
            ds_no_creds = lance.dataset(
                namespace_client=ns_no_creds, table_id=["person"]
            )
            s3.reset_reads()
            with pytest.raises((ValueError, RuntimeError)):
                SqlEngine({"person": ds_no_creds})
            assert "tok-ambient" not in s3.tokens_seen()

        # Renewal: returning a successful DescribeTable without usable credentials
        # (endpoint_only and None) fails closed without using ambient or stale creds.
        for label, empty_renewal_opts in (
            ("endpoint_only", endpoint_only),
            ("none", None),
        ):
            exp_r = int(time.time() * 1000) + 400
            tok_name = f"tok-py-renew-empty-{label}"
            s3.add_grant("AKIA_PY_R", tok_name, expires_at_ms=exp_r)
            renew_opts: list[dict[str, str] | None] = [
                s3.storage_options(
                    "AKIA_PY_R",
                    "sec-py-r",
                    tok_name,
                    expires_at_ms=exp_r,
                    refresh_offset_ms=200,
                )
            ]
            ns_r = ManagedCatalogNamespace(
                {
                    ("person",): {
                        "location": s3.s3_uri("person.lance"),
                        "options_fn": lambda _opts=renew_opts: _opts[0],
                    }
                },
                ns_id="vending-renew-empty",
            )
            ds_r = lance.dataset(namespace_client=ns_r, table_id=["person"])
            sql_r = SqlEngine({"person": ds_r})
            renew_opts[0] = empty_renewal_opts
            time.sleep(0.5)
            s3.revoke_token(tok_name)
            s3.reset_reads()
            with pytest.raises((ValueError, RuntimeError)):
                sql_r.execute("SELECT sum(age) AS total FROM person")
            assert "tok-ambient" not in s3.tokens_seen()


# ---------------------------------------------------------------------------
# 4. Refresh: unfinished stream, multi-table atomic failure, rotated creds,
#    changed location with unchanged version, tagged pins, compatibility
# ---------------------------------------------------------------------------


def test_refresh_atomic_rotation_relocation_and_tagged_pins(tmp_path):
    root = tmp_path / "refresh"
    root.mkdir()
    person_path = root / "person.lance"
    person_reloc = root / "person_reloc.lance"
    knows_path = root / "knows.lance"

    # Multi-fragment person table so an open stream has genuinely unfinished work.
    for frag in range(4):
        lance.write_dataset(
            pa.table(
                {
                    "id": [frag + 1],
                    "name": [f"v1_{frag}"],
                    "age": [30 + frag],
                    **{f"wide_{c}": [f"w-{c}-{frag}"] for c in range(8)},
                }
            ),
            person_path,
            mode="create" if frag == 0 else "append",
        )
    lance.dataset(person_path).tags.create("release-v1", 1)
    lance.write_dataset(pa.table({"src": [1, 2], "dst": [2, 3]}), knows_path)
    lance.write_dataset(
        pa.table(
            {
                "id": [100, 101],
                "name": ["reloc_a", "reloc_b"],
                "age": [40, 41],
                **{f"wide_{c}": [f"r-{c}-0", f"r-{c}-1"] for c in range(8)},
            }
        ),
        person_reloc,
    )

    with InstrumentedS3Server(root) as s3:
        s3.add_grant("AKIA_R1", "tok-r1")
        s3.add_grant("AKIA_R2", "tok-r2")
        opts1 = s3.storage_options("AKIA_R1", "sec-r1", "tok-r1")
        opts2 = s3.storage_options("AKIA_R2", "sec-r2", "tok-r2")

        ns = ManagedCatalogNamespace(
            {
                ("person",): {
                    "location": s3.s3_uri("person.lance"),
                    "storage_options": opts1,
                },
                ("knows",): {
                    "location": s3.s3_uri("knows.lance"),
                    "storage_options": opts1,
                },
            }
        )

        # Tagged pin via lance.dataset(..., version="release-v1") stays at version 1.
        tagged_ds = lance.dataset(
            namespace_client=ns, table_id=["person"], version="release-v1"
        )
        assert tagged_ds.version == 1
        tagged_sql = SqlEngine({"person": tagged_ds})
        assert tagged_sql.execute("SELECT count(*) AS n FROM person").to_pylist() == [
            {"n": 1}
        ]

        p_handle = lance.dataset(namespace_client=ns, table_id=["person"])
        k_handle = lance.dataset(namespace_client=ns, table_id=["knows"])
        engine = CypherEngine(
            CONFIG,
            {"Person": p_handle, "KNOWS": k_handle},
            use_csr=False,
            target_partitions=1,
            persist_csr=False,
        )
        assert engine.dataset_versions()["Person"] == 4

        # Hold an unfinished stream across failed and successful refreshes.
        reader = engine.execute_batches("MATCH (p:Person) RETURN p.id AS id")
        first_batch = reader.read_next_batch()
        assert 0 < first_batch.num_rows < 4

        # Append v5 to person, deny knows -> multi-table refresh fails atomically.
        lance.write_dataset(
            pa.table(
                {
                    "id": [5],
                    "name": ["v5"],
                    "age": [35],
                    **{f"wide_{c}": [f"w-{c}-5"] for c in range(8)},
                }
            ),
            person_path,
            mode="append",
        )
        ns._tables[("knows",)]["denied"] = True
        with pytest.raises((ValueError, RuntimeError)):
            engine.checkout_latest()
        assert engine.dataset_versions()["Person"] == 4

        # Allow knows again -> checkout_latest advances Person to v5.
        ns._tables[("knows",)]["denied"] = False
        engine.checkout_latest()
        assert engine.dataset_versions()["Person"] == 5

        # Unfinished v1 stream still completes with the original 4 rows.
        remaining_rows = sum(b.num_rows for b in reader)
        assert first_batch.num_rows + remaining_rows == 4

        # Rotated credentials with unchanged data: revoke tok-r1, rotate to tok-r2.
        ns._tables[("person",)]["storage_options"] = opts2
        ns._tables[("knows",)]["storage_options"] = opts2
        s3.revoke_token("tok-r1")
        s3.reset_reads()
        engine.checkout_latest()
        assert engine.execute("MATCH (p:Person) RETURN count(p) AS n").to_pylist() == [
            {"n": 5}
        ]
        assert "tok-r2" in s3.tokens_seen()

        # Changed location with unchanged version (both v1): swap to person_reloc.
        ns._tables[("person",)]["location"] = s3.s3_uri("person_reloc.lance")
        engine.checkout_latest()
        assert engine.dataset_versions()["Person"] == 1
        names = [
            row["name"]
            for row in engine.execute(
                "MATCH (p:Person) RETURN p.name AS name ORDER BY p.name"
            ).to_pylist()
        ]
        assert names == ["reloc_a", "reloc_b"]


def test_incomplete_identity_and_base_store_params_rejected(wide_graph, monkeypatch):
    root, person_path, _ = wide_graph
    ds = lance.dataset(person_path, base_store_params={str(person_path): {}})
    _forbid_to_table(ds, monkeypatch)

    with pytest.raises(ValueError, match="_base_store_params"):
        SqlEngine({"person": ds})
    with pytest.raises(ValueError, match="_base_store_params"):
        CypherEngine(CONFIG, {"Person": ds}, use_csr=False)

    # _namespace_client without _table_id must be rejected (never fall back to URI).
    ns = ControlledNamespace(str(root))
    ds_missing_id = lance.dataset(namespace_client=ns, table_id=["person"])
    ds_missing_id._table_id = None
    with pytest.raises(ValueError, match="_table_id"):
        SqlEngine({"person": ds_missing_id})

    # _table_id without _namespace_client must also be rejected.
    ds_missing_client = lance.dataset(namespace_client=ns, table_id=["person"])
    ds_missing_client._namespace_client = None
    with pytest.raises(ValueError, match="_namespace_client"):
        SqlEngine({"person": ds_missing_client})


def test_genuine_lance_open_error_is_not_masked_by_sql_engine(wide_graph, monkeypatch):
    _, person_path, _ = wide_graph
    ds = lance.dataset(person_path)
    _forbid_to_table(ds, monkeypatch)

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
