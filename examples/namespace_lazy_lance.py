"""Query namespace-opened Lance datasets lazily with CypherEngine and SqlEngine.

Demonstrates:
- Unmanaged and catalogue-managed (``managed_versioning=True``) namespace opens.
- Hierarchical table IDs, version pinning across writes, and explicit
  ``checkout_latest()`` refresh (which queries ``list_table_versions`` on managed
  tables).
- Failing closed on revoked access and unsupported ``_base_store_params`` without
  calling ``to_table()`` or falling back to ambient credentials.
"""

from __future__ import annotations

import tempfile
from pathlib import Path

import lance
import pyarrow as pa
from lance.namespace import DirectoryNamespace
from lance_csr import CypherEngine, GraphConfig, SqlEngine
from lance_namespace import (
    DescribeTableRequest,
    DescribeTableResponse,
    DescribeTableVersionRequest,
    DescribeTableVersionResponse,
    LanceNamespace,
    ListTableVersionsRequest,
    ListTableVersionsResponse,
    PermissionDeniedError,
    TableVersion,
    TableVersionNotFoundError,
)


def _find_manifest(table_dir: Path, version: int) -> Path:
    versions_dir = table_dir / "_versions"
    v1_name = f"{version}.manifest"
    v2_name = f"{(2**64 - 1) - version:020d}.manifest"
    for path in versions_dir.iterdir():
        if path.name in (v1_name, v2_name):
            return path
    raise FileNotFoundError(f"manifest for version {version} not found")


class GuardedNamespace(LanceNamespace):
    """Wraps a DirectoryNamespace with revocable read access."""

    def __init__(self, root: str) -> None:
        self._inner = DirectoryNamespace(root=root)
        self.allowed = True

    def namespace_id(self) -> str:
        return "guarded-example"

    def describe_table(self, request: DescribeTableRequest) -> DescribeTableResponse:
        if not self.allowed:
            raise PermissionDeniedError("Caller access revoked")
        return self._inner.describe_table(request)


class ManagedCatalogExample(LanceNamespace):
    """Minimal managed-versioning namespace exposing a catalogue-only v2 manifest."""

    def __init__(self, location: str, versions: list[TableVersion]) -> None:
        self._location = location
        self._versions = versions

    def namespace_id(self) -> str:
        return "managed-example"

    def describe_table(self, request: DescribeTableRequest) -> DescribeTableResponse:
        return DescribeTableResponse(
            location=self._location,
            managed_versioning=True,
        )

    def list_table_versions(
        self, request: ListTableVersionsRequest
    ) -> ListTableVersionsResponse:
        if isinstance(request, dict):
            request = ListTableVersionsRequest.model_validate(request)
        versions = sorted(
            self._versions, key=lambda tv: tv.version, reverse=bool(request.descending)
        )
        if request.limit is not None:
            versions = versions[: request.limit]
        return ListTableVersionsResponse(versions=versions)

    def describe_table_version(
        self, request: DescribeTableVersionRequest
    ) -> DescribeTableVersionResponse:
        if isinstance(request, dict):
            request = DescribeTableVersionRequest.model_validate(request)
        chosen = next(
            (tv for tv in self._versions if tv.version == request.version), None
        )
        if chosen is None:
            raise TableVersionNotFoundError(f"version {request.version} not found")
        return DescribeTableVersionResponse(version=chosen)


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        person_path = root / "person.lance"
        knows_path = root / "knows.lance"
        lance.write_dataset(
            pa.table({"id": [1, 2, 3], "name": ["Alice", "Bob", "Carol"]}),
            person_path,
        )
        lance.write_dataset(
            pa.table({"src": [1, 2], "dst": [2, 3]}),
            knows_path,
        )

        # 1. Unmanaged namespace: lazy SQL + Cypher, pinning, refresh, fail-closed.
        ns = GuardedNamespace(str(root))
        person = lance.dataset(namespace_client=ns, table_id=["person"])
        knows = lance.dataset(namespace_client=ns, table_id=["knows"])

        config = (
            GraphConfig.builder()
            .node_table("Person", "id")
            .rel_table("KNOWS", "Person", "Person", "src", "dst")
            .build()
        )

        sql_engine = SqlEngine({"person": person, "knows": knows})
        cypher_engine = CypherEngine(
            config,
            {"Person": person, "KNOWS": knows},
            use_csr=False,
            persist_csr=False,
        )

        print(
            "SQL join:",
            sql_engine.execute(
                "SELECT a.name AS src, b.name AS dst "
                "FROM knows k "
                "JOIN person a ON a.id = k.src "
                "JOIN person b ON b.id = k.dst "
                "ORDER BY a.id"
            ).to_pylist(),
        )
        print(
            "Cypher traversal:",
            cypher_engine.execute(
                "MATCH (a:Person)-[:KNOWS]->(b:Person) "
                "RETURN a.name AS src, b.name AS dst ORDER BY a.id"
            ).to_pylist(),
        )

        # Append v2; engines stay pinned until checkout_latest().
        lance.write_dataset(
            pa.table({"id": [4], "name": ["Dave"]}),
            person_path,
            mode="append",
        )
        print(
            "Before checkout_latest:",
            cypher_engine.execute("MATCH (p:Person) RETURN count(*) AS n").to_pylist(),
        )
        cypher_engine.checkout_latest()
        print(
            "After checkout_latest:",
            cypher_engine.execute("MATCH (p:Person) RETURN count(*) AS n").to_pylist(),
        )

        # Revoking access fails closed on the next checkout_latest().
        ns.allowed = False
        try:
            cypher_engine.checkout_latest()
        except ValueError as err:
            print("Failed closed as expected:", err)

        # 2. Managed versioning: move v2's manifest out of `_versions/` so only the
        # catalogue's version endpoints can discover it.
        v1_manifest = _find_manifest(person_path, 1)
        v2_orig = _find_manifest(person_path, 2)
        managed_dir = person_path / "catalog_manifests"
        managed_dir.mkdir()
        v2_hidden = managed_dir / "v2.manifest"
        v2_orig.rename(v2_hidden)

        managed_ns = ManagedCatalogExample(
            str(person_path),
            [
                TableVersion(version=1, manifest_path=str(v1_manifest).lstrip("/")),
                TableVersion(version=2, manifest_path=str(v2_hidden).lstrip("/")),
            ],
        )
        pinned_v1 = lance.dataset(
            namespace_client=managed_ns,
            table_id=["org", "archive", "person"],
            version=1,
        )
        managed_sql = SqlEngine({"person": pinned_v1})
        print(
            "Managed v1 pinned:",
            managed_sql.execute("SELECT count(*) AS n FROM person").to_pylist(),
        )
        managed_sql.checkout_latest()
        print(
            "Managed after checkout_latest (v2):",
            managed_sql.execute("SELECT count(*) AS n FROM person").to_pylist(),
        )

        # 3. Unsupported `_base_store_params` fails closed instead of reading memory.
        unsupported = lance.dataset(
            person_path, base_store_params={str(person_path): {}}
        )
        try:
            SqlEngine({"person": unsupported})
        except ValueError as err:
            print("Unsupported _base_store_params rejected:", err)


if __name__ == "__main__":
    main()
