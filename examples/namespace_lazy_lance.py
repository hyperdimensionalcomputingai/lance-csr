"""Query namespace-opened Lance datasets lazily with CypherEngine and SqlEngine.

Demonstrates:
- Opening Lance datasets through a ``lance_namespace.LanceNamespace`` client.
- Passing those handles directly to ``SqlEngine`` and ``CypherEngine`` with
  ``use_csr=False`` and ``persist_csr=False`` so rows are scanned lazily.
- Version pinning across writes until ``checkout_latest()`` re-describes the table.
- Failing closed when the namespace denies access instead of reading into memory.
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
    LanceNamespace,
    PermissionDeniedError,
)


class GuardedNamespace(LanceNamespace):
    """Wraps a DirectoryNamespace with revocable read access."""

    def __init__(self, root: str) -> None:
        self._inner = DirectoryNamespace(root=root)
        self.allowed = True
        self.describe_calls = 0

    def namespace_id(self) -> str:
        return "guarded-example"

    def describe_table(self, request: DescribeTableRequest) -> DescribeTableResponse:
        self.describe_calls += 1
        if not self.allowed:
            raise PermissionDeniedError("Caller access revoked")
        return self._inner.describe_table(request)


def main() -> None:
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        lance.write_dataset(
            pa.table({"id": [1, 2, 3], "name": ["Alice", "Bob", "Carol"]}),
            root / "person.lance",
        )
        lance.write_dataset(
            pa.table({"src": [1, 2], "dst": [2, 3]}),
            root / "knows.lance",
        )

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
            config, {"Person": person, "KNOWS": knows}, use_csr=False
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

        # Append a new row; engines stay pinned until checkout_latest().
        lance.write_dataset(
            pa.table({"id": [4], "name": ["Dave"]}),
            root / "person.lance",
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


if __name__ == "__main__":
    main()
