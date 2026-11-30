"""Resolving table names to Lance datasets in a directory."""

from __future__ import annotations

from typing import final

from ._internal import graph as _graph


@final
class DirNamespace:
    """Resolves each table name to the Lance dataset `<base_uri>/<name>.lance`.

    A LanceDB database directory has this layout, locally or on an object store. Pass it
    to [`CypherEngine`][lance_csr.CypherEngine] in place of the `datasets` dict, or to
    `CypherQuery.execute_with_namespace`. See [Tables created with
    LanceDB](lance.md#tables-created-with-lancedb).

    Parameters
    ----------
    base_uri : str
        The directory that holds the datasets: a local path or an object-store URI such
        as `s3://bucket/mydb`.
    storage_options : dict[str, str] or None
        Lance storage options (credentials, region, endpoint) for every dataset it
        opens. `None` uses the environment's defaults, such as the `AWS_*` variables.
    """

    __slots__ = ("_inner",)
    _inner: _graph.DirNamespace

    def __init__(
        self, base_uri: str, storage_options: dict[str, str] | None = None
    ) -> None:
        self._inner = _graph.DirNamespace(base_uri, storage_options)

    @property
    def base_uri(self) -> str:
        """The directory that holds the datasets."""
        return self._inner.base_uri

    @property
    def storage_options(self) -> dict[str, str]:
        """The Lance storage options every dataset opens with."""
        return self._inner.storage_options
