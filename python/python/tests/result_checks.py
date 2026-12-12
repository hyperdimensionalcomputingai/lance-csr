# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: Copyright The lance-csr Authors

"""Compare Arrow query results under the ordering guarantees of the query."""

from collections import Counter

import pyarrow as pa


def _freeze(value):
    if isinstance(value, dict):
        return tuple((k, _freeze(v)) for k, v in sorted(value.items()))
    if isinstance(value, list):
        return tuple(map(_freeze, value))
    return value


def _rows(table):
    # Work by position so even duplicate projection names retain both values.
    return [
        tuple(map(_freeze, row))
        for row in zip(*(col.to_pylist() for col in table.columns), strict=True)
    ]


def assert_result(actual: pa.Table, expected: pa.Table, *, ordered: bool = False):
    """Use ordered=True only for a total order, including any tie breakers."""
    assert actual.schema == expected.schema, (actual.schema, expected.schema)
    got, want = _rows(actual), _rows(expected)
    if ordered:
        assert got == want
    else:
        assert Counter(got) == Counter(want)


def assert_limit(
    actual: pa.Table, full: pa.Table, limit: int, *, order_by: str | None = None
):
    """Check arbitrary LIMIT or ascending top-k on one non-null sort key."""
    assert actual.schema == full.schema, (actual.schema, full.schema)
    assert len(actual) == min(limit, len(full))
    extra = Counter(_rows(actual)) - Counter(_rows(full))
    assert not extra, extra
    if order_by is not None:
        # Membership plus the ordered key prefix permits any valid tie selection.
        assert (
            actual[order_by].to_pylist() == sorted(full[order_by].to_pylist())[:limit]
        )
