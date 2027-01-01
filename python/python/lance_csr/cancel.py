"""Cooperative cancellation for streaming queries."""

from __future__ import annotations

from typing import final

from ._internal import graph as _graph


@final
class CancellationToken:
    """Thread-safe signal for cooperatively cancelling a streaming query.

    Pass a token as `cancel=token` to
    [`CypherEngine.execute_batches`][lance_csr.CypherEngine.execute_batches] or
    [`SqlEngine.execute_batches`][lance_csr.SqlEngine.execute_batches]. A second
    thread calls [`cancel`][lance_csr.CancellationToken.cancel] to signal the
    query without touching or closing the `pyarrow.RecordBatchReader` from another
    thread.

    Calling `cancel()` is idempotent and leaves unrelated queries on the same
    engine running. Once cancelled:

    - Calling `execute_batches(..., cancel=token)` before planning finishes raises
      `RuntimeError` with message `Query cancelled`.
    - Reading from an active stream raises `pyarrow.ArrowInvalid` containing
      `Query cancelled`, releases the stream, and wakes a pending read where
      cooperative execution permits.
    - If both `timeout` and `cancel` trigger, an expired `timeout` raises
      `TimeoutError` / `Query timeout exceeded` instead.
    - Calling `cancel()` after a stream has already finished is a no-op and does
      not alter the completed reader.

    Cancellation is cooperative: pending reads wake immediately when waiting on
    async I/O or between yielding operators, while a tight CPU-bound operator
    may finish its current batch before observing the signal.

    Examples
    --------
    ```python
    import threading
    from lance_csr import CancellationToken

    token = CancellationToken()
    timer = threading.Timer(0.1, token.cancel)
    timer.start()
    try:
        reader = engine.execute_batches("MATCH (p:Person) RETURN p.id", cancel=token)
        for batch in reader:
            pass
    finally:
        timer.cancel()
    ```
    """

    __slots__ = ("_inner",)
    _inner: _graph.CancellationToken

    def __init__(self) -> None:
        self._inner = _graph.CancellationToken()

    def cancel(self) -> None:
        """Signal cancellation.

        Safe to call from any thread and safe to call multiple times. Does not
        close or mutate any `RecordBatchReader` directly.
        """
        self._inner.cancel()

    @property
    def is_cancelled(self) -> bool:
        """Whether [`cancel`][lance_csr.CancellationToken.cancel] has been called."""
        return self._inner.is_cancelled

    def __repr__(self) -> str:
        return repr(self._inner)
