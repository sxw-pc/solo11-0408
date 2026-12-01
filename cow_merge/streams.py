"""Bounded working-set accounting and lease-based lazy streams.

The bounded merge engine never materializes a full block dictionary while
evaluating long event histories.  Every decoded block, operation context and
staged output entry is charged to a :class:`WorkingSet`; once the configured
budget is exceeded the reader refuses further access by raising
:class:`WorkingSetExceeded`.  Values travel inside :class:`Lease` objects that
must be released explicitly, so a consumer that silently accumulates decoded
blocks (for example a hidden ``list(stream)``) trips the budget instead of
sneaking past it.
"""

from __future__ import annotations

from contextlib import contextmanager
from typing import Any, Iterable, Iterator


class WorkingSetExceeded(RuntimeError):
    """The bounded reader refuses access beyond the working-set budget."""


class LeaseExpired(RuntimeError):
    """A released lease was accessed again or released twice."""


class WorkingSet:
    """Counts active decoded blocks, operation contexts and staging state.

    ``budget=None`` means unbounded (accounting still runs, nothing raises).
    """

    KINDS = ("blocks", "ops", "staging")

    def __init__(self, budget: int | None = None):
        self.budget = budget
        self.counts = {kind: 0 for kind in self.KINDS}
        self.peak_by_kind = {kind: 0 for kind in self.KINDS}
        self.peak = 0

    @property
    def used(self) -> int:
        return sum(self.counts.values())

    def acquire(self, kind: str) -> None:
        if kind not in self.counts:
            raise ValueError(f"unknown working-set kind: {kind}")
        self.counts[kind] += 1
        self.peak_by_kind[kind] = max(self.peak_by_kind[kind], self.counts[kind])
        self.peak = max(self.peak, self.used)
        if self.budget is not None and self.used > self.budget:
            self.counts[kind] -= 1
            raise WorkingSetExceeded(
                f"working-set budget {self.budget} exceeded while acquiring {kind}")

    def release(self, kind: str) -> None:
        if kind not in self.counts:
            raise ValueError(f"unknown working-set kind: {kind}")
        if self.counts[kind] <= 0:
            raise WorkingSetExceeded(f"working-set {kind} released below zero")
        self.counts[kind] -= 1

    @contextmanager
    def block(self) -> Iterator[None]:
        self.acquire("blocks")
        try:
            yield
        finally:
            self.release("blocks")

    @contextmanager
    def op(self) -> Iterator[None]:
        self.acquire("ops")
        try:
            yield
        finally:
            self.release("ops")

    @contextmanager
    def stage(self) -> Iterator[None]:
        self.acquire("staging")
        try:
            yield
        finally:
            self.release("staging")


class Lease:
    """One decoded item held against the working set until released."""

    __slots__ = ("_key", "_value", "_ws", "_live")

    def __init__(self, ws: WorkingSet | None, key: Any, value: Any):
        self._ws = ws
        self._key = key
        self._value = value
        self._live = True

    def _check(self) -> None:
        if not self._live:
            raise LeaseExpired("block lease was already released")

    @property
    def key(self) -> Any:
        self._check()
        return self._key

    @property
    def value(self) -> Any:
        self._check()
        return self._value

    @property
    def live(self) -> bool:
        return self._live

    def release(self) -> None:
        self._check()
        self._live = False
        if self._ws is not None:
            self._ws.release("blocks")


class LeaseStream:
    """Sequential lazy reader; each produced item is a lease.

    There is deliberately no ``__iter__``: consumers must pull ``next()`` and
    ``release()`` explicitly, so holding more leases than the working-set
    budget allows is always detected.
    """

    def __init__(self, ws: WorkingSet | None, items: Iterable):
        self._ws = ws
        self._it: Iterator = iter(items)

    def next(self) -> Lease | None:
        try:
            key, value = next(self._it)
        except StopIteration:
            return None
        if self._ws is not None:
            self._ws.acquire("blocks")
        return Lease(self._ws, key, value)


def lease_stream(ws: WorkingSet | None, items: Iterable) -> LeaseStream:
    return LeaseStream(ws, items)


def drain(stream: LeaseStream) -> Iterator:
    """Yield ``(key, value)`` pairs, releasing each lease right after use.

    At most one lease is held at a time, so draining stays inside the same
    working-set budget as any other sequential consumer.
    """
    while True:
        lease = stream.next()
        if lease is None:
            return
        item = (lease.key, lease.value)
        lease.release()
        yield item
