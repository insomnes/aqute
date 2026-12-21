"""Retry decisions for both modes and scheduling for requeued attempts."""

import asyncio
import heapq
import math
from collections.abc import Callable
from dataclasses import dataclass
from itertools import count
from typing import Generic, NamedTuple

from aqute.task import AquteTask, TData, TResult

_ErrorTypes = type[Exception] | tuple[type[Exception], ...] | None


@dataclass(frozen=True)
class ErrorFilter:
    """Apply Aqute's exception filters and remaining retry budget."""

    include: _ErrorTypes
    exclude: _ErrorTypes

    def __call__(self, task: AquteTask) -> bool:
        if self.exclude and isinstance(task.error, self.exclude):
            return False
        if self.include is not None and not isinstance(task.error, self.include):
            return False
        return task._remaining_tries > 0


def next_delay(
    task: AquteTask[TData, TResult],
    attempt: int,
    retry_filter: Callable[[AquteTask[TData, TResult]], bool] | None,
    retry_delay: Callable[[int, Exception], float] | None,
) -> float | None:
    """Prepare the next attempt, or leave the terminal outcome on the task."""
    error = task.error
    if error is None or retry_filter is None:
        return None
    # Direct Foreman callers can supply a filter with its own retry budget.
    task._remaining_tries -= 1
    if not retry_filter(task):
        return None
    delay = 0.0 if retry_delay is None else retry_delay(attempt, error)
    if not math.isfinite(delay) or delay < 0:
        raise ValueError("retry_delay must return finite, nonnegative seconds")
    task.error = None
    return delay


class _Entry(NamedTuple, Generic[TData, TResult]):
    # Ready entries sort by priority. Delayed entries sort by deadline.
    sort_key: int | float
    sequence: int
    task: AquteTask[TData, TResult]
    attempt: int


class RetryQueue(Generic[TData, TResult]):
    """Schedule attempts and account for admitted tasks in one run.

    Each task holds one reservation from admission through terminal publication.
    A retry moves back to a queue with the same reservation.
    """

    def __init__(self, input_size: int, workers: int, use_priority: bool):
        self._input_size = input_size
        self._reservation_limit = input_size + workers
        self._use_priority = use_priority
        self._ready: list[_Entry[TData, TResult]] = []
        self._delayed: list[_Entry[TData, TResult]] = []
        self._sequence = count()
        self._reserved = 0
        self._capacity_changed = asyncio.Event()
        self._ready_attempts = asyncio.Semaphore(0)
        self._earlier_deadline = asyncio.Event()
        self._closed = False

    def _make_ready(self, task: AquteTask[TData, TResult], attempt: int) -> None:
        priority = task._priority if self._use_priority else 0
        heapq.heappush(
            self._ready, _Entry(priority, next(self._sequence), task, attempt)
        )
        self._ready_attempts.release()

    def _promote_due(self) -> None:
        if not self._delayed:
            return
        now = asyncio.get_running_loop().time()
        while self._delayed and self._delayed[0].sort_key <= now:
            entry = heapq.heappop(self._delayed)
            self._make_ready(entry.task, entry.attempt)

    def qsize(self) -> int:
        return len(self._ready) + len(self._delayed)

    def empty(self) -> bool:
        return not self._ready and not self._delayed

    def put_nowait(self, task: AquteTask[TData, TResult]) -> None:
        if self._closed:
            # The supervisor reports the run's outcome to the submitting caller.
            raise asyncio.CancelledError
        # Promotion and admission must be a single decision. A due retry
        # can fill the last ready slot even though no producer ran.
        self._promote_due()
        if self._input_size > 0 and (
            len(self._ready) >= self._input_size
            or self._reserved >= self._reservation_limit
        ):
            raise asyncio.QueueFull
        self._reserved += 1
        self._make_ready(task, attempt=1)

    async def put(self, task: AquteTask[TData, TResult]) -> None:
        while True:
            try:
                self.put_nowait(task)
                return
            except asyncio.QueueFull:
                self._capacity_changed.clear()
                await self._capacity_changed.wait()

    async def get(self) -> tuple[AquteTask[TData, TResult], int]:
        # Wake one worker per ready attempt. Select by priority only after
        # waking, since a higher-priority retry may have become eligible.
        await self._ready_attempts.acquire()
        self._promote_due()
        entry = heapq.heappop(self._ready)
        self._capacity_changed.set()
        return entry.task, entry.attempt

    def retry(
        self, task: AquteTask[TData, TResult], attempt: int, delay: float
    ) -> None:
        """Schedule a retry using the task's existing reservation."""
        if delay == 0:
            self._promote_due()
            self._make_ready(task, attempt)
            return
        deadline = asyncio.get_running_loop().time() + delay
        entry = _Entry(deadline, next(self._sequence), task, attempt)
        heapq.heappush(self._delayed, entry)
        if self._delayed[0] is entry:
            self._earlier_deadline.set()

    async def run_deadlines(self) -> None:
        """One waiter per run handles the earliest deadline for all workers."""
        while True:
            self._promote_due()
            self._earlier_deadline.clear()
            deadline = self._delayed[0].sort_key if self._delayed else None
            try:
                async with asyncio.timeout_at(deadline):
                    await self._earlier_deadline.wait()
            except TimeoutError:
                pass

    def task_done(self) -> None:
        self._reserved -= 1
        self._capacity_changed.set()

    async def join(self) -> None:
        while self._reserved:
            self._capacity_changed.clear()
            await self._capacity_changed.wait()

    def close(self) -> None:
        # Foreman stops workers before closing their buffer.
        self._closed = True
        self._ready.clear()
        self._delayed.clear()
        self._reserved = 0
        self._capacity_changed.set()
