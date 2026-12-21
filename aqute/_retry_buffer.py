import asyncio
import heapq
from itertools import count
from typing import Generic

from aqute.task import AquteTask, TData, TResult


class _RetryBuffer(Generic[TData, TResult]):
    """Hold a run's admitted work until its terminal result is queued."""

    def __init__(self, input_size: int, workers: int, use_priority: bool):
        self._input_size = input_size
        self._capacity = input_size + workers
        self._use_priority = use_priority
        self._ready: list[tuple[int, int, AquteTask[TData, TResult], int]] = []
        self._delayed: list[tuple[float, int, AquteTask[TData, TResult], int]] = []
        self._sequence = count()
        self._reserved = 0
        self._changed = asyncio.Event()
        self._ready_available = asyncio.Semaphore(0)
        self._deadline_changed = asyncio.Event()
        self._closed = False

    def _make_ready(
        self, task: AquteTask[TData, TResult], failed_attempts: int
    ) -> None:
        priority = task._priority if self._use_priority else 0
        heapq.heappush(
            self._ready, (priority, next(self._sequence), task, failed_attempts)
        )
        self._ready_available.release()

    def _promote_due(self, now: float) -> None:
        while self._delayed and self._delayed[0][0] <= now:
            _, _, task, failed_attempts = heapq.heappop(self._delayed)
            self._make_ready(task, failed_attempts)

    def full(self) -> bool:
        if self._delayed:
            self._promote_due(asyncio.get_running_loop().time())
        return self._input_size > 0 and (
            len(self._ready) >= self._input_size or self._reserved >= self._capacity
        )

    def qsize(self) -> int:
        return len(self._ready) + len(self._delayed)

    def try_put(self, task: AquteTask[TData, TResult]) -> bool:
        if self._closed:
            # The supervisor reports the run's outcome to the submitting caller.
            raise asyncio.CancelledError
        if self.full():
            return False
        self._reserved += 1
        self._make_ready(task, 0)
        return True

    async def put(self, task: AquteTask[TData, TResult]) -> None:
        while not self.try_put(task):
            self._changed.clear()
            await self._changed.wait()

    async def get(self) -> tuple[AquteTask[TData, TResult], int]:
        loop = asyncio.get_running_loop()
        self._promote_due(loop.time())
        await self._ready_available.acquire()
        # A new deadline can expire while this worker waits for a ready slot.
        self._promote_due(loop.time())
        _, _, task, failed_attempts = heapq.heappop(self._ready)
        self._changed.set()
        return task, failed_attempts

    async def run_deadlines(self) -> None:
        loop = asyncio.get_running_loop()
        while True:
            self._promote_due(loop.time())
            self._deadline_changed.clear()
            if self._delayed:
                try:
                    async with asyncio.timeout_at(self._delayed[0][0]):
                        await self._deadline_changed.wait()
                except TimeoutError:
                    pass
            else:
                await self._deadline_changed.wait()

    def retry(
        self, task: AquteTask[TData, TResult], failed_attempts: int, delay: float
    ) -> None:
        now = asyncio.get_running_loop().time()
        self._promote_due(now)
        if delay == 0:
            self._make_ready(task, failed_attempts)
            return
        deadline = now + delay
        if not self._delayed or deadline < self._delayed[0][0]:
            self._deadline_changed.set()
        heapq.heappush(
            self._delayed, (deadline, next(self._sequence), task, failed_attempts)
        )

    def task_done(self) -> None:
        self._reserved -= 1
        self._changed.set()

    async def join(self) -> None:
        while self._reserved:
            self._changed.clear()
            await self._changed.wait()

    def close(self) -> None:
        # Foreman stops workers before closing their buffer.
        self._closed = True
        self._ready.clear()
        self._delayed.clear()
        self._reserved = 0
        self._changed.set()
