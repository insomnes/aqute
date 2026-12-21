"""Coordinate admission, dispatch, and cancellation within one engine run."""

import asyncio
from collections.abc import Coroutine
from dataclasses import dataclass
from typing import Any


class DispatchStoppedError(Exception):
    """Worker exit when the run has stopped dispatching attempts."""


@dataclass
class State:
    """Cancellation shared by the producer, the result reader and the workers.

    A helper can close dispatch while existing handlers still run normally.
    Only worker shutdown changes how handler cleanup errors propagate.
    """

    requeue: bool = False
    load: asyncio.Task[None] | None = None
    supervisor: asyncio.Task[None] | None = None
    reader: tuple[asyncio.Task[Any], int] | None = None
    producer_stopping: bool = False
    shutdown_requested: bool = False

    def shutdown_started(self) -> bool:
        # Cancellation can reach the load before it reaches the worker group.
        return self.requeue and (
            self.shutdown_requested
            or (self.load is not None and self.load.cancelling() > 0)
            or (self.supervisor is not None and self.supervisor.cancelling() > 0)
        )

    def check_dispatch(self) -> None:
        if not self.requeue:
            return
        # A worker can wake before the cancelled reader enters cleanup.
        if self.producer_stopping or self.shutdown_started():
            raise DispatchStoppedError
        if self.reader is not None:
            task, baseline = self.reader
            if task.cancelling() > baseline:
                raise DispatchStoppedError

    async def wait_for_result_change(self, changed: asyncio.Event) -> None:
        changed.clear()
        if not self.requeue:
            await changed.wait()
            return
        # Each anext() can run in a different task with prior cancellations.
        caller = asyncio.current_task()
        assert caller is not None
        self.reader = caller, caller.cancelling()
        try:
            await changed.wait()
        finally:
            self.reader = None

    def producer_failed(self) -> None:
        """Interrupt the run even while the reader holds a yielded result."""
        if self.requeue and not self.producer_stopping:
            self.producer_stopping = True
            if self.load is not None and not self.load.cancelling():
                self.load.cancel()

    async def stop_producer(self, producer: asyncio.Task[None]) -> None:
        # Close dispatch before source cleanup can release a worker.
        # A failing producer already owns its source cleanup.
        if not self.producer_stopping:
            self.producer_stopping = True
            producer.cancel()
        await wait_for_cleanup(producer)


async def wait_for_cleanup(task: asyncio.Task[None]) -> None:
    """Consume the owned task's cancellation while preserving the caller's."""
    caller = asyncio.current_task()
    assert caller is not None
    cancelling = caller.cancelling()
    try:
        await task
    except asyncio.CancelledError:
        if caller.cancelling() > cancelling:
            raise


async def admit_while_running(
    put: Coroutine[Any, Any, None], run: asyncio.Task[None]
) -> bool:
    """Wait for capacity or return False so the caller can report the run's outcome."""
    admission = asyncio.create_task(put)
    try:
        await asyncio.wait((admission, run), return_when=asyncio.FIRST_COMPLETED)
        if run.done():
            return False
        await admission
        return True
    finally:
        # Some Python 3.14 releases retain this task on a pending supervisor.
        # https://github.com/python/cpython/issues/152569
        discard = getattr(asyncio, "future_discard_from_awaited_by", None)
        if discard is not None:
            discard(run, asyncio.current_task())
        admission.cancel()
        await wait_for_cleanup(admission)
