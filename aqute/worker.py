import asyncio
import logging
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from itertools import count
from typing import Any, Generic

from aqute import _retry, _run
from aqute.errors import AquteError, AquteTaskTimeoutError
from aqute.ratelimiter import RateLimiter
from aqute.task import AquteTask, AquteTaskQueueType, TData, TResult

logger = logging.getLogger("aqute.worker")

_InputQueue = AquteTaskQueueType[TData, TResult] | _retry.RetryQueue[TData, TResult]


@dataclass
class _WorkerCounters:
    running: int = 0
    succeeded: int = 0
    failed: int = 0
    retries: int = 0

    def reset(self) -> None:
        self.running = self.succeeded = self.failed = self.retries = 0


class Worker(Generic[TData, TResult]):
    def __init__(
        self,
        name: str,
        handle_coro: Callable[[TData], Coroutine[Any, Any, TResult]],
        input_q: _InputQueue[TData, TResult],
        output_q: AquteTaskQueueType[TData, TResult],
        rate_limiter: RateLimiter | None = None,
        task_timeout_seconds: int | float | None = None,
        *,
        retry_filter: Callable[[AquteTask[TData, TResult]], bool] | None = None,
        retry_delay: Callable[[int, Exception], float] | None = None,
        _counters: _WorkerCounters | None = None,
        _results_changed: asyncio.Event | None = None,
        _state: _run.State | None = None,
    ):
        self.handle_coro = handle_coro
        self.input_q = input_q
        self.output_q = output_q
        self.name = name

        self.rate_limiter = rate_limiter
        self.task_timeout_seconds = task_timeout_seconds
        self._retry_filter = retry_filter
        self._retry_delay = retry_delay
        self._counters = _counters if _counters is not None else _WorkerCounters()
        self._results_changed = _results_changed
        self._state = _run.State() if _state is None else _state

    async def run(self) -> None:
        queue = self.input_q
        if isinstance(queue, _retry.RetryQueue):
            await self._run_requeued(queue)
            return
        while True:
            task = await queue.get()
            try:
                await self._process(task)
            finally:
                queue.task_done()
                del task

    async def _run_requeued(self, queue: _retry.RetryQueue[TData, TResult]) -> None:
        while True:
            self._state.check_dispatch()
            task, attempt = await queue.get()
            self._state.check_dispatch()
            delay = await self._process(task, attempt)
            if delay is None:
                queue.task_done()
            else:
                queue.retry(task, attempt + 1, delay)
                # Yield even when a zero-delay retry and its handler never block.
                await asyncio.sleep(0)
            del task

    async def _process(
        self, task: AquteTask[TData, TResult], attempt: int | None = None
    ) -> float | None:
        """Count one occupied worker for an inline task or a requeued attempt."""
        self._counters.running += 1
        try:
            logger.debug("Worker %s got task %s", self.name, task.task_id)
            if attempt is not None:
                return await self._handle_attempt(task, attempt)
            await self.handle_task(task)
            return None
        except asyncio.CancelledError as exc:
            worker = asyncio.current_task()
            assert worker is not None
            if worker.cancelling() or self._state.shutdown_started():
                raise
            # TaskGroup ignores child cancellation. A cancelled dependency
            # must still fail the run when nobody requested shutdown.
            raise AquteError(
                f"Worker {self.name} on task {task.task_id} cancelled unexpectedly"
            ) from exc
        finally:
            self._counters.running -= 1

    async def handle_task(self, task: AquteTask[TData, TResult]) -> None:
        """Run a task, including inline retries, through result publication."""
        for attempt in count(1):
            delay = await self._handle_attempt(task, attempt)
            if delay is None:
                return
            await asyncio.sleep(delay)

    async def _handle_attempt(
        self, task: AquteTask[TData, TResult], attempt: int
    ) -> float | None:
        """Publish a terminal result or return the delay before another attempt."""
        if self.rate_limiter is not None:
            await self.rate_limiter.acquire(name=self.name, task=task)
        self._state.check_dispatch()

        timeout: asyncio.Timeout | None = None
        try:
            if self.task_timeout_seconds is not None and self.task_timeout_seconds <= 0:
                raise AquteTaskTimeoutError(f"Task {task.task_id} timed out")
            if attempt > 1:
                self._counters.retries += 1
            if self.task_timeout_seconds is None:
                task.result = await self.handle_coro(task.data)
            else:
                async with asyncio.timeout(self.task_timeout_seconds) as timeout:
                    task.result = await self.handle_coro(task.data)
        except Exception as exc:
            if self._state.shutdown_requested:
                raise
            if (
                isinstance(exc, TimeoutError)
                and timeout is not None
                and timeout.expired()
            ):
                exc = AquteTaskTimeoutError(f"Task {task.task_id} timed out")
            logger.warning(
                f"Worker {self.name} on {task.task_id} got error: "
                f"{exc.__class__}: {exc}"
            )
            task.error = exc

        delay = _retry.next_delay(task, attempt, self._retry_filter, self._retry_delay)
        if delay is None:
            await self._publish_result(task)
        return delay

    async def _publish_result(self, task: AquteTask[TData, TResult]) -> None:
        if task.error is None:
            self._counters.succeeded += 1
        else:
            self._counters.failed += 1
        await self.output_q.put(task)
        if self._results_changed is not None:
            self._results_changed.set()


class Foreman(Generic[TData, TResult]):
    """Manage asyncio workers with shared input and output queues.

    Submit `AquteTask` objects and inspect `error` and `result` after processing.
    This layer does not set `success`; successful results cannot be read with
    `unwrap()`. Prefer `Aqute` for the managed terminal-result contract.
    """

    def __init__(
        self,
        handle_coro: Callable[[TData], Coroutine[Any, Any, TResult]],
        workers_count: int,
        rate_limiter: RateLimiter | None = None,
        input_task_queue_size: int = 0,
        use_priority_queue: bool = False,
        task_timeout_seconds: int | float | None = None,
        *,
        output_task_queue_size: int = 0,
        retry_filter: Callable[[AquteTask[TData, TResult]], bool] | None = None,
        retry_delay: Callable[[int, Exception], float] | None = None,
        _retry_requeue: bool = False,
    ):
        """Configure workers without starting their asyncio tasks.

        Args:
            handle_coro: Async handler called with `task.data` on each attempt.
            workers_count: Maximum occupied workers. Must be at least one.
            rate_limiter: Limiter acquired before every attempt, including retries.
                `None` disables rate limiting.
            input_task_queue_size: Maximum pending input items.
                Nonpositive values mean unlimited.
            use_priority_queue: Order pending inputs by task priority.
                Use `Aqute.add_task()` to configure priority through a public API.
            task_timeout_seconds: Timeout in seconds per handler attempt,
                excluding limiter and retry waits. `None` disables it.
                Expiry is stored as `AquteTaskTimeoutError`; a nonpositive value
                prevents handler invocation.
            output_task_queue_size: Maximum buffered worker results.
                Nonpositive values mean unlimited. Consume results while
                awaiting `finalize()`.
            retry_filter: Decide whether a failed task gets another attempt after
                decrementing its internal remaining-tries value. `None` disables
                retries. This callback owns the retry policy; `Foreman` does not
                impose a retry limit. Use `Aqute` for a configured retry budget.
            retry_delay: Map the 1-based failed-attempt number and exception to
                finite, nonnegative seconds before a permitted retry.
                `None` means zero delay. Invalid values or callback errors fail
                the worker group.

        Raises:
            ValueError: If `workers_count` is less than one.
        """
        if workers_count < 1:
            raise ValueError("workers_count must be at least 1")
        self._handle_coro = handle_coro
        self._workers_count = workers_count
        self._rate_limiter = rate_limiter

        self._input_task_queue_size = input_task_queue_size
        self._use_priority_queue = use_priority_queue

        self._task_timeout_seconds = task_timeout_seconds
        self._output_task_queue_size = output_task_queue_size
        self._retry_filter = retry_filter
        self._retry_delay = retry_delay
        self._retry_requeue = _retry_requeue
        self._counters = _WorkerCounters()
        self._prepare_run(input_task_queue_size, output_task_queue_size)

    def start(self) -> None:
        """Start worker asyncio tasks on the running event loop.

        Repeated calls do not start another group before cleanup resets it.

        Raises:
            RuntimeError: If no event loop is running.
        """
        if self._worker_run is None:
            self._worker_run = asyncio.create_task(
                self._run_workers(), name="aqute-workers"
            )
            changed = self._results_changed
            self._worker_run.add_done_callback(lambda _: changed.set())

    async def add_task(self, task: AquteTask[TData, TResult]) -> None:
        """Submit a task, waiting for input queue capacity.

        Start workers before filling a finite input queue.
        Cancellation can race completed admission. A cancelled submission does
        not prove that the task was not accepted or prevent its processing.

        Args:
            task: The task to be processed.

        Raises:
            RuntimeError: If workers finished normally before admission.
            ExceptionGroup: If the worker group failed.
            asyncio.CancelledError: If the caller or worker group was cancelled.
        """
        run = self._worker_run
        if self._try_add_task(task):
            return
        if run is None:
            await self.in_queue.put(task)
        elif not await _run.admit_while_running(self.in_queue.put(task), run):
            await run
            raise RuntimeError("Workers finished before the task could be queued")

    def _try_add_task(self, task: AquteTask[TData, TResult]) -> bool:
        """Attempt admission without waiting for capacity."""
        run = self._worker_run
        if run is not None and run.done():
            run.result()
            raise RuntimeError("Workers finished before the task could be queued")
        try:
            self.in_queue.put_nowait(task)
        except asyncio.QueueFull:
            return False
        return True

    async def get_handled_task(self) -> AquteTask[TData, TResult]:
        """Return the next processed task, waiting for worker output.

        Without a started worker group, this waits on the output queue.
        Results have `result` or `error` set, but `success` is not set.
        Consume results before cleanup resets the queues.

        Returns:
            The next processed task in output queue order.

        Raises:
            RuntimeError: If the worker group finished normally without a result.
            ExceptionGroup: If no result is queued and the worker group failed.
            asyncio.CancelledError: If the caller is cancelled, or no result is
                queued and the worker group was cancelled.
        """
        # Keep this run's queue and notification if finalize/stop resets the pool.
        queue, changed, run = self.out_queue, self._results_changed, self._worker_run
        if run is None:
            return await queue.get()
        while queue.empty():
            if run.done():
                await run
                raise RuntimeError("Workers finished without another result")
            changed.clear()
            await changed.wait()
        return queue.get_nowait()

    async def finalize(self) -> None:
        """Finish admitted work, stop workers, and reset the queues.

        Stop producers first. Consume finite output queues concurrently to
        avoid blocking completion. Reset discards unconsumed output, including
        when worker failure propagates. Does nothing if workers never started.

        Raises:
            ExceptionGroup: If the worker group failed.
            asyncio.CancelledError: If the caller or worker group was cancelled.
        """
        if self._worker_run is None:
            return
        self._closing.set()
        try:
            await self._worker_run
        finally:
            self.reset()

    async def stop(self) -> None:
        """
        Cancel workers and wait for their cleanup, then reset the queues.

        Handlers and rate limiters must cooperate with asyncio cancellation.
        Pending inputs and unconsumed output are discarded. Unlike `finalize()`,
        this does not wait for admitted work to complete.

        Raises:
            ExceptionGroup: If the worker group or cancellation cleanup failed,
                including when the caller requested cancellation.
            asyncio.CancelledError: If the caller is cancelled during cleanup.
        """
        try:
            if self._worker_run is not None:
                self._worker_run.cancel()
                await _run.wait_for_cleanup(self._worker_run)
        finally:
            self.reset()

    def reset(
        self,
        *,
        input_task_queue_size: int | None = None,
        output_task_queue_size: int | None = None,
    ) -> None:
        """Recreate the queues after the previous run has stopped.

        Capacity overrides apply only to the next run.
        """
        logger.debug("Resetting workers")
        if isinstance(self.in_queue, _retry.RetryQueue):
            self.in_queue.close()
        self._prepare_run(
            self._input_task_queue_size
            if input_task_queue_size is None
            else input_task_queue_size,
            self._output_task_queue_size
            if output_task_queue_size is None
            else output_task_queue_size,
        )

    def _prepare_run(self, input_size: int, output_size: int) -> None:
        self._state = _run.State(requeue=self._retry_requeue)
        self._worker_run: asyncio.Task[None] | None = None
        self._closing = asyncio.Event()
        self._results_changed = asyncio.Event()
        self.in_queue: _InputQueue[TData, TResult]
        if self._retry_requeue:
            self.in_queue = _retry.RetryQueue(
                input_size, self._workers_count, self._use_priority_queue
            )
        elif self._use_priority_queue:
            self.in_queue = asyncio.PriorityQueue(input_size)
        else:
            self.in_queue = asyncio.Queue(input_size)
        self.out_queue: AquteTaskQueueType[TData, TResult] = asyncio.Queue(output_size)

    async def _run_worker(self, name: str) -> None:
        worker = Worker(
            name=name,
            handle_coro=self._handle_coro,
            input_q=self.in_queue,
            output_q=self.out_queue,
            rate_limiter=self._rate_limiter,
            task_timeout_seconds=self._task_timeout_seconds,
            retry_filter=self._retry_filter,
            retry_delay=self._retry_delay,
            _counters=self._counters,
            _results_changed=self._results_changed,
            _state=self._state,
        )
        try:
            await worker.run()
        except _run.DispatchStoppedError:
            return
        except BaseException:
            # Publish before TaskGroup cancels sibling workers.
            self._state.shutdown_requested = True
            raise

    async def _run_workers(self) -> None:
        self._state.supervisor = asyncio.current_task()
        async with asyncio.TaskGroup() as group:
            jobs = []
            for index in range(self._workers_count):
                name = f"worker_{index}"
                jobs.append(group.create_task(self._run_worker(name), name=name))
            if isinstance(self.in_queue, _retry.RetryQueue):
                jobs.append(
                    group.create_task(
                        self.in_queue.run_deadlines(), name="aqute-retries"
                    )
                )
            try:
                await self._closing.wait()
                await self.in_queue.join()
            finally:
                # Mark owner cancellation before workers begin handler cleanup.
                self._state.shutdown_requested = True
            for job in jobs:
                job.cancel()
