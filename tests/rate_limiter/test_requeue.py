import asyncio
from collections import Counter
from itertools import pairwise
from time import monotonic

import pytest

from aqute import Aqute, AquteError, AquteTask
from aqute.ratelimiter import (
    PausableRateLimiter,
    PerWorkerRateLimiter,
    RandomizedIntervalRateLimiter,
    SlidingRateLimiter,
    TokenBucketRateLimiter,
)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kind", ["token", "burst", "sliding", "randomized", "per-worker"]
)
async def test_retry_attempts_wait_for_builtin_rate_limiters(kind):
    period = 0.04
    jitter = period / 2
    limiter = {
        "token": TokenBucketRateLimiter(1, period),
        "burst": TokenBucketRateLimiter(2, period, allow_burst=True),
        "sliding": SlidingRateLimiter(1, period),
        "randomized": RandomizedIntervalRateLimiter(
            1,
            period,
            lower_multiplier_bound=0.5,
            upper_multiplier_bound=0.5,
            lower_upper_fluctuation=0,
        ),
        "per-worker": PerWorkerRateLimiter(1, period),
    }[kind]
    starts = []

    async def handler(value: int) -> int:
        starts.append(monotonic())
        if len(starts) <= 2:
            raise ValueError("retry")
        return value

    engine = Aqute(
        handler,
        1,
        retry_mode="requeue",
        retry_count=2,
        rate_limiter=limiter,
        task_timeout_seconds=0.005,
    )
    async with asyncio.timeout(2):
        submitted_at = monotonic()
        (result,) = await engine.process_all([7])

    assert result.unwrap() == 7 and len(starts) == 3
    if kind == "burst":
        assert starts[2] - starts[0] >= period / 2
    else:
        if kind == "randomized":
            assert starts[0] - submitted_at >= jitter
        minimum = period + jitter if kind == "randomized" else period
        assert all(later - earlier >= minimum for earlier, later in pairwise(starts))


@pytest.mark.asyncio
async def test_reassigned_retry_uses_actual_worker_and_original_task():
    first_a_started = asyncio.Event()
    fail_a = asyncio.Event()
    guard_started = asyncio.Event()
    release_guard = asyncio.Event()
    b_started = asyncio.Event()
    release_b = asyncio.Event()
    acquisitions = []
    handler_workers: dict[str, list[str]] = {}
    per_worker = PerWorkerRateLimiter(1, 0.02)

    class RecordingLimiter:
        async def acquire(self, name="", task=None):
            assert task is not None and task.error is None
            acquisitions.append((name, task))
            await per_worker.acquire(name, task)

    async def handler(value: str) -> str:
        worker = asyncio.current_task()
        assert worker is not None
        handler_workers.setdefault(value, []).append(worker.get_name())
        if value == "guard":
            guard_started.set()
            await release_guard.wait()
        if value == "A" and len(handler_workers[value]) == 1:
            first_a_started.set()
            await fail_a.wait()
            raise ValueError("retry A")
        if value == "B":
            b_started.set()
            await release_b.wait()
        return value

    engine = Aqute(
        handler,
        2,
        retry_mode="requeue",
        retry_count=1,
        retry_delay=lambda _attempt, _error: 0.03,
        rate_limiter=RecordingLimiter(),
        result_queue=asyncio.Queue(0),
    )
    async with asyncio.timeout(2), engine:
        await engine.add_task("guard")
        await guard_started.wait()
        await engine.add_task("A", task_id="same-task")
        await first_a_started.wait()
        await engine.add_task("B")
        fail_a.set()
        await b_started.wait()
        release_guard.set()
        assert (await engine.get_result()).unwrap() == "guard"
        result = await engine.get_result()
        release_b.set()
        await engine.finish()

    old_worker, new_worker = handler_workers["A"]
    assert old_worker != new_worker
    assert handler_workers["B"] == [old_worker]
    assert handler_workers["guard"] == [new_worker]
    a_acquisitions = [(name, task) for name, task in acquisitions if task.data == "A"]
    assert [name for name, _ in a_acquisitions] == [old_worker, new_worker]
    assert all(task is result for _, task in a_acquisitions)
    assert result.task_id == "same-task" and result.unwrap() == "A"


@pytest.mark.asyncio
async def test_saturated_retries_respect_shared_quota_and_pause():
    workers = 64
    period = 0.06
    first_wave = asyncio.Barrier(workers)
    all_delayed = asyncio.Event()
    attempts = Counter()
    retry_or_late_starts = []
    scheduled = 0
    limiter = PausableRateLimiter(SlidingRateLimiter(workers, period))

    async def handler(value: int) -> int:
        attempts[value] += 1
        if value < workers and attempts[value] == 1:
            await first_wave.wait()
            raise ValueError("retry")
        retry_or_late_starts.append(monotonic())
        return value

    def delay(_attempt: int, _error: Exception) -> float:
        nonlocal scheduled
        scheduled += 1
        if scheduled == workers:
            all_delayed.set()
        return 0.05

    engine = Aqute(
        handler,
        workers,
        retry_mode="requeue",
        retry_count=1,
        retry_delay=delay,
        rate_limiter=limiter,
        input_task_queue_size=1,
        result_queue=asyncio.Queue(1),
    )
    async with asyncio.timeout(3), engine, asyncio.TaskGroup() as group:
        for value in range(workers):
            await engine.add_task(value)
        await all_delayed.wait()
        assert engine.counters.pending == workers
        assert engine.counters.running == engine.counters.retries == 0
        limiter.pause_for(0.12)
        await engine.add_task(workers)
        group.create_task(engine.finish())
        results = [await engine.get_result() for _ in range(workers + 1)]

    assert sorted(result.unwrap() for result in results) == list(range(workers + 1))
    assert attempts == Counter({**dict.fromkeys(range(workers), 2), workers: 1})
    assert retry_or_late_starts[0] >= limiter.paused_until
    assert retry_or_late_starts[-1] - retry_or_late_starts[0] >= period


@pytest.mark.asyncio
async def test_pause_extension_during_retry_acquisition_delays_same_permit():
    acquiring_retry = asyncio.Event()
    grant_retry = asyncio.Event()
    acquisitions: list[tuple[float, AquteTask]] = []
    starts = []
    first_pause = 0.0

    class Gate:
        async def acquire(self, name="", task=None):  # noqa: ARG002
            assert task is not None
            acquisitions.append((monotonic(), task))
            if len(acquisitions) == 2:
                acquiring_retry.set()
                await grant_retry.wait()

    limiter = PausableRateLimiter(Gate())

    async def handler(value: int) -> int:
        nonlocal first_pause
        starts.append(monotonic())
        if len(starts) == 1:
            limiter.pause_for(0.03)
            first_pause = limiter.paused_until
            raise ValueError("retry")
        return value

    engine = Aqute(
        handler,
        1,
        retry_mode="requeue",
        retry_count=1,
        retry_delay=lambda _attempt, _error: 0.01,
        rate_limiter=limiter,
        task_timeout_seconds=0.005,
    )
    async with asyncio.timeout(2), engine:
        await engine.add_task(7)
        await acquiring_retry.wait()
        assert acquisitions[1][0] >= first_pause
        assert engine.counters == (0, 1, 0, 0, 0)
        limiter.pause_for(0.02)
        limiter.pause_for(0.07)
        grant_retry.set()
        await engine.finish()
        (result,) = engine.drain_results()

    assert result.unwrap() == 7
    assert len(starts) == len(acquisitions) == 2
    assert all(task is result for _, task in acquisitions)
    assert starts[1] >= limiter.paused_until


@pytest.mark.asyncio
async def test_cancel_waiting_retry_keeps_limiter_pause_on_engine_reuse():
    acquiring_retry = asyncio.Event()
    cleaned = asyncio.Event()
    acquisitions = []
    calls = []

    class Gate:
        async def acquire(self, name="", task=None):  # noqa: ARG002
            assert task is not None
            acquisitions.append((monotonic(), task.data))
            if len(acquisitions) == 2:
                acquiring_retry.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    cleaned.set()

    limiter = PausableRateLimiter(Gate())

    async def handler(value: int) -> int:
        calls.append(value)
        if value == 1:
            raise ValueError("retry")
        return value

    engine = Aqute(
        handler, 1, retry_mode="requeue", retry_count=1, rate_limiter=limiter
    )
    async with asyncio.timeout(2):
        async with engine:
            await engine.add_task(1)
            await acquiring_retry.wait()
            limiter.pause_for(0.12)
            deadline = limiter.paused_until
        assert cleaned.is_set()
        assert engine.counters == (0, 0, 0, 0, 0)
        (result,) = await engine.process_all([2])

    assert result.unwrap() == 2
    assert calls == [1, 2]
    assert [value for _, value in acquisitions] == [1, 1, 2]
    assert limiter.paused_until == deadline
    assert acquisitions[2][0] >= deadline


@pytest.mark.asyncio
async def test_unexpected_limiter_cancellation_fails_retry_without_a_result():
    calls = []
    acquisitions = []

    class CancelledQuota:
        async def acquire(self, name="", task=None):
            acquisitions.append((name, task))
            if len(acquisitions) == 2:
                dependency = asyncio.get_running_loop().create_future()
                dependency.cancel()
                await dependency

    async def handler(value: int) -> int:
        calls.append(value)
        raise ValueError("retry")

    engine = Aqute(
        handler, 1, retry_mode="requeue", retry_count=1, rate_limiter=CancelledQuota()
    )
    async with asyncio.timeout(2):
        with pytest.raises(ExceptionGroup) as caught:
            await engine.process_all([1])

    (error,) = caught.value.exceptions
    assert isinstance(error, AquteError)
    assert isinstance(error.__cause__, asyncio.CancelledError)
    assert len(acquisitions) == 2 and calls == [1]
    assert not engine.drain_results()


@pytest.mark.asyncio
async def test_retry_limiter_failure_reaches_blocked_producer():
    first_started = asyncio.Event()
    fail_first = asyncio.Event()
    retry_acquiring = asyncio.Event()
    fail_acquire = asyncio.Event()
    submitting = asyncio.Event()
    error = LookupError("quota service failed")
    acquisitions = Counter()
    calls = []

    class FailingLimiter:
        async def acquire(self, name="", task=None):  # noqa: ARG002
            assert task is not None
            acquisitions[task.data] += 1
            if task.data == 0 and acquisitions[0] == 2:
                retry_acquiring.set()
                await fail_acquire.wait()
                raise error

    async def handler(value: int) -> int:
        calls.append(value)
        if value == 0:
            first_started.set()
            await fail_first.wait()
        raise ValueError("retry")

    engine = Aqute(
        handler,
        1,
        retry_mode="requeue",
        retry_count=1,
        input_task_queue_size=1,
        rate_limiter=FailingLimiter(),
    )

    async def submit() -> None:
        submitting.set()
        with pytest.raises(ExceptionGroup) as caught:
            await engine.add_task(2)
        assert caught.value.exceptions == (error,)

    async with asyncio.timeout(2):
        async with asyncio.TaskGroup() as group:
            engine.start()
            try:
                await engine.add_task(0)
                await first_started.wait()
                await engine.add_task(1)
                fail_first.set()
                await retry_acquiring.wait()
                assert engine.counters == (1, 1, 0, 0, 0)
                blocked = group.create_task(submit())
                await submitting.wait()
                assert not blocked.done()
                fail_acquire.set()
                await blocked
            finally:
                with pytest.raises(ExceptionGroup) as caught:
                    await engine.stop()
                assert caught.value.exceptions == (error,)

    assert calls == [0, 1]
    assert not engine.drain_results()


@pytest.mark.asyncio
async def test_permit_released_as_stop_starts_does_not_start_handler():
    acquiring = asyncio.Event()
    grant = asyncio.Event()
    calls = []

    class Gate:
        async def acquire(self, name="", task=None):  # noqa: ARG002
            acquiring.set()
            await grant.wait()

    async def handler(value: int) -> int:
        calls.append(value)
        return value

    engine = Aqute(handler, 1, retry_mode="requeue", rate_limiter=Gate())
    async with asyncio.timeout(2):
        engine.start()
        try:
            await engine.add_task(1)
            await acquiring.wait()
            # Wake the worker before stop propagates cancellation to its task.
            grant.set()
        finally:
            await engine.stop()

    assert not calls
    assert not engine.drain_results()
