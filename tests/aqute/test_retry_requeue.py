import asyncio
from collections import Counter
from time import monotonic
from typing import Literal, cast

import pytest

from aqute import Aqute


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("mode", "expected"),
    [(None, "AAB"), ("inline", "AAB"), ("requeue", "ABA")],
)
async def test_retry_order_and_minimum_delay(mode, expected):
    first_started = asyncio.Event()
    fail_first = asyncio.Event()
    calls = []
    delay_selected_at = 0.0
    delay_seconds = 0.03

    async def handler(value: str) -> str:
        calls.append((value, monotonic()))
        if len(calls) == 1:
            first_started.set()
            await fail_first.wait()
            raise ValueError("retry")
        return value

    def delay(attempt: int, error: Exception) -> float:
        nonlocal delay_selected_at
        assert attempt == 1 and isinstance(error, ValueError)
        delay_selected_at = monotonic()
        return delay_seconds

    options = {} if mode is None else {"retry_mode": mode}
    engine = Aqute(handler, 1, retry_count=1, retry_delay=delay, **options)
    async with asyncio.timeout(2), engine, asyncio.TaskGroup() as group:
        await engine.add_task("A")
        await first_started.wait()
        await engine.add_task("B")
        fail_first.set()
        finishing = group.create_task(engine.finish())
        results = [await engine.get_result() for _ in range(2)]
        await finishing
        assert engine.counters.succeeded == 2
        assert engine.counters.failed == 0
        assert engine.counters.retries == 1
        assert engine.counters.pending == engine.counters.running == 0

    assert "".join(value for value, _ in calls) == expected
    assert [result.unwrap() for result in results] == list(expected[1:])
    retry_started_at = next(start for value, start in reversed(calls) if value == "A")
    assert retry_started_at - delay_selected_at >= delay_seconds


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("use_priority", "expected"),
    [(False, "ABCDEA"), (True, "ACBDAE")],
)
async def test_zero_delay_rejoins_tail_of_its_priority(use_priority, expected):
    calls = []
    first_started = asyncio.Event()
    fail_first = asyncio.Event()

    async def handler(value: str) -> str:
        calls.append(value)
        if len(calls) == 1:
            # Higher-priority work arrives while A is running.
            first_started.set()
            await fail_first.wait()
            raise ValueError("retry")
        return value

    engine = Aqute(
        handler,
        1,
        retry_mode="requeue",
        retry_count=1,
        input_task_queue_size=0,
        result_queue=asyncio.Queue(0),
        use_priority_queue=use_priority,
    )
    async with asyncio.timeout(2), engine:
        await engine.add_task("A", task_priority=1)
        await first_started.wait()
        for value, priority in [("B", 1), ("C", 0), ("D", 1), ("E", 2)]:
            await engine.add_task(value, task_priority=priority)
        fail_first.set()
        await engine.finish()
        assert [result.unwrap() for result in engine.drain_results()] == list(
            expected[1:]
        )

    assert calls == list(expected)


@pytest.mark.asyncio
async def test_due_retry_follows_ready_work_and_precedes_new_admission(monkeypatch):
    holding_worker = asyncio.Event()
    release_worker = asyncio.Event()
    calls = []

    async def handler(value: str) -> str:
        calls.append(value)
        if calls == ["A"]:
            raise ValueError("retry")
        if value == "B":
            holding_worker.set()
            await release_worker.wait()
        return value

    engine = Aqute(
        handler,
        1,
        retry_mode="requeue",
        retry_count=1,
        retry_delay=lambda _attempt, _error: 1,
        input_task_queue_size=4,
        result_queue=asyncio.Queue(0),
    )
    # Prequeue A, B and C before the run can suspend in B.
    for value in "ABC":
        await engine.add_task(value)
    async with asyncio.timeout(5), engine:
        await holding_worker.wait()
        # Cross A's deadline before D arrives, without waking the timer first.
        loop = asyncio.get_running_loop()
        now = loop.time
        monkeypatch.setattr(loop, "time", lambda: now() + 2)
        await engine.add_task("D")
        release_worker.set()
        await engine.finish()
        assert [result.unwrap() for result in engine.drain_results()] == list("BCAD")

    assert calls == list("ABCAD")


@pytest.mark.asyncio
async def test_higher_priority_retry_becomes_due_as_worker_wakes(monkeypatch):
    calls = []

    async def handler(value: str) -> str:
        calls.append(value)
        if calls == ["A"]:
            raise ValueError("retry")
        return value

    engine = Aqute(
        handler,
        1,
        use_priority_queue=True,
        retry_mode="requeue",
        retry_count=1,
        retry_delay=lambda _attempt, _error: 1,
        result_queue=asyncio.Queue(0),
    )
    async with asyncio.timeout(5), engine:
        await engine.add_task("A", task_priority=1)
        await engine.add_task("B", task_priority=2)
        assert (await engine.get_result()).unwrap() == "B"
        # C wakes the idle worker. A becomes due before it selects a task.
        await engine.add_task("C", task_priority=2)
        loop = asyncio.get_running_loop()
        now = loop.time
        monkeypatch.setattr(loop, "time", lambda: now() + 2)
        await engine.finish()
        assert [task.unwrap() for task in engine.drain_results()] == ["A", "C"]

    assert calls == list("ABAC")


@pytest.mark.asyncio
async def test_process_all_preserves_input_order_after_requeue():
    completed_attempts = []
    b_submitted = asyncio.Event()

    async def source():
        yield "A"
        yield "B"
        b_submitted.set()

    async def handler(value: str) -> str:
        if value == "A" and not completed_attempts:
            await b_submitted.wait()
            raise ValueError("retry A after B")
        completed_attempts.append(value)
        return value

    engine = Aqute(handler, 1, retry_mode="requeue", retry_count=1)
    async with asyncio.timeout(2):
        results = await engine.process_all(source())

    assert completed_attempts == ["B", "A"]
    assert [result.unwrap() for result in results] == ["A", "B"]


def test_rejects_unknown_retry_mode():
    async def handler(value: int) -> int:
        return value

    with pytest.raises(ValueError, match="retry_mode"):
        Aqute(handler, 1, retry_mode=cast(Literal["inline", "requeue"], "unknown"))


@pytest.mark.asyncio
async def test_independent_work_keeps_the_same_deadline_timer(monkeypatch):
    loop = asyncio.get_running_loop()
    call_at = loop.call_at
    long_deadline = loop.time() + 60
    armed = asyncio.Event()
    registrations = []
    calls = Counter()

    def count_deadline(when, callback, *args, **kwargs):
        if when >= long_deadline:
            registrations.append(when)
            armed.set()
        return call_at(when, callback, *args, **kwargs)

    async def handler(value: int) -> int:
        calls[value] += 1
        if value in (0, 101) and calls[value] == 1:
            raise ValueError(str(value))
        return value

    def delay(_attempt: int, error: Exception) -> float:
        return 300 if str(error) == "0" else 0.02

    engine = Aqute(
        handler,
        64,
        retry_mode="requeue",
        retry_count=1,
        retry_delay=delay,
        input_task_queue_size=1,
        result_queue=asyncio.Queue(1),
    )
    monkeypatch.setattr(loop, "call_at", count_deadline)
    async with asyncio.timeout(3), engine:
        await engine.add_task(0)
        await armed.wait()
        for value in range(1, 101):
            await engine.add_task(value)
            assert (await engine.get_result()).unwrap() == value

        assert engine.counters.pending == 1
        assert engine.counters.running == engine.counters.retries == 0
        assert len(registrations) == 1

        # A closer deadline replaces the existing timer and fires first.
        await engine.add_task(101)
        assert (await engine.get_result()).unwrap() == 101
        assert calls[0] == 1 and calls[101] == 2
