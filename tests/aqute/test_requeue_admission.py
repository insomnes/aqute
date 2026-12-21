import asyncio
from collections import Counter

import pytest

from aqute import Aqute, AquteError

pytestmark = pytest.mark.asyncio


async def test_saturated_delay_keeps_one_admission_slot_with_input_capacity_one():
    workers = 64
    first_wave = asyncio.Barrier(workers)
    all_delayed = asyncio.Event()
    late_started = asyncio.Event()
    release_late = asyncio.Event()
    extra_submitting = asyncio.Event()
    attempts = Counter()
    scheduled = 0

    async def handler(value: int) -> int:
        attempts[value] += 1
        if value < workers:
            await first_wave.wait()
            raise ValueError("retry")
        if value == workers:
            late_started.set()
            await release_late.wait()
        return value

    def delay(_attempt: int, _error: Exception) -> float:
        nonlocal scheduled
        scheduled += 1
        if scheduled == workers:
            all_delayed.set()
        return 60

    engine = Aqute(
        handler,
        workers,
        retry_mode="requeue",
        retry_count=1,
        retry_delay=delay,
        input_task_queue_size=1,
        result_queue=asyncio.Queue(1),
    )

    async def submit_extra() -> str:
        extra_submitting.set()
        return await engine.add_task(workers + 1)

    async with asyncio.timeout(3), engine, asyncio.TaskGroup() as group:
        for value in range(workers):
            await engine.add_task(value)
        await all_delayed.wait()
        assert engine.counters.pending == workers
        assert engine.counters.running == engine.counters.retries == 0

        await engine.add_task(workers)
        await late_started.wait()
        extra = group.create_task(submit_extra())
        await extra_submitting.wait()
        assert not extra.done()
        assert engine.counters.pending == workers and engine.counters.running == 1
        release_late.set()
        assert (await engine.get_result()).unwrap() == workers
        await extra
        assert (await engine.get_result()).unwrap() == workers + 1
        assert engine.counters.pending == workers
        assert attempts == Counter({value: 1 for value in range(workers + 2)})

    assert engine.counters.pending == 0


async def test_stop_releases_blocked_admission_and_discards_delayed_retries():
    delayed = asyncio.Event()
    submitting = asyncio.Event()
    calls = []
    scheduled = 0

    async def handler(value: int) -> int:
        calls.append(value)
        if value < 2:
            raise ValueError("retry")
        return value

    def delay(_attempt: int, _error: Exception) -> float:
        nonlocal scheduled
        scheduled += 1
        if scheduled == 2:
            delayed.set()
        return 60

    engine = Aqute(
        handler,
        1,
        retry_mode="requeue",
        retry_count=1,
        retry_delay=delay,
        input_task_queue_size=1,
    )

    async def submit_while_full() -> None:
        submitting.set()
        with pytest.raises(AquteError):
            await engine.add_task(2)

    async with asyncio.timeout(2), asyncio.TaskGroup() as group:
        engine.start()
        try:
            await engine.add_task(0)
            await engine.add_task(1)
            await delayed.wait()
            assert engine.counters.pending == 2
            blocked = group.create_task(submit_while_full())
            await submitting.wait()
            assert not blocked.done()
        finally:
            await engine.stop()
        await blocked
        assert engine.counters == (0, 0, 0, 0, 0)
        assert not engine.drain_results()
        (result,) = await engine.process_all([3])

    assert result.unwrap() == 3
    assert calls == [0, 1, 3]


@pytest.mark.parametrize(
    ("deadline", "possible_orders"),
    [("before", ("AB",)), ("during", ("AB", "BA")), ("after", ("BA",))],
)
async def test_cancelled_producer_keeps_task_accepted_across_retry_deadline(
    monkeypatch, deadline, possible_orders
):
    loop = asyncio.get_running_loop()
    loop_time = loop.time
    cross_deadline = False
    offset = 0.0
    delay_selected = asyncio.Event()
    calls = []
    producer: asyncio.Task[None]

    def time_with_deadline():
        nonlocal cross_deadline, offset
        now = loop_time() + offset
        if cross_deadline:
            cross_deadline = False
            offset = 2.0
        return now

    async def handler(value: str) -> str:
        calls.append(value)
        if calls == ["A"]:
            raise ValueError("retry")
        if value == "B":
            # Cancel the submitting caller only after B has been admitted.
            producer.cancel()
        return value

    def delay(_attempt: int, _error: Exception) -> float:
        delay_selected.set()
        return 1.0

    engine = Aqute(
        handler,
        1,
        retry_mode="requeue",
        retry_count=1,
        retry_delay=delay,
        input_task_queue_size=1,
        result_queue=asyncio.Queue(0),
    )

    async def submit_b() -> None:
        nonlocal cross_deadline, offset
        # During admission, the first clock read returns the earlier time.
        cross_deadline = deadline == "during"
        if deadline == "before":
            offset = 2.0
        await engine.add_task("B")
        offset = 2.0
        await asyncio.Event().wait()

    monkeypatch.setattr(loop, "time", time_with_deadline)
    async with asyncio.timeout(5), engine:
        await engine.add_task("A")
        await delay_selected.wait()
        producer = asyncio.create_task(submit_b())
        with pytest.raises(asyncio.CancelledError):
            await producer
        await engine.finish()
        results = [result.unwrap() for result in engine.drain_results()]

    # Either task can win a race with the deadline. Both must be accounted for.
    assert "".join(results) in possible_orders
    assert calls == ["A", *results]
