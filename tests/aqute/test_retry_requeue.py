import asyncio
from collections import Counter
from collections.abc import AsyncGenerator
from time import monotonic
from typing import Literal, cast

import pytest

from aqute import Aqute, AquteError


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

    async def handler(value: str) -> str:
        calls.append(value)
        if len(calls) == 1:
            raise ValueError("retry")
        return value

    # Gate A so that its first attempt starts before more important work arrives.
    first_started = asyncio.Event()
    fail_first = asyncio.Event()

    async def gated_handler(value: str) -> str:
        if not calls:
            first_started.set()
            await fail_first.wait()
        return await handler(value)

    engine = Aqute(
        gated_handler,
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
async def test_due_retry_follows_ready_work_and_precedes_new_admission():
    holding_worker = asyncio.Event()
    release_worker = asyncio.Event()
    calls = []
    delay_seconds = 0.02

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
        retry_delay=lambda _attempt, _error: delay_seconds,
        input_task_queue_size=4,
        result_queue=asyncio.Queue(0),
    )
    # Prequeue A, B and C before the run can suspend in B.
    for value in "ABC":
        await engine.add_task(value)
    async with asyncio.timeout(2), engine:
        await holding_worker.wait()
        # B started after the retry deadline was set. Let that deadline pass.
        await asyncio.sleep(delay_seconds)
        await engine.add_task("D")
        release_worker.set()
        await engine.finish()
        assert [result.unwrap() for result in engine.drain_results()] == list("BCAD")

    assert calls == list("ABCAD")


@pytest.mark.asyncio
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


@pytest.mark.asyncio
async def test_stop_releases_blocked_admission_and_discards_delayed_retries():
    delayed = asyncio.Event()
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
            await asyncio.sleep(0)  # Let the producer reach the admission wait.
            assert not blocked.done()
        finally:
            await engine.stop()
        await blocked
        assert engine.counters == (0, 0, 0, 0, 0)
        assert not engine.drain_results()
        (result,) = await engine.process_all([3])

    assert result.unwrap() == 3
    assert calls == [0, 1, 3]


@pytest.mark.asyncio
async def test_cancelled_producer_keeps_task_accepted_across_retry_deadline(
    monkeypatch,
):
    loop = asyncio.get_running_loop()
    loop_time = loop.time
    advance_after = 0
    offset = 0.0
    delay_selected = asyncio.Event()
    calls = []
    producer: asyncio.Task[None]

    def time_with_deadline():
        nonlocal advance_after, offset
        if advance_after:
            advance_after -= 1
            if advance_after == 0:
                offset = 2.0
        return loop_time() + offset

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
        nonlocal advance_after
        # A becomes ready between checking space and attempting admission.
        advance_after = 2
        await engine.add_task("B")
        await asyncio.Event().wait()

    monkeypatch.setattr(loop, "time", time_with_deadline)
    async with asyncio.timeout(5), engine:
        await engine.add_task("A")
        await delay_selected.wait()
        producer = asyncio.create_task(submit_b())
        with pytest.raises(asyncio.CancelledError):
            await producer
        await engine.finish()
        assert [result.unwrap() for result in engine.drain_results()] == ["A", "B"]

    assert calls == ["A", "A", "B"]


@pytest.mark.asyncio
async def test_process_all_preserves_input_order_after_requeue():
    completed_attempts = []
    b_completed = asyncio.Event()

    async def handler(value: str) -> str:
        if value == "A" and not b_completed.is_set():
            raise ValueError("retry A after B")
        if value == "B":
            b_completed.set()
        completed_attempts.append(value)
        return value

    engine = Aqute(
        handler,
        1,
        retry_mode="requeue",
        retry_count=1,
        retry_delay=lambda _attempt, _error: 0.02,
    )
    async with asyncio.timeout(2):
        results = await engine.process_all(["A", "B"])

    assert completed_attempts == ["B", "A"]
    assert [result.unwrap() for result in results] == ["A", "B"]


def test_rejects_unknown_retry_mode():
    async def handler(value: int) -> int:
        return value

    with pytest.raises(ValueError, match="retry_mode"):
        Aqute(handler, 1, retry_mode=cast(Literal["inline", "requeue"], "unknown"))


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel_load", [False, True])
async def test_shutdown_does_not_dispatch_ready_work_during_retry_delay(cancel_load):
    delayed = asyncio.Event()
    calls = []

    async def handler(value: str) -> str:
        calls.append(value)
        if value == "A":
            raise ValueError("retry")
        return value

    def delay(_attempt: int, _error: Exception) -> float:
        delayed.set()
        return 60

    engine = Aqute(
        handler,
        1,
        retry_mode="requeue",
        retry_count=1,
        retry_delay=delay,
        input_task_queue_size=2,
    )
    async with asyncio.timeout(2):
        await engine.add_task("A")
        await engine.add_task("B")
        load = engine.start()
        try:
            await delayed.wait()
            assert engine.counters.pending == 2
            assert engine.counters.running == 0
            if cancel_load:
                load.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await load
        finally:
            await engine.stop()

        assert calls == ["A"]
        assert not engine.drain_results()
        (result,) = await engine.process_all(["C"])

    assert result.unwrap() == "C"
    assert calls == ["A", "C"]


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


@pytest.mark.asyncio
@pytest.mark.parametrize("collect", [False, True])
@pytest.mark.parametrize("trigger", ["cleanup", "cancel", "source_error"])
async def test_helper_stops_dispatch_with_ready_and_delayed_work(collect, trigger):
    calls = []
    calls_during_cleanup = []
    source_waiting = asyncio.Event()
    fail_source = asyncio.Event()
    source_error = LookupError("source failed")
    b_started = asyncio.Event()
    release_b = asyncio.Event()
    b_done = asyncio.Event()

    async def source():
        try:
            for value in "ABC":
                yield value
            source_waiting.set()
            await fail_source.wait()
            # B wakes before the producer's completion callback can run.
            release_b.set()
            raise source_error
        finally:
            if trigger == "cleanup" and b_started.is_set():
                release_b.set()
                await b_done.wait()
            calls_during_cleanup.extend(calls)

    async def handler(value: str) -> str:
        calls.append(value)
        if value == "A":
            raise ValueError("retry")
        if value == "B":
            b_started.set()
            try:
                await release_b.wait()
            finally:
                b_done.set()
        return value

    engine = Aqute(
        handler,
        1,
        retry_mode="requeue",
        retry_count=1,
        retry_delay=lambda _attempt, _error: 60,
        input_task_queue_size=3,
    )

    async def consume_stream() -> None:
        async with engine.iter_results(source()) as stream:
            await anext(stream)

    async with asyncio.timeout(2):
        operation = asyncio.create_task(
            engine.process_all(source()) if collect else consume_stream()
        )
        try:
            await source_waiting.wait()
            await b_started.wait()
            assert engine.counters.pending == 2
            if trigger == "source_error":
                fail_source.set()
                with pytest.raises(LookupError) as caught:
                    await operation
                assert caught.value is source_error
            else:
                if trigger == "cancel":
                    # Schedule B before the cancelled helper can run its finally.
                    release_b.set()
                operation.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await operation
        finally:
            operation.cancel()
            await asyncio.gather(operation, return_exceptions=True)
        assert calls_during_cleanup == calls == ["A", "B"]
        assert all(task.data != "C" for task in engine.drain_results())
        (result,) = await engine.process_all(["D"])

    assert result.unwrap() == "D"


@pytest.mark.asyncio
async def test_cancelled_helper_does_not_start_handler_with_newly_granted_permit():
    acquiring = asyncio.Event()
    granted = asyncio.Event()
    calls = []

    class Limiter:
        async def acquire(self, name="", task=None):  # noqa: ARG002
            acquiring.set()
            await granted.wait()

    async def source():
        yield "A"
        await asyncio.Event().wait()

    async def handler(value: str) -> str:
        calls.append(value)
        return value

    engine = Aqute(handler, 1, retry_mode="requeue", rate_limiter=Limiter())
    async with asyncio.timeout(2):
        operation = asyncio.create_task(engine.process_all(source()))
        try:
            await acquiring.wait()
            granted.set()
        finally:
            operation.cancel()
            with pytest.raises(asyncio.CancelledError):
                await operation
        assert not calls
        assert not engine.drain_results()
        (result,) = await engine.process_all(["B"])
        assert result.unwrap() == "B"


@pytest.mark.asyncio
@pytest.mark.parametrize("read_again", [False, True])
async def test_source_failure_stops_load_while_consumer_holds_result(read_again):
    calls = []
    b_started = asyncio.Event()
    b_cancelled = asyncio.Event()
    source_waiting = asyncio.Event()
    fail_source = asyncio.Event()
    error = LookupError("source failed")

    async def source():
        for value in "ABC":
            yield value
        source_waiting.set()
        await fail_source.wait()
        raise error

    async def handler(value: str) -> str:
        calls.append(value)
        if value == "B":
            b_started.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                b_cancelled.set()
                raise
        return value

    engine = Aqute(
        handler,
        1,
        retry_mode="requeue",
        input_task_queue_size=3,
        result_queue=asyncio.Queue(0),
    )
    finished_before_exit = False
    read_returned = False
    async with asyncio.timeout(2):
        with pytest.raises(LookupError) as caught:
            async with engine.iter_results(source()) as stream:
                assert (await anext(stream)).unwrap() == "A"
                await b_started.wait()
                await source_waiting.wait()
                assert engine.counters.pending == 1
                fail_source.set()
                with pytest.raises(AquteError, match="cancelled"):
                    await engine.finish()
                finished_before_exit = b_cancelled.is_set()
                if read_again:
                    await anext(stream)
                    read_returned = True
        assert finished_before_exit
        assert not read_returned
        assert caught.value is error
        assert calls == ["A", "B"]
        (result,) = await engine.process_all(["D"])
        assert result.unwrap() == "D"


@pytest.mark.asyncio
async def test_producer_failure_waits_for_source_close_after_load_cancellation():
    entered = asyncio.Event()
    closing = asyncio.Event()
    release_close = asyncio.Event()
    closed = asyncio.Event()
    error = LookupError("source failed")

    async def source():
        yield "A"
        await entered.wait()
        raise error

    # A generator adapter can still need asynchronous cleanup after anext fails.
    items = source()

    class Source(AsyncGenerator[str, None]):
        asend = items.asend
        athrow = items.athrow

        async def aclose(self):
            closing.set()
            await release_close.wait()
            await items.aclose()
            closed.set()

    async def handler(value: str) -> str:
        entered.set()
        await asyncio.Event().wait()
        return value

    engine = Aqute(handler, 1, retry_mode="requeue")
    async with asyncio.timeout(2):
        operation = asyncio.create_task(engine.process_all(Source()))
        try:
            await closing.wait()
            with pytest.raises(AquteError, match="cancelled"):
                await engine.finish()
            assert not operation.done()
            release_close.set()
            with pytest.raises(LookupError) as caught:
                await operation
            assert caught.value is error
            assert closed.is_set()
        finally:
            release_close.set()
            operation.cancel()
            await asyncio.gather(operation, return_exceptions=True)


@pytest.mark.asyncio
async def test_handler_cleanup_error_takes_precedence_over_source_failure():
    entered = asyncio.Event()
    cleanup_error = RuntimeError("handler cleanup failed")

    async def source():
        yield "A"
        await entered.wait()
        raise LookupError("source failed")

    async def handler(value: str) -> str:
        entered.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            raise cleanup_error from None
        return value

    engine = Aqute(handler, 1, retry_mode="requeue")
    async with asyncio.timeout(2):
        with pytest.raises(ExceptionGroup) as caught:
            await engine.process_all(source())
        assert caught.value.exceptions == (cleanup_error,)
        assert not engine.drain_results()


@pytest.mark.asyncio
async def test_requeue_follows_current_reader_and_ignores_past_cancellations():
    first_read = asyncio.Event()
    release_b = asyncio.Event()
    b_started = asyncio.Event()
    release_c = asyncio.Event()

    async def source():
        yield "A"
        await release_b.wait()
        yield "B"
        await release_c.wait()
        yield "C"

    async def handler(value: str) -> str:
        if value == "B":
            b_started.set()
        return value

    engine = Aqute(handler, 1, retry_mode="requeue")
    async with asyncio.timeout(2), engine.iter_results(source()) as stream:

        async def first_reader():
            assert (await anext(stream)).unwrap() == "A"
            first_read.set()
            await asyncio.Event().wait()

        async def last_reader():
            caller = asyncio.current_task()
            assert caller is not None
            caller.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.Event().wait()
            release_c.set()
            return (await anext(stream)).unwrap()

        reader = asyncio.create_task(first_reader())
        try:
            await first_read.wait()
        finally:
            reader.cancel()
            with pytest.raises(asyncio.CancelledError):
                await reader
        # The previous reader's cancellation cannot stop work between yields.
        release_b.set()
        await b_started.wait()
        assert (await anext(stream)).unwrap() == "B"
        assert await asyncio.create_task(last_reader()) == "C"
        with pytest.raises(StopAsyncIteration):
            await anext(stream)


@pytest.mark.asyncio
async def test_source_cleanup_does_not_turn_an_inflight_error_into_a_shutdown_error():
    calls = []
    source_waiting = asyncio.Event()
    started = [asyncio.Event(), asyncio.Event()]
    release = [asyncio.Event(), asyncio.Event()]
    finished = [asyncio.Event(), asyncio.Event()]

    async def source():
        try:
            for value in range(3):
                yield value
            source_waiting.set()
            await asyncio.Event().wait()
        finally:
            # Let worker 0 finish and reach closed dispatch while worker 1 is active.
            for i in range(2):
                release[i].set()
                if started[i].is_set():
                    await finished[i].wait()

    async def handler(value: int) -> int:
        calls.append(value)
        assert value < 2
        started[value].set()
        try:
            await release[value].wait()
            if value == 1:
                raise RuntimeError("ordinary handler failure")
            return value
        finally:
            finished[value].set()

    engine = Aqute(handler, 2, retry_mode="requeue", input_task_queue_size=3)
    async with asyncio.timeout(2):
        operation = asyncio.create_task(engine.process_all(source()))
        try:
            await source_waiting.wait()
            for entered in started:
                await entered.wait()
        finally:
            operation.cancel()
            with pytest.raises(asyncio.CancelledError):
                await operation

    assert sorted(calls) == [0, 1]
    assert finished[0].is_set() and finished[1].is_set()


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel_load", [False, True])
async def test_direct_shutdown_takes_precedence_over_dependency_cancellation(
    cancel_load,
):
    dependency = asyncio.get_running_loop().create_future()
    started = asyncio.Event()
    calls = []

    async def handler(value: int) -> int:
        calls.append(value)
        if value == 1:
            started.set()
            await dependency
        return value

    engine = Aqute(handler, 1, retry_mode="requeue", input_task_queue_size=2)
    async with asyncio.timeout(2):
        await engine.add_task(1)
        await engine.add_task(2)
        load = engine.start()
        try:
            await started.wait()
            dependency.cancel()
            if cancel_load:
                load.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await load
        finally:
            await engine.stop()

        assert calls == [1]
        assert not engine.drain_results()
        (result,) = await engine.process_all([3])

    assert result.unwrap() == 3
