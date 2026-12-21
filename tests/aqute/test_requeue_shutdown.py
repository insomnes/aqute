import asyncio
from collections.abc import AsyncGenerator

import pytest

from aqute import Aqute, AquteError

pytestmark = pytest.mark.asyncio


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
