import asyncio
from time import perf_counter

import pytest

from aqute import Aqute, AquteTask
from aqute.ratelimiter import (
    PerWorkerRateLimiter,
    RandomizedIntervalRateLimiter,
    SlidingRateLimiter,
    TokenBucketRateLimiter,
)


async def non_failing_handler(i: int) -> str:
    await asyncio.sleep(0.01)
    return f"Success {i}"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rl_name",
    [
        "Sliding",
        "Token Bucket",
        "Randomized",
        "Per Worker",
    ],
)
async def test_with_ratelimiter(rl_name: str):
    # We should initialize them inside running loop
    limiters = {
        "Sliding": SlidingRateLimiter(5, 0.2),
        "Token Bucket": TokenBucketRateLimiter(5, 0.2),
        # These parameters keep randomized completion within the shared budget.
        "Randomized": RandomizedIntervalRateLimiter(
            5, 0.2, mean_target_multiplier=0.3, upper_multiplier_bound=0.5
        ),
        # We have 11 tasks for 10 workers, so per worker rate limiting should allow it
        # at rate of 1 request per 0.4 seconds (for this test to pass)
        "Per Worker": PerWorkerRateLimiter(1, 0.4),
    }
    rate_limiter = limiters[rl_name]
    handler_starts = []

    async def timed_handler(i: int) -> str:
        handler_starts.append(perf_counter())
        return await non_failing_handler(i)

    aqute = Aqute(
        workers_count=10, handle_coro=timed_handler, rate_limiter=rate_limiter
    )

    start = perf_counter()
    await aqute.process_all(range(11))
    elapsed_time = perf_counter() - start

    assert 0.4 < elapsed_time < 0.5
    if rl_name == "Randomized":
        # The rolling cap must hold at the actual handler boundary too.
        assert all(
            handler_starts[i] - handler_starts[i - 5] >= 0.2
            for i in range(5, len(handler_starts))
        )


class QuotaExhaustedError(Exception):
    pass


class QuotaLimiter:
    def __init__(self, remaining: int):
        self.remaining = remaining
        self.acquisitions: list[tuple[str, AquteTask | None]] = []

    def __len__(self) -> int:
        return self.remaining

    async def acquire(self, name: str = "", task: AquteTask | None = None) -> None:
        self.acquisitions.append((name, task))
        if self.remaining == 0:
            raise QuotaExhaustedError
        self.remaining -= 1


@pytest.mark.asyncio
@pytest.mark.parametrize("initial_quota", [0, 1])
@pytest.mark.parametrize("retry_mode", ["inline", "requeue"])
async def test_falsey_limiter_enforces_quota_on_every_attempt(
    initial_quota: int, retry_mode
):
    limiter = QuotaLimiter(initial_quota)
    calls = []

    async def handler(item: int) -> int:
        calls.append(item)
        raise ValueError("retryable")

    aqute = Aqute(
        handler, 1, rate_limiter=limiter, retry_count=1, retry_mode=retry_mode
    )

    async with asyncio.timeout(2):
        with pytest.raises(ExceptionGroup) as caught:
            await aqute.process_all([1])

    assert len(caught.value.exceptions) == 1
    assert isinstance(caught.value.exceptions[0], QuotaExhaustedError)
    assert calls == [1] * initial_quota
    assert len(limiter.acquisitions) == initial_quota + 1
    assert not aqute.drain_results()


@pytest.mark.asyncio
async def test_none_limiter_allows_initial_attempt_and_retry():
    calls = []

    async def handler(item: int) -> int:
        calls.append(item)
        if len(calls) == 1:
            raise ValueError("retryable")
        return item

    aqute = Aqute(handler, 1, rate_limiter=None, retry_count=1)
    async with asyncio.timeout(2):
        (result,) = await aqute.process_all([1])

    assert result.unwrap() == 1
    assert calls == [1, 1]
