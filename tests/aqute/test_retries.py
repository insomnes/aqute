import asyncio
from collections import Counter

import pytest

from aqute import Aqute


@pytest.mark.asyncio
@pytest.mark.parametrize("retry_mode", ["inline", "requeue"])
@pytest.mark.parametrize(
    ("retries", "include", "exclude", "expected_calls"),
    [
        (0, None, None, 1),
        (1, None, None, 2),
        (0, ValueError, None, 1),
        (1, ValueError, None, 2),
        (1, (ValueError, KeyError), None, 2),
        (1, KeyError, None, 1),
        (1, (), None, 1),
        (1, None, ValueError, 1),
        (1, None, KeyError, 2),
        (1, None, (ValueError, KeyError), 1),
        (1, (ValueError, KeyError), ValueError, 1),
    ],
)
async def test_retry_filters_and_budget(
    retry_mode, retries, include, exclude, expected_calls
):
    errors = []

    async def handler(value: int) -> int:
        error = ValueError(value)
        errors.append(error)
        raise error

    engine = Aqute(
        handler,
        1,
        retry_mode=retry_mode,
        retry_count=retries,
        specific_errors_to_retry=include,
        errors_to_not_retry=exclude,
    )
    (result,) = await engine.process_all([7])

    assert len(errors) == expected_calls
    assert not result.success
    assert result.error is errors[-1]


@pytest.mark.asyncio
@pytest.mark.parametrize("retry_mode", ["inline", "requeue"])
@pytest.mark.parametrize(
    ("retries", "include", "exclude", "expected_attempts"),
    [
        (0, None, None, (1, 1, 1)),
        (1, None, None, (2, 2, 2)),
        (2, None, None, (2, 3, 3)),
        (2, ValueError, None, (2, 1, 1)),
        (2, (ValueError, KeyError), None, (2, 3, 1)),
        (2, None, ValueError, (1, 3, 3)),
        (2, (ValueError, KeyError), ValueError, (1, 3, 1)),
        (2, TypeError, OSError, (1, 1, 1)),
        (0, ValueError, None, (1, 1, 1)),
        (100, None, None, (2, 3, 101)),
        (1000, None, None, (2, 3, 999)),
    ],
)
async def test_retry_budget_is_per_task(
    retry_mode, retries, include, exclude, expected_attempts
):
    # Three inputs require different numbers of attempts. The others succeed once.
    failures = {1: (1, ValueError), 2: (2, KeyError), 9: (998, RuntimeError)}
    attempts = Counter()

    async def handler(value: int) -> int:
        attempts[value] += 1
        if value in failures:
            count, error = failures[value]
            if attempts[value] <= count:
                raise error(value)
        return value

    engine = Aqute(
        handler,
        2,
        result_queue=asyncio.Queue(0),
        retry_count=retries,
        retry_mode=retry_mode,
        specific_errors_to_retry=include,
        errors_to_not_retry=exclude,
    )
    async with asyncio.timeout(5), engine:
        for value in range(10):
            await engine.add_task(value)
        await engine.finish()
        results = sorted(engine.drain_results(), key=lambda task: task.data)
        assert engine.counters.retries == sum(expected_attempts) - len(failures)

    expected = dict.fromkeys(range(10), 1)
    expected.update(zip(failures, expected_attempts, strict=True))
    assert attempts == expected
    assert [result.data for result in results] == list(range(10))
    for result in results:
        value = result.data
        if value in failures and expected[value] <= failures[value][0]:
            assert not result.success
            assert isinstance(result.error, failures[value][1])
            assert result.error.args == (value,)
        else:
            assert result.unwrap() == value
