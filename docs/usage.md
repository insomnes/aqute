# Usage

<span id="for-coding-agents"></span>

This guide covers Aqute on Python 3.11+. Start with
[installation](index.md#installation) and [Choose an API](index.md#choose-an-api).
See the [API reference](api/index.md) for parameter types and defaults, or the
[changelog](https://github.com/insomnes/aqute/blob/main/CHANGELOG.md) for migration
from 0.9.x.

## Upgrading to 0.11.0

Python 3.11 or newer is still required. Python 3.15 is now supported.

Handler errors during cancellation cleanup now propagate as `ExceptionGroup`
after cooperative worker cleanup. This fixes shutdown hangs caused by treating
cleanup failures as ordinary handler failures. The failed invocation is not
retried and does not produce an ordinary task result.

Allow these errors to propagate through shutdown, or handle selected errors
with `except*` when the application has a recovery policy. Catching only
`CancelledError` or `TimeoutError` does not handle a cleanup failure. Even when
an outer `asyncio.timeout()` initiates cancellation, failed handler cleanup
can raise `ExceptionGroup` instead of `TimeoutError`.

Ordinary processing errors and per-attempt timeouts retain their configured
retry behavior. See the [shutdown-failure example](
service_shutdown.md#when-handler-cleanup-fails) for logging and propagation.

## Task results

Call `AquteTask.unwrap()` on terminal results obtained from `Aqute` through
`process_all()`, `iter_results()`, `get_result()`, or `drain_results()`. It returns
`TResult` on success, including `None` when that is a valid handler result.
On failure, it raises the stored exception. A pending task raises `AquteError`.

`unwrap()` does not change the task's outcome fields. Keep inspecting `data`,
`result`, `error`, and `success` when collecting partial failures.

The [runnable quickstart](index.md#quickstart) collects values with
`values = [task.unwrap() for task in tasks]` after `process_all()` returns.
The batch has already finished when `unwrap()` runs, so this does not make
processing fail fast.

## Streaming and cleanup

Use an async context to own streaming work:

```python
async with engine.iter_results(items) as results:
    async for task in results:
        consume(task)
```

Each call returns a context for one lazy, single-use iterator. The first iteration
starts processing. Entering and leaving the context without iteration does not
consume input or acquire ownership of its source. Results arrive in completion
order as terminal `AquteTask` objects. `await engine.process_all(items)` owns the
same context internally and returns a list in input order.

Context exit waits for the producer and workers to stop after full consumption,
an early `break`, a consumer exception, a source exception, or cancellation.
Source and consumer errors propagate. During processing, handler exceptions
derived from `Exception` remain task error values. Handler errors during
cancellation cleanup propagate as `ExceptionGroup`.
Caller cancellation, including a deadline during cleanup, propagates if handler
cleanup succeeds. Cleanup requires sources, handlers, and rate limiters to
cooperate with cancellation; it cannot forcibly terminate them.
Aqute closes started generator sources. Callers own other source resources,
including custom iterators with `close()` or `aclose()` methods.

With `retry_mode="requeue"`, shutdown order depends on what stops the stream.

| Trigger | What happens |
| --- | --- |
| Cancellation while `process_all()` or `anext(results)` waits for a result | No new handler can start after the cancellation request, even if a limiter grants a permit. The limiter can still charge that permit. |
| Cancellation between reads or an early `break` | New handler calls stop when the consumer exits the context. |
| The source fails before helper shutdown starts | The producer immediately requests cancellation of the run, even if the consumer holds a result. A concurrent `finish()` raises `AquteError`. The next read or context exit raises the source error after cleanup. |
| The source runs out of items | Queued work and delayed retries finish normally. |

When the helper initiates shutdown, it stops new handler calls, waits for
source cleanup, then cancels the workers. Source cleanup must be able to finish
without waiting for handler cancellation. Handlers that already started can
have side effects. Handler cleanup errors take precedence over source errors.

Use each context and iterator once, and consume results inside the context.
For one result at a time, call `await anext(results)` on the yielded iterator.
Do not call `aclose()` on the context; leave the `async with` block instead.
Use the engine sequentially. Before reusing it with a helper after partial
consumption, retrieve all retained results. Both helpers raise `AquteError` when
results remain in the result queue, including a caller-supplied queue. Rejection
occurs before acquiring the new source or invoking its handler. Retained outcomes
remain unchanged and available through `get_result()` or `drain_results()`.
Drain them explicitly before retrying:

```python
previous_results = engine.drain_results()
new_results = await engine.process_all(new_items)
```

The new helper run returns only its own results. Use a fresh engine when old
results must remain in their original queue. Helpers require a fresh or stopped
engine with no pending manual tasks. Conflicting setup raises `AquteError` before
consuming input. Preloading with `add_task()` before either helper is rejected.
Use the manual API to finish such work while draining results, then stop the
engine before using a helper. Use a fresh engine for each helper run when reuse
is unnecessary. Helpers accept synchronous and asynchronous inputs; recreate an
exhausted generator before repeating a run.

## Buffering

All Aqute runs use finite buffering by default, including the manual API. With
`W` workers, omitted limits or `None` give each queue capacity `W`: pending input,
terminal results, and the internal worker-result queue. Slow result consumption
blocks further processing and admission.

Set `input_task_queue_size=I` to override the input capacity. A positive value is
a finite item limit; `input_task_queue_size=0` is unlimited.
A supplied `result_queue=asyncio.Queue(R)` sets both result queues to capacity `R`.
It keeps its identity and capacity, including `asyncio.Queue(0)` for unlimited
results. Aqute does not resize or replace it. Helper and manual runs use the same
limits, including after reuse. Published results remain available after cleanup
through `get_result()` or `drain_results()`.

With positive input capacity `I`, result capacity `R`, and one producer, Aqute
retains at most `I + 2*R + W + 3` input/result items, including pending admission,
the collector-held result, and the currently yielded item. The default helper
bound is `4*W + 3` items. The internal worker-result queue uses capacity `R` too.

With `retry_mode="requeue"` and finite input capacity, both limits apply to new input.

- Fewer than `I` tasks are ready for a worker.
- Fewer than `W + I` tasks are ready, delayed, or assigned to a worker in total.

Each task holds one slot until its terminal result enters the internal result
queue. A due retry reuses its slot even if `I` tasks are already ready. The
overall buffering bound stays the same. Unlimited input disables both limits.

This is an item-count bound, not a byte limit. It excludes items retained by the
source or caller and the growing list returned by `process_all()`. A queue size of
zero is unlimited. Multiple independent producer calls can each hold an item
while waiting for admission; the formula above assumes one producer.

For manual flows without a concurrent result consumer, see
[manual buffering](#manual-buffering). The
[changelog](https://github.com/insomnes/aqute/blob/main/CHANGELOG.md) describes
migration from the older unlimited defaults.

## Concurrency, rate, and priority

`workers_count` limits occupied workers; it does not specify requests per second.
Set `rate_limiter` to control attempt admission. Every retry acquires it again.
An attempt occupies its worker while it waits for rate-limit permission.
Retry delays occupy a worker in the default `"inline"` mode.
CPU-heavy or blocking handlers block the event loop. For synchronous I/O, see
[thread offloading and its limits](reference.md#synchronous-io-handlers).

Use `TokenBucketRateLimiter(max_rate=N)` to space grants by at least `1 / N`
seconds, with one initial grant available immediately. To pause all workers after
throttling, wrap a limiter in `PausableRateLimiter` and call `pause_for()` inside
the handler before raising a retryable error. Pauses delay admission, leave
already admitted requests running, and can cause delayed grants to resume together.
With `"requeue"`, a retry delay and a shared pause can overlap. Once the retry
becomes ready, a worker must still acquire permission before calling the handler.
The pause and the limiter's other state persist when the engine is reused.
See [rate limiters](reference.md#rate-limiters) for imports, periods, bursts,
shared pauses, and custom limiters.

With `use_priority_queue=True`, lower `task_priority` values run first among
ready tasks. Priority does not order callers still waiting for admission or
preempt occupied workers. Increasing input capacity lets more tasks compete by
priority and retains more inputs.

## Errors, retries, and timeouts

Handler exceptions derived from `Exception` become `AquteTask.error` values.
`retry_count` specifies extra attempts; its default is zero.
`specific_errors_to_retry` selects exception types.
When omitted, it defaults to `None`: every caught handler error is eligible while
the retry budget remains. An empty tuple, `()`, selects no errors.
`errors_to_not_retry` excludes types and takes precedence when both filters match.

`retry_delay(failed_attempt, error)` optionally returns finite, nonnegative seconds.
The failed-attempt number is 1-based. The callback runs only when another attempt
is permitted. The default delay is zero. The [retry example](retry_progress.md)
contains a capped exponential-backoff callback with jitter.

Suppose one worker handles A while B waits at the same priority. A fails once.

| Retry mode | Handler order | What the worker does |
| --- | --- | --- |
| `"inline"` (default) | A → A → B | Keeps A during the delay and retries it before taking B. |
| `"requeue"` | A → B → A | Takes B while A waits for its retry. |

In requeue mode, the same task joins the tail of ready work at its priority
when the delay expires. A zero delay makes it ready immediately. Without
priority, ready tasks run in queue order. Any free worker can take a retry.
A per-worker limiter uses the assigned worker's bucket for that attempt.

Set `retry_mode` on `Aqute` for batch, streaming, or manual processing.
This engine retries each failed `fetch` call once and shares a rate limit across
all four workers.

```python
from aqute import Aqute
from aqute.ratelimiter import TokenBucketRateLimiter

engine = Aqute(
    fetch,
    workers_count=4,
    retry_count=1,
    retry_delay=lambda _attempt, _error: 0.25,
    retry_mode="requeue",
    rate_limiter=TokenBucketRateLimiter(max_rate=10),
)
```

Delayed and ready requeues count as `pending`. An assigned attempt waiting for
the limiter counts as `running`. The `retries` counter increases when the
retried handler starts. `finish()` waits for delayed work. `stop()` and run
cancellation discard it.

Invalid delays raise `ValueError` inside the worker `ExceptionGroup`. Callback
errors and limiter failures also stop the worker group and propagate. A retry
can repeat a side effect, so applications must decide whether retrying is safe.

**Since 0.10.2:** If an awaited operation propagates `asyncio.CancelledError`
without a cancellation request on the worker, the run fails with an
`ExceptionGroup` containing `AquteError`. For example, this occurs when a handler
awaits an independently cancelled `asyncio.Future`. The cancelled work is not
retried and produces no terminal task result. Aqute cancels sibling workers and
waits for their cooperative cleanup. Cancellation requested through `stop()` or
by the caller keeps its existing behavior.

`task_timeout_seconds` limits each handler attempt and produces
`AquteTaskTimeoutError`. Rate-limit and retry-delay waits are excluded. A zero or
negative timeout prevents handler invocation. Add `AquteTaskTimeoutError` to
`errors_to_not_retry` when timeouts must not be retried.

**Since 0.10.2:** A handler-raised `TimeoutError` retains its original type and
message when the Aqute deadline has not expired, including when
`task_timeout_seconds=None`. Retry filters now match that original exception.
Previously, Aqute converted it to `AquteTaskTimeoutError`. Use `TimeoutError` in
the filters for handler timeouts and `AquteTaskTimeoutError` for Aqute deadlines.
Include both types to select or exclude both kinds of timeout.

Import the public exception types directly from `aqute`:

```python
from aqute import AquteError, AquteTaskTimeoutError, AquteTooManyTasksFailedError
```

`start_timeout_seconds` limits waiting for the first input after start, including
an asynchronous source's first item. Prequeued inputs do not wait, even at zero
or negative values. If the startup wait begins before any input arrives or
completion is signalled, it remains subject to the timeout. Empty input requires
no wait when `finish()` or `finish_submitting()` signals completion before that
wait begins.

`total_failed_tasks_limit` stops processing
with `AquteTooManyTasksFailedError` when collected terminal failures reach the limit.
The limit is inclusive: `total_failed_tasks_limit=1` stops on the first collected
terminal failure, after publishing that task's result. The background run task
raises the error and cancels remaining workers; cancelled handlers do not produce
terminal results.

**Since 0.10.3:** `finish()` and `iter_results()` raise `AquteError` if processing
is independently cancelled, for example by another caller invoking `stop()`.
If handler cancellation cleanup succeeds, cancellation of the consuming caller
propagates as `CancelledError`. Under the same condition, an expired outer
`asyncio.timeout` raises `TimeoutError`, including during cooperative cleanup.

In the manual API, `finish()` propagates the run error. `get_result()` returns
already-published results first, then propagates the error when the queue is empty
and the run has failed. A blocked `add_task()` also propagates the run error if
the failed run completes before its admission wait returns. Keep failure handling
around the full lifecycle, including [shutdown](#manual-processing-and-shutdown).
Source exceptions propagate after helper cleanup.

The `aqute.worker` logger emits `WARNING` for each handler exception or timeout,
including attempts that will be retried. A warning does not prove terminal failure;
use terminal task outcomes to determine success. To suppress these warnings in
an application that reports outcomes itself:

```python
import logging

logging.getLogger("aqute.worker").setLevel(logging.ERROR)
```

This also suppresses warnings for terminal handler failures. It does not change
retries or result delivery.

The [HTTP recipe](http_client.md) applies these rules to transport errors and HTTP 429.

## Manual processing and shutdown

Use the Aqute async context manager, or call `engine.start()` and later
`await engine.stop()` in a `finally` block. `start()` is synchronous and returns
the background `asyncio.Task`. Awaiting that task waits for the whole run to end;
do not `await engine.start()` before submitting input. The
[manual drain example](manual_drain.md) shows explicit start and cleanup.

Start workers before filling a bounded input queue; otherwise `add_task()` raises
`AquteError` when the input queue is already full. With default limits, submit with
`await add_task(data)` and consume results concurrently with `await get_result()`.
Custom IDs use `task_id`; omitted IDs are generated.
`drain_results()` removes currently available results without waiting.
`get_result()` raises `AquteError` after normal completion when no results remain.
While the run is active and the result queue is empty, `get_result()` waits for
a result or run completion, with no timeout of its own.
After start, a full input queue makes `add_task()` wait for capacity;
it raises `AquteError` if the run completes normally before admission.
Default capacity `workers_count` can therefore block service callers
inside submission, so bound concurrent callers or apply an admission timeout.
Cancellation or a timeout can race completed admission: it does not prove that
the task was not accepted. Aqute counts accepted work even when the submitting
caller is cancelled. Retrying a cancelled submission can duplicate processing;
caller-supplied task IDs do not deduplicate work. The same admission ambiguity
applies to `Foreman.add_task()`.

**Since 0.10.2:** Concurrent `add_task()` calls with omitted or empty IDs receive
distinct generated IDs within one run, including while waiting for input capacity.
Cancelled submissions can leave gaps. `stop()` resets the sequence, so later runs
can reuse generated IDs. Caller-supplied IDs are not checked for duplicates or
collisions with generated IDs.

Results use one shared queue. `get_result()` returns the next available result,
not necessarily the result of the caller's last `add_task()`. For per-caller
responses, use one result consumer and route each task by `task.task_id` to an
application-owned `asyncio.Future`. Register the future under a unique ID before
`await add_task(data, task_id=...)`, because processing can finish during
submission. The application owns cancellation and cleanup of these futures,
including submission failures and shutdown. Check `task.success` or use
`task.unwrap()` when delivering results; a successful result can be `None`.
The runnable [per-caller request pool](request_pool.md) shows this routing pattern,
caller cancellation, and an engine that stays open for later requests.

`finish_submitting()` signals that input submission is complete. `await finish()`
also sends that signal and waits for processing. Stop producers before either
call. These methods do not reject later submissions while the run still has work.
`await run()` starts processing and finishes work submitted before start.
With finite result queues, keep the consumer running while awaiting completion.
For pre-submit-then-run, explicitly set both queues unlimited. For run-then-drain,
set only the result queue unlimited; see [manual buffering](#manual-buffering)
and the [manual drain example](manual_drain.md). After `run()` or `finish()`
completes, await `stop()` before starting a helper.

The executable [service shutdown example](service_shutdown.md) shows:

1. Signal the producer to stop accepting new input.
2. Keep the result consumer running while the producer completes its current submission.
3. Await `finish()` and result draining under `asyncio.timeout`.
4. On deadline expiry, cancel the producer and consumer, then await `stop()`.

`stop()` cancels processing and waits for worker cleanup. It does not drain pending
input. A drain deadline requests cancellation; it cannot force an uncooperative
coroutine to terminate. The example's caller receives whether draining timed out.
In-process completion does not imply durable delivery.
If the run has failed, `stop()` re-raises its error after cleanup, even if another
call already raised it. This also applies to cleanup through the async context
manager or a `finally` block.

If handler cleanup raises an ordinary exception while unwinding cancellation,
shutdown raises `ExceptionGroup` containing that exception after cooperative
worker cleanup. This also applies when caller cancellation initiates cleanup
through `stop()`, `finish()`, `process_all()`, or context exit. The failed invocation
is not retried and does not produce an ordinary task result. A genuine per-attempt
timeout remains subject to the configured retry policy.

Unconsumed results already published to `result_queue` remain available after
`stop()`, including with a caller-supplied queue. Its identity and capacity remain
unchanged. Handler completion and terminal counters do not guarantee publication;
unpublished results may be lost during shutdown.

After `stop()` completes cleanup, including when it raises a cleanup error, the
run task and counters are reset. Call `start()` again to reuse the same engine.
Drain retained results before using a helper again. After cancelling `finish()`,
call `stop()` before reusing the engine.

<span id="queue-default-migration"></span>

### Manual buffering

With the default finite queues, keep a result consumer running while submitting
and awaiting `finish()`. Without it, `add_task()` or `finish()` can wait indefinitely;
Aqute does not detect this arrangement.

For run-then-drain, start the engine before submission and set
`result_queue=asyncio.Queue(0)`. The input queue can keep its default capacity.
Results accumulate in memory until drained; see the [manual drain recipe](manual_drain.md).

To submit every input before starting and drain results after completion, make
both queues unlimited:

```python
engine = Aqute(
    handle,
    workers_count=32,
    input_task_queue_size=0,
    result_queue=asyncio.Queue(0),
)
```

A full input queue before `start()` raises `AquteError`; start processing first or
choose unlimited input explicitly. Stop producers before signalling completion.

## Progress counters

`engine.counters` returns an immutable `AquteCounters` snapshot for the current run.

| Counter | Meaning |
| --- | --- |
| `pending` | Admitted tasks awaiting a worker, including delayed and ready requeues. Excludes blocked submissions. |
| `running` | Occupied workers, including rate-limit waits, inline retry delays, and result-publication waits. |
| `succeeded` | Terminal successful handler outcomes. |
| `failed` | Terminal failed handler outcomes after retry rules; excludes cancelled work. |
| `retries` | Additional handler invocations that started; excludes retries still waiting. |

Reading or draining results does not change terminal counts. A worker can have a
terminal outcome while waiting to publish it, so `running` can overlap with the
terminal counts. `stop()` resets all counts after cleanup. Retained results do not
become counts in a later run.

Helpers stop on exit. Inspect their counters during iteration, or use the manual
flow to inspect them after `finish()` and before `stop()`. The
[retry](retry_progress.md) and [service](service_shutdown.md) examples log these
snapshots.
