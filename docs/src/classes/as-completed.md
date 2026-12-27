# `AsCompleted`

Submits [ToThread](to-thread.md) and [ToProcess](to-process.md) operations,
plus tasks, and exposes their results as an iterator in completion order.

**Source:** [fr_async/messages.py:261](fr_async/messages.py:261)

## Constructor

```python
class AsCompleted[T](
    BackgroundMessage,
    YieldTypeIs[ReturnsAfter[None, Generator[T]]],
):
    def __init__(
        self,
        *items: ToThread[T, Any] | ToProcess[T, Any] | Task[T],
        background: bool = False,
        timeout: float | None = None,
    ):
        ...
```

Pass `ToThread` and `ToProcess` messages, task targets, or a mixture. Executor
operations are submitted when the message is registered; each uses its own
backend. Task targets are observed through task joiners. `timeout` limits the
wait for the first result; it does not forcibly stop already-running work.
With no items, it resolves immediately and returns an empty iterator.

## Public methods

### `register`

Submits every operation to its corresponding executor. Each completion is
queued as it arrives.

### `receive`

Records a future's result or exception. It reports `True` when the first
completion makes the iterator ready.

### `__iter__`

Returns results in completion order. An operation's exception is raised while
iterating, at the position where that operation completes.

## Example

```python
from fr_async.messages import AsCompleted, ToProcess, ToThread

def main():
    results = yield AsCompleted(
        ToThread(fetch, "first"),
        ToThread(fetch, "second"),
        ToProcess(cpu_bound, 42),
    )
    for result in results:
        print(result)
```
