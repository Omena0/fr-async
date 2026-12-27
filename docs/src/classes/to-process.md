# `ToProcess`

Runs a callable in a PyMizu worker process and sends its result back to the
yielding task. It requires a standard GIL-enabled CPython build; PyMizu does
not currently support free-threaded CPython. Use it for CPU-bound Python work;
unlike [ToThread](to-thread.md), it does not share ordinary Python object
identity or mutations with the caller.

**Source:** [fr_async/messages.py:243](../../fr_async/messages.py:243)

## Installation

Install the optional process extra:

```sh
pip install "fr-async[process]"
```

This installs PyMizu with its `cloudpickle` extra, allowing local functions,
closures, and lambdas as submitted callables. Without that extra, callables
must be importable by the worker process.

## Constructor

```python
ToProcess(
    func: Callable[..., T],
    /,
    *args: Any,
    background: bool = False,
    timeout: float | None = None,
    **kwargs: Any,
)
```

The callable and arguments are submitted to the loop's lazily-created
PyMizu `PoolExecutor`. `background=True` runs it detached. The optional
`timeout` applies to the message wait; it does not forcibly interrupt a
callable that is already running.

## Process semantics

- Arguments and results cross a process boundary. Mutating a normal list or
  dictionary in the worker does not mutate the caller's object.
- Submitted callables and their arguments must be supported by PyMizu's
  serialization rules. Install the `process` extra for cloudpickle support.
- Worker exceptions may be surfaced as PyMizu task errors rather than the
  original exception type.
- The worker pool is created on first use and shut down with the event loop.

The pool size defaults to the process-available CPU count. Pass
`process_workers=N` to `ExecutionLoop` to override it.

## Example

```python
from fr_async import ExecutionLoop, Yieldable, ToProcess

def main():
    result = yield ToProcess(pow, 2, 20)
    print(result)  # 1048576

ExecutionLoop().run(Yieldable(main))
```

Use [AsCompleted](as-completed.md) to mix `ToProcess` and `ToThread`
operations and consume their results in completion order.
