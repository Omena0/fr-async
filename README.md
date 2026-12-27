# fr-async

[![Lint](https://github.com/Omena0/fr-async/actions/workflows/lint.yml/badge.svg)](https://github.com/Omena0/fr-async/actions/workflows/lint.yml)
[![Test](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/Omena0/fr-async/main/.github/badges/test-score.json)](https://github.com/Omena0/fr-async/actions/workflows/test.yml)
[![PyPI](https://github.com/Omena0/fr-async/actions/workflows/publish.yml/badge.svg)](https://github.com/Omena0/fr-async/actions/workflows/publish.yml)
[![Docs](https://github.com/Omena0/fr-async/actions/workflows/pages.yml/badge.svg)](https://github.com/Omena0/fr-async/actions/workflows/pages.yml)

Async but with yield instead of await

## Blocking work

Use `ToThread` for blocking work that should share the current process.
For CPU-bound work on standard GIL-enabled CPython, install the optional
PyMizu backend and yield `ToProcess`:

```sh
pip install "fr-async[process]"
```

```python
from fr_async import ExecutionLoop, Yieldable, ToProcess

def main():
    result = yield ToProcess(pow, 2, 20)
    print(result)

ExecutionLoop().run(Yieldable(main))
```

`ToProcess` runs in a separate worker process and currently requires a
standard GIL-enabled CPython build. Arguments and results cross the process
boundary; ordinary mutable objects are not shared by identity. Use
`ExecutionLoop(process_workers=N)` to configure the worker count.
