from concurrent.futures import Executor, Future, ThreadPoolExecutor
from contextlib import contextmanager, suppress
from collections.abc import Generator
from selectors import SelectorKey
from queue import SimpleQueue
from collections import deque
from typing import Any, cast
import selectors
import itertools
import os
import socket
import sysconfig
import heapq
import time

from .exceptions import NoEventLoopException, TaskTimeoutError
lazy from .classes import Task, Yieldable
lazy from .scheduler import BaseScheduler
lazy from .utils import log
from .messages import *


class _DequeScheduler(BaseScheduler):
    def __init__(self):
        self.tasks: deque[Task] = deque()
        self._queued: set[Task] = set()

    def add(self, task, *, immediate=False):
        if task in self._queued:
            if immediate:
                self.tasks.remove(task)
                self.tasks.appendleft(task)
            return

        self._queued.add(task)
        if immediate:
            self.tasks.appendleft(task)
        else:
            self.tasks.append(task)

    def pop(self) -> Task:
        task = self.tasks.popleft()
        self._queued.remove(task)
        return task

    def remove(self, task):
        self.tasks.remove(task)
        self._queued.remove(task)

    def account(self, task, runtime):
        pass

    def __contains__(self, task: Task) -> bool:
        return task in self._queued

    def __bool__(self) -> bool:
        return bool(self.tasks)

    def __len__(self) -> int:
        return len(self.tasks)

_NOTREADY = object()

def _socket_event_mask(message: Message) -> int:
    return selectors.EVENT_WRITE if isinstance(message, WaitWritable) else selectors.EVENT_READ


def _background_message[T](message: BackgroundMessage) -> Generator[BackgroundMessage, Any, Any]:
    message.background = False
    try:
        return (yield message)
    finally:
        message.background = True

_loop: ExecutionLoop | None = None
class ExecutionLoop:
    def __init__(
        self,
        scheduler: type[BaseScheduler] | None = None,
        *,
        process_workers: int | None = None,
    ):
        if process_workers is not None:
            if isinstance(process_workers, bool) or not isinstance(process_workers, int):  # pyright: ignore[reportUnnecessaryIsInstance]
                raise TypeError('process_workers must be an integer or None.')
            if process_workers < 1:
                raise ValueError('process_workers must be at least 1.')

        self.scheduler: BaseScheduler = (scheduler or _DequeScheduler)()
        self._run_frames: list[dict[str, float]] = []

        self.selector = selectors.DefaultSelector()
        self.running = False

        self.pending = 0

        self.running_tasks: set[Task] = set()
        self._current_task: Task | None = None

        self.timers: list[tuple[float, int, Message | None, Task, bool]] = []
        self._timer_id = itertools.count()

        self.executor = ThreadPoolExecutor()
        self.process_workers = process_workers
        self._process_executor: Executor | None = None
        self.completed: SimpleQueue[tuple[Message, Task, Future[Any]]] = SimpleQueue()
        self.abandoned_completions: dict[tuple[Message, Task], int] = {}
        self._has_timed_out_work = False

        self.wakeup_r, self.wakeup_w = socket.socketpair()
        self.wakeup_r.setblocking(False)
        self.wakeup_w.setblocking(False)

        self.selector.register(self.wakeup_r, selectors.EVENT_READ, None)

        global _loop
        _loop = self

    @property
    def process_executor(self) -> Executor:
        'Create the PyMizu process executor on first use.'
        if sysconfig.get_config_var('Py_GIL_DISABLED'):
            raise RuntimeError(
                'ToProcess requires a GIL-enabled CPython build; '
                'use ToThread on free-threaded Python.'
            )

        if self._process_executor is None:
            try:
                from pymizu import PoolExecutor  # pyright: ignore[reportMissingImports, reportUnknownVariableType]
            except ImportError as exc:
                raise RuntimeError(
                    'ToProcess requires the optional dependency: '
                    'install fr-async[process].'
                ) from exc

            workers = self.process_workers
            if workers is None:
                workers = os.process_cpu_count() or os.cpu_count() or 1
            if workers < 1:
                raise ValueError('process_workers must be at least 1.')

            pool_executor: Any = cast('Any', PoolExecutor)
            self._process_executor = cast('Executor', pool_executor.create(n_workers=workers))

        return self._process_executor

    def process_timers(self):
        now = time.monotonic()

        while self.timers and self.timers[0][0] <= now:
            deadline, _sequence, message, task, is_timeout = heapq.heappop(self.timers)

            # A Sleep has both its own deadline and, optionally, a timeout.
            if message is not None and is_timeout:
                self.pending -= 1
                if not message._resolved:
                    self._cancel_message_wait(message, task)
                continue

            # Task-level timeout timer (message is None)
            if message is None:
                if task._timeout_deadline != deadline:
                    continue
                self.pending -= 1
                task._timeout_deadline = None
                self._expire_task(task)
                continue

            # Sleep deadline.
            self.pending -= 1
            self._remove_timer_wait(message, task)
            message.resolve([])
            if task.is_ready:
                self.schedule(task)

    def _discard_stale_timeout_timers(self) -> None:
        while self.timers:
            deadline, _sequence, message, task, _is_timeout = self.timers[0]
            if message is not None or task._timeout_deadline == deadline:
                return
            heapq.heappop(self.timers)

    def _start_task_timeout(self, task: Task) -> None:
        if task.timeout is None or task._timeout_started or task.done:
            return

        task._timeout_started = True
        deadline = time.monotonic() + task.timeout
        task._timeout_deadline = deadline
        heapq.heappush(
            self.timers,
            (deadline, next(self._timer_id), None, task, True),
        )
        self.pending += 1

    def _clear_task_timeout(self, task: Task) -> None:
        if task._timeout_deadline is None:
            return

        task._timeout_deadline = None
        self.pending -= 1

    def _expire_task(self, task: Task) -> None:
        if task.done or task._timeout_expired:
            return

        task._timeout_expired = True
        self._cancel_task_waits(task)
        task.throw_value(TaskTimeoutError(f'{task!r} exceeded its {task.timeout}s timeout'))
        self.schedule(task, immediate=True)

    @staticmethod
    def _abandoned_completion_count(message: Message, remaining: int) -> int:
        if isinstance(message, AsCompleted):
            as_completed = cast('AsCompleted[Any]', message)
            pending_targets = sum(not target.done for target in as_completed.targets)
            return max(0, remaining - pending_targets)
        if message._reg_type in ('thread', 'process') or message._type == 'execute':
            return remaining
        return 0

    def _cancel_task_waits(self, task: Task) -> None:
        for message in tuple(task.wait_for):
            self._remove_timer_wait(message, task)
            self._remove_socket_wait(message)
            self._remove_join_wait(message, task)

            remaining = message._pending_count
            if remaining:
                abandoned = self._abandoned_completion_count(message, remaining)
                if abandoned:
                    key = (message, task)
                    self.abandoned_completions[key] = self.abandoned_completions.get(key, 0) + abandoned
                    self._has_timed_out_work = True
                self.pending -= remaining
                message._pending_count = 0

            if isinstance(message, Collect):
                self._cancel_collect_messages(cast('Collect[Any]', message), task)
            message.resolve([])

        task.wait_for.clear()

    def _cancel_collect_messages(self, message: Collect[Any], task: Task[Any]) -> None:
        'Cancel child message waits owned by a timed-out collection.'
        for child, waiter in tuple(message.message_waiters.items()):
            child_message: Message = child
            if child_message in waiter.wait_for:
                waiter.wait_for.remove(child_message)
            self._remove_timer_wait(child_message, waiter)
            self._remove_socket_wait(child_message)
            self._remove_join_wait(child_message, waiter)
            if isinstance(child_message, Collect):
                self._cancel_collect_messages(cast('Collect[Any]', child_message), waiter)
            remaining = child_message._pending_count
            if remaining:
                child_base: Message = cast('Message', child_message)
                abandoned = self._abandoned_completion_count(child_base, remaining)
                if abandoned:
                    key: tuple[Message, Task[Any]] = (child_base, waiter)
                    self.abandoned_completions[key] = self.abandoned_completions.get(key, 0) + abandoned
                    self._has_timed_out_work = True
                self.pending -= remaining
                child_message._pending_count = 0
            child_message.resolve([])
        message.message_waiters.clear()
    def _cancel_message_wait(self, message: Message, task: Task) -> None:
        'Cancel a specific message wait due to timeout, throwing TaskTimeoutError into the task.'
        if message in task.wait_for:
            task.wait_for.remove(message)

        self._remove_timer_wait(message, task)
        self._remove_socket_wait(message)
        self._remove_join_wait(message, task)

        remaining = message._pending_count
        if remaining:
            abandoned = self._abandoned_completion_count(message, remaining)
            if abandoned:
                key = (message, task)
                self.abandoned_completions[key] = self.abandoned_completions.get(key, 0) + abandoned
                self._has_timed_out_work = True
            self.pending -= remaining
            message._pending_count = 0
        if isinstance(message, Collect):
            self._cancel_collect_messages(cast('Collect[Any]', message), task)
        error = TaskTimeoutError(f'message {message!r} exceeded its {message.timeout}s timeout')
        message._collect_exception = error
        message.resolve([])

        task.throw_value(error)
        self.schedule(task, immediate=True)

    def _remove_timer_wait(self, message: Message, task: Task) -> None:
        kept = [entry for entry in self.timers if not (entry[2] is message and entry[3] is task)]
        removed_timeouts = sum(
            entry[4] for entry in self.timers
            if entry[2] is message and entry[3] is task
        )
        if len(kept) != len(self.timers):
            self.timers = kept
            heapq.heapify(self.timers)
            self.pending -= removed_timeouts

    def _remove_socket_wait(self, message: Message) -> None:
        if not isinstance(message, MessageWithSocket):
            return

        sock_msg: MessageWithSocket = message
        try:
            key = self.selector.get_key(sock_msg.socket)
        except KeyError:
            return

        data = key.data
        if not isinstance(data, dict) or message not in data:
            return
        data = dict(cast('dict[Any, Any]', data))
        del data[message]
        if data:
            events = 0
            for pending_message in data:
                events |= _socket_event_mask(pending_message)
            self.selector.modify(key.fileobj, events, data)
        else:
            self.selector.unregister(key.fileobj)

    @staticmethod
    def _remove_join_wait(message: Message, task: Task) -> None:
        targets: tuple[Task[Any], ...] = ()
        if isinstance(message, AsCompleted):
            targets = cast('AsCompleted[Any]', message).targets
        elif isinstance(message, Collect):
            targets = tuple(
                item for item in cast('Collect[Any]', message).items
                if isinstance(item, Task)
            )
        elif isinstance(message, TaskJoin):
            targets = (cast('TaskJoin[Any]', message).target,)

        for joined_task in targets:
            joined_task._joiners[:] = [
                joiner for joiner in joined_task._joiners
                if joiner != (message, task)
            ]

    def process_event(self, key: SelectorKey, event: int):
        # Thread
        if key.fileobj is self.wakeup_r:
            self.process_completed()
            return

        # Socket
        for message, task in list(key.data.items()):
            if not event & _socket_event_mask(message):
                continue

            message.resolve(event)

            if message.is_resolved():
                self.pending -= 1
                del key.data[message]

                if isinstance(message, Accept):
                    task.return_value(message.result)

                if task.is_ready:
                    self.schedule(task)

        if key.data:
            events = 0
            for pending_message in key.data:
                events |= _socket_event_mask(pending_message)
            self.selector.modify(key.fileobj, events, key.data)
        else:
            self.selector.unregister(key.fileobj)

    def poll(self):
        if self.scheduler:
            return

        self._discard_stale_timeout_timers()
        timeout = None
        if self.timers:
            timeout = max(0, self.timers[0][0] - time.monotonic())

        events = self.selector.select(timeout)

        self.process_timers()

        if self.scheduler:
            return

        for key, event in events:
            self.process_event(key, event)

    @contextmanager
    def pause_accounting(self):
        frames = tuple(self._run_frames)
        start = time.monotonic()

        try:
            yield
        finally:
            elapsed = time.monotonic() - start

            for frame in frames:
                frame["paused"] += elapsed

    def run_one(self):
        task = self.scheduler.pop()
        self._start_task_timeout(task)

        frame = {"paused": 0.0}
        self._run_frames.append(frame)
        self.running_tasks.add(task)
        previous_task = self._current_task
        self._current_task = task

        start = time.monotonic()

        try:
            result = task._context.run(self.run_task, task)
        except StopIteration as exc:
            task.done = True
            task.result = exc.value
            task.exception = None
            result = exc.value
        except BaseException as exc:
            task.done = True
            task.exception = exc
            task.result = None
            result = _NOTREADY
        finally:
            self._current_task = previous_task
            runtime = max(
                0.0,
                time.monotonic() - start - frame["paused"],
            )
            self.running_tasks.remove(task)
            self._run_frames.pop()
            self.scheduler.account(task, runtime)

        result = self._check_task_timeout(task, result)
        self._finish_task(task, result)

    def _finish_task(self, task: Task, result: Any) -> None:
        parent = task.parent
        self._resolve_joiners(task)

        if parent is task and task.done:
            if task.exception is not None:
                raise task.exception
            return

        if task.exception is not None:
            if parent is not None:
                parent.throw_value(task.exception)
                self.schedule(parent, parent.parent, immediate=True)
            return

        if result is not _NOTREADY:
            self._dispatch_result(task, result, parent)

    def _dispatch_result(
        self,
        task: Task,
        result: Any,
        parent: Task | None,
    ) -> None:
        if isinstance(result, BackgroundMessage) and result.background:
            result = Task(_background_message(result), background=True, immediate=True)

        if isinstance(result, Task) and not task.done:
            log(f'{result.immediate=}')
            log(f'{result.background=}')
            child = cast('Task[Any]', result)

            if child.background:
                self.schedule(child, immediate=child.immediate)
                task.return_value(child)
                self.schedule(task, task.parent, immediate=True)
            else:
                self.handle_message(task, TaskJoin(child))
                self.scheduler.deactivate(task)
                self.schedule(child, task, immediate=child.immediate)
            return

        if isinstance(result, Message):
            self.handle_message(task, result)
            if not result.is_resolved():
                self.scheduler.deactivate(task)
            elif task.is_ready:
                self.schedule(task)
        elif isinstance(result, Messages):
            messages = tuple(result.messages)
            if not messages:
                self.schedule(task)
                return
            for message in messages:
                self.handle_message(task, message)
            if any(not message.is_resolved() for message in messages):
                self.scheduler.deactivate(task)
            elif task.is_ready:
                self.schedule(task)
        elif result is None and not task.done:
            self.schedule(task)
        elif parent is not None:
            parent.return_value(result)
            log('Rescheduling immediately')
            self.schedule(parent, parent.parent, immediate=True)
        elif not task.done:
            self.schedule(task)
    def _check_task_timeout(self, task: Task, result: Any) -> Any:
        deadline = task._timeout_deadline
        timed_out_now = deadline is not None and time.monotonic() >= deadline
        if timed_out_now and not task._timeout_expired:
            self._clear_task_timeout(task)
            timeout_error = TaskTimeoutError(f'{task!r} exceeded its {task.timeout}s timeout')
            if task.done:
                task._timeout_expired = True
                task.exception = timeout_error
                task.result = None
            else:
                self._expire_task(task)
                self.schedule(task, immediate=True)
                result = _NOTREADY
        elif task._timeout_expired:
            timeout_error = TaskTimeoutError(f'{task!r} exceeded its {task.timeout}s timeout')
            if task.done:
                task.exception = timeout_error
                task.result = None
            else:
                self.schedule(task, immediate=True)
                result = _NOTREADY

        if task.done:
            self._clear_task_timeout(task)
        return result

    def _resolve_joiners(self, task: Task) -> None:
        if not (task.done and task._joiners):
            return
        for message, waiter in task._joiners:
            self.pending -= 1
            if isinstance(message, BackgroundMessage):
                message.task_completed(task, waiter)
            else:
                message.resolve([])
                message._collect_result = task.result
                waiter.return_value(task.result)
            if waiter.is_ready:
                self.schedule(waiter)
        task._joiners.clear()

    def run(self, initial: Yieldable | Task | None = None) -> bool | None:
        try:
            self.running = True

            task: Task | None = None

            if initial is not None:
                if isinstance(initial, Yieldable):
                    initial = initial()

                task = initial
                self.schedule(initial, initial)

            while self.running:
                self.process_timers()

                if self.scheduler:
                    self.run_one()
                else:
                    if not self.pending:
                        break
                    self.poll()

            return task.result if task is not None else None
        finally:
            self.shutdown()

    def handle_message(self, task: Task, message: Message):
        if message._type == 'register':
            message.register(task)

        elif message._type == 'execute':
            future = self.executor.submit(message.execute)
            future.add_done_callback(
                lambda future, message=message, task=task:
                    self.thread_completed(message, task, future)
            )

        task.wait_for.append(message)
        self.pending += message._pending_count
        message._registered = True

        if message.timeout is not None:
            deadline = time.monotonic() + message.timeout
            heapq.heappush(
                self.timers,
                (deadline, next(self._timer_id), message, task, True),
            )
            self.pending += 1
            message.add_done_callback(
                lambda _message, message=message, task=task:
                    self._remove_timer_wait(message, task)
            )

    def run_task(self, task: Task):
        log(f'\nRunning: {task}')

        if not task.is_ready:
            log(f"Task is not ready, waiting for: {task.wait_for[0]}.")
            return _NOTREADY

        result = task()
        log(f'{result=}')
        log(f'{task.parent=}')

        return result

    def schedule(self, task: Task, parent: Task | None = None, *, immediate=False):
        if task in self.running_tasks:
            return

        if parent is not None:
            task.parent = parent

        self.scheduler.add(task, immediate=immediate)

    def put_off(self, task: Task):
        if task in self.scheduler:
            self.scheduler.remove(task)

        self.scheduler.add(task)

    def process_completed(self):
        while True:
            try:
                self.wakeup_r.recv(4096)
            except BlockingIOError:
                break

        while not self.completed.empty():
            message, task, future = self.completed.get()

            abandoned_key = (message, task)
            abandoned_count = self.abandoned_completions.get(abandoned_key, 0)
            if abandoned_count:
                if abandoned_count == 1:
                    del self.abandoned_completions[abandoned_key]
                else:
                    self.abandoned_completions[abandoned_key] = abandoned_count - 1
                continue

            if message._reg_type == 'as_completed':
                self.pending -= 1

                message = cast('AsCompleted[Any]', message)

                if message.receive(future):
                    task.return_value(iter(message))

                    if task.is_ready:
                        self.schedule(task)

                continue

            try:
                value = future.result()
                message._collect_result = value
                task.return_value(value)
            except BaseException as exc:
                message._collect_exception = exc
                task.throw_value(exc)

            message.resolve([])
            self.pending -= 1
            message._pending_count -= 1

            if task.is_ready:
                self.schedule(task)

    def thread_completed(self, message: Message, task: Task, future: Future[Any]):
        self.completed.put((message, task, future))

        with suppress(OSError):
            self.wakeup_w.send(b'\0')

    def shutdown(self):
        wait = not self._has_timed_out_work
        cancel_futures = self._has_timed_out_work
        self.running = False

        try:
            self.executor.shutdown(wait=wait, cancel_futures=cancel_futures)
        finally:
            try:
                if self._process_executor is not None:
                    self._process_executor.shutdown(
                        wait=wait,
                        cancel_futures=cancel_futures,
                    )
            finally:
                self.selector.close()
                self.wakeup_r.close()
                self.wakeup_w.close()

def getEventLoop():
    if not _loop:
        raise NoEventLoopException('No event loop started')

    return _loop
