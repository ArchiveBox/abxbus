"""Run with a cargo build --features tachyon and the existing Python and TS dev environments."""

import asyncio
import ctypes
import json
import os
import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

import pytest

from abxbus import (
    BaseEvent,
    EventBus,
    EventBusMiddleware,
    EventHandlerAbortedError,
    EventHandlerCompletionMode,
    EventHandlerConcurrencyMode,
    EventStatus,
)
from abxbus.lock_manager import ReentrantLock
from tests.test_cross_runtime_roundtrip import PyTsIntResultEvent, PyTsStringResultEvent

ROOT = Path(__file__).resolve().parents[2]
TARGET = ROOT / 'abxbus-core' / 'target' / 'debug'
LIBRARY = TARGET / ('libabxbus_core.dylib' if sys.platform == 'darwin' else 'libabxbus_core.so')


@contextmanager
def connect(path: Path | None = None):
    lib = ctypes.CDLL(str(LIBRARY))
    lib.abxbus_connect.argtypes = [ctypes.c_uint16, ctypes.c_char_p]
    lib.abxbus_connect.restype = ctypes.c_void_p
    lib.abxbus_request.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
    lib.abxbus_request.restype = ctypes.c_void_p
    lib.abxbus_release.argtypes = lib.abxbus_disconnect.argtypes = [ctypes.c_void_p]
    lib.abxbus_release.restype = lib.abxbus_disconnect.restype = None
    handle = lib.abxbus_connect(2, os.fsencode(path) if path else None)
    assert handle

    def request(operation: str, **kwargs: object):
        ptr = lib.abxbus_request(handle, json.dumps({'type': operation, **kwargs}).encode())
        assert ptr
        try:
            response = json.loads(ctypes.string_at(ptr))
        finally:
            lib.abxbus_release(ptr)
        assert response['type'] != 'error', response
        return response

    try:
        yield request
    finally:
        lib.abxbus_disconnect(handle)


async def test_cancel_dequeued_step_before_serial_permit():
    bus = EventBus(name='CancelStep', event_concurrency='bus-serial')
    entered, release = asyncio.Event(), asyncio.Event()
    handled: list[int] = []

    async def handle(event: PyTsIntResultEvent) -> int:
        if not handled:
            entered.set()
            await release.wait()
        handled.append(event.value)
        return event.value

    bus.on(PyTsIntResultEvent, handle)
    try:
        bus.emit(PyTsIntResultEvent(value=1, label='first'))
        await asyncio.wait_for(entered.wait(), timeout=2)
        queue = bus.pending_event_queue
        assert queue is not None
        second = bus.emit(PyTsIntResultEvent(value=2, label='second'))
        step = asyncio.create_task(bus.step())
        # get() on a nonempty queue doesn't suspend. The first yield in
        # step is the permit held by the automatic runner's first callback.
        await asyncio.sleep(0)
        assert bus.is_event_processing(second.event_id)
        bus.emit(PyTsIntResultEvent(value=3, label='third'))
        step.cancel()
        with pytest.raises(asyncio.CancelledError):
            await step
        release.set()
        await bus.wait_until_idle(timeout=2)
        assert handled == [1, 2, 3]
        assert await second.event_result() == 2
        await asyncio.wait_for(queue.join(), timeout=2)
    finally:
        release.set()
        await bus.destroy()


async def test_cancel_dequeued_step_inside_callback():
    bus = EventBus(name='CancelActiveStep', event_concurrency='bus-serial')
    entered, release = asyncio.Event(), asyncio.Event()
    calls: list[int] = []

    async def handle(event: PyTsIntResultEvent) -> int:
        calls.append(event.value)
        entered.set()
        await release.wait()
        return event.value

    bus.on(PyTsIntResultEvent, handle)
    try:
        # Emit and enter step in the same turn so the manual consumer,
        # not the automatic runner, owns the entry.
        async def consume():
            bus.emit(PyTsIntResultEvent(value=1, label='first'))
            await bus.step()

        step = asyncio.create_task(consume())
        await asyncio.wait_for(entered.wait(), timeout=2)
        step.cancel()
        with pytest.raises(asyncio.CancelledError):
            await step
        release.set()
        await bus.emit(PyTsIntResultEvent(value=2, label='second')).wait(timeout=2)
        await bus.wait_until_idle(timeout=2)
        assert calls == [1, 2]
        assert bus.pending_event_queue is not None
        await asyncio.wait_for(bus.pending_event_queue.join(), timeout=2)
    finally:
        release.set()
        await bus.destroy()


async def test_concurrent_now_during_pending_middleware():
    pending, release = asyncio.Event(), asyncio.Event()
    notifications: list[EventStatus] = []
    calls: list[str] = []

    class Middleware(EventBusMiddleware):
        async def on_event_change(self, eventbus: EventBus, event: BaseEvent, status: EventStatus) -> None:
            if isinstance(event, PyTsIntResultEvent):
                notifications.append(status)
                if status == EventStatus.PENDING:
                    pending.set()
                    await release.wait()

    bus = EventBus(name='ConcurrentNow', middlewares=[Middleware()])

    async def parent(event: PyTsStringResultEvent) -> str:
        child = bus.emit(PyTsIntResultEvent(value=7, label=event.marker))
        # Both waits inherit the serial parent's reentrant lock context.
        # Neither is allowed to run a second lifecycle for the same child.
        first = asyncio.create_task(child.now())
        await pending.wait()
        try:
            with pytest.raises(TimeoutError):
                await child.now(timeout=0.05)
        finally:
            release.set()
        assert await first is child
        return str(await child.event_result())

    def handle(event: PyTsIntResultEvent) -> int:
        calls.append(event.label)
        return event.value

    bus.on(PyTsStringResultEvent, parent)
    bus.on(PyTsIntResultEvent, handle)
    try:
        event = await bus.emit(PyTsStringResultEvent(marker='parent')).wait(timeout=5)
        assert await event.event_result() == '7'
        assert notifications == [EventStatus.PENDING, EventStatus.STARTED, EventStatus.COMPLETED]
        assert calls == ['parent']
    finally:
        release.set()
        await bus.destroy()


@pytest.mark.parametrize('copy_after_enqueue', [False, True])
async def test_independent_buses_can_process_the_same_event_id(copy_after_enqueue: bool):
    first, second = EventBus(name='First'), EventBus(name='Second')
    entered, release = asyncio.Event(), asyncio.Event()

    async def blocked(event: PyTsIntResultEvent) -> int:
        entered.set()
        await release.wait()
        return event.value

    first.on(PyTsIntResultEvent, blocked)
    second.on(PyTsIntResultEvent, lambda event: event.value * 2)
    event = PyTsIntResultEvent(value=7, label='parent')
    try:
        first.emit(event)
        # A shallow copy inherits private attributes too. Give the copy
        # independent public collections while retaining its original ID.
        copy = (
            event.model_copy(update={'event_results': {}, 'event_path': []})
            if copy_after_enqueue
            else PyTsIntResultEvent.model_validate(event.model_dump())
        )
        await asyncio.wait_for(entered.wait(), 2)
        # Public IDs survive serialization. Only forwarding the same live
        # object should make the second completion depend on the first bus.
        await second.emit(copy).now(timeout=1)
        assert copy.event_id == event.event_id
        assert copy.event_status == 'completed'
        assert await copy.event_results_list() == [14]
        assert event.event_status == 'started'
        assert event.event_id in first.in_flight_event_ids
        release.set()
        await event.wait(timeout=2)
        assert await event.event_results_list() == [7]
    finally:
        release.set()
        await first.destroy()
        await second.destroy()


async def test_reentrant_lock_keeps_each_active_loop():
    lock = ReentrantLock()

    async def enter_on_other_loop():
        assert not lock.locked()
        async with lock:
            assert lock.locked()
        assert not lock.locked()

    # to_thread copies ContextVars. A copied depth is not permission to
    # reuse a different loop's permit or replace its pending waiters.
    async with lock:
        await asyncio.to_thread(lambda: asyncio.run(enter_on_other_loop()))
        assert lock.locked()
    assert not lock.locked()


async def test_cancel_after_lock_handoff():
    lock = ReentrantLock()
    started = asyncio.Event()
    release = asyncio.Event()
    order: list[int] = []

    async def hold():
        async with lock:
            started.set()
            await release.wait()
        # The waiter now owns the permit, but hasn't resumed yet.
        second.cancel()

    async def wait_for_lock(position: int):
        async with lock:
            order.append(position)

    first = asyncio.create_task(hold())
    await started.wait()
    second = asyncio.create_task(wait_for_lock(2))
    third = asyncio.create_task(wait_for_lock(3))
    release.set()
    async with asyncio.timeout(5):
        await first
        await third
    assert second.cancelled()
    assert order == [3]
    assert not lock.locked()


def test_embedded():
    with connect() as emit, connect() as host:
        bus = emit('register_bus', name='Embedded')
        assert bus == host('register_bus', name='Embedded')
        host('register_handler', bus_id=bus['bus_id'], event_pattern='PyTsIntResultEvent', handler_name='increment')
        event = PyTsIntResultEvent(value=7, label='parent')
        accepted = emit('emit_event', bus_id=bus['bus_id'], event=event.model_dump(mode='json'))
        call = host('wait_invocation', timeout=5)
        received = PyTsIntResultEvent.model_validate(call['event'])
        assert received.event_id == event.event_id
        # The outstanding invocation holds the bus open. The emitter
        # must see the same admission state without another round trip.
        assert accepted['event_path'] == received.event_path
        assert accepted['event_pending_bus_count'] == received.event_pending_bus_count == 1
        host(
            'handler_outcome', invocation_id=call['invocation_id'], outcome={'status': 'completed', 'result': received.value + 1}
        )
        response = emit('await_event', event_id=event.event_id, include_event=True, options={'timeout': 5})
        completed = PyTsIntResultEvent.model_validate(response['event'])
        assert asyncio.run(completed.event_result()) == 8
        assert emit('await_event', event_id=event.event_id, include_event=False, options={'timeout': 5}) == {'type': 'ok'}
        target = host('register_bus', name='Target')
        forwarded = emit('forward_event', handle=target['handle'], event_id=event.event_id)
        assert forwarded['type'] == 'event_emitted'
        assert forwarded['handle'] == accepted['handle']
        assert forwarded['event_path'] == [*received.event_path, f'Target#{target["bus_id"][-4:]}']
        assert forwarded['event_pending_bus_count'] == 0
        assert forwarded['event']['event_status'] == 'completed'
        assert emit('event_results_list', event_id=event.event_id)['results'] == [8]


@contextmanager
def process(*args: str | Path, env: dict[str, str] | None = None, cwd: Path | None = None):
    with subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env, cwd=cwd) as child:
        try:
            yield child
        finally:
            if child.poll() is None:
                child.kill()


def shared_bus(
    path: Path,
    name: str,
    *,
    event_handler_completion: EventHandlerCompletionMode = EventHandlerCompletionMode.ALL,
    event_handler_concurrency: EventHandlerConcurrencyMode = EventHandlerConcurrencyMode.SERIAL,
) -> EventBus:
    previous = os.environ.get('ABXBUS_CORE_SOCKET')
    os.environ['ABXBUS_CORE_SOCKET'] = str(path)
    try:
        return EventBus(
            name, event_handler_completion=event_handler_completion, event_handler_concurrency=event_handler_concurrency
        )
    finally:
        if previous is None:
            del os.environ['ABXBUS_CORE_SOCKET']
        else:
            os.environ['ABXBUS_CORE_SOCKET'] = previous


@pytest.mark.parametrize('runtime', ['python', 'ts', 'go', 'rust'])
def test_shared_dispatch(runtime: str):
    # Reuse the public API tests verbatim. Each process starts with the same
    # bus names, so give each its own daemon even when pytest runs in parallel.
    cwd = ROOT if runtime == 'python' else ROOT / f'abxbus-{runtime}'
    library = TARGET / 'abxbus_core.node' if runtime == 'ts' else LIBRARY
    suites = (
        'eventbus',
        'capacity_accounting' if runtime in ('python', 'rust') else 'eventbus_capacity_accounting',
        'base_event',
        'event_handler',
        'shutdown_idle_wait' if runtime in ('python', 'rust') else 'eventbus_shutdown',
        'eventbus_forwarding',
        'eventbus_dispatch_parent_tracking',
        'event_handler_first',
        'eventbus_find',
        'eventbus_timeout',
        'eventbus_on_off',
        'eventbus_dispatch_defaults',
        'eventbus_error_handling',
        'eventbus_cross_runtime_features',
        'eventbus_dispatch_contextvars',
        'eventbus_locking',
        'eventbus_debounce',
        'eventbus_log_tree',
        'eventbus_serialization',
        'history_ancestry' if runtime in ('python', 'rust') else 'eventbus_history_ancestry',
        'event_result',
        'comprehensive_patterns',
        'cross_loop_isolation' if runtime in ('python', 'rust') else 'eventbus_cross_loop_isolation',
        'LockManager' if runtime == 'ts' else 'lock_manager',
    )
    if runtime != 'rust':
        suites += ('eventbus_history_gc' if runtime == 'ts' else 'history_gc',)

    # Each file has two independently scheduled processes: the host and
    # its private daemon. Oversubscribing both can starve a 1 ms handler
    # for its entire 10 ms deadline while other hosts compile their files.
    cpus = len(os.sched_getaffinity(0)) if hasattr(os, 'sched_getaffinity') else os.cpu_count() or 1
    workers = max(1, cpus // 2)

    def run(args: list[str], directory: Path = cwd) -> None:
        with TemporaryDirectory(dir='/tmp') as tmp, process(TARGET / 'abxbusd', Path(tmp) / 'abxbus') as daemon:
            assert daemon.stdout is not None
            assert 'listening' in daemon.stdout.readline()
            env = {**os.environ, 'ABXBUS_CORE_SOCKET': str(Path(tmp) / 'abxbus'), 'ABXBUS_CORE_LIBRARY': str(library)}
            subprocess.run(args, cwd=directory, env=env, check=True)

    if runtime == 'python':
        suites += ('otel_export', 'history_filter_cost')
        args = [sys.executable, '-m', 'pytest', *(f'tests/test_{suite}.py' for suite in suites)]
    elif runtime == 'ts':
        suites += ('eventbus_registration',)

        # Node runs each file in its own process with its own global lock.
        # Preserve that isolation: a global-serial handler waiting on a gate
        # in one file must never occupy another file's global lock.
        def node(suite: str) -> None:
            name = suite.replace('eventbus', 'EventBus').replace('event_handler', 'EventHandler')
            name = name.replace('event_result', 'EventResult').replace('base_event', 'BaseEvent')
            run(['node', '--import', 'tsx', '--test', '--expose-gc', f'tests/{name}.test.ts'])

        with ThreadPoolExecutor(max_workers=workers) as pool:
            list(pool.map(node, suites))
        return
    elif runtime == 'go':
        suites += ('eventbus_admission',)
        # Match Go CI's process boundary. Tests that keep buses alive until
        # exit also retain their Tachyon connections and receiver threads.
        # Compile once so each file still has all package-level helpers.
        with TemporaryDirectory() as tmp:
            binary = str(Path(tmp) / 'tests.test')
            subprocess.run(['go', 'test', '-c', '-o', binary, './tests'], cwd=cwd, check=True)

            def go(suite: str) -> None:
                source = (cwd / 'tests' / f'{suite}_test.go').read_text()
                tests = re.findall(r'^func (Test\w+)\(', source, re.MULTILINE)
                assert tests, suite
                run([binary, '-test.v', '-test.run', '^(' + '|'.join(tests) + ')$', '-test.timeout=10m'], cwd / 'tests')

            with ThreadPoolExecutor(max_workers=workers) as pool:
                list(pool.map(go, suites))
        return
    else:
        args = ['cargo', 'test', '--locked', '--features', 'tachyon']
        for suite in suites:
            args.extend(['--test', f'test_{suite}'])
    run(args)


@pytest.mark.parametrize('first_result', [False, True])
async def test_python_typescript_go_rust_tachyon(first_result: bool):
    with TemporaryDirectory(dir='/tmp') as tmp, ExitStack() as stack:
        path = Path(tmp) / 'abxbus'
        go = Path(tmp) / 'handler'
        await asyncio.to_thread(
            subprocess.run,
            ['go', 'build', '-o', go, ROOT / 'abxbus-core/tests/handler.go'],
            cwd=ROOT / 'abxbus-go',
            check=True,
        )
        daemon = stack.enter_context(process(TARGET / 'abxbusd', path))
        assert daemon.stdout is not None
        assert 'listening' in daemon.stdout.readline()
        emit = stack.enter_context(connect(path))
        bus = emit('register_bus', name='CrossRuntime')
        emitter = shared_bus(path, 'CrossRuntime')
        assert emitter.id == bus['bus_id']
        ts = stack.enter_context(
            process(
                'node',
                '--import',
                'tsx',
                '--input-type=module',
                '--eval',
                Path(__file__).with_name('handler.mjs').read_text(),
                env={**os.environ, 'ABXBUS_CORE_SOCKET': str(path), 'ABXBUS_CORE_LIBRARY': str(TARGET / 'abxbus_core.node')},
                cwd=ROOT / 'abxbus-ts',
            )
        )
        assert ts.stdout is not None
        assert ts.stdout.readline().strip() == bus['bus_id']
        rust = stack.enter_context(process(TARGET / 'examples/handler', env={**os.environ, 'ABXBUS_CORE_SOCKET': str(path)}))
        assert rust.stdout is not None
        assert rust.stdout.readline().strip() == bus['bus_id']
        # A guard belongs to the shared bus. Releasing Rust's token must
        # leave Python's pause intact, independent of process timing.
        assert emit('get_runloop', bus_id=emitter.id)['paused']
        emit('request_runloop_pause', bus_id=emitter.id, token='python')
        assert rust.stdin is not None
        print('resume', file=rust.stdin, flush=True)
        assert rust.stdout.readline().strip() == 'resumed'
        assert emit('get_runloop', bus_id=emitter.id)['paused']
        emit('release_runloop_pause', token='python')
        assert not emit('get_runloop', bus_id=emitter.id)['paused']
        worker = stack.enter_context(
            process(go, env={**os.environ, 'ABXBUS_CORE_SOCKET': str(path), 'ABXBUS_CORE_LIBRARY': str(LIBRARY)})
        )
        # Each process reports registration before the next one starts.
        # Results follow that order, even when callbacks finish out of order.
        assert worker.stdout is not None
        assert worker.stdout.readline().strip() == bus['bus_id']
        seen: dict[str, str] = {}
        entered, release = asyncio.Event(), asyncio.Event()

        async def quadruple(event: PyTsIntResultEvent) -> int:
            assert isinstance(event, PyTsIntResultEvent)
            assert event.bus is emitter
            assert event.label not in seen
            seen[event.label] = event.event_id
            entered.set()
            if first_result:
                await release.wait()
            return event.value * 4

        emitter.on(PyTsIntResultEvent, quadruple)
        # Start each public emit only once every participant is registered. Read
        # off-loop so Python can run its own handler for remote emissions.
        for child, label, value in ((ts, 'typescript', 11), (worker, 'go', 13), (rust, 'rust', 19)):
            assert child.stdin is not None and child.stdout is not None
            entered.clear()
            release.clear()
            print('first_result' if first_result else label, file=child.stdin, flush=True)
            # Each emitter must obtain its first result before we allow
            # the final handler to finish. No scheduler timing assumptions.
            if first_result:
                first_id = (await asyncio.wait_for(asyncio.to_thread(child.stdout.readline), timeout=15)).strip()
                assert first_id
                await asyncio.wait_for(entered.wait(), timeout=10)
                assert first_id == seen[label]
                release.set()
            event_id = (await asyncio.wait_for(asyncio.to_thread(child.stdout.readline), timeout=15)).strip()
            assert event_id and event_id == seen[label]
            found = await emitter.find(PyTsIntResultEvent, event_id=event_id)
            assert isinstance(found, PyTsIntResultEvent)
            assert (found.label, found.value) == (label, value)
            assert await found.event_results_list() == [value + 1, value * 3, value * 2, value * 4]
        event = PyTsIntResultEvent(value=7, label='parent', event_handler_concurrency=EventHandlerConcurrencyMode.PARALLEL)
        entered.clear()
        release.clear()
        if first_result:
            assert await emitter.emit(event).now(timeout=10, first_result=True) is event
            await asyncio.wait_for(entered.wait(), timeout=10)
            assert await event.event_result(raise_if_any=False) in (8, 21, 14)
            assert event.event_status != EventStatus.COMPLETED
            release.set()
            completed = await event.wait(timeout=10)
        else:
            completed = await emitter.emit(event).wait(timeout=10)
        assert completed is event
        assert seen['parent'] == event.event_id
        assert len(set(seen.values())) == 4
        assert await completed.event_results_list() == [8, 21, 14, 28]
        response = emit('wait_event_completed', event_id=event.event_id, options={'timeout': 10})
        completed = PyTsIntResultEvent.model_validate(response['event'])
        assert completed.event_id == event.event_id
        assert await completed.event_results_list() == [8, 21, 14, 28]
        assert emit('event_results_list', event_id=event.event_id)['results'] == [8, 21, 14, 28]
        await emitter.destroy()
        for child in (ts, worker, rust):
            assert child.wait(timeout=10) == 0


async def test_shared_event_bus():
    with TemporaryDirectory(dir='/tmp') as tmp, ExitStack() as stack:
        path = Path(tmp) / 'abxbus'
        daemon = stack.enter_context(process(TARGET / 'abxbusd', path))
        assert daemon.stdout is not None
        assert 'listening' in daemon.stdout.readline()
        peer = stack.enter_context(connect(path))
        bus_id = peer('register_bus', name='Shared')['bus_id']
        bus = shared_bus(path, 'Shared')

        async def increment(event: PyTsIntResultEvent) -> int:
            assert isinstance(event, PyTsIntResultEvent)
            assert event.bus is bus
            return event.value + 1

        try:
            assert bus.id == bus_id
            handler = bus.on(PyTsIntResultEvent, increment)
            event = bus.emit(PyTsIntResultEvent(value=7, label='parent'))
            assert await event.now(timeout=5) is event
            assert await event.event_result() == 8
            assert peer('event_results_list', event_id=event.event_id)['results'] == [8]
            other = PyTsIntResultEvent(value=10, label='child')
            peer('emit_event', bus_id=bus_id, event=other.model_dump(mode='json'))
            reply = await asyncio.to_thread(peer, 'wait_event_completed', event_id=other.event_id, options={'timeout': 5})
            assert await PyTsIntResultEvent.model_validate(reply['event']).event_result() == 11
            found = await bus.find(PyTsIntResultEvent, label='child')
            assert isinstance(found, PyTsIntResultEvent)
            assert found.event_id == other.event_id
            assert await found.event_result() == 11
            assert [item.value for item in await bus.filter(PyTsIntResultEvent)] == [10, 7]
            bus.off(PyTsIntResultEvent, handler)
            # The peer publishes both events before Python can evaluate
            # either one. Rejecting the first must not lose the second.
            search = asyncio.create_task(bus.find(PyTsIntResultEvent, where=lambda e: e.label == 'child', past=False, future=5))
            await asyncio.sleep(0)
            for label in ('parent', 'child'):
                candidate = PyTsIntResultEvent(value=11, label=label)
                peer('emit_event', bus_id=bus_id, event=candidate.model_dump(mode='json'))
            match = await search
            assert match is not None and match.event_id == candidate.event_id
            pending = asyncio.create_task(bus.find(PyTsIntResultEvent, where=lambda e: e.value == 12, past=False, future=True))
            await asyncio.sleep(0)
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
            assert peer('find_waiter_count', bus_id=bus_id)['count'] == 0
            empty = await bus.emit(PyTsIntResultEvent(value=4, label='parent')).wait(timeout=5)
            assert await empty.event_results_list() == []
            release = asyncio.Event()
            finished = asyncio.Event()

            async def slow(event: PyTsIntResultEvent) -> int:
                await release.wait()
                finished.set()
                return event.value * 2

            bus.on(PyTsIntResultEvent, increment)
            bus.on(PyTsIntResultEvent, slow)
            parallel = bus.emit(
                PyTsIntResultEvent(
                    value=5,
                    label='parent',
                    event_handler_completion=EventHandlerCompletionMode.ALL,
                    event_handler_concurrency=EventHandlerConcurrencyMode.PARALLEL,
                )
            )
            assert await parallel.wait(timeout=5, first_result=True) is parallel
            assert await parallel.event_result() == 6
            assert not finished.is_set()
            release.set()
            await parallel.wait(timeout=5)
            assert finished.is_set()
            assert await parallel.event_results_list() == [6, 10]
            bus.off(PyTsIntResultEvent)

            started = asyncio.Event()
            cancelled = asyncio.Event()

            async def hold(event: PyTsIntResultEvent) -> int:
                started.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    cancelled.set()
                return event.value

            async def win(event: PyTsIntResultEvent) -> int:
                # The losing task must already be running, independent of
                # which order the daemon delivers the two invocations in.
                await started.wait()
                return event.value + 1

            bus.on(PyTsIntResultEvent, hold)
            bus.on(PyTsIntResultEvent, win)
            race = bus.emit(
                PyTsIntResultEvent(
                    value=5,
                    label='parent',
                    event_handler_completion=EventHandlerCompletionMode.FIRST,
                    event_handler_concurrency=EventHandlerConcurrencyMode.PARALLEL,
                )
            )
            await race.wait(timeout=5)
            with pytest.raises(EventHandlerAbortedError, match='Aborted: first result resolved'):
                await race.event_result()
            assert await race.event_result(raise_if_any=False) == 6
            await asyncio.wait_for(cancelled.wait(), 5)
            bus.off(PyTsIntResultEvent)

            async def nested(event: PyTsIntResultEvent) -> int:
                if event.label == 'child':
                    assert event.event_parent_id is not None
                    return event.value + 1
                child = event.emit(PyTsIntResultEvent(value=event.value, label='child'))
                await child.now(timeout=5)
                result = await child.event_result()
                assert result is not None
                return result

            bus.on(PyTsIntResultEvent, nested)
            parent = await bus.emit(PyTsIntResultEvent(value=10, label='parent')).wait(timeout=10)
            assert await parent.event_result() == 11
            child = await bus.find(PyTsIntResultEvent, child_of=parent)
            assert child is not None and child.event_parent_id == parent.event_id
            assert child.event_blocks_parent_completion
            await bus.wait_until_idle(timeout=5)
            history = bus.event_history
            assert history[parent.event_id] is parent
            assert history.remove_event(child.event_id)
            assert not history.remove_event(child.event_id)
            assert child.event_id not in peer('event_history', bus_id=bus_id, ids_only=True)['event_ids']
            history.clear()
            assert peer('event_history', bus_id=bus_id, ids_only=True)['event_ids'] == []
            history.add_event(parent)
            assert history[parent.event_id] is parent
        finally:
            await bus.destroy()
        assert peer('event_history', bus_id=bus_id, ids_only=True)['event_ids'] == [parent.event_id]


@pytest.mark.parametrize('predicate', [False, True])
async def test_shared_destroy_preserves_history(predicate: bool):
    with TemporaryDirectory(dir='/tmp') as tmp, ExitStack() as stack:
        path = Path(tmp) / 'abxbus'
        daemon = stack.enter_context(process(TARGET / 'abxbusd', path))
        assert daemon.stdout is not None and 'listening' in daemon.stdout.readline()
        peer = stack.enter_context(connect(path))
        bus_id = peer('register_bus', name='Shared')['bus_id']
        bus = shared_bus(path, 'Shared')
        retained = await bus.emit(PyTsIntResultEvent(value=7, label='parent')).wait(timeout=5)
        inspected = asyncio.Event()

        def where(event: PyTsIntResultEvent) -> bool:
            inspected.set()
            return event.label == 'child'

        if predicate:
            waiting = asyncio.create_task(bus.find(PyTsIntResultEvent, where=where, past=True, future=True))
            await asyncio.wait_for(inspected.wait(), timeout=5)
        else:
            waiting = asyncio.create_task(bus.find(PyTsIntResultEvent, past=False, future=True))
            await asyncio.sleep(0)
        # The synchronous history read shares the ordered connection. It
        # cannot return until the daemon has admitted the preceding search.
        assert retained.event_id in bus.event_history
        assert peer('find_waiter_count', bus_id=bus_id)['count'] == 1
        await bus.destroy(clear=False)
        assert await asyncio.wait_for(waiting, timeout=5) is None
        assert bus.event_history[retained.event_id] is retained
        assert peer('find_waiter_count', bus_id=bus_id)['count'] == 0
        await bus.destroy()
        assert not bus.event_history
        assert peer('event_history', bus_id=bus_id, ids_only=True)['event_ids'] == [retained.event_id]


async def test_shared_forwarded_first_result():
    with TemporaryDirectory(dir='/tmp') as tmp, ExitStack() as stack:
        path = Path(tmp) / 'abxbus'
        daemon = stack.enter_context(process(TARGET / 'abxbusd', path))
        assert daemon.stdout is not None and 'listening' in daemon.stdout.readline()
        source = shared_bus(path, 'Source')
        target = shared_bus(
            path,
            'Target',
            event_handler_completion=EventHandlerCompletionMode.FIRST,
            event_handler_concurrency=EventHandlerConcurrencyMode.PARALLEL,
        )
        started = asyncio.Event()
        cancelled = asyncio.Event()

        async def forward(event: PyTsIntResultEvent) -> None:
            target.emit(event)

        async def double(event: PyTsIntResultEvent) -> int:
            await started.wait()
            return event.value * 2

        async def slow(event: PyTsIntResultEvent) -> int:
            try:
                started.set()
                await asyncio.Event().wait()
                return event.value
            finally:
                cancelled.set()

        try:
            # The forwarded event already has a successful result. It must
            # not win the independent race between handlers on the target.
            source.on(PyTsIntResultEvent, lambda event: event.value + 1)
            source.on(PyTsIntResultEvent, forward)
            target.on(PyTsIntResultEvent, double)
            target.on(PyTsIntResultEvent, slow)
            event = await source.emit(PyTsIntResultEvent(value=7, label='parent')).wait(timeout=5)
            assert await event.event_results_list(raise_if_any=False) == [8, 14]
            await asyncio.wait_for(cancelled.wait(), timeout=5)
        finally:
            await source.destroy()
            await target.destroy()


async def test_shared_bus_disconnect():
    with TemporaryDirectory(dir='/tmp') as tmp, ExitStack() as stack:
        path = Path(tmp) / 'abxbus'
        daemon = stack.enter_context(process(TARGET / 'abxbusd', path))
        assert daemon.stdout is not None
        assert 'listening' in daemon.stdout.readline()
        bus = shared_bus(path, 'Disconnect')
        started = asyncio.Event()
        cancelled = asyncio.Event()

        async def hold(event: PyTsIntResultEvent) -> int:
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()
            return event.value

        bus.on(PyTsIntResultEvent, hold)
        event = bus.emit(PyTsIntResultEvent(value=7, label='parent'))
        try:
            async with asyncio.timeout(5):
                await started.wait()
                daemon.kill()
                daemon.wait(timeout=3)
                with pytest.raises(RuntimeError, match='session closed'):
                    await event.wait()
        finally:
            await bus.destroy()
        assert cancelled.is_set()
