"""Run with a cargo build --features tachyon and the existing Python and TS dev environments."""

import asyncio
import ctypes
import json
import os
import subprocess
import sys
from contextlib import ExitStack, contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory

from abxbus.lock_manager import ReentrantLock
from tests.test_cross_runtime_roundtrip import PyTsIntResultEvent

ROOT = Path(__file__).resolve().parents[2]
TARGET = ROOT / 'abxbus-core' / 'target' / 'debug'
LIBRARY = TARGET / ('libabxbus_core.dylib' if sys.platform == 'darwin' else 'libabxbus_core.so')


@contextmanager
def connect(path=None):
    lib = ctypes.CDLL(str(LIBRARY))
    lib.abxbus_connect.argtypes = [ctypes.c_uint16, ctypes.c_char_p]
    lib.abxbus_connect.restype = ctypes.c_void_p
    lib.abxbus_request.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
    lib.abxbus_request.restype = ctypes.c_void_p
    lib.abxbus_release.argtypes = lib.abxbus_disconnect.argtypes = [ctypes.c_void_p]
    lib.abxbus_release.restype = lib.abxbus_disconnect.restype = None
    handle = lib.abxbus_connect(1, os.fsencode(path) if path else None)
    assert handle

    def request(operation, **kwargs):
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


async def test_cancel_after_lock_handoff():
    lock = ReentrantLock()
    started = asyncio.Event()
    release = asyncio.Event()
    order = []

    async def hold():
        async with lock:
            started.set()
            await release.wait()
        # The waiter now owns the permit, but hasn't resumed yet.
        second.cancel()

    async def wait_for_lock(position):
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
        emit('emit_event', bus_id=bus['bus_id'], event=event.model_dump(mode='json'))
        call = host('wait_invocation', timeout=5)
        received = PyTsIntResultEvent.model_validate(call['event'])
        assert received.event_id == event.event_id
        host(
            'handler_outcome', invocation_id=call['invocation_id'], outcome={'status': 'completed', 'result': received.value + 1}
        )
        response = emit('await_event', event_id=event.event_id, options={'timeout': 5})
        completed = PyTsIntResultEvent.model_validate(response['event'])
        assert asyncio.run(completed.event_result()) == 8


@contextmanager
def process(*args, **kwargs):
    with subprocess.Popen(args, stdout=subprocess.PIPE, text=True, **kwargs) as child:
        try:
            yield child
        finally:
            if child.poll() is None:
                child.kill()


def test_python_typescript_go_tachyon():
    with TemporaryDirectory(dir='/tmp') as tmp, ExitStack() as stack:
        path = Path(tmp) / 'abxbus'
        go = Path(tmp) / 'handler'
        subprocess.run(
            ['go', 'build', '-o', go, ROOT / 'abxbus-core/tests/handler.go'],
            cwd=ROOT / 'abxbus-go',
            env={**os.environ, 'CGO_LDFLAGS': f'-L{TARGET} -Wl,-rpath,{TARGET} -labxbus_core'},
            check=True,
        )
        daemon = stack.enter_context(process(TARGET / 'abxbusd', path))
        assert 'listening' in daemon.stdout.readline()
        emit = stack.enter_context(connect(path))
        bus = emit('register_bus', name='CrossRuntime')
        ts = stack.enter_context(
            process(
                'node',
                '--experimental-ffi',
                '--import',
                'tsx',
                '--input-type=module',
                '--eval',
                Path(__file__).with_name('handler.mjs').read_text(),
                LIBRARY,
                path,
                cwd=ROOT / 'abxbus-ts',
            )
        )
        worker = stack.enter_context(process(go, path))
        # Each process reports its actual registration. Never race process
        # startup with emit or assume a particular order between handlers.
        for child in (ts, worker):
            assert child.stdout.readline().strip() == bus['bus_id']
        event = PyTsIntResultEvent(value=7, label='parent', event_handler_concurrency='parallel')
        emitted = emit('emit_event', bus_id=bus['bus_id'], event=event.model_dump(mode='json'))
        assert emitted['event_id'] == event.event_id
        response = emit('wait_event_completed', event_id=event.event_id, options={'timeout': 10})
        completed = PyTsIntResultEvent.model_validate(response['event'])
        assert completed.event_id == event.event_id
        assert sorted(asyncio.run(completed.event_results_list())) == [8, 14]
        assert sorted(emit('event_results_list', event_id=event.event_id)['results']) == [8, 14]
        for child in (ts, worker):
            assert child.wait(timeout=10) == 0
