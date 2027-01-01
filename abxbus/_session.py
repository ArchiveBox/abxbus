from __future__ import annotations

import asyncio
import json
from contextvars import ContextVar
from typing import TYPE_CHECKING, Any

from pydantic_core import to_json

from abxbus import _core
from abxbus.base_event import BaseEvent, EventStatus
from abxbus.jsonschema import validate_result_against_type

if TYPE_CHECKING:
    from abxbus.event_bus import EventBus
    from abxbus.event_handler import EventHandler


class Session:
    def __init__(self, path: str, bus: EventBus, bus_id: str | None) -> None:
        self.transport = _core.TachyonTransport(path)
        self.invocation: ContextVar[int | None] = ContextVar('invocation_id', default=None)
        self.bus = bus
        self.event_types: dict[str, type[BaseEvent[Any]]] = {}
        self.listener: asyncio.Task[None] | None = None
        self.calls: set[asyncio.Task[None]] = set()
        options = {
            'id': bus_id,
            'max_history_size': bus.event_history.max_history_size,
            'max_history_drop': bus.event_history.max_history_drop,
            'event_concurrency': bus.event_concurrency,
            'event_timeout': bus.event_timeout,
            'event_slow_timeout': bus.event_slow_timeout,
            'event_ttl': bus.event_ttl,
            'event_result_ttl': bus.event_result_ttl,
            'event_handler_concurrency': bus.event_handler_concurrency,
            'event_handler_completion': bus.event_handler_completion,
            'event_handler_slow_timeout': bus.event_handler_slow_timeout,
            'event_handler_detect_file_paths': bus.event_handler_detect_file_paths,
            'max_handler_recursion_depth': bus.max_handler_recursion_depth,
        }
        bus.id = self.request('register_bus', name=bus.name, options=options)['bus_id']

    def request(self, operation: str, **fields: Any) -> dict[str, Any]:
        return json.loads(self.transport.request(to_json({'type': operation, **fields})))

    def submit(self, operation: str, **fields: Any) -> asyncio.Future[dict[str, Any]]:
        loop = asyncio.get_running_loop()
        future: asyncio.Future[dict[str, Any]] = loop.create_future()

        def resolve(data: bytes | None, error: str | None) -> None:
            if future.done():
                return
            if error is not None:
                if error.startswith('Timed out waiting for '):
                    future.set_exception(TimeoutError(error))
                else:
                    future.set_exception(RuntimeError(error))
            else:
                assert data is not None
                future.set_result(json.loads(data))

        def deliver(data: bytes | None, error: str | None) -> None:
            if not loop.is_closed():
                loop.call_soon_threadsafe(resolve, data, error)

        self.transport.request_async(to_json({'type': operation, **fields}), deliver)
        return future

    def start(self) -> None:
        if self.event_types and self.listener is None:
            self.listener = asyncio.create_task(self.listen())

    def register(self, handler: EventHandler, pattern: str | type[BaseEvent[Any]]) -> None:
        self.request(
            'register_handler',
            bus_id=self.bus.id,
            handler_name=handler.handler_name,
            event_pattern=handler.event_pattern,
            options=handler.model_dump(exclude={'eventbus_id', 'eventbus_name', 'event_pattern', 'handler_name'}),
        )
        # Retain the actual Python class, which cannot cross the wire.
        self.event_types[handler.id] = BaseEvent[Any] if isinstance(pattern, str) else pattern
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return
        self.start()

    def unregister(self, handler_id: str) -> None:
        self.request('unregister_handler', bus_id=self.bus.id, handler_id=handler_id)
        del self.event_types[handler_id]

    async def listen(self) -> None:
        while True:
            call = await self.submit('wait_invocation')
            # Only process calls claimed by the daemon. A callback may await
            # another invocation on this connection, so keep receiving.
            task = asyncio.create_task(self.invoke(call))
            self.calls.add(task)
            task.add_done_callback(self.calls.discard)

    async def invoke(self, call: dict[str, Any]) -> None:
        handler_id = call['handler_id']
        self.invocation.set(call['invocation_id'])
        try:
            event = self.event_types[handler_id].model_validate(call['event'])
            handler = self.bus.handlers[handler_id]
            with self.bus._run_with_handler_dispatch_context(event, handler_id):  # pyright: ignore[reportPrivateUsage]
                callback = handler._handler_async  # pyright: ignore[reportPrivateUsage]
                assert callback is not None
                result = await callback(event)
                if isinstance(result, BaseException):
                    raise result
                if result is not None and not isinstance(result, BaseEvent) and event.event_result_type is not None:
                    result = validate_result_against_type(event.event_result_type, result)
                reply = self.submit(
                    'handler_outcome', invocation_id=call['invocation_id'], outcome={'status': 'completed', 'result': result}
                )
        except Exception as exc:
            reply = self.submit(
                'handler_outcome', invocation_id=call['invocation_id'], outcome={'status': 'error', 'error': str(exc)}
            )
        try:
            await reply
        except RuntimeError as exc:
            # The daemon may have cancelled the call during local execution.
            if str(exc) != 'stale invocation':
                raise

    def emit(self, event: BaseEvent[Any]) -> None:
        self.start()
        invocation = self.invocation.get()
        if invocation is not None and event.event_parent_id is not None:
            self.request('emit_child', invocation_id=invocation, event=event)
        else:
            self.request('emit_event', bus_id=self.bus.id, event=event)
        event.event_path.append(self.bus.label)
        event.event_pending_bus_count += 1
        event._session = self  # pyright: ignore[reportPrivateUsage]
        # Unawaited events must still receive their terminal state and
        # release their reference in the session, even after history eviction.
        task = asyncio.create_task(self.complete(event))
        event._completion_task = task  # pyright: ignore[reportPrivateUsage]
        self.calls.add(task)
        task.add_done_callback(self.calls.discard)

    async def complete(self, event: BaseEvent[Any]) -> None:
        await self.wait(event, False, None, False)
        event._completion_task = None  # pyright: ignore[reportPrivateUsage]
        if not self.bus._destroyed:  # pyright: ignore[reportPrivateUsage]
            await self.submit('release_event', event_id=event.event_id)

    async def wait(self, event: BaseEvent[Any], immediate: bool, timeout: float | None, first: bool) -> None:
        if event.event_status == EventStatus.COMPLETED:
            return
        fields: dict[str, Any] = {'event_id': event.event_id, 'options': {'timeout': timeout, 'first_result': first}}
        if immediate:
            fields['invocation_id'] = self.invocation.get()
        reply = await self.submit('await_event' if immediate else 'wait_event_completed', **fields)
        # Completion and first-result waits can arrive in either order.
        if event.event_completed_at is not None:
            return
        snapshot = type(event).model_validate(reply['event'])
        for field in BaseEvent.model_fields:
            if field != 'event_result_type':
                setattr(event, field, getattr(snapshot, field))
        if snapshot.event_status == EventStatus.COMPLETED:
            event._session = None  # pyright: ignore[reportPrivateUsage]
            signal = event.event_completed_signal
            if signal is not None:
                signal.set()

    async def close(self) -> None:
        if self.listener is not None:
            self.listener.cancel()
        for task in self.calls:
            task.cancel()
        try:
            self.request('close_session')
        except RuntimeError as exc:
            # EOF has already detached this session and its handlers.
            if str(exc) != 'session closed':
                raise
        tasks = list(self.calls)
        if self.listener is not None:
            tasks.append(self.listener)
        await asyncio.gather(*tasks, return_exceptions=True)
