from __future__ import annotations

import asyncio
import inspect
import json
import logging
import os
import weakref
from collections.abc import Iterator
from contextvars import Context, ContextVar
from typing import TYPE_CHECKING, Any, cast

from pydantic_core import to_json

from abxbus import _core
from abxbus.base_event import BaseEvent, EventStatus
from abxbus.event_handler import (
    EventHandlerAbortedError,
    EventHandlerCancelledError,
    EventHandlerResultSchemaError,
    EventHandlerTimeoutError,
)
from abxbus.event_history import EventHistory
from abxbus.helpers import CleanShutdownQueue
from abxbus.jsonschema import validate_result_against_type

if TYPE_CHECKING:
    from abxbus.event_bus import EventBus
    from abxbus.event_handler import EventHandler


_ERRORS: dict[str, type[BaseException]] = {
    error.__name__: error
    for error in (
        EventHandlerAbortedError,
        EventHandlerCancelledError,
        EventHandlerResultSchemaError,
        EventHandlerTimeoutError,
        RuntimeError,
        ValueError,
        TypeError,
        TimeoutError,
    )
}


def _decode(data: bytes) -> dict[str, Any]:
    reply = json.loads(data)
    # A live result must raise the same control exception as a local handler.
    # Arbitrary application exception classes are not trusted on the wire.
    records = [reply['event']] if 'event' in reply else reply.get('events', ())
    for record in records:
        for result in record.get('event_results', {}).values():
            result.pop('result_type', None)
            if result.pop('handler_timeout_expired', False):
                reply.setdefault('expired', set()).add(result['id'])
            error: dict[str, str] | None = result.get('error')
            if error is not None and error['type'] in _ERRORS:
                result['error'] = _ERRORS[error['type']](error['message'])
    return reply


class _EventHistory(EventHistory[BaseEvent[Any]]):
    """Read shared history in insertion order without retaining a local copy."""

    def __init__(self, session: Session, history: EventHistory[BaseEvent[Any]]) -> None:
        super().__init__(history.max_history_size, history.max_history_drop)
        self.session = session

    def __setattr__(self, name: str, value: Any) -> None:
        if name in ('max_history_size', 'max_history_drop') and hasattr(self, 'session'):
            self.session.request(
                'update_history',
                bus_id=self.session.bus.id,
                max_history_size=value if name == 'max_history_size' else self.max_history_size,
                max_history_drop=value if name == 'max_history_drop' else self.max_history_drop,
            )
        super().__setattr__(name, value)

    def _read(self, key: str | None = None, ids_only: bool = False) -> dict[str, Any]:
        return self.session.request('event_history', bus_id=self.session.bus.id, event_id=key, ids_only=ids_only)

    def __contains__(self, key: object) -> bool:
        return isinstance(key, str) and bool(self._read(key, True)['event_ids'])

    def __len__(self) -> int:
        return len(self._read(ids_only=True)['event_ids'])

    def __iter__(self) -> Iterator[str]:
        return iter(self._read(ids_only=True)['event_ids'])

    def __getitem__(self, key: str) -> BaseEvent[Any]:
        entries = self.session.resolve_events(self._read(key))
        if not entries:
            raise KeyError(key)
        return entries[0]

    def remove_event(self, event_id: str) -> bool:
        return bool(self.session.request('remove_event', bus_id=self.session.bus.id, event_id=event_id)['event_ids'])

    def __delitem__(self, key: str) -> None:
        if not self.remove_event(key):
            raise KeyError(key)

    def clear(self) -> None:
        self.session.request('clear_history', bus_id=self.session.bus.id)

    def __setitem__(self, key: str, event: BaseEvent[Any]) -> None:
        if key != event.event_id:
            raise ValueError('History key must match event_id')
        reply = self.session.request('add_event', bus_id=self.session.bus.id, event=event)
        self.session.transport.bind_event(reply['handles'][0], event)

    def get(self, key: object, default: Any = None, /) -> Any:
        if not isinstance(key, str):
            return default
        entries = self.session.resolve_events(self._read(key))
        return entries[0] if entries else default

    def copy(self) -> dict[str, BaseEvent[Any]]:
        return {event.event_id: event for event in self.session.resolve_events(self._read())}

    def keys(self):
        return self.copy().keys()

    def values(self):
        return self.copy().values()

    def items(self):
        return self.copy().items()


class _PendingEventQueue(CleanShutdownQueue[BaseEvent[Any]]):
    def __init__(self, session: Session) -> None:
        super().__init__()
        self.session = session

    def qsize(self) -> int:
        reply = self.session.request('pending_event_queue', bus_id=self.session.bus.id, ids_only=True)
        return len(reply['event_ids'])

    def iter_items(self) -> tuple[BaseEvent[Any], ...]:
        reply = self.session.request('pending_event_queue', bus_id=self.session.bus.id)
        return tuple(self.session.resolve_events(reply))

    def empty(self) -> bool:
        return self.qsize() == 0


class Session:
    def __init__(self, path: str, bus: EventBus, bus_id: str | None) -> None:
        self.transport = _core.TachyonTransport(path)
        self.invocation: ContextVar[int | None] = ContextVar('invocation_id', default=None)
        # An idle transport must not keep the bus (and its remote
        # registrations) alive until the next cyclic collection.
        self._bus = weakref.ref(bus)
        self.event_types: dict[str, type[BaseEvent[Any]]] = {}
        self.listener: asyncio.Task[None] | None = None
        self.calls: dict[int, asyncio.Task[None]] = {}
        self.completions: set[asyncio.Task[None]] = set()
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
        reply = self.request(
            'register_bus',
            name=bus.name,
            process_id=os.getpid(),
            options=options,
            first_result_snapshot=True,
            include_result_metadata=True,
        )
        bus.id = reply['bus_id']
        self.handle = reply['handle']
        bus.event_history = _EventHistory(self, bus.event_history)
        if bus.middlewares:
            self.request('subscribe_middleware', bus_id=bus.id)
            try:
                asyncio.get_running_loop()
            except RuntimeError:
                return
            self.start()

    @property
    def bus(self) -> EventBus:
        bus = self._bus()
        if bus is None:
            raise RuntimeError('session closed')
        return bus

    def hydrate(self, record: dict[str, Any]) -> BaseEvent[Any]:
        model = next(
            (
                self.event_types[key]
                for key in self.bus.handlers_by_key.get(record['event_type'], ())
                if key in self.event_types and self.event_types[key] is not BaseEvent[Any]
            ),
            BaseEvent[Any],
        )
        event = model.model_validate(record)
        event._session = self  # pyright: ignore[reportPrivateUsage]
        return event

    def children(self, event: BaseEvent[Any]) -> list[BaseEvent[Any]]:
        reply = self.request('event_children', bus_id=self.bus.id, event_id=event.event_id)
        return self.resolve_events(reply)

    def resolve_events(self, reply: dict[str, Any]) -> list[BaseEvent[Any]]:
        # The Rust handle, unlike the event ID, distinguishes a restored
        # record from a different live event with the same public ID.
        events: list[BaseEvent[Any]] = []
        for handle, record in zip(reply['handles'], reply['events'], strict=True):
            original = self.transport.resolve_event(handle)
            events.append(original if original is not None else self.hydrate(record))
        return events

    def request(self, operation: str, **fields: Any) -> dict[str, Any]:
        reply = _decode(self.transport.request(to_json({'type': operation, **fields})))
        if reply['type'] == 'history_limit_reached':
            raise RuntimeError(
                f'{self.bus} history limit reached ({reply["size"]}/{reply["max_history_size"]}); '
                'set event_history.max_history_drop=True to drop old history instead of rejecting new events'
            )
        for handle, removed in reply.get('pruned_results', {}).items():
            event = self.transport.resolve_event(handle)
            if event is not None:
                for handler_id in removed['handler_ids']:
                    event.event_results.pop(handler_id, None)
                for handler_id, children in removed['event_children'].items():
                    if result := event.event_results.get(handler_id):
                        expired = set(children)
                        result.event_children[:] = [child for child in result.event_children if child.event_id not in expired]
        return reply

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
                future.set_result(_decode(data))

        def deliver(data: bytes | None, error: str | None) -> None:
            if not loop.is_closed():
                loop.call_soon_threadsafe(resolve, data, error)

        self.transport.request_async(to_json({'type': operation, **fields}), deliver)
        return future

    def start(self) -> None:
        if self.listener is None and (self.event_types or self.bus.middlewares):
            # A remote emitter must not inherit the context of whoever
            # happened to register the first handler on this connection.
            self.listener = asyncio.create_task(self.listen(), context=Context())

    def register(self, handler: EventHandler, pattern: str | type[BaseEvent[Any]]) -> None:
        self.request(
            'register_handler',
            bus_id=self.bus.id,
            handler_name=handler.handler_name,
            event_pattern=handler.event_pattern,
            options=handler.model_dump(exclude={'eventbus_id', 'eventbus_name', 'event_pattern', 'handler_name'}),
        )
        # Retain the actual Python class, which cannot cross the wire.
        model = BaseEvent[Any] if isinstance(pattern, str) else pattern
        if isinstance(pattern, str) and handler.handler is not None:
            # A string pattern does not carry a class. Only use a concrete
            # local annotation for that exact type, never a remote import.
            try:
                parameter = next(iter(inspect.signature(handler.handler).parameters.values()), None)
            except (TypeError, ValueError):
                parameter = None
            if parameter is not None:
                annotation = parameter.annotation
                if isinstance(annotation, type) and issubclass(annotation, BaseEvent) and annotation.__name__ == pattern:
                    model = cast(type[BaseEvent[Any]], annotation)
        self.event_types[handler.id] = model
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return
        self.start()

    def unregister(self, handler_id: str) -> None:
        self.request('unregister_handler', bus_id=self.bus.id, handler_id=handler_id)
        del self.event_types[handler_id]

    async def listen(self) -> None:
        try:
            while True:
                call = await self.submit('wait_invocation')
                if call['type'] == 'slow_warning':
                    logging.getLogger('abxbus').warning('%s', call['message'])
                    continue
                key = call['invocation_id']
                if call['type'] == 'cancel_handler':
                    task = self.calls.get(key)
                    if task is not None:
                        task.cancel()
                    continue
                # Only process calls claimed by the daemon. A callback may await
                # another invocation on this connection, so keep receiving.
                owner = self.transport.resolve_event(call['handle'])
                context = owner._get_dispatch_context() if owner is not None else None  # pyright: ignore[reportPrivateUsage]
                # Siblings may mutate independent ContextVars concurrently.
                context = context.copy() if context is not None else Context()
                if self.bus.middlewares and (handler_id := call.get('handler_id')) is not None:
                    result_id = call['event']['event_results'][handler_id]['id']
                    context = self.transport.handler_context(result_id, call.get('status', ''), context)
                work = self.middleware(call, owner) if call['type'] == 'middleware' else self.invoke(call, owner)
                task = asyncio.create_task(work, context=context)
                # The receive loop can be idle indefinitely after this call.
                del owner, context, work
                self.calls[key] = task
                task.add_done_callback(lambda _, key=key: self.calls.pop(key))
        except RuntimeError:
            # EOF can arrive while the bus is still held by user code.
            for task in self.calls.values():
                task.cancel()
            raise

    async def middleware(self, call: dict[str, Any], owner: BaseEvent[Any] | None) -> None:
        try:
            record = call['event']
            if owner is not None and call['handler_id'] is None and call['status'] == 'completed':
                # Completion observers can keep weak references to the
                # emitting instance, e.g. to parent a later child span.
                self.apply_snapshot(owner, call)
                event = owner
            elif owner is not None:
                record['event_result_type'] = owner.event_result_type
                event = type(owner).model_validate(record)
            else:
                event = self.hydrate(record)
            status = EventStatus(call['status'])
            handler_id = call['handler_id']
            if handler_id is None:
                await self.bus.on_event_change(event, status)
            else:
                result = event.event_results[handler_id]
                if handler_id in self.bus.handlers:
                    result.handler = self.bus.handlers[handler_id]
                await self.bus.on_event_result_change(event, result, status)
        finally:
            # The runner may be waiting for a durable write. Never leave
            # a bus paused if the user's middleware raises.
            if not self.bus._destroyed:  # pyright: ignore[reportPrivateUsage]
                await self.submit('middleware_complete', invocation_id=call['invocation_id'])

    async def invoke(self, call: dict[str, Any], owner: BaseEvent[Any] | None) -> None:
        handler_id = call['handler_id']
        self.invocation.set(call['invocation_id'])
        try:
            # A JSON schema cannot recreate Python validators or class
            # identity. Keep the emitting model's type when it is local.
            if owner is not None:
                call['event']['event_result_type'] = owner.event_result_type
            event = self.event_types[handler_id].model_validate(call['event'])
            event._session = self  # pyright: ignore[reportPrivateUsage]
            handler = self.bus.handlers[handler_id]
            current = event.event_results[handler_id]
            current.handler = handler
            current.result_type = event.event_result_type
            if owner is not None and owner.event_status != EventStatus.COMPLETED:
                owner.event_started_at = event.event_started_at
                owner.event_status = event.event_status
                for key, entry in event.event_results.items():
                    if key == handler_id or key not in owner.event_results:
                        owner.event_results[key] = entry
                # Validation above checks the declared handler type. When
                # the emitter is local, deliver its actual instance so a
                # retained reference sees later forwards and terminal results.
                if self.event_types[handler_id] is BaseEvent[Any] or isinstance(owner, self.event_types[handler_id]):
                    event = owner

            def publish(value: Any) -> None:
                self.request('event_result_update', invocation_id=call['invocation_id'], result=value)

            current._publish_result = publish  # pyright: ignore[reportPrivateUsage]
            with self.bus._run_with_handler_dispatch_context(event, handler_id):  # pyright: ignore[reportPrivateUsage]
                callback = handler._handler_async  # pyright: ignore[reportPrivateUsage]
                assert callback is not None
                try:
                    result = await callback(event)
                    if isinstance(result, BaseException):
                        raise result
                except Exception as exc:
                    if current.completed_at is not None:
                        raise
                    # Retain the original exception on its actual result,
                    # including a parent re-raising a child's exception.
                    current.error = current._normalize_handler_error(event, exc)  # pyright: ignore[reportPrivateUsage]
                    raise current.error
                finally:
                    current._publish_result = None  # pyright: ignore[reportPrivateUsage]
                # A callback can catch cancellation and return successfully.
                # Validate its value but never publish it before Rust decides
                # whether this invocation was still active at the deadline.
                value = current._validate_result(result)  # pyright: ignore[reportPrivateUsage]
                reply = self.submit(
                    'handler_outcome',
                    invocation_id=call['invocation_id'],
                    outcome={'status': 'completed', 'result': value},
                )
        except Exception as exc:
            reply = self.submit(
                'handler_outcome',
                invocation_id=call['invocation_id'],
                outcome={'status': 'error', 'error': f'{type(exc).__name__}: {exc}'},
            )
        try:
            await reply
        except RuntimeError as exc:
            # The daemon may have cancelled the call during local execution.
            if str(exc) != 'stale invocation':
                raise

    def active_invocation(self) -> int | None:
        # A task spawned by the handler inherits its ContextVar even if it
        # runs after the callback returned and no longer owns an invocation.
        key = self.invocation.get()
        return key if key is not None and key in self.calls and not self.calls[key].done() else None

    def emit(self, event: BaseEvent[Any]) -> None:
        self.start()
        if self.bus.pending_event_queue is None:
            self.bus.pending_event_queue = _PendingEventQueue(self)
        source = event._session  # pyright: ignore[reportPrivateUsage]
        if source is not None and not source.bus._destroyed:  # pyright: ignore[reportPrivateUsage]
            # Forward the daemon's original event. Only the original emitter
            # owns a completion subscription and its matching release.
            snapshot = source.request(
                'forward_event', handle=self.handle, event_id=event.event_id, event_timeout=event.event_timeout
            )['event']
            event.event_path = snapshot['event_path']
            event.event_pending_bus_count = snapshot['event_pending_bus_count']
            return
        invocation = self.active_invocation()
        if invocation is not None and event.event_parent_id is not None:
            reply = self.request('emit_child', invocation_id=invocation, event=event)
            event.event_emitted_by_handler_id = reply['event_emitted_by_handler_id']
            self.transport.bind_event(reply['handle'], event)
        else:
            reply = self.request('emit_event', bus_id=self.bus.id, event=event)
            self.transport.bind_event(reply['handle'], event)
        if settled := reply.get('event'):
            event.event_path = settled['event_path']
            event.event_pending_bus_count = settled['event_pending_bus_count']
            event.event_started_at = settled['event_started_at']
            event.event_completed_at = settled['event_completed_at']
            event.event_status = EventStatus(settled['event_status'])
            event._set_dispatch_context(None)  # pyright: ignore[reportPrivateUsage]
            if event.event_status == EventStatus.COMPLETED and (signal := event.event_completed_signal):
                signal.set()
            self.request('release_event', event_id=event.event_id)
            return
        if self.bus.label not in event.event_path:
            event.event_path.append(self.bus.label)
        event.event_pending_bus_count += 1
        event._session = self  # pyright: ignore[reportPrivateUsage]
        # Unawaited events must still receive their terminal state and
        # release their reference in the session, even after history eviction.
        task = asyncio.create_task(self.complete(event))
        event._completion_task = task  # pyright: ignore[reportPrivateUsage]
        self.completions.add(task)
        task.add_done_callback(self.completions.discard)

    async def complete(self, event: BaseEvent[Any]) -> None:
        await self.wait(event, False, None, False)
        event._completion_task = None  # pyright: ignore[reportPrivateUsage]
        if not self.bus._destroyed:  # pyright: ignore[reportPrivateUsage]
            await self.submit('release_event', event_id=event.event_id)

    async def wait(self, event: BaseEvent[Any], immediate: bool, timeout: float | None, first: bool) -> None:
        if event.event_status == EventStatus.COMPLETED:
            return
        fields: dict[str, Any] = {'event_id': event.event_id, 'options': {'timeout': timeout, 'first_result': first}}
        token = self.transport.await_event(event._completion_task, asyncio.get_running_loop()) if immediate else None  # pyright: ignore[reportPrivateUsage]
        if token is not None:
            fields['token'] = token
            fields['invocation_id'] = self.active_invocation()
        deliveries = event._first_deliveries  # pyright: ignore[reportPrivateUsage]
        delivered: asyncio.Future[None] | None = None
        if first:
            if deliveries is None:
                deliveries = set[asyncio.Future[None]]()
                event._first_deliveries = deliveries  # pyright: ignore[reportPrivateUsage]
            delivered = asyncio.get_running_loop().create_future()
            deliveries.add(delivered)
        try:
            reply = await self.submit('await_event' if token is not None else 'wait_event_completed', **fields)
            if not first:
                # Transport replies can arrive out of order. Deliver the
                # earlier Rust snapshot before overwriting this same object
                # with completion, without blocking any handler or the bus.
                pending = event._first_deliveries  # pyright: ignore[reportPrivateUsage]
                if pending:
                    await asyncio.wait(pending)
            self.apply_snapshot(event, reply)
        finally:
            if token is not None:
                self.transport.delivered(token)
            if delivered is not None:
                assert deliveries is not None
                deliveries.remove(delivered)
                delivered.set_result(None)

    def apply_snapshot(self, event: BaseEvent[Any], reply: dict[str, Any]) -> None:
        # Completion and first-result waits can arrive in either order.
        # A user-supplied timestamp alone does not establish completion.
        if event.event_status == EventStatus.COMPLETED:
            return
        record = reply['event']
        record['event_result_type'] = event.event_result_type
        for key, result in record.get('event_results', {}).items():
            local = event.event_results.get(key)
            error = result.get('error')
            if local is not None and local.id == result['id'] and local.error is not None:
                # A deadline or first-mode cancellation can win before the
                # response. Never replace that authoritative outcome.
                # Unknown exception types stay opaque on the wire. Match
                # the exact message sent by invoke, never import a remote type.
                if (type(local.error) is type(error) and str(local.error) == str(error)) or (
                    isinstance(error, dict)
                    and cast(dict[str, Any], error).get('type') == 'Error'
                    and cast(dict[str, Any], error).get('message') == f'{type(local.error).__name__}: {local.error}'
                ):
                    result['error'] = local.error
            value = result.get('result')
            if isinstance(value, dict) and 'event_type' in value and 'event_id' in value:
                # The daemon only knows the event schema. Restore the exact
                # local return class where the registered callback provides it.
                handler = self.bus.handlers.get(key)
                model = getattr(handler.handler, '__annotations__', {}).get('return') if handler else None
                if isinstance(model, type) and issubclass(model, BaseEvent) and model.__name__ == value['event_type']:
                    result['result'] = cast(type[BaseEvent[Any]], model).model_validate(value)
                else:
                    result['result'] = BaseEvent[Any].model_validate(value)
            elif value is not None and event.event_result_type is not None:
                result['result'] = validate_result_against_type(event.event_result_type, value)
        snapshot = type(event).model_validate(record)
        if any(result.get('event_children') for result in record.get('event_results', {}).values()):
            for child in self.children(event):
                key = child.event_emitted_by_handler_id
                if key is not None and key in snapshot.event_results:
                    snapshot.event_results[key].event_children.append(child)
        # Existing awaiters are attached to the original EventResult. Apply
        # only the daemon's committed outcome and wake any pending waiters.
        for key, entry in snapshot.event_results.items():
            live = event.event_results.get(key)
            if live is not None and live.id == entry.id:
                live.result = entry.result
                live.error = entry.error
                live.started_at = entry.started_at
                live.completed_at = entry.completed_at
                live.event_children = entry.event_children
                _core.update_result(live, {'status': entry.status})
                snapshot.event_results[key] = live
        for field in BaseEvent.model_fields:
            if field != 'event_result_type':
                setattr(event, field, getattr(snapshot, field))
        if snapshot.event_status == EventStatus.COMPLETED:
            event._set_dispatch_context(None)  # pyright: ignore[reportPrivateUsage]
            if expired := reply.get('expired'):
                for entry in event.event_results.values():
                    if entry.id in expired:
                        entry.error = entry._handler_timeout_error(event)  # pyright: ignore[reportPrivateUsage]
                        entry._handler_timeout_expired = True  # pyright: ignore[reportPrivateUsage]
                        entry._log_timeout_diagnostic_if_needed(event)  # pyright: ignore[reportPrivateUsage]
            signal = event.event_completed_signal
            if signal is not None:
                signal.set()

    async def close(self, clear: bool) -> None:
        history = self.bus.event_history
        detached: EventHistory[BaseEvent[Any]] = EventHistory(history.max_history_size, history.max_history_drop)
        if not clear:
            detached.update(history.items())
        self.bus.event_history = detached
        self.bus.pending_event_queue = None
        current = asyncio.current_task()
        if self.listener is not None:
            self.listener.cancel()
        tasks = [task for task in (*self.calls.values(), *self.completions) if task is not current]
        for task in tasks:
            task.cancel()
        try:
            self.request('close_session')
        except RuntimeError as exc:
            # EOF has already detached this session and its handlers.
            if str(exc) != 'session closed':
                raise
        if self.listener is not None:
            tasks.append(self.listener)
        await asyncio.gather(*tasks, return_exceptions=True)
