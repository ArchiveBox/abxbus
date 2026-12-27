import asyncio
from collections import deque
from typing import Any, TypeAlias, cast

import pytest
from pydantic import ValidationError

from abxbus.base_event import BaseEvent, EventResult
from abxbus.event_bus import EventBus
from abxbus.helpers import CleanShutdownQueue


class SerializableEvent(BaseEvent[str]):
    value: str = 'payload'


class HandlerOrderEvent(BaseEvent[str]):
    value: str = 'order'


class RestoreTTLProbeEvent(BaseEvent[str]):
    pass


class RestoreTTLTouchEvent(BaseEvent[None]):
    pass


JsonShape: TypeAlias = str | list['JsonShape'] | dict[str, 'JsonShape']


def _json_shape(value: Any) -> JsonShape:
    if isinstance(value, list):
        return [_json_shape(item) for item in cast(list[Any], value)]
    if isinstance(value, dict):
        value_dict = cast(dict[Any, Any], value)
        return {str(key): _json_shape(item) for key, item in value_dict.items()}
    if value is None:
        return 'null'
    return type(value).__name__


def _make_bus_with_pending_event() -> tuple[EventBus, SerializableEvent, str]:
    bus = EventBus(
        name='SerializableBus',
        id='018f8e40-1234-7000-8000-000000001234',
        max_history_size=500,
        max_history_drop=False,
        event_concurrency='parallel',
        event_handler_concurrency='parallel',
        event_handler_completion='first',
        event_timeout=0,
        event_slow_timeout=34.0,
        event_handler_slow_timeout=12.0,
        event_handler_detect_file_paths=False,
    )

    def handler(event: SerializableEvent) -> str:
        return event.value

    handler_entry = bus.on(SerializableEvent, handler)
    assert handler_entry.id is not None
    handler_id = handler_entry.id

    event = SerializableEvent(value='roundtrip')
    event_result = EventResult[str](
        event_id=event.event_id,
        handler=handler_entry,
        status='completed',
        result='ok',
    )
    event.event_results[handler_id] = event_result
    bus.event_history[event.event_id] = event

    queue = CleanShutdownQueue[BaseEvent[Any]](maxsize=0)
    queue.put_nowait(event)
    bus.pending_event_queue = queue
    return bus, event, handler_id


def test_eventbus_model_dump_json_roundtrip_uses_id_keyed_structures() -> None:
    bus, event, handler_id = _make_bus_with_pending_event()

    payload = bus.model_dump()
    assert payload['handlers'].keys() == {handler_id}
    assert payload['handlers_by_key'].keys() == {'SerializableEvent'}
    assert payload['event_history'].keys() == {event.event_id}
    assert payload['pending_event_queue'] == [event.event_id]
    assert all(event_id in payload['event_history'] for event_id in payload['pending_event_queue'])

    restored = EventBus.validate(bus.model_dump_json())
    assert _json_shape(restored.model_dump()) == _json_shape(payload)
    assert restored.id == bus.id
    assert restored.name == bus.name
    assert restored.event_history.max_history_size == bus.event_history.max_history_size
    assert restored.event_history.max_history_drop == bus.event_history.max_history_drop
    assert str(restored.event_concurrency) == str(bus.event_concurrency)
    assert str(restored.event_handler_concurrency) == str(bus.event_handler_concurrency)
    assert str(restored.event_handler_completion) == str(bus.event_handler_completion)
    assert restored.event_timeout == bus.event_timeout
    assert restored.event_slow_timeout == bus.event_slow_timeout
    assert restored.event_handler_slow_timeout == bus.event_handler_slow_timeout
    assert restored.event_handler_detect_file_paths == bus.event_handler_detect_file_paths

    restored_event = restored.event_history[event.event_id]
    restored_result = restored_event.event_results[handler_id]
    assert restored_result.handler is restored.handlers[handler_id]
    assert restored_result.handler.handler is not None
    assert restored_result.handler(restored_event) is None

    assert restored.pending_event_queue is not None
    queue = cast(deque[BaseEvent[Any]], getattr(restored.pending_event_queue, '_queue'))
    assert len(queue) == 1
    assert queue[0] is restored_event


def test_eventbus_serialization_preserves_unbounded_history_null() -> None:
    bus = EventBus(name='UnlimitedSerBus', max_history_size=None, max_history_drop=False)
    payload = bus.model_dump()
    assert payload['max_history_size'] is None

    restored = EventBus.validate(payload)
    assert restored.event_history.max_history_size is None


@pytest.mark.asyncio
async def test_eventbus_validate_rebuilds_ttl_indexes_for_restored_completed_history() -> None:
    source = EventBus(name='RestoreResultTTLBus', max_history_size=None, event_ttl=-1, event_result_ttl=0)
    source.on(RestoreTTLProbeEvent, lambda _event: 'ok')
    result_event = await source.emit(RestoreTTLProbeEvent())
    result_event_id = result_event.event_id
    result_payload = source.model_dump()
    await source.destroy(clear=True)

    restored_results = EventBus.validate(result_payload)
    try:
        assert restored_results.event_history[result_event_id].event_results
        await restored_results.emit(RestoreTTLTouchEvent())
        assert result_event_id in restored_results.event_history
        assert restored_results.event_history[result_event_id].event_results == {}
    finally:
        await restored_results.destroy(clear=True)

    source = EventBus(name='RestoreEventTTLBus', max_history_size=None, event_ttl=0)
    source.on(RestoreTTLProbeEvent, lambda _event: 'ok')
    expired_event = await source.emit(RestoreTTLProbeEvent())
    expired_event_id = expired_event.event_id
    expired_payload = source.model_dump()
    await source.destroy(clear=True)

    restored_events = EventBus.validate(expired_payload)
    try:
        assert expired_event_id in restored_events.event_history
        await restored_events.emit(RestoreTTLTouchEvent())
        assert expired_event_id not in restored_events.event_history
    finally:
        await restored_events.destroy(clear=True)


def test_eventbus_validate_null_event_timeout_uses_default() -> None:
    bus = EventBus(name='TimeoutNullBus')
    payload = bus.model_dump()
    payload['event_timeout'] = None

    restored = EventBus.validate(payload)
    assert restored.event_timeout == 60.0
    assert restored.model_dump()['event_timeout'] == 60.0


def test_eventbus_validate_rejects_restored_ttls_below_minus_one() -> None:
    bus, event, handler_id = _make_bus_with_pending_event()
    payload = bus.model_dump()
    history = cast(dict[str, dict[str, Any]], payload['event_history'])
    event_payload = history[event.event_id]
    event_results = cast(dict[str, dict[str, Any]], event_payload['event_results'])
    result_payload = event_results[handler_id]

    with pytest.raises((AssertionError, ValidationError, ValueError), match='event_ttl'):
        EventBus.validate({**payload, 'event_ttl': -2})
    with pytest.raises((AssertionError, ValidationError, ValueError), match='event_result_ttl'):
        EventBus.validate({**payload, 'event_result_ttl': -2})

    invalid_event = {
        **payload,
        'event_history': {
            event.event_id: {
                **event_payload,
                'event_ttl': -2,
            }
        },
    }
    with pytest.raises((AssertionError, ValidationError, ValueError), match='event_ttl'):
        EventBus.validate(invalid_event)

    invalid_result = {
        **payload,
        'event_history': {
            event.event_id: {
                **event_payload,
                'event_results': {
                    handler_id: {
                        **result_payload,
                        'handler_result_ttl': -2,
                    }
                },
            }
        },
    }
    with pytest.raises((AssertionError, ValidationError, ValueError), match='handler_result_ttl'):
        EventBus.validate(invalid_result)


@pytest.mark.asyncio
async def test_eventbus_validate_defaults_missing_handler_maps() -> None:
    bus = EventBus(name='MissingHandlerMaps')
    payload = bus.model_dump()
    payload.pop('handlers')
    payload.pop('handlers_by_key')

    restored = EventBus.validate(payload)

    async def handler(event: SerializableEvent) -> str:
        return event.value

    restored.on(SerializableEvent, handler)
    result = await restored.emit(SerializableEvent(value='ok')).event_result()
    assert result == 'ok'
    await restored.destroy()


@pytest.mark.asyncio
async def test_eventbus_preserves_handler_registration_order_through_json_and_restore() -> None:
    bus = EventBus(
        name='HandlerOrderSourceBus',
        event_handler_concurrency='serial',
        event_handler_completion='all',
        event_handler_detect_file_paths=False,
    )
    original_order: list[str] = []

    async def first(event: HandlerOrderEvent) -> str:
        original_order.append('first')
        return event.value

    async def second(event: HandlerOrderEvent) -> str:
        original_order.append('second')
        return event.value

    first_entry = bus.on(HandlerOrderEvent, first)
    second_entry = bus.on(HandlerOrderEvent, second)
    assert first_entry.id is not None
    assert second_entry.id is not None
    expected_ids = [first_entry.id, second_entry.id]

    payload = bus.model_dump()
    assert list(payload['handlers'].keys()) == expected_ids
    assert payload['handlers_by_key']['HandlerOrderEvent'] == expected_ids

    await asyncio.wait_for(bus.emit(HandlerOrderEvent()), timeout=5)
    assert original_order == ['first', 'second']

    restored = EventBus.validate(payload)
    restored_payload = restored.model_dump()
    assert list(restored.handlers.keys()) == expected_ids
    assert restored.handlers_by_key['HandlerOrderEvent'] == expected_ids
    assert list(restored_payload['handlers'].keys()) == expected_ids
    assert restored_payload['handlers_by_key']['HandlerOrderEvent'] == expected_ids

    restored_order: list[str] = []

    async def restored_first(event: BaseEvent[Any]) -> str:
        restored_order.append('first')
        return cast(HandlerOrderEvent, event).value

    async def restored_second(event: BaseEvent[Any]) -> str:
        restored_order.append('second')
        return cast(HandlerOrderEvent, event).value

    restored.handlers[first_entry.id].handler = restored_first
    restored.handlers[second_entry.id].handler = restored_second

    await asyncio.wait_for(restored.emit(HandlerOrderEvent()), timeout=5)
    assert restored_order == ['first', 'second']

    await bus.destroy(clear=True)
    await restored.destroy(clear=True)


def test_baseevent_model_validate_roundtrips_runtime_json_shape() -> None:
    bus, event, _handler_id = _make_bus_with_pending_event()
    event = SerializableEvent.model_validate(
        {
            **event.model_dump(mode='json'),
            # Known-event extras are forward-compatible flat JSON fields, not a nested wrapper.
            'future_unrecognized_field': {'nested': ['kept']},
        }
    )
    bus.event_history[event.event_id] = event
    event_payload = bus.model_dump()['event_history'][event.event_id]
    assert event_payload['future_unrecognized_field'] == {'nested': ['kept']}
    assert 'event_extra_payload' not in event_payload
    assert event.event_payload() == {
        'value': 'roundtrip',
        'future_unrecognized_field': {'nested': ['kept']},
    }
    event.event_payload()['value'] = 'mutated'
    assert event.event_payload()['value'] == 'roundtrip'
    assert 'event_id' not in event.event_payload()
    assert 'event_ttl' not in event.event_payload()
    assert 'event_payload' not in event_payload
    assert event.event_flat() == event_payload
    assert event.event_json() == event_payload
    assert event.event_json('flat') == event_payload
    assert event.event_json('data') == event.event_payload()

    metadata = event.event_metadata()
    assert metadata['event_id'] == event.event_id
    assert metadata['event_type'] == 'SerializableEvent'
    assert metadata['event_results'] == event_payload['event_results']
    assert all(key.startswith('event_') for key in metadata)
    assert event.event_json('metadata') == metadata

    tidy_payload = event.event_tidy()
    assert 'event_id' not in tidy_payload
    assert tidy_payload['value'] == 'roundtrip'
    assert tidy_payload['future_unrecognized_field'] == {'nested': ['kept']}
    assert tidy_payload['metadata'] == metadata
    assert event.event_json('tidy') == tidy_payload

    restored_from_tidy = BaseEvent.event_from_json(tidy_payload).event_flat()
    assert _json_shape(restored_from_tidy) == _json_shape(event_payload)
    assert restored_from_tidy == event_payload

    restored_payload = BaseEvent.model_validate(event_payload).model_dump(mode='json')
    assert _json_shape(restored_payload) == _json_shape(event_payload)
    assert restored_payload == event_payload

    # event_extra_payload itself is reserved so event JSON cannot become non-flat.
    with pytest.raises(ValueError, match='must be flat'):
        BaseEvent.model_validate({**event_payload, 'event_extra_payload': {'future': True}})

    # Known fields still hard-fail through the declared model type.
    with pytest.raises(ValidationError):
        SerializableEvent.model_validate({**event_payload, 'value': 123})


def test_eventbus_validate_creates_missing_handler_entries_from_event_results() -> None:
    bus, event, handler_id = _make_bus_with_pending_event()
    payload = bus.model_dump()

    payload['handlers'] = {}
    payload['handlers_by_key'] = {}

    restored = EventBus.validate(payload)
    assert handler_id in restored.handlers
    assert 'SerializableEvent' in restored.handlers_by_key
    assert handler_id in restored.handlers_by_key['SerializableEvent']

    restored_result = restored.event_history[event.event_id].event_results[handler_id]
    assert restored_result.handler is restored.handlers[handler_id]
    assert restored_result.handler.handler is not None
    assert restored_result.handler(restored.event_history[event.event_id]) is None


def test_eventbus_model_dump_promotes_pending_events_into_event_history() -> None:
    bus = EventBus(name='QueueOnlyBus', event_handler_detect_file_paths=False)
    event = SerializableEvent(value='queued-only')

    queue = CleanShutdownQueue[BaseEvent[Any]](maxsize=0)
    queue.put_nowait(event)
    bus.pending_event_queue = queue

    payload = bus.model_dump()
    assert payload['pending_event_queue'] == [event.event_id]
    assert event.event_id in payload['event_history']


def test_eventbus_validate_preserves_event_history_object_order() -> None:
    bus = EventBus(name='HistoryOrderBus')
    first = SerializableEvent(value='first')
    second = SerializableEvent(value='second')
    bus.event_history[first.event_id] = first
    bus.event_history[second.event_id] = second

    payload = bus.model_dump()
    assert list(payload['event_history'].keys()) == [first.event_id, second.event_id]

    restored = EventBus.validate(payload)
    assert list(restored.model_dump()['event_history'].keys()) == [first.event_id, second.event_id]
