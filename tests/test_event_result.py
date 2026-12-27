"""Test typed event results with automatic casting."""

# pyright: reportAssertTypeFailure=false
# pyright: reportUnnecessaryIsInstance=false

import asyncio
import json
import logging
from pathlib import Path
from typing import Any, assert_type

import pytest
from pydantic import BaseModel
from uuid_extensions import uuid7str

from abxbus import BaseEvent, EventBus, EventResult
from abxbus.event_handler import EventHandler
from abxbus.jsonschema import (
    normalize_json_schema,
    pydantic_model_from_json_schema,
    pydantic_model_to_json_schema,
    validate_json_schema_value,
    validate_result_against_type,
)


class ScreenshotEventResult(BaseModel):
    screenshot_base64: bytes | None = None
    error: str | None = None


class ScreenshotEvent(BaseEvent[ScreenshotEventResult]):
    screenshot_width: int = 1080
    screenshot_height: int = 900


class StringEvent(BaseEvent[str]):
    pass


class IntEvent(BaseEvent[int]):
    pass


async def test_typed_result_schema_validates_handler_result():
    """Test that handler results are automatically cast to Pydantic models."""
    bus = EventBus(name='pydantic_test_bus')

    def screenshot_handler(event: ScreenshotEvent):
        # Return a dict that should be cast to ScreenshotEventResult
        return {'screenshot_base64': b'fake_screenshot_data', 'error': None}

    bus.on('ScreenshotEvent', screenshot_handler)

    event = ScreenshotEvent(screenshot_width=1920, screenshot_height=1080)
    await bus.emit(event)

    # Get the result
    result = await event.event_result()

    # Verify it was cast to the correct type
    assert isinstance(result, ScreenshotEventResult)
    assert result.screenshot_base64 == b'fake_screenshot_data'
    assert result.error is None

    await bus.destroy(clear=True)


async def test_builtin_result_schema_validates_handler_results():
    """Test that handler results are automatically cast to built-in types."""
    bus = EventBus(name='builtin_test_bus')

    def string_handler(event: StringEvent):
        return '42'  # Return a proper string

    def int_handler(event: IntEvent):
        return 123  # Return a proper int

    bus.on('StringEvent', string_handler)
    bus.on('IntEvent', int_handler)

    # Test string validation
    string_event = StringEvent()
    await bus.emit(string_event)
    string_result = await string_event.event_result()
    assert isinstance(string_result, str)
    assert string_result == '42'

    # Test int validation
    int_event = IntEvent()
    await bus.emit(int_event)
    int_result = await int_event.event_result()
    assert isinstance(int_result, int)
    assert int_result == 123
    await bus.destroy(clear=True)


async def test_invalid_handler_result_marks_error_when_schema_is_defined():
    """Test that casting failures are handled gracefully."""
    bus = EventBus(name='failure_test_bus')

    def bad_handler(event: IntEvent):
        return 'not_a_number'  # Should fail validation as int

    bus.on('IntEvent', bad_handler)

    event = IntEvent()
    await bus.emit(event)

    # The event should complete but the result should be an error
    await event.event_results_list(raise_if_any=False, raise_if_none=False)
    handler_id = list(event.event_results.keys())[0]
    event_result = event.event_results[handler_id]

    assert event_result.status == 'error'
    assert isinstance(event_result.error, ValueError)
    assert 'expected event_result_type' in str(event_result.error)

    await bus.destroy(clear=True)


async def test_event_result_all_error_options_contract():
    bus = EventBus(name='all_error_result_options_bus', event_handler_concurrency='parallel')

    class AllErrorEvent(BaseEvent[str]):
        pass

    async def fail_one(event: AllErrorEvent) -> str:
        raise RuntimeError('first failure')

    async def fail_two(event: AllErrorEvent) -> str:
        raise ValueError('second failure')

    bus.on(AllErrorEvent, fail_one)
    bus.on(AllErrorEvent, fail_two)

    event = await bus.emit(AllErrorEvent()).now()

    with pytest.RaisesGroup(ValueError, RuntimeError) as result_errors:
        await event.event_result()
    assert len(result_errors.value.exceptions) == 2
    assert {str(error) for error in result_errors.value.exceptions} == {'first failure', 'second failure'}

    with pytest.RaisesGroup(ValueError, RuntimeError) as list_errors:
        await event.event_results_list()
    assert len(list_errors.value.exceptions) == 2
    assert {str(error) for error in list_errors.value.exceptions} == {'first failure', 'second failure'}

    assert await event.event_result(raise_if_any=False, raise_if_none=False) is None
    assert await event.event_results_list(raise_if_any=False, raise_if_none=False) == []

    with pytest.raises(ValueError, match='Expected at least one handler'):
        await event.event_result(raise_if_any=False, raise_if_none=True)
    with pytest.raises(ValueError, match='Expected at least one handler'):
        await event.event_results_list(raise_if_any=False, raise_if_none=True)

    with pytest.RaisesGroup(ValueError, RuntimeError):
        await event.event_result(raise_if_any=True, raise_if_none=False)
    with pytest.RaisesGroup(ValueError, RuntimeError):
        await event.event_results_list(raise_if_any=True, raise_if_none=False)

    with pytest.RaisesGroup(ValueError, RuntimeError):
        await event.event_result(raise_if_any=True, raise_if_none=True)
    with pytest.RaisesGroup(ValueError, RuntimeError):
        await event.event_results_list(raise_if_any=True, raise_if_none=True)

    await bus.destroy(clear=True)


async def test_event_result_default_options_contract():
    error_bus = EventBus(name='event_result_default_error_options_bus')

    class DefaultErrorEvent(BaseEvent[str]):
        pass

    async def fail(event: DefaultErrorEvent) -> str:
        raise ValueError('default failure')

    error_bus.on(DefaultErrorEvent, fail)
    error_event = await error_bus.emit(DefaultErrorEvent()).now()

    with pytest.raises(ValueError, match='default failure'):
        await error_event.event_result()
    with pytest.raises(ValueError, match='default failure'):
        await error_event.event_results_list()

    assert await error_event.event_result(raise_if_any=False) is None
    assert await error_event.event_results_list(raise_if_any=False) == []

    await error_bus.destroy(clear=True)

    empty_bus = EventBus(name='event_result_default_none_options_bus')

    class DefaultNoneEvent(BaseEvent[str]):
        pass

    empty_event = await empty_bus.emit(DefaultNoneEvent()).now()
    assert await empty_event.event_result() is None
    assert await empty_event.event_results_list() == []

    with pytest.raises(ValueError, match='Expected at least one handler'):
        await empty_event.event_result(raise_if_none=True)
    with pytest.raises(ValueError, match='Expected at least one handler'):
        await empty_event.event_results_list(raise_if_none=True)

    await empty_bus.destroy(clear=True)


async def test_event_result_error_shapes_use_single_exception_or_group():
    bus = EventBus(name='error_shape_contract_bus', event_handler_concurrency='parallel')

    class SingleErrorEvent(BaseEvent[None]):
        pass

    class MultiErrorEvent(BaseEvent[None]):
        pass

    async def single_fail(event: SingleErrorEvent) -> None:
        raise ValueError('single shape failure')

    async def first_fail(event: MultiErrorEvent) -> None:
        raise ValueError('first shape failure')

    async def second_fail(event: MultiErrorEvent) -> None:
        raise RuntimeError('second shape failure')

    bus.on(SingleErrorEvent, single_fail)
    bus.on(MultiErrorEvent, first_fail)
    bus.on(MultiErrorEvent, second_fail)

    single_event = await bus.emit(SingleErrorEvent()).now()
    with pytest.raises(ValueError, match='single shape failure'):
        await single_event.event_result()

    multi_event = await bus.emit(MultiErrorEvent()).now()
    with pytest.RaisesGroup(ValueError, RuntimeError, match='had 2 handler error') as exc_info:
        await multi_event.event_result()
    assert {type(error) for error in exc_info.value.exceptions} == {ValueError, RuntimeError}

    await bus.destroy(clear=True)


async def test_no_schema_leaves_raw_handler_result_untouched():
    """Test that events without result_type work normally."""
    bus = EventBus(name='normal_test_bus')

    class NormalEvent(BaseEvent[None]):
        pass  # No event_result_type specified

    def normal_handler(event: NormalEvent):
        return {'raw': 'data'}

    bus.on('NormalEvent', normal_handler)

    event = NormalEvent()
    await bus.emit(event)

    result = await event.event_result()

    # Should remain as original dict, no casting
    assert isinstance(result, dict)
    assert result == {'raw': 'data'}

    await bus.destroy(clear=True)


async def test_result_type_stored_in_event_result():
    """Test that result_type is stored in EventResult for inspection."""
    bus = EventBus(name='storage_test_bus')

    def handler(event: StringEvent):
        return '123'  # Already a string, will validate successfully

    bus.on('StringEvent', handler)

    event = StringEvent()
    await bus.emit(event)

    # Check that result_type is accessible
    handler_id = list(event.event_results.keys())[0]
    event_result = event.event_results[handler_id]

    assert event_result.result_type is str
    assert isinstance(event_result.result, str)
    assert event_result.result == '123'

    await bus.destroy(clear=True)


async def test_typed_accessors_normalize_forwarded_event_results_to_none():
    """Typed accessors should not surface BaseEvent forwarding returns as typed payloads."""
    bus = EventBus(name='forwarded_result_normalization_bus')

    class ForwardingTypedEvent(BaseEvent[int]):
        pass

    def forward_handler(event: ForwardingTypedEvent):
        return BaseEvent(event_type='ForwardedEventFromHandler')

    bus.on(ForwardingTypedEvent, forward_handler)

    event = await bus.emit(ForwardingTypedEvent())

    def include_all(_: Any, __: EventResult[Any]) -> bool:
        return True

    result = await event.event_result(include=include_all, raise_if_any=False, raise_if_none=False)
    results_list = await event.event_results_list(include=include_all, raise_if_any=False, raise_if_none=False)
    assert result is None
    assert results_list == [None]

    await bus.destroy(clear=True)


async def test_event_result_and_results_list_use_registration_order_for_current_result_subset():
    """Result accessors should use handler registration order, not completion timestamps."""
    bus = EventBus(name='event_result_registration_order_bus', event_handler_concurrency='parallel')

    class AccessorEvent(BaseEvent[str]):
        pass

    completed_order: list[str] = []

    async def null_handler(event: AccessorEvent) -> None:
        await asyncio.sleep(0.03)
        completed_order.append('null')
        return None

    async def winner_handler(event: AccessorEvent) -> str:
        await asyncio.sleep(0.02)
        completed_order.append('winner')
        return 'winner'

    async def late_handler(event: AccessorEvent) -> str:
        completed_order.append('late')
        return 'late'

    handlers = [
        bus.on(AccessorEvent, null_handler),
        bus.on(AccessorEvent, winner_handler),
        bus.on(AccessorEvent, late_handler),
    ]
    for handler in handlers:
        handler.handler_registered_at = '2026-01-01T00:00:00.000000Z'

    event = await bus.emit(AccessorEvent()).now()
    assert await event.event_result(raise_if_any=False, raise_if_none=True) == 'winner'
    assert await event.event_results_list(raise_if_any=False, raise_if_none=True) == ['winner', 'late']
    assert list(event.event_results) == [handler.id for handler in handlers]
    assert completed_order == ['late', 'winner', 'null']

    await bus.destroy(clear=True)


async def test_run_handler_marks_started_after_handler_lock_entry():
    """Result status should remain pending while waiting on the handler lock."""
    bus = EventBus(name='handler_start_order_bus', event_handler_concurrency='serial')

    class LockOrderEvent(BaseEvent[str]):
        pass

    first_handler_started = asyncio.Event()
    release_first_handler = asyncio.Event()

    async def first_handler(_event: LockOrderEvent) -> str:
        first_handler_started.set()
        await release_first_handler.wait()
        return 'first'

    async def second_handler(_event: LockOrderEvent) -> str:
        return 'second'

    first_entry = bus.on(LockOrderEvent, first_handler)
    second_entry = bus.on(LockOrderEvent, second_handler)
    event = LockOrderEvent()
    pending_event = bus.emit(event)
    await first_handler_started.wait()

    assert first_entry.id in event.event_results
    assert second_entry.id in event.event_results
    assert event.event_results[first_entry.id].status == 'started'
    assert event.event_results[second_entry.id].status == 'pending'

    release_first_handler.set()
    await pending_event.wait()
    assert event.event_results[first_entry.id].status == 'completed'
    assert event.event_results[second_entry.id].status == 'completed'
    assert event.event_results[first_entry.id].result == 'first'
    assert event.event_results[second_entry.id].result == 'second'

    await bus.destroy(clear=True)


async def test_run_handler_starts_slow_monitor_after_lock_wait(caplog: Any):
    """Slow handler warning should be based on handler runtime, not lock wait time."""
    bus = EventBus(
        name='handler_slow_monitor_start_order_bus',
        event_handler_concurrency='serial',
        event_handler_slow_timeout=1.0,
    )

    class SlowMonitorOrderEvent(BaseEvent[str]):
        pass

    first_handler_started = asyncio.Event()
    release_first_handler = asyncio.Event()

    async def first_handler(_event: SlowMonitorOrderEvent) -> str:
        first_handler_started.set()
        await release_first_handler.wait()
        return 'first'

    async def second_handler(_event: SlowMonitorOrderEvent) -> str:
        await asyncio.sleep(0.03)
        return 'ok'

    bus.on(SlowMonitorOrderEvent, first_handler)
    slow_entry = bus.on(SlowMonitorOrderEvent, second_handler)
    slow_entry.handler_slow_timeout = 0.01
    event = SlowMonitorOrderEvent()

    caplog.set_level(logging.WARNING, logger='abxbus')

    pending_event = bus.emit(event)
    await first_handler_started.wait()
    await asyncio.sleep(0.03)

    slow_handler_messages_before_release = [
        record.message
        for record in caplog.records
        if 'Slow event handler' in record.message and slow_entry.label in record.message
    ]
    assert slow_handler_messages_before_release == []

    release_first_handler.set()

    try:
        await pending_event.wait()
    finally:
        await bus.destroy(clear=True)

    slow_handler_messages_after_release = [
        record.message
        for record in caplog.records
        if 'Slow event handler' in record.message and slow_entry.label in record.message
    ]
    assert slow_handler_messages_after_release


async def test_find_type_inference():
    """Test that EventBus.find() returns the correct typed event."""
    bus = EventBus(name='expect_type_test_bus')

    class CustomResult(BaseModel):
        data: str

    class SpecificEvent(BaseEvent[CustomResult]):
        request_id: str = 'd1ca37d6-fdda-7e2b-8658-c8bb34034376'

    # Validate inline isinstance usage works with await find()
    async def dispatch_inline_isinstance():
        await asyncio.sleep(0.01)
        bus.emit(SpecificEvent(request_id='57d2fad5-8864-7f52-89ea-e4200dbf3599'))

    inline_isinstance_task = asyncio.create_task(dispatch_inline_isinstance())
    assert isinstance(await bus.find(SpecificEvent, past=False, future=1.0), SpecificEvent)
    await inline_isinstance_task

    # Validate inline assert_type usage works with await find()
    async def dispatch_inline_assert_type():
        await asyncio.sleep(0.01)
        bus.emit(SpecificEvent(request_id='87d233ab-822c-71e7-8564-39cd69531436'))

    inline_type_task = asyncio.create_task(dispatch_inline_assert_type())
    assert_type(await bus.find(SpecificEvent, past=False, future=1.0), SpecificEvent | None)
    await inline_type_task

    # Validate assert_type with isinstance expression
    async def dispatch_inline_isinstance_type():
        await asyncio.sleep(0.01)
        bus.emit(SpecificEvent(request_id='9853009a-1c66-70fa-89da-e9407d0c66dc'))

    inline_isinstance_type_task = asyncio.create_task(dispatch_inline_isinstance_type())
    assert_type(isinstance(await bus.find(SpecificEvent, past=False, future=1.0), SpecificEvent), bool)
    await inline_isinstance_type_task

    # Start a task that will dispatch the event
    async def dispatch_later():
        await asyncio.sleep(0.01)
        bus.emit(SpecificEvent(request_id='34f39b71-07a5-719b-8734-a1b0ee5d5c27'))

    dispatch_task = asyncio.create_task(dispatch_later())

    # Use find with the event class - should return SpecificEvent type
    expected_event = await bus.find(SpecificEvent, past=False, future=1.0)
    assert expected_event is not None
    assert isinstance(expected_event, SpecificEvent)

    # Type checking - this should work without cast
    assert_type(expected_event, SpecificEvent)  # Verify type is SpecificEvent, not BaseEvent[Any]

    # Runtime check
    assert type(expected_event) is SpecificEvent
    assert expected_event.request_id == '34f39b71-07a5-719b-8734-a1b0ee5d5c27'

    # Test with filters - type should still be preserved
    async def dispatch_multiple():
        await asyncio.sleep(0.01)
        bus.emit(SpecificEvent(request_id='32b90140-a7ee-7ae7-830c-71a099e93cb3'))
        bus.emit(SpecificEvent(request_id='519664bf-c9fa-7654-896b-fb0cc5b6adab'))

    dispatch_task2 = asyncio.create_task(dispatch_multiple())

    # find with where filter
    def is_correct(event: SpecificEvent) -> bool:
        return event.request_id == '519664bf-c9fa-7654-896b-fb0cc5b6adab'

    filtered_event = await bus.find(
        SpecificEvent,
        where=is_correct,
        past=False,
        future=1.0,
    )
    assert filtered_event is not None

    assert_type(filtered_event, SpecificEvent)  # Should still be SpecificEvent
    assert isinstance(filtered_event, SpecificEvent)
    assert type(filtered_event) is SpecificEvent
    assert filtered_event.request_id == '519664bf-c9fa-7654-896b-fb0cc5b6adab'

    # Test with string event type - returns BaseEvent[Any]
    async def dispatch_string_event():
        await asyncio.sleep(0.01)
        bus.emit(BaseEvent(event_type='StringEvent'))

    dispatch_task3 = asyncio.create_task(dispatch_string_event())
    string_event = await bus.find('StringEvent', past=False, future=1.0)
    assert string_event is not None

    assert_type(string_event, BaseEvent[Any])  # Should be BaseEvent[Any]
    assert string_event.event_type == 'StringEvent'

    await dispatch_task
    await dispatch_task2
    await dispatch_task3

    await bus.destroy(clear=True)


async def test_find_past_type_inference():
    """Test that EventBus.find() with past-window returns the correct typed event."""
    bus = EventBus(name='query_type_test_bus')

    class QueryEvent(BaseEvent[str]):
        pass

    # Dispatch an event so it appears in history
    event = bus.emit(QueryEvent())
    await bus.wait_until_idle()

    assert isinstance(await bus.find(QueryEvent, past=10, future=False), QueryEvent)
    assert_type(await bus.find(QueryEvent, past=10, future=False), QueryEvent | None)
    assert_type(isinstance(await bus.find(QueryEvent, past=10, future=False), QueryEvent), bool)
    queried = await bus.find(QueryEvent, past=10, future=False)

    assert queried is not None
    assert isinstance(queried, QueryEvent)
    assert_type(queried, QueryEvent)
    assert queried.event_id == event.event_id

    await bus.destroy(clear=True)


async def test_dispatch_type_inference():
    """Test that EventBus.emit() returns the same type as its input."""
    bus = EventBus(name='type_inference_test_bus')

    class CustomResult(BaseModel):
        value: str

    class CustomEvent(BaseEvent[CustomResult]):
        pass

    # Create an event instance
    original_event = CustomEvent()

    # Dispatch should return the same type WITHOUT needing cast()
    dispatched_event = bus.emit(original_event)
    assert isinstance(dispatched_event, CustomEvent)

    # Type checking - this should work without cast
    assert_type(dispatched_event, CustomEvent)  # Should be CustomEvent, not BaseEvent[Any]

    # Runtime check
    assert type(dispatched_event) is CustomEvent
    assert dispatched_event is original_event  # Should be the same object

    # The returned event should be fully typed
    async def handler(event: CustomEvent) -> CustomResult:
        return CustomResult(value='test')

    bus.on('CustomEvent', handler)

    # Validate inline isinstance usage works with emit()
    another_event = CustomEvent()
    assert isinstance(bus.emit(another_event), CustomEvent)

    # Validate assert_type captures emit() return type when called inline
    type_event = CustomEvent()
    dispatched_type_event = bus.emit(type_event)
    assert_type(dispatched_type_event, CustomEvent)

    # Validate isinstance expression using emit()
    isinstance_type_event = CustomEvent()
    assert isinstance(bus.emit(isinstance_type_event), CustomEvent)

    # We should be able to use it without casting. Use an event emitted after
    # the handler is registered so this assertion covers typed result access.
    result_event = bus.emit(CustomEvent())
    await result_event.now()
    result = await result_event.event_result()

    # Type checking for the result
    assert_type(result, CustomResult | None)  # Should be CustomResult | None

    # Test that we can access type-specific attributes without cast
    # This would fail type checking if dispatched_event was BaseEvent[Any]
    assert dispatched_event.event_type == 'CustomEvent'

    # Demonstrate the improvement - no cast needed!
    # Before: event = cast(CustomEvent, bus.emit(CustomEvent()))
    # After: event = bus.emit(CustomEvent())  # Type is preserved!

    await another_event.now()
    await another_event.event_result()
    await type_event.now()
    await type_event.event_result()
    await isinstance_type_event.now()
    await isinstance_type_event.event_result()

    await bus.destroy(clear=True)


# Consolidated from tests/test_auto_event_result_schema.py

# Test automatic event_result_type extraction from Generic type parameters.

from dataclasses import dataclass

from pydantic import BaseModel, TypeAdapter, ValidationError
from pydantic_core import to_jsonable_python
from typing_extensions import TypedDict

from abxbus.base_event import BaseEvent
from abxbus.helpers import extract_basemodel_generic_arg


def _to_plain(value: Any) -> Any:
    return to_jsonable_python(value)


def _load_json_schema_common_shapes_fixture() -> dict[str, Any]:
    fixture_path = Path(__file__).with_name('fixtures') / 'jsonschema_common_shapes.json'
    return json.loads(fixture_path.read_text())


def _event_result_schema_json(event: BaseEvent[Any]) -> dict[str, Any]:
    raw_schema = event.model_dump(mode='json')['event_result_type']
    return TypeAdapter(dict[str, Any]).validate_python(raw_schema)


class UserData(BaseModel):
    name: str
    age: int


class TaskResult(BaseModel):
    task_id: str
    status: str


class ModuleLevelResult(BaseModel):
    """Module-level result type for testing auto-detection."""

    result_id: str
    data: dict[str, Any]
    success: bool


class NestedModuleResult(BaseModel):
    """Another module-level type for testing complex generics."""

    items: list[str]
    metadata: dict[str, int]


class EmailMessage(BaseModel):
    """Module-level type for testing extract_basemodel_generic_arg."""

    subject: str
    body: str
    recipients: list[str]


class ProfileResult(TypedDict):
    user_id: str
    active: bool
    score: int


class OptionalProfileResult(TypedDict, total=False):
    nickname: str
    age: int


@dataclass
class DataClassResult:
    task_id: str
    priority: int


def test_builtin_types_auto_extraction():
    """Built-in Generic[T] values populate result schema."""

    class StringEvent(BaseEvent[str]):
        message: str = 'Hello'

    class IntEvent(BaseEvent[int]):
        number: int = 42

    class FloatEvent(BaseEvent[float]):
        value: float = 3.14

    string_event = StringEvent()
    int_event = IntEvent()
    float_event = FloatEvent()

    assert string_event.event_result_type is str
    assert int_event.event_result_type is int
    assert float_event.event_result_type is float


def test_custom_pydantic_models_auto_extraction():
    """Custom Pydantic result schemas are extracted from Generic[T]."""

    class UserEvent(BaseEvent[UserData]):
        user_id: str = 'fbf27f90-5cc9-798d-8f41-e09f2689f208'

    class TaskEvent(BaseEvent[TaskResult]):
        batch_id: str = 'b497c95e-a753-77e6-8739-e8a2d3d8ae42'

    user_event = UserEvent()
    task_event = TaskEvent()

    assert user_event.event_result_type is UserData
    assert task_event.event_result_type is TaskResult


def test_complex_generic_types_auto_extraction():
    """Complex Generic[T] values are extracted."""

    class ListEvent(BaseEvent[list[str]]):
        pass

    class DictEvent(BaseEvent[dict[str, int]]):
        pass

    class SetEvent(BaseEvent[set[int]]):
        pass

    list_event = ListEvent()
    dict_event = DictEvent()
    set_event = SetEvent()

    assert list_event.event_result_type == list[str]
    assert dict_event.event_result_type == dict[str, int]
    assert set_event.event_result_type == set[int]


def test_complex_generic_with_custom_types():
    """Test complex generics containing custom types."""

    class TaskListEvent(BaseEvent[list[TaskResult]]):
        batch_id: str = 'batch456'

    task_list_event = TaskListEvent()

    assert task_list_event.event_result_type == list[TaskResult]


@pytest.mark.parametrize(
    ('json_schema', 'expected_schema'),
    [
        ({'type': 'string'}, str),
        ({'type': 'number'}, float),
        ({'type': 'integer'}, int),
        ({'type': 'boolean'}, bool),
        ({'type': 'null'}, type(None)),
    ],
)
def test_json_schema_primitive_deserialization(json_schema: dict[str, str], expected_schema: Any):
    """Primitive JSON Schema payloads reconstruct to Python runtime types."""
    event = BaseEvent[Any].model_validate({'event_type': 'SchemaEvent', 'event_result_type': json_schema})

    assert event.event_result_type is expected_schema
    serialized_schema = _event_result_schema_json(event)
    assert serialized_schema.get('type') == json_schema['type']


def test_json_schema_null_unions_normalize_to_standard_anyof():
    json_schema: dict[str, Any] = {'anyOf': [{'type': 'string'}, {'type': 'null'}]}
    event = BaseEvent[Any].model_validate({'event_type': 'NullableSchemaEvent', 'event_result_type': json_schema})

    adapter = TypeAdapter(event.event_result_type)
    assert adapter.validate_python('ok') == 'ok'
    assert adapter.validate_python(None) is None
    serialized_schema = _event_result_schema_json(event)
    assert serialized_schema['anyOf'] == [{'type': 'string'}, {'type': 'null'}]
    assert 'nullable' not in serialized_schema
    assert 'oneOf' not in serialized_schema


def test_json_schema_type_null_union_validates_the_same_as_anyof_null_union():
    json_schema: dict[str, Any] = {'type': ['integer', 'null']}
    event = BaseEvent[Any].model_validate({'event_type': 'NullableInputSchemaEvent', 'event_result_type': json_schema})

    adapter = TypeAdapter(event.event_result_type)
    assert adapter.validate_python(3) == 3
    assert adapter.validate_python(None) is None
    serialized_schema = _event_result_schema_json(event)
    assert serialized_schema['anyOf'] == [{'type': 'integer'}, {'type': 'null'}]
    bus = EventBus(name='standard_null_union_schema_bus')
    bus.event_history[event.event_id] = event
    bus_dump = bus.model_dump()
    bus_schema = bus_dump['event_history'][event.event_id]['event_result_type']
    assert bus_schema['anyOf'] == [{'type': 'integer'}, {'type': 'null'}]
    assert 'nullable' not in bus_schema


def test_json_schema_oneof_semantics_survive_normalization():
    json_schema: dict[str, Any] = {'oneOf': [{}, {'type': 'null'}]}
    normalized_schema = normalize_json_schema(json_schema)

    assert 'oneOf' in normalized_schema
    assert 'anyOf' not in normalized_schema
    result_type = pydantic_model_from_json_schema(normalized_schema)
    assert validate_result_against_type(result_type, 'ok') == 'ok'
    with pytest.raises(Exception):
        validate_result_against_type(result_type, None)


def test_json_schema_allof_semantics_survive_rehydration():
    json_schema: dict[str, Any] = {'allOf': [{'type': 'string', 'minLength': 2}, {'pattern': '^a'}]}
    result_type = pydantic_model_from_json_schema(json_schema)

    assert validate_result_against_type(result_type, 'ab') == 'ab'
    with pytest.raises(Exception):
        validate_result_against_type(result_type, 'b')
    with pytest.raises(Exception):
        validate_result_against_type(result_type, 'a')


def test_json_schema_null_enum_semantics_survive_rehydration():
    json_schema: dict[str, Any] = {'enum': ['queued', None]}
    result_type = pydantic_model_from_json_schema(json_schema)

    assert validate_result_against_type(result_type, 'queued') == 'queued'
    assert validate_result_against_type(result_type, None) is None
    with pytest.raises(Exception):
        validate_result_against_type(result_type, 'done')


def test_json_schema_tuple_prefix_items_only_apply_items_to_remaining_values():
    json_schema: dict[str, Any] = {
        'type': 'array',
        'prefixItems': [{'type': 'string'}, {'type': 'integer'}],
        'items': {'type': 'boolean'},
    }

    assert validate_json_schema_value(json_schema, ['ok', 1, True, False]) == ['ok', 1, True, False]
    with pytest.raises(Exception):
        validate_json_schema_value(json_schema, ['ok', 1, 'not-boolean'])
    with pytest.raises(Exception):
        validate_json_schema_value(json_schema, ['ok', 'not-integer', True])


def test_json_schema_object_without_properties_rejects_additional_properties():
    json_schema: dict[str, Any] = {'type': 'object', 'additionalProperties': False}

    assert validate_json_schema_value(json_schema, {}) == {}
    with pytest.raises(Exception):
        validate_json_schema_value(json_schema, {'extra': True})


def test_json_schema_large_integer_does_not_overflow_number_validation():
    huge_integer = 10**1000

    assert validate_json_schema_value({'type': 'integer'}, huge_integer) == huge_integer
    with pytest.raises(Exception):
        validate_json_schema_value({'type': 'number', 'maximum': 10}, huge_integer)


def test_json_schema_recursive_null_refs_serialize_without_infinite_expansion():
    class RecursiveResult(BaseModel):
        name: str
        child: 'RecursiveResult | None' = None

    RecursiveResult.model_rebuild()

    class RecursiveResultEvent(BaseEvent[RecursiveResult]):
        pass

    event = RecursiveResultEvent()
    serialized_schema = _event_result_schema_json(event)
    assert '$defs' not in serialized_schema
    assert serialized_schema['title'] == 'RecursiveResult'
    child_schema = serialized_schema['properties']['child']
    assert child_schema['anyOf'] == [{'$ref': '#'}, {'type': 'null'}]
    assert 'nullable' not in child_schema
    assert 'allOf' not in child_schema
    assert 'oneOf' not in child_schema

    normalized_schema = normalize_json_schema(
        {
            '$defs': {
                'Node': {
                    'type': 'object',
                    'properties': {
                        'name': {'type': 'string'},
                        'child': {'anyOf': [{'$ref': '#/$defs/Node'}, {'type': 'null'}]},
                    },
                    'required': ['name'],
                }
            },
            '$ref': '#/$defs/Node',
        }
    )
    assert normalized_schema['title'] == 'Node'
    assert '$defs' not in normalized_schema
    normalized_child_schema = normalized_schema['properties']['child']
    assert normalized_child_schema['anyOf'] == [{'$ref': '#'}, {'type': 'null'}]
    assert 'nullable' not in normalized_child_schema
    assert 'allOf' not in normalized_child_schema
    assert 'oneOf' not in normalized_child_schema


def test_json_schema_common_shapes_normalize_as_stable_roundtrip_fixtures():
    class CommonNodeResult(BaseModel):
        name: str
        child: 'CommonNodeResult | None' = None

    CommonNodeResult.model_rebuild()

    class CommonPayloadResult(BaseModel):
        count: int
        value: str | int
        tags: list[str] | None = None
        metadata: dict[str, float] | None = None

    fixture = _load_json_schema_common_shapes_fixture()
    raw_fixtures = list(fixture['raw_schemas'])
    common_complex_schema = fixture['common_complex_schema']
    common_complex_payload = fixture['common_complex_payload']
    common_complex_validated_payload = fixture['common_complex_validated_payload']
    common_complex_invalid_payloads = fixture['common_complex_invalid_payloads']
    raw_fixtures.append(common_complex_schema)

    for schema in raw_fixtures:
        normalized = normalize_json_schema(schema)
        assert normalize_json_schema(normalized) == normalized
        assert normalized.get('$schema') == 'https://json-schema.org/draft/2020-12/schema'

    nullable_string = normalize_json_schema(raw_fixtures[0])
    assert nullable_string['anyOf'] == [{'type': 'string'}, {'type': 'null'}]
    assert 'nullable' not in nullable_string

    recursive = normalize_json_schema(raw_fixtures[1])
    assert '$defs' not in recursive
    assert recursive['title'] == 'CommonNodeResult'
    assert recursive['properties']['child']['anyOf'] == [{'$ref': '#'}, {'type': 'null'}]
    assert 'nullable' not in recursive['properties']['child']

    object_union = normalize_json_schema(raw_fixtures[2])
    assert object_union['required'] == ['count', 'value']

    normalized_complex = normalize_json_schema(common_complex_schema)
    assert normalized_complex == common_complex_schema
    assert normalized_complex['properties']['id']['pattern'] == '^[a-z][a-z0-9-]*$'
    assert normalized_complex['properties']['mode']['const'] == 'standard'
    assert normalized_complex['properties']['category']['enum'] == ['alpha', 'beta']
    assert normalized_complex['properties']['status']['anyOf'][1]['minimum'] == 1
    assert normalized_complex['properties']['status']['anyOf'][1]['maximum'] == 3
    assert normalized_complex['properties']['score']['multipleOf'] == 5
    assert normalized_complex['properties']['confidence']['exclusiveMaximum'] == 1
    assert normalized_complex['properties']['score']['default'] == 0
    assert normalized_complex['properties']['owner']['anyOf'][1] == {'type': 'null'}
    assert normalized_complex['properties']['owner']['anyOf'][0]['properties']['tier']['default'] == 1
    assert normalized_complex['properties']['tags']['maxItems'] == 4
    assert (
        normalized_complex['properties']['metrics']['additionalProperties']['properties']['count']['maximum'] == 9007199254740991
    )
    assert (
        normalized_complex['properties']['metrics']['additionalProperties']['properties']['note']['anyOf'][0]['maxLength'] == 20
    )
    assert (
        normalized_complex['properties']['metrics']['additionalProperties']['properties']['samples']['items']['multipleOf']
        == 0.25
    )
    assert normalized_complex['properties']['regions']['items']['properties']['window']['prefixItems'][1]['maximum'] == 10
    assert normalized_complex['properties']['regions']['items']['properties']['visible']['default'] is True

    complex_result_type = pydantic_model_from_json_schema(normalized_complex)
    validated_complex = validate_result_against_type(complex_result_type, common_complex_payload)
    assert _to_plain(validated_complex) == common_complex_validated_payload
    for invalid_case in common_complex_invalid_payloads:
        with pytest.raises(Exception):
            validate_result_against_type(complex_result_type, invalid_case['payload'])

    for result_type in (str | None, CommonNodeResult, CommonPayloadResult):
        schema = pydantic_model_to_json_schema(result_type)
        assert schema is not None
        roundtripped_schema = pydantic_model_to_json_schema(pydantic_model_from_json_schema(schema))
        assert roundtripped_schema == schema


def test_json_schema_list_of_models_deserialization():
    """Array schemas with $defs/$ref rehydrate into list[BaseModel]-compatible validators."""
    json_schema = TypeAdapter(list[UserData]).json_schema()
    event = BaseEvent[Any].model_validate({'event_type': 'SchemaEvent', 'event_result_type': json_schema})

    adapter = TypeAdapter(event.event_result_type)
    validated = TypeAdapter(list[Any]).validate_python(adapter.validate_python([{'name': 'alice', 'age': 33}]))
    assert len(validated) == 1
    assert isinstance(validated[0], BaseModel)
    assert validated[0].model_dump() == {'name': 'alice', 'age': 33}

    serialized_schema = _event_result_schema_json(event)
    assert serialized_schema.get('type') == 'array'
    assert '$defs' in serialized_schema


def test_json_schema_nested_object_collection_deserialization():
    """Nested dict[str, list[BaseModel]] schemas rehydrate into fully typed validators."""
    json_schema = TypeAdapter(dict[str, list[TaskResult]]).json_schema()
    event = BaseEvent[Any].model_validate({'event_type': 'SchemaEvent', 'event_result_type': json_schema})

    adapter = TypeAdapter(event.event_result_type)
    validated = adapter.validate_python({'batch_a': [{'task_id': '6b2e9266-87c4-7d4a-81e5-a6026165e14b', 'status': 'ok'}]})
    assert isinstance(validated, dict)
    assert isinstance(validated['batch_a'], list)
    assert isinstance(validated['batch_a'][0], BaseModel)
    assert validated['batch_a'][0].model_dump() == {'task_id': '6b2e9266-87c4-7d4a-81e5-a6026165e14b', 'status': 'ok'}

    serialized_schema = _event_result_schema_json(event)
    assert serialized_schema.get('type') == 'object'
    assert '$defs' in serialized_schema


@pytest.mark.parametrize(
    ('shape', 'payload'),
    [
        (list[str], ['a', 'b']),
        (tuple[str, int], ['a', 7]),
        (dict[str, list[int]], {'scores': [1, 2, 3]}),
        (list[tuple[str, int]], [['x', 1], ['y', 2]]),
        (list[UserData], [{'name': 'alice', 'age': 33}]),
        (dict[str, list[TaskResult]], {'batch_a': [{'task_id': '6b2e9266-87c4-7d4a-81e5-a6026165e14b', 'status': 'ok'}]}),
    ],
)
def test_json_schema_top_level_shape_deserialization_matrix(shape: Any, payload: Any):
    """Top-level collection shapes rehydrate into equivalent runtime validators."""
    json_schema = TypeAdapter(shape).json_schema()
    event = BaseEvent[Any].model_validate({'event_type': 'SchemaEvent', 'event_result_type': json_schema})

    hydrated_adapter = TypeAdapter(event.event_result_type)
    expected_adapter = TypeAdapter(shape)

    hydrated_value = hydrated_adapter.validate_python(payload)
    expected_value = expected_adapter.validate_python(payload)
    assert _to_plain(hydrated_value) == _to_plain(expected_value)

    serialized_schema = _event_result_schema_json(event)
    assert '$schema' in serialized_schema


def test_json_schema_typed_dict_rehydrates_to_pydantic_model():
    """TypedDict schemas rehydrate into dynamic pydantic models."""
    json_schema = TypeAdapter(ProfileResult).json_schema()
    event = BaseEvent[Any].model_validate({'event_type': 'SchemaEvent', 'event_result_type': json_schema})

    assert isinstance(event.event_result_type, type)
    assert issubclass(event.event_result_type, BaseModel)

    adapter = TypeAdapter(event.event_result_type)
    validated = adapter.validate_python({'user_id': 'e692b6cb-ae63-773b-8557-3218f7ce5ced', 'active': True, 'score': 9})
    assert isinstance(validated, BaseModel)
    assert validated.model_dump() == {'user_id': 'e692b6cb-ae63-773b-8557-3218f7ce5ced', 'active': True, 'score': 9}


def test_json_schema_optional_typed_dict_is_lax_on_missing_fields():
    """Non-required TypedDict fields should not fail hydration-time validation."""
    json_schema = TypeAdapter(OptionalProfileResult).json_schema()
    event = BaseEvent[Any].model_validate({'event_type': 'SchemaEvent', 'event_result_type': json_schema})

    adapter = TypeAdapter(event.event_result_type)
    empty_validated = adapter.validate_python({})
    assert isinstance(empty_validated, BaseModel)

    partial_validated = adapter.validate_python({'nickname': 'squash'})
    assert isinstance(partial_validated, BaseModel)
    assert partial_validated.model_dump(exclude_none=True) == {'nickname': 'squash'}


def test_json_schema_dataclass_rehydrates_to_pydantic_model():
    """Dataclass schemas rehydrate into dynamic pydantic models."""
    json_schema = TypeAdapter(DataClassResult).json_schema()
    event = BaseEvent[Any].model_validate({'event_type': 'SchemaEvent', 'event_result_type': json_schema})

    adapter = TypeAdapter(event.event_result_type)
    validated = adapter.validate_python({'task_id': '16272e4a-6936-7e87-872b-0eadeb911f9d', 'priority': 2})
    assert isinstance(validated, BaseModel)
    assert validated.model_dump() == {'task_id': '16272e4a-6936-7e87-872b-0eadeb911f9d', 'priority': 2}


def test_json_schema_list_of_dataclass_rehydrates_to_list_of_models():
    """Nested dataclass objects inside collections should rehydrate cleanly."""
    json_schema = TypeAdapter(list[DataClassResult]).json_schema()
    event = BaseEvent[Any].model_validate({'event_type': 'SchemaEvent', 'event_result_type': json_schema})

    adapter = TypeAdapter(event.event_result_type)
    validated = adapter.validate_python([{'task_id': '78cfaa39-d697-7ef5-8e62-19b94b2cb48e', 'priority': 5}])
    assert isinstance(validated, list)
    assert isinstance(validated[0], BaseModel)
    assert validated[0].model_dump() == {'task_id': '78cfaa39-d697-7ef5-8e62-19b94b2cb48e', 'priority': 5}


async def test_json_schema_nested_object_and_array_runtime_enforcement():
    """Nested object/array schemas reconstructed from JSON enforce handler return values."""
    from abxbus import EventBus

    nested_schema = {
        'type': 'object',
        'properties': {
            'items': {'type': 'array', 'items': {'type': 'integer'}},
            'meta': {'type': 'object', 'additionalProperties': {'type': 'boolean'}},
        },
        'required': ['items', 'meta'],
    }

    bus = EventBus(name='nested_schema_runtime_bus')

    async def valid_handler(event: BaseEvent[Any]) -> dict[str, Any]:
        return {'items': [1, 2, 3], 'meta': {'ok': True, 'cached': False}}

    bus.on('NestedSchemaEvent', valid_handler)

    valid_event = BaseEvent[Any].model_validate({'event_type': 'NestedSchemaEvent', 'event_result_type': nested_schema})
    await bus.emit(valid_event)
    valid_result = next(iter(valid_event.event_results.values()))
    assert valid_result.status == 'completed'
    assert valid_result.error is None
    assert isinstance(valid_result.result, BaseModel)
    assert valid_result.result.model_dump() == {'items': [1, 2, 3], 'meta': {'ok': True, 'cached': False}}

    bus.handlers.clear()

    async def invalid_handler(event: BaseEvent[Any]) -> dict[str, Any]:
        return {'items': ['not-an-int'], 'meta': {'ok': 'yes'}}

    bus.on('NestedSchemaEvent', invalid_handler)
    invalid_event = BaseEvent[Any].model_validate({'event_type': 'NestedSchemaEvent', 'event_result_type': nested_schema})
    await bus.emit(invalid_event)
    invalid_result = next(iter(invalid_event.event_results.values()))
    assert invalid_result.status == 'error'
    assert invalid_result.error is not None

    await bus.destroy(clear=True)


def test_no_generic_parameter():
    """Test that events without generic parameters don't get auto-set types."""

    class PlainEvent(BaseEvent):
        message: str = 'plain'

    plain_event = PlainEvent()

    # Should remain None since no schema was provided
    assert plain_event.event_result_type is None


def test_none_generic_parameter():
    """Test that BaseEvent[None] results in None type."""

    class NoneEvent(BaseEvent[None]):
        message: str = 'none'

    none_event = NoneEvent()

    # Should remain unset
    assert none_event.event_result_type is None


def test_nested_inheritance():
    """Test that generic type extraction works with nested inheritance."""

    class BaseUserEvent(BaseEvent[UserData]):
        pass

    class SpecificUserEvent(BaseUserEvent):
        specific_field: str = 'specific'

    specific_event = SpecificUserEvent()

    # Should inherit schema/type metadata from parent generic.
    assert specific_event.event_result_type is UserData


def test_module_level_types_auto_extraction():
    """Test that module-level schemas are automatically detected."""

    class ModuleEvent(BaseEvent[ModuleLevelResult]):
        operation: str = 'test_op'

    class NestedModuleEvent(BaseEvent[NestedModuleResult]):
        batch_id: str = 'batch123'

    module_event = ModuleEvent()
    nested_event = NestedModuleEvent()

    # Should auto-detect module-level schemas.
    assert module_event.event_result_type is ModuleLevelResult
    assert nested_event.event_result_type is NestedModuleResult


def test_complex_module_level_generics():
    """Test complex generics with module-level types are auto-detected."""

    class ListModuleEvent(BaseEvent[list[ModuleLevelResult]]):
        batch_size: int = 10

    class DictModuleEvent(BaseEvent[dict[str, NestedModuleResult]]):
        mapping_type: str = 'result_map'

    list_event = ListModuleEvent()
    dict_event = DictModuleEvent()

    # Should auto-detect complex schemas.
    assert list_event.event_result_type == list[ModuleLevelResult]
    assert dict_event.event_result_type == dict[str, NestedModuleResult]


async def test_module_level_runtime_enforcement():
    """Test that module-level auto-detected types are enforced at runtime."""
    from abxbus import EventBus

    class RuntimeEvent(BaseEvent[ModuleLevelResult]):
        operation: str = 'runtime_test'

    # Verify auto-detection worked
    test_event = RuntimeEvent()
    assert test_event.event_result_type is ModuleLevelResult, f'Auto-detection failed: got {test_event.event_result_type}'

    bus = EventBus(name='runtime_test_bus')

    def correct_handler(event: RuntimeEvent):
        # Return dict that matches ModuleLevelResult schema
        return {'result_id': 'e1bb315c-472f-7bd1-8e72-c8502e1a9a36', 'data': {'key': 'value'}, 'success': True}

    def incorrect_handler(event: RuntimeEvent):
        # Return something that doesn't match ModuleLevelResult
        return {'wrong': 'format'}

    # Test correct handler
    bus.on('RuntimeEvent', correct_handler)

    event1 = RuntimeEvent()
    await bus.emit(event1)
    result1 = await event1.event_result()

    # Should be cast to ModuleLevelResult
    assert isinstance(result1, ModuleLevelResult)
    assert result1.result_id == 'e1bb315c-472f-7bd1-8e72-c8502e1a9a36'
    assert result1.data == {'key': 'value'}
    assert result1.success is True

    # Test incorrect handler
    bus.handlers.clear()  # Clear previous handler
    bus.on('RuntimeEvent', incorrect_handler)

    event2 = RuntimeEvent()
    await bus.emit(event2)

    # Should get an error due to validation failure
    handler_id = list(event2.event_results.keys())[0]
    event_result = event2.event_results[handler_id]

    assert event_result.status == 'error'
    assert isinstance(event_result.error, Exception)

    await bus.destroy(clear=True)


def test_extract_basemodel_generic_arg_basic():
    """Test extract_basemodel_generic_arg with basic types."""

    # Test BaseEvent[int]
    class IntResultEvent(BaseEvent[int]):
        pass

    result = extract_basemodel_generic_arg(IntResultEvent)
    assert result is int


def test_extract_basemodel_generic_arg_dict():
    """Test extract_basemodel_generic_arg with dict types."""

    # Test BaseEvent[dict[str, int]]
    class DictIntEvent(BaseEvent[dict[str, int]]):
        pass

    result = extract_basemodel_generic_arg(DictIntEvent)
    assert result == dict[str, int]


def test_extract_basemodel_generic_arg_dict_with_module_type():
    """Test extract_basemodel_generic_arg with dict containing module-level type."""

    # Test BaseEvent[dict[str, EmailMessage]]
    class DictEmailEvent(BaseEvent[dict[str, EmailMessage]]):
        pass

    result = extract_basemodel_generic_arg(DictEmailEvent)
    assert result == dict[str, EmailMessage]


def test_extract_basemodel_generic_arg_dict_with_local_type():
    """Test extract_basemodel_generic_arg with dict containing locally defined type."""

    # Define local type
    class EmailAttachment(BaseModel):
        filename: str
        content: bytes
        mime_type: str

    # Test BaseEvent[dict[str, EmailAttachment]]
    class DictAttachmentEvent(BaseEvent[dict[str, EmailAttachment]]):
        pass

    result = extract_basemodel_generic_arg(DictAttachmentEvent)
    assert result == dict[str, EmailAttachment]


def test_extract_basemodel_generic_arg_no_generic():
    """Test extract_basemodel_generic_arg with BaseEvent (no generic parameter)."""

    # Test BaseEvent without generic parameter
    class PlainEvent(BaseEvent):
        pass

    result = extract_basemodel_generic_arg(PlainEvent)
    assert result is None


def test_type_adapter_validation():
    """Test that TypeAdapter can validate extracted types properly."""

    # Test dict[str, int] validation
    class DictIntEvent(BaseEvent[dict[str, int]]):
        pass

    extracted_type = extract_basemodel_generic_arg(DictIntEvent)
    adapter = TypeAdapter(extracted_type)

    # Valid data should work
    valid_data = {'abc': 123, 'def': 456}
    result = adapter.validate_python(valid_data)
    assert result == valid_data

    # Invalid data should raise ValidationError
    invalid_data = {'abc': 'badvalue'}
    with pytest.raises(ValidationError) as exc_info:
        adapter.validate_python(invalid_data)

    # Check that the error is about the wrong type
    errors = exc_info.value.errors()
    assert len(errors) > 0
    assert any('int' in str(error) for error in errors)


if __name__ == '__main__':
    pytest.main([__file__, '-v', '-s'])


# Consolidated from tests/test_simple_typed_results.py (rewritten for strict assertions)


async def test_simple_typed_result_model_roundtrip_and_status() -> None:
    bus = EventBus(name='typed_result_simple_bus')

    class SimpleResult(BaseModel):
        value: str
        count: int

    class SimpleTypedEvent(BaseEvent[SimpleResult]):
        event_result_type: Any = SimpleResult

    def handler(_event: SimpleTypedEvent) -> SimpleResult:
        return SimpleResult(value='hello', count=42)

    handler_entry = bus.on(SimpleTypedEvent, handler)

    try:
        completed_event = await bus.emit(SimpleTypedEvent())
        assert completed_event.event_status == 'completed'
        assert handler_entry.id in completed_event.event_results

        event_result = completed_event.event_results[handler_entry.id]
        assert event_result.status == 'completed'
        assert event_result.error is None
        assert isinstance(event_result.result, SimpleResult)
        assert event_result.result == SimpleResult(value='hello', count=42)
    finally:
        await bus.destroy(clear=True)


class StandaloneEvent(BaseEvent[str]):
    data: str


@pytest.mark.asyncio
async def test_event_result_run_handler_with_base_event() -> None:
    """EventResult should run correctly when called directly with a real BaseEvent."""
    event = StandaloneEvent(data='ok')

    async def handler(_event: StandaloneEvent) -> str:
        return 'ok'

    handler_entry = EventHandler.from_callable(
        handler=handler,
        event_pattern='StandaloneEvent',
        eventbus_name='Standalone',
        eventbus_id='dafc8026-409b-7794-8067-62e302999216',
    )

    event_result: EventResult[str] = EventResult(
        event_id=event.event_id,
        handler=handler_entry,
        timeout=event.event_timeout,
        result_type=str,
    )

    test_bus = EventBus(name='StandaloneTest1')
    result_value = await event_result.run_handler(
        event,
        eventbus=test_bus,
        timeout=event.event_timeout,
    )

    assert result_value == 'ok'
    assert event_result.status == 'completed'
    assert event_result.result == 'ok'
    await test_bus.destroy()


@pytest.mark.asyncio
async def test_event_and_result_without_eventbus() -> None:
    """Verify BaseEvent + EventResult work without instantiating an EventBus."""

    event = StandaloneEvent(data='message')

    def handler(evt: StandaloneEvent) -> str:
        return evt.data.upper()

    handler_entry = EventHandler.from_callable(
        handler=handler,
        event_pattern='StandaloneEvent',
        eventbus_name='EventBus',
        eventbus_id='00000000-0000-0000-0000-000000000000',
    )
    assert handler_entry.id is not None
    handler_id = handler_entry.id
    event_result = event.event_result_update(handler=handler_entry, status='pending')

    test_bus = EventBus(name='StandaloneTest2')
    value = await event_result.run_handler(
        event,
        eventbus=test_bus,
        timeout=event.event_timeout,
    )

    assert value == 'MESSAGE'
    assert event_result.status == 'completed'
    assert event.event_results[handler_id] is event_result

    await test_bus.emit(event).wait()
    assert event.event_completed_at is not None
    await test_bus.destroy()


def test_event_handler_model_is_serializable() -> None:
    """EventHandler is a Pydantic model and can round-trip serialized metadata."""

    def handler(event: StandaloneEvent) -> str:
        return event.data

    entry = EventHandler.from_callable(
        handler=handler,
        event_pattern='StandaloneEvent',
        eventbus_name='StandaloneBus',
        eventbus_id='018f8e40-1234-7000-8000-000000001234',
    )

    dumped = entry.model_dump(mode='json')
    assert dumped['event_pattern'] == 'StandaloneEvent'
    assert dumped['eventbus_name'] == 'StandaloneBus'
    assert dumped.get('handler') is None

    loaded = EventHandler.model_validate(dumped)
    assert loaded.id == entry.id
    assert loaded.event_pattern == entry.event_pattern
    assert loaded.handler is None


def test_event_handler_id_matches_typescript_uuidv5_algorithm() -> None:
    expected_seed = '018f8e40-1234-7000-8000-000000001234|pkg.module.handler|~/project/app.py:123|2025-01-02T03:04:05.678901000Z|StandaloneEvent'
    expected_id = '19ea9fe8-cfbe-541e-8a35-2579e4e9efff'

    entry = EventHandler(
        handler_name='pkg.module.handler',
        handler_file_path='~/project/app.py:123',
        handler_registered_at='2025-01-02T03:04:05.678901000Z',
        event_pattern='StandaloneEvent',
        eventbus_name='StandaloneBus',
        eventbus_id='018f8e40-1234-7000-8000-000000001234',
    )

    assert (
        f'{entry.eventbus_id}|{entry.handler_name}|{entry.handler_file_path}|{entry.handler_registered_at}|{entry.event_pattern}'
        == expected_seed
    )
    assert entry.compute_handler_id() == expected_id
    assert entry.id == expected_id


def test_event_handler_model_detects_handler_file_path() -> None:
    def handler(event: StandaloneEvent) -> str:
        return event.data

    entry = EventHandler.from_callable(
        handler=handler,
        event_pattern='StandaloneEvent',
        eventbus_name='StandaloneBus',
        eventbus_id='018f8e40-1234-7000-8000-000000001234',
    )

    assert entry.handler_file_path is not None
    expected_suffix = f'test_event_result.py:{handler.__code__.co_firstlineno}'
    assert entry.handler_file_path.endswith(expected_suffix)


def test_event_handler_from_callable_supports_id_override_and_detect_file_path_toggle() -> None:
    def handler(event: StandaloneEvent) -> str:
        return event.data

    explicit_id = '018f8e40-1234-7000-8000-000000009999'
    explicit = EventHandler.from_callable(
        handler=handler,
        id=explicit_id,
        event_pattern='StandaloneEvent',
        eventbus_name='StandaloneBus',
        eventbus_id='018f8e40-1234-7000-8000-000000001234',
        detect_handler_file_path=False,
    )
    assert explicit.id == explicit_id

    no_detect = EventHandler.from_callable(
        handler=handler,
        event_pattern='StandaloneEvent',
        eventbus_name='StandaloneBus',
        eventbus_id='018f8e40-1234-7000-8000-000000001234',
        detect_handler_file_path=False,
    )
    assert no_detect.handler_file_path is None


def test_event_result_update_keeps_consistent_ordering_semantics_for_status_result_error() -> None:
    def handler(event: StandaloneEvent) -> str:
        return event.data

    handler_entry = EventHandler.from_callable(
        handler=handler,
        event_pattern='StandaloneEvent',
        eventbus_name='StandaloneBus',
        eventbus_id='018f8e40-1234-7000-8000-000000001234',
    )
    event_result: EventResult[str] = EventResult(
        event_id=uuid7str(),
        handler=handler_entry,
        timeout=None,
        result_type=str,
    )

    existing_error = RuntimeError('existing')
    event_result.error = existing_error
    event_result.update(status='completed')
    assert event_result.status == 'completed'
    assert event_result.error is existing_error

    event_result.update(status='error', result='seeded')
    assert event_result.result == 'seeded'
    assert event_result.status == 'error'


def test_construct_pending_handler_result_matches_pydantic_constructor() -> None:
    def handler(event: StandaloneEvent) -> str:
        return event.data

    handler_entry = EventHandler.from_callable(
        handler=handler,
        event_pattern='StandaloneEvent',
        eventbus_name='StandaloneBus',
        eventbus_id='018f8e40-1234-7000-8000-000000001234',
    )
    event_id = uuid7str()
    fast_result = EventResult[str].construct_pending_handler_result(
        event_id=event_id,
        handler=handler_entry,
        status='pending',
        timeout=1.25,
        result_type=str,
    )
    validated_result = EventResult[str](
        id=fast_result.id,
        event_id=event_id,
        handler=handler_entry,
        status='pending',
        timeout=1.25,
        result_type=str,
    )

    assert fast_result.model_dump(mode='json') == validated_result.model_dump(mode='json')
    assert fast_result.result_type is validated_result.result_type
    assert fast_result.handler is handler_entry
    assert validated_result.handler is handler_entry
    assert fast_result.handler_completed_signal is validated_result.handler_completed_signal


def test_event_result_serializes_handler_metadata_and_derived_fields() -> None:
    """EventResult stores handler metadata and derives convenience fields from it."""

    def handler(event: StandaloneEvent) -> str:
        return event.data

    entry = EventHandler.from_callable(
        handler=handler,
        event_pattern='StandaloneEvent',
        eventbus_name='StandaloneBus',
        eventbus_id='018f8e40-1234-7000-8000-000000001234',
    )

    result = EventResult(
        event_id=uuid7str(),
        handler=entry,
    )
    payload = result.model_dump(mode='json')

    assert 'handler' not in payload
    assert 'result_type' not in payload
    assert payload['handler_id'] == entry.id
    assert payload['handler_name'] == entry.handler_name
    assert payload['handler_event_pattern'] == entry.event_pattern
    assert payload['eventbus_id'] == entry.eventbus_id
    assert payload['eventbus_name'] == entry.eventbus_name


# Folded from test_typed_events.py to keep test layout class-based.
"""Static typing contracts for the event execution pipeline.

This module is never imported by runtime code. It exists so strict type checks
(`pyright`, `ty`) fail if the end-to-end event handler pipeline is weakened.
"""

from typing import Any

from pydantic import BaseModel

from abxbus.base_event import BaseEvent


class TypeContractResult(BaseModel):
    message: str


class TypeContractEvent(BaseEvent[TypeContractResult]):
    pass


async def _contract_handler(event: TypeContractEvent) -> TypeContractResult:
    return TypeContractResult(message=event.event_type)


async def _assert_pipeline_types(bus: EventBus, event: TypeContractEvent) -> None:
    handler_entry = bus.on(TypeContractEvent, _contract_handler)
    assert_type(handler_entry, EventHandler)

    dispatched_event = bus.emit(event)
    assert_type(dispatched_event, TypeContractEvent)

    typed_pending_result = dispatched_event.event_result_update(handler_entry, eventbus=bus, status='pending')
    assert_type(typed_pending_result, EventResult[TypeContractResult])
    result_run_value = await typed_pending_result.run_handler(dispatched_event, eventbus=bus, timeout=event.event_timeout)
    assert_type(result_run_value, TypeContractResult | BaseEvent[Any] | None)
    assert_type(typed_pending_result.result, TypeContractResult | BaseEvent[Any] | None)

    emitted_event = bus.emit(TypeContractEvent())
    assert_type(emitted_event, TypeContractEvent)
    completed_event = await emitted_event.wait()
    assert_type(completed_event, TypeContractEvent)

    first_result = await (await completed_event.now(first_result=True)).event_result()
    assert_type(first_result, TypeContractResult | None)

    aggregated_result = await completed_event.event_result()
    assert_type(aggregated_result, TypeContractResult | None)

    all_values = await completed_event.event_results_list()
    assert_type(all_values, list[TypeContractResult | None])
    for handler_result in completed_event.event_results.values():
        assert_type(handler_result, EventResult[Any])


def test_typing_contracts_module_loads() -> None:
    """Runtime no-op so this file is a valid pytest module."""
    assert callable(_assert_pipeline_types)


# Consolidated from tests/test_handler_registration_typing.py

"""Static typing contracts for EventBus.on overload behavior.

This file is for static type checking only (pyright/ty), not runtime pytest execution.
"""

# pyright: strict, reportUnnecessaryTypeIgnoreComment=true

from typing import TYPE_CHECKING

from abxbus.base_event import BaseEvent
from abxbus.event_bus import EventBus


class _SomeEventClass(BaseEvent[str]):
    pass


class _OtherEventClass(BaseEvent[str]):
    pass


class _EventTypeA(BaseEvent[int]):
    field_a: int = 1234


class _EventTypeB(BaseEvent[int]):
    field_b: int = 5678


class _EventTypeSubclassOfA(_EventTypeA):
    field_sub: float = 123.123


def _some_handler(event: _SomeEventClass) -> str:
    return 'ok'


def _base_handler(event: BaseEvent[Any]) -> str:
    return 'ok'


def _other_handler(event: _OtherEventClass) -> str:
    return 'ok'


def _handler_for_a(event: _EventTypeA) -> int:
    return event.field_a


def _handler_for_specific_subclass(event: _EventTypeSubclassOfA) -> int:
    return int(event.field_sub)


if TYPE_CHECKING:
    _bus = EventBus()

    # Class pattern should preserve strict subclass typing.
    _class_entry = _bus.on(_SomeEventClass, _some_handler)
    assert_type(_class_entry, EventHandler)

    # String pattern is intentionally looser: BaseEvent handlers and subclass handlers are both accepted.
    _string_base_entry = _bus.on('SomeEventClass', _base_handler)
    assert_type(_string_base_entry, EventHandler)
    _string_subclass_entry = _bus.on('SomeEventClass', _some_handler)
    assert_type(_string_subclass_entry, EventHandler)

    # Expected static type errors:
    # 1) class pattern should reject a mismatched event subclass handler
    _bus.on(_SomeEventClass, _other_handler)  # pyright: ignore[reportCallIssue, reportArgumentType]  # ty: ignore[no-matching-overload]

    # Variance contracts for class patterns:
    # 2) unrelated class pattern should reject handler expecting a different event class
    _bus.on(_EventTypeB, _handler_for_a)  # type: ignore
    # 3) subclass pattern accepts base-class handler (contravariant safe)
    _subclass_ok = _bus.on(_EventTypeSubclassOfA, _handler_for_a)
    assert_type(_subclass_ok, EventHandler)
    # 4) base-class pattern rejects subclass-only handler
    _bus.on(_EventTypeA, _handler_for_specific_subclass)  # type: ignore


class ResultSignalEvent(BaseEvent[int]):
    fail: bool = False


@pytest.mark.asyncio
@pytest.mark.parametrize('early_wait', [False, True])
@pytest.mark.parametrize('fail', [False, True])
async def test_terminal_result_notification_is_allocated_only_for_waiters(early_wait: bool, fail: bool) -> None:
    bus = EventBus(name='ResultSignalTest', middlewares=[])
    started = asyncio.Event()
    finish = asyncio.Event()

    async def handler(event: ResultSignalEvent) -> int:
        started.set()
        await finish.wait()
        if event.fail:
            raise ValueError('handler failed')
        return 42

    bus.on(ResultSignalEvent, handler)
    pending = None
    try:
        event = bus.emit(ResultSignalEvent(fail=fail))
        await asyncio.wait_for(started.wait(), 2)
        result = next(iter(event.event_results.values()))
        if early_wait:

            async def wait_for_result() -> int | BaseEvent[Any] | None:
                return await result

            pending = asyncio.create_task(wait_for_result())
            await asyncio.sleep(0)
            assert not pending.done()
            assert result.handler_completed_signal is not None
            assert not result.handler_completed_signal.is_set()
        finish.set()
        await event.wait(timeout=2)
        if not early_wait:
            # At this point no caller has asked for the asyncio signal yet.
            assert result._handler_completed_signal is None  # pyright: ignore[reportPrivateUsage]
        if fail:
            with pytest.raises(ValueError, match='handler failed'):
                await asyncio.wait_for(pending if pending is not None else asyncio.ensure_future(result), 2)
        else:
            assert await asyncio.wait_for(pending if pending is not None else asyncio.ensure_future(result), 2) == 42
        assert result.handler_completed_signal is not None
        assert result.handler_completed_signal.is_set()
    finally:
        finish.set()
        if pending is not None and not pending.done():
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)
        await bus.destroy(clear=True)
