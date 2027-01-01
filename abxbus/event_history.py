from __future__ import annotations

from collections import deque
from collections.abc import Awaitable, Callable, Generator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from itertools import islice
from typing import Any, Generic, Literal, TypeVar, overload

from .base_event import BaseEvent, UUIDStr
from .helpers import monotonic_datetime

BaseEventT = TypeVar('BaseEventT', bound=BaseEvent[Any])
TExpectedEvent = TypeVar('TExpectedEvent', bound=BaseEvent[Any])
EventPatternType = str | Literal['*'] | type[BaseEvent[Any]]


class EventHistory(dict[UUIDStr, BaseEventT], Generic[BaseEventT]):
    """Ordered event history map with query and trim helpers."""

    __slots__ = ('max_history_size', 'max_history_drop', '_retained')

    def __init__(self, max_history_size: int | None = 100, max_history_drop: bool = False):
        super().__init__()
        self.max_history_size = max_history_size
        self.max_history_drop = max_history_drop
        self._retained: dict[str, int] = {}

    @contextmanager
    def retain(self, event: BaseEventT) -> Generator[None]:
        """Keep an event and its ancestry while an external resource is alive.

        Enter before emitting the event so dispatch cannot evict it first.
        Retention applies to bounded dropping history, not max_history_size=0.
        """
        event_id = event.event_id
        self._retained[event_id] = self._retained.get(event_id, 0) + 1
        try:
            yield
        finally:
            remaining = self._retained[event_id] - 1
            if remaining:
                self._retained[event_id] = remaining
            else:
                del self._retained[event_id]

    def add_event(self, event: BaseEventT) -> None:
        self[event.event_id] = event

    def get_event(self, event_id: str) -> BaseEventT | None:
        return self.get(event_id)

    def remove_event(self, event_id: str) -> bool:
        if event_id not in self:
            return False
        del self[event_id]
        return True

    def has_event(self, event_id: str) -> bool:
        return event_id in self

    @staticmethod
    def normalize_event_pattern(event_pattern: EventPatternType) -> str:
        if event_pattern == '*':
            return '*'
        if isinstance(event_pattern, str):
            return event_pattern
        event_type_field = event_pattern.model_fields.get('event_type')
        event_type_default = event_type_field.default if event_type_field is not None else None
        if isinstance(event_type_default, str) and event_type_default not in ('', 'UndefinedEvent'):
            return event_type_default
        return event_pattern.__name__

    def event_is_child_of(self, event: BaseEvent[Any], ancestor: BaseEvent[Any]) -> bool:
        current_id = event.event_parent_id
        visited: set[str] = set()

        while current_id and current_id not in visited:
            if current_id == ancestor.event_id:
                return True
            visited.add(current_id)
            parent = self.get(current_id)
            if parent is None:
                return False
            current_id = parent.event_parent_id

        return False

    @overload
    async def find(
        self,
        event_type: type[TExpectedEvent],
        where: None = None,
        child_of: BaseEvent[Any] | None = None,
        past: bool | float | timedelta | None = None,
        future: bool | float | None = None,
        event_is_child_of: Callable[[BaseEvent[Any], BaseEvent[Any]], bool] | None = None,
        wait_for_future_match: Callable[
            [str, Callable[[BaseEvent[Any]], bool], bool | float],
            Awaitable[BaseEvent[Any] | None],
        ]
        | None = None,
        **event_fields: Any,
    ) -> TExpectedEvent | None: ...

    @overload
    async def find(
        self,
        event_type: type[TExpectedEvent],
        where: Callable[[TExpectedEvent], bool],
        child_of: BaseEvent[Any] | None = None,
        past: bool | float | timedelta | None = None,
        future: bool | float | None = None,
        event_is_child_of: Callable[[BaseEvent[Any], BaseEvent[Any]], bool] | None = None,
        wait_for_future_match: Callable[
            [str, Callable[[BaseEvent[Any]], bool], bool | float],
            Awaitable[BaseEvent[Any] | None],
        ]
        | None = None,
        **event_fields: Any,
    ) -> TExpectedEvent | None: ...

    @overload
    async def find(
        self,
        event_type: str | Literal['*'],
        where: Callable[[BaseEvent[Any]], bool] | None = None,
        child_of: BaseEvent[Any] | None = None,
        past: bool | float | timedelta | None = None,
        future: bool | float | None = None,
        event_is_child_of: Callable[[BaseEvent[Any], BaseEvent[Any]], bool] | None = None,
        wait_for_future_match: Callable[
            [str, Callable[[BaseEvent[Any]], bool], bool | float],
            Awaitable[BaseEvent[Any] | None],
        ]
        | None = None,
        **event_fields: Any,
    ) -> BaseEvent[Any] | None: ...

    async def find(
        self,
        event_type: EventPatternType,
        where: Callable[[Any], bool] | None = None,
        child_of: BaseEvent[Any] | None = None,
        past: bool | float | timedelta | None = None,
        future: bool | float | None = None,
        event_is_child_of: Callable[[BaseEvent[Any], BaseEvent[Any]], bool] | None = None,
        wait_for_future_match: Callable[
            [str, Callable[[BaseEvent[Any]], bool], bool | float],
            Awaitable[BaseEvent[Any] | None],
        ]
        | None = None,
        **event_fields: Any,
    ) -> BaseEvent[Any] | None:
        # `limit` field-equality filter would collide with filter()'s cap arg; route it through `where`.
        if 'limit' in event_fields:
            limit_field_value = event_fields.pop('limit')
            sentinel = object()
            prior_where = where

            def where_with_limit_field(event: BaseEvent[Any]) -> bool:
                return getattr(event, 'limit', sentinel) == limit_field_value and (prior_where is None or prior_where(event))

            where = where_with_limit_field
        results = await self.filter(
            event_type,
            where=where,
            child_of=child_of,
            past=past,
            future=future,
            event_is_child_of=event_is_child_of,
            wait_for_future_match=wait_for_future_match,
            limit=1,
            **event_fields,
        )
        return results[0] if results else None

    @overload
    async def filter(
        self,
        event_type: type[TExpectedEvent],
        where: None = None,
        child_of: BaseEvent[Any] | None = None,
        past: bool | float | timedelta | None = None,
        future: bool | float | None = None,
        event_is_child_of: Callable[[BaseEvent[Any], BaseEvent[Any]], bool] | None = None,
        wait_for_future_match: Callable[
            [str, Callable[[BaseEvent[Any]], bool], bool | float],
            Awaitable[BaseEvent[Any] | None],
        ]
        | None = None,
        limit: int | None = None,
        **event_fields: Any,
    ) -> list[TExpectedEvent]: ...

    @overload
    async def filter(
        self,
        event_type: type[TExpectedEvent],
        where: Callable[[TExpectedEvent], bool],
        child_of: BaseEvent[Any] | None = None,
        past: bool | float | timedelta | None = None,
        future: bool | float | None = None,
        event_is_child_of: Callable[[BaseEvent[Any], BaseEvent[Any]], bool] | None = None,
        wait_for_future_match: Callable[
            [str, Callable[[BaseEvent[Any]], bool], bool | float],
            Awaitable[BaseEvent[Any] | None],
        ]
        | None = None,
        limit: int | None = None,
        **event_fields: Any,
    ) -> list[TExpectedEvent]: ...

    @overload
    async def filter(
        self,
        event_type: str | Literal['*'],
        where: Callable[[BaseEvent[Any]], bool] | None = None,
        child_of: BaseEvent[Any] | None = None,
        past: bool | float | timedelta | None = None,
        future: bool | float | None = None,
        event_is_child_of: Callable[[BaseEvent[Any], BaseEvent[Any]], bool] | None = None,
        wait_for_future_match: Callable[
            [str, Callable[[BaseEvent[Any]], bool], bool | float],
            Awaitable[BaseEvent[Any] | None],
        ]
        | None = None,
        limit: int | None = None,
        **event_fields: Any,
    ) -> list[BaseEvent[Any]]: ...

    async def filter(  # pyright: ignore[reportInconsistentOverload]
        self,
        event_type: EventPatternType,
        where: Callable[[Any], bool] | None = None,
        child_of: BaseEvent[Any] | None = None,
        past: bool | float | timedelta | None = None,
        future: bool | float | None = None,
        event_is_child_of: Callable[[BaseEvent[Any], BaseEvent[Any]], bool] | None = None,
        wait_for_future_match: Callable[
            [str, Callable[[BaseEvent[Any]], bool], bool | float],
            Awaitable[BaseEvent[Any] | None],
        ]
        | None = None,
        limit: int | None = None,
        **event_fields: Any,
    ) -> list[BaseEvent[Any]]:
        resolved_past_input = True if past is None else past
        if isinstance(resolved_past_input, timedelta):
            resolved_past: bool | float = max(0.0, resolved_past_input.total_seconds())
        elif isinstance(resolved_past_input, bool):
            resolved_past = resolved_past_input
        else:
            resolved_past = max(0.0, float(resolved_past_input))

        resolved_future_input = False if future is None else future
        if isinstance(resolved_future_input, bool):
            resolved_future: bool | float = resolved_future_input
        else:
            resolved_future = max(0.0, float(resolved_future_input))

        if resolved_past is False and resolved_future is False:
            return []

        if limit is not None and limit <= 0:
            return []

        event_key = self.normalize_event_pattern(event_type)
        where_predicate: Callable[[BaseEvent[Any]], bool]
        if where is None:
            where_predicate = lambda _: True
        else:
            where_predicate = where

        child_check = event_is_child_of or self.event_is_child_of
        cutoff: str | None = None
        if resolved_past is not True:
            cutoff_dt = datetime.now(UTC) - timedelta(seconds=float(resolved_past))
            cutoff = monotonic_datetime(cutoff_dt.isoformat().replace('+00:00', 'Z'))
        missing = object()

        def matches(event: BaseEvent[Any]) -> bool:
            return (
                (event_key == '*' or event.event_type == event_key)
                and (child_of is None or child_check(event, child_of))
                and all(
                    getattr(event, field_name, missing) == expected_value for field_name, expected_value in event_fields.items()
                )
                and where_predicate(event)
            )

        results: list[BaseEvent[Any]] = []
        if resolved_past is not False:
            events = list(self.values())
            for event in reversed(events):
                if cutoff is not None and event.event_created_at < cutoff:
                    continue
                # Large histories are mostly unrelated output events. Reject
                # their types without calling the full matcher for every entry;
                # check here rather than caching mutable event types in an index.
                if event_key != '*' and event.event_type != event_key:
                    continue
                if matches(event):
                    results.append(event)
                    if limit is not None and len(results) >= limit:
                        return results

        if resolved_future is False or wait_for_future_match is None:
            return results

        future_match = await wait_for_future_match(event_key, matches, resolved_future)
        if future_match is not None:
            results.append(future_match)
        return results

    def trim_event_history(
        self,
        *,
        on_remove: Callable[[BaseEventT], None] | None = None,
        owner_label: str | None = None,
    ) -> int:
        if self.max_history_size is None:
            return 0

        if self.max_history_size == 0:
            completed_event_ids = [event_id for event_id, event in self.items() if event.event_status == 'completed']
            removed_count = 0
            for event_id in completed_event_ids:
                event = self.get(event_id)
                if event is None:
                    continue
                del self[event_id]
                if on_remove:
                    on_remove(event)
                removed_count += 1
            return removed_count

        if not self.max_history_drop or len(self) <= self.max_history_size:
            return 0

        # Most insertions displace one leaf. Verify the live parent links
        # before allocating child counts and an ordered queue of all leaves.
        if len(self) == self.max_history_size + 1:
            oldest_id = next(iter(self))
            oldest = self[oldest_id]
            if (
                oldest.event_status == 'completed'
                and oldest_id not in self._retained
                and not any(event.event_parent_id == oldest_id for event in self.values())
            ):
                del self[oldest_id]
                if on_remove:
                    on_remove(oldest)
                return 1

        # An event's ancestry remains queryable until its last retained child
        # is evicted. Pending/running work can temporarily exceed the limit;
        # completing it makes its leaves eligible for the next trim.
        children: dict[str, int] = {}
        for event in self.values():
            if event.event_parent_id:
                children[event.event_parent_id] = children.get(event.event_parent_id, 0) + 1
        # Only collect as many leaves as can be removed. If there are
        # fewer, exhaust the scan before considering released parents.
        eligible = (
            event_id
            for event_id, event in self.items()
            if event.event_status == 'completed' and not children.get(event_id) and event_id not in self._retained
        )
        leaves = deque(islice(eligible, len(self) - self.max_history_size))
        removed_count = 0
        while leaves and len(self) > self.max_history_size:
            event_id = leaves.popleft()
            event = self.pop(event_id)
            if on_remove:
                on_remove(event)
            removed_count += 1
            parent_id = event.event_parent_id
            if parent_id:
                children[parent_id] -= 1
                parent = self.get(parent_id)
                if (
                    children[parent_id] == 0
                    and parent is not None
                    and parent.event_status == 'completed'
                    and parent_id not in self._retained
                ):
                    leaves.append(parent_id)
        return removed_count
