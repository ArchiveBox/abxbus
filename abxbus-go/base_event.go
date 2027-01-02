package abxbus

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ArchiveBox/abxbus/abxbus-go/v2/jsonschema"
)

const jsonSchemaDraft202012 = jsonschema.Draft202012

func validateOptionalSecondsAtLeastMinusOne(name string, value *float64) error {
	if value != nil && *value < -1 {
		return fmt.Errorf("%s must be >= -1 or nil", name)
	}
	return nil
}

func validateOptionalSecondsNonNegative(name string, value *float64) error {
	if value != nil && *value < 0 {
		return fmt.Errorf("%s must be >= 0 or nil", name)
	}
	return nil
}

type BaseEvent struct {
	EventID                     string                      `json:"event_id"`
	EventCreatedAt              string                      `json:"event_created_at"`
	EventType                   string                      `json:"event_type"`
	EventVersion                string                      `json:"event_version"`
	EventTimeout                *float64                    `json:"event_timeout"`
	EventSlowTimeout            *float64                    `json:"event_slow_timeout,omitempty"`
	EventHandlerTimeout         *float64                    `json:"event_handler_timeout,omitempty"`
	EventHandlerSlowTimeout     *float64                    `json:"event_handler_slow_timeout,omitempty"`
	EventTTL                    *float64                    `json:"event_ttl,omitempty"`
	EventResultTTL              *float64                    `json:"event_result_ttl,omitempty"`
	EventParentID               *string                     `json:"event_parent_id,omitempty"`
	EventPath                   []string                    `json:"event_path,omitempty"`
	EventResultType             any                         `json:"event_result_type,omitempty"`
	EventEmittedByHandlerID     *string                     `json:"event_emitted_by_handler_id,omitempty"`
	EventPendingBusCount        int                         `json:"event_pending_bus_count"`
	EventStatus                 string                      `json:"event_status"`
	EventStartedAt              *string                     `json:"event_started_at,omitempty"`
	EventCompletedAt            *string                     `json:"event_completed_at,omitempty"`
	EventConcurrency            EventConcurrencyMode        `json:"event_concurrency,omitempty"`
	EventHandlerConcurrency     EventHandlerConcurrencyMode `json:"event_handler_concurrency,omitempty"`
	EventHandlerCompletion      EventHandlerCompletionMode  `json:"event_handler_completion,omitempty"`
	EventBlocksParentCompletion bool                        `json:"event_blocks_parent_completion"`

	// EventExtraPayload holds runtime payload fields that are not statically
	// declared on a typed event. It is flattened by MarshalJSON and split back
	// out by UnmarshalJSON; "event_extra_payload" must never appear on the wire.
	EventExtraPayload map[string]any          `json:"-"`
	Bus               *EventBus               `json:"-"`
	EventResults      map[string]*EventResult `json:"-"`
	eventResultOrder  []string
	eventBuses        uint64
	invocationID      uint64
	delivery          <-chan struct{}
	deliveryErr       error
	dispatchCtx       context.Context `json:"-"`
	mu                sync.Mutex
	done_ch           chan struct{}
	resultReady       atomic.Pointer[chan struct{}]
	done_once         sync.Once
}

type EventJSONMode string

const (
	EventJSONModeFlat     EventJSONMode = "flat"
	EventJSONModeData     EventJSONMode = "data"
	EventJSONModeMetadata EventJSONMode = "metadata"
	EventJSONModeTidy     EventJSONMode = "tidy"
)

type EventWaitOptions struct {
	Timeout     *float64
	FirstResult bool
}

type EventResetOptions struct {
	IDs        *bool
	Status     *bool
	Timestamps *bool
	Results    *bool
}

type EventResultOptions struct {
	Include     func(result any, event_result *EventResult) bool
	RaiseIfAny  any
	RaiseIfNone any
}

type resolvedEventResultOptions struct {
	Include     func(result any, event_result *EventResult) bool
	RaiseIfAny  bool
	RaiseIfNone bool
}

type EventHandlerErrors struct {
	EventType string
	EventID   string
	Errors    []error
}

func (e *EventHandlerErrors) Error() string {
	if e == nil || len(e.Errors) == 0 {
		return ""
	}
	if len(e.Errors) == 1 {
		return e.Errors[0].Error()
	}
	parts := make([]string, 0, len(e.Errors))
	for _, err := range e.Errors {
		if err != nil {
			parts = append(parts, err.Error())
		}
	}
	return fmt.Sprintf("Event %s#%s had %d handler error(s): %s", e.EventType, suffix(e.EventID, 4), len(e.Errors), strings.Join(parts, "; "))
}

func (e *EventHandlerErrors) Unwrap() []error {
	if e == nil {
		return nil
	}
	return e.Errors
}

type EventResultNoneError struct {
	EventType string
	EventID   string
}

func (e *EventResultNoneError) Error() string {
	if e == nil {
		return ""
	}
	return fmt.Sprintf("Expected at least one handler to return a non-null result, but none did: %s#%s", e.EventType, suffix(e.EventID, 4))
}

type BaseEventResultUpdateOptions struct {
	EventBus *EventBus
	Timeout  *float64
	EventResultUpdateOptions
}

func NewBaseEvent(event_type string, payload map[string]any) *BaseEvent {
	id := newUUIDv7String()
	if payload == nil {
		payload = map[string]any{}
	}
	// Keep cold runtime containers lazy: most history-retained events are never
	// awaited directly and never receive handler results, so allocating these
	// maps/channels up front dominates large event_history memory.
	return &BaseEvent{
		EventID: id, EventCreatedAt: monotonicDatetime(), EventType: event_type, EventVersion: "0.0.1",
		EventStatus: "pending", EventPendingBusCount: 0,
		EventExtraPayload: payload,
	}
}

func (e *BaseEvent) MarshalJSON() ([]byte, error) {
	// A live filter can read this event while the runner starts it. Capture
	// the envelope together, then release the lock before calling user codecs.
	resultType := e.eventResultTypeJSONValue()
	e.mu.Lock()
	eventPath := e.EventPath
	if eventPath == nil {
		eventPath = []string{}
	}
	entries := []jsonObjectEntry{
		{key: "event_type", value: e.EventType},
		{key: "event_version", value: e.EventVersion},
		{key: "event_timeout", value: e.EventTimeout},
		{key: "event_slow_timeout", value: e.EventSlowTimeout},
	}
	if e.EventConcurrency == "" {
		entries = append(entries, jsonObjectEntry{key: "event_concurrency", value: nil})
	} else {
		entries = append(entries, jsonObjectEntry{key: "event_concurrency", value: e.EventConcurrency})
	}
	entries = append(entries,
		jsonObjectEntry{key: "event_handler_timeout", value: e.EventHandlerTimeout},
		jsonObjectEntry{key: "event_handler_slow_timeout", value: e.EventHandlerSlowTimeout},
		jsonObjectEntry{key: "event_ttl", value: e.EventTTL},
		jsonObjectEntry{key: "event_result_ttl", value: e.EventResultTTL},
	)
	if e.EventHandlerConcurrency == "" {
		entries = append(entries, jsonObjectEntry{key: "event_handler_concurrency", value: nil})
	} else {
		entries = append(entries, jsonObjectEntry{key: "event_handler_concurrency", value: e.EventHandlerConcurrency})
	}
	if e.EventHandlerCompletion == "" {
		entries = append(entries, jsonObjectEntry{key: "event_handler_completion", value: nil})
	} else {
		entries = append(entries, jsonObjectEntry{key: "event_handler_completion", value: e.EventHandlerCompletion})
	}
	entries = append(entries,
		jsonObjectEntry{key: "event_blocks_parent_completion", value: e.EventBlocksParentCompletion},
		jsonObjectEntry{key: "event_result_type", value: resultType},
		jsonObjectEntry{key: "event_id", value: e.EventID},
		jsonObjectEntry{key: "event_path", value: eventPath},
		jsonObjectEntry{key: "event_parent_id", value: e.EventParentID},
		jsonObjectEntry{key: "event_emitted_by_handler_id", value: e.EventEmittedByHandlerID},
		jsonObjectEntry{key: "event_pending_bus_count", value: e.EventPendingBusCount},
		jsonObjectEntry{key: "event_created_at", value: e.EventCreatedAt},
		jsonObjectEntry{key: "event_status", value: e.EventStatus},
		jsonObjectEntry{key: "event_started_at", value: e.EventStartedAt},
		jsonObjectEntry{key: "event_completed_at", value: e.EventCompletedAt},
	)
	results := e.sortedEventResultsLocked()
	e.mu.Unlock()
	if len(results) > 0 {
		resultEntries := make([]jsonObjectEntry, 0, len(results))
		for _, result := range results {
			resultEntries = append(resultEntries, jsonObjectEntry{key: result.HandlerID, value: result})
		}
		resultsJSON, err := marshalOrderedObject(resultEntries)
		if err != nil {
			return nil, err
		}
		entries = append(entries, jsonObjectEntry{key: "event_results", value: json.RawMessage(resultsJSON)})
	}
	payloadKeys := make([]string, 0, len(e.EventExtraPayload))
	for key := range e.EventExtraPayload {
		payloadKeys = append(payloadKeys, key)
	}
	sort.Strings(payloadKeys)
	for _, key := range payloadKeys {
		entries = append(entries, jsonObjectEntry{key: key, value: e.EventExtraPayload[key]})
	}
	return marshalOrderedObject(entries)
}

func (e *BaseEvent) UnmarshalJSON(data []byte) error {
	return e.decodeJSON(data, nil, nil, nil)
}

func (e *BaseEvent) decodeJSON(data []byte, bus *EventBus, integerFields []string, integerFieldsByID map[string][]string) error {
	// Keep results raw until the handler's return type is known. Decoding
	// through any here both builds a second result tree and rounds large
	// integers when a tidy envelope is flattened.
	var record map[string]json.RawMessage
	if err := json.Unmarshal(data, &record); err != nil {
		return err
	}
	// Keep flat wire records byte-for-byte intact unless the entire event
	// envelope is nested. User payloads may themselves contain metadata.
	if raw := record["metadata"]; len(raw) != 0 && raw[0] == '{' {
		var metadata map[string]json.RawMessage
		if err := json.Unmarshal(raw, &metadata); err != nil {
			return err
		}
		tidy := metadata["event_id"] != nil && metadata["event_type"] != nil &&
			string(metadata["event_id"]) != "null" && string(metadata["event_type"]) != "null"
		for k := range record {
			if strings.HasPrefix(k, "event_") {
				tidy = false
			}
		}
		for k := range metadata {
			if !strings.HasPrefix(k, "event_") {
				tidy = false
			}
		}
		if tidy {
			delete(record, "metadata")
			for k, v := range metadata {
				record[k] = v
			}
			data = raw
		}
	}
	if _, ok := record["event_extra_payload"]; ok {
		return errors.New("event jsons must be flat; event_extra_payload is runtime-only and must not appear on the wire")
	}
	type meta struct {
		EventID                     string                      `json:"event_id"`
		EventCreatedAt              string                      `json:"event_created_at"`
		EventType                   string                      `json:"event_type"`
		EventVersion                string                      `json:"event_version"`
		EventTimeout                *float64                    `json:"event_timeout"`
		EventSlowTimeout            *float64                    `json:"event_slow_timeout,omitempty"`
		EventHandlerTimeout         *float64                    `json:"event_handler_timeout,omitempty"`
		EventHandlerSlowTimeout     *float64                    `json:"event_handler_slow_timeout,omitempty"`
		EventTTL                    *float64                    `json:"event_ttl,omitempty"`
		EventResultTTL              *float64                    `json:"event_result_ttl,omitempty"`
		EventParentID               *string                     `json:"event_parent_id,omitempty"`
		EventPath                   []string                    `json:"event_path,omitempty"`
		EventResultType             json.RawMessage             `json:"event_result_type,omitempty"`
		EventEmittedByHandlerID     *string                     `json:"event_emitted_by_handler_id,omitempty"`
		EventPendingBusCount        int                         `json:"event_pending_bus_count"`
		EventStatus                 string                      `json:"event_status"`
		EventStartedAt              *string                     `json:"event_started_at,omitempty"`
		EventCompletedAt            *string                     `json:"event_completed_at,omitempty"`
		EventConcurrency            EventConcurrencyMode        `json:"event_concurrency,omitempty"`
		EventHandlerConcurrency     EventHandlerConcurrencyMode `json:"event_handler_concurrency,omitempty"`
		EventHandlerCompletion      EventHandlerCompletionMode  `json:"event_handler_completion,omitempty"`
		EventBlocksParentCompletion bool                        `json:"event_blocks_parent_completion,omitempty"`
		EventResults                json.RawMessage             `json:"event_results,omitempty"`
	}
	var m meta
	if err := json.Unmarshal(data, &m); err != nil {
		return err
	}
	if err := validateOptionalSecondsAtLeastMinusOne("event_ttl", m.EventTTL); err != nil {
		return err
	}
	if err := validateOptionalSecondsAtLeastMinusOne("event_result_ttl", m.EventResultTTL); err != nil {
		return err
	}
	if err := validateOptionalSecondsNonNegative("event_timeout", m.EventTimeout); err != nil {
		return err
	}
	if err := validateOptionalSecondsNonNegative("event_slow_timeout", m.EventSlowTimeout); err != nil {
		return err
	}
	if err := validateOptionalSecondsNonNegative("event_handler_timeout", m.EventHandlerTimeout); err != nil {
		return err
	}
	if err := validateOptionalSecondsNonNegative("event_handler_slow_timeout", m.EventHandlerSlowTimeout); err != nil {
		return err
	}
	e.EventID = m.EventID
	e.EventCreatedAt = m.EventCreatedAt
	e.EventType = m.EventType
	e.EventVersion = m.EventVersion
	e.EventTimeout = m.EventTimeout
	e.EventSlowTimeout = m.EventSlowTimeout
	e.EventHandlerTimeout = m.EventHandlerTimeout
	e.EventHandlerSlowTimeout = m.EventHandlerSlowTimeout
	e.EventTTL = m.EventTTL
	e.EventResultTTL = m.EventResultTTL
	e.EventParentID = m.EventParentID
	e.EventPath = m.EventPath
	if len(m.EventResultType) > 0 && string(m.EventResultType) != "null" {
		var resultType any
		if err := json.Unmarshal(m.EventResultType, &resultType); err != nil {
			return err
		}
		e.EventResultType = normalizeEventResultTypeSchema(resultType)
	} else {
		e.EventResultType = nil
	}
	e.EventEmittedByHandlerID = m.EventEmittedByHandlerID
	e.EventPendingBusCount = m.EventPendingBusCount
	e.EventStatus = m.EventStatus
	e.EventStartedAt = m.EventStartedAt
	e.EventCompletedAt = m.EventCompletedAt
	e.EventConcurrency = m.EventConcurrency
	e.EventHandlerConcurrency = m.EventHandlerConcurrency
	e.EventHandlerCompletion = m.EventHandlerCompletion
	e.EventBlocksParentCompletion = m.EventBlocksParentCompletion
	e.EventExtraPayload = map[string]any{}
	if integerFieldsByID != nil {
		integerFields = integerFieldsByID[e.EventID]
	}
	// Consume tagged fields once. Searching the list for every key is
	// quadratic on wide payloads, while most events have no tags at all.
	for _, key := range integerFields {
		raw, ok := record[key]
		if !ok || isEventMetadataKey(key) {
			continue
		}
		var value int
		if json.Unmarshal(raw, &value) == nil {
			e.EventExtraPayload[key] = value
			delete(record, key)
		}
	}
	for key, raw := range record {
		if isEventMetadataKey(key) {
			continue
		}
		var value any
		if err := json.Unmarshal(raw, &value); err != nil {
			return err
		}
		e.EventExtraPayload[key] = value
	}
	e.EventResults = map[string]*EventResult{}
	e.eventResultOrder = []string{}
	if len(m.EventResults) > 0 && string(m.EventResults) != "null" {
		if keyedResults, ok, err := orderedJSONRawObjectEntries(m.EventResults); err != nil {
			return err
		} else if ok {
			for _, entry := range keyedResults {
				result := &EventResult{}
				if err := result.decodeJSON(entry.raw, bus); err != nil {
					return err
				}
				if result.HandlerID == "" {
					result.HandlerID = entry.key
				}
				e.storeEventResultLocked(result.HandlerID, result)
			}
		} else {
			var resultList []json.RawMessage
			if err := json.Unmarshal(m.EventResults, &resultList); err != nil {
				return err
			}
			for _, raw_result := range resultList {
				result := &EventResult{}
				if err := result.decodeJSON(raw_result, bus); err != nil {
					return err
				}
				e.storeEventResultLocked(result.HandlerID, result)
			}
		}
	}
	if e.done_ch == nil {
		e.done_ch = make(chan struct{})
	}
	if e.EventStatus == "completed" {
		e.signalCompleted()
	}
	return nil
}

func isEventMetadataKey(key string) bool {
	// Payload fields can also start with event_. Match only the defined
	// metadata keys, without allocating a lookup table per decoded event.
	switch key {
	case "event_id", "event_created_at", "event_type", "event_version",
		"event_timeout", "event_slow_timeout", "event_handler_timeout", "event_handler_slow_timeout",
		"event_ttl", "event_result_ttl", "event_parent_id", "event_path", "event_result_type",
		"event_emitted_by_handler_id", "event_pending_bus_count", "event_status", "event_started_at",
		"event_completed_at", "event_concurrency", "event_handler_concurrency", "event_handler_completion",
		"event_blocks_parent_completion", "event_results":
		return true
	}
	return false
}

func (e *BaseEvent) ToJSON() ([]byte, error) { return json.Marshal(e) }

func (e *BaseEvent) ToJSONWithMode(mode EventJSONMode) ([]byte, error) {
	switch mode {
	case EventJSONModeFlat:
		return json.Marshal(e)
	case EventJSONModeData:
		payload, err := e.EventPayload()
		if err != nil {
			return nil, err
		}
		return json.Marshal(payload)
	case EventJSONModeMetadata:
		metadata, err := e.EventMetadata()
		if err != nil {
			return nil, err
		}
		return json.Marshal(metadata)
	case EventJSONModeTidy:
		tidy, err := e.EventTidy()
		if err != nil {
			return nil, err
		}
		return json.Marshal(tidy)
	default:
		return nil, fmt.Errorf("unsupported event json mode: %q", mode)
	}
}

func (e *BaseEvent) EventFlat() (map[string]any, error) {
	data, err := json.Marshal(e)
	if err != nil {
		return nil, err
	}
	var flat map[string]any
	if err := json.Unmarshal(data, &flat); err != nil {
		return nil, err
	}
	return flat, nil
}

func (e *BaseEvent) EventPayload() (map[string]any, error) {
	payload := make(map[string]any, len(e.EventExtraPayload))
	for key, value := range e.EventExtraPayload {
		if strings.HasPrefix(key, "event_") {
			continue
		}
		payload[key] = value
	}
	return payload, nil
}

func (e *BaseEvent) EventMetadata() (map[string]any, error) {
	flat, err := e.EventFlat()
	if err != nil {
		return nil, err
	}
	metadata := make(map[string]any)
	for key, value := range flat {
		if strings.HasPrefix(key, "event_") {
			metadata[key] = value
		}
	}
	return metadata, nil
}

func (e *BaseEvent) EventTidy() (map[string]any, error) {
	payload, err := e.EventPayload()
	if err != nil {
		return nil, err
	}
	if _, ok := payload["metadata"]; ok {
		return nil, errors.New(`EventTidy cannot nest event metadata because payload already contains "metadata"`)
	}
	metadata, err := e.EventMetadata()
	if err != nil {
		return nil, err
	}
	payload["metadata"] = metadata
	return payload, nil
}

func BaseEventFromJSON(data []byte) (*BaseEvent, error) {
	var event BaseEvent
	if err := json.Unmarshal(data, &event); err != nil {
		return nil, err
	}
	if event.EventID == "" {
		return nil, errors.New("event_id required")
	}
	if event.done_ch == nil {
		event.done_ch = make(chan struct{})
	}
	if event.EventResults == nil {
		event.EventResults = map[string]*EventResult{}
	}
	return &event, nil
}

func (e *BaseEvent) EventReset(options ...EventResetOptions) (*BaseEvent, error) {
	data, err := e.ToJSON()
	if err != nil {
		return nil, err
	}
	fresh, err := BaseEventFromJSON(data)
	if err != nil {
		return nil, err
	}
	resetOptions := EventResetOptions{}
	if len(options) > 0 {
		resetOptions = options[0]
	}
	resetBaseEventForDispatch(fresh, resetOptions)
	return fresh, nil
}

func resetOption(value *bool) bool {
	if value == nil {
		return true
	}
	return *value
}

func resetBaseEventForDispatch(event *BaseEvent, options EventResetOptions) {
	// Bridges and EventReset share this lifecycle reset path so redispatch semantics stay aligned.
	if resetOption(options.IDs) {
		event.EventID = newUUIDv7String()
		event.EventPath = []string{}
		event.EventParentID = nil
		event.EventEmittedByHandlerID = nil
		event.EventBlocksParentCompletion = false
	}
	if resetOption(options.Status) {
		event.EventStatus = "pending"
		event.EventCompletedAt = nil
	}
	if resetOption(options.Timestamps) {
		event.EventStartedAt = nil
		event.EventCompletedAt = nil
	}
	if resetOption(options.Results) {
		event.EventResults = map[string]*EventResult{}
		event.eventResultOrder = nil
	} else if resetOption(options.IDs) {
		for _, result := range event.EventResults {
			result.EventID = event.EventID
			result.Event = event
		}
	}
	event.EventPendingBusCount = 0
	event.Bus = nil
	event.eventBuses = 0
	event.delivery = nil
	event.deliveryErr = nil
	event.dispatchCtx = nil
	event.done_ch = make(chan struct{})
	event.resultReady.Store(nil)
	event.done_once = sync.Once{}
}

func (e *BaseEvent) EventResultUpdate(handler *EventHandler, options *BaseEventResultUpdateOptions) *EventResult {
	if handler == nil {
		return nil
	}
	if options == nil {
		options = &BaseEventResultUpdateOptions{}
	}
	e.mu.Lock()
	if e.EventResults == nil {
		e.EventResults = map[string]*EventResult{}
	}

	result := e.EventResults[handler.ID]
	if result == nil {
		status := options.Status
		if status == "" {
			status = EventResultPending
		}
		result = NewEventResult(e, handler)
		result.Status = status
		if options.Timeout != nil {
			result.HandlerTimeout = options.Timeout
		}
		e.storeEventResultLocked(handler.ID, result)
	}
	e.mu.Unlock()

	result.mu.Lock()
	result.Event = e
	result.Handler = handler
	result.HandlerID = handler.ID
	result.HandlerName = handler.HandlerName
	result.HandlerFilePath = handler.HandlerFilePath
	result.HandlerSlowTimeout = handler.HandlerSlowTimeout
	result.HandlerRegisteredAt = handler.HandlerRegisteredAt
	result.HandlerEventPattern = handler.EventPattern
	result.EventBusName = handler.EventBusName
	result.EventBusID = handler.EventBusID
	if options.Timeout != nil {
		result.HandlerTimeout = options.Timeout
	} else {
		result.HandlerTimeout = handler.HandlerTimeout
	}
	result.mu.Unlock()

	result.Update(&options.EventResultUpdateOptions)
	if result.Status == EventResultStarted && result.StartedAt != nil {
		e.EventStatus = "started"
		if e.EventStartedAt == nil {
			e.EventStartedAt = result.StartedAt
		}
	}
	if result.Status == EventResultPending || result.Status == EventResultStarted {
		e.EventCompletedAt = nil
	}
	if options.EventBus != nil {
		e.Bus = options.EventBus
	}
	return result
}

func (e *BaseEvent) eventResultTypeJSONValue() any {
	if e.EventResultType == nil {
		return nil
	}
	return normalizeEventResultTypeSchema(e.EventResultType)
}

func normalizeEventResultTypeSchema(value any) any {
	normalized := jsonschema.NormalizeJSONSchema(normalizeJSONValue(value))
	schema, ok := normalized.(map[string]any)
	if !ok {
		return normalized
	}
	out := make(map[string]any, len(schema)+1)
	for key, entry := range schema {
		out[key] = entry
	}
	if _, ok := out["$schema"]; !ok {
		out["$schema"] = jsonSchemaDraft202012
	}
	return out
}

func (e *BaseEvent) markStarted() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.EventCompletedAt != nil {
		return
	}
	if e.EventStatus == "pending" {
		e.EventStatus = "started"
		now := monotonicDatetime()
		e.EventStartedAt = &now
	}
}

func (e *BaseEvent) markCompleted() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.EventStatus = "completed"
	if e.EventCompletedAt == nil {
		now := monotonicDatetime()
		e.EventCompletedAt = &now
	}
	if e.EventStartedAt == nil {
		e.EventStartedAt = e.EventCompletedAt
	}
}

func (e *BaseEvent) signalCompleted() {
	doneCh := e.doneChan()
	e.done_once.Do(func() { close(doneCh) })
}

func (e *BaseEvent) shouldSkipHandlerExecution() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.shouldSkipHandlerExecutionLocked()
}

func (e *BaseEvent) shouldSkipHandlerExecutionLocked() bool {
	return dispatchCall("abxbus_should_skip_handler_execution", flag(e.EventStatus == "completed"), flag(e.EventCompletedAt != nil)) != 0
}

func (e *BaseEvent) doneChan() chan struct{} {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.done_ch == nil {
		e.done_ch = make(chan struct{})
	}
	return e.done_ch
}

func (e *BaseEvent) status() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.EventStatus
}

func (e *BaseEvent) isUnattachedPendingEvent() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.EventStatus != "completed" && e.Bus == nil
}

func (e *BaseEvent) activeOperationContext() context.Context {
	e.mu.Lock()
	bus := e.Bus
	forwarded := len(e.EventPath) > 1
	e.mu.Unlock()
	// A forwarded handler temporarily binds Event.Bus to its own bus.
	// Ask Rust which handler is actually calling Now, before a timeout
	// or first-result wait moves dispatch onto another goroutine.
	if forwarded {
		caller := uint64(uint32(dispatchCall("abxbus_handler_manager", currentGoroutineID())))
		if candidate := busByRegistration(caller); candidate != nil {
			bus = candidate
		}
	}
	if bus != nil {
		if ctx := bus.locks.currentHandler().handler; ctx != nil {
			return ctx
		}
	}
	return context.Background()
}

func (e *BaseEvent) Wait(options ...*EventWaitOptions) (*BaseEvent, error) {
	return e.waitWithContext(e.activeOperationContext(), options...)
}

func (e *BaseEvent) waitWithContext(ctx context.Context, options ...*EventWaitOptions) (*BaseEvent, error) {
	if e.isUnattachedPendingEvent() {
		return nil, errors.New("event has no bus attached")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	opts := EventWaitOptions{}
	if len(options) > 0 && options[0] != nil {
		opts = *options[0]
	}
	if opts.Timeout != nil && *opts.Timeout < 0 {
		return nil, errors.New("timeout must be >= 0 or nil")
	}
	if opts.Timeout != nil && *opts.Timeout > 0 {
		ctx2, cancel := context.WithTimeout(ctx, time.Duration(*opts.Timeout*float64(time.Second)))
		defer cancel()
		ctx = ctx2
	}
	e.mu.Lock()
	bus, completed := e.Bus, e.EventStatus == "completed"
	delivery := e.delivery
	e.mu.Unlock()
	// Only the emitter already has a completion subscription. A peer's
	// history snapshot and first-result waits need their own delivery.
	if !completed && bus != nil && bus.session != nil && (delivery == nil || opts.FirstResult || opts.Timeout != nil) {
		return bus.session.wait(e, false, opts)
	}
	if opts.FirstResult {
		if err := e.waitForFirstResultOrCompletion(ctx); err != nil {
			return nil, err
		}
		return e, nil
	}
	if completed {
		e.signalCompleted()
		return e, nil
	}
	if delivery == nil {
		delivery = e.doneChan()
	}
	select {
	case <-delivery:
		e.mu.Lock()
		err := e.deliveryErr
		e.mu.Unlock()
		if err != nil {
			return nil, err
		}
		return e, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (e *BaseEvent) Now(options ...*EventWaitOptions) (*BaseEvent, error) {
	return e.nowWithContext(e.activeOperationContext(), options...)
}

func (e *BaseEvent) nowWithContext(ctx context.Context, options ...*EventWaitOptions) (*BaseEvent, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	processCtx := ctx
	opts := EventWaitOptions{}
	if len(options) > 0 && options[0] != nil {
		opts = *options[0]
	}
	if opts.Timeout != nil && *opts.Timeout < 0 {
		return nil, errors.New("timeout must be >= 0 or nil")
	}
	if opts.Timeout != nil && *opts.Timeout > 0 {
		ctx2, cancel := context.WithTimeout(ctx, time.Duration(*opts.Timeout*float64(time.Second)))
		defer cancel()
		ctx = ctx2
	}
	if e.status() == "completed" {
		return e.waitWithContext(ctx)
	}
	e.mu.Lock()
	bus := e.Bus
	e.mu.Unlock()
	if bus == nil {
		return nil, errors.New("event has no bus attached")
	}
	if bus.session != nil {
		return bus.session.wait(e, true, opts)
	}
	// A forwarding target can temporarily own Event.Bus. Only the actual
	// calling handler may reenter its own bus's serial lock.
	if active, ok := ctx.Value(handlerExecutionContextKey{}).(handlerExecutionContext); ok {
		e.markBlocksParentCompletionIfAwaitedFromEmittingHandler(active.result)
		bus = active.bus
	}
	if opts.FirstResult {
		errCh := make(chan error, 1)
		go func() {
			_, err := bus.processEventImmediatelyAcrossBuses(processCtx, e)
			errCh <- err
		}()
		if err := e.waitForFirstResultOrCompletion(ctx); err != nil {
			return nil, err
		}
		if e.hasValidResult(nil) {
			return e, nil
		}
		if err := <-errCh; err != nil {
			return nil, err
		}
		return e, nil
	}
	if opts.Timeout != nil && *opts.Timeout > 0 {
		errCh := make(chan error, 1)
		go func() {
			_, err := bus.processEventImmediatelyAcrossBuses(processCtx, e)
			errCh <- err
		}()
		select {
		case err := <-errCh:
			if err != nil {
				return nil, err
			}
			return e, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if _, err := bus.processEventImmediatelyAcrossBuses(processCtx, e); err != nil {
		return nil, err
	}
	return e, nil
}

func (e *BaseEvent) firstProcessingError() error {
	errorResults := []*EventResult{}
	for _, result := range e.sortedEventResults() {
		if result.Status == EventResultError {
			errorResults = append(errorResults, result)
		}
	}
	if len(errorResults) == 0 {
		return nil
	}
	sort.SliceStable(errorResults, func(i, j int) bool {
		left := errorResults[i].CompletedAt
		right := errorResults[j].CompletedAt
		if left == nil && right == nil {
			return eventResultRegistrationLess(errorResults[i], errorResults[j])
		}
		if left == nil {
			return false
		}
		if right == nil {
			return true
		}
		if *left == *right {
			return eventResultRegistrationLess(errorResults[i], errorResults[j])
		}
		return *left < *right
	})
	return errors.New(toErrorString(errorResults[0].Error))
}

func (e *BaseEvent) Emit(input any) *BaseEvent {
	return e.EmitWithContext(nil, input)
}

func (e *BaseEvent) EmitWithContext(ctx context.Context, input any) *BaseEvent {
	event, err := baseEventFromAny(input)
	if err != nil {
		panic(err)
	}
	e.mu.Lock()
	bus := e.Bus
	e.mu.Unlock()
	if bus == nil {
		return event
	}
	if event.EventID != e.EventID {
		if event.EventParentID == nil {
			parentID := e.EventID
			event.EventParentID = &parentID
		}
		current := bus.locks.currentHandler()
		if active := current.result; active != nil && active.EventID == e.EventID {
			if activeCtx := current.handler; activeCtx != nil && activeCtx.Err() != nil {
				return event
			}
			if bus.session == nil {
				active.ensureQueueJumpPause(current.handler, bus, event)
			}
			if event.EventEmittedByHandlerID == nil {
				handlerID := active.HandlerID
				event.EventEmittedByHandlerID = &handlerID
			}
			active.addChild(event)
		}
	}
	return bus.EmitWithContext(ctx, event)
}

func (e *BaseEvent) markBlocksParentCompletionIfAwaitedFromEmittingHandler(active *EventResult) {
	e.mu.Lock()
	bus := e.Bus
	blocksParentCompletion := e.EventBlocksParentCompletion
	parentID := e.EventParentID
	emittedByHandlerID := e.EventEmittedByHandlerID
	e.mu.Unlock()
	if blocksParentCompletion || bus == nil || active == nil {
		return
	}
	active.mu.Lock()
	linked := slices.ContainsFunc(active.EventChildren, func(child *BaseEvent) bool { return child.EventID == e.EventID })
	active.mu.Unlock()
	if dispatchCall("abxbus_blocks_parent_completion", flag(active.EventID == e.EventID),
		flag(parentID != nil && active.EventID == *parentID),
		flag(emittedByHandlerID != nil && active.HandlerID == *emittedByHandlerID), flag(linked)) != 0 {
		e.mu.Lock()
		e.EventBlocksParentCompletion = true
		e.mu.Unlock()
	}
}

func (e *BaseEvent) EventResult(options ...*EventResultOptions) (any, error) {
	return e.eventResultWithContext(e.activeOperationContext(), options...)
}

func (e *BaseEvent) eventResultWithContext(ctx context.Context, options ...*EventResultOptions) (any, error) {
	opts := defaultEventResultOptions(options...)
	if err := e.ensureResultsReady(ctx, true); err != nil {
		return nil, err
	}
	if err := e.raiseResultErrorsIfNeeded(opts); err != nil {
		return nil, err
	}
	include := opts.Include
	if include == nil {
		include = defaultEventResultInclude
	}
	for _, result := range e.sortedEventResults() {
		_, value, _, _ := result.snapshot()
		if include(value, result) {
			return value, nil
		}
	}
	if opts.RaiseIfNone {
		return nil, &EventResultNoneError{EventType: e.EventType, EventID: e.EventID}
	}
	return nil, nil
}

func (e *BaseEvent) EventResultsList(options ...*EventResultOptions) ([]any, error) {
	return e.eventResultsListWithContext(e.activeOperationContext(), options...)
}

func (e *BaseEvent) eventResultsListWithContext(ctx context.Context, options ...*EventResultOptions) ([]any, error) {
	opts := defaultEventResultOptions(options...)
	if err := e.ensureResultsReady(ctx, false); err != nil {
		return nil, err
	}
	if err := e.raiseResultErrorsIfNeeded(opts); err != nil {
		return nil, err
	}
	include := opts.Include
	if include == nil {
		include = defaultEventResultInclude
	}
	results := e.sortedEventResults()
	out := make([]any, 0, len(results))
	for _, result := range results {
		_, value, _, _ := result.snapshot()
		if include(value, result) {
			out = append(out, value)
		}
	}
	if opts.RaiseIfNone && len(out) == 0 {
		return nil, &EventResultNoneError{EventType: e.EventType, EventID: e.EventID}
	}
	return out, nil
}

func defaultEventResultOptions(options ...*EventResultOptions) *resolvedEventResultOptions {
	opts := &resolvedEventResultOptions{RaiseIfAny: true, RaiseIfNone: false}
	if len(options) > 0 && options[0] != nil {
		provided := options[0]
		opts.Include = provided.Include
		opts.RaiseIfAny = optionalBoolOption(provided.RaiseIfAny, "RaiseIfAny", opts.RaiseIfAny)
		opts.RaiseIfNone = optionalBoolOption(provided.RaiseIfNone, "RaiseIfNone", opts.RaiseIfNone)
	}
	return opts
}

func optionalBoolOption(value any, name string, defaultValue bool) bool {
	switch typed := value.(type) {
	case nil:
		return defaultValue
	case bool:
		return typed
	default:
		panic(fmt.Errorf("%s must be a bool when provided, got %T", name, value))
	}
}

func (e *BaseEvent) ensureResultsReady(ctx context.Context, firstResult bool) error {
	e.mu.Lock()
	status, bus := e.EventStatus, e.Bus
	e.mu.Unlock()
	if status == "completed" {
		return nil
	}
	if status == "started" && bus != nil && bus.session != nil {
		// Read sibling outcomes committed since first_result without
		// waiting for unrelated handlers to complete.
		if _, err := bus.session.readEvent(e, map[string]any{"type": "get_event", "event_id": e.EventID}); err != nil {
			return err
		}
		status = e.status()
		if status == "completed" {
			return nil
		}
	}
	// Read statuses once. An event can complete between two separate
	// scans for settled and pending results.
	settled, pending := false, false
	for _, result := range e.eventResultsSnapshot() {
		state, _, _, _ := result.snapshot()
		if state == EventResultCompleted || state == EventResultError {
			settled = true
		} else {
			pending = true
		}
		if settled && pending {
			break
		}
	}
	if dispatchCall("abxbus_results_ready", flag(status == "started"), flag(firstResult), flag(settled), flag(pending)) != 0 {
		return nil
	}
	if status == "started" {
		if firstResult {
			return e.waitForFirstResultOrCompletion(ctx)
		}
		_, err := e.waitWithContext(ctx)
		return err
	}
	if firstResult {
		_, err := e.nowWithContext(ctx, &EventWaitOptions{FirstResult: true})
		return err
	}
	_, err := e.nowWithContext(ctx)
	return err
}

func (e *BaseEvent) raiseResultErrorsIfNeeded(options *resolvedEventResultOptions) error {
	if !options.RaiseIfAny {
		return nil
	}
	handlerErrs := make([]error, 0)
	for _, result := range e.sortedEventResults() {
		status, value, failure, _ := result.snapshot()
		if status == EventResultError {
			handlerErrs = append(handlerErrs, errors.New(toErrorString(failure)))
			continue
		}
		if status == EventResultCompleted {
			if err := e.validateResultValue(value); err != nil {
				handlerErrs = append(handlerErrs, err)
			}
		}
	}
	if len(handlerErrs) > 0 {
		if len(handlerErrs) == 1 {
			return handlerErrs[0]
		}
		return &EventHandlerErrors{EventType: e.EventType, EventID: e.EventID, Errors: handlerErrs}
	}
	return nil
}

func (e *BaseEvent) hasValidResult(include func(result any, event_result *EventResult) bool) bool {
	if include == nil {
		include = defaultEventResultInclude
	}
	for _, result := range e.sortedEventResults() {
		_, value, _, _ := result.snapshot()
		if include(value, result) {
			return true
		}
	}
	return false
}

func (e *BaseEvent) waitForFirstResultOrCompletion(ctx context.Context) error {
	doneCh := e.doneChan()
	for {
		// Subscribe before reading the results. A concurrent publication
		// either closes this channel or is visible to the initial scan.
		ready := e.resultReady.Load()
		if ready == nil {
			ch := make(chan struct{})
			if !e.resultReady.CompareAndSwap(nil, &ch) {
				continue
			}
			ready = &ch
		}
		if e.hasValidResult(nil) || e.status() == "completed" {
			return nil
		}
		select {
		case <-doneCh:
			return nil
		case <-*ready:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (e *BaseEvent) notifyResultReady(value any) {
	// No channel allocation or result conversion on the ordinary path.
	if value != nil && e.resultReady.Load() != nil {
		if ready := e.resultReady.Swap(nil); ready != nil {
			close(*ready)
		}
	}
}

func isBaseEventResult(result any) bool {
	// Only custom types may need MarshalJSON to reveal an event reference.
	// Do not serialize and parse every native result while scanning a list.
	var object map[string]any
	switch value := result.(type) {
	case *BaseEvent:
		return true
	case map[string]any:
		object = value
	case nil, bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, uintptr, float32, float64, string, []byte, []any:
		return false
	default:
		object, _ = normalizeJSONValue(value).(map[string]any)
	}
	_, hasEventType := object["event_type"]
	_, hasEventID := object["event_id"]
	return hasEventType && hasEventID
}

func defaultResultInclude(status EventResultStatus, result, failure any) bool {
	return dispatchCall("abxbus_default_result_include", flag(status == EventResultCompleted), flag(result != nil), flag(failure != nil), flag(isBaseEventResult(result))) != 0
}

func defaultEventResultInclude(result any, event_result *EventResult) bool {
	status, _, failure, _ := event_result.snapshot()
	return defaultResultInclude(status, result, failure)
}

func (e *BaseEvent) validateResultValue(value any) error {
	if e.EventResultType == nil || value == nil {
		return nil
	}
	if _, isEvent := value.(*BaseEvent); isEvent {
		return nil
	}
	schema, ok := jsonschema.NormalizeJSONSchema(normalizeJSONValue(e.EventResultType)).(map[string]any)
	if !ok {
		return nil
	}
	normalized := normalizeJSONValue(value)
	if err := jsonschema.Validate(schema, normalized); err != nil {
		previewBytes, _ := json.Marshal(normalized)
		preview := string(previewBytes)
		if len(preview) > 40 {
			preview = preview[:40]
		}
		return fmt.Errorf("EventHandlerResultSchemaError: Event handler return value %s... did not match event_result_type: %s", preview, err)
	}
	return nil
}

func normalizeJSONValue(value any) any {
	return jsonschema.Normalize(value)
}

func (e *BaseEvent) sortedEventResults() []*EventResult {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.sortedEventResultsLocked()
}

func (e *BaseEvent) sortedEventResultsLocked() []*EventResult {
	if len(e.EventResults) == 0 {
		return nil
	}
	eventResults := e.EventResults
	eventResultOrder := e.eventResultOrder

	results := make([]*EventResult, 0, len(eventResults))
	seen := map[string]bool{}
	appendByID := func(handlerID string) {
		if seen[handlerID] {
			return
		}
		if result := eventResults[handlerID]; result != nil {
			results = append(results, result)
			seen[handlerID] = true
		}
	}

	for _, handlerID := range eventResultOrder {
		appendByID(handlerID)
	}

	remaining := make([]*EventResult, 0, len(eventResults)-len(results))
	for handlerID, result := range eventResults {
		if !seen[handlerID] && result != nil {
			remaining = append(remaining, result)
		}
	}
	sort.SliceStable(remaining, func(i, j int) bool {
		return eventResultRegistrationLess(remaining[i], remaining[j])
	})
	results = append(results, remaining...)
	return results
}

func sortEventResultsByCompletion(results []*EventResult) {
	sort.SliceStable(results, func(i, j int) bool {
		left := results[i].CompletedAt
		right := results[j].CompletedAt
		if left == nil && right == nil {
			return eventResultRegistrationLess(results[i], results[j])
		}
		if left == nil {
			return false
		}
		if right == nil {
			return true
		}
		if *left == *right {
			return eventResultRegistrationLess(results[i], results[j])
		}
		return *left < *right
	})
}

func (e *BaseEvent) eventResultsSnapshot() []*EventResult {
	e.mu.Lock()
	defer e.mu.Unlock()
	results := make([]*EventResult, 0, len(e.EventResults))
	for _, result := range e.EventResults {
		if result != nil {
			results = append(results, result)
		}
	}
	return results
}

func (e *BaseEvent) storeEventResultLocked(handlerID string, result *EventResult) {
	// Record insertion order atomically with the map entry. An expired
	// result can leave its original position behind; sortedEventResults
	// already reads only the first occurrence of each live ID.
	if _, exists := e.EventResults[handlerID]; !exists && handlerID != "" {
		e.eventResultOrder = append(e.eventResultOrder, handlerID)
	}
	e.EventResults[handlerID] = result
}

func (e *BaseEvent) eventResultOrderSnapshot() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string{}, e.eventResultOrder...)
}

func (e *BaseEvent) rebuildEventResultOrderByMetadata() {
	results := e.eventResultsSnapshot()
	sort.SliceStable(results, func(i, j int) bool {
		return eventResultRegistrationLess(results[i], results[j])
	})
	e.mu.Lock()
	defer e.mu.Unlock()
	e.eventResultOrder = e.eventResultOrder[:0]
	for _, result := range results {
		e.eventResultOrder = append(e.eventResultOrder, result.HandlerID)
	}
}

func eventResultRegistrationLess(a, b *EventResult) bool {
	if a.HandlerRegisteredAt != b.HandlerRegisteredAt {
		return a.HandlerRegisteredAt < b.HandlerRegisteredAt
	}
	if a.StartedAt != nil && b.StartedAt != nil && *a.StartedAt != *b.StartedAt {
		return *a.StartedAt < *b.StartedAt
	}
	return a.HandlerID < b.HandlerID
}

type orderedJSONRawObjectEntry struct {
	key string
	raw json.RawMessage
}

func orderedJSONRawObjectEntries(data []byte) ([]orderedJSONRawObjectEntry, bool, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	token, err := decoder.Token()
	if err != nil {
		return nil, false, err
	}
	delim, ok := token.(json.Delim)
	if !ok || delim != '{' {
		return nil, false, nil
	}
	entries := []orderedJSONRawObjectEntry{}
	for decoder.More() {
		keyToken, err := decoder.Token()
		if err != nil {
			return nil, true, err
		}
		key, ok := keyToken.(string)
		if !ok {
			return nil, true, fmt.Errorf("expected JSON object key while decoding event_results")
		}
		var raw json.RawMessage
		if err := decoder.Decode(&raw); err != nil {
			return nil, true, err
		}
		entries = append(entries, orderedJSONRawObjectEntry{key: key, raw: raw})
	}
	endToken, err := decoder.Token()
	if err != nil {
		return nil, true, err
	}
	endDelim, ok := endToken.(json.Delim)
	if !ok || endDelim != '}' {
		return nil, true, fmt.Errorf("unterminated JSON object while decoding event_results")
	}
	return entries, true, nil
}

func toErrorString(v any) string {
	if v == nil {
		return ""
	}
	if s, ok := v.(string); ok {
		return s
	}
	if err, ok := v.(error); ok {
		return err.Error()
	}
	b, _ := json.Marshal(v)
	return string(b)
}
