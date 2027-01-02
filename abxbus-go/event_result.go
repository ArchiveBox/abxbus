package abxbus

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"sync"
	"time"
)

type EventResultStatus string

const (
	EventResultPending   EventResultStatus = "pending"
	EventResultStarted   EventResultStatus = "started"
	EventResultCompleted EventResultStatus = "completed"
	EventResultError     EventResultStatus = "error"
)

type EventResult struct {
	ID                  string            `json:"id"`
	Status              EventResultStatus `json:"status"`
	EventID             string            `json:"event_id"`
	HandlerID           string            `json:"handler_id"`
	HandlerName         string            `json:"handler_name"`
	HandlerFilePath     *string           `json:"handler_file_path,omitempty"`
	HandlerTimeout      *float64          `json:"handler_timeout,omitempty"`
	HandlerSlowTimeout  *float64          `json:"handler_slow_timeout,omitempty"`
	HandlerResultTTL    *float64          `json:"handler_result_ttl,omitempty"`
	HandlerRegisteredAt string            `json:"handler_registered_at"`
	HandlerEventPattern string            `json:"handler_event_pattern"`
	EventBusName        string            `json:"eventbus_name"`
	EventBusID          string            `json:"eventbus_id"`
	StartedAt           *string           `json:"started_at,omitempty"`
	CompletedAt         *string           `json:"completed_at,omitempty"`
	Result              any               `json:"result,omitempty"`
	Error               any               `json:"error,omitempty"`
	EventChildren       []*BaseEvent      `json:"-"`
	EventChildIDs       []string          `json:"-"`

	Event   *BaseEvent    `json:"-"`
	Handler *EventHandler `json:"-"`

	mu        sync.Mutex
	queueJump uint64
	done_ch   chan struct{}
	once      sync.Once
}

type EventResultUpdateOptions struct {
	Status    EventResultStatus
	Result    any
	Error     any
	ResultSet bool
	ErrorSet  bool
}

type eventResultJSON struct {
	ID                  string            `json:"id"`
	Status              EventResultStatus `json:"status"`
	EventID             string            `json:"event_id"`
	HandlerID           string            `json:"handler_id"`
	HandlerName         string            `json:"handler_name"`
	HandlerFilePath     *string           `json:"handler_file_path"`
	HandlerTimeout      *float64          `json:"handler_timeout"`
	HandlerSlowTimeout  *float64          `json:"handler_slow_timeout"`
	HandlerResultTTL    *float64          `json:"handler_result_ttl"`
	HandlerRegisteredAt string            `json:"handler_registered_at"`
	HandlerEventPattern string            `json:"handler_event_pattern"`
	EventBusName        string            `json:"eventbus_name"`
	EventBusID          string            `json:"eventbus_id"`
	StartedAt           *string           `json:"started_at"`
	CompletedAt         *string           `json:"completed_at"`
	Result              any               `json:"result"`
	Error               any               `json:"error"`
	EventChildren       []string          `json:"event_children"`
}

func NewEventResult(event *BaseEvent, handler *EventHandler) *EventResult {
	return &EventResult{
		ID:                  newUUIDv7String(),
		Status:              EventResultPending,
		EventID:             event.EventID,
		HandlerID:           handler.ID,
		HandlerName:         handler.HandlerName,
		HandlerFilePath:     handler.HandlerFilePath,
		HandlerTimeout:      handler.HandlerTimeout,
		HandlerSlowTimeout:  handler.HandlerSlowTimeout,
		HandlerResultTTL:    handler.HandlerResultTTL,
		HandlerRegisteredAt: handler.HandlerRegisteredAt,
		HandlerEventPattern: handler.EventPattern,
		EventBusName:        handler.EventBusName,
		EventBusID:          handler.EventBusID,
		Event:               event,
		Handler:             handler,
		done_ch:             make(chan struct{}),
	}
}

func EventResultFromJSON(data []byte) (*EventResult, error) {
	var parsed EventResult
	if err := json.Unmarshal(data, &parsed); err != nil {
		return nil, err
	}
	if parsed.done_ch == nil {
		parsed.done_ch = make(chan struct{})
	}
	if parsed.Status == EventResultCompleted || parsed.Status == EventResultError {
		parsed.once.Do(func() { close(parsed.done_ch) })
	}
	return &parsed, nil
}

var resultStatuses = [...]EventResultStatus{EventResultPending, EventResultStarted, EventResultCompleted, EventResultError}

func (r *EventResult) transition(next EventResultStatus) *string {
	epoch := monotonic_anchor.UnixNano() + time.Since(monotonic_anchor).Nanoseconds()
	wasmMemory.Lock()
	addr := lockCall("abxbus_handler_transition", uint64(slices.Index(resultStatuses[:], r.Status)), uint64(slices.Index(resultStatuses[:], next)), uint64(epoch))
	if addr == 0 {
		wasmMemory.Unlock()
		return nil
	}
	stamp := readTimestamp(addr)
	r.Status = next
	return &stamp
}

func (r *EventResult) markStarted() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	stamp := r.transition(EventResultStarted)
	if stamp == nil {
		return false
	}
	r.StartedAt = stamp
	return true
}

func (r *EventResult) markCompleted(result any) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	stamp := r.transition(EventResultCompleted)
	if stamp == nil {
		return false
	}
	r.Result = result
	r.CompletedAt = stamp
	r.once.Do(func() { close(r.done_ch) })
	if r.Event != nil {
		r.Event.notifyResultReady(result)
	}
	return true
}

func (r *EventResult) markError(err error) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.markErrorLocked(err)
}

func (r *EventResult) markErrorLocked(err error) bool {
	stamp := r.transition(EventResultError)
	if stamp == nil {
		return false
	}
	if err != nil {
		r.Error = err.Error()
	}
	r.CompletedAt = stamp
	r.once.Do(func() { close(r.done_ch) })
	return true
}

func (r *EventResult) Wait() error {
	return r.waitWithContext(context.Background())
}

func (r *EventResult) waitWithContext(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-r.done_ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *EventResult) snapshot() (status EventResultStatus, result any, err any, startedAt *string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.Status, r.Result, r.Error, r.StartedAt
}

func (r *EventResult) addChild(event *BaseEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.EventChildren = append(r.EventChildren, event)
	r.EventChildIDs = append(r.EventChildIDs, event.EventID)
}

func (r *EventResult) childEvents() []*BaseEvent {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]*BaseEvent{}, r.EventChildren...)
}

func (r *EventResult) ensureQueueJumpPause(ctx context.Context, bus *EventBus, event *BaseEvent) {
	r.mu.Lock()
	defer r.mu.Unlock()
	// A timeout may have released the result's pauses after Emit found
	// the handler. Never strand a new pause on a cancelled callback.
	if ctx.Err() == nil {
		r.queueJump = uint64(uint32(dispatchCall("abxbus_queue_jump_pause", r.queueJump, bus.locks.id, 0, eventMode(event.EventConcurrency), eventMode(bus.EventConcurrency))))
	}
}

func (r *EventResult) releaseQueueJumpPauses() {
	r.mu.Lock()
	jump := r.queueJump
	r.queueJump = 0
	r.mu.Unlock()
	releaseQueueJump(jump)
}

func (r *EventResult) MarshalJSON() ([]byte, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	childIDs := append([]string{}, r.EventChildIDs...)
	if len(childIDs) == 0 {
		for _, child := range r.EventChildren {
			childIDs = append(childIDs, child.EventID)
		}
	}
	payload := eventResultJSON{
		ID:                  r.ID,
		Status:              r.Status,
		EventID:             r.EventID,
		HandlerID:           r.HandlerID,
		HandlerName:         r.HandlerName,
		HandlerFilePath:     r.HandlerFilePath,
		HandlerTimeout:      r.HandlerTimeout,
		HandlerSlowTimeout:  r.HandlerSlowTimeout,
		HandlerResultTTL:    r.HandlerResultTTL,
		HandlerRegisteredAt: r.HandlerRegisteredAt,
		HandlerEventPattern: r.HandlerEventPattern,
		EventBusName:        r.EventBusName,
		EventBusID:          r.EventBusID,
		StartedAt:           r.StartedAt,
		CompletedAt:         r.CompletedAt,
		Result:              r.Result,
		Error:               r.Error,
		EventChildren:       childIDs,
	}
	return json.Marshal(payload)
}

// Untyped JSON numbers normally decode to float64. Keep integer metadata
// sparse so a mixed object retains both kinds without changing its payload.
func resultType(value any) any {
	switch v := value.(type) {
	case int:
		return "integer"
	case map[string]any:
		var fields map[string]any
		for key, item := range v {
			if kind := resultType(item); kind != nil {
				if fields == nil {
					fields = make(map[string]any)
				}
				fields[key] = kind
			}
		}
		if fields != nil {
			return fields
		}
	case []any:
		var items []any
		for i, item := range v {
			if kind := resultType(item); kind != nil {
				if items == nil {
					items = make([]any, len(v))
				}
				items[i] = kind
			}
		}
		if items != nil {
			return items
		}
	}
	return nil
}

func decodeResult(data json.RawMessage, kind any) (any, error) {
	switch k := kind.(type) {
	case string:
		if k == "integer" {
			var value int
			err := json.Unmarshal(data, &value)
			return value, err
		}
	case map[string]any:
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(data, &fields); err != nil {
			return nil, err
		}
		out := make(map[string]any, len(fields))
		for name, raw := range fields {
			item, err := decodeResult(raw, k[name])
			if err != nil {
				return nil, err
			}
			out[name] = item
		}
		return out, nil
	case []any:
		var items []json.RawMessage
		if err := json.Unmarshal(data, &items); err != nil {
			return nil, err
		}
		out := make([]any, len(items))
		for i, raw := range items {
			var tag any
			if i < len(k) {
				tag = k[i]
			}
			item, err := decodeResult(raw, tag)
			if err != nil {
				return nil, err
			}
			out[i] = item
		}
		return out, nil
	}
	var value any
	err := json.Unmarshal(data, &value)
	return value, err
}

func (r *EventResult) UnmarshalJSON(data []byte) error {
	return r.decodeJSON(data, nil)
}

func (r *EventResult) decodeJSON(data []byte, bus *EventBus) error {
	// Decode tagged integers directly, without rounding through float64.
	// Untyped cross-language JSON numbers retain Go's normal float64 type.
	var parsed struct {
		eventResultJSON
		ResultType any             `json:"result_type"`
		Timeout    *float64        `json:"timeout"`
		Result     json.RawMessage `json:"result"`
	}
	if err := json.Unmarshal(data, &parsed); err != nil {
		return err
	}
	if err := validateOptionalSecondsAtLeastMinusOne("handler_result_ttl", parsed.HandlerResultTTL); err != nil {
		return err
	}
	if err := validateOptionalSecondsNonNegative("handler_timeout", parsed.HandlerTimeout); err != nil {
		return err
	}
	if err := validateOptionalSecondsNonNegative("handler_slow_timeout", parsed.HandlerSlowTimeout); err != nil {
		return err
	}
	r.ID = parsed.ID
	r.Status = parsed.Status
	r.EventID = parsed.EventID
	r.HandlerID = parsed.HandlerID
	r.HandlerName = parsed.HandlerName
	r.HandlerFilePath = parsed.HandlerFilePath
	r.HandlerTimeout = parsed.HandlerTimeout
	if parsed.Timeout != nil {
		r.HandlerTimeout = parsed.Timeout
	}
	r.HandlerSlowTimeout = parsed.HandlerSlowTimeout
	r.HandlerResultTTL = parsed.HandlerResultTTL
	r.HandlerRegisteredAt = parsed.HandlerRegisteredAt
	r.HandlerEventPattern = parsed.HandlerEventPattern
	r.EventBusName = parsed.EventBusName
	r.EventBusID = parsed.EventBusID
	r.StartedAt = parsed.StartedAt
	r.CompletedAt = parsed.CompletedAt
	r.Result = nil
	var target reflect.Type
	if bus != nil && parsed.EventBusID == bus.ID {
		// Resolve the callback while the decoded result is still private.
		// Publishing it under event.mu must never reacquire the bus mutex:
		// emit and shutdown can be reading the same event under bus.mu.
		bus.mu.Lock()
		r.Handler = bus.handlers[parsed.HandlerID]
		bus.mu.Unlock()
		if r.Handler != nil && parsed.Status == EventResultCompleted {
			target = r.Handler.resultType
		}
	}
	if target != nil && len(parsed.Result) != 0 && string(parsed.Result) != "null" {
		// Converting through map[string]any first loses integer precision.
		value := reflect.New(target)
		if err := json.Unmarshal(parsed.Result, value.Interface()); err != nil {
			return err
		}
		r.Result = value.Elem().Interface()
	} else if len(parsed.Result) != 0 {
		value, err := decodeResult(parsed.Result, parsed.ResultType)
		if err != nil {
			return err
		}
		r.Result = value
	}
	r.Error = parsed.Error
	r.EventChildIDs = append([]string{}, parsed.EventChildren...)
	r.EventChildren = nil
	r.done_ch = make(chan struct{})
	r.once = sync.Once{}
	if r.Status == EventResultCompleted || r.Status == EventResultError {
		r.once.Do(func() { close(r.done_ch) })
	}
	return nil
}

func (r *EventResult) ToJSON() ([]byte, error) { return json.Marshal(r) }

func (r *EventResult) Update(options *EventResultUpdateOptions) *EventResult {
	if options == nil {
		return r
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.done_ch == nil {
		r.done_ch = make(chan struct{})
	}

	hasResult := options.ResultSet || options.Result != nil
	hasError := options.ErrorSet || options.Error != nil
	if hasResult {
		var validationErr error
		if errValue, ok := options.Result.(error); ok {
			validationErr = errValue
		} else if r.Event != nil {
			validationErr = r.Event.validateResultValue(options.Result)
		}
		if validationErr != nil {
			r.Result = nil
			r.Error = validationErr.Error()
			hasError = true
		} else {
			r.Result = options.Result
		}
	}

	if options.ErrorSet || options.Error != nil {
		r.Error = toErrorString(options.Error)
	}

	// Only field presence crosses WASM; the typed result stays in Go.
	fields := flag(hasResult) | flag(hasError)<<1 | flag(r.StartedAt != nil)<<2 | flag(r.CompletedAt != nil)<<3
	next := dispatchCall("abxbus_update_result", uint64(slices.Index(resultStatuses[:], r.Status)), uint64(slices.Index(resultStatuses[:], options.Status)), fields)
	r.Status = resultStatuses[next&3]
	if next&4 != 0 {
		now := monotonicDatetime()
		r.StartedAt = &now
	}
	if next&8 != 0 {
		now := monotonicDatetime()
		r.CompletedAt = &now
		r.once.Do(func() { close(r.done_ch) })
	}
	if r.Status == EventResultCompleted && r.Event != nil {
		r.Event.notifyResultReady(r.Result)
	}
	return r
}

func (r *EventResult) interrupt(reason string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	// Keep the native result locked across the decision and publication.
	// A pending handler can start between a snapshot and a later markError.
	switch dispatchCall("abxbus_interrupt_handler", uint64(slices.Index(resultStatuses[:], r.Status))) {
	case 1:
		return r.markErrorLocked(&EventHandlerCancelledError{Message: "Cancelled pending handler due to " + reason})
	case 2:
		return r.markErrorLocked(&EventHandlerAbortedError{Message: "Aborted running handler due to " + reason})
	default:
		return false
	}
}
