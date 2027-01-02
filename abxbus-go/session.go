package abxbus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unsafe"
	"weak"
)

type session struct {
	bus        *EventBus
	handle     string
	client     uintptr
	request    func(uintptr, string, uintptr, uintptr)
	callback   uintptr
	length     func(*byte) uintptr
	release    func(*byte)
	ctx        context.Context
	cancel     context.CancelFunc
	deliveries atomic.Int64
}

type eventTtl struct {
	EventTTL         *float64           `json:"event_ttl"`
	EventResultTTL   *float64           `json:"event_result_ttl"`
	HandlerResultTTL map[string]float64 `json:"handler_result_ttl"`
}

type coreReply struct {
	Status                  string              `json:"status"`
	Size                    int                 `json:"size"`
	MaxHistorySize          *int                `json:"max_history_size"`
	MaxHistoryDrop          bool                `json:"max_history_drop"`
	DispatchContext         string              `json:"dispatch_context"`
	EventTTL                *float64            `json:"event_ttl"`
	EventResultTTL          *float64            `json:"event_result_ttl"`
	Retained                map[string]eventTtl `json:"retained"`
	Type                    string              `json:"type"`
	BusID                   string              `json:"bus_id"`
	HandlerID               string              `json:"handler_id"`
	InvocationID            uint64              `json:"invocation_id"`
	EventPath               []string            `json:"event_path"`
	EventPendingBusCount    int                 `json:"event_pending_bus_count"`
	EventParentID           *string             `json:"event_parent_id"`
	EventEmittedByHandlerID *string             `json:"event_emitted_by_handler_id"`
	Event                   *BaseEvent          `json:"event"`
	Events                  []*BaseEvent        `json:"events"`
	EventIDs                []string            `json:"event_ids"`
	Handle                  string              `json:"handle"`
	Handles                 []string            `json:"handles"`
	PrunedResults           map[string]struct {
		HandlerIDs    []string            `json:"handler_ids"`
		EventChildren map[string][]string `json:"event_children"`
	} `json:"pruned_results"`
	IntegerFields     []string            `json:"integer_fields"`
	IntegerFieldsByID map[string][]string `json:"integer_fields_by_id"`
	Idle              bool                `json:"idle"`
	Message           string              `json:"message"`
	Error             string              `json:"error"`
}

var replies sync.Map
var nextReply atomic.Uintptr

// Preserve pointer identity across sessions in this process. Only Rust
// can return a live handle: this table has no event IDs, ordering, history
// membership or owned references, and cannot answer a lookup by itself.
var eventHandles sync.Map

func bindEvent(handle string, event *BaseEvent) {
	eventHandles.Store(handle, weak.Make(event))
	runtime.AddCleanup(event, func(key string) { eventHandles.Delete(key) }, handle)
}

func (s *session) call(operation map[string]any) (coreReply, error) {
	defer runtime.KeepAlive(s)
	var reply coreReply
	if event, ok := operation["event"].(*BaseEvent); ok {
		// Keep native int fields distinct from untyped JSON numbers. The
		// schema and public payload remain identical for other runtimes.
		var fields []string
		for name, value := range event.EventExtraPayload {
			if _, ok := value.(int); ok {
				fields = append(fields, name)
			}
		}
		if len(fields) != 0 {
			operation["integer_fields"] = fields
		}
	}
	msg, err := json.Marshal(operation)
	if err != nil {
		return reply, err
	}
	// An immediately available reply may arrive before request returns.
	// Park only the goroutine for a pending wait, not an OS thread.
	ready := make(chan *byte, 1)
	token := nextReply.Add(1)
	replies.Store(token, ready)
	s.request(s.client, string(msg), token, s.callback)
	ptr := <-ready
	if ptr == nil {
		return reply, errors.New("abxbus_request_async failed")
	}
	defer s.release(ptr)
	// The borrowed bytes live only until release. JSON decoding copies
	// the fields retained by native events and handlers.
	data := unsafe.Slice(ptr, s.length(ptr))
	// Decode event payloads with the receiving bus's handler signatures.
	// Keep the public JSON decoder independent of any global registry.
	wire := struct {
		*coreReply
		Event  json.RawMessage   `json:"event"`
		Events []json.RawMessage `json:"events"`
	}{coreReply: &reply}
	if err := json.Unmarshal(data, &wire); err != nil {
		return reply, err
	}
	if reply.Type == "error" {
		return reply, errors.New(reply.Message)
	}
	// Native Go handlers expose errors as strings. Decode the shared error
	// object only at this boundary, leaving public JSON round trips alone.
	if len(wire.Event) != 0 && string(wire.Event) != "null" {
		reply.Event = &BaseEvent{}
		if err := reply.Event.decodeJSON(wire.Event, s.bus); err != nil {
			return reply, err
		}
		reply.Event.decodeErrors()
		if err := reply.Event.restoreIntegers(wire.Event, reply.IntegerFields); err != nil {
			return reply, err
		}
	}
	for _, raw := range wire.Events {
		event := &BaseEvent{}
		if err := event.decodeJSON(raw, s.bus); err != nil {
			return reply, err
		}
		event.decodeErrors()
		if err := event.restoreIntegers(raw, reply.IntegerFieldsByID[event.EventID]); err != nil {
			return reply, err
		}
		reply.Events = append(reply.Events, event)
	}
	for handle, removed := range reply.PrunedResults {
		if ref, ok := eventHandles.Load(handle); ok {
			if event := ref.(weak.Pointer[BaseEvent]).Value(); event != nil {
				event.mu.Lock()
				for _, id := range removed.HandlerIDs {
					delete(event.EventResults, id)
				}
				for id, children := range removed.EventChildren {
					if result := event.EventResults[id]; result != nil {
						expired := make(map[string]bool, len(children))
						for _, child := range children {
							expired[child] = true
						}
						result.mu.Lock()
						result.EventChildren = slices.DeleteFunc(result.EventChildren, func(child *BaseEvent) bool { return expired[child.EventID] })
						result.EventChildIDs = slices.DeleteFunc(result.EventChildIDs, func(id string) bool { return expired[id] })
						result.mu.Unlock()
					}
				}
				event.mu.Unlock()
			}
		}
	}
	return reply, nil
}

func (event *BaseEvent) restoreIntegers(data json.RawMessage, keys []string) error {
	if len(keys) == 0 {
		return nil
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	for _, key := range keys {
		var value int
		if _, ok := event.EventExtraPayload[key]; ok && json.Unmarshal(raw[key], &value) == nil {
			event.EventExtraPayload[key] = value
		}
	}
	return nil
}

func (event *BaseEvent) decodeErrors() {
	for _, result := range event.EventResults {
		if detail, ok := result.Error.(map[string]any); ok {
			if message, ok := detail["message"].(string); ok {
				if detail["type"] == "EventHandlerAbortedError" && message == "timeout" {
					message = "Aborted running handler due to event timeout"
				}
				if detail["type"] == "EventHandlerResultSchemaError" {
					message = "EventHandlerResultSchemaError: " + message
				}
				if detail["type"] == "EventHandlerTimeoutError" && message == "timeout" && result.HandlerTimeout != nil {
					message = fmt.Sprintf("%s.on(%s, %s) timed out after %.3fs", result.EventBusName, event.EventType, result.HandlerName, *result.HandlerTimeout)
				}
				result.Error = message
			}
		}
	}
}

func (s *session) must(operation map[string]any) coreReply {
	reply, err := s.call(operation)
	if err != nil {
		panic(err)
	}
	return reply
}

func connectSession(bus *EventBus, path, id string) *session {
	s := openSession(path)
	s.bus = bus
	s.ctx, s.cancel = context.WithCancel(context.Background())
	options := map[string]any{
		"max_history_size": bus.EventHistory.MaxHistorySize, "max_history_drop": bus.EventHistory.MaxHistoryDrop,
		"event_concurrency": bus.EventConcurrency, "event_timeout": bus.EventTimeout,
		"event_slow_timeout": bus.EventSlowTimeout, "event_ttl": bus.EventTTL, "event_result_ttl": bus.EventResultTTL,
		"event_handler_concurrency": bus.EventHandlerConcurrency, "event_handler_completion": bus.EventHandlerCompletion,
		"event_handler_slow_timeout": bus.EventHandlerSlowTimeout, "event_handler_detect_file_paths": bus.EventHandlerDetectFilePaths,
	}
	if id != "" {
		options["id"] = id
	}
	reply := s.must(map[string]any{"type": "register_bus", "name": bus.Name, "options": options, "include_result_metadata": true, "process_id": os.Getpid()})
	bus.ID, s.handle = reply.BusID, reply.Handle
	if len(bus.middlewares) != 0 {
		s.must(map[string]any{"type": "subscribe_middleware", "bus_id": bus.ID})
	}
	return s
}

func (s *session) register(h *EventHandler) error {
	_, err := s.call(map[string]any{"type": "register_handler", "bus_id": h.EventBusID, "handler_name": h.HandlerName, "event_pattern": h.EventPattern,
		"options": map[string]any{"id": h.ID, "handler_file_path": h.HandlerFilePath, "handler_registered_at": h.HandlerRegisteredAt,
			"handler_timeout": h.HandlerTimeout, "handler_slow_timeout": h.HandlerSlowTimeout, "handler_result_ttl": h.HandlerResultTTL}})
	return err
}

func (s *session) listen(bus *EventBus) {
	var calls sync.Map
	for {
		call, err := s.call(map[string]any{"type": "wait_invocation"})
		if err != nil {
			s.cancel()
			return
		}
		if call.Type == "slow_warning" {
			SlowWarningLogger("[abxbus] " + call.Message)
			continue
		}
		if call.Type == "middleware" {
			// The same receiver may need to deliver a nested emit before
			// the middleware can return. Rust orders the acknowledgements.
			go s.middleware(bus, call)
			continue
		}
		if call.Type == "cancel_handler" {
			if interrupt, ok := calls.LoadAndDelete(call.InvocationID); ok {
				interrupt.(func(string))(call.Error)
			}
			continue
		}
		bus.mu.Lock()
		handler := bus.handlers[call.HandlerID]
		bus.mu.Unlock()
		// Rust controls concurrency and order. A handler may itself need
		// a second callback on this connection before it can return.
		ctx, cancel := context.WithCancel(s.ctx)
		result := call.Event.EventResults[call.HandlerID]
		calls.Store(call.InvocationID, func(reason string) {
			if reason == "EventHandlerAbortedError: Aborted: first result resolved" {
				reason = "Aborted running handler due to first-completion mode"
			}
			result.markError(errors.New(reason))
			cancel()
		})
		go func() {
			defer calls.Delete(call.InvocationID)
			defer cancel()
			s.invoke(ctx, bus, handler, call)
		}()
	}
}

func (s *session) middleware(bus *EventBus, call coreReply) {
	defer func() {
		if _, err := s.call(map[string]any{"type": "middleware_complete", "invocation_id": call.InvocationID}); err != nil && s.ctx.Err() == nil {
			SlowWarningLogger(err.Error())
		}
	}()
	event := call.Event
	event.Bus = bus
	if call.HandlerID == "" {
		bus.notifyEventChange(event, call.Status)
	} else {
		result := event.EventResults[call.HandlerID]
		result.Event = event
		bus.notifyEventResultChange(event, result, call.Status)
	}
}

func (s *session) invoke(ctx context.Context, bus *EventBus, h *EventHandler, call coreReply) {
	var value any
	err := errors.New("unknown handler")
	if h != nil {
		event := call.Event
		event.Bus = bus
		event.invocationID = call.InvocationID
		result := event.EventResults[call.HandlerID]
		result.Event, result.Handler = event, h
		if call.DispatchContext != "" {
			if ref, ok := eventHandles.Load(call.DispatchContext); ok {
				if owner := ref.(weak.Pointer[BaseEvent]).Value(); owner != nil {
					owner.mu.Lock()
					event.dispatchCtx = owner.dispatchCtx
					// Flat event JSON cannot distinguish nil from an empty
					// map. Preserve the emitter's representation when known.
					if owner.EventExtraPayload == nil && len(event.EventExtraPayload) == 0 {
						event.EventExtraPayload = nil
					}
					// A late delivery must never undo a terminal snapshot.
					if owner.EventStatus != "completed" {
						owner.EventStatus = event.EventStatus
						owner.EventStartedAt = event.EventStartedAt
						if owner.EventResults == nil {
							owner.EventResults = make(map[string]*EventResult)
						}
						for _, id := range event.eventResultOrder {
							if id == call.HandlerID || owner.EventResults[id] == nil {
								owner.storeEventResultLocked(id, event.EventResults[id])
							}
						}
					}
					owner.mu.Unlock()
					ctx = mergeHandlerContext(ctx, event.dispatchCtx)
				}
			}
		}
		ctx = context.WithValue(ctx, handlerExecutionContextKey{}, handlerExecutionContext{bus, result})
		err = bus.locks.runWithHandlerDispatchContext(result, ctx, func() error {
			var handlerErr error
			value, handlerErr = h.Handle(ctx, event)
			return handlerErr
		})
		if err == nil {
			err = event.validateResultValue(value)
		}
	}
	if ctx.Err() != nil {
		return
	}
	outcome := map[string]any{"status": "completed", "result": value}
	if kind := resultType(value); kind != nil {
		outcome["result_type"] = kind
	}
	if err != nil {
		outcome = map[string]any{"status": "error", "error": err.Error()}
	}
	_, err = s.call(map[string]any{"type": "handler_outcome", "invocation_id": call.InvocationID, "outcome": outcome})
	if err != nil && err.Error() != "stale invocation" && s.ctx.Err() == nil {
		SlowWarningLogger(err.Error())
	}
}

func sameOption[T comparable](a, b *T) bool {
	return a == b || a != nil && b != nil && *a == *b
}

func (s *session) retrackTTL(bus *EventBus) {
	// Only the core knows which completed events still participate in
	// trimming. Public fields can be changed or cleared without setters.
	reply := s.must(map[string]any{"type": "get_ttl", "bus_id": bus.ID})
	if history := bus.EventHistory; !sameOption(history.MaxHistorySize, reply.MaxHistorySize) || history.MaxHistoryDrop != reply.MaxHistoryDrop {
		s.must(map[string]any{"type": "update_history", "bus_id": bus.ID, "max_history_size": history.MaxHistorySize, "max_history_drop": history.MaxHistoryDrop})
	}
	if !sameOption(bus.EventTTL, reply.EventTTL) || !sameOption(bus.EventResultTTL, reply.EventResultTTL) {
		s.must(map[string]any{"type": "update_ttl", "bus_id": bus.ID, "event_ttl": bus.EventTTL, "event_result_ttl": bus.EventResultTTL})
	}
	for handle, previous := range reply.Retained {
		ref, ok := eventHandles.Load(handle)
		if !ok {
			continue
		}
		event := ref.(weak.Pointer[BaseEvent]).Value()
		if event == nil {
			continue
		}
		event.mu.Lock()
		if event.Bus != bus || event.EventStatus != "completed" {
			event.mu.Unlock()
			continue
		}
		ttl, resultTTL := event.EventTTL, event.EventResultTTL
		var handlers map[string]*float64
		for id, result := range event.EventResults {
			if result.Handler == nil || result.EventBusID != bus.ID {
				continue
			}
			old, set := previous.HandlerResultTTL[id]
			current := result.Handler.HandlerResultTTL
			if (current == nil && !set) || (current != nil && set && *current == old) {
				continue
			}
			if handlers == nil {
				handlers = make(map[string]*float64)
			}
			handlers[id] = current
		}
		event.mu.Unlock()
		if !sameOption(ttl, previous.EventTTL) || !sameOption(resultTTL, previous.EventResultTTL) || handlers != nil {
			update := map[string]any{"type": "update_ttl", "bus_id": bus.ID, "event_id": event.EventID, "handle": handle, "event_ttl": ttl, "event_result_ttl": resultTTL}
			if handlers != nil {
				update["handler_result_ttl"] = handlers
			}
			s.must(update)
		}
	}
}

func (s *session) emit(bus *EventBus, event *BaseEvent) {
	checkCapacity := func(reply coreReply) {
		if reply.Type == "history_limit_reached" {
			panic(fmt.Sprintf("%s.emit(%s) rejected: history limit reached (%d/%d); set event_history.max_history_drop=true to drop old history instead.", bus.Label(), event.EventType, reply.Size, *reply.MaxHistorySize))
		}
	}
	if source := event.Bus; source != nil && source.session != nil && source.session.ctx.Err() == nil {
		// Forwarding must not create a second delivery or release the
		// emitter's event before the last bus has finished.
		reply := source.session.must(map[string]any{"type": "forward_event", "handle": s.handle, "event_id": event.EventID, "event_timeout": event.EventTimeout})
		checkCapacity(reply)
		event.mu.Lock()
		if event.EventStatus != "completed" || reply.Event != nil {
			event.EventPath = reply.EventPath
			event.EventPendingBusCount = reply.EventPendingBusCount
		}
		event.mu.Unlock()
		return
	}
	s.retrackTTL(bus)
	operation := map[string]any{"type": "emit_event", "bus_id": bus.ID, "event": event}
	if active := bus.locks.currentHandler().result; active != nil && event.EventParentID != nil && *event.EventParentID == active.EventID {
		operation = map[string]any{"type": "emit_child", "invocation_id": active.Event.invocationID, "event": event}
	}
	// WaitInvocation can beat the emit reply on another goroutine. Bind
	// before submitting, and never send Go context values over IPC.
	token := newUUIDv7String()
	eventHandles.Store(token, weak.Make(event))
	operation["dispatch_context"] = token
	reply, err := s.call(operation)
	if err != nil || reply.Type == "history_limit_reached" {
		// Rejected events have no completion delivery to drop the token.
		eventHandles.Delete(token)
		checkCapacity(reply)
		panic(err)
	}
	event.mu.Lock()
	event.Bus = bus
	event.EventPath = reply.EventPath
	event.EventPendingBusCount = reply.EventPendingBusCount
	event.EventParentID = reply.EventParentID
	event.EventEmittedByHandlerID = reply.EventEmittedByHandlerID
	if settled := reply.Event; settled != nil {
		// No handlers ran. Result pointers must remain the caller's own.
		event.EventStartedAt = settled.EventStartedAt
		event.EventCompletedAt = settled.EventCompletedAt
		event.EventStatus = settled.EventStatus
		event.mu.Unlock()
		bindEvent(reply.Handle, event)
		eventHandles.Delete(token)
		if settled.EventStatus == "completed" {
			event.signalCompleted()
		}
		s.must(map[string]any{"type": "release_event", "event_id": event.EventID})
		return
	}
	if event.done_ch == nil {
		event.done_ch = make(chan struct{})
	}
	event.delivery = event.done_ch
	event.mu.Unlock()
	bindEvent(reply.Handle, event)
	s.deliveries.Add(1)
	go func() {
		defer eventHandles.Delete(token)
		_, err := s.wait(event, false, EventWaitOptions{})
		// Rust owns idle detection. Its reply can precede the last FFI
		// delivery, so wake local readers only after publishing the result.
		if s.deliveries.Add(-1) == 0 {
			bus.locks.notifyIdleListeners()
		}
		if err != nil {
			event.mu.Lock()
			event.deliveryErr = err
			event.mu.Unlock()
			event.signalCompleted()
			return
		}
		_, _ = s.call(map[string]any{"type": "release_event", "event_id": event.EventID})
	}()
}

func (s *session) wait(event *BaseEvent, immediate bool, options EventWaitOptions) (*BaseEvent, error) {
	operation := map[string]any{"type": "wait_event_completed", "event_id": event.EventID,
		"options": map[string]any{"timeout": options.Timeout, "first_result": options.FirstResult}}
	if immediate || options.FirstResult {
		id := newUUIDv7String()
		operation["waiter_id"] = id
		// A failed delivery must release the same waiter as a successful
		// one, without masking the error if the session has disconnected.
		defer s.call(map[string]any{"type": "release_waiter", "waiter_id": id})
	}
	if immediate {
		operation["type"] = "await_event"
		event.mu.Lock()
		operation["include_event"] = event.delivery == nil || options.FirstResult
		event.mu.Unlock()
		// A child may be awaited later by a completely unrelated caller.
		// Only the handler actually issuing Now can block its own completion.
		if active := event.Bus.locks.currentHandler().result; active != nil {
			operation["invocation_id"] = active.Event.invocationID
		}
	}
	return s.readEvent(event, operation)
}

func (s *session) readEvent(event *BaseEvent, operation map[string]any) (*BaseEvent, error) {
	reply, err := s.call(operation)
	if err == nil && reply.Type == "ok" {
		// Keep the jump's pause until the completion goroutine publishes
		// the terminal snapshot, even if the acknowledgement arrived first.
		return event.waitWithContext(context.Background())
	}
	if err != nil && strings.HasPrefix(err.Error(), "Timed out waiting for ") {
		err = context.DeadlineExceeded
	}
	if err == nil {
		err = s.resolveChildren(event.Bus, reply.Event)
	}
	event.mu.Lock()
	// A full completion may arrive before a prior first-result reply.
	// Never regress the caller's object to that earlier snapshot.
	if event.EventStatus == "completed" {
		event.mu.Unlock()
		return event, nil
	}
	if err != nil {
		event.mu.Unlock()
		return nil, err
	}
	snapshot := reply.Event
	event.applySnapshot(event.Bus, snapshot)
	if snapshot.EventStatus == "completed" {
		event.delivery = nil
	}
	event.mu.Unlock()
	if snapshot.EventStatus == "completed" {
		event.signalCompleted()
	}
	return event, nil
}

func (s *session) resolveChildren(bus *EventBus, event *BaseEvent) error {
	for _, result := range event.EventResults {
		if len(result.EventChildIDs) == 0 {
			continue
		}
		reply, err := s.call(map[string]any{"type": "event_children", "bus_id": bus.ID, "event_id": event.EventID})
		if err != nil {
			return err
		}
		for i, child := range reply.Events {
			child.Bus = bus
			if ref, ok := eventHandles.Load(reply.Handles[i]); ok {
				if original := ref.(weak.Pointer[BaseEvent]).Value(); original != nil {
					// Only the child's own delivery can publish to the live object.
					// A parent snapshot might still see that child as pending.
					child = original
				}
			}
			if id := child.EventEmittedByHandlerID; id != nil {
				if parent := event.EventResults[*id]; parent != nil {
					parent.EventChildren = append(parent.EventChildren, child)
				}
			}
		}
		break
	}
	return nil
}

func (event *BaseEvent) applySnapshot(bus *EventBus, snapshot *BaseEvent) {
	event.EventStatus = snapshot.EventStatus
	event.EventStartedAt = snapshot.EventStartedAt
	event.EventCompletedAt = snapshot.EventCompletedAt
	event.EventPath = snapshot.EventPath
	event.EventBlocksParentCompletion = snapshot.EventBlocksParentCompletion
	event.EventPendingBusCount = snapshot.EventPendingBusCount
	event.EventResults = snapshot.EventResults
	event.eventResultOrder = snapshot.eventResultOrder
	// Direct writes to history don't set event.Bus. Resolve callbacks on
	// the bus that supplied the snapshot without changing event ownership.
	bus.mu.Lock()
	defer bus.mu.Unlock()
	for _, result := range event.EventResults {
		result.Event = event
		if result.EventBusID == bus.ID {
			result.Handler = bus.handlers[result.HandlerID]
		}
	}
}

func (reply *coreReply) match(bus *EventBus, i int) *BaseEvent {
	// A local event already owns a completion subscription. Returning a
	// detached snapshot would strand callers waiting on that event.
	if ref, ok := eventHandles.Load(reply.Handles[i]); ok {
		if original := ref.(weak.Pointer[BaseEvent]).Value(); original != nil {
			return original
		}
	}
	event := reply.Events[i]
	event.Bus = bus
	return event
}

func (s *session) filter(bus *EventBus, pattern string, where func(*BaseEvent) bool, options *FilterOptions) ([]*BaseEvent, error) {
	past, window := normalizePast(options.Past)
	enabled, timeout := normalizeFuture(options.Future)
	var future any = enabled
	if timeout != nil {
		future = *timeout
	}
	operation := map[string]any{"type": "filter", "bus_id": bus.ID, "event_pattern": pattern, "past": past, "past_window": window,
		"future": future, "where_filter": options.Equals}
	if options.ChildOf != nil {
		operation["child_of"] = options.ChildOf.EventID
	}
	if where == nil {
		operation["limit"] = options.Limit
	}
	var waiter string
	if where != nil && enabled {
		waiter = newUUIDv7String()
		operation["waiter_id"] = waiter
		defer s.call(map[string]any{"type": "release_waiter", "waiter_id": waiter})
	}
	reply, err := s.call(operation)
	if err != nil {
		return nil, err
	}
	events := reply.Events[:0]
	for i := range reply.Events {
		event := reply.match(bus, i)
		if where == nil || where(event) {
			events = append(events, event)
		}
		if options.Limit != nil && len(events) >= *options.Limit {
			return events, nil
		}
	}
	for waiter != "" {
		next, err := s.call(map[string]any{"type": "next_match", "waiter_id": waiter})
		if err != nil {
			return nil, err
		}
		if len(next.Events) == 0 {
			break
		}
		event := next.match(bus, 0)
		if where(event) {
			events = append(events, event)
			break
		}
	}
	return events, nil
}
