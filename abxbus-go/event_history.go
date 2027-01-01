package abxbus

import (
	"sync"
	"time"
	"weak"
)

const DefaultMaxHistorySize = 100
const UnlimitedHistorySize = -1

type EventHistory struct {
	bus            *EventBus
	MaxHistorySize *int
	MaxHistoryDrop bool
	deadlines      *LockManager
	events         map[string]*BaseEvent
	order          []*BaseEvent
	mu             sync.RWMutex
}

type EventHistoryFindOptions struct {
	Past    any
	ChildOf *BaseEvent
	Equals  map[string]any
	Limit   *int
}

func NewEventHistory(max_history_size *int, max_history_drop bool) *EventHistory {
	if max_history_size != nil && *max_history_size < 0 {
		max_history_size = nil
	}
	return &EventHistory{MaxHistorySize: max_history_size, MaxHistoryDrop: max_history_drop, events: map[string]*BaseEvent{}}
}

func (h *EventHistory) AddEvent(event *BaseEvent) {
	if h.bus != nil && h.bus.session.ctx.Err() == nil {
		reply := h.bus.session.must(map[string]any{"type": "add_event", "bus_id": h.bus.ID, "event": event})
		bindEvent(reply.Handles[0], event)
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	// Iterate live records directly during eviction and TTL checks. Only
	// replacing an existing ID needs to find its original insertion slot.
	if previous, exists := h.events[event.EventID]; !exists {
		h.order = append(h.order, event)
	} else if previous != event {
		for i, entry := range h.order {
			if entry == previous {
				h.order[i] = event
				break
			}
		}
	}
	h.events[event.EventID] = event
	h.trimLocked(nil)
}

func (h *EventHistory) history(id *string, idsOnly bool) coreReply {
	reply := h.bus.session.must(map[string]any{"type": "event_history", "bus_id": h.bus.ID, "event_id": id, "ids_only": idsOnly})
	for i, event := range reply.Events {
		event.Bus = h.bus
		if err := h.bus.session.resolveChildren(h.bus, event); err != nil {
			panic(err)
		}
		if ref, ok := eventHandles.Load(reply.Handles[i]); ok {
			if original := ref.(weak.Pointer[BaseEvent]).Value(); original != nil {
				// Always read the current snapshot from Rust, including TTL
				// pruning that occurred after the original event completed.
				original.mu.Lock()
				// A completion delivery can overtake this history request.
				// Never rewind the caller or strand an existing Done waiter.
				if original.EventStatus != "completed" || event.EventStatus == "completed" {
					original.applySnapshot(h.bus, event)
				}
				original.mu.Unlock()
				if event.EventStatus == "completed" {
					original.signalCompleted()
				}
				reply.Events[i] = original
			}
		}
	}
	return reply
}

func (h *EventHistory) GetEvent(event_id string) *BaseEvent {
	if h.bus != nil && h.bus.session.ctx.Err() == nil {
		events := h.history(&event_id, false).Events
		if len(events) == 0 {
			return nil
		}
		return events[0]
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.events[event_id]
}

func (h *EventHistory) Has(event_id string) bool {
	if h.bus != nil && h.bus.session.ctx.Err() == nil {
		return len(h.history(&event_id, true).EventIDs) != 0
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	_, ok := h.events[event_id]
	return ok
}

func (h *EventHistory) Size() int {
	if h.bus != nil && h.bus.session.ctx.Err() == nil {
		return len(h.history(nil, true).EventIDs)
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.events)
}

func (h *EventHistory) Values() []*BaseEvent {
	if h.bus != nil && h.bus.session.ctx.Err() == nil {
		return h.history(nil, false).Events
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return append([]*BaseEvent{}, h.order...)
}

func (h *EventHistory) Clear() {
	if h.bus != nil && h.bus.session.ctx.Err() == nil {
		h.bus.session.must(map[string]any{"type": "clear_history", "bus_id": h.bus.ID})
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.events = map[string]*BaseEvent{}
	h.order = nil
}

func (h *EventHistory) Find(event_pattern string, where func(event *BaseEvent) bool, options *EventHistoryFindOptions) *BaseEvent {
	matches := h.Filter(event_pattern, where, options)
	if len(matches) == 0 {
		return nil
	}
	return matches[0]
}

func (h *EventHistory) Filter(event_pattern string, where func(event *BaseEvent) bool, options *EventHistoryFindOptions) []*BaseEvent {
	return h.filterValues(event_pattern, where, options, h.Values)
}

func (h *EventHistory) filterValues(event_pattern string, where func(event *BaseEvent) bool, options *EventHistoryFindOptions, snapshot func() []*BaseEvent) []*BaseEvent {
	if event_pattern == "" {
		event_pattern = "*"
	}
	if where == nil {
		where = func(event *BaseEvent) bool { return true }
	}
	if options == nil {
		options = &EventHistoryFindOptions{}
	}
	past_enabled, past_window := normalizePast(options.Past)
	if !past_enabled {
		return []*BaseEvent{}
	}
	if options.Limit != nil && *options.Limit <= 0 {
		return []*BaseEvent{}
	}
	matches := func(event *BaseEvent) bool {
		if event_pattern != "*" && event.EventType != event_pattern {
			return false
		}
		if options.ChildOf != nil && !EventIsChildOfStatic(h, event, options.ChildOf) {
			return false
		}
		if !eventMatchesEquals(event, options.Equals) {
			return false
		}
		if !where(event) {
			return false
		}
		if past_window != nil {
			created_at, err := time.Parse(time.RFC3339Nano, event.EventCreatedAt)
			if err != nil {
				return false
			}
			if time.Since(created_at) > time.Duration(*past_window*float64(time.Second)) {
				return false
			}
		}
		return true
	}
	values := snapshot()
	out := []*BaseEvent{}
	for i := len(values) - 1; i >= 0; i-- {
		event := values[i]
		if matches(event) {
			out = append(out, event)
			if options.Limit != nil && len(out) >= *options.Limit {
				return out
			}
		}
	}
	return out
}

func EventIsChildOfStatic(h *EventHistory, event *BaseEvent, ancestor *BaseEvent) bool {
	if event == nil || ancestor == nil {
		return false
	}
	parentID := event.EventParentID
	visited := map[string]bool{}
	for parentID != nil {
		if *parentID == ancestor.EventID {
			return true
		}
		if visited[*parentID] {
			return false
		}
		visited[*parentID] = true
		parent := h.GetEvent(*parentID)
		if parent == nil {
			return false
		}
		parentID = parent.EventParentID
	}
	return false
}

func (h *EventHistory) RemoveEvent(event_id string) bool {
	if h.bus != nil && h.bus.session.ctx.Err() == nil {
		reply := h.bus.session.must(map[string]any{"type": "remove_event", "bus_id": h.bus.ID, "event_id": event_id})
		return len(reply.EventIDs) != 0
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	event, ok := h.events[event_id]
	if !ok {
		return false
	}
	h.removeLocked(event_id)
	for i := len(h.order) - 1; i >= 0; i-- {
		if h.order[i] == event {
			copy(h.order[i:], h.order[i+1:])
			h.order[len(h.order)-1] = nil
			h.order = h.order[:len(h.order)-1]
			break
		}
	}
	return true
}

// AddEvent can trim before the bus sees the evicted ID. Cancel its deadline
// here instead of scanning all remaining deadlines after every trim.
func (h *EventHistory) removeLocked(id string) {
	delete(h.events, id)
	if h.deadlines != nil {
		h.deadlines.eventCall("abxbus_untrack_ttl", id)
	}
}

func (h *EventHistory) TrimEventHistory(is_event_complete func(event *BaseEvent) bool) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.trimLocked(is_event_complete)
}

func (h *EventHistory) trimLocked(is_event_complete func(event *BaseEvent) bool) int {
	if h.MaxHistorySize == nil {
		return 0
	}
	max := *h.MaxHistorySize
	overage := len(h.events) - max
	if overage <= 0 {
		return 0
	}
	if is_event_complete == nil {
		is_event_complete = func(event *BaseEvent) bool { return event.status() == "completed" }
		// The first completed leaf normally satisfies the whole trim.
		// Follow live references instead of building a
		// child-count map over the whole history for every insertion.
		if max > 0 && overage == 1 {
			oldest := h.order[0]
			if is_event_complete(oldest) {
				hasChild := false
				for _, event := range h.order {
					if parent := event.EventParentID; parent != nil && *parent == oldest.EventID {
						hasChild = true
						break
					}
				}
				if !hasChild {
					h.removeLocked(oldest.EventID)
					h.order[0] = nil
					h.order = h.order[1:]
					return 1
				}
			}
		}
	}
	// Translate live parent IDs to one-based indices only for this trim.
	// Rust owns the dependency order; a zero index means no retained parent.
	snapshot := make([]uint32, len(h.order))
	var positions map[string]uint32
	for i, event := range h.order {
		if max > 0 && event.EventParentID != nil {
			if positions == nil {
				positions = make(map[string]uint32, len(h.order))
				for index, entry := range h.order {
					positions[entry.EventID] = uint32(index + 1)
				}
			}
			snapshot[i] = positions[*event.EventParentID] << 1
		}
		if is_event_complete(event) {
			snapshot[i] |= 1
		}
	}
	removed := historyRemovals(snapshot, max)
	if len(removed) == 0 {
		return 0
	}
	for _, index := range removed {
		h.removeLocked(h.order[index].EventID)
		h.order[index] = nil
	}
	// Compact once instead of copying the tail after every eviction.
	kept := h.order[:0]
	for _, event := range h.order {
		if event != nil {
			kept = append(kept, event)
		}
	}
	clear(h.order[len(kept):])
	h.order = kept
	return len(removed)
}
