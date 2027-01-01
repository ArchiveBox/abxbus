package abxbus

import "testing"

func TestFilterDoesNotLoseEmitDuringHistoryPredicate(t *testing.T) {
	bus := NewEventBus("FilterDuringHistory", nil)
	t.Cleanup(bus.Destroy)
	first := bus.Emit(NewBaseEvent("Work", nil))
	if _, err := first.Now(); err != nil {
		t.Fatal(err)
	}
	var next *BaseEvent
	// Publish from the predicate itself so the emit is guaranteed to
	// fall after the history snapshot and before the future wait.
	matches, err := bus.FilterEventName("Work", func(event *BaseEvent) bool {
		if event == first {
			next = bus.Emit(NewBaseEvent("Work", nil))
			return false
		}
		return true
	}, &FilterOptions{Past: true, Future: 1.0})
	if err != nil {
		t.Fatal(err)
	}
	if next == nil || len(matches) != 1 || matches[0] != next {
		t.Fatalf("lost event emitted while filtering history: %v", matches)
	}
	if _, err := next.Now(); err != nil {
		t.Fatal(err)
	}
}
