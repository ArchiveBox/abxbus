package abxbus_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	abxbus "github.com/ArchiveBox/abxbus/abxbus-go/v2"
)

func TestHistoryRejectionLeavesEventDispatchable(t *testing.T) {
	limit := 1
	bus := abxbus.NewEventBus("CapacityAccounting", &abxbus.EventBusOptions{MaxHistorySize: &limit})
	defer bus.Destroy()
	calls := make(chan string, 2)
	bus.On("CapacityEvent", "record", func(event *abxbus.BaseEvent, ctx context.Context) (any, error) {
		calls <- event.EventID
		return nil, nil
	}, nil)
	first := bus.Emit(abxbus.NewBaseEvent("CapacityEvent", nil))
	if _, err := first.Wait(); err != nil {
		t.Fatal(err)
	}
	next := abxbus.NewBaseEvent("CapacityEvent", nil)
	func() {
		defer func() {
			if got := recover(); !strings.Contains(fmt.Sprint(got), "history limit reached (1/1)") {
				t.Fatalf("unexpected capacity error: %v", got)
			}
		}()
		bus.Emit(next)
	}()
	// A path entry suppresses the next emit and an unmatched count prevents
	// completion even when the only handler has returned.
	if len(next.EventPath) != 0 || next.EventPendingBusCount != 0 {
		t.Fatalf("rejected event has path %v, pending %d", next.EventPath, next.EventPendingBusCount)
	}
	if !bus.EventHistory.RemoveEvent(first.EventID) {
		t.Fatal("accepted event missing from history")
	}
	if _, err := bus.Emit(next).Wait(); err != nil {
		t.Fatal(err)
	}
	if len(calls) != 2 || <-calls != first.EventID || <-calls != next.EventID || next.EventStatus != "completed" {
		t.Fatal("expected both accepted events to run once, in order")
	}
}
