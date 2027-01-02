package abxbus_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	abxbus "github.com/ArchiveBox/abxbus/abxbus-go/v2"
)

func TestTidyEventPreservesIntegerResults(t *testing.T) {
	// Typed integer results must stay exact through both flat and tidy
	// envelopes, even when the number cannot be represented by float64.
	want := int(^uint(0) >> 1)
	metadata := map[string]any{
		"event_id":   abxbus.NewBaseEvent("IntegerResultEvent", nil).EventID,
		"event_type": "IntegerResultEvent",
		"event_results": map[string]any{
			"count": map[string]any{"status": "completed", "result_type": "integer", "result": want},
		},
	}
	for _, record := range []map[string]any{metadata, {"metadata": metadata}} {
		data, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		event, err := abxbus.BaseEventFromJSON(data)
		if err != nil {
			t.Fatal(err)
		}
		if got := event.EventResults["count"].Result; got != want {
			t.Fatalf("expected %d, got %v (%T)", want, got, got)
		}
	}
}

type startedMiddleware struct {
	forwardingRecordingMiddleware
	starts           atomic.Int32
	started, release chan struct{}
}

func (m *startedMiddleware) OnEventChange(_ *abxbus.EventBus, event *abxbus.BaseEvent, status string) {
	if status == "started" && event.EventType == "ChildEvent" && m.starts.Add(1) == 1 {
		close(m.started)
		<-m.release
	}
}

func (*startedMiddleware) OnEventResultChange(*abxbus.EventBus, *abxbus.BaseEvent, *abxbus.EventResult, string) {
}

func TestConcurrentNowDuringStartedMiddleware(t *testing.T) {
	m := &startedMiddleware{started: make(chan struct{}), release: make(chan struct{})}
	bus := abxbus.NewEventBus("ConcurrentNow", &abxbus.EventBusOptions{
		EventConcurrency: abxbus.EventConcurrencyBusSerial,
		Middlewares:      []abxbus.EventBusMiddleware{m},
	})
	defer bus.Destroy()
	var runs atomic.Int32
	bus.On("ChildEvent", "child", func(*abxbus.BaseEvent, context.Context) (any, error) {
		return runs.Add(1), nil
	}, nil)
	children := make(chan *abxbus.BaseEvent, 1)
	bus.On("ParentEvent", "parent", func(*abxbus.BaseEvent, context.Context) (any, error) {
		child := bus.Emit(abxbus.NewBaseEvent("ChildEvent", nil))
		children <- child
		_, err := child.Now()
		return nil, err
	}, nil)
	parent := bus.Emit(abxbus.NewBaseEvent("ParentEvent", nil))
	select {
	case <-m.started:
	case <-time.After(5 * time.Second):
		close(m.release)
		t.Fatal("child did not start")
	}
	// The serial parent is suspended. Reentry must not run the child a
	// second time even though it has not created any handler results yet.
	child := <-children
	timeout := 0.1
	_, err := child.Now(&abxbus.EventWaitOptions{Timeout: &timeout})
	close(m.release)
	if err != context.DeadlineExceeded {
		t.Errorf("second Now returned before middleware finished: %v", err)
	}
	timeout = 5
	if _, err := parent.Wait(&abxbus.EventWaitOptions{Timeout: &timeout}); err != nil {
		t.Fatal(err)
	}
	if m.starts.Load() != 1 || runs.Load() != 1 {
		t.Fatalf("child started %d times and ran %d times", m.starts.Load(), runs.Load())
	}
}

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
