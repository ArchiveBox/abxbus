package main

import (
	"context"
	"fmt"
	"time"

	"github.com/ArchiveBox/abxbus/abxbus-go/v2"
)

type PyTsIntResultEvent struct {
	Value int    `json:"value"`
	Label string `json:"label"`
}

func main() {
	bus := abxbus.NewEventBus("CrossRuntime", nil)
	defer bus.Destroy()
	timeout := 5.0
	emitted := bus.Emit(PyTsIntResultEvent{Value: 17, Label: "child"})
	done, err := emitted.Now(&abxbus.EventWaitOptions{Timeout: &timeout})
	if err != nil || done != emitted {
		panic(fmt.Sprintf("Go emit failed: %v", err))
	}
	number, err := done.EventResult()
	if err != nil || number != float64(18) {
		panic(fmt.Sprintf("unexpected increment: %v (%T), %v", number, number, err))
	}
	history := bus.EventHistory
	if history.GetEvent(done.EventID) != done || !history.RemoveEvent(done.EventID) || history.RemoveEvent(done.EventID) {
		panic("unexpected shared history after removal")
	}
	history.AddEvent(done)
	if history.GetEvent(done.EventID) != done {
		panic("restored event lost its identity")
	}
	history.Clear()
	if history.Size() != 0 {
		panic("shared history was not cleared")
	}
	received := make(chan string, 1)
	bus.On("PyTsIntResultEvent", "double", func(event *abxbus.BaseEvent, ctx context.Context) (any, error) {
		payload, err := abxbus.EventPayloadAs[PyTsIntResultEvent](event)
		if err != nil {
			return nil, err
		}
		if payload.Label == "" {
			return nil, fmt.Errorf("missing label")
		}
		if payload.Label == "parent" {
			received <- event.EventID
		}
		return payload.Value * 2, nil
	}, nil)
	fmt.Println(bus.ID)
	var mode string
	if _, err := fmt.Scanln(&mode); err != nil || (mode != "go" && mode != "first_result") {
		panic("missing Go emit command")
	}
	outbound := bus.Emit(PyTsIntResultEvent{Value: 13, Label: "go"})
	if mode == "first_result" {
		first, err := outbound.Now(&abxbus.EventWaitOptions{FirstResult: true, Timeout: &timeout})
		if err != nil || first != outbound {
			panic(fmt.Sprintf("Go first result wait failed: %v", err))
		}
		number, err = first.EventResult(&abxbus.EventResultOptions{RaiseIfAny: false})
		if err != nil || number != float64(14) {
			panic(fmt.Sprintf("unexpected first result: %v (%T), %v", number, number, err))
		}
		fmt.Println(outbound.EventID)
	}
	done, err = outbound.Wait(&abxbus.EventWaitOptions{Timeout: &timeout})
	if err != nil || done != outbound {
		panic(fmt.Sprintf("Go wait failed: %v", err))
	}
	values, err := done.EventResultsList()
	if err != nil || fmt.Sprint(values) != "[14 39 26 52]" {
		panic(fmt.Sprintf("unexpected results: %v, %v", values, err))
	}
	fmt.Println(outbound.EventID)
	select {
	case id := <-received:
		if !bus.WaitUntilIdle(&timeout) {
			panic("bus not idle")
		}
		event, err := bus.Find(PyTsIntResultEvent{}, nil, &abxbus.FindOptions{Equals: map[string]any{"event_id": id}})
		if err != nil || event == nil {
			panic(fmt.Sprintf("missing event: %v", err))
		}
		results, err := event.EventResultsList()
		if err != nil || fmt.Sprint(results) != "[8 21 14 28]" {
			panic(fmt.Sprintf("missing results: %v, %v", results, err))
		}
	case <-time.After(15 * time.Second):
		panic("no invocation")
	}
}
