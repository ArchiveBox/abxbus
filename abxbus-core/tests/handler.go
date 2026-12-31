package main

/*
#include <stdlib.h>
#include "../include/abxbus.h"
*/
import "C"
import (
	"encoding/json"
	"fmt"
	"os"
	"unsafe"

	"github.com/ArchiveBox/abxbus/abxbus-go/v2"
)

type PyTsIntResultEvent struct {
	Value int    `json:"value"`
	Label string `json:"label"`
}

type reply struct {
	Type         string          `json:"type"`
	BusID        string          `json:"bus_id"`
	HandlerID    string          `json:"handler_id"`
	InvocationID uint64          `json:"invocation_id"`
	Event        json.RawMessage `json:"event"`
	Message      string          `json:"message"`
}

func main() {
	path := C.CString(os.Args[1])
	defer C.free(unsafe.Pointer(path))
	client := C.abxbus_connect(1, path)
	if client == nil {
		panic("connect")
	}
	defer C.abxbus_disconnect(client)
	request := func(fields map[string]any) reply {
		data, err := json.Marshal(fields)
		if err != nil {
			panic(err)
		}
		msg := C.CString(string(data))
		defer C.free(unsafe.Pointer(msg))
		ptr := C.abxbus_request(client, msg)
		defer C.abxbus_release(ptr)
		var r reply
		if err := json.Unmarshal([]byte(C.GoString(ptr)), &r); err != nil {
			panic(err)
		}
		if r.Type == "error" {
			panic(r.Message)
		}
		return r
	}
	bus := request(map[string]any{"type": "register_bus", "name": "CrossRuntime"})
	handler := request(map[string]any{"type": "register_handler", "bus_id": bus.BusID, "event_pattern": "PyTsIntResultEvent", "handler_name": "double"})
	fmt.Println(bus.BusID)
	call := request(map[string]any{"type": "wait_invocation", "timeout": 15})
	if call.Type != "invoke_handler" || call.HandlerID != handler.HandlerID {
		panic("unexpected invocation")
	}
	event, err := abxbus.BaseEventFromJSON(call.Event)
	if err != nil {
		panic(err)
	}
	payload, err := abxbus.EventPayloadAs[PyTsIntResultEvent](event)
	if err != nil {
		panic(err)
	}
	if payload.Label != "parent" {
		panic("missing label")
	}
	request(map[string]any{"type": "handler_outcome", "invocation_id": call.InvocationID, "outcome": map[string]any{"status": "completed", "result": payload.Value * 2}})
}
