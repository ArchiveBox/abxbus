package abxbus

import (
	"context"
	_ "embed"
	"sync"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

// The Rust module has no host imports. Each dispatch gets a distinct
// stack because wazero functions cannot be called concurrently.
//
//go:embed dispatch.wasm
var dispatchWasm []byte

var dispatchModule = func() api.Module {
	ctx := context.Background()
	module, err := wazero.NewRuntime(ctx).Instantiate(ctx, dispatchWasm)
	if err != nil {
		panic(err)
	}
	return module
}()

// wasm32 has a single linear memory. Only hold this across synchronous
// access to Rust objects and their Go wakeup handles. No user code, event
// processing or waiting runs under this guard.
var wasmMemory sync.Mutex

func lockCall(name string, args ...uint64) uint64 {
	values, err := dispatchModule.ExportedFunction(name).Call(context.Background(), args...)
	if err != nil {
		panic(err)
	}
	if len(values) == 0 {
		return 0
	}
	return values[0]
}

func freeLock(id uint64) {
	wasmMemory.Lock()
	lockCall("abxbus_lock_free", id)
	wasmMemory.Unlock()
}

const (
	dispatchRace   = -3
	dispatchCancel = -4
)

func flag(value bool) uint64 {
	if value {
		return 1
	}
	return 0
}

func dispatchCall(name string, args ...uint64) int32 {
	wasmMemory.Lock()
	defer wasmMemory.Unlock()
	return int32(lockCall(name, args...))
}

func finishDispatch(id uint64, first bool, completed *EventResult) int32 {
	included := false
	if first {
		status, value, _, _ := completed.snapshot()
		included = status == EventResultCompleted && value != nil && !isBaseEventResult(value)
	}
	return dispatchCall("abxbus_dispatch_finish", id, flag(included))
}
