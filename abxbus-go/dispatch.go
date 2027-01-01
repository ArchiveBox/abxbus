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
	dispatchComplete uint64 = iota
	dispatchInvoke
	dispatchParallel
	dispatchRace
	dispatchCancel
)

func dispatch(fn api.Function, parallel, first bool, remaining int, completed *EventResult) uint64 {
	var args [5]uint64
	if parallel {
		args[0] = 1
	}
	if first {
		args[1] = 1
	}
	args[2] = uint64(remaining)
	if completed != nil {
		args[3] = 1
		status, value, _, _ := completed.snapshot()
		if status == EventResultCompleted && value != nil && !isBaseEventResult(value) {
			args[4] = 1
		}
	}
	if err := fn.CallWithStack(context.Background(), args[:]); err != nil {
		panic(err)
	}
	return args[0]
}
