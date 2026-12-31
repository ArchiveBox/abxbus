package abxbus

import (
	"context"
	_ "embed"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

// The Rust module has no imports and no mutable state. Keep the compiled
// code, not a function's call stack: wazero functions are not goroutine safe.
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
