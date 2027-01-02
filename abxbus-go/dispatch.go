package abxbus

import (
	"context"
	_ "embed"
	"encoding/binary"
	"math"
	"runtime"
	"sync"

	"github.com/tetratelabs/wazero"
	"github.com/tetratelabs/wazero/api"
)

// The Rust module has no host imports. Bind its exports at instantiation:
// ExportedFunction constructs a new WASM call stack on every lookup.
//
//go:embed dispatch.wasm
var dispatchWasm []byte

var dispatchModule, dispatchMemory = func() (map[string]api.Function, api.Memory) {
	ctx := context.Background()
	module, err := wazero.NewRuntime(ctx).Instantiate(ctx, dispatchWasm)
	if err != nil {
		panic(err)
	}
	exports := make(map[string]api.Function)
	for name := range module.ExportedFunctionDefinitions() {
		exports[name] = module.ExportedFunction(name)
	}
	return exports, module.Memory()
}()

// wasm32 has a single linear memory. Only hold this across synchronous
// access to Rust objects and their Go wakeup handles. No user code, event
// processing or waiting runs under this guard.
var wasmMemory sync.Mutex

func lockCall(name string, args ...uint64) uint64 {
	// CallWithStack needs space for the widest export (abxbus_claim_immediate).
	var stack [7]uint64
	copy(stack[:], args)
	if err := dispatchModule[name].CallWithStack(context.Background(), stack[:]); err != nil {
		panic(err)
	}
	return stack[0]
}

func freeLock(id uint64) {
	wasmMemory.Lock()
	lockCall("abxbus_lock_free", id)
	wasmMemory.Unlock()
}

// Go references cannot be placed in WASM memory. Only Rust stores the
// ordering; the bus mutex already protects the lifetime of these references.
type pendingEventQueue struct {
	id     uint64
	next   uint32
	events map[uint32]*BaseEvent
}

func newPendingEventQueue() *pendingEventQueue {
	wasmMemory.Lock()
	id := lockCall("abxbus_queue_new")
	wasmMemory.Unlock()
	q := &pendingEventQueue{id: id, events: make(map[uint32]*BaseEvent)}
	runtime.AddCleanup(q, func(id uint64) {
		wasmMemory.Lock()
		lockCall("abxbus_queue_free", id)
		wasmMemory.Unlock()
	}, id)
	return q
}

func (q *pendingEventQueue) push(event *BaseEvent) uint32 {
	q.next++
	for q.next == 0 || q.events[q.next] != nil {
		q.next++
	}
	wasmMemory.Lock()
	lockCall("abxbus_queue_push", q.id, uint64(q.next))
	wasmMemory.Unlock()
	q.events[q.next] = event
	return q.next
}

func (q *pendingEventQueue) claimParallel(manager *LockManager, token uint32, event *BaseEvent) bool {
	wasmMemory.Lock()
	defer wasmMemory.Unlock()
	transferEventID(event.EventID)
	if lockCall("abxbus_claim_parallel", manager.id, q.id, uint64(token)) == 0 {
		return false
	}
	delete(q.events, token)
	return true
}

func (q *pendingEventQueue) pop() *BaseEvent {
	wasmMemory.Lock()
	token := uint32(lockCall("abxbus_queue_remove", q.id, 0))
	wasmMemory.Unlock()
	event := q.events[token]
	delete(q.events, token)
	return event
}

func (q *pendingEventQueue) claimHead(manager *LockManager) (*BaseEvent, uint64) {
	wasmMemory.Lock()
	defer wasmMemory.Unlock()
	token := lockCall("abxbus_queue_get", q.id, 0)
	event := q.events[uint32(token)]
	if event == nil {
		return nil, 0
	}
	transferEventID(event.EventID)
	claim := lockCall("abxbus_claim_queue_head", manager.id, q.id, token, 1)
	if claim != 0 {
		delete(q.events, uint32(token))
	}
	if claim == 1 {
		return event, token
	}
	return nil, 0
}

func (l *LockManager) matchWaiters(kind string, waiters map[uint64]*findWaiter, event *BaseEvent) {
	var token uint64
	for {
		token = l.eventCall("abxbus_next_match", kind, token)
		if token == 0 {
			return
		}
		waiter := waiters[token]
		waiter.events.push(event)
		// One wake covers all outstanding candidates in the Rust queue.
		select {
		case waiter.ready <- struct{}{}:
		default:
		}
	}
}

func (q *pendingEventQueue) claimImmediate(manager, initiator *LockManager, event *BaseEvent) uint64 {
	var token uint32
	for id, queued := range q.events {
		if queued == event {
			token = id
			break
		}
	}
	wasmMemory.Lock()
	defer wasmMemory.Unlock()
	transferEventID(event.EventID)
	claim := lockCall("abxbus_claim_immediate", manager.id, q.id, uint64(token), initiator.id, initiator.eventLockID(event), manager.eventLockID(event), 0)
	delete(q.events, token)
	return claim
}

func (q *pendingEventQueue) ids() []string {
	wasmMemory.Lock()
	defer wasmMemory.Unlock()
	ids := make([]string, len(q.events))
	for i := range ids {
		token := uint32(lockCall("abxbus_queue_get", q.id, uint64(i)))
		ids[i] = q.events[token].EventID
	}
	return ids
}

func (q *pendingEventQueue) clear() {
	wasmMemory.Lock()
	lockCall("abxbus_queue_clear", q.id)
	wasmMemory.Unlock()
	clear(q.events)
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

func resolveTTL(handler, event, bus *float64) float64 {
	// No metadata to pass across the WASM boundary in the common case.
	if handler == nil && event == nil && bus == nil {
		return math.Inf(1)
	}
	seconds := func(value *float64) uint64 {
		if value == nil {
			return math.Float64bits(math.NaN())
		}
		return math.Float64bits(*value)
	}
	wasmMemory.Lock()
	result := lockCall("abxbus_ttl", seconds(handler), seconds(event), seconds(bus))
	wasmMemory.Unlock()
	return math.Float64frombits(result)
}

func ttlDeadline(completed, ttl float64) float64 {
	wasmMemory.Lock()
	result := lockCall("abxbus_ttl_deadline", math.Float64bits(completed), math.Float64bits(ttl))
	wasmMemory.Unlock()
	return math.Float64frombits(result)
}

func timeoutSeconds(value *float64) uint64 {
	if value == nil {
		return math.Float64bits(-1)
	}
	return math.Float64bits(*value)
}

func eventTimeout(event, bus *float64) *float64 {
	wasmMemory.Lock()
	result := lockCall("abxbus_event_timeout", timeoutSeconds(event), timeoutSeconds(bus))
	wasmMemory.Unlock()
	if result == 0 {
		return nil
	}
	return ptr(math.Float64frombits(result))
}

func handlerTimeout(handler, defaultTimeout, event *float64) (*float64, *float64) {
	wasmMemory.Lock()
	result := lockCall("abxbus_handler_timeout", timeoutSeconds(handler), timeoutSeconds(defaultTimeout), timeoutSeconds(event))
	deadline := lockCall("abxbus_handler_deadline", result, timeoutSeconds(event))
	wasmMemory.Unlock()
	if result == 0 {
		return nil, nil
	}
	timeout := math.Float64frombits(result)
	if deadline == 0 {
		return &timeout, nil
	}
	return &timeout, &timeout
}

func handlerSlowTimeout(handler, event, bus *float64) *float64 {
	wasmMemory.Lock()
	slow := math.Float64frombits(lockCall("abxbus_handler_slow_timeout", timeoutSeconds(handler), timeoutSeconds(event), timeoutSeconds(bus)))
	wasmMemory.Unlock()
	if slow < 0 {
		return nil
	}
	return &slow
}

func shouldWarn(slow, timeout *float64) bool {
	if slow == nil {
		return false
	}
	var deadline float64
	if timeout != nil {
		deadline = *timeout
	}
	return dispatchCall("abxbus_should_warn", math.Float64bits(*slow), math.Float64bits(deadline)) != 0
}

func dispatchCall(name string, args ...uint64) int32 {
	wasmMemory.Lock()
	defer wasmMemory.Unlock()
	return int32(lockCall(name, args...))
}

// ID transfer and the operation use the same WASM memory. Do not release
// that memory to another goroutine until Rust has consumed the bytes.
func (l *LockManager) eventCall(name, id string, args ...uint64) uint64 {
	wasmMemory.Lock()
	defer wasmMemory.Unlock()
	if name == "abxbus_untrack_ttl" && lockCall("abxbus_has_deadlines", l.id) == 0 {
		return 0
	}
	transferEventID(id)
	var params [3]uint64
	params[0] = l.id
	copy(params[1:], args)
	return lockCall(name, params[:]...)
}

func transferEventID(id string) {
	addr := lockCall("abxbus_event_id", uint64(len(id)))
	if !dispatchMemory.WriteString(uint32(addr), id) {
		panic("invalid event id buffer")
	}
}

func historyRemovals(snapshot []uint32, limit int) []uint32 {
	// Callbacks can invoke WASM again. Transfer indices only while the
	// memory is exclusively borrowed; never hold it while removing events.
	wasmMemory.Lock()
	defer wasmMemory.Unlock()
	addr := uint32(lockCall("abxbus_history", uint64(len(snapshot))))
	data, ok := dispatchMemory.Read(addr, uint32(4*len(snapshot)))
	if !ok {
		panic("invalid event history buffer")
	}
	for i, value := range snapshot {
		binary.LittleEndian.PutUint32(data[4*i:], value)
	}
	n := lockCall("abxbus_trim_history", uint64(limit))
	// Rust may have grown linear memory while selecting leaves.
	data, ok = dispatchMemory.Read(addr, uint32(4*n))
	if !ok {
		panic("invalid history removal buffer")
	}
	for i := range snapshot[:n] {
		snapshot[i] = binary.LittleEndian.Uint32(data[4*i:])
	}
	return snapshot[:n]
}

func (l *LockManager) popDue(now float64) (string, bool) {
	wasmMemory.Lock()
	defer wasmMemory.Unlock()
	size := int32(lockCall("abxbus_pop_due", l.id, math.Float64bits(now)))
	if size < 0 {
		return "", false
	}
	addr := lockCall("abxbus_event_id", uint64(size))
	key, ok := dispatchMemory.Read(uint32(addr), uint32(size))
	if !ok {
		panic("invalid event id buffer")
	}
	return string(key), true
}

func completionMode(mode EventHandlerCompletionMode) uint64 {
	switch mode {
	case EventHandlerCompletionAll:
		return 1
	case EventHandlerCompletionFirst:
		return 2
	default:
		return 0
	}
}

func finishDispatch(id uint64, first bool, completed *EventResult) int32 {
	included := false
	if first {
		status, value, failure, _ := completed.snapshot()
		included = defaultResultInclude(status, value, failure)
	}
	return dispatchCall("abxbus_dispatch_finish", id, flag(included))
}
