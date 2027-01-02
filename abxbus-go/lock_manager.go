package abxbus

import (
	"bytes"
	"context"
	"runtime"
	"strconv"
	"sync/atomic"
	"time"
)

type EventConcurrencyMode string

type EventHandlerConcurrencyMode string

type EventHandlerCompletionMode string

const (
	EventConcurrencyGlobalSerial EventConcurrencyMode = "global-serial"
	EventConcurrencyBusSerial    EventConcurrencyMode = "bus-serial"
	EventConcurrencyParallel     EventConcurrencyMode = "parallel"

	EventHandlerConcurrencySerial   EventHandlerConcurrencyMode = "serial"
	EventHandlerConcurrencyParallel EventHandlerConcurrencyMode = "parallel"

	EventHandlerCompletionAll   EventHandlerCompletionMode = "all"
	EventHandlerCompletionFirst EventHandlerCompletionMode = "first"
)

type AsyncLock struct {
	id        uint64
	size      uint64
	next      uint32
	callbacks map[uint32]chan struct{}
}

func NewAsyncLock(size int) *AsyncLock {
	if size <= 0 {
		size = 1
	}
	wasmMemory.Lock()
	id := lockCall("abxbus_lock_new")
	wasmMemory.Unlock()
	l := &AsyncLock{id: id, size: uint64(size)}
	runtime.AddCleanup(l, freeLock, id)
	return l
}

func (l *AsyncLock) Acquire(ctx context.Context) error {
	defer runtime.KeepAlive(l)
	wasmMemory.Lock()
	l.next++
	for l.next == 0 || l.callbacks[l.next] != nil {
		l.next++
	}
	token := l.next
	if lockCall("abxbus_lock_acquire", l.id, l.size, uint64(token)) != 0 {
		wasmMemory.Unlock()
		return nil
	}
	ready := make(chan struct{})
	if l.callbacks == nil {
		l.callbacks = make(map[uint32]chan struct{})
	}
	l.callbacks[token] = ready
	wasmMemory.Unlock()
	select {
	case <-ready:
		return nil
	case <-ctx.Done():
		wasmMemory.Lock()
		delete(l.callbacks, token)
		l.wake(lockCall("abxbus_lock_cancel", l.id, uint64(token)))
		wasmMemory.Unlock()
		return ctx.Err()
	}
}

func (l *AsyncLock) wake(token uint64) {
	if token != 0 {
		close(l.callbacks[uint32(token)])
		delete(l.callbacks, uint32(token))
	}
}

func (l *AsyncLock) Release() {
	defer runtime.KeepAlive(l)
	wasmMemory.Lock()
	l.wake(lockCall("abxbus_lock_release", l.id))
	wasmMemory.Unlock()
}

var shared_global_event_lock = NewAsyncLock(1)

type handlerContextRef struct {
	token    uint64
	result   *EventResult
	dispatch context.Context
	handler  context.Context
}

type LockManager struct {
	bus *EventBus

	bus_event_lock *AsyncLock

	id      uint64
	resumed chan struct{}

	refs map[uint64]handlerContextRef

	idle atomic.Pointer[chan struct{}]
}

func NewLockManager(bus *EventBus) *LockManager {
	wasmMemory.Lock()
	id := lockCall("abxbus_lock_manager_new")
	wasmMemory.Unlock()
	l := &LockManager{
		id:             id,
		bus:            bus,
		bus_event_lock: NewAsyncLock(1),
		refs:           make(map[uint64]handlerContextRef),
	}
	runtime.AddCleanup(l, func(id uint64) {
		wasmMemory.Lock()
		lockCall("abxbus_lock_manager_free", id)
		wasmMemory.Unlock()
	}, id)
	return l
}

func eventMode(mode EventConcurrencyMode) uint64 {
	switch mode {
	case EventConcurrencyGlobalSerial:
		return 1
	case EventConcurrencyBusSerial:
		return 2
	case EventConcurrencyParallel:
		return 3
	default:
		return 0
	}
}

func handlerMode(mode EventHandlerConcurrencyMode) uint64 {
	switch mode {
	case EventHandlerConcurrencySerial:
		return 1
	case EventHandlerConcurrencyParallel:
		return 2
	default:
		return 0
	}
}

func (l *LockManager) getLockForEvent(event *BaseEvent) *AsyncLock {
	index := dispatchCall("abxbus_event_lock", eventMode(event.EventConcurrency), eventMode(l.bus.EventConcurrency))
	return [...]*AsyncLock{nil, shared_global_event_lock, l.bus_event_lock}[index]
}

// Called under wasmMemory: pass the actual permit handles so Rust can
// decide whether the initiating handler and target share a serial lock.
func (l *LockManager) eventLockID(event *BaseEvent) uint64 {
	index := lockCall("abxbus_event_lock", eventMode(event.EventConcurrency), eventMode(l.bus.EventConcurrency))
	return [...]uint64{0, shared_global_event_lock.id, l.bus_event_lock.id}[index]
}

func releaseQueueJump(jump uint64) {
	if jump == 0 {
		return
	}
	// Wake the native channels before another goroutine can observe
	// the unpaused manager and start a new pause on the same bus.
	wasmMemory.Lock()
	defer wasmMemory.Unlock()
	for {
		id := lockCall("abxbus_release_queue_jump", jump)
		if id == 0 {
			return
		}
		if bus := busByRegistration(id); bus != nil {
			bus.locks.wakeRunloop()
		}
	}
}

func (l *LockManager) wakeRunloop() {
	if l.resumed != nil {
		close(l.resumed)
		l.resumed = nil
	}
}

func (l *LockManager) waitUntilRunloopResumed(ctx context.Context) error {
	defer runtime.KeepAlive(l)
	// Subscribe atomically with the Rust check. The channel is only a
	// broadcast wakeup; cancelled waits leave no per-waiter entries.
	wasmMemory.Lock()
	if lockCall("abxbus_is_paused", l.id) == 0 {
		wasmMemory.Unlock()
		return nil
	}
	if l.resumed == nil {
		l.resumed = make(chan struct{})
	}
	w := l.resumed
	wasmMemory.Unlock()
	select {
	case <-w:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *LockManager) runWithHandlerDispatchContext(result *EventResult, handlerCtx context.Context, fn func() error) error {
	gid := currentGoroutineID()
	ref := handlerContextRef{result: result, handler: handlerCtx}
	if result != nil && result.Event != nil {
		ref.dispatch = result.Event.dispatchCtx
	}
	// Keep the Go objects alive for exactly the duration of the Rust
	// invocation. Never hold the module guard while calling a handler.
	wasmMemory.Lock()
	token := lockCall("abxbus_handler_enter", l.id, gid)
	ref.token = token
	l.refs[token] = ref
	wasmMemory.Unlock()
	defer func() {
		wasmMemory.Lock()
		lockCall("abxbus_handler_exit", l.id, token)
		delete(l.refs, token)
		wasmMemory.Unlock()
	}()
	return fn()
}

func (l *LockManager) activeHandler(gid uint64) handlerContextRef {
	defer runtime.KeepAlive(l)
	wasmMemory.Lock()
	defer wasmMemory.Unlock()
	return l.refs[lockCall("abxbus_active_handler", l.id, gid)]
}

func (l *LockManager) scheduleEvent(current handlerContextRef, event *BaseEvent) (int, *EventResult) {
	// Resolve the wakeup target in the same memory borrow as the Rust
	// decision. A concurrent handler may exit as soon as we release it.
	wasmMemory.Lock()
	defer wasmMemory.Unlock()
	if current.result == nil {
		current = l.refs[lockCall("abxbus_active_handler", l.id, 0)]
	}
	// An explicit result update or a timeout can close the result before
	// the callback returns. Its previous wakeup no longer covers new work.
	if current.result != nil {
		select {
		case <-current.result.done_ch:
			current = handlerContextRef{}
		default:
		}
	}
	parallel := current.result != nil && lockCall("abxbus_event_lock", eventMode(event.EventConcurrency), eventMode(l.bus.EventConcurrency)) == 0
	return int(lockCall("abxbus_schedule_event", l.id, current.token, flag(parallel))), current.result
}

func (l *LockManager) currentHandler() handlerContextRef {
	// runtime.Stack walks the calling goroutine, even on an idle bus.
	// An empty manager cannot have an enclosing handler in this goroutine.
	if !l.hasAnyActiveHandlerResult() {
		return handlerContextRef{}
	}
	return l.activeHandler(currentGoroutineID())
}

func (l *LockManager) getAnyActiveHandlerResult() *EventResult {
	return l.activeHandler(0).result
}

func (l *LockManager) hasAnyActiveHandlerResult() bool {
	return l.getAnyActiveHandlerResult() != nil
}

func (l *LockManager) waitForIdle(timeout *float64, ready func() bool) bool {
	var deadline <-chan time.Time
	if timeout != nil && *timeout > 0 {
		timer := time.NewTimer(time.Duration(*timeout * float64(time.Second)))
		defer timer.Stop()
		deadline = timer.C
	}
	for {
		// Subscribe before inspecting the bus, as in the Rust idle wait.
		// All concurrent waits can use one wakeup. A cancelled wait leaves
		// no waiter list entry and cannot consume another task's signal.
		changed := l.idle.Load()
		if changed == nil {
			wake := make(chan struct{})
			if !l.idle.CompareAndSwap(nil, &wake) {
				continue
			}
			changed = &wake
		}
		if l.bus.IsDestroyed() || ready() {
			return true
		}
		select {
		case <-*changed:
		case <-deadline:
			return l.bus.IsDestroyed() || ready()
		}
	}
}

func (l *LockManager) notifyIdleListeners() {
	if l.idle.Load() != nil {
		if changed := l.idle.Swap(nil); changed != nil {
			close(*changed)
		}
	}
}

func (l *LockManager) clear() {
	wasmMemory.Lock()
	lockCall("abxbus_lock_manager_clear", l.id)
	clear(l.refs)
	l.wakeRunloop()
	wasmMemory.Unlock()
	l.notifyIdleListeners()
}

func currentGoroutineID() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	fields := bytes.Fields(buf[:n])
	if len(fields) < 2 {
		return 0
	}
	id, _ := strconv.ParseUint(string(fields[1]), 10, 64)
	return id
}
