package abxbus

import (
	"bytes"
	"context"
	"runtime"
	"strconv"
	"sync"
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

	idle_mu      sync.Mutex
	idle_waiters []chan struct{}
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

func (l *LockManager) getLockForEvent(event *BaseEvent) *AsyncLock {
	mode := event.EventConcurrency
	if mode == "" {
		mode = l.bus.EventConcurrency
	}
	switch mode {
	case EventConcurrencyGlobalSerial:
		return shared_global_event_lock
	case EventConcurrencyBusSerial:
		return l.bus_event_lock
	default:
		return nil
	}
}

func (l *LockManager) requestRunloopPause() func() {
	wasmMemory.Lock()
	token := lockCall("abxbus_request_runloop_pause", l.id)
	wasmMemory.Unlock()
	return func() {
		defer runtime.KeepAlive(l)
		wasmMemory.Lock()
		if lockCall("abxbus_release_runloop_pause", l.id, token) != 0 {
			l.wakeRunloop()
		}
		wasmMemory.Unlock()
	}
}

func (l *LockManager) wakeRunloop() {
	if l.resumed != nil {
		close(l.resumed)
		l.resumed = nil
	}
}

func (l *LockManager) isPaused() bool {
	defer runtime.KeepAlive(l)
	wasmMemory.Lock()
	defer wasmMemory.Unlock()
	return lockCall("abxbus_is_paused", l.id) != 0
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

func (l *LockManager) waitForIdle(timeout *float64) bool {
	deadline := time.Time{}
	if timeout != nil && *timeout > 0 {
		deadline = time.Now().Add(time.Duration(*timeout * float64(time.Second)))
	}
	for {
		if l.bus.IsDestroyed() || l.bus.IsIdleAndQueueEmpty() {
			return true
		}
		waiter := make(chan struct{})
		l.idle_mu.Lock()
		if l.bus.IsDestroyed() || l.bus.IsIdleAndQueueEmpty() {
			l.idle_mu.Unlock()
			return true
		}
		l.idle_waiters = append(l.idle_waiters, waiter)
		l.idle_mu.Unlock()
		if !deadline.IsZero() && time.Now().After(deadline) {
			l.removeIdleWaiter(waiter)
			return false
		}
		if deadline.IsZero() {
			<-waiter
			continue
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			l.removeIdleWaiter(waiter)
			return false
		}
		timer := time.NewTimer(remaining)
		select {
		case <-waiter:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-timer.C:
			l.removeIdleWaiter(waiter)
			return l.bus.IsDestroyed() || l.bus.IsIdleAndQueueEmpty()
		}
	}
}

func (l *LockManager) notifyIdleListeners() {
	l.idle_mu.Lock()
	waiters := l.idle_waiters
	l.idle_waiters = nil
	l.idle_mu.Unlock()
	for _, waiter := range waiters {
		close(waiter)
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

func (l *LockManager) removeIdleWaiter(waiter chan struct{}) {
	l.idle_mu.Lock()
	defer l.idle_mu.Unlock()
	for i, candidate := range l.idle_waiters {
		if candidate == waiter {
			l.idle_waiters = append(l.idle_waiters[:i], l.idle_waiters[i+1:]...)
			return
		}
	}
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
