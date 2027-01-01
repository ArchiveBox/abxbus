import type { BaseEvent } from './BaseEvent.js'
import type { Session } from './Session.js'
import type { EphemeralFindEventHandler } from './EventHandler.js'
import { core, InFlightEventIDs, transferEventID, readEventID } from './core.js'
import type { EventResult } from './EventResult.js'
import { createAsyncLocalStorage, type AsyncLocalStorageLike } from './async_context.js'

// ─── Deferred / withResolvers ────────────────────────────────────────────────

export type Deferred<T> = {
  promise: Promise<T>
  resolve: (value: T | PromiseLike<T>) => void
  reject: (reason?: unknown) => void
}

export const withResolvers = <T>(): Deferred<T> => {
  if (typeof Promise.withResolvers === 'function') {
    return Promise.withResolvers<T>()
  }
  let resolve!: (value: T | PromiseLike<T>) => void
  let reject!: (reason?: unknown) => void
  const promise = new Promise<T>((resolve_fn, reject_fn) => {
    resolve = resolve_fn
    reject = reject_fn
  })
  return { promise, resolve, reject }
}

// ─── Concurrency modes ──────────────────────────────────────────────────────

export const EVENT_CONCURRENCY_MODES = ['global-serial', 'bus-serial', 'parallel'] as const
export type EventConcurrencyMode = (typeof EVENT_CONCURRENCY_MODES)[number]

export const EVENT_HANDLER_CONCURRENCY_MODES = ['serial', 'parallel'] as const
export type EventHandlerConcurrencyMode = (typeof EVENT_HANDLER_CONCURRENCY_MODES)[number]

// Mode codes follow the public lists above, with zero reserved for an
// absent event override. Rust resolves the bus default in both cases.
export function parallelHandlers(event?: EventHandlerConcurrencyMode | null, defaultMode?: EventHandlerConcurrencyMode): boolean {
  return Boolean(
    core.abxbus_parallel_handlers(
      event ? EVENT_HANDLER_CONCURRENCY_MODES.indexOf(event) + 1 : 0,
      defaultMode ? EVENT_HANDLER_CONCURRENCY_MODES.indexOf(defaultMode) + 1 : 0
    )
  )
}

export const EVENT_HANDLER_COMPLETION_MODES = ['all', 'first'] as const
export type EventHandlerCompletionMode = (typeof EVENT_HANDLER_COMPLETION_MODES)[number]

// ─── AsyncLock ───────────────────────────────────────────────────────────────

const lockHandles = new FinalizationRegistry<number>((id) => core.abxbus_lock_free(id))
const handlerLockHandles = new FinalizationRegistry<number>((id) => core.abxbus_handler_lock_exit(id))
// A queue jump can wake a different bus, including a subclass with a
// separate public registry. Only park native waiters, never pause state.
const resumed = new Map<number, Deferred<void>>()
function wakeRunloop(id: number): void {
  resumed.get(id)?.resolve()
  resumed.delete(id)
}
const managerHandles = new FinalizationRegistry<number>((id) => {
  core.abxbus_lock_manager_free(id)
  wakeRunloop(id)
})

export class AsyncLock {
  size: number
  private readonly id = core.abxbus_lock_new()
  private next = 0
  private callbacks?: Map<number, () => void>

  constructor(size: number) {
    this.size = size
    lockHandles.register(this, this.id)
  }

  get in_use(): number {
    return core.abxbus_lock_in_use(this.id)
  }

  get waiters(): Array<() => void> {
    return this.callbacks ? Array.from(this.callbacks.values()) : []
  }

  async acquire(): Promise<void> {
    if (this.size === Infinity) {
      return
    }
    // Rust owns FIFO order; the only native references here are Promise
    // resolvers, identified by a nonzero token for the lifetime of a wait.
    do {
      this.next = (this.next + 1) | 0
    } while (this.next === 0 || this.callbacks?.has(this.next))
    if (core.abxbus_lock_acquire(this.id, this.size, this.next)) return
    // Most per-event locks never contend. Only a parked task needs a
    // native resolver; the permit itself always lives in Rust.
    await new Promise<void>((resolve) => {
      this.callbacks ??= new Map()
      this.callbacks.set(this.next, resolve)
    })
  }

  release(): void {
    if (this.size === Infinity) {
      return
    }
    const token = core.abxbus_lock_release(this.id)
    if (!token) return
    const wake = this.callbacks!.get(token)!
    this.callbacks!.delete(token)
    wake()
  }
}

export const runWithLock = async <T>(lock: AsyncLock | null, fn: () => Promise<T>): Promise<T> => {
  if (!lock) {
    return await fn()
  }
  await lock.acquire()
  try {
    return await fn()
  } finally {
    lock.release()
  }
}

const handler_context_storage: AsyncLocalStorageLike | null = createAsyncLocalStorage()

// ─── HandlerLock ─────────────────────────────────────────────────────────────

export type HandlerExecutionState = 'held' | 'yielded' | 'closed'

// Tracks a single handler execution's ownership of a handler lock.
// Reacquire is race-safe: if the handler exits while waiting to reclaim,
// the reclaimed lock is immediately released to avoid leaks.
export class HandlerLock {
  private lock: AsyncLock | null
  private readonly id: number

  constructor(lock: AsyncLock | null) {
    this.lock = lock
    this.id = lock ? core.abxbus_handler_lock_new() : 0
    if (lock) handlerLockHandles.register(this, this.id, this)
  }

  // used by EventBus._processEventImmediately to yield the parent handler's lock to the child event so it can be processed immediately
  yieldHandlerLockForChildRun(): boolean {
    if (!this.lock || !core.abxbus_handler_lock_yield(this.id)) {
      return false
    }
    this.lock.release()
    return true
  }

  // used by EventBus._processEventImmediately to reacquire the handler lock after the child event has been processed
  async reclaimHandlerLockIfRunning(): Promise<boolean> {
    if (!this.lock || !core.abxbus_handler_lock_can_reclaim(this.id)) {
      return false
    }
    await this.lock.acquire()
    if (!core.abxbus_handler_lock_reclaim(this.id)) {
      // Handler exited while this reacquire was pending.
      this.lock.release()
      return false
    }
    return true
  }

  // used by EventResult.runHandler to exit the handler lock after the handler has finished executing
  exitHandlerRun(): void {
    if (!this.lock || !handlerLockHandles.unregister(this)) return
    if (core.abxbus_handler_lock_exit(this.id)) this.lock.release()
  }

  // used by EventBus._processEventImmediately to yield the handler lock and reacquire it after the child event has been processed
  async runQueueJump<T>(fn: () => Promise<T>): Promise<T> {
    const yielded = this.yieldHandlerLockForChildRun()
    try {
      return await fn()
    } finally {
      if (yielded) {
        await this.reclaimHandlerLockIfRunning()
      }
    }
  }
}

// ─── LockManager ─────────────────────────────────────────────────────────────

// Interface that must be implemented by the EventBus class to be used by the LockManager
export type EventBusInterfaceForLockManager = {
  readonly _session?: Pick<Session, 'requestRunloopPause' | 'waitUntilRunloopResumed' | 'runloop' | 'waitUntilIdle'>
  isIdleAndQueueEmpty: () => boolean
  event_concurrency: EventConcurrencyMode
  _lock_for_event_global_serial: AsyncLock
}

export type LockManagerOptions = {
  auto_schedule_idle_checks?: boolean
}

// The LockManager is responsible for managing the concurrency of events and handlers
export class LockManager {
  private bus: EventBusInterfaceForLockManager // Live bus reference; used to read defaults and idle state.
  private auto_schedule_idle_checks: boolean

  readonly bus_event_lock: AsyncLock // Per-bus event lock; created with LockManager and never swapped.
  private readonly owner = { id: core.abxbus_lock_manager_new() }
  get id(): number {
    return this.owner.id
  }
  readonly _inFlight = new InFlightEventIDs(this.owner)

  _registerFindWaiter(pattern: string): number {
    transferEventID(pattern)
    return core.abxbus_register_find_waiter(this.id)
  }

  _releaseWaiter(token: number): void {
    core.abxbus_release_waiter(this.id, token)
  }

  _notifyFindWaiters(event: BaseEvent, waiters: Set<EphemeralFindEventHandler>): void {
    // Set insertion order follows the live registration tokens. No second
    // table of host callbacks is needed. resolve only wakes the consumer.
    transferEventID(event.event_type)
    let token = core.abxbus_next_match(this.id, 0)
    for (const waiter of waiters) {
      if (!token) break
      if (!('token' in waiter) || waiter.token !== token) continue
      waiter.resolve(event)
      token = core.abxbus_next_match(this.id, token)
    }
  }

  _hasDeadlines(): boolean {
    return Boolean(core.abxbus_has_deadlines(this.id))
  }

  _trackTTL(event_id: string, deadline: number | null): void {
    if (deadline === null && !this._hasDeadlines()) return
    transferEventID(event_id)
    if (deadline === null) core.abxbus_untrack_ttl(this.id)
    else core.abxbus_track_ttl(this.id, deadline)
  }

  _popDue(now: number): string | null {
    return readEventID(core.abxbus_pop_due(this.id, now))
  }

  _clearTTL(): void {
    core.abxbus_clear_ttl(this.id)
  }
  private readonly results = new Map<number, EventResult>()

  private idle_waiters: Array<(became_idle: boolean) => void> // Resolvers waiting for stable idle; cleared when idle confirmed.
  private idleTimer?: ReturnType<typeof setTimeout>

  constructor(bus: EventBusInterfaceForLockManager, options: LockManagerOptions = {}) {
    this.bus = bus
    this.auto_schedule_idle_checks = options.auto_schedule_idle_checks ?? true
    this.bus_event_lock = new AsyncLock(1) // used for the bus-serial concurrency mode

    managerHandles.register(this.owner, this.id)

    this.idle_waiters = []
  }

  _startRunloop(): boolean {
    return Boolean(core.abxbus_runloop_start(this.id))
  }

  _scheduleEvent(event: BaseEvent): number {
    // JS runs serial callbacks as microtasks under the event lock. It
    // never needs a separate handler-completion wakeup to start the loop.
    return core.abxbus_schedule_event(this.id, 0, this.getLockForEvent(event) === null)
  }

  _stopRunloop(): void {
    core.abxbus_runloop_stop(this.id)
  }

  _destroyRunloop(): void {
    core.abxbus_runloop_destroy(this.id)
  }

  get _running(): boolean {
    return Boolean(core.abxbus_runloop_running(this.id))
  }

  get _destroyed(): boolean {
    return Boolean(core.abxbus_runloop_destroyed(this.id))
  }

  _requestRunloopPause(): () => void {
    if (this.bus._session) return this.bus._session.requestRunloopPause()
    const token = core.abxbus_request_runloop_pause(this.id)
    return () => {
      if (core.abxbus_release_runloop_pause(this.id, token)) {
        wakeRunloop(this.id)
      }
    }
  }

  _queueJumpPause(jump: number, event: BaseEvent): number {
    return core.abxbus_queue_jump_pause(
      jump,
      this.id,
      0,
      event.event_concurrency ? EVENT_CONCURRENCY_MODES.indexOf(event.event_concurrency) + 1 : 0,
      EVENT_CONCURRENCY_MODES.indexOf(this.bus.event_concurrency) + 1
    )
  }

  static _releaseQueueJump(jump: number): void {
    if (!jump) return
    let id: number
    while ((id = core.abxbus_release_queue_jump(jump))) wakeRunloop(id)
  }

  _ttlBackfillPolicyChanged(event: number | null, result: number | null): boolean {
    return Boolean(core.abxbus_ttl_backfill_policy_changed(this.id, event ?? NaN, result ?? NaN))
  }

  _waitUntilRunloopResumed(): Promise<void> {
    if (this.bus._session) return this.bus._session.waitUntilRunloopResumed()
    if (!this._isPaused()) return Promise.resolve()
    // The same wakeup reaches all waiters on the last release.
    const wait = resumed.get(this.id) ?? withResolvers<void>()
    resumed.set(this.id, wait)
    return wait.promise
  }

  _isPaused(): boolean {
    if (this.bus._session) return this.bus._session.runloop().paused
    return Boolean(core.abxbus_is_paused(this.id))
  }

  async _runWithHandlerDispatchContext<T>(result: EventResult, fn: () => Promise<T>): Promise<T> {
    const token = core.abxbus_handler_enter(this.id, 0n)
    this.results.set(token, result)
    try {
      if (!handler_context_storage) {
        return await fn()
      }
      return await handler_context_storage.run(result, fn)
    } finally {
      core.abxbus_handler_exit(this.id, token)
      this.results.delete(token)
    }
  }

  _getActiveHandlerResultForCurrentAsyncContext(): EventResult | undefined {
    const result = this._getRawActiveHandlerResultForCurrentAsyncContext()
    return result?.status === 'started' ? result : undefined
  }

  _getRawActiveHandlerResultForCurrentAsyncContext(): EventResult | undefined {
    return handler_context_storage?.getStore() as EventResult | undefined
  }

  _getActiveHandlerResults(): EventResult[] {
    const results: EventResult[] = []
    for (let token = core.abxbus_next_handler(this.id, 0); token; token = core.abxbus_next_handler(this.id, token)) {
      results.push(this.results.get(token)!)
    }
    return results
  }

  // Per-bus check: true only if this specific bus has a handler on its stack.
  _isAnyHandlerActive(): boolean {
    return Boolean(core.abxbus_active_handler(this.id, 0n))
  }

  waitForIdle(timeout_seconds: number | null = null): Promise<boolean> {
    if (this.bus._session) return this.bus._session.waitUntilIdle(timeout_seconds)
    return new Promise((resolve) => {
      let done = false
      let timeout_id: ReturnType<typeof setTimeout> | null = null

      const finish = (became_idle: boolean): void => {
        if (done) {
          return
        }
        done = true
        if (timeout_id !== null) {
          clearTimeout(timeout_id)
          timeout_id = null
        }
        resolve(became_idle)
      }

      this.idle_waiters.push(finish)
      this.scheduleIdleCheck()

      if (timeout_seconds === null || timeout_seconds === undefined || timeout_seconds <= 0) {
        return
      }

      const timeout_ms = Math.max(0, Number(timeout_seconds)) * 1000
      if (!Number.isFinite(timeout_ms)) {
        return
      }

      timeout_id = setTimeout(() => {
        const index = this.idle_waiters.indexOf(finish)
        if (index >= 0) {
          this.idle_waiters.splice(index, 1)
          if (this.idle_waiters.length === 0) core.abxbus_check_idle(this.id, false)
        }
        finish(false)
      }, timeout_ms)
    })
  }

  // Called by EventBus.markEventCompleted and EventBus.markHandlerCompleted to notify
  // waitUntilIdle() callers that the bus may now be idle.
  _notifyIdleListeners(): void {
    // Fast-path: most completions have no waitUntilIdle() callers waiting,
    // so skip expensive idle snapshot scans in that common case.
    if (!this.idle_waiters.length) return
    if (!core.abxbus_check_idle(this.id, this.bus.isIdleAndQueueEmpty())) {
      this.scheduleIdleCheck()
      return
    }

    const waiters = this.idle_waiters
    this.idle_waiters = []
    for (const resolve of waiters) {
      resolve(true)
    }
  }

  // get the bus-level lock that prevents/allows multiple events to be processed concurrently on the same bus
  getLockForEvent(event: BaseEvent): AsyncLock | null {
    const mode = event.event_concurrency
    const lock = core.abxbus_event_lock(
      mode ? EVENT_CONCURRENCY_MODES.indexOf(mode) + 1 : 0,
      EVENT_CONCURRENCY_MODES.indexOf(this.bus.event_concurrency) + 1
    )
    return [null, this.bus._lock_for_event_global_serial, this.bus_event_lock][lock]
  }

  async _runWithEventLock<T>(
    event: BaseEvent,
    fn: () => Promise<T>,
    options: { bypass_event_locks?: boolean; pre_acquired_lock?: AsyncLock | null } = {}
  ): Promise<T> {
    const pre_acquired = options.pre_acquired_lock ?? null
    if (options.bypass_event_locks || pre_acquired) {
      return await fn()
    }
    return await runWithLock(this.getLockForEvent(event), fn)
  }

  async _runWithHandlerLock<T>(
    event: BaseEvent,
    default_handler_concurrency: EventHandlerConcurrencyMode | undefined,
    fn: (lock: HandlerLock | null) => Promise<T>
  ): Promise<T> {
    const lock = event._getHandlerLock(default_handler_concurrency)
    if (!lock) return fn(null)
    await lock.acquire()
    const handler_lock = new HandlerLock(lock)
    try {
      return await fn(handler_lock)
    } finally {
      handler_lock.exitHandlerRun()
    }
  }

  // Schedules a debounced idle check to run after a short delay. Used to gate
  // waitUntilIdle() calls during handler execution and after event completion.
  private scheduleIdleCheck(): void {
    if (!this.auto_schedule_idle_checks) {
      return
    }
    if (this.idleTimer !== undefined) {
      return
    }
    this.idleTimer = setTimeout(() => {
      this.idleTimer = undefined
      this._notifyIdleListeners()
    }, 0)
  }

  // Reset all state to initial values
  clear(): void {
    const idle_waiters = this.idle_waiters
    core.abxbus_lock_manager_clear(this.id)
    wakeRunloop(this.id)
    this.results.clear()
    this.idle_waiters = []
    clearTimeout(this.idleTimer)
    this.idleTimer = undefined
    for (const resolve of idle_waiters) {
      resolve(true)
    }
  }
}
