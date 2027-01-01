import { BaseEvent, validateOptionalSecondsAtLeastMinusOne, type BaseEventJSON } from './BaseEvent.js'
import { EventHistory } from './EventHistory.js'
import { core, PendingEventQueue } from './core.js'
import { Session } from './Session.js'
import { EventResult } from './EventResult.js'
import { captureAsyncContext } from './async_context.js'
import { _runWithSlowMonitor, _runWithTimeout } from './timing.js'
import {
  AsyncLock,
  type EventConcurrencyMode,
  type EventHandlerConcurrencyMode,
  type EventHandlerCompletionMode,
  LockManager,
} from './LockManager.js'
import {
  EventHandler,
  EventHandlerAbortedError,
  EventHandlerCancelledError,
  EventHandlerTimeoutError,
  type EphemeralFindEventHandler,
  type EventHandlerJSON,
} from './EventHandler.js'
import type { EventBusMiddleware, EventBusMiddlewareCtor, EventBusMiddlewareInput } from './EventBusMiddleware.js'
import { logTree } from './logging.js'
import { v7 as uuidv7 } from 'uuid'
import { monotonicDatetime } from './helpers.js'

import { normalizeEventPattern } from './types.js'
import type { EventClass, EventHandlerCallable, EventPattern, FilterOptions, FindOptions, UntypedEventHandlerFunction } from './types.js'

export type EventBusOptions = {
  id?: string
  max_history_size?: number | null
  max_history_drop?: boolean

  // per-event options
  event_concurrency?: EventConcurrencyMode | null
  event_timeout?: number | null // default handler timeout in seconds, applied when event.event_timeout is undefined
  event_slow_timeout?: number | null // threshold before a warning is logged about slow event processing
  event_ttl?: number | null // seconds to keep completed events in history, -1 disables TTL deletion
  event_result_ttl?: number | null // seconds to keep completed event results, -1 disables result pruning

  // per-event-handler options
  event_handler_concurrency?: EventHandlerConcurrencyMode | null
  event_handler_completion?: EventHandlerCompletionMode
  event_handler_slow_timeout?: number | null // threshold before a warning is logged about slow handler execution
  event_handler_detect_file_paths?: boolean // autodetect source code file and lineno where handlers are defined for better logs (slightly slower because Error().stack introspection to fine files is expensive)
  middlewares?: EventBusMiddlewareInput[]
}

export type EventBusDestroyOptions = {
  clear?: boolean
}

export type EventBusJSON = {
  id: string
  name: string
  max_history_size: number | null
  max_history_drop: boolean
  event_concurrency: EventConcurrencyMode
  event_timeout: number | null
  event_slow_timeout: number | null
  event_ttl: number | null
  event_result_ttl: number | null
  event_handler_concurrency: EventHandlerConcurrencyMode
  event_handler_completion: EventHandlerCompletionMode
  event_handler_slow_timeout: number | null
  event_handler_detect_file_paths: boolean
  handlers: Record<string, EventHandlerJSON>
  handlers_by_key: Record<string, string[]>
  event_history: Record<string, BaseEventJSON>
  pending_event_queue: string[]
}

// Global registry of all EventBus instances to allow for cross-bus coordination
// when global-serial concurrency mode is used.
export class GlobalEventBusRegistry {
  private _bus_refs = new Set<WeakRef<EventBus>>()

  add(bus: EventBus): void {
    this._bus_refs.add(new WeakRef(bus))
  }

  discard(bus: EventBus): void {
    for (const ref of this._bus_refs) {
      const current = ref.deref()
      if (!current || current === bus) {
        this._bus_refs.delete(ref)
      }
    }
  }

  has(bus: EventBus): boolean {
    for (const ref of this._bus_refs) {
      const current = ref.deref()
      if (!current) {
        this._bus_refs.delete(ref)
        continue
      }
      if (current === bus) {
        return true
      }
    }
    return false
  }

  get size(): number {
    let count = 0
    for (const ref of this._bus_refs) {
      if (ref.deref()) {
        count += 1
      } else {
        this._bus_refs.delete(ref)
      }
    }
    return count
  }

  *[Symbol.iterator](): IterableIterator<EventBus> {
    for (const ref of this._bus_refs) {
      const bus = ref.deref()
      if (bus) {
        yield bus
      } else {
        this._bus_refs.delete(ref)
      }
    }
  }

  findBusById(bus_id: string): EventBus | undefined {
    for (const bus of this) {
      if (bus.id === bus_id) {
        return bus
      }
    }
    return undefined
  }

  findEventById(event_id: string): BaseEvent | null {
    for (const bus of this) {
      const event = bus.event_history.getEvent(event_id)
      if (event) {
        return event
      }
    }
    return null
  }
}

export class EventBus {
  private static _registry_by_constructor = new WeakMap<Function, GlobalEventBusRegistry>()
  private static _global_event_lock_by_constructor = new WeakMap<Function, AsyncLock>()

  private static getRegistryForConstructor(constructor_fn: Function): GlobalEventBusRegistry {
    const existing_registry = EventBus._registry_by_constructor.get(constructor_fn)
    if (existing_registry) {
      return existing_registry
    }
    const created_registry = new GlobalEventBusRegistry()
    EventBus._registry_by_constructor.set(constructor_fn, created_registry)
    return created_registry
  }

  private static getGlobalEventLockForConstructor(constructor_fn: Function): AsyncLock {
    const existing_lock = EventBus._global_event_lock_by_constructor.get(constructor_fn)
    if (existing_lock) {
      return existing_lock
    }
    const created_lock = new AsyncLock(1)
    EventBus._global_event_lock_by_constructor.set(constructor_fn, created_lock)
    return created_lock
  }

  static get all_instances(): GlobalEventBusRegistry {
    return EventBus.getRegistryForConstructor(this)
  }

  get all_instances(): GlobalEventBusRegistry {
    return EventBus.getRegistryForConstructor(this.constructor as Function)
  }

  get _lock_for_event_global_serial(): AsyncLock {
    return EventBus.getGlobalEventLockForConstructor(this.constructor as Function)
  }

  id: string // unique uuidv7 identifier for the event bus
  name: string // name of the event bus, recommended to include the word "Bus" in the name for clarity in logs

  // configuration options
  event_timeout: number | null
  event_concurrency: EventConcurrencyMode
  event_handler_concurrency: EventHandlerConcurrencyMode
  event_handler_completion: EventHandlerCompletionMode
  event_handler_detect_file_paths: boolean

  // slow processing warning timeout settings
  event_handler_slow_timeout: number | null
  event_slow_timeout: number | null
  event_ttl: number | null
  event_result_ttl: number | null

  // public runtime state
  handlers: Map<string, EventHandler> // map of handler uuidv5 ids to EventHandler objects
  handlers_by_key: Map<string, string[]> // map of normalized event_pattern to ordered handler ids
  event_history: EventHistory<BaseEvent> // map of event uuidv7 ids to processed BaseEvent objects

  // internal runtime state
  private readonly queue = new PendingEventQueue<BaseEvent>()

  get pending_event_queue(): BaseEvent[] {
    return this.queue.items
  }

  set pending_event_queue(events: BaseEvent[]) {
    if (events === this.queue.items) return
    this.queue.clear()
    for (const event of events) this.queue.push(event)
  }
  in_flight_event_ids: Set<string> // set of event ids that are currently being processed by the bus
  runloop_running: boolean
  locks: LockManager
  find_waiters: Set<EphemeralFindEventHandler> // set of EphemeralFindEventHandler objects that are waiting for a matching future event
  middlewares: EventBusMiddleware[]
  private ttl_deadline_queue: Array<[number, string]>
  private ttl_deadlines_by_event_id: Map<string, number>
  private ttl_backfill_policy_signature: string
  private destroyed: boolean

  private static normalizeMiddlewares(middlewares?: EventBusMiddlewareInput[]): EventBusMiddleware[] {
    const normalized: EventBusMiddleware[] = []
    for (const middleware of middlewares ?? []) {
      if (!middleware) {
        continue
      }
      if (typeof middleware === 'function') {
        normalized.push(new (middleware as EventBusMiddlewareCtor)())
      } else {
        normalized.push(middleware as EventBusMiddleware)
      }
    }
    return normalized
  }

  readonly _session?: Session

  constructor(name: string = 'EventBus', options: EventBusOptions = {}) {
    this.id = options.id ?? uuidv7()
    this.name = name

    // set configuration options
    this.event_concurrency = options.event_concurrency ?? 'bus-serial'
    this.event_handler_concurrency = options.event_handler_concurrency ?? 'serial'
    this.event_handler_completion = options.event_handler_completion ?? 'all'
    this.event_handler_detect_file_paths = options.event_handler_detect_file_paths ?? true
    this.event_timeout = options.event_timeout ?? 60
    this.event_handler_slow_timeout = options.event_handler_slow_timeout ?? 30
    this.event_slow_timeout = options.event_slow_timeout ?? 300
    this.event_ttl = EventBus._validateOptionalSeconds(options.event_ttl, 'event_ttl')
    this.event_result_ttl = EventBus._validateOptionalSeconds(options.event_result_ttl, 'event_result_ttl')

    // initialize runtime state
    this.runloop_running = false
    this.handlers = new Map()
    this.handlers_by_key = new Map()
    this.find_waiters = new Set()
    this.event_history = new EventHistory({
      max_history_size: options.max_history_size === undefined ? 100 : options.max_history_size,
      max_history_drop: options.max_history_drop ?? false,
    })
    this.in_flight_event_ids = new Set()
    this.locks = new LockManager(this)
    this.middlewares = EventBus.normalizeMiddlewares(options.middlewares)
    this.ttl_deadline_queue = []
    this.ttl_deadlines_by_event_id = new Map()
    this.ttl_backfill_policy_signature = this._ttlBackfillPolicySignature()
    this.destroyed = false
    // Deno exposes process but denies ambient environment access. Only
    // the native Node host loads this addon.
    const path =
      arguments[0] &&
      typeof process !== 'undefined' &&
      !('Deno' in globalThis) &&
      !('Bun' in globalThis) &&
      process.versions?.node &&
      process.env?.ABXBUS_CORE_SOCKET
    if (path) {
      this._session = new Session(this, path, process.env.ABXBUS_CORE_LIBRARY ?? 'abxbus_core.node', options.id)
    }

    this.all_instances.add(this)

    this.dispatch = this.dispatch.bind(this)
    this.emit = this.emit.bind(this)
  }

  toString(): string {
    return `${this.name}#${this.id.slice(-4)}`
  }

  scheduleMicrotask(fn: () => void): void {
    if (typeof queueMicrotask === 'function') {
      queueMicrotask(fn)
      return
    }
    void Promise.resolve().then(fn)
  }

  private async _runMiddlewareHook(hook: keyof EventBusMiddleware, args: unknown[]): Promise<void> {
    if (this.middlewares.length === 0) {
      return
    }
    for (const middleware of this.middlewares) {
      const callback = middleware[hook]
      if (!callback) {
        continue
      }
      await (callback as (...hook_args: unknown[]) => void | Promise<void>).apply(middleware, args)
    }
  }

  async onEventChange(event: BaseEvent, status: 'pending' | 'started' | 'completed'): Promise<void> {
    await this._onEventChange(event, status)
  }

  async onEventResultChange(event: BaseEvent, result: EventResult, status: 'pending' | 'started' | 'completed'): Promise<void> {
    await this._onEventResultChange(event, result, status)
  }

  private async _onEventChange(event: BaseEvent, status: 'pending' | 'started' | 'completed'): Promise<void> {
    await this._runMiddlewareHook('onEventChange', [this, event, status])
  }

  private async _onEventResultChange(event: BaseEvent, result: EventResult, status: 'pending' | 'started' | 'completed'): Promise<void> {
    await this._runMiddlewareHook('onEventResultChange', [this, event, result, status])
  }

  private async _onBusHandlersChange(handler: EventHandler, registered: boolean): Promise<void> {
    await this._runMiddlewareHook('onBusHandlersChange', [this, handler, registered])
  }

  private _finalizeEventTimeout(
    event: BaseEvent,
    pending_entries: Array<{
      handler: EventHandler
      result: EventResult
    }>,
    timeout_error: EventHandlerTimeoutError
  ): void {
    const timeout_seconds = timeout_error.timeout_seconds ?? event.event_timeout ?? null
    event._cancelPendingChildProcessing(timeout_error)

    for (const entry of pending_entries) {
      const result = entry.result
      if (result.status === 'completed') {
        continue
      }
      if (result.status === 'error') {
        continue
      }
      if (result.status === 'started') {
        result._lock?.exitHandlerRun()
        result._releaseQueueJumpPauses()
        const aborted_error = new EventHandlerAbortedError(`Aborted running handler due to event timeout`, {
          event_result: result,
          timeout_seconds,
          cause: timeout_error,
        })
        result._markError(aborted_error)
        result._signalAbort(aborted_error)
        continue
      }
      const cancelled_error = new EventHandlerCancelledError(`Cancelled pending handler due to event timeout`, {
        event_result: result,
        timeout_seconds,
        cause: timeout_error,
      })
      result._markError(cancelled_error)
    }

    event.event_pending_bus_count = Math.max(0, event.event_pending_bus_count - 1)
    event._markCompleted()
    this._trackCompletedEventTTLDeadlinesAcrossBuses(event)
  }

  private _createEventTimeoutError(
    event: BaseEvent,
    pending_entries: Array<{
      handler: EventHandler
      result: EventResult
    }>,
    timeout_seconds: number
  ): EventHandlerTimeoutError {
    const timeout_anchor =
      pending_entries.find((entry) => entry.result.status === 'started') ??
      pending_entries.find((entry) => entry.result.status === 'pending') ??
      pending_entries[0]!
    return new EventHandlerTimeoutError(
      `${this.toString()}.on(${event.toString()}, ${timeout_anchor.result.handler.toString()}) timed out after ${timeout_seconds}s`,
      {
        event_result: timeout_anchor.result,
        timeout_seconds,
      }
    )
  }

  private async _runHandlersWithTimeout(
    event: BaseEvent,
    pending_entries: Array<{
      handler: EventHandler
      result: EventResult
    }>,
    event_timeout: number | null,
    fn: () => Promise<void>
  ): Promise<void> {
    try {
      if (event_timeout === null || event_timeout <= 0 || pending_entries.length === 0) {
        await fn()
      } else {
        await _runWithTimeout(event_timeout, () => this._createEventTimeoutError(event, pending_entries, event_timeout), fn)
      }
    } catch (error) {
      if (error instanceof EventHandlerTimeoutError) {
        this._finalizeEventTimeout(event, pending_entries, error)
        return
      }
      throw error
    }
  }

  private static _validateOptionalSeconds(value: number | null | undefined, name: string): number | null {
    return validateOptionalSecondsAtLeastMinusOne(name, value) ?? null
  }

  private _eventRetainedByAnyBus(event: BaseEvent): boolean {
    const original_event = event._event_original ?? event
    for (const bus of this.all_instances) {
      if (bus.event_history.get(original_event.event_id) === original_event) {
        return true
      }
    }
    return false
  }

  private _gcEventIfUnretained(event: BaseEvent): void {
    const parent = event.event_parent_id ? this.event_history.get(event.event_parent_id) : undefined
    if (parent) {
      for (const result of parent.event_results.values()) {
        if (result.eventbus_id === this.id) {
          result.event_children = result.event_children.filter((child) => child.event_id !== event.event_id)
        }
      }
    }
    if (!this._eventRetainedByAnyBus(event)) {
      event._gc()
    }
  }

  private _completedEventAgeSeconds(event: BaseEvent): number | null {
    const completed_at = this._completedEventDeadlineBaseMs(event)
    if (completed_at === null) {
      return null
    }
    return Math.max(0, (Date.now() - completed_at) / 1000)
  }

  private _completedEventDeadlineBaseMs(event: BaseEvent): number | null {
    if (event.event_status !== 'completed' || !event.event_completed_at) {
      return null
    }
    const completed_at = Date.parse(event.event_completed_at)
    return Number.isNaN(completed_at) ? null : completed_at
  }

  private _resolveEventTTL(event: BaseEvent): number | null {
    return event.event_ttl ?? this.event_ttl
  }

  private _isCompletedEventExpiredForHistory(event: BaseEvent): boolean {
    const completed_at = this._completedEventDeadlineBaseMs(event)
    const event_ttl = this._resolveEventTTL(event)
    return (
      completed_at !== null && event_ttl !== null && event_ttl >= 0 && (event_ttl === 0 || completed_at + event_ttl * 1000 <= Date.now())
    )
  }

  private _resolveEventResultTTL(event: BaseEvent, result: EventResult): number | null {
    return result.handler.handler_result_ttl ?? event.event_result_ttl ?? this.event_result_ttl
  }

  private _untrackEventTTLDeadline(event_id: string): void {
    this.ttl_deadlines_by_event_id.delete(event_id)
  }

  private _earliestTTLDeadline(event: BaseEvent): number | null {
    const completed_at = this._completedEventDeadlineBaseMs(event)
    if (completed_at === null) {
      return null
    }
    let best_ttl = this._resolveEventTTL(event)
    if (best_ttl !== null && best_ttl < 0) {
      best_ttl = null
    }
    for (const result of event.event_results.values()) {
      if (result.eventbus_id !== this.id) {
        continue
      }
      const result_ttl = this._resolveEventResultTTL(event, result)
      if (result_ttl === null || result_ttl < 0) {
        continue
      }
      best_ttl = best_ttl === null ? result_ttl : Math.min(best_ttl, result_ttl)
    }
    if (best_ttl === null) {
      return null
    }
    if (best_ttl === 0) {
      return 0
    }
    return completed_at + best_ttl * 1000
  }

  private _trackEventTTLDeadline(event: BaseEvent): void {
    const deadline = this._earliestTTLDeadline(event)
    const event_id = event.event_id
    if (deadline === null) {
      this._untrackEventTTLDeadline(event_id)
      return
    }
    if (this.ttl_deadlines_by_event_id.get(event_id) === deadline) {
      return
    }
    this.ttl_deadlines_by_event_id.set(event_id, deadline)
    let lo = 0
    let hi = this.ttl_deadline_queue.length
    while (lo < hi) {
      const mid = Math.floor((lo + hi) / 2)
      if (this.ttl_deadline_queue[mid]![0] <= deadline) {
        lo = mid + 1
      } else {
        hi = mid
      }
    }
    this.ttl_deadline_queue.splice(lo, 0, [deadline, event_id])
  }

  private _trackCompletedEventTTLDeadlinesAcrossBuses(event: BaseEvent): void {
    if (event.event_status !== 'completed') {
      return
    }
    for (const bus of this.all_instances) {
      if (bus.event_history.get(event.event_id) === event) {
        bus._trackEventTTLDeadline(event)
      }
    }
  }

  _trackRuntimeTTLChange(event: BaseEvent): void {
    this._trackCompletedEventTTLDeadlinesAcrossBuses(event)
  }

  private _ttlBackfillPolicySignature(): string {
    const handler_ttls = Array.from(this.handlers.values(), (handler) => `${handler.id}:${handler.handler_result_ttl ?? ''}`).join('|')
    return `${this.event_ttl ?? ''}|${this.event_result_ttl ?? ''}|${handler_ttls}`
  }

  private _ttlBackfillPolicyChanged(): boolean {
    const signature = this._ttlBackfillPolicySignature()
    if (signature === this.ttl_backfill_policy_signature) {
      return false
    }
    this.ttl_backfill_policy_signature = signature
    return true
  }

  private _retrackCompletedHistoryTTLDeadlines(include_policy_backfill: boolean): void {
    const events_by_id = new Map<string, BaseEvent>()
    for (const event_id of this.ttl_deadlines_by_event_id.keys()) {
      const event = this.event_history.get(event_id)
      if (event) {
        events_by_id.set(event_id, event)
      }
    }
    if (include_policy_backfill && this._hasActiveTTLBackfillPolicy()) {
      // Runtime bus/handler TTL policy changes can make old completed events
      // newly eligible before any deadline existed. Do this only when that
      // policy changes; direct event-level TTL edits retrack the one changed event.
      for (const event of this.event_history.values()) {
        if (event.event_status === 'completed') {
          events_by_id.set(event.event_id, event)
        }
      }
    }
    const events = Array.from(events_by_id.values())
    for (const event of events) {
      if (event.event_status === 'completed') {
        this._trackEventTTLDeadline(event)
      }
    }
  }

  private _hasActiveTTLBackfillPolicy(): boolean {
    if ((this.event_ttl !== null && this.event_ttl >= 0) || (this.event_result_ttl !== null && this.event_result_ttl >= 0)) {
      return true
    }
    for (const handler of this.handlers.values()) {
      if (handler.handler_result_ttl !== null && handler.handler_result_ttl !== undefined && handler.handler_result_ttl >= 0) {
        return true
      }
    }
    return false
  }

  private _trimEventHistory(include_ttl: boolean = true): void {
    if (
      this.event_history.max_history_size !== null &&
      (this.event_history.max_history_size === 0 || this.event_history.size > this.event_history.max_history_size)
    ) {
      this.event_history.trimEventHistory({
        on_remove: (candidate_event) => {
          this._untrackEventTTLDeadline(candidate_event.event_id)
          this._gcEventIfUnretained(candidate_event)
        },
      })
    }

    if (!include_ttl) {
      return
    }

    // TTL cleanup is tied to normal bus cleanup points rather than a timer.
    // Normal emits refresh indexed deadlines only. A full history backfill is
    // reserved for bus/handler TTL policy changes, because direct event-level
    // TTL edits retrack their own completed event through BaseEvent accessors.
    this._retrackCompletedHistoryTTLDeadlines(this._ttlBackfillPolicyChanged())
    const now = Date.now()
    while (this.ttl_deadline_queue.length > 0 && this.ttl_deadline_queue[0]![0] <= now) {
      const [expires_at, event_id] = this.ttl_deadline_queue.shift()!
      if (this.ttl_deadlines_by_event_id.get(event_id) !== expires_at) {
        continue
      }
      const event = this.event_history.get(event_id)
      if (!event) {
        this._untrackEventTTLDeadline(event_id)
        continue
      }
      const age_seconds = this._completedEventAgeSeconds(event)
      if (age_seconds === null) {
        this._untrackEventTTLDeadline(event_id)
        continue
      }

      for (const [result_id, result] of Array.from(event.event_results.entries())) {
        if (result.eventbus_id !== this.id) {
          continue
        }
        const result_ttl = this._resolveEventResultTTL(event, result)
        if (result_ttl === null || result_ttl < 0 || age_seconds < result_ttl) {
          continue
        }
        event.event_results.delete(result_id)
      }

      const event_ttl = this._resolveEventTTL(event)
      if (event_ttl === null || event_ttl < 0 || age_seconds < event_ttl) {
        this._trackEventTTLDeadline(event)
        continue
      }
      this.event_history.delete(event_id)
      this._untrackEventTTLDeadline(event_id)
      this._gcEventIfUnretained(event)
    }
  }

  private _settleSkippedHandlerExecution(event: BaseEvent, pending_bus_count_decrement: number = 0): void {
    // Events that skip handler execution still use the normal completion
    // lifecycle so event_path, waiters, parent checks, pending counts, and
    // per-bus TTL pruning stay predictable.
    if (pending_bus_count_decrement > 0) {
      event.event_pending_bus_count = Math.max(0, event.event_pending_bus_count - pending_bus_count_decrement)
    }
    if (event.event_pending_bus_count === 0) {
      event._markCompleted(false)
    }
    this._trackCompletedEventTTLDeadlinesAcrossBuses(event)
    this._trimEventHistory(false)
  }

  private _eventQueuedOrInFlightAcrossBuses(event: BaseEvent): boolean {
    for (const bus of this.all_instances) {
      if (bus.event_history.get(event.event_id) !== event) {
        continue
      }
      if (bus.in_flight_event_ids.has(event.event_id) || bus.queue.indexOf(event) >= 0) {
        return true
      }
    }
    return false
  }

  toJSON(): EventBusJSON {
    const handlers: Record<string, EventHandlerJSON> = {}
    for (const [handler_id, handler] of this.handlers.entries()) {
      handlers[handler_id] = handler.toJSON()
    }

    const handlers_by_key: Record<string, string[]> = {}
    for (const [key, ids] of this.handlers_by_key.entries()) {
      handlers_by_key[key] = [...ids]
    }

    const event_history: Record<string, BaseEventJSON> = {}
    for (const [event_id, event] of this.event_history.entries()) {
      event_history[event_id] = event.toJSON()
    }

    const pending_event_queue: string[] = []
    for (const event of this.pending_event_queue) {
      const event_id = event.event_id
      if (!event_history[event_id]) {
        event_history[event_id] = event.toJSON()
      }
      pending_event_queue.push(event_id)
    }

    return {
      id: this.id,
      name: this.name,
      max_history_size: this.event_history.max_history_size,
      max_history_drop: this.event_history.max_history_drop,
      event_concurrency: this.event_concurrency,
      event_timeout: this.event_timeout,
      event_slow_timeout: this.event_slow_timeout,
      event_ttl: this.event_ttl,
      event_result_ttl: this.event_result_ttl,
      event_handler_concurrency: this.event_handler_concurrency,
      event_handler_completion: this.event_handler_completion,
      event_handler_slow_timeout: this.event_handler_slow_timeout,
      event_handler_detect_file_paths: this.event_handler_detect_file_paths,
      handlers,
      handlers_by_key,
      event_history,
      pending_event_queue,
    }
  }

  private static _stubHandlerFn(): EventHandlerCallable {
    return (() => undefined) as EventHandlerCallable
  }

  private static _upsertHandlerIndex(bus: EventBus, event_pattern: string, handler_id: string): void {
    const ids = bus.handlers_by_key.get(event_pattern)
    if (ids) {
      if (!ids.includes(handler_id)) {
        ids.push(handler_id)
      }
      return
    }
    bus.handlers_by_key.set(event_pattern, [handler_id])
  }

  private static _linkEventResultHandlers(event: BaseEvent, bus: EventBus): void {
    for (const [map_key, result] of Array.from(event.event_results.entries())) {
      const handler_id = result.handler_id
      const existing_handler = bus.handlers.get(handler_id)
      if (existing_handler) {
        result.handler = existing_handler
      } else {
        const source = result.handler
        const handler_entry = EventHandler.fromJSON(
          {
            ...source.toJSON(),
            id: handler_id,
            event_pattern: source.event_pattern || event.event_type,
            eventbus_name: source.eventbus_name || bus.name,
            eventbus_id: source.eventbus_id || bus.id,
          },
          EventBus._stubHandlerFn()
        )
        bus.handlers.set(handler_entry.id, handler_entry)
        EventBus._upsertHandlerIndex(bus, handler_entry.event_pattern, handler_entry.id)
        result.handler = handler_entry
      }

      if (map_key !== handler_id) {
        event.event_results.delete(map_key)
        event.event_results.set(handler_id, result)
      }
    }
  }

  static fromJSON(data: unknown): EventBus {
    if (!data || typeof data !== 'object') {
      throw new Error('EventBus.fromJSON(data) requires an object')
    }
    const record = data as Record<string, unknown>
    const name = typeof record.name === 'string' ? record.name : 'EventBus'
    const options: EventBusOptions = {}

    if (typeof record.id === 'string') options.id = record.id
    if (typeof record.max_history_size === 'number' || record.max_history_size === null) options.max_history_size = record.max_history_size
    if (typeof record.max_history_drop === 'boolean') options.max_history_drop = record.max_history_drop
    if (
      record.event_concurrency === 'global-serial' ||
      record.event_concurrency === 'bus-serial' ||
      record.event_concurrency === 'parallel'
    ) {
      options.event_concurrency = record.event_concurrency
    }
    if (typeof record.event_timeout === 'number' || record.event_timeout === null) options.event_timeout = record.event_timeout
    if (typeof record.event_slow_timeout === 'number' || record.event_slow_timeout === null)
      options.event_slow_timeout = record.event_slow_timeout
    if (typeof record.event_ttl === 'number' || record.event_ttl === null) options.event_ttl = record.event_ttl
    if (typeof record.event_result_ttl === 'number' || record.event_result_ttl === null) options.event_result_ttl = record.event_result_ttl
    if (record.event_handler_concurrency === 'serial' || record.event_handler_concurrency === 'parallel') {
      options.event_handler_concurrency = record.event_handler_concurrency
    }
    if (record.event_handler_completion === 'all' || record.event_handler_completion === 'first') {
      options.event_handler_completion = record.event_handler_completion
    }
    if (typeof record.event_handler_slow_timeout === 'number' || record.event_handler_slow_timeout === null) {
      options.event_handler_slow_timeout = record.event_handler_slow_timeout
    }
    if (typeof record.event_handler_detect_file_paths === 'boolean') {
      options.event_handler_detect_file_paths = record.event_handler_detect_file_paths
    }
    const bus = new EventBus(name, options)

    const raw_handlers = record.handlers ?? {}
    if (!raw_handlers || typeof raw_handlers !== 'object' || Array.isArray(raw_handlers)) {
      throw new Error('EventBus.fromJSON(data) requires handlers as an id-keyed object')
    }
    for (const [handler_id, payload] of Object.entries(raw_handlers as Record<string, unknown>)) {
      if (!payload || typeof payload !== 'object') {
        continue
      }
      const parsed = EventHandler.fromJSON(
        {
          ...(payload as Record<string, unknown>),
          id: typeof (payload as { id?: unknown }).id === 'string' ? (payload as { id: string }).id : handler_id,
        },
        EventBus._stubHandlerFn()
      )
      bus.handlers.set(parsed.id, parsed)
    }

    const raw_handlers_by_key = record.handlers_by_key ?? {}
    if (!raw_handlers_by_key || typeof raw_handlers_by_key !== 'object' || Array.isArray(raw_handlers_by_key)) {
      throw new Error('EventBus.fromJSON(data) requires handlers_by_key as an object')
    }
    bus.handlers_by_key.clear()
    for (const [raw_key, raw_ids] of Object.entries(raw_handlers_by_key as Record<string, unknown>)) {
      if (!Array.isArray(raw_ids)) {
        continue
      }
      const ids = raw_ids.filter((id): id is string => typeof id === 'string')
      bus.handlers_by_key.set(raw_key, ids)
    }

    if (!record.event_history || typeof record.event_history !== 'object' || Array.isArray(record.event_history)) {
      throw new Error('EventBus.fromJSON(data) requires event_history as an id-keyed object')
    }
    for (const [event_id, payload] of Object.entries(record.event_history as Record<string, unknown>)) {
      if (!payload || typeof payload !== 'object') {
        continue
      }
      const event = BaseEvent.fromJSON({
        ...(payload as Record<string, unknown>),
        event_id: typeof (payload as { event_id?: unknown }).event_id === 'string' ? (payload as { event_id: string }).event_id : event_id,
      })
      event.event_bus = bus
      bus.event_history.set(event.event_id, event)
    }

    if (!Array.isArray(record.pending_event_queue)) {
      throw new Error('EventBus.fromJSON(data) requires pending_event_queue as an array of event ids')
    }
    const raw_pending_event_queue = record.pending_event_queue
    const pending_event_ids: string[] = []
    for (const item of raw_pending_event_queue) {
      if (typeof item === 'string') {
        pending_event_ids.push(item)
      }
    }
    bus.pending_event_queue = pending_event_ids
      .map((event_id) => bus.event_history.get(event_id))
      .filter((event): event is BaseEvent => Boolean(event))

    for (const event of bus.event_history.values()) {
      EventBus._linkEventResultHandlers(event, bus)
      bus._trackEventTTLDeadline(event)
    }
    // Reset runtime execution state after restore. Queue/history/handlers are restored,
    // but lock internals should always restart from a clean default state.
    bus.in_flight_event_ids.clear()
    bus.runloop_running = false
    bus.locks.clear()
    bus.find_waiters.clear()

    return bus
  }

  get label(): string {
    return `${this.name}#${this.id.slice(-4)}`
  }

  removeEventFromPendingQueue(event: BaseEvent): number {
    const original_event = event._event_original ?? event
    let removed_count = 0
    for (let index = this.pending_event_queue.length - 1; index >= 0; index -= 1) {
      const queued_event = this.pending_event_queue[index]
      const queued_original = queued_event._event_original ?? queued_event
      if (queued_original.event_id !== original_event.event_id) {
        continue
      }
      this.queue.remove(index)
      removed_count += 1
    }
    return removed_count
  }

  isEventInFlightOrQueued(event_id: string): boolean {
    if (this.in_flight_event_ids.has(event_id)) {
      return true
    }
    for (const queued_event of this.pending_event_queue) {
      const queued_original = queued_event._event_original ?? queued_event
      if (queued_original.event_id === event_id) {
        return true
      }
    }
    return false
  }

  removeEventFromHistory(event_id: string): boolean {
    const removed = this.event_history.delete(event_id)
    if (removed) {
      this._untrackEventTTLDeadline(event_id)
    }
    return removed
  }

  private _raiseIfDestroyed(): void {
    if (this.destroyed) {
      throw new Error(`${this.toString()} has been destroyed and cannot be used again`)
    }
  }

  // destroy the event bus and all its state to allow for garbage collection
  destroy(clear?: boolean): Promise<void>
  destroy(options?: EventBusDestroyOptions): Promise<void>
  destroy(clear_or_options: boolean | EventBusDestroyOptions = true): Promise<void> {
    const clear = typeof clear_or_options === 'object' && clear_or_options !== null ? (clear_or_options.clear ?? true) : clear_or_options
    if (this.destroyed) {
      if (clear) {
        this.handlers.clear()
        this.handlers_by_key.clear()
        this.event_history.clear()
        this.ttl_deadline_queue.length = 0
        this.ttl_deadlines_by_event_id.clear()
        this.middlewares.length = 0
      }
      return Promise.resolve()
    }
    const finish = (): void => {
      this._session?.close(clear)
      this.destroyed = true
      this.all_instances.discard(this)
      this.runloop_running = false
      for (const waiter of Array.from(this.find_waiters)) {
        if (waiter.timeout_id) {
          clearTimeout(waiter.timeout_id)
        }
        this.find_waiters.delete(waiter)
        waiter.resolve(null)
      }
      this.queue.clear()
      this.in_flight_event_ids.clear()
      this.locks.clear()
      if (!clear) {
        return
      }
      this.handlers.clear()
      this.handlers_by_key.clear()
      this.event_history.clear()
      this.ttl_deadline_queue.length = 0
      this.ttl_deadlines_by_event_id.clear()
      this.middlewares.length = 0
    }
    finish()
    return Promise.resolve()
  }
  on<T extends BaseEvent>(event_pattern: EventClass<T>, handler: EventHandlerCallable<T>, options?: Partial<EventHandler>): EventHandler
  on<T extends BaseEvent>(
    event_pattern: string | '*',
    handler: UntypedEventHandlerFunction<T>,
    options?: Partial<EventHandler>
  ): EventHandler
  on(
    event_pattern: EventPattern | '*',
    handler: EventHandlerCallable | UntypedEventHandlerFunction,
    options: Partial<EventHandler> = {}
  ): EventHandler {
    this._raiseIfDestroyed()
    const normalized_key = normalizeEventPattern(event_pattern) // get string event_type or '*'
    const handler_name = EventHandler.handlerNameFromCallable(handler as EventHandlerCallable)
    const handler_entry = new EventHandler({
      handler: handler as EventHandlerCallable,
      handler_name,
      handler_registered_at: monotonicDatetime(),
      event_pattern: normalized_key,
      eventbus_name: this.name,
      eventbus_id: this.id,
      ...options,
    })
    if (this.event_handler_detect_file_paths) {
      // optionally perform (expensive) file path detection for the handler using Error().stack introspection
      // makes logs much more useful for debugging, but is expensive to do if not needed
      handler_entry._detectHandlerFilePath()
    }

    this._session?.register(handler_entry)
    this.handlers.set(handler_entry.id, handler_entry)
    const ids = this.handlers_by_key.get(handler_entry.event_pattern)
    if (ids) ids.push(handler_entry.id)
    else this.handlers_by_key.set(handler_entry.event_pattern, [handler_entry.id])
    this.scheduleMicrotask(() => {
      void this._onBusHandlersChange(handler_entry, true)
    })
    return handler_entry
  }

  off<T extends BaseEvent>(event_pattern: EventPattern<T> | '*', handler?: EventHandlerCallable<T> | string | EventHandler): void {
    this._raiseIfDestroyed()
    const normalized_key = normalizeEventPattern(event_pattern)
    if (typeof handler === 'object' && handler instanceof EventHandler && handler.id !== undefined) {
      handler = handler.id
    }
    const match_by_id = typeof handler === 'string'
    for (const entry of this.handlers.values()) {
      if (entry.event_pattern !== normalized_key) {
        continue
      }
      const handler_id = entry.id
      if (handler === undefined || (match_by_id ? handler_id === handler : entry.handler === (handler as EventHandlerCallable))) {
        this._session?.unregister(handler_id)
        this.handlers.delete(handler_id)
        this._removeIndexedHandler(entry.event_pattern, handler_id)
        this.scheduleMicrotask(() => {
          void this._onBusHandlersChange(entry, false)
        })
      }
    }
  }

  emit<T extends BaseEvent>(event: T): T {
    this._raiseIfDestroyed()
    const original_event = event._event_original ?? event // if event is a bus-scoped proxy already, get the original underlying event object
    const current_result = this.locks._getRawActiveHandlerResultForCurrentAsyncContext()
    if (
      current_result &&
      current_result.status !== 'pending' &&
      current_result.status !== 'started' &&
      (current_result.error instanceof EventHandlerTimeoutError ||
        current_result.error instanceof EventHandlerCancelledError ||
        current_result.error instanceof EventHandlerAbortedError)
    ) {
      return original_event as T
    }
    if (!original_event.event_bus) {
      // if we are the first bus to emit this event, set the event_bus property on the original event object
      original_event.event_bus = this
    }
    if (!Array.isArray(original_event.event_path)) {
      original_event.event_path = []
    }
    if (original_event._getDispatchContext() === undefined) {
      // when used in fastify/nextjs/other contexts with tracing based on AsyncLocalStorage in node
      // we want to capture the context at the emit site and use it when running handlers
      // because events may be handled async in a separate context than the emit site
      original_event._setDispatchContext(captureAsyncContext())
    }
    if (this._session) {
      this._session.emit(original_event)
      return original_event as T
    }
    const should_skip_handler_execution = original_event._shouldSkipHandlerExecution()
    const already_in_event_path = original_event.event_path.includes(this.label)
    const already_processed_on_bus = this._hasProcessedEvent(original_event)
    const history_event = this.event_history.get(original_event.event_id)
    const already_seen_on_bus = already_in_event_path || history_event !== undefined || already_processed_on_bus
    const ttl_event = history_event ?? original_event
    if (already_seen_on_bus && this._isCompletedEventExpiredForHistory(ttl_event)) {
      this.event_history.delete(ttl_event.event_id)
      this._untrackEventTTLDeadline(ttl_event.event_id)
      this._gcEventIfUnretained(ttl_event)
      return this._getEventProxyScopedToThisBus(original_event) as T
    }
    if (already_in_event_path || already_processed_on_bus) {
      if (should_skip_handler_execution) {
        this.event_history.addEvent(original_event)
        this._resolveFindWaiters(original_event)
        this._settleSkippedHandlerExecution(original_event, 0)
      }
      return this._getEventProxyScopedToThisBus(original_event) as T
    }

    if (!already_in_event_path) {
      original_event.event_path.push(this.label)
    }

    if (original_event.event_parent_id && original_event.event_emitted_by_handler_id) {
      const parent_result = original_event.event_parent?.event_results.get(original_event.event_emitted_by_handler_id)
      if (parent_result) {
        parent_result._linkEmittedChildEvent(original_event)
      }
    }

    this._trimEventHistory(false)
    if (
      this.event_history.max_history_size !== null &&
      this.event_history.max_history_size > 0 &&
      !this.event_history.max_history_drop &&
      this.event_history.size >= this.event_history.max_history_size
    ) {
      throw new Error(
        `${this.toString()}.emit(${original_event.event_type}) rejected: history limit reached (${this.event_history.size}/${this.event_history.max_history_size}); set event_history.max_history_drop=true to drop old history instead.`
      )
    }

    this.event_history.addEvent(original_event)
    this._trimEventHistory()
    this._resolveFindWaiters(original_event)

    if (should_skip_handler_execution) {
      original_event.event_pending_bus_count += 1
      this._settleSkippedHandlerExecution(original_event, 1)
      return this._getEventProxyScopedToThisBus(original_event) as T
    }

    original_event.event_pending_bus_count += 1
    this.queue.push(original_event)
    original_event._notifyDispatchChange()
    if (this.locks.getLockForEvent(original_event) === null) {
      this._startParallelEventTaskFromQueue(original_event)
    } else {
      this._startRunloop()
    }

    return this._getEventProxyScopedToThisBus(original_event) as T
  }

  // alias for emit
  dispatch<T extends BaseEvent>(event: T): T {
    return this.emit(event)
  }

  // find a recent event or wait for a future event that matches some criteria
  find(event_pattern: '*', options?: FindOptions<BaseEvent>): Promise<BaseEvent | null>
  find(event_pattern: '*', where: (event: BaseEvent) => boolean, options?: FindOptions<BaseEvent>): Promise<BaseEvent | null>
  find<T extends BaseEvent>(event_pattern: EventPattern<T>, options?: FindOptions<T>): Promise<T | null>
  find<T extends BaseEvent>(event_pattern: EventPattern<T>, where: (event: T) => boolean, options?: FindOptions<T>): Promise<T | null>
  async find<T extends BaseEvent>(
    event_pattern: EventPattern<T> | '*',
    where_or_options: ((event: T) => boolean) | FindOptions<T> = {},
    maybe_options: FindOptions<T> = {}
  ): Promise<T | null> {
    const where = typeof where_or_options === 'function' ? where_or_options : () => true
    const options = typeof where_or_options === 'function' ? maybe_options : where_or_options
    if (this._session && typeof where_or_options !== 'function') {
      const { limit, ...fields } = options
      const matches = await this._session.filter<T>(
        event_pattern,
        { ...fields, limit: 1 } as FilterOptions<T>,
        limit === undefined ? undefined : (event) => Reflect.get(event, 'limit') === limit
      )
      return matches[0] ?? null
    }
    // `limit` field-equality filter would collide with filter()'s cap arg; route it through `where`.
    let effective_where = where
    let effective_options: FindOptions<T> = options
    if (Object.prototype.hasOwnProperty.call(options, 'limit')) {
      const { limit: limit_field_value, ...rest } = options as FindOptions<T> & { limit: unknown }
      const inner_where = where
      effective_where = (event: T) => (event as unknown as Record<string, unknown>).limit === limit_field_value && inner_where(event)
      effective_options = rest as unknown as FindOptions<T>
    }
    const results = await this.filter(event_pattern as EventPattern<T> | '*', effective_where, { ...effective_options, limit: 1 })
    return results.length > 0 ? results[0] : null
  }

  // same as find() but returns the list of all matching events (newest to oldest)
  // optional `limit` arg caps the number of results returned
  filter(event_pattern: '*', options?: FilterOptions<BaseEvent>): Promise<BaseEvent[]>
  filter(event_pattern: '*', where: (event: BaseEvent) => boolean, options?: FilterOptions<BaseEvent>): Promise<BaseEvent[]>
  filter<T extends BaseEvent>(event_pattern: EventPattern<T>, options?: FilterOptions<T>): Promise<T[]>
  filter<T extends BaseEvent>(event_pattern: EventPattern<T>, where: (event: T) => boolean, options?: FilterOptions<T>): Promise<T[]>
  async filter<T extends BaseEvent>(
    event_pattern: EventPattern<T> | '*',
    where_or_options: ((event: T) => boolean) | FilterOptions<T> = {},
    maybe_options: FilterOptions<T> = {}
  ): Promise<T[]> {
    this._raiseIfDestroyed()
    const where = typeof where_or_options === 'function' ? where_or_options : () => true
    const options = typeof where_or_options === 'function' ? maybe_options : where_or_options
    if (this._session) {
      return this._session.filter<T>(event_pattern, options, typeof where_or_options === 'function' ? where : undefined)
    }
    const matches = await this.event_history.filter(event_pattern as EventPattern<T> | '*', where, {
      ...options,
      event_is_child_of: (event, ancestor) => this.eventIsChildOf(event, ancestor),
      wait_for_future_match: (normalized_event_pattern, matches_fn, future) =>
        this._waitForFutureMatch(normalized_event_pattern, matches_fn, future),
    })
    return matches.map((match) => this._getEventProxyScopedToThisBus(match) as T)
  }

  private async _waitForFutureMatch(
    event_pattern: string | '*',
    matches: (event: BaseEvent) => boolean,
    future: boolean | number
  ): Promise<BaseEvent | null> {
    if (future === false) {
      return null
    }
    return await new Promise<BaseEvent | null>((resolve) => {
      const waiter: EphemeralFindEventHandler = {
        event_pattern,
        matches,
        resolve: (event) => resolve(event),
      }
      if (future !== true) {
        const timeout_ms = Math.max(0, Number(future)) * 1000
        waiter.timeout_id = setTimeout(() => {
          this.find_waiters.delete(waiter)
          resolve(null)
        }, timeout_ms)
      }
      this.find_waiters.add(waiter)
    })
  }

  async waitUntilIdle(timeout: number | null = null): Promise<boolean> {
    this._raiseIfDestroyed()
    if (this._session) return this._session.waitUntilIdle(timeout)
    return await this.locks.waitForIdle(timeout)
  }

  // Weak idle check: only checks if handlers are idle, doesnt check that the queue is empty
  isIdle(): boolean {
    for (const event of this.event_history.values()) {
      if (event.event_status === 'completed') {
        continue
      }
      for (const result of event.event_results.values()) {
        if (result.eventbus_id !== this.id) {
          continue
        }
        if (result.status === 'pending' || result.status === 'started') {
          return false
        }
      }
    }
    return true // no handlers are pending or started
  }

  // Stronger idle check: no queued work, no in-flight processing, _runloop not
  // active, and no handlers pending/running for this bus.
  isIdleAndQueueEmpty(): boolean {
    return this.pending_event_queue.length === 0 && this.in_flight_event_ids.size === 0 && this.isIdle() && !this.runloop_running
  }

  eventIsChildOf(child_event: BaseEvent, parent_event: BaseEvent): boolean {
    if (child_event.event_id === parent_event.event_id) {
      return false
    }

    let current_parent_id = child_event.event_parent_id
    while (current_parent_id) {
      if (current_parent_id === parent_event.event_id) {
        return true
      }
      const parent = this.event_history.get(current_parent_id)
      if (!parent) {
        return false
      }
      current_parent_id = parent.event_parent_id
    }
    return false
  }

  eventIsParentOf(parent_event: BaseEvent, child_event: BaseEvent): boolean {
    return this.eventIsChildOf(child_event, parent_event)
  }

  // return a full detailed tree diagram of all events and results on this bus
  logTree(): string {
    return logTree(this)
  }

  // Resolve an event id from this bus first, then across all known buses.
  findEventById(event_id: string): BaseEvent | null {
    return this.event_history.get(event_id) ?? this.all_instances.findEventById(event_id)
  }

  private _startRunloop(): void {
    this._raiseIfDestroyed()
    if (this.runloop_running) {
      return
    }
    this.runloop_running = true
    this.scheduleMicrotask(() => {
      void this._runloop()
    })
  }

  private _startParallelEventTaskFromQueue(event: BaseEvent): void {
    if (this.in_flight_event_ids.has(event.event_id)) {
      return
    }
    const queue_index = this.queue.indexOf(event)
    if (queue_index >= 0) {
      this.queue.remove(queue_index)
    } else if (event.event_status === 'completed') {
      return
    }
    this.in_flight_event_ids.add(event.event_id)
    this.scheduleMicrotask(() => {
      void this._processEvent(event)
    })
  }

  // schedule the processing of an event on the event bus by its normal _runloop
  // optionally using a pre-acquired lock if we're inside handling of a parent event
  private async _processEvent(
    event: BaseEvent,
    options: {
      bypass_event_locks?: boolean
      pre_acquired_lock?: AsyncLock | null
    } = {}
  ): Promise<void> {
    let pending_entries: Array<{
      handler: EventHandler
      result: EventResult
    }> = []
    try {
      if (this._hasProcessedEvent(event)) {
        this._settleSkippedHandlerExecution(event, 1)
        return
      }
      const scoped_event = this._getEventProxyScopedToThisBus(event)
      await this._onEventChange(scoped_event, 'pending')
      event._markStarted()
      pending_entries = event._createPendingHandlerResults(this)
      const resolved_event_timeout = event.event_timeout ?? this.event_timeout
      const resolved_event_slow_timeout = event.event_slow_timeout ?? this.event_slow_timeout
      if (this.middlewares.length > 0) {
        for (const entry of pending_entries) {
          await this._onEventResultChange(scoped_event, entry.result, 'pending')
        }
      }
      await this.locks._runWithEventLock(
        event,
        () =>
          this._runHandlersWithTimeout(event, pending_entries, resolved_event_timeout, () =>
            _runWithSlowMonitor(event._createSlowEventWarningTimer(resolved_event_slow_timeout, this.name), () =>
              scoped_event._runHandlers(pending_entries, resolved_event_timeout)
            )
          ),
        options
      )
      this._settleSkippedHandlerExecution(event, 1)
    } finally {
      if (options.pre_acquired_lock) {
        options.pre_acquired_lock.release()
      }
      this.in_flight_event_ids.delete(event.event_id)
      event._notifyDispatchChange()
      this.locks._notifyIdleListeners()
    }
  }

  // Called when a handler does `await child.now()` — processes the child event
  // immediately ("queue-jump") instead of waiting for the _runloop to pick it up.
  //
  // Yield-and-reacquire: if the calling handler holds a handler concurrency lock,
  // we temporarily release it so child handlers on the same bus can acquire it
  // (preventing deadlock for serial handler mode). We re-acquire after
  // the child completes so the parent handler can continue with the lock held.
  async _processEventImmediately<T extends BaseEvent>(event: T, handler_result?: EventResult): Promise<T> {
    const original_event = event._event_original ?? event
    // Find the handler result for the current await call site. Proxy-provided
    // context covers event.emit(...); async-local context lets awaited bus.emit(...)
    // events queue-jump without implicitly changing their parentage.
    const proxy_result = handler_result?.status === 'started' ? handler_result : undefined
    const currently_active_event_result = proxy_result ?? this.locks._getActiveHandlerResultForCurrentAsyncContext()
    if (!currently_active_event_result) {
      const event_lock = this.locks.getLockForEvent(original_event)
      const can_process_queue_head_normally =
        this.queue.get(0) === original_event &&
        !this.locks._isPaused() &&
        !this.in_flight_event_ids.has(original_event.event_id) &&
        !this._hasProcessedEvent(original_event) &&
        (event_lock === null || event_lock.in_use === 0)
      if (can_process_queue_head_normally) {
        let pre_acquired_lock: AsyncLock | null = null
        if (event_lock) {
          await event_lock.acquire()
          pre_acquired_lock = event_lock
        }
        const queue_head = this.pending_event_queue[0]
        const queue_head_original = queue_head?._event_original ?? queue_head
        if (
          queue_head_original === original_event &&
          !this.locks._isPaused() &&
          !this.in_flight_event_ids.has(original_event.event_id) &&
          !this._hasProcessedEvent(original_event)
        ) {
          this.queue.remove(0)
          this.in_flight_event_ids.add(original_event.event_id)
          await this._processEvent(original_event, {
            bypass_event_locks: true,
            pre_acquired_lock,
          })
          if (original_event.event_status !== 'completed') {
            await this._processEventImmediatelyAcrossBuses(original_event)
          }
          return event
        }
        pre_acquired_lock?.release()
      }
      await this._processEventImmediatelyAcrossBuses(original_event)
      return event
    }

    const active_parent = currently_active_event_result.event._event_original ?? currently_active_event_result.event
    const is_child_of_active_handler =
      original_event.event_parent_id === active_parent.event_id &&
      original_event.event_emitted_by_handler_id === currently_active_event_result.handler_id &&
      currently_active_event_result.event_children.some((child) => (child._event_original ?? child).event_id === original_event.event_id)
    if (is_child_of_active_handler) {
      original_event.event_blocks_parent_completion = true
    }

    // Serial event modes need the runloop paused while the queue-jumped child
    // runs so queued siblings cannot overshoot the suspended parent handler.
    // Parallel events have no event lock, so pausing here would incorrectly
    // block later parallel work emitted by the same parent.
    if (this.locks.getLockForEvent(original_event) !== null) {
      currently_active_event_result._ensureQueueJumpPause(this)
    }
    if (original_event.event_status === 'completed' && !this._eventQueuedOrInFlightAcrossBuses(original_event)) {
      return event
    }

    // re-endter event-level handler lock if needed
    if (currently_active_event_result._lock) {
      await currently_active_event_result._lock.runQueueJump(this._processEventImmediatelyAcrossBuses.bind(this, original_event))
      return event
    }

    await this._processEventImmediatelyAcrossBuses(original_event)
    return event
  }

  // Processes a queue-jumped event across all buses that have it emitted.
  // Called from _processEventImmediately after the parent handler's lock has been yielded.
  private async _processEventImmediatelyAcrossBuses(event: BaseEvent): Promise<void> {
    if (event.event_status === 'completed' && !this._eventQueuedOrInFlightAcrossBuses(event)) {
      return
    }

    // Determine which event lock the initiating bus resolves to, so we can
    // detect when other buses share the same instance (global-serial).
    const initiating_event_lock = this.locks.getLockForEvent(event)

    for (;;) {
      // Use event_path ordering to pick candidate buses and filter out buses
      // that haven't seen the event or already processed it. Forwarding
      // handlers can append new buses while this method is already running, so
      // this list must be rebuilt until the event is fully complete.
      const ordered: EventBus[] = []
      const seen = new Set<EventBus>()
      const event_path = Array.isArray(event.event_path) ? event.event_path : []
      for (const label of event_path) {
        for (const bus of this.all_instances) {
          if (bus.label !== label) {
            continue
          }
          if (!bus.event_history.has(event.event_id)) {
            continue
          }
          if (bus._hasProcessedEvent(event)) {
            continue
          }
          if (!seen.has(bus)) {
            ordered.push(bus)
            seen.add(bus)
          }
        }
      }
      if (!seen.has(this) && this.event_history.has(event.event_id) && !this._hasProcessedEvent(event)) {
        ordered.push(this)
      }

      const pause_releases: Array<() => void> = []
      let processed_bus = false
      try {
        for (const bus of ordered) {
          if (bus !== this) {
            pause_releases.push(bus.locks._requestRunloopPause())
          }
        }

        for (const bus of ordered) {
          const index = bus.queue.indexOf(event)
          if (index >= 0) {
            bus.queue.remove(index)
          }
          // The JS runloop acquires its lock before dequeueing, so
          // in-flight work has already passed the reentry point.
          if (!core.abxbus_claim_event(!bus._hasProcessedEvent(event), false, bus.in_flight_event_ids.has(event.event_id))) {
            continue
          }
          bus.in_flight_event_ids.add(event.event_id)
          processed_bus = true

          // Bypass event lock on the initiating bus (we're already inside a handler
          // that acquired it). For other buses, only bypass if they resolve to the same
          // lock instance (global-serial shares one lock across all buses).
          const bus_event_lock = bus.locks.getLockForEvent(event)
          const should_bypass_event_lock = Boolean(
            core.abxbus_bypass_event_lock(0, bus === this, initiating_event_lock !== null && bus_event_lock === initiating_event_lock)
          )

          await bus._processEvent(event, {
            bypass_event_locks: should_bypass_event_lock,
          })
        }
      } finally {
        for (const release of pause_releases) {
          release()
        }
      }

      if (event.event_status === 'completed') {
        return
      }
      if (!processed_bus) {
        // Only forwarding, dispatch release or completion can change which
        // bus can claim this event. Do not poll the global registry.
        await event._waitForDispatchChange()
      }
    }
  }

  private async _runloop(): Promise<void> {
    for (;;) {
      while (this.queue.length > 0) {
        await Promise.resolve()
        if (this.locks._isPaused()) {
          await this.locks._waitUntilRunloopResumed()
          continue
        }
        const next_event = this.queue.get(0)
        if (!next_event) {
          continue
        }
        const original_event = next_event._event_original ?? next_event
        if (this._hasProcessedEvent(original_event)) {
          this.queue.remove(0)
          this._settleSkippedHandlerExecution(original_event, 1)
          continue
        }
        let pre_acquired_lock: AsyncLock | null = null
        const event_lock = this.locks.getLockForEvent(original_event)
        if (event_lock) {
          await event_lock.acquire()
          pre_acquired_lock = event_lock
        }
        // Queue head may have changed while waiting for the lock
        // (e.g. now() processing the head immediately). Revalidate
        // before mutating the queue to avoid removing the wrong event.
        const current_head = this.queue.get(0)
        const current_head_original = current_head?._event_original ?? current_head
        if (current_head_original !== original_event) {
          if (pre_acquired_lock) {
            pre_acquired_lock.release()
          }
          continue
        }
        this.queue.remove(0)
        if (this.in_flight_event_ids.has(original_event.event_id)) {
          if (pre_acquired_lock) {
            pre_acquired_lock.release()
          }
          continue
        }
        this.in_flight_event_ids.add(original_event.event_id)
        void this._processEvent(original_event, {
          bypass_event_locks: true,
          pre_acquired_lock,
        })
        await Promise.resolve()
      }
      this.runloop_running = false
      if (this.pending_event_queue.length > 0) {
        this._startRunloop()
        return
      }
      this.locks._notifyIdleListeners()
      return
    }
  }

  // check if an event has been processed (and completed) by this bus
  _hasProcessedEvent(event: BaseEvent): boolean {
    const results = Array.from(event.event_results.values()).filter((result) => result.eventbus_id === this.id)
    if (results.length === 0) {
      return false
    }
    return results.every((result) => result.status === 'completed' || result.status === 'error')
  }

  // get a proxy wrapper around an Event that will automatically link emitted child events to this bus and handler
  // proxy is what gets passed into the handler, if handler does event.emit(...) to dispatch child events,
  // the proxy auto-sets event.parent_event_id and event.event_emitted_by_handler_id
  _getEventProxyScopedToThisBus<T extends BaseEvent>(event: T, handler_result?: EventResult): T {
    const original_event = event._event_original ?? event
    const bus = this
    const parent_event_id = original_event.event_id
    const bus_proxy = new Proxy(bus, {
      get(target, prop, receiver) {
        if (prop === '_processEventImmediately') {
          const runner = Reflect.get(target, prop, receiver) as EventBus['_processEventImmediately']
          const process_event_immediately = <TChild extends BaseEvent>(child_event: TChild): Promise<TChild> => {
            return runner.call(target, child_event, handler_result) as Promise<TChild>
          }
          return process_event_immediately
        }
        if (prop === 'dispatch' || prop === 'emit') {
          const emit_child_event = <TChild extends BaseEvent>(child_event: TChild): TChild => {
            const original_child = child_event._event_original ?? child_event
            const handler_result_is_terminal = handler_result && handler_result.status !== 'pending' && handler_result.status !== 'started'
            if (
              handler_result_is_terminal &&
              (handler_result.error instanceof EventHandlerTimeoutError ||
                handler_result.error instanceof EventHandlerCancelledError ||
                handler_result.error instanceof EventHandlerAbortedError)
            ) {
              return original_child as TChild
            }
            if (handler_result && !handler_result_is_terminal) {
              handler_result._linkEmittedChildEvent(original_child)
            } else if (!original_child.event_parent_id && original_child.event_id !== parent_event_id) {
              // fallback for non-handler scoped emit/dispatch
              original_child.event_parent_id = parent_event_id
            }
            const dispatcher = Reflect.get(target, prop, receiver) as EventBus['dispatch']
            const dispatched = dispatcher.call(target, original_child)
            return target._getEventProxyScopedToThisBus(dispatched as TChild, handler_result)
          }
          return emit_child_event
        }
        return Reflect.get(target, prop, receiver)
      },
    })
    const scoped = new Proxy(original_event, {
      get(target, prop, receiver) {
        if (prop === 'event_bus') {
          return bus_proxy
        }
        if (prop === '_event_original') {
          return target
        }
        return Reflect.get(target, prop, receiver)
      },
      set(target, prop, value) {
        if (prop === 'event_bus') {
          return true
        }
        return Reflect.set(target, prop, value, target)
      },
      has(target, prop) {
        if (prop === 'event_bus') {
          return true
        }
        if (prop === '_event_original') {
          return true
        }
        return Reflect.has(target, prop)
      },
    })

    return scoped as T
  }

  private _resolveFindWaiters(event: BaseEvent): void {
    for (const waiter of Array.from(this.find_waiters)) {
      if ((waiter.event_pattern !== '*' && event.event_type !== waiter.event_pattern) || !waiter.matches(event)) {
        continue
      }
      if (waiter.timeout_id) {
        clearTimeout(waiter.timeout_id)
      }
      this.find_waiters.delete(waiter)
      waiter.resolve(event)
    }
  }

  _getHandlersForEvent(event: BaseEvent): EventHandler[] {
    const handlers: EventHandler[] = []
    for (const key of [event.event_type, '*']) {
      const ids = this.handlers_by_key.get(key)
      if (!ids) continue
      for (const id of ids) {
        const entry = this.handlers.get(id)
        if (entry) handlers.push(entry)
      }
    }
    return handlers
  }

  private _removeIndexedHandler(event_pattern: string | '*', handler_id: string): void {
    const ids = this.handlers_by_key.get(event_pattern)
    if (!ids) return
    const idx = ids.indexOf(handler_id)
    if (idx < 0) return
    ids.splice(idx, 1)
    if (ids.length === 0) this.handlers_by_key.delete(event_pattern)
  }
}
