import { v7 as uuidv7 } from 'uuid'

import { z } from 'zod'

import { BaseEvent } from './BaseEvent.js'
import { core } from './core.js'
import type { EventBus } from './EventBus.js'
import { EventHandler, EventHandlerCancelledError, EventHandlerResultSchemaError, EventHandlerTimeoutError } from './EventHandler.js'
import { withResolvers, type HandlerLock } from './LockManager.js'
import type { Deferred } from './LockManager.js'
import type { EventHandlerCallable, EventResultType } from './types.js'
import { isZodSchema } from './types.js'
import { _runWithAsyncContext } from './async_context.js'
import { RetryTimeoutError } from './retry.js'
import { handlerTransition, monotonicDatetime } from './helpers.js'

// More precise than event.event_status, includes separate 'error' state for handlers that throw errors during execution
export type EventResultStatus = 'pending' | 'started' | 'completed' | 'error'
const resultStatuses = ['pending', 'started', 'completed', 'error'] as const

export const EventResultJSONSchema = z
  .object({
    id: z.string(),
    status: z.enum(['pending', 'started', 'completed', 'error']),
    event_id: z.string(),
    handler_id: z.string(),
    handler_name: z.string(),
    handler_file_path: z.string().nullable().optional(),
    handler_timeout: z.number().nonnegative().nullable().optional(),
    handler_slow_timeout: z.number().nonnegative().nullable().optional(),
    handler_result_ttl: z.number().gte(-1).nullable().optional(),
    handler_registered_at: z.string().datetime().optional(),
    handler_event_pattern: z.union([z.string(), z.literal('*')]).optional(),
    eventbus_name: z.string(),
    eventbus_id: z.string().uuid(),
    started_at: z.string().datetime().nullable().optional(),
    completed_at: z.string().datetime().nullable().optional(),
    result: z.unknown().optional(),
    error: z.unknown().optional(),
    event_children: z.array(z.string()),
  })
  .strict()

export type EventResultJSON = z.infer<typeof EventResultJSONSchema>

// Object that tracks the pending or completed execution of a single event handler
export class EventResult<TEvent extends BaseEvent = BaseEvent> {
  id: string // unique uuidv7 identifier for the event result
  status: EventResultStatus // 'pending', 'started', 'completed', or 'error'
  event: TEvent // the Event that the handler is processing
  handler: EventHandler // the EventHandler object that going to process the event
  started_at: string | null
  completed_at: string | null
  result?: EventResultType<TEvent> // parsed return value from the event handler
  error?: unknown // error object thrown by the event handler, or null if the handler completed successfully
  event_children: BaseEvent[] // list of emitted child events

  // Abort signal: created when handler starts, rejected by _signalAbort() to
  // interrupt runHandler's await via Promise.race.
  _abort: Deferred<never> | null
  // Handler lock: tracks ownership of the handler concurrency lock
  // during handler execution. Set by runHandler(), used by
  // _processEventImmediately for yield-and-reacquire during queue-jumps.
  _lock: HandlerLock | null
  // Runloop pause releases keyed by bus for queue-jump; released when handler exits.
  _queue_jump_pause_releases: Map<EventBus, () => void> | null

  constructor(params: { event: TEvent; handler: EventHandler }) {
    this.id = uuidv7()
    this.status = 'pending'
    this.event = params.event
    this.handler = params.handler
    this.started_at = null
    this.completed_at = null
    this.result = undefined
    this.error = undefined
    this.event_children = []
    this._abort = null
    this._lock = null
    this._queue_jump_pause_releases = null
  }

  toString(): string {
    return `${this.result ?? 'null'} (${this.status})`
  }

  get event_id(): string {
    return this.event.event_id
  }

  get bus(): EventBus {
    const original_event = this.event._event_original ?? this.event
    const dispatch_bus = original_event.event_bus ?? this.event.event_bus!
    return dispatch_bus.all_instances.findBusById(this.handler.eventbus_id) ?? dispatch_bus
  }

  get handler_id(): string {
    return this.handler.id
  }

  get handler_name(): string {
    return this.handler.handler_name
  }

  get handler_file_path(): string | null {
    return this.handler.handler_file_path
  }

  get eventbus_name(): string {
    return this.handler.eventbus_name
  }

  get eventbus_id(): string {
    return this.handler.eventbus_id
  }

  get eventbus_label(): string {
    return `${this.handler.eventbus_name}#${this.handler.eventbus_id.slice(-4)}`
  }

  private getHookBus(): EventBus | undefined {
    const root_bus = this.event.event_bus
    if (!root_bus) {
      return undefined
    }
    return root_bus.all_instances.findBusById(this.eventbus_id) ?? root_bus
  }

  private async _notifyStatusHook(status: 'started' | 'completed'): Promise<void> {
    const hook_bus = this.getHookBus()
    if (!hook_bus) {
      return
    }
    const event_for_hook = hook_bus._getEventProxyScopedToThisBus(this.event._event_original ?? this.event, this)
    await hook_bus.onEventResultChange(event_for_hook, this, status)
  }

  // shortcut for the result value so users can do event_result.value instead of event_result.result
  get value(): EventResultType<TEvent> | undefined {
    return this.result
  }

  // Per-result schema reference derives from the parent event schema.
  // It is intentionally not serialized with each EventResult to avoid duplication.
  get result_type(): TEvent['event_result_type'] {
    const original_event = this.event._event_original ?? this.event
    return original_event.event_result_type as TEvent['event_result_type']
  }

  // Link a child event emitted by this handler run to the parent event/result.
  _linkEmittedChildEvent(child_event: BaseEvent): void {
    const original_child = child_event._event_original ?? child_event
    const parent_event = this.event._event_original ?? this.event
    if (original_child.event_id === parent_event.event_id) {
      return
    }
    if (!original_child.event_parent_id) {
      original_child.event_parent_id = parent_event.event_id
    }
    if (!original_child.event_emitted_by_handler_id) {
      original_child.event_emitted_by_handler_id = this.handler_id
    }
    if (!this.event_children.some((child) => child.event_id === original_child.event_id)) {
      this.event_children.push(original_child)
    }
  }

  // Get the raw return value from the handler, even if it threw an error / failed validation
  get raw_value(): EventResultType<TEvent> | undefined {
    if (this.error && (this.error as any).raw_value !== undefined) {
      return (this.error as any).raw_value
    }
    return this.result
  }

  // Resolve handler timeout in seconds using event-local values plus the executing bus defaults.
  get handler_timeout(): number | null {
    const original = this.event._event_original ?? this.event
    return (
      core.abxbus_handler_timeout(
        this.handler.handler_timeout ?? -1,
        original.event_handler_timeout ?? 0,
        core.abxbus_event_timeout(original.event_timeout ?? -1, this.bus.event_timeout ?? 0)
      ) || null
    )
  }

  // Resolve slow handler warning threshold in seconds using event-local values plus the executing bus defaults.
  get handler_slow_timeout(): number | null {
    const original = this.event._event_original ?? this.event

    const slow = core.abxbus_handler_slow_timeout(
      this.handler.handler_slow_timeout ?? -1,
      original.event_handler_slow_timeout ?? -1,
      this.bus.event_handler_slow_timeout ?? -1
    )
    return slow < 0 ? null : slow
  }

  // Create a slow-handler warning timer that logs if the handler runs too long.
  _createSlowHandlerWarningTimer(effective_timeout: number | null): ReturnType<typeof setTimeout> | null {
    const handler_warn_timeout = this.handler_slow_timeout
    if (handler_warn_timeout === null || !core.abxbus_should_warn(handler_warn_timeout, effective_timeout ?? 0)) {
      return null
    }
    const warn_ms = handler_warn_timeout * 1000
    const event = this.event._event_original ?? this.event
    const bus_name = this.handler.eventbus_name
    const started_at_ms = performance.now()
    return setTimeout(() => {
      if (this.status !== 'started') {
        return
      }
      const elapsed_ms = performance.now() - started_at_ms
      const elapsed_seconds = (elapsed_ms / 1000).toFixed(1)
      console.warn(
        `[abxbus] Slow event handler: ${bus_name}.on(${event.toString()}, ${this.handler.toString()}) still running after ${elapsed_seconds}s`
      )
    }, warn_ms)
  }

  _ensureQueueJumpPause(bus: EventBus): void {
    if (!this._queue_jump_pause_releases) {
      this._queue_jump_pause_releases = new Map()
    }
    if (this._queue_jump_pause_releases.has(bus)) {
      return
    }
    this._queue_jump_pause_releases.set(bus, bus.locks._requestRunloopPause())
  }

  _releaseQueueJumpPauses(): void {
    if (!this._queue_jump_pause_releases) {
      return
    }
    for (const release of this._queue_jump_pause_releases.values()) {
      release()
    }
    this._queue_jump_pause_releases.clear()
  }

  update(params: { status?: EventResultStatus; result?: EventResultType<TEvent> | BaseEvent | undefined; error?: unknown }): this {
    return this._update(params, true)
  }

  _validateResult(raw: unknown): EventResultType<TEvent> | undefined {
    const schema = this.event.event_result_type
    if (!schema || raw === undefined || raw instanceof BaseEvent || !isZodSchema(schema)) {
      return raw as EventResultType<TEvent> | undefined
    }
    const parsed = schema.safeParse(raw)
    if (!parsed.success) {
      throw new EventHandlerResultSchemaError(
        `Event handler return value ${JSON.stringify(raw).slice(0, 20)}... did not match event_result_type: ${parsed.error.message}`,
        { event_result: this, cause: parsed.error, raw_value: raw }
      )
    }
    return parsed.data as EventResultType<TEvent>
  }

  private _update(
    params: { status?: EventResultStatus; result?: EventResultType<TEvent> | BaseEvent | undefined; error?: unknown },
    publish: boolean,
    stamp?: string
  ): this {
    const has_result = 'result' in params
    let has_error = 'error' in params

    if (has_result) {
      try {
        this.result = this._validateResult(params.result)
      } catch (error) {
        if (!(error instanceof EventHandlerResultSchemaError)) throw error
        this.error = error
        this.result = undefined
        has_error = true
      }
    }

    if ('error' in params) this.error = params.error
    // Rust owns partial updates and decides which timestamps to issue.
    // No user values or schema objects need to enter WASM.
    const fields = (has_result ? 1 : 0) | (has_error ? 2 : 0) | (this.started_at !== null ? 4 : 0) | (this.completed_at !== null ? 8 : 0)
    const next = core.abxbus_update_result(
      resultStatuses.indexOf(this.status),
      params.status === undefined ? -1 : resultStatuses.indexOf(params.status),
      fields
    )
    this.status = resultStatuses[next & 3]!
    // A cancelled pending callback starts and ends at the same instant.
    if (next & 4) this.started_at = stamp ?? monotonicDatetime()
    if (next & 8) this.completed_at = stamp ?? monotonicDatetime()
    if (publish && this.status === 'completed') {
      this.event._notifyResultReady(this)
    }

    return this
  }

  private _createHandlerTimeoutError(event: BaseEvent): EventHandlerTimeoutError {
    return new EventHandlerTimeoutError(
      `${this.bus.toString()}.on(${event.toString()}, ${this.handler.toString()}) timed out after ${this.handler_timeout}s`,
      {
        event_result: this,
        timeout_seconds: this.handler_timeout,
      }
    )
  }

  private _handleHandlerError(event: BaseEvent, error: unknown): void {
    const normalized_error =
      error instanceof RetryTimeoutError
        ? new EventHandlerTimeoutError(error.message, { event_result: this, timeout_seconds: error.timeout_seconds, cause: error })
        : error
    if (normalized_error instanceof EventHandlerTimeoutError) {
      this._markError(normalized_error, false)
      event._cancelPendingChildProcessing(normalized_error)
    } else {
      this._markError(normalized_error, false)
    }
  }

  private _onHandlerExit(slow_handler_warning_timer: ReturnType<typeof setTimeout> | null): void {
    this._abort = null
    this._lock = null
    this._releaseQueueJumpPauses()
    if (slow_handler_warning_timer) {
      clearTimeout(slow_handler_warning_timer)
    }
  }

  // Run one handler invocation with timeout/slow-monitor/error handling.
  // Handler lock acquisition is owned by BaseEvent._runHandlers(...).
  async runHandler(handler_lock: HandlerLock | null): Promise<void> {
    return this._runHandler(handler_lock, null)
  }

  async _runHandler(handler_lock: HandlerLock | null, event_timeout: number | null, first = false): Promise<void> {
    if (this.status === 'error' && this.error instanceof EventHandlerCancelledError) {
      return
    }

    const event = this.event._event_original ?? this.event
    const handler_event = this.bus._getEventProxyScopedToThisBus(event, this)
    if (this._lock) {
      this._lock.exitHandlerRun()
    }

    let slow_handler_warning_timer: ReturnType<typeof setTimeout> | null = null
    // if the result is already in an error or completed state, exit early
    if (this.status === 'error' || this.status === 'completed') {
      return
    }

    this._lock = handler_lock
    return this.bus.locks._runWithHandlerDispatchContext(this, () =>
      _runWithAsyncContext(event._getDispatchContext() ?? null, async () => {
        let deadline: ReturnType<typeof setTimeout> | undefined
        try {
          const should_notify_started = this.status === 'pending'
          const abort_signal = this._markStarted(false)
          if (should_notify_started) {
            await this._notifyStatusHook('started')
          }
          const timeout = this.handler_timeout
          slow_handler_warning_timer = this._createSlowHandlerWarningTimer(timeout)
          // Timeout and cancellation interrupt the same await. One race
          // observes both the interrupt and any late rejection by the user
          // callback, without retaining a second chain of promises.
          // A bus dispatch arms the event timer first. Standalone runHandler
          // has no enclosing timer and must still enforce the entire limit.
          const limit = core.abxbus_handler_deadline(timeout ?? 0, event_timeout ?? 0)
          if (limit) {
            deadline = setTimeout(() => this._signalAbort(this._createHandlerTimeoutError(event)), limit * 1000)
          }
          const task = Promise.resolve().then(() => this.handler._handler_async(handler_event))
          const handler_result = await Promise.race([task, abort_signal])
          this._markCompleted(handler_result as EventResultType<TEvent> | BaseEvent | undefined, false, first)
        } catch (error) {
          this._handleHandlerError(event, error)
        } finally {
          if (deadline !== undefined) clearTimeout(deadline)
          try {
            if (this.status === 'completed' || this.status === 'error') {
              await this._notifyStatusHook('completed')
            }
          } finally {
            this._onHandlerExit(slow_handler_warning_timer)
          }
        }
      })
    )
  }

  // Reject the abort promise, causing runHandler's Promise.race to
  // throw immediately — even if the handler has no timeout.
  _signalAbort(error: Error): void {
    if (this._abort) {
      this._abort.reject(error)
      this._abort = null
    }
  }

  // Mark started and return the abort promise for Promise.race.
  _markStarted(notify_hook: boolean = true): Promise<never> {
    if (!this._abort) {
      this._abort = withResolvers<never>()
    }
    const stamp = handlerTransition(resultStatuses.indexOf(this.status), resultStatuses.indexOf('started'))
    if (stamp !== null) {
      this.status = 'started'
      this.started_at ??= stamp
      if (notify_hook) {
        void this._notifyStatusHook('started')
      }
    }
    return this._abort.promise
  }

  _markCompleted(result: EventResultType<TEvent> | BaseEvent | undefined, notify_hook: boolean = true, first = false): void {
    const stamp = handlerTransition(resultStatuses.indexOf(this.status), resultStatuses.indexOf('completed'))
    if (stamp === null) return
    // Only a handler return in a race has to wait for the core's cancellation
    // decision. An explicit update can publish while the callback is running.
    this._update({ result }, !first, stamp)
    if (notify_hook) {
      void this._notifyStatusHook('completed')
    }
  }

  _markError(error: unknown, notify_hook: boolean = true): void {
    const stamp = handlerTransition(resultStatuses.indexOf(this.status), resultStatuses.indexOf('error'))
    if (stamp === null) return
    this._update({ error }, true, stamp)
    if (notify_hook) {
      void this._notifyStatusHook('completed')
    }
  }

  toJSON(): EventResultJSON {
    return {
      id: this.id,
      status: this.status,
      event_id: this.event.event_id,
      handler_id: this.handler_id,
      handler_name: this.handler_name,
      handler_file_path: this.handler_file_path,
      handler_timeout: this.handler.handler_timeout,
      handler_slow_timeout: this.handler.handler_slow_timeout,
      handler_result_ttl: this.handler.handler_result_ttl,
      handler_registered_at: this.handler.handler_registered_at,
      handler_event_pattern: this.handler.event_pattern,
      eventbus_name: this.eventbus_name,
      eventbus_id: this.eventbus_id,
      started_at: this.started_at,
      completed_at: this.completed_at,
      result: this.result,
      error: this.error,
      event_children: this.event_children.map((child) => child.event_id),
    }
  }

  static fromJSON<TEvent extends BaseEvent>(event: TEvent, data: unknown): EventResult<TEvent> {
    const record = EventResultJSONSchema.parse(data)
    const handler_record = {
      id: record.handler_id,
      eventbus_name: record.eventbus_name,
      eventbus_id: record.eventbus_id,
      event_pattern: record.handler_event_pattern ?? event.event_type,
      handler_name: record.handler_name,
      handler_file_path: record.handler_file_path ?? null,
      handler_timeout: record.handler_timeout,
      handler_slow_timeout: record.handler_slow_timeout,
      handler_result_ttl: record.handler_result_ttl,
      handler_registered_at: record.handler_registered_at ?? event.event_created_at,
    } as const
    const handler_stub = EventHandler.fromJSON(handler_record, (() => undefined) as EventHandlerCallable)

    const result = new EventResult<TEvent>({ event, handler: handler_stub })
    result.id = record.id
    result.status = record.status
    result.started_at = record.started_at === null || record.started_at === undefined ? null : monotonicDatetime(record.started_at)
    result.completed_at = record.completed_at === null || record.completed_at === undefined ? null : monotonicDatetime(record.completed_at)
    if ('result' in record) {
      result.result = record.result as EventResultType<TEvent>
    }
    if ('error' in record) {
      result.error = record.error
    }
    result.event_children = []
    return result
  }
}
