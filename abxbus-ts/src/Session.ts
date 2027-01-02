import { v7 as uuidv7 } from 'uuid'
import { BaseEvent, type EventWaitOptions } from './BaseEvent.js'
import type { EventBus } from './EventBus.js'
import {
  EventHandlerAbortedError,
  EventHandlerCancelledError,
  EventHandlerError,
  EventHandlerTimeoutError,
  type EventHandler,
} from './EventHandler.js'
import type { EventResult } from './EventResult.js'
import { RetryTimeoutError } from './retry.js'
import { _runWithAsyncContext, createAsyncLocalStorage } from './async_context.js'
import { normalizeEventPattern, type EventPattern, type FilterOptions } from './types.js'

type Reply = {
  size: number
  max_history_size: number
  message: string
  handle: string
  handles: string[]
  pruned_results?: Record<string, { handler_ids: string[]; event_children: Record<string, string[]> }>
  type: string
  bus_id: string
  handler_id: string
  invocation_id: number
  invocation_ready: boolean
  event_path: string[]
  event_pending_bus_count: number
  event_parent_id: string | null
  event_emitted_by_handler_id: string | null
  event: unknown
  events: unknown[]
  event_ids: string[]
  idle: boolean
  paused: boolean
  status: BaseEvent['event_status']
}

type Transport = {
  waitInvocationReady: (callback: (error: Error | null) => void) => void
  request: (operation: object) => Reply
  requestAsync: (operation: object) => Promise<Reply>
}

// The protocol uses nullable error records; live JS results expose Error
// instances and leave the error field undefined on success.
function hydrate<T extends BaseEvent>(event: T, original?: BaseEvent): T {
  for (const [id, result] of event.event_results) {
    const value: unknown = result.result
    if (value && typeof value === 'object' && 'event_type' in value && 'event_id' in value) {
      result.result = BaseEvent.fromJSON(value) as typeof result.result
    }
    const error = result.error as { type: string; message: string } | null
    if (!error) {
      result.error = undefined
      continue
    }
    if (result.result === null) result.result = undefined
    const expired = error.type === 'EventHandlerAbortedError' && error.message === 'timeout'
    // The wire carries Rust's first-result reason. JS exposes the option
    // name in control errors, including when read back from history.
    const message = error.message.replace(/^(Aborted|Cancelled): first result resolved$/, "$1: event_handler_completion='first' resolved")
    const cause = expired ? new EventHandlerTimeoutError('event timeout', { event_result: result }) : new Error(error.message)
    const params = { event_result: result, cause }
    switch (error.type) {
      case 'EventHandlerAbortedError':
        result.error = new EventHandlerAbortedError(expired ? 'Aborted running handler due to event timeout' : message, params)
        break
      case 'EventHandlerCancelledError':
        result.error = new EventHandlerCancelledError(message, params)
        break
      case 'EventHandlerTimeoutError':
        result.error = new EventHandlerTimeoutError(error.message, params)
        break
      default:
        // An untyped wire error loses the JS subclass and original stack.
        // Reuse only the matching error from this exact callback.
        const local = original?.event_results.get(id)?.error
        cause.name = error.type
        result.error = local instanceof Error && local.message === error.message ? local : cause
    }
  }
  return event
}

// Load the addon only for a named, shared bus. The embedded module must
// remain importable without a Node loader in browsers and other runtimes.
export class Session {
  // Weak handles address existing caller objects; they never answer history
  // lookups. Only the core determines which results expired.
  private static readonly handles = new Map<string, WeakRef<BaseEvent>>()
  private static readonly cleanup = new FinalizationRegistry<string>((key) => Session.handles.delete(key))

  private accept(reply: Reply, event: BaseEvent): void {
    if (reply.type === 'history_limit_reached') {
      throw new Error(
        `${this.bus.toString()}.emit(${event.event_type}) rejected: history limit reached (${reply.size}/${reply.max_history_size}); set event_history.max_history_drop=true to drop old history instead.`
      )
    }
    if (!reply.pruned_results) return
    for (const [key, removed] of Object.entries(reply.pruned_results)) {
      const event = Session.handles.get(key)?.deref()
      if (!event) continue
      for (const id of removed.handler_ids) event.event_results.delete(id)
      for (const [id, children] of Object.entries(removed.event_children)) {
        const result = event.event_results.get(id)
        if (result) {
          const expired = new Set(children)
          result.event_children = result.event_children.filter((child) => !expired.has(child.event_id))
        }
      }
    }
  }

  private readonly transport: Transport
  private readonly handle: string
  private readonly invocation = createAsyncLocalStorage()
  private readonly calls = new Map<number, EventResult>()
  private readonly completions = new Set<Promise<void>>()
  private listening = false
  private closed = false

  constructor(
    private readonly bus: EventBus,
    path: string,
    library: string,
    id?: string
  ) {
    const addon = { exports: {} as { TachyonTransport: new (path: string) => Transport } }
    process.dlopen(addon as NodeJS.Module, library)
    this.transport = new addon.exports.TachyonTransport(path)
    const options = {
      id: id ?? null,
      max_history_size: bus.event_history.max_history_size,
      max_history_drop: bus.event_history.max_history_drop,
      event_concurrency: bus.event_concurrency,
      event_handler_concurrency: bus.event_handler_concurrency,
      event_handler_completion: bus.event_handler_completion,
      event_handler_detect_file_paths: bus.event_handler_detect_file_paths,
      event_timeout: bus.event_timeout,
      event_slow_timeout: bus.event_slow_timeout,
      event_ttl: bus.event_ttl,
      event_result_ttl: bus.event_result_ttl,
      event_handler_slow_timeout: bus.event_handler_slow_timeout,
    }
    const reply = this.transport.request({ type: 'register_bus', name: bus.name, process_id: process.pid, options })
    bus.id = reply.bus_id
    this.handle = reply.handle
    bus.event_history._session = this
    const history = bus.event_history
    for (const key of ['max_history_size', 'max_history_drop'] as const) {
      let value = history[key]
      Object.defineProperty(history, key, {
        enumerable: true,
        configurable: true,
        get: () => value,
        set: (next: typeof value) => {
          if (!this.closed) {
            this.transport.request({
              type: 'update_history',
              bus_id: bus.id,
              max_history_size: history.max_history_size,
              max_history_drop: history.max_history_drop,
              [key]: next,
            })
          }
          value = next
        },
      })
    }
    if (bus.middlewares.length) {
      this.transport.request({ type: 'subscribe_middleware', bus_id: bus.id })
      this.listening = true
      Session.listen(new WeakRef(this))
    }
    for (const key of ['event_ttl', 'event_result_ttl'] as const) {
      let value = bus[key]
      Object.defineProperty(bus, key, {
        enumerable: true,
        configurable: true,
        get: () => value,
        set: (next: number | null) => {
          value = next
          this.updateTTL()
        },
      })
    }
  }

  history(event_id: string | null, ids_only: boolean): Reply {
    return this.transport.request({ type: 'event_history', bus_id: this.bus.id, event_id, ids_only })
  }

  removeEvent(event_id: string): boolean {
    return this.transport.request({ type: 'remove_event', bus_id: this.bus.id, event_id }).event_ids.length !== 0
  }

  clearHistory(): void {
    this.transport.request({ type: 'clear_history', bus_id: this.bus.id })
  }

  addEvent(event: BaseEvent): void {
    const reply = this.transport.request({ type: 'add_event', bus_id: this.bus.id, event: event.toJSON() })
    Session.bind(reply.handles[0]!, event)
  }

  private static bind(handle: string, event: BaseEvent): void {
    Session.handles.set(handle, new WeakRef(event))
    Session.cleanup.register(event, handle)
  }

  historyEvents<T extends BaseEvent>(event_id: string | null = null): T[] {
    const reply = this.history(event_id, false)
    return reply.events.map((record, index) => {
      const original = Session.handles.get(reply.handles[index]!)?.deref()
      if (original) return this.applySnapshot(original, record) as T
      const event = hydrate(BaseEvent.fromJSON(record))
      event.event_bus = this.bus
      return event as T
    })
  }

  pendingEvents(): BaseEvent[] {
    if (this.closed) return []
    const reply = this.transport.request({ type: 'pending_event_queue', bus_id: this.bus.id })
    return reply.events.map((record) => {
      const event = hydrate(BaseEvent.fromJSON(record))
      event.event_bus = this.bus
      return event
    })
  }

  children(event_id: string): BaseEvent[] | undefined {
    if (this.closed) return undefined
    const reply = this.transport.request({ type: 'event_children', bus_id: this.bus.id, event_id })
    return reply.events.map((record, index) => {
      const original = Session.handles.get(reply.handles[index]!)?.deref()
      if (original) return original
      const child = hydrate(BaseEvent.fromJSON(record))
      child.event_bus = this.bus
      return child
    })
  }

  updateTTL(event?: BaseEvent): void {
    if (this.closed) return
    const source = event ?? this.bus
    this.transport.request({
      type: 'update_ttl',
      bus_id: this.bus.id,
      event_id: event?.event_id,
      event_ttl: source.event_ttl,
      event_result_ttl: source.event_result_ttl,
    })
  }

  register(handler: EventHandler): void {
    const {
      eventbus_id,
      event_pattern,
      handler_name,
      id,
      handler_file_path,
      handler_timeout,
      handler_slow_timeout,
      handler_result_ttl,
      handler_registered_at,
    } = handler
    const options = { id, handler_file_path, handler_timeout, handler_slow_timeout, handler_result_ttl, handler_registered_at }
    this.transport.request({ type: 'register_handler', bus_id: eventbus_id, event_pattern, handler_name, options })
    // Shared registrations have writable options. Publish edits when made,
    // without scanning or comparing the registry on each emit.
    const owner = new WeakRef(this)
    const update = () => {
      const session = owner.deref()
      if (!session || session.closed || session.bus.handlers.get(id) !== handler) return
      session.transport.request({
        type: 'update_handler',
        bus_id: eventbus_id,
        handler_id: id,
        options: {
          handler_timeout: handler.handler_timeout,
          handler_slow_timeout: handler.handler_slow_timeout,
          handler_result_ttl: handler.handler_result_ttl,
        },
      })
    }
    for (const key of ['handler_timeout', 'handler_slow_timeout'] as const) {
      let value = handler[key]
      Object.defineProperty(handler, key, {
        enumerable: true,
        configurable: true,
        get: () => value,
        set: (next: number | null | undefined) => {
          value = next
          update()
        },
      })
    }
    const ttl = Object.getOwnPropertyDescriptor(Object.getPrototypeOf(handler), 'handler_result_ttl')!
    Object.defineProperty(handler, 'handler_result_ttl', {
      ...ttl,
      set: (next) => {
        ttl.set!.call(handler, next)
        update()
      },
    })
    if (!this.listening) {
      this.listening = true
      Session.listen(new WeakRef(this))
    }
  }

  unregister(handler_id: string): void {
    this.transport.request({ type: 'unregister_handler', bus_id: this.bus.id, handler_id })
  }

  private receive(): void {
    while (!this.closed) {
      const call = this.transport.request({ type: 'wait_invocation', timeout: 0 })
      if (call.type === 'no_work') return
      if (call.type === 'slow_warning') {
        console.warn(`[abxbus] ${call.message}`)
      } else if (call.type === 'middleware') {
        void this.middleware(call)
      } else if (call.type === 'cancel_handler') {
        const result = this.calls.get(call.invocation_id)
        if (result) this.abort(result, new Error('stale invocation'))
      } else {
        // A callback may itself be waiting for a child on this connection.
        void this.invocation!.run(call.invocation_id, () => this.invoke(call))
      }
    }
  }

  private static listen(ref: WeakRef<Session>): void {
    // A native ready callback can wait forever. Capturing the session in
    // an async frame here would keep the bus and its socket alive forever.
    // Active invocations and explicit waits hold their own strong references.
    const ready = (error: Error | null): void => {
      const session = ref.deref()
      if (!session) return
      try {
        if (error) throw error
        if (session.closed) return
        session.receive()
        session.transport.waitInvocationReady(ready)
      } catch (cause) {
        for (const result of session.calls.values()) {
          session.abort(result, cause instanceof Error ? cause : new Error(String(cause)))
        }
        session.closed = true
      }
    }
    ref.deref()?.transport.waitInvocationReady(ready)
  }

  private abort(result: EventResult, cause: Error): void {
    const error = new EventHandlerAbortedError(cause.message, { event_result: result, cause })
    result._markError(error, false)
    result._signalAbort(error)
  }

  private async middleware(call: Reply): Promise<void> {
    try {
      const original = Session.handles.get(call.handle)?.deref()
      const event = hydrate(BaseEvent.fromJSON(call.event), original)
      event.event_bus = this.bus
      if (call.handler_id) {
        const result = event.event_results.get(call.handler_id)!
        result.event = event
        await this.bus.onEventResultChange(event, result, call.status)
      } else {
        if (call.status === 'completed') this.applySnapshot(event, call.event)
        await this.bus.onEventChange(event, call.status)
      }
    } finally {
      if (!this.closed) await this.transport.requestAsync({ type: 'middleware_complete', invocation_id: call.invocation_id })
    }
  }

  private async invoke(call: Reply): Promise<void> {
    let outcome: object
    try {
      const event = hydrate(BaseEvent.fromJSON(call.event))
      event.event_bus = this.bus
      const handler = this.bus.handlers.get(call.handler_id)
      if (!handler) throw new Error('unknown handler')
      const started = event.event_results.get(handler.id)!
      const owner = Session.handles.get(call.handle)?.deref()
      const pending = owner?.event_results.get(handler.id)
      const result = pending?.id === started.id ? pending : started
      result.handler = handler
      result.event = event
      result.status = started.status
      result.started_at = started.started_at
      event.event_results.set(handler.id, result)
      this.calls.set(call.invocation_id, result)
      if (owner && owner.event_status !== 'completed') {
        owner.event_started_at = event.event_started_at
        owner.event_status = event.event_status
        for (const [id, entry] of event.event_results) {
          if (id === handler.id || !owner.event_results.has(id)) owner.event_results.set(id, entry)
        }
      }
      const abort = result._markStarted(false)
      const scoped = this.bus._getEventProxyScopedToThisBus(event, result)
      // Context values belong to the emitter's runtime. Never inherit the
      // listener's registration context for calls from another process.
      const value = await _runWithAsyncContext(owner?._getDispatchContext() ?? null, () =>
        this.bus.locks._runWithHandlerDispatchContext(result, () => Promise.race([handler._handler_async(scoped), abort]))
      )
      // Only Rust can commit the result after checking deadlines. A
      // forwarding callback may also return the event containing this result.
      const returned = result._validateResult(value)
      outcome = {
        status: 'completed',
        result: returned instanceof BaseEvent ? returned.toJSON() : (returned ?? null),
        ...(returned === undefined ? { result_type: 'undefined' } : {}),
      }
    } catch (error) {
      const result = this.calls.get(call.invocation_id)
      // A cancel delivery can follow the authoritative timeout snapshot.
      // _signalAbort clears the deferred before rejecting the callback race;
      // its transport error must not replace the committed cause.
      if (result && !result._abort) return
      if (error instanceof RetryTimeoutError && result) {
        result.error = new EventHandlerTimeoutError(error.message, {
          event_result: result,
          cause: error,
          timeout_seconds: error.timeout_seconds,
        })
        outcome = { status: 'error', error: `EventHandlerTimeoutError: ${error.message}` }
      } else {
        if (result && error instanceof Error) result.error = error
        outcome = { status: 'error', error: error instanceof Error ? error.message : String(error) }
      }
    } finally {
      this.calls.delete(call.invocation_id)
    }
    if (this.closed) return
    try {
      await this.transport.requestAsync({ type: 'handler_outcome', invocation_id: call.invocation_id, outcome })
    } catch (error) {
      if (!this.closed && (!(error instanceof Error) || error.message !== 'stale invocation')) throw error
    }
  }

  private activeInvocation(): number | null {
    // AsyncLocalStorage survives in deferred tasks after the callback
    // returned. Their parent ID is still valid, but the invocation is not.
    const id = this.invocation?.getStore()
    return typeof id === 'number' && this.calls.has(id) ? id : null
  }

  emit(event: BaseEvent, source?: Session | null): void {
    // A deserialized event can already have a path without a live owner.
    // Only forward when it was attached before the call to emit().
    if (source && !source.closed && event.event_path.length) {
      // The original session owns the event through its final completion.
      const reply = source.transport.request({
        type: 'forward_event',
        handle: this.handle,
        event_id: event.event_id,
        event_timeout: event.event_timeout,
      })
      this.accept(reply, event)
      event.event_path = reply.event_path
      event.event_pending_bus_count = reply.event_pending_bus_count
      return
    }
    const invocation_id = this.activeInvocation()
    const payload = event.toJSON()
    const reply =
      invocation_id && event.event_parent_id
        ? this.transport.request({ type: 'emit_child', invocation_id, event: payload })
        : this.transport.request({ type: 'emit_event', bus_id: this.bus.id, event: payload })
    this.accept(reply, event)
    Session.bind(reply.handle, event)
    event.event_path = reply.event_path
    event.event_pending_bus_count = reply.event_pending_bus_count
    event.event_parent_id = reply.event_parent_id
    event.event_emitted_by_handler_id = reply.event_emitted_by_handler_id
    if (reply.event) {
      // Keep the supplied results and timestamp precision intact on replay.
      Object.assign(event, reply.event)
      event._setDispatchContext(null)
      this.transport.request({ type: 'release_event', event_id: event.event_id })
      return
    }
    // Rust ran the initial poll inline. A libuv wakeup may arrive after
    // timers; nextTick drains work already selected by the core after the
    // current Promise turn (including awaits of completed events).
    if (reply.invocation_ready) process.nextTick(() => this.receive())
    // Release only after receiving the terminal snapshot. A first_result
    // request is not a completion subscription and cannot release the event.
    const completion = this.wait(event, false, {}).then(() => {
      if (!this.closed) this.transport.request({ type: 'release_event', event_id: event.event_id })
    })
    event._completion = completion
    this.completions.add(completion)
    // Retain a rejection for wait() even if the peer exits before it is called.
    const delivered = () => this.completions.delete(completion)
    void completion.then(delivered, delivered)
  }

  async wait<T extends BaseEvent>(event: T, immediate: boolean, options: EventWaitOptions): Promise<T> {
    const waiter_id = immediate || options.first_result ? uuidv7() : undefined
    const completion = event._completion
    const operation = immediate
      ? { type: 'await_event', invocation_id: this.activeInvocation(), include_event: !completion || !!options.first_result }
      : { type: 'wait_event_completed' }
    try {
      const reply = await this.transport.requestAsync({ ...operation, event_id: event.event_id, options, waiter_id })
      if (reply.type === 'ok') await completion
      else if (event.event_status !== 'completed') this.applySnapshot(event, reply.event)
      return event
    } finally {
      if (waiter_id && !this.closed) this.transport.request({ type: 'release_waiter', waiter_id })
    }
  }

  refresh(event: BaseEvent): void {
    // A first-result reply predates later outcomes. Read them without
    // making a result helper wait for the whole event.
    const reply = this.transport.request({ type: 'get_event', event_id: event.event_id })
    this.applySnapshot(event, reply.event)
  }

  private applySnapshot(event: BaseEvent, data: unknown): BaseEvent {
    // Only the lifecycle belongs to the remote execution. Re-decoding the
    // caller's already-typed payload can run one-way Zod transforms twice.
    const record = data as { event_results?: Record<string, { event_children?: string[] }> }
    const snapshot = hydrate(new BaseEvent(record), event)
    if (Object.values(record.event_results ?? {}).some((result) => result.event_children?.length)) {
      for (const child of this.children(event.event_id) ?? []) {
        const id = child.event_emitted_by_handler_id
        if (id) snapshot.event_results.get(id)?.event_children.push(child)
      }
    }
    event.event_path = snapshot.event_path
    event.event_started_at = snapshot.event_started_at
    event.event_completed_at = snapshot.event_completed_at
    event.event_pending_bus_count = snapshot.event_pending_bus_count
    event.event_blocks_parent_completion = snapshot.event_blocks_parent_completion
    event.event_status = snapshot.event_status
    if (snapshot.event_status === 'completed') event._setDispatchContext(null)
    for (const [id, result] of snapshot.event_results) {
      result.event = event
      const local = event.event_results.get(id)?.error
      if (
        local instanceof EventHandlerTimeoutError &&
        result.error instanceof EventHandlerTimeoutError &&
        local.message === result.error.message
      ) {
        local.event_result = result
        result.error = local
      }
      if (result.error instanceof EventHandlerAbortedError && result.error.cause instanceof EventHandlerTimeoutError) {
        // A parent's deadline cancels its awaited child. Both snapshots
        // describe the same cause but can be delivered in either order.
        const cause = result.error.cause
        for (const child of result.event_children) {
          const link = () => {
            for (const entry of child.event_results.values()) {
              const error = entry.error
              if (
                (error instanceof EventHandlerAbortedError || error instanceof EventHandlerCancelledError) &&
                error.message.includes('due to parent error: parent event timed out')
              ) {
                error.cause = cause
              }
            }
          }
          if (child.event_status === 'completed') link()
          else void child._completion?.then(link, () => undefined)
        }
      }
    }
    // Code can hold a reference from before a serial handler acquired its
    // lock. Apply the core snapshot without replacing that live object.
    for (const [id, result] of snapshot.event_results) {
      const live = event.event_results.get(id)
      if (live?.id !== result.id) continue
      live.event = result.event
      live.status = result.status
      live.started_at = result.started_at
      live.completed_at = result.completed_at
      live.result = result.result
      live.error = result.error
      if (live.error instanceof EventHandlerError) {
        live.error.event_result = live
        if (live.error.cause instanceof EventHandlerError && live.error.cause.event_result === result) {
          live.error.cause.event_result = live
        }
      }
      live.event_children = result.event_children
      snapshot.event_results.set(id, live)
    }
    event.event_results.clear()
    for (const [id, result] of snapshot.event_results) event.event_results.set(id, result)
    return event
  }

  async filter<T extends BaseEvent>(pattern: EventPattern<T>, options: FilterOptions<T>, where?: (event: T) => boolean): Promise<T[]> {
    const { past = true, future = false, child_of, limit, ...where_filter } = options
    if (limit != null && limit <= 0) return []
    const waiter_id = where && future ? uuidv7() : undefined
    const request = {
      type: 'filter',
      waiter_id,
      bus_id: this.bus.id,
      event_pattern: normalizeEventPattern(pattern),
      past: past !== false,
      past_window: typeof past === 'number' ? Math.max(0, past) : null,
      future: typeof future === 'number' ? Math.max(0, future) : future,
      child_of: child_of?.event_id ?? null,
      where_filter,
      limit: where ? null : (limit ?? null),
    }
    const matches: T[] = []
    try {
      let reply = await this.transport.requestAsync(request)
      let history = true
      while (true) {
        for (const [i, record] of reply.events.entries()) {
          // Preserve the emitter's object and completion subscription.
          const original = Session.handles.get(reply.handles[i]!)?.deref()
          const event = (original ?? hydrate(BaseEvent.fromJSON(record))) as T
          if (!original) event.event_bus = this.bus
          if (where && !where(event)) continue
          matches.push(event)
          if (!history || (limit != null && matches.length >= limit)) return matches
        }
        if (!waiter_id || (!history && !reply.events.length)) return matches
        history = false
        reply = await this.transport.requestAsync({ type: 'next_match', waiter_id })
      }
    } finally {
      if (waiter_id && !this.closed) this.transport.request({ type: 'release_waiter', waiter_id })
    }
  }

  runloop(): Reply {
    return this.transport.request({ type: 'get_runloop', bus_id: this.bus.id })
  }

  isIdleAndQueueEmpty(): boolean {
    return this.closed || (!this.completions.size && this.runloop().idle)
  }

  async waitUntilRunloopResumed(): Promise<void> {
    await this.transport.requestAsync({ type: 'wait_until_runloop_resumed', bus_id: this.bus.id })
  }

  requestRunloopPause(): () => void {
    // Only the daemon can pause a shared runner. The token is scoped to
    // this session so disconnect also releases all outstanding guards.
    const token = uuidv7()
    this.transport.request({ type: 'request_runloop_pause', bus_id: this.bus.id, token })
    return () => {
      if (!this.closed) this.transport.request({ type: 'release_runloop_pause', token })
    }
  }

  async waitUntilIdle(timeout: number | null): Promise<boolean> {
    const start = performance.now()
    const reply = await this.transport.requestAsync({
      type: 'wait_bus_idle',
      bus_id: this.bus.id,
      timeout: timeout && timeout > 0 ? timeout : null,
    })
    if (!reply.idle || !this.completions.size) return reply.idle
    // Idle is decided by Rust. Drain only outstanding JS deliveries, using
    // what remains of the original timeout rather than restarting the clock.
    const delivered = Promise.all(this.completions).then(() => true)
    if (!timeout || timeout <= 0) return delivered
    let timer: ReturnType<typeof setTimeout> | undefined
    const expired = new Promise<boolean>((resolve) => {
      timer = setTimeout(() => resolve(false), Math.max(0, timeout * 1000 - (performance.now() - start)))
    })
    return Promise.race([delivered, expired]).finally(() => clearTimeout(timer))
  }

  close(clear: boolean): void {
    const history = this.bus.event_history
    const retained = clear ? [] : this.historyEvents()
    history._session = undefined
    for (const event of retained) history.addEvent(event)
    this.closed = true
    this.transport.request({ type: 'close_session' })
  }
}
