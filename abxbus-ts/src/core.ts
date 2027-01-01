import { wasm } from './dispatch_wasm.js'

// Instantiation is synchronous even in browsers, so EventBus construction
// does not depend on I/O. Hosts only access the event ID transfer buffer.
const moduleBytes = Uint8Array.from(atob(wasm), (byte) => byte.charCodeAt(0))
export const core = new WebAssembly.Instance(new WebAssembly.Module(moduleBytes)).exports as {
  abxbus_now_iso: (epoch_ns: bigint) => number
  abxbus_handler_transition: (current: number, next: number, epoch_ns: bigint) => number
  abxbus_canonical_utc: () => number
  abxbus_history: (size: number) => number
  abxbus_trim_history: (limit: number) => number
  abxbus_should_warn: (slow: number, timeout: number) => number
  abxbus_event_timeout: (event: number, bus: number) => number
  abxbus_handler_timeout: (handler: number, default_timeout: number, event: number) => number
  abxbus_handler_deadline: (limit: number, event: number) => number
  abxbus_handler_slow_timeout: (handler: number, event: number, bus: number) => number
  abxbus_event_lock: (event: number, defaultMode: number) => 0 | 1 | 2
  abxbus_parallel_handlers: (event: number, defaultMode: number) => number
  abxbus_bypass_event_lock: (manager: number, initiating: boolean, shared: boolean) => number
  memory: WebAssembly.Memory
  abxbus_event_id: (size: number) => number
  abxbus_register_find_waiter: (id: number) => number
  abxbus_release_waiter: (id: number, token: number) => number
  abxbus_next_match: (id: number, after: number) => number
  abxbus_claim_event: (id: number, reentrant: boolean, running: boolean) => number
  abxbus_claim_immediate: (id: number, queue: number, token: number, reentrant: boolean, running: boolean) => number
  abxbus_claim_queue_head: (id: number, queue: number, expected: number) => 0 | 1 | 2
  abxbus_claim_parallel: (id: number, queue: number, token: number) => number
  abxbus_history_full: (size: number, limit: number, drop: boolean) => number
  abxbus_should_skip_handler_execution: (completed: boolean, stamped: boolean) => number
  abxbus_settle_buses: (pending: number, settled: number) => number
  abxbus_blocks_parent_completion: (sameEvent: boolean, sameParent: boolean, sameHandler: boolean, linked: boolean) => number
  abxbus_update_result: (current: number, status: number, fields: number) => number
  abxbus_default_result_include: (completed: boolean, hasValue: boolean, error: boolean, forwarded: boolean) => number
  abxbus_completion_ready: (force: boolean, pending: boolean, blocked: boolean) => number
  abxbus_track_ttl: (id: number, deadline: number) => void
  abxbus_ttl: (handler: number, event: number, bus: number) => number
  abxbus_ttl_deadline: (completed: number, ttl: number) => number
  abxbus_has_deadlines: (id: number) => number
  abxbus_untrack_ttl: (id: number) => void
  abxbus_clear_ttl: (id: number) => void
  abxbus_pop_due: (id: number, now: number) => number
  abxbus_event_active: (id: number) => number
  abxbus_event_finished: (id: number) => number
  abxbus_active_count: (id: number) => number
  abxbus_active_clear: (id: number) => void
  abxbus_active_ids: (id: number) => number
  abxbus_queue_new: () => number
  abxbus_queue_free: (id: number) => void
  abxbus_queue_clear: (id: number) => void
  abxbus_queue_len: (id: number) => number
  abxbus_queue_push: (id: number, event: number) => void
  abxbus_queue_get: (id: number, index: number) => number
  abxbus_queue_remove: (id: number, index: number) => number
  abxbus_lock_manager_new: () => number
  abxbus_attach_bus: (path: number, manager: number) => number
  abxbus_bus_on_path: (path: number, index: number) => number
  abxbus_free_path: (path: number) => void
  abxbus_runloop_start: (id: number) => number
  abxbus_runloop_next: (id: number, queue: number) => -1 | 0 | 1
  abxbus_schedule_event: (id: number, handler: number, parallel: boolean) => 0 | 1 | 2 | 3
  abxbus_runloop_stop: (id: number) => void
  abxbus_runloop_destroy: (id: number) => number
  abxbus_runloop_running: (id: number) => number
  abxbus_runloop_destroyed: (id: number) => number
  abxbus_lock_manager_free: (id: number) => void
  abxbus_lock_manager_clear: (id: number) => void
  abxbus_check_idle: (id: number, idle: boolean) => number
  abxbus_handler_ttl_changed: () => void
  abxbus_ttl_backfill_policy_changed: (id: number, event: number, result: number) => number
  abxbus_handler_enter: (id: number, context: bigint) => number
  abxbus_handler_exit: (id: number, token: number) => void
  abxbus_active_handler: (id: number, context: bigint) => number
  abxbus_next_handler: (id: number, previous: number) => number
  abxbus_request_runloop_pause: (id: number) => number
  abxbus_queue_jump_pause: (jump: number, manager: number, initiator: number, event: number, defaultMode: number) => number
  abxbus_release_queue_jump: (jump: number) => number
  abxbus_release_runloop_pause: (id: number, token: number) => number
  abxbus_is_paused: (id: number) => number
  abxbus_dispatch_new: (mode: number, defaultMode: number, completion: number, defaultCompletion: number, count: number) => number
  abxbus_dispatch_first: (id: number) => number
  abxbus_dispatch_start: (id: number) => number
  abxbus_dispatch_finish: (id: number, included: boolean) => number
  abxbus_dispatch_free: (id: number) => void
  abxbus_lock_new: () => number
  abxbus_handler_lock_new: () => number
  abxbus_handler_lock_yield: (id: number) => number
  abxbus_handler_lock_can_reclaim: (id: number) => number
  abxbus_handler_lock_reclaim: (id: number) => number
  abxbus_handler_lock_exit: (id: number) => number
  abxbus_lock_free: (id: number) => void
  abxbus_lock_acquire: (id: number, size: number, waiter: number) => number
  abxbus_lock_release: (id: number) => number
  abxbus_lock_in_use: (id: number) => number
}

const encoder = new TextEncoder()
const decoder = new TextDecoder()

export function transferEventID(value: string): void {
  const length = value.length * 3
  const addr = core.abxbus_event_id(length)
  const { written } = encoder.encodeInto(value, new Uint8Array(core.memory.buffer, addr, length))
  core.abxbus_event_id(written)
}

export function readEventID(size: number): string | null {
  if (size < 0) return null
  const addr = core.abxbus_event_id(size)
  return decoder.decode(new Uint8Array(core.memory.buffer, addr, size))
}

// The public Set is a view of the Rust claims. The owner stays reachable
// while a caller retains the view, including after dropping the EventBus.
export class InFlightEventIDs extends Set<string> {
  constructor(private readonly owner: { readonly id: number }) {
    super()
  }

  private transfer(value: string): number {
    transferEventID(value)
    return this.owner.id
  }
  claim(value: string): boolean {
    return Boolean(core.abxbus_claim_event(this.transfer(value), false, false))
  }
  claimImmediate(key: string, queue: number, token: number): boolean {
    // JS takes the serial permit before claiming the head. An in-flight
    // invocation can therefore never be waiting for our own permit.
    return Boolean(core.abxbus_claim_immediate(this.transfer(key), queue, token, false, false))
  }
  next(queue: number): -1 | 0 | 1 {
    return core.abxbus_runloop_next(this.owner.id, queue)
  }
  claimHead(key: string, queue: number, token: number): 0 | 1 | 2 {
    return core.abxbus_claim_queue_head(this.transfer(key), queue, token)
  }
  claimParallel(key: string, queue: number, token: number): boolean {
    return Boolean(core.abxbus_claim_parallel(this.transfer(key), queue, token))
  }
  override add(value: string): this {
    this.claim(value)
    return this
  }
  override has(value: string): boolean {
    return Boolean(core.abxbus_event_active(this.transfer(value)))
  }
  override delete(value: string): boolean {
    return Boolean(core.abxbus_event_finished(this.transfer(value)))
  }
  override clear(): void {
    core.abxbus_active_clear(this.owner.id)
  }
  override get size(): number {
    return core.abxbus_active_count(this.owner.id)
  }
  private snapshot(): Set<string> {
    const size = core.abxbus_active_ids(this.owner.id)
    const addr = core.abxbus_event_id(size)
    const data = new DataView(core.memory.buffer, addr, size)
    const ids = new Set<string>()
    for (let offset = 0; offset < size;) {
      const length = data.getUint32(offset, true)
      offset += 4
      ids.add(decoder.decode(new Uint8Array(data.buffer, addr + offset, length)))
      offset += length
    }
    return ids
  }
  override values() {
    return this.snapshot().values()
  }
  override keys() {
    return this.values()
  }
  override entries() {
    return this.snapshot().entries()
  }
  override [Symbol.iterator]() {
    return this.values()
  }
  override forEach(callback: (value: string, key: string, set: Set<string>) => void, thisArg?: unknown): void {
    for (const value of this) callback.call(thisArg, value, value, this)
  }
}

const queueHandles = new FinalizationRegistry<number>((id) => core.abxbus_queue_free(id))

// The public queue is a mutable Array. Expose indices directly from Rust
// rather than synchronizing a second JavaScript array after each queue jump.
export class PendingEventQueue<T extends object> {
  private readonly id = core.abxbus_queue_new()
  private next = 0
  private readonly refs = new Map<number, T>()
  readonly items: T[]

  constructor() {
    queueHandles.register(this, this.id)
    const index = (key: PropertyKey) => (typeof key === 'string' && /^(0|[1-9]\d*)$/.test(key) ? Number(key) : -1)
    this.items = new Proxy<T[]>([], {
      get: (target, key, receiver) => {
        if (key === 'length') return this.length
        const i = index(key)
        return i >= 0 ? this.get(i) : Reflect.get(target, key, receiver)
      },
      has: (target, key) => {
        const i = index(key)
        return i >= 0 ? this.get(i) !== undefined : Reflect.has(target, key)
      },
      set: (target, key, value) => {
        if (key === 'length') {
          const length = Number(value)
          if (length !== length >>> 0) throw new RangeError('Invalid array length')
          if (!length) this.clear()
          while (this.length > length) this.remove(this.length - 1)
          while (this.length < length) core.abxbus_queue_push(this.id, this.token())
          return true
        }
        const i = index(key)
        if (i < 0) return Reflect.set(target, key, value)
        while (this.length <= i) core.abxbus_queue_push(this.id, this.token())
        this.refs.set(core.abxbus_queue_get(this.id, i), value)
        return true
      },
      deleteProperty: (target, key) => {
        const i = index(key)
        if (i < 0) return Reflect.deleteProperty(target, key)
        this.refs.delete(core.abxbus_queue_get(this.id, i))
        return true
      },
      ownKeys: (target) => [...Array.from({ length: this.length }, (_, i) => String(i)), ...Reflect.ownKeys(target)],
      getOwnPropertyDescriptor: (target, key) => {
        if (key === 'length') return { ...Reflect.getOwnPropertyDescriptor(target, key), value: this.length }
        const i = index(key)
        if (i < 0) return Reflect.getOwnPropertyDescriptor(target, key)
        const value = this.get(i)
        return value === undefined ? undefined : { value, enumerable: true, writable: true, configurable: true }
      },
    })
  }

  private token(): number {
    do {
      this.next = (this.next + 1) | 0
    } while (!this.next || this.refs.has(this.next))
    return this.next
  }

  get length(): number {
    return core.abxbus_queue_len(this.id)
  }

  get(index: number): T | undefined {
    return this.refs.get(core.abxbus_queue_get(this.id, index))
  }

  nextEvent(active: InFlightEventIDs): T | null | undefined {
    switch (active.next(this.id)) {
      case -1:
        return null
      case 0:
        return undefined
      case 1:
        return this.get(0)
    }
  }

  claimHead(event: T, key: string, active: InFlightEventIDs): boolean {
    const token = core.abxbus_queue_get(this.id, 0)
    if (this.refs.get(token) !== event) return false
    const result = active.claimHead(key, this.id, token)
    if (result) this.refs.delete(token)
    return result === 1
  }

  claimImmediate(event: T, key: string, active: InFlightEventIDs): boolean {
    // Resolve the opaque object reference without crossing into WASM
    // for every preceding queue item. Only Rust changes queue order.
    for (const [token, ref] of this.refs) {
      if (ref !== event) continue
      const claimed = active.claimImmediate(key, this.id, token)
      this.refs.delete(token)
      return claimed
    }
    return active.claimImmediate(key, this.id, 0)
  }

  indexOf(event: T): number {
    for (let index = 0, length = this.length; index < length; index++) {
      if (this.get(index) === event) return index
    }
    return -1
  }

  claimParallel(token: number, key: string, active: InFlightEventIDs): boolean {
    if (!active.claimParallel(key, this.id, token)) return false
    this.refs.delete(token)
    return true
  }

  push(event: T): number {
    const token = this.token()
    this.refs.set(token, event)
    core.abxbus_queue_push(this.id, token)
    return token
  }

  remove(index: number): void {
    this.refs.delete(core.abxbus_queue_remove(this.id, index))
  }

  clear(): void {
    core.abxbus_queue_clear(this.id)
    this.refs.clear()
  }
}
