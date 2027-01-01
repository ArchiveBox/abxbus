import { BaseEvent } from './BaseEvent.js'
import { core } from './core.js'
import type { Session } from './Session.js'
import type { EventPattern, FindWindow } from './types.js'
import { normalizeEventPattern } from './types.js'
import { monotonicDatetime } from './helpers.js'

export type EventHistoryFindOptions = {
  past?: FindWindow
  future?: FindWindow
  child_of?: BaseEvent | null
  event_is_child_of?: (event: BaseEvent, ancestor: BaseEvent) => boolean
  wait_for_future_match?: (
    event_pattern: string | '*',
    matches: (event: BaseEvent) => boolean,
    future: FindWindow
  ) => Promise<BaseEvent | null>
} & Record<string, unknown>

export type EventHistoryFilterOptions = EventHistoryFindOptions & { limit?: number | null }

export type EventHistoryTrimOptions<TEvent extends BaseEvent = BaseEvent> = {
  is_event_complete?: (event: TEvent) => boolean
  on_remove?: (event: TEvent) => void
  owner_label?: string
  max_history_size?: number | null
  max_history_drop?: boolean
}

export class EventHistory<TEvent extends BaseEvent = BaseEvent> implements Iterable<[string, TEvent]> {
  max_history_size: number | null
  max_history_drop: boolean

  private _events: Map<string, TEvent>
  _session?: Session

  constructor(options: { max_history_size?: number | null; max_history_drop?: boolean } = {}) {
    this.max_history_size = options.max_history_size === undefined ? 100 : options.max_history_size
    this.max_history_drop = options.max_history_drop ?? false
    this._events = new Map()
  }

  get size(): number {
    if (this._session) return this._session.history(null, true).event_ids.length
    return this._events.size
  }

  [Symbol.iterator](): Iterator<[string, TEvent]> {
    return this.entries()
  }

  entries(): IterableIterator<[string, TEvent]> {
    if (this._session)
      return this._session
        .historyEvents<TEvent>()
        .map((event): [string, TEvent] => [event.event_id, event])
        .values()
    return this._events.entries()
  }

  keys(): IterableIterator<string> {
    if (this._session) return this._session.history(null, true).event_ids.values()
    return this._events.keys()
  }

  values(): IterableIterator<TEvent> {
    if (this._session) return this._session.historyEvents<TEvent>().values()
    return this._events.values()
  }

  clear(): void {
    if (this._session) return this._session.clearHistory()
    this._events.clear()
  }

  get(event_id: string): TEvent | undefined {
    if (this._session) return this._session.historyEvents<TEvent>(event_id)[0]
    return this._events.get(event_id)
  }

  set(event_id: string, event: TEvent): this {
    if (this._session) {
      if (event_id !== event.event_id) throw new Error('History key must match event_id')
      this._session.addEvent(event)
      return this
    }
    this._events.set(event_id, event)
    return this
  }

  has(event_id: string): boolean {
    if (this._session) return this._session.history(event_id, true).event_ids.length > 0
    return this._events.has(event_id)
  }

  delete(event_id: string): boolean {
    if (this._session) return this._session.removeEvent(event_id)
    return this._events.delete(event_id)
  }

  addEvent(event: TEvent): void {
    this.set(event.event_id, event)
  }

  getEvent(event_id: string): TEvent | undefined {
    return this.get(event_id)
  }

  removeEvent(event_id: string): boolean {
    return this.delete(event_id)
  }

  hasEvent(event_id: string): boolean {
    return this.has(event_id)
  }

  static normalizeEventPattern(event_pattern: EventPattern | '*'): string | '*' {
    return normalizeEventPattern(event_pattern)
  }

  find(event_pattern: '*', where?: (event: TEvent) => boolean, options?: EventHistoryFindOptions): Promise<TEvent | null>
  find<TMatch extends TEvent>(
    event_pattern: EventPattern<TMatch>,
    where?: (event: TMatch) => boolean,
    options?: EventHistoryFindOptions
  ): Promise<TMatch | null>
  async find(
    event_pattern: EventPattern<TEvent> | '*',
    where: (event: TEvent) => boolean = () => true,
    options: EventHistoryFindOptions = {}
  ): Promise<TEvent | null> {
    // `limit` field-equality filter would collide with filter()'s cap arg; route it through `where`.
    let effective_where = where
    let effective_options: EventHistoryFindOptions = options
    if (Object.prototype.hasOwnProperty.call(options, 'limit')) {
      const { limit: limit_field_value, ...rest } = options as EventHistoryFindOptions & { limit: unknown }
      const inner_where = where
      effective_where = (event: TEvent) => (event as unknown as Record<string, unknown>).limit === limit_field_value && inner_where(event)
      effective_options = rest as EventHistoryFindOptions
    }
    const results = await this.filter(event_pattern as EventPattern<TEvent> | '*', effective_where, {
      ...effective_options,
      limit: 1,
    })
    return results.length > 0 ? results[0] : null
  }

  filter(event_pattern: '*', where?: (event: TEvent) => boolean, options?: EventHistoryFilterOptions): Promise<TEvent[]>
  filter<TMatch extends TEvent>(
    event_pattern: EventPattern<TMatch>,
    where?: (event: TMatch) => boolean,
    options?: EventHistoryFilterOptions
  ): Promise<TMatch[]>
  async filter(
    event_pattern: EventPattern<TEvent> | '*',
    where: (event: TEvent) => boolean = () => true,
    options: EventHistoryFilterOptions = {}
  ): Promise<TEvent[]> {
    const past = options.past ?? true
    const future = options.future ?? false
    const child_of = options.child_of ?? null
    const eventIsChildOf = options.event_is_child_of ?? ((event: BaseEvent, ancestor: BaseEvent) => this.eventIsChildOf(event, ancestor))
    const waitForFutureMatch = options.wait_for_future_match
    const limit = options.limit ?? null
    if (past === false && future === false) {
      return []
    }

    if (limit !== null && limit <= 0) {
      return []
    }

    const event_key = EventHistory.normalizeEventPattern(event_pattern)
    const cutoff_at = past === true ? null : monotonicDatetime(new Date(Date.now() - Math.max(0, Number(past)) * 1000).toISOString())

    const event_field_filters = Object.entries(options).filter(
      ([key, value]) =>
        key !== 'past' &&
        key !== 'future' &&
        key !== 'child_of' &&
        key !== 'event_is_child_of' &&
        key !== 'wait_for_future_match' &&
        key !== 'limit' &&
        value !== undefined
    )

    const matches = (event: BaseEvent): boolean =>
      (event_key === '*' || event.event_type === event_key) &&
      (!child_of || eventIsChildOf(event, child_of)) &&
      event_field_filters.every(([field_name, expected]) => (event as unknown as Record<string, unknown>)[field_name] === expected) &&
      where(event as TEvent)

    const results: TEvent[] = []
    if (past !== false) {
      const history_values = Array.from(this.values())
      for (let i = history_values.length - 1; i >= 0; i -= 1) {
        const event = history_values[i]
        if (cutoff_at !== null && event.event_created_at < cutoff_at) {
          continue
        }
        if (matches(event)) {
          results.push(event)
          if (limit !== null && results.length >= limit) {
            return results
          }
        }
      }
    }

    if (future === false || !waitForFutureMatch) {
      return results
    }

    const future_match = (await waitForFutureMatch(event_key, matches, future)) as TEvent | null
    if (future_match !== null) {
      results.push(future_match)
    }
    return results
  }

  trimEventHistory(options: EventHistoryTrimOptions<TEvent> = {}): number {
    const max_history_size = options.max_history_size ?? this.max_history_size
    const max_history_drop = options.max_history_drop ?? this.max_history_drop
    if (max_history_size === null) {
      return 0
    }

    const is_event_complete = options.is_event_complete ?? ((event: TEvent) => event.event_status === 'completed')
    const on_remove = options.on_remove

    if (max_history_size === 0) {
      let removed_count = 0
      for (const [event_id, event] of Array.from(this._events.entries())) {
        if (!is_event_complete(event)) {
          continue
        }
        this._events.delete(event_id)
        on_remove?.(event)
        removed_count += 1
      }
      return removed_count
    }

    if (!max_history_drop || this.size <= max_history_size) {
      return 0
    }

    // A normal insertion displaces one completed leaf. Check live parent
    // references without allocating a child map and two arrays of every
    // retained event. A custom predicate still sees the full ordered scan.
    if (this.size === max_history_size + 1 && !options.is_event_complete) {
      const oldest = this._events.values().next().value
      if (oldest?.event_status === 'completed') {
        let hasChild = false
        for (const event of this._events.values()) {
          if (event.event_parent_id === oldest.event_id) {
            hasChild = true
            break
          }
        }
        if (!hasChild && this._events.delete(oldest.event_id)) {
          on_remove?.(oldest)
          return 1
        }
      }
    }

    // Take the snapshot outside WASM: the completion predicate may itself
    // dispatch, resize memory or trim another bus. One-based indices keep
    // zero available for events with no parent in this history.
    const entries = Array.from(this._events.entries())
    const snapshot = new Uint32Array(entries.length)
    let positions: Map<string, number> | undefined
    for (const [i, [, event]] of entries.entries()) {
      let parent = 0
      if (event.event_parent_id) {
        positions ??= new Map(entries.map(([id], index) => [id, index + 1]))
        parent = positions.get(event.event_parent_id) ?? 0
      }
      snapshot[i] = (parent << 1) | Number(is_event_complete(event))
    }
    const addr = core.abxbus_history(snapshot.length)
    new Uint32Array(core.memory.buffer, addr, snapshot.length).set(snapshot)
    const count = core.abxbus_trim_history(max_history_size)
    snapshot.set(new Uint32Array(core.memory.buffer, addr, count))
    for (let i = 0; i < count; i++) {
      const [id, event] = entries[snapshot[i]]
      this._events.delete(id)
      on_remove?.(event)
    }
    return count
  }

  private eventIsChildOf(event: BaseEvent, ancestor: BaseEvent): boolean {
    let current_parent_id = event.event_parent_id
    const visited = new Set<string>()

    while (current_parent_id && !visited.has(current_parent_id)) {
      if (current_parent_id === ancestor.event_id) {
        return true
      }
      visited.add(current_parent_id)
      const parent = this.get(current_parent_id)
      if (!parent) {
        return false
      }
      current_parent_id = parent.event_parent_id
    }

    return false
  }
}
