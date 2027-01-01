import { core, transferEventID } from './core.js'

const MONOTONIC_DATETIME_REGEX = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})$/
const MONOTONIC_DATETIME_LENGTH = 30 // YYYY-MM-DDTHH:MM:SS.fffffffffZ
const NS_PER_MS = 1_000_000n
const decoder = new TextDecoder()

const has_performance_now = typeof performance !== 'undefined' && typeof performance.now === 'function'
const monotonic_clock_anchor_ms = has_performance_now ? performance.now() : 0
const monotonic_epoch_anchor_ns = BigInt(Date.now()) * NS_PER_MS

function assertYearRange(date: Date, context: string): void {
  const year = date.getUTCFullYear()
  if (year <= 1990 || year >= 2500) {
    throw new Error(`${context} year must be >1990 and <2500, got ${year}`)
  }
}

export function monotonicDatetime(isostring?: string): string {
  if (isostring !== undefined) {
    if (typeof isostring !== 'string') {
      throw new Error(`monotonicDatetime(isostring?) requires string | undefined, got ${typeof isostring}`)
    }
    if (isostring.length === MONOTONIC_DATETIME_LENGTH) {
      transferEventID(isostring)
      if (core.abxbus_canonical_utc()) return isostring
    }
    const match = MONOTONIC_DATETIME_REGEX.exec(isostring)
    if (!match) {
      throw new Error(`Invalid ISO datetime: ${isostring}`)
    }
    const parsed = new Date(isostring)
    if (Number.isNaN(parsed.getTime())) {
      throw new Error(`Invalid ISO datetime: ${isostring}`)
    }
    assertYearRange(parsed, 'monotonicDatetime(isostring)')
    const base = parsed.toISOString().slice(0, 19)
    const fraction = (match[7] ?? '').padEnd(9, '0')
    const normalized = `${base}.${fraction}Z`
    if (normalized.length !== MONOTONIC_DATETIME_LENGTH) {
      throw new Error(`Expected canonical datetime length ${MONOTONIC_DATETIME_LENGTH}, got ${normalized.length}: ${normalized}`)
    }
    return normalized
  }

  return readTimestamp(core.abxbus_now_iso(epochNs()))
}

function epochNs(): bigint {
  const elapsed_ms = has_performance_now ? performance.now() - monotonic_clock_anchor_ms : 0
  return monotonic_epoch_anchor_ns + BigInt(Math.max(0, Math.floor(elapsed_ms * 1_000_000)))
}

export function handlerTransition(current: number, next: number): string | null {
  const addr = core.abxbus_handler_transition(current, next, epochNs())
  return addr ? readTimestamp(addr) : null
}

function readTimestamp(addr: number): string {
  const stamp = decoder.decode(new Uint8Array(core.memory.buffer, addr, MONOTONIC_DATETIME_LENGTH))
  if (stamp < '1991' || stamp >= '2500') throw new Error(`monotonicDatetime() year must be >1990 and <2500, got ${stamp.slice(0, 4)}`)
  return stamp
}
