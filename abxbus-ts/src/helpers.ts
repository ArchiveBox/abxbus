import { core } from './core.js'

const MONOTONIC_DATETIME_REGEX = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})$/
const MONOTONIC_DATETIME_LENGTH = 30 // YYYY-MM-DDTHH:MM:SS.fffffffffZ
// Dates through the 28th exist in every month. Validate the common UTC
// representation without allocating a match array or parsing it into a Date.
// Month boundaries, offsets, and rollover still need calendar normalization.
const CANONICAL_UTC = /^(?:199[1-9]|2[0-4]\d\d)-(?:0[1-9]|1[0-2])-(?:0[1-9]|1\d|2[0-8])T(?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d\.\d{9}Z$/
const NS_PER_MS = 1_000_000n
const NS_PER_SECOND = 1_000_000_000n

const has_performance_now = typeof performance !== 'undefined' && typeof performance.now === 'function'
const monotonic_clock_anchor_ms = has_performance_now ? performance.now() : 0
const monotonic_epoch_anchor_ns = BigInt(Date.now()) * NS_PER_MS

function assertYearRange(date: Date, context: string): void {
  const year = date.getUTCFullYear()
  if (year <= 1990 || year >= 2500) {
    throw new Error(`${context} year must be >1990 and <2500, got ${year}`)
  }
}

function formatEpochNs(epoch_ns: bigint): string {
  const epoch_ms = Number(epoch_ns / NS_PER_MS)
  const date = new Date(epoch_ms)
  if (Number.isNaN(date.getTime())) {
    throw new Error(`Failed to format datetime from epoch ns: ${epoch_ns.toString()}`)
  }
  assertYearRange(date, 'monotonicDatetime()')
  const base = date.toISOString().slice(0, 19)
  const fraction = (epoch_ns % NS_PER_SECOND).toString().padStart(9, '0')
  const normalized = `${base}.${fraction}Z`
  if (normalized.length !== MONOTONIC_DATETIME_LENGTH) {
    throw new Error(`Expected canonical datetime length ${MONOTONIC_DATETIME_LENGTH}, got ${normalized.length}: ${normalized}`)
  }
  return normalized
}

export function monotonicDatetime(isostring?: string): string {
  if (isostring !== undefined) {
    if (typeof isostring !== 'string') {
      throw new Error(`monotonicDatetime(isostring?) requires string | undefined, got ${typeof isostring}`)
    }
    if (isostring.length === MONOTONIC_DATETIME_LENGTH && CANONICAL_UTC.test(isostring)) return isostring
    const match = MONOTONIC_DATETIME_REGEX.exec(isostring)
    if (!match) {
      throw new Error(`Invalid ISO datetime: ${isostring}`)
    }
    const parsed = new Date(isostring)
    if (Number.isNaN(parsed.getTime())) {
      throw new Error(`Invalid ISO datetime: ${isostring}`)
    }
    assertYearRange(parsed, 'monotonicDatetime(isostring)')
    // Generated handler timestamps are already in UTC at nanosecond precision.
    // Date still validates the input; rebuild it if the calendar rolled over
    // (e.g. February 30 or 24:00) or an offset needs converting.
    if (
      match[8] === 'Z' &&
      match[7]?.length === 9 &&
      parsed.getUTCDate() === Number(match[3]) &&
      parsed.getUTCHours() === Number(match[4])
    ) {
      return isostring
    }
    const base = parsed.toISOString().slice(0, 19)
    const fraction = (match[7] ?? '').padEnd(9, '0')
    const normalized = `${base}.${fraction}Z`
    if (normalized.length !== MONOTONIC_DATETIME_LENGTH) {
      throw new Error(`Expected canonical datetime length ${MONOTONIC_DATETIME_LENGTH}, got ${normalized.length}: ${normalized}`)
    }
    return normalized
  }

  const elapsed_ms = has_performance_now ? performance.now() - monotonic_clock_anchor_ms : 0
  const elapsed_ns = BigInt(Math.max(0, Math.floor(elapsed_ms * 1_000_000)))
  return formatEpochNs(core.abxbus_monotonic_ns(monotonic_epoch_anchor_ns + elapsed_ns))
}
