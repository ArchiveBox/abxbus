import assert from 'node:assert/strict'
import { test } from 'node:test'
import { BaseEvent, EventBus } from '../src/index.js'

test('completion of a copy does not remove an independent in-flight event from zero history', async () => {
  const first = new EventBus('First', { max_history_size: 0 })
  const second = new EventBus('Second')
  const SlowEvent = BaseEvent.extend('SlowEvent', {})
  const entered = Promise.withResolvers<void>()
  const release = Promise.withResolvers<void>()
  first.on(SlowEvent, async () => {
    entered.resolve()
    await release.promise
    return 7
  })
  second.on(SlowEvent, () => 14)
  const event = SlowEvent({})
  const copy = SlowEvent.fromJSON(event.toJSON())
  try {
    first.emit(event)
    await entered.promise
    await second.emit(copy).now({ timeout: 2 })
    assert.deepEqual(await copy.eventResultsList(), [14])
    assert.equal(event.event_status, 'started')
    assert.equal(first.event_history.get(event.event_id), event)
    release.resolve()
    await event.wait({ timeout: 2 })
    assert.deepEqual(await event.eventResultsList(), [7])
    assert.equal(first.event_history.size, 0)
  } finally {
    release.resolve()
    await first.destroy()
    await second.destroy()
  }
})
