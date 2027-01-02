import assert from 'node:assert/strict'
import { once } from 'node:events'
import { z } from 'zod'
import { BaseEvent, EventBus } from './src/index.ts'

const PyTsIntResultEvent = BaseEvent.extend('PyTsIntResultEvent', {
  value: z.number().int(), label: z.string(), event_result_type: z.number().int(),
})

const bus = new EventBus('CrossRuntime')
const received = Promise.withResolvers()
try {
  bus.on(PyTsIntResultEvent, function increment(event) {
    assert(event instanceof PyTsIntResultEvent)
    if (event.label === 'parent') received.resolve(event.event_id)
    return event.value + 1
  })
  const emitted = bus.emit(new PyTsIntResultEvent({value: 12, label: 'child'}))
  assert.equal(await emitted.now({timeout: 5}), emitted)
  assert.equal(await emitted.eventResult(), 13)
  assert.equal(bus.event_history.getEvent(emitted.event_id), emitted)
  assert(bus.event_history.removeEvent(emitted.event_id))
  assert(!bus.event_history.delete(emitted.event_id))
  bus.event_history.addEvent(emitted)
  assert.equal(bus.event_history.getEvent(emitted.event_id), emitted)
  bus.event_history.clear()
  assert.equal(bus.event_history.size, 0)
  // A passive subscription is not an outstanding Node operation. Await the
  // actual cross-process event as well as the callback that handles it.
  const incoming = bus.find(PyTsIntResultEvent, {past: false, future: 10, label: 'parent'})
  console.log(bus.id)
  const [command] = await once(process.stdin, 'data')
  process.stdin.pause()
  const mode = command.toString().trim()
  assert(mode === 'typescript' || mode === 'first_result')
  const outbound = bus.emit(new PyTsIntResultEvent({ value: 11, label: 'typescript' }))
  if (mode === 'first_result') {
    assert.equal(await outbound.now({ first_result: true, timeout: 10 }), outbound)
    assert.equal(await outbound.eventResult({ raise_if_any: false }), 12)
    console.log(outbound.event_id)
  }
  assert.equal(await outbound.wait({timeout: 10}), outbound)
  assert.deepEqual(await outbound.eventResultsList(), [12,33,22,44])
  console.log(outbound.event_id)
  const incomingParent = await incoming
  assert(incomingParent)
  await incomingParent.wait({ timeout: 10 })
  const event_id = await received.promise
  assert(await bus.waitUntilIdle(5))
  const parent = await bus.find(PyTsIntResultEvent, {event_id})
  assert.equal(parent.label, 'parent')
  assert.deepEqual(await parent.eventResultsList(), [8,21,14,28])
} finally {
  await bus.destroy()
}
