import assert from 'node:assert/strict'
import { dlopen, toString } from 'node:ffi'
import { z } from 'zod'
import { BaseEvent } from './src/index.ts'

const PyTsIntResultEvent = BaseEvent.extend('PyTsIntResultEvent', {
  value: z.number().int(), label: z.string(), event_result_type: z.number().int(),
})
const { functions } = dlopen(process.argv[1], {
  abxbus_connect: { arguments: ['uint16', 'string'], return: 'pointer' },
  abxbus_request: { arguments: ['pointer', 'string'], return: 'pointer' },
  abxbus_release: { arguments: ['pointer'], return: 'void' },
  abxbus_disconnect: { arguments: ['pointer'], return: 'void' },
})
const client = functions.abxbus_connect(1, process.argv[2])
assert(client)
function request(type, fields) {
  const ptr = functions.abxbus_request(client, JSON.stringify({ type, ...fields }))
  assert(ptr)
  try {
    const reply = JSON.parse(toString(ptr))
    assert.notEqual(reply.type, 'error', reply.message)
    return reply
  } finally {
    functions.abxbus_release(ptr)
  }
}
try {
  const { bus_id } = request('register_bus', { name: 'CrossRuntime' })
  const { handler_id } = request('register_handler', { bus_id, handler_name: 'increment', event_pattern: 'PyTsIntResultEvent' })
  console.log(bus_id)
  const call = request('wait_invocation', { timeout: 15 })
  assert.equal(call.handler_id, handler_id)
  const event = PyTsIntResultEvent.fromJSON(call.event)
  assert.equal(event.label, 'parent')
  const result = PyTsIntResultEvent.event_result_type.parse(event.value + 1)
  request('handler_outcome', { invocation_id: call.invocation_id, outcome: { status: 'completed', result } })
} finally {
  functions.abxbus_disconnect(client)
}
