import { wasm } from './dispatch_wasm.js'

// Instantiation is synchronous even in browsers, so EventBus construction
// does not depend on I/O. Only Rust may read or mutate the module memory.
const moduleBytes = Uint8Array.from(atob(wasm), (byte) => byte.charCodeAt(0))
export const core = new WebAssembly.Instance(new WebAssembly.Module(moduleBytes)).exports as {
  abxbus_pauses_new: () => number
  abxbus_pauses_free: (id: number) => void
  abxbus_pauses_clear: (id: number) => void
  abxbus_request_runloop_pause: (id: number) => number
  abxbus_release_runloop_pause: (id: number, token: number) => number
  abxbus_is_paused: (id: number) => number
  abxbus_dispatch_new: (parallel: boolean, first: boolean, count: number) => number
  abxbus_dispatch_start: (id: number) => number
  abxbus_dispatch_finish: (id: number, included: boolean) => number
  abxbus_dispatch_free: (id: number) => void
  abxbus_lock_new: () => number
  abxbus_lock_free: (id: number) => void
  abxbus_lock_acquire: (id: number, size: number, waiter: number) => number
  abxbus_lock_release: (id: number) => number
  abxbus_lock_in_use: (id: number) => number
}
