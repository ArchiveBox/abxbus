//! Build the same dispatch implementation for hosts without a native loader.
//! No allocator or imports: calls can overlap without a per-host runtime lock.
#![no_std]

#[path = "../../abxbus-rust/src/dispatch.rs"]
mod dispatch;

#[panic_handler]
fn panic(_: &core::panic::PanicInfo) -> ! {
    core::arch::wasm32::unreachable()
}
