use sha1::{Digest, Sha1};
use uuid::Uuid;

pub fn uuid_v7_string() -> String {
    Uuid::now_v7().to_string()
}

pub fn handler_id_namespace() -> Uuid {
    // UUIDv5(DNS, "abxbus-handler") is a protocol constant, independent of
    // the bus or handler. Only hash the variable seed during registration.
    Uuid::from_u128(0x98dc1aae_798a_597c_8b2e_2c0511f4a81a)
}

pub fn compute_handler_id(
    eventbus_id: &str,
    handler_name: &str,
    handler_file_path: Option<&str>,
    handler_registered_at: &str,
    event_pattern: &str,
) -> String {
    // Stream the protocol's UUIDv5 name instead of allocating the joined
    // seed. RustCrypto selects hardware acceleration where available.
    let digest = Sha1::new()
        .chain_update(handler_id_namespace().as_bytes())
        .chain_update(eventbus_id)
        .chain_update(b"|")
        .chain_update(handler_name)
        .chain_update(b"|")
        .chain_update(handler_file_path.unwrap_or("unknown"))
        .chain_update(b"|")
        .chain_update(handler_registered_at)
        .chain_update(b"|")
        .chain_update(event_pattern)
        .finalize();
    uuid::Builder::from_sha1_bytes(digest[..16].try_into().unwrap())
        .into_uuid()
        .to_string()
}
