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
    let file_path = handler_file_path.unwrap_or("unknown");
    let seed = format!(
        "{}|{}|{}|{}|{}",
        eventbus_id, handler_name, file_path, handler_registered_at, event_pattern
    );
    Uuid::new_v5(&handler_id_namespace(), seed.as_bytes()).to_string()
}
