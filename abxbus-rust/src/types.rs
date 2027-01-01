#[cfg(not(abxbus_dispatch))]
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    not(abxbus_dispatch),
    derive(Serialize, Deserialize),
    serde(rename_all = "kebab-case")
)]
pub enum EventConcurrencyMode {
    GlobalSerial,
    BusSerial,
    Parallel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    not(abxbus_dispatch),
    derive(Serialize, Deserialize),
    serde(rename_all = "kebab-case")
)]
pub enum EventHandlerConcurrencyMode {
    Serial,
    Parallel,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    not(abxbus_dispatch),
    derive(Serialize, Deserialize),
    serde(rename_all = "snake_case")
)]
#[repr(u8)]
pub enum EventResultStatus {
    Pending,
    Started,
    Completed,
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    not(abxbus_dispatch),
    derive(Serialize, Deserialize),
    serde(rename_all = "kebab-case")
)]
pub enum EventHandlerCompletionMode {
    All,
    First,
}

#[cfg(not(abxbus_dispatch))]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EventStatus {
    #[default]
    Pending,
    Started,
    Completed,
}
