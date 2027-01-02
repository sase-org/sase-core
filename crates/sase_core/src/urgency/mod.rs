//! Urgency levels and profiles: how soon work starts, and how much room stays free.
//!
//! An agent's record names its level, never the numbers that the level gives.
//! [`crate::runner_capacity`] looks those up in one table at every queue check,
//! so a profile change reaches agents that already wait.
//!
//! [`level`](level) owns the `%urgency` value and a level's limit;
//! [`config`](config) owns the table and the reader of the `urgency` block;
//! [`schedule`](schedule) owns the profile for a moment; and
//! [`choice`](choice) owns the profile that a person picked.

mod choice;
mod config;
mod level;
mod schedule;
#[cfg(test)]
pub(crate) mod tests;

pub use choice::{
    clear_urgency_choice, get_urgency_choice, set_urgency_choice,
    urgency_choice_state_path, UrgencyChoiceError, UrgencyChoiceRequestWire,
    UrgencyChoiceWire, URGENCY_CHOICE_STATE_FILENAME,
    URGENCY_CHOICE_WIRE_SCHEMA_VERSION,
};
pub use config::{
    read_urgency_config, UrgencyAppliesToWire, UrgencyConfigWire,
    UrgencyHoursWire, UrgencyLevelWire, UrgencyProblemWire, UrgencyProfileWire,
    UrgencyTableWire,
};
pub(crate) use level::level_capacity;
pub use level::{
    merge_urgency_level, urgency_limits, UrgencyLevelError, UrgencyLimitWire,
    UrgencyLimitsRequestWire, UrgencyStateWire,
};
pub use schedule::{
    pick_urgency_profile, UrgencyMomentRequestWire, UrgencyMomentWire,
    UrgencyProfileSourceWire, UrgencyScheduleError,
};
