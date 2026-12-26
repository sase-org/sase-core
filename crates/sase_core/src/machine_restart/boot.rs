//! Bring the restart record into the boot that is running now.

use serde::{Deserialize, Serialize};

use super::error::MachineRestartError;
use super::record::{
    check_schema, default_schema_version, new_record, required, usable_time,
    RestartKindWire, RestartRecordWire, RestartStateWire,
};

/// A restart this soon after a recovery is a repeated one: the recovery may
/// have brought the machine down, so everything is held and the user is asked.
pub const REPEATED_RESTART_SECONDS: f64 = 600.0;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RestartBootRequestWire {
    #[serde(default = "default_schema_version")]
    pub schema_version: u32,
    /// The ID to use when a new record is needed.
    pub restart_id: String,
    #[serde(default)]
    pub host: String,
    pub boot_id: String,
    /// When this boot began. The service host may start much later.
    pub booted_at: f64,
    /// The boot that ended, when the host knows it.
    #[serde(default)]
    pub ended_boot_id: Option<String>,
    pub at: f64,
    /// This machine's newest record, active or not.
    #[serde(default)]
    pub previous: Option<RestartRecordWire>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestartBootOutcomeWire {
    /// The restart was not planned, so a new record starts recovering.
    Created,
    /// A planned restart came back and starts recovering.
    CameBack,
    /// The record already belongs to this boot. Only the service host
    /// restarted, or a planned restart has not happened yet.
    Unchanged,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RestartBootWire {
    pub outcome: RestartBootOutcomeWire,
    pub record: RestartRecordWire,
    /// The unfinished recovery that `record` replaces. Save it first.
    #[serde(default)]
    pub superseded: Option<RestartRecordWire>,
}

/// Return the record that covers this boot, and whether it just began.
///
/// The host calls this each time it starts, so it must not matter how often.
pub fn machine_restart_boot(
    request: &RestartBootRequestWire,
) -> Result<RestartBootWire, MachineRestartError> {
    check_schema(request.schema_version)?;
    let boot_id = required(&request.boot_id, "boot_id")?;
    let at = usable_time(request.at, "at")?;
    let booted_at = usable_time(request.booted_at, "booted_at")?;

    let mut superseded = None;
    let mut last_recovery_at = None;
    let mut came_back = None;
    if let Some(previous) = &request.previous {
        check_schema(previous.schema_version)?;
        let this_boot = Some(boot_id.as_str());
        if previous.boot_id.as_deref() == this_boot
            || previous.ended_boot_id.as_deref() == this_boot
        {
            return Ok(RestartBootWire {
                outcome: RestartBootOutcomeWire::Unchanged,
                record: previous.clone(),
                superseded: None,
            });
        }
        last_recovery_at = previous.last_recovery_at;
        if previous.state.is_before_boot() {
            let mut record = previous.clone();
            record.touch(at)?;
            came_back = Some(record);
        } else if previous.state == RestartStateWire::Recovering {
            let mut record = previous.clone();
            record.touch(at)?;
            record.state = RestartStateWire::Superseded;
            record.superseded_by =
                Some(required(&request.restart_id, "restart_id")?);
            record.ended_at = Some(at);
            superseded = Some(record);
        }
    }

    let (outcome, mut record) = match came_back {
        Some(record) => (RestartBootOutcomeWire::CameBack, record),
        None => {
            let mut record = new_record(
                &request.restart_id,
                &request.host,
                RestartKindWire::Unplanned,
                RestartStateWire::Recovering,
                at,
            )?;
            record.ended_boot_id = request
                .ended_boot_id
                .as_deref()
                .map(str::trim)
                .filter(|boot| !boot.is_empty())
                .map(str::to_string);
            (RestartBootOutcomeWire::Created, record)
        }
    };
    record.state = RestartStateWire::Recovering;
    record.boot_id = Some(boot_id);
    record.booted_at = Some(booted_at);
    // A boot that seems to predate the recovery means the clock moved. That
    // counts as repeated too, because asking is the safe answer.
    record.repeated = last_recovery_at
        .is_some_and(|last| booted_at - last <= REPEATED_RESTART_SECONDS);
    record.last_recovery_at = Some(at);
    Ok(RestartBootWire {
        outcome,
        record,
        superseded,
    })
}
