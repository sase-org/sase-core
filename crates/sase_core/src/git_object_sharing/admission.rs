//! Clone admission: refuse new writes when a filesystem is below the floor.

use super::policy_wire::{
    require_policy_schema, CloneAdmissionDecisionWire,
    CloneAdmissionFilesystemWire, CloneAdmissionRequestWire,
    GitObjectSharingPolicyError, ADMISSION_REASON_BELOW_FLOOR,
    ADMISSION_REASON_FLOOR_DISABLED, ADMISSION_REASON_MISSING_READING,
    ADMISSION_REASON_PROBE_ERROR, ADMISSION_REASON_REUSE,
    ADMISSION_REASON_SUFFICIENT_SPACE,
    GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
};

pub fn decide_clone_admission(
    request: &CloneAdmissionRequestWire,
) -> Result<CloneAdmissionDecisionWire, GitObjectSharingPolicyError> {
    require_policy_schema(request.schema_version)?;
    if request.is_reuse {
        return Ok(decision(
            true,
            ADMISSION_REASON_REUSE,
            request.floor_bytes,
            None,
            None,
            "existing checkout reuse does not require admission",
        ));
    }
    if request.floor_bytes == 0 {
        return Ok(decision(
            true,
            ADMISSION_REASON_FLOOR_DISABLED,
            0,
            None,
            None,
            "zero floor disables free-space probes",
        ));
    }
    if request.filesystems.is_empty() {
        return Ok(decision(
            false,
            ADMISSION_REASON_MISSING_READING,
            request.floor_bytes,
            None,
            None,
            "positive floor requires a reading for every destination filesystem",
        ));
    }
    for fs in &request.filesystems {
        if let Some(decision) = filesystem_refusal(fs, request.floor_bytes) {
            return Ok(decision);
        }
    }
    Ok(decision(
        true,
        ADMISSION_REASON_SUFFICIENT_SPACE,
        request.floor_bytes,
        None,
        None,
        "every destination filesystem has at least the floor available",
    ))
}

fn filesystem_refusal(
    fs: &CloneAdmissionFilesystemWire,
    floor: u64,
) -> Option<CloneAdmissionDecisionWire> {
    let destination = Some(fs.path.clone());
    if let Some(error) = fs
        .probe_error
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        return Some(decision(
            false,
            ADMISSION_REASON_PROBE_ERROR,
            floor,
            destination,
            None,
            format!("free-space probe failed: {error}"),
        ));
    }
    match fs.available_bytes {
        None => Some(decision(
            false,
            ADMISSION_REASON_MISSING_READING,
            floor,
            destination,
            None,
            "missing free-space reading at a positive floor refuses the write",
        )),
        Some(available) if available < floor => Some(decision(
            false,
            ADMISSION_REASON_BELOW_FLOOR,
            floor,
            destination,
            Some(available),
            format!(
                "available {available} bytes is below the required {floor} bytes"
            ),
        )),
        Some(_) => None,
    }
}

fn decision(
    admitted: bool,
    reason: &str,
    required_bytes: u64,
    destination: Option<String>,
    available_bytes: Option<u64>,
    detail: impl Into<String>,
) -> CloneAdmissionDecisionWire {
    CloneAdmissionDecisionWire {
        schema_version: GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
        admitted,
        reason: reason.to_string(),
        required_bytes,
        destination,
        available_bytes,
        detail: detail.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(
        floor: u64,
        is_reuse: bool,
        filesystems: Vec<CloneAdmissionFilesystemWire>,
    ) -> CloneAdmissionRequestWire {
        CloneAdmissionRequestWire {
            schema_version: GIT_OBJECT_SHARING_POLICY_WIRE_SCHEMA_VERSION,
            floor_bytes: floor,
            is_reuse,
            filesystems,
        }
    }

    fn fs(
        path: &str,
        available: Option<u64>,
        error: Option<&str>,
    ) -> CloneAdmissionFilesystemWire {
        CloneAdmissionFilesystemWire {
            path: path.to_string(),
            available_bytes: available,
            probe_error: error.map(str::to_string),
        }
    }

    #[test]
    fn reuse_and_zero_floor_skip_probes() {
        let reuse = decide_clone_admission(&request(
            10,
            true,
            vec![fs("/dest", Some(0), None)],
        ))
        .unwrap();
        assert!(reuse.admitted);
        assert_eq!(reuse.reason, ADMISSION_REASON_REUSE);

        let disabled =
            decide_clone_admission(&request(0, false, vec![])).unwrap();
        assert!(disabled.admitted);
        assert_eq!(disabled.reason, ADMISSION_REASON_FLOOR_DISABLED);
    }

    #[test]
    fn equal_to_floor_admits_and_below_refuses() {
        let equal = decide_clone_admission(&request(
            100,
            false,
            vec![fs("/dest", Some(100), None)],
        ))
        .unwrap();
        assert!(equal.admitted);
        assert_eq!(equal.reason, ADMISSION_REASON_SUFFICIENT_SPACE);

        let below = decide_clone_admission(&request(
            100,
            false,
            vec![fs("/dest", Some(99), None)],
        ))
        .unwrap();
        assert!(!below.admitted);
        assert_eq!(below.reason, ADMISSION_REASON_BELOW_FLOOR);
        assert_eq!(below.destination.as_deref(), Some("/dest"));
        assert_eq!(below.available_bytes, Some(99));
        assert_eq!(below.required_bytes, 100);
    }

    #[test]
    fn missing_reading_and_probe_error_refuse() {
        let missing = decide_clone_admission(&request(
            1,
            false,
            vec![fs("/dest", None, None)],
        ))
        .unwrap();
        assert!(!missing.admitted);
        assert_eq!(missing.reason, ADMISSION_REASON_MISSING_READING);

        let probe = decide_clone_admission(&request(
            1,
            false,
            vec![fs("/dest", Some(8), Some("statfs failed"))],
        ))
        .unwrap();
        assert!(!probe.admitted);
        assert_eq!(probe.reason, ADMISSION_REASON_PROBE_ERROR);
        assert!(probe.detail.contains("statfs failed"));
    }

    #[test]
    fn every_filesystem_must_clear_the_floor() {
        let split = decide_clone_admission(&request(
            50,
            false,
            vec![fs("/a", Some(80), None), fs("/b", Some(40), None)],
        ))
        .unwrap();
        assert!(!split.admitted);
        assert_eq!(split.destination.as_deref(), Some("/b"));
    }
}
