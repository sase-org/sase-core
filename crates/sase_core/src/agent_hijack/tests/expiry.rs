use super::*;

#[test]
fn reboot_expiry_needs_a_delivered_warning_on_an_earlier_sweep() {
    use crate::agent_hijack::{
        agent_hijack_reboot_expiry as judge, RebootExpiryActionWire::*,
        RebootExpiryRequestWire,
    };
    let mut request = RebootExpiryRequestWire {
        record: record(HIJACK_HELD),
        hijacked_at: Some(10.0),
        ttl_days: 1,
        now: 43210.0,
        warned_at: None,
        warned_key: None,
    };
    assert_eq!(judge(&request).action, Personal);
    request.record.origin = AgentHijackOriginWire::Reboot;
    assert_eq!(judge(&request).action, Keep);
    request.record.restart_id = Some("r".into());
    let warning = judge(&request);
    assert_eq!(warning.action, Warn);
    assert_eq!(warning.warn_at, Some(request.now));
    request.ttl_days = 7;
    assert_eq!(judge(&request).action, Keep);
    request.now = 10.0 + 7.0 * 86400.0;
    assert_eq!(judge(&request).action, Warn);
    request.warned_at = Some(request.now);
    request.warned_key = warning.warning_key;
    assert_eq!(judge(&request).action, Keep);
    request.now += 1.0;
    assert_eq!(judge(&request).action, Verify);
    request.record.hijack_id.push('2');
    assert_eq!(judge(&request).action, Warn);
    request.ttl_days = 0;
    assert_eq!(judge(&request).action, Keep);
    request.ttl_days = 7;
    request.record.state = HIJACK_RESOLVING.into();
    assert_eq!(judge(&request).action, Keep);
}
