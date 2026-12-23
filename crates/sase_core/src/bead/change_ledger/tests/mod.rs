//! Tests for the bead change ledger.

mod files;
mod merging;
mod processes;
mod pruning;

use super::*;

const BEAD: &str = "demo-1.2";
const SESSION: &str = "user.host.demo-1.2";

fn at(minute: u32) -> String {
    format!("2026-12-22T19:{minute:02}:00.000000Z")
}

fn event(id: &str, timestamp: &str) -> BeadChangeSignalEventWire {
    BeadChangeSignalEventWire {
        event_id: id.to_string(),
        kind: "note_added".to_string(),
        fields: Vec::new(),
        origin: "human".to_string(),
        actor: "user".to_string(),
        timestamp: timestamp.to_string(),
    }
}

fn update(minute: u32) -> BeadSessionRecordUpdateWire {
    BeadSessionRecordUpdateWire {
        session_id: SESSION.to_string(),
        bead_id: BEAD.to_string(),
        at: at(minute),
        ..Default::default()
    }
}

fn ids(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| value.to_string()).collect()
}

fn event_ids(signal: &BeadChangeSignalWire) -> Vec<&str> {
    signal
        .events
        .iter()
        .map(|event| event.event_id.as_str())
        .collect()
}
