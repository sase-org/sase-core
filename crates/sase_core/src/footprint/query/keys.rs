//! Feature-key lookup shared by the overlay and `measured_from`.
//!
//! A key is an exact feature ID or a trailing-`*` glob. An exact ID wins,
//! then the glob with the longest prefix.

use std::collections::BTreeMap;

use super::super::catalog::{valid_day, validate_feature_key};
use super::super::FootprintError;

#[derive(Debug, Clone, Default)]
pub(crate) struct FeatureKeyIndex<T> {
    exact: BTreeMap<String, T>,
    globs: Vec<(String, T)>,
}

impl<T> FeatureKeyIndex<T> {
    pub(crate) fn from_entries(
        entries: impl IntoIterator<Item = (String, T)>,
    ) -> Self {
        let mut exact = BTreeMap::new();
        let mut globs = Vec::new();
        for (key, value) in entries {
            match key.strip_suffix('*') {
                Some(prefix) => globs.push((prefix.to_string(), value)),
                None => {
                    exact.insert(key, value);
                }
            }
        }
        globs.sort_by_key(|item| std::cmp::Reverse(item.0.len()));
        Self { exact, globs }
    }

    pub(crate) fn get(&self, feature_id: &str) -> Option<&T> {
        self.exact.get(feature_id).or_else(|| {
            self.globs
                .iter()
                .find(|(prefix, _)| feature_id.starts_with(prefix.as_str()))
                .map(|(_, value)| value)
        })
    }
}

/// Validate and index a request's `measured_from` days.
pub(crate) fn measured_from_index(
    measured_from: &BTreeMap<String, String>,
) -> Result<FeatureKeyIndex<String>, FootprintError> {
    for (key, day) in measured_from {
        validate_feature_key(key, "measured_from")?;
        if !valid_day(day) {
            return Err(FootprintError::validation(format!(
                "measured_from[{key}] has invalid day {day}"
            )));
        }
    }
    Ok(FeatureKeyIndex::from_entries(measured_from.clone()))
}
