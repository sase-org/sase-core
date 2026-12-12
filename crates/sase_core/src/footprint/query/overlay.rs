//! Overlay matching for report and card queries.

use serde_json::Value;

use super::super::catalog::validate_overlay_shape;
use super::super::FootprintError;
use super::keys::FeatureKeyIndex;

#[derive(Debug, Clone, Default)]
pub(crate) struct OverlayFeature {
    pub protected: Option<String>,
    pub keep: Option<String>,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct OverlayIndex {
    features: FeatureKeyIndex<OverlayFeature>,
    retire_with: Vec<Vec<String>>,
}

impl OverlayIndex {
    pub(crate) fn parse(overlay: &Value) -> Result<Self, FootprintError> {
        validate_overlay_shape(overlay)?;
        let Some(object) = overlay.as_object() else {
            return Ok(Self::default());
        };
        let mut index = Self::default();
        if let Some(features) =
            object.get("features").and_then(Value::as_object)
        {
            index.features = FeatureKeyIndex::from_entries(
                features
                    .iter()
                    .map(|(key, value)| (key.clone(), parse_feature(value))),
            );
        }
        if let Some(groups) =
            object.get("retire_with").and_then(Value::as_array)
        {
            for group in groups {
                let Some(ids) = group.as_array() else {
                    continue;
                };
                let parsed: Vec<String> = ids
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect();
                if parsed.len() >= 2 {
                    index.retire_with.push(parsed);
                }
            }
        }
        Ok(index)
    }

    pub(crate) fn get(&self, feature_id: &str) -> Option<&OverlayFeature> {
        self.features.get(feature_id)
    }

    pub(crate) fn retire_with(&self, feature_id: &str) -> Vec<String> {
        let mut siblings = Vec::new();
        for group in &self.retire_with {
            if group.iter().any(|id| id == feature_id) {
                for id in group {
                    if id != feature_id && !siblings.contains(id) {
                        siblings.push(id.clone());
                    }
                }
            }
        }
        siblings
    }
}

fn parse_feature(value: &Value) -> OverlayFeature {
    let object = match value.as_object() {
        Some(object) => object,
        None => return OverlayFeature::default(),
    };
    OverlayFeature {
        protected: object
            .get("protected")
            .and_then(Value::as_str)
            .map(str::to_string),
        keep: object
            .get("keep")
            .and_then(Value::as_str)
            .map(str::to_string),
    }
}
