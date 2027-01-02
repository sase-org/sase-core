//! The table of levels and profiles, and the reader of the `urgency` block.

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::queue_directive::parse_queue_capacity_value;

const DAY_MINUTES: u32 = 24 * 60;

/// Whose turns a typed level covers.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "snake_case")]
pub enum UrgencyAppliesToWire {
    /// Workers, and agents with no role.
    #[default]
    Workers,
    /// Every turn, so planners and researchers too.
    Everyone,
}

/// One urgency level. It has `keep_free` or a capacity, never both.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UrgencyLevelWire {
    pub level: u32,
    pub description: String,
    /// Units of the machine that this level leaves to others.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keep_free: Option<u32>,
    /// A limit in units that no profile changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_capacity: Option<u32>,
    /// The same as a share of the machine.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub queue_capacity_multiplier: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<i32>,
    #[serde(default)]
    pub applies_to: UrgencyAppliesToWire,
}

/// Wall-clock hours in minutes after midnight. The end is not included, and
/// an end before the start falls on the next day.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UrgencyHoursWire {
    pub start_minute: u32,
    pub end_minute: u32,
}

impl UrgencyHoursWire {
    pub(super) fn contains(&self, minute: u32) -> bool {
        if self.start_minute < self.end_minute {
            (self.start_minute..self.end_minute).contains(&minute)
        } else {
            minute >= self.start_minute || minute < self.end_minute
        }
    }

    fn overlaps(&self, other: &Self) -> bool {
        self.contains(other.start_minute) || other.contains(self.start_minute)
    }
}

/// One urgency profile.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UrgencyProfileWire {
    pub name: String,
    pub description: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub icon: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hours: Option<UrgencyHoursWire>,
    /// Units that this profile takes off every level's `keep_free`.
    #[serde(default)]
    pub free_up: u32,
}

/// The `urgency` block, read and checked.
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UrgencyTableWire {
    /// Level of a worker that names none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_level: Option<u32>,
    /// Level of every agent that a job starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_level: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_profile: Option<String>,
    /// Most urgent first.
    #[serde(default)]
    pub levels: Vec<UrgencyLevelWire>,
    /// In the order of the configuration.
    #[serde(default)]
    pub profiles: Vec<UrgencyProfileWire>,
}

impl UrgencyTableWire {
    pub fn level(&self, level: u32) -> Option<&UrgencyLevelWire> {
        self.levels.iter().find(|item| item.level == level)
    }

    pub fn profile(&self, name: &str) -> Option<&UrgencyProfileWire> {
        self.profiles.iter().find(|item| item.name == name)
    }
}

/// One mistake in the block.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UrgencyProblemWire {
    /// Where it is, such as `urgency.levels.u2.priority`.
    pub path: String,
    pub message: String,
}

/// The result of [`read_urgency_config`].
#[derive(Debug, Clone, PartialEq, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UrgencyConfigWire {
    /// Absent when there is no block, and when the block has a problem. Half a
    /// table could free agents that a complete one holds back.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table: Option<UrgencyTableWire>,
    #[serde(default)]
    pub problems: Vec<UrgencyProblemWire>,
}

/// Read the merged `urgency` block and report every problem in it.
pub fn read_urgency_config(block: &Value) -> UrgencyConfigWire {
    if block.is_null() {
        return UrgencyConfigWire::default();
    }
    let mut reader = Reader::default();
    let table = reader.table(block);
    UrgencyConfigWire {
        table: reader.problems.is_empty().then_some(table),
        problems: reader.problems,
    }
}

#[derive(Default)]
struct Reader {
    problems: Vec<UrgencyProblemWire>,
}

impl Reader {
    fn problem(&mut self, path: &str, message: impl Into<String>) {
        self.problems.push(UrgencyProblemWire {
            path: path.to_string(),
            message: message.into(),
        });
    }

    fn table(&mut self, block: &Value) -> UrgencyTableWire {
        let path = "urgency";
        let Some(block) = self.map(
            path,
            block,
            &[
                "default_level",
                "job_level",
                "default_profile",
                "levels",
                "profiles",
            ],
        ) else {
            return UrgencyTableWire::default();
        };
        let mut level_names = Vec::new();
        let mut levels = Vec::new();
        for (key, value) in self.entries(path, block, "levels") {
            let path = format!("{path}.levels.{key}");
            let Some(number) = level_number(key) else {
                self.problem(
                    &path,
                    "Name a level with u and its number, such as u2.",
                );
                continue;
            };
            level_names.push(number);
            levels.extend(self.level(&path, number, value));
        }
        levels.sort_by_key(|level: &UrgencyLevelWire| level.level);

        let mut profile_names = Vec::new();
        let mut profiles: Vec<UrgencyProfileWire> = Vec::new();
        for (key, value) in self.entries(path, block, "profiles") {
            profile_names.push(key.as_str());
            let path = format!("{path}.profiles.{key}");
            let Some(profile) = self.profile(&path, key, value) else {
                continue;
            };
            for other in &profiles {
                if let (Some(hours), Some(others)) =
                    (profile.hours, other.hours)
                {
                    if hours.overlaps(&others) {
                        self.problem(
                            &format!("{path}.hours"),
                            format!(
                                "These hours overlap those of {}. Only one profile can apply at a time.",
                                other.name
                            ),
                        );
                    }
                }
            }
            profiles.push(profile);
        }

        let named_level = |reader: &mut Self, key: &str| {
            let path = format!("{path}.{key}");
            let number = reader.whole_number(&path, block.get(key))?;
            if !level_names.contains(&number) {
                reader.problem(
                    &path,
                    format!(
                        "There is no level u{number} under urgency.levels."
                    ),
                );
            }
            Some(number)
        };
        let default_level = named_level(self, "default_level");
        let job_level = named_level(self, "job_level");
        let default_profile =
            self.text("urgency.default_profile", block.get("default_profile"));
        if let Some(name) = default_profile.as_deref() {
            if !profile_names.contains(&name) {
                self.problem(
                    "urgency.default_profile",
                    format!(
                        "There is no profile {name} under urgency.profiles."
                    ),
                );
            }
        }
        UrgencyTableWire {
            default_level,
            job_level,
            default_profile,
            levels,
            profiles,
        }
    }

    fn level(
        &mut self,
        path: &str,
        level: u32,
        value: &Value,
    ) -> Option<UrgencyLevelWire> {
        let fields = self.map(
            path,
            value,
            &[
                "description",
                "keep_free",
                "capacity",
                "priority",
                "applies_to",
            ],
        )?;
        let description = self.description(path, fields);
        let keep_free = self.whole_number(
            &format!("{path}.keep_free"),
            fields.get("keep_free"),
        );
        let given = |key: &str| fields.get(key).is_some_and(|v| !v.is_null());
        if given("keep_free") == given("capacity") {
            self.problem(
                path,
                "A level needs either keep_free or capacity, and not both.",
            );
        }
        let capacity = fields
            .get("capacity")
            .filter(|value| !value.is_null())
            .and_then(|value| {
                let raw = match value {
                    Value::String(text) => text.trim().to_string(),
                    other => other.to_string(),
                };
                match parse_queue_capacity_value(&raw) {
                    Ok(capacity) => Some(capacity),
                    Err(error) => {
                        self.problem(
                            &format!("{path}.capacity"),
                            error.message,
                        );
                        None
                    }
                }
            })
            .unwrap_or_default();
        let priority_path = format!("{path}.priority");
        let priority = self
            .whole_number(&priority_path, fields.get("priority"))
            .and_then(|number| {
                let priority = i32::try_from(number).ok();
                if priority.is_none() {
                    self.problem(&priority_path, "This number is too large.");
                }
                priority
            });
        let applies_path = format!("{path}.applies_to");
        let applies_to = match self
            .text(&applies_path, fields.get("applies_to"))
            .as_deref()
        {
            None | Some("workers") => UrgencyAppliesToWire::Workers,
            Some("everyone") => UrgencyAppliesToWire::Everyone,
            Some(_) => {
                self.problem(&applies_path, "Use workers or everyone.");
                UrgencyAppliesToWire::Workers
            }
        };
        Some(UrgencyLevelWire {
            level,
            description,
            keep_free,
            queue_capacity: capacity.queue_capacity,
            queue_capacity_multiplier: capacity.queue_capacity_multiplier,
            priority,
            applies_to,
        })
    }

    fn profile(
        &mut self,
        path: &str,
        name: &str,
        value: &Value,
    ) -> Option<UrgencyProfileWire> {
        let fields = self.map(
            path,
            value,
            &["description", "icon", "hours", "free_up"],
        )?;
        let description = self.description(path, fields);
        let icon = self.text(&format!("{path}.icon"), fields.get("icon"));
        let hours_path = format!("{path}.hours");
        let hours =
            self.text(&hours_path, fields.get("hours"))
                .and_then(|text| match parse_hours(&text) {
                    Ok(hours) => Some(hours),
                    Err(message) => {
                        self.problem(&hours_path, message);
                        None
                    }
                });
        let free_up = self
            .whole_number(&format!("{path}.free_up"), fields.get("free_up"))
            .unwrap_or(0);
        Some(UrgencyProfileWire {
            name: name.to_string(),
            description,
            icon,
            hours,
            free_up,
        })
    }

    fn map<'a>(
        &mut self,
        path: &str,
        value: &'a Value,
        known: &[&str],
    ) -> Option<&'a Map<String, Value>> {
        let Value::Object(map) = value else {
            self.problem(path, "This must be a mapping.");
            return None;
        };
        for key in map.keys().filter(|key| !known.contains(&key.as_str())) {
            self.problem(
                &format!("{path}.{key}"),
                format!("Unknown key. Use one of: {}.", known.join(", ")),
            );
        }
        Some(map)
    }

    fn entries<'a>(
        &mut self,
        path: &str,
        map: &'a Map<String, Value>,
        key: &str,
    ) -> Vec<(&'a String, &'a Value)> {
        match map.get(key) {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::Object(entries)) => entries.iter().collect(),
            Some(_) => {
                self.problem(
                    &format!("{path}.{key}"),
                    "This must be a mapping.",
                );
                Vec::new()
            }
        }
    }

    fn description(
        &mut self,
        path: &str,
        fields: &Map<String, Value>,
    ) -> String {
        let path = format!("{path}.description");
        let value = fields.get("description").filter(|v| !v.is_null());
        if value.is_none() {
            self.problem(&path, "Add a description.");
        }
        self.text(&path, value).unwrap_or_default()
    }

    fn text(&mut self, path: &str, value: Option<&Value>) -> Option<String> {
        match value {
            None | Some(Value::Null) => None,
            Some(Value::String(text)) if !text.trim().is_empty() => {
                Some(text.trim().to_string())
            }
            Some(_) => {
                self.problem(path, "This must be text, and not empty.");
                None
            }
        }
    }

    fn whole_number(
        &mut self,
        path: &str,
        value: Option<&Value>,
    ) -> Option<u32> {
        let value = value.filter(|value| !value.is_null())?;
        let number = value.as_u64().and_then(|n| u32::try_from(n).ok());
        if number.is_none() {
            self.problem(path, "This must be a whole number, 0 or more.");
        }
        number
    }
}

/// Read `u2` as 2. One level has one spelling, so `u02` is not a level.
fn level_number(key: &str) -> Option<u32> {
    let number: u32 = key.strip_prefix('u')?.parse().ok()?;
    (key == format!("u{number}")).then_some(number)
}

fn parse_hours(text: &str) -> Result<UrgencyHoursWire, &'static str> {
    let hours = text
        .split_once('-')
        .and_then(|(start, end)| {
            Some(UrgencyHoursWire {
                start_minute: minute_of_day(start.trim())?,
                end_minute: minute_of_day(end.trim())?,
            })
        })
        .ok_or(
            "Write hours as a 24-hour start and end, such as \"17:00-00:00\".",
        )?;
    if hours.start_minute == hours.end_minute {
        return Err(
            "The start and the end are the same. Leave out hours for a profile with no schedule.",
        );
    }
    Ok(hours)
}

fn minute_of_day(text: &str) -> Option<u32> {
    let (hour, minute) = text.split_once(':')?;
    let digits = |part: &str| {
        (part.len() == 2 && part.bytes().all(|b| b.is_ascii_digit()))
            .then(|| part.parse::<u32>().ok())
            .flatten()
    };
    let (hour, minute) = (digits(hour)?, digits(minute)?);
    let total = hour * 60 + minute;
    (minute < 60 && total < DAY_MINUTES).then_some(total)
}
