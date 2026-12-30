//! Strict, tier-aware validation for authored SASE plan documents.
//!
//! Plan discovery deliberately stays tolerant. This module is its strict
//! sibling for proposal, approval, commit, and CI boundaries: it validates a
//! complete markdown document, reports every independently discoverable
//! problem, and returns a normalized typed plan only when no errors remain.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value as JsonValue};
use serde_yaml::{Mapping, Value as YamlValue};

use crate::artifact_link::{
    canonicalize_artifact_link_ref, MAX_ARTIFACT_LINK_DESCRIPTION_CHARS,
};
use crate::artifact_ref::{
    canonical_artifact_ref_kind, parse_artifact_ref, ArtifactRefKindWire,
    ArtifactRefPayloadWire,
};
use crate::bead::validate_model_value;

use super::artifact_link::sdd_plan_header_block_problem;
use super::decisions::{
    validate_decision_body, validate_decision_frontmatter,
    PlanDecisionCalloutWire, PlanDecisionWire,
};
use super::read::split_frontmatter;
use super::wire::{PlanError, PLAN_WIRE_SCHEMA_VERSION};

/// Canonical form restated in the `header-invalid` message, so an agent can
/// repair the block from the diagnostic alone.
const HEADER_BLOCK_REMEDY: &str = "SASE owns the plan header block: a link-shaped section (`PLAN`, `PROMPT`, `PARENT`, `BEAD`) must be a bolded key followed by exactly one Markdown link and nothing else, and a list-shaped section (`AGENTS`, `ARTIFACTS`, `COMMITS`) must be a bare bolded key whose entries are indented bullets. Delete the hand-authored text; SASE rewrites this block itself.";

const COMMON_FIELDS: &[&str] =
    &["tier", "title", "goal", "research", "model", "decisions"];
const TALE_FIELDS: &[&str] = &["size", "expect_commit"];
const TRANSIENT_FIELDS: &[&str] = &["links"];
const SYSTEM_FIELDS: &[&str] = &[
    "create_time",
    "status",
    "decided_by",
    "decided_via",
    "prompt",
    "project",
    "bead",
    "proposed_by",
    "proposed_with",
    "parent",
    "bead_id",
];
const EPIC_FIELDS: &[&str] =
    &["phases", "patch", "changespec", "bug_id", "parent_bead"];
const RESEARCH_ENTRY_FIELDS: &[&str] = &["ref", "why"];
const MAX_RESEARCH_ENTRIES: usize = 5;
const PHASE_FIELDS: &[&str] = &[
    "id",
    "title",
    "depends_on",
    "description",
    "size",
    "model",
    "expect_commit",
];

const PHASE_DESCRIPTION_DESCRIPTION: &str = "Phase bead description: name this phase's section in the plan body and briefly summarize that section. Do not reference the plan file itself; `sase bead read` already displays it.";
const SIZE_FIELD_TYPE: &str = "xsmall | small | medium | large | xlarge";
const TALE_SIZE_FIELD_TYPE: &str = "xsmall | small | medium";
const TALE_SIZE_DESCRIPTION: &str = "Estimated tale scope: `xsmall`, `small`, or `medium`; read `sase/memory/sase_sizes.md` with `/sase_memory_read` for size guidance.";
const PHASE_SIZE_DESCRIPTION: &str = "Estimated phase scope: `xsmall`, `small`, `medium`, `large`, or `xlarge`; read `sase/memory/sase_sizes.md` with `/sase_memory_read` for size guidance.";
const PHASE_MODEL_DESCRIPTION: &str = "Model for this phase's agent: an explicit model overrides size-derived routing; read `sase/memory/sase_sizes.md` with `/sase_memory_read` for size and routing guidance.";
const EXPECT_COMMIT_FIELD_TYPE: &str = "boolean (default true)";
const PHASE_EXPECT_COMMIT_DESCRIPTION: &str = "Whether this phase's agent is expected to land a commit. Applies only to `xsmall`, `small`, and `medium` phases; `large` and `xlarge` phases launch with `#plan` to propose a tale or child epic and are not stamped for commits. Omit it (default `true`) unless the phase only runs commands or verifies state, so finishing without a commit is its intended outcome; then set `false` and say why in the phase `description`. Never set it to excuse work that might turn out to be unnecessary: a commit-expected agent that finds nothing to change reports that itself with a typed `NO_COMMIT_REASON`.";
const TALE_EXPECT_COMMIT_DESCRIPTION: &str = "Whether the tale's coder is expected to land a commit. Omit it (default `true`) unless the tale only runs commands or verifies state, so finishing without a commit is its intended outcome; then set `false` and say why in the plan body. Never set it to excuse work that might turn out to be unnecessary: a commit-expected agent that finds nothing to change reports that itself with a typed `NO_COMMIT_REASON`.";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PlanTier {
    Tale,
    Epic,
    Legend,
}

impl PlanTier {
    fn parse(value: &str) -> Result<Self, PlanError> {
        match value {
            "tale" => Ok(Self::Tale),
            "epic" => Ok(Self::Epic),
            "legend" => Ok(Self::Legend),
            _ => Err(PlanError::validation(format!(
                "unsupported plan tier `{value}`; expected `tale`, `epic`, or `legend`"
            ))),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Tale => "tale",
            Self::Epic => "epic",
            Self::Legend => "legend",
        }
    }

    fn is_multi_phase(self) -> bool {
        matches!(self, Self::Epic | Self::Legend)
    }
}

/// Validation policy for authored plans versus legacy launch consumption.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanValidationMode {
    /// Require every field in the current authoring schema.
    Authoring,
    /// Accept a missing legacy phase size as `small` with a warning.
    Launch,
    /// As strict as Authoring, while also allowing system-written answers and
    /// dropping bad tale or epic `research` entries with a warning.
    Archived,
}

impl PlanValidationMode {
    fn parse(value: &str) -> Result<Self, PlanError> {
        match value {
            "authoring" => Ok(Self::Authoring),
            "launch" => Ok(Self::Launch),
            "archived" => Ok(Self::Archived),
            _ => Err(PlanError::validation(format!(
                "unsupported plan validation mode `{value}`; expected `authoring`, `launch`, or `archived`"
            ))),
        }
    }
}

/// One actionable validation problem.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanDiagnosticWire {
    pub severity: String,
    pub code: String,
    pub field_path: String,
    pub message: String,
    pub line: Option<u64>,
}

/// Ordered machine-readable metadata for one accepted frontmatter field.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlanFrontmatterFieldSpecWire {
    pub name: String,
    #[serde(rename = "type")]
    pub field_type: String,
    pub required: bool,
    pub description: String,
    pub example: JsonValue,
}

/// A normalized epic phase.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanPhaseWire {
    pub id: String,
    pub title: String,
    pub depends_on: Vec<String>,
    pub description: Option<String>,
    pub size: String,
    pub model: Option<String>,
    /// Authored commit expectation; serialized only when `false`, so plans
    /// without the opt-out keep their exact wire bytes.
    #[serde(
        default = "expect_commit_default",
        skip_serializing_if = "is_true"
    )]
    pub expect_commit: bool,
}

/// One report a plan names, and what the plan takes from it.
///
/// `why` is `null` for a plain-string entry, which carries no reason.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanResearchEntryWire {
    #[serde(rename = "ref")]
    pub reference: String,
    #[serde(default)]
    pub why: Option<String>,
}

/// The normalized plan structure returned after successful validation.
///
/// The decision and research fields are additive: plans without them serialize
/// exactly as before, so `PLAN_WIRE_SCHEMA_VERSION` stays 3.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidatedPlanWire {
    pub tier: String,
    pub goal: String,
    pub size: Option<String>,
    pub model: Option<String>,
    pub title: Option<String>,
    /// Tale-only commit expectation; always `true` for multi-phase plans,
    /// whose opt-out lives on each phase. Serialized only when `false`.
    #[serde(
        default = "expect_commit_default",
        skip_serializing_if = "is_true"
    )]
    pub expect_commit: bool,
    pub phases: Vec<PlanPhaseWire>,
    /// Plain references, in the same order as `research_entries`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub research: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub research_entries: Vec<PlanResearchEntryWire>,
    #[serde(rename = "changespec", alias = "patch")]
    pub patch: Option<String>,
    pub bug_id: Option<i64>,
    pub parent_bead: Option<String>,
    pub bead: Option<String>,
    pub proposed_by: Option<String>,
    pub proposed_with: Option<String>,
    pub parent: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub decisions: Vec<PlanDecisionWire>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub decision_callouts: Vec<PlanDecisionCalloutWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub decided_via: Option<String>,
}

fn expect_commit_default() -> bool {
    true
}

fn is_true(value: &bool) -> bool {
    *value
}

/// Complete validation result. Warnings do not make `ok` false.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlanValidationResultWire {
    pub schema_version: u64,
    pub ok: bool,
    pub diagnostics: Vec<PlanDiagnosticWire>,
    pub plan: Option<ValidatedPlanWire>,
}

/// Validate one complete markdown plan document against an explicit tier.
pub fn plan_validate(
    content: &str,
    tier: &str,
) -> Result<PlanValidationResultWire, PlanError> {
    plan_validate_with_mode(content, tier, "authoring")
}

/// Validate a plan with an explicit authoring or launch-consumption policy.
pub fn plan_validate_with_mode(
    content: &str,
    tier: &str,
    mode: &str,
) -> Result<PlanValidationResultWire, PlanError> {
    let tier = PlanTier::parse(tier)?;
    let mode = PlanValidationMode::parse(mode)?;
    Ok(Validator::new(content, tier, mode).validate())
}

/// Return the ordered authoritative frontmatter field metadata for a tier.
pub fn plan_frontmatter_schema(
    tier: &str,
) -> Result<Vec<PlanFrontmatterFieldSpecWire>, PlanError> {
    let tier = PlanTier::parse(tier)?;
    let mut fields = vec![
        field_spec(
            "tier",
            "tale | epic | legend",
            true,
            "Plan-file tier. It must match the tier supplied by the caller.",
            json!(tier.as_str()),
        ),
        field_spec(
            "title",
            "non-empty string",
            true,
            "Human-readable plan title.",
            json!(match tier {
                PlanTier::Tale => "Ship the requested capability",
                PlanTier::Epic => "Workspace GC rewrite",
                PlanTier::Legend => "Multi-epic platform program",
            }),
        ),
        field_spec(
            "goal",
            "non-empty string",
            true,
            "Outcome the plan is designed to achieve.",
            json!("The requested capability works end to end."),
        ),
    ];

    let research_example = json!([{
        "ref": "research:202612/program_research.md",
        "why": "Sets the takeover rules and the two refusals"
    }]);
    fields.push(match tier {
        PlanTier::Tale | PlanTier::Epic => field_spec(
            "research",
            "list of 1-5 {ref, why} mappings",
            false,
            "Reports that shaped this plan. `ref` is a non-plan artifact ref (`research:...`, `attachment:...`, or custom `<doc>:`) or safe repo-relative file path, each named once. `why` is one line of at most 240 characters saying what this plan takes from the report, not what the report is. Omit the field when no report shaped the plan.",
            research_example,
        ),
        PlanTier::Legend => field_spec(
            "research",
            "non-empty string or list of 1-5 strings or {ref, why} mappings",
            true,
            "Pre-existing, non-plan research locator(s) backing this legend: a non-plan artifact ref (`research:...`, `attachment:...`, or custom `<doc>:`) or safe repo-relative file path; 1-5 unique entries. `why` is one line of at most 240 characters saying what this legend takes from the report.",
            research_example,
        ),
    });

    if tier == PlanTier::Tale {
        fields.push(field_spec(
            "size",
            TALE_SIZE_FIELD_TYPE,
            true,
            TALE_SIZE_DESCRIPTION,
            json!("small"),
        ));
        fields.push(field_spec(
            "expect_commit",
            EXPECT_COMMIT_FIELD_TYPE,
            false,
            TALE_EXPECT_COMMIT_DESCRIPTION,
            json!(false),
        ));
    }

    fields.push(field_spec(
        "model",
        "non-empty string",
        false,
        match tier {
            PlanTier::Tale => "Model for the tale's coder follow-up.",
            PlanTier::Epic => "Model for the epic's land agent.",
            PlanTier::Legend => "Model for the legend's land agent.",
        },
        json!("codex/gpt-5.6-sol"),
    ));

    fields.extend([
        field_spec(
            "decisions",
            "optional ordered map of at most 5 decisions",
            false,
            "Reviewer decisions answered inside the plan review, in author order. An absent or empty map adds no plan fields.",
            json!({"tui_note": {"ask": "Edit the TUI note?", "default": false, "memory": ["tui.md"], "requested": "please update the tui note"}}),
        ),
        field_spec(
            "decisions.<id>.ask",
            "required one-line question of at most 120 characters",
            true,
            "The question the reviewer answers. Phrase toggles so yes means do the work; a missing trailing `?` warns.",
            json!("Edit the TUI note?"),
        ),
        field_spec(
            "decisions.<id>.choices",
            "optional map of 2-5 choice keys to consequence labels",
            false,
            "Presence selects the choice kind; absence selects a toggle. Keys match ^[a-z][a-z0-9_]*$ with at most 24 characters, labels are one-line consequences of at most 100 characters.",
            json!({"mode": "Group by mode", "pane": "Group by pane"}),
        ),
        field_spec(
            "decisions.<id>.default",
            "required default value",
            true,
            "A YAML boolean for toggles (use `true`/`false`, never `yes`/`on` strings) or exactly one authored choice key for choices.",
            json!(false),
        ),
        field_spec(
            "decisions.<id>.why",
            "optional one-line reason of at most 100 characters",
            false,
            "Why the default is recommended. Forbidden on memory decisions; the requested or corrects quote explains those.",
            json!("Keeps the review to one keystroke"),
        ),
        field_spec(
            "decisions.<id>.memory",
            "optional non-empty list of memory read selectors",
            false,
            "Toggles only. Selectors look like `note.md`, `web`, or `web:keyword`, including nested note paths and keyword aliases; core checks syntax and the host resolves identities.",
            json!(["tui.md"]),
        ),
        field_spec(
            "decisions.<id>.requested",
            "human quote for a memory decision defaulting to true",
            false,
            "Memory toggles only: one line of 3-300 characters quoting the human request. Required when the authored memory default is true and no `corrects` quote is given.",
            json!("please update the tui note"),
        ),
        field_spec(
            "decisions.<id>.corrects",
            "quoted false claim for a memory decision defaulting to true",
            false,
            "Memory toggles only: one line of 3-300 characters copied from the note's current text, naming a claim that is false or misleading or that the plan's own work makes so. Lets the memory default be true without a human request; exclusive with `requested`.",
            json!("sase plan approve writes the durable plan"),
        ),
        field_spec(
            "decisions.<id>.answer",
            "system-written answer",
            false,
            "The accepted value, written by SASE when the plan is reviewed. Forbidden in Authoring mode; validated against the decision kind in Launch and Archived modes.",
            json!(true),
        ),
    ]);

    if tier.is_multi_phase() {
        let (phases_type, phases_description, phases_example) = match tier {
            PlanTier::Legend => (
                "non-empty list of phase mappings (>= 2 xlarge)",
                "Legend phases in creation and execution order; at least 2 phases must declare `size: xlarge`, and every phase requires a `description`.",
                json!([
                    {
                        "id": "core",
                        "title": "Core architecture",
                        "depends_on": [],
                        "description": "'Core architecture' section: deliver the foundational child epic.",
                        "size": "xlarge"
                    },
                    {
                        "id": "surface",
                        "title": "Surface integration",
                        "depends_on": ["core"],
                        "description": "'Surface integration' section: deliver the downstream child epic.",
                        "size": "xlarge"
                    }
                ]),
            ),
            PlanTier::Epic | PlanTier::Tale => (
                "non-empty list of phase mappings",
                "Epic phases in creation and execution order.",
                json!([{
                    "id": "core",
                    "title": "Core implementation",
                    "depends_on": [],
                    "size": "small"
                }]),
            ),
        };
        fields.extend([
            field_spec(
                "phases",
                phases_type,
                true,
                phases_description,
                phases_example,
            ),
            field_spec(
                "phases[].id",
                "unique slug string",
                true,
                "Stable phase identifier used by dependency references.",
                json!("core"),
            ),
            field_spec(
                "phases[].title",
                "non-empty string",
                true,
                "Title used for the phase bead.",
                json!("Core implementation"),
            ),
            field_spec(
                "phases[].depends_on",
                "list of earlier phase ids",
                true,
                "Dependency phase ids. Use an empty list for an unblocked phase.",
                json!([]),
            ),
            field_spec(
                "phases[].description",
                if tier == PlanTier::Legend {
                    "non-empty string"
                } else {
                    "string"
                },
                tier == PlanTier::Legend,
                PHASE_DESCRIPTION_DESCRIPTION,
                json!("'Core validator' section: build the shared validation engine and its JSON wire."),
            ),
            field_spec(
                "phases[].size",
                SIZE_FIELD_TYPE,
                true,
                PHASE_SIZE_DESCRIPTION,
                json!("small"),
            ),
            field_spec(
                "phases[].model",
                "non-empty string",
                false,
                PHASE_MODEL_DESCRIPTION,
                json!("claude/haiku"),
            ),
            field_spec(
                "phases[].expect_commit",
                EXPECT_COMMIT_FIELD_TYPE,
                false,
                PHASE_EXPECT_COMMIT_DESCRIPTION,
                json!(false),
            ),
            field_spec(
                "patch",
                "non-empty string",
                false,
                "Patch metadata forwarded to the epic bead.",
                json!("workspace_gc"),
            ),
            field_spec(
                "bug_id",
                "integer",
                false,
                "Bug metadata forwarded to the epic bead; requires `patch`.",
                json!(12345),
            ),
            field_spec(
                "parent_bead",
                "non-empty string",
                false,
                "SASE-managed parent bead id used when creating a child epic.",
                json!("sase-7z.1"),
            ),
        ]);
    }

    fields.push(field_spec(
        "links",
        "list of {ref, relation, description} mappings",
        false,
        "`sase plan propose` consumes this transient authoring inlet into typed artifact links and removes it from archived frontmatter.",
        json!([{
            "ref": "research:202608/source.md",
            "relation": "derives-from",
            "description": "uses its measurements"
        }]),
    ));

    fields.extend([
        field_spec(
            "create_time",
            "system-managed value",
            false,
            "Creation timestamp maintained by SASE.",
            json!("2026-07-14 12:43:46"),
        ),
        field_spec(
            "status",
            "system-managed value",
            false,
            "Plan lifecycle status maintained by SASE.",
            json!("wip"),
        ),
        field_spec(
            "decided_by",
            "system-managed value",
            false,
            "Who accepted the decisions, written by SASE: `reviewer`, `auto`, or `agent`. Forbidden in Authoring mode.",
            json!("reviewer"),
        ),
        field_spec(
            "decided_via",
            "system-managed value",
            false,
            "Surface that accepted the decisions, written by SASE: `tui`, `telegram`, `mobile`, or `cli`. Absent when `decided_by` is `auto`; forbidden in Authoring mode.",
            json!("tui"),
        ),
        field_spec(
            "bead",
            "non-empty string",
            false,
            "bead id of the agent that proposed this plan, written by SASE",
            json!("sase-88.1"),
        ),
        field_spec(
            "proposed_by",
            "non-empty string",
            false,
            "Name of the SASE agent that proposed this plan, written by SASE.",
            json!("bbugyi200.athena.q8--plan"),
        ),
        field_spec(
            "proposed_with",
            "non-empty string",
            false,
            "Provider/model of the SASE agent that proposed this plan, written by SASE.",
            json!("claude/opus"),
        ),
        field_spec(
            "project",
            "non-empty string",
            false,
            "SASE project this machine-local proposal belongs to, written by `sase plan propose`; removed when the plan is archived into a project plan store.",
            json!("sase"),
        ),
        field_spec(
            "parent",
            "non-empty string",
            false,
            "Deprecated parent epic plan reference. Use the Markdown PARENT header bullet; this field remains readable for committed history.",
            json!("sase/repos/plans/202607/example.md"),
        ),
        field_spec(
            "bead_id",
            "system-managed value",
            false,
            "Epic bead id written by SASE after creation.",
            json!("sase-61"),
        ),
    ]);
    Ok(fields)
}

fn field_spec(
    name: &str,
    field_type: &str,
    required: bool,
    description: &str,
    example: JsonValue,
) -> PlanFrontmatterFieldSpecWire {
    PlanFrontmatterFieldSpecWire {
        name: name.to_string(),
        field_type: field_type.to_string(),
        required,
        description: description.to_string(),
        example,
    }
}

struct Validator<'a> {
    content: &'a str,
    tier: PlanTier,
    mode: PlanValidationMode,
    diagnostics: Vec<PlanDiagnosticWire>,
}

impl<'a> Validator<'a> {
    fn new(content: &'a str, tier: PlanTier, mode: PlanValidationMode) -> Self {
        Self {
            content,
            tier,
            mode,
            diagnostics: Vec::new(),
        }
    }

    fn validate(mut self) -> PlanValidationResultWire {
        let Some((yaml, body)) = self.strict_frontmatter() else {
            return self.finish(None);
        };
        let index = SourceIndex::new(&yaml);

        if body.trim().is_empty() {
            self.push_direct(
                "error",
                "body-empty",
                "",
                "plan markdown body must not be empty",
                None,
            );
        }
        self.validate_header_block();

        let value = match serde_yaml::from_str::<YamlValue>(&yaml) {
            Ok(value) => value,
            Err(error) => {
                let line =
                    error.location().map(|location| location.line() as u64 + 1);
                self.push_direct(
                    "error",
                    "yaml-invalid",
                    "",
                    format!("frontmatter is not valid YAML: {error}"),
                    line,
                );
                return self.finish(None);
            }
        };
        let Some(mapping) = value.as_mapping() else {
            self.push_direct(
                "error",
                "frontmatter-not-mapping",
                "",
                "frontmatter YAML must be a mapping",
                Some(2),
            );
            return self.finish(None);
        };

        self.validate_top_level_keys(mapping, &index);
        let authored_tier = self.validate_tier(mapping, &index);
        let title = self.required_non_empty_string(mapping, "title", &index);
        let goal = self.required_non_empty_string(mapping, "goal", &index);
        let size = match self.tier {
            PlanTier::Tale => self.validate_tale_size(mapping, &index),
            PlanTier::Epic | PlanTier::Legend => None,
        };
        let expect_commit = match self.tier {
            PlanTier::Tale => {
                self.optional_expect_commit_at(mapping, "expect_commit", &index)
            }
            PlanTier::Epic | PlanTier::Legend => true,
        };
        let model = self.optional_model(mapping, "model", &index);
        let project =
            self.optional_non_empty_string(mapping, "project", &index);
        let bead = self.optional_non_empty_string(mapping, "bead", &index);
        let proposed_by =
            self.optional_non_empty_string(mapping, "proposed_by", &index);
        let proposed_with =
            self.optional_non_empty_string(mapping, "proposed_with", &index);
        let parent = self.optional_non_empty_string(mapping, "parent", &index);
        if parent.is_some() {
            self.push(
                "warning",
                "parent-frontmatter-deprecated",
                "parent",
                "`parent` frontmatter is deprecated; use the Markdown PARENT header bullet",
                &index,
            );
        }

        let research_entries = self.validate_research(mapping, &index);
        let (phases, patch, bug_id, parent_bead) = match self.tier {
            PlanTier::Tale => (Vec::new(), None, None, None),
            PlanTier::Epic | PlanTier::Legend => {
                let patch = self
                    .optional_non_empty_string(mapping, "patch", &index)
                    .or_else(|| {
                        self.optional_non_empty_string(
                            mapping,
                            "changespec",
                            &index,
                        )
                    });
                let bug_id = self.optional_integer(mapping, "bug_id", &index);
                if mapping_value(mapping, "bug_id").is_some() && patch.is_none()
                {
                    self.push(
                        "error",
                        "bug-id-without-patch",
                        "bug_id",
                        "`bug_id` requires a non-empty `patch`",
                        &index,
                    );
                }
                let parent_bead = self.optional_non_empty_string(
                    mapping,
                    "parent_bead",
                    &index,
                );
                let phases = self.validate_phases(mapping, &index);
                (phases, patch, bug_id, parent_bead)
            }
        };

        let frontmatter =
            validate_decision_frontmatter(mapping, &index, self.mode);
        for diagnostic in frontmatter.diagnostics {
            self.push_direct(
                diagnostic.severity.as_str(),
                diagnostic.code.as_str(),
                diagnostic.field_path.as_str(),
                diagnostic.message,
                diagnostic.line,
            );
        }
        // Body lines count from the original document (frontmatter
        // included): the opening `---`, the frontmatter lines, and the
        // closing `---` precede the first body line.
        let body_base = yaml.lines().count() as u64 + 3;
        let body_outcome = validate_decision_body(
            &body,
            body_base,
            &frontmatter.infos,
            &index,
        );
        for diagnostic in body_outcome.diagnostics {
            self.push_direct(
                diagnostic.severity.as_str(),
                diagnostic.code.as_str(),
                diagnostic.field_path.as_str(),
                diagnostic.message,
                diagnostic.line,
            );
        }

        let has_errors = self
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.severity == "error");
        let plan = (!has_errors).then(|| ValidatedPlanWire {
            tier: authored_tier.expect("valid tier must be present"),
            goal: goal.expect("valid goal must be present"),
            size,
            model,
            title,
            expect_commit,
            phases,
            research: research_entries
                .iter()
                .map(|entry| entry.reference.clone())
                .collect(),
            research_entries,
            patch,
            bug_id,
            parent_bead,
            bead,
            proposed_by,
            proposed_with,
            parent,
            project,
            decisions: frontmatter.decisions,
            decision_callouts: body_outcome.callouts,
            decided_by: frontmatter.decided_by,
            decided_via: frontmatter.decided_via,
        });
        self.finish(plan)
    }

    /// Reject a leading plan-header block that does not parse.
    ///
    /// The block is machine-owned, so a bullet the parser refuses can only
    /// have been hand-authored; catching it here costs one edit instead of a
    /// failed launch at the archive boundary that rewrites the block.
    fn validate_header_block(&mut self) {
        let Some(problem) = sdd_plan_header_block_problem(self.content) else {
            return;
        };
        self.push_direct(
            "error",
            "header-invalid",
            "",
            format!(
                "plan header block is invalid: {}. {HEADER_BLOCK_REMEDY}",
                problem.reason
            ),
            problem.line,
        );
    }

    fn strict_frontmatter(&mut self) -> Option<(String, String)> {
        let opens = self.content == "---"
            || self.content.starts_with("---\n")
            || self.content.starts_with("---\r\n");
        if !opens {
            self.push_direct(
                "error",
                "frontmatter-missing",
                "",
                "frontmatter must open with `---` at byte 0",
                Some(1),
            );
            return None;
        }
        let (frontmatter, body) = split_frontmatter(self.content);
        let Some(frontmatter) = frontmatter else {
            self.push_direct(
                "error",
                "frontmatter-unclosed",
                "",
                "frontmatter is missing its closing `---` marker",
                Some(1),
            );
            return None;
        };
        Some((frontmatter, body))
    }

    fn validate_top_level_keys(
        &mut self,
        mapping: &Mapping,
        index: &SourceIndex,
    ) {
        for key in mapping.keys() {
            let Some(key) = key.as_str() else {
                self.push_direct(
                    "error",
                    "unknown-key",
                    "",
                    "frontmatter keys must be strings",
                    Some(2),
                );
                continue;
            };
            if COMMON_FIELDS.contains(&key)
                || TRANSIENT_FIELDS.contains(&key)
                || SYSTEM_FIELDS.contains(&key)
            {
                continue;
            }
            if TALE_FIELDS.contains(&key) {
                match self.tier {
                    PlanTier::Tale => {}
                    PlanTier::Epic => {
                        self.push(
                            "error",
                            "unknown-key",
                            key,
                            format!(
                                "tale-only field `{key}` is invalid when validating an epic"
                            ),
                            index,
                        );
                    }
                    PlanTier::Legend => {
                        self.push(
                            "error",
                            "legend-inert-field",
                            key,
                            format!(
                                "tale-only field `{key}` is forbidden at top level on a legend"
                            ),
                            index,
                        );
                    }
                }
                continue;
            }
            if EPIC_FIELDS.contains(&key) {
                if self.tier == PlanTier::Tale {
                    self.push(
                        "warning",
                        "tale-inert-field",
                        key,
                        format!(
                            "epic-only field `{key}` is inert when validating a tale"
                        ),
                        index,
                    );
                }
                continue;
            }
            self.push(
                "error",
                "unknown-key",
                key,
                format!("unknown frontmatter field `{key}`"),
                index,
            );
        }
    }

    fn validate_tier(
        &mut self,
        mapping: &Mapping,
        index: &SourceIndex,
    ) -> Option<String> {
        let tier = self.required_non_empty_string(mapping, "tier", index)?;
        if !matches!(tier.as_str(), "tale" | "epic" | "legend") {
            self.push(
                "error",
                "tier-invalid",
                "tier",
                "`tier` must be `tale`, `epic`, or `legend`",
                index,
            );
            return None;
        }
        if tier != self.tier.as_str() {
            self.push(
                "error",
                "tier-mismatch",
                "tier",
                format!(
                    "authored tier `{tier}` does not match requested tier `{}`",
                    self.tier.as_str()
                ),
                index,
            );
        }
        Some(tier)
    }

    /// Validate `research` and return its accepted entries in author order.
    ///
    /// Outside Authoring, a bad value on a tale or epic is a warning and only
    /// that entry is dropped: archived plans carried the field before it had
    /// any meaning there.
    fn validate_research(
        &mut self,
        mapping: &Mapping,
        index: &SourceIndex,
    ) -> Vec<PlanResearchEntryWire> {
        let Some(value) = mapping_value(mapping, "research") else {
            if self.tier == PlanTier::Legend {
                self.push_research(
                    "required-missing",
                    "research",
                    "required field `research` is missing",
                    index,
                );
            }
            return Vec::new();
        };
        let items = match value {
            YamlValue::String(_) => vec![("research".to_string(), value)],
            YamlValue::Sequence(items) => items
                .iter()
                .enumerate()
                .map(|(position, item)| (format!("research[{position}]"), item))
                .collect(),
            _ => {
                self.push_research(
                    "type-mismatch",
                    "research",
                    format!(
                        "field `research` must be a string or list of entries, found {}",
                        yaml_type_name(value)
                    ),
                    index,
                );
                return Vec::new();
            }
        };
        if items.is_empty() {
            self.push_research(
                "research-empty",
                "research",
                "field `research` list must contain 1 to 5 entries",
                index,
            );
        }
        if items.len() > MAX_RESEARCH_ENTRIES {
            self.push_research(
                "research-too-many",
                "research",
                format!(
                    "field `research` accepts at most {MAX_RESEARCH_ENTRIES} entries, found {}",
                    items.len()
                ),
                index,
            );
        }

        let drops_bad_entries = self.research_severity() == "warning";
        let mut entries = Vec::with_capacity(items.len());
        let mut seen = BTreeSet::new();
        for (field_path, item) in items {
            if drops_bad_entries && entries.len() == MAX_RESEARCH_ENTRIES {
                break;
            }
            let Some((reference, entry)) =
                self.validate_research_entry(item, &field_path, index)
            else {
                continue;
            };
            if entry.is_none() && drops_bad_entries {
                continue;
            }
            if !seen.insert(reference.clone()) {
                self.push_research(
                    "research-duplicate",
                    &field_path,
                    format!("duplicate research locator `{reference}`"),
                    index,
                );
                continue;
            }
            if self.mode == PlanValidationMode::Authoring {
                self.check_research_link_overlap(
                    mapping,
                    &reference,
                    &field_path,
                    index,
                );
            }
            entries.extend(entry);
        }
        entries
    }

    /// Validate one string or `{ref, why}` entry.
    ///
    /// Returns the reference that identifies the entry, plus the entry itself
    /// when nothing is wrong with it. Returns `None` when it names nothing.
    fn validate_research_entry(
        &mut self,
        item: &YamlValue,
        field_path: &str,
        index: &SourceIndex,
    ) -> Option<(String, Option<PlanResearchEntryWire>)> {
        let mut valid = true;
        let (raw_ref, ref_path, raw_why) = match item {
            YamlValue::String(_) => (item, field_path.to_string(), None),
            YamlValue::Mapping(entry) => {
                for key in entry.keys() {
                    let key = key.as_str().unwrap_or("<non-string>");
                    if !RESEARCH_ENTRY_FIELDS.contains(&key) {
                        valid = false;
                        self.push_research(
                            "unknown-key",
                            &format!("{field_path}.{key}"),
                            format!(
                                "unknown research entry field `{key}`; an entry has exactly `ref` and `why`"
                            ),
                            index,
                        );
                    }
                }
                let ref_path = format!("{field_path}.ref");
                let Some(raw_ref) = mapping_value(entry, "ref") else {
                    self.push_research(
                        "required-missing",
                        &ref_path,
                        "research entry is missing `ref`",
                        index,
                    );
                    return None;
                };
                (raw_ref, ref_path, mapping_value(entry, "why"))
            }
            _ => {
                self.push_research(
                    "type-mismatch",
                    field_path,
                    format!(
                        "research entry must be a string or a mapping with `ref` and `why`, found {}",
                        yaml_type_name(item)
                    ),
                    index,
                );
                return None;
            }
        };
        let Some(authored) = raw_ref.as_str() else {
            self.push_research(
                "type-mismatch",
                &ref_path,
                format!(
                    "research `ref` must be a string, found {}",
                    yaml_type_name(raw_ref)
                ),
                index,
            );
            return None;
        };
        let authored = authored.trim();
        if authored.is_empty() {
            self.push_research(
                "research-empty",
                &ref_path,
                "research entry must not be empty",
                index,
            );
            return None;
        }

        let rendered = self.validate_research_ref(authored, &ref_path, index);
        valid &= rendered.is_some();
        let reference = rendered.unwrap_or_else(|| authored.to_string());
        let needs_why = item.is_mapping()
            || (self.tier != PlanTier::Legend
                && self.mode == PlanValidationMode::Authoring);
        let why = if needs_why {
            let why = self
                .validate_research_why(raw_why, &reference, field_path, index);
            valid &= why.is_some();
            why
        } else {
            None
        };
        let entry = valid.then(|| PlanResearchEntryWire {
            reference: reference.clone(),
            why,
        });
        Some((reference, entry))
    }

    fn validate_research_why(
        &mut self,
        value: Option<&YamlValue>,
        reference: &str,
        field_path: &str,
        index: &SourceIndex,
    ) -> Option<String> {
        let why_path = format!("{field_path}.why");
        let why = match value {
            None | Some(YamlValue::Null) => "",
            Some(YamlValue::String(why)) => why.trim(),
            Some(other) => {
                self.push_research(
                    "type-mismatch",
                    &why_path,
                    format!(
                        "research `why` must be a string, found {}",
                        yaml_type_name(other)
                    ),
                    index,
                );
                return None;
            }
        };
        if why.is_empty() {
            let tier = self.tier.as_str();
            self.push_research(
                "research-why-missing",
                &why_path,
                format!(
                    "research entry `{reference}` needs a `why`. Under `research:`, write:\n  - ref: {reference}\n    why: <what this {tier} takes from it>"
                ),
                index,
            );
            return None;
        }
        if why.contains(['\n', '\r']) {
            self.push_research(
                "research-why-invalid",
                &why_path,
                "research `why` must be a single line",
                index,
            );
            return None;
        }
        let length = why.chars().count();
        if length > MAX_ARTIFACT_LINK_DESCRIPTION_CHARS {
            self.push_research(
                "research-why-invalid",
                &why_path,
                format!(
                    "research `why` must be at most {MAX_ARTIFACT_LINK_DESCRIPTION_CHARS} characters, found {length}"
                ),
                index,
            );
            return None;
        }
        Some(why.to_string())
    }

    /// Refuse a report that a `derives-from` entry in `links:` also names.
    ///
    /// Both fields write the same link, so one reason would overwrite the
    /// other.
    fn check_research_link_overlap(
        &mut self,
        mapping: &Mapping,
        reference: &str,
        field_path: &str,
        index: &SourceIndex,
    ) {
        let Ok(reference) = canonicalize_artifact_link_ref(reference) else {
            return;
        };
        let overlaps = mapping_value(mapping, "links")
            .and_then(YamlValue::as_sequence)
            .into_iter()
            .flatten()
            .filter_map(YamlValue::as_mapping)
            .filter(|link| {
                mapping_value(link, "relation")
                    .and_then(YamlValue::as_str)
                    .is_some_and(|relation| relation.trim() == "derives-from")
            })
            .filter_map(|link| mapping_value(link, "ref")?.as_str())
            .filter_map(|target| canonicalize_artifact_link_ref(target).ok())
            .any(|target| target == reference);
        if overlaps {
            self.push_research(
                "research-link-overlap",
                field_path,
                format!(
                    "`{reference}` is named in both `research` and a `derives-from` entry in `links`, which write the same link; keep the `research` entry and remove the one in `links`"
                ),
                index,
            );
        }
    }

    fn research_severity(&self) -> &'static str {
        if self.tier == PlanTier::Legend
            || self.mode == PlanValidationMode::Authoring
        {
            "error"
        } else {
            "warning"
        }
    }

    fn push_research(
        &mut self,
        code: &str,
        field_path: &str,
        message: impl Into<String>,
        index: &SourceIndex,
    ) {
        self.push(self.research_severity(), code, field_path, message, index);
    }

    fn validate_research_ref(
        &mut self,
        entry: &str,
        field_path: &str,
        index: &SourceIndex,
    ) -> Option<String> {
        if entry.starts_with('@') {
            self.push_research(
                "research-at-prefix",
                field_path,
                "research locator must not begin with `@`; write `<kind>:<arg>` or a repo-relative file path",
                index,
            );
            return None;
        }
        if is_research_placeholder(entry) {
            self.push_research_placeholder(entry, field_path, index);
            return None;
        }
        let lower = entry.to_ascii_lowercase();
        if lower.starts_with("http://") || lower.starts_with("https://") {
            self.push_research(
                "research-url-not-allowed",
                field_path,
                "cite a resolvable artifact reference or repo-relative file path; place external URLs in the plan body",
                index,
            );
            return None;
        }
        if let Some((kind_label, raw_payload)) = entry.split_once(':') {
            return self.validate_research_artifact_ref(
                entry,
                kind_label,
                raw_payload,
                field_path,
                index,
            );
        }
        self.validate_research_relative_path(entry, field_path, index)
    }

    fn validate_research_artifact_ref(
        &mut self,
        entry: &str,
        kind_label: &str,
        raw_payload: &str,
        field_path: &str,
        index: &SourceIndex,
    ) -> Option<String> {
        match parse_artifact_ref(entry) {
            Ok(parsed) => match &parsed.kind {
                ArtifactRefKindWire::File => match &parsed.payload {
                    ArtifactRefPayloadWire::File { .. } => {
                        Some(parsed.rendered)
                    }
                    ArtifactRefPayloadWire::FilePath { path } => self
                        .check_research_path_payload(
                            entry, path, field_path, index,
                        )
                        .then_some(parsed.rendered),
                    _ => {
                        self.push_research_kind_not_allowed(
                            kind_label, field_path, index,
                        );
                        None
                    }
                },
                ArtifactRefKindWire::Document { role } => {
                    if is_disallowed_research_kind(role) {
                        self.push_research_kind_not_allowed(
                            role, field_path, index,
                        );
                        return None;
                    }
                    if let ArtifactRefPayloadWire::Document { path } =
                        &parsed.payload
                    {
                        if !self.check_research_path_payload(
                            entry, path, field_path, index,
                        ) {
                            return None;
                        }
                    }
                    Some(parsed.rendered)
                }
                _ => {
                    self.push_research_kind_not_allowed(
                        parsed.kind.label(),
                        field_path,
                        index,
                    );
                    None
                }
            },
            Err(error) => {
                let payload_before_fragment = raw_payload
                    .split_once('#')
                    .map_or(raw_payload, |(path, _)| path);
                if is_unsafe_research_path(payload_before_fragment)
                    || error.message.contains("must be relative")
                    || error.message.contains("must not contain '..'")
                    || error.message.contains("backslash")
                {
                    self.push_research_unsafe_path(field_path, index);
                } else if is_disallowed_research_kind(kind_label) {
                    self.push_research_kind_not_allowed(
                        kind_label, field_path, index,
                    );
                } else if error.message.contains("do not support fragments") {
                    self.push_research(
                        "research-fragment-not-allowed",
                        field_path,
                        error.message,
                        index,
                    );
                } else {
                    self.push_research(
                        "research-invalid-ref",
                        field_path,
                        format!(
                            "invalid research artifact reference `{entry}`: {}",
                            error.message
                        ),
                        index,
                    );
                }
                None
            }
        }
    }

    fn validate_research_relative_path(
        &mut self,
        entry: &str,
        field_path: &str,
        index: &SourceIndex,
    ) -> Option<String> {
        if entry.contains('#') {
            self.push_research(
                "research-fragment-not-allowed",
                field_path,
                "repo-relative file paths in `research` do not support `#` fragments",
                index,
            );
            return None;
        }
        if !is_clean_relative_research_path(entry) {
            self.push_research_unsafe_path(field_path, index);
            return None;
        }
        Some(entry.to_string())
    }

    fn check_research_path_payload(
        &mut self,
        entry: &str,
        path: &str,
        field_path: &str,
        index: &SourceIndex,
    ) -> bool {
        if !is_clean_relative_research_path(path) {
            self.push_research_unsafe_path(field_path, index);
            return false;
        }
        if is_research_placeholder(path) {
            self.push_research_placeholder(entry, field_path, index);
            return false;
        }
        true
    }

    fn push_research_placeholder(
        &mut self,
        entry: &str,
        field_path: &str,
        index: &SourceIndex,
    ) {
        self.push_research(
            "research-placeholder",
            field_path,
            format!(
                "research locator `{entry}` is a placeholder; cite pre-existing research"
            ),
            index,
        );
    }

    fn push_research_unsafe_path(
        &mut self,
        field_path: &str,
        index: &SourceIndex,
    ) {
        self.push_research(
            "research-unsafe-path",
            field_path,
            "research file path must be a clean repo-relative path (no leading `/`, `~/`, or `..` segments)",
            index,
        );
    }

    fn push_research_kind_not_allowed(
        &mut self,
        kind: &str,
        field_path: &str,
        index: &SourceIndex,
    ) {
        self.push_research(
            "research-kind-not-allowed",
            field_path,
            format!(
                "artifact reference kind `{kind}:` is not allowed in `research`; cite pre-existing non-plan research (`research:`, `file:`, `attachment:`, custom document kind, or a repo-relative file path)"
            ),
            index,
        );
    }

    fn validate_tale_size(
        &mut self,
        mapping: &Mapping,
        index: &SourceIndex,
    ) -> Option<String> {
        let Some(value) = mapping_value(mapping, "size") else {
            let (severity, message) = match self.mode {
                PlanValidationMode::Authoring | PlanValidationMode::Archived => (
                    "error",
                    "required tale field `size` is missing; expected `xsmall`, `small`, or `medium`",
                ),
                PlanValidationMode::Launch => (
                    "warning",
                    "legacy tale field `size` is missing; treating the tale as `medium` for launch",
                ),
            };
            self.push(severity, "tale-size-missing", "size", message, index);
            return match self.mode {
                PlanValidationMode::Authoring
                | PlanValidationMode::Archived => None,
                PlanValidationMode::Launch => Some("medium".to_string()),
            };
        };
        let Some(value) = value.as_str() else {
            self.push(
                "error",
                "tale-size-invalid",
                "size",
                format!(
                    "tale `size` must be `xsmall`, `small`, or `medium`, found {}",
                    yaml_type_name(value)
                ),
                index,
            );
            return None;
        };
        let value = value.trim();
        if is_tale_size(value) {
            return Some(value.to_string());
        }
        if matches!(
            (self.mode, value),
            (PlanValidationMode::Launch, "large" | "xlarge")
        ) {
            self.push(
                "warning",
                "tale-size-invalid",
                "size",
                format!(
                    "legacy tale field `size` is `{value}`; treating the tale as `medium` for launch"
                ),
                index,
            );
            return Some("medium".to_string());
        }
        self.push(
            "error",
            "tale-size-invalid",
            "size",
            format!(
                "tale `size` must be `xsmall`, `small`, or `medium`, found `{value}`; a tale is work one follow-up agent implements directly, and `large` or `xlarge` work belongs in an epic plan"
            ),
            index,
        );
        None
    }

    fn validate_phases(
        &mut self,
        mapping: &Mapping,
        index: &SourceIndex,
    ) -> Vec<PlanPhaseWire> {
        let Some(value) = mapping_value(mapping, "phases") else {
            self.push(
                "error",
                "required-missing",
                "phases",
                "required field `phases` is missing",
                index,
            );
            return Vec::new();
        };
        let Some(sequence) = value.as_sequence() else {
            self.push(
                "error",
                "type-mismatch",
                "phases",
                format!(
                    "field `phases` must be a list, found {}",
                    yaml_type_name(value)
                ),
                index,
            );
            return Vec::new();
        };
        if sequence.is_empty() {
            self.push(
                "error",
                "phases-empty",
                "phases",
                format!(
                    "{} `phases` must contain at least one phase",
                    self.tier.as_str()
                ),
                index,
            );
            return Vec::new();
        }

        let mut ids = vec![None; sequence.len()];
        let mut first_id_index = BTreeMap::new();
        for (phase_index, value) in sequence.iter().enumerate() {
            let phase_path = format!("phases[{phase_index}]");
            let Some(phase) = value.as_mapping() else {
                self.push(
                    "error",
                    "phase-type-mismatch",
                    &phase_path,
                    format!(
                        "phase entry must be a mapping, found {}",
                        yaml_type_name(value)
                    ),
                    index,
                );
                continue;
            };
            self.validate_phase_keys(phase, phase_index, index);
            let id_path = format!("{phase_path}.id");
            let Some(id) =
                self.required_non_empty_string_at(phase, "id", &id_path, index)
            else {
                continue;
            };
            if !is_slug(&id) {
                self.push(
                    "error",
                    "phase-id-invalid",
                    &id_path,
                    "phase `id` must be a lowercase slug using letters, digits, `-`, or `_`",
                    index,
                );
            }
            if let Some(first_index) = first_id_index.get(&id) {
                self.push(
                    "error",
                    "phase-id-duplicate",
                    &id_path,
                    format!(
                        "phase id `{id}` duplicates phases[{first_index}].id"
                    ),
                    index,
                );
            } else {
                first_id_index.insert(id.clone(), phase_index);
            }
            ids[phase_index] = Some(id);
        }

        let mut phases = Vec::with_capacity(sequence.len());
        for (phase_index, value) in sequence.iter().enumerate() {
            let Some(phase) = value.as_mapping() else {
                continue;
            };
            let phase_path = format!("phases[{phase_index}]");
            let title_path = format!("{phase_path}.title");
            let title = self.required_non_empty_string_at(
                phase,
                "title",
                &title_path,
                index,
            );
            let depends_on =
                self.validate_dependencies(phase, phase_index, &ids, index);
            let description_path = format!("{phase_path}.description");
            let description = if self.tier == PlanTier::Legend {
                self.validate_legend_phase_description(
                    phase,
                    ids[phase_index].as_deref().unwrap_or("<unknown>"),
                    &description_path,
                    index,
                )
            } else {
                if mapping_value(phase, "description").is_none() {
                    let phase_id =
                        ids[phase_index].as_deref().unwrap_or("<unknown>");
                    self.push(
                        "warning",
                        "phase-description-missing",
                        &description_path,
                        format!(
                            "phase `{phase_id}` has no `description`; add one naming its plan-body section and briefly summarizing that section"
                        ),
                        index,
                    );
                }
                self.optional_string_at(
                    phase,
                    "description",
                    &description_path,
                    index,
                )
            };
            let size = self.validate_phase_size(phase, phase_index, index);
            let model_path = format!("{phase_path}.model");
            let model =
                self.optional_model_at(phase, "model", &model_path, index);
            let expect_commit = self.optional_expect_commit_at(
                phase,
                &format!("{phase_path}.expect_commit"),
                index,
            );
            if mapping_value(phase, "expect_commit")
                .and_then(YamlValue::as_bool)
                .is_some()
                && matches!(size.as_str(), "large" | "xlarge")
            {
                self.push(
                    "warning",
                    "phase-expect-commit-ignored",
                    &format!("{phase_path}.expect_commit"),
                    "`expect_commit` has no effect on `large` and `xlarge` phases because they launch with `#plan` to propose a tale or child epic; omit it here and set `expect_commit` on the proposed tale or its `xsmall`/`small`/`medium` child phases instead",
                    index,
                );
            }
            phases.push(PlanPhaseWire {
                id: ids[phase_index].clone().unwrap_or_default(),
                title: title.unwrap_or_default(),
                depends_on,
                description,
                size,
                model,
                expect_commit,
            });
        }
        if self.tier == PlanTier::Legend {
            let xlarge_count =
                phases.iter().filter(|phase| phase.size == "xlarge").count();
            if xlarge_count < 2 {
                let severity = match self.mode {
                    PlanValidationMode::Authoring
                    | PlanValidationMode::Archived => "error",
                    PlanValidationMode::Launch => "warning",
                };
                self.push(
                    severity,
                    "legend-too-few-xlarge-phases",
                    "phases",
                    format!(
                        "found {xlarge_count} xlarge phase(s); legend plans coordinate at least 2 child epics — use `tier: epic` or declare >= 2 `xlarge` phases"
                    ),
                    index,
                );
            }
        }
        phases
    }

    fn validate_legend_phase_description(
        &mut self,
        phase: &Mapping,
        phase_id: &str,
        description_path: &str,
        index: &SourceIndex,
    ) -> Option<String> {
        match mapping_value(phase, "description") {
            None => {}
            Some(value) if value.is_null() => {}
            Some(value) => match value.as_str() {
                None => {
                    self.push(
                        "error",
                        "type-mismatch",
                        description_path,
                        format!(
                            "field `description` must be a string, found {}",
                            yaml_type_name(value)
                        ),
                        index,
                    );
                    return None;
                }
                Some(text) if text.trim().is_empty() => {}
                Some(text) => return Some(text.to_string()),
            },
        }
        let severity = match self.mode {
            PlanValidationMode::Authoring | PlanValidationMode::Archived => {
                "error"
            }
            PlanValidationMode::Launch => "warning",
        };
        self.push(
            severity,
            "legend-phase-description-missing",
            description_path,
            format!(
                "legend phase `{phase_id}` requires a non-empty `description`; add one naming its plan-body section and briefly summarizing that section"
            ),
            index,
        );
        None
    }

    fn validate_phase_size(
        &mut self,
        mapping: &Mapping,
        phase_index: usize,
        index: &SourceIndex,
    ) -> String {
        let field_path = format!("phases[{phase_index}].size");
        let Some(value) = mapping_value(mapping, "size") else {
            let (severity, message) = match self.mode {
                PlanValidationMode::Authoring | PlanValidationMode::Archived => (
                    "error",
                    "required phase field `size` is missing; expected `xsmall`, `small`, `medium`, `large`, or `xlarge`",
                ),
                PlanValidationMode::Launch => (
                    "warning",
                    "legacy phase field `size` is missing; treating the phase as `small` for launch",
                ),
            };
            self.push(
                severity,
                "phase-size-missing",
                &field_path,
                message,
                index,
            );
            return match self.mode {
                PlanValidationMode::Authoring
                | PlanValidationMode::Archived => String::new(),
                PlanValidationMode::Launch => "small".to_string(),
            };
        };
        let Some(value) = value.as_str() else {
            self.push(
                "error",
                "phase-size-invalid",
                &field_path,
                format!(
                    "phase `size` must be `xsmall`, `small`, `medium`, `large`, or `xlarge`, found {}",
                    yaml_type_name(value)
                ),
                index,
            );
            return String::new();
        };
        let value = value.trim();
        if !is_plan_size(value) {
            self.push(
                "error",
                "phase-size-invalid",
                &field_path,
                format!(
                    "phase `size` must be `xsmall`, `small`, `medium`, `large`, or `xlarge`, found `{value}`"
                ),
                index,
            );
            return String::new();
        }
        value.to_string()
    }

    fn validate_phase_keys(
        &mut self,
        mapping: &Mapping,
        phase_index: usize,
        index: &SourceIndex,
    ) {
        for key in mapping.keys() {
            let Some(key) = key.as_str() else {
                self.push(
                    "error",
                    "unknown-key",
                    &format!("phases[{phase_index}]"),
                    "phase keys must be strings",
                    index,
                );
                continue;
            };
            if key == "when" {
                self.push(
                    "error",
                    "phase-when-reserved",
                    &format!("phases[{phase_index}].when"),
                    "phase field `when` is reserved and always invalid; remove it",
                    index,
                );
                continue;
            }
            if !PHASE_FIELDS.contains(&key) {
                let path = format!("phases[{phase_index}].{key}");
                self.push(
                    "error",
                    "unknown-key",
                    &path,
                    format!("unknown phase field `{key}`"),
                    index,
                );
            }
        }
    }

    fn validate_dependencies(
        &mut self,
        mapping: &Mapping,
        phase_index: usize,
        phase_ids: &[Option<String>],
        index: &SourceIndex,
    ) -> Vec<String> {
        let field_path = format!("phases[{phase_index}].depends_on");
        let Some(value) = mapping_value(mapping, "depends_on") else {
            self.push(
                "error",
                "required-missing",
                &field_path,
                "required field `depends_on` is missing",
                index,
            );
            return Vec::new();
        };
        let Some(sequence) = value.as_sequence() else {
            self.push(
                "error",
                "type-mismatch",
                &field_path,
                format!(
                    "field `depends_on` must be a list, found {}",
                    yaml_type_name(value)
                ),
                index,
            );
            return Vec::new();
        };

        let current_id = phase_ids[phase_index].as_deref();
        let mut seen = BTreeSet::new();
        let mut dependencies = Vec::with_capacity(sequence.len());
        for (dependency_index, value) in sequence.iter().enumerate() {
            let path = format!("{field_path}[{dependency_index}]");
            let Some(raw) = value.as_str() else {
                self.push(
                    "error",
                    "type-mismatch",
                    &path,
                    format!(
                        "dependency reference must be a string, found {}",
                        yaml_type_name(value)
                    ),
                    index,
                );
                continue;
            };
            let dependency = raw.trim().to_string();
            if dependency.is_empty() {
                self.push(
                    "error",
                    "value-empty",
                    &path,
                    "dependency reference must not be empty",
                    index,
                );
                continue;
            }
            if !seen.insert(dependency.clone()) {
                self.push(
                    "error",
                    "dep-duplicate",
                    &path,
                    format!(
                        "dependency `{dependency}` is listed more than once"
                    ),
                    index,
                );
            }
            if current_id == Some(dependency.as_str()) {
                self.push(
                    "error",
                    "dep-self",
                    &path,
                    format!("phase `{dependency}` cannot depend on itself"),
                    index,
                );
            } else if let Some(target_index) = phase_ids
                .iter()
                .position(|candidate| candidate.as_deref() == Some(&dependency))
            {
                if target_index >= phase_index {
                    self.push(
                        "error",
                        "dep-forward",
                        &path,
                        format!(
                            "dependency `{dependency}` must refer to an earlier-listed phase"
                        ),
                        index,
                    );
                }
            } else {
                self.push(
                    "error",
                    "dep-unknown",
                    &path,
                    format!("dependency `{dependency}` does not name a phase"),
                    index,
                );
            }
            dependencies.push(dependency);
        }
        dependencies
    }

    fn required_non_empty_string(
        &mut self,
        mapping: &Mapping,
        key: &str,
        index: &SourceIndex,
    ) -> Option<String> {
        self.required_non_empty_string_at(mapping, key, key, index)
    }

    fn required_non_empty_string_at(
        &mut self,
        mapping: &Mapping,
        key: &str,
        field_path: &str,
        index: &SourceIndex,
    ) -> Option<String> {
        let Some(value) = mapping_value(mapping, key) else {
            self.push(
                "error",
                "required-missing",
                field_path,
                format!("required field `{key}` is missing"),
                index,
            );
            return None;
        };
        self.non_empty_string_value(value, key, field_path, index)
    }

    fn optional_non_empty_string(
        &mut self,
        mapping: &Mapping,
        key: &str,
        index: &SourceIndex,
    ) -> Option<String> {
        let value = mapping_value(mapping, key)?;
        self.non_empty_string_value(value, key, key, index)
    }

    fn non_empty_string_value(
        &mut self,
        value: &YamlValue,
        key: &str,
        field_path: &str,
        index: &SourceIndex,
    ) -> Option<String> {
        let Some(value) = value.as_str() else {
            self.push(
                "error",
                "type-mismatch",
                field_path,
                format!(
                    "field `{key}` must be a string, found {}",
                    yaml_type_name(value)
                ),
                index,
            );
            return None;
        };
        let value = value.trim().to_string();
        if value.is_empty() {
            self.push(
                "error",
                "value-empty",
                field_path,
                format!("field `{key}` must not be empty"),
                index,
            );
            return None;
        }
        Some(value)
    }

    fn optional_string_at(
        &mut self,
        mapping: &Mapping,
        key: &str,
        field_path: &str,
        index: &SourceIndex,
    ) -> Option<String> {
        let value = mapping_value(mapping, key)?;
        let Some(value) = value.as_str() else {
            self.push(
                "error",
                "type-mismatch",
                field_path,
                format!(
                    "field `{key}` must be a string, found {}",
                    yaml_type_name(value)
                ),
                index,
            );
            return None;
        };
        Some(value.to_string())
    }

    fn optional_model(
        &mut self,
        mapping: &Mapping,
        key: &str,
        index: &SourceIndex,
    ) -> Option<String> {
        self.optional_model_at(mapping, key, key, index)
    }

    fn optional_model_at(
        &mut self,
        mapping: &Mapping,
        key: &str,
        field_path: &str,
        index: &SourceIndex,
    ) -> Option<String> {
        let value = mapping_value(mapping, key)?;
        let value =
            self.non_empty_string_value(value, key, field_path, index)?;
        if let Err(error) = validate_model_value(&value) {
            self.push(
                "error",
                "model-invalid",
                field_path,
                error.message,
                index,
            );
            return None;
        }
        Some(value)
    }

    /// Read an optional `expect_commit` YAML boolean; absent means `true`.
    ///
    /// Only a real boolean is accepted: a quoted `"false"` or a YAML 1.1
    /// `no` would otherwise read as a truthy string and silently keep (or,
    /// worse, appear to drop) the commit expectation.
    fn optional_expect_commit_at(
        &mut self,
        mapping: &Mapping,
        field_path: &str,
        index: &SourceIndex,
    ) -> bool {
        let Some(value) = mapping_value(mapping, "expect_commit") else {
            return true;
        };
        if let Some(value) = value.as_bool() {
            return value;
        }
        self.push(
            "error",
            "expect-commit-invalid",
            field_path,
            format!(
                "field `expect_commit` must be a YAML boolean (`true` or `false`), found {}",
                yaml_type_name(value)
            ),
            index,
        );
        true
    }

    fn optional_integer(
        &mut self,
        mapping: &Mapping,
        key: &str,
        index: &SourceIndex,
    ) -> Option<i64> {
        let value = mapping_value(mapping, key)?;
        let Some(value) = value.as_i64() else {
            self.push(
                "error",
                "type-mismatch",
                key,
                format!(
                    "field `{key}` must be an integer, found {}",
                    yaml_type_name(value)
                ),
                index,
            );
            return None;
        };
        Some(value)
    }

    fn push(
        &mut self,
        severity: &str,
        code: &str,
        field_path: &str,
        message: impl Into<String>,
        index: &SourceIndex,
    ) {
        self.push_direct(
            severity,
            code,
            field_path,
            message,
            index.line_for(field_path),
        );
    }

    fn push_direct(
        &mut self,
        severity: &str,
        code: &str,
        field_path: &str,
        message: impl Into<String>,
        line: Option<u64>,
    ) {
        self.diagnostics.push(PlanDiagnosticWire {
            severity: severity.to_string(),
            code: code.to_string(),
            field_path: field_path.to_string(),
            message: message.into(),
            line,
        });
    }

    fn finish(
        self,
        plan: Option<ValidatedPlanWire>,
    ) -> PlanValidationResultWire {
        let ok = !self
            .diagnostics
            .iter()
            .any(|diagnostic| diagnostic.severity == "error");
        PlanValidationResultWire {
            schema_version: PLAN_WIRE_SCHEMA_VERSION,
            ok,
            diagnostics: self.diagnostics,
            plan: ok.then_some(plan).flatten(),
        }
    }
}

fn mapping_value<'a>(mapping: &'a Mapping, key: &str) -> Option<&'a YamlValue> {
    mapping.get(YamlValue::String(key.to_string()))
}

fn yaml_type_name(value: &YamlValue) -> &'static str {
    match value {
        YamlValue::Null => "null",
        YamlValue::Bool(_) => "boolean",
        YamlValue::Number(_) => "number",
        YamlValue::String(_) => "string",
        YamlValue::Sequence(_) => "list",
        YamlValue::Mapping(_) => "mapping",
        YamlValue::Tagged(_) => "tagged value",
    }
}

fn is_slug(value: &str) -> bool {
    let mut previous_was_separator = true;
    for character in value.chars() {
        if character.is_ascii_lowercase() || character.is_ascii_digit() {
            previous_was_separator = false;
        } else if matches!(character, '-' | '_') && !previous_was_separator {
            previous_was_separator = true;
        } else {
            return false;
        }
    }
    !previous_was_separator
}

fn is_plan_size(value: &str) -> bool {
    matches!(value, "xsmall" | "small" | "medium" | "large" | "xlarge")
}

fn is_tale_size(value: &str) -> bool {
    matches!(value, "xsmall" | "small" | "medium")
}

fn is_research_placeholder(value: &str) -> bool {
    let trimmed = value.trim();
    let lower = trimmed.to_ascii_lowercase();
    matches!(
        lower.as_str(),
        "tbd"
            | "todo"
            | "none"
            | "n/a"
            | "na"
            | "tba"
            | "fixme"
            | "placeholder"
            | "unknown"
            | "pending"
            | "..."
    ) || (trimmed.contains('<') && trimmed.contains('>'))
}

fn is_unsafe_research_path(path: &str) -> bool {
    path.starts_with('/')
        || path == "~"
        || path.starts_with("~/")
        || path.contains('\\')
        || path.contains('\0')
        || path.split('/').any(|segment| segment == "..")
}

fn is_clean_relative_research_path(path: &str) -> bool {
    !path.is_empty()
        && !is_unsafe_research_path(path)
        && path != "."
        && !path.ends_with('/')
        && !path.ends_with("/.")
        && !path.chars().any(char::is_control)
        && !path.split('/').any(str::is_empty)
}

fn is_disallowed_research_kind(label: &str) -> bool {
    let canonical = canonical_artifact_ref_kind(label).canonical;
    matches!(
        canonical.as_str(),
        "plan"
            | "chop"
            | "tool"
            | "bead"
            | "stitch"
            | "patch"
            | "goal"
            | "agent"
            | "chat"
            | "bug"
    )
}

/// Best-effort YAML source index. Exact source spans are not available from
/// `serde_yaml::Value`, so this records key lines and falls back to the nearest
/// containing phase, decision, or top-level field for flow-style YAML.
///
/// Public so the sibling `decisions` module can resolve `decisions.<id>`
/// paths to document lines; construction stays inside this module.
pub struct SourceIndex {
    lines: BTreeMap<String, u64>,
}

impl SourceIndex {
    fn new(yaml: &str) -> Self {
        let mut lines = BTreeMap::new();
        let mut in_phases = false;
        let mut phase_index = None;
        let mut in_research = false;
        let mut research_index = None;
        let mut in_decisions = false;
        let mut decisions_stack: Vec<(usize, String)> = Vec::new();

        for (yaml_line, raw_line) in yaml.lines().enumerate() {
            let file_line = yaml_line as u64 + 2;
            let raw_line = raw_line.trim_end_matches('\r');
            let trimmed = raw_line.trim_start();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let indent = raw_line.len() - trimmed.len();
            if indent == 0 {
                phase_index = None;
                research_index = None;
                decisions_stack.clear();
                if let Some(key) = yaml_key(trimmed) {
                    lines.entry(key.to_string()).or_insert(file_line);
                    in_phases = key == "phases";
                    in_research = key == "research";
                    in_decisions = key == "decisions";
                } else {
                    in_phases = false;
                    in_research = false;
                    in_decisions = false;
                }
                continue;
            }
            if in_research {
                if trimmed == "-" || trimmed.starts_with("- ") {
                    let next = research_index.map_or(0, |index| index + 1);
                    research_index = Some(next);
                    lines.insert(format!("research[{next}]"), file_line);
                }
                if let (Some(item), Some(key)) =
                    (research_index, yaml_key(trimmed.trim_start_matches("- ")))
                {
                    lines
                        .entry(format!("research[{item}].{key}"))
                        .or_insert(file_line);
                }
                continue;
            }
            if in_decisions {
                // Decision entries are map keys; list items (memory
                // selectors) and flow lines fall back to the containing
                // field through `line_for`.
                let is_key_line = !trimmed.starts_with('-')
                    && !trimmed.starts_with(['{', '[']);
                if is_key_line {
                    if let Some(key) = yaml_key(trimmed) {
                        while decisions_stack
                            .last()
                            .is_some_and(|(level, _)| *level >= indent)
                        {
                            decisions_stack.pop();
                        }
                        let path = match decisions_stack.last() {
                            None => format!("decisions.{key}"),
                            Some((_, parent)) => format!("{parent}.{key}"),
                        };
                        lines.insert(path.clone(), file_line);
                        decisions_stack.push((indent, path));
                    }
                }
                continue;
            }
            if !in_phases {
                continue;
            }
            if let Some(after_dash) = trimmed.strip_prefix('-') {
                let next = phase_index.map_or(0, |index| index + 1);
                phase_index = Some(next);
                lines.insert(format!("phases[{next}]"), file_line);
                if let Some(key) = yaml_key(after_dash.trim_start()) {
                    lines.insert(format!("phases[{next}].{key}"), file_line);
                }
            } else if let (Some(phase_index), Some(key)) =
                (phase_index, yaml_key(trimmed))
            {
                lines.insert(format!("phases[{phase_index}].{key}"), file_line);
            }
        }
        Self { lines }
    }

    pub(crate) fn line_for(&self, field_path: &str) -> Option<u64> {
        if field_path.is_empty() {
            return Some(1);
        }
        let mut candidate = field_path;
        loop {
            if let Some(line) = self.lines.get(candidate) {
                return Some(*line);
            }
            if let Some(index) = candidate.rfind('[') {
                if candidate.ends_with(']') {
                    candidate = &candidate[..index];
                    continue;
                }
            }
            if let Some(index) = candidate.rfind('.') {
                candidate = &candidate[..index];
                continue;
            }
            if candidate.starts_with("phases[") {
                candidate = "phases";
                continue;
            }
            return Some(1);
        }
    }
}

fn yaml_key(text: &str) -> Option<&str> {
    let colon = text.find(':')?;
    let key = text[..colon].trim();
    if key.is_empty() || key.starts_with(['{', '[']) {
        return None;
    }
    Some(
        key.strip_prefix('"')
            .and_then(|key| key.strip_suffix('"'))
            .or_else(|| {
                key.strip_prefix('\'')
                    .and_then(|key| key.strip_suffix('\''))
            })
            .unwrap_or(key),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn codes(result: &PlanValidationResultWire) -> Vec<&str> {
        result
            .diagnostics
            .iter()
            .map(|diagnostic| diagnostic.code.as_str())
            .collect()
    }

    fn errors(result: &PlanValidationResultWire) -> Vec<&PlanDiagnosticWire> {
        result
            .diagnostics
            .iter()
            .filter(|diagnostic| diagnostic.severity == "error")
            .collect()
    }

    fn valid_tale() -> &'static str {
        "---\ntier: tale\ntitle: Ship the feature\ngoal: Ship the feature\nsize: small\n---\n# Plan\nDo it.\n"
    }

    fn valid_epic() -> &'static str {
        "---\ntier: epic\ntitle: Validation engine\ngoal: Plans validate deterministically\nmodel: claude/opus\npatch: plan_validate\nbug_id: 61\nparent_bead: ' sase-7z.1 '\nbead: ' sase-88.1 '\nparent: ' sase/repos/plans/202607/parent.md '\nphases:\n  - id: core\n    title: Core validator\n    depends_on: []\n    description: Core validator section builds the shared validation engine.\n    size: medium\n  - id: parity\n    title: Parity coverage\n    depends_on: [core]\n    description: Parity coverage section exercises the binding.\n    size: small\n    model: claude/haiku\n---\n# Plan\nImplement it.\n"
    }

    #[test]
    fn valid_tale_returns_normalized_plan_and_accepts_system_fields() {
        let content = "---\ncreate_time: [system, value]\nstatus: {state: wip}\nprompt: null\nbead: ' sase-88.1 '\nparent: ' sase/repos/plans/202607/parent.md '\nbead_id: 42\ntier: tale\ntitle: ' Ship the feature '\ngoal: ' Ship the feature '\nsize: medium\nmodel: codex/gpt-5.6-sol\n---\n# Plan\nDo it.\n";
        let result = plan_validate(content, "tale").unwrap();
        assert!(result.ok);
        assert_eq!(codes(&result), ["parent-frontmatter-deprecated"]);
        assert_eq!(result.schema_version, PLAN_WIRE_SCHEMA_VERSION);
        assert_eq!(
            result.plan,
            Some(ValidatedPlanWire {
                tier: "tale".to_string(),
                goal: "Ship the feature".to_string(),
                size: Some("medium".to_string()),
                model: Some("codex/gpt-5.6-sol".to_string()),
                title: Some("Ship the feature".to_string()),
                expect_commit: true,
                phases: Vec::new(),
                research: Vec::new(),
                research_entries: Vec::new(),
                patch: None,
                bug_id: None,
                parent_bead: None,
                bead: Some("sase-88.1".to_string()),
                proposed_by: None,
                proposed_with: None,
                parent: Some("sase/repos/plans/202607/parent.md".to_string(),),
                project: None,
                decisions: Vec::new(),
                decision_callouts: Vec::new(),
                decided_by: None,
                decided_via: None,
            })
        );
    }

    #[test]
    fn structural_diagnostics_cover_each_rule() {
        let missing = plan_validate("# Plan\n", "tale").unwrap();
        assert_eq!(codes(&missing), ["frontmatter-missing"]);

        let unclosed = plan_validate("---\ntier: tale\n", "tale").unwrap();
        assert_eq!(codes(&unclosed), ["frontmatter-unclosed"]);

        let invalid_yaml =
            plan_validate("---\ntier: [tale\n---\n", "tale").unwrap();
        assert_eq!(codes(&invalid_yaml), ["body-empty", "yaml-invalid"]);
        assert_eq!(invalid_yaml.diagnostics[1].line, Some(3));

        let not_mapping =
            plan_validate("---\n- tale\n---\nbody\n", "tale").unwrap();
        assert_eq!(codes(&not_mapping), ["frontmatter-not-mapping"]);

        let empty_body = plan_validate(
            "---\ntier: tale\ntitle: x\ngoal: x\nsize: small\n---\n",
            "tale",
        )
        .unwrap();
        assert_eq!(codes(&empty_body), ["body-empty"]);
    }

    #[test]
    fn common_field_rules_report_together_with_locations() {
        let content = "---\ntier: epic\ntitle: Plan title\ngoal: '   '\nsize: small\nmodel: |\n  bad\n  model\ntyop: value\n---\n# Plan\n";
        let result = plan_validate(content, "tale").unwrap();
        assert!(!result.ok);
        assert_eq!(
            codes(&result),
            [
                "unknown-key",
                "tier-mismatch",
                "value-empty",
                "model-invalid"
            ]
        );
        assert_eq!(result.diagnostics[0].field_path, "tyop");
        assert_eq!(result.diagnostics[0].line, Some(9));
        assert!(result.plan.is_none());
    }

    #[test]
    fn links_frontmatter_is_accepted_as_a_transient_authoring_inlet() {
        let content = concat!(
            "---\n",
            "tier: tale\n",
            "title: Plan title\n",
            "goal: Plan goal\n",
            "size: small\n",
            "links:\n",
            "  - ref: research:202608/source.md\n",
            "    relation: derives-from\n",
            "    description: uses its measurements\n",
            "---\n",
            "# Plan\n",
        );
        let result = plan_validate(content, "tale").unwrap();
        assert!(result.ok, "{:?}", result.diagnostics);
    }

    #[test]
    fn missing_wrong_type_and_invalid_tier_are_distinct() {
        let content = "---\ntier: story\ntitle: Plan title\ngoal: [not, text]\nsize: small\n---\nbody\n";
        let result = plan_validate(content, "tale").unwrap();
        assert_eq!(codes(&result), ["tier-invalid", "type-mismatch"]);

        let missing =
            plan_validate("---\nstatus: wip\n---\nbody\n", "tale").unwrap();
        assert_eq!(
            codes(&missing),
            [
                "required-missing",
                "required-missing",
                "required-missing",
                "tale-size-missing"
            ]
        );
        assert_eq!(missing.diagnostics[0].field_path, "tier");
        assert_eq!(missing.diagnostics[1].field_path, "title");
        assert_eq!(missing.diagnostics[2].field_path, "goal");
        assert_eq!(missing.diagnostics[3].field_path, "size");
    }

    #[test]
    fn tale_epic_fields_are_inert_warnings() {
        let content = "---\ntier: tale\ntitle: Small plan\ngoal: Small outcome\nsize: small\nphases: nonsense\npatch: ''\nbug_id: nope\nparent_bead: sase-7z.1\n---\nbody\n";
        let result = plan_validate(content, "tale").unwrap();
        assert!(result.ok);
        assert_eq!(
            codes(&result),
            [
                "tale-inert-field",
                "tale-inert-field",
                "tale-inert-field",
                "tale-inert-field"
            ]
        );
        assert!(result
            .diagnostics
            .iter()
            .all(|diagnostic| diagnostic.severity == "warning"));
        assert!(result.plan.is_some());
    }

    #[test]
    fn tale_size_is_required_strict_and_normalized() {
        let missing = valid_tale().replace("size: small\n", "");
        let result = plan_validate(&missing, "tale").unwrap();
        assert!(!result.ok);
        assert_eq!(codes(&result), ["tale-size-missing"]);
        assert_eq!(result.diagnostics[0].field_path, "size");
        assert_eq!(result.diagnostics[0].severity, "error");

        let launch =
            plan_validate_with_mode(&missing, "tale", "launch").unwrap();
        assert!(launch.ok);
        assert_eq!(codes(&launch), ["tale-size-missing"]);
        assert_eq!(launch.diagnostics[0].severity, "warning");
        assert_eq!(
            launch.plan.unwrap().size.as_deref(),
            Some("medium"),
            "legacy launch validation must normalize missing tale size"
        );

        for invalid_size in ["enormous", "[]"] {
            let invalid = valid_tale()
                .replace("size: small\n", &format!("size: {invalid_size}\n"));
            for mode in ["authoring", "launch"] {
                let result =
                    plan_validate_with_mode(&invalid, "tale", mode).unwrap();
                assert!(!result.ok, "{mode}: {invalid_size}");
                assert_eq!(codes(&result), ["tale-size-invalid"]);
                assert_eq!(result.diagnostics[0].field_path, "size");
            }
        }

        for valid_size in ["xsmall", "small", "medium"] {
            let valid = valid_tale()
                .replace("size: small\n", &format!("size: {valid_size}\n"));
            let result = plan_validate(&valid, "tale").unwrap();
            assert!(result.ok, "{valid_size}: {:?}", result.diagnostics);
            assert_eq!(result.plan.unwrap().size.as_deref(), Some(valid_size));
        }

        for invalid_size in ["large", "xlarge"] {
            let invalid = valid_tale()
                .replace("size: small\n", &format!("size: {invalid_size}\n"));
            let authoring = plan_validate(&invalid, "tale").unwrap();
            assert!(!authoring.ok, "{invalid_size}");
            assert_eq!(codes(&authoring), ["tale-size-invalid"]);
            assert!(authoring.diagnostics[0]
                .message
                .contains("belongs in an epic plan"));

            let launch =
                plan_validate_with_mode(&invalid, "tale", "launch").unwrap();
            assert!(launch.ok, "{invalid_size}: {:?}", launch.diagnostics);
            assert_eq!(codes(&launch), ["tale-size-invalid"]);
            assert_eq!(launch.diagnostics[0].severity, "warning");
            assert_eq!(
                launch.plan.unwrap().size.as_deref(),
                Some("medium"),
                "legacy launch validation must normalize oversized tale size"
            );
        }

        let epic_with_top_level_size = valid_epic().replace(
            "goal: Plans validate deterministically\n",
            "goal: Plans validate deterministically\nsize: small\n",
        );
        let result = plan_validate(&epic_with_top_level_size, "epic").unwrap();
        assert!(!result.ok);
        assert!(result.diagnostics.iter().any(|diagnostic| {
            diagnostic.code == "unknown-key" && diagnostic.field_path == "size"
        }));
    }

    #[test]
    fn both_tiers_require_a_non_empty_string_title() {
        for (tier, extra) in [
            ("tale", ""),
            (
                "epic",
                "phases:\n  - id: core\n    title: Core\n    depends_on: []\n    size: small\n",
            ),
        ] {
            for (title_line, expected_code) in [
                ("", "required-missing"),
                ("title: '   '\n", "value-empty"),
                ("title: [not, text]\n", "type-mismatch"),
            ] {
                let content = format!(
                    "---\ntier: {tier}\n{title_line}goal: outcome\n{}{}---\nbody\n",
                    if tier == "tale" { "size: small\n" } else { "" },
                    extra
                );
                let result = plan_validate(&content, tier).unwrap();
                assert!(!result.ok, "{tier}: {title_line:?}");
                assert!(result.diagnostics.iter().any(|diagnostic| {
                    diagnostic.field_path == "title"
                        && diagnostic.code == expected_code
                        && diagnostic.line.is_some()
                }));
            }
        }
    }

    #[test]
    fn valid_epic_returns_all_normalized_fields() {
        let result = plan_validate(valid_epic(), "epic").unwrap();
        assert!(result.ok, "{:?}", result.diagnostics);
        assert_eq!(codes(&result), ["parent-frontmatter-deprecated"]);
        let plan = result.plan.unwrap();
        assert_eq!(plan.title.as_deref(), Some("Validation engine"));
        assert_eq!(plan.patch.as_deref(), Some("plan_validate"));
        assert_eq!(plan.bug_id, Some(61));
        assert_eq!(plan.parent_bead.as_deref(), Some("sase-7z.1"));
        assert_eq!(plan.bead.as_deref(), Some("sase-88.1"));
        assert_eq!(
            plan.parent.as_deref(),
            Some("sase/repos/plans/202607/parent.md")
        );
        assert_eq!(plan.phases.len(), 2);
        assert_eq!(plan.phases[0].size, "medium");
        assert_eq!(plan.phases[1].depends_on, ["core"]);
        assert_eq!(plan.phases[1].model.as_deref(), Some("claude/haiku"));
    }

    #[test]
    fn legacy_changespec_frontmatter_key_validates_as_patch() {
        // Legacy plan frontmatter remains accepted for compatibility.
        let content = valid_epic().replace(
            "patch: plan_validate",
            "changespec: plan_validate", // legacy frontmatter key
        );
        let result = plan_validate(&content, "epic").unwrap();
        assert!(result.ok, "{:?}", result.diagnostics);
        assert_eq!(
            result.plan.unwrap().patch.as_deref(),
            Some("plan_validate")
        );
    }

    #[test]
    fn missing_phase_description_warns_without_changing_the_plan() {
        let content = "---\ntier: epic\ntitle: Validation engine\ngoal: Plans validate deterministically\nphases:\n  - id: core\n    title: Core validator\n    depends_on: []\n    size: small\n---\n# Plan\nImplement it.\n";
        let result = plan_validate(content, "epic").unwrap();

        assert!(result.ok);
        assert_eq!(result.schema_version, PLAN_WIRE_SCHEMA_VERSION);
        assert_eq!(
            result.diagnostics,
            [PlanDiagnosticWire {
                severity: "warning".to_string(),
                code: "phase-description-missing".to_string(),
                field_path: "phases[0].description".to_string(),
                message: "phase `core` has no `description`; add one naming its plan-body section and briefly summarizing that section".to_string(),
                line: Some(6),
            }]
        );
        assert_eq!(
            result.plan,
            Some(ValidatedPlanWire {
                tier: "epic".to_string(),
                goal: "Plans validate deterministically".to_string(),
                size: None,
                model: None,
                title: Some("Validation engine".to_string()),
                expect_commit: true,
                phases: vec![PlanPhaseWire {
                    id: "core".to_string(),
                    title: "Core validator".to_string(),
                    depends_on: Vec::new(),
                    description: None,
                    size: "small".to_string(),
                    model: None,
                    expect_commit: true,
                }],
                research: Vec::new(),
                research_entries: Vec::new(),
                patch: None,
                bug_id: None,
                parent_bead: None,
                bead: None,
                proposed_by: None,
                proposed_with: None,
                parent: None,
                project: None,
                decisions: Vec::new(),
                decision_callouts: Vec::new(),
                decided_by: None,
                decided_via: None,
            })
        );
    }

    #[test]
    fn epic_top_level_rules_all_report() {
        let content = "---\ntier: epic\ngoal: outcome\ntitle: 42\npatch: ''\nbug_id: nope\nphases: []\n---\nbody\n";
        let result = plan_validate(content, "epic").unwrap();
        assert_eq!(
            codes(&result),
            [
                "type-mismatch",
                "value-empty",
                "type-mismatch",
                "bug-id-without-patch",
                "phases-empty"
            ]
        );

        let bug_without_patch = "---\ntier: epic\ngoal: outcome\ntitle: title\nbug_id: 7\nphases:\n  - id: core\n    title: Core\n    depends_on: []\n    size: small\n---\nbody\n";
        assert!(codes(&plan_validate(bug_without_patch, "epic").unwrap())
            .contains(&"bug-id-without-patch"));
    }

    #[test]
    fn phase_shape_keys_and_required_fields_report() {
        let content = "---\ntier: epic\ngoal: outcome\ntitle: title\nphases:\n  - nope\n  - id: core\n    surprise: true\n---\nbody\n";
        let result = plan_validate(content, "epic").unwrap();
        assert_eq!(
            codes(&result),
            [
                "phase-type-mismatch",
                "unknown-key",
                "required-missing",
                "required-missing",
                "phase-description-missing",
                "phase-size-missing"
            ]
        );
        assert_eq!(result.diagnostics[1].field_path, "phases[1].surprise");
    }

    #[test]
    fn phase_ids_and_dependency_graph_rules_report_in_one_pass() {
        let content = "---\ntier: epic\ngoal: outcome\ntitle: title\nphases:\n  - id: Bad slug\n    title: First\n    depends_on: [Bad slug, future, missing, missing]\n    size: small\n  - id: future\n    title: Future\n    depends_on: []\n    size: medium\n  - id: future\n    title: Duplicate\n    depends_on: nope\n    size: large\n---\nbody\n";
        let result = plan_validate(content, "epic").unwrap();
        let codes = codes(&result);
        for expected in [
            "phase-id-invalid",
            "phase-id-duplicate",
            "dep-self",
            "dep-forward",
            "dep-unknown",
            "dep-duplicate",
            "type-mismatch",
        ] {
            assert!(codes.contains(&expected), "missing {expected}: {codes:?}");
        }
        assert!(result.diagnostics.iter().any(|diagnostic| {
            diagnostic.field_path == "phases[0].depends_on[1]"
                && diagnostic.line == Some(8)
        }));
    }

    #[test]
    fn phase_optional_fields_validate_types_and_model_syntax() {
        let content = "---\ntier: epic\ngoal: outcome\ntitle: title\nphases:\n  - id: core\n    title: Core\n    depends_on: []\n    description: [wrong]\n    size: small\n    model: |\n      bad\n      model\n---\nbody\n";
        let result = plan_validate(content, "epic").unwrap();
        assert_eq!(codes(&result), ["type-mismatch", "model-invalid"]);
    }

    #[test]
    fn epic_missing_collection_and_phase_scalar_rules_report() {
        let missing = plan_validate(
            "---\ntier: epic\ngoal: outcome\n---\nbody\n",
            "epic",
        )
        .unwrap();
        assert_eq!(codes(&missing), ["required-missing", "required-missing"]);
        assert_eq!(missing.diagnostics[0].field_path, "title");
        assert_eq!(missing.diagnostics[1].field_path, "phases");

        let wrong_collection = "---\ntier: epic\ngoal: outcome\ntitle: title\nphases: {}\n---\nbody\n";
        assert_eq!(
            codes(&plan_validate(wrong_collection, "epic").unwrap()),
            ["type-mismatch"]
        );

        let invalid_scalars = "---\ntier: epic\ngoal: outcome\ntitle: title\nmodel: ''\nphases:\n  - id: ''\n    title: ''\n    depends_on: [1, '']\n    size: enormous\n    model: ''\n---\nbody\n";
        assert_eq!(
            codes(&plan_validate(invalid_scalars, "epic").unwrap()),
            [
                "value-empty",
                "value-empty",
                "value-empty",
                "type-mismatch",
                "value-empty",
                "phase-description-missing",
                "phase-size-invalid",
                "value-empty"
            ]
        );
    }

    #[test]
    fn phase_size_is_strict_for_authoring_and_legacy_safe_for_launch() {
        let missing = "---\ntier: epic\ntitle: Legacy epic\ngoal: Resume it safely\nphases:\n  - id: core\n    title: Core\n    depends_on: []\n    description: Core section resumes legacy work.\n---\nbody\n";
        let authoring = plan_validate(missing, "epic").unwrap();
        assert!(!authoring.ok);
        assert_eq!(codes(&authoring), ["phase-size-missing"]);
        assert_eq!(authoring.diagnostics[0].severity, "error");

        let launch =
            plan_validate_with_mode(missing, "epic", "launch").unwrap();
        assert!(launch.ok);
        assert_eq!(codes(&launch), ["phase-size-missing"]);
        assert_eq!(launch.diagnostics[0].severity, "warning");
        assert_eq!(
            launch.plan.unwrap().phases[0].size,
            "small",
            "legacy launch validation must normalize missing size"
        );

        for invalid_size in ["enormous", "[]"] {
            let invalid = missing.replace(
                "    description: Core section resumes legacy work.\n",
                &format!(
                    "    description: Core section resumes legacy work.\n    size: {invalid_size}\n"
                ),
            );
            for mode in ["authoring", "launch"] {
                let result =
                    plan_validate_with_mode(&invalid, "epic", mode).unwrap();
                assert!(!result.ok, "{mode}: {invalid_size}");
                assert_eq!(codes(&result), ["phase-size-invalid"]);
            }
        }

        for valid_size in ["xsmall", "small", "medium", "large", "xlarge"] {
            let valid = missing.replace(
                "    description: Core section resumes legacy work.\n",
                &format!(
                    "    description: Core section resumes legacy work.\n    size: {valid_size}\n"
                ),
            );
            let result = plan_validate(&valid, "epic").unwrap();
            assert!(result.ok, "{valid_size}: {:?}", result.diagnostics);
            assert_eq!(result.plan.unwrap().phases[0].size, valid_size);
        }
    }

    #[test]
    fn phase_expect_commit_is_an_optional_boolean_defaulting_true() {
        let content = valid_epic().replace(
            "    size: small\n    model: claude/haiku\n",
            "    size: small\n    model: claude/haiku\n    expect_commit: false\n",
        );
        for mode in ["authoring", "launch", "archived"] {
            let result =
                plan_validate_with_mode(&content, "epic", mode).unwrap();
            assert!(result.ok, "{mode}: {:?}", result.diagnostics);
            let plan = result.plan.unwrap();
            assert!(plan.expect_commit);
            assert!(plan.phases[0].expect_commit, "{mode}");
            assert!(!plan.phases[1].expect_commit, "{mode}");
        }

        // Only the opt-out reaches the wire, so existing plans keep their
        // exact validated-plan bytes.
        let plan = plan_validate(&content, "epic").unwrap().plan.unwrap();
        let encoded = serde_json::to_value(&plan).unwrap();
        assert!(encoded.get("expect_commit").is_none());
        assert!(encoded["phases"][0].get("expect_commit").is_none());
        assert_eq!(encoded["phases"][1]["expect_commit"], json!(false));
        let decoded: ValidatedPlanWire =
            serde_json::from_value(encoded).unwrap();
        assert_eq!(decoded, plan);

        let explicit = valid_epic().replace(
            "    size: medium\n",
            "    size: medium\n    expect_commit: true\n",
        );
        let plan = plan_validate(&explicit, "epic").unwrap().plan.unwrap();
        assert!(plan.phases.iter().all(|phase| phase.expect_commit));

        for (value, found) in [
            ("no", "string"),
            ("'false'", "string"),
            ("0", "number"),
            ("[]", "list"),
            ("null", "null"),
        ] {
            let invalid = valid_epic().replace(
                "    size: medium\n",
                &format!("    size: medium\n    expect_commit: {value}\n"),
            );
            let result = plan_validate(&invalid, "epic").unwrap();
            assert!(!result.ok, "{value}");
            let errors = errors(&result);
            assert_eq!(errors.len(), 1, "{value}");
            let diagnostic = errors[0];
            assert_eq!(diagnostic.code, "expect-commit-invalid", "{value}");
            assert_eq!(diagnostic.field_path, "phases[0].expect_commit");
            assert_eq!(diagnostic.line, Some(17), "{value}");
            assert!(diagnostic.message.contains(found), "{value}");
        }
    }

    #[test]
    fn phase_expect_commit_is_ignored_with_a_warning_for_planning_sizes() {
        for size in ["xsmall", "small", "medium"] {
            let content = valid_epic().replace(
                "    size: medium\n",
                &format!("    size: {size}\n    expect_commit: false\n"),
            );
            for mode in ["authoring", "launch", "archived"] {
                let result =
                    plan_validate_with_mode(&content, "epic", mode).unwrap();
                assert!(result.ok, "{size} {mode}: {:?}", result.diagnostics);
                assert!(!result.diagnostics.iter().any(|diagnostic| {
                    diagnostic.code == "phase-expect-commit-ignored"
                }));
            }
        }

        for size in ["large", "xlarge"] {
            for value in ["false", "true"] {
                let content = valid_epic().replace(
                    "    size: medium\n",
                    &format!("    size: {size}\n    expect_commit: {value}\n"),
                );
                for mode in ["authoring", "launch", "archived"] {
                    let result =
                        plan_validate_with_mode(&content, "epic", mode)
                            .unwrap();
                    assert!(
                        result.ok,
                        "{size} {value} {mode}: {:?}",
                        result.diagnostics
                    );
                    assert!(result.diagnostics.iter().any(|diagnostic| {
                        diagnostic.severity == "warning"
                            && diagnostic.code == "phase-expect-commit-ignored"
                            && diagnostic.field_path
                                == "phases[0].expect_commit"
                    }));
                }
            }

            let invalid = valid_epic().replace(
                "    size: medium\n",
                &format!("    size: {size}\n    expect_commit: 'no'\n"),
            );
            let result = plan_validate(&invalid, "epic").unwrap();
            assert!(!result.ok);
            let phase_expect_commit_diagnostics = result
                .diagnostics
                .iter()
                .filter(|diagnostic| {
                    diagnostic.field_path == "phases[0].expect_commit"
                })
                .collect::<Vec<_>>();
            assert_eq!(phase_expect_commit_diagnostics.len(), 1);
            assert_eq!(
                phase_expect_commit_diagnostics[0].code,
                "expect-commit-invalid"
            );
        }
    }

    #[test]
    fn tale_expect_commit_is_tale_only_and_type_checked() {
        let opted_out = valid_tale()
            .replace("size: small\n", "size: small\nexpect_commit: false\n");
        let result = plan_validate(&opted_out, "tale").unwrap();
        assert!(result.ok, "{:?}", result.diagnostics);
        let plan = result.plan.unwrap();
        assert!(!plan.expect_commit);
        assert_eq!(
            serde_json::to_value(&plan).unwrap()["expect_commit"],
            json!(false)
        );
        assert!(
            plan_validate(valid_tale(), "tale")
                .unwrap()
                .plan
                .unwrap()
                .expect_commit
        );

        let invalid = valid_tale()
            .replace("size: small\n", "size: small\nexpect_commit: 'no'\n");
        let result = plan_validate(&invalid, "tale").unwrap();
        assert_eq!(codes(&result), ["expect-commit-invalid"]);
        assert_eq!(result.diagnostics[0].field_path, "expect_commit");
        assert_eq!(result.diagnostics[0].line, Some(6));

        // An epic opts out per phase; its land agent is never stamped.
        let epic = valid_epic().replace(
            "model: claude/opus\n",
            "model: claude/opus\nexpect_commit: false\n",
        );
        let result = plan_validate(&epic, "epic").unwrap();
        assert!(!result.ok);
        let errors = errors(&result);
        assert_eq!(errors.len(), 1);
        assert_eq!(errors[0].code, "unknown-key");
        assert_eq!(errors[0].field_path, "expect_commit");
    }

    #[test]
    fn parent_bead_is_optional_epic_only_and_type_checked() {
        let result = plan_validate(valid_epic(), "epic").unwrap();
        assert_eq!(
            result.plan.unwrap().parent_bead.as_deref(),
            Some("sase-7z.1")
        );

        let invalid = valid_epic()
            .replace("parent_bead: ' sase-7z.1 '", "parent_bead: [sase-7z.1]");
        let result = plan_validate(&invalid, "epic").unwrap();
        assert!(!result.ok);
        assert!(result.diagnostics.iter().any(|diagnostic| {
            diagnostic.field_path == "parent_bead"
                && diagnostic.code == "type-mismatch"
        }));
    }

    #[test]
    fn managed_plan_links_are_optional_on_both_tiers_and_type_checked() {
        for tier in ["tale", "epic"] {
            let extra = match tier {
                "tale" => "size: small\n".to_string(),
                "epic" => "phases:\n  - id: core\n    title: Core\n    depends_on: []\n    description: Core section validates managed plan links.\n    size: small\n"
                    .to_string(),
                _ => unreachable!(),
            };
            let valid = format!(
                "---\ntier: {tier}\ntitle: Managed links\ngoal: Validate managed links\nbead: ' sase-88.1 '\nparent: ' sase/repos/plans/202607/parent.md '\n{extra}---\nbody\n"
            );
            let result = plan_validate(&valid, tier).unwrap();
            assert!(result.ok, "{tier}: {:?}", result.diagnostics);
            let plan = result.plan.unwrap();
            assert_eq!(plan.bead.as_deref(), Some("sase-88.1"));
            assert_eq!(
                plan.parent.as_deref(),
                Some("sase/repos/plans/202607/parent.md")
            );
            assert!(result.diagnostics.iter().any(|diagnostic| {
                diagnostic.severity == "warning"
                    && diagnostic.code == "parent-frontmatter-deprecated"
                    && diagnostic.field_path == "parent"
                    && diagnostic.line.is_some()
            }));

            for (field, value, code) in [
                ("bead", "'   '", "value-empty"),
                ("bead", "[sase-88.1]", "type-mismatch"),
                ("parent", "'   '", "value-empty"),
                ("parent", "[parent.md]", "type-mismatch"),
            ] {
                let invalid = valid.replace(
                    &format!("{field}: ' sase-88.1 '"),
                    &format!("{field}: {value}"),
                );
                let invalid = invalid.replace(
                    &format!("{field}: ' sase/repos/plans/202607/parent.md '"),
                    &format!("{field}: {value}"),
                );
                let result = plan_validate(&invalid, tier).unwrap();
                assert!(!result.ok, "{tier}: {field}: {value}");
                assert!(result.diagnostics.iter().any(|diagnostic| {
                    diagnostic.field_path == field && diagnostic.code == code
                }));
            }
        }
    }

    #[test]
    fn managed_plan_proposer_is_optional_normalized_and_type_checked() {
        for tier in ["tale", "epic"] {
            let extra = match tier {
                "tale" => "size: small\n".to_string(),
                "epic" => "phases:\n  - id: core\n    title: Core\n    depends_on: []\n    description: Core section validates proposal attribution.\n    size: small\n"
                    .to_string(),
                _ => unreachable!(),
            };
            let without = format!(
                "---\ntier: {tier}\ntitle: Managed proposer\ngoal: Validate proposal attribution\n{extra}---\nbody\n"
            );
            let result = plan_validate(&without, tier).unwrap();
            assert!(result.ok, "{tier}: {:?}", result.diagnostics);
            let plan = result.plan.unwrap();
            assert_eq!(plan.proposed_by, None);
            assert_eq!(plan.proposed_with, None);

            let with = without.replace(
                "goal: Validate proposal attribution\n",
                "goal: Validate proposal attribution\nproposed_by: ' bbugyi200.athena.q8--plan '\n",
            );
            let result = plan_validate(&with, tier).unwrap();
            assert!(result.ok, "{tier}: {:?}", result.diagnostics);
            let plan = result.plan.unwrap();
            assert_eq!(
                plan.proposed_by.as_deref(),
                Some("bbugyi200.athena.q8--plan")
            );

            let with_model = without.replace(
                "goal: Validate proposal attribution\n",
                "goal: Validate proposal attribution\nproposed_with: ' claude/opus '\n",
            );
            let result = plan_validate(&with_model, tier).unwrap();
            assert!(result.ok, "{tier}: {:?}", result.diagnostics);
            assert_eq!(
                result.plan.unwrap().proposed_with.as_deref(),
                Some("claude/opus")
            );

            for (value, code) in [
                ("'   '", "value-empty"),
                ("[bbugyi200.athena.q8--plan]", "type-mismatch"),
            ] {
                let invalid =
                    with.replace("' bbugyi200.athena.q8--plan '", value);
                let result = plan_validate(&invalid, tier).unwrap();
                assert!(!result.ok, "{tier}: {value}");
                assert!(result.diagnostics.iter().any(|diagnostic| {
                    diagnostic.field_path == "proposed_by"
                        && diagnostic.code == code
                }));
            }

            for (value, code) in [
                ("'   '", "value-empty"),
                ("[claude, opus]", "type-mismatch"),
            ] {
                let invalid = with_model.replace("' claude/opus '", value);
                let result = plan_validate(&invalid, tier).unwrap();
                assert!(!result.ok, "{tier}: {value}");
                assert!(result.diagnostics.iter().any(|diagnostic| {
                    diagnostic.field_path == "proposed_with"
                        && diagnostic.code == code
                }));
            }
        }
    }

    #[test]
    fn machine_local_project_field_validates_and_round_trips_in_every_mode() {
        for tier in ["tale", "epic"] {
            let extra = match tier {
                "tale" => "size: small\n".to_string(),
                "epic" => "phases:\n  - id: core\n    title: Core\n    depends_on: []\n    description: Core section validates project metadata.\n    size: small\n"
                    .to_string(),
                _ => unreachable!(),
            };
            let without = format!(
                "---\ntier: {tier}\ntitle: Project metadata\ngoal: Validate project metadata\n{extra}---\nbody\n"
            );

            for mode in ["authoring", "launch", "archived"] {
                let with = without.replace(
                    "goal: Validate project metadata\n",
                    "goal: Validate project metadata\nproject: ' Display Name '\n",
                );
                let result =
                    plan_validate_with_mode(&with, tier, mode).unwrap();
                assert!(result.ok, "{tier}/{mode}: {:?}", result.diagnostics);
                let plan = result.plan.unwrap();
                assert_eq!(plan.project.as_deref(), Some("Display Name"));
                assert_eq!(
                    serde_json::to_value(&plan).unwrap()["project"],
                    json!("Display Name")
                );

                let no_project = plan_validate_with_mode(&without, tier, mode)
                    .unwrap()
                    .plan
                    .unwrap();
                assert!(serde_json::to_value(no_project)
                    .unwrap()
                    .get("project")
                    .is_none());

                for (value, code) in [
                    ("'   '", "value-empty"),
                    ("[display, name]", "type-mismatch"),
                ] {
                    let invalid = with.replace("' Display Name '", value);
                    let result =
                        plan_validate_with_mode(&invalid, tier, mode).unwrap();
                    assert!(!result.ok, "{tier}/{mode}: {value}");
                    assert!(result.diagnostics.iter().any(|diagnostic| {
                        diagnostic.field_path == "project"
                            && diagnostic.code == code
                    }));
                }
            }
        }
    }

    #[test]
    fn schema_is_ordered_and_contains_exact_phase_guidance() {
        let tale = plan_frontmatter_schema("tale").unwrap();
        assert_eq!(
            tale.iter()
                .map(|field| field.name.as_str())
                .collect::<Vec<_>>(),
            [
                "tier",
                "title",
                "goal",
                "research",
                "size",
                "expect_commit",
                "model",
                "decisions",
                "decisions.<id>.ask",
                "decisions.<id>.choices",
                "decisions.<id>.default",
                "decisions.<id>.why",
                "decisions.<id>.memory",
                "decisions.<id>.requested",
                "decisions.<id>.corrects",
                "decisions.<id>.answer",
                "links",
                "create_time",
                "status",
                "decided_by",
                "decided_via",
                "bead",
                "proposed_by",
                "proposed_with",
                "project",
                "parent",
                "bead_id",
            ]
        );
        let epic = plan_frontmatter_schema("epic").unwrap();
        assert_eq!(
            epic.iter()
                .map(|field| field.name.as_str())
                .collect::<Vec<_>>(),
            [
                "tier",
                "title",
                "goal",
                "research",
                "model",
                "decisions",
                "decisions.<id>.ask",
                "decisions.<id>.choices",
                "decisions.<id>.default",
                "decisions.<id>.why",
                "decisions.<id>.memory",
                "decisions.<id>.requested",
                "decisions.<id>.corrects",
                "decisions.<id>.answer",
                "phases",
                "phases[].id",
                "phases[].title",
                "phases[].depends_on",
                "phases[].description",
                "phases[].size",
                "phases[].model",
                "phases[].expect_commit",
                "patch",
                "bug_id",
                "parent_bead",
                "links",
                "create_time",
                "status",
                "decided_by",
                "decided_via",
                "bead",
                "proposed_by",
                "proposed_with",
                "project",
                "parent",
                "bead_id",
            ]
        );
        let phase_description = epic
            .iter()
            .find(|field| field.name == "phases[].description")
            .unwrap();
        assert_eq!(
            phase_description.description,
            PHASE_DESCRIPTION_DESCRIPTION
        );
        assert_eq!(
            phase_description.example,
            json!("'Core validator' section: build the shared validation engine and its JSON wire.")
        );
        let phase_model = epic
            .iter()
            .find(|field| field.name == "phases[].model")
            .unwrap();
        assert_eq!(phase_model.description, PHASE_MODEL_DESCRIPTION);
        let phase_size = epic
            .iter()
            .find(|field| field.name == "phases[].size")
            .unwrap();
        assert_eq!(phase_size.description, PHASE_SIZE_DESCRIPTION);
        assert!(tale.iter().all(|field| field.name != "prompt"));
        let tale_size = tale.iter().find(|field| field.name == "size").unwrap();
        assert_eq!(tale_size.field_type, TALE_SIZE_FIELD_TYPE);
        assert!(tale_size.required);
        assert_eq!(tale_size.description, TALE_SIZE_DESCRIPTION);
        assert_eq!(phase_size.field_type, SIZE_FIELD_TYPE);
        assert!(phase_size.required);
        let phase_expect_commit = epic
            .iter()
            .find(|field| field.name == "phases[].expect_commit")
            .unwrap();
        let tale_expect_commit = tale
            .iter()
            .find(|field| field.name == "expect_commit")
            .unwrap();
        for (field, description) in [
            (phase_expect_commit, PHASE_EXPECT_COMMIT_DESCRIPTION),
            (tale_expect_commit, TALE_EXPECT_COMMIT_DESCRIPTION),
        ] {
            assert_eq!(field.field_type, EXPECT_COMMIT_FIELD_TYPE);
            assert!(!field.required);
            assert_eq!(field.description, description);
            assert_eq!(field.example, json!(false));
            assert!(description.contains("NO_COMMIT_REASON"));
        }
        assert!(phase_expect_commit
            .description
            .contains("xsmall`, `small`, and `medium`"));
        assert!(phase_expect_commit
            .description
            .contains("`large` and `xlarge` phases launch with `#plan`"));
        assert!(epic.iter().all(|field| field.name != "expect_commit"));
        for (name, description) in [
            (
                "bead",
                "bead id of the agent that proposed this plan, written by SASE",
            ),
            (
                "proposed_by",
                "Name of the SASE agent that proposed this plan, written by SASE.",
            ),
            (
                "proposed_with",
                "Provider/model of the SASE agent that proposed this plan, written by SASE.",
            ),
            (
                "project",
                "SASE project this machine-local proposal belongs to, written by `sase plan propose`; removed when the plan is archived into a project plan store.",
            ),
            (
                "parent",
                "Deprecated parent epic plan reference. Use the Markdown PARENT header bullet; this field remains readable for committed history.",
            ),
        ] {
            for schema in [&tale, &epic] {
                let field =
                    schema.iter().find(|field| field.name == name).unwrap();
                assert_eq!(field.field_type, "non-empty string");
                assert!(!field.required);
                assert_eq!(field.description, description);
            }
        }
        assert!(
            !epic
                .iter()
                .find(|field| field.name == "parent_bead")
                .unwrap()
                .required
        );
        assert!(
            epic.iter()
                .find(|field| field.name == "phases[].depends_on")
                .unwrap()
                .required
        );
    }

    /// A tale whose body opens with `block` as its plan-header block. The
    /// block's first bullet is document line 8.
    fn tale_with_header(block: &str) -> String {
        format!("---\ntier: tale\ntitle: Ship the feature\ngoal: Ship the feature\nsize: small\n---\n\n{block}\n\n# Plan\nDo it.\n")
    }

    fn header_diagnostic(content: &str) -> PlanDiagnosticWire {
        let result = plan_validate(content, "tale").unwrap();
        assert!(!result.ok, "{:?}", result.diagnostics);
        assert!(result.plan.is_none());
        let diagnostic = result
            .diagnostics
            .iter()
            .find(|diagnostic| diagnostic.code == "header-invalid")
            .unwrap_or_else(|| panic!("no header diagnostic: {result:?}"))
            .clone();
        assert_eq!(diagnostic.severity, "error");
        assert_eq!(diagnostic.field_path, "");
        assert!(
            diagnostic.message.contains("Markdown link"),
            "{}",
            diagnostic.message
        );
        assert_eq!(
            result
                .diagnostics
                .iter()
                .filter(|diagnostic| diagnostic.code == "header-invalid")
                .count(),
            1
        );
        diagnostic
    }

    #[test]
    fn trailing_text_in_a_link_section_is_a_located_error() {
        for (block, kind) in [
            (
                "- **PARENT:** [202608/epic.md](epic.md) (epic sase-g4 · in progress)",
                "PARENT",
            ),
            ("- **PLAN:** [202608/plan.md](plan.md) — stale", "PLAN"),
            ("- **BEAD:** [sase-g4.1](beads/sase-g4.1.md) done", "BEAD"),
        ] {
            let diagnostic = header_diagnostic(&tale_with_header(block));
            assert!(
                diagnostic.message.contains(&format!(
                    "unexpected trailing text in {kind} plan header section"
                )),
                "{}",
                diagnostic.message
            );
            assert_eq!(diagnostic.line, Some(8));
        }
    }

    #[test]
    fn other_header_block_defects_are_located_errors() {
        let duplicate = header_diagnostic(&tale_with_header(
            "- **PARENT:** [a](a.md)\n- **PARENT:** [b](b.md)",
        ));
        assert!(
            duplicate
                .message
                .contains("duplicate PARENT plan header section"),
            "{}",
            duplicate.message
        );
        assert_eq!(duplicate.line, Some(9));

        // An unknown key can only start a block's second bullet: a leading
        // unknown bullet is prose, so no block is detected at all.
        let unknown = header_diagnostic(&tale_with_header(
            "- **PARENT:** [a](a.md)\n- **NOPE:** [b](b.md)",
        ));
        assert!(
            unknown
                .message
                .contains("unknown `NOPE` section inside plan header block"),
            "{}",
            unknown.message
        );
        assert_eq!(unknown.line, Some(9));

        let malformed =
            header_diagnostic(&tale_with_header("- **PARENT:** epic.md"));
        assert!(
            malformed
                .message
                .contains("malformed PARENT plan header link Markdown"),
            "{}",
            malformed.message
        );
        assert_eq!(malformed.line, Some(8));

        let entry = header_diagnostic(&tale_with_header(
            "- **PARENT:** [a](a.md)\n- **AGENTS:**\n  - [one](one.md)\n  - [two](two.md) bad",
        ));
        assert!(
            entry
                .message
                .contains("malformed plan header entry trailing text"),
            "{}",
            entry.message
        );
        assert_eq!(entry.line, Some(11));
    }

    #[test]
    fn a_well_formed_or_absent_header_block_raises_nothing() {
        let canonical = plan_validate(
            &tale_with_header(
                "- **PARENT:** [202608/epic.md](epic.md)\n- **AGENTS:**\n  - [worker](https://example.com/worker) — phase one",
            ),
            "tale",
        )
        .unwrap();
        assert!(canonical.ok, "{:?}", canonical.diagnostics);

        let absent = plan_validate(valid_tale(), "tale").unwrap();
        assert!(absent.ok, "{:?}", absent.diagnostics);

        // Header-shaped bullets outside the leading block are prose, not a
        // header block, so this plan's own examples stay valid.
        let prose = plan_validate(
            "---\ntier: tale\ntitle: Ship the feature\ngoal: Ship the feature\nsize: small\n---\n# Plan\nDo not author:\n\n- **PARENT:** [epic](epic.md) (annotated)\n\n```markdown\n- **PARENT:** [epic](epic.md) (annotated)\n```\n",
            "tale",
        )
        .unwrap();
        assert!(prose.ok, "{:?}", prose.diagnostics);
    }

    #[test]
    fn a_malformed_header_block_does_not_hide_frontmatter_diagnostics() {
        let result = plan_validate(
            "---\ntier: tale\ngoal: [not, text]\nsize: small\n---\n\n- **PARENT:** [epic](epic.md) (annotated)\n\n# Plan\n",
            "tale",
        )
        .unwrap();
        assert_eq!(
            codes(&result),
            ["header-invalid", "required-missing", "type-mismatch"]
        );
        assert_eq!(result.diagnostics[0].line, Some(7));
    }

    #[test]
    fn unsupported_caller_tier_is_a_usage_error() {
        let error = plan_validate(valid_tale(), "story").unwrap_err();
        assert_eq!(error.kind, "validation");
        assert!(error.message.contains("tale"));
        let error = plan_validate_with_mode(valid_tale(), "tale", "resume")
            .unwrap_err();
        assert!(error.message.contains("authoring"));
        assert!(plan_frontmatter_schema("story").is_err());
    }

    fn valid_legend() -> &'static str {
        "---\ntier: legend\ntitle: Multi-epic platform program\ngoal: Ship coordinated epics end to end\nresearch: research:202612/program_research.md\nphases:\n  - id: core\n    title: Core architecture\n    depends_on: []\n    description: Core architecture section delivers the foundational epic.\n    size: xlarge\n  - id: surface\n    title: Surface integration\n    depends_on: [core]\n    description: Surface integration section delivers the follow-on epic.\n    size: xlarge\n  - id: polish\n    title: Polish and docs\n    depends_on: [surface]\n    description: Polish section cleans up docs and checks.\n    size: small\n---\n# Legend Plan\nCoordinate the program.\n"
    }

    #[test]
    fn valid_legend_supports_scalar_and_list_research_plus_mixed_phases() {
        let scalar = plan_validate(valid_legend(), "legend").unwrap();
        assert!(scalar.ok, "{:?}", scalar.diagnostics);
        assert!(scalar.diagnostics.is_empty());
        let plan = scalar.plan.unwrap();
        assert_eq!(plan.tier, "legend");
        assert_eq!(plan.size, None);
        assert!(plan.expect_commit);
        assert_eq!(plan.research, ["research:202612/program_research.md"]);
        assert_eq!(plan.phases.len(), 3);
        assert_eq!(plan.phases[0].size, "xlarge");
        assert_eq!(plan.phases[1].size, "xlarge");
        assert_eq!(plan.phases[2].size, "small");

        let list = valid_legend().replace(
            "research: research:202612/program_research.md\n",
            "research:\n  - research:202612/program_research.md#l12\n  - docs/research/overview.md\n  - attachment:sase-10/notes.md\n  - file:explicit:0123456789abcdef01234567\n  - designs:arch/summary.md\n",
        );
        let list_result = plan_validate(&list, "legend").unwrap();
        assert!(list_result.ok, "{:?}", list_result.diagnostics);
        assert_eq!(
            list_result.plan.unwrap().research,
            [
                "research:202612/program_research.md#L12",
                "docs/research/overview.md",
                "attachment:sase-10/notes.md",
                "file:explicit:0123456789abcdef01234567",
                "designs:arch/summary.md",
            ]
        );
    }

    #[test]
    fn legend_enforces_xlarge_phase_count_and_required_phase_descriptions() {
        let one_xl = valid_legend().replace(
            "    size: xlarge\n  - id: polish",
            "    size: large\n  - id: polish",
        );
        for mode in ["authoring", "archived"] {
            let result =
                plan_validate_with_mode(&one_xl, "legend", mode).unwrap();
            assert!(!result.ok, "{mode}: {:?}", result.diagnostics);
            assert_eq!(codes(&result), ["legend-too-few-xlarge-phases"]);
            assert_eq!(result.diagnostics[0].severity, "error");
            assert_eq!(result.diagnostics[0].field_path, "phases");
            assert!(result.diagnostics[0]
                .message
                .contains("found 1 xlarge phase(s)"));
        }
        let launch_xl =
            plan_validate_with_mode(&one_xl, "legend", "launch").unwrap();
        assert!(launch_xl.ok, "{:?}", launch_xl.diagnostics);
        assert_eq!(codes(&launch_xl), ["legend-too-few-xlarge-phases"]);
        assert_eq!(launch_xl.diagnostics[0].severity, "warning");

        let no_desc = valid_legend().replace(
            "    description: Polish section cleans up docs and checks.\n",
            "",
        );
        for mode in ["authoring", "archived"] {
            let result =
                plan_validate_with_mode(&no_desc, "legend", mode).unwrap();
            assert!(!result.ok, "{mode}: {:?}", result.diagnostics);
            assert_eq!(codes(&result), ["legend-phase-description-missing"]);
            assert_eq!(result.diagnostics[0].severity, "error");
            assert_eq!(
                result.diagnostics[0].field_path,
                "phases[2].description"
            );
        }
        let empty_desc = valid_legend().replace(
            "    description: Polish section cleans up docs and checks.\n",
            "    description: '   '\n",
        );
        let empty_result = plan_validate(&empty_desc, "legend").unwrap();
        assert!(!empty_result.ok);
        assert_eq!(codes(&empty_result), ["legend-phase-description-missing"]);

        let launch_desc =
            plan_validate_with_mode(&no_desc, "legend", "launch").unwrap();
        assert!(launch_desc.ok, "{:?}", launch_desc.diagnostics);
        assert_eq!(codes(&launch_desc), ["legend-phase-description-missing"]);
        assert_eq!(launch_desc.diagnostics[0].severity, "warning");
    }

    #[test]
    fn legend_research_validation_covers_all_diagnostic_rules() {
        let missing = valid_legend()
            .replace("research: research:202612/program_research.md\n", "");
        let res = plan_validate(&missing, "legend").unwrap();
        assert!(!res.ok);
        assert_eq!(codes(&res), ["required-missing"]);
        assert_eq!(res.diagnostics[0].field_path, "research");

        for replacement in [
            "research: ''\n",
            "research: '   '\n",
            "research: []\n",
            "research:\n  - ''\n",
        ] {
            let content = valid_legend().replace(
                "research: research:202612/program_research.md\n",
                replacement,
            );
            let res = plan_validate(&content, "legend").unwrap();
            assert!(!res.ok, "{replacement}: {:?}", res.diagnostics);
            assert_eq!(codes(&res), ["research-empty"], "{replacement}");
        }

        let too_many = valid_legend().replace(
            "research: research:202612/program_research.md\n",
            "research:\n  - docs/r1.md\n  - docs/r2.md\n  - docs/r3.md\n  - docs/r4.md\n  - docs/r5.md\n  - docs/r6.md\n",
        );
        let res = plan_validate(&too_many, "legend").unwrap();
        assert!(!res.ok);
        assert_eq!(codes(&res), ["research-too-many"]);

        let dup = valid_legend().replace(
            "research: research:202612/program_research.md\n",
            "research:\n  - research:202612/a.md#l10\n  - research:202612/a.md#L10\n",
        );
        let res = plan_validate(&dup, "legend").unwrap();
        assert!(!res.ok);
        assert_eq!(codes(&res), ["research-duplicate"]);
        assert_eq!(res.diagnostics[0].field_path, "research[1]");
        assert_eq!(res.diagnostics[0].line, Some(7));

        for (locator, expected_code) in [
            ("@research:202612/a.md", "research-at-prefix"),
            ("TBD", "research-placeholder"),
            ("TODO", "research-placeholder"),
            ("none", "research-placeholder"),
            ("n/a", "research-placeholder"),
            ("<research-ref>", "research-placeholder"),
            ("research:<path>", "research-placeholder"),
            ("https://example.com/report", "research-url-not-allowed"),
            ("http://example.com/report", "research-url-not-allowed"),
            ("/abs/path/report.md", "research-unsafe-path"),
            ("~/notes/report.md", "research-unsafe-path"),
            ("../outside/report.md", "research-unsafe-path"),
            ("docs/../secret.md", "research-unsafe-path"),
            ("file:/abs/path.md", "research-unsafe-path"),
            ("file:~/notes.md", "research-unsafe-path"),
            ("file:../outside.md", "research-unsafe-path"),
            ("research:~/notes.md", "research-unsafe-path"),
            ("research:../outside.md", "research-unsafe-path"),
            (
                "attachment:sase-1/notes.md#L10",
                "research-fragment-not-allowed",
            ),
            ("docs/report.md#L10", "research-fragment-not-allowed"),
            ("plan:202612/other.md", "research-kind-not-allowed"),
            ("plans:202612/other.md", "research-kind-not-allowed"),
            ("chop:hooks/check", "research-kind-not-allowed"),
            ("job:hooks/check", "research-kind-not-allowed"),
            ("tool:run-1", "research-kind-not-allowed"),
            ("bead:sase-1", "research-kind-not-allowed"),
            ("stitch:0123456", "research-kind-not-allowed"),
            (
                "commit:sase@0123456789abcdef0123456789abcdef01234567",
                "research-kind-not-allowed",
            ),
            ("patch:my_patch", "research-kind-not-allowed"),
            ("goal:g1", "research-kind-not-allowed"),
            ("agent:worker", "research-kind-not-allowed"),
            ("chat:202612/main.md", "research-kind-not-allowed"),
            ("bug:sase#123", "research-kind-not-allowed"),
        ] {
            let content = valid_legend().replace(
                "research: research:202612/program_research.md\n",
                &format!("research: '{locator}'\n"),
            );
            let res = plan_validate(&content, "legend").unwrap();
            assert!(!res.ok, "{locator}: {:?}", res.diagnostics);
            assert_eq!(codes(&res), [expected_code], "{locator}");
        }
    }

    #[test]
    fn legend_field_inertness_and_forbidden_top_level_keys() {
        for forbidden in ["size: small\n", "expect_commit: false\n"] {
            let content = valid_legend().replace(
                "research: research:202612/program_research.md\n",
                &format!("research: research:202612/program_research.md\n{forbidden}"),
            );
            let res = plan_validate(&content, "legend").unwrap();
            assert!(!res.ok, "{forbidden}");
            assert_eq!(codes(&res), ["legend-inert-field"], "{forbidden}");
            assert_eq!(res.diagnostics[0].severity, "error");
        }

        let unknown = valid_legend().replace(
            "research: research:202612/program_research.md\n",
            "research: research:202612/program_research.md\nepic_count: 2\n",
        );
        let res = plan_validate(&unknown, "legend").unwrap();
        assert!(!res.ok);
        assert_eq!(codes(&res), ["unknown-key"]);
    }

    const REPORT: &str = "research:202612/program_research.md";

    /// `(tier, plan)` pairs carrying `research` as their only extra field.
    fn plans_with_research(research: &str) -> Vec<(&'static str, String)> {
        let epic = valid_epic()
            .replace("parent: ' sase/repos/plans/202607/parent.md '\n", "");
        vec![
            (
                "tale",
                valid_tale().replace(
                    "size: small\n",
                    &format!("size: small\n{research}"),
                ),
            ),
            (
                "epic",
                epic.replace("phases:\n", &format!("{research}phases:\n")),
            ),
            (
                "legend",
                valid_legend().replace(
                    "research: research:202612/program_research.md\n",
                    research,
                ),
            ),
        ]
    }

    fn reasoned_entry(reference: &str, why: &str) -> String {
        format!("  - ref: {reference}\n    why: {why}\n")
    }

    #[test]
    fn research_with_reasons_validates_on_every_tier_and_mode() {
        let research = format!(
            "research:\n{}{}",
            reasoned_entry("research:202612/a.md#l10", "' Sets the rules '"),
            reasoned_entry("docs/overview.md", "Names the two refusals"),
        );
        for (tier, content) in plans_with_research(&research) {
            for mode in ["authoring", "launch", "archived"] {
                let result =
                    plan_validate_with_mode(&content, tier, mode).unwrap();
                assert!(result.ok, "{tier}/{mode}: {:?}", result.diagnostics);
                assert!(result.diagnostics.is_empty(), "{tier}/{mode}");
                let plan = result.plan.unwrap();
                assert_eq!(
                    plan.research,
                    ["research:202612/a.md#L10", "docs/overview.md"]
                );
                assert_eq!(
                    serde_json::to_value(&plan).unwrap()["research_entries"],
                    json!([
                        {"ref": "research:202612/a.md#L10", "why": "Sets the rules"},
                        {"ref": "docs/overview.md", "why": "Names the two refusals"},
                    ])
                );
            }
        }
    }

    #[test]
    fn research_is_optional_on_tales_and_epics_and_absent_from_their_wire() {
        for (tier, content) in plans_with_research("") {
            for mode in ["authoring", "launch", "archived"] {
                let result =
                    plan_validate_with_mode(&content, tier, mode).unwrap();
                if tier == "legend" {
                    assert_eq!(codes(&result), ["required-missing"], "{mode}");
                    continue;
                }
                assert!(result.diagnostics.is_empty(), "{tier}/{mode}");
                let wire = serde_json::to_value(result.plan.unwrap()).unwrap();
                assert!(wire.get("research").is_none());
                assert!(wire.get("research_entries").is_none());
            }
        }
    }

    #[test]
    fn plain_research_strings_need_a_reason_only_when_authoring_tales_and_epics(
    ) {
        for research in [
            format!("research: {REPORT}\n"),
            format!("research:\n  - {REPORT}\n"),
        ] {
            for (tier, content) in plans_with_research(&research) {
                for mode in ["authoring", "launch", "archived"] {
                    let result =
                        plan_validate_with_mode(&content, tier, mode).unwrap();
                    if tier != "legend" && mode == "authoring" {
                        assert!(!result.ok, "{tier}/{mode}");
                        assert_eq!(codes(&result), ["research-why-missing"]);
                        let message = &result.diagnostics[0].message;
                        assert!(
                            message.contains(&format!(
                                "\n  - ref: {REPORT}\n    why: <what this {tier} takes from it>"
                            )),
                            "{message}"
                        );
                        continue;
                    }
                    assert!(
                        result.diagnostics.is_empty(),
                        "{tier}/{mode}: {:?}",
                        result.diagnostics
                    );
                    assert_eq!(
                        result.plan.unwrap().research_entries,
                        [PlanResearchEntryWire {
                            reference: REPORT.to_string(),
                            why: None,
                        }]
                    );
                }
            }
        }
    }

    #[test]
    fn bad_research_entries_fail_authoring_and_are_dropped_when_consumed() {
        let long = "x".repeat(241);
        let good = reasoned_entry("research:202612/good.md", "Sets the rules");
        for (bad, code, field_path) in [
            (
                format!("  - ref: {REPORT}\n"),
                "research-why-missing",
                "research[1].why",
            ),
            (
                reasoned_entry(REPORT, "'  '"),
                "research-why-missing",
                "research[1].why",
            ),
            (
                reasoned_entry(REPORT, "\"two\\nlines\""),
                "research-why-invalid",
                "research[1].why",
            ),
            (
                reasoned_entry(REPORT, &long),
                "research-why-invalid",
                "research[1].why",
            ),
            (
                reasoned_entry(REPORT, "[a]"),
                "type-mismatch",
                "research[1].why",
            ),
            (
                format!(
                    "{}    description: extra\n",
                    reasoned_entry(REPORT, "ok")
                ),
                "unknown-key",
                "research[1].description",
            ),
            (
                "  - why: Sets the rules\n".to_string(),
                "required-missing",
                "research[1].ref",
            ),
            (
                reasoned_entry("''", "ok"),
                "research-empty",
                "research[1].ref",
            ),
            (
                reasoned_entry("https://example.com/r", "ok"),
                "research-url-not-allowed",
                "research[1].ref",
            ),
            (
                reasoned_entry("plan:202612/other.md", "ok"),
                "research-kind-not-allowed",
                "research[1].ref",
            ),
            (
                reasoned_entry("research:202612/good.md", "again"),
                "research-duplicate",
                "research[1]",
            ),
            ("  - 42\n".to_string(), "type-mismatch", "research[1]"),
        ] {
            let research = format!("research:\n{good}{bad}");
            for (tier, content) in plans_with_research(&research) {
                for mode in ["authoring", "launch", "archived"] {
                    let result =
                        plan_validate_with_mode(&content, tier, mode).unwrap();
                    let label = format!("{tier}/{mode}: {bad}");
                    assert_eq!(codes(&result), [code], "{label}");
                    let diagnostic = &result.diagnostics[0];
                    assert_eq!(diagnostic.field_path, field_path, "{label}");
                    if tier == "legend" || mode == "authoring" {
                        assert_eq!(diagnostic.severity, "error", "{label}");
                        assert!(!result.ok, "{label}");
                    } else {
                        assert_eq!(diagnostic.severity, "warning", "{label}");
                        assert_eq!(
                            result.plan.unwrap().research,
                            ["research:202612/good.md"],
                            "{label}"
                        );
                    }
                }
            }
        }

        let limit = "x".repeat(240);
        let research = format!("research:\n{}", reasoned_entry(REPORT, &limit));
        for (tier, content) in plans_with_research(&research) {
            assert!(plan_validate(&content, tier).unwrap().ok, "{tier}");
        }
    }

    #[test]
    fn malformed_research_collections_only_warn_on_consumed_tales_and_epics() {
        let six: String = (1..=6)
            .map(|n| reasoned_entry(&format!("docs/r{n}.md"), "ok"))
            .collect();
        for (research, code, kept) in [
            ("research: {ref: docs/a.md, why: ok}\n", "type-mismatch", 0),
            ("research:\n", "type-mismatch", 0),
            ("research: []\n", "research-empty", 0),
            (&*format!("research:\n{six}"), "research-too-many", 5),
        ] {
            for (tier, content) in plans_with_research(research) {
                for mode in ["authoring", "launch", "archived"] {
                    let result =
                        plan_validate_with_mode(&content, tier, mode).unwrap();
                    assert_eq!(codes(&result), [code], "{tier}/{mode}");
                    let consumed = tier != "legend" && mode != "authoring";
                    assert_eq!(result.ok, consumed, "{tier}/{mode}");
                    if let Some(plan) = result.plan {
                        assert_eq!(plan.research.len(), kept);
                        assert_eq!(plan.research_entries.len(), kept);
                    }
                }
            }
        }
    }

    #[test]
    fn dropped_research_entry_does_not_shadow_a_later_good_one() {
        let research = format!(
            "research:\n  - ref: {REPORT}\n{}",
            reasoned_entry(REPORT, "Sets the rules")
        );
        let (tier, content) = plans_with_research(&research).remove(0);
        let result =
            plan_validate_with_mode(&content, tier, "archived").unwrap();
        assert_eq!(codes(&result), ["research-why-missing"]);
        assert_eq!(
            result.plan.unwrap().research_entries[0].why.as_deref(),
            Some("Sets the rules")
        );
    }

    #[test]
    fn research_diagnostics_point_at_the_entry_lines() {
        let research = format!(
            "research:\n{}  - ref: https://example.com\n    why: [a]\n",
            reasoned_entry(REPORT, "ok")
        );
        let (tier, content) = plans_with_research(&research).remove(0);
        let result = plan_validate(&content, tier).unwrap();
        let lines: Vec<_> = result
            .diagnostics
            .iter()
            .map(|diagnostic| (diagnostic.field_path.as_str(), diagnostic.line))
            .collect();
        assert_eq!(
            lines,
            [("research[1].ref", Some(9)), ("research[1].why", Some(10))]
        );
    }

    #[test]
    fn authoring_refuses_a_report_named_in_both_research_and_links() {
        let link = |reference: &str, relation: &str| {
            format!(
                "research:\n{}links:\n  - ref: '{reference}'\n    relation: {relation}\n    description: background\n",
                reasoned_entry("research:202612/a.md#l10", "Sets the rules")
            )
        };
        for (reference, relation, refused) in [
            ("research:202612/a.md#L10", "derives-from", true),
            ("@research:202612/a.md#l10", "derives-from", true),
            ("research:202612/b.md", "derives-from", false),
            ("research:202612/a.md#L10", "related", false),
        ] {
            for (tier, content) in
                plans_with_research(&link(reference, relation))
            {
                for mode in ["authoring", "launch", "archived"] {
                    let result =
                        plan_validate_with_mode(&content, tier, mode).unwrap();
                    let label = format!("{tier}/{mode}: {reference}");
                    if refused && mode == "authoring" {
                        assert!(!result.ok, "{label}");
                        assert_eq!(codes(&result), ["research-link-overlap"]);
                    } else {
                        assert!(result.diagnostics.is_empty(), "{label}");
                    }
                }
            }
        }
    }

    #[test]
    fn tale_and_epic_schema_offer_optional_research_with_a_valid_example() {
        for tier in ["tale", "epic"] {
            let schema = plan_frontmatter_schema(tier).unwrap();
            let field = schema.iter().find(|f| f.name == "research").unwrap();
            assert!(!field.required, "{tier}");
            assert_eq!(field.field_type, "list of 1-5 {ref, why} mappings");
            let research = format!("research: {}\n", field.example);
            let (_, content) = plans_with_research(&research)
                .into_iter()
                .find(|(candidate, _)| *candidate == tier)
                .unwrap();
            let result = plan_validate(&content, tier).unwrap();
            assert!(result.diagnostics.is_empty(), "{:?}", result.diagnostics);
            assert_eq!(result.plan.unwrap().research, [REPORT]);
        }
    }

    #[test]
    fn legend_schema_declares_required_research_phases_and_descriptions() {
        let legend = plan_frontmatter_schema("legend").unwrap();
        assert_eq!(legend[0].field_type, "tale | epic | legend");
        assert_eq!(legend[0].example, json!("legend"));

        let research = legend.iter().find(|f| f.name == "research").unwrap();
        assert!(research.required);
        assert_eq!(
            research.field_type,
            "non-empty string or list of 1-5 strings or {ref, why} mappings"
        );

        let phases = legend.iter().find(|f| f.name == "phases").unwrap();
        assert!(phases.required);
        assert!(phases.field_type.contains(">= 2 xlarge"));

        let phase_desc = legend
            .iter()
            .find(|f| f.name == "phases[].description")
            .unwrap();
        assert!(phase_desc.required);
        assert_eq!(phase_desc.field_type, "non-empty string");

        for expected in [
            "patch",
            "bug_id",
            "parent_bead",
            "model",
            "decisions",
            "links",
        ] {
            assert!(
                legend.iter().any(|f| f.name == expected),
                "missing {expected} in legend schema"
            );
        }
        assert!(legend.iter().all(|f| f.name != "size"));
        assert!(legend.iter().all(|f| f.name != "expect_commit"));

        // Minimal example derived from required top-level schema fields validates cleanly.
        let mut yaml = String::from("---\n");
        for field in &legend {
            if field.required
                && !field.name.contains("[]")
                && !field.name.contains('.')
            {
                let value = serde_yaml::to_string(&field.example).unwrap();
                let value = value.trim_start_matches("---\n").trim_end();
                if value.contains('\n') {
                    yaml.push_str(&format!("{}:\n", field.name));
                    for line in value.lines() {
                        yaml.push_str(&format!("  {line}\n"));
                    }
                } else {
                    yaml.push_str(&format!("{}: {value}\n", field.name));
                }
            }
        }
        yaml.push_str("---\n# Plan\nDescribe the program.\n");
        let validated = plan_validate(&yaml, "legend").unwrap();
        assert!(validated.ok, "{yaml}\n{:?}", validated.diagnostics);
        assert!(validated.diagnostics.is_empty());
    }

    #[test]
    fn legend_supports_decisions_and_multi_phase_metadata() {
        let content = valid_legend().replace(
            "research: research:202612/program_research.md\n",
            concat!(
                "research: research:202612/program_research.md\n",
                "model: claude/opus\n",
                "patch: legend_program\n",
                "bug_id: 99\n",
                "parent_bead: sase-10\n",
                "links:\n",
                "  - ref: research:202612/background.md\n",
                "    relation: derives-from\n",
                "    description: background design\n",
                "decisions:\n",
                "  locators:\n",
                "    ask: Accept repo paths?\n",
                "    default: true\n",
            ),
        );
        let res = plan_validate(&content, "legend").unwrap();
        assert!(res.ok, "{:?}", res.diagnostics);
        let plan = res.plan.unwrap();
        assert_eq!(plan.model.as_deref(), Some("claude/opus"));
        assert_eq!(plan.patch.as_deref(), Some("legend_program"));
        assert_eq!(plan.bug_id, Some(99));
        assert_eq!(plan.parent_bead.as_deref(), Some("sase-10"));
        assert_eq!(plan.decisions.len(), 1);
        assert_eq!(plan.decisions[0].id, "locators");
    }
}
