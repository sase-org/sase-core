# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.50.1](https://github.com/sase-org/sase-core/compare/v0.50.0...v0.50.1) - 2027-01-02

### Added

- *(config)* add the inherited layer and its approved list
- *(project-tree)* build the project tree and its problems
- *(status)* teach sase-core the CANCELED status and carry stop_reason
- *(queue)* add urgency levels and profiles
- *(bead)* add one log of a standing task's runs
- *(bead)* store causes and the verdicts of reviewed runs
- *(agent-scan)* carry a turn's role capacity to lists and fleet rows

## [0.50.0](https://github.com/sase-org/sase-core/compare/v0.49.0...v0.50.0) - 2027-01-01

### Added

- *(axe_chop)* [**breaking**] accept undecided job results
- *(queue)* parse role= on %queue and look it up for each turn
- *(queue)* round capacity shares up to a whole unit
- *(runner-capacity)* decide whether a running claim may grow
- *(directives)* parse %role and carry it through typed launch units

### Fixed

- *(bead)* let the latest launch decide a session's role

## [0.49.0](https://github.com/sase-org/sase-core/compare/v0.48.0...v0.49.0) - 2026-12-31

### Added

- *(beads)* add the contribution event and read it everywhere
- *(runner-capacity)* [**breaking**] resolve named roles and bound role budgets by machine capacity
- *(queue)* resolve fractional capacity against the live limit (sase-29i)
- *(agent-names)* cache parsed artifact and dismissed bundle fields
- *(bead)* track owner and follower roles in the change ledger
- *(agent-scan)* reconcile affected dismissals and guard full syncs against stale writes
- *(sase-block)* resolve swarm ownership and opt in to multi-agent analysis
- *(sase-block)* refuse undeclared macro swarms, %if::, and %proc

## [0.48.0](https://github.com/sase-org/sase-core/compare/v0.47.4...v0.48.0) - 2026-12-30

### Added

- *(plan)* accept research with a reason on every plan tier
- *(runner-capacity)* lift small launch budgets to weight and add role weight resolver
- *(memory-reads)* summarize target reads and return outgoing ones
- *(memory-reads)* carry and query the target of a memory read
- *(bead-takeover)* add pure bead takeover rule and Python binding
- *(artifact-link)* add the project identity record for renamed projects
- *(reboot)* verify unsaved holds and decide when a planned restart can proceed
- *(reboot)* require takeover or failed launch proof to settle continuations
- *(project-onboarding)* match configured projects and guard automatic adds
- *(bead)* enforce standing task and run lifecycles
- *(provider)* clear a disable only if it matches the reviewed record
- *(axe-chop)* validate standing job findings and decide run starts and verdicts
- *(hijack)* describe same-boot restart pauses in continuation prompts
- *(reboot)* preserve pending pauses in status and fleet projections
- *(machine-restart)* [**breaking**] bind continuation to a verified reboot hold
- *(provider-usage)* pace size alias choices against weekly allowances
- *(agent-hijack)* record whether a person or a restart holds a turn
- *(bead)* close the bead a run works on together with the run

### Fixed

- *(sase-block)* set the model only from macro bodies and settle refused launches

## [0.47.4](https://github.com/sase-org/sase-core/compare/v0.47.3...v0.47.4) - 2026-12-27

### Added

- *(auto-restart)* decide when a held handoff may start again

## [0.47.3](https://github.com/sase-org/sase-core/compare/v0.47.2...v0.47.3) - 2026-12-27

### Added

- *(machine-restart)* keep agents down while recovery is off
- *(agent-launch)* move the claim of one launch and append to its log
- *(machine-restart)* say who owns the claims of a cut-off agent
- *(machine-restart)* keep agents with the user across restarts
- *(machine-restart)* name the agents a record still owes
- *(task-type)* split headed section fields into parts
- *(machine-restart)* decide which agents come back after a restart

## [0.47.2](https://github.com/sase-org/sase-core/compare/v0.47.1...v0.47.2) - 2026-12-26

### Added

- *(bead)* move recovery records to a new project key
- *(task-type)* let a field be marked mutable

## [0.47.1](https://github.com/sase-org/sase-core/compare/v0.47.0...v0.47.1) - 2026-12-25

### Added

- *(bead)* decide which agents a canceled bead stops
- *(agent-archive)* decide group status and clan source member

## [0.47.0](https://github.com/sase-org/sase-core/compare/v0.46.14...v0.47.0) - 2026-12-23

### Added

- *(bead)* let a bead require an answer before a done close
- *(provider-usage)* [**breaking**] report burn in each usage stats bin
- *(bead)* record who made each change and report what is unread
- *(bead)* record what each agent session has seen of a bead
- *(approved-launch)* record submit progress and admit resumable reservations
- *(escalation)* report strand recovery status
- add task-type section role, quoted data, search, and mobile wire

## [0.46.14](https://github.com/sase-org/sase-core/compare/v0.46.13...v0.46.14) - 2026-12-21

### Added

- *(staged-handoff)* decide readopted monitor supersession
- *(agent-scan)* add content change cursor to artifact index
- *(git-object-sharing)* key disposable mirrors and decide LRU eviction
- *(git-object-sharing)* add clone admission and lender safety policy
- *(note-attachment)* classify mirror media and decide task import audiences
- *(editor)* add analyze_sase_block catalog resolver
- *(editor)* prioritize bead_id in Jinja assistance for SASE blocks
- *(macro-catalog)* validate and retain task_dispatch metadata

### Fixed

- *(git-object-sharing)* reject unsafe and conflicting store identities
- *(sase-core)* block scan payloads, call validation and override diagnostics
- *(agent-scan)* validate host completion evidence

## [0.46.13](https://github.com/sase-org/sase-core/compare/v0.46.12...v0.46.13) - 2026-12-19

### Added

- *(agent-scan)* classify host completion with pending gate kind
- *(beads)* support initial note attachments and trusted task-image imports

### Fixed

- *(snippets)* omit cursor offset on stopless snippet expansions
- *(core)* recognize live project workers and prove in-progress reservations

## [0.46.10](https://github.com/sase-org/sase-core/compare/v0.46.9...v0.46.10) - 2026-12-19

### Added

- *(snippets)* cut over Rust loaders and sase-macro-lsp onto snipstop-core
- *(snippets)* embed pinned snipstop-core engine
- *(core)* add relaunch_in_flight ownership to stranded-work and zombie-plan evaluators
- *(core)* add legend plan runtime policy and stats
- *(plan)* add PlanTier::Legend validation and plan discovery
- *(provider_usage)* add read-only usage stats reducer, provider run filter, and PyO3 bindings

## [0.46.9](https://github.com/sase-org/sase-core/compare/v0.46.8...v0.46.9) - 2026-12-17

### Added

- *(core)* support delegated parent close verdicts

## [0.46.8](https://github.com/sase-org/sase-core/compare/v0.46.7...v0.46.8) - 2026-12-16

### Added

- *(agent-scan)* add host completion verdict API
- *(bead)* expose active_blocker_ids through PyO3
- *(beads)* enforce return contract on status updates and evidence kinds
- *(beads)* add bead return record and close.require_evidence
- *(bead)* add approved-launch journal and evaluator

## [0.46.7](https://github.com/sase-org/sase-core/compare/v0.46.6...v0.46.7) - 2026-12-16

### Added

- *(bead)* add the epic re-arm reducer and epic_rearm_evaluate binding
- *(plan)* add expect_commit opt-out to phases, tales, bead wire, and work plans
- *(finalizer)* add commit-expectation projection and bindings

## [0.46.6](https://github.com/sase-org/sase-core/compare/v0.46.5...v0.46.6) - 2026-12-15

### Added

- *(completion)* add an Add mode to project and model accepts
- *(project-tag)* find and rewrite side-by-side project tag clusters

## [0.46.5](https://github.com/sase-org/sase-core/compare/v0.46.4...v0.46.5) - 2026-12-12

### Added

- *(finalizer)* add a bounded provenance id for config layers
- *(agent-launch)* let callers require settled same-plan waits
- *(note-attachment)* decide whether prompt captures may be published
- *(footprint)* report only features whose non-use is observable
- *(escalation-incident)* add incident transitions and strand eligibility
- *(capability-rung)* shared rung policy with typed floor decisions (fixes sase-1x3)

## [0.46.3](https://github.com/sase-org/sase-core/compare/v0.46.2...v0.46.3) - 2026-12-06

### Added

- *(agent-hijack)* add vacated successor kind returning to held

## [0.46.1](https://github.com/sase-org/sase-core/compare/v0.46.0...v0.46.1) - 2026-12-03

### Added

- *(project-stats)* report commit pace per output

### Fixed

- *(project-stats)* resolve exact local-day start at DST gaps

## [0.46.0](https://github.com/sase-org/sase-core/compare/v0.45.1...v0.46.0) - 2026-11-30

### Added

- *(inbox)* decide remote bead-gate inbox policy in core
- *(fleet-attention)* add bead identity and semantic context contract
- *(axe-error)* add pure decide_axe_error_digest_standing decider
- *(publication)* [**breaking**] add standing alert opening grace

### Other

- *(publication)* use current recovery schema fixtures

## [0.45.1](https://github.com/sase-org/sase-core/compare/v0.45.0...v0.45.1) - 2026-11-28

### Added

- *(bead)* add durable recovery activation and claim records
- *(bead)* add shared zombie plan detection

### Fixed

- *(staged-handoff)* ignore inactive failed-origin ownership

## [0.45.0](https://github.com/sase-org/sase-core/compare/v0.44.2...v0.45.0) - 2026-11-27

### Added

- *(question-copy)* add conservative text candidate detector
- *(questions)* add question copy contracts
- *(agent-scan)* reuse validated index payloads
- *(staged-handoff)* project held staged monitors as first-class state
- *(tool-run)* record unavailable admission bypasses in the ledger
- *(tool-run)* add host-wide named-tool admission
- *(agent-scan,notifications)* project gate failure and dismissal timestamps with shared resurface policy
- *(notifications)* store oversized payloads in sidecars
- *(notifications)* resurface reconciled rows when a named revision key changes
- *(artifact-link)* add prompt_prose origin to ArtifactLinkOriginWire
- *(publication)* add standing-alert decider with capped backoff
- *(bead)* project triage owner candidates from the read model
- *(publication)* raise cleanup timeout to 15s
- *(axe-error)* add volatile-token normalizer and signature grouping
- [**breaking**] bump disk-inventory wire to v2 with per-row size state
- *(notifications)* coalesce plus-one updates
- *(axe-chop)* add clan-scoped generation match and cancelled settlement
- *(agent-scan)* preserve monitor identity in compact rows
- *(finalizer)* add shared unscanned-writes coverage and repair policy
- *(audit-query)* query artifact-read audit logs
- *(axe-chop)* versioned crash-safe chop batch contract
- *(bead)* add member-targeted touch index query with streaming views fold
- *(audit-query)* add targeted memory audit query over JSONL
- *(artifact-file)* add targeted association query over JSONL index
- add compact agent-list wire contracts and PyO3 bindings
- add prompt command-substitution source policy
- *(agent-scan)* add bounded named lookup selection
- *(agent-scan)* select indexed session and clan generations
- *(agent-hijack)* add monitor-scope recovery preview rows
- *(agent-scan)* terminalize stale running index rows with lifecycle witnesses
- *(agent-archive)* project workflow_name column with name-or-workflow lookup
- *(agent-scan)* add read-only indexed artifact identity lookups
- *(agent-hijack)* add latch ledger policy and bindings
- *(agent-hijack)* add eligibility v2 wire, occupant selection, stop_blocked ledger
- *(agent-scan)* project process identity in scans
- *(continuation)* report fingerprint mismatch details
- *(config)* persist digest-pinned local command trust
- *(config)* add digest-pinned local-command trust contract and bindings

### Fixed

- *(agent-scan)* validate reusable full index payloads
- *(axe-chop)* refuse older kills of unrecorded clan generations
- *(axe-chop)* settle in-flight launches after cancellation
- *(agent-archive)* compile corpus against current store schema
- *(artifact-files)* support missing payloads in trash
- *(continuation)* report authored request byte limits

### Other

- *(bead)* add bead_stranded_snapshot slim projection

## [0.44.0](https://github.com/sase-org/sase-core/compare/v0.43.3...v0.44.0) - 2026-11-07

### Added

- [**breaking**] require complete protection observations for ACE-run trash purge
- *(agent-hijack)* return proven-undispatched recoveries to held
- *(bead)* thread opener actor through core open mutation
- *(publication)* add core rebase-conflict policy for agent publication
- *(agent-hijack)* add execution validation and confirmation contract
- *(agent-artifact-run-trash)* add journaled run quarantine
- *(sase-core)* anchor scanner rules, version blocks, add parked recheck
- *(agent-hijack)* add recovery identity, preview, and reconcile wires
- *(agent-hijack)* add escalation policy and continuation-prompt core with bindings
- *(core)* add instruction handoff readout classifier
- *(agent-hijack)* add core ledger and eligibility
- *(agent-prompts)* add Rust-owned agent prompt selection policy
- *(bead)* classify epic symbol freshness in Rust
- *(stranded-work)* retain held workspace as stranded unless live successor owns
- *(staged-handoff)* add bounded discovery and automatic recovery policy
- *(agent-run-state)* classify raw evidence and bound hood discovery
- *(workspace_retention)* classify stranded handoff claim settlement
- *(staged-recovery)* add Rust-owned recovery contracts and replay decisions

### Fixed

- *(release-steward)* [**breaking**] separate Master Gate jobs from PR merge checks
- *(sudo-runner)* restrict fixture lock to process spawn
- *(git-lock)* enforce effective budget in backoff and aged-lock decisions

### Other

- *(staged_handoff)* rustfmt recovery and validate re-exports

## [0.43.3](https://github.com/sase-org/sase-core/compare/v0.43.2...v0.43.3) - 2026-10-31

### Added

- *(editor)* parse and diagnose %wait target=session|turn
- *(wait_target)* add parse, effective-target, and NamedEnum vocabulary

## [0.43.2](https://github.com/sase-org/sase-core/compare/v0.43.1...v0.43.2) - 2026-10-30

### Added

- *(gate)* Rust-owned host preparation admission for workflow reviews
- *(agent-run-state)* add shared reconciliation policy and bindings
- *(staged-monitor)* add Rust-owned staged payload and ToolRun reservation contracts
- *(gate)* Rust-owned staged gate payload and workspace disposition

## [0.43.1](https://github.com/sase-org/sase-core/compare/v0.43.0...v0.43.1) - 2026-10-29

### Added

- *(vcs)* add rebase gate policy and bindings
- *(core-policy)* add handoff disposition and prepared-coverage predicates with bindings
- *(vcs)* add rebase gate policy bindings
- *(staged_handoff)* add staged-handoff wire contract and admission guards
- *(footprint)* add identity-free weekly export and replace-all import
- *(stats)* add query_macro_usage and accept config via
- *(artifact-link)* add collision partition and quarantine contracts
- *(footprint)* add lens engine, evidence states, and review decisions
- *(footprint)* add ledger, spool fold, catalog ingest, and status

### Fixed

- *(finalizer)* accept optional dirty commit payloads for carry
- *(clippy)* isolate env mutations behind a thread-local test guard
- *(artifact-link)* preserve earliest history across identical copies
- *(artifact-link)* preserve earliest history when later copy descends from competitor
- *(artifact-link)* order collision evidence deterministically
- *(tool_run)* bound SQLite store contention at the connection boundary

## [0.43.0](https://github.com/sase-org/sase-core/compare/v0.42.7...v0.43.0) - 2026-10-27

### Added

- [**breaking**] per-record capacity accounting in Rust snapshot
- *(publication-recovery)* add exact-key constraint to drain selection
- *(core)* add publication protection policy
- *(beads)* recover failed-run closes atomically

### Fixed

- *(beads)* recover every eligible failed-run close in one mutation

## [0.42.6](https://github.com/sase-org/sase-core/compare/v0.42.5...v0.42.6) - 2026-10-25

### Added

- *(question-round)* add pure question_round projection and project binding

## [0.42.5](https://github.com/sase-org/sase-core/compare/v0.42.4...v0.42.5) - 2026-10-24

### Added

- *(core)* classify stale publication requests for revision repair (sase-1nv.4)
- *(autonomy)* built-in profiles make every question wait for a human
- *(publication)* fulfill linked-scope rows when the page exists

## [0.42.3](https://github.com/sase-org/sase-core/compare/v0.42.2...v0.42.3) - 2026-10-23

### Added

- *(stranded-work)* add pure facts-to-verdicts reducer with PyO3 binding

## [0.42.2](https://github.com/sase-org/sase-core/compare/v0.42.1...v0.42.2) - 2026-10-23

### Added

- *(sudo)* fit oversized ledgers to the settlement JSON budget
- *(replay)* accept merge-base bytes in recovery policy
- *(vcs)* add stale-replay conflict and preservation policy
- *(vcs)* expose verified manifest repair policy
- *(publication-recovery)* add failure accounting and bounded drain selection
- *(artifact-links)* add partial projection receipts
- *(continuation)* refuse unsatisfiable and repeated conditional completion seals
- *(release_steward)* add typed release decision policy

### Fixed

- *(managed-tmp)* repair 0555 trees and exempt system-service sessions

## [0.42.1](https://github.com/sase-org/sase-core/compare/v0.42.0...v0.42.1) - 2026-10-19

### Added

- *(stats)* count committed source lines with tokei

## [0.42.0](https://github.com/sase-org/sase-core/compare/v0.41.0...v0.42.0) - 2026-10-18

### Added

- *(stats)* populate Code facet with identity-deduplicated snapshots

### Fixed

- [**breaking**] issue mobile pairing challenges only from the owner-local CLI

## [0.41.0](https://github.com/sase-org/sase-core/compare/v0.40.1...v0.41.0) - 2026-10-17

### Added

- *(project-stats)* aggregate Output and expose project_stats_query
- *(bead)* attach launch claims to beads closed before submission

### Fixed

- *(project-stats)* [**breaking**] distinguish unavailable counts from measured zeros

## [0.40.1](https://github.com/sase-org/sase-core/compare/v0.40.0...v0.40.1) - 2026-10-16

### Added

- *(clan-waves)* return key-based layout wire
- *(clan-waves)* project clan dependency waves

## [0.40.0](https://github.com/sase-org/sase-core/compare/v0.39.1...v0.40.0) - 2026-10-14

### Added

- *(instruction-manifest)* [**breaking**] add v2 delivery slots and fallback
- *(artifact_link)* add immutable inverted index and PyO3 handle
- *(agent-archive)* move dismissed-bundle archive index into sase_core store
- *(agent-scan)* add no-migrate index readers and alias bindings

### Fixed

- *(artifact-link)* preserve legacy coercion in native index

## [0.39.0](https://github.com/sase-org/sase-core/compare/v0.38.0...v0.39.0) - 2026-10-12

### Added

- *(project-onboarding)* preserve setup obligations during recovery
- *(plan)* [**breaking**] allow memory decisions to default true via corrects quotes
- *(project-onboarding)* derive ordered onboarding plans from facts
- *(project-onboarding)* classify candidates and evaluate creation forms

## [0.38.0](https://github.com/sase-org/sase-core/compare/v0.37.2...v0.38.0) - 2026-10-11

### Added

- *(plan)* validate machine-local project metadata
- *(git-lock)* add index-lock recovery policy domain
- *(archive)* keep compiled corpus in Rust and resolve child owners
- *(core)* expose session agent model summaries
- *(archive)* bind corpus compile, summary, rows, lookup, and count
- *(procs)* freeze observed command outcome at begin_proc_settlement
- *(notifications)* resolve telegram field in core rule matcher
- *(agent-archive)* add live status-bucket match with outcome derived from bucket
- *(autonomy)* [**breaking**] remove agent awareness text and binding
- *(macros)* retire legacy-xprompt opt-out; unconditional alias acceptance
- *(launch)* retire queue_capacity_budget opt-out; unconditional capacity budgets
- *(agent)* add agent auto-restart core modules and scan wire

### Fixed

- *(auto-restart)* tighten classifier origin, ledger times, and error routing

## [0.37.1](https://github.com/sase-org/sase-core/compare/v0.37.0...v0.37.1) - 2026-10-09

### Added

- *(autonomy)* core summary, sentences, mutation, and decision log
- *(autonomy)* add core record, compatibility profiles, and evaluate()
- *(tool-run)* add join_kind/join_id to live-glance wire with binding tests (sase-1ih.2)
- *(auto)* fail-closed %auto grammar classifier in sase-core
- *(plan)* repair decision warning, archive, unicode, fence, and sheet contracts
- *(plan)* add decision sheet, summary, and prompt-block backend
- *(sase-core)* add plan decision human quote matcher with PyO3 binding
- *(sase-core)* add plan decisions resolver payload/digest/resolve with PyO3 bindings
- *(plan)* validate plan decisions grammar with Archived mode and additive wire
- *(bead)* add indexed read-model query layer with Python bindings
- *(bead)* add seal-watch threshold probe and binding
- *(bead)* skip projection rewrite on event-store save; add referenced-artifact-ids query (sase-1h8.11)
- *(bead-read-model)* snapshot-plus-tail incremental refresh in sase-core
- *(bead)* add versioned SQLite read model with freshness token and parity harness
- *(bead)* one-replay core support for in-mutation resolution and target probing
- *(wait)* add pure wait_epic_follow reducer with Python binding (sase-1h7.4)
- *(wait)* mirror wait_for_epics_of in scan wires and editor grammar (sase-1h7.3)
- *(core)* bead board_snapshot with single-read list/ready/blocked
- *(bead-store)* add bead_store_fingerprint core binding with stat-only exact key
- *(instructions)* instruction manifest v1 wire schema, binding, and golden fixture (sase-1h3.2)

### Other

- *(wait)* expect the for_epic keyword in directive contract and LSP completion tests

## [0.37.0](https://github.com/sase-org/sase-core/compare/v0.36.6...v0.37.0) - 2026-10-06

### Added

- *(macros)* [**breaking**] emit canonical macro wires and snippet catalog schema 2
- *(macros)* flip remaining xprompt wire keys to macro spellings
- *(core)* load plugin input_type registries with resolution, catalog, and LSP wiring

### Fixed

- *(ci)* format plugin input type registry changes

## [0.36.6](https://github.com/sase-org/sase-core/compare/v0.36.5...v0.36.6) - 2026-10-05

### Added

- *(macros)* add builtin model and effort types with one routing classifier
- *(macros)* carry resolved choice metadata and shared candidates
- *(macros)* flip emitted wires to macro spellings, rename LSP crate
- add macro input-type catalog, resolver, and Python bindings
- *(editor)* continue existing macro argument lists

### Fixed

- *(macros)* make sase-core green after the contract flip

## [0.36.5](https://github.com/sase-org/sase-core/compare/v0.36.4...v0.36.5) - 2026-10-04

### Added

- *(agent-publication-recovery)* retry selection, page+SHA completion, and prompt status
- *(agent-session-manifest)* canonical file-set derivation and classification
- *(core)* add xprompt completion-spacer planner, binding, and LSP paren handling

## [0.36.4](https://github.com/sase-org/sase-core/compare/v0.36.3...v0.36.4) - 2026-10-03

### Added

- *(compat)* shared Rust config normalization contract
- *(memory-history)* add review state store with query and mark-reviewed
- *(core-expand)* add canonical macro sources and legacy loading policy

## [0.36.3](https://github.com/sase-org/sase-core/compare/v0.36.2...v0.36.3) - 2026-10-02

### Added

- *(core-expand)* rename runtime wires toward macros with pinned legacy output
- *(core-expand)* rename catalog and editor internals toward macros with pinned legacy output

## [0.36.2](https://github.com/sase-org/sase-core/compare/v0.36.1...v0.36.2) - 2026-10-01

### Added

- *(memory-history)* add cache-backed query layer with python bindings
- *(prose-diff)* add pure sase-core prose_diff module and Python binding
- *(tool-run)* implement core-stats report for sase-1dm.3
- *(notifications)* store generations, ack API, and lean unread index
- *(tool-run)* record per-run demand context, usage, and worker grants
- *(editor-completion)* add jinja completion bindings and tests
- *(prompt-prediction)* flag chop and job tribe origins as generated

## [0.36.1](https://github.com/sase-org/sase-core/compare/v0.36.0...v0.36.1) - 2026-09-30

### Added

- *(notifications)* lock-held field-scoped reconcile write plus empty raw_suffix matcher parity
- *(attachments)* core attachment audience policy and scanner
- *(tool-run)* add detached starter scope, monitor join, and sync wait budget
- *(agent-tab)* name the default tab from the local machine alias
- *(alternation)* shared scanner, binding, diagnostic, and LSP tokens
- *(tool-run)* add duration classes and inline-fit policy
- *(prompt-prediction)* add per-point novel coverage and precision to sweep wire
- *(note-attachment)* add attachment wire, reducer, mutation APIs, and policy
- *(core-binding)* add prompt_prediction binding module with tests
- *(note-attachment)* add core attachment grammar, names, and media classification
- *(prompt-stash)* append-only archive for every permanent stash removal

### Fixed

- *(prompt_prediction)* salvage unlanded core-correctness patch onto origin/master
- *(goals)* land G1 ledger correctness fixes for core-fixes phase

## [0.36.0](https://github.com/sase-org/sase-core/compare/v0.35.1...v0.36.0) - 2026-09-28

### Added

- *(goals)* add goal ledger, fast path, and terminal renderer backend
- *(goals)* make goal a first-class builtin artifact kind in sase-core (sase-1bu.6)
- *(goal)* add goal ledger I/O in sase-core with Python bindings (sase-1bu.2)
- *(tool-run)* add tool_run_detail projection with stage timeline and witness counts
- *(managed-tmp)* dead-launch backstop in Rust reaper wire (sase-1bf.3)
- *(tool-run)* add live glance, briefs, and node-summary projections
- *(managed-tmp-roots)* add Rust-owned registry with Py bindings (sase-1bf.1)
- *(core)* launch_scratch_liveness module with procfs probe bindings
- [**breaking**] rename shell contracts to turn across core wires
- *(agent-tab)* core tab model with directive, typed units, and Python bindings

## [0.35.1](https://github.com/sase-org/sase-core/compare/v0.35.0...v0.35.1) - 2026-09-27

### Added

- *(snippets)* add #{project} substitution helper, Plan variables, and LSP resolution
- *(finalizer)* implement core-run-view-model run_view module

## [0.35.0](https://github.com/sase-org/sase-core/compare/v0.34.73...v0.35.0) - 2026-09-27

### Added

- *(fleet)* settle exact mutate receipts, overlay fresh launches, retain killed rows
- *(prompt-stash)* transactional stash trash lifecycle in Rust core
- *(tool-run)* add versioned receipts opportunity report in Rust core
- *(beads)* persist and index the bead creation reason
- *(core)* alternation-aware model shortcut accept with protected branch targets
- *(tool-run)* add schema-1 receipt contract and durable store
- *(bead)* record close attribution and close facts in touch index
- *(core)* [**breaking**] canonicalize agent-session contracts
- *(queue)* resolve capacity multipliers at admission
- *(queue)* parse and format %queue <M>x capacity multipliers
- Rust queue contract accepts authored zero weight (sase-198.1)
- *(bead)* add note_index touch index with note preview (schema 2)
- *(triage)* pure classification, verdict, stage/settle, and failures aggregation
- *(triage)* durable failure items, extractors, normalization, and extract/record/show bindings
- *(cleanup)* add runner_is_live to cleanup target wire (schema 4->5)
- *(command-line)* CommandLineGrammar resolver and sase adapter
- *(procs)* command-line proc tag retention bucket in Rust store
- *(tool-run)* add reservation, claim, stop requests, and owner-aware settlement
- *(core)* additive agent-session rename for scan, runtime, lifecycle, runner, and stats wires
- *(core)* additive agent-session rename for identity, launch, holds, and editor surfaces
- *(provider-usage)* support per-provider minimum freshness floor in usage indicator projection
- [**breaking**] adaptive admission policy for provider usage
- *(core)* durable per-clan record store with scan overlay and bindings
- [**breaking**] reason-aware adaptive refresh-attempt policy for provider usage

### Fixed

- *(core)* restore target-position project-tag selection and LSP edits
- *(core)* race-free clan record cache and keep-8 no-op merges
- *(core)* project-tag core fixes for bead sase-16n.11.1

### Other

- *(fleet)* add catalog and binding terminal-flag coverage
- *(core)* rename proc-shell store, launch, and hold wires to named-proc vocabulary
- *(agent_scan)* rename session shell wires to session turn wires
- *(core)* sweep remaining agent-family spellings to agent session
- *(fleet)* rename family to agent session with session key acceptance

## [0.34.73](https://github.com/sase-org/sase-core/compare/v0.34.72...v0.34.73) - 2026-09-23

### Added

- *(core-tags)* add project_tag scan/resolve/expand/accept with catalog wire v5
- *(tool)* add tool_run observe core, reap wire types, and telemetry binding
- *(services)* sticky crash-loop, proc restart requests, fatal config layers
- *(fast-loop)* unify features via workspace-hack, add drift gate, just fast, true MSRV 1.89

### Other

- *(core)* agent guide, provider shims, module map, README

## [0.34.71](https://github.com/sase-org/sase-core/compare/v0.34.70...v0.34.71) - 2026-09-21

### Added

- *(provider-usage)* add agy usage normalizer and Gemini weekly anchor rule
- *(sase-core)* gate procfs process-identity token to Linux
- *(bead)* reduce event streams into an actor-keyed touch index

### Other

- *(sase_core_py)* split 35kloc lib.rs into domain module tree

## [0.34.70](https://github.com/sase-org/sase-core/compare/v0.34.69...v0.34.70) - 2026-09-20

### Added

- *(provider_usage)* normalize Muse subscription usage and classify its weekly window

## [0.34.65](https://github.com/sase-org/sase-core/compare/v0.34.64...v0.34.65) - 2026-09-19

### Added

- *(fleet)* share family-shell classifier and assemble catalog in core

## [0.34.63](https://github.com/sase-org/sase-core/compare/v0.34.62...v0.34.63) - 2026-09-19

### Added

- *(tool-run)* add ToolRun store, PyO3 bindings, and reserved tool kind

## [0.34.62](https://github.com/sase-org/sase-core/compare/v0.34.61...v0.34.62) - 2026-09-19

### Added

- *(hold)* walk every wait branch for hold deadlock reachability

## [0.34.61](https://github.com/sase-org/sase-core/compare/v0.34.60...v0.34.61) - 2026-09-19

### Added

- *(hold)* persist capture summaries and return prune evidence

## [0.34.60](https://github.com/sase-org/sase-core/compare/v0.34.59...v0.34.60) - 2026-09-19

### Added

- *(hold)* unify CLI and directive selector identity

## [0.34.59](https://github.com/sase-org/sase-core/compare/v0.34.58...v0.34.59) - 2026-09-19

### Fixed

- *(sudo)* relaunch the Python-hosted sudo runner through isolated module execution

### Fixed

- *(sudo)* relaunch the Python-hosted sudo runner through isolated module execution

## [0.34.58](https://github.com/sase-org/sase-core/compare/v0.34.57...v0.34.58) - 2026-09-19

### Added

- *(fleet)* expose owner-resolved presentation facts

## [0.34.57](https://github.com/sase-org/sase-core/compare/v0.34.56...v0.34.57) - 2026-09-18

### Added

- *(sudo)* retain optional remote handoff metadata on attempts

## [0.34.54](https://github.com/sase-org/sase-core/compare/v0.34.53...v0.34.54) - 2026-09-18

### Added

- *(sudo)* add completion authorization core contracts

## [0.34.53](https://github.com/sase-org/sase-core/compare/v0.34.52...v0.34.53) - 2026-09-18

### Added

- *(sudo)* preserve detached runner ownership and live output
- *(finalizer)* select remaining declared repos after repair
- *(bead)* add atomic bulk link-projection mutation

### Added

- *(bead)* expose bulk link-projection binding

## [0.34.52](https://github.com/sase-org/sase-core/compare/v0.34.51...v0.34.52) - 2026-09-18

### Added

- *(sudo)* add detached runner execution

## [0.34.51](https://github.com/sase-org/sase-core/compare/v0.34.50...v0.34.51) - 2026-09-18

### Fixed

- *(machine-setup)* make completed review terminal

## [0.34.50](https://github.com/sase-org/sase-core/compare/v0.34.49...v0.34.50) - 2026-09-18

### Added

- *(gate-decision)* complete policy evidence contract

## [0.34.49](https://github.com/sase-org/sase-core/compare/v0.34.48...v0.34.49) - 2026-09-17

### Fixed

- *(service)* scope service status stops by boot

## [0.34.48](https://github.com/sase-org/sase-core/compare/v0.34.47...v0.34.48) - 2026-09-17

### Added

- *(service)* add status snapshot wire

## [0.34.46](https://github.com/sase-org/sase-core/compare/v0.34.45...v0.34.46) - 2026-09-17

### Added

- *(service)* add restart and state core

## [0.34.45](https://github.com/sase-org/sase-core/compare/v0.34.44...v0.34.45) - 2026-09-17

### Added

- *(agent-publication)* add bounded batch planner

## [0.34.44](https://github.com/sase-org/sase-core/compare/v0.34.43...v0.34.44) - 2026-09-17

### Added

- *(service)* add service_config_compose composer and PyO3 binding

## [0.34.43](https://github.com/sase-org/sase-core/compare/v0.34.42...v0.34.43) - 2026-09-17

### Fixed

- canonicalize Claude Fable usage identity

## [0.34.42](https://github.com/sase-org/sase-core/compare/v0.34.41...v0.34.42) - 2026-09-17

### Added

- *(gate-decision)* add execution owner recovery policy

## [0.34.41](https://github.com/sase-org/sase-core/compare/v0.34.40...v0.34.41) - 2026-09-16

### Added

- *(agent-hold)* add launch armer core support
- *(procs)* add service proc wire metadata

## [0.34.40](https://github.com/sase-org/sase-core/compare/v0.34.39...v0.34.40) - 2026-09-16

### Fixed

- *(axe-chop)* canonicalize live job validation and target wording

## [0.34.39](https://github.com/sase-org/sase-core/compare/v0.34.38...v0.34.39) - 2026-09-16

### Added

- *(core)* add hold directive contracts

## [0.34.38](https://github.com/sase-org/sase-core/compare/v0.34.37...v0.34.38) - 2026-09-16

### Added

- *(agent)* expose proc hold admission facts
- *(gate-decision)* add decide_gate_lifecycle classifier

## [0.34.37](https://github.com/sase-org/sase-core/compare/v0.34.36...v0.34.37) - 2026-09-16

### Added

- *(runner-capacity)* apply agent hold barriers

## [0.34.36](https://github.com/sase-org/sase-core/compare/v0.34.35...v0.34.36) - 2026-09-16

### Added

- *(agent-tribes)* add context-aware identity resolution
- *(axe)* add public status projection
- *(agent-tribes)* add job alias core bindings
- *(config)* share axe config normalization
- *(agent-hold)* add durable hold store
- add xprompt argument span grammar
- *(agent-launch)* add static conditional segment filtering
- plan double-colon argument edits
- *(machine-setup)* add machine init review policy
- *(disk)* add inventory classification contract

### Fixed

- *(editor)* preserve open argument spans
- *(core)* enforce cleanup safety contracts

## [0.34.35](https://github.com/sase-org/sase-core/compare/v0.34.34...v0.34.35) - 2026-09-15

### Added

- *(bead)* add target routing policy

## [0.34.34](https://github.com/sase-org/sase-core/compare/v0.34.33...v0.34.34) - 2026-09-15

### Added

- *(xprompt)* expose skill definition resolution

## [0.34.33](https://github.com/sase-org/sase-core/compare/v0.34.32...v0.34.33) - 2026-09-15

### Fixed

- *(procs)* fail closed on incomplete runtime stores

## [0.34.30](https://github.com/sase-org/sase-core/compare/v0.34.29...v0.34.30) - 2026-09-15

### Fixed

- *(artifact-ref)* reject home source paths

## [0.34.28](https://github.com/sase-org/sase-core/compare/v0.34.27...v0.34.28) - 2026-09-14

### Fixed

- *(agent-cleanup)* add forced reuse stop barrier

## [0.34.27](https://github.com/sase-org/sase-core/compare/v0.34.26...v0.34.27) - 2026-09-14

### Added

- *(sudo)* add reviewed sudo runner contracts
- *(managed-tmp)* lower pressure age under low space
- *(core)* plan git object sharing rewrites
- Complete protected run retention and empty-shard cleanup (sase-zw.8.3)
- *(procs)* add runtime retention owner
- *(editor)* support argument colon on-type edits

## [0.34.26](https://github.com/sase-org/sase-core/compare/v0.34.25...v0.34.26) - 2026-09-14

### Added

- *(fleet)* publish queue capacity in summaries
- *(gate_decision)* add durable decision-acceptance policy and binding

## [0.34.25](https://github.com/sase-org/sase-core/compare/v0.34.24...v0.34.25) - 2026-09-14

### Added

- *(fleet)* publish remote renderer parity fields
- *(agent_scan)* add core index module and Python bindings for gate-shell lookup
- *(continuation)* plan ancestry retention and resume-adoption decisions
- *(artifact-ref)* add the one link-location grammar
- *(agent-scan)* preserve canonical queue capacity through scan and editor
- Finish safe disk-pressure reaping in the Rust core (sase-zn.9.2)

### Added

- Expose `artifact_ref_split_link_location` and
  `artifact_ref_link_location_wire_schema_version`.

- Expose flag-aware `directive_contract` and
  `normalize_persisted_queue_capacity` for queue capacity budget resume.

## [0.34.22](https://github.com/sase-org/sase-core/compare/v0.34.21...v0.34.22) - 2026-09-12

### Added

- make queue capacity an admission budget

## [0.34.21](https://github.com/sase-org/sase-core/compare/v0.34.20...v0.34.21) - 2026-09-12

### Added

- *(retryability)* classify git and gh failures

## [0.34.20](https://github.com/sase-org/sase-core/compare/v0.34.19...v0.34.20) - 2026-09-12

### Fixed

- Enforce soft-disable policy throughout pooled model launches

### Added

- *(provider-priority)* expose pool eligibility and reservation policy bindings

## [0.34.19](https://github.com/sase-org/sase-core/compare/v0.34.18...v0.34.19) - 2026-09-12

### Added

- Shared bead decision contract (sase-zq.1)

### Added

- *(bead-action)* expose close/keep policy and assigned-bead finalizer bindings

## [0.34.18](https://github.com/sase-org/sase-core/compare/v0.34.17...v0.34.18) - 2026-09-12

### Added

- *(continuation)* add ordinary delivery reservation transitions

## [0.34.17](https://github.com/sase-org/sase-core/compare/v0.34.16...v0.34.17) - 2026-09-12

### Added

- *(continuation)* freeze validated monitor outcome policies

## [0.34.14](https://github.com/sase-org/sase-core/compare/v0.34.13...v0.34.14) - 2026-09-11

### Added

- *(agent-scan)* set-based dismissed-family reconcile and diff replace

## [0.34.13](https://github.com/sase-org/sase-core/compare/v0.34.12...v0.34.13) - 2026-09-11

### Added

- *(continuation)* evaluate and consume host completion intents

## [0.34.12](https://github.com/sase-org/sase-core/compare/v0.34.11...v0.34.12) - 2026-09-11

### Added

- *(queue)* replace runners with weighted-load capacity contract

## [0.34.11](https://github.com/sase-org/sase-core/compare/v0.34.10...v0.34.11) - 2026-09-11

### Added

- *(continuation)* add conditional completion seal and bind contracts

## [0.34.10](https://github.com/sase-org/sase-core/compare/v0.34.9...v0.34.10) - 2026-09-11

### Fixed

- *(provider-usage)* treat omitted Grok included-usage as zero after reset

### Fixed

- *(provider-usage)* treat omitted Grok included-usage as zero after reset

## [0.34.8](https://github.com/sase-org/sase-core/compare/v0.34.7...v0.34.8) - 2026-09-11

### Added

- *(gate-followup)* classify settled coder-handoff recovery

### Added

- *(gate-followup)* expose settled gate coder-handoff recovery decisions

## [0.34.7](https://github.com/sase-org/sase-core/compare/v0.34.6...v0.34.7) - 2026-09-11

### Fixed

- *(agent-launch)* preserve per-unit workspace refs and remote dispatch through typed admission

## [0.34.6](https://github.com/sase-org/sase-core/compare/v0.34.5...v0.34.6) - 2026-09-11

### Added

- *(continuation)* validate launch requester continuations

## [0.34.5](https://github.com/sase-org/sase-core/compare/v0.34.4...v0.34.5) - 2026-09-11

### Fixed

- add sidecar publication policy

## [0.34.3](https://github.com/sase-org/sase-core/compare/v0.34.2...v0.34.3) - 2026-09-11

### Added

- Define the Rust continuation and result contracts (sase-zl.2)

## [0.34.0](https://github.com/sase-org/sase-core/compare/v0.33.0...v0.34.0) - 2026-09-11

### Added

- *(agent-scan)* add runner_claim_owner_key wire field and lineage lookup
- *(artifact-links)* add publication ownership receipts
- *(beads)* project artifact links by edge receipt
- *(artifact-links)* add cutover recovery policy
- *(fleet)* add catalog snapshot history

### Fixed

- *(runner-capacity)* repair weighted claim lineage
- *(artifact-links)* expose stable producer identity helpers
- *(agent-scan)* backfill dismissed family identities

### Other

- release recovery: v0.33.0 was tagged from a tree whose `sase_gateway` workspace dependency had no `version` field, so release-plz could not repackage its own release baseline and every run after it failed. This version was set manually (`manual-version`) to move past that tag.

## [0.33.0](https://github.com/sase-org/sase-core/compare/v0.32.61...v0.33.0) - 2026-09-10

### Added

- add usage indicator policy projection
- *(core)* land native PatchWire parser and shared-format conversion contracts
- *(core)* add weighted queue capacity contracts
- *(agent-launch)* add predecessor wait binding
- *(editor)* [**breaking**] use equals model shortcuts

## [0.32.61](https://github.com/sase-org/sase-core/compare/v0.32.60...v0.32.61) - 2026-09-09

### Added

- *(fleet)* add pending attention inventory contract
- *(fleet)* normalize federation read envelopes
- *(core)* add model completion support
- *(beads)* support link operation ids

## [0.32.60](https://github.com/sase-org/sase-core/compare/v0.32.59...v0.32.60) - 2026-09-09

### Added

- *(feature-flags)* reconcile saved flag state

## [0.32.59](https://github.com/sase-org/sase-core/compare/v0.32.58...v0.32.59) - 2026-09-09

### Added

- *(provider-usage)* expose collector health

## [0.32.58](https://github.com/sase-org/sase-core/compare/v0.32.57...v0.32.58) - 2026-09-09

### Added

- *(artifact-links)* merge link indexes

## [0.32.57](https://github.com/sase-org/sase-core/compare/v0.32.56...v0.32.57) - 2026-09-09

### Fixed

- *(editor)* reject unsafe model shortcut values

## [0.32.56](https://github.com/sase-org/sase-core/compare/v0.32.55...v0.32.56) - 2026-09-09

### Added

- add artifact link event contract

## [0.32.55](https://github.com/sase-org/sase-core/compare/v0.32.54...v0.32.55) - 2026-09-09

### Added

- *(editor)* add explicit model shortcut LSP support

## [0.32.54](https://github.com/sase-org/sase-core/compare/v0.32.53...v0.32.54) - 2026-09-09

### Added

- *(editor)* share the star model-alias shortcut contract with the xprompt LSP

### Fixed

- *(core)* authenticate pending checkpoint recovery

## [0.32.53](https://github.com/sase-org/sase-core/compare/v0.32.52...v0.32.53) - 2026-09-09

### Added

- *(core)* decide pending commit checkpoint recovery

## [0.32.52](https://github.com/sase-org/sase-core/compare/v0.32.51...v0.32.52) - 2026-09-09

### Other

- *(xprompt)* make queue directive unconditional

## [0.32.51](https://github.com/sase-org/sase-core/compare/v0.32.50...v0.32.51) - 2026-09-09

### Added

- *(core)* derive followed-batch singleton-to-family follow promotions
- *(core)* add Tailnet discovery and enrollment reconciliation policy

### Added

- *(core)* expose classify_tailnet_discovery, classify_tailnet_health, and reconcile_machine_enrollments
- *(core)* expose fleet_followed_batch_family_promotions

## [0.32.50](https://github.com/sase-org/sase-core/compare/v0.32.49...v0.32.50) - 2026-09-09

### Added

- *(core)* add shared %queue/%q contract behind queue_directive flag

## [0.32.48](https://github.com/sase-org/sase-core/compare/v0.32.47...v0.32.48) - 2026-09-08

### Added

- *(core)* add artifact_link_eligibility policy module
- *(core)* decide managed origin reconciliation

## [0.32.47](https://github.com/sase-org/sase-core/compare/v0.32.46...v0.32.47) - 2026-09-08

### Added

- *(artifact-link)* add publication retry policy

## [0.32.46](https://github.com/sase-org/sase-core/compare/v0.32.45...v0.32.46) - 2026-09-08

### Added

- *(gateway)* expose fleet setup surface

## [0.32.45](https://github.com/sase-org/sase-core/compare/v0.32.44...v0.32.45) - 2026-09-08

### Added

- *(editor)* add model alias shortcut contract

## [0.32.44](https://github.com/sase-org/sase-core/compare/v0.32.43...v0.32.44) - 2026-09-08

### Added

- *(provider-usage)* add refresh admission, due, and backoff

## [0.32.43](https://github.com/sase-org/sase-core/compare/v0.32.42...v0.32.43) - 2026-09-08

### Added

- Persist observations and fence stale writers (sase-y5.2)

## [0.32.42](https://github.com/sase-org/sase-core/compare/v0.32.41...v0.32.42) - 2026-09-08

### Fixed

- *(artifact-ref)* require proved owner provenance for source-directory hits

### Fixed

- *(artifact-ref)* require proved owner provenance before source-directory hits

## [0.32.41](https://github.com/sase-org/sase-core/compare/v0.32.40...v0.32.41) - 2026-09-08

### Fixed

- *(artifact-ref)* make document source resolution repository-owned

## [0.32.40](https://github.com/sase-org/sase-core/compare/v0.32.39...v0.32.40) - 2026-09-07

### Added

- *(artifact-ref)* resolve document-owned source paths by repository identity

## [0.32.39](https://github.com/sase-org/sase-core/compare/v0.32.38...v0.32.39) - 2026-09-07

### Added

- *(notifications)* add plus-one entries, dedup key, and create-or-plus-one upsert

### Added

- *(notifications)* export plus-one append and upsert bindings

## [0.32.38](https://github.com/sase-org/sase-core/compare/v0.32.37...v0.32.38) - 2026-09-07

### Added

- *(provider-usage)* add observation and public read contracts
- Move Telegram to the shared pending-action API (sase-x7.4)

### Added

- *(provider-usage)* export observation validation and public snapshot projection

## [0.32.37](https://github.com/sase-org/sase-core/compare/v0.32.36...v0.32.37) - 2026-09-07

### Added

- *(source-language)* add pager language policy and wire API
- *(fleet)* add attention contract, gateway routes, and federation ops

## [0.32.36](https://github.com/sase-org/sase-core/compare/v0.32.35...v0.32.36) - 2026-09-07

### Added

- *(fleet)* add journaled mutation contract and mutate gateway

## [0.32.35](https://github.com/sase-org/sase-core/compare/v0.32.34...v0.32.35) - 2026-09-07

### Added

- *(fleet)* add remote launch dispatch contract

## [0.32.34](https://github.com/sase-org/sase-core/compare/v0.32.33...v0.32.34) - 2026-09-07

### Added

- *(axe)* normalize chop subprocess diagnostics

## [0.32.33](https://github.com/sase-org/sase-core/compare/v0.32.32...v0.32.33) - 2026-09-07

### Added

- *(agent-ownership)* add batch ownership planner

## [0.32.32](https://github.com/sase-org/sase-core/compare/v0.32.31...v0.32.32) - 2026-09-07

### Added

- *(gateway)* add local federation worker

## [0.32.30](https://github.com/sase-org/sase-core/compare/v0.32.29...v0.32.30) - 2026-09-06

### Added

- *(fleet)* add follow reconciliation contracts

## [0.32.28](https://github.com/sase-org/sase-core/compare/v0.32.27...v0.32.28) - 2026-09-06

### Added

- *(fleet)* add portable identity contracts

## [0.32.27](https://github.com/sase-org/sase-core/compare/v0.32.26...v0.32.27) - 2026-09-06

### Added

- *(provider)* add provider priority core policy

## [0.32.26](https://github.com/sase-org/sase-core/compare/v0.32.25...v0.32.26) - 2026-09-06

### Added

- *(core)* add bounded text tail primitive

## [0.32.25](https://github.com/sase-org/sase-core/compare/v0.32.24...v0.32.25) - 2026-09-06

### Added

- *(migration)* add offline migration wire contract
- *(artifact-file)* add batched exact-producer artifact-context query

### Added

- *(migration)* bind the temporary offline migration kit contract helpers

## [0.32.24](https://github.com/sase-org/sase-core/compare/v0.32.23...v0.32.24) - 2026-09-05

### Added

- *(prompt)* add prompt archive inventory

## [0.32.23](https://github.com/sase-org/sase-core/compare/v0.32.22...v0.32.23) - 2026-09-05

### Other

- *(agent-identity)* remove legacy import bindings

## [0.32.19](https://github.com/sase-org/sase-core/compare/v0.32.18...v0.32.19) - 2026-09-04

### Added

- *(agent-archive)* validate archive capabilities

## [0.32.18](https://github.com/sase-org/sase-core/compare/v0.32.17...v0.32.18) - 2026-09-04

### Added

- *(agent)* add typed owner identity core APIs

## [0.32.17](https://github.com/sase-org/sase-core/compare/v0.32.16...v0.32.17) - 2026-09-03

### Added

- nonical ref to row resolution rules in sase-core (sase-w3.1)

## [0.32.11](https://github.com/sase-org/sase-core/compare/v0.32.10...v0.32.11) - 2026-08-27

### Added

- *(agent-scan)* project list-shaped artifact records

## [0.32.10](https://github.com/sase-org/sase-core/compare/v0.32.9...v0.32.10) - 2026-08-27

### Added

- *(agent-scan)* add read-only index opens and a VACUUM binding

### Other

- *(agent-scan)* marshal artifact index directly to Python

## [0.32.6](https://github.com/sase-org/sase-core/compare/v0.32.5...v0.32.6) - 2026-08-26

### Added

- *(bead-links)* track link direction and uses count in bead-owned link events

## [0.32.4](https://github.com/sase-org/sase-core/compare/v0.32.3...v0.32.4) - 2026-08-25

### Added

- *(bead)* add NoteEdited/NoteRemoved events and note edit/remove mutations

## [0.32.0](https://github.com/sase-org/sase-core/compare/v0.31.14...v0.32.0) - 2026-08-24

### Added

- *(bead)* [**breaking**] store notes as structured records

## [0.31.13](https://github.com/sase-org/sase-core/compare/v0.31.12...v0.31.13) - 2026-08-24

### Added

- *(agent-launch)* add base_env to proc runtime wire contract

## [0.31.12](https://github.com/sase-org/sase-core/compare/v0.31.11...v0.31.12) - 2026-08-24

### Added

- *(finalizer)* add typed deferral reason and non-failing Deferred status

## [0.31.10](https://github.com/sase-org/sase-core/compare/v0.31.9...v0.31.10) - 2026-08-24

### Added

- *(agent-launch)* preserve grouped identity on typed AgentUnitWire

### Fixed

- *(agent-launch)* preserve `%id` grouping keywords and `%clan` through typed planning

## [0.31.8](https://github.com/sase-org/sase-core/compare/v0.31.7...v0.31.8) - 2026-08-23

### Added

- *(vcs)* classify commit types

## [0.31.5](https://github.com/sase-org/sase-core/compare/v0.31.4...v0.31.5) - 2026-08-23

### Added

- *(agent-launch)* add native %proc dispatch helpers

### Fixed

- Clippy error

### Added

- bind `prepare_proc_script`, proc cwd/duration/shell-name validators, and
  `xprompt_proc_origin` for stand-alone `%proc` dispatch

## [0.31.4](https://github.com/sase-org/sase-core/compare/v0.31.3...v0.31.4) - 2026-08-22

### Added

- *(agent-launch)* add sandboxed %if condition evaluator

## [0.31.3](https://github.com/sase-org/sase-core/compare/v0.31.2...v0.31.3) - 2026-08-22

### Added

- *(editor)* expose directive recipe authoring contract
- *(agent-launch)* plan durable admission journal actions
- *(agent-launch)* plan typed launch units
- *(editor)* add CodeValue, fence scanner, and gated if/proc

### Added

- bind `fenced_block_ranges`, `fenced_block_details`,
  `scan_directive_owned_fences`, and `code_value_wire_schema_version`

## [0.29.13](https://github.com/sase-org/sase-core/compare/v0.29.12...v0.29.13) - 2026-08-22

### Added

- *(bead)* return provenance-bearing artifact-link rows from one detail read

## [0.29.9](https://github.com/sase-org/sase-core/compare/v0.29.8...v0.29.9) - 2026-08-21

### Added

- *(finalizer)* validate and authenticate resolved plan digests

### Added

- bind `validate_finalizer_plan` and `authenticate_finalizer_plan` for sealed-plan integrity

## [0.29.6](https://github.com/sase-org/sase-core/compare/v0.29.5...v0.29.6) - 2026-08-21

### Added

- *(core)* add versioned feature-flag preference store
- *(completion)* share model filtering with bindings and LSP
- *(finalizer)* add shared finalizer protocol
- *(task_type)* add optional create_refusal on catalog wire
- *(editor)* add canonical xprompt directive completion contract

### Fixed

- repair core storage identity contracts

### Added

- bind `feature_flag_state_get` and `feature_flag_state_set` for the machine-local
  feature-flag preference store
- bind `directive_contract`, `directive_completion_context`, and
  `directive_completion_candidates` for ACE/LSP parity

## [0.29.5](https://github.com/sase-org/sase-core/compare/v0.29.4...v0.29.5) - 2026-08-20

### Added

- *(bead)* add bead_add_link and bead_remove_link mutations

### Fixed

- *(bead)* allow clippy::too_many_arguments on bead_add_link

## [0.29.4](https://github.com/sase-org/sase-core/compare/v0.29.3...v0.29.4) - 2026-08-20

### Added

- *(snippet_catalog)* add trigger validation, call graph, and diagnostics

### Added

- bind snippet trigger validation plus call-graph and diagnostic fields on `compose_snippet_catalog`

## [0.29.3](https://github.com/sase-org/sase-core/compare/v0.29.2...v0.29.3) - 2026-08-20

### Added

- *(artifact_link)* add link-row types, managed tables, and bead events

### Added

- bind artifact-link row, relation, Links-block, companion-path, and frontmatter-inlet helpers

## [0.29.1](https://github.com/sase-org/sase-core/compare/v0.29.0...v0.29.1) - 2026-08-19

### Added

- *(provider_disable)* add hard/soft mode to the disable wire

## [0.29.0](https://github.com/sase-org/sase-core/compare/v0.28.0...v0.29.0) - 2026-08-19

### Added

- *(bead)* [**breaking**] delete the flag issue type
- *(agent_launch)* add pure workspace-occupant conflict decision
- *(task_type)* drop flag from reserved task-type slugs

### Fixed

- *(agent_stats)* count family shells in historical runner occupancy

### Removed

- *(bead)* [**breaking**] drop `BeadFlagWire` create/update bindings with the flag issue type

### Added

- bind `bead_needs_drop_flag_type_migration`, `bead_drop_flag_type_migration_sql`, and `bead_prune_removed_flag_event_streams`

### Fixed

- *(stats)* count monitor and post-handoff family shells in historical runner occupancy

## [0.28.0](https://github.com/sase-org/sase-core/compare/v0.27.20...v0.28.0) - 2026-08-18

### Added

- *(bead)* [**breaking**] require an explicit task type on new task creation

### Changed

- *(bead)* new task issue creation now requires an explicit task type

## [0.27.20](https://github.com/sase-org/sase-core/compare/v0.27.19...v0.27.20) - 2026-08-18

### Added

- *(task_type)* add spec validation, digest, and body rendering

## [0.27.19](https://github.com/sase-org/sase-core/compare/v0.27.18...v0.27.19) - 2026-08-17

### Added

- *(bead)* add optional task_type to the issue wire and store

## [0.27.18](https://github.com/sase-org/sase-core/compare/v0.27.17...v0.27.18) - 2026-08-17

### Fixed

- *(agent_stats)* correct commit, spec, runner, and xprompt counters

## [0.27.15](https://github.com/sase-org/sase-core/compare/v0.27.14...v0.27.15) - 2026-08-16

### Added

- *(provider_disable)* add atomic first-writer disable

### Added

- *(provider_disable)* bind atomic first-writer set outcomes

## [0.27.14](https://github.com/sase-org/sase-core/compare/v0.27.13...v0.27.14) - 2026-08-16

### Added

- *(bead)* add flag issue type and BeadFlagWire

## [0.27.13](https://github.com/sase-org/sase-core/compare/v0.27.12...v0.27.13) - 2026-08-16

### Added

- *(agent_scan)* project alias trails and query bounded alias history

### Added

- bind `bead_needs_flag_type_migration` and `bead_flag_type_migration_sql`
- bind `query_agent_alias_history` for schema-22 alias history

## [0.27.10](https://github.com/sase-org/sase-core/compare/v0.27.9...v0.27.10) - 2026-08-16

### Added

- add perf log aggregation query

## [0.27.9](https://github.com/sase-org/sase-core/compare/v0.27.8...v0.27.9) - 2026-08-15

### Added

- parse and resolve output-variable selectors

## [0.27.8](https://github.com/sase-org/sase-core/compare/v0.27.7...v0.27.8) - 2026-08-15

### Added

- index agent output variable history

## [0.27.7](https://github.com/sase-org/sase-core/compare/v0.27.6...v0.27.7) - 2026-08-15

### Added

- *(model_route)* add shared size and epic-land routing primitives

### Added

- *(model_route)* bind size-alias and epic-land model routing primitives

## [0.27.4](https://github.com/sase-org/sase-core/compare/v0.27.3...v0.27.4) - 2026-08-15

### Added

- *(query)* parameterize the Rust query engine by compiled profile

### Added

- *(query)* expose profile-aware parse, compile, and generic corpus bindings

## [0.27.3](https://github.com/sase-org/sase-core/compare/v0.27.2...v0.27.3) - 2026-08-15

### Added

- *(procs)* add proc-shell lifecycle operations

## [0.27.0](https://github.com/sase-org/sase-core/compare/v0.26.11...v0.27.0) - 2026-08-13

### Added

- *(core)* [**breaking**] rename background task core to procs

## [0.26.9](https://github.com/sase-org/sase-core/compare/v0.26.8...v0.26.9) - 2026-08-13

### Added

- canonicalize plan references with plan prefix

## [0.26.8](https://github.com/sase-org/sase-core/compare/v0.26.7...v0.26.8) - 2026-08-13

### Added

- *(artifact-ref)* require icon field in provider ref spec wire

## [0.26.6](https://github.com/sase-org/sase-core/compare/v0.26.5...v0.26.6) - 2026-08-12

### Added

- *(axe-chop)* add the agent_runners inhibit_if guard provider

## [0.26.4](https://github.com/sase-org/sase-core/compare/v0.26.3...v0.26.4) - 2026-08-12

### Fixed

- *(axe_overrun)* validate started_at unconditionally and align per-run ratios

## [0.26.3](https://github.com/sase-org/sase-core/compare/v0.26.2...v0.26.3) - 2026-08-12

### Added

- *(axe_overrun)* add chop-overrun classifier with PyO3 bindings

## [0.26.2](https://github.com/sase-org/sase-core/compare/v0.26.1...v0.26.2) - 2026-08-12

### Added

- render prompt artifact links as references

## [0.26.1](https://github.com/sase-org/sase-core/compare/v0.26.0...v0.26.1) - 2026-08-12

### Added

- add CI-parity verification gate

## [0.26.0](https://github.com/sase-org/sase-core/compare/v0.25.0...v0.26.0) - 2026-08-12

### Added

- resolve file artifact refs in core

### Fixed

- restore green CI on sase-core

## [0.25.0](https://github.com/sase-org/sase-core/compare/v0.24.6...v0.25.0) - 2026-08-11

### Added

- *(artifact-ref)* [**breaking**] add ref contract wire types, quoted arguments, link allocator, and Referenced By block

## [0.24.6](https://github.com/sase-org/sase-core/compare/v0.24.5...v0.24.6) - 2026-08-11

### Added

- *(vcs-log)* distinguish stitch and auto commit origins

## [0.24.5](https://github.com/sase-org/sase-core/compare/v0.24.4...v0.24.5) - 2026-08-11

### Added

- *(vcs-log)* classify commit origins

## [0.24.4](https://github.com/sase-org/sase-core/compare/v0.24.3...v0.24.4) - 2026-08-11

### Added

- *(beads)* add external ref identity field

## [0.24.0](https://github.com/sase-org/sase-core/compare/v0.23.1...v0.24.0) - 2026-08-10

### Fixed

- *(core-py)* allow plus-one binding signature
- *(bead)* avoid stale plus-one reopens after close

## [0.23.0](https://github.com/sase-org/sase-core/compare/v0.22.0...v0.23.0) - 2026-08-09

### Added

- [**breaking**] require tale size in core plan validation

### Added

- *(plan)* [**breaking**] expose tale `size` validation and normalized plan size on the Python wire

## [0.22.0](https://github.com/sase-org/sase-core/compare/v0.21.3...v0.22.0) - 2026-08-09

### Added

- *(vcs-log)* add parent ids and merge summaries

### Other

- expose extension-module feature for PyO3 crate
- *(glossary)* document plural alias release note

## [0.21.2](https://github.com/sase-org/sase-core/compare/v0.21.1...v0.21.2) - 2026-08-09

### Added

- *(bead)* add regex search support
- *(glossary)* derive plural aliases for matching

## [0.21.1](https://github.com/sase-org/sase-core/compare/v0.21.0...v0.21.1) - 2026-08-09

### Added

- *(core)* add glossary catalog domain

### Other

- *(core)* use patch terminology across core docs and internals

## [0.21.0](https://github.com/sase-org/sase-core/compare/v0.20.1...v0.21.0) - 2026-08-08

### Added

- *(core)* [**breaking**] add reference artifact contract
- *(core)* add Patch and stitch wire contract
- [**breaking**] use singular skill xprompt references

## [0.20.1](https://github.com/sase-org/sase-core/compare/v0.20.0...v0.20.1) - 2026-08-08

### Added

- *(xprompt)* load memory notes as invokable memory xprompts

## [0.20.0](https://github.com/sase-org/sase-core/compare/v0.19.3...v0.20.0) - 2026-08-08

### Added

- *(skills)* [**breaking**] define the canonical skill layout and editor contract

## [0.19.1](https://github.com/sase-org/sase-core/compare/v0.19.0...v0.19.1) - 2026-08-07

### Fixed

- *(core-py)* bind the extension module explicitly in the package init ([#89](https://github.com/sase-org/sase-core/pull/89))

## [0.19.0](https://github.com/sase-org/sase-core/compare/v0.18.5...v0.19.0) - 2026-08-07

### Fixed

- *(bead)* [**breaking**] stop a close from bricking a snoozed bead's store

## [0.18.5](https://github.com/sase-org/sase-core/compare/v0.18.4...v0.18.5) - 2026-08-07

### Added

- *(bead)* add the snoozed task-bead status with two wake conditions
- *(notifications)* make tab ownership a single-valued core rule

## [0.18.1](https://github.com/sase-org/sase-core/compare/v0.18.0...v0.18.1) - 2026-08-05

### Fixed

- *(bead)* relocate duplicate bead ids instead of failing the merge

## [0.18.0](https://github.com/sase-org/sase-core/compare/v0.17.16...v0.18.0) - 2026-08-03

### Added

- [**breaking**] remove prompt xprompt core bindings

## [0.17.16](https://github.com/sase-org/sase-core/compare/v0.17.15...v0.17.16) - 2026-08-03

### Fixed

- *(beads)* remove abandoned prefix migration primitives

## [0.17.15](https://github.com/sase-org/sase-core/compare/v0.17.14...v0.17.15) - 2026-08-03

### Added

- *(beads)* add prefix migration primitives

### Other

- *(bead)* add single-pass detail read

## [0.17.13](https://github.com/sase-org/sase-core/compare/v0.17.12...v0.17.13) - 2026-08-02

### Added

- *(py)* expose artifact ref payload inventory

## [0.17.11](https://github.com/sase-org/sase-core/compare/v0.17.10...v0.17.11) - 2026-08-02

### Added

- *(core)* add xprompt provenance link rewriting

## [0.17.10](https://github.com/sase-org/sase-core/compare/v0.17.9...v0.17.10) - 2026-08-02

### Fixed

- *(stats)* correct historical runner occupancy

## [0.17.9](https://github.com/sase-org/sase-core/compare/v0.17.8...v0.17.9) - 2026-08-02

### Added

- *(stats)* derive plan and question activity from gates

## [0.17.8](https://github.com/sase-org/sase-core/compare/v0.17.7...v0.17.8) - 2026-08-01

### Added

- *(beads)* add atomic task evidence contract
- add prompt artifact contract

## [0.17.5](https://github.com/sase-org/sase-core/compare/v0.17.4...v0.17.5) - 2026-08-01

### Added

- *(notifications)* define canonical snooze expiry state

## [0.17.4](https://github.com/sase-org/sase-core/compare/v0.17.3...v0.17.4) - 2026-07-31

### Added

- *(bead)* support atomic multi-ID `update_issues` mutation

## [0.17.3](https://github.com/sase-org/sase-core/compare/v0.17.2...v0.17.3) - 2026-07-31

### Added

- *(beads)* resolve shorthand bead ids in core

## [0.17.1](https://github.com/sase-org/sase-core/compare/v0.17.0...v0.17.1) - 2026-07-31

### Added

- *(commit)* parse conventional commit subjects

## [0.17.0](https://github.com/sase-org/sase-core/compare/v0.16.0...v0.17.0) - 2026-07-30

### Added

- *(bead)* [**breaking**] add task beads and ready workflow

## [0.15.0](https://github.com/sase-org/sase-core/compare/v0.14.2...v0.15.0) - 2026-07-30

### Added

- *(beads)* report projection drift diagnostics

## [0.14.1](https://github.com/sase-org/sase-core/compare/v0.14.0...v0.14.1) - 2026-07-30

### Fixed

- *(bead)* preserve refs and expose doctor context

## [0.14.0](https://github.com/sase-org/sase-core/compare/v0.13.2...v0.14.0) - 2026-07-30

### Added

- [**breaking**] add artifact reference list APIs

## [0.13.2](https://github.com/sase-org/sase-core/compare/v0.13.1...v0.13.2) - 2026-07-30

### Added

- add artifact store lifecycle primitives

## [0.13.1](https://github.com/sase-org/sase-core/compare/v0.13.0...v0.13.1) - 2026-07-30

### Added

- add artifact consumption ledger queries

## [0.13.0](https://github.com/sase-org/sase-core/compare/v0.12.19...v0.13.0) - 2026-07-30

### Added

- [**breaking**] materialize VCS-backed artifact files

## [0.12.19](https://github.com/sase-org/sase-core/compare/v0.12.18...v0.12.19) - 2026-07-30

### Added

- *(editor)* gate file reference rows behind explicit opt-in

## [0.12.18](https://github.com/sase-org/sase-core/compare/v0.12.17...v0.12.18) - 2026-07-30

### Added

- *(editor)* add indexed at-reference payload binding

## [0.12.17](https://github.com/sase-org/sase-core/compare/v0.12.16...v0.12.17) - 2026-07-30

### Added

- *(artifact-ref)* add bead and agent reference grammar

## [0.12.15](https://github.com/sase-org/sase-core/compare/v0.12.14...v0.12.15) - 2026-07-29

### Added

- *(py)* expose at-reference menu bindings

## [0.12.14](https://github.com/sase-org/sase-core/compare/v0.12.13...v0.12.14) - 2026-07-29

### Added

- *(artifact)* add artifact file query API

## [0.12.12](https://github.com/sase-org/sase-core/compare/v0.12.11...v0.12.12) - 2026-07-29

### Added

- add core artifact reference APIs

## [0.12.11](https://github.com/sase-org/sase-core/compare/v0.12.10...v0.12.11) - 2026-07-29

### Added

- *(stats)* aggregate xprompt usage

## [0.12.10](https://github.com/sase-org/sase-core/compare/v0.12.9...v0.12.10) - 2026-07-29

### Added

- *(plan)* support explicit document corpora

## [0.12.8](https://github.com/sase-org/sase-core/compare/v0.12.7...v0.12.8) - 2026-07-29

### Added

- add keyed agent name template markers

## [0.12.5](https://github.com/sase-org/sase-core/compare/v0.12.4...v0.12.5) - 2026-07-28

### Added

- *(beads)* support atomic close notes
- *(beads)* add epic-aware idempotent preclaims
- *(plan)* add reciprocal bead header sections (sase-ai.8)

### Fixed

- *(beads)* resolve clippy lints in close-note support

## [0.12.4](https://github.com/sase-org/sase-core/compare/v0.12.3...v0.12.4) - 2026-07-28

### Added

- *(plan)* support canonical parent header migration (sase-ag.5)

## [0.12.3](https://github.com/sase-org/sase-core/compare/v0.12.2...v0.12.3) - 2026-07-28

### Added

- *(plan)* add structured header block contract (sase-ag.1)

## [0.12.1](https://github.com/sase-org/sase-core/compare/v0.12.0...v0.12.1) - 2026-07-27

### Added

- *(bead)* record dependency removals (sase-a3.2)
- *(bead)* append notes atomically in core (sase-a1.3)

## [0.12.0](https://github.com/sase-org/sase-core/compare/v0.11.4...v0.12.0) - 2026-07-27

### Added

- *(bead)* [**breaking**] make descendant close sweeps explicit (sase-a1.4)
- *(beads)* expose event history replay (sase-a1.1)

## [0.11.4](https://github.com/sase-org/sase-core/compare/v0.11.3...v0.11.4) - 2026-07-27

### Added

- *(bead)* record typed close resolutions (sase-a1.2)

## [0.11.3](https://github.com/sase-org/sase-core/compare/v0.11.2...v0.11.3) - 2026-07-27

### Added

- *(bead)* show plan references alongside where they resolve (sase-9z.4)
- *(beads)* validate doctor plan references (sase-9z.5)
- *(plan)* add durable plan reference contract (sase-9z.1)

## [0.11.2](https://github.com/sase-org/sase-core/compare/v0.11.1...v0.11.2) - 2026-07-27

### Fixed

- *(beads)* make event merges replay-stable (sase-9x.1)

## [0.11.1](https://github.com/sase-org/sase-core/compare/v0.11.0...v0.11.1) - 2026-07-26

### Added

- *(axe)* add description summary-body grammar (sase-9w.1)

## [0.10.0](https://github.com/sase-org/sase-core/compare/v0.9.2...v0.10.0) - 2026-07-26

### Added

- *(axe)* support required config descriptions (sase-9t.1)
- *(editor)* add raw placeholder transforms (sase-9q.1)
- *(editor)* [**breaking**] tag placeholder candidates with a source and accept common tags (sase-9m.1)

### Other

- *(core-py)* reap binding test temp dirs (sase-96.8.6)

## [0.9.2](https://github.com/sase-org/sase-core/compare/v0.9.1...v0.9.2) - 2026-07-25

### Added

- *(tasks)* add durable background task store (sase-95.1)

## [0.9.1](https://github.com/sase-org/sase-core/compare/v0.9.0...v0.9.1) - 2026-07-25

### Added

- add commit SHA and legacy ownership decisions (sase-92.1)
- *(bead)* add agent wait claim mutations (sase-8y.2)
- *(beads)* add atomic batch removal (sase-8x.1)
- *(identity)* add owner-aware relationship domain (sase-8v.1)

### Fixed

- *(agent-identity)* tolerate historical family names (sase-91.1)
- *(bead)* expose legacy size constraint migration (sase-8w.7.1)

## [0.9.0](https://github.com/sase-org/sase-core/compare/v0.8.0...v0.9.0) - 2026-07-23

### Added

- *(xprompt)* compose capitalized snippet aliases (sase-8u.1)
- *(axe)* add portable runtime status classifier (sase-8t.1)
- *(config)* add exact AXE composition planning (sase-8m.1)
- *(axe)* support clan summaries in chop proposals (sase-8l.1)
- *(machine_hood)* add machine agent hood canonicalization helpers (sase-8k.2)
- persist runner limit overrides
- *(agent-stats)* add runner occupancy analytics (sase-8j.1)
- add default effort override domain APIs
- *(plan)* add document-level artifact link contract
- add SDD frontmatter link contract
- *(telemetry)* add exact-label cleanup API (sase-8g.11)
- *(beads)* add atomic agent launch claims (sase-8f.1)
- *(plan)* expose managed bead links (sase-88.1)
- *(beads)* support delegated phase scheduling (sase-87.1)
- *(bead)* support phase sizing and nested cascades (sase-7z.2)
- *(plan)* validate phase sizing and parent beads (sase-7z.1)
- *(agent-clans)* resolve clan summaries (sase-7r.1)
- *(axe)* add clan-aware chop contracts (sase-7q.1)
- *(agent-tribes)* [**breaking**] canonicalize tribe wire contracts (sase-7j.1)
- *(axe)* support releasing chop once-per keys (sase-7i.1)
- *(agent-cleanup)* add clan planning scope (sase-74.1)
- *(axe)* add per-run tokens to chop agent names

### Fixed

- *(beads)* reconcile concurrent event streams (sase-8g.7)
- recognize adjacent inline literals during launch planning

### Added

- expose clan summary scan metadata and deterministic resolution (sase-7r.1)

## [0.8.0](https://github.com/sase-org/sase-core/compare/v0.7.0...v0.8.0) - 2026-07-19

### Added

- *(agent-stats)* add project and ChangeSpec work rollups (sase-70.2)
- *(agent-stats)* aggregate durable activity logs (sase-6y.2)
- *(agent-stats)* add run statistics aggregation (sase-6y.1)
- add axe chop domain engine (sase-6v.1)
- resolve clan-level tribe metadata

## [0.7.0](https://github.com/sase-org/sase-core/compare/v0.6.0...v0.7.0) - 2026-07-18

### Added

- *(runtime)* aggregate clan wall-clock runtime (sase-6n.1)

## [0.6.0](https://github.com/sase-org/sase-core/compare/v0.5.0...v0.6.0) - 2026-07-17

### Added

- *(telemetry)* add SQLite metric store and queries (sase-6k.1)
- *(plan)* guide phase description authoring
- *(agent-scan)* add bounded artifact index deletion (sase-6j.3)
- *(notifications)* add custom gate wire support (sase-6i.1)
- *(cleanup)* cascade parallel family members (sase-6g.4)
- *(notifications)* add typed epic approval projection (sase-6e.2)
- add structured commit footer API
- define canonical SASE content layout contract (sase-6d.1)

## [0.5.0](https://github.com/sase-org/sase-core/compare/v0.4.1...v0.5.0) - 2026-07-16

### Added

- *(editor)* add placeholder completion support (sase-6b.1)
- [**breaking**] require titles for all plans

## [0.4.0](https://github.com/sase-org/sase-core/compare/v0.3.4...v0.4.0) - 2026-07-14

### Added

- *(plan)* add strict frontmatter validation (sase-61.1)
- *(projects)* classify projects and canonicalize lifecycle (sase-5w.1)
- [**breaking**] remove legend-tier core support
- *(vcs)* add remote commit presence classification
- *(core)* add unified VCS commit-log parser and aggregator
- *(bead)* merge event streams for conflict resolution
- rename ChangeSpec wire review field

### Fixed

- *(prompt-stash)* bound shared lock acquisition

### Other

- Format with `cargo fmt`

## [0.3.2](https://github.com/sase-org/sase-core/compare/v0.3.1...v0.3.2) - 2026-07-06

### Added

- resolve agent family parents (sase-5f.3)

## [0.3.0](https://github.com/sase-org/sase-core/compare/v0.2.0...v0.3.0) - 2026-06-29

### Added

- add project display names to specs
- add prompt stash pin persistence

## [0.2.0](https://github.com/sase-org/sase-core/compare/v0.1.4...v0.2.0) - 2026-06-24

### Added

- *(config)* add Rust core config backend (sase-54.1)
- delete dismissed agent groups
- *(plan)* expose plan search via PyO3 binding (sase-4x.3)

## [0.1.3](https://github.com/sase-org/sase-core/compare/v0.1.2...v0.1.3) - 2026-06-18

### Added

- *(beads)* add core bead search CLI (sase-4w.2)
- *(editor)* add frontmatter schema & validation API (sase-4r.1)
- *(prompt-stash)* add prompt-stash store module and Python bindings (sase-4q.1)
- *(core)* [**breaking**] remove the episode module and PyO3 bindings
- add sharded agent artifact layout

### Fixed

- *(agent-index)* expose metadata and status helpers

### Other

- drain stale active artifact rows
- *(agent-scan)* query related artifact dirs from index

## [0.1.2](https://github.com/sase-org/sase-core/compare/v0.1.1...v0.1.2) - 2026-06-09

### Fixed

- expose agent template namespaces from core

## [0.1.1](https://github.com/sase-org/sase-core/releases/tag/v0.1.1) - 2026-06-08

### Added

- add agent name template primitives (sase-4g.1)
- add exact artifact dir scanner (sase-4f.2)
- add recent dismissed group archive APIs
- add ProjectSpec alias contract (sase-4c.1)
- add project lifecycle core contract (sase-49.1)
- add episode v2 wire contract (sase-48.1)
- add saved agent group archive backend (sase-47.1)
- add episode wire schema (sase-45.1)
- persist dismissed agent visibility in index (sase-3s.1)
- add visibility-aware index query and dismissed-agent sidecar (sase-3r.2)
- read bead stores from event logs (sase-3n.2)
- remove merged bead read exports (sase-3c.3)
- add Rust agent archive backend (sase-37.9)
- remove ChangeSpec test targets from core
- add counts-only notification append and rewrite APIs (sase-35.2)
- migrate Rust core to canonical .sase project spec extension (sase-33.4)
- add bead work preclaim mutation
- remove KICKSTART from core changespec wire
- remove unified artifact graph core
- add batched artifact summary contract
- add SQL-backed artifact search
- add paged artifact detail contract
- expose artifact graph export binding
- add artifact ingestion path framework
- expose artifact graph bindings (sase-23.1.6)
- add persistent agent artifact index
- Add bead tier metadata
- add Rust bead CLI planner
- add Rust bead mutation transactions
- add bead epic work planner
- add bead read bindings
- add Rust agent process spawn binding
- add Rust agent launch fanout planner
- add launch timestamp batch allocation
- add Rust launch preparation binding
- add Rust workspace claim planning
- add agent launch wire skeletons
- expose agent compose pyo3 binding
- add persistent query corpus PyO3 handles
- expose notification store PyO3 bindings
- add cleanup execution helpers
- add Rust agent cleanup planner
- Phase 5C — pure-Rust Git query parsers and PyO3 bindings (sase-1a.3)
- Phase 4C — pure-Rust status state machine and PyO3 bindings (sase-19.3)
- Phase 3C — sase_core_rs.scan_agent_artifacts PyO3 binding (sase-18.3)
- *(query)* Phase 2D PyO3 query bindings (sase-17.4)
- Phase 1D PyO3 binding exposing parse_project_bytes
- Phase 1A — Rust workspace and wire types (sase-16.1)

### Fixed

- add count-only notification state updates
- enforce artifact binding request parity

### Other

- add release-plz release automation (sase-4e.5)
- Revert "feat: add visibility-aware index query and dismissed-agent sidecar (sase-3r.2)"
- Revert "chore: restore Rust check formatting"
- restore Rust check formatting
- align rewrite_notifications counts binding test with merge semantics
- bump sase-core package version
- remove agent compose rust core
- Phase 6A — wheel packaging and release matrix (sase-1b.1)
