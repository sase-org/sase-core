# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.50.1](https://github.com/sase-org/sase-core/compare/v0.50.0...v0.50.1) - 2027-01-02

### Added

- *(fleet)* send an agent's urgency level to other machines
- *(config)* add the inherited layer and its approved list
- *(project-tree)* build the project tree and its problems
- *(editor)* read recipe steps like the planner and flag three mistakes
- *(agent-scan)* carry a waiter's urgency level
- *(onboarding)* name repo_type in the management step
- *(status)* teach sase-core the CANCELED status and carry stop_reason
- *(queue)* add urgency levels and profiles
- *(bead)* add one log of a standing task's runs
- *(bead)* store causes and the verdicts of reviewed runs
- *(agent-scan)* carry a turn's role capacity to lists and fleet rows

### Fixed

- *(editor)* keep completion inside its alternation branch

## [0.50.0](https://github.com/sase-org/sase-core/compare/v0.49.0...v0.50.0) - 2027-01-01

### Added

- *(axe_chop)* [**breaking**] accept undecided job results
- *(queue)* parse role= on %queue and look it up for each turn
- *(queue)* round capacity shares up to a whole unit
- *(agent-scan)* carry agent_role and role_grant to lists and fleet rows
- *(runner-capacity)* decide whether a running claim may grow
- *(axe-chop)* accept a capacity share in wait_runners
- *(directives)* parse %role and carry it through typed launch units

### Fixed

- *(bead)* let the latest launch decide a session's role
- *(sase-block)* refuse a project ref that opens a later step

## [0.49.0](https://github.com/sase-org/sase-core/compare/v0.48.0...v0.49.0) - 2026-12-31

### Added

- *(beads)* add the contribution event and read it everywhere
- *(runner-capacity)* [**breaking**] resolve named roles and bound role budgets by machine capacity
- *(queue)* resolve fractional capacity against the live limit (sase-29i)
- *(agent-names)* cache parsed artifact and dismissed bundle fields
- *(bead)* track owner and follower roles in the change ledger
- *(agent-scan)* reconcile affected dismissals and guard full syncs against stale writes
- *(editor)* complete wait.results in Jinja templates
- *(sase-block)* resolve swarm ownership and opt in to multi-agent analysis
- *(sase-block)* refuse undeclared macro swarms, %if::, and %proc

## [0.48.0](https://github.com/sase-org/sase-core/compare/v0.47.4...v0.48.0) - 2026-12-30

### Added

- *(plan)* accept research with a reason on every plan tier
- *(runner-capacity)* lift small launch budgets to weight and add role weight resolver
- *(memory-reads)* summarize target reads and return outgoing ones
- *(memory-reads)* carry and query the target of a memory read
- *(bead)* keep the items a settled run left false
- *(bead-takeover)* add pure bead takeover rule and Python binding
- *(artifact-link)* add the project identity record for renamed projects
- *(bead)* cancel a standing task's runs when a person cancels the task
- *(axe-chop)* add a process_exit job trigger
- *(reboot)* give earlier holds back when a planned restart is canceled
- *(reboot)* verify unsaved holds and decide when a planned restart can proceed
- *(reboot)* require takeover or failed launch proof to settle continuations
- *(project-onboarding)* match configured projects and guard automatic adds
- *(bead)* enforce standing task and run lifecycles
- *(provider)* clear a disable only if it matches the reviewed record
- *(axe-chop)* validate standing job findings and decide run starts and verdicts
- *(hijack)* describe same-boot restart pauses in continuation prompts
- *(reboot)* preserve pending pauses in status and fleet projections
- *(machine-restart)* [**breaking**] bind continuation to a verified reboot hold
- *(continuation)* say what follows a command that a restart cut off
- *(provider-usage)* pace size alias choices against weekly allowances
- *(agent-hijack)* record whether a person or a restart holds a turn
- *(bead)* close the bead a run works on together with the run

### Fixed

- *(history)* stop batched git readers from deadlocking on long histories
- *(sase-block)* set the model only from macro bodies and settle refused launches
- *(agent-index)* sign rows from before the scan and let a late root step aside
- *(auto-restart)* allow one held handoff retry for verified call argument errors
- *(bead-read-model)* rebuild a cache from an older schema in place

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

### Fixed

- *(task-type)* keep code with backticks in its language inside its part
- *(question-copy)* reject refs that start inside a longer word

## [0.47.2](https://github.com/sase-org/sase-core/compare/v0.47.1...v0.47.2) - 2026-12-26

### Added

- *(bead)* move recovery records to a new project key
- *(agent-scan)* say whether a gate requested a follow-up
- *(task-type)* let a field be marked mutable

## [0.47.1](https://github.com/sase-org/sase-core/compare/v0.47.0...v0.47.1) - 2026-12-25

### Added

- *(agent-scan)* carry the assigned bead on compact rows
- *(bead)* decide which agents a canceled bead stops
- *(agent-archive)* decide group status and clan source member

### Other

- clear the Clippy errors that Rust 1.101 adds

## [0.47.0](https://github.com/sase-org/sase-core/compare/v0.46.14...v0.47.0) - 2026-12-23

### Added

- *(instructions)* accept the bead_change_recovery purpose
- *(bead)* let a bead require an answer before a done close
- *(provider-usage)* [**breaking**] report burn in each usage stats bin
- *(bead)* record who made each change and report what is unread
- *(bead)* record what each agent session has seen of a bead
- *(provider-usage)* [**breaking**] report burn rates over several periods and an outlook
- *(approved-launch)* record submit progress and admit resumable reservations
- *(escalation)* report strand recovery status
- add task-type section role, quoted data, search, and mobile wire

### Fixed

- *(provider-usage)* ignore readings the provider takes back
- *(editor)* end directive completion at its value and quiet recipe prose
- *(mobile-pairing)* repair the gateway's own loose state directory

## [0.46.14](https://github.com/sase-org/sase-core/compare/v0.46.13...v0.46.14) - 2026-12-21

### Added

- *(staged-handoff)* decide readopted monitor supersession
- *(agent-scan)* add content change cursor to artifact index
- *(git-object-sharing)* key disposable mirrors and decide LRU eviction
- *(git-object-sharing)* add clone admission and lender safety policy
- *(note-attachment)* classify mirror media and decide task import audiences
- *(editor)* add analyze_sase_block catalog resolver
- *(editor)* add scan_sase_block source walker
- *(editor)* prioritize bead_id in Jinja assistance for SASE blocks
- *(macro-catalog)* validate and retain task_dispatch metadata

### Fixed

- *(git-object-sharing)* reject unsafe and conflicting store identities
- *(sase-core)* block scan payloads, call validation and override diagnostics
- *(agent-scan)* validate host completion evidence

### Other

- *(artifact-ref)* update xxlarge alias fixtures

## [0.46.13](https://github.com/sase-org/sase-core/compare/v0.46.12...v0.46.13) - 2026-12-19

### Added

- *(agent-scan)* classify host completion with pending gate kind
- *(beads)* support initial note attachments and trusted task-image imports

### Fixed

- *(snippets)* omit cursor offset on stopless snippet expansions
- *(core)* recognize live project workers and prove in-progress reservations

## [0.46.12](https://github.com/sase-org/sase-core/compare/v0.46.11...v0.46.12) - 2026-12-19

### Added

- *(notifications)* extract v3 UserQuestion items from gate bundle payload

### Fixed

- *(gateway)* recognize pending v3 gate bundles alongside legacy requests

## [0.46.11](https://github.com/sase-org/sase-core/compare/v0.46.10...v0.46.11) - 2026-12-19

### Added

- *(core-gateway)* pending gate identity and safe versioned gateway gate answers

### Fixed

- *(snippets)* visit LSP stops once and invalidate deleted catalogs
- *(snipstop)* correct composed capture metadata

## [0.46.10](https://github.com/sase-org/sase-core/compare/v0.46.9...v0.46.10) - 2026-12-19

### Added

- *(snippets)* cut over Rust loaders and sase-macro-lsp onto snipstop-core
- *(snippets)* embed pinned snipstop-core engine
- *(core)* add relaunch_in_flight ownership to stranded-work and zombie-plan evaluators
- *(core)* add legend plan runtime policy and stats
- *(plan)* add PlanTier::Legend validation and plan discovery
- *(provider_usage)* add read-only usage stats reducer, provider run filter, and PyO3 bindings
- *(provider_usage)* add WAL SQLite allowance history store

## [0.46.9](https://github.com/sase-org/sase-core/compare/v0.46.8...v0.46.9) - 2026-12-17

### Added

- *(core)* support delegated parent close verdicts

### Fixed

- *(plan)* warn on ignored phase expectations
- *(release-steward)* abandon unrecoverable sealed candidates instead of wedging in Waiting
- *(artifact-ref)* scan references in prompt syntax
- *(continuation)* avoid leaking inherited effort onto overridden models
- *(agent-scan)* accept sealed finalizer plan envelope in host completion
- *(stranded-work)* order members by recency, later start, then name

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

### Fixed

- *(project-tag)* refuse two project groups and let the add key take a PR row
- *(agent-launch)* give each typed proc unit its own project

## [0.46.5](https://github.com/sase-org/sase-core/compare/v0.46.4...v0.46.5) - 2026-12-12

### Added

- *(finalizer)* add a bounded provenance id for config layers
- *(agent-launch)* let callers require settled same-plan waits
- *(note-attachment)* decide whether prompt captures may be published
- *(footprint)* report only features whose non-use is observable
- *(agent-scan)* project escalation_lineage and recognize --esc
- *(escalation-incident)* preserve application payload fields
- *(escalation-incident)* add incident transitions and strand eligibility
- *(capability-rung)* shared rung policy with typed floor decisions (fixes sase-1x3)

## [0.46.4](https://github.com/sase-org/sase-core/compare/v0.46.3...v0.46.4) - 2026-12-07

### Added

- *(agent-scan)* add wait identity targets and bare_wait wire
- *(managed-origin)* restore missing origin from primary URL

## [0.46.3](https://github.com/sase-org/sase-core/compare/v0.46.2...v0.46.3) - 2026-12-06

### Added

- *(agent-hijack)* add vacated successor kind returning to held

## [0.46.2](https://github.com/sase-org/sase-core/compare/v0.46.1...v0.46.2) - 2026-12-05

### Added

- *(tool-run)* keep the ToolRun store WAL bounded

## [0.46.1](https://github.com/sase-org/sase-core/compare/v0.46.0...v0.46.1) - 2026-12-03

### Added

- *(project-stats)* report commit pace per output

### Fixed

- *(project-stats)* resolve exact local-day start at DST gaps

## [0.46.0](https://github.com/sase-org/sase-core/compare/v0.45.1...v0.46.0) - 2026-11-30

### Added

- *(inbox)* decide remote bead-gate inbox policy in core
- *(fleet)* add additive attention context endpoint
- *(fleet-attention)* add bead identity and semantic context contract
- *(axe-error)* add pure decide_axe_error_digest_standing decider
- *(publication)* [**breaking**] add standing alert opening grace

### Fixed

- *(notifications)* compare tab timestamps as instants

### Other

- *(publication)* use current recovery schema fixtures

## [0.45.1](https://github.com/sase-org/sase-core/compare/v0.45.0...v0.45.1) - 2026-11-28

### Added

- *(bead)* add durable recovery activation and claim records
- *(bead)* add shared zombie plan detection

### Fixed

- *(staged-handoff)* ignore inactive failed-origin ownership
- *(bead-merge)* relocate published-id reincarnations

## [0.45.0](https://github.com/sase-org/sase-core/compare/v0.44.2...v0.45.0) - 2026-11-27

### Added

- *(question-copy)* add conservative text candidate detector
- *(questions)* add question copy contracts
- *(agent-scan)* reuse validated index payloads
- *(agent-scan)* cache identical artifact-index query payloads
- *(staged-handoff)* project held staged monitors as first-class state
- *(tool-run)* record unavailable admission bypasses in the ledger
- *(axe-config)* accept a positive per-routine max_concurrent_jobs
- *(tool-run)* add host-wide named-tool admission
- *(agent-scan,notifications)* project gate failure and dismissal timestamps with shared resurface policy
- *(notifications)* store oversized payloads in sidecars
- *(notifications)* resurface reconciled rows when a named revision key changes
- *(artifact-link)* add prompt_prose origin to ArtifactLinkOriginWire
- *(instruction_manifest)* record compile-time bundle compaction
- *(agent-archive)* filter dismissed bundles by identity prefix
- *(agent-publication-recovery)* add terminal unrecoverable deferred-prompt outcome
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
- *(agent-hijack)* decide running and latched monitor occupancy
- *(agent-scan)* select indexed session and clan generations
- *(agent-hijack)* monitor-only rerun preview and validation
- *(agent-hijack)* add monitor-scope recovery preview rows
- *(agent-scan)* terminalize stale running index rows with lifecycle witnesses
- *(agent-archive)* project workflow_name column with name-or-workflow lookup
- *(agent-hijack)* latch finalizer turns with staged-adoption boundary wire
- *(agent-scan)* add read-only indexed artifact identity lookups
- *(agent-hijack)* add latch ledger policy and bindings
- *(agent-hijack)* add pre-provider decisions
- *(agent-hijack)* return queued resolving records to held after dispatch bound
- *(agent-hijack)* add eligibility v2 wire, occupant selection, stop_blocked ledger
- *(agent-scan)* prove archive-scale scan budgets with verdict-cache warm path
- *(agent-scan)* persist validated never-live capacity verdicts across processes
- *(agent-scan)* add compact capacity projection and parity oracle
- *(agent-scan)* project process identity in scans
- *(continuation)* report fingerprint mismatch details
- *(config)* persist digest-pinned local command trust
- *(config)* add digest-pinned local-command trust contract and bindings

### Fixed

- *(agent-scan)* report SQLite extended codes in busy lookup diagnostics
- *(agent-archive)* report named bundle lookup paths under the caller root
- *(provider-usage)* treat agy epoch reset sentinel as no reset
- *(agent-scan)* scope stranded query validation
- *(agent-scan)* validate reusable full index payloads
- *(agent-index)* treat busy -1 WAL checkpoint as busy and checkpoint passively in the gateway
- *(agent-publication)* ignore volatile detail in standing alert decisions
- *(triage)* backfill staged owners at settle without rewriting verdicts
- *(axe-chop)* refuse older kills of unrecorded clan generations
- *(axe-chop)* settle in-flight launches after cancellation
- *(bead)* stream touch member index queries
- *(agent-hijack)* allow held monitor rerun resolution in ledger
- *(agent-archive)* compile corpus against current store schema
- *(artifact-files)* support missing payloads in trash
- *(continuation)* report authored request byte limits
- *(stranded_work)* stop dead monitors with stale followup_pending from owning beads
- *(agent_auto_restart)* managed-root precedence and exception-scoped never-restart markers

### Other

- *(question-copy)* remove useless format from detector test
- *(bead)* add bead_stranded_snapshot slim projection
- *(agent-hijack)* cover pre-provider hijack decisions
- match word and agent catalog copy to the charset rule
- *(agent-scan)* prove capacity cache write safety

## [0.44.2](https://github.com/sase-org/sase-core/compare/v0.44.1...v0.44.2) - 2026-11-09

### Added

- *(agent-archive)* filter dismissed-bundle summaries by exact run identity

## [0.44.1](https://github.com/sase-org/sase-core/compare/v0.44.0...v0.44.1) - 2026-11-08

### Other

- *(agent-scan)* batch dismissal-lineage walks by project/workflow pair

## [0.44.0](https://github.com/sase-org/sase-core/compare/v0.43.3...v0.44.0) - 2026-11-07

### Added

- [**breaking**] require complete protection observations for ACE-run trash purge
- *(agent-hijack)* return proven-undispatched recoveries to held
- *(bead)* thread opener actor through core open mutation
- *(publication)* add core rebase-conflict policy for agent publication
- *(agent-hijack)* add execution validation and confirmation contract
- *(stranded)* delivered staged handoffs no longer own beads
- *(agent-artifact-run-trash)* add journaled run quarantine
- *(sase-core)* anchor scanner rules, version blocks, add parked recheck
- *(retryability)* credential_unconfirmed verdict for SSH publickey denials
- *(release-steward)* fresh-tag dispatch, gen-0 burn, sealed resume
- *(agent-hijack)* add recovery identity, preview, and reconcile wires
- *(agent-hijack)* add escalation policy and continuation-prompt core with bindings
- *(core)* add instruction handoff readout classifier
- *(agent-hijack)* add core ledger and eligibility
- *(agent-prompts)* add Rust-owned agent prompt selection policy
- *(bead)* classify epic symbol freshness in Rust
- *(stranded-work)* retain held workspace as stranded unless live successor owns
- *(notifications)* prune handled pending actions after one week
- *(staged-handoff)* add bounded discovery and automatic recovery policy
- *(agent-run-state)* classify raw evidence and bound hood discovery
- *(workspace_retention)* classify stranded handoff claim settlement
- *(staged-recovery)* add Rust-owned recovery contracts and replay decisions

### Fixed

- *(release-steward)* [**breaking**] separate Master Gate jobs from PR merge checks
- *(git-lock)* enforce effective budget in backoff and aged-lock decisions
- *(commit-footer)* project bare label for undefined bracket links
- *(sudo-runner)* restrict fixture lock to process spawn

### Other

- *(agent-artifact-run-trash)* compare journal path against the canonical trash root
- *(staged_handoff)* rustfmt recovery and validate re-exports

## [0.43.3](https://github.com/sase-org/sase-core/compare/v0.43.2...v0.43.3) - 2026-10-31

### Added

- *(agent-launch)* forward explicit %wait targets through typed admission
- *(agent-scan)* project wait_turn_bindings on scan wire
- *(editor)* parse and diagnose %wait target=session|turn
- *(macro)* add keyword-only input metadata and binding rules
- *(index)* push session/name filters into SQL with NOCASE indexes
- *(wait_target)* add parse, effective-target, and NamedEnum vocabulary

## [0.43.2](https://github.com/sase-org/sase-core/compare/v0.43.1...v0.43.2) - 2026-10-30

### Added

- *(gate)* Rust-owned host preparation admission for workflow reviews
- *(agent-run-state)* add shared reconciliation policy and bindings
- *(staged-monitor)* add Rust-owned staged payload and ToolRun reservation contracts
- *(gate)* Rust-owned staged gate payload and workspace disposition

### Fixed

- *(workspace)* skip quarantined slots in allocate_and_claim

## [0.43.1](https://github.com/sase-org/sase-core/compare/v0.43.0...v0.43.1) - 2026-10-29

### Added

- *(vcs)* add rebase gate policy and bindings
- *(core-policy)* add handoff disposition and prepared-coverage predicates with bindings
- *(vcs)* add rebase gate policy bindings
- *(stranded)* own staged handoffs and held receipts as handoff
- *(staged_handoff)* add staged-handoff wire contract and admission guards
- *(release-steward)* bound core-cut dispatches to one per UTC day with merge authority
- *(footprint)* add identity-free weekly export and replace-all import
- *(stats)* add query_macro_usage and accept config via
- *(artifact-link)* add collision partition and quarantine contracts
- *(footprint)* add lens engine, evidence states, and review decisions
- *(footprint)* add ledger, spool fold, catalog ingest, and status

### Fixed

- *(finalizer)* accept optional dirty commit payloads for carry
- *(bead-read-model)* don't back off superseded rebuilds
- *(tool-run)* enforce SQLite wall-clock busy deadlines
- *(tool_run)* owe every call one store open and recreate after quarantine
- *(clippy)* isolate env mutations behind a thread-local test guard
- *(artifact-link)* preserve earliest history across identical copies
- *(artifact-link)* preserve earliest history when later copy descends from competitor
- *(artifact-link)* order collision evidence deterministically
- *(tool-run)* count the WAL probe against the busy budget
- *(tool_run)* bound SQLite store contention at the connection boundary

## [0.43.0](https://github.com/sase-org/sase-core/compare/v0.42.7...v0.43.0) - 2026-10-27

### Added

- [**breaking**] per-record capacity accounting in Rust snapshot
- *(agent-scan)* add AgentName candidate-filter variant
- *(publication-recovery)* add exact-key constraint to drain selection
- *(agent-scan)* prune never-live capacity records
- *(core)* add publication protection policy
- *(beads)* recover failed-run closes atomically

### Fixed

- *(beads)* recover every eligible failed-run close in one mutation
- *(bead-read-model)* repair corrupt caches in place
- *(bead-read-model)* converge crate-version mismatch recovery

### Other

- *(core)* merge integration tests into one binary per crate

## [0.42.7](https://github.com/sase-org/sase-core/compare/v0.42.6...v0.42.7) - 2026-10-26

### Added

- *(project-stats)* recognize Swift and other mainstream languages

### Fixed

- *(release-steward)* treat only the newest decisive core cut as red

## [0.42.6](https://github.com/sase-org/sase-core/compare/v0.42.5...v0.42.6) - 2026-10-25

### Added

- *(question-round)* add pure question_round projection and project binding

## [0.42.5](https://github.com/sase-org/sase-core/compare/v0.42.4...v0.42.5) - 2026-10-24

### Added

- *(core)* classify stale publication requests for revision repair (sase-1nv.4)
- *(autonomy)* built-in profiles make every question wait for a human
- *(publication)* fulfill linked-scope rows when the page exists

## [0.42.4](https://github.com/sase-org/sase-core/compare/v0.42.3...v0.42.4) - 2026-10-24

### Fixed

- *(project_stats)* pack plan blob reads under the git command budget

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
- *(managed-tmp)* honor emergency pressure age

## [0.42.1](https://github.com/sase-org/sase-core/compare/v0.42.0...v0.42.1) - 2026-10-19

### Added

- *(stats)* count committed source lines with tokei

### Fixed

- *(project-stats)* complete classifier and snapshot landing
- *(bead-read-model)* guard freshness stamps and sweep refreshes with the generation CAS

## [0.42.0](https://github.com/sase-org/sase-core/compare/v0.41.0...v0.42.0) - 2026-10-18

### Added

- *(stats)* populate Code facet with identity-deduplicated snapshots
- *(project-stats)* add committed-tree code snapshots and incremental blob cache
- *(project-stats)* join the agent directory and count committed plans
- *(project-stats)* add metadata-only records snapshots

### Fixed

- *(mobile-pairing)* promote variadic openat modes to c_uint
- *(mobile-pairing)* pass native mode_t to mkdirat and fchmod
- [**breaking**] issue mobile pairing challenges only from the owner-local CLI
- *(stats)* handle root and unresolved plan stores
- *(gate-followup)* guard first-pass successor adoption

### Other

- *(project-stats)* stage non-UTF-8 snapshot fixture path in the Git index only

## [0.41.0](https://github.com/sase-org/sase-core/compare/v0.40.1...v0.41.0) - 2026-10-17

### Added

- *(project-stats)* add classifier, nonblank counter, and wire contracts
- *(project-stats)* fill the Runs facet from agent_stats
- *(project-stats)* aggregate Output and expose project_stats_query
- *(project-stats)* cache complete repository history
- *(project-stats)* add wire contracts and facet seams
- *(plan)* validate proposed_with provenance
- *(file_history)* scrub git routing env and add bounded batch stdin
- *(content-layout)* list only AGENTS.md and CLAUDE.md in project agent documents
- *(bead)* attach launch claims to beads closed before submission

### Fixed

- restore a green sase-core check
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

- *(agent-archive)* keep dismissed-index queries read-only
- *(artifact-link)* preserve legacy coercion in native index
- *(artifact-link-index)* resolve colliding alias spellings in deterministic row order

## [0.39.1](https://github.com/sase-org/sase-core/compare/v0.39.0...v0.39.1) - 2026-10-13

### Added

- *(archive)* emit bundle_path and times on archive light rows

### Fixed

- *(project-onboarding)* conflict excluded fields at default in strict mode
- *(project-onboarding)* keep explicit off bools, strict excluded-field conflicts, primary-sibling LOCAL merge, annotation-only inventory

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
- *(archive)* query compiled corpus for summary, rows, lookup, and count
- *(archive)* compile v3 archive corpus
- *(procs)* freeze observed command outcome at begin_proc_settlement
- *(config)* retire legacy axe/config wires in sase-core for publication-services flags
- *(notifications)* resolve telegram field in core rule matcher
- *(agent-archive)* add live status-bucket match with outcome derived from bucket
- *(autonomy)* [**breaking**] remove agent awareness text and binding
- *(macros)* retire legacy-xprompt opt-out; unconditional alias acceptance
- *(launch)* retire queue_capacity_budget opt-out; unconditional capacity budgets
- *(launch)* retire typed launch-units opt-in; unconditional typed diagnostics
- *(agent)* add agent auto-restart core modules and scan wire
- *(archive)* bind corpus compile, summary, rows, lookup, and count

### Fixed

- *(plan)* tokenize the decision callout header
- *(auto-restart)* tighten classifier origin, ledger times, and error routing
- *(autonomy)* human mutations stamp mutating-surface provenance

### Other

- *(core)* remove stale flag-removal leftover line

## [0.37.2](https://github.com/sase-org/sase-core/compare/v0.37.1...v0.37.2) - 2026-10-09

### Added

- *(agent-scan)* bound index WAL growth and batch self-heal repairs

### Fixed

- *(bead)* use stable file-identity fallback on Windows

## [0.37.1](https://github.com/sase-org/sase-core/compare/v0.37.0...v0.37.1) - 2026-10-09

### Added

- *(autonomy)* core summary, sentences, mutation, and decision log
- *(autonomy)* add core record, compatibility profiles, and evaluate()
- *(beads)* unify open, close and remove mutations on one view commit
- *(bead-mutations)* unify links, +1 and snooze onto view-commit runner
- *(beads)* unify claims, ready marking and dependencies on one view commit
- *(beads)* unify create and notes mutations on one view commit
- *(tool-run)* add join_kind/join_id to live-glance wire with binding tests (sase-1ih.2)
- *(beads)* port links, +1 and snooze mutations onto the mutation view
- *(beads)* port claims, ready marking and dependencies onto the mutation view
- *(beads)* port open, close and remove onto the mutation view
- *(beads)* one mutation view with shared algorithms and full notes family
- *(beads)* direct write-through read-model publication without second sweep or snapshot
- *(auto)* fail-closed %auto grammar classifier in sase-core
- *(beads)* indexed allocation metadata, shared mutation view/publish, cached create port
- *(macro)* quote-aware paren close in completion trigger context
- *(beads)* add indexed note/update read-model path with tail-refresh write-through
- *(plan)* repair decision warning, archive, unicode, fence, and sheet contracts
- *(wait)* support wait-for-epic flip in plan resolution and directive metadata
- *(plan)* add decision sheet, summary, and prompt-block backend
- *(sase-core)* add plan decision human quote matcher with PyO3 binding
- *(sase-core)* add plan decisions resolver payload/digest/resolve with PyO3 bindings
- *(plan)* validate plan decisions grammar with Archived mode and additive wire
- *(bead)* read-model mutation groundwork for sase-1h8.13
- *(bead)* add indexed read-model query layer with Python bindings
- *(wait)* wire wait_epic_follows scan fields and dismissed-member reducer fix (sase-1h7.5)
- *(bead)* add seal-watch threshold probe and binding
- *(bead)* skip projection rewrite on event-store save; add referenced-artifact-ids query (sase-1h8.11)
- *(bead-read-model)* snapshot-plus-tail incremental refresh in sase-core
- *(bead)* report update request-order IDs and enforce create parent (sase-1h8.7)
- *(bead)* add versioned SQLite read model with freshness token and parity harness
- *(bead)* one-replay core support for in-mutation resolution and target probing
- *(wait)* add pure wait_epic_follow reducer with Python binding (sase-1h7.4)
- *(wait)* mirror wait_for_epics_of in scan wires and editor grammar (sase-1h7.3)
- *(artifact-link)* widen produced-by guidance to bead sources
- *(core)* bead board_snapshot with single-read list/ready/blocked
- *(wire)* add CreatedEpicWire to agent-meta wire
- *(bead-store)* add bead_store_fingerprint core binding with stat-only exact key
- *(beads)* one parse, one validation, no lockless-read deletes (sase-1h8.4)
- *(instructions)* instruction manifest v1 wire schema, binding, and golden fixture (sase-1h3.2)

### Fixed

- *(bead-read-model)* stop unlinking the live read-model cache under concurrent access
- *(sase-1id)* carry auto_approve_argument on AgentMetaWire; canonical %auto colon errors
- *(bead)* normalize lock_wait_ms in replay goldens and split golden case table
- *(bead-tests)* pin lock_wait_ms to zero in replay goldens
- *(triage)* point environment and bead remedies at install-venv/install-dev
- *(tests)* expect no issues.jsonl-missing warning for event-store bead reads

### Other

- *(bead)* split mutation into single-algorithm modules with replay goldens
- *(bead-read-model)* split over-cap store and tail into resume, refresh, and meta-keys modules
- *(sase-core)* add mutation replay golden coverage for all entry points
- *(beads)* run nine mutation suites in cached and replay modes
- *(sase-core)* prove bounded mutation work and every-family read-model parity
- *(bead-mutation)* add mode-parameterized dual-mode parity fixtures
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
- *(lsp)* classify enum diagnostics and drive diagnostic quick fixes
- *(lsp)* complete enum and frontmatter type values in the macro LSP
- *(macros)* carry resolved choice metadata and shared candidates
- *(macros)* flip emitted wires to macro spellings, rename LSP crate
- *(editor)* route macro input validation through shared catalog
- add macro input-type catalog, resolver, and Python bindings
- *(editor)* continue existing macro argument lists

### Fixed

- *(macros)* make sase-core green after the contract flip
- *(lsp)* land choice-wire tale: clippy named structs, invalid_macro_arg_choice rename

## [0.36.5](https://github.com/sase-org/sase-core/compare/v0.36.4...v0.36.5) - 2026-10-04

### Added

- *(agent-publication-recovery)* retry selection, page+SHA completion, and prompt status
- *(agent-session-manifest)* canonical file-set derivation and classification
- *(core)* add xprompt completion-spacer planner, binding, and LSP paren handling

## [0.36.4](https://github.com/sase-org/sase-core/compare/v0.36.3...v0.36.4) - 2026-10-03

### Added

- *(compat)* shared Rust config normalization contract
- *(memory-history)* add review state store with query and mark-reviewed
- *(core)* add memory history query and cache coverage
- *(directive)* keep legacy directive contract byte-identical with hidden macros_enabled alias
- *(core-expand)* audit residual macro terminology against starting core
- *(core-expand)* read new macro artifact filenames with legacy fallbacks
- *(core-expand)* accept macro authored keys and permanent directive aliases
- *(core-expand)* add canonical macro sources and legacy loading policy

## [0.36.3](https://github.com/sase-org/sase-core/compare/v0.36.2...v0.36.3) - 2026-10-02

### Added

- *(core-expand)* rename runtime wires toward macros with pinned legacy output
- *(core-expand)* rename catalog and editor internals toward macros with pinned legacy output
- *(core-expand)* rename modules and query shorthands toward macros
- *(xprompt)* support :: at end of line for double-colon text shorthand

## [0.36.2](https://github.com/sase-org/sase-core/compare/v0.36.1...v0.36.2) - 2026-10-01

### Added

- *(sase-1dr.5)* file history runner support in sase-core
- *(prompt-prediction)* mid-word replay metrics and eager min_prefix_chars 2 (sase-1dq.2)
- *(memory-history)* add cache-backed query layer with python bindings
- *(tool-run)* land demand record and stats report
- *(memory-history)* attribute instruction causes and build merged feed
- *(prompt_prediction)* gated current-word completion
- *(memory-history)* add subject classifier with priority list and summary
- *(memory-history)* subject identity, shim aliasing, and fixture corpus
- *(file-history)* generic git file-history index in sase-core
- *(prose-diff)* add pure sase-core prose_diff module and Python binding
- *(notifications)* 3-day archival retention and wait_checks 32-entry plus-one cap
- *(tool-run)* add stage, backtest, and pressure sections to stats report
- *(tool-run)* implement core-stats report for sase-1dm.3
- *(jinja)* engine fixes for raw blocks, inert zones, docs, and catalog
- *(notifications)* store generations, ack API, and lean unread index
- *(tool-run)* record per-run demand context, usage, and worker grants
- *(prompt-prediction)* recalibrate predict thresholds and add replay sampling
- *(prompt-prediction)* flag chop and job tribe origins as generated
- *(editor)* add jinja assist completion, scope vars, docs and hover
- *(prompt-prediction)* add sase_core prompt prediction module
- *(editor-completion)* add jinja completion bindings and tests

### Fixed

- *(file-history)* give the shallow-clone fixture an identity and run tests hermetically

## [0.36.1](https://github.com/sase-org/sase-core/compare/v0.36.0...v0.36.1) - 2026-09-30

### Added

- *(editor)* add Jinja tag scanning, completion context, and document scope
- *(notifications)* lock-held field-scoped reconcile write plus empty raw_suffix matcher parity
- *(editor)* add Rust Jinja catalog and wire types
- *(attachments)* core attachment audience policy and scanner
- *(alternation)* scan openers after literal { and adjacent paren openers
- *(tool-run)* add detached starter scope, monitor join, and sync wait budget
- *(agent-tab)* name the default tab from the local machine alias
- *(alternation)* shared scanner, binding, diagnostic, and LSP tokens
- *(tool-run)* add duration classes and inline-fit policy
- *(bead)* task +1 evidence owns its attachment manifest
- *(launch)* support mid-word and nested %{...} alternation
- *(prompt-prediction)* add per-point novel coverage and precision to sweep wire
- *(note-attachment)* add attachment wire, reducer, mutation APIs, and policy
- *(note-attachment)* add core attachment grammar, names, and media classification
- *(prompt-prediction)* add Rust prompt_prediction engine with tokenizer, n-gram corpus and backoff prediction
- *(prompt-stash)* append-only archive for every permanent stash removal
- *(tool-run)* failures store and triage stage updates
- *(core-binding)* add prompt_prediction binding module with tests

### Fixed

- *(core-attachments)* accept repeated same-text attachment tokens
- *(prompt_prediction)* salvage unlanded core-correctness patch onto origin/master
- *(goals)* land G1 ledger correctness fixes for core-fixes phase

### Other

- *(goals)* assert canonical goal ids via dir listings so ledger tests pass on macOS

## [0.36.0](https://github.com/sase-org/sase-core/compare/v0.35.1...v0.36.0) - 2026-09-28

### Added

- *(goals)* add goal ledger, fast path, and terminal renderer backend
- *(goals)* make goal a first-class builtin artifact kind in sase-core (sase-1bu.6)
- *(goal)* add goal ledger I/O in sase-core with Python bindings (sase-1bu.2)
- *(goal)* add pure goal domain model in sase-core
- *(tool-run)* add tool_run_detail projection with stage timeline and witness counts
- *(managed-tmp)* dead-launch backstop in Rust reaper wire (sase-1bf.3)
- *(tool-run)* add live glance, briefs, and node-summary projections
- *(managed-tmp-roots)* add Rust-owned registry with Py bindings (sase-1bf.1)
- *(core)* launch_scratch_liveness module with procfs probe bindings
- [**breaking**] carry agent_tab on scan wire (schema 11) and fleet contract (v7)
- [**breaking**] rename shell contracts to turn across core wires
- *(agent-tab)* core tab model with directive, typed units, and Python bindings

### Fixed

- *(sase-core)* canonicalize deepest existing ancestor in launch_scratch_liveness normalize_path
- *(launch-scratch-liveness)* exempt zombie and dead processes
- *(provider-usage)* classify Claude model-scoped weekly windows as weekly
- *(agent-scan)* tolerate both legacy and canonical index columns on rename

### Other

- *(launch-scratch-liveness)* compare canonical paths in symlink regression

## [0.35.1](https://github.com/sase-org/sase-core/compare/v0.35.0...v0.35.1) - 2026-09-27

### Added

- *(snippets)* add #{project} substitution helper, Plan variables, and LSP resolution
- *(finalizer)* implement core-run-view-detail projection content
- *(finalizer)* implement core-run-view-model run_view module
- *(agent-scan)* add tolerant finalizer_status summary to scan wire

## [0.35.0](https://github.com/sase-org/sase-core/compare/v0.34.73...v0.35.0) - 2026-09-27

### Added

- *(prompt-stash)* transactional stash trash lifecycle in Rust core
- *(tool-run)* add versioned receipts opportunity report in Rust core
- *(continuation)* accept-policy wires for verdict completion (sase-1ah.6)
- *(beads)* persist and index the bead creation reason
- *(core)* alternation-aware model shortcut accept with protected branch targets
- *(tool-run)* add schema-1 receipt contract and durable store
- *(axe)* add declaring-source contract to AXE inventory entries
- *(bead)* record close attribution and close facts in touch index
- *(core)* [**breaking**] canonicalize agent-session contracts
- *(queue)* resolve capacity multipliers at admission
- *(queue)* parse and format %queue <M>x capacity multipliers
- Rust queue contract accepts authored zero weight (sase-198.1)
- *(bead)* add note_index touch index with note preview (schema 2)
- *(triage)* pure classification, verdict, stage/settle, and failures aggregation
- *(triage)* durable failure items, extractors, normalization, and extract/record/show bindings
- *(agent-scan)* agent_session candidate filter for the artifact index (sase-18e.2)
- *(cleanup)* add runner_is_live to cleanup target wire (schema 4->5)
- *(command-line)* CommandLineGrammar resolver and sase adapter
- *(procs)* command-line proc tag retention bucket in Rust store
- *(tool-run)* add reservation, claim, stop requests, and owner-aware settlement
- *(artifact-links)* add projection-only awaits/awaited-by relation
- *(core)* additive agent-session rename for scan, runtime, lifecycle, runner, and stats wires
- *(core)* additive agent-session rename for identity, launch, holds, and editor surfaces
- *(provider-usage)* support per-provider minimum freshness floor in usage indicator projection
- [**breaking**] adaptive admission policy for provider usage
- *(core)* durable per-clan record store with scan overlay and bindings
- [**breaking**] reason-aware adaptive refresh-attempt policy for provider usage
- *(fleet)* settle exact mutate receipts, overlay fresh launches, retain killed rows

### Fixed

- *(fleet)* recheck stale workspace claims before excluding live rows
- *(core)* remove adjacent model directives with disjoint edits
- *(core)* restore target-position project-tag selection and LSP edits
- *(triage)* match possible owners on file identity
- *(editor)* offer session candidates for the %id session value role
- *(core)* accept pre-contract v2 agent relationship batches
- *(core)* keep pre-contract artifact indexes and saved groups readable
- *(continuation)* scope seal checks to repos with a decision
- *(bead)* keep published bead ids stable when relocating duplicate creations
- *(core)* race-free clan record cache and keep-8 no-op merges
- *(core)* project-tag accept line-join, macOS test, and tag cleanups
- *(core)* project-tag core fixes for bead sase-16n.11.1

### Other

- *(fleet)* add catalog and binding terminal-flag coverage
- *(core)* retarget editor text and classify remaining shell hits to turn vocabulary
- *(core)* rename fleet runtime shell wires to turn vocabulary
- *(core)* rename proc-shell store, launch, and hold wires to named-proc vocabulary
- *(agent_scan)* rename session shell wires to session turn wires
- *(agent-session)* drop the last agent-family prose in core contracts
- *(core)* sweep remaining agent-family spellings to agent session
- *(fleet)* rename family to agent session with session key acceptance

## [0.34.73](https://github.com/sase-org/sase-core/compare/v0.34.72...v0.34.73) - 2026-09-23

### Added

- *(query)* support * wildcards in string property values
- *(lsp)* sase-xprompt-lsp project tag support
- *(projects)* casefold project ref collision warnings and reserve home
- *(core-tags)* add project_tag scan/resolve/expand/accept with catalog wire v5
- *(tool)* add tool_run observe core, reap wire types, and telemetry binding
- *(services)* sticky crash-loop, proc restart requests, fatal config layers
- *(fast-loop)* unify features via workspace-hack, add drift gate, just fast, true MSRV 1.89

### Fixed

- *(beads)* order-preserving event-stream merge with pure-reorder tolerance
- *(fleet-attention)* lift 200-row cap from attention inventory, pre-filter gateway rows

### Other

- *(core)* agent guide, provider shims, module map, README

## [0.34.72](https://github.com/sase-org/sase-core/compare/v0.34.71...v0.34.72) - 2026-09-22

### Added

- *(plan)* add bead show validation for plan guard

## [0.34.71](https://github.com/sase-org/sase-core/compare/v0.34.70...v0.34.71) - 2026-09-21

### Added

- *(provider-usage)* add agy usage normalizer and Gemini weekly anchor rule
- *(notifications)* add undismiss transition to core store and wire format
- *(bead)* reduce event streams into an actor-keyed touch index
- *(notifications)* dismiss row-owned settlement rows by exact agent key
- *(sase-core)* gate procfs process-identity token to Linux

### Fixed

- *(sase-core)* make macOS CI leg blocking and fix canonicalization test
- *(xprompt-lsp)* echo catalog definition paths verbatim in go-to-definition URIs
- *(sase-core)* reconcile canonicalized paths across sase_core and bindings
- *(sase-core)* harden managed_tmp reap-root guard and disarm guard test
- *(tool-run)* reclaim quarantined stores under the log retention horizon

### Other

- *(sase-core)* split notification_store_parity test into behavior-area modules
- *(sase-core)* split runner_capacity into module tree
- *(sase-core)* split editor directive into metadata, contract, candidate, context modules
- *(sase-core)* split provider_usage tests into tests/ directory
- *(sase-core)* split tool_run store into connection, lifecycle, query, retention modules
- *(sase-core)* split bead events into wire, import, reduction, merge modules
- *(agent_stats)* split run.rs into run/ module tree
- *(bead)* split bead cli.rs into bead/cli module tree
- *(xprompt_catalog)* split 4850-line module into <=875-line tree
- *(editor)* split completion.rs into source-keyed module tree
- *(sase-core)* split agent_launch/mod.rs into <=1500 line modules
- *(sase-core)* split fleet_contract into module tree
- *(bead)* split 11kloc mutation.rs into domain module tree
- *(agent_scan)* split 13kloc index.rs into domain module tree
- *(sase_core_py)* split 35kloc lib.rs into domain module tree

## [0.34.70](https://github.com/sase-org/sase-core/compare/v0.34.69...v0.34.70) - 2026-09-20

### Added

- *(provider_usage)* normalize Muse subscription usage and classify its weekly window

## [0.34.69](https://github.com/sase-org/sase-core/compare/v0.34.68...v0.34.69) - 2026-09-20

### Fixed

- *(fleet)* present completed root-less plan-chain families and drop marker-less records

## [0.34.68](https://github.com/sase-org/sase-core/compare/v0.34.67...v0.34.68) - 2026-09-20

### Added

- *(tool-run)* apply the aggregate log_max_bytes retention target

## [0.34.67](https://github.com/sase-org/sase-core/compare/v0.34.66...v0.34.67) - 2026-09-20

### Added

- *(fleet)* derive owner presentation facts in core and bump contract to v5

## [0.34.66](https://github.com/sase-org/sase-core/compare/v0.34.65...v0.34.66) - 2026-09-19

### Added

- *(tool-run)* persist canonical before/after fingerprints on finish

## [0.34.65](https://github.com/sase-org/sase-core/compare/v0.34.64...v0.34.65) - 2026-09-19

### Added

- *(fleet)* share family-shell classifier and assemble catalog in core

## [0.34.64](https://github.com/sase-org/sase-core/compare/v0.34.63...v0.34.64) - 2026-09-19

### Added

- *(gateway)* advertise fleet_contract_schema_version independently of capabilities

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

## [0.34.58](https://github.com/sase-org/sase-core/compare/v0.34.57...v0.34.58) - 2026-09-19

### Added

- *(fleet)* expose owner-resolved presentation facts

## [0.34.57](https://github.com/sase-org/sase-core/compare/v0.34.56...v0.34.57) - 2026-09-18

### Added

- *(sudo)* retain optional remote handoff metadata on attempts

## [0.34.56](https://github.com/sase-org/sase-core/compare/v0.34.55...v0.34.56) - 2026-09-18

### Added

- *(agent-scan)* add default-off Agents-list projection mode

### Added

- *(sudo)* retain optional remote handoff metadata on version-1 attempts
- *(agent-scan)* add default-off Agents-list projection that hydrates only loader-projectable index rows

## [0.34.55](https://github.com/sase-org/sase-core/compare/v0.34.54...v0.34.55) - 2026-09-18

### Fixed

- *(fleet)* honor owner dismissal and strong host liveness in the served set

## [0.34.54](https://github.com/sase-org/sase-core/compare/v0.34.53...v0.34.54) - 2026-09-18

### Added

- *(sudo)* add completion authorization core contracts

## [0.34.53](https://github.com/sase-org/sase-core/compare/v0.34.52...v0.34.53) - 2026-09-18

### Added

- *(finalizer)* select remaining declared repos after repair
- *(bead)* add atomic bulk link-projection mutation
- *(wait)* add hood directive contract
- *(sudo)* preserve detached runner ownership and live output

### Added

- *(bead)* add atomic bulk link-projection mutation

## [0.34.52](https://github.com/sase-org/sase-core/compare/v0.34.51...v0.34.52) - 2026-09-18

### Added

- *(sudo)* add detached runner execution
- *(editor)* support hold completion roles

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

## [0.34.47](https://github.com/sase-org/sase-core/compare/v0.34.46...v0.34.47) - 2026-09-17

### Fixed

- *(core)* support linked repo redirects

## [0.34.46](https://github.com/sase-org/sase-core/compare/v0.34.45...v0.34.46) - 2026-09-17

### Added

- *(service)* add restart and state core

### Fixed

- *(config)* preserve legacy routine timeout mutation sources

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
- *(lsp)* complete xprompt semantic token coverage
- *(agent-launch)* parse proc queue directives
- *(agent-hold)* add durable hold store
- add xprompt argument span grammar
- *(agent-launch)* add static conditional segment filtering
- *(artifact-ref)* add job alias for chop refs
- plan double-colon argument edits
- *(axe)* normalize routine/job config names
- *(machine-setup)* add machine init review policy
- *(disk)* add inventory classification contract

### Fixed

- *(axe)* canonicalize routine diagnostic templates
- *(config)* preserve axe source edit paths
- *(editor)* expose static directive argument spans
- *(editor)* preserve open argument spans
- *(agent-hold)* enforce hold boundary semantics
- *(core)* enforce cleanup safety contracts
- *(objects)* guard existing borrower repoints
- *(provider-usage)* let reminders yield to cadence
- *(retention)* harden artifact run pruning safety

## [0.34.35](https://github.com/sase-org/sase-core/compare/v0.34.34...v0.34.35) - 2026-09-15

### Added

- *(bead)* add target routing policy

## [0.34.34](https://github.com/sase-org/sase-core/compare/v0.34.33...v0.34.34) - 2026-09-15

### Added

- *(xprompt)* expose skill definition resolution

## [0.34.33](https://github.com/sase-org/sase-core/compare/v0.34.32...v0.34.33) - 2026-09-15

### Fixed

- *(procs)* fail closed on incomplete runtime stores

## [0.34.32](https://github.com/sase-org/sase-core/compare/v0.34.31...v0.34.32) - 2026-09-15

### Fixed

- *(fleet)* suppress terminal family member rows

## [0.34.31](https://github.com/sase-org/sase-core/compare/v0.34.30...v0.34.31) - 2026-09-15

### Fixed

- *(managed-tmp)* report cleanup outcomes

## [0.34.30](https://github.com/sase-org/sase-core/compare/v0.34.29...v0.34.30) - 2026-09-15

### Fixed

- *(artifact-ref)* reject home source paths

## [0.34.29](https://github.com/sase-org/sase-core/compare/v0.34.28...v0.34.29) - 2026-09-15

### Fixed

- *(fleet)* accept compatible capability summaries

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

### Fixed

- *(fleet_contract)* accept explicit zero queue weight in scan and validation

## [0.34.26](https://github.com/sase-org/sase-core/compare/v0.34.25...v0.34.26) - 2026-09-14

### Added

- *(fleet)* publish queue capacity in summaries
- *(gate_decision)* add durable decision-acceptance policy and binding

## [0.34.25](https://github.com/sase-org/sase-core/compare/v0.34.24...v0.34.25) - 2026-09-14

### Added

- *(fleet)* publish remote renderer parity fields
- *(runner_capacity)* accept explicit zero-weight capacity records
- *(agent_scan)* add core index module and Python bindings for gate-shell lookup
- *(continuation)* plan ancestry retention and resume-adoption decisions
- *(artifact-ref)* add the one link-location grammar
- *(agent-scan)* preserve canonical queue capacity through scan and editor
- Finish safe disk-pressure reaping in the Rust core (sase-zn.9.2)

### Fixed

- *(provider_usage)* make indicator projection order deterministic
- *(continuation)* decouple retention run cap from MAX_NODES via new MAX_RETENTION_RUNS constant
- *(managed-tmp)* make statvfs math and ErrorKind import portable to macOS
- *(editor)* honor queue flag in directive completion
- *(agent-scan)* project every live machine value into candidate filters
- *(agent-scan)* discover source dirs before claiming complete history

### Fixed

- *(agent-scan)* project every live index-resident machine value into candidate
  selection, including a conflicting `imported_source_owner.machine_name`, and
  keep family/clan/workflow relatives of machine matches so tree-aware filters
  never under-select.

- *(agent-scan)* treat indexed full history as complete only after source-directory
  discovery, drop deleted rows instead of serving stale `record_json`, and bound
  marker-signature work once that reconciliation has settled.

### Added

- Split colon and GitHub-style line locations off document links
  (`split_link_location`), accept `L12C5` / `L12-40` fragments, and keep
  those suffixes inside scanned file-path spans.

- Preserve canonical `queue_capacity` through agent-scan metadata, waiting
  markers, launch wires, and indexed records, including legacy and dual
  spellings, persisted-zero drain translation, and flag-aware `%queue`
  editor suggestions.

## [0.34.24](https://github.com/sase-org/sase-core/compare/v0.34.23...v0.34.24) - 2026-09-12

### Added

- *(agent-scan)* filter full-history index candidates

## [0.34.23](https://github.com/sase-org/sase-core/compare/v0.34.22...v0.34.23) - 2026-09-12

### Fixed

- *(fleet)* honor dismissals of definitively dead agent records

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

- *(provider-priority)* add pool eligibility and reservation policy operations

## [0.34.19](https://github.com/sase-org/sase-core/compare/v0.34.18...v0.34.19) - 2026-09-12

### Added

- Shared bead decision contract (sase-zq.1)

### Added

- *(bead-action)* add explicit close/keep policy and assigned-bead finalizer context

## [0.34.18](https://github.com/sase-org/sase-core/compare/v0.34.17...v0.34.18) - 2026-09-12

### Added

- *(continuation)* add ordinary delivery reservation transitions

## [0.34.17](https://github.com/sase-org/sase-core/compare/v0.34.16...v0.34.17) - 2026-09-12

### Added

- *(continuation)* freeze validated monitor outcome policies

## [0.34.16](https://github.com/sase-org/sase-core/compare/v0.34.15...v0.34.16) - 2026-09-12

### Fixed

- *(continuation)* allow long monitor commands

## [0.34.15](https://github.com/sase-org/sase-core/compare/v0.34.14...v0.34.15) - 2026-09-11

### Added

- *(agent-scan)* expose monitor workflow metadata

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

## [0.34.9](https://github.com/sase-org/sase-core/compare/v0.34.8...v0.34.9) - 2026-09-11

### Added

- Bound continuation context without losing instructions (sase-zl.10)

## [0.34.8](https://github.com/sase-org/sase-core/compare/v0.34.7...v0.34.8) - 2026-09-11

### Added

- *(gate-followup)* classify settled coder-handoff recovery

### Added

- *(gate-followup)* classify settled gate coder-handoff disposition and recovery

## [0.34.7](https://github.com/sase-org/sase-core/compare/v0.34.6...v0.34.7) - 2026-09-11

### Fixed

- *(agent-launch)* preserve per-unit workspace refs and remote dispatch through typed admission

## [0.34.6](https://github.com/sase-org/sase-core/compare/v0.34.5...v0.34.6) - 2026-09-11

### Added

- *(continuation)* expose stable replay blocks
- *(continuation)* validate launch requester continuations

## [0.34.5](https://github.com/sase-org/sase-core/compare/v0.34.4...v0.34.5) - 2026-09-11

### Fixed

- add sidecar publication policy

## [0.34.4](https://github.com/sase-org/sase-core/compare/v0.34.3...v0.34.4) - 2026-09-11

### Fixed

- *(bead)* repair projection receipt convergence

## [0.34.3](https://github.com/sase-org/sase-core/compare/v0.34.2...v0.34.3) - 2026-09-11

### Added

- Define the Rust continuation and result contracts (sase-zl.2)

## [0.34.2](https://github.com/sase-org/sase-core/compare/v0.34.1...v0.34.2) - 2026-09-11

### Fixed

- *(artifact-links)* require durable bead history receipt

## [0.34.1](https://github.com/sase-org/sase-core/compare/v0.34.0...v0.34.1) - 2026-09-11

### Fixed

- *(agent-launch)* preserve prose code-directive mentions

## [0.34.0](https://github.com/sase-org/sase-core/compare/v0.33.0...v0.34.0) - 2026-09-11

### Added

- *(fleet)* expose queue weight metadata
- *(agent_scan)* add capacity_only fast path to scanner
- *(notifications)* compact old dismissed rows
- *(fleet)* bound owner-side presentation and derive honest freshness
- *(agent-scan)* add runner_claim_owner_key wire field and lineage lookup
- *(artifact-links)* add publication ownership receipts
- *(beads)* project artifact links by edge receipt
- *(artifact-links)* add cutover recovery policy
- *(fleet)* add catalog snapshot history

### Fixed

- *(runner-capacity)* repair weighted claim lineage
- *(artifact-links)* expose stable producer identity helpers
- *(agent-scan)* backfill dismissed family identities
- *(query)* quote canonical property values
- *(fleet)* keep owner-produced display intent presentable
- *(agent-scan)* reconcile unloaded dismissed families
- *(release)* add gateway version metadata for release-plz

### Other

- release recovery: v0.33.0 was tagged from a tree whose `sase_gateway` workspace dependency had no `version` field, so release-plz could not repackage its own release baseline and every run after it failed. This version was set manually (`manual-version`) to move past that tag.

## [0.33.0](https://github.com/sase-org/sase-core/compare/v0.32.61...v0.33.0) - 2026-09-10

### Added

- add usage indicator policy projection
- *(core)* land native PatchWire parser and shared-format conversion contracts
- *(core)* add weighted queue capacity contracts
- *(agent-launch)* add predecessor wait binding
- *(editor)* [**breaking**] use equals model shortcuts

### Fixed

- *(gateway)* settle fleet launches durably

### Other

- *(migration)* classify legacy patch heading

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

- *(core)* add machine-setup Tailnet discovery and enrollment reconciliation policy
- *(core)* derive followed-batch singleton-to-family follow promotions

## [0.32.50](https://github.com/sase-org/sase-core/compare/v0.32.49...v0.32.50) - 2026-09-09

### Added

- *(core)* add shared %queue/%q contract behind queue_directive flag

## [0.32.49](https://github.com/sase-org/sase-core/compare/v0.32.48...v0.32.49) - 2026-09-08

### Fixed

- *(provider)* widen disable lock wait

## [0.32.48](https://github.com/sase-org/sase-core/compare/v0.32.47...v0.32.48) - 2026-09-08

### Added

- *(core)* add artifact_link_eligibility policy module
- *(core)* decide managed origin reconciliation

### Fixed

- *(model-alias)* exclude jinja shortcut regions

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

### Added

- *(editor)* drop the removed remote_dispatch directive gate (sase-xe)

### Fixed

- *(artifact-ref)* make document source resolution repository-owned

### Fixed

- *(artifact-ref)* make document-owned source resolution honor source
  directories, same-repository stale-checkout fallback, directories,
  revision proof, and optional owner path filters

## [0.32.40](https://github.com/sase-org/sase-core/compare/v0.32.39...v0.32.40) - 2026-09-07

### Added

- *(artifact-ref)* resolve document-owned source paths by repository identity

## [0.32.39](https://github.com/sase-org/sase-core/compare/v0.32.38...v0.32.39) - 2026-09-07

### Added

- *(notifications)* add plus-one entries, dedup key, and create-or-plus-one upsert

### Added

- *(notifications)* add plus-one entries, dedup key, and create-or-plus-one upsert

## [0.32.38](https://github.com/sase-org/sase-core/compare/v0.32.37...v0.32.38) - 2026-09-07

### Added

- *(provider-usage)* add observation and public read contracts
- Move Telegram to the shared pending-action API (sase-x7.4)

### Added

- *(provider-usage)* add subscription capacity observation and public read contracts

## [0.32.37](https://github.com/sase-org/sase-core/compare/v0.32.36...v0.32.37) - 2026-09-07

### Added

- *(source-language)* add pager language policy and wire API
- *(fleet)* add attention contract, gateway routes, and federation ops

### Other

- Fix sase-core Clippy CI failures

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

## [0.32.31](https://github.com/sase-org/sase-core/compare/v0.32.30...v0.32.31) - 2026-09-06

### Added

- *(gateway)* add fleet read API

## [0.32.30](https://github.com/sase-org/sase-core/compare/v0.32.29...v0.32.30) - 2026-09-06

### Added

- *(fleet)* add follow reconciliation contracts

## [0.32.29](https://github.com/sase-org/sase-core/compare/v0.32.28...v0.32.29) - 2026-09-06

### Fixed

- *(beads)* align link mutation replay projection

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

- *(migration)* add the temporary offline migration kit wire contract

## [0.32.24](https://github.com/sase-org/sase-core/compare/v0.32.23...v0.32.24) - 2026-09-05

### Added

- *(prompt)* add prompt archive inventory

## [0.32.23](https://github.com/sase-org/sase-core/compare/v0.32.22...v0.32.23) - 2026-09-05

### Other

- *(agent-identity)* remove legacy import bindings

## [0.32.22](https://github.com/sase-org/sase-core/compare/v0.32.21...v0.32.22) - 2026-09-05

### Added

- *(query)* prefix-match sha field values in the evaluator

## [0.32.21](https://github.com/sase-org/sase-core/compare/v0.32.20...v0.32.21) - 2026-09-04

### Added

- *(axe_chop)* add trigger provider config, decision, and wire types

## [0.32.20](https://github.com/sase-org/sase-core/compare/v0.32.19...v0.32.20) - 2026-09-04

### Added

- *(agent)* persist imported_source_owner through scan wire

## [0.32.19](https://github.com/sase-org/sase-core/compare/v0.32.18...v0.32.19) - 2026-09-04

### Added

- *(agent-archive)* validate archive capabilities

## [0.32.18](https://github.com/sase-org/sase-core/compare/v0.32.17...v0.32.18) - 2026-09-04

### Added

- *(agent)* add typed owner identity core APIs

## [0.32.17](https://github.com/sase-org/sase-core/compare/v0.32.16...v0.32.17) - 2026-09-03

### Added

- nonical ref to row resolution rules in sase-core (sase-w3.1)

## [0.32.16](https://github.com/sase-org/sase-core/compare/v0.32.15...v0.32.16) - 2026-08-29

### Fixed

- *(directives)* bound unterminated argument ranges

## [0.32.15](https://github.com/sase-org/sase-core/compare/v0.32.14...v0.32.15) - 2026-08-29

### Fixed

- *(agent-launch)* transfer workspace claim names

## [0.32.14](https://github.com/sase-org/sase-core/compare/v0.32.13...v0.32.14) - 2026-08-28

### Fixed

- *(agent-scan)* give the windowed completed tier its own budget

### Fixed

- *(agent-scan)* give the windowed completed tier its own `window_limit` budget

## [0.32.13](https://github.com/sase-org/sase-core/compare/v0.32.12...v0.32.13) - 2026-08-28

### Fixed

- *(agent-scan)* derive missing finished_at from stopped_at

### Fixed

- *(agent-scan)* derive missing `finished_at` from `stopped_at` at index time (schema v25)

## [0.32.12](https://github.com/sase-org/sase-core/compare/v0.32.11...v0.32.12) - 2026-08-27

### Added

- *(agent-scan)* support windowed index reads

## [0.32.11](https://github.com/sase-org/sase-core/compare/v0.32.10...v0.32.11) - 2026-08-27

### Added

- *(agent-scan)* project list-shaped artifact records

## [0.32.10](https://github.com/sase-org/sase-core/compare/v0.32.9...v0.32.10) - 2026-08-27

### Added

- *(agent-scan)* add read-only index opens and a VACUUM binding

### Other

- *(agent-scan)* marshal artifact index directly to Python

## [0.32.9](https://github.com/sase-org/sase-core/compare/v0.32.8...v0.32.9) - 2026-08-27

### Added

- *(agent-scan)* fold monitor_*/gate_* wire fields into nested family_shell at schema v7

## [0.32.8](https://github.com/sase-org/sase-core/compare/v0.32.7...v0.32.8) - 2026-08-26

### Added

- *(artifact-links)* add projection relation builtins

## [0.32.7](https://github.com/sase-org/sase-core/compare/v0.32.6...v0.32.7) - 2026-08-26

### Added

- scan gate shell read metadata

## [0.32.6](https://github.com/sase-org/sase-core/compare/v0.32.5...v0.32.6) - 2026-08-26

### Added

- *(plan)* allow transient links frontmatter
- *(bead-links)* track link direction and uses count in bead-owned link events

### Fixed

- restore sase-core check gate

## [0.32.5](https://github.com/sase-org/sase-core/compare/v0.32.4...v0.32.5) - 2026-08-25

### Added

- *(artifact-link)* add relation module for link relation queries

## [0.32.4](https://github.com/sase-org/sase-core/compare/v0.32.3...v0.32.4) - 2026-08-25

### Added

- *(bead)* add NoteEdited/NoteRemoved events and note edit/remove mutations

### Fixed

- *(query)* widen boolean tokenizer values

## [0.32.3](https://github.com/sase-org/sase-core/compare/v0.32.2...v0.32.3) - 2026-08-24

### Added

- *(glossary)* add source-backed wire v2

## [0.32.2](https://github.com/sase-org/sase-core/compare/v0.32.1...v0.32.2) - 2026-08-24

### Fixed

- *(bead)* preserve legacy event-stream byte prefixes when appending JSONL writes

## [0.32.1](https://github.com/sase-org/sase-core/compare/v0.32.0...v0.32.1) - 2026-08-24

### Added

- *(bead)* default the notes column to an empty structured list

## [0.32.0](https://github.com/sase-org/sase-core/compare/v0.31.14...v0.32.0) - 2026-08-24

### Added

- *(bead)* [**breaking**] store notes as structured records

## [0.31.14](https://github.com/sase-org/sase-core/compare/v0.31.13...v0.31.14) - 2026-08-24

### Added

- *(memory)* support core and reference memory tiers

## [0.31.13](https://github.com/sase-org/sase-core/compare/v0.31.12...v0.31.13) - 2026-08-24

### Added

- *(agent-launch)* add base_env to proc runtime wire contract

## [0.31.12](https://github.com/sase-org/sase-core/compare/v0.31.11...v0.31.12) - 2026-08-24

### Added

- *(finalizer)* add typed deferral reason and non-failing Deferred status

### Other

- *(xprompt)* parse the shared text-block argument corpus

## [0.31.11](https://github.com/sase-org/sase-core/compare/v0.31.10...v0.31.11) - 2026-08-24

### Fixed

- *(xprompt)* close [[...]] blocks at terminator-position ]]

## [0.31.10](https://github.com/sase-org/sase-core/compare/v0.31.9...v0.31.10) - 2026-08-24

### Added

- *(agent-launch)* preserve grouped identity on typed AgentUnitWire

### Fixed

- *(xprompt)* close `[[...]]` argument text blocks at terminator-position `]]` in the editor, directive, and agent-launch scanners
- *(xprompt)* decode `+` to a space only for bare colon arguments
- *(agent-launch)* preserve `%id` grouping keywords and `%clan` through typed planning

## [0.31.9](https://github.com/sase-org/sase-core/compare/v0.31.8...v0.31.9) - 2026-08-23

### Added

- Proc metadata changes

## [0.31.8](https://github.com/sase-org/sase-core/compare/v0.31.7...v0.31.8) - 2026-08-23

### Added

- *(vcs)* classify commit types

## [0.31.7](https://github.com/sase-org/sase-core/compare/v0.31.6...v0.31.7) - 2026-08-23

### Added

- *(query)* port bare-boolean flags and host bound keys

## [0.31.6](https://github.com/sase-org/sase-core/compare/v0.31.5...v0.31.6) - 2026-08-23

### Added

- *(completion)* thread configured UTC offset into commit-age display

## [0.31.5](https://github.com/sase-org/sase-core/compare/v0.31.4...v0.31.5) - 2026-08-23

### Added

- *(agent-launch)* add native %proc dispatch helpers

### Fixed

- false invalid-if-form diagnostic (sase-s6.8)
- Clippy error

### Added

- *(agent-launch)* native `%proc` dispatch helpers: private 0600 scripts,
  sanitized proc environment, duration/cwd/workspace policy, and additive
  `xprompt_proc` proc-store metadata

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

- *(editor)* gated `%if`/`%proc` directive contract, `CodeValue` wire, and
  CommonMark directive-owned fence scanner shared by launch and editor
  surfaces
- *(xprompt)* internal `type: code` input (parsed, not advertised)
- *(agent-launch)* durable launch-admission journal, dispatch fingerprints,
  wait-aware next-action planner, and per-unit result summary wires
- *(agent-launch)* sandboxed `%if` condition evaluator with versioned
  `SASE_CONDITION_CONTEXT`, private 0600 scripts, process-group timeout,
  and exit 0/1/other classification

## [0.31.2](https://github.com/sase-org/sase-core/compare/v0.31.1...v0.31.2) - 2026-08-22

### Other

- *(changelog)* describe 0.31.0 as a metadata follow-up

## [0.31.1](https://github.com/sase-org/sase-core/compare/v0.31.0...v0.31.1) - 2026-08-22

### Fixed

- *(bead)* allow land-only epic work plans

## [0.31.0](https://github.com/sase-org/sase-core/compare/v0.30.0...v0.31.0) - 2026-08-22

### Changed

- *(release)* metadata and crate-version follow-up; runtime code is unchanged
  from 0.30.0

## [0.30.0](https://github.com/sase-org/sase-core/compare/v0.29.13...v0.30.0) - 2026-08-22

### Added

- *(agent-cleanup)* [**breaking**] add monitor cleanup side effects

### Added

- *(agent-cleanup)* classify live monitors as a dedicated kill kind with
  typed monitor-stop intents, ownership cascade, and schema version 4

## [0.29.13](https://github.com/sase-org/sase-core/compare/v0.29.12...v0.29.13) - 2026-08-22

### Added

- *(bead)* return provenance-bearing artifact-link rows from one detail read

### Added

- *(bead)* return provenance-bearing artifact-link neighborhood rows from one
  detail read, with an `include_links` fast path that skips the extra
  projection

## [0.29.12](https://github.com/sase-org/sase-core/compare/v0.29.11...v0.29.12) - 2026-08-22

### Added

- *(agent-scan)* persist optional monitor_next_model

## [0.29.11](https://github.com/sase-org/sase-core/compare/v0.29.10...v0.29.11) - 2026-08-22

### Fixed

- *(editor)* expose final directive completions

## [0.29.10](https://github.com/sase-org/sase-core/compare/v0.29.9...v0.29.10) - 2026-08-21

### Added

- *(finalizer)* validate unique increasing attempt ledgers
- *(editor)* expose final directive completion

### Fixed

- *(finalizer)* hide final directive name completion

## [0.29.9](https://github.com/sase-org/sase-core/compare/v0.29.8...v0.29.9) - 2026-08-21

### Added

- *(finalizer)* validate and authenticate resolved plan digests

### Added

- *(finalizer)* validate unique increasing attempt ledgers and coherent terminal status
- *(finalizer)* validate and authenticate a resolved plan against an independently held digest

## [0.29.8](https://github.com/sase-org/sase-core/compare/v0.29.7...v0.29.8) - 2026-08-21

### Added

- *(editor)* add finalizer catalog completion and LSP contract

### Added

- *(editor)* add a versioned finalizer-catalog helper contract and selector-aware `%final` candidates
- *(lsp)* cache finalizer catalogs independently and convert values through a dedicated LSP path

## [0.29.7](https://github.com/sase-org/sase-core/compare/v0.29.6...v0.29.7) - 2026-08-21

### Fixed

- *(editor)* hide final directive from name completions

## [0.29.6](https://github.com/sase-org/sase-core/compare/v0.29.5...v0.29.6) - 2026-08-21

### Added

- *(core)* add versioned feature-flag preference store
- *(completion)* share model filtering with bindings and LSP
- *(finalizer)* add shared finalizer protocol
- *(task_type)* add optional create_refusal on catalog wire
- *(editor)* drive xprompt LSP directive completion from the shared contract
- *(prompt_stash)* add optional cursor metadata on stash rows
- *(editor)* add canonical xprompt directive completion contract

### Fixed

- *(clippy)* use Option::unwrap_or in pull-request URL parser
- *(artifact-ref)* allow xprompt argument delimiters
- *(stats)* correct runner occupancy monitor peaks
- repair core storage identity contracts

### Added

- *(feature_flag_state)* add a versioned, locked, atomic machine-state store for
  persistent feature-flag booleans
- *(editor)* expand the xprompt directive completion contract with syntax forms,
  keyword conflicts, value-provider roles, a grammar-aware classifier, and
  shared static/dynamic candidate builders (including `%wait bead=` and bead
  ranking)
- *(sase_core_rs)* bind `directive_contract`, `directive_completion_context`,
  and `directive_completion_candidates`
- *(prompt_stash)* optional bundle-local cursor metadata on stash rows
- *(editor)* extend the editor helper agent-catalog wire with optional bounded
  bead rows and drive xprompt LSP directive completion from the shared contract

## [0.29.5](https://github.com/sase-org/sase-core/compare/v0.29.4...v0.29.5) - 2026-08-20

### Added

- *(bead)* add bead_add_link and bead_remove_link mutations

### Fixed

- *(bead)* allow clippy::too_many_arguments on bead_add_link

## [0.29.4](https://github.com/sase-org/sase-core/compare/v0.29.3...v0.29.4) - 2026-08-20

### Added

- *(snippet_catalog)* add trigger validation, call graph, and diagnostics

### Added

- *(snippet_catalog)* add trigger validation, call graph, and missing/cycle diagnostics to `compose_snippet_catalog`

## [0.29.3](https://github.com/sase-org/sase-core/compare/v0.29.2...v0.29.3) - 2026-08-20

### Added

- *(artifact_link)* add link-row types, managed tables, and bead events

### Added

- *(artifact_link)* add v2 link-row wire types, the closed relation registry, `ManagedTableBlock`, top-anchored Links tables, companion paths, the `links:` frontmatter inlet, and bead `LinkAdded`/`LinkRemoved` events

## [0.29.2](https://github.com/sase-org/sase-core/compare/v0.29.1...v0.29.2) - 2026-08-19

### Fixed

- *(agent_cleanup)* dismiss clan family members and monitors directly

## [0.29.1](https://github.com/sase-org/sase-core/compare/v0.29.0...v0.29.1) - 2026-08-19

### Added

- *(provider_disable)* add hard/soft mode to the disable wire

## [0.29.0](https://github.com/sase-org/sase-core/compare/v0.28.0...v0.29.0) - 2026-08-19

### Added

- *(bead)* [**breaking**] delete the flag issue type
- *(agent_launch)* add pure workspace-occupant conflict decision
- *(bead)* persist task_type_fields on bead update
- *(task_type)* drop flag from reserved task-type slugs

### Fixed

- *(agent_stats)* count family shells in historical runner occupancy

### Removed

- *(bead)* [**breaking**] delete the `flag` issue type, `BeadFlagWire`, and `flag(...)` create grammar

### Changed

- *(task_type)* drop `flag` from reserved task-type slugs so a project may claim it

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

## [0.27.17](https://github.com/sase-org/sase-core/compare/v0.27.16...v0.27.17) - 2026-08-16

### Added

- *(beads)* exclude flags from external ref ownership

## [0.27.16](https://github.com/sase-org/sase-core/compare/v0.27.15...v0.27.16) - 2026-08-16

### Other

- *(bead)* write only changed event streams

## [0.27.15](https://github.com/sase-org/sase-core/compare/v0.27.14...v0.27.15) - 2026-08-16

### Added

- *(provider_disable)* add atomic first-writer disable
- *(editor)* pass through agent-family completion documentation

### Added

- *(provider_disable)* add atomic first-writer set that leaves an active record unchanged

## [0.27.14](https://github.com/sase-org/sase-core/compare/v0.27.13...v0.27.14) - 2026-08-16

### Added

- *(bead)* add flag issue type and BeadFlagWire

## [0.27.13](https://github.com/sase-org/sase-core/compare/v0.27.12...v0.27.13) - 2026-08-16

### Added

- *(agent_scan)* project alias trails and query bounded alias history

### Added

- *(bead)* add `IssueTypeWire::Flag`, `BeadFlagWire`, and flag-type SQLite migration
- *(agent_scan)* project launch-time model-alias trails in schema 22 and query bounded alias history

## [0.27.12](https://github.com/sase-org/sase-core/compare/v0.27.11...v0.27.12) - 2026-08-16

### Added

- *(workspace_lease)* add operational lease eligibility and policy kinds

## [0.27.11](https://github.com/sase-org/sase-core/compare/v0.27.10...v0.27.11) - 2026-08-16

### Fixed

- *(bead)* make issue_updated resolution round-trip stable

## [0.27.10](https://github.com/sase-org/sase-core/compare/v0.27.9...v0.27.10) - 2026-08-16

### Added

- add perf log aggregation query

## [0.27.9](https://github.com/sase-org/sase-core/compare/v0.27.8...v0.27.9) - 2026-08-15

### Added

- parse and resolve output-variable selectors

### Added

- parse and resolve output-variable selectors for precise get queries

## [0.27.8](https://github.com/sase-org/sase-core/compare/v0.27.7...v0.27.8) - 2026-08-15

### Added

- index agent output variable history

## [0.27.7](https://github.com/sase-org/sase-core/compare/v0.27.6...v0.27.7) - 2026-08-15

### Added

- *(model_route)* add shared size and epic-land routing primitives

### Added

- *(model_route)* add size-alias and epic-land model routing primitives

## [0.27.6](https://github.com/sase-org/sase-core/compare/v0.27.5...v0.27.6) - 2026-08-15

### Fixed

- *(notifications)* preserve snooze microsecond timestamps

## [0.27.5](https://github.com/sase-org/sase-core/compare/v0.27.4...v0.27.5) - 2026-08-15

### Added

- support host predicates in flat query profiles

### Fixed

- *(query)* correct exact-match, date-range, and digest handling in the profile engine

## [0.27.4](https://github.com/sase-org/sase-core/compare/v0.27.3...v0.27.4) - 2026-08-15

### Added

- *(query)* parameterize the Rust query engine by compiled profile

### Added

- *(query)* parameterize the parser, corpus, and evaluator by compiled profile

## [0.27.3](https://github.com/sase-org/sase-core/compare/v0.27.2...v0.27.3) - 2026-08-15

### Added

- *(procs)* add proc-shell lifecycle operations

## [0.27.2](https://github.com/sase-org/sase-core/compare/v0.27.1...v0.27.2) - 2026-08-14

### Added

- support provider-scoped model completions in LSP

## [0.27.1](https://github.com/sase-org/sase-core/compare/v0.27.0...v0.27.1) - 2026-08-14

### Fixed

- support marking notification tabs read

## [0.27.0](https://github.com/sase-org/sase-core/compare/v0.26.11...v0.27.0) - 2026-08-13

### Added

- *(core)* [**breaking**] rename background task core to procs

## [0.26.11](https://github.com/sase-org/sase-core/compare/v0.26.10...v0.26.11) - 2026-08-13

### Added

- *(agent_scan)* carry monitor follow-up disposition in scan wire

## [0.26.10](https://github.com/sase-org/sase-core/compare/v0.26.9...v0.26.10) - 2026-08-13

### Added

- *(snippet-session)* add nested snippet session state machine

## [0.26.9](https://github.com/sase-org/sase-core/compare/v0.26.8...v0.26.9) - 2026-08-13

### Added

- canonicalize plan references with plan prefix

## [0.26.8](https://github.com/sase-org/sase-core/compare/v0.26.7...v0.26.8) - 2026-08-13

### Added

- *(artifact-ref)* require icon field in provider ref spec wire

## [0.26.7](https://github.com/sase-org/sase-core/compare/v0.26.6...v0.26.7) - 2026-08-12

### Added

- *(agent-scan)* add monitor marker fields to the agent scan wire

## [0.26.6](https://github.com/sase-org/sase-core/compare/v0.26.5...v0.26.6) - 2026-08-12

### Added

- *(axe-chop)* add the agent_runners inhibit_if guard provider

## [0.26.5](https://github.com/sase-org/sase-core/compare/v0.26.4...v0.26.5) - 2026-08-12

### Added

- *(external-pr)* classify refresh actions for adopted external Patches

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

### Other

- *(core)* [**breaking**] retire the #ref/<kind> xprompt-catalog adapter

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

## [0.24.3](https://github.com/sase-org/sase-core/compare/v0.24.2...v0.24.3) - 2026-08-11

### Added

- add Patch PR origin to core wire

## [0.24.2](https://github.com/sase-org/sase-core/compare/v0.24.1...v0.24.2) - 2026-08-10

### Added

- expose model alias provenance in agent scans

## [0.24.1](https://github.com/sase-org/sase-core/compare/v0.24.0...v0.24.1) - 2026-08-10

### Added

- *(beads)* search observed_since corroboration evidence

## [0.24.0](https://github.com/sase-org/sase-core/compare/v0.23.1...v0.24.0) - 2026-08-10

### Added

- *(core)* [**breaking**] enforce tale size contract

### Fixed

- *(bead)* avoid stale plus-one reopens after close
- *(core-py)* allow plus-one binding signature

## [0.23.1](https://github.com/sase-org/sase-core/compare/v0.23.0...v0.23.1) - 2026-08-10

### Fixed

- *(notifications)* scope panel icons to declared tabs

## [0.23.0](https://github.com/sase-org/sase-core/compare/v0.22.0...v0.23.0) - 2026-08-09

### Added

- [**breaking**] require tale size in core plan validation

### Added

- *(plan)* [**breaking**] require tale `size` frontmatter and expose normalized plan size

## [0.22.0](https://github.com/sase-org/sase-core/compare/v0.21.3...v0.22.0) - 2026-08-09

### Added

- *(glossary)* match phrases across line breaks
- [**breaking**] drop legacy top-level glossary path from glossary_scope_paths
- *(vcs-log)* add parent ids and merge summaries

### Fixed

- *(config)* diagnose nested glossary scope

### Other

- *(glossary)* document plural alias release note
- expose extension-module feature for PyO3 crate

## [0.21.3](https://github.com/sase-org/sase-core/compare/v0.21.2...v0.21.3) - 2026-08-09

### Fixed

- *(bead)* correct regex search match semantics

## [0.21.2](https://github.com/sase-org/sase-core/compare/v0.21.1...v0.21.2) - 2026-08-09

### Added

- *(bead)* add regex search support
- *(glossary)* derive plural aliases for matching

## [0.21.1](https://github.com/sase-org/sase-core/compare/v0.21.0...v0.21.1) - 2026-08-09

### Added

- *(core)* accept canonical patch completion metadata
- *(xprompt-lsp)* add glossary semantics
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

### Fixed

- drop stale dynamic memory diagnostics

## [0.20.0](https://github.com/sase-org/sase-core/compare/v0.19.3...v0.20.0) - 2026-08-08

### Added

- *(skills)* [**breaking**] define the canonical skill layout and editor contract
- *(mobile)* [**breaking**] carry declared gate inputs on the mobile wire
- *(xprompt)* add enum input type with declared choices

### Fixed

- *(xprompt)* skip the packaged skill frame template when scanning skills

## [0.19.3](https://github.com/sase-org/sase-core/compare/v0.19.2...v0.19.3) - 2026-08-07

### Added

- *(bead)* append a snooze note recording wake conditions

## [0.19.2](https://github.com/sase-org/sase-core/compare/v0.19.1...v0.19.2) - 2026-08-07

### Added

- *(notifications)* donate a per-tab icon from the newest declaring row

## [0.19.1](https://github.com/sase-org/sase-core/compare/v0.19.0...v0.19.1) - 2026-08-07

### Fixed

- *(core-py)* bind the extension module explicitly in the package init ([#89](https://github.com/sase-org/sase-core/pull/89))

## [0.19.0](https://github.com/sase-org/sase-core/compare/v0.18.5...v0.19.0) - 2026-08-07

### Fixed

- *(bead)* [**breaking**] stop a close from bricking a snoozed bead's store

## [0.18.5](https://github.com/sase-org/sase-core/compare/v0.18.4...v0.18.5) - 2026-08-07

### Added

- *(notifications)* carry a sender-declared color on each notification tab
- *(bead)* add the snoozed task-bead status with two wake conditions
- *(notifications)* make tab ownership a single-valued core rule

## [0.18.4](https://github.com/sase-org/sase-core/compare/v0.18.3...v0.18.4) - 2026-08-06

### Added

- *(plan)* reject a malformed plan header block during validation

### Fixed

- *(editor)* report the OS error behind a dropped commit-log repository

## [0.18.3](https://github.com/sase-org/sase-core/compare/v0.18.2...v0.18.3) - 2026-08-06

### Added

- *(bead)* archive close metadata instead of destroying it on reopen ([#86](https://github.com/sase-org/sase-core/pull/86))

## [0.18.2](https://github.com/sase-org/sase-core/compare/v0.18.1...v0.18.2) - 2026-08-06

### Fixed

- *(editor)* stop a slow git log from silently emptying the commit inventory

### Other

- *(host-bridge)* stop exec-ing freshly written helper scripts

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

### Fixed

- *(completion)* exclude sidecars from commit refs
- *(artifacts)* honor embedded offsets for calendar dates

### Other

- *(bead)* add single-pass detail read

## [0.17.14](https://github.com/sase-org/sase-core/compare/v0.17.13...v0.17.14) - 2026-08-03

### Fixed

- *(editor)* exclude sidecar commits from artifact inventory

## [0.17.13](https://github.com/sase-org/sase-core/compare/v0.17.12...v0.17.13) - 2026-08-02

### Added

- *(lsp)* describe artifact payload rows by kind and render commit bodies
- *(editor)* enumerate local commit references
- *(py)* expose artifact ref payload inventory

## [0.17.12](https://github.com/sase-org/sase-core/compare/v0.17.11...v0.17.12) - 2026-08-02

### Added

- *(editor)* support scoped at-reference payload ranking

## [0.17.11](https://github.com/sase-org/sase-core/compare/v0.17.10...v0.17.11) - 2026-08-02

### Added

- *(core)* add xprompt provenance link rewriting

### Fixed

- *(plan)* restrict header parsing to leading block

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

### Fixed

- *(core)* make store lock waits contention resilient
- *(bead)* align compact search type column

## [0.17.7](https://github.com/sase-org/sase-core/compare/v0.17.6...v0.17.7) - 2026-08-01

### Added

- *(bead)* align Rust compact list presentation

## [0.17.6](https://github.com/sase-org/sase-core/compare/v0.17.5...v0.17.6) - 2026-08-01

### Added

- *(notifications)* add mobile activity cursors

## [0.17.5](https://github.com/sase-org/sase-core/compare/v0.17.4...v0.17.5) - 2026-08-01

### Added

- *(notifications)* define canonical snooze expiry state

## [0.17.4](https://github.com/sase-org/sase-core/compare/v0.17.3...v0.17.4) - 2026-07-31

### Added

- *(bead)* support atomic multi-ID `update_issues` mutation

## [0.17.3](https://github.com/sase-org/sase-core/compare/v0.17.2...v0.17.3) - 2026-07-31

### Added

- *(beads)* resolve shorthand bead ids in core

## [0.17.2](https://github.com/sase-org/sase-core/compare/v0.17.1...v0.17.2) - 2026-07-31

### Added

- *(notifications)* support bulk mute and snooze updates

## [0.17.1](https://github.com/sase-org/sase-core/compare/v0.17.0...v0.17.1) - 2026-07-31

### Added

- preserve bead proposal attribution
- *(commit)* parse conventional commit subjects

### Fixed

- *(commit)* classify empty subject descriptions

## [0.17.0](https://github.com/sase-org/sase-core/compare/v0.16.0...v0.17.0) - 2026-07-30

### Added

- *(bead)* [**breaking**] add task beads and ready workflow

## [0.16.0](https://github.com/sase-org/sase-core/compare/v0.15.0...v0.16.0) - 2026-07-30

### Added

- *(agent-scan)* [**breaking**] preserve bounded JSON output variables

## [0.15.0](https://github.com/sase-org/sase-core/compare/v0.14.2...v0.15.0) - 2026-07-30

### Added

- *(agent-scan)* [**breaking**] preserve list-valued output variables
- *(beads)* report projection drift diagnostics
- *(bead)* [**breaking**] add convergent note append events

### Fixed

- *(bead)* satisfy clippy in the doctor reader

## [0.14.2](https://github.com/sase-org/sase-core/compare/v0.14.1...v0.14.2) - 2026-07-30

### Fixed

- *(bead)* verify repeated closes before mutation
- *(bead)* preserve the first close in event reduction

## [0.14.1](https://github.com/sase-org/sase-core/compare/v0.14.0...v0.14.1) - 2026-07-30

### Fixed

- *(bead)* preserve refs and expose doctor context

## [0.14.0](https://github.com/sase-org/sase-core/compare/v0.13.2...v0.14.0) - 2026-07-30

### Added

- add artifact references to beads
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

- *(editor)* expand cached artifact payload inventory
- *(editor)* gate file reference rows behind explicit opt-in
- *(editor)* rank agent and indexed-file completions with the fuzzy matcher

### Fixed

- *(editor)* preserve artifact reference titles in completions

## [0.12.18](https://github.com/sase-org/sase-core/compare/v0.12.17...v0.12.18) - 2026-07-30

### Added

- *(editor)* add indexed at-reference payload binding
- *(lsp)* serve server-ranked fuzzy artifact references
- *(editor)* fuzzy-match artifact reference menus
- *(editor)* add canonical fuzzy matcher

### Fixed

- *(plan)* discover bundled document corpora

## [0.12.17](https://github.com/sase-org/sase-core/compare/v0.12.16...v0.12.17) - 2026-07-30

### Added

- *(artifact-ref)* complete bead and agent page references
- *(artifact-ref)* resolve bead and agent page references
- *(artifact-ref)* add bead and agent reference grammar

## [0.12.16](https://github.com/sase-org/sase-core/compare/v0.12.15...v0.12.16) - 2026-07-30

### Added

- *(agent-scan)* preserve swarm xprompt kind

## [0.12.15](https://github.com/sase-org/sase-core/compare/v0.12.14...v0.12.15) - 2026-07-29

### Added

- *(editor)* add shared at-reference menu core
- *(py)* expose at-reference menu bindings

## [0.12.14](https://github.com/sase-org/sase-core/compare/v0.12.13...v0.12.14) - 2026-07-29

### Added

- *(artifact)* add artifact file query API

## [0.12.13](https://github.com/sase-org/sase-core/compare/v0.12.12...v0.12.13) - 2026-07-29

### Added

- *(editor)* complete artifact references in xprompt LSP

## [0.12.12](https://github.com/sase-org/sase-core/compare/v0.12.11...v0.12.12) - 2026-07-29

### Added

- add core artifact reference APIs

## [0.12.11](https://github.com/sase-org/sase-core/compare/v0.12.10...v0.12.11) - 2026-07-29

### Added

- *(stats)* aggregate xprompt usage
- *(scan)* project xprompt usage into artifact records

## [0.12.10](https://github.com/sase-org/sase-core/compare/v0.12.9...v0.12.10) - 2026-07-29

### Added

- *(plan)* support explicit document corpora

## [0.12.9](https://github.com/sase-org/sase-core/compare/v0.12.8...v0.12.9) - 2026-07-29

### Added

- *(axe)* add structured chop report contract

## [0.12.8](https://github.com/sase-org/sase-core/compare/v0.12.7...v0.12.8) - 2026-07-29

### Added

- add keyed agent name template markers

## [0.12.7](https://github.com/sase-org/sase-core/compare/v0.12.6...v0.12.7) - 2026-07-29

### Fixed

- *(editor)* restore literal placeholder completions

## [0.12.6](https://github.com/sase-org/sase-core/compare/v0.12.5...v0.12.6) - 2026-07-29

### Added

- *(lsp)* enrich model alias completions

## [0.12.5](https://github.com/sase-org/sase-core/compare/v0.12.4...v0.12.5) - 2026-07-28

### Added

- *(beads)* support atomic close notes
- *(beads)* add epic-aware idempotent preclaims
- *(plan)* add reciprocal bead header sections (sase-ai.8)

### Fixed

- *(beads)* resolve clippy lints in close-note support
- *(beads)* expose mutation changes in CLI summaries
- *(beads)* stabilize regenerated projection ordering

## [0.12.4](https://github.com/sase-org/sase-core/compare/v0.12.3...v0.12.4) - 2026-07-28

### Added

- *(plan)* support canonical parent header migration (sase-ag.5)

### Fixed

- *(plan)* ignore fenced header examples (sase-ag.4)

## [0.12.3](https://github.com/sase-org/sase-core/compare/v0.12.2...v0.12.3) - 2026-07-28

### Added

- *(plan)* add structured header block contract (sase-ag.1)

## [0.12.2](https://github.com/sase-org/sase-core/compare/v0.12.1...v0.12.2) - 2026-07-28

### Added

- validate lumberjack wait runner limits (sase-af.1)
- *(bead)* recognize the beads sidecar root in path heuristics (sase-a8.1)

### Fixed

- *(xprompt)* canonicalize project identities in catalog (sase-ac.5)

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

### Fixed

- *(bead)* canonicalize created plan design refs (sase-9z.3)

## [0.11.2](https://github.com/sase-org/sase-core/compare/v0.11.1...v0.11.2) - 2026-07-27

### Fixed

- *(beads)* make event merges replay-stable (sase-9x.1)

## [0.11.1](https://github.com/sase-org/sase-core/compare/v0.11.0...v0.11.1) - 2026-07-26

### Added

- *(axe)* add description summary-body grammar (sase-9w.1)

## [0.11.0](https://github.com/sase-org/sase-core/compare/v0.10.0...v0.11.0) - 2026-07-26

### Fixed

- *(beads)* [**breaking**] make store mutations atomic (sase-9v.9)

## [0.10.0](https://github.com/sase-org/sase-core/compare/v0.9.2...v0.10.0) - 2026-07-26

### Added

- *(axe)* support required config descriptions (sase-9t.1)
- *(tasks)* accept the detached task kind in the background task store (sase-9s.2)
- *(editor)* add raw placeholder transforms (sase-9q.1)
- *(editor)* [**breaking**] tag placeholder candidates with a source and accept common tags (sase-9m.1)
- *(axe_chop)* allow one template marker in each of a chop clan and member (sase-9n.1)

### Other

- *(core-py)* reap binding test temp dirs (sase-96.8.6)

## [0.9.2](https://github.com/sase-org/sase-core/compare/v0.9.1...v0.9.2) - 2026-07-25

### Added

- *(tasks)* add durable background task store (sase-95.1)

### Fixed

- *(agent-scan)* carry wait priority explicitness (sase-9k.2)

## [0.9.1](https://github.com/sase-org/sase-core/compare/v0.9.0...v0.9.1) - 2026-07-25

### Added

- add commit SHA and legacy ownership decisions (sase-92.1)
- *(bead)* add agent wait claim mutations (sase-8y.2)
- *(bead)* add claimed status wire support (sase-8y.1)
- support transaction-gated imported agent families (sase-8v.5)
- *(beads)* add atomic batch removal (sase-8x.1)
- support xsmall and xlarge phase sizes (sase-8w.1)
- *(identity)* add owner-aware relationship domain (sase-8v.1)

### Fixed

- *(telemetry)* prevent SQLite writer lock races (sase-93.6)
- *(agent-identity)* tolerate historical family names (sase-91.1)
- *(bead)* accept claimed status in compatibility schemas (sase-8y)
- *(plan)* describe phase-size alias routing (sase-8w.7.4)
- *(bead)* expose legacy size constraint migration (sase-8w.7.1)

### Other

- cover effort suffixes on alias references (sase-8z.1)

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
- *(agent)* carry bead IDs through repeat launches (sase-8f.2)
- *(beads)* add atomic agent launch claims (sase-8f.1)
- *(wait)* expose queue priority in scans and completions (sase-8c.1)
- *(agent-scan)* expose bead wait markers (sase-87.5)
- *(plan)* expose managed bead links (sase-88.1)
- *(beads)* support delegated phase scheduling (sase-87.1)
- *(agent-scan)* expose parent epic plan references
- *(bead)* support phase sizing and nested cascades (sase-7z.2)
- *(plan)* validate phase sizing and parent beads (sase-7z.1)
- *(agent-clans)* resolve clan summaries (sase-7r.1)
- *(axe)* add clan-aware chop contracts (sase-7q.1)
- *(axe)* validate log rotation temp age (sase-7p.1)
- *(editor)* [**breaking**] move family and tribe grammar onto %id (sase-7o.3)
- *(agent-launch)* [**breaking**] adopt id directive grammar (sase-7n.1)
- *(agent-tribes)* [**breaking**] canonicalize tribe wire contracts (sase-7j.1)
- *(axe)* support releasing chop once-per keys (sase-7i.1)
- *(editor)* complete grouped agent references in the LSP (sase-7h.1)
- *(editor)* [**breaking**] use bare plus for project completion
- *(agent-cleanup)* add clan planning scope (sase-74.1)
- *(axe)* add per-run tokens to chop agent names

### Fixed

- *(stats)* validate open runner occupancy
- *(notifications)* reap stale atomic temp files (sase-8g.10)
- *(beads)* reconcile concurrent event streams (sase-8g.7)
- *(agent-scan)* retain runner wait priority (sase-8g.3)
- *(agent-scan)* preserve clan context in bounded snapshots
- *(axe)* validate restart backoff configuration (sase-7p.2)
- *(editor)* align clan and tribe xprompt directives
- recognize adjacent inline literals during launch planning

### Changed

- *(editor)* [**breaking**] move family and tribe identity grammar onto `%id` keyword arguments (sase-7o.3)

### Fixed

- *(editor)* align xprompt clan and tribe directives across diagnostics, completion, hover, and snippets

## [0.8.0](https://github.com/sase-org/sase-core/compare/v0.7.0...v0.8.0) - 2026-07-19

### Added

- *(agent-stats)* add project and ChangeSpec work rollups (sase-70.2)
- *(agent-stats)* aggregate durable activity logs (sase-6y.2)
- *(agent-stats)* add run statistics aggregation (sase-6y.1)
- add axe chop domain engine (sase-6v.1)
- resolve clan-level tribe metadata

## [0.7.0](https://github.com/sase-org/sase-core/compare/v0.6.0...v0.7.0) - 2026-07-18

### Added

- *(bead)* expose total authored phase count (sase-6q.1)
- *(mobile)* [**breaking**] expose generic gate branches (sase-6p.5)
- *(bead)* [**breaking**] suffix epic land agent names (sase-6n.5)
- *(runtime)* aggregate clan wall-clock runtime (sase-6n.1)

## [0.6.0](https://github.com/sase-org/sase-core/compare/v0.5.0...v0.6.0) - 2026-07-17

### Added

- *(lsp)* complete repeatable agent arguments (sase-6m.3)
- *(xprompt)* add repeatable input metadata (sase-6m.1)
- *(telemetry)* add SQLite metric store and queries (sase-6k.1)
- *(plan)* guide phase description authoring
- *(agent-scan)* add bounded artifact index deletion (sase-6j.3)
- *(notifications)* add custom gate wire support (sase-6i.1)
- *(editor)* expose family directive completions (sase-6g)
- *(cleanup)* cascade parallel family members (sase-6g.4)
- *(agent-scan)* expose parallel family membership (sase-6g.2)
- *(notifications)* add typed epic approval projection (sase-6e.2)
- *(agent-scan)* [**breaking**] drop custom role metadata (sase-6e.1)
- align catalog with canonical SASE paths (sase-6d.4)
- add structured commit footer API
- define canonical SASE content layout contract (sase-6d.1)

### Fixed

- *(editor)* describe auto arguments as gate-owned (sase-6e)

## [0.5.0](https://github.com/sase-org/sase-core/compare/v0.4.1...v0.5.0) - 2026-07-16

### Added

- *(editor)* add placeholder completion support (sase-6b.1)
- [**breaking**] require titles for all plans
- *(agent-scan)* expose agent output paths
- *(agent-scan)* expose plan commit state

## [0.4.1](https://github.com/sase-org/sase-core/compare/v0.4.0...v0.4.1) - 2026-07-15

### Fixed

- *(notifications)* match root agent identities (sase-63.1)

## [0.4.0](https://github.com/sase-org/sase-core/compare/v0.3.4...v0.4.0) - 2026-07-14

### Added

- *(plan)* add strict frontmatter validation (sase-61.1)
- *(projects)* classify projects and canonicalize lifecycle (sase-5w.1)
- [**breaking**] add conditional separators to agent auto IDs
- *(agent-scan)* project runner slot waiting fields (sase-5u.3)
- plan held workspace release on agent dismissal
- *(beads)* expand fast CLI mutations
- *(plan)* [**breaking**] retire legacy plan directories
- *(plan)* discover tiered plans in canonical directory
- add gpt-5.6 model catalog support
- [**breaking**] remove legend-tier core support
- *(vcs)* add remote commit presence classification
- *(core)* add unified VCS commit-log parser and aggregator
- *(bead)* merge event streams for conflict resolution
- *(editor)* add VCS ref completion core (sase-5i.4)
- *(lsp)* complete VCS repo slash completions (sase-5h.5)
- *(editor)* add VCS repo completion context (sase-5h.4)
- rename ChangeSpec wire review field

### Fixed

- *(bead)* merge event streams without violating strict total order
- *(prompt-stash)* bound shared lock acquisition
- *(query)* match ChangeSpecs by configured project name
- align VCS ref completion vectors (sase-5i)
- preserve repo completion spacing before final newline (sase-5h.6)

### Other

- *(bead)* address Rust 1.97 clippy lints ([#20](https://github.com/sase-org/sase-core/pull/20))
- update GPT-5.6 SOL model fixtures
- Format with `cargo fmt`

## [0.3.4](https://github.com/sase-org/sase-core/compare/v0.3.3...v0.3.4) - 2026-07-06

### Added

- scan completion video paths

### Fixed

- allow explicit child cleanup planning

## [0.3.3](https://github.com/sase-org/sase-core/compare/v0.3.2...v0.3.3) - 2026-07-06

### Added

- *(agent-scan)* carry custom role metadata (sase-5g.9)
- add launch approval mobile action contract (sase-5g.7)

## [0.3.2](https://github.com/sase-org/sase-core/compare/v0.3.1...v0.3.2) - 2026-07-06

### Added

- resolve agent family parents (sase-5f.3)

## [0.3.1](https://github.com/sase-org/sase-core/compare/v0.3.0...v0.3.1) - 2026-06-30

### Fixed

- *(editor)* keep leading @ in model completions

## [0.3.0](https://github.com/sase-org/sase-core/compare/v0.2.0...v0.3.0) - 2026-06-29

### Added

- add project display names to specs
- *(editor)* make %e an alias for %effort
- *(editor)* [**breaking**] remove %edit directive metadata and alias
- [**breaking**] move time waits under the wait directive
- [**breaking**] unify auto approval directive
- add prompt stash pin persistence

### Other

- cover directive argument completions

## [0.2.0](https://github.com/sase-org/sase-core/compare/v0.1.4...v0.2.0) - 2026-06-24

### Added

- *(editor)* [**breaking**] add %tale directive and repurpose %plan for plan auto-approval (sase-56.1)
- support directive value fanout
- *(agent-scan)* project reasoning_effort through the scan wire (sase-55.4)
- *(editor)* mirror reasoning-effort vocabulary in directive grammar (sase-55.5)
- [**breaking**] remove legacy multi-model directives
- *(config)* add Rust core config backend (sase-54.1)
- delete dismissed agent groups
- support snippet reference syntax
- *(lsp)* advertise %{A | B} alt shorthand in directive surfaces (sase-52.5)
- *(agent_launch)* support %{...} alt fan-out shorthand (sase-52.1)
- *(xprompt-lsp)* carry PR context through VCS completions
- *(editor)* open VCS project completion on bare `+` at prompt start
- [**breaking**] require #+ for VCS project completions
- *(editor)* support log_skill_use xprompt frontmatter field
- *(editor)* add vcs_project completion context, builder, and transform (sase-4z.3)
- *(bead-search)* return matches newest-first
- *(xprompt-lsp)* highlight prompt separators with semantic tokens
- *(plan)* add core plan search engine (sase-4x.2)
- *(plan)* add core plan model + discovery read layer (sase-4x.1)
- *(plan)* expose plan search via PyO3 binding (sase-4x.3)

### Fixed

- *(agent_launch)* align directive aliases with the shared registry (sase-56)
- *(agent_scan)* bump artifact-index schema to v6 for reasoning_effort
- *(agent-scan)* preserve linked repo metadata
- *(editor)* replace VCS tag at EOF during `#+` completion
- collapse empty alt whitespace
- correlate repeated alt branch names
- preserve blank lines in VCS completion edits

### Other

- format directive completion assertion
- satisfy Clippy 1.96 lints in core crate
- Revert "feat(xprompt-lsp): highlight prompt separators with semantic tokens"

## [0.1.4](https://github.com/sase-org/sase-core/compare/v0.1.3...v0.1.4) - 2026-06-18

### Fixed

- *(bead)* improve search highlight contrast

## [0.1.3](https://github.com/sase-org/sase-core/compare/v0.1.2...v0.1.3) - 2026-06-18

### Added

- *(beads)* add core bead search CLI (sase-4w.2)
- *(beads)* add core bead search engine (sase-4w.1)
- *(editor)* add frontmatter schema & validation API (sase-4r.1)
- *(prompt-stash)* add prompt-stash store module and Python bindings (sase-4q.1)
- *(core)* [**breaking**] remove the episode module and PyO3 bindings
- *(agent_scan)* carry repeat-stop metadata through the scan wire
- add sharded agent artifact layout

### Fixed

- *(xprompt)* classify markdown prompts as inline refs
- *(agent-scan)* hide abandoned terminalized agents
- *(agent-index)* expose metadata and status helpers
- quarantine corrupt artifact index sidecars

### Other

- drain stale active artifact rows
- *(agent-scan)* query related artifact dirs from index

## [0.1.2](https://github.com/sase-org/sase-core/compare/v0.1.1...v0.1.2) - 2026-06-09

### Added

- preserve prompt previews in agent group archive wire

### Fixed

- expose agent template namespaces from core

## [0.1.1](https://github.com/sase-org/sase-core/releases/tag/v0.1.1) - 2026-06-08

### Added

- add agent name template primitives (sase-4g.1)
- add exact artifact dir scanner (sase-4f.2)
- add recent dismissed group archive APIs
- add ProjectSpec alias contract (sase-4c.1)
- scan agent output variables (sase-4a.2)
- support sibling project state
- consolidate project lifecycle inactive state
- honor lifecycle filters in agent artifact scans (sase-49.4)
- add project lifecycle core contract (sase-49.1)
- add episode v2 wire contract (sase-48.1)
- add frontmatter field hover docs
- gate xprompt LSP markdown documents
- add saved agent group names to archive
- add saved agent group archive backend (sase-47.1)
- add episode wire schema (sase-45.1)
- add notification tags to core wire contracts (sase-43.1)
- support xprompt input descriptions in core (sase-3w.3)
- validate xprompt frontmatter fields
- lint invalid xprompt input types
- add active limit to agent index query (sase-3t.1)
- persist dismissed agent visibility in index (sase-3s.1)
- expose agent family fields in scan metadata (sase-3r.2)
- support parent-scoped agent index hydration (sase-3s.5)
- add visibility-aware index query and dismissed-agent sidecar (sase-3r.2)
- back bead mutations with event streams (sase-3n.3)
- read bead stores from event logs (sase-3n.2)
- add bead event reducer fixtures (sase-3n.1)
- revert sase-3e core daemon surfaces
- propagate workflow hidden state
- add ACE agent snapshot daemon read (sase-3i.4)
- compact notification projection reads (sase-3i.3)
- add projection backup and restore RPC support (sase-3e.10.3)
- extend provider host capabilities for routed calls (sase-3e.8.6)
- advertise VCS workspace host capabilities (sase-3e.8.5)
- enforce provider host manifest policy in daemon (sase-3e.8.4)
- add daemon provider host manager (sase-3e.8.3)
- add provider host IPC contract (sase-3e.8.2)
- add scheduler health contracts (sase-3e.7.8)
- add daemon scheduler queue skeleton (sase-3e.7.2)
- add agent lifecycle read projections
- add workflow daemon write surfaces (sase-3e.6.7)
- add daemon mutation write surfaces (sase-3e.6.6)
- add local daemon write contract scaffolding (sase-3e.6.1)
- add local daemon projection read contract (sase-3e.5.1)
- finish sase-3e.4 shadow indexers
- add indexer runtime foundation (sase-3e.4.1)
- add projection rebuild maintenance APIs (sase-3e.2.7)
- add agent projection storage (sase-3e.1.3)
- add changespec and notification projections (sase-3e.1.2)
- add projection event store core (sase-3e.1.1)
- remove merged bead read exports (sase-3c.3)
- allocate bead IDs from current store (sase-3c.2)
- restore legacy dismissed bundle writer (sase-3b.2)
- add Rust agent archive backend (sase-37.9)
- remove ChangeSpec test targets from core
- add counts-only notification append and rewrite APIs (sase-35.2)
- migrate Rust core to canonical .sase project spec extension (sase-33.4)
- Bulk commit of sase-33 left-over work
- add `TALE DONE` to agent cleanup `DISMISSABLE_STATUSES`
- add DismissAgentCompletions notification store primitive (sase-2v.1)
- add pending_question.json marker to agent scan wire
- Add error classifier and counts to notification wire
- Bulk commit of %time / %group / %model (bead integration) work
- add bead work preclaim mutation
- carry PDF activity in agent scan wire
- remove KICKSTART from core changespec wire
- add native editor snippet catalog fallback (sase-2f.5)
- add LSP snippet completions (sase-2f.3)
- add editor snippet helper bridge (sase-2f.2)
- stop cleanup planner rename intents (sase-2e.2)
- validate xprompt arguments in LSP diagnostics
- add precise xprompt definition ranges
- add xprompt editor definition resolver
- carry xprompt definition path through editor catalog
- load xprompt catalog in Rust
- add rich xprompt LSP editor features
- add xprompt editor analyzer core APIs
- add shared pending action state store
- add mobile notification gateway read endpoints
- add mobile notification action wire contract (sase-26.2.1)
- remove unified artifact graph core
- add batched artifact summary contract
- add SQL-backed artifact search
- add paged artifact detail contract
- classify artifact files during ingestion
- add artifact file type query semantics
- ingest workflow relationship metadata
- harden artifact migration diagnostics
- reconcile unified artifact source links
- add artifact incremental rebuild cleanup
- ingest agent thoughts into artifact graph (sase-23.2.5)
- ingest artifact graph sources
- add artifact ingestion path framework
- add artifact graph exports (sase-23.1.3)
- add artifact graph query APIs
- add artifact mutation operations (sase-23.1.2)
- add artifact graph wire schema
- add bounded agent artifact scans
- add persistent agent artifact index
- name epic land agents by bead id
- Add bead tier metadata
- add alt ids to launch fanout slots
- add Rust bead CLI planner
- add Rust bead mutation transactions
- add bead epic work planner
- add bead read bindings
- add bead storage wire contract
- add Rust agent launch fanout planner
- add launch timestamp batch allocation
- add Rust launch preparation binding
- add Rust workspace claim planning
- add agent launch wire skeletons
- scan epic start metadata
- add Rust agent compose core
- add persistent query corpus core
- expose notification store PyO3 bindings
- add Rust notification store core (sase-1n.2)
- surface markdown PDF paths in agent scan wire
- add cleanup execution helpers
- add agent cleanup side-effect intents
- add Rust agent cleanup planner
- Phase 5C — pure-Rust Git query parsers and PyO3 bindings (sase-1a.3)
- Finish work for sase-19.3
- Phase 4C — pure-Rust status state machine and PyO3 bindings (sase-19.3)
- Phase 3B — pure-Rust artifact-scan snapshot scanner (sase-18.2)
- *(query)* Phase 2C pure-Rust query evaluator and batch API (sase-17.3)
- *(query)* Phase 2B pure-Rust query tokenizer and parser (sase-17.2)
- Phase 1E — direct-parser benchmark + workflow docs (sase-16.5)
- Phase 1C — section parser parity (sase-16.3)
- Phase 1B — minimal full-file parser skeleton (sase-16.2)
- Phase 1A — Rust workspace and wire types (sase-16.1)

### Fixed

- allow signed episode importance factors (sase-48.5)
- validate markdown-local xprompts in LSP
- accept xprompts frontmatter field
- include tags in saved group wire
- honor memory long files in xprompt diagnostics
- refresh stale agent artifact index rows (sase-3u.1)
- self-heal stale rows during agent artifact index query
- rebuild corrupt agent artifact indexes
- stop treating anonymous workflows as hidden in artifact index
- enforce visible inbox index semantics (sase-3t.3)
- scan question session metadata
- tighten agent artifact inbox predicate (sase-3s.2)
- *(notifications)* make rewrite merge concurrent appends
- *(bead/events)* satisfy clippy clone_on_copy and unnecessary_sort_by lints
- stabilize workflow task projection writes
- classify completed waits as running
- satisfy current clippy archive checks
- classify pre-run agent records as starting (sase-38.5)
- add count-only notification state updates
- preserve image paths in agent scan wire
- preserve xprompt definitions in LSP catalogs
- load plugin xprompts in Rust LSP catalog
- carry agent meta tags in scan wire
- enforce artifact directory invariants
- enforce artifact binding request parity
- harden artifact graph primitive coverage (sase-23.6.1)
- wait on all epic phase agents in planner
- use underscore dismissed-name collision suffixes
- enrich running claims from artifact metadata
- align notification snapshot counts with unread badges (sase-1n)
- carry workspace_dir in agent scan markers
- Missing PLAN "Timestamps:" agent metadata field
- ChangeSpec timestamp parsing crash

### Other

- cover flow-style input descriptions
- Add tier1_active_query_is_bounded_to_newest_incomplete_rows test
- cover agent family scan metadata (sase-3r.5)
- Revert "feat: add visibility-aware index query and dismissed-agent sidecar (sase-3r.2)"
- Revert "chore: restore Rust check formatting"
- Revert "fix: tighten agent artifact inbox predicate (sase-3s.2)"
- Revert "feat: support parent-scoped agent index hydration (sase-3s.5)"
- restore Rust check formatting
- rustfmt bead/events validate chain
- cover stale projection orphan diagnostics (sase-3n.3)
- Revert "chore: satisfy current clippy lints (sase-3i.2)"
- Revert "feat: compact notification projection reads (sase-3i.3)"
- Revert "feat: add ACE agent snapshot daemon read (sase-3i.4)"
- satisfy current clippy lints (sase-3i.2)
- apply projection lint fixes
- Revert "feat: add projection event store core (sase-3e.1.1)"
- Revert "feat: add changespec and notification projections (sase-3e.1.2)"
- Revert "feat: add agent projection storage (sase-3e.1.3)"
- remove config workflow support from Rust xprompt catalog (sase-34.4)
- silence `field_reassign_with_default` in mobile notification test
- apply rustfmt to notifications import blocks
- remove cleanup rename wire fields (sase-2e.6)
- lift helper host bridge into core
- add artifact ingestion targeted fixture coverage
- simplify artifact ingestion helpers
- fix bead read clippy warning
- update bead storage path fixtures
- remove agent compose rust core
- pin notification store contract fixture (sase-1n.2)
- Revert "feat: Finish work for sase-19.3"
