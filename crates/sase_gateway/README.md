# sase_gateway

`sase_gateway` is the local workstation HTTP gateway for future SASE mobile clients. It provides health, pairing,
authenticated session routes, and an authenticated SSE event stream.

## Response Shape

Successful responses are direct JSON records with `schema_version` as the first field. They are not wrapped in a common
envelope. Optional fields serialize as explicit JSON `null`, and empty lists serialize as `[]`.

Errors use a single `ApiErrorWire` record:

```json
{
  "schema_version": 1,
  "code": "unauthorized",
  "message": "authentication is required for this endpoint",
  "target": "authorization",
  "details": null
}
```

The HTTP status code carries transport status, while `code` is the stable client-facing error identifier.

## Fleet Attention Context

`POST /api/fleet/v1/attention/context` requires the existing `fleet.attention.read` scope and is advertised as the
`attention.context.read` resource capability in authenticated hello responses. It is a separate, bounded read contract
(`schema_version: 1`, at most 100 request keys) that returns owner-validated bead identity and a semantic digest only
when the current pending request still matches the caller's observed raw revision. Per-item outcomes distinguish
available context, missing or settled requests, unsupported gate kinds, and revision races. Legacy attention and answer
wire records remain unchanged.

## Routes

- `GET /api/v1/health` returns an unauthenticated `HealthResponseWire`, including the non-secret fleet protocol versions this gateway supports so clients can check compatibility before enrollment, and `pairing.issuance = owner_local_v1` when challenges must be issued by the owner-local CLI rather than HTTP.
- `GET /api/v1/capacity` returns this machine's agent capacity from `<sase_home>/machine_capacity.json`, which the SASE
  scheduler publishes. The gateway never computes capacity: it serves the file whatever its age, with `age_seconds` from
  its own clock in place of `computed_at`. A file that is missing, broken, larger than 64 KiB, of another
  `schema_version`, or dated more than a minute ahead answers 503 `capacity_unavailable`. See
  [Capacity Login](#capacity-login) for access.
- `GET /api/v1/capacity/days` returns this machine's recorded daily capacity and queue-wait totals from
  `<sase_home>/machine_capacity_days.json`, which the SASE scheduler publishes. It serves the file's `timezone` and
  `days` with `age_seconds` in place of `computed_at`, and refuses the same files with the same 503
  `capacity_unavailable` as `GET /api/v1/capacity`. See [Capacity Login](#capacity-login) for access.
- `POST /api/v1/session/pair/finish` exchanges a locally issued one-time code and device metadata for a bearer token exactly once. HTTP callers cannot create pairing challenges.
- `GET /api/v1/session` requires `Authorization: Bearer <token>` and returns the authenticated device.
- `GET /api/v1/session/push-subscriptions` lists active push subscriptions for the authenticated device.
- `POST /api/v1/session/push-subscriptions` registers or updates one hint-only push subscription for the authenticated
  device.
- `DELETE /api/v1/session/push-subscriptions/{id}` disables one push subscription for the authenticated device.
- `GET /api/v1/events` requires auth and streams `EventRecordWire` records over SSE. Heartbeat events use monotonic IDs,
  and reconnects may pass `Last-Event-ID` to replay buffered newer events. The first implementation keeps an in-memory
  ring buffer, so clients should handle `resync_required` after a restart or buffer overflow by fetching full state.
- `GET /api/v1/notifications` requires auth and returns newest-first mobile notification cards from
  `<sase_home>/notifications/notifications.jsonl`. Supported query fields are `unread`/`unread_only`,
  `include_dismissed`, `include_silent`, `limit`, and `newer_than`.
- `GET /api/v1/notifications/{id}` requires auth and returns one notification with full notes, action detail, and
  attachment manifests. Detail responses mint short-lived attachment tokens for regular declared files that pass path
  and size checks; list cards only expose counts and kinds.
- `POST /api/v1/notifications/{id}/mark-read` requires auth, marks one notification read, returns the resulting state,
  audits the attempt, and publishes `notifications_changed` on success.
- `POST /api/v1/notifications/{id}/dismiss` requires auth, marks one notification dismissed, returns the resulting
  state, audits the attempt, and publishes `notifications_changed` on success.
- `GET /api/v1/attachments/{token}` requires auth and streams the declared attachment bytes. Tokens are bound to the
  device that inspected the detail response, expire after a short TTL, are never stored in the audit log, and are
  rejected if the target path disappears, changes size, crosses a symlink, contains traversal, is not a regular file, or
  exceeds the MVP download limit.
- `POST /api/v1/actions/gate/{prefix}` forwards selected option IDs and optional feedback to the verified Python gate
  executor for any pending plan, epic, HITL, launch, or custom-gate notification.
- `POST /api/v1/actions/question/{prefix}/answer|custom` validates `question_request.json` and writes
  `question_response.json` for a pending user-question notification.
- `GET /api/v1/agents` lists running agents by default, with optional recent/status/project/limit filters.
- `GET /api/v1/agents/resume-options` returns native copy/share/direct-launch resume and wait prompt options.
- `POST /api/v1/agents/launch` launches text agents through the fixed Python bridge, host-injects the authenticated
  device ID before dispatch, and preserves an optional `request_id` for client correlation.
- `POST /api/v1/agents/launch-image` validates and stores base64 image uploads under SASE-owned gateway state, then
  launches an agent whose prompt references the saved host path and preserves an optional `request_id`.
- `POST /api/v1/agents/{name}/kill` kills an exact agent name and persists mobile retry context.
- `POST /api/v1/agents/{name}/retry` retries an agent from durable mobile launch/kill context or artifact prompt data
  and preserves an optional `request_id` on the new launch context.
- `GET /api/v1/changespec-tags` lists active ChangeSpec workflow tags, optionally filtered by known project and limit.
- `GET /api/v1/patch-tags` is the canonical counterpart of `/api/v1/changespec-tags`; it lists the same helper data with `patch` as the JSON field.
- `GET /api/v1/macros/catalog` returns structured macro picker records, with optional best-effort PDF attachment
  metadata when `include_pdf=true`. `GET /api/v1/xprompts/catalog` remains as a deprecated alias serving the same payload.
- `GET /api/v1/beads` lists open/in-progress beads by default, with known-project, cross-project, status/type/tier,
  closed, and limit filters.
- `GET /api/v1/beads/{id}` returns a structured bead detail record, including linked plan/design path display metadata
  when available.
- `POST /api/v1/update/start` starts the fixed SASE update worker and publishes `helpers_changed` on success.
- `GET /api/v1/update/{job_id}` reads structured update status and publishes `helpers_changed` when a status check
  observes the job.
- Unknown routes return typed `not_found`.

Device tokens are stored as SHA-256 hashes under `<sase_home>/mobile_gateway/devices.json`; raw bearer tokens are
returned only from the pairing finish response. Audit records are appended to `<sase_home>/mobile_gateway/audit.jsonl`
without secrets.

Mobile agent state is kept under `<sase_home>/mobile_gateway/`: launch contexts in `agent_launch_contexts.jsonl`, kill
contexts in `agent_kill_contexts/`, image uploads in `uploads/images/<device_id>/`, and last per-device project context
in `device_project_contexts/`. Project context IDs are product-shaped (`home`, `project:<name>`, or a persisted
`<project-context>:<workflow>:<ref>` VCS context) and are derived from known SASE projects, not arbitrary
client-supplied host paths.

Workflow helper routes call fixed `sase mobile helper-bridge <operation>` commands through the helper host bridge. They
do not accept mobile-supplied shell commands, cwd values, environment variables, project file paths, or arbitrary bridge
argv. Patch, macro, and bead helpers are read-only; the only mutating helper route starts the preconfigured
update worker.

`GET /api/v1/macros/catalog` preserves the Python helper bridge's macro editor metadata. Entries may include
`insertion`, `reference_prefix`, `kind`, and structured `inputs` records with `name`, `type`, `required`,
`default_display`, `position`, and `repeatable`; clients should tolerate older helper output where those additive fields
are absent (`repeatable` defaults to false).
The Rust gateway does not parse macro arguments itself.

## Capacity Login

`--capacity-login LOGIN` (`-C`, repeatable) lets a Tailscale login read `GET /api/v1/capacity` and
`GET /api/v1/capacity/days` without a device token.
Tailscale Serve sets `Tailscale-User-Login` and replaces any copy the caller sent. The gateway accepts it only when all
of these hold:

- the gateway listens on a loopback address;
- exactly one `Tailscale-User-Login` header is present, and it equals a configured login;
- there is no `Tailscale-Funnel-Request` header.

Any other request needs the usual bearer token. With no `--capacity-login`, only a token works. The login opens these
two capacity routes and no other. Reads that it allows are not audited, because each audit line is forced to disk; token reads and refusals are
audited as on every other route.

Any process on the same machine can send this header to the loopback port. That is acceptable only because these routes
return counts and totals; do not extend the rule to a route that exposes more.

## Sudo Runner

`sase_sudo_runner` has two supported hosts:

- Native Rust binary (`sase_sudo_runner`): detached hops relaunch the same
  executable with `--internal-root-exec` and `--internal-root-worker`.
- PyO3 console script (`sase_core_rs.sudo_runner:main`): detached hops
  relaunch through the active interpreter as
  `<sys.executable> -I -m sase_core_rs.sudo_runner` plus the same internal
  mode arguments. Isolated mode (`-I`) is required so a lookalike package
  cannot be imported from the reviewed working directory, `PYTHONPATH`, or
  the user site.

The launcher program and prefix are host configuration, not CLI options or
reviewed-manifest data.

Detached execution is Linux-only: executor identity tokens are derived from
procfs (`/proc/sys/kernel/random/boot_id` and `/proc/<pid>/stat`), so off
Linux `sase_sudo_runner --capabilities` reports an empty capability list and
detach requests fail with an explicit unsupported-platform error instead of a
`/proc` read failure. The `sase_sudo_runner` console script ships on every
platform; synchronous manifest execution works everywhere, only detached
execution is gated.

`sase_sudo_runner --manifest PATH --expected-sha256 SHA256` reads one reviewed sudo manifest, validates and canonicalizes
it through `sase_core::sudo`, compares the canonical lowercase SHA-256 to the expected digest, and then emits exactly one
JSON execution ledger on stdout for execution outcomes. Progress and command output go to stderr/the inherited terminal
so stdout remains machine-readable. Authentication is a TTY handoff to `/usr/bin/sudo`; the runner never reads or stores
authentication material and refuses execution before invoking sudo when no controlling TTY is available.

The gateway currently reads notifications by polling the host JSONL store on each request. Successful notification state
and action mutations publish `notifications_changed` SSE events; passive file watching is intentionally left out of the
MVP.

Push delivery is disabled by default. When configured with `--push-provider test` or `--push-provider fcm`, event
emission attempts best-effort hint delivery to matching active subscriptions. Push hints contain safe IDs, categories,
reasons, and short display text only; clients must fetch authenticated gateway state after push receipt or notification
tap. Do not put bearer tokens, pairing codes, prompt bodies, response text, attachment contents, attachment tokens, host
paths, service-account contents, or signing material in provider payloads.

The cross-repo packaging, Tailscale Serve, troubleshooting, rollback, and threat-model runbook lives in the SASE repo:

```text
../sase_100/docs/mobile_mvp_runbook.md
```

## Curl Examples

After pairing, set the bearer token returned by `POST /api/v1/session/pair/finish`:

```bash
BASE_URL="http://127.0.0.1:7629"
TOKEN="sase_mobile_example"
AUTH_HEADER="Authorization: Bearer $TOKEN"
```

List unread notifications:

```bash
curl -sS "$BASE_URL/api/v1/notifications?unread=true&limit=25" \
  -H "$AUTH_HEADER"
```

Inspect one plan approval notification and mint attachment tokens for its detail view:

```bash
NOTIFICATION_ID="abcdef12-plan"

curl -sS "$BASE_URL/api/v1/notifications/$NOTIFICATION_ID" \
  -H "$AUTH_HEADER"
```

Mark one notification read or dismissed:

```bash
curl -sS -X POST "$BASE_URL/api/v1/notifications/$NOTIFICATION_ID/mark-read" \
  -H "$AUTH_HEADER"

curl -sS -X POST "$BASE_URL/api/v1/notifications/$NOTIFICATION_ID/dismiss" \
  -H "$AUTH_HEADER"
```

Gate actions accept either the full notification ID or a unique pending-action prefix. The selected option IDs must
come from one branch in the notification detail response:

```bash
PREFIX="abcdef12"

curl -sS -X POST "$BASE_URL/api/v1/actions/gate/$PREFIX" \
  -H "$AUTH_HEADER" \
  -H 'Content-Type: application/json' \
  -d '{"schema_version":4,"selected_option_ids":["approve","commit"],"feedback":null}'

curl -sS -X POST "$BASE_URL/api/v1/actions/gate/$PREFIX" \
  -H "$AUTH_HEADER" \
  -H 'Content-Type: application/json' \
  -d '{"schema_version":4,"selected_option_ids":["feedback"],"feedback":"Revise the rollout section"}'
```

Question actions retain their specialized complete-form routes:

```bash
curl -sS -X POST "$BASE_URL/api/v1/actions/question/quest001/answer" \
  -H "$AUTH_HEADER" \
  -H 'Content-Type: application/json' \
  -d '{"schema_version":4,"selected_option_id":"safe","global_note":"Use durable path"}'

curl -sS -X POST "$BASE_URL/api/v1/actions/question/quest002/custom" \
  -H "$AUTH_HEADER" \
  -H 'Content-Type: application/json' \
  -d '{"schema_version":4,"custom_answer":"Use SQLite"}'
```

Download an attachment with a token from a detail response:

```bash
ATTACHMENT_TOKEN="att_example"

curl -sS "$BASE_URL/api/v1/attachments/$ATTACHMENT_TOKEN" \
  -H "$AUTH_HEADER" \
  -o attachment.bin
```

List, launch, kill, and retry agents:

```bash
curl -sS "$BASE_URL/api/v1/agents?include_recent=true&limit=25" \
  -H "$AUTH_HEADER"

curl -sS "$BASE_URL/api/v1/agents/resume-options" \
  -H "$AUTH_HEADER"

curl -sS -X POST "$BASE_URL/api/v1/agents/launch" \
  -H "$AUTH_HEADER" \
  -H 'Content-Type: application/json' \
  -d '{"schema_version":1,"project":"sase","prompt":"Run the focused tests","name":"mobile.tests"}'

IMAGE_B64="$(base64 -w0 screenshot.png)"
IMAGE_BYTES="$(wc -c < screenshot.png)"
curl -sS -X POST "$BASE_URL/api/v1/agents/launch-image" \
  -H "$AUTH_HEADER" \
  -H 'Content-Type: application/json' \
  -d "{\"schema_version\":1,\"prompt\":\"Review this screenshot\",\"name\":\"mobile.image\",\"original_filename\":\"screenshot.png\",\"content_type\":\"image/png\",\"byte_length\":$IMAGE_BYTES,\"base64_image\":\"$IMAGE_B64\"}"

curl -sS -X POST "$BASE_URL/api/v1/agents/mobile.tests/kill" \
  -H "$AUTH_HEADER" \
  -H 'Content-Type: application/json' \
  -d '{"schema_version":1,"reason":"mobile"}'

curl -sS -X POST "$BASE_URL/api/v1/agents/mobile.tests/retry" \
  -H "$AUTH_HEADER" \
  -H 'Content-Type: application/json' \
  -d '{"schema_version":1}'
```

Use workflow helper APIs for native mobile pickers and update status:

```bash
curl -sS "$BASE_URL/api/v1/changespec-tags?project=sase&limit=25" \
  -H "$AUTH_HEADER"

curl -sS "$BASE_URL/api/v1/patch-tags?project=sase&limit=25" \
  -H "$AUTH_HEADER"

# Legacy `changespec` tag filters remain accepted for compatibility.
curl -sS "$BASE_URL/api/v1/xprompts/catalog?project=sase&tag=changespec&limit=50" \
  -H "$AUTH_HEADER"

curl -sS "$BASE_URL/api/v1/beads?project=sase&status=in_progress&limit=25" \
  -H "$AUTH_HEADER"

curl -sS "$BASE_URL/api/v1/beads/sase-26.4.6?project=sase" \
  -H "$AUTH_HEADER"

curl -sS -X POST "$BASE_URL/api/v1/update/start" \
  -H "$AUTH_HEADER" \
  -H 'Content-Type: application/json' \
  -d '{"schema_version":1,"request_id":"mobile-update-1"}'

curl -sS "$BASE_URL/api/v1/update/job_123" \
  -H "$AUTH_HEADER"
```

Every helper success response includes a common `result` object with `status`, `message`, `warnings`, `skipped`, and
`partial_failure_count`. Clients should use the structured status and skipped rows for control flow; `message` is display
text. Update status polling is authoritative in the MVP, even though update start/status checks also publish
`helpers_changed` events.

Duplicate, stale, ambiguous-prefix, already-handled, unsupported, and missing-target cases return typed `ApiErrorWire`
records and never overwrite existing response files.

## Fleet Snapshot Logging

`sase_gateway serve` installs a `tracing` subscriber that writes
human-readable logs to stderr. Set `RUST_LOG` to tune verbosity
(default `info`; `tower_http` request spans stay at `warn` so the default
output keeps only fleet events). Every Presentation/History snapshot build
logs its scope, outcome, duration, served rows, refresh count and timed-out
waiters (`info` on success, `warn` on failure or slowness); back-off
engagement and builds still running after 60 s log at `warn`, and skipped
overlay passes log at `debug`. Successful Presentation builds also
checkpoint an oversized artifact-index WAL best-effort without failing the
build.

Ordinary readers receive a cached snapshot marked stale as soon as its age reaches
60 seconds. For the next five minutes of snapshot age, the gateway starts or joins one
single-flight background rebuild and returns the stale copy immediately with freshness
reason `revalidating`. Older snapshots use the bounded four-second refresh wait before
stale fallback. Cold-cache reads keep their bounded wait and timeout, while explicit
forced refreshes keep their join-and-wait behavior. A build waiting for an index permit
gives up within the refresh timeout so it cannot hold the in-flight slot indefinitely.

## Local Run

```bash
cargo run -p sase_gateway -- --bind 127.0.0.1:0 --sase-home /tmp/sase
```

The binary binds `127.0.0.1:7629` by default. Non-loopback binds such as `0.0.0.0:7629`, LAN addresses, or tailnet
addresses fail unless `--allow-non-loopback` / `-L` is passed explicitly.

Push-provider examples:

```bash
cargo run -p sase_gateway -- --push-provider test
cargo run -p sase_gateway -- \
  --push-provider fcm \
  --fcm-project-id my-firebase-project \
  --fcm-credential-env SASE_FCM_CREDENTIAL \
  --fcm-dry-run
```

## Contract Snapshot

The committed mobile API contract snapshot lives at:

```text
crates/sase_gateway/contracts/api_v1/mobile_api_v1.json
```

It records the API base path, auth scheme, route list, wire-record field names, event resume header, and example pairing
payloads for future mobile/client phases. Regenerate it after route or wire-shape changes with:

```bash
cargo run -p sase_gateway -- --contract-out crates/sase_gateway/contracts/api_v1/mobile_api_v1.json
```

MVP limitations: notification reads are polling-backed REST reads; only gateway mutations publish state-change SSE
events; oversized or path-unsafe attachments are listed without tokens; agent project context selects only known SASE
projects or prompt-declared VCS refs; helper routes are read-only except update start; xprompt PDF generation is
optional; update status polling is authoritative; and legacy Telegram pending-action JSON remains a compatibility source
while Telegram adoption of the shared store is incremental.
