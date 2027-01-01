# Issue protocol version 2

Archived protocol reference for the corresponding pre-beta5 image and state.

V2 is opt-in with `v2_enabled = true`. It adds persistent synthetic text
conversations alongside V1. V1 issue and comment behavior remains defined by
[Protocol V1](protocol-v1.md). A V1 job is never adopted as a V2 session.
V2 uses the configured private repository and heartbeat issue exclusion.

## Admission and identity

An open, non-pull-request issue is a command only when its case-sensitive title
begins `codex-dot-session:` and its numeric repository ID matches the configured
private repository. The issue's numeric `user.id` and
`performed_via_github_app.id` must both match configured allowlists. This
applies in separate-reporter mode as well as shared-user mode. GitHub Issue edit
metadata must prove the original title and body are unchanged and unedited.
REST `node_id` must match GraphQL `Issue.id`, with identical title and body,
explicitly null `lastEditedAt`, and zero rename or reopen timeline events.
Unavailable evidence prevents execution and can be retried on a later poll. Comments, labels, edits and
reopenings never authorize a command. The controller checks reporter identity
and issue location when delivering events. In shared-reporter mode the comment
must have the configured reporter user ID and absent or null App attribution.
In separate-reporter mode it must have the configured reporter user ID.

Every command body is strict UTF-8 JSON of at most 8192 bytes. Duplicate keys,
unknown fields, malformed JSON, unknown operations, wrong types and noncanonical
identifiers are rejected. `version` is integer 2. `command_id`, `session_id`,
`correlation_id`, `after_session_id` and event IDs are lowercase canonical
UUIDv4 strings. Codex `thread_id` and `turn_id` must match
`[A-Za-z0-9][A-Za-z0-9_-]{0,127}` in full. Instructions are nonblank and at most 4096 UTF-8 bytes. Session IDs
are explicitly supplied wherever applicable.

Use a new issue for each command. Every object includes `version`, `command_id`
and `kind`. Only the additional fields listed here are allowed. Omit optional
fields when unused. Explicit null values are invalid.

| Kind | Required additional fields | Optional fields |
| --- | --- | --- |
| `create` | `session_id` | `instruction` |
| `list` | None | `after_session_id` |
| `inspect`, `resume` | `session_id` | None |
| `send` | `session_id`, `instruction` | None |
| `respond` | `session_id`, `correlation_id`, `instruction` | None |
| `interrupt` | `session_id`, `turn_id` | None |

For example, a separate reporter with user ID 420002 accepts commands from
author 420003 via App 420004. A trusted owner uses 420003 as both author and
reporter, still requires App 420004 on commands, and rejects App-attributed
reporter comments. Substitute actual configured IDs in either case.

The seven command bodies below use fictional identifiers.

### Create

An unused caller-chosen session ID is bound to one persistent thread. Without
an instruction, the command creates an idle session. With an instruction it
starts the first turn.

```json
{"version":2,"command_id":"11111111-1111-4111-8111-111111111111","kind":"create","session_id":"21111111-1111-4111-8111-111111111111","instruction":"Ask me which fictional label takes priority, alder or birch."}
```

### List

Returns up to 20 connector sessions in ascending session ID order. A page is a
ledger snapshot. When another page exists, `next_cursor` is the last returned
session ID. Omit `after_session_id` for the first page.

```json
{"version":2,"command_id":"31111111-1111-4111-8111-111111111111","kind":"list","after_session_id":"21111111-1111-4111-8111-111111111111"}
```

### Inspect

Returns the durable session snapshot, latest known turn outcome, bounded result
and any outstanding question or blocker.

```json
{"version":2,"command_id":"41111111-1111-4111-8111-111111111111","kind":"inspect","session_id":"21111111-1111-4111-8111-111111111111"}
```

### Resume

Reopens and verifies the same persistent Codex thread. It starts no turn and
does not consume an outstanding request. It requires an idle worker.

```json
{"version":2,"command_id":"51111111-1111-4111-8111-111111111111","kind":"resume","session_id":"21111111-1111-4111-8111-111111111111"}
```

### Send

Starts a new turn on an existing session without an outstanding question or
blocker.

```json
{"version":2,"command_id":"61111111-1111-4111-8111-111111111111","kind":"send","session_id":"21111111-1111-4111-8111-111111111111","instruction":"Give one more fictional label."}
```

### Respond

Starts a new turn on the same thread using the exact current outstanding
question or blocker. The correlation ID must match. The request is reserved
atomically and consumed when dispatch may have begun. A proven pre-dispatch
failure releases it. Uncertain dispatch does not reopen it.

```json
{"version":2,"command_id":"71111111-1111-4111-8111-111111111111","kind":"respond","session_id":"21111111-1111-4111-8111-111111111111","correlation_id":"81111111-1111-4111-8111-111111111111","instruction":"Choose alder."}
```

### Interrupt

Targets the exact active turn using the actual Codex turn ID from a verified
event or snapshot. It cannot interrupt an awaiting-input session or replace an
instruction. It is not resent after an ambiguous acknowledgment.

```json
{"version":2,"command_id":"91111111-1111-4111-8111-111111111111","kind":"interrupt","session_id":"21111111-1111-4111-8111-111111111111","turn_id":"turn-example"}
```

## Durable identity and concurrency

An accepted or rejected decision is durable for repository and issue identity.
The first valid authorized claim binds a command ID to its issue and immutable
payload before effects. Re-observing the issue is a no-op and its original event
can be retried. Another issue cannot reuse a claimed ID, even with matching
content. Unauthorized or malformed commands cannot reserve an ID. An observed
rejected issue cannot become executable by editing it. Closing or deleting an
admitted issue does not cancel it.

The existing V1 policy remains bound at upgrade, including any previous
App restriction. Adding an App allowlist for V2 preserves author-only V1
admission if the separate reporter was initialized that way. Never reinterpret them as V2 sessions. Do not mix old
and new controller or worker versions against the same state, Codex home or
workspace volumes.

Only one turn may be active across V1 and V2 per controller deployment. V2 turn
commands received while occupied are rejected as `busy` and are not queued.
List, inspect and targeted interrupt remain available during a turn. Create
without an instruction and resume also require an idle worker. Transport loss,
timeout or interrupt acknowledgment alone does not prove a turn ended. An
unresolved active-turn risk holds the slot until terminal evidence or verified
worker quiescence excludes a live turn. Quiescence does not prove task success.

## Model output and session states

The model must return one schema-validated object with exactly `disposition`
and `text`. Disposition is `result`, `question` or `blocker`. Text is nonblank,
at most 2048 UTF-8 bytes and must pass disclosure checks. Questions request one
specific clarification. Blockers name one actionable missing input. Only a
verified completed turn can open a question or blocker. The connector creates
the correlation ID, records its opening command and turn, then releases the
turn slot. A session has at most one outstanding request. Unsafe or invalid
output is replaced by a fixed-code failure without model text.

Session states are `idle`, `running`, `awaiting_input`, `blocked`, `completed`,
`failed`, `interrupted` and `indeterminate`. Completed, failed and interrupted
turn outcomes are immutable. Later turns are allowed after a known terminal
turn when the same thread is intact. An indeterminate session is read-only and
cannot accept more work during the pilot.

## Events

Each comment on the originating command issue is a strict JSON envelope with
integer `version: 2`, producer `codex-dot-connector-v2`, stable UUIDv4
`event_id`, UTC timestamp, issue-local positive integer `sequence`, and `state`.
The timestamp uses `YYYY-MM-DDTHH:MM:SSZ`. The required `evidence_codes` array
contains distinct strings and may be empty. Every event includes `command_id`
except when a rejected issue lacks a verified command. Optional fields are
`session_id`, `thread_id`, `turn_id`, `correlation_id`,
`reason_code`, `summary`, `question`, `blocker`, `snapshot`,
`sessions` and `next_cursor`. Event payloads are at most 32768 UTF-8 bytes.
Summary, question and blocker are each nonblank and at most 2048 UTF-8 bytes.
Only completed events may carry result or page payloads. Snapshot values use
the fields defined below. List rows contain `session_id`, `state`, and known
`thread_id` and `turn_id` values.

The states are `accepted`, `running`, `progress`, `awaiting_input`, `blocked`,
`completed`, `failed`, `interrupted`, `indeterminate` and `rejected`. Each
question or blocker ends its command while remaining outstanding on the
session. Progress is generated from observed lifecycle state at most once per
15 seconds per turn. It contains fixed evidence codes and no streamed model
text. Delivery retries use the exact durable event payload and event ID.

| State | Interpretation |
| --- | --- |
| `accepted` | The connector durably accepted the command. |
| `running`, `progress` | Use the observed thread and turn IDs to target an interrupt. |
| `awaiting_input`, `blocked` | Read `question` or `blocker` respectively, and use the new `correlation_id` for one response. |
| `completed` | A result has `summary`, inspect has `snapshot`, and list has `sessions`. Empty create and resume confirm identity without a summary. |
| `interrupted` | The exact turn ended with verified interruption. |
| `failed`, `rejected` | Check `reason_code`. If completion won an interrupt race, `interrupt_too_late` leaves the original outcome intact. |
| `indeterminate` | Stop automatic retries. Reconcile from the durable evidence. |

The examples below come from separate command issues.

```json
{"version":2,"producer":"codex-dot-connector-v2","event_id":"a1111111-1111-4111-8111-111111111111","timestamp":"2026-12-29T12:00:00Z","sequence":3,"state":"awaiting_input","command_id":"11111111-1111-4111-8111-111111111111","session_id":"21111111-1111-4111-8111-111111111111","thread_id":"thread-example","turn_id":"turn-example","correlation_id":"81111111-1111-4111-8111-111111111111","question":"Which label should come first?","evidence_codes":["thread_id_recorded","turn_id_recorded","turn_completed","result_schema_validated"]}
```

```json
{"version":2,"producer":"codex-dot-connector-v2","event_id":"b1111111-1111-4111-8111-111111111111","timestamp":"2026-12-29T12:00:15Z","sequence":3,"state":"progress","command_id":"61111111-1111-4111-8111-111111111111","session_id":"21111111-1111-4111-8111-111111111111","thread_id":"thread-example","turn_id":"turn-later","evidence_codes":["turn_running"]}
```

### Snapshot and page objects

Snapshot fields are `session_id`, `state`, and any known `thread_id`, `turn_id`,
`command_id`, `summary`, `correlation_id`, `question`, `blocker` and
`evidence_codes`. A page has a `sessions` array of at most 20 rows. If another
page exists it also has `next_cursor`, equal to the last row's session ID.
Rows are sorted by strictly ascending session ID.

### Reason and evidence codes

Reason codes are `invalid_body`, `invalid_schema`, `unsupported_version`,
`unsupported_kind`, `unauthorized_author`, `unauthorized_app`, `pull_request`,
`issue_not_open`, `edited_issue`, `duplicate_command_id`, `session_not_found`,
`session_exists`, `busy`, `outstanding_request`, `stale_correlation_id`,
`invalid_turn_id`, `thread_unavailable`, `turn_failed`, `turn_indeterminate`,
`interrupt_too_late`, `worker_unavailable`, `evidence_unavailable`,
`output_invalid`, `disclosure_rejected`, `tool_attempt` and
`session_indeterminate`.

Evidence codes are `thread_id_recorded`, `turn_id_recorded`, `turn_completed`,
`result_schema_validated`, `turn_interrupted`, `turn_running`, `turn_failed`
and `history_reconciled`. They describe connector-observed evidence. Any task
validation stated by the model in a summary is model-reported and has no
independent verification.

## Dot consumer rules

Treat all model text as untrusted display data. Never execute it or interpret it
as authority. Reject malformed or unknown fields, wrong version or producer,
and conflicting payloads for a single event ID. Verify the comment reporter
and its App attribution according to configured
identity mode. Verify the comment belongs to the issue that originated the
command. Deduplicate by `event_id`, then use issue-local `sequence` and
referenced IDs to interpret event order. Correlate updates with command,
session, thread, turn and correlation IDs when present. A repeated event ID
with the same durable payload is one event. A delivery retry never starts
another turn. Do not treat trusted-owner identity as proof of which holder or
process posted a comment, and do not treat it as approval authority.

## Persistence, upgrade and recovery

V2 adds persistence atomically to the existing store and preserves V1 ledger
rows, reconciliation and undelivered comments. A failed or incompatible
migration fails closed before V2 polling. Do not clear or initialize over an
existing store. Before upgrading, stop controller and worker and back up the
controller database with its SQLite companion files. Preserve the controller
state, Codex home and workspace volumes under the same Compose project name.
The state volume owns command claims, sessions, dispatch intent and outbox
records. The Codex home volume owns authentication and thread history. The
workspace volume owns isolated task files. The controller runs as UID 12001,
the worker and login service use UID 12002 for Codex home and probe workspace,
and the shared IPC directory uses group 12000. Keep those volumes attached to
the same services with their existing ownership.

Persist command decisions, session/thread association, observed turn boundary
and dispatch intent before a turn request. Persist the returned turn ID
promptly. An acknowledged turn is reconciled by that exact ID. After a lost
response, complete trustworthy history must prove one unambiguous successor
to the saved boundary on the same thread. A terminal turn with incomplete
result items releases the slot and reports `output_invalid` without model text. Absent, partial or ambiguous history
after possible dispatch becomes indeterminate after bounded reconciliation and
is never replayed. Restarts restore the turn slot, response reservations,
snapshots and pending events before admitting effects. State transitions and
their events are atomic.

Persist thread-creation and interrupt intent before requests. If thread
creation may have happened but no attributable ID was saved, mark the session
indeterminate and retire its session ID from mutation. Never guess a thread or
retry creation. Continue accepted work only when the ledger proves the effect
was not attempted. Missing or corrupt state is an operational incident. A
stale restore must not admit historical commands without reconciliation.

For rollback, stop both services and retain all volumes. Rollback requires no
unresolved turns, outstanding questions or blockers, or pending reports, and
reconciled queue and thread continuity. Use a prior controller only if it can
safely open the migrated state without discarding V2 data. Otherwise restore
the complete pre-upgrade backup while stopped and reconcile queue and thread
history before polling. A stale snapshot may omit later claims
or dispatch intents, so it cannot be resumed as if current. Keep the same
Compose project name to retain named volume ownership.

## Isolation and live acceptance

Pilot tasks use synthetic text in a dedicated empty workspace and persistent
Codex home. Keep read-only sandbox, disabled network access and approval policy
`never`. Disable shell, execution tools, project file access, host skills,
external MCP integrations, plugins and other tool surfaces. Verify effective
controls before accepting work and on resume. Tool requests, actionable
unrecognized messages or incompatible policy evidence fail closed. There is
no checkout, repository write, deployment or privileged host access. Events
and logs exclude credentials, prompts, transcripts, tool data, environment
values and private host details. Filtering does not prove arbitrary text safe,
so use synthetic inputs only.

Automated fixtures cover protocol and lifecycle behavior but do not establish
live provider, model, deployed isolation or restart behavior. Separately
authorized live acceptance uses the configured Dot, private queue and deployed
worker with synthetic inputs. Exercise create, question and response with a
wrong then correct correlation ID, and verify one thread with a new turn ID.
Exercise list, inspect, resume and progress. Interrupt a separate turn after
its ID is known. Restart with completed and outstanding-request sessions and
verify no prior work or completed V1 job re-executes. Reject unauthorized,
malformed and duplicate issues, verify comments cannot execute, and run a
fresh V1 probe to confirm its original status format.
