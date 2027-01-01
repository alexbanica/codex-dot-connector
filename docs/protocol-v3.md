# V3 project assignment protocol

Beta5 accepts one active read-only Explorer assignment. The controller verifies
the private queue and reporter, owns inference and forwards only authenticated
typed reads to the credential-free worker. Historical [V1](protocol-v1.md) and
[V2](protocol-v2.md) records are retained for audit and rollback.

The V3 queue adapter is written to recognize ordinary issues with the title
prefix `codex-dot-v3:` in a verified private repository. It independently
checks the verified author and App against the V3 allowlists. It compares
current issue content with provider evidence and rejects edits and renames.
The command codec accepts bounded JSON objects defined by the
[command schema](../schemas/v3/command.schema.json).

The V3 schema accepts role names for compatibility with archived records.
Beta5 admission authorizes only the Explorer role and rejects other roles
without starting an assignment. A project assignment references a configured repository and the full starting
commit. The assignment ID equals the assignment command ID. The operator grant
binds that ID to the verified author and App, repository, commit, instruction
digest, permitted role and actions.

```json
{
  "version": 3,
  "kind": "assign",
  "command_id": "18357e3d-c1ba-41f0-a166-2623678f147d",
  "repository_id": "example-app",
  "revision": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
  "role": "explorer",
  "instruction": "Review the release notes for this revision."
}
```

The [versioned assignment event](../schemas/v3/event.schema.json) records the
event ID, issue-local sequence, timestamp, assignment ID, configured repository
ID, starting commit and observed state. Event IDs
and sequences are allocated in the ledger transaction. An uncertain effect
keeps its reservation for recovery.

```json
{
  "version": 3,
  "producer": "codex-dot-connector-v3",
  "event_id": "0fa8e4ae-c281-4c93-b4dc-69ae6746bf11",
  "timestamp": "2026-12-31T10:00:00Z",
  "sequence": 1,
  "assignment_id": "18357e3d-c1ba-41f0-a166-2623678f147d",
  "repository_id": "example-app",
  "starting_commit": "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
  "state": "uncertain",
  "reason_code": "session_create_unverified"
}
```

Use the [command reply schema](../schemas/v3/command-reply.schema.json) for
command-issue replies. An unavailable reply includes the command ID and
reporter event metadata. An accepted query may include an assignment snapshot,
session summary, a bounded list page, or a structured outcome. The cursor on a
list page belongs to its verified principal and the query that returned it.
The adapter rechecks the grant before assembling subsequent pages.

A [turn outcome](../schemas/v3/outcome.schema.json) describes a complete or
partial result, a question, or a blocker. The result codec accepts bounded
summary and evidence fields with repository-relative paths and optional line
ranges. Approval commands are outside the read-only profile. Completion
describes a worker outcome. Integration-gated dependencies remain blocked
until verified integration and the required handoff are available.

For a paginated snapshot text read, the byte limit bounds the returned UTF-8
content. While the result reports truncation, pass its next_offset value as
the offset for the next read. Use a limit of at least four bytes to accommodate
any UTF-8 character.

The durable queue cutoff excludes issues whose original creation time is at
or before the configured UTC timestamp. The controller verifies REST and
GraphQL creation identity and time before admission. Restart and edits do
not renew eligibility.

The controller and worker authenticate over private host-local Unix IPC.
Requests and receipts identify the worker incarnation, assignment, generation,
snapshot and operation. A repeated operation with a recorded result returns
the same receipt. An uncertain operation is held for reconciliation.

The configured heartbeat issue carries a reporter-owned [V3 heartbeat](../schemas/v3/heartbeat.schema.json).
The controller updates its own comment after verifying the private repository
and reporter identity. Readiness reports the controller, authenticated worker,
and isolated inference separately. A failed component yields `degraded`;
otherwise the state is `idle` or `busy`. Consumers consider a missing or expired
heartbeat unavailable regardless of the previous state. No assignment contents
or secrets appear in the heartbeat.
