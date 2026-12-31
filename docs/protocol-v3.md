# V3 project assignment protocol

V3 is under development. The controller rejects an explicit V3 opt-in before
opening the ledger or reading the queue credential. The V1 and V2 protocols
remain available through their existing entry points.

The command and event codecs and repository, queue, ledger, role and publication
adapters are isolated draft components. The controller does not connect them to
a V3 assignment lifecycle, worker service or publication credential broker.
These examples document the draft wire format. They cannot be submitted through
the running controller.

The V3 queue adapter is written to recognize ordinary issues with the title
prefix `codex-dot-v3:` in a verified private repository. It independently
checks the verified author and App against the V3 allowlists. It compares
current issue content with provider evidence and rejects edits and renames.
The command codec accepts bounded JSON objects defined by the
[command schema](../schemas/v3/command.schema.json).

A project assignment references a configured repository and the full starting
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
  "role": "code-reviewer",
  "instruction": "Review the release notes for this revision."
}
```

The [versioned assignment event](../schemas/v3/event.schema.json) records the
event ID, issue-local sequence, timestamp, assignment ID, configured repository
ID, starting commit and observed state. In the draft ledger adapter, event IDs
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
