# Issue protocol version 1

Archived protocol reference for the corresponding pre-beta5 image and state.

## Request

The configured repository must be private and its numeric ID must match configuration before polling or reporting. An open issue is a candidate only when its title begins with `codex-dot-probe:`. The service checks that the issue is not a pull request and compares the numeric `user.id` returned by GitHub with the configured author ID allowlist. A deployment may also require the numeric ID in `performed_via_github_app` to match its configured app ID allowlist. These IDs identify the GitHub principals reported by the API. Without an app allowlist, the reporter ID must be outside the request-author allowlist. If the reporter ID is also an allowed request author, configuration requires a nonempty `allowed_app_ids` list. Every request in that configuration must match both allowlists. This rejects ordinary manually opened issues, including those from the shared user.

The complete issue body is UTF-8 JSON no larger than 4096 bytes. It has exactly the three fields shown below.

```json
{"version":1,"job_id":"01234567-89ab-4cde-8fab-0123456789ab","kind":"probe"}
```

`version` must be the integer `1`, `job_id` must be a canonical lowercase UUIDv4, and `kind` must be `probe`. Duplicate keys, malformed JSON, extra or missing fields, unsupported versions and operations, invalid identifiers, and oversized bodies are rejected. The request body is not sent to Codex. The durable claim binds a job ID to the repository and issue identity. Later issue edits cannot change that claim or make a rejected issue executable. Another issue cannot reuse a claimed job ID.

## Status

Status is posted as a comment by the configured reporter principal. In shared-user mode, configure the controller with a PAT for the shared user. The controller checks the authenticated user and verifies that status and heartbeat comments have the reporter's numeric `user.id` and no GitHub App attribution (the field is absent or null). A consumer verifies the comment author, also checks for absent or null app attribution in shared-user mode, and correlates the comment's issue location with its job ID. Each event is a version 1 JSON envelope with producer `codex-dot-connector-v1`, UTC timestamp, stable UUIDv4 `event_id`, state and evidence code list. It may also contain a validated job ID, thread ID, turn ID, result code and bounded reason code. Retries reuse the same event ID and payload.

States are `accepted`, `running`, `succeeded`, `failed`, `rejected` and `indeterminate`. Result codes are `CODEX_DOT_PROBE_OK`, `execution_failed`, `execution_indeterminate` and `request_rejected`. Evidence codes are `app_server_completed`, `marker_verified` and `turn_id_recorded`. Events include only fields that are known. A rejection or execution failure may carry a bounded `reason_code` and never repeats submitted text. Events do not include prompts, model output, raw logs, protocol transcripts, hostnames, network details, workspace paths, private configuration or credentials.

The following success event uses fictional IDs.

```json
{"evidence_codes":["app_server_completed","turn_id_recorded","marker_verified"],"event_id":"11234567-89ab-4cde-8fab-0123456789ab","job_id":"01234567-89ab-4cde-8fab-0123456789ab","producer":"codex-dot-connector-v1","result_code":"CODEX_DOT_PROBE_OK","state":"succeeded","thread_id":"thread-example","timestamp":"2026-12-28T12:00:00Z","turn_id":"turn-example","version":1}
```

Repeated delivery of the same event keeps the same meaning and never starts execution. Terminal states are immutable. Heartbeat status uses a configured, pre-created issue and one reusable comment authored by the configured reporter. Its JSON has `protocol` equal to `codex-dot-connector-heartbeat-v1`, a UTC `timestamp`, boolean `ready`, and boolean `busy`. The following heartbeat uses fictional values.

```json
{"busy":false,"protocol":"codex-dot-connector-heartbeat-v1","ready":true,"timestamp":"2026-12-28T12:00:00Z"}
```

A stale heartbeat indicates reporting loss. Readiness reflects the worker’s local app-server and account status. The probe result supplies separate evidence of a completed turn.

## Execution and recovery

The worker uses a fresh dedicated Codex home. It refuses to start app-server if `config.toml` exists there. It launches the pinned app-server with integrations, shell, browser, computer, unified execution, plugins and multi-agent features disabled where supported, denies approval requests, and requires a read-only turn sandbox with network access disabled. A tool attempt fails the probe.

The controller persists a thread ID before dispatch intent. If dispatch intent is durably false, a vanished unused thread can be replaced and the job can proceed. Once dispatch intent is true, the controller inspects the recorded thread and turn, or its sole candidate turn when the turn ID was not recorded. It waits within the configured bound for an observed in-flight turn. If dispatch may have occurred and the result cannot be established, the job becomes `indeterminate` and cannot dispatch again. Restart and shutdown use this same reconciliation rule. Keep the state, Codex home and workspace volumes. Treat missing, corrupt or uncertain state as a recovery incident and use a new queue for deliberate reinitialization.
