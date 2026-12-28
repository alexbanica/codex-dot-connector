# Codex Dot Connector V1

Status: Approved  
Approval: User approved the complete proposed SPEC on 2026-12-28 with “approve”.

## Purpose and scope

A Dot with GitHub issue access submits a fixed connectivity probe to a private GitHub repository. A headless Docker host polls that repository, runs a real Codex turn and returns a machine-readable result. V1 supports one connector instance and one active job per deployment.

The future public `codex-dot-connector` repository contains generic source, automated tests, Dockerfile, Compose template, protocol documentation, fictional sample configuration and README. The private control repository (`skynet-control` for the initial deployment) contains the issue queue and private orchestration configuration. Credentials live outside Git. Public publication and license adoption require explicit owner approval. Propose Apache-2.0 for its express patent grant and standard attribution terms.

V1 excludes project access, file edits by Codex, deployment, arbitrary instructions, repository selection, concurrent execution and reuse of sessions across jobs. Existing Pi services and RpiInfrastructure skills are outside scope. Keep transport, job validation, execution, persistence and reporting separable so a future protocol revision can add roles, repository allowlists, concurrency and session reuse.

## Request and status protocol

- One open issue per job. A reserved title prefix identifies candidates. The original issue author is verified using the numeric GitHub user ID returned by the authenticated API against an explicit allowlist. The allowlist identifies GitHub principals, so users and integrations acting as the same GitHub principal share its authority. Where GitHub supplies an application attribution, deployments may require its configured ID as well. Deployment documentation shows how to verify the actual writer and select a dedicated principal where available.
- The complete body is a bounded JSON object with exactly three fields: integer `version` equal to 1, canonical lowercase UUIDv4 `job_id`, and `kind` equal to `probe`. Reject duplicate keys, additional fields, unsupported versions and operations, and missing or invalid values. Reject PRs masquerading as issues. Comments carry status only. A durable claim binds the accepted request to its repository and issue identity. Subsequent edits cannot change the claim or turn a rejected issue into a job. Another issue with a previously claimed job ID is rejected.
- Versioned status envelopes contain a producer identity, timestamp, stable event identifier, job ID when valid, state, Codex thread ID when known, and bounded result and evidence codes. Publish status through comments authored by a dedicated, configured reporter account. Dot consumers verify the GitHub comment author and correlate by issue and job ID. Use a configured, pre-created heartbeat issue with one reusable connector-owned comment carrying UTC timestamp, readiness and busy state. A stale heartbeat indicates loss of reporting. Rejections use bounded reason codes and never echo submitted text.
- States are accepted, running, succeeded, failed, rejected and indeterminate. Terminal state is immutable. A result includes only a fixed success marker or an enumerated reason. Evidence records app-server completion and marker verification, with a turn identifier when available. Skip raw logs, prompts, model output and protocol transcripts. Private queue records intentionally contain opaque correlation IDs and timestamps. Exclude hostnames, network details, workspace paths, private configuration and credentials from published evidence.
- Poll with pagination, bounded requests and rate-limit-aware backoff. Persist pending status delivery and reconcile ambiguous GitHub writes by reporter identity and stable event ID. Repeated delivery of an event has the same meaning and cannot trigger execution. Temporary GitHub unavailability must preserve local state and pending results. Require the configured repository to be private before polling or reporting, and suspend GitHub activity if visibility cannot be verified.

## Execution and recovery

- Start the pinned Codex CLI app-server over local stdio using its documented handshake and thread/turn protocol. Create a fresh persistent thread for each accepted job and execute one connector-authored, fixed text-only instruction requesting the exact marker `CODEX_DOT_PROBE_OK`. Issue content never enters Codex input. Success requires an app-server completed turn and the exact marker in the final assistant text. Disable tools and integrations where supported by the pinned release, enforce a read-only execution sandbox and deny approval requests. A tool attempt fails the probe. No project checkout is mounted.
- Persist the claim, thread ID and intent to start a turn before the corresponding execution can proceed. Persist the returned turn ID and terminal evidence as available before publishing outcomes. Use a durable transactional ledger and exclusive local ownership. Keep completed claims across restarts without expiry in V1.
- After restart, restore status delivery and inspect the saved thread and recorded turn or sole candidate turn on a dedicated thread. Reconcile observable terminal evidence and wait within a bounded interval when the turn is demonstrably in flight. If a dispatch might have happened and its outcome cannot be established, record indeterminate and never dispatch that job again. Only jobs with durable proof that dispatch had not begun may resume execution. A fresh request with a fresh ID is a separate operator-initiated probe.
- On shutdown, stop claiming work and give the active turn a bounded grace period. Persist execution state before stopping the worker. Restart follows the same reconciliation rules. Missing or corrupt state for an initialized deployment is a recovery incident. Document keeping and restoring the control state, and using a fresh queue for deliberate reinitialization so old queued jobs cannot replay.

## Deployment and trust boundaries

- Native Linux ARM64 on Raspberry Pi 5 is the first verified target. Use architecture-aware CLI artifact selection and avoid application dependencies on ARM64 so AMD64 can be supported later. Include pinned Codex CLI, Python 3, Git and CA certificates. Run non-root with configurable resource limits. Initial memory ceiling is 8 GB. Persist Codex home, an isolated workspace and connector state across restarts.
- Separate GitHub polling/reporting and Codex execution with container-level secret isolation. Mount the GitHub runtime secret only in the GitHub-facing service and the Codex home only in the worker. Use local IPC with a dedicated shared socket volume and expose no TCP listener. Grant the reporter credential Issues read/write on the single control repository and only the metadata access needed to verify it. Use official Codex device-code login in a private interactive invocation with the persistent Codex home.
- No published ports, privileged mode, host Docker socket or production infrastructure mounts. Allow outbound HTTPS to the required GitHub and OpenAI services, plus infrastructure DNS needed to resolve those destinations. Document required host egress controls and verify them for the target deployment. Compose settings alone do not enforce destination or protocol restrictions.
- Neither image builds nor sample files receive real deployment configuration or credentials. Logs and wire status use allowlisted fields. Device codes and authentication output stay in the operator's private authentication session.

## Evidence and acceptance

| ID | Evidence required |
| --- | --- |
| A1 | Native ARM64 build and running services on Linux ARM64. Inspect runtime user, mounts and resource limit. |
| A2 | Current heartbeat from the trusted reporter in the configured private repository. |
| A3 | The actual Dot creates a private issue with a unique job ID through its enabled GitHub integration. Verify the API-reported writer identity. |
| A4 | A real signed-in Codex turn produces the expected marker and GitHub shows the matching job and thread IDs, terminal status and evidence codes. |
| A5 | The same Dot retrieves the correlated result comment through its enabled GitHub integration. |
| A6 | Restart with existing volumes and show the completed job creates no new turn. Automated fault tests cover the dispatch ambiguity window and status delivery replay. |
| A7 | Verify malformed, unauthorized, unsupported and duplicate submissions never reach Codex. Ordinary issues and comments cannot start work. |
| A8 | Inspect source, image layers, service logs and status payloads for secret/private configuration exposure. Verify the worker cannot read the GitHub secret. |
| A9 | Run a second configuration with fictional identifiers and separately scoped credentials or test fixtures, using unchanged connector source. |

Dot issue creation and comment retrieval depend on the actual Dot surface, repository permissions and workspace policy. Verify both operations on a designated private test queue before relying on them for live acceptance. A direct GitHub API integration test supplies connector evidence only. If the Dot surface lacks either operation, A3 or A5 remains blocked and any alternate transport or integration requires a separate scope decision.

Automated coverage includes protocol validation, identity filtering, repository privacy, pagination, rate limiting, serialized claims, crash recovery, outbox reconciliation, and app-server completion, failure and timeout. README covers configuration, authentication and reauthentication, native deployment, verification, permission and network boundaries, shutdown, volume recovery and the Dot capability prerequisite.

## References

- [Codex app-server protocol](https://developers.openai.com/codex/app-server)
- [Codex authentication](https://developers.openai.com/codex/auth)
- [Codex release installer and architecture selection](https://github.com/openai/codex/blob/main/scripts/install/install.sh)
- [GitHub REST issues](https://docs.github.com/en/rest/issues/issues)
- [GitHub REST issue comments](https://docs.github.com/en/rest/issues/comments)
- [GitHub access in ChatGPT](https://help.openai.com/en/articles/11145903-connecting-github-to-chatgpt)
- [Dots plugin permissions](https://help.openai.com/en/articles/20001529-dots-privacy-security-and-safety-faqs)
