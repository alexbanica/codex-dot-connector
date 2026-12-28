# Codex Dot Connector V1 implementation plan

Status: Approved  
Approval: User approved the complete proposed PLAN on 2026-12-28 with “approve”.

## Baseline and delivery

The approved sibling SPEC.md is authoritative. This is a new repository. Use the existing planning directory at /home/alexbanica/workspace/codex-dot-connector as the implementation checkout. Verify that only the approved pair is present and that the directory is neither an existing repository nor part of a parent checkout. Initialize an independent repository with `git init -b main` from an unborn branch. Parent owns Git and must stage only approved artifacts and assigned source, inspect the index, run `git diff --cached --check`, commit locally, and verify branch, HEAD, contents and clean status. Preserve unrelated paths. No remote, push, PR, license adoption or public publication is authorized by implementation approval. Retain the Apache-2.0 proposal in SPEC and request an explicit license decision before incorporating a license or publishing.

## Units and order

| Unit | Ownership and dependencies | Work and evidence |
| --- | --- | --- |
| U1 | Protocol developer owns docs/protocol-v1.md, connector/protocol.py, tests/test_protocol.py. Starts first. | Define reserved prefix, strict bounded JSON, numeric GitHub author and optional app attribution checks, stable event IDs and fixed status/evidence codes. Document examples with fictional IDs and tests for invalid requests, identity and status correlation. |
| U2 | Queue developer owns connector/github.py, connector/store.py, connector/controller.py and corresponding tests. Requires U1 interfaces. | Use Python 3 standard library HTTP and SQLite, transactional unique repo/issue and job keys, exclusive controller lock and transactional outbox. Validate private repository identity, page open candidates, reconcile uncertain comment outcomes and retry rate limits with bounded backoff. Persist durable execution intent before asking the worker to start a turn. Require explicit initialization for a new ledger, refuse corrupted state and document recovery. Cover restart, poll and delivery failures, rejected issues, config changes and replay. |
| U3 | Worker developer owns connector/worker.py, connector/app_server.py, connector/ipc.py and corresponding tests. Requires U1 interfaces. | Use framed, bounded JSON over a permission-restricted Unix socket, with worker operations limited to readiness, thread creation, probe dispatch and read/reconcile. Use Codex CLI 0.180.0 from the official release, verify platform artifact integrity from upstream metadata, and pin the app-server contract to generated schema from that binary. Use stdio, read-only sandbox, no approvals, fixed prompt and fixed result. Persist thread and turn association in controller before/after dispatch as appropriate. Never repeat an ambiguous dispatch. Cover worker loss, timeouts, permission requests, tool attempts and mismatched marker. |
| U4 | Packaging developer owns Dockerfile, compose.yaml, .dockerignore, .gitignore, config.example.toml and connector/config.py. Integrates U2 and U3. | Debian slim Python base with pinned base digest, Git and CA certificates. Common image, two non-root services with a shared socket volume and separately readable state mounts. Default ceilings 1 GiB controller and 7 GiB worker, configurable. Read-only root filesystems with dedicated writable mounts and temporary storage. GitHub secret file mounted to controller only. Codex home available only to worker and operator login invocation. Fail closed if controls required by SPEC are unavailable. |
| U5 | Parent owns initial README.md and integration glue outside prior ownership, documentation writer synchronizes README and protocol docs after QA. Requires U1–U4. | Document clean setup, explicit initialization, private queue and heartbeat provisioning, sender/reporter identity verification, device login, egress configuration and checks, second configuration, recovery and shutdown. Validate examples and trace. |

After U1, the parent and U2/U3 owners agree the shared IPC and persistence contract before either dependent unit edits production code. U3 owns shared request and response types in connector/ipc.py, and U2 owns ledger transitions. The parent records the agreed operation payloads, durable-before-send boundary, acknowledgement meaning, identifier ownership, timeout handling, and read-only reconciliation outcomes in the implementation handoff. The parent then integrates units and handles acceptance and corrections. Limit further research to pinned app-server schema, release integrity, GitHub Issues API and Docker behavior affecting approved acceptance. Confirm the binary's actual sandbox, tool policy and schema support before claiming worker compatibility. Keep production and tests together in each unit. Dispose any supported finding and rerun affected checks.

## Validation and release boundary

Run `python3 -m unittest discover -s tests -v`, `python3 -m compileall -q connector tests`, `docker compose config --quiet` with fictional local configuration, and `git diff --check` plus the staged equivalent. Add subprocess fixtures for a fake app-server and HTTP fixtures for GitHub. Include crash before dispatch with proof permitting exactly one subsequent dispatch, acknowledgement loss with no redispatch, replay after completion, hostile issue bodies and status delivery with lost acknowledgements. Exercise thread recovery with a recorded turn ID and with a sole candidate turn. Assert that a demonstrably in-flight turn is observed within the configured deadline, and that absent, ambiguous or unresolved evidence reaches indeterminate without another dispatch. Inspect images and logs with dummy secret canaries. Trace logs and status payloads to their allowlisted fields.

On a separately authorized native Linux ARM64 Docker target, verify `uname -m`, Docker architecture, run `docker compose build` without emulation, and verify image architecture, non-root services, memory ceilings, mount isolation and network policy. The owner provisions the dedicated private test queue, installs/permits the Dot's issue and comment tools, provisions the reporter credential privately, and performs the interactive device-code authorization. Verify host identity and the exact private repository before any live effect. Use only a designated test project name, disposable test data and authorized egress controls. Verify heartbeat, real Dot submission and readback, typed result, completed-job restart and rejection cases. Use a second configuration with fixtures to demonstrate portability. These live inputs and effects are separate from approval of this PLAN. When they are unavailable, finish independent local validation and retain DRAFT with the exact unmet acceptance criteria. No Pi service changes and no RpiInfrastructure skill integration.

## Assurance and completion

Full assurance applies because of a new external producer/consumer protocol, trust boundaries, credentials and deployment packaging. Planning involves one technical integration domain, so architect planning review does not trigger. Implementation uses independent integrated code and contract reviews, consolidated corrections and affected validation, final QA, and one documentation-writer pass. A standalone security reviewer has not been requested. Reviewers operate read-only with no credentials. QA records actual commands, results, skips and residual failures. Parent checks approved scope, findings, final diff, documentation, evidence, and Git state. Report checkpoints with actual local commit state and push state. A complete local delivery requires the approved pair, clean verified commit, complete implementation and accepted evidence. Commit safe partial work locally as DRAFT if blocked, with missing criteria, verified SHA and branch for recovery. Never mark live outcomes complete based on fixtures.

## Requirement-to-delivery trace

| SPEC reference | Units and evidence |
| --- | --- |
| Purpose and scope, repo split, future extension, exclusions | U1–U5 boundaries and docs. Local branch inspection. Private provisioning and publication are external owner actions. |
| Request and status protocol | U1–U2 parser and API tests, duplicate and edit handling, private-only reporting, heartbeat and outbox evidence. |
| Execution and recovery | U2–U4 durable ledger, IPC, worker tests, interruption/restart and ambiguity fixtures. |
| Deployment and trust boundaries | U3–U5 Compose inspection, isolation, operator login, native build and egress verification. |
| A1 | U4 image and native container inspection. |
| A2, A3, A5 | U1–U2, U5 live private heartbeat, actual Dot-created issue and comment readback. |
| A4 | U1–U4 real turn evidence and correlated result. |
| A6 | U2–U4 crash fixtures and native restart evidence. |
| A7 | U1–U3 invalid candidate cases and no worker calls. |
| A8 | U1–U5 source, image, mount, payload and log inspection. |
| A9 | U4–U5 second deployment configuration against fixtures. |

Approved SPEC SHA-256: a706903994ce3bcbed04611325721b6f07266106810c735748448abbbd0d5fea

## Planning readiness evidence

Independent plan-readiness review verified the approved SPEC digest and reviewed PLAN revision `81d2f754116e47b4f12fb0544c459da5fc61fd27b7a03a210ae273114112e40a`. Coverage included scope, requirements, dependencies, ownership, acceptance mapping and delivery. Parent resolved both findings by defining the U2/U3 interface handoff and making restart recovery cases explicit. No live or implementation validation was performed in planning.
