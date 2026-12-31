# Codex Dot Connector

A Dot submits a fixed connectivity probe through a private GitHub issue. A polling
controller claims the issue and asks a separate Codex worker to run one turn.
The controller publishes bounded, machine-readable status on the issue.
See [Protocol V1](docs/protocol-v1.md) for request and result formats.
Persistent conversational sessions are an explicitly enabled pilot described in
[Protocol V2](docs/protocol-v2.md). They accept synthetic text only and do not
provide repository, shell, deployment or host access.

Read-only project assignments use [Protocol V3](docs/protocol-v3.md).
V3 is disabled by default and requires the verified service profile described
in [V3 operations](docs/operations-v3.md).

## Prepare a private test queue

1. Create a dedicated private repository and open a heartbeat issue. Record the
   numeric repository ID and heartbeat issue number. Use a fresh project name
   and queue for each independent deployment.
2. Provision a reporter identity and a PAT scoped to that
   repository with Issues read/write and the metadata read access needed to
   verify repository identity and visibility. Record the reporter's numeric
   GitHub user ID. Keep the token in a private local file.
3. Scope the Dot's GitHub access to the private test queue where supported.
   Enable issue creation and comment retrieval. The Dot submits the request
   and verifies the configured reporter's identity when reading status.
   Create a disposable ordinary issue in the test queue. Inspect the authenticated
   GitHub issue response for `user.id` and, if available,
   `performed_via_github_app.id`. Configure those values for
   the actual writer. Principals shared by multiple integrations share queue
   authority. Use a dedicated writer where supported. Verify comment retrieval
   from the Dot before relying on it for acceptance. If the writer and reporter
   share a GitHub user, set a nonempty `allowed_app_ids` list for the request
   writer. Requests then require both allowlisted IDs. The Dot should accept
   reporter comments only from that user with absent or null
   `performed_via_github_app` metadata.
4. Copy `config.example.toml` to `local/config.toml` and replace the fictional
   IDs privately. Keep the configuration and credential readable by the
   controller's container UID 12001. With rootful Docker and no user namespace
   remapping, the owner can set UID 12001 and mode 0400. Use the corresponding
   host UID with remapping. Compose file-backed secrets use bind mounts, so
   configure permissions on the source file itself.

## Build and start

Use a designated native Linux ARM64 Docker host for the Raspberry Pi 5
deployment. Confirm host identity, `uname -m`, Docker context and server
architecture before building. Run the following in a private operator terminal
from the repository root. The bind mount sources must be absolute paths. Keep
the existing explicit Compose project name when operating an existing deployment
so its named volumes remain attached.

```sh
export CONNECTOR_CONFIG="$(realpath local/config.toml)"
export GITHUB_TOKEN_FILE="$(realpath local/github-token)"
# Keep this exact value if the existing deployment already uses it.
export COMPOSE_PROJECT_NAME=codex-dot-test
docker compose -f docker/compose.yaml config --quiet
docker compose -f docker/compose.yaml build
docker compose -f docker/compose.yaml run --rm login
docker compose -f docker/compose.yaml run --rm --no-deps controller python -m connector initialize
docker compose -f docker/compose.yaml up -d
```

The Compose file is `docker/compose.yaml`, the Dockerfile is
`docker/Dockerfile`, and the repository root is the build context. The image
supports `linux/amd64` and `linux/arm64`. Build natively for the Raspberry Pi 5 on an ARM64 host.

The worker uses a fresh, dedicated Codex home volume at `/var/lib/codex`.
It refuses to start app-server when that home contains `config.toml`, so do not
copy a personal Codex home or add a configuration file there. The login command
runs the official device-code flow and writes auth state to the Codex home
volume. Enable device-code authentication in the account or workspace as
required. Keep device codes and session output private. To
reauthenticate, stop the services, run the login command again using the same
project and volume, then start the services. See the [Codex authentication
guide](https://developers.openai.com/codex/auth).

Configure host enforcement before starting the deployment. Allow controller
HTTPS to GitHub's API, worker and operator login HTTPS to the OpenAI endpoints
required for Codex and authentication, and DNS to the approved resolver.
Apply the restrictions to Docker container egress on the host. Compose networks
separate services, while destination restrictions depend on the host policy.
Verify both allowed traffic and denied traffic from each service network.
There are no published ports. The controller and worker share a Unix socket
directory. Their private mounts use separate UIDs, with the GitHub token
mounted on the controller and Codex home mounted on the worker and login
service. App-server is launched with integrations, plugins, shell, browser,
computer, unified execution and multi-agent features disabled where supported.
The worker requires a read-only, network-disabled turn sandbox and denies
approval requests. The memory limits default to 1 GiB and 7 GiB. Set
`CONTROLLER_MEMORY` and `WORKER_MEMORY` to override them.

## Verify the deployment

- Inspect the ARM64 image, container runtime user, read-only root filesystem,
  memory ceiling, mounts and absence of published ports. Confirm the worker
  cannot read the GitHub secret. Inspect logs, image layers and comment
  payloads using dummy secret canaries for exposure checks.
- Verify a current heartbeat on the configured private issue from the
  configured reporter. A stale heartbeat indicates loss of reporting.
- Have the Dot create a probe issue with a fresh UUIDv4. Check the API-reported
  writer, then have the same Dot read back the status. Verify the reporter,
  job ID, thread ID, terminal state and completion and marker evidence.
- Restart with all volumes and verify the completed job creates no new turn.
  Test unauthorized, malformed, unsupported and duplicate submissions and
  verify the worker receives no corresponding dispatch. Ordinary issues and
  comments cannot start work.
- Exercise a second configuration with a different project and separately
  scoped fixture or test credentials, using the same connector source.

## Stop and recover

Stop the controller first. It stops claiming jobs, persists dispatch state and
observes an active turn for up to the configured shutdown grace period (30
seconds by default). Then stop the worker.

```sh
docker compose -f docker/compose.yaml stop controller
docker compose -f docker/compose.yaml stop worker
```

Keep the state, Codex home and workspace volumes across restarts. Back up
persistent state while stopped, preserving the ledger together with any
SQLite companion files, and protect the Codex home as an authentication
secret. Restore only a consistent state for the same private queue. Missing,
corrupt or uncertain state is a recovery incident. A stale backup may lack
dispatch intents written after it was taken. Keep the connector stopped until
continuity is established. A V1 probe thread with durable proof that dispatch
never began may be replaced if it disappeared. An uncertain dispatch is
reconciled from its saved thread and is never replayed. If its result cannot be
established, it becomes `indeterminate`. Use a new queue and project for
deliberate reinitialization so old queued jobs cannot replay.

## Enable V2 and upgrade

V2 is off by default. To enable it, set `v2_enabled = true` and configure
nonempty `allowed_user_ids` and `allowed_app_ids`. V2 requires both the numeric
GitHub author and App IDs on every command, including when reporter and writer
are separate. The issue must be original, unedited content. See the protocol
for the command title, JSON schema, event format and Dot consumer rules.

Upgrade the existing deployment in place with the same Compose project name,
controller state volume, Codex home volume and workspace volume. Stop the
controller and worker, make a consistent backup of the stopped controller
database (including SQLite companion files), and preserve the Codex home and
workspace volumes. Then install/build the new image, update the config, and
start with the same volumes. The additive migration preserves V1 records and
pending outbox events. A migration error must stop V2 polling. Do not remove,
initialize over, or recreate the database. Keep each volume attached to its
existing service and project. The controller state is authoritative for
commands and turn intents. Codex home holds authentication and thread history.
Keep the isolated probe workspace and preserve existing ownership.
controller state uses UID 12001, Codex home and probe workspace use UID 12002,
and the shared IPC directory uses group 12000.

Do not run old and new controller or worker versions against these volumes at
the same time. The ledger keeps the original V1 admission policy. If the
existing separate reporter allowed author-only V1 probes, adding App IDs for
V2 leaves that V1 policy intact. Existing V1 App requirements remain binding.
A new deployment with both versions enabled requires both IDs on both protocols.
Keep GitHub GraphQL issue and timeline read access available for V2 admission.

For rollback, stop both services and retain all three volumes. Roll back only
to a version that can open the migrated state without modifying or discarding
V2 tables, or restore the complete pre-upgrade backup while all services are
stopped. Rollback is safe only when there are no unresolved turns, outstanding
questions or blockers, or pending reports. A restored snapshot can omit later
command claims or dispatch intents. Keep the deployment stopped until the
queue, ledger and thread histories have been reconciled. Retain all V2 claims
before ever enabling V2 again on that queue. If continuity cannot be proven,
quarantine the restored state and use a new private queue and project.

## Synthetic V2 live acceptance

Live acceptance needs separate authorization for the private queue and signed-in
worker. Use only disposable synthetic instructions and the configured original
issue writer. Create, list, inspect, resume, send, respond and interrupt
sessions. Exercise a clarification, reject a stale correlation ID, and verify
the same thread with distinct turn IDs. Check the bounded result and evidence.
Confirm resume preserves the thread without starting a turn. Observe progress
on a long turn. Interrupt a separate turn by ID and verify terminal interruption.
Restart with completed and awaiting-input sessions. Inspect both snapshots,
answer the saved request and confirm no prior V1 job or V2 turn executes again. Verify unauthorized,
edited, malformed and duplicate issues are rejected and ordinary comments do
not execute. Run a fresh V1 probe and confirm its original status format. Keep
fixture results separate from these live observations. Fixtures do not establish
provider, model, deployed isolation or restart behavior.

## CI and image publication

GitHub Actions runs the unit suite and compiles `connector/` and `tests/` with
Python 3.13 on pull requests targeting `main` and pushes to `main`. Tag pushes
run the same validation for that tagged revision before the publication job.
Tags must start with an ASCII letter or digit and contain at most 128 ASCII
letters, digits, underscores, dots or hyphens. A valid tag publishes only
`forgejo.alexlab.nl/alexlab/codex-dot-connector:<git-tag>` for `linux/arm64`.

The publication workflow needs repository secrets `FORGEJO_REGISTRY_USERNAME`
and `FORGEJO_REGISTRY_TOKEN`. The workflow uses them only for the Forgejo
registry login step. It does not create release tags or deploy the image.

## Local checks

Run from the repository root with Python 3.13:

```sh
python3.13 -m unittest discover -s tests -v
python3.13 -m compileall -q connector tests
CONNECTOR_CONFIG="$PWD/config.example.toml" GITHUB_TOKEN_FILE="$PWD/local/fictional-token" \
  docker compose -f docker/compose.yaml --env-file /dev/null config --quiet
```

The real signed-in turn and Dot readback require separately authorized live
verification. This repository includes its [Apache License 2.0](LICENSE).
