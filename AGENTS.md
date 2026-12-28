# Repository instructions

## Source and test map

- `connector/controller.py` composes configuration, SQLite, GitHub and worker
  dependencies and runs the controller service. `connector/__main__.py` owns
  the controller CLI entry point.
- `connector/application/` coordinates polling, execution, reconciliation and
  reporting through explicit dependency protocols.
- `connector/domain/` holds typed job identity, durable claim, lifecycle state,
  inspection outcome, issue candidate and status event objects with their rules.
- `connector/adapters/` translates SQLite records, GitHub payloads, Unix socket
  messages and Codex app-server protocol data at I/O boundaries.
- `connector/worker.py` owns the worker CLI and socket server. The app-server
  adapter runs the fixed isolated probe.
- `tests/test_controller.py` and `tests/test_integration.py` cover controller
  lifecycle, local queue fixtures, event delivery and recovery. The other
  `tests/test_*.py` files cover config, GitHub, protocol, SQLite, subprocess,
  worker and entry points. `tests/fixtures/` contains local fixtures.

## Implementation rules

Use Python 3.13 and the standard library for connector runtime dependencies.
Keep domain types immutable when they represent durable identities or outcomes.
Pass application dependencies explicitly and convert wire and ledger records in
adapters. Use `docs/protocol-v1.md` as the V1 issue and comment contract.

Preserve the SQLite schema, transaction boundaries and pending outbox records.
A durable claim binds a job ID to repository and issue identity. Persist the
thread and dispatch intent before worker dispatch. If dispatch may have begun,
reconcile the saved thread and turn evidence after restart and never redispatch
an ambiguous outcome. Keep reporter and writer identity checks and fail-closed
behavior at the GitHub boundary. Preserve single-job execution and the supported
`linux/amd64` and `linux/arm64` container platforms.

## Planning artifacts

Keep new local planning files under root `specs/`, named
`SPEC-<topic>.md` and `PLAN-<topic>.md`. The root-anchored `.gitignore` rule
ignores `specs/`; approval artifacts stay local and do not ship in the Git tree.
The historical root `SPEC.md` and `PLAN.md` were removed. The approved
maintenance pair is available in the invoking local checkout when implementation
work is active.

## Container and validation commands

Run commands from the repository root. The Compose file is `docker/compose.yaml`,
the Dockerfile is `docker/Dockerfile`, and the repository root is the build
context. Use absolute host paths for `CONNECTOR_CONFIG` and `GITHUB_TOKEN_FILE`.
Retain the exact existing `COMPOSE_PROJECT_NAME` value when operating a
deployment so its named volumes stay attached. `codex-dot-test` below is the
example value.

```sh
python3.13 -m unittest discover -s tests -v
python3.13 -m compileall -q connector tests
export CONNECTOR_CONFIG="$(realpath local/config.toml)"
export GITHUB_TOKEN_FILE="$(realpath local/github-token)"
export COMPOSE_PROJECT_NAME=codex-dot-test
docker compose -f docker/compose.yaml config --quiet
docker compose -f docker/compose.yaml build
docker compose -f docker/compose.yaml run --rm login
docker compose -f docker/compose.yaml run --rm --no-deps controller python -m connector initialize
docker compose -f docker/compose.yaml up -d
docker compose -f docker/compose.yaml stop controller
docker compose -f docker/compose.yaml stop worker
```

The container supports `linux/amd64` and `linux/arm64`. Use a native ARM64
Docker host for the Raspberry Pi 5 target. The workflow definitions are in
`.github/workflows/ci.yml` and `.github/workflows/publish.yml`.

## Release and live operation

Pull requests to `main` and pushes to `main` run Python 3.13 tests and compile
checks. A tag push first runs those same checks on the tagged revision, then can
publish `forgejo.alexlab.nl/alexlab/codex-dot-connector:<git-tag>` for both
supported platforms. Tags must begin with an ASCII alphanumeric and may contain
up to 127 further ASCII alphanumerics, underscores, dots or hyphens. The
publication job reads `FORGEJO_REGISTRY_USERNAME` and
`FORGEJO_REGISTRY_TOKEN` only for registry login.

Creating or pushing release tags, provisioning credentials, changing registry
visibility, publishing or deploying live images, accessing a real GitHub queue
or Codex account, and running device checks require separate authorization.
