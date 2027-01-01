# V3 read-only operations

The [example](../config.v3.example.toml) keeps V3 disabled and contains fictional
repository, principal, credential and workflow pins. The controller admits
project commands only after the broker and worker pass readiness and the
private queue and reporter identities match. The regular V1 and V2 entry points
continue to run with V3 disabled. Persisted V3 execution risk keeps the global
execution slot reserved until reconciled.

## Service placement and configuration

The V3 Compose profile separates the fetch broker, project worker and inference
service. The controller communicates over the private connector socket volume.
The broker reaches GitHub over HTTPS. The inference service holds the V3 Codex
home and reaches inference over its own network. The project worker has loopback
only, a read-only root, no Linux capabilities, and read-only mounts for workflow,
snapshots and inference IPC.

- Give the broker, running as UID 12003, one private file per repository under
  /run/secrets/v3-repositories with owner read permission only and a single
  Authorization header. Put the queue reporter token and V3 Codex credentials
  on their respective services.
- Provision persistent storage for the broker workspace and snapshot volumes
  on filesystems whose verified combined capacity fits within the configured
  disk limit after the inference reservation. Inference reserves 512 MiB for
  its private Codex home and scratch filesystem. The broker and inference
  service refuse an unverifiable storage bound.
- Bind the approved workflow Git checkout, including Git metadata, to the
  stage-v3-workflow service with V3_WORKFLOW_SOURCE. Supply the exact checkout
  commit, installed inventory digest and enabled role definition hashes in
  private configuration. Run staging with the v3-operator profile against an
  empty workflow volume. The worker accesses the staged volume read-only and
  checks its digest against V3_WORKFLOW_BUNDLE_SHA256 and the controller pin.
- Provision the V3 inference home through the login-v3 operator service.
  Run broker, worker and inference before controller initialization or startup
  with V3 enabled. The services verify Unix peer identities.
- Retain the v3-tool-evidence volume across worker restarts. Only the V3
  worker mounts it. The bounded journal holds tool-call identities used to
  verify recovered results. It stops accepting new receipts at 4096 records
  or 1 MiB, whichever is reached first. Existing receipts remain available
  for recovery. Retain the journal with the matching session and ledger state
  when archiving a retired workload.
- Keep the existing Compose project name so legacy volumes remain attached.
  Default allocations total 8 GiB for the controller, legacy worker, broker,
  V3 worker and V3 inference.

RpiInfrastructure's versioned launcher must provision matching images,
bounded storage and the service mounts above, validate the role and commit
pins and preserve the separate network routes. Apply grant revisions to the
configuration visible at the mounted path. Restart the affected services for
profile, identity or mount changes after quiescing work.

## Migration, disablement and rollback

Quiesce assignments and wait for accepted work and outbox delivery before
taking a consistent backup. Retain the SQLite ledger and any companion
state with the matching legacy and V3 session homes and V3 tool evidence.
Initialize with the same verified queue, reporter and volume identities.
The V3 adapter adds its tables after validating the legacy schema and preserves existing jobs and
outbox records. A mismatched or partial V3 schema blocks startup.

To disable V3, stop admission and reconcile outstanding work first. Keep
the V3 ledger, output evidence and session home for audit or recovery.
Restore a matched image and protected state snapshot for rollback when the
older revision cannot open the upgraded state. Reconcile outcomes after the
backup point before allowing new work so uncertain operations cannot replay.

Publication records the source tag, checked-out commit and Buildx digest.
ARM64 publication evidence comes from the matching registry manifest.
Live deployment and device acceptance require their own evidence.
