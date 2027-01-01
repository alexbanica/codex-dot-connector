# Beta5 operations

Deploy one controller and one worker on the same host. The Compose file uses
the repository root as its build context. Full deployment acceptance requires
verified native ARM64 Compose and Swarm evidence, including service placement,
effective cgroup bounds, peak usage and credential isolation.

## Provisioning

1. Preserve the existing controller ledger and its SQLite companion files,
   configuration, image digest, provider state and historical volumes. Quiesce
   prior queue admission and record unresolved work before enabling beta5.
2. Copy `config.example.toml` to an operator-owned configuration file and fill
   the exact private queue, reporter, allowed users and Apps, immutable cutoff,
   workflow and role digests, provider hosts and read-only grants.
3. Stage the pinned workflow in a separate bounded provisioning container.
   Supply an exact Git checkout readable and trusted by UID 12001, a configuration
   readable by that UID, and an empty output directory owned by UID 12001 with
   mode 0700. Use the same candidate image that will run the controller:

   ```sh
   docker run --rm --network none --read-only --cap-drop ALL \
     --security-opt no-new-privileges:true --user 12001:12000 \
     --tmpfs /tmp:rw,noexec,nosuid,nodev,size=64m \
     --mount "type=bind,src=$CONNECTOR_WORKFLOW_SOURCE,dst=/run/v3-workflow-source,readonly" \
     --mount "type=bind,src=$CONNECTOR_CONFIG,dst=/etc/connector/config.toml,readonly" \
     --mount "type=bind,src=$CONNECTOR_WORKFLOW_DIR,dst=/var/lib/connector-v3-workflow" \
     --entrypoint python "$CONNECTOR_IMAGE" -m connector stage-v3-workflow
   ```

   The container exits after verifying the output. Mount the staged directory
   read-only for normal operation. Never stage over an existing bundle.
4. Give the controller the GitHub queue token in a regular file owned by root
   or UID 12001 with mode 0400 or 0600, and private repository authorization
   header files under `/run/secrets/v3-repositories`. Keep repository files
   readable by UID 12001 only. Provision the private provider home at
   `/var/lib/codex-v3` for inference UID/GID 12005, with directory mode 0700 and a
   private `auth.json`. Mount no GitHub, repository or model credentials on
   the worker.
5. Set absolute `CONNECTOR_CONFIG`, `CONNECTOR_WORKFLOW_DIR`,
   `CONNECTOR_REPOSITORY_CREDENTIALS` and `GITHUB_TOKEN_FILE` paths. Keep the
   intended Compose project name. The controller and worker share only the
   private local IPC directory. The worker keeps its own durable journal
   under `/var/lib/connector-tools`.

```sh
docker compose -f docker/compose.yaml config --quiet
docker compose -f docker/compose.yaml up -d --build
docker compose -f docker/compose.yaml ps
```

The controller establishes the provider egress policy before dropping setup
privileges. Its inference subprocess runs under a separate UID with an empty
private working directory. The worker has no external network interface and
adds an OS socket restriction. The tool subprocess receives a sealed snapshot
and bounded byte streams. Provider output cannot select a local tool executor.

## Cutover and recovery

Set the cutoff once from verified issue creation evidence. Pre-cutover
commands, including edited issues, cannot start a V3 execution. Keep only one
queue owner active. Existing V1/V2 state remains available in the archived
ledger and matching historical image. Verify pending effects and outbox records
when staging the rollback copy.

A replacement worker must retain its private journal and use the same verified
identity. A controller restart checks its saved provider session and both sides'
operation receipts. Hold unknown effects for explicit disposition. Restore the
archived image and state under paused polling when rolling back. Resume polling
only after a rehearsal with the exact archived image and a copy of the archived
state proves that same-queue admission excludes historical, edited and
post-snapshot consumed commands. A separately authorized empty queue with
matching provenance and grants is an alternative if the archived image supports
it. Do not copy commands to that queue. If neither route is proven, keep polling
paused and use the archived deployment for audit and recovery only. Preserve
beta5 audit evidence separately.

Stop in controller-first order when quiescing; retain state and credential
volumes.

```sh
docker compose -f docker/compose.yaml stop controller
docker compose -f docker/compose.yaml stop worker
```

## Historical local beta5 validation evidence

The recorded local run passed 122 tests under Python 3.13 and
`python3.13 -m compileall -q connector tests`. It used a network-disabled
Compose project named `beta5-native-atomic`, an amd64 image with digest
`sha256:2d4934f907c3bb7a2e8f2e4f20e89dc408c6ec189de948869955b3ebcddbf440`,
and only the controller and worker with 2 GiB and 6 GiB memory caps. The
fixture repository revision was `4f6b8e3d71d67a9b0891923462c2050f70f0eb74`.
The uncommitted connector candidate was built over detached connector HEAD
`a53a78a3fc5f151c8390bfcb86b76a4bedfbeaa5`. For that build,
`git diff --binary HEAD -- connector docker` had SHA-256
`d74e8c64ac085c3dfefd8ed256344faeb9c44648aa54a56b136cfe64935711cc`,
`docker/Dockerfile` had SHA-256
`ff2d3ad7138728f6589c1f64c08077c611458578d25fd98747f8de6fc6e9b242`,
and `docker/compose.yaml` had SHA-256
`c62a2b909ed503b415c8b7eac14d55d157342dfb3a900678706bfe9914cb77a2`.
These identify the recorded snapshot and local validation inputs; they do not
identify a published image or effective deployed revision.

The run used normal image entry points, a synthetic queue served over loopback
HTTP, pinned local Git source and a deterministic stdio provider. It observed
waiting and completed turns on the same thread with `README.md:1`, one receipt,
nine publications, and rejection of a pre-cutover issue. After abrupt worker
replacement, the worker incarnation changed; controller restart accounting
remained at two turns and nine publications, with no new historical effect.
The inference process identity, UID 12005, could read its own synthetic auth.
It was denied access to the queue token, repository and controller data, and
worker socket. The worker had no readable credentials and used loopback-only
networking. The controller restart check covered a completed assignment. Exact
provider resume and interruption of an in-flight turn remain unverified.

## Historical final-candidate local acceptance

The final correction batch passed 125 tests on Python 3.13 and compiled
`connector` and `tests`. Independent code and contract reviews checked the
complete predecessor diff and followed up on recovery and deployment findings.
The coverage audit traced retired V1/V2 routes, subprocesses and protocol
fixtures against retained V3 coverage. It could not reconstruct the exact
uncommitted tree reported as 214 tests. The replacement regression covers
single-slot exclusion across ledger reopen with two distinct assignments.

The local amd64 candidate image was
`sha256:bfd20138efeb4b41d986b64fe91ec19cada9224443e8d1aa8b7c53a6b1fd7372`,
built over connector parent `e8f151fc89d1e800507f73a5574e6b7dfd88f95e`.
The connector and Docker binary diff SHA-256 was
`45d0e12e44ddf26486c589c74ac3c04999707056fb5f8e0f5df52e58d6aa34ae`.
The two disposable services were recreated while the first turn awaited a
reply. The reply used the same saved thread and effective Explorer pin,
then cited `README.md:1` at fixture Git commit
`4f6b8e3d71d67a9b0891923462c2050f70f0eb74`. A held third turn was interrupted
by the controller while the worker was stopped. The local provider recorded
`interrupted` and the controller recorded the policy outcome as `blocked`.
Exactly three turns were recorded, and the historical issue remained
`pre_cutover`.

The provider monitor measures its persistent directory and stops inference
when the configured budget is exceeded. This is separate from backing volume
quota and live platform enforcement.

## Historical native ARM64 and live Swarm acceptance status

Local amd64 validation does not complete deployment acceptance. Before a live
beta5 cutover, record the native ARM64 image digest and matching registry
manifest, then verify on the Pi 5/Swarm deployment: service placement, effective
cgroup bounds and peak usage, credential isolation, persisted worker journal
and recovery behavior, and the intended queue/provider integration. Preserve
the exact deployed image, configuration and state identities with the results.
No native ARM64 image or digest, live Swarm acceptance, real provider
credentials, or Pi changes were present in the recorded run. Publication and
deployment remain pending separate authorization and evidence.

## RpiInfrastructure handoff

The reference downstream checkout is
`fa5a8cf61a866baf445d04964bf3ceb8a9e4b000`. It remains on the archived
runtime configuration. Apply the contract below only through an authorized
downstream change and deploy from the verified ARM64 manifest digest.

- In `docker-compose.yml`, place exactly one controller and one credential-free
  worker on the same designated Pi. Use the same candidate image by digest.
  Run `python -m connector run` and `python -m connector.worker`. Set hard limits
  of 2 GiB and 6 GiB including subprocesses. Retain bounded CPU, PID, scratch
  and persistent capacity. Verify effective cgroups instead of relying on
  rendered limits alone.
- In `ansible/services/codex_dot_controller/service.yml` and its
  `files/configs/codex-dot/config.toml`, provision supervisor UID/GID
  12001/12000, worker UID/GID 12004/12000, and inference UID/GID 12005/12005.
  Share only the local IPC directory at `/run/codex-dot-native` (controller
  owned, group 12000, mode 2750). Keep the worker mount read-only and deny
  worker Internet socket creation and external routing. No credentials,
  provider state or queue configuration are mounted on the worker.
- The controller mounts queue and repository credentials and owns the verified
  Git acquisition path. Its inference subprocess can read only its own
  provider state and uses the controller's allowlisted HTTPS gateway. Verify
  separate credential scopes and denial of direct egress in the effective
  Swarm task. A Compose capability or isolation check does not establish
  support in Swarm. Failed enforcement blocks admission.
- In `scripts/swarm_deployment/service_resources.py`, use the controller-side
  private provider home at `/var/lib/codex-v3` for inference state. The worker
  journal lives at `/var/lib/connector-tools`, affine to the worker identity and
  retained across task replacement. Preserve archived launcher, IPC, probe,
  ledger, outbox, sessions and volume bindings in the rollback inventory before
  removing superseded deployment references. Update `docs/codex-dot-swarm.md`
  with the staged validation and rollback evidence.

Explorer pins for the verified workflow bundle:

| Input | Value |
| --- | --- |
| Workflow Git revision | `e1720426a27e48b0df4a8aeab7303522886d29a9` |
| Staged workflow SHA-256 | `e5c72d872de2da7bf21026c0e0b97a5919b6e7b536fac24a9cf9f15f930b921c` |
| Native Explorer TOML SHA-256 | `69509e42955b8a61dcce38e526cc6464c91019a265aee583d49b0e6db8b1e26d` |
| Effective beta5 Explorer SHA-256 | `48e7e8e2b75749e22c486119a12c6db8ee62af68a73f5434ae1d3ff13554bb45` |
| Model, reasoning effort and sandbox | `gpt-6-luna`, `high`, `read-only` |

Configure the effective digest under `v3.role_profiles`. Startup verifies the
staged inventory and effective digest. A resumed session needs the original
effective role binding as well as the same durable thread and turn. Hold a
session whose prior effective role cannot be established.

## Beta5 A3 live gates and procedure

This operator handoff supports downstream preparation under
`SPEC-skynet-v3-beta5-A1`. Keep activation paused until the corrected
immutable candidate, image provenance and enforcement checks are verified.
Deployment, live queue or provider access, and Pi changes require separate
authorization. Preserve rollback inputs and pause admission when a gate fails.

### Registration and service profile

Set these non-secret values explicitly on both normal entry points.

| Setting | Controller | Worker |
| --- | --- | --- |
| `CONNECTOR_WORKER_ID` | `worker` for retained state | same value |
| `CONNECTOR_WORKER_TRANSPORT` | `unix` | `unix` |
| `CONNECTOR_WORKER_SOCKET` | `/run/codex-dot-native/tools.sock` | same path |
| `CONNECTOR_PEER_UID` | `12004` | `12001` |

Compose supplies `worker` when `CONNECTOR_WORKER_ID` is unset. Preserve that
ID for existing beta5 bindings. For a fresh journal and ledger, both sides
can use another ID matching `[A-Za-z0-9_-]{1,128}`. Each process checks the
other process's UID with `SO_PEERCRED`. Registration verifies the logical ID,
private journal store ID and process incarnation. Keep the journal at `/var/lib/connector-tools`,
exclusive to the worker. Keep controller provider and session state separate.
Only the controller receives the GitHub token and repository credentials. The
worker receives no queue, repository or provider credentials, provider state,
controller configuration or Git checkout. It receives a verified snapshot.

Place one controller and one worker on the same designated Pi and use the
same candidate image by verified digest for both. Preserve hard memory limits
of 2 GiB and 6 GiB respectively, 2 CPUs per service, 128 controller and 64
worker PIDs, 512 MiB controller repository scratch, and aggregate peak overlap
within 8 GiB. Measure peaks during startup, active assignment, replacement and
reconciliation. Rendered service settings do not prove effective limits. Keep
the worker's OS socket denial and isolation guard.

The controller starts inference under UID 12005 during bounded setup, then
drops the controller process to UID 12001. Send SIGTERM directly to the controller at
PID 1. The Compose profile has no root init because a root init without
`CAP_KILL` cannot forward the signal across the UID change. Verify shutdown
and recovery against the saved session and worker receipts.

### Deferred live verification

The Docker CLI 29.10.2 `docker stack config` 3.8 renderer rejected both
`deploy.resources.limits.pids` and service-level `pids_limit`. The service CLI
exposes `--limit-pids`. Verify how the deployment sets both limits in the
effective service spec. The renderer retained `network_mode: none`, which
does not establish the task network namespace. The Linux Swarm allocator
lists bridge and host as predefined networks. Neither an empty attachment
list nor an internal overlay proves the worker will see only `lo`.
Do not submit or activate a Swarm service, weaken the worker guard,
add privileges, change daemon-wide policy or substitute an unapproved network
or transport profile. These compatibility gates failed locally and block
release until a supported effective profile is established.

For the separately authorized native ARM64 Compose and Swarm checks, capture
the same evidence before replacement and after each service reconciles.

1. Match the source revision, build metadata, ARM64 manifest digest and
   deployed configuration. Compare service and task specs with running
   containers, placement, process tree, PID 1, UIDs, GIDs and capabilities.
   Check mount ownership, modes and read-only flags. Use inert canaries to
   verify credential separation and the allowlisted inference path.
2. Inspect the worker network namespace, interfaces and routes. Require only
   loopback, no external route and effective denial of Internet socket
   creation in the worker process tree. Verify the confined reader has no
   access to credentials, other snapshots or controller files.
3. Record `memory.max`, `memory.current`, `memory.peak`, `cpu.max` and
   `pids.max` in each task cgroup. Check scratch capacity and include
   provisioning, subprocesses and any replacement overlap in the 8 GiB
   ceiling. Stop the previous task before starting its replacement.
4. Use one authorized, pinned read-only assignment. Replace the worker and
   then the controller while a question is pending. Confirm a fresh worker
   incarnation with the same logical ID, journal store ID and generation.
   Reply in the original session, verify the cited file and exact receipts,
   exercise interruption of the owned turn and exclude replay or duplicate
   publication. Check historical cutoff and rejection of unauthorized work.
5. Check degraded readiness during worker loss. When heartbeats stop, verify
   consumers report unavailability after `expires_at`, set to the timestamp
   plus the greater of 15 seconds and three poll intervals. Keep admission
   closed on any missing or ambiguous observation. Preserve the workflow
   pins and rollback inventory above.

### Current corrected local evidence

Final local QA passed 139 checks under Python 3.13, including the pinned
workflow case. `compileall` and `git diff --check` passed. Offline Compose
configuration rendered, and the Docker CLI 29.10.2 stack 3.8 renderer rejected
both PID-limit fields described above. The corrected amd64 image ID was
`sha256:2debdba8b3d047ced17072d7e16fccfb0be3396e38d438a66e7784163c22c5db`. All
34 Python files matched the reviewed connector source. The isolated fixture
used `fixture-A3` and Git commit `4f6b8e3d71d67a9b0891923462c2050f70f0eb74`.
Both services were replaced while a question was pending. A fresh worker
incarnation retained the journal and generation 1. The reply used the same
thread, cited `README.md:1` and produced one tool receipt. The controller
interrupted the third turn during a worker outage. Readiness recovered from
degraded to idle. The heartbeat advertised a 15-second lifetime. The queue
recorded 13 unique publications across restart and retained the historical
issue as `pre_cutover`. Both services exited cleanly.

The fixture verified 2/6 GiB memory, 2 CPUs each, 128/64 PIDs, 512 MiB
controller scratch and credential separation. Native ARM64, Swarm, real
provider and queue acceptance remain pending.

### Historical final local fixture evidence

Python 3.13 ran 126 tests and the compile check passed. The disposable Compose
run used the normal controller and worker entry points on amd64 image
`sha256:ec505b661470b13740eb52ab430f47c395104a11b5266d0e59716f58305841e1`.
The runtime source diff from `2e8392c75bddf5c2f020c3176a283d049cee896c`
has SHA-256 `15e9bb90307ce30443b0b6101d9a61029285e8ac7163a7400b24ff6579c8debb`.

The synthetic queue and provider fixture verified repository evidence from
`4f6b8e3d71d67a9b0891923462c2050f70f0eb74`, controller replacement while
waiting, same-thread continuation, worker replacement, interruption during
worker outage and historical queue exclusion. Heartbeat transitioned from idle
to degraded to idle with a 15-second expiry at the fixture poll rate. The
controller repository scratch limit was 512 MiB. The runtime evidence JSON
has SHA-256 `b8bd3531815f4ca2a896400527fd23437a1377b6cdbf565afb4a1084da47edc1`.
Pi and Swarm acceptance require a separate authorized run.
