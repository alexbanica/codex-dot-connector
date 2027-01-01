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
3. Stage the exact pinned workflow source with the bounded
   `python -m connector stage-v3-workflow` operator command. Make the resulting
   workflow bundle readable by controller UID 12001 and mount it read-only.
4. Give the controller the GitHub queue token and private repository authorization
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
only after a rehearsal on copied state demonstrates exclusion of historical,
edited and already-consumed commands. Preserve beta5 audit evidence separately.

Stop in controller-first order when quiescing; retain state and credential
volumes.

```sh
docker compose -f docker/compose.yaml stop controller
docker compose -f docker/compose.yaml stop worker
```

## Local beta5 validation evidence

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

## Native ARM64 and live Swarm acceptance

Local amd64 validation does not complete deployment acceptance. Before a live
beta5 cutover, record the native ARM64 image digest and matching registry
manifest, then verify on the Pi 5/Swarm deployment: service placement, effective
cgroup bounds and peak usage, credential isolation, persisted worker journal
and recovery behavior, and the intended queue/provider integration. Preserve
the exact deployed image, configuration and state identities with the results.
No native ARM64 image or digest, live Swarm acceptance, real provider
credentials, or Pi changes were present in the recorded run. Publication and
deployment remain pending separate authorization and evidence.
