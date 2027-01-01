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

## Final candidate local acceptance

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

### Final local fixture evidence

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
