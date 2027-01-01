# Codex Dot Connector

Beta5 runs one read-only Explorer assignment at a time through a private GitHub
issue queue. The controller verifies the grant and pinned repository, owns the
provider session, and publishes results. A credential-free worker executes
only typed list, read and search requests against the immutable assigned
snapshot.

The normal commands are `python -m connector run` and
`python -m connector.worker`. Compose starts exactly those two services. The
controller registers one logical worker over authenticated host-local Unix
IPC. Provisional hard memory limits are 2 GiB for the controller and 6 GiB
for the worker.

- [V3 protocol](docs/protocol-v3.md) describes commands, outcomes and receipts.
- [Operations](docs/operations-v3.md) covers provisioning, startup and recovery.
- [Swarm release gates](docs/operations-v3.md#beta5-a3-live-gates-and-procedure)
  remain open. Keep activation paused until worker isolation and resource
  limits can be enforced and verified on ARM64.
- [V1](docs/protocol-v1.md) and [V2](docs/protocol-v2.md) are historical protocol
  references for archived state and rollback.

Run the fixture suite with Python 3.13.

```sh
python3.13 -m unittest discover -s tests -v
python3.13 -m compileall -q connector tests
git diff --check
```
