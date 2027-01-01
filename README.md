# Codex Dot Connector

Beta5 runs one read-only Explorer assignment at a time through a private GitHub
issue queue. The controller verifies the grant and pinned repository, owns the
provider session, and publishes results. A credential-free worker executes
only typed list, read and search requests against the immutable assigned
snapshot.

The normal commands are `python -m connector run` and
`python -m connector.worker`. Compose starts exactly those two services, with
provisional hard memory limits of 2 GiB and 6 GiB respectively.

- [V3 protocol](docs/protocol-v3.md) describes commands, outcomes and receipts.
- [Operations](docs/operations-v3.md) covers provisioning, startup and recovery.
- [V1](docs/protocol-v1.md) and [V2](docs/protocol-v2.md) are historical protocol
  references for archived state and rollback.

Run the fixture suite with Python 3.13.

```sh
python3.13 -m unittest discover -s tests -v
python3.13 -m compileall -q connector tests
git diff --check
```
