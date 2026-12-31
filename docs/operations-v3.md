# V3 operations

The V3 implementation is a draft with project execution disabled. The
[example configuration](../config.v3.example.toml) uses fictional repository,
principal and grant values and keeps `enabled = false`. Do not enable V3 in a
deployment because no supported controller path can run project assignments.
Keep actual repository registrations, grants and credential references in
operator-owned private configuration.

The V3 ledger adapter can add its own tables alongside the legacy ledger and
checks the existing V1 schema and any V2 schema before admission. The controller
does not invoke that adapter during normal startup in this draft. No V3
migration has been performed by the deployment path. Keep a coordinated copy
of controller state and worker session state before any future migration or
restore exercise, and use the matching connector revision. The adapter rejects
a mismatched or partial V3 schema.

The draft does not provide a V3 runner service or writable workspace. Its
repository adapter rejects write mode until a metadata-free workspace and
reviewed-change import path are available. The role and dispatch adapters
require an isolation assertion, but no integrated deployment supplies or
verifies that assertion. Publication also requires a trusted credential broker
and current grant checks. The V1/V2 configuration and deployment instructions
remain in the README.

The draft fetch service accepts GitHub HTTPS registrations with a numeric
provider repository ID. The operator provisions one private credential file
per registered repository containing a single Authorization header. The
broker verifies the stable repository identity and requested commit. The
controller's queue token and the inference service's Codex credentials belong
in separate mounts outside the fetch service.

RpiInfrastructure should retain the disabled V3 setting and matched images for
this checkpoint. Future activation requires a versioned launcher and
configuration validation for the broker and worker endpoints, the pinned
workflow bundle and role profiles, snapshot and session volumes, resource
ceilings, and the separated queue, fetch, and inference routes. The fixture
catalog probe checks the tools advertised by the pinned app server in a
persistent thread with native integrations disabled. It leaves service
isolation and restart recovery to separate acceptance checks.

The publication workflow records the tag, checked-out source commit, and
Buildx digest. An ARM64 image is verified when the registry manifest digest
matches the recorded output for the tag's publication run.
