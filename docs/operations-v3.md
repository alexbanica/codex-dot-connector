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
