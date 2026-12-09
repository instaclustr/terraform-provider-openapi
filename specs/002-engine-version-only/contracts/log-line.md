# Contract: the engine version log line (supersedes the shapes in `001-log-engine-version/contracts/log-line.md`)

Written once per provider start at `[DEBUG]` level. Format: `[DEBUG] OpenAPI provider engine: version=<value>`

| Build | Line |
|---|---|
| replaced by a pushed commit | `[DEBUG] OpenAPI provider engine: version=v3.0.1-0.20261209043541-328aa771c359` |
| released, no replace | `[DEBUG] OpenAPI provider engine: version=v3.0.0` |
| replaced by a local folder | `[DEBUG] OpenAPI provider engine: version=(devel)` |
| the engine's own binary | `[DEBUG] OpenAPI provider engine: version=(devel)` |
| no build information | `[DEBUG] OpenAPI provider engine: version=unknown` |

Invariants:
- Exactly one value after `version=`; no `requested=`, `replaced_by=`, path or suffix.
- For a pinned commit the value equals the version on the right-hand side of the `replace` statement, character for character.
- Debug level only, once per provider start, no secrets (unchanged from `001`).
- The prefix `OpenAPI provider engine:` and the label `version=` do not change.
