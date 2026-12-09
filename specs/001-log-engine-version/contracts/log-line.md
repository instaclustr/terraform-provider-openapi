> **Superseded by `specs/002-engine-version-only`**: the line now shows only the version. The `requested=`, `replaced_by=`, `(local replacement)` and `(main module)` parts below no longer apply; see `specs/002-engine-version-only/contracts/log-line.md` for the current shapes.

# Contract: the engine version log line

Written once per provider start at `[DEBUG]` level (visible with `TF_LOG=DEBUG`; with `TF_LOG_PROVIDER=DEBUG` for provider logs only).

Format: `[DEBUG] OpenAPI provider engine: <fields>`

| Build | Example line |
|---|---|
| released, no replace | `[DEBUG] OpenAPI provider engine: version=v3.0.0` |
| replaced by a pushed commit | `[DEBUG] OpenAPI provider engine: version=v3.0.1-0.20261209043541-328aa771c359 requested=v3.0.0 replaced_by=github.com/instaclustr/terraform-provider-openapi/v3` |
| replaced by a local folder | `[DEBUG] OpenAPI provider engine: version=(devel) requested=v3.0.0 replaced_by=/Users/dev/src/terraform-provider-openapi (local replacement)` |
| engine is the main module | `[DEBUG] OpenAPI provider engine: version=(devel) (main module)` |
| no build information | `[DEBUG] OpenAPI provider engine: version=unknown` |

Invariants:
- Never written at a level above debug; the provider's visible output is unchanged without debug logging (FR-006).
- At most one line per provider start (FR-007).
- Contains no credentials or configuration values (FR-008).
- The prefix `OpenAPI provider engine:` does not change (FR-009).
