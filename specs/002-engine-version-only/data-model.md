# Data Model: engine version value

No persisted data. The line carries one value.

| Build information | Value after `version=` |
|---|---|
| dependency replaced by a module (`Replace.Version` set and not `(devel)`) | `Replace.Version`, unchanged (for example `v3.0.1-0.20261209043541-328aa771c359`) |
| dependency with no replace | `Version` (the required version, for example `v3.0.0`) |
| dependency replaced by a local folder (`Replace.Version` empty or `(devel)`) | `(devel)` |
| engine is the main module | `Main.Version`, or `(devel)` when empty |
| no build information, engine not found, empty replacement, nil data | `unknown` |

Rules:
- The result is always `OpenAPI provider engine: version=<value>`: no other field, no suffix, no path (FR-001, FR-003, FR-004, FR-006).
- The function never panics on nil or empty data (carried over from `001`).
- The value is never trimmed or reformatted (FR-002).
