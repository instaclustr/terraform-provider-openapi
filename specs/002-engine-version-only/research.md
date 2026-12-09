# Research: engine version line shows only the version

## Facts

- The formatter on the implementation branch (`openapi/engine_version.go`, tip `ffee6df6`) returns, for a replaced engine, `version=<Replace.Version> requested=<Version> replaced_by=<Replace.Path>`; for a local folder `version=(devel) requested=<Version> replaced_by=<folder> (local replacement)`; for the engine as the main module `version=<Main.Version or (devel)> (main module)`.
- `debug.Module.Replace.Version` already holds the pin written on the right-hand side of the wrapper's `replace` statement (checked with a throwaway wrapper for the local case, and documented behavior for the pseudo-version case). So the value wanted is already available; only the extra fields have to go.
- The pin `v3.0.1-0.20261209043541-328aa771c359` is the pseudo-version of commit `328aa771`, which has no version line at all (`engine_version.go` was added later). The line can only show a pin to a commit that contains the feature.

## Decision 1: one value after `version=`

- **Decision**: every branch returns `OpenAPI provider engine: version=<value>` and nothing else. Value by case: replacement with a version, the replacement's version unchanged; no replace, the required version; local folder (`Replace.Version` empty or `(devel)`), `(devel)`; unknown, `unknown`.
- **Rationale**: matches spec FR-001 to FR-005 and the clarification "whatever the pinned version is".
- **Alternatives considered**: keep `requested=` (rejected by the user: "only the version"); drop the `version=` label too (rejected: keeps existing searches working, spec FR-006).

## Decision 2: the main-module case loses its suffix

- **Decision**: `version=(devel)` (or the main module's version) without ` (main module)`.
- **Rationale**: the spec says no field or word next to the version (FR-003); the case is rare (the fork's own binary) and the version value is enough.
- **Alternatives considered**: keep the suffix as the one exception (rejected: the line would have two shapes).

## Decision 3: no change to the call site or the once-per-start behavior

- **Decision**: leave `openapi/provider.go` and `TestProviderLogsEngineVersionOnce` as they are.
- **Rationale**: nothing in them depends on the text after `version=`.

## Decision 4: earlier docs and contract

- **Decision**: update the table in `docs/using_openapi_provider.md`, and add a "superseded by 002" note at the top of `specs/001-log-engine-version/contracts/log-line.md` rather than rewriting it.
- **Rationale**: the user-facing doc must match the code; the old contract is history of the earlier spec.

## Unknowns resolved

No NEEDS CLARIFICATION items remain. One check stays for the quickstart: a real wrapper pinned to a pushed commit that contains the feature prints that pin.
