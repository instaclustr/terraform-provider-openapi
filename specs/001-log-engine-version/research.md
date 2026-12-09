# Research: log the OpenAPI provider engine version

## Facts verified (2026-12-09)

- The wrapper's `go.mod` replaces `github.com/dikhan/terraform-provider-openapi/v3 v3.0.0` with a fork pseudo-version or a local folder (`docs/testing_instaclustr_provider_with_local_fork.md`).
- The wrapper never runs this repository's `main.go`; it calls the library (`openapi.ProviderOpenAPI`). The only existing version line is `main.go:26` (`log.Printf("Running OpenAPI Terraform Provider v%s-%s ...", version.Version, ...)`) and `openapi/version.Version` defaults to `dev`, set only by this repository's own release build flags.
- Go records the module graph of every binary. `runtime/debug.ReadBuildInfo()` returns `Deps`; a replaced dependency has `Path`/`Version` of the module that was *requested* and `Replace` holding what was *used*.
- Experiment with a throwaway wrapper (scratchpad, Go 1.24.4) that replaces the module with a local checkout and imports `openapi/version`:
  `dep: path="github.com/dikhan/terraform-provider-openapi/v3" version="v3.0.0" replace={Path:"<local folder>", Version:"(devel)"}`.
  So a local replacement shows as `Replace.Path` = a directory and `Replace.Version` = `(devel)`.
- Not verified here (needs network): a replacement by a pushed pseudo-version should show `Replace.Path = github.com/instaclustr/terraform-provider-openapi/v3` and `Replace.Version = v3.0.1-0.<time>-<hash>`. This is the documented behavior of `debug.Module`; the quickstart has a step that confirms it with the real wrapper.

## Decision 1: where to log

- **Decision**: in `ProviderOpenAPI.CreateSchemaProviderFromServiceConfiguration` (`openapi/provider.go`), right after the early returns for a cached error or provider, next to the existing `[DEBUG] service configuration` line.
- **Rationale**: it is the one library entry point the wrapper calls at start-up, it runs once per provider process, and the cached early return stops repeats (FR-007).
- **Alternatives considered**: `main.go` (not run by the wrapper); `configureProvider` (runs on every Terraform command after configuration and would repeat); a package `init()` (logs before the logger is configured and on every import, including tests).

## Decision 2: how to find the version

- **Decision**: `debug.ReadBuildInfo()`; find the dependency whose `Path` is `github.com/dikhan/terraform-provider-openapi/v3`.
- **Rationale**: it reflects the `replace` exactly as the toolchain applied it, with no build flags (the wrapper's build command does not set any for this library) and no hand-maintained constant that can go stale.
- **Alternatives considered**: the existing `version.Version` (set by this repository's linker flags, `dev` in the wrapper); a generated version file (stale after a `replace` swap); reading the wrapper's `go.mod` at run time (not available in the binary).

## Decision 3: cases and their wording

| Build information | Line shows |
|---|---|
| dependency, no replace | `version=<Version>` |
| dependency replaced by a module | `version=<Replace.Version> requested=<Version> replaced_by=<Replace.Path>` |
| dependency replaced by a local folder (`Replace.Version` empty or `(devel)`) | `version=(devel) requested=<Version> replaced_by=<folder> (local replacement)` |
| engine is the main module (the fork's own binary) | `version=<Main.Version or (devel)> (main module)` |
| no build information, or dependency not found | `version=unknown` |

- **Rationale**: matches FR-002 to FR-005; the pseudo-version is printed unchanged so the commit hash is readable (spec edge case).

## Decision 4: local folder path in the line

- **Decision**: print the folder path of a local replacement.
- **Rationale**: FR-004 asks for the location; it only appears when a developer deliberately builds with a local `replace`, never in a released provider, and debug logs are the developer's own.
- **Alternatives considered**: print only "local replacement" (loses the "which checkout" answer); print a hash of the folder (not useful).

## Decision 5: stable prefix

- **Decision**: the line starts `OpenAPI provider engine:` after the `[DEBUG]` marker, so `grep "OpenAPI provider engine"` finds it (FR-009).

## Unknowns resolved

No NEEDS CLARIFICATION items remain. One check is left for the quickstart: the pseudo-version case against the real wrapper.
