# Implementation Plan: Log the OpenAPI Provider Engine Version

**Branch**: `feature/INS-45117-ignore_changes_lifecycle` | **Date**: 2026-12-09 | **Spec**: [spec.md](spec.md)

**Input**: Feature specification from `specs/001-log-engine-version/spec.md`

## Summary

The wrapper project (`terraform-provider-instaclustr`) links this repository as a library and pins it with a `replace` statement, but the library never says which version that is: the only version line lives in `main.go`, which the wrapper does not run, and it prints a build-time label that defaults to `dev`. The plan adds one `[DEBUG]` line written when the provider schema is created (`openapi/provider.go`, once per provider process). The line is built from the build information Go records in every binary (`runtime/debug.ReadBuildInfo`), which already reflects the wrapper's `replace`: it gives the version in use, the version originally requested and, for a local folder, the path. A small pure function turns that build information into the line so every case (pinned commit, local folder, plain release, engine as main module, no build information) is unit tested without building a wrapper. See [research.md](research.md).

## Technical Context

**Language/Version**: Go 1.17 (go.mod); code must stay Go 1.17 compatible

**Primary Dependencies**: standard library only (`runtime/debug`, `fmt`, `log`); no new modules

**Storage**: N/A

**Testing**: `go test` unit tests in `openapi/` (table test of the formatter, one test that the line is logged once and at debug level); manual check with a throwaway wrapper (see quickstart.md)

**Target Platform**: Terraform provider binary (darwin/linux/windows), built by the wrapper

**Project Type**: single Go project (Terraform provider engine used as a library)

**Performance Goals**: N/A, one in-memory lookup at start-up

**Constraints**: no behavior change without debug logging (FR-006); never fail or panic when build information is missing (FR-005); no secrets in the line (FR-008); once per provider start (FR-007)

**Scale/Scope**: one new file in `openapi/`, one call in `openapi/provider.go`

## Constitution Check

Evaluated against `.specify/memory/constitution.md` v1.0.0.

| Principle | Gate | Pre-research | Post-design |
|---|---|---|---|
| I. Customer-facing behavior | No visible change for users; plan/apply untouched | PASS | PASS: a `[DEBUG]` line only, nothing at the default log level |
| II. Spec is source of truth | Generic, no resource-specific code | PASS | PASS: reads module metadata, knows nothing about resources |
| III. Test-first (non-negotiable) | Failing test before code; unit tests in `openapi/` | PASS | PASS: tasks must write the formatter table test first; gray-box e2e is not needed because nothing in `plan`/`apply` changes (justified in Complexity Tracking) |
| IV. Minimal, compatible, fork-local | Smallest change, no new dependencies, gofmt and gosec clean | PASS | PASS: standard library only, one small file plus one call |
| V. Observable and diagnosable | Debug logs without secrets | PASS (this is the feature) | PASS: the line carries only module paths and versions; a local replacement shows a directory path, which is not a secret but is a machine path (see research.md decision 4) |
| Fork & licensing | Apache headers kept; customer-visible docs in `docs/` | PASS | PASS: add a short "which engine version am I running" note to `docs/testing_instaclustr_provider_with_local_fork.md` |

## Project Structure

### Documentation (this feature)

```text
specs/001-log-engine-version/
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── contracts/log-line.md
├── checklists/requirements.md
└── tasks.md             # created by /speckit-tasks
```

### Source Code (repository root)

```text
openapi/
├── engine_version.go        # new: engineVersionLogLine(info *debug.BuildInfo, ok bool) string, a pure function
├── engine_version_test.go   # new: table test over the cases in contracts/log-line.md
├── provider.go              # one call: log.Printf("[DEBUG] %s", engineVersionLogLine(debug.ReadBuildInfo())) in CreateSchemaProviderFromServiceConfiguration, after the cached-provider early return
└── provider_test.go         # one test: the line is logged once for two calls on the same ProviderOpenAPI
docs/
└── testing_instaclustr_provider_with_local_fork.md   # how to find the line and read it
```

**Structure Decision**: Log from `CreateSchemaProviderFromServiceConfiguration`, not from `main.go`: the wrapper calls this library function and never runs the fork's `main.go`, and the function already caches the provider (`p.provider != nil` returns early), which gives "once per provider start" (FR-007) for free. The formatter is a pure function over `*debug.BuildInfo` so it can be tested without building a second module.

## Complexity Tracking

| Deviation | Principle | Why it is needed | Simpler alternative rejected |
|---|---|---|---|
| No gray-box e2e test | III (behavior visible through Terraform SHOULD be covered in `tests/e2e`) | Nothing visible in `plan`, `apply` or state changes; the line only goes to the provider log, which the e2e harness does not assert on | Capturing the provider log in e2e adds a log-capturing harness for one line; the unit test of the logger call plus the manual wrapper check cover it |
| `make test` not run (same tooling note as INS-45117) | III, IV | `make fmt` reformats unrelated files and `make lint` runs `go get -u` | Run the gates individually: `gofmt -l` on touched files, `go vet`, `go test` on all packages except integration |
