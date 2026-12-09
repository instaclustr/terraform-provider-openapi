# Implementation Plan: Engine Version Line Shows Only the Version

**Branch**: `feature/INS-45117-ignore_changes_lifecycle` | **Date**: 2026-12-09 | **Spec**: [spec.md](spec.md)

**Input**: Feature specification from `specs/002-engine-version-only/spec.md`

## Summary

The engine version debug line from `001-log-engine-version` is already implemented on the implementation branch (`openapi/engine_version.go`, `engineVersionLogLine`). For a pinned commit it prints three values (`version=<pin> requested=<v3.0.0> replaced_by=<module>`) and for a local folder or the engine's own binary it adds extra words. The spec asks for one value only: the pinned version exactly as written in the wrapper's `replace` statement. The plan is a small change to the pure formatter: every branch returns `OpenAPI provider engine: version=<value>` where the value is the replacement's version, the required version when there is no replace, `(devel)` for a local folder or the main module, or `unknown`. The logging call in `openapi/provider.go` does not change. See [research.md](research.md).

## Technical Context

**Language/Version**: Go 1.17 (go.mod); code must stay Go 1.17 compatible

**Primary Dependencies**: standard library only (`runtime/debug`, `fmt`); no new modules

**Storage**: N/A

**Testing**: `go test` unit tests in `openapi/engine_version_test.go` (the existing table is updated to the new expected strings, first), `TestProviderLogsEngineVersionOnce` in `openapi/provider_test.go` stays as is

**Target Platform**: Terraform provider binary (darwin/linux/windows), built by the wrapper

**Project Type**: single Go project (Terraform provider engine used as a library)

**Performance Goals**: N/A

**Constraints**: same as `001`: debug level only, once per provider start, no secrets, never fail start-up, stable prefix `OpenAPI provider engine:` and label `version=` (FR-006, FR-007)

**Scale/Scope**: one function in one file, its test table, one docs table

## Constitution Check

Evaluated against `.specify/memory/constitution.md` v1.0.0.

| Principle | Gate | Pre-research | Post-design |
|---|---|---|---|
| I. Customer-facing behavior | No visible change for users | PASS | PASS: still a `[DEBUG]` line only; the line itself is new in the same unreleased branch |
| II. Spec is source of truth | Generic, no resource-specific code | PASS | PASS: reads module metadata only |
| III. Test-first (non-negotiable) | Failing test before code | PASS | PASS: tasks change the expected strings in the existing table test first, see them fail, then change the formatter |
| IV. Minimal, compatible, fork-local | Smallest change, no new dependencies | PASS | PASS: three return statements in one function plus tests and one docs table |
| V. Observable and diagnosable | Debug logs without secrets | PASS | PASS: the line is now shorter and no longer prints a folder path, which removes the only machine-specific value |
| Fork & licensing | Docs for customer-visible change in `docs/` | PASS | PASS: update the line table in `docs/using_openapi_provider.md` |

No violations; Complexity Tracking is empty. (As in `001`, `make test` is replaced by the individual gates: `gofmt -l` on touched files, `go vet`, `go test`.)

## Project Structure

### Documentation (this feature)

```text
specs/002-engine-version-only/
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
├── engine_version.go        # engineVersionLogLine: one value after `version=` in every case
└── engine_version_test.go   # expected strings updated to the new shapes (and the main-module case)
docs/
└── using_openapi_provider.md   # the "Which OpenAPI provider engine version is in my provider build?" table
specs/001-log-engine-version/
└── contracts/log-line.md       # marked as superseded for the pinned-commit, local-folder and main-module shapes
```

**Structure Decision**: Change only the formatter and its tests; the call site in `openapi/provider.go` and the once-per-start test stay untouched. The code lives on the implementation branch, the specs on `feature/instaclustr-speckit-releases`.

## Complexity Tracking

None.
