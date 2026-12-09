---
description: "Task list for the engine version debug log line"
---

# Tasks: Log the OpenAPI Provider Engine Version

**Input**: Design documents from `specs/001-log-engine-version/`
**Prerequisites**: plan.md, spec.md, research.md, data-model.md, contracts/log-line.md, quickstart.md
**Tests**: REQUIRED (constitution principle III: failing test first, then the code)
**Branch**: work on `feature/INS-45117-ignore_changes_lifecycle`. The checkout has been switched back to another branch by something outside the session before, so check with `git branch --show-current` at the start of every phase.
**Tooling note**: `make test` is not run (it runs `fmt` on the whole tree and `lint` runs `go get -u`). Equivalent gates: `gofmt -l <touched files>` (must print nothing), `go vet ./openapi/`, `go test $(go list ./... | grep -v 'integration\|tests/e2e')` plus `go test ./tests/e2e/ -skip GraphiteTelemetry` (that test needs to download the Terraform CLI and aborts the package on a machine without it). Code must stay Go 1.17 compatible (`interface{}`, no generics). Do not commit the untracked `go.local.mod` and `go.local.sum` in the repository root.

## Format: `- [ ] [ID] [P?] [Story] Description with file path`

## Phase 1: Setup

- [X] T001 Check `git branch --show-current` prints `feature/INS-45117-ignore_changes_lifecycle` (switch with `git checkout` if not, the untracked `specs/` folder and `go.local.*` files carry over), then record the baseline: `go vet ./openapi/` clean and `go test ./openapi/ -count=1` passes

## Phase 2: Foundational (blocks all stories)

- [X] T002 Create `openapi/engine_version.go` (Apache license header as in sibling files) with the constant `engineModulePath = "github.com/dikhan/terraform-provider-openapi/v3"` and the skeleton `func engineVersionLogLine(info *debug.BuildInfo, ok bool) string` (import `runtime/debug`) that returns `""`. Doc comment: builds the text after the `[DEBUG] ` marker described in `specs/001-log-engine-version/contracts/log-line.md`; pure function, never panics on nil or empty data. Confirm `go build ./openapi/` still compiles

**Checkpoint**: compiles, no behavior change.

## Phase 3: User Story 1 - See which engine version a provider build contains (P1) 🎯 MVP

**Goal**: one debug line states the engine version actually compiled in after the wrapper's `replace`.
**Independent Test**: `go test ./openapi/ -run 'EngineVersion' -count=1` passes, and the wrapper check in `quickstart.md` step 2 shows the line.

### Tests first (must FAIL before implementation)

- [X] T003 [P] [US1] Table test `TestEngineVersionLogLine` in `openapi/engine_version_test.go` over hand-built `*debug.BuildInfo` values (a `debug.Module` for `engineModulePath` inside `Deps`, plus an unrelated dependency to prove it is skipped). Expected strings are exactly those of `contracts/log-line.md`, starting `OpenAPI provider engine: `: (a) no replace, `Version: "v3.0.0"` gives `OpenAPI provider engine: version=v3.0.0`; (b) `Replace{Path: "github.com/instaclustr/terraform-provider-openapi/v3", Version: "v3.0.1-0.20261209043541-328aa771c359"}` gives `OpenAPI provider engine: version=v3.0.1-0.20261209043541-328aa771c359 requested=v3.0.0 replaced_by=github.com/instaclustr/terraform-provider-openapi/v3` (pseudo-version printed unchanged); (c) `Replace{Path: "/Users/dev/src/terraform-provider-openapi", Version: "(devel)"}` gives `OpenAPI provider engine: version=(devel) requested=v3.0.0 replaced_by=/Users/dev/src/terraform-provider-openapi (local replacement)`; (d) the same with `Replace.Version: ""` gives the same line as (c); (e) the engine is the main module, `Main{Path: engineModulePath, Version: "(devel)"}` and no matching dependency, gives `OpenAPI provider engine: version=(devel) (main module)` per FR-001 to FR-004
- [X] T004 [P] [US1] Test in `openapi/provider_test.go` (new function `TestProviderLogsEngineVersionOnce`, plain `testing` + `testify`, not Convey) that `ProviderOpenAPI.CreateSchemaProviderFromServiceConfiguration` writes the line: serve a minimal swagger with `httptest` (copy the cdn swagger used by `TestOpenAPIProvider`), redirect `log.SetOutput` to a `bytes.Buffer` (restore with `defer log.SetOutput(os.Stderr)`), call it twice on the same `ProviderOpenAPI`, and assert the buffer contains exactly one occurrence of `[DEBUG] OpenAPI provider engine: version=` (once per start, FR-007)
- [X] T005 [US1] Run T003 and T004 and confirm they fail for the expected reason (empty string, no line logged)

### Implementation

- [X] T006 [US1] Implement `engineVersionLogLine` in `openapi/engine_version.go` per `research.md` Decision 3 and `data-model.md`: find the dependency in `info.Deps` whose `Path == engineModulePath`; with `Replace == nil` print `version=<Version>`; with a replacement print `version=<Replace.Version> requested=<Version> replaced_by=<Replace.Path>`; when `Replace.Version` is `""` or `"(devel)"` print `version=(devel)` and append ` (local replacement)`; when no dependency matches but `info.Main.Path == engineModulePath` print `version=<Main.Version, or (devel) if empty> (main module)`. Prefix every result with `OpenAPI provider engine: `
- [X] T007 [US1] In `openapi/provider.go` `CreateSchemaProviderFromServiceConfiguration`, immediately after the cached error/provider early returns and before the `[DEBUG] service configuration` line, add `info, ok := debug.ReadBuildInfo()` and `log.Printf("[DEBUG] %s", engineVersionLogLine(info, ok))` (import `runtime/debug`)
- [X] T008 [US1] Run T003 and T004 and `go test ./openapi/ -count=1`; all pass

**Checkpoint**: the line is written once per provider start for every case in the contract.

## Phase 4: User Story 2 - No effect on normal use (P2)

**Goal**: nothing appears without debug logging and start-up is unaffected.
**Independent Test**: with `TF_LOG` unset the provider output is the same as before; with `TF_LOG=DEBUG` there is one line per provider process.

- [X] T009 [P] [US2] Extend `TestProviderLogsEngineVersionOnce` in `openapi/provider_test.go`: assert the line is written with the `[DEBUG] ` marker and with no `[INFO]`, `[WARN]` or `[ERROR]` marker on the same line, and that a second, separate `ProviderOpenAPI` instance logs its own line (once per provider start, not once per process-wide call) per FR-006 and FR-007
- [X] T010 [P] [US2] Add a case to `TestEngineVersionLogLine` in `openapi/engine_version_test.go` proving no configuration or credential values can reach the line: the function takes only `*debug.BuildInfo`, so assert with `Settings` entries (`-ldflags` with a fake token, `vcs.revision`) present in the info that none of them appear in the result per FR-008
- [X] T011 [US2] (done with a throwaway wrapper that calls the library with a local `replace`: three provider creations printed one line; Terraform itself cannot run here, so the `TF_LOG` filtering is covered by the `[DEBUG]` marker assertion in T009) Run `go test ./openapi/ -run 'EngineVersion|ProviderLogsEngineVersion' -count=1` and the manual checks in `quickstart.md` steps 4 and 5 (no line with `TF_LOG` unset, one line per provider process with `TF_LOG=DEBUG`) against a throwaway wrapper

**Checkpoint**: US1 and US2 both hold.

## Phase 5: User Story 3 - Unknown version is reported, not hidden (P3)

**Goal**: missing build information never hides the line and never breaks start-up.
**Independent Test**: the formatter returns `OpenAPI provider engine: version=unknown` for every empty input.

- [X] T012 [P] [US3] Cases in `TestEngineVersionLogLine` (`openapi/engine_version_test.go`), written first and expected to fail on a naive implementation: `info == nil` with `ok == true`, `ok == false` with a non-nil info, an info with an empty `Deps`, an info whose `Deps` holds `nil` entries, and a replaced dependency with `Replace` set but empty strings; each gives `OpenAPI provider engine: version=unknown` and none panics per FR-005 (the last case: a `Replace` with empty `Path` and empty `Version` is treated as unknown, not as a local replacement)
- [X] T013 [US3] Make `engineVersionLogLine` in `openapi/engine_version.go` nil-safe: return `OpenAPI provider engine: version=unknown` when `!ok`, `info == nil`, no matching dependency and the main module is not the engine, skip `nil` entries in `Deps`, and treat a `Replace` with both `Path` and `Version` empty as unknown
- [X] T014 [US3] Run `go test ./openapi/ -count=1`; T012 passes and the earlier tests still pass

**Checkpoint**: all three stories hold.

## Phase 6: Polish & Cross-Cutting

- [X] T015 [P] Add a "Which engine version is in my provider build?" section to `docs/using_openapi_provider.md` (done there: `docs/testing_instaclustr_provider_with_local_fork.md` exists only on `feature/instaclustr-speckit-releases`, not on this branch): run any command with `TF_LOG=DEBUG`, search for `OpenAPI provider engine:`, how to read the four line shapes from `contracts/log-line.md`, and that `go version -m <binary>` shows the same information without running the provider
- [X] T016 [P] Quality gates on touched files only: `gofmt -l openapi/engine_version.go openapi/engine_version_test.go openapi/provider.go openapi/provider_test.go` (prints nothing), `go vet ./openapi/`, `go test $(go list ./... | grep -v 'integration\|tests/e2e') -count=1`, `go test ./tests/e2e/ -count=1 -skip GraphiteTelemetry`; golint and gosec if installed (they were not on this machine for INS-45117). `gofmt -l openapi/` also lists `openapi_v2_spec_analyser.go` from an older commit, which is not part of this change
- [ ] T017 Execute `quickstart.md` step 3 against the real wrapper: pin the pushed commit as in `docs/testing_instaclustr_provider_with_local_fork.md` section 8, build the wrapper and confirm the line shows the pinned pseudo-version, `requested=v3.0.0` and `replaced_by=github.com/instaclustr/terraform-provider-openapi/v3`, with the hash equal to the pinned commit (SC-003). Record the result in `research.md` under "Facts verified" (this is the one case not verified yet)
- [X] T018 Prepare the PR description in `specs/001-log-engine-version/pr-description.md`: customer impact (none without debug logging), the four line shapes, test output, the note that `make test` was not used and why

## Dependencies & Order

- Phase 1 → Phase 2 (T002) → US1 (MVP) → US2 → US3 → Polish.
- T002 blocks every test task. T003 and T004 are different files and parallel; T005 follows both; T006 then T007; T008 last in US1.
- US2 and US3 extend the US1 test files, so they run after US1 (T009 and T010 are different files and parallel; T012 shares `engine_version_test.go` with T010, so write T010 and T012 together).
- T017 needs the implementation pushed to GitHub; do it after the push.

## Parallel Examples

- US1 tests: T003 (`engine_version_test.go`) and T004 (`provider_test.go`).
- US2 tests: T009 (`provider_test.go`) and T010 (`engine_version_test.go`).
- Polish: T015 and T016.

## Implementation Strategy

1. MVP = Phases 1 to 3: the line exists and is correct for a pinned commit, a local folder, a release and the main-module case.
2. Add US2 (debug-only and once per start, no values leaked), then US3 (unknown version, nil safety).
3. Stop at each checkpoint and run `go test ./openapi/ -count=1`.
