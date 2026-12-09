---
description: "Task list for the version-only engine version line"
---

# Tasks: Engine Version Line Shows Only the Version

**Input**: Design documents from `specs/002-engine-version-only/`
**Prerequisites**: plan.md, spec.md (incl. Clarifications), research.md, data-model.md, contracts/log-line.md, quickstart.md
**Tests**: REQUIRED (constitution principle III: failing test first, then the code)
**Where the work happens**: the code and docs changes are on `feature/INS-45117-ignore_changes_lifecycle` (the file `openapi/engine_version.go` does not exist on `feature/instaclustr-speckit-releases`); the spec folders live on `feature/instaclustr-speckit-releases` and only T011 touches them. The checkout has been switched by something outside the session before, so run `git branch --show-current` at the start of each phase.
**Tooling note**: `make test` is not run (it runs `fmt` on the whole tree and `lint` runs `go get -u`). Equivalent gates: `gofmt -l <touched files>` (must print nothing), `go vet ./openapi/`, `go test $(go list ./... | grep -v 'integration\|tests/e2e')` and `go test ./tests/e2e/ -skip GraphiteTelemetry` (that test needs to download the Terraform CLI and aborts the package without it). Code must stay Go 1.17 compatible.

## Format: `- [ ] [ID] [P?] [Story] Description with file path`

## Phase 1: Setup

- [X] T001 On `feature/INS-45117-ignore_changes_lifecycle` (switch with `git checkout` if needed; the untracked `go.local.*` files are excluded through `.git/info/exclude`), confirm `openapi/engine_version.go` and `openapi/engine_version_test.go` exist, then record the baseline: `go vet ./openapi/` clean and `go test ./openapi/ -run 'EngineVersion|ProviderLogsEngineVersion' -count=1` passes

## Phase 2: User Story 1 - The line shows just the version that was pinned (P1) 🎯 MVP

**Goal**: for a pinned commit or a released version the line has exactly one version value, the pin as written.
**Independent Test**: `go test ./openapi/ -run 'EngineVersion' -count=1` passes; the line for the pin `v3.0.1-0.20261209043541-328aa771c359` is `OpenAPI provider engine: version=v3.0.1-0.20261209043541-328aa771c359`.

### Tests first (must FAIL before implementation)

- [X] T002 [US1] In `openapi/engine_version_test.go` (`TestEngineVersionLogLine`) change the expected string of the case "replaced by a pushed commit, the pseudo-version is printed unchanged" to exactly `OpenAPI provider engine: version=v3.0.1-0.20261209043541-328aa771c359`; add a case for a replacement by a released fork version (`Replace{Path: "github.com/instaclustr/terraform-provider-openapi/v3", Version: "v3.0.2"}` with `Version: "v3.0.0"`) expecting `OpenAPI provider engine: version=v3.0.2`; keep the "released version, no replace" case expecting `OpenAPI provider engine: version=v3.0.0`; add a new test `TestEngineVersionLogLineHasOneVersionOnly` that, for the pushed-commit input, asserts the result does not contain `requested`, `replaced_by`, `v3.0.0`, `github.com/instaclustr` or a space after the version value (FR-001, FR-002, FR-003, SC-001, SC-002)
- [X] T003 [US1] Run `go test ./openapi/ -run 'EngineVersionLogLine' -count=1` and confirm the pushed-commit, released-fork and one-version-only cases fail because of the `requested=` and `replaced_by=` fields

### Implementation

- [X] T004 [US1] In `openapi/engine_version.go` `engineVersionLogLine` change the replaced-by-a-module return to `fmt.Sprintf("%sversion=%s", engineVersionLogPrefix, dependency.Replace.Version)` (the replacement's version unchanged and untrimmed, per data-model.md); leave the no-replace branch as it is
- [X] T005 [US1] Run `go test ./openapi/ -run 'EngineVersion|ProviderLogsEngineVersion' -count=1`; the US1 cases pass (the local-folder and main-module cases still expect the old text until US2)

**Checkpoint**: a pinned commit prints its pin and nothing else.

## Phase 3: User Story 2 - Local and unknown builds still say so (P2)

**Goal**: the local-folder and main-module cases print only `(devel)`, and unknown stays `unknown`.
**Independent Test**: the two local-folder cases and the main-module case produce `OpenAPI provider engine: version=(devel)`.

### Tests first (must FAIL before implementation)

- [X] T006 [US2] In `openapi/engine_version_test.go` change the expected strings of the cases "replaced by a local folder reported as (devel)", "replaced by a local folder reported without version" and "the engine is the main module (the fork's own binary)" to exactly `OpenAPI provider engine: version=(devel)`; add assertions (in `TestEngineVersionLogLineHasOneVersionOnly`) that the local-folder result contains neither the folder path nor `local replacement` and the main-module result does not contain `main module` (FR-003, FR-004); leave `TestEngineVersionLogLineUnknown` as it is (it already expects `OpenAPI provider engine: version=unknown`)
- [X] T007 [US2] Run `go test ./openapi/ -run 'EngineVersionLogLine' -count=1` and confirm the three cases fail because of the folder path, ` (local replacement)` and ` (main module)` text

### Implementation

- [X] T008 [US2] In `openapi/engine_version.go` change the local-replacement return to `fmt.Sprintf("%sversion=(devel)", engineVersionLogPrefix)` and the main-module return to `fmt.Sprintf("%sversion=%s", engineVersionLogPrefix, version)` (keeping the `(devel)` fallback for an empty `Main.Version`), then update the function's doc comment to say every case returns exactly one value after `version=`
- [X] T009 [US2] Run `go test ./openapi/ -count=1`; all pass, including `TestProviderLogsEngineVersionOnce` and `TestEngineVersionLogLineUnknown` unchanged

**Checkpoint**: both stories hold.

## Phase 4: Polish & Cross-Cutting

- [X] T010 [P] In `docs/using_openapi_provider.md` (section "Which OpenAPI provider engine version is in my provider build?") replace the line table and the sentence below it with the shapes in `specs/002-engine-version-only/contracts/log-line.md`: remove the `requested`, `replaced_by`, `(local replacement)` and `(main module)` text, say that `version` is the pinned version exactly as written in the wrapper's `replace` statement, and that for a local folder `go version -m <provider binary>` shows the folder
- [X] T011 [P] On `feature/instaclustr-speckit-releases` (use a worktree if the checkout is on the other branch): add a "Superseded by `specs/002-engine-version-only`: the line now shows only the version; the `requested=`, `replaced_by=`, `(local replacement)` and `(main module)` parts below no longer apply" note at the top of `specs/001-log-engine-version/contracts/log-line.md`, and update the line table in `specs/001-log-engine-version/pr-description.md` to the new shapes
- [X] T012 [P] (done: gofmt clean, go vet clean, all unit packages and `tests/e2e` with `-skip GraphiteTelemetry` pass; golint and gosec are not installed here) Quality gates on touched files only: `gofmt -l openapi/engine_version.go openapi/engine_version_test.go` (prints nothing), `go vet ./openapi/ ./tests/e2e/`, `go test $(go list ./... | grep -v 'integration\|tests/e2e') -count=1`, `go test ./tests/e2e/ -count=1 -skip GraphiteTelemetry`; golint and gosec if installed (they were not on this machine)
- [ ] T013 Real-wrapper check (`quickstart.md` step 3), after the implementation branch is pushed: compute the pseudo-version of the pushed tip (`c=$(git rev-parse HEAD); echo "v3.0.1-0.$(TZ=UTC git log -1 --format=%cd --date=format-local:%Y%m%d%H%M%S $c)-${c:0:12}"`), put it in the wrapper's `replace`, build, run with `TF_LOG=DEBUG` and confirm `grep "OpenAPI provider engine"` prints `version=` followed by exactly that pseudo-version and nothing else (SC-001, SC-002); record the result in `specs/002-engine-version-only/research.md` under "Facts"
- [X] T014 (done with the throwaway wrapper: one line `OpenAPI provider engine: version=(devel)`, `go version -m` shows the folder) Local-folder check (`quickstart.md` step 2) with a throwaway wrapper that replaces the engine with this checkout: the line is `OpenAPI provider engine: version=(devel)`; `go version -m <binary>` shows the folder (FR-004)

## Dependencies & Order

- T001 → US1 (T002 → T003 → T004 → T005) → US2 (T006 → T007 → T008 → T009) → Polish.
- US2 edits the same two files as US1, so it runs after US1. T010, T011 and T012 are parallel (different files and branches); T012 needs T009. T013 needs the branch pushed and T009; T014 needs T009.

## Parallel Examples

- Polish: T010 (`docs/using_openapi_provider.md`) and T011 (spec folder on the speckit branch) and T012 (gates).
- US1 and US2 tests are in one file and one function family, so write T002 and T006 together if you prefer a single red run.

## Implementation Strategy

1. MVP = Phases 1 and 2: a pinned commit prints exactly its pin.
2. Add US2 so the other cases follow the same one-value shape.
3. Finish with the docs, the gates and the real-wrapper check after pushing.
