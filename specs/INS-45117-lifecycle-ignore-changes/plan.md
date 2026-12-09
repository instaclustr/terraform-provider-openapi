# Implementation Plan: Respect lifecycle ignore_changes on Update

**Branch**: `feature/instaclustr-speckit-releases` | **Date**: 2026-11-25 | **Spec**: [spec.md](spec.md)

**Input**: Feature specification from `specs/INS-45117-lifecycle-ignore-changes/spec.md`

## Summary

Apply builds its PUT body from the raw HCL config, so attributes listed in `ignore_changes` are sent with the drifted config value even though the plan hid them. The fix detects ignored attributes (config differs from a known plan value), then overlays the value the API currently holds, read by the same `GET` the immutable-field check already makes, onto those attributes in the PUT body. This keeps console changes even with `-refresh=false` (FR-010). For lists flagged `x-terraform-ignore-order` the ignored items are located by content, not by position: equal items are matched first, each remaining configured item is paired with the prior item sharing its unchanged primitive attributes, and only the attributes that differ inside a pair keep the API value; an item without a unique match falls back to the whole list with a warning (clarifications 2026-12-01 and 2026-12-02). Several data centres are supported (clarifications 2026-12-09): a whole item such as `data_centre[1]` takes the API's current version, the index is the configured position, and several indexes are resolved independently, each paired with its own prior item (FR-012, FR-013; research.md Decision 6). See [research.md](research.md).

## Technical Context

**Language/Version**: Go 1.17 (go.mod)

**Primary Dependencies**: terraform-plugin-sdk/v2 v2.16.0, go-cty, testify

**Storage**: N/A (Terraform state only)

**Testing**: `go test` unit tests in `openapi/`, gray-box e2e in `tests/e2e`, integration in `tests/integration`

**Target Platform**: Terraform provider binary (darwin/linux/windows)

**Project Type**: single Go project (Terraform provider generated from OpenAPI)

**Performance Goals**: N/A, one extra structural comparison per update

**Constraints**: No behaviour change when `ignore_changes` is unused (FR-007); do not regress nested computed handling from commit 7471de73; no extra API call (reuse the existing pre-PUT `GET`)

**Scale/Scope**: payload creation path for all generated resources

## Constitution Check

Evaluated against `.specify/memory/constitution.md` v1.0.0.

| Principle | Gate | Pre-research | Post-design |
|---|---|---|---|
| I. Customer-facing behavior | Plan must equal apply; no break for existing configs | PASS (this is the fix) | PASS: contract invariant in `contracts/payload-selection.md`; unused `ignore_changes` leaves payload identical |
| II. Spec is source of truth | Generic, not Kafka-specific | PASS | PASS: logic operates on schema properties, no resource names |
| III. Test-first (non-negotiable) | Failing test before fix; unit + gray-box e2e; `make test` green | PASS | PASS: tasks must order tests (red) before implementation; e2e in `tests/e2e`, including a `-refresh=false` case and a two-data-centre case (FR-012, FR-013), which today has no e2e coverage |
| IV. Minimal, compatible, fork-local | Smallest change, no new deps, gofmt/gosec clean | PASS | PASS: two helpers in `openapi/`, existing `checkImmutableFields` signature kept, no new dependencies or API calls |
| V. Observable | Debug logs without secrets; API errors unchanged | PASS | PASS: helper logs only property names substituted, never values; PUT error path untouched (FR-009) |
| Fork & licensing | Apache 2.0 headers kept; docs for customer-visible change in `docs/` | PASS | PASS: add a note on `ignore_changes` support to `docs/how_to.md` |

Two deviations are recorded in Complexity Tracking below; there are no other violations.

## Project Structure

### Documentation (this feature)

```text
specs/INS-45117-lifecycle-ignore-changes/
├── plan.md
├── research.md
├── data-model.md
├── quickstart.md
├── contracts/payload-selection.md
├── checklists/requirements.md
└── tasks.md             # created by /speckit-tasks
```

### Source Code (repository root)

```text
openapi/
├── resource_factory.go        # update(): read remote once, detect ignored paths, overlay remote values; immutable check takes the remote object
├── common.go                  # findIgnoredAttributePaths and overlayRemoteValues, plus the order-insensitive list helpers findIgnoredInUnorderedObjects, findUniquePlanItem, sharedPrimitiveAttributes, findMatchingRemoteItem and warnWholeListIgnored (logs list names only, never values)
├── resource_factory_test.go   # unit tests for payload selection, incl. order-insensitive lists
├── common_test.go             # unit tests for detection, pairing, overlay and the warning log
└── helperutils_test.go        # applyUpdateWithRaw and raw-value test helpers
tests/e2e/
├── gray_box_ignore_changes_test.go   # new: asserts PUT body with ignored attributes, incl. order-insensitive lists (pairing, fallback, reorder, computed) and, for FR-012/FR-013, a two-data-centre resource ignoring data_centre[1] while data_centre[0] changes
└── data/gray_box_test_data/ignore-changes*/   # stub swagger and stage .tf files (ignore-changes, -nested, -ignore-order, -ignore-order-leaf)
docs/
└── how_to.md                  # lifecycle ignore_changes section, incl. the order-insensitive list rules and the "list the ignored item last" guidance
```

**Structure Decision**: Keep the change inside `openapi/`. Detection works on `cty.Value`s (keeps null and unknown distinguishable). The payload is built from config exactly as today, then ignored paths are overlaid with values from the remote object that `update()` now reads once and shares with the immutable-field check. `checkImmutableFields(data, client, parentIDs...)` keeps its signature as a wrapper.

## Complexity Tracking

| Deviation | Principle | Why it is needed | Simpler alternative rejected |
|---|---|---|---|
| Whole-list fallback: other changes inside an order-insensitive list are shown in the plan but not sent when an ignored item cannot be paired with exactly one prior item, or the list has a different length (FR-002 exception, FR-005, logged as `[WARN]`) | I. What plan shows MUST be what apply performs | The ignored item cannot be identified, so any value sent for it would be a guess; keeping the API's list is the only safe value. Pairing by shared attributes keeps the exception rare. | Sending the configured list overwrites the ignored value (the original bug). Failing the apply blocks legitimate updates. |
| `make test` is not run for this change (see the tooling note in `tasks.md` and T030) | III (`make test` MUST pass) and IV (gosec via Makefile) | `make test` runs `fmt` (`gofmt -s -w` on the whole tree, reformatting unrelated files) and `lint` (`go get -u golint`), which would add noise to the diff and change dependencies. | Running it as is breaks Principle IV (minimal diff). The equivalent gates are run by hand: `gofmt -l` on touched files, `go vet`, `go test` on all packages, `golint -set_exit_status` and the latest `gosec` against the baseline in `research.md`. |
