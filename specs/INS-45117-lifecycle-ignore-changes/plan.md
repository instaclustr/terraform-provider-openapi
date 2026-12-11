# Implementation Plan: Respect lifecycle ignore_changes on Update

**Branch**: `feature/instaclustr-speckit-releases` | **Date**: 2026-11-25 | **Spec**: [spec.md](spec.md)

**Input**: Feature specification from `specs/INS-45117-lifecycle-ignore-changes/spec.md`

## Summary

Apply builds its PUT body from the raw HCL config, so attributes listed in `ignore_changes` are sent with the drifted config value even though the plan hid them. The fix detects ignored attributes (config differs from a known plan value), then overlays the value the API currently holds, read by the same `GET` the immutable-field check already makes, onto those attributes in the PUT body. This keeps console changes even with `-refresh=false` (FR-010). For lists flagged `x-terraform-ignore-order` the ignored items are located by content, not by position: equal items are matched first, each remaining configured item is paired with the prior item sharing its unchanged primitive attributes, and only the attributes that differ inside a pair keep the API value; an item without a unique match falls back to the whole list with a warning (clarifications 2026-12-01 and 2026-12-02). Several data centres are supported (clarifications 2026-12-09): a whole item such as `data_centre[1]` takes the API's current version, the index is the configured position, and several indexes are resolved independently, each paired with its own prior item (FR-012, FR-013; research.md Decision 6). See [research.md](research.md).

Later clarifications extended the design (2026-12-09 and 2026-12-10): several data centres and whole items such as `data_centre[1]` (FR-012, FR-013, no production change, covered by tests); an attribute with a default value that is removed from the configuration is no longer detected as ignored and the update sends the value the plan shows (FR-014: detection rule in `findIgnoredInProperty` plus `applyPlanDefaults`); and an attribute computed by the API (`x-terraform-computed`) that is missing from the configuration sends the API's current value (FR-015: `findOmittedComputedAttributes` plus the same `overlayRemoteValues`). Neither FR-014 nor FR-015 walks the items of lists whose items can move (commit 7471de73).

## Technical Context

**Language/Version**: Go 1.17 (go.mod)

**Primary Dependencies**: terraform-plugin-sdk/v2 v2.16.0, go-cty, testify

**Storage**: N/A (Terraform state only)

**Testing**: `go test` unit tests in `openapi/`, gray-box e2e in `tests/e2e`, integration in `tests/integration`

**Target Platform**: Terraform provider binary (darwin/linux/windows)

**Project Type**: single Go project (Terraform provider generated from OpenAPI)

**Performance Goals**: N/A, one extra structural comparison per update

**Constraints**: No behaviour change when `ignore_changes` is unused (FR-007), except the two documented changes of FR-014 and FR-015 (see Complexity Tracking); do not regress nested computed handling from commit 7471de73, so computed attributes inside list items are never paired with remote items; no extra API call (reuse the existing pre-PUT `GET` for every overlay)

**Scale/Scope**: payload creation path for all generated resources

## Constitution Check

Evaluated against `.specify/memory/constitution.md` v1.0.0.

| Principle | Gate | Pre-research | Post-design |
|---|---|---|---|
| I. Customer-facing behavior | Plan must equal apply; no break for existing configs | PASS (this is the fix) | PASS: contract invariant in `contracts/payload-selection.md`; unused `ignore_changes` leaves payload identical |
| II. Spec is source of truth | Generic, not Kafka-specific | PASS | PASS: logic operates on schema properties, no resource names |
| III. Test-first (non-negotiable) | Failing test before fix; unit + gray-box e2e; `make test` green | PASS | PASS: tasks must order tests (red) before implementation; e2e in `tests/e2e`, including a `-refresh=false` case and a two-data-centre case (FR-012, FR-013), which today has no e2e coverage |
| IV. Minimal, compatible, fork-local | Smallest change, no new deps, gofmt/gosec clean | PASS | DEVIATION, justified: helpers in `openapi/`, no new dependencies or API calls; golint clean and gosec at the baseline (T092, T121). FR-014, FR-015 and FR-017 change what updates send for configurations that do not use `ignore_changes` (Complexity Tracking) |
| V. Observable | Debug logs without secrets; API errors unchanged | PASS | PASS: helper logs only property names substituted, never values; PUT error path untouched (FR-009) |
| Fork & licensing | Apache 2.0 headers kept; docs for customer-visible change in `docs/` | PASS | PASS: add a note on `ignore_changes` support to `docs/how_to.md` |

Five deviations are recorded in Complexity Tracking below (the whole-list fallback, `make test`, and the FR-014, FR-015 and FR-017 changes to updates without `ignore_changes`); there are no other violations.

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
├── resource_factory.go        # update(): read remote once, detect ignored paths, overlay remote values, overlay the API value of omitted computed attributes (findOmittedComputedAttributes); createPayloadFromTerraformConfig takes the plan value of omitted attributes with a default (applyPlanDefaults); immutable check takes the remote object
├── common.go                  # (also: MaxItems of an array property is stored by createSchemaDefinitionProperty in openapi_v2_resource.go and read through holdsAtMostOneItem; the omitted computed lists and the single item of maxItems 1 lists are handled by findOmittedComputedAttributes and the list mode of overlayRemoteValuesKeepingPlan) findIgnoredAttributePaths (a null configuration is ignored only without a default and not computed), overlayRemoteValues, the order-insensitive list helpers (findIgnoredInUnorderedObjects, findUniquePlanItem, sharedPrimitiveAttributes, findMatchingRemoteItem, warnWholeListIgnored), applyPlanDefaults and findOmittedComputedAttributes (top level and nested objects, never the items of lists)
├── resource_factory_test.go   # unit tests for payload selection, order-insensitive lists, several data centres, omitted attributes with a default and omitted computed attributes
├── common_test.go             # unit tests for detection, pairing, overlay, the warning log, defaults and omitted computed attributes
└── helperutils_test.go        # applyUpdateWithRaw and raw-value test helpers
tests/e2e/
├── gray_box_ignore_changes_test.go   # asserts PUT bodies: ignored attributes, order-insensitive lists, several data centres (FR-012/013), removed attribute with a default (FR-014) and omitted computed attributes (FR-015)
└── data/gray_box_test_data/ignore-changes*/   # stub swagger and stage .tf files (ignore-changes, -nested, -ignore-order, -ignore-order-leaf, -multi-data-centre, -default, -computed, -computed-list, -remote-unset)
docs/
└── how_to.md                  # lifecycle ignore_changes section, incl. the order-insensitive list rules, several data centres, attributes with a default and attributes computed by the API (before/after request bodies)
```

**Structure Decision**: Keep the change inside `openapi/`. Detection works on `cty.Value`s (keeps null and unknown distinguishable). The payload is built from config exactly as today, then ignored paths are overlaid with values from the remote object that `update()` now reads once and shares with the immutable-field check. `checkImmutableFields(data, client, parentIDs...)` keeps its signature as a wrapper.

## Complexity Tracking

| Deviation | Principle | Why it is needed | Simpler alternative rejected |
|---|---|---|---|
| Whole-list fallback: other changes inside an order-insensitive list are shown in the plan but not sent when an ignored item cannot be paired with exactly one prior item, or the list has a different length (FR-002 exception, FR-005, logged as `[WARN]`) | I. What plan shows MUST be what apply performs | The ignored item cannot be identified, so any value sent for it would be a guess; keeping the API's list is the only safe value. Pairing by shared attributes keeps the exception rare. | Sending the configured list overwrites the ignored value (the original bug). Failing the apply blocks legitimate updates. |
| `make test` is not run for this change (see the tooling note in `tasks.md` and T030) | III (`make test` MUST pass) and IV (gosec via Makefile) | `make test` runs `fmt` (`gofmt -s -w` on the whole tree, reformatting unrelated files) and `lint` (`go get -u golint`), which would add noise to the diff and change dependencies. | Running it as is breaks Principle IV (minimal diff). The equivalent gates are run by hand: `gofmt -l` on touched files, `go vet`, `go test` on all packages, `golint -set_exit_status` and the latest `gosec` against the baseline in `research.md`. |
| FR-014: an attribute with a default value that is removed from the configuration now sends its default for every update (it sent an empty value, and the plan never settled) | IV (MUST NOT alter behavior for configurations that do not use the affected feature), spec FR-007 | The reported bug cannot be fixed without it: the detection fix alone would still send an empty value; sending the value the plan shows is what Terraform plans (Constitution I: what plan shows is what apply performs). Create is unchanged. | Detection fix only (keeps sending the empty value and the stuck plan); sending the API's value (the original bug). Mitigations: before/after request bodies in `docs/how_to.md` and `pr-description.md`, the exception written in spec FR-007 and SC-003, unit and e2e tests |
| FR-015: an attribute computed by the API (`x-terraform-computed`) that is missing from the configuration now sends the API's current value for every update, with or without `ignore_changes` (it sent `false`, `0` or an empty value, which CMAPI rejected for `tieredStorage` and `tagManagementEnabled`) | IV, spec FR-007 | The plan is identical with and without `ignore_changes` for a computed attribute, so the provider cannot restrict the fix to `ignore_changes` users; the value comes from the GET already made before the PUT. Lists are excluded (commit 7471de73). | Send the plan value (loses console changes with `-refresh=false`); leave the attribute out of the request (not verified against CMAPI); detect `ignore_changes` (the provider does not receive the list). Mitigations as above |
| FR-017: a list computed by the API (`x-terraform-computed`, for example `tieredStorage`, `twoFactorDelete`, `clientTelemetry`) that is omitted from the configuration now sends the API's current list, or no key when the API holds none, for every update (it sent `[]`); and FR-015 also covers the single item of a list with `maxItems` 1 (for example `tag_management_enabled` inside `data_centre`) | IV, spec FR-007 | CMAPI rejects `[]` for unchangeable lists such as `tieredStorage` and `false` for `tagManagementEnabled` (cannot be disabled once enabled); the plan is identical with and without `ignore_changes`, so it cannot be limited to `ignore_changes` users; the list comes from the GET already made before the PUT. Lists that can hold several items keep their behavior (commit 7471de73). | Always leave the key out (relies on CMAPI treating a missing field as unchanged, only documented for `tagManagementEnabled`); keep `[]` (leaves the DoorDash case open); pair the items of every list by position (the 7471de73 mix-up). Mitigations: before/after request bodies in `docs/how_to.md` and `pr-description.md`, the exception written in spec FR-007 and SC-003, unit and e2e tests with the real structure of the Kafka cluster |
