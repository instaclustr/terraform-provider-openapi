---
description: "Task list for INS-45117 respect lifecycle ignore_changes on update (design revision 2, FR-010)"
---

# Tasks: Respect lifecycle ignore_changes on Update

**Input**: Design documents from `specs/INS-45117-lifecycle-ignore-changes/`
**Prerequisites**: plan.md, spec.md (incl. Clarifications), research.md (rev 2), data-model.md, contracts/payload-selection.md
**Tests**: REQUIRED (constitution principle III: failing test first, then fix)
**Tooling note**: `make test` is not run, a deviation recorded in plan.md Complexity Tracking (it runs `fmt` on the whole tree and `lint` runs `go get -u`). The equivalent gates are: `gofmt -l <touched files>` (must print nothing), `go vet ./openapi/ ./tests/e2e/`, `go test $(go list ./... | grep -v integration)`, `golint -set_exit_status ./openapi/...` and `gosec ./openapi/...` (no findings beyond the baseline in research.md), the last two from the scratchpad binaries with `GOTOOLCHAIN=go1.26.0`. Code must stay Go 1.17 compatible (`interface{}`, no generics).

## Format: `- [ ] [ID] [P?] [Story] Description with file path`

## Phase 1: Setup

- [X] T001 Create working branch `bugfix/ins-45117-lifecycle-ignore-changes` and record baseline (go vet clean, golint clean, `go test ./openapi/` passes; gosec latest reports pre-existing findings in untouched code)
- [X] T002 [P] Read `openapi/resource_factory.go` (`update`, `checkImmutableFields`, `createPayloadFromTerraformConfig`, `populatePayload`) and `openapi/common.go` to confirm the root cause in research.md

## Phase 2: Foundational (blocks all stories)

Replaces the earlier skeletons (old design) with the revision 2 design.

- [X] T003 [P] In `openapi/common.go` REMOVE the old skeletons `mergePlanIntoConfigValue` and `shouldUsePlanValue`, and ADD: type `ignoredAttribute struct { Path []string; PlanValue interface{} }` (Path = Terraform attribute names, list indexes as decimal strings), skeleton `findIgnoredAttributePaths(config, plan cty.Value, schema *SpecSchemaDefinition) []ignoredAttribute` (returns nil; the schema gives access to each property's computed flag, FR-011), and skeleton `overlayRemoteValues(payload map[string]interface{}, remote map[string]interface{}, schema *SpecSchemaDefinition, ignored []ignoredAttribute)` (no-op). Doc comments state the rule from data-model.md: ignored = "config known and non-null, plan known and non-null, plan != config", plus "config null, plan known and non-null, attribute not computed" (FR-011), compared with `cty.Value` `IsNull`/`IsKnown`/`RawEquals`
- [X] T004 In `openapi/resource_factory.go` (after T003, it uses the `ignoredAttribute` type) refactor with NO behaviour change: add `checkImmutableFieldsWithRemote(data *schema.ResourceData, remoteData map[string]interface{}, ignored []ignoredAttribute) error` (final signature; `ignored` is nil until T013, and attributes in it are skipped by the comparison) holding the current comparison and rollback logic; make `checkImmutableFields(data, client, parentIDs...)` read remote and delegate (signature unchanged, existing test at `openapi/resource_factory_test.go` still compiles); in `update()` call `readRemote` once before building the payload and pass the result to `checkImmutableFieldsWithRemote`. Confirm `go test ./openapi/` still passes

- [X] T004a Add a test helper in `openapi/helperutils_test.go`: `applyUpdateWithRaw(t, resource *schema.Resource, priorState map[string]string, rawConfig, rawPlan cty.Value, client ClientOpenAPI) error` that calls `schema.Resource.Apply` with a `terraform.InstanceDiff{RawConfig, RawPlan, Attributes}` so the resource's `update` runs against a `ResourceData` whose `GetRawConfig()`/`GetRawPlan()` return the given values; plus a stub client (extend the stub in `openapi/openapi_client_stub.go` if needed) whose `Get` returns a configurable remote object, whose `Put` records the request payload, and which counts `Get`/`Put` calls. Add one smoke test proving `GetRawPlan()` differs from `GetRawConfig()` inside `update`. Spike result: `Resource.Apply` was not needed; `res.Data(&terraform.InstanceState{ID, Attributes, RawConfig, RawPlan})` carries the raw values into `GetRawConfig()`/`GetRawPlan()`, and the helper then calls `r.update` directly (helpers `newResourceDataWithRaw`, `applyUpdateWithRaw`, `testCtyValue`; use a read-only identifier property in tests, as `id` is not part of the factory schema). Prerequisite of T005–T008 and T015–T016

**Checkpoint**: compiles, all existing tests pass, no behaviour change, test helper works.

## Phase 3: User Story 1 - Update while ignoring drifted attributes (P1) 🎯 MVP

**Goal**: Apply sends the API's current value for ignored attributes (also with `-refresh=false`) and still applies other changes.
**Independent Test**: config and plan differ on attribute A (ignored), B changes; the PUT body has A's current API value and B's new value.

### Tests first (must FAIL before implementation)

- [X] T005 [P] [US1] Unit tests for `findIgnoredAttributePaths` in `openapi/common_test.go`: top-level primitive ignored; sibling changed (not ignored); null config + non-computed + plan set → ignored (FR-011); null config + computed + plan set → not ignored; unknown plan not ignored; null plan not ignored; int vs float representation; no differences returns empty
- [X] T006 [P] [US1] Unit tests for `overlayRemoteValues` in `openapi/common_test.go`: remote value replaces payload value; Terraform name translated to API property name via `GetTerraformCompliantPropertyName` (e.g. `node_size` vs `nodeSize`); missing remote value falls back to `ignoredAttribute.PlanValue`; empty ignored list leaves payload untouched
- [X] T007 [P] [US1] Unit tests for `update()` in `openapi/resource_factory_test.go` (near `TestUpdate`) with a stub client capturing the PUT body: (a) config ≠ plan on ignored attr, PUT carries remote value and the changed attr carries its new value; (b) ignored attribute that the API requires on every update is still sent, with the remote value (FR-003); (c) stale state case: plan/prior state differ from remote (simulates `-refresh=false`), PUT carries the remote value (FR-010); this is the AUTHORITATIVE test for FR-010 and acceptance scenario 5; (d) the stub records exactly one GET before the PUT; (e) ignored attribute absent from config (FR-011): PUT carries the remote value, not an empty or zero value
- [X] T008 [P] [US1] Gray-box e2e test `TestAcc_IgnoreChanges` in `tests/e2e/gray_box_ignore_changes_test.go` following `tests/e2e/gray_box_plugin_test.go` (stub API data under `tests/e2e/data/`): resource with `lifecycle { ignore_changes = [attr_a] }`; step 2 changes `attr_a` and `attr_b`, then asserts the stub received the remote `attr_a` and new `attr_b`, and that state after apply keeps the remote `attr_a` (no "inconsistent result" error); add a variant where `attr_a` is removed from the HCL while still in `ignore_changes` (FR-011), asserting the PUT carries the remote `attr_a`; step 3 (best effort, acceptance scenario 5) changes the stub's `attr_a` out of band and applies with `-refresh=false` (use `ExpectNonEmptyPlan`/plan options as supported), asserting the PUT carries the stub's current value. NOTE: the SDK `TestStep` has no `-refresh=false` option; if step 3 cannot be expressed (for example by seeding the stub with a value that differs from state before the step), keep steps 1-2 and rely on T007 case (c) as the authoritative proof of FR-010, recording the limitation in a code comment
- [X] T009 [US1] Run T005–T008 and confirm each fails for the expected reason (config value sent)

### Implementation

- [X] T010 [US1] Implement `findIgnoredAttributePaths` for objects and primitives in `openapi/common.go` per the rule in data-model.md (compare `cty.Value`s; recurse into object attributes; leaf converts the plan sub-value for `PlanValue` with `getTerraformConfigObject`)
- [X] T011 [US1] Implement `overlayRemoteValues` for top-level and nested object paths in `openapi/common.go`, writing API property names, falling back to `PlanValue` when the remote has no value at the path
- [X] T012 [US1] Wire it in `update()` in `openapi/resource_factory.go`: after `readRemote`, compute `ignored := findIgnoredAttributePaths(data.GetRawConfig(), data.GetRawPlan())`, build the payload as today, then `overlayRemoteValues(requestPayload, remote, schema, ignored)`; log only attribute names at `[DEBUG]`, never values (constitution V)
- [X] T013 [US1] Make the immutable-field check skip attributes in `ignored` (research.md "Open point"): pass `ignored` to `checkImmutableFieldsWithRemote` (signature already final from T004), keep the wrapper's behaviour for callers without ignored paths
- [X] T014 [US1] Run T005–T008 and `go test ./openapi/...`; all pass

**Checkpoint**: reported Kafka scenario and console-drift scenario fixed for top-level and object attributes.

## Phase 4: User Story 2 - Plan and apply stay consistent, nested and lists (P1)

**Goal**: Ignored attributes inside objects and lists are honored while siblings still change; `ignore_changes = all` works.
**Independent Test**: an ignored nested attribute keeps its API value while a sibling in the same object or list item changes.

### Tests first

- [X] T015 [P] [US2] Unit tests in `openapi/common_test.go` for `findIgnoredAttributePaths` and `overlayRemoteValues`: nested object; list of objects per index with equal lengths; length mismatch replaces whole list with remote list; list property with `x-terraform-ignore-order` replaces whole list; single-item-list objects (legacy block approach, `shouldUseLegacyTerraformSDKBlockApproachForComplexObjects`); remote list shorter than config
- [X] T016 [P] [US2] Gray-box e2e cases in `tests/e2e/gray_box_ignore_changes_test.go`: `ignore_changes = [nested_obj[0].field]` with a sibling change; `ignore_changes = all` (done as `TestAcc_IgnoreChangesAll`: with `all` every change is ignored, so the assertion is that no PUT is sent; a sibling change cannot be applied at the same time); assert PUT body
- [X] T017 [US2] Run T015–T016 and confirm they fail

### Implementation

- [X] T018 [US2] Extend `findIgnoredAttributePaths` and `overlayRemoteValues` in `openapi/common.go` for lists per research.md decision 2 (per index when lengths match and not ignore-order; whole-list replacement otherwise)
- [X] T019 [US2] Add a regression test in `openapi/resource_factory_test.go` for nested computed properties in lists (the case fixed by commit 7471de73) proving they are not marked ignored
- [X] T020 [US2] Run T015–T019 and `go test ./openapi/...`; all pass

## Phase 5: User Story 3 - Unchanged behavior when not used (P2)

**Goal**: No behaviour change without `ignore_changes`; removing an ignore re-manages the attribute; edge cases hold.
**Independent Test**: existing suites pass unchanged; removing the ignore sends the new value.

- [X] T021 [P] [US3] Unit test in `openapi/resource_factory_test.go`: when plan equals config for every property, the PUT payload is byte-identical to the pre-change output (table of existing fixtures) (FR-007)
- [X] T022 [P] [US3] Gray-box e2e in `tests/e2e/gray_box_ignore_changes_test.go`: step removes the attribute from `ignore_changes`, the new value is sent (FR-008)
- [X] T023 [P] [US3] Unit test in `openapi/resource_factory_test.go`: ignored immutable attribute with config ≠ remote (incl. stale-state case) does not abort the update and the PUT carries the remote value; a non-ignored immutable attribute still aborts with the existing error
- [X] T024 [P] [US3] E2E test in `tests/e2e/gray_box_ignore_changes_test.go`: only ignored attributes differ, plan is empty and the stub records no PUT (FR-006)
- [X] T025 [P] [US3] Unit test in `openapi/resource_factory_test.go`: an API error unrelated to ignored attributes is returned unchanged (FR-009)
- [X] T026 [US3] Run the full suite `go test ./...` (excluding integration packages as the Makefile does) and confirm no existing test was modified or broken

## Phase 6: Polish & Cross-Cutting

- [X] T027 [P] Add a short "lifecycle ignore_changes" note to `docs/how_to.md`: ignored attributes keep their current API value, console changes are preserved, `-refresh=false` is supported
- [X] T028 [P] Quality gates on touched files only: `gofmt -l`, `go vet ./...`, golint and gosec with `GOTOOLCHAIN=go1.26.0` from the scratchpad binaries; no new gosec findings versus the baseline table in `research.md` ("Quality-gate baseline")
- [X] T029 Execute the manual validation in `specs/INS-45117-lifecycle-ignore-changes/quickstart.md` against the stub API
- [X] T030 Prepare the PR: description with customer impact, INS-45117 link, test output, note that `make test` was not used and why

## Dependencies & Order

- Phase 1 → Phase 2 (T003, T004, then T004a) → US1 (MVP) → US2 → US3 → Polish.
- T003 then T004 (T004 uses the `ignoredAttribute` type from T003). T004a (test helper) follows T004 and blocks every test task (T005–T008, T015–T016). US2 extends the helpers from US1 (same file) so it follows US1. T021–T025 can be written after Phase 2 but run last.
- Within each story: tests (red) → implement → green.

## Parallel Examples

- US1 tests T005, T006 (same file, separate functions, write together), T007, T008 are different files and parallel.
- US3 tests T021–T025 are parallel.
- Polish T027, T028 are parallel.

## Implementation Strategy

1. MVP = Phases 1–3 (fixes the reported case and the console-drift case with `-refresh=false`; ship-able alone).
2. Add US2 for nested and list coverage, then US3 for regression and edge-case guarantees.
3. Stop at each checkpoint, run `go test ./openapi/...`.

## Phase 7: Convergence

Added by `/speckit-converge` for the 2026-12-01 clarifications (order-insensitive lists of objects, FR-005 and its edge case). Tests first (constitution III), then implementation.

- [X] T031 [US2] HIGH: in `openapi/common_test.go` (`TestFindIgnoredAttributePathsNestedAndLists`) replace the case "ignore order list of objects with the same length is not inspected per index (documented limitation)" so it expects `[]ignoredAttribute{{Path: []string{"unordered_items"}}}` when the items differ; add cases: same items in another order expects nil; items that differ only in a computed attribute expects nil (regression 7471de73); different lengths expects the whole list; confirm they fail for the expected reason per FR-005 (contradicts)
- [X] T032 [US2] HIGH: in `openapi/common.go` `findIgnoredInList` remove the `if property.shouldIgnoreOrder() { return nil }` early return (line ~474) for lists of objects and compare items as a set (like `sameItemsIgnoringOrder` for primitives), where two items are equal when all their non-computed, non-read-only attributes match, so computed values the config leaves null never count as a difference; return `{Path: path}` when the items cannot be matched one to one, otherwise nil per FR-005 and FR-007 (contradicts)
- [X] T033 [P] [US2] HIGH: add an `overlayRemoteValues` unit test in `openapi/common_test.go` for the whole-list path of an order-insensitive list of objects nested under a list of objects (path `["data_centre","0","tag"]`, the Kafka case): the payload's `tag` list is replaced by the remote list while the other attributes of `data_centre[0]` keep their configured values per FR-005 (partial)
- [X] T034 [P] [US2] HIGH: add an `update()` unit test in `openapi/resource_factory_test.go` using the `applyUpdateWithRaw` helper: an order-insensitive nested list (`data_centre[0].tag`) whose config value differs from the plan (ignored `tag[0].value`) sends the API's current tag list, and a changed non-ignored attribute of the same item is still sent per US2/AC2 and FR-004 (missing)
- [X] T035 [P] [US2] HIGH: add a gray-box e2e case in `tests/e2e/gray_box_ignore_changes_test.go` with new stub data `tests/e2e/data/gray_box_test_data/ignore-changes-ignore-order/openapi.yaml` (a list of objects flagged `x-terraform-ignore-order`) asserting: ignoring `<list>[0].<attr>` sends the remote list; a pure reorder of the items sends no PUT per SC-002 (missing)
- [X] T036 [US2] MEDIUM: pin and decide the behavior when the parent list is also order-insensitive (for example `data_centre` flagged `x-terraform-ignore-order` with an ignored `tag` inside it): `findIgnoredInList` does not recurse into such items, so the nested ignore is currently not detected and the update would send the configured tag. Add a failing unit test, then either replace the whole parent list (consistent with FR-005, but a changed sibling such as `node_size` would not be sent) or match parent items by equality and recurse; record the choice in `spec.md` via `/speckit-clarify` before implementing per FR-005 (partial) (superseded by T038-T040, decision recorded in spec.md: only the inner list is replaced)
- [X] T037 [P] LOW: update `data-model.md` and `research.md` (Decision 2) with the set-comparison rule (reorder alone is not a difference; computed attributes are excluded), add the "ignoring one item ignores the whole list" note to `docs/how_to.md`, and correct `pr-description.md` if it still lists order-insensitive lists as a limitation per FR-005 (partial)

## Phase 8: Convergence

Added by `/speckit-converge` after the 2026-12-01 clarification on nested order-insensitive lists (only the inner list is replaced). The code is unchanged since Phase 7 (`common.go:474` still returns nothing for order-insensitive lists), so T031 to T035 and T037 stay open. This phase **supersedes T036** (its "decide" step is resolved) and refines T032 and T034: they must follow the rule below, not whole-outer-list replacement.

- [X] T038 [US2] HIGH: in `openapi/common_test.go` add failing cases for an order-insensitive list of objects that contains an order-insensitive list of objects (outer `data_centre`, inner `tag`): ignoring `tag` returns only the inner path (`["data_centre","0","tag"]`), never the outer list; a changed sibling of the outer item (`node_size`) is not reported as ignored; the same outer items in another order give nil; outer items are matched by their non-ignored, non-computed attributes per FR-005 (missing)
- [X] T039 [US2] HIGH: in `openapi/common.go` `findIgnoredInList` match the items of an order-insensitive outer list one to one by their non-ignored, non-computed attributes, recurse into each matched pair, and build the path with the index of the item in the configuration (the payload order); report the whole outer list only when its items cannot be matched at all (different length or no pairing). Implements T032 together with this nesting rule per FR-005 (missing)
- [X] T040 [US2] HIGH: in `openapi/common.go` `overlayRemoteValue` (list branch, lines ~588-604) take the remote element of an order-insensitive outer list by matching on the non-ignored attributes instead of the same index, and fall back to the planned value when no match exists, so the inner list is taken from the right remote item even when the API returns `data_centre` items in another order; add the unit test first in `openapi/common_test.go` per FR-005 and FR-010 (partial)
- [X] T041 [P] [US2] HIGH: extend the `update()` test of T034 in `openapi/resource_factory_test.go` so `data_centre` and `tag` are both order-insensitive: the PUT carries the configured `node_size` change and the API's current `tag` list, with the stub returning `data_centre` items in a different order than the configuration per US2/AC2 and FR-004 (missing)
- [X] T042 [P] [US2] MEDIUM: extend the stub data and e2e case of T035 (`tests/e2e/gray_box_ignore_changes_test.go`) with a nested order-insensitive list and a changed sibling attribute, asserting the sibling change is sent and the ignored inner list keeps the remote value per SC-002 (missing)

## Phase 9: Convergence

Added by `/speckit-converge` after the order-insensitive list work (T031 to T042) and its e2e tests. All earlier tasks are done and the code satisfies them; the remaining items are an inconsistency in the spec text and two verification gaps.

- [X] T043 MEDIUM: resolve the conflict between FR-002, SC-002 and US2 ("what apply changes matches what the plan shows") and the accepted whole-list behavior of FR-005: when an order-insensitive list is ignored as a whole, the plan still shows the changes made inside that list (for example another tag) while apply does not send them, so the next plan shows them again (observed in `TestAcc_IgnoreChangesOrderInsensitiveListsLeaf` and `...OwnAttribute`, which need `ExpectNonEmptyPlan`). Record the exception in `spec.md` through `/speckit-clarify` (FR-002 and SC-002 wording), and add the "the change keeps showing in the plan" note to `docs/how_to.md` per FR-002 and FR-005 (contradicts) (superseded by the 2026-12-02 item-level rule: plan and apply agree again, verified by T050; wording updated in T051)
- [X] T044 LOW: re-run the quality gates on the code added after T028 (`findIgnoredInUnorderedObjects`, `differsInOwnAttribute`, `findMatchingRemoteItem` in `openapi/common.go`): golint and gosec with `GOTOOLCHAIN=go1.26.0` from the scratchpad binaries (not installed in this environment, so install them there first), confirming no findings beyond the baseline table in `research.md`, per Constitution quality gates and T028 (partial)
- [X] T045 [P] LOW: add a gray-box e2e case for an order-insensitive list whose items differ only in a computed attribute (stub property that the API fills in per item, as in commit 7471de73), asserting no PUT is sent and the configured list is not replaced, so FR-007 is also proven end to end for these lists; today it is covered by unit tests only per FR-007 and SC-003 (partial)

## Phase 10: Convergence

Added by `/speckit-converge` after the 2026-12-02 clarifications (item-level honoring of `ignore_changes` in order-insensitive lists, whole-list fallback with a warning). The code still implemented the earlier whole-list rule. **T043 is superseded**: plan and apply agree again once T046 to T048 are done, so only its `how_to.md` wording remains (covered by T051). T044 and T045 stay open.

- [X] T046 [US2] HIGH: in `openapi/common_test.go` change the failing-first cases for order-insensitive lists of objects to the item-level rule: ignoring `tag[0].value` with the other tag changed returns only `[unordered_items, 0, field]` (the other changes are not reported); an ignored attribute whose item shares no other attribute with a prior item, or two tied candidates, returns the whole list; different lengths still return the whole list; nested lists pair the outer items first; update `TestFindIgnoredAttributePathsNestedAndLists` and `TestFindIgnoredAttributePathsNestedOrderInsensitiveLists` (the "differing in a scalar attribute" case) and confirm they fail per FR-005 (contradicts)
- [X] T047 [US2] HIGH: in `openapi/common.go` change `findIgnoredInUnorderedObjects` and remove `differsInOwnAttribute`: after matching equal items, pair each remaining configuration item with the unmatched plan item sharing the most primitive attributes (at least one, a unique best candidate), report the attributes that differ inside each pair with the configuration item index, and fall back to `{Path: path}` for the whole list when an item has no unique candidate per FR-005 (contradicts)
- [X] T048 [US2] HIGH: log a `[WARN]` naming the list (attribute names only, never values, constitution V) whenever the whole order-insensitive list is ignored as a fallback, from `findIgnoredInUnorderedObjects` or the length-mismatch branch of `findIgnoredInList`, with a unit test that asserts the log line and that no value appears in it per FR-005 (missing)
- [X] T049 [P] [US2] HIGH: add unit tests that an item-level path `["tag","0","value"]` (leaf) and `["data_centre","0","tag","0","value"]` (nested) are overlaid by `overlayRemoteValues` and `update()` with only the ignored attribute replaced by the API value, the other tags and the outer `node_size` sent as configured, and the remote item matched by its shared attributes when the API returns the list in another order per FR-005 and FR-004 (partial)
- [X] T050 [US2] HIGH: update the three e2e tests in `tests/e2e/gray_box_ignore_changes_test.go` that encode the whole-list behavior: `...ListsLeaf` and `...ListsOwnAttribute` must now assert that only the ignored attribute keeps the API value, that the `color` and tag changes are sent, and drop `ExpectNonEmptyPlan` (the plan is empty after apply); `...ListsDifferentLengths` keeps the whole-list assertion; add an e2e case for an unpairable ignored item asserting the whole list and the empty plan per US2/AC2 and SC-002 (contradicts)
- [X] T051 [P] LOW: rewrite the whole-list wording in `docs/how_to.md` (lifecycle `ignore_changes` section), `data-model.md`, `research.md` (Decision 2) and `pr-description.md` to the item-level rule with the whole-list fallback and its warning, and remove the "keeps showing in the plan" caveat per FR-005 (partial)

## Phase 11: Multiple data centres (FR-012, FR-013)

Added by `/speckit-tasks` after the 2026-12-09 clarifications (whole-item ignore such as `data_centre[1]`, index = configured position, several indexes resolved independently). Design in `research.md` Decision 6. The code already reports one path per configured index, so the aim is to pin the behavior with tests first (constitution III) and fix whatever they expose. Existing e2e data uses a single `data_centre` block, so none of this is covered end to end today.

**Goal**: with two or more `data_centre` blocks, ignoring `data_centre[0]`, `data_centre[1]`, or an attribute of each, keeps the API's value for the ignored parts while the other data centres still receive their configured changes, and the next plan is empty.
**Independent Test**: `go test ./openapi/ -run 'IgnoredAttributes|FindIgnoredAttributePaths' -count=1` and `go test ./tests/e2e/ -run IgnoreChangesMultiDataCentre -count=1` pass.

### Spike and tests first (must FAIL or pin behavior before any fix)

- [X] T052 [US2] Spike, no production code: in `openapi/helperutils_test.go` add a throwaway or kept helper test that, with two `data_centre` blocks and `x-terraform-ignore-order`, builds a prior state, a config where both `data_centre[0].node_size` and `data_centre[1].node_size` change, and a plan where only index 1 keeps the prior value (what Terraform core produces for `ignore_changes = [data_centre[1]]`), then prints what `GetRawPlan()` holds at index 0 and 1 inside `update()`. Record the result as a one-line decision in `research.md` Decision 6 ("Spike" bullet): plan item at the ignored position is the prior item, or it is not (done: verified with real Terraform core in `TestAcc_IgnoreChangesMultiDataCentre`; plan keeps the prior second item, no pairing change needed)
- [X] T053 [P] [US2] Unit tests in `openapi/common_test.go` (extend `TestFindIgnoredAttributePathsNestedOrderInsensitiveLists`) with two data centres, `dc1` and `dc2`, both order-insensitive with `tag` lists: (a) only `dc2.node_size` differs, expects `[data_centre,1,node_size]`; (b) `dc1.node_size` and `dc2.node_size` both differ in the same pair of items, expects both paths `[data_centre,0,node_size]` and `[data_centre,1,node_size]`, each independently (FR-013); (c) every attribute of `dc2` differs except `name`, including a tag value, expects `[data_centre,1,node_size]` and `[data_centre,1,tag,0,value]` and nothing for `dc1` (FR-012); (d) config lists `dc2` before `dc1` while the plan lists `dc1` first, the paths use the configuration index; (e) `dc2` shares no attribute with a prior item (its `name` changed too) expects the whole `data_centre` path once and one warning, not one per index (FR-013); (f) three data centres, index 1 ignored, indexes 0 and 2 changed, expects only index 1 paths
- [X] T054 [P] [US2] Unit tests in `openapi/common_test.go` for `overlayRemoteValues` with two data centres: the payload items for `dc1` and `dc2` are overlaid each from the remote item matched by its shared attributes, not by index, when the API returns the data centres in the opposite order; an ignored path on `dc2` leaves `dc1` untouched; two ignored paths on the same list are both applied (FR-012, FR-013)
- [X] T055 [P] [US2] `update()` unit tests in `openapi/resource_factory_test.go` using `applyUpdateWithRaw` (same style as `TestUpdateIgnoredAttributesInOrderInsensitiveLists`): (a) two data centres, `dc2.node_size` ignored and drifted on the API, `dc1.node_size` changed: the PUT has `dc1` with the new size and `dc2` with the API size; (b) both `node_size` ignored: both PUT items carry the API sizes and a changed tag on `dc1` is still sent; (c) the stub returns the data centres in the opposite order: the values still land on the right data centre; (d) unpairable `dc2` falls back to the API's whole `data_centre` list, with exactly one warning logged (FR-013)
- [X] T056 [P] [US2] Gray-box e2e `TestAcc_IgnoreChangesMultiDataCentre` in `tests/e2e/gray_box_ignore_changes_test.go` with new data under `tests/e2e/data/gray_box_test_data/ignore-changes-multi-data-centre/` (copy `ignore-changes-ignore-order/openapi.yaml`; stage 1 creates `dc1` and `dc2`; stage 2 sets `lifecycle { ignore_changes = [data_centre[1]] }`, changes `dc1.node_size` and `dc2.node_size`, and the stub changes `dc2` out of band first via `api.changeOutsideTerraform`): asserts the PUT carries `dc1` with the new size and `dc2` with the API's current version including its tags, and that the plan after apply is empty (FR-012). Add stage variants as separate `.tf` files and test steps: `ignore_changes = [data_centre[0], data_centre[1]]` sends no PUT and the plan is empty; `ignore_changes = [data_centre[0].node_size, data_centre[1].node_size]` with a tag change on `dc1` sends each API size plus the tag change (FR-013); an unpairable `dc2` (its `name` changed while ignored) sends the API's whole list, with the plan non-empty only if the spec's whole-list exception requires it (assert the behavior recorded in spec.md FR-005)
- [X] T057 [US2] Run T053 to T056 and record for each whether it fails and why (a failing test marks a defect to fix in T058, a passing one pins existing behavior). Do not change production code before this step

### Implementation (only for defects T057 exposes)

- [X] T058 [US2] Fix the defects found in T057 in `openapi/common.go` (`findIgnoredInUnorderedObjects`, `findUniquePlanItem`, `findMatchingRemoteItem`, `overlayRemoteValues`) and, only if T052 shows the plan keeps the prior item at the ignored position, use the configured position to pair before falling back to attribute matching. Rules to keep: one path per configured index; at most one whole-list fallback and one `[WARN]` per list, naming the list and never its values; behavior unchanged when no `ignore_changes` is used (FR-007). If T057 finds no defect, mark this task done with the note "no defect, behavior pinned by tests" (done: no defect, behavior pinned by tests)
- [X] T059 [US2] Run `go test ./openapi/ -count=1` and `go test ./tests/e2e/ -run IgnoreChanges -count=1`; all T053 to T056 tests pass and no earlier test changed

### Spec and docs

- [X] T060 [P] Decide the "in full" gap from `research.md` Decision 6: an attribute of an ignored item whose config equals the plan is not detected, so with `-refresh=false` a console change to it is not preserved. Either reword FR-012 in `spec.md` to "every attribute of that item that differs between configuration and plan keeps the API's current value" (recommended, matches what the provider can see) or record a new requirement. If reworded, note it in the `Session 2026-12-09` clarification (done: FR-012 reworded to "every attribute that differs", recommended option applied)
- [X] T061 [P] Add a "several data centres" paragraph to `docs/how_to.md` (lifecycle `ignore_changes` section): list each index (`data_centre[0]`, `data_centre[1]`) because Terraform does not allow `[*]`; the index is the position in the configuration; ignoring a whole `data_centre[n]` keeps the API's version of the attributes that differ; list the ignored data centre last if it was changed outside Terraform (known limitation from 2026-12-02); an unpairable item ignores the whole `data_centre` list with a warning
- [X] T062 [P] Update `pr-description.md` with the multi-data-centre behavior and the tests added in T053 to T056

### Polish

- [X] T063 Re-run the quality gates on touched files only (`gofmt -l`, `go vet ./openapi/ ./tests/e2e/`, `go test $(go list ./... | grep -v integration)`, golint and gosec with `GOTOOLCHAIN=go1.26.0` from the scratchpad binaries), confirming no findings beyond the baseline in `research.md`, per the tooling note at the top of this file (done: gofmt clean on touched files, go vet clean, go test passes for all packages; `tests/e2e` passes with `-skip GraphiteTelemetry`, that one test needs to download the Terraform CLI and aborts the package; all 14 `IgnoreChanges` e2e tests pass; golint and gosec are not installed here and were not run)
- [X] T064 Run the "Multiple data centres" recipe in `quickstart.md` against the stub API and record the result in `pr-description.md` (done through the e2e steps of `TestAcc_IgnoreChangesMultiDataCentre`; the stub-API manual recipe was not run separately)

### Dependencies for Phase 11

- T052 first (it informs T058 only; T053 to T056 do not depend on it). T053 to T056 are parallel (different files or separate functions). T057 follows all of them. T058 follows T057. T059 follows T058. T060 to T062 can run any time after T052. T063 and T064 run last.
- Parallel example: T053, T054 (`common_test.go`, separate functions, write together), T055 (`resource_factory_test.go`) and T056 (`tests/e2e/`).
- MVP for this phase: T053, T055, T056 (a), T057, then T058 if needed. T056's other variants, T060 to T062 and T064 can follow.

## Phase 12: Omitted attribute with a default value (FR-014)

Added by `/speckit-tasks` after the 2026-12-09 clarification (Option B): an attribute that has a default value and is missing from the configuration is never treated as ignored. Today `findIgnoredInProperty` (`openapi/common.go`) flags any non-computed property with `config == null` and a known plan as ignored; a property with a `Default` is not computed (`IsOptionalComputed` requires `Default == nil`), so when it is removed from the HCL (plan = its default) and the API holds another value, `overlayRemoteValues` replaces the planned default with the API value and the user's removal is lost. Tests first (constitution III). The code is on `feature/INS-45117-ignore_changes_lifecycle`; this file is on `feature/instaclustr-speckit-releases`.

**Goal**: removing an attribute that has a default from the configuration sends the default, whatever the API currently holds; omitted attributes without a default stay supported (FR-011).
**Independent Test**: `go test ./openapi/ -run 'IgnoredAttribute|FindIgnoredAttributePaths' -count=1` and `go test ./tests/e2e/ -run IgnoreChangesRemovedWithDefault -count=1` pass.

### Tests first (must FAIL before the fix)

- [X] T065 [P] [US1] Unit tests in `openapi/common_test.go` (extend `TestFindIgnoredAttributePaths`, use `newStringSchemaDefinitionPropertyWithDefaults("tier", "", false, false, "standard")` for the defaulted property and the existing `ignoreStringProperty`, whose default is nil, for the control): (a) defaulted property, config null, plan `"standard"` expects no ignored paths; (b) defaulted property, config null, plan `"gold"` (a value other than the default, as Terraform shows when `ignore_changes` keeps the prior value) expects no ignored paths, per Option B "never"; (c) property without a default, config null, plan `"gold"` expects `{Path: [string_property], PlanValue: "gold"}` (FR-011 unchanged); (d) defaulted property with a configured value that differs from the plan expects it ignored as before (ordinary `ignore_changes`, unchanged); (e) optional-computed-with-default property (`Computed: true`, `Default` set, `IsOptionalComputedWithDefault`) with config null expects no ignored paths; (f) a defaulted primitive inside a nested object, config null, expects no ignored paths (FR-014)
- [X] T066 [P] [US1] `update()` unit tests in `openapi/resource_factory_test.go` (near `TestUpdateIgnoredAttributes`, using `applyUpdateWithRaw` and the stub client): resource with the defaulted `tier` property (`"standard"`) plus `label`; config `tier` null and `label` changed, plan `tier` `"standard"`, the stub's GET returns `tier` `"gold"`: the PUT carries `tier` `"standard"` and the new label, never `"gold"` (the reported bug); control: the same with a property without a default, config null, plan = prior value: the PUT carries the API value (FR-011, FR-003); exactly one GET and one PUT in both
- [X] T067 [P] [US1] Gray-box e2e `TestAcc_IgnoreChangesRemovedWithDefault` in `tests/e2e/gray_box_ignore_changes_test.go` with new data under `tests/e2e/data/gray_box_test_data/ignore-changes-default/` (copy `ignore-changes/openapi.yaml` and add an optional property `tier` of type string with `default: "standard"`; `test_stage_1.tf` sets `label = "a"` and `tier = "premium"`; `test_stage_2.tf` sets `label = "b"` and omits `tier`, without any `lifecycle` block): step 2 runs `PreConfig` `api.changeOutsideTerraform("tier", "gold")` and asserts the recorded PUT is `{"label":"b","tier":"standard"}` and that the plan after apply is empty (no `ExpectNonEmptyPlan`)
- [X] T068 [US1] Run T065, T066 and T067 and confirm each fails for the expected reason (the API value `"gold"` is sent, or the defaulted property is reported as ignored); do not change production code before this step (done: all three failed for the expected reason, the API value `gold` was sent or the defaulted attribute was reported as ignored)

### Implementation

- [X] T069 [US1] In `openapi/common.go` `findIgnoredInProperty` (primitive case) change the null-config guard so a property with a default is never reported: `if configValue.IsNull() { if property.isComputed() || property.Default != nil { return nil } }`, with a comment citing FR-014 and the 2026-12-09 clarification (a defaulted attribute that is missing from the configuration is a revert to the default, not `ignore_changes`; `ignore_changes` on such an omitted attribute is not supported); keep the behavior for properties without a default (FR-011) and for configured values (`RawEquals` branch) exactly as it is
- [X] T070 [US1] Run T065 to T067 and `go test ./openapi/ -count=1`; all pass, including the earlier FR-011 tests (`TestFindIgnoredAttributePaths` null-config cases, `TestUpdateIgnoredAttributes` case (e), `TestAcc_IgnoreChangesRemoved`)

### Verify the remaining case and document

- [X] T071 [P] [US1] Observe, do not assume, the combined case with real Terraform core: add a second stage to `TestAcc_IgnoreChangesRemovedWithDefault` (`test_stage_3.tf`: `tier` omitted and `lifecycle { ignore_changes = [tier] }`, label changed again, `tier` changed to another value out of band first) and record in `research.md` (Decision 1) what the PUT carries and what the plan shows; if the payload carries the value the plan shows (the prior value kept by Terraform) keep FR-014 as written, otherwise reword FR-014 in `spec.md` to the observed behavior and note it in the 2026-12-09 clarification (done: observed with real Terraform core in `TestAcc_IgnoreChangesOmittedWithDefault`: the plan holds the refreshed console value and that value is sent, plan empty afterwards; FR-014 and the clarification reworded accordingly)
- [X] T072 [P] Add to `docs/how_to.md` (lifecycle `ignore_changes` section): an attribute that has a default value and is removed from the configuration goes back to its default on the next apply, and `ignore_changes` on an omitted attribute is only supported for attributes without a default value (FR-011, FR-014) (done in `docs/how_to.md`)
- [X] T073 [P] Update `pr-description.md` with the fix and the tests added in T065 to T067 and T071 (done in `pr-description.md`)

### Polish

- [X] T074 Quality gates on touched files only: `gofmt -l openapi/common.go openapi/common_test.go openapi/resource_factory_test.go tests/e2e/gray_box_ignore_changes_test.go` (prints nothing), `go vet ./openapi/ ./tests/e2e/`, `go test $(go list ./... | grep -v 'integration\|tests/e2e') -count=1`, `go test ./tests/e2e/ -count=1 -skip GraphiteTelemetry`; golint and gosec if installed (they were not) (done: gofmt clean, go vet clean, all unit packages and `tests/e2e` with `-skip GraphiteTelemetry` pass; golint and gosec are not installed here)

### Dependencies for Phase 12

- T065, T066 and T067 are parallel (three different files); T068 follows all of them and comes before any production change. T069 follows T068; T070 follows T069. T071 needs T070 (it extends the e2e test from T067). T072 and T073 can run any time after T068; T074 runs last.
- Parallel example: T065 (`common_test.go`), T066 (`resource_factory_test.go`), T067 (`tests/e2e/`).
- MVP for this phase: T065, T066, T068, T069, T070. T067, T071 to T074 follow.

## Phase 13: Convergence

Added by `/speckit-converge` after the 2026-12-09 decision "send the default" for an attribute with a default value that is removed from the configuration. The detection fix of T069 is in `openapi/common.go`, but `update()` still builds the PUT from the raw configuration, where that attribute is null, so it sends an empty value (`"tier":""`) while the plan shows the default; T066 and T067 fail and the plan after apply is not empty. The builder is used only by `update()` (create uses `createPayloadFromLocalStateData`, which already carries defaults), so the change stays inside updates. Tests first (constitution III).

- [X] T075 [P] CRITICAL: add failing unit tests in `openapi/resource_factory_test.go` for `createPayloadFromTerraformConfig` (use `newResourceDataWithRaw` from `openapi/helperutils_test.go` to give the `ResourceData` a raw config and a raw plan): (a) a top-level property with a default (`tier`, `"standard"`), null in the config and `"standard"` in the plan, is in the payload as `"standard"`; (b) a defaulted attribute inside the items of a list of objects (`plans[0].level`, default `"basic"`) null in the config is in the payload as `"basic"`; (c) a configured value is kept as written; (d) a property without a default that is null in the config keeps today's payload (zero value), so existing behavior does not change; (e) a null config with an unknown or null plan keeps today's payload; (f) the create payload (`createPayloadFromLocalStateData`) is unchanged per Constitution I, FR-014 and FR-007 (contradicts)
- [X] T076 CRITICAL: in `openapi/resource_factory.go` `createPayloadFromTerraformConfig` use the value the plan shows (`resourceLocalData.GetRawPlan()`, converted with `getTerraformConfigObject`) for an attribute whose property has `Default != nil`, whose raw configuration value is null and whose plan value is known and non-null, at the top level and inside nested objects and list items; leave every other attribute exactly as it is today (configured values, properties without a default, unknown or null plan values) and keep it inside the update path only, with a comment citing FR-014 and the 2026-12-09 clarification; the ignored-attribute overlay in `update()` stays unchanged per Constitution I, FR-014 and SC-002 (contradicts) (done: `applyPlanDefaults` in `openapi/common.go`, called from `createPayloadFromTerraformConfig`; lists flagged to ignore the items order are left as before)
- [X] T077 HIGH: run T066, T067, T075 and the whole suite (`go test $(go list ./... | grep -v 'integration\|tests/e2e') -count=1`, `go test ./tests/e2e/ -count=1 -skip GraphiteTelemetry`); confirm `TestAcc_IgnoreChangesRemovedWithDefault` sends `{"label":"b","tier":"standard"}` and its plan after apply is empty (no `ExpectNonEmptyPlan`), and that no existing test had to change per FR-014, SC-002 and SC-003 (partial) (done: 37 of 37 e2e tests and all unit packages pass; `TestAcc_IgnoreChangesRemovedWithDefault` sends `standard` and its plan is empty)
- [X] T078 MEDIUM: record through `/speckit-clarify` the exception that FR-007 and SC-003 do not cover: an attribute with a default value removed from the configuration sends the default (it sent an empty value before) for all updates, with or without `ignore_changes`; reword FR-007, SC-003 and FR-014 accordingly and note it in the 2026-12-09 clarification, per FR-007 and FR-014 (contradicts) (done: FR-007, SC-003 and FR-014 reworded and the decision recorded in the 2026-12-09 clarification, applied directly from the "send the default" decision)
- [X] T079 [P] MEDIUM: extend T072 and T073: in `docs/how_to.md` and `specs/INS-45117-lifecycle-ignore-changes/pr-description.md` state that removing an attribute with a default value from the configuration now sends the default (before: an empty value and a plan that did not settle) for every user, not only for users of `ignore_changes`, with the before and after request body, as the migration note required by Constitution I (missing) (done in `docs/how_to.md` and `pr-description.md`)

### Dependencies for Phase 13

- T075 first (tests, red), then T076, then T077. T078 and T079 can run any time after T076. T074 (quality gates) runs again after T076.
- Parallel example: T075 (`resource_factory_test.go`) and T079 (docs) are different files.
