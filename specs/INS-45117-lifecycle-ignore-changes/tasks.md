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
