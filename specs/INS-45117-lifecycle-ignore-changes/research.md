# Research: INS-45117 lifecycle ignore_changes on Update

Revision 2 (2026-11-26): reworked for FR-010 (clarification: use the API's current value for ignored attributes, even with `-refresh=false`).

## Root cause (from code reading)

- `resourceFactory.update` (`openapi/resource_factory.go`) builds the PUT body with `createPayloadFromTerraformConfig`, which reads `data.GetRawConfig()`, i.e. the **user's HCL**, not the plan.
- Terraform core implements `lifecycle.ignore_changes` by substituting the **prior state** value into the **planned** value for ignored attributes. The plan hides the diff, and `data.Get()` / `data.GetRawPlan()` carry the prior value. `GetRawConfig()` is never altered, so it still holds the new HCL value.
- Result: apply sends the config value for ignored attributes, contradicting the plan; CMAPI rejects it, or a change made in the console is silently reverted.
- `checkImmutableFields` already performs a `GET` of the remote object just before the PUT, and compares it with plan/state values. An ignored immutable attribute therefore passes the guard, yet the PUT still carries the config value.
- `updateStateWithPayloadDataAndOptions` (`openapi/common.go`) also reads `GetRawConfig()`, but only as a hint for ordering and conversion; state is overwritten from the remote response. Out of scope unless tests show otherwise.

## Decision 1 (reworked): detect from plan vs config, take the value from the API

- **Detection**: an attribute is *ignored* when plan is known and non-null and plan != config (compared on `cty.Value` with `RawEquals`, before any conversion so null/unknown are not confused with zero values), and either config is known and non-null, or config is null and the attribute is not computed (FR-011, only for attributes without a default value: with a default value Terraform fills the plan with the default when the config is null, so null config with a non-null plan is not evidence of `ignore_changes`, FR-014). The resource schema is therefore an input to detection. Applied recursively to objects and lists. Output: a list of attribute paths (Terraform names, with list indexes).
- **Value**: for each ignored path, the PUT body carries the value the API currently holds, taken from the remote object read just before the update (FR-003, FR-010). Fallback when the remote object has no value at that path (for example write-only or sensitive properties the API never returns): use the plan value (prior state).
- **Rationale**: FR-010 says the sent value must be correct even when state is stale (`-refresh=false`). The plan value is the stale prior state in that case; only the live `GET` is current. Detection still works with stale state because plan (stale state) != config.
- **Alternatives considered**:
  - Use the plan value for ignored attributes (previous design): fails FR-010; with `-refresh=false` it could revert a console change.
  - Force a second `GET` just for this: unnecessary, `checkImmutableFields` already does one.
  - Switch the whole payload to remote or plan data: breaks FR-007 and the nested-computed behaviour fixed by commit 7471de73.

## Decision 1b: overlay on the payload, in API shape

- **Decision**: Build the payload exactly as today (config → `populatePayload`), then **overlay** remote values at the ignored paths. Paths are translated from Terraform names to API property names through the resource schema (`GetTerraformCompliantPropertyName`). The remote object is already in API shape (JSON-decoded), so no cty conversion of substituted values is needed.
- **Rationale**: Smallest change to existing code, zero effect when there are no ignored paths (FR-007), and avoids the null/unknown loss in `getTerraformConfigObject` because detection is done on cty values.
- **Alternatives considered**: Merge on cty then convert (earlier design, analysis U1): still right for detection, but cannot carry remote values since remote is not a cty value.

## Decision 2: lists and nested objects

- **Decision**: Objects are compared per key. Lists of objects are compared per index when plan and config lengths match; the overlay then takes the remote element at the same index. If lengths differ, or the list property sets `x-terraform-ignore-order`, the **whole list** is treated as ignored and replaced by the remote list (order of the API's own list is authoritative). For an `x-terraform-ignore-order` list of objects of the same length, items are matched by content (a reorder is no difference, computed attributes never count) and each remaining configuration item is paired with the prior item sharing the most primitive attributes; only the attributes that differ inside a pair are ignored, and the whole list is the fallback, with a warning, when an item has no unique candidate (clarifications 2026-12-01 and 2026-12-02).
- **Rationale**: Terraform allows ignoring a whole attribute or an indexed element. Remote lists may be ordered differently from config, so per-index overlay is only safe when sizes match and order is not ignorable.
- **Alternatives considered**: Whole-top-level-attribute substitution only. Rejected: it would drop legitimate sibling changes in the same object (FR-004/FR-005).

## Decision 3: restructure `update()` to read the remote object once

- **Decision**: In `update()`, call `readRemote` once, before building the payload. Pass the remote object to both the immutable-field check and the overlay. Keep the existing `checkImmutableFields(data, client, parentIDs...)` signature (existing tests call it) as a thin wrapper that reads remote and delegates to a new function that accepts the remote object.
- **Rationale**: No extra API call, and the same snapshot is used for the guard and the overlay.
- **Alternatives considered**: Read again inside payload creation: doubles GETs and risks the two reads disagreeing.

## Decision 4: immutable-field guard

- **Decision**: No change to the guard's comparison (remote vs plan/state values). An ignored immutable attribute passes the guard (plan equals remote after refresh, or equals stale state), and the overlay then guarantees the PUT sends the remote value, so the immutable attribute is not changed. Test case added (edge case in spec). With `-refresh=false` and a stale state, the guard may report a mismatch for an ignored immutable attribute; see Open point.

## Decision 5: nothing left to change

- **Decision**: Terraform core does not call Update when the plan has no diff, which satisfies FR-006 when everything is ignored. Add a test covering "only ignored attributes differ".

## Open point (not blocking)

With `-refresh=false`, a stale state can make an ignored immutable attribute differ from the remote value at the guard. Resolution in the design: the guard skips properties detected as ignored. This needs the ignored-path list to be computed before the guard, so detection runs first in `update()`. Recorded as a task.

## Quality-gate baseline (recorded 2026-11-26, before any code change)

Run from the scratchpad with Go 1.26.0 (`go vet`, `golint -set_exit_status`, latest `gosec`, which is newer than the Makefile's pinned v2.3.0, so extra rules apply). `go vet` and `golint` are clean. `gosec` reports these pre-existing findings; after the change there must be no others:

| Scope | Location | Rule |
|---|---|---|
| `openapi/...` | `openapi/openapi_v2_security.go:8` | G101 potential hardcoded credentials (constant name) |
| `openapi/...` | `openapi/plugin_config.go:98` | G706 log injection (`log.Printf`) |
| `tests/...` | `main.go:72` (reported twice) | G706 log injection (`log.Println`) |

## Unknowns resolved

No NEEDS CLARIFICATION items remain. Risk to verify with the gray-box e2e test: that Terraform core with SDK v2.16.0 exposes the prior value in `GetRawPlan` during Update for ignored attributes.

## Decision 6 (2026-12-09): several data centres and whole-item ignore (FR-012, FR-013)

- **Constraint found**: Terraform never passes the `ignore_changes` list to the provider. Ignored attributes are only inferred from config differing from the known plan (Decision 1). So "ignore `data_centre[1]`" is not visible as such; it shows up as the attributes of that item whose config value differs from the plan.
- **Decision**: no new detection mechanism. A whole ignored item is the paired item (Decision 2) in which every attribute that differs between config and plan, recursively including its nested lists (tags), takes the API's current value. Items not involved keep their configured values, so `data_centre[0]` can change in the same apply (FR-012).
- **Index meaning**: `data_centre[n]` is the configured position. Pairing uses the item's unchanged primitive attributes (for example `name`), as for attributes (clarification 2026-12-09, Q2). Each listed index is resolved independently, and an unpairable item triggers the existing whole-list fallback once, with one warning (FR-013). The code already reports one path per configured index, so the expected change is tests plus fixes for any defect they expose, not new machinery.
- **Spike (first task)**: with two data centres, check what `GetRawPlan()` holds at index 1 when only `data_centre[1]` is ignored. If core keeps the prior item at that position, pairing can use the position directly and only fall back to attribute matching otherwise; if not, the attribute pairing stays as designed. The result decides whether the pairing logic changes.
- **Spike result (T052, 2026-12-09)**: verified end to end with real Terraform core in `TestAcc_IgnoreChangesMultiDataCentre`: with `ignore_changes = [data_centre[1]]` the plan keeps the prior second item, and the existing attribute pairing already sends the API's values for it while `data_centre[0]` is updated. No change to the pairing logic is needed (no positional pairing added).
- **Console-added data centre (2026-12-09)**: a data centre that exists only in the console (not in the configuration) is NOT protected by `ignore_changes = [data_centre[1]]`: the update is sent without it and it is removed; `ignore_changes = [data_centre]` (the whole list) keeps it. Not covered by FR-012/FR-013; would need a new requirement.
- **Known gap**: an attribute of an ignored item whose config equals the plan is not detected as ignored (nothing differs), so with `-refresh=false` a console change to such an attribute is not preserved. It is sent as configured, the same as for any non-ignored attribute. FR-012 says "in full" for the item; this limit must be accepted or the spec reworded (see the report).
- **Alternatives considered**: reading the lifecycle block from the configuration (not exposed by SDK v2.16.0); ignoring the whole `data_centre` list whenever any index is ignored (rejected in clarification, FR-013).

## Decision 7 (2026-12-09): attributes with a default value that are removed from the configuration (FR-014)

- **Facts verified**: on the fork base (`44554369`, no `ignore_changes` code) removing such an attribute made the update send an empty value (`"tier":""`) because the payload is built from the raw configuration, where the attribute is null, and the plan did not settle ("After applying this test step, the plan was not empty"). The first `ignore_changes` implementation made it worse by treating `config == null` + plan as ignored, so the API value (`gold`) overwrote the default.
- **Decision**: (1) detection: `findIgnoredInProperty` never reports an attribute that has a `Default` when the configuration is null; (2) payload: `createPayloadFromTerraformConfig` (update path only) takes the plan value for such attributes (`applyPlanDefaults` in `openapi/common.go`), at the top level, in nested objects and in the items of lists that keep their position; lists flagged `x-terraform-ignore-order` are left as before because their items cannot be paired by position.
- **Observed with real Terraform core (T071)**: with `ignore_changes = [tier]` and `tier` omitted, the plan holds the refreshed console value (`gold`) and that value is sent; the plan after apply is empty. With `-refresh=false` the stored value would be sent instead.
- **Alternatives considered**: keeping the detection fix only (leaves the empty value and the stuck plan); sending the API value (the reported bug).

## Decision 8 (2026-12-10): attributes computed by the API that are omitted from the configuration (FR-015)

- **Facts**: `x-terraform-computed` makes an attribute optional computed. `findIgnoredInProperty` returns nothing for a null configuration on a computed attribute (FR-011 excluded them on purpose), and `populatePayload` writes the zero value of the type for every null attribute (`false`, `0`, `""`). So a cluster whose `tieredStorage` or `tagManagementEnabled` is `true` receives `false` when the customer omits them, with or without `ignore_changes`, and CMAPI rejects the update (the DoorDash case). Terraform plans the prior state value for an omitted computed attribute whether or not it is named in `ignore_changes`, so the two cases cannot be told apart.
- **Decision**: for every optional computed attribute (no default) that is null in the configuration and has a known, non-null plan value, the update sends the API's current value from the remote object read just before the update (the same GET as the immutable check), falling back to the plan value when the API returned none. It reuses the overlay of ignored attributes; no use of the `ignore_changes` list is needed.
- **Alternatives considered**: send the plan value (stored value): loses a console change with `-refresh=false`; leave the attribute out of the request: relies on CMAPI treating a missing field as unchanged, which was not verified; detect only attributes named in `ignore_changes`: not possible, the provider does not receive that list.

- **Implementation finding (2026-12-10)**: the first version also walked the items of lists. `TestUpdateIgnoredAttributesNestedComputedRegression` and the e2e `TestAcc_ArrayBasedComputedPropertiesUpdateCorrectly` (both protecting commit `7471de73`) failed: a new list item received the computed value of another remote item. FR-015 therefore stops at the top level and nested objects (`findOmittedComputedAttributes` in `openapi/common.go`); computed attributes inside list items keep their previous behavior.

## Quality gates run on the final code (2026-12-10, T092)

`golint` and `gosec` (latest, installed into the scratchpad with Go 1.26.0) run on `feature/INS-45117-ignore_changes_lifecycle` at `c5df28f8`:

| Check | Result |
|---|---|
| `golint -set_exit_status ./openapi/...` | clean |
| `gosec ./openapi/...` | 2 findings, both in the baseline table above: `openapi/openapi_v2_security.go:8` (G101) and `openapi/plugin_config.go:98` (G706) |
| `gosec ./tests/...` and `.` | `main.go:72` (G706), the baseline finding (reported twice by `./tests/...`, once by `.`); `main.go` is unchanged since the fork base |

No new finding in the files added or changed by this feature, so nothing was fixed.

## Decision 9 (2026-12-10): ignored attributes that the API does not hold (FR-016)

- **Facts verified** with real Terraform on commit `c5df28f8` (throwaway probe, not kept): with `description = "foo"` and `ignore_changes = [description]`, an API value cleared to null made the PUT carry `description: foo`; an empty string in the API made it carry `""` (correct); a nested `settings` object cleared in the API with `ignore_changes = [settings]` made the PUT carry the configured object. Terraform core keeps the prior state value in the plan for an ignored attribute, and that value is null here; `findIgnoredInProperty` returned nothing for a null plan and `findIgnoredInObjectBlock` for a plan without the object, so the payload built from the raw configuration went out unchanged.
- **Decision (Option A)**: detect these cases as ignored (a null plan with a known, non-null configuration; a plan without the nested object while the configuration has it) and leave the attribute out of the request, instead of sending the configured value, null or an empty value. Detection refines Decision 1 (the plan no longer has to be non-null). Write-only and sensitive properties, which the API never returns, keep the existing fallback to the plan value, otherwise they would be dropped on every update.
- **Alternatives considered**: send null (CMAPI may reject null for some fields); send the empty value of the type (the same kind of zero value CMAPI rejected for `tieredStorage` and `tagManagementEnabled`).
- **Open risk**: that CMAPI treats a missing field as unchanged is not verified (recorded in the spec Assumptions).
- **Correction found while implementing (T097)**: a value cleared in the console after the provider stored it does not reach the plan as null: the refresh keeps the stored value (the provider does not record a cleared remote value), so plan and configuration are equal and nothing is detectable. The reported case that is detectable, and fixed, is an attribute that the API never held (null in the prior state), for example a new attribute added to the configuration together with `ignore_changes`, and a nested object that is not there. The first probe (value created, then cleared) was therefore not representative; the e2e test now creates the resource without the attribute.
- **Implementation (2026-12-10)**: `findIgnoredInProperty` no longer returns early on a null plan for primitives and for nested objects (a null plan with a known, non-null configuration is reported with a nil `PlanValue`); `findIgnoredInObjectBlock` reports the whole object when the plan has none and the configuration has one; `overlayRemoteValue` leaves the key out when the remote object holds no value, and keeps the plan value in three cases: sensitive or write-only properties, an object that is not in the remote object at all (nothing is known, so the previous behavior stays: the plan value, or the payload as it is), and the omitted computed attributes of FR-015 (`overlayRemoteValuesKeepingPlan`). Lists keep their result.
- **Existing weakness seen, not changed**: `validateImmutableProperty` (`openapi/resource_factory.go`, `TypeObject` case) converts the local value of an optional nested object property to a map without a check and panics when the object was never set in the state; the e2e stub for FR-016 therefore keeps the nested object and the primitive in separate swagger files. Out of scope here.

## Backward compatibility verification (2026-12-11, code at `451caf7f` against the fork base `44554369`)

Method: compare the code and tests with the base, run the whole existing suite, instrument a scratch copy to log every activation of the new logic, and run the e2e tests on the older toolchains the fork's CI uses (`.travis.yml`: Go 1.17.x, Terraform 0.13.6).

| Question | Result |
|---|---|
| Was any pre-existing test changed to make it pass? | No: 0 lines removed from any test file; the 419 test functions of the base are unchanged and pass (467 now) |
| Were existing production functions changed? | No: only additions (`common.go` +492 lines, no deletions), plus 1 line replaced in `resource_factory.go` (`checkImmutableFields(...)` became the variant that takes the remote object read once; still one GET before the PUT) and a debug line in `provider.go` |
| New exported API, signature changes, new dependencies, schema or state changes? | None: no exported identifier added, `go.mod` and `go.sum` unchanged, no schema code touched, no `DiffSuppressFunc` or `CustomizeDiff` in the provider |
| Does the new logic run for flows that do not use `ignore_changes`? | Not in any base test: the instrumented run of the unit and e2e suites activated it in 26 tests, 25 of them new `ignore_changes` tests and 1 my helper test; none of the fork's existing tests |
| Behavior changes for users who do not use `ignore_changes` | Only the two documented ones: FR-014 (an attribute with a default removed from the configuration sends its default instead of an empty value) and FR-015 (an attribute computed by the API that is omitted sends the API's current value instead of `false`, `0` or an empty value, top level and nested objects only); the key set of the request is unchanged, only values differ. The debug line `OpenAPI provider engine: version=...` is written at debug level only |
| `ignore_changes` e2e tests on Terraform 0.13.6 (the CI version; amd64 build run under Rosetta, SHA-256 checked against HashiCorp's `SHA256SUMS`) | 18 of 18 pass (the suite was developed on Terraform 1.12.2) |
| Go 1.17.13 (the CI version) | Production code builds. **The `openapi` test package did not compile**: `TestEngineVersionLogLineDoesNotLeakBuildSettings` (`openapi/engine_version_test.go:15`) uses `debug.BuildInfo.Settings` and `debug.BuildSetting`, added in Go 1.18. With that field removed the whole unit suite passes on Go 1.17.13 and `tests/e2e` compiles |

Not verified: the full existing e2e suite on Terraform 0.13.6 (only the `ignore_changes` tests were run there; the base-era tests do not touch the new logic), a real CMAPI, and the open question T103 (omitted computed attribute that the API holds as null).

## Decision 10 (2026-12-11): computed lists that are omitted from the configuration (FR-017)

- **Facts verified**: in the real spec (`https://api.instaclustr.com/cluster-management/v2/swagger-for-terraform.yaml`) 131 properties are arrays with `maxItems: 1` marked `x-terraform-computed` (`tieredStorage`, `twoFactorDelete`, `clientTelemetry`, the provider settings of data centres, and others). `createPayloadFromTerraformConfig` builds the request from the raw configuration, where an omitted list is an empty list, and `populatePayload` (byte-identical to the fork base `44554369`) writes `input[name] = []interface{}{}` for it, so the request carries `[]`. A probe with a stub (`twoFactorDelete` updatable and `clientTelemetry` force-new, both omitted, the API holding a value for each) confirmed the PUT carried `[]` for both. This is existing behavior for every update, with or without `ignore_changes`; whether CMAPI accepts, ignores or acts on `[]` per attribute was not verified (`tieredStorage` is `x-insta-unchangeable` in the update schema).
- **Decision (Option A)**: for an omitted computed list the update sends the API's current list (same mechanism as FR-015, reusing the one GET), and leaves the key out when the API holds none (as FR-016). It cannot be limited to lists named in `ignore_changes`: the plan is identical in both cases and the provider does not receive the list.
- **Alternatives considered**: always leave the key out (relies on CMAPI treating a missing field as unchanged, only documented for `tagManagementEnabled`); keep `[]` (leaves the DoorDash `tieredStorage` case open).
- **Open point of this decision, settled by Decision 11**: computed attributes inside the items of a list (for example `tagManagementEnabled` inside `data_centre`).

## Decision 11 (2026-12-11): computed attributes inside the single item of a list with `maxItems` 1 (FR-015, FR-017)

- **Facts verified**: in `KafkaClusterV3` the property `dataCentres` (Terraform name `data_centre`) is an array with `minItems: 1` and `maxItems: 1`, and `KafkaDataCentreV3.tagManagementEnabled` is a computed boolean; its description says "If not specified, the current value will remain unchanged" and that tag management "cannot be disabled once enabled". A probe with a stub of that structure (config omitting `tag_management_enabled`, the API holding `true`) showed the PUT carrying `tagManagementEnabled: false` inside the data centre item, which CMAPI would reject. The first FR-015 version walked list items by position and broke `TestUpdateIgnoredAttributesNestedComputedRegression` and `TestAcc_ArrayBasedComputedPropertiesUpdateCorrectly` (commit `7471de73`: a new item took the computed value of another API item), so list items were excluded.
- **Decision (Option A)**: the rule also covers the single item of a list with `maxItems` 1 (there is only one configured item and one API item, so there is nothing to mix up); lists that can hold several items keep today's behavior.
- **Implementation note**: the provider does not keep `maxItems` for a property today (`openapi/openapi_spec_resource_schema_definition_property.go` only sets `MaxItems = 1` on the Terraform schema of object types), so the analyser must read `maxItems` from the OpenAPI property and store it, then `findOmittedComputedAttributes` and the payload overlay can walk into such lists. The `7471de73` tests must keep passing (their lists have no `maxItems`).
- **Alternatives considered**: pair the items of every list by position when the lengths match (risks the item mix-up of `7471de73`); keep list items excluded (leaves `tagManagementEnabled` of the DoorDash case open).

## Implementation of FR-017 and the single-item rule (2026-12-11)

- `createSchemaDefinitionProperty` keeps `maxItems` (`SpecSchemaDefinitionProperty.MaxItems`, `holdsAtMostOneItem()`); `findOmittedComputedInObject` reports an omitted computed list as a whole (nil plan value) and walks into the single item of a list with `maxItems` 1; the list case of `overlayRemoteValue` (mode of `overlayRemoteValuesKeepingPlan`) writes the API's list when it is not empty and otherwise deletes the key, and never writes a plan value for a list. `update()` needed no change: it already calls the overlay for the omitted computed attributes.
- Tests were first red with the symptoms of the probe: `[]` for `tieredStorage` and `twoFactorDelete`, `false` for `tagManagementEnabled`.
- Checks: unit and e2e suites pass (41 e2e tests), including the two `7471de73` tests; the `openapi` unit tests compile and pass on Go 1.17.13 after moving the build settings test (needs `debug.BuildInfo.Settings`, Go 1.18) to `engine_version_settings_test.go` behind a `go1.18` build tag; gofmt, go vet and golint clean, gosec at the baseline; `TestAcc_IgnoreChanges*` on Terraform 0.13.6: 19 of 19 pass (the amd64 build under Rosetta, SHA-256 checked), including the new test.
- Not verified: a real CMAPI (what it does with `[]` and with a missing `twoFactorDelete`), and the scalar case where the API holds null (T103).

## Coverage of the single-item rule in the real CMAPI document (2026-12-11, T123, T124)

- Of the 29 cluster definitions whose data centre list holds `tagManagementEnabled`, 17 declare `maxItems: 1` on `dataCentres`. Among the create definitions the single-item rule covers ClickHouse, OpenSearch (and Portal26), Kafka v2 and v3, Kafka diskless, Kafka Connect, MongoDB, MCP gateway, ZooKeeper and Couchbase; it does not cover Cassandra, Redis, Valkey, PostgreSQL (`maxItems` 2 or not declared) and Cadence (not declared), which can hold several data centres. The `Update` definitions of several types declare no limit, but the resource is built from the create definition.
- A computed list inside the single data centre item (`aws_settings`, `x-insta-unchangeable`) was probed first and then pinned by `TestUpdateOmittedComputedListInsideSingleItem` and the `awsSettings` case of `TestAcc_IgnoreChangesOmittedComputedList`; with the single-item walk disabled both fail, so they do test the rule.
- Open decision: whether to cover the five uncovered cluster types later (T125).

