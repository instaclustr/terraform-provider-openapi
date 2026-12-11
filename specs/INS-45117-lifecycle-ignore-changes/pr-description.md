## What problem does this Pull Request solve?

Jira (the issue tracker used for this fork): https://instaclustr.atlassian.net/browse/INS-45117 — Closes # (no GitHub issue)

Customers (DoorDash, updating Kafka clusters) use `lifecycle { ignore_changes = [...] }` to stop Terraform from managing
attributes that are also changed outside Terraform. The plan hides those attributes, but the update (PUT) was built from the
raw HCL configuration, so ignored attributes were sent anyway with the configured value:

- CMAPI rejected the update, blocking legitimate changes to other attributes, or
- a change made in the Instaclustr console was silently reverted.

### Change

- `resourceFactory.update` reads the remote object once, before building the payload, and shares it with the immutable-fields
  check (no extra API call).
- `findIgnoredAttributePaths` compares the raw config with the raw plan (as `cty.Value`s, so null/unknown are never mistaken for
  zero values) to detect ignored attributes: primitives, nested objects, lists of objects, lists of primitives,
  `ignore_changes = all`, and non-computed attributes omitted from the HCL.
- `overlayRemoteValues` sends the value the API currently holds for each ignored attribute, so console changes are preserved,
  also with `-refresh=false`. If the API returns nothing (write-only, sensitive) the plan value is used.
- The immutable-fields guard skips ignored attributes; `checkImmutableFields` keeps its signature.
- Lists flagged `x-terraform-ignore-order`: equal items are matched first (a reorder is no difference), then each remaining
  configured item is paired with the prior item sharing its unchanged attributes, so only the ignored attribute keeps the API
  value. An item that cannot be paired falls back to the whole list, with a `[WARN]` naming it (values are never logged).
- No behaviour change when `ignore_changes` is not used (covered by a test against the previous payload builder).
- New "Terraform lifecycle ignore_changes" section in `docs/how_to.md`.

No new dependencies, no new API calls, Go 1.17 compatible. Base branch is `feature/instaclustr-releases`.

### How it was verified

- Unit tests and gray-box e2e tests (real Terraform CLI + stub API) written first and failing for the expected reason before the fix.
  No existing test was modified (insertions only).
- Manual run with the real binary and a stub API, same scenario before and after:
  - before: plan shows only `label`; PUT `{"label":"b","node_size":"large"}` overwrites the console value `xlarge`.
  - after: same plan; `terraform apply -refresh=false` sends `{"label":"b","node_size":"xlarge"}`.
- `make test` was not used: it runs `gofmt -s -w` on the whole tree and `go get -u golint`, which would reformat unrelated files and change dependencies. The equivalent gates were run by hand and are listed in `specs/INS-45117-lifecycle-ignore-changes/plan.md` (Complexity Tracking): `gofmt -l` on touched files, `go vet`, `go test` on all non-integration packages, `golint -set_exit_status` and the latest `gosec`.
- `go vet`, `golint -set_exit_status`, `gofmt -l` clean. `gosec` (latest) reports no findings in the files this change touches;
  the findings it does report are in untouched code (`openapi_v2_security.go:8` G101, `plugin_config.go:98` G706, `main.go:72`
  G706, and the `examples/` programs).
- `go test ./openapi/...` passes (331 top-level tests). e2e with a local Terraform 1.12.2: 34 pass when
  `TestAcc_ProviderConfiguration_PluginExternalFile_GraphiteTelemetry` is skipped (`-skip`). That test pins Terraform 0.13.5
  (no darwin/arm64 build), aborts the whole package, and fails identically on unmodified `HEAD`.
- Against the PR base `feature/instaclustr-releases` the test files have insertions only (no existing test modified).

### Notes for reviewers

- Behavior (documented): for `x-terraform-ignore-order` lists of objects, each configured item is paired with the prior item
  sharing its unchanged attributes, and only the ignored attribute keeps the API's current value. An item that cannot be paired
  with exactly one prior item (or a list of a different size) keeps the API's whole list, with a warning that names the list.
- Known limitation, not part of this change: the provider keeps an item that was modified outside Terraform at the end of the
  list in the state (`processIgnoreOrderIfEnabled`), so the position used by `ignore_changes = [list[n]...]` can differ from the
  configuration order until the ignored item is last.
- Possible latent bug, out of scope, worth a separate ticket: `validateImmutableProperty` (`TypeObject` case) does
  `localData.(map[string]interface{})` and panics when an optional nested object is missing from the state. Not touched here.
- The second commit only adds the spec/plan/tasks documents under `specs/INS-45117-lifecycle-ignore-changes/`; drop it if the
  repo does not want them.

## Several data centres (FR-012, FR-013)

`ignore_changes` also works with several items of an order-insensitive list, for example `data_centre[0]` and `data_centre[1]`: each listed index is paired with its own prior item and keeps its own API value, a whole item such as `data_centre[1]` keeps the API's value for every attribute that differs, and the other data centres still get their configured changes. An item that cannot be paired falls back to the whole list once, with one warning. Tests: unit tests in `openapi/common_test.go` and `openapi/resource_factory_test.go`, and gray-box e2e `TestAcc_IgnoreChangesMultiDataCentre` and `TestAcc_IgnoreChangesMultiDataCentreUnpairable`. No production code change was needed: the new tests pin the existing behavior.

## Attributes with a default value (FR-014)

An attribute that has a default value in the OpenAPI document and is removed from the configuration is no longer treated as an ignored attribute, and the update now sends its default (the value the plan shows) instead of an empty value. This is a change for every update, not only for `ignore_changes` users: before, `{"label":"b","tier":""}` was sent and the next plan showed the same difference; now `{"label":"b","tier":"standard"}` is sent and the plan settles. Create is unchanged. Tests: `TestFindIgnoredAttributePathsPropertyWithDefault`, `TestUpdateOmittedAttributeWithDefault`, `TestCreatePayloadFromTerraformConfigDefaultedAttributes` and the gray-box `TestAcc_IgnoreChangesRemovedWithDefault` and `TestAcc_IgnoreChangesOmittedWithDefault`. Lists flagged `x-terraform-ignore-order` are not covered by the nested part of the change.

## Attributes computed by the API that are omitted (FR-015)

An attribute marked `x-terraform-computed` (for example `tieredStorage` and `tagManagementEnabled`) that is missing from the configuration is sent with the value the API currently holds, read just before the update, instead of `false`, `0` or an empty value, which CMAPI rejected. This applies to every update, with or without `ignore_changes` (the DoorDash case), at the top level and inside nested objects; computed attributes inside list items keep their previous behavior (commit 7471de73). Tests: `TestFindOmittedComputedAttributes`, `TestUpdateOmittedComputedAttributes` and the gray-box `TestAcc_IgnoreChangesOmittedComputed`.

## Ignored attributes that the API does not hold (FR-016)

An attribute listed in `ignore_changes` that the API does not hold (it was never set, for example added to the configuration together with `ignore_changes`; also a nested object) was sent with the value written in the configuration, because Terraform keeps the prior null in the plan and the provider treated a null plan as "not ignored". It is now detected as ignored and left out of the update request (no configured value, no null, no empty value); a value the API holds, an empty string included, is sent; sensitive and write-only properties keep sending the stored value; when the object that should contain the attribute is not in the API at all the previous behavior stays. Tests: `TestFindIgnoredAttributePathsRemoteUnset`, `TestUpdateIgnoredAttributesNotHeldByTheAPI`, the overlay tests and the gray-box `TestAcc_IgnoreChangesRemoteUnset`. Not covered: a value cleared in the console after the provider stored it (the refresh keeps the stored value).

## Lists computed by the API that are omitted, and single-item lists (FR-017, FR-015)

A list computed by the API (`x-terraform-computed`: `tieredStorage`, `twoFactorDelete`, `clientTelemetry` and others, 131 properties in the CMAPI spec) that is omitted from the configuration was sent as `[]` on every update, with or without `ignore_changes`, because the payload is built from the raw configuration (existing behavior of `populatePayload`). It now sends the API's current list, or no key when the API holds none. The computed attributes inside the single item of a list with `maxItems` 1 (for example `tag_management_enabled` inside `data_centre`, previously sent as `false` for a cluster that has it enabled) now follow FR-015. Lists that can hold several items keep their behavior (commit 7471de73). Which clusters the single-item rule covers depends on the CMAPI document: it applies when the `dataCentres` property of the resource's cluster definition declares `maxItems: 1`. In the document of 2026-12-11 that is Kafka, Kafka Connect, Kafka diskless, ClickHouse, OpenSearch, MongoDB, Couchbase, ZooKeeper and MCP gateway; it is not the case for Cassandra, Redis, Valkey, PostgreSQL and Cadence (a data centre list that can hold several items, or declares no limit; four of them are also flagged `x-terraform-ignore-order`), where an omitted `tag_management_enabled` inside `data_centre` is still sent as before. This changes the request for every user who omits such a list (from `[]` to the API's list or no key). The provider now keeps `maxItems` from the OpenAPI document. Tests: `TestCreateSchemaDefinitionPropertyMaxItems`, `TestFindOmittedComputedLists`, `TestOverlayOmittedComputedLists`, `TestUpdateOmittedComputedLists` and the gray-box `TestAcc_IgnoreChangesOmittedComputedList`, built with the real structure of the Kafka cluster. Also: the `openapi` unit tests compile on Go 1.17 again (the build settings test moved to a Go 1.18 file). Not verified against a real CMAPI.

## Type of change

- [ ] New feature (change that adds new functionality)
- [x] Bug-fix (change that fixes current functionality)
- [ ] Tech debt (enhances the current functionality)
- [ ] New release (pumps the version)

## Checklist

- [x] I have read and followed the [CONTRIBUTING](https://github.com/dikhan/terraform-provider-api/blob/master/.github/CONTRIBUTING.md) guidelines
- [x] I have added tests that prove my fix is effective or that my feature works
- [ ] I have made sure code compiles correctly and all tests are passing by running `make test-all` — not run: with a newer Go than the project's, `make fmt` reformats unrelated files and `make lint` runs `go get -u`; the equivalent steps were run individually (see above)
- [x] I have added/updated necessary documentation (if appropriate)
- [x] I have added the following info to the title of the PR (pick the appropriate option for the type of change). This is important because the release notes will include this information.
  - [ ] Feature Request: PRs related to feature requests should have in the title `[FeatureRequest: Issue #X] <PR Title>`
  - [x] Bug Fixes: PRs related to bug fixes should have in the title `[BugFix: Issue #X] <PR Title>`
  - [ ] Tech Debt: PRs related to technical debt should have in the title `[TechDebt: Issue #X] <PR Title>`
  - [ ] New Release: PRs related to a new release should have in the title `[NewRelease] vX.Y.Z`

## Checklist for Admins
- [ ] Label is populated
- [ ] PR is assigned to the corresponding project
- [ ] PR has at least 1 reviewer and 1 assignee

🤖 Generated with [Claude Code](https://claude.com/claude-code)
