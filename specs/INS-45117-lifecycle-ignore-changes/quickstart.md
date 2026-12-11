# Quickstart: validating INS-45117

1. Unit tests: `go test ./openapi/ -run 'Update|IgnoreChanges|Payload' -count=1`
2. Gray-box e2e: `go test ./tests/e2e/ -run IgnoreChanges -count=1` (the new test uses the existing in-process provider and a stub API, and asserts the PUT body).
3. Manual check against a stub or sandbox API:
   - Create a resource, then edit config so attribute A (ignored) has a new value and B (not ignored) changes.
   - `terraform plan` shows only B. `terraform apply` succeeds and the PUT body contains the prior value of A.
   - Remove A from `ignore_changes`; the next plan shows A and apply sends the new value.
4. Console drift: in the stub API change the ignored attribute's value after the last apply, then run `terraform apply -refresh=false` with another attribute changed. The PUT body must carry the stub's current value for the ignored attribute (FR-010).
5. Regression: `go vet`, `golint`, `go test` for all packages except `tests/integration`, and `go test ./tests/e2e/` must pass with no changes to existing tests. `make test` is not suitable on machines with a newer Go than the project's: `make fmt` reformats unrelated files and `make lint` runs `go get -u`. Run the steps individually (see tasks.md tooling note).

## Manual validation recipe (used for T029)

Build the provider (`go build -o <dir>/terraform-provider-openapi .`), point Terraform at it with a CLI config that has `dev_overrides { "registry.terraform.io/hashicorp/openapi" = "<dir>" }`, export `OTF_VAR_openapi_SWAGGER_URL` to a stub API that serves `tests/e2e/data/gray_box_test_data/ignore-changes/openapi.yaml` (host filled in) and logs every PUT body. Then:

1. `terraform apply` with `label = "a"`, `node_size = "small"`.
2. Change `node_size` on the stub (the "console" edit) to `xlarge`.
3. Set `label = "b"`, `node_size = "large"` plus `lifecycle { ignore_changes = [node_size] }`.
4. `terraform plan` shows only `label`. `terraform apply -refresh=false` sends `{"label":"b","node_size":"xlarge"}`.
5. Remove the `lifecycle` block: the plan shows `node_size` and the next apply sends `large`.
6. Only `node_size` differing in the config (still ignored): `No changes`, no PUT.

Expected with the unfixed provider for step 4: `{"label":"b","node_size":"large"}` (the console value is overwritten).

## Multiple data centres (FR-012, FR-013)

Prerequisite: a stub swagger with a resource whose `data_centre` list has `x-terraform-ignore-order` (see `ignore-changes-ignore-order`), with two `data_centre` blocks.

1. `terraform apply` two data centres, `dc1` and `dc2`.
2. Change `dc1.node_size`, change `dc2.node_size`, and set `lifecycle { ignore_changes = [data_centre[1]] }`. The plan shows only `dc1`; the PUT carries the new `dc1` value and the API's current `dc2`.
3. Ignore both (`data_centre[0]`, `data_centre[1]`): no PUT, `No changes`.
4. Ignore `data_centre[0].node_size` and `data_centre[1].node_size`, change a tag on `dc1`: each `node_size` keeps its own API value and the tag change is sent.
5. Make `dc2` unpairable (change its `name` while ignored): the whole list keeps the API's list and one warning names `data_centre`.
Run: `go test ./tests/e2e/ -run IgnoreChanges -count=1`.

## Attributes with a default value (FR-014)

Use the stub in `tests/e2e/data/gray_box_test_data/ignore-changes-default/` (`tier` is optional with the default `standard`).

1. `terraform apply` `test_stage_1.tf` (`label = "a"`, `tier = "premium"`).
2. Change `tier` to `gold` on the stub (the "console" edit).
3. Apply `test_stage_2.tf` (`label = "b"`, `tier` removed, no `lifecycle` block). Expected PUT: `{"label":"b","tier":"standard"}`, never `"gold"` and never an empty value, and the next plan is empty.
4. With `lifecycle { ignore_changes = [tier] }` and `tier` still omitted (`test_stage_3.tf`), after the console edit: the plan shows the refreshed value and that value is sent (`{"label":"c","tier":"gold"}`); with `-refresh=false` the stored value would be sent.
Run: `go test ./tests/e2e/ -run 'IgnoreChangesRemovedWithDefault|IgnoreChangesOmittedWithDefault' -count=1`.

## Attributes computed by the API (FR-015, the DoorDash case)

Use the stub in `tests/e2e/data/gray_box_test_data/ignore-changes-computed/` (`tieredStorage` and `tagManagementEnabled` are `x-terraform-computed`).

1. `terraform apply` `test_stage_1.tf` (`label = "a"`, both attributes omitted).
2. Enable both attributes on the stub (the API or the console does it).
3. Apply `test_stage_2.tf` (`label = "b"`, both attributes omitted and listed in `ignore_changes`). Expected PUT: `{"label":"b","tieredStorage":true,"tagManagementEnabled":true}`, never `false`, and an empty plan afterwards.
4. Apply `test_stage_3.tf` (`label = "c"`, same attributes omitted, no `ignore_changes`): the same values are sent.
Computed attributes inside the items of a list keep their previous behavior (commit 7471de73).
Run: `go test ./tests/e2e/ -run IgnoreChangesOmittedComputed -count=1`.

## Ignored attributes that the API does not hold (FR-016)

Use the stub in `tests/e2e/data/gray_box_test_data/ignore-changes-remote-unset/` (`openapi.yaml` has an optional string `description`, `openapi-object.yaml` an optional object `settings`).

1. `terraform apply` `test_stage_1.tf` (`label = "a"`, no `description`, no `settings`): the API holds neither.
2. Apply `test_stage_2.tf` (`label = "b"`, `description = "foo"` added together with `lifecycle { ignore_changes = [description] }`). Expected PUT: `{"label":"b"}`: `description` is not in the request, and the next plan is empty.
3. Same with the stub's `description` set to an empty string first: the PUT carries `"description":""`; set to `console`: it carries `"description":"console"`.
4. With `openapi-object.yaml` apply `test_stage_3.tf` (`settings { … }` added with `ignore_changes = [settings]`): the PUT is `{"label":"c"}`, `settings` is not sent.
Run: `go test ./tests/e2e/ -run IgnoreChangesRemoteUnset -count=1`.

## Lists computed by the API and single-item lists (FR-017, FR-015)

Use the stub in `tests/e2e/data/gray_box_test_data/ignore-changes-computed-list/`, which copies the real structure of the Kafka cluster (`data_centre` with `maxItems` 1 holding a computed `tag_management_enabled`, and the computed `tiered_storage` and `two_factor_delete` lists).

1. `terraform apply` `test_stage_1.tf` (`label = "a"`, `data_centre { name = "dc1" }`, the computed attributes omitted).
2. Give the API values for them (the console or the API does it).
3. Apply `test_stage_2.tf` (the attributes omitted and named in `ignore_changes`). Expected PUT: the API's `tieredStorage` and `twoFactorDelete` lists, and `"tagManagementEnabled": true` inside the data centre; never `[]`, never `false`, and an empty plan afterwards.
4. Apply `test_stage_3.tf` (the same, without `ignore_changes`): the same request.
5. Repeat with the API holding no list for `tieredStorage` and `twoFactorDelete`: the keys are not in the request.
6. The data centre item also holds a computed list (`aws_settings`): with the API holding it the item carries the API's list, otherwise the key is not in the item.
Which clusters the single-item rule covers depends on the CMAPI document: it applies when the `dataCentres` property of the resource's cluster definition declares `maxItems: 1`. In the document of 2026-12-11 that is Kafka, Kafka Connect, Kafka diskless, ClickHouse, OpenSearch, MongoDB, Couchbase, ZooKeeper and MCP gateway; it is not the case for Cassandra, Redis, Valkey, PostgreSQL and Cadence (a data centre list that can hold several items, or declares no limit; four of them are also flagged `x-terraform-ignore-order`), where an omitted `tag_management_enabled` inside `data_centre` is still sent as before.
Run: `go test ./tests/e2e/ -run IgnoreChangesOmittedComputedList -count=1`.
