# Feature Specification: Respect lifecycle ignore_changes on Update

**Feature Branch**: `feature/instaclustr-speckit-releases`

**Created**: 2026-11-25

**Status**: Draft

**Input**: User description: "Customers need lifecycle { ignore_changes = [...] } to ignore drift on some attributes and still apply other changes. DoorDash hit this again while updating Kafka clusters. Plan hid the ignored fields, then apply sent them anyway and CMAPI rejected the update. Reference - https://instaclustr.atlassian.net/browse/INS-45117"

## Clarifications

### Session 2026-11-25

- Q: When someone changes an ignored attribute outside Terraform (for example firewall rules in the console) and Terraform refreshes first, should apply keep the console's current value for that attribute? → A: Yes. Apply sends the refreshed (console) value, so the console change is preserved.

### Session 2026-11-26

- Q: If a customer runs plan or apply with `-refresh=false`, so Terraform's state may be out of date, should apply still send the (possibly stale) state value for an ignored attribute? → A: No. Take the current value from the API read the provider already makes before the update, so console changes survive even without a refresh.

### Session 2026-12-01

- Q: When an attribute inside a list flagged `x-terraform-ignore-order` (for example `data_centre[0].tag[0].value` on a Kafka cluster) is in `ignore_changes`, and the list has the same number of items in configuration and plan, what must apply send for that list? → A: The whole list is treated as ignored whenever the configuration and the plan differ in any way, not only in length, and the API's current list replaces it. Accepted cost: ignoring one attribute of one item effectively ignores every item of that list. (Superseded on 2026-12-02: this is now only the fallback when an item cannot be paired.)
- Q: When an ignored attribute is inside an order-insensitive list of objects that is itself inside another order-insensitive list (for example an ignored `tag` inside `data_centre`), should apply replace the whole outer list or only the inner list? → A: Only the inner list. Outer items are matched by their non-ignored attributes and keep their configured values, so other changes in the same outer item (for example `node_size`) are still sent. (Refined on 2026-12-02: within the inner list only the ignored attribute of the paired item keeps the API value.)
- Q: For such a list, does a change in item order alone count as "differ in any way"? → A: No. Items are compared as a set; a pure reorder is not a difference, only added, removed or changed items are.

### Session 2026-12-02

- Q: As a customer, I want `ignore_changes` honored for lists such as tags, not only for plain attributes: when I ignore an attribute of one item of an order-insensitive list, what must apply do? → A: Only that item's ignored attribute keeps the API's current value. Each configured item is paired with the prior item that shares its unchanged (primitive) attributes, the attributes that differ inside a pair are the ignored ones, and every other item and attribute of the list, including legitimate changes in the same apply, is sent as configured. The plan and apply then agree, and the next plan is empty.
- Q: When an ignored item of an order-insensitive list cannot be paired with exactly one prior item (for example the ignored attribute is the item's only distinguishing one, or two items tie), what should apply do? → A: Fall back to ignoring the whole list: the API's current list is sent and a warning naming the list (never its values) is logged.
- Q: The provider moves a list item that was changed outside Terraform to the end of the list in state, so a positional `ignore_changes` index (for example `tag[1]`) can point at a different item and the plan can show a reorder. Should fixing that be part of this feature? → A: No. It is a known limitation, documented with the guidance to list the ignored item last, and tracked as a follow-up ticket; the shared state ordering code is not changed here.

### Session 2026-12-09

- Q: When `ignore_changes` names a whole data centre, such as `data_centre[1]`, with no attribute after it, what should apply send for that data centre? → A: The API's current values for every attribute of that data centre that differs between the configuration and the plan, including its nested lists such as tags (reworded on 2026-12-09 from "in full": Terraform does not pass the ignore list to the provider, so attributes whose configuration equals the plan cannot be told apart). The other data centres still receive their configured changes in the same apply.
- Q: If a whole data centre such as `data_centre[1]` is ignored and another data centre is edited in the same apply, how does apply identify which prior data centre `data_centre[1]` refers to? → A: By configured position: `data_centre[1]` is the second data centre block in the configuration. It is paired with the prior item that shares its identifying (unchanged primitive) attributes, for example `name`. If that is not exactly one item, the whole-list fallback applies and a warning naming the list is logged.
- Q: Should a customer be able to ignore the same attribute on several data centres at once by listing each index (for example `data_centre[0].node_size` and `data_centre[1].node_size`), with each handled independently? → A: Yes. Terraform does not allow `[*]` in `ignore_changes`, so each listed index is its own ignored path: it is paired with its own prior item and keeps its own API value. An unpairable path triggers the whole-list fallback for that list once, with one warning.
- Q: When an attribute that has a default value is removed from the configuration (so Terraform plans to revert it to the default) and the API's current value differs from that default, should the update treat it as an ignored attribute? → A: No. An attribute that has a default value is never treated as ignored just because it is missing from the configuration: apply sends the planned default, so the user's removal takes effect. The provider never treats it as ignored. If it is also listed in `ignore_changes`, Terraform core keeps the value from the last refresh in the plan and that value is sent (observed in T071), so a console change is kept after a refresh; with `-refresh=false` the stored value is sent instead. `ignore_changes` on an omitted attribute without a default still works as before (FR-011).
- Q: When such an attribute is removed from the configuration, what must the update send and what must the next plan show? → A: The update sends the default (the value the plan shows), built from the plan for all updates with or without `ignore_changes`, and the plan after apply is empty. Before it sent an empty value and the plan never settled (verified on the fork base `44554369`). Applied from the 2026-12-09 decision "send the default"; create is unchanged (it already carries the defaults from the state).


### Session 2026-12-10

- Q: When an attribute computed by the API (for example `tieredStorage` or `tagManagementEnabled`, marked `x-terraform-computed`) is missing from the configuration, which value must the update send? → A: The API's current value, read immediately before the update, for every such attribute at the top level and inside nested objects (not inside the items of a list, found while implementing: pairing list items with the API's items re-creates the 7471de73 bug), with or without `ignore_changes` (the plan is identical in both cases, so the provider cannot tell them apart). It must never send an empty or zero value (`false`, `0`, `""`). This closes the case where these attributes are omitted from the configuration and only named in `ignore_changes`.
- Q: Do FR-014 and FR-015 need acceptance scenarios in User Story 1? → A: Yes: scenarios 7 (an attribute with a default removed from the configuration sends the default) and 8 (omitted attributes computed by the API send the API's current values) were added to User Story 1 (T094, applied directly from the converge finding).
- Q: When an attribute listed in `ignore_changes` is not held by the API (null or absent in the object read just before the update, for example because it was never set, or a nested object that is not there) but the configuration still has a value for it, what must the update send? → A: Leave the attribute out of the request: the configuration value is never sent and no null, empty or zero value is sent in its place. Terraform keeps the prior (null) value in the plan for such an attribute, so a null plan with a known, non-null configuration value is `ignore_changes`, and a plan without the nested object while the configuration has it is the whole object ignored. A value the API does hold, including an empty string, `false` or `0`, is still sent (FR-003). Properties the API never returns (write-only or sensitive) keep sending the plan value (prior state), as before.

### Session 2026-12-11

- Q: Since the provider cannot tell whether an omitted computed list such as `tieredStorage` is in `ignore_changes` (Terraform plans the same prior list either way), what must every update send for an omitted computed list? → A: The API's current list, read immediately before the update (as FR-015 does for scalar attributes); when the API holds no list the key is left out (as FR-016 does). The empty list `[]` is never sent for an omitted computed list. This applies to every update, with or without `ignore_changes`, and covers the list as a whole (top level and nested objects), for example `tieredStorage`, `twoFactorDelete` and `clientTelemetry`.
- Q: Should the rule for computed attributes (FR-015) also cover a computed attribute inside the items of a list that can hold only one item, such as `tag_management_enabled` inside `data_centre`? → A: Yes. For the items of a list with `maxItems` 1 there is no ordering ambiguity, so the single configured item is paired with the API's single item: a computed attribute omitted from the configuration inside it sends the API's current value (left out when the API holds none), and an omitted computed list inside it follows FR-017. Lists that can hold several items keep today's behavior, because their items can be added, removed or moved (commit 7471de73).

### Session 2026-12-16

- Q: When an attribute computed by the API (FR-015, for example `tagManagementEnabled`) is omitted from the configuration and the API holds no value for it (null or absent in the object read just before the update), what must the update send: leave the attribute out of the request, as FR-016 does, or the plan value (the value stored in the state)? → A: The plan value. The current code is correct: when the API holds no value, the update sends the value Terraform plans, which is the value stored in the state and unchanged from the last apply, so the attribute stays as it is. The key is not left out. "Never `false`, `0` or an empty value" applies when the API holds a value: it is then sent, never a zero value in its place. Leaving the key out stays the rule for an attribute listed in `ignore_changes` that the API does not hold (FR-016) and for an omitted computed list (FR-017). (Decision for T103: the spec follows the code.)

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Update a resource while ignoring drifted attributes (Priority: P1)

A customer manages a cluster with Terraform and lists some attributes in `lifecycle { ignore_changes = [...] }` because those values were changed outside Terraform or must not be managed by it. They then change a different, non-ignored attribute (for example, node size or a Kafka setting) and run plan and apply. The update must succeed and contain only what the customer asked to change.

**Why this priority**: This is the reported failure. Customers (e.g. DoorDash with Kafka clusters) are blocked from updating clusters at all because the update is rejected by the Instaclustr API.

**Independent Test**: Create a resource, mark an attribute as ignored, change that attribute's configured value and a second, non-ignored attribute, then plan and apply. The apply succeeds and the update request leaves the ignored attribute out or unchanged from its current remote value.

**Acceptance Scenarios**:

1. **Given** a managed resource with attribute A in `ignore_changes` and the configured value of A differing from the remote value, **When** the customer changes non-ignored attribute B and applies, **Then** the plan shows only B changing and the apply updates B successfully.
2. **Given** the same setup, **When** the update is sent to the API, **Then** the update does not attempt to change A, so the API does not reject it for an unsupported or invalid change to A.
3. **Given** attribute A is ignored and nothing else changed, **When** the customer runs plan, **Then** no changes are reported.
4. **Given** attribute A is ignored and someone changed A outside Terraform (for example firewall rules edited in the Instaclustr console), **When** the customer changes non-ignored attribute B and applies, **Then** the console's value of A is preserved and B is updated.
5. **Given** the same outside change but the customer runs the apply with refresh disabled (`-refresh=false`), **When** the update is sent, **Then** A still keeps the value the API currently holds, not the older value stored in state.
6. **Given** attribute A is in `ignore_changes` but is not set in the configuration, **When** the customer changes non-ignored attribute B and applies, **Then** A keeps its current API value and is not sent as empty or zero.
7. **Given** an attribute that has a default value and that the API currently holds with another value, **When** the customer removes it from the configuration and applies, **Then** the update sends the default (the value the plan shows), not the API's value and not an empty value, and the next plan is empty (FR-014).
8. **Given** attributes computed by the API (for example `tieredStorage` and `tagManagementEnabled`) that are omitted from the configuration, with or without `ignore_changes`, **When** the customer changes another attribute and applies, **Then** the update sends the API's current values for them, never `false`, `0` or an empty value in their place, and the next plan is empty (FR-015); when the API holds no value for one of them, the update sends the plan value (the value stored in the state).
9. **Given** attribute A is in `ignore_changes`, the configuration still holds a value for A and the API currently holds none for it (null, absent, or a nested object that is not there), **When** the customer changes non-ignored attribute B and applies, **Then** the update does not send A at all (neither the configured value nor an empty value), B is updated, and the next plan is empty (FR-016).
10. **Given** a list computed by the API (for example `tieredStorage`) that is omitted from the configuration, with or without `ignore_changes`, and that the API currently holds, **When** the customer changes another attribute and applies, **Then** the update sends the API's current list, never an empty list `[]`, and the next plan is empty (FR-017).
11. **Given** a computed attribute inside the single item of a list that can hold only one item (for example `tag_management_enabled` inside `data_centre`) that is omitted from the configuration, with or without `ignore_changes`, and that the API holds as `true`, **When** the customer changes another attribute and applies, **Then** the update sends `true` for it, never `false`, and the next plan is empty (FR-015).

---

### User Story 2 - Plan and apply stay consistent (Priority: P1)

The customer must be able to trust that what the plan displays is what apply performs. If the plan hides a field because it is ignored, apply must not send a different value for it.

**Why this priority**: The mismatch between plan (field hidden) and apply (field sent anyway) is the root of the incident and erodes trust in the tool.

**Independent Test**: Compare the set of attribute changes shown in the plan against the set of changes sent during apply for a resource with ignored attributes; they must match.

**Acceptance Scenarios**:

1. **Given** a resource with ignored attributes, **When** the customer applies a plan, **Then** no ignored attribute value is changed by the apply compared to the resource's current remote value.
2. **Given** an ignored attribute is nested within a complex object or list, **When** a sibling attribute changes, **Then** only the sibling change is applied and the ignored nested attribute is left as-is.

---

### User Story 3 - Non-ignored behavior is unchanged (Priority: P2)

Customers who do not use `ignore_changes` see no behavior change, and removing an attribute from `ignore_changes` makes Terraform manage it again.

**Why this priority**: Prevents regressions for all existing users.

**Independent Test**: Run existing update scenarios without `ignore_changes`; results are identical to before. Remove an attribute from `ignore_changes` and confirm the next plan shows its drift and apply reconciles it.

**Acceptance Scenarios**:

1. **Given** a resource with no `ignore_changes`, **When** the customer updates any attribute, **Then** behavior is identical to the current release.
2. **Given** attribute A was previously ignored, **When** it is removed from `ignore_changes`, **Then** the next plan shows A's difference and apply updates it.

---

### Edge Cases

- All changed attributes are ignored: no update request is made and apply reports no changes.
- Ignored attribute is nested inside a list or object that is otherwise changing.
- Ignored attribute is required by the API on every update: its current remote value is used rather than the configured one.
- `ignore_changes = all` is specified.
- Ignored attribute is immutable on the API side and its configured value differs from the remote value: the update is not aborted by the immutable-field check, and the immutable attribute is sent with its current remote value, never the configured one.
- Refresh disabled (`-refresh=false`) and an ignored attribute was changed outside Terraform since the last refresh: apply still sends the value the API currently holds.
- Ignored attribute is omitted from the configuration (for example removed from the HCL): apply sends the API's current value, not an empty or zero value. This holds only for attributes without a default value.
- Ignored attribute is set in the configuration but the API does not hold it (for example it was never set and is now added to the configuration together with `ignore_changes`; the same for a nested object): the update leaves the attribute out of the request instead of sending the configured value; an empty string, `false` or `0` that the API does hold is a value and is sent as before (FR-016). A value cleared in the console after the provider stored it is not seen by the provider: the refresh keeps the stored value, so the plan equals the configuration and nothing is ignored (existing refresh behavior, out of scope).
- List computed by the API (for example `tieredStorage`, `twoFactorDelete`, `clientTelemetry`) omitted from the configuration: the update sends the API's current list, or leaves the key out when the API holds none, never `[]` (FR-017); a list written in the configuration is sent as written.
- Attribute computed by the API (for example `tieredStorage`, `tagManagementEnabled`) is omitted from the configuration, whether or not it is named in `ignore_changes` (the DoorDash case): the update sends the API's current value, read just before the update, never `false`, `0` or an empty value in its place, so CMAPI does not reject the update and the attribute is not changed; when the API holds no value for it, the plan value (the value stored in the state) is sent (FR-015); the plan after apply is empty. This includes a computed attribute inside the single item of a list that can hold only one item (for example `tag_management_enabled` inside `data_centre`); inside the items of a list that can hold several items the behavior is unchanged.
- Attribute with a default value is removed from the configuration and the API's current value (for example a console change) differs from the default: the plan shows the revert to the default and apply sends the default, not the API's value; the attribute is not treated as ignored, even if it is listed in `ignore_changes` (FR-014).
- Ignored attribute was changed outside Terraform (for example firewall rules edited in the console) and the configuration still holds the old value: apply keeps the console value.
- Ignored attribute is inside an order-insensitive list of objects (for example `data_centre[0].tag[0].value`) and the list has the same length in configuration and plan: only that item's ignored attribute keeps the API's value, other changes to the list (for example another tag) are sent in the same apply, and the next plan is empty (a pure reorder does not count as a difference).
- Ignored item of an order-insensitive list cannot be paired with exactly one prior item (its distinguishing attribute is the ignored one, or two items tie): the whole list keeps the API's current value, a warning naming the list is logged, and other changes to that list are not sent.
- Ignored attribute is inside an order-insensitive list nested in another order-insensitive list (for example `data_centre[0].tag[0].value` when both are order-insensitive) and a sibling in the outer item also changes (for example `node_size`): the sibling change is sent, the outer item is paired by its other attributes, and only the ignored attribute of the paired inner item (`tag[0].value`) keeps the API's current value.
- A whole item of a list is named in `ignore_changes` (for example `data_centre[1]`, in a resource with several data centres, `data_centre[0]` and `data_centre[1]` each ignored independently or together): every attribute of that item that differs between the configuration and the plan is sent with the API's current value, nested lists included; the other items of the list still receive their configured changes in the same apply, and the next plan is empty.
- Known limitation (out of scope, follow-up ticket): after an order-insensitive list item is changed outside Terraform, the provider keeps that item at the end of the list in the state, so the position used by `ignore_changes = [list[n].attribute]` may differ from the configuration order and the plan may show a reorder. Listing the ignored item last in the configuration avoids it.
- The API still rejects an update for a reason unrelated to ignored attributes: the API error is surfaced unchanged.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The provider MUST honor attributes listed in `lifecycle { ignore_changes }` when applying an update, so that the update does not change them.
- **FR-002**: The values applied for an update MUST be consistent with what the plan displayed; attributes hidden from the plan as ignored MUST NOT be altered by apply. The one exception is the whole-list fallback of FR-005: when an ignored item of an order-insensitive list cannot be paired with exactly one prior item, or the list has a different length, other changes inside that list are displayed by the plan but not sent, and a warning is logged.
- **FR-003**: For an ignored attribute, the provider MUST use the API's current value rather than the configured value wherever the API requires that attribute to be supplied. When the attribute was changed outside Terraform (for example in the Instaclustr console) and a refresh preceded the apply, that outside change MUST be preserved, not reverted.
- **FR-004**: Non-ignored attributes changed in the same apply MUST still be updated.
- **FR-005**: Ignored attributes nested inside objects and lists MUST be honored, including when sibling attributes change. For a list flagged `x-terraform-ignore-order`, items cannot be matched by position, so a reorder alone is not a difference and each configured item that differs from the planned list is paired with the prior item that shares its unchanged primitive attributes; only the attributes that differ inside a pair are ignored and receive the API's current value, and every other item and attribute of the list is sent as configured. When such a list is nested inside another order-insensitive list, the outer items are paired the same way and keep their configured values. When an ignored item cannot be paired with exactly one prior item, or the lengths differ, the whole list is ignored (the API's current list is sent) and a warning naming the list, never its values, is logged.
- **FR-006**: If, after ignoring, nothing remains to change, the provider MUST NOT issue an update request.
- **FR-007**: Resources and updates without `ignore_changes` MUST behave exactly as before. The exceptions are FR-014 (an attribute that has a default value and is removed from the configuration now sends its default; it sent an empty value before) FR-015 (an attribute computed by the API that is missing from the configuration now sends the API's current value; it sent an empty or zero value before) and FR-017 (a computed list that is omitted now sends the API's current list, or nothing when the API holds none; it sent `[]` before), all with or without `ignore_changes`.
- **FR-008**: Removing an attribute from `ignore_changes` MUST cause it to be managed again on the next plan/apply.
- **FR-009**: Errors from the API unrelated to ignored attributes MUST be surfaced to the user unchanged.
- **FR-010**: For an ignored attribute, the value sent MUST be the one the API currently holds as read immediately before the update, so that it is correct even when the customer disabled refresh and the stored state is out of date.
- **FR-011**: An attribute listed in `ignore_changes` MUST also be honored when it is not set in the configuration, provided Terraform treats it as user-managed (not computed by the API) and it has no default value (attributes computed by the API are covered by FR-015); its current API value is sent, never an empty or zero value. An attribute that has a default value and is missing from the configuration is never treated as ignored: the planned default is sent (FR-014).

- **FR-012**: When `ignore_changes` names a whole list item (for example `data_centre[1]`), apply MUST send the API's current value for every attribute of that item that differs between the configuration and the plan, nested lists included, and MUST still send configured changes for the other items of the list. Several items (for example `data_centre[0]` and `data_centre[1]`) MAY be ignored in the same resource. The index refers to the configured position of the item; it is paired with the prior item sharing its identifying (unchanged primitive) attributes, and when that is not exactly one item the whole-list fallback of FR-005 applies.
- **FR-013**: When several indexes of the same list are listed in `ignore_changes` (for example `data_centre[0].node_size` and `data_centre[1].node_size`), each path MUST be resolved independently: paired with its own prior item and given its own API value. An unpairable path MUST trigger the whole-list fallback for that list once, with a single warning.
- **FR-014**: An attribute that has a default value and is not set in the configuration MUST NOT be treated as an ignored attribute, even when the API's current value differs from the default and even when the attribute is listed in `ignore_changes`: apply MUST send the value the plan shows (the default), taken from the plan for top-level attributes, nested objects and the items of lists whose items keep their position (lists flagged to ignore the items order are left as before), so that removing the attribute from the configuration reverts it to its default and the next plan is empty. When the attribute is also listed in `ignore_changes`, the value the plan shows is the one Terraform core kept (the refreshed value), and that is sent.
- **FR-015**: An attribute that is computed by the API (optional computed, for example marked `x-terraform-computed`, such as `tieredStorage` and `tagManagementEnabled`) and is not set in the configuration MUST NOT be sent with an empty or zero value in place of the API's value: the update MUST send the value the API currently holds, read immediately before the update (FR-010), so the attribute is left unchanged. When the API holds no value for it (null or absent), the update sends the plan value, the value stored in the state, so the attribute is again unchanged; the key is not left out (clarification 2026-12-16). This applies to every update, with or without `ignore_changes`, because Terraform plans the same value in both cases. When such an attribute is set in the configuration, the configured value is sent as before. The rule covers attributes at the top level of the resource, inside nested objects and inside the single item of a list that can hold only one item (`maxItems` 1; the configured item is paired with the API's single item, so there is no ordering ambiguity). It does not cover attributes inside the items of a list that can hold several items, whose behavior is unchanged: those items can be added, removed or moved, so an item cannot be paired with the API's items reliably (commit 7471de73 fixed nested computed properties within array objects taking unexpected values on move). An omitted computed list as a whole is covered by FR-017.
- **FR-016**: An attribute listed in `ignore_changes` that the API does not currently hold (null or absent in the object read immediately before the update; for a nested object, the object is not there) MUST be left out of the request: the configured value MUST NOT be sent and no null, empty or zero value is sent in its place. A null plan value with a known, non-null configuration value, and a plan without the nested object while the configuration has it, are `ignore_changes` and MUST be detected as ignored (FR-001); unknown plan values and attributes computed by the API are not. A value the API does hold (including an empty string, `false` or `0`) is sent as FR-003 says. Properties the API never returns (write-only or sensitive) keep sending the plan value. The next plan is empty.
- **FR-017**: A list that is computed by the API (optional computed, for example marked `x-terraform-computed`, such as `tieredStorage`, `twoFactorDelete` or `clientTelemetry`) and is omitted from the configuration MUST NOT be sent as an empty list: the update MUST send the list the API currently holds, read immediately before the update (FR-010); when the API holds no list the key MUST be left out of the request (as FR-016). This applies to every update, with or without `ignore_changes`, because Terraform plans the same prior list in both cases and the provider does not receive the `ignore_changes` list. A list written in the configuration is sent as written. The rule covers a list as a whole at the top level, inside nested objects and inside the single item of a list that can hold only one item (see FR-015).

### Key Entities

- **Managed resource**: A cluster or similar infrastructure object defined in Terraform and backed by the Instaclustr API, with attributes that may be configured, remote, or both.
- **Ignored attribute**: An attribute named in the resource's `ignore_changes` list whose configured-versus-remote differences must be neither shown nor applied.
- **Update request**: The set of attribute values sent to the API when applying a change.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: In the reported scenario (Kafka cluster with drifted ignored attributes plus a legitimate change), 100% of applies succeed where they previously were rejected.
- **SC-002**: For every tested combination of ignored attributes (top-level, nested, list members, `all`), the changes applied match the changes shown in the plan in 100% of cases, except the documented whole-list fallback of FR-005 (unpairable item or different list length), which is logged.
- **SC-003**: Zero regressions in existing update scenarios for resources that do not use `ignore_changes`, apart from the documented changes of FR-014 (an attribute with a default value that is removed from the configuration sends its default, and the next plan is empty) FR-015 (an attribute computed by the API that is missing from the configuration sends the API's current value) and FR-017 (an omitted computed list sends the API's current list instead of `[]`).
- **SC-004**: Customers no longer need to remove `ignore_changes` or work around the issue manually to update an affected resource; related support escalations for this issue drop to zero.

## Assumptions

- Applies to all resources generated by the provider, not only Kafka clusters; Kafka is the reported case.
- Terraform core already hides ignored attribute differences in the plan; the provider must make apply consistent with that.
- Using the API's current value (read just before the update) for an ignored attribute is the correct way to satisfy API fields that are mandatory on update, and it stays correct when the stored state is out of date.
- Create operations are out of scope; this concerns updates only.
- The state ordering of order-insensitive lists is existing behavior shared by all resources; changing it is out of scope here and is tracked separately.
- Ticket INS-45117 contains additional customer details not reviewed here.
- Leaving an attribute out of an update request is read by CMAPI as "unchanged" (FR-016). This was not verified against CMAPI; if CMAPI rejects a request without the field, the decision must be revisited (sending null is the alternative).
