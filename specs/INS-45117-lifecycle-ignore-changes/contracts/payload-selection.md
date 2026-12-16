# Contract: update payload value selection

The provider exposes no new HCL syntax or API. The contract is the observable behaviour of `PUT` during apply.

For each writable property P of a resource being updated, with `Remote(P)` the value read from the API immediately before the update:

| Config(P) | Plan(P) | Value sent in PUT |
|---|---|---|
| set | equal to config | Config(P) (unchanged behaviour) |
| set | known, different from config (ignore_changes) | Remote(P) when the API holds a value (an empty string, `false` or `0` included); when the API holds none the attribute is left out of the request (FR-016); write-only or sensitive properties the API never returns: Plan(P) |
| set | null (Terraform kept a prior null, ignore_changes) | the API holds a value: Remote(P); the API holds none: left out of the request (FR-016) |
| set (nested object) | no object (ignore_changes on a nested object) | the API object when it holds one; none: the object is left out of the request (FR-016) |
| set | unknown | Config(P) |
| null | known, non-null, attribute not computed and without a default value (ignore_changes on an omitted attribute) |
| null | known, attribute computed by the API (optional computed, no default), at the top level, in a nested object or in the single item of a list with `maxItems` 1 | Remote(P); if the API holds none, Plan(P), the value stored in the state (clarification 2026-12-16): never an empty or zero value in place of a value the API holds (FR-015) |
| omitted list (empty in the configuration) | known list, attribute computed by the API, at the top level, in a nested object or in the single item of a list with `maxItems` 1 | Remote(P) when the API holds a list; the key is left out when the API holds none; never `[]` (FR-017) |
| null | the attribute's default value (attribute with a default removed from the configuration) | Plan(P), the default: not ignored, the API's value is not used (FR-014) | Remote(P); if the API returned none, Plan(P) |
| null | any other | unchanged behaviour |
| item of a list (for example `data_centre[1]`), config differs from plan inside the paired item | known, differs | Remote values for the differing attributes of that item (nested lists included); the other items of the list keep Config |

Invariants:
- Every attribute shown as unchanged in the plan is sent with the API's current value, so a change made outside Terraform is preserved (FR-003, FR-010), including with `-refresh=false`.
- Every attribute shown as changed is sent with its planned value.
- The `GET` used for the immutable-field check and the `GET` used for the overlay are the same call.
- With several items of a list ignored (FR-013), each is resolved independently; at most one whole-list fallback and one warning per list.
