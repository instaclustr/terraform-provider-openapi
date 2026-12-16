# Data Model: INS-45117

No persisted data changes. Concepts used by the design:

| Concept | Source | Notes |
|---|---|---|
| Config value | `ResourceData.GetRawConfig()` | User's HCL. Never altered by `ignore_changes`. |
| Plan value | `ResourceData.GetRawPlan()` | Core replaces ignored attributes with prior state. May contain unknown values for computed attributes. |
| Remote object | `readRemote()` (one `GET` before the PUT) | JSON-decoded `map[string]interface{}` in API property names. The source of truth for ignored values (FR-010). |
| Ignored path | derived | Attribute path (Terraform names, list indexes) where the plan is known and either non-null and != config, or null while config is known and non-null (Terraform kept a prior null, FR-016), and either config is known and non-null, or config is null, the attribute is not computed and has no default value. For a nested object, a plan without the object while the configuration has one is the whole object. |
| Update payload | `createPayloadFromTerraformConfig` output, then overlay | Config values everywhere, except ignored paths take the remote value (fallback: plan value). |

## Rules

- Read-only properties never enter the payload (unchanged).
- Unknown plan values never mark a path as ignored.
- Null config value on an attribute computed by the API (optional computed, no default) at the top level, inside a nested object or inside the single item of a list with `maxItems` 1 (not inside the items of lists that can hold several items): not an ignored attribute, but the update sends the API's current value read just before it (the Remote object), sending the plan value (the value stored in the state) when the API holds none, never an empty or zero value in place of a value the API holds (FR-015, clarification 2026-12-16).
- Null config value: ignored only when the attribute is not computed, has no default value (an attribute with a default and a null config is a revert to the default, FR-014) and the plan value is known and non-null (for a non-computed attribute this combination can only come from `ignore_changes`); for computed attributes behaviour is unchanged (null config with a prior-state plan value is normal there).
- Detection compares `cty.Value`s (`IsNull`, `IsKnown`, `RawEquals`) so null and unknown are never confused with zero values.
- Overlay writes use API property names, translated from Terraform names through the resource schema.
- A remote value that is missing at an ignored path (for example write-only or sensitive properties) falls back to the plan value.
- Lists: per-index overlay only when plan and config lengths match and the property is not `x-terraform-ignore-order`; otherwise the whole list is replaced by the remote list.
- Order-insensitive lists of objects (`x-terraform-ignore-order`) of the same length are matched by content: equal items (computed and read-only attributes never count) first, so a reorder is no difference; each remaining configuration item is paired with the unmatched plan item sharing the most primitive attributes (at least one, no tie); the attributes that differ inside a pair are the ignored ones, found recursively, with the configuration index in the path. An item without a unique candidate, or a list of a different size, ignores the whole list and logs a warning naming it. The overlay takes the remote item by the same best match of its primitive attributes, not by index.
- With no ignored paths the payload is identical to today's (FR-007).
- Multiple items (FR-012, FR-013): each configured index of an order-insensitive list is paired and resolved independently; a whole ignored item is the pair whose differing attributes, recursively including nested lists, take the remote value; other items keep their configured values. At most one fallback warning per list.
- An ignored attribute that the API does not hold (null or absent in the remote object, or a nested object that is not there) is left out of the payload: no configured value, no null, no empty or zero value (FR-016). A remote value that is an empty string, `false` or `0` is a value and is sent. Write-only and sensitive properties, which the API never returns, keep falling back to the plan value.

- A list computed by the API (optional computed, no default) that is omitted from the configuration (null or empty in the configuration, the plan holds the prior list) is not sent as `[]`: the update sends the API's current list read just before it, and leaves the key out when the API holds none (FR-017). A list written in the configuration is sent as written. Top level and nested objects only.
