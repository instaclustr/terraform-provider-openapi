# Feature Specification: Engine Version Line Shows Only the Version

**Feature Branch**: `feature/INS-45117-ignore_changes_lifecycle`

**Created**: 2026-12-09

**Status**: Draft

**Input**: User description: "I would like version to print v3.0.1-0.20261209043541-328aa771c359 from the line replace github.com/dikhan/terraform-provider-openapi/v3 v3.0.0 => github.com/instaclustr/terraform-provider-openapi/v3 v3.0.1-0.20261209043541-328aa771c359" (clarified: the line shows only the version, without the requested version and the replacement location)

**Relates to**: `specs/001-log-engine-version/` (the debug line that states the engine version). This feature narrows what that line prints. Where the two disagree, this spec wins, and it replaces FR-003 and FR-004 of the earlier one.

## Clarifications

### Session 2026-12-09

- Q: Which value should the line show for a pinned engine? → A: Whatever the pinned version is: the version written in the wrapper's pin, exactly as written, with no other value next to it.
- Q: When the engine is pinned to a folder on the developer's machine instead of a version, what should the line show after `version=`? → A: `(devel)`, with no folder path. A local pin has no version to show, so the line uses the same marker `go` uses for it.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - The line shows just the version that was pinned (Priority: P1)

A developer or support engineer pins the OpenAPI provider engine in the provider wrapper with a `replace` statement, for example `replace github.com/dikhan/terraform-provider-openapi/v3 v3.0.0 => github.com/instaclustr/terraform-provider-openapi/v3 v3.0.1-0.20261209043541-328aa771c359`. They want the provider's debug log to show exactly the version on the right-hand side of that statement, `v3.0.1-0.20261209043541-328aa771c359`, and nothing else: no "requested" version and no repeated module path. They compare it by eye or by a simple text match with the value they pinned.

**Why this priority**: This is the whole feature. The current line carries two extra fields that make it harder to read and to compare with the pinned value.

**Independent Test**: Build the provider through the wrapper with the pin above, run a Terraform command with debug logging on, and check that the single engine line contains the pinned version and no other version-like value.

**Acceptance Scenarios**:

1. **Given** the wrapper replaces the engine with `github.com/instaclustr/terraform-provider-openapi/v3 v3.0.1-0.20261209043541-328aa771c359`, **When** the provider starts with debug logging enabled, **Then** the engine line shows the version `v3.0.1-0.20261209043541-328aa771c359`, exactly as written in the `replace` statement.
2. **Given** the same pin, **When** the line is read, **Then** it does not mention the version the wrapper originally requested (`v3.0.0`) and does not repeat the replacement module path.
3. **Given** the wrapper uses no `replace` statement and a released engine version, **When** the provider starts with debug logging enabled, **Then** the line shows that released version.
4. **Given** a text search for the pinned version in the provider log, **When** it is run, **Then** it finds exactly one line.

---

### User Story 2 - Local and unknown builds still say so (Priority: P2)

When the engine comes from a folder on the developer's machine, or the version cannot be determined, the line still appears and states that plainly, using only a version value.

**Why this priority**: The line must never disappear or show a made-up version, but these cases matter less than the pinned-commit case.

**Independent Test**: Build once with a local folder replacement and once with no build information; check the line in each.

**Acceptance Scenarios**:

1. **Given** the wrapper replaces the engine with a local folder, **When** the provider starts with debug logging enabled, **Then** the line shows the version value `(devel)` and no folder path.
2. **Given** the version cannot be determined, **When** the provider starts with debug logging enabled, **Then** the line shows the version value `unknown` and the provider continues normally.

---

### Edge Cases

- A `replace` statement that points to a pushed commit: the version printed is the replacement's own version (the pseudo-version with the commit time and hash), unchanged, so the commit hash is readable at the end.
- A `replace` that points to a local folder: only `(devel)` is shown; the folder is no longer printed. Whoever needs the location can read the wrapper's own `go.mod` or the binary's build information.
- The wrapper does not replace the engine at all: the released version is shown.
- The line still appears once per provider start and only at debug level.
- A pinned commit that does not include the version line cannot print anything; this is a property of that commit, not of this feature.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The engine version line MUST show exactly one version value: the pinned version, that is, the version of the engine actually in use after the wrapper's `replace` statement is applied (the version on the right-hand side of the statement), or the required version when there is no `replace`. It is shown exactly as written in the pin.
- **FR-002**: When the engine is replaced by a pushed commit, the version shown MUST be the replacement's version exactly as it is written in the `replace` statement (for example `v3.0.1-0.20261209043541-328aa771c359`), unchanged and untruncated.
- **FR-003**: The line MUST NOT show the version the wrapper originally requested, and MUST NOT show the replacement module path or any other field next to the version. This replaces FR-003 of the earlier spec (`001-log-engine-version`).
- **FR-004**: When the engine is replaced by a local folder, the line MUST show the version value `(devel)` and MUST NOT show the folder path. This replaces FR-004 of the earlier spec.
- **FR-005**: When the version cannot be determined, the line MUST still be written, with the version value `unknown`, and provider start-up MUST NOT fail.
- **FR-006**: The line MUST keep its stable searchable prefix, `OpenAPI provider engine:`, and the label `version=`, so existing searches keep working.
- **FR-007**: Everything else from the earlier spec MUST stay as it is: debug level only, once per provider start, no secrets, no change to the provider's output without debug logging.

### Key Entities

- **Engine version value**: the single piece of information in the line: the version in use (a released version, a pseudo-version for a pinned commit, `(devel)` for a local folder, or `unknown`).

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: For a wrapper pinned to a pushed commit, the version in the line equals the version in the pin character for character, in 100% of checked builds.
- **SC-002**: The line contains exactly one version value in 100% of builds (no second version-like value).
- **SC-003**: A developer can confirm the pinned version by reading the line alone, in under 30 seconds, without opening the wrapper's build files.
- **SC-004**: With debug logging off, 0 lines are added to the provider's output compared with the previous release.

## Assumptions

- The earlier feature (`001-log-engine-version`) is implemented or being implemented on the same branch; this one changes its output only.
- "Print the version" means the debug line from the earlier spec, not a new setting, command or output stream.
- Keeping the label `version=` is acceptable as "the version alone": the request is about dropping the extra fields, not about removing the label. A line of the form `OpenAPI provider engine: version=v3.0.1-0.20261209043541-328aa771c359` is the intended result.
- A local folder is shown as `(devel)` without its path; the path was judged less valuable than a line that is the same shape in every case. If the path is missed, it can be brought back as its own request.
- The version printed is whatever the build recorded for the replacement; it is only as correct as the `replace` statement the wrapper was built with.
