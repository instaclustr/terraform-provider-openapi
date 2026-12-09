# Feature Specification: Log the OpenAPI Provider Engine Version

**Feature Branch**: `feature/INS-45117-ignore_changes_lifecycle`

**Created**: 2026-12-09

**Status**: Draft

**Input**: User description: "add debug line to print the version for the open api provider which is used the one in provider wrapper replace statement"

## User Scenarios & Testing *(mandatory)*

### User Story 1 - See which engine version a provider build contains (Priority: P1)

The Instaclustr Terraform provider is built by a separate wrapper project that pulls in this repository (the "engine") and pins it with a `replace` statement, either to a pushed commit or to a local folder. Today nothing in the provider's logs tells a developer, a support engineer or a customer which engine code a given provider binary really contains. When a bug is reported, or when a fix on a feature branch is being tried out, they cannot confirm that the wrapper picked up the intended engine version. They want one debug log line, written when the provider starts, that states the engine version actually in use.

**Why this priority**: This is the whole feature. Without it, "is my fix in this build?" can only be answered by inspecting the binary or the wrapper's build files.

**Independent Test**: Build the provider through the wrapper with the engine pinned to a known commit, run any Terraform command with debug logging on, and find a single line whose version matches the pinned commit.

**Acceptance Scenarios**:

1. **Given** the wrapper pins the engine to a pushed commit through its `replace` statement, **When** the provider starts with debug logging enabled, **Then** the log contains one line naming the engine and the pinned version, so it can be matched to the commit that was pinned.
2. **Given** the wrapper replaces the engine with a folder on the developer's machine, **When** the provider starts with debug logging enabled, **Then** the log line says the engine comes from a local replacement and shows that location, instead of a version that does not exist.
3. **Given** the wrapper uses no `replace` statement and takes a normal released engine version, **When** the provider starts with debug logging enabled, **Then** the log line shows that released version.
4. **Given** the engine is replaced by another version, **When** the line is written, **Then** it shows both the version the wrapper asked for and the version actually used, so the replacement is visible.

---

### User Story 2 - No effect on normal use (Priority: P2)

Customers who do not enable debug logging must see no new output, and the line must not slow down or break provider start-up.

**Why this priority**: Customers run the provider in production pipelines. A new diagnostic line must never change what they see or how they are affected.

**Independent Test**: Run Terraform commands with the default log level and compare the output with the previous release: identical. Run with debug logging and confirm the line appears once per provider start.

**Acceptance Scenarios**:

1. **Given** debug logging is not enabled, **When** the provider starts, **Then** the version line does not appear anywhere in the output.
2. **Given** debug logging is enabled and a command performs many resource operations, **When** the provider runs, **Then** the line appears once per provider start, not once per operation.

---

### User Story 3 - Unknown version is reported, not hidden (Priority: P3)

If the build information needed to determine the version is missing (for example a binary built in an unusual way), the log line still appears and says the version is unknown.

**Why this priority**: A support engineer reading logs must be able to tell "unknown" apart from "the line was never written".

**Independent Test**: Run the provider from a build that carries no module information and confirm the line is present and says the version is unknown while the provider works normally.

**Acceptance Scenarios**:

1. **Given** the version cannot be determined, **When** the provider starts with debug logging enabled, **Then** the line is written with the version shown as unknown and the provider continues to start normally.

---

### Edge Cases

- The engine is replaced by a local folder: no version number exists, so the line shows that it is a local replacement and where it is, not an empty or invented version.
- The engine version is a development pseudo-version made from a commit time and hash (the usual form for a pinned feature branch): it is shown unchanged, so the commit hash can be read from it.
- The provider is started many times in one Terraform run (one per command): the line appears once per start.
- Reading the version fails or the information is missing: the provider starts normally and the line says the version is unknown.
- The line must not contain credentials, API keys or any configuration values.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: When the provider starts, it MUST write one debug-level log line stating the version of the OpenAPI provider engine that is part of the running build.
- **FR-002**: The version shown MUST be the one actually compiled in after the wrapper's `replace` statement is applied, not the version the wrapper originally requested.
- **FR-003**: When the engine was replaced, the line MUST also show the originally requested version, so a replacement can be seen at a glance.
- **FR-004**: When the replacement is a local folder, the line MUST say it is a local replacement and give its location, and MUST NOT show an invented version.
- **FR-005**: When the version cannot be determined, the line MUST still be written, with the version shown as unknown, and provider start-up MUST NOT fail or slow down because of it.
- **FR-006**: The line MUST NOT appear at the default log level, and the provider's visible output without debug logging MUST stay identical to today (no behavior change for existing users).
- **FR-007**: The line MUST be written once per provider start, not once per resource operation.
- **FR-008**: The line MUST NOT contain secrets, credentials or user configuration values.
- **FR-009**: The line MUST have a stable, searchable prefix so it can be found with a simple text search in logs.

### Key Entities

- **Engine version record**: the information shown in the log line: engine name, version in use, originally requested version (when replaced), and replacement location (when local).

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: In 100% of provider builds with debug logging enabled, the version line appears exactly once per provider start.
- **SC-002**: A developer can confirm which engine commit a provider binary contains from its debug log alone, in under 1 minute, without opening the wrapper's build files.
- **SC-003**: For a wrapper pinned to a pushed commit, the commit identifier in the log line matches the pinned commit in 100% of checked builds.
- **SC-004**: With debug logging off, 0 lines are added to the provider's output compared with the previous release.
- **SC-005**: Provider start-up time does not change in any way a user can measure.

## Assumptions

- The wrapper project builds the engine in as a module dependency and pins it with a `replace` statement (see `docs/testing_instaclustr_provider_with_local_fork.md`), so build information recorded in the binary reflects that replacement.
- "Debug line" means the provider's existing debug log level (the one shown with `TF_LOG=DEBUG`), not a new setting or a new command.
- The existing start-up line in the engine's own `main.go` is not enough: it prints a build-time label that the wrapper never sets, and the wrapper does not run that file.
- No change is made to the wrapper project; the feature lives in this repository only.
- Showing the version once at provider start is enough; no per-resource or per-request logging is wanted.
