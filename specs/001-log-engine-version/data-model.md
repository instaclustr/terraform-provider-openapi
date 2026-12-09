# Data Model: engine version record

No persisted data. The only concept is the information rendered in the log line.

| Field | Source | Notes |
|---|---|---|
| module | constant `github.com/dikhan/terraform-provider-openapi/v3` | the engine module path as the wrapper imports it |
| version in use | `debug.Module.Replace.Version` when replaced, otherwise `debug.Module.Version` | pseudo-versions are printed unchanged |
| requested version | `debug.Module.Version` | printed only when the module was replaced |
| replaced by | `debug.Module.Replace.Path` | a module path, or a folder for a local replacement |
| local flag | `Replace.Version` is empty or `(devel)` | adds `(local replacement)` |

Rules:
- The line is built by a pure function of `*debug.BuildInfo` and an `ok` flag; it never panics on nil or empty data (FR-005).
- When the engine is the main module (`Main.Path` equals the module path), `Main.Version` is used and `(main module)` is appended.
- Missing information gives `version=unknown`; the line is always written.
- The line contains module paths, versions and at most one folder path; no configuration values (FR-008).
