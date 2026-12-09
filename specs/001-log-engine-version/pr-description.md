## Description

Adds one `[DEBUG]` log line, written when the provider schema is created, that states which version of the OpenAPI provider engine (this repository) is compiled into the running provider binary. Wrapper projects such as `terraform-provider-instaclustr` pin the engine with a `replace` statement; until now nothing in the logs said which version that resolved to (the only version line is in `main.go`, which wrappers never run, and it prints a build-time label that defaults to `dev`).

The version comes from the build information Go records in the binary, so it reflects the `replace` exactly as applied. Line shapes:

| Build | Line |
|---|---|
| released, no `replace` | `OpenAPI provider engine: version=v3.0.0` |
| `replace` to a pushed commit | `OpenAPI provider engine: version=<pseudo-version> requested=v3.0.0 replaced_by=<module>` |
| `replace` to a local folder | `OpenAPI provider engine: version=(devel) requested=v3.0.0 replaced_by=<folder> (local replacement)` |
| the engine's own binary | `OpenAPI provider engine: version=(devel) (main module)` |
| build information missing | `OpenAPI provider engine: version=unknown` |

## Customer impact

None without debug logging: the line is only written at debug level, once per provider start, and carries module paths and versions only (no configuration values or credentials). Search with `TF_LOG=DEBUG terraform plan 2>&1 | grep "OpenAPI provider engine"`.

## Changes

- `openapi/engine_version.go`: pure function `engineVersionLogLine(info, ok)`, nil-safe.
- `openapi/provider.go`: one call in `CreateSchemaProviderFromServiceConfiguration`, after the cached-provider early return.
- Tests: `openapi/engine_version_test.go` (all line shapes, unknown cases, no leaking of build settings) and `TestProviderLogsEngineVersionOnce` in `openapi/provider_test.go` (debug marker, once per provider start).
- `docs/using_openapi_provider.md`: how to find and read the line.

## Testing

- `go vet ./openapi/ ./tests/e2e/` clean; `gofmt -l` clean on the touched files.
- `go test` passes for all packages except `tests/integration`; `tests/e2e` passes with `-skip GraphiteTelemetry` (that test needs to download the Terraform CLI and aborts the package without it; it fails the same way without this change).
- Throwaway wrapper with a local `replace`: three provider creations printed exactly one line, `version=(devel) requested=v3.0.0 replaced_by=<folder> (local replacement)`, matching `go version -m`.
- Not yet verified: a `replace` to a pushed commit against the real wrapper (needs this branch pushed); see `specs/001-log-engine-version/quickstart.md` step 3.
- `make test` was not used: `make fmt` reformats unrelated files and `make lint` runs `go get -u`. `golint` and `gosec` are not installed on the machine used.

## Type of change

- [ ] New feature (change that adds new functionality)
- [ ] Bug-fix (change that fixes current functionality)
- [x] Tech debt (enhances the current functionality)
- [ ] New release (pumps the version)

🤖 Generated with [Claude Code](https://claude.com/claude-code)
