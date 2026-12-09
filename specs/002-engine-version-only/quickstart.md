# Quickstart: validating the version-only line

1. Unit tests: `go test ./openapi/ -run 'EngineVersion|ProviderLogsEngineVersion' -count=1`; the table asserts the shapes in `contracts/log-line.md`.
2. Throwaway wrapper, local folder (no network): a module that requires the engine and replaces it with this checkout; build and run it. Expected: `OpenAPI provider engine: version=(devel)` and nothing after it; `go version -m <binary>` shows the folder if you need it.
3. Real wrapper, pushed commit: push the implementation branch, compute the pseudo-version of its tip (`v3.0.1-0.<UTC time>-<12 hash characters>`, see section 8 of `docs/testing_instaclustr_provider_with_local_fork.md` on the speckit branch), put it in the wrapper's `replace`, build, run with `TF_LOG=DEBUG` and `grep "OpenAPI provider engine"`. Expected: `version=` followed by exactly the pseudo-version you pinned, and no other version-like value (SC-001, SC-002). The pinned commit must contain `openapi/engine_version.go`.
4. Without debug logging: the grep finds nothing (SC-004).
5. Regression: `go vet ./openapi/`, `gofmt -l` on touched files, `go test` for all packages except `tests/integration`.
