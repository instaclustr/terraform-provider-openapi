# Quickstart: validating the engine version log line

1. Unit tests: `go test ./openapi/ -run 'EngineVersion|ProviderOpenAPI' -count=1`.
2. Throwaway wrapper check (no network needed for the local case): create a module that requires `github.com/dikhan/terraform-provider-openapi/v3 v3.0.0`, replaces it with this checkout and imports `openapi`; build it, point a Terraform config at the binary and run `TF_LOG=DEBUG terraform plan 2>&1 | grep "OpenAPI provider engine"`. Expected: one line with `version=(devel)` and `(local replacement)`.
3. Real wrapper, pushed commit: follow section 8 of `docs/testing_instaclustr_provider_with_local_fork.md` to pin the pseudo-version, build the wrapper and run the same `grep`. Expected: `version=<the pinned pseudo-version> requested=v3.0.0 replaced_by=github.com/instaclustr/terraform-provider-openapi/v3`, and the hash in the line equals the pinned commit (SC-003). This step also confirms the one case not verified in research.md.
4. Without debug logging: run `terraform plan` with `TF_LOG` unset; the grep finds nothing (FR-006).
5. Several resource operations in one run: the grep finds a single line per provider process (FR-007).
6. Regression: `go vet ./openapi/`, `gofmt -l` on touched files, `go test` for all packages except `tests/integration`.
