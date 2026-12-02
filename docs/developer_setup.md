# Developer setup: build, test and distribution builds

How to set this project up on a workstation, build it, run every kind of test, and produce the distribution
(release) artifacts.

This repository is Instaclustr's fork of [terraform-provider-openapi](https://github.com/dikhan/terraform-provider-openapi).
It is a generic Terraform provider written in Go that configures itself at runtime from an OpenAPI (Swagger 2.0)
document. Instaclustr builds it into the Instaclustr Terraform provider, which reads the Cluster Management API (CMAPI)
Swagger document. The fork is built and maintained here only; changes are not merged back upstream.

> Everything in this guide was run on macOS (Apple Silicon) with Go 1.24.4 and Terraform 1.12.2 unless a section says
> otherwise. Parts that need Docker (integration tests, example APIs) were not run for this guide and are marked.

- [1. Prerequisites](#1-prerequisites)
- [2. Get the code](#2-get-the-code)
- [3. Build](#3-build)
- [4. Run the provider locally](#4-run-the-provider-locally)
- [5. Tests and quality checks](#5-tests-and-quality-checks)
- [6. Distribution builds](#6-distribution-builds)
- [7. Troubleshooting](#7-troubleshooting)
- [8. Cheat sheet](#8-cheat-sheet)

## 1. Prerequisites

| Tool | Version | Needed for |
|---|---|---|
| Git | any recent | everything |
| Go | `go.mod` says 1.17; CI uses 1.17.x. Builds and tests also work on newer Go (verified on 1.24.4) | build, tests |
| Terraform CLI | 0.12 or later (README). Verified with 1.12.2 | end-to-end tests, running the provider |
| GNU make | any | convenience targets |
| Docker + docker-compose | 17.09 / 1.16 or later (README) | integration tests and example APIs only |
| GoReleaser | **v1.6.3** (the version CI installs) | distribution builds only |
| Go 1.17, 1.18 or 1.19 | exactly this range | distribution builds only, see [section 6](#6-distribution-builds) |
| `golint`, `gosec` | latest | lint and security checks, see [section 5](#5-tests-and-quality-checks) |

Check what you have:

```sh
go version
terraform version
```

Keep new code compatible with Go 1.17: no generics, use `interface{}` rather than `any`.

## 2. Get the code

```sh
git clone git@github.com:instaclustr/terraform-provider-openapi.git
cd terraform-provider-openapi
```

Branches:

| Branch | Purpose |
|---|---|
| `master` | mirror of the upstream open source project (`dikhan`). Do not target it with fork changes. |
| `feature/instaclustr-releases` | the fork's integration branch. Open pull requests against it. |
| `bugfix/...`, `feature/...` | your working branches, prefixed with the type of change. Include the Jira key, for example `bugfix/ins-45117-...`. |

Pull request titles must follow the repository template so release notes are generated correctly, for example
`[BugFix: INS-12345] Short description` (see `.github/PULL_REQUEST_TEMPLATE.md`).

Dependencies are Go modules and are downloaded on first build or test. There is no separate install step.

## 3. Build

```sh
make build
```

This runs, with the version, commit and date stamped in:

```sh
CGO_ENABLED=0 go build -tags=netgo -ldflags='-s -w -extldflags "-static" -X ...version.Version=<version file> ...' -o terraform-provider-openapi
```

Result: a static binary `./terraform-provider-openapi` (about 18 MB) in the repository root. Check it:

```sh
./terraform-provider-openapi --help
# 2026/11/27 11:20:48 Running OpenAPI Terraform Provider v3.0.0-4c65cc62; Released on: ...
```

Notes:

- The version comes from the `version` file (currently `3.0.0`) plus the short commit.
- Two harmless lines (`semver.sh: ... integer expression expected`) are printed because the fork's latest tag is not
  a semantic version. See [troubleshooting](#7-troubleshooting).
- The binary is **not** in `.gitignore`. It shows up as an untracked file in `git status`; delete it or do not
  `git add .`.
- To build somewhere else: `go build -o /some/dir/terraform-provider-<name> .`

## 4. Run the provider locally

### How the provider decides what it is

The provider's name comes from the binary file name. A binary called `terraform-provider-<name>` becomes the
provider `<name>` and its resources are called `<name>_<resource>`. It then loads the OpenAPI document of the service
it should talk to:

| Setting | How |
|---|---|
| Swagger URL | environment variable `OTF_VAR_<name>_SWAGGER_URL`, or a plugin configuration file |
| Plugin configuration file | `~/.terraform.d/plugins/terraform-provider-openapi.yaml`, or the path in `OTF_VAR_<name>_PLUGIN_CONFIGURATION_FILE`. Format: [plugin_configuration_schema.md](plugin_configuration_schema.md) |
| Self-signed TLS on the API | `OTF_INSECURE_SKIP_VERIFY=true` (testing only) |

Instaclustr's provider is this binary built under the Instaclustr provider name and pointed at the CMAPI Swagger
document. Use your own CMAPI environment's Swagger URL where `<swagger-url>` appears below.

### Try a local build with Terraform (no install into `~/.terraform.d`)

Terraform's `dev_overrides` lets you use a freshly built binary without publishing it. The directory holds the binary
named `terraform-provider-<name>`.

```sh
mkdir -p ~/tf-dev/plugins
go build -o ~/tf-dev/plugins/terraform-provider-<name> .

cat > ~/tf-dev/terraformrc <<'EOF'
provider_installation {
  dev_overrides {
    "registry.terraform.io/hashicorp/<name>" = "/Users/<you>/tf-dev/plugins"
  }
  direct {}
}
EOF

export TF_CLI_CONFIG_FILE=~/tf-dev/terraformrc
export OTF_VAR_<name>_SWAGGER_URL=<swagger-url>
cd <a directory with your .tf files>
terraform plan
```

Terraform prints a warning that provider development overrides are in effect; that is expected, and `terraform init`
is not required for overridden providers. The source address in `dev_overrides` must match the provider source in your
configuration (`hashicorp/<name>` when the configuration has no `required_providers` block).

This exact flow, with the provider named `openapi` and a small stub API, was used to validate the INS-45117 fix
(`specs/INS-45117-lifecycle-ignore-changes/quickstart.md`).

### Installing into `~/.terraform.d/plugins`

`scripts/install.sh` (also `PROVIDER_NAME=<name> make install`) copies a build into Terraform's plugin directory using
a local source address. See [installing_openapi_provider.md](installing_openapi_provider.md). Not exercised for this guide.

### Example APIs (needs Docker)

`make local-env` starts the example APIs under `examples/` with docker-compose, and
`make run-terraform-example-swaggercodegen` / `make run-terraform-example-goa` run Terraform against them.
See [local_environment.md](local_environment.md). Not exercised for this guide.

## 5. Tests and quality checks

### What there is

| Kind | Location | Needs |
|---|---|---|
| Unit tests | `openapi/...`, `pkg/...`, `main_test.go` | Go only |
| Gray-box end-to-end (e2e) tests | `tests/e2e/` | Go + Terraform CLI. They start the provider in-process, stub APIs with `httptest`, and drive the real Terraform CLI. |
| Integration tests | `tests/integration/` | Go + Terraform CLI + Docker (they run against the example APIs from `make local-env`). Not run for this guide. |

### Unit tests

```sh
go test $(go list ./... | grep -v "examples\|vendor\|integration" | grep -v "/tests/e2e") -count=1
```

Run one package or one test:

```sh
go test ./openapi/ -count=1
go test ./openapi/ -run TestFindIgnoredAttributePaths -count=1 -v
```

`make unittest` runs `go test -v -cover` with a coverage profile in `coverage.txt` (gitignored), but its package list
**includes `tests/e2e`**, so it needs the Terraform CLI too (and hits the known failure below on Apple Silicon).

### End-to-end tests

```sh
go test ./tests/e2e/ -count=1
go test ./tests/e2e/ -run TestAcc_IgnoreChanges -count=1 -v      # one family
```

By default the test framework uses the `terraform` found on your `PATH`. To force a particular binary:

```sh
TF_ACC_TERRAFORM_PATH=/opt/homebrew/bin/terraform go test ./tests/e2e/ -count=1
```

**Known failure.** `TestAcc_ProviderConfiguration_PluginExternalFile_GraphiteTelemetry` pins Terraform `0.13.5` in
its own code (`TF_ACC_TERRAFORM_VERSION`), which has no Apple Silicon build, so the framework fails with
`no ZIP archive found for terraform ... darwin/arm64` and **aborts the whole package run**. With
`TF_ACC_TERRAFORM_PATH` pointing at a modern Terraform the test runs but fails on metric-order assertions written for
0.13.5. It fails the same way on unmodified code. Everything else passes (29 of 30 at the time of writing). Skip it
(Go 1.20+ has `-skip`):

```sh
go test ./tests/e2e/ -skip 'TestAcc_ProviderConfiguration_PluginExternalFile_GraphiteTelemetry' -count=1
```

On Linux CI with Terraform 0.13.x it behaves as designed.

### Integration tests (needs Docker)

```sh
make integration-test     # tears down and brings up docker-compose, then: TF_ACC=true go test ./tests/integration/...
make test-all             # make test + make integration-test (what CI runs)
```

Not run for this guide.

### Lint, vet, format and security

The Makefile's `make test` chains `fmt vet lint gosec unittest`. On a workstation with a newer Go than the project's,
**do not use it as is**:

- `make fmt` runs `gofmt -s -w` over the whole repository. With a newer gofmt it **rewrites seven unrelated files**
  (for example `openapi/provider_factory.go`) and pollutes your diff.
- `make lint` runs `go get -u golang.org/x/lint/golint`, which edits `go.mod`/`go.sum`.
- `make gosec` downloads gosec v2.3.0 with `curl | sh`.

Run the steps individually instead:

```sh
# format: check only the files you touched, never rewrite the repo
gofmt -l $(git diff --name-only -- '*.go')

# vet
go vet $(go list ./... | grep -v "examples\|vendor\|integration")
```

Install the linters **outside the module** so `go.mod` is untouched. Recent `golang.org/x/tools` needs a newer Go than
the project; Go 1.21+ can fetch it on demand with `GOTOOLCHAIN`:

```sh
mkdir -p ~/tools/bin && cd ~/tools          # any directory outside the repository
GOTOOLCHAIN=go1.26.0 GOBIN=~/tools/bin go install golang.org/x/lint/golint@latest
GOTOOLCHAIN=go1.26.0 GOBIN=~/tools/bin go install github.com/securego/gosec/v2/cmd/gosec@latest
```

Then from the repository:

```sh
~/tools/bin/golint -set_exit_status $(go list ./... | grep -v "examples\|vendor\|integration")
~/tools/bin/gosec -quiet openapi/...
~/tools/bin/gosec -quiet tests/...
```

The latest gosec is stricter than the v2.3.0 the Makefile pins. On the current code it reports exactly these
pre-existing findings, which are not regressions; only new ones matter:

| Location | Rule |
|---|---|
| `openapi/openapi_v2_security.go:8` | G101 potential hardcoded credentials (a constant name) |
| `openapi/plugin_config.go:98` | G706 log injection |
| `main.go:72` (reported twice) | G706 log injection |

### Before you open a pull request

```sh
gofmt -l $(git diff --name-only -- '*.go')                                  # prints nothing
go vet $(go list ./... | grep -v "examples\|vendor\|integration")           # clean
~/tools/bin/golint -set_exit_status $(go list ./... | grep -v "examples\|vendor\|integration")
go test $(go list ./... | grep -v "examples\|vendor\|integration" | grep -v "/tests/e2e") -count=1
go test ./tests/e2e/ -skip 'TestAcc_ProviderConfiguration_PluginExternalFile_GraphiteTelemetry' -count=1
~/tools/bin/gosec -quiet openapi/... ; ~/tools/bin/gosec -quiet tests/...  # only the baseline above
```

Say in the PR description which of `make test-all`'s steps you ran and why.

## 6. Distribution builds

"Distribution build" means the release artifacts: a static binary per platform, packaged and checksummed. CI
(`.travis.yml`) produces them with [GoReleaser](https://goreleaser.com/) using `.goreleaser.yml`:

| Setting | Value |
|---|---|
| Platforms | darwin, linux, windows × amd64, arm64 (6 targets) |
| Binary name | `terraform-provider-openapi_v<version>` |
| Build flags | `CGO_ENABLED=0`, `-a`, `-tags=netgo`, static link, version/commit/date stamped by `-ldflags` |
| Archives | `terraform-provider-openapi_<version>_<os>_<arch>.tar.gz` (`.zip` on Windows), each with `LICENSE` |
| Checksums | `terraform-provider-openapi_<version>_checksums.txt` |

### Quick check: does it compile for every platform?

No GoReleaser needed. This mirrors the build section of `.goreleaser.yml`:

```sh
mkdir -p /tmp/dist-check
for t in darwin/amd64 darwin/arm64 linux/amd64 linux/arm64 windows/amd64 windows/arm64; do
  os=${t%/*}; arch=${t#*/}; ext=""; [ "$os" = windows ] && ext=".exe"
  CGO_ENABLED=0 GOOS=$os GOARCH=$arch go build -a -tags=netgo \
    -o /tmp/dist-check/terraform-provider-openapi_${os}_${arch}$ext . && echo "OK   $t" || echo "FAIL $t"
done
```

All six build on Go 1.24.4.

### Full local distribution build (snapshot, publishes nothing)

```sh
# 1. GoReleaser, the version CI pins
GOBIN=~/tools/bin go install github.com/goreleaser/goreleaser@v1.6.3

# 2. Run it with a Go 1.17-1.19 toolchain, and no GOROOT override
go install golang.org/dl/go1.19.13@latest && go1.19.13 download     # installs ~/sdk/go1.19.13
unset GOROOT
export PATH="$HOME/sdk/go1.19.13/bin:$PATH" GOTOOLCHAIN=local

# 3. Snapshot release; the tag override is explained below
GORELEASER_CURRENT_TAG=v3.0.0 ~/tools/bin/goreleaser release --snapshot --rm-dist --skip-publish
```

Result in `dist/` (gitignored): six archives, `..._checksums.txt`, `artifacts.json`, `metadata.json`, and one folder
per platform with the raw binary. Snapshot versions look like `3.0.0-SNAPSHOT-<commit>`. Verified on Go 1.19.13: all six
archives were produced and the darwin_arm64 binary started and reported its stamped version. Delete `dist/` afterwards
(`rm -rf dist`).

Three things will bite you, all hit while writing this guide:

1. **Use Go 1.17-1.19 with GoReleaser v1.6.3.** That GoReleaser only recognises those Go versions
   (it matches `go version go1.1[6-9]`). On Go 1.20 or newer it wrongly decides Go is too old and **silently skips
   `darwin/arm64` and `windows/arm64`**, giving four platforms instead of six and no error. CI uses Go 1.17.x, so CI
   is not affected. Alternatively use a newer GoReleaser, which changes flags (`--rm-dist` became `--clean`).
2. **`GORELEASER_CURRENT_TAG`.** GoReleaser takes the version from the nearest git tag. In this fork the nearest tag
   to recent history is `instaclustr-fix-version`, which is not semantic versioning, and GoReleaser stops with
   `failed to parse tag ... as semver`. Set `GORELEASER_CURRENT_TAG=v3.0.0` (or the version you are testing) for local
   runs. Real releases are made from a semver tag.
3. **Unset `GOROOT`.** If your shell exports `GOROOT` (for example `/usr/local/go`), it overrides the Go 1.19 SDK
   and the build fails with `version "go1.24.4" does not match go tool version "go1.19.13"`.

### Real releases

Do not run these locally unless you are the releaser.

- CI (`.travis.yml`): on a push to `master`, `make release-version` tags the commit from the `version` file and runs
  GoReleaser with release notes (`GITHUB_TOKEN` required). PRs run `make test-all` first.
- Bump the `version` file (semantic versioning) in a PR titled `[NewRelease] vX.Y.Z`.
- Alpha versions: `RELEASE_ALPHA_VERSION=2.1.0 make release-alpha` creates and pushes tag `v2.1.0-alpha.1`;
  `make delete-release-alpha` removes it.
- Details: [release.md](release.md) (its "Go 1.12.4" prerequisite is out of date; use the table in section 1).

## 7. Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `make test` changes files you did not touch | `make fmt` with a newer gofmt reformats seven unrelated files | `git checkout -- <those files>`, then use the individual steps in section 5 |
| `make lint` fails with `golang.org/x/tools@... requires go >= 1.26` | the latest linter needs a newer Go than the project | install with `GOTOOLCHAIN`, outside the module (section 5) |
| `make lint` modifies `go.mod` | it runs `go get -u` inside the module | install the linter outside the repository |
| `semver.sh: ... integer expression expected` | the nearest tag, `instaclustr-fix-version`, is not semver | harmless for `make build`; matters for releases |
| `no ZIP archive found for terraform ... darwin/arm64` and the whole e2e run aborts | the Graphite telemetry test pins Terraform 0.13.5 | skip that test (section 5) |
| GoReleaser: `failed to parse tag ... as semver` | non-semver nearest tag | set `GORELEASER_CURRENT_TAG` |
| GoReleaser builds only 4 platforms | Go 1.20+ with GoReleaser v1.6.3 | use Go 1.17-1.19 |
| `version "go1.24.4" does not match go tool version "go1.19.13"` | `GOROOT` is exported in your shell | `unset GOROOT` |
| `terraform-provider-openapi` shows as untracked after `make build` | the binary is not gitignored | delete it or add it to your global ignore |
| e2e/integration tests cannot find Terraform | no Terraform CLI on `PATH` | install it or set `TF_ACC_TERRAFORM_PATH` |
| `could not read Username for 'https://github.com'` when pushing | no HTTPS credential available | push over SSH: `git@github.com:instaclustr/terraform-provider-openapi.git` |

## 8. Cheat sheet

```sh
# build
make build                                                        # ./terraform-provider-openapi
# test
go test $(go list ./... | grep -v "examples\|vendor\|integration" | grep -v "/tests/e2e") -count=1
go test ./tests/e2e/ -skip 'TestAcc_ProviderConfiguration_PluginExternalFile_GraphiteTelemetry' -count=1
go test ./openapi/ -run <TestName> -count=1 -v
# checks
gofmt -l $(git diff --name-only -- '*.go'); go vet $(go list ./... | grep -v "examples\|vendor\|integration")
# distribution snapshot (Go 1.17-1.19, GoReleaser v1.6.3)
unset GOROOT; GORELEASER_CURRENT_TAG=v3.0.0 goreleaser release --snapshot --rm-dist --skip-publish
```
