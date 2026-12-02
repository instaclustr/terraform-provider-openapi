# Testing the Instaclustr provider with a local version of the open api provider

How to take a change made in this repository (the Instaclustr fork of `terraform-provider-openapi`), build the
Instaclustr Terraform provider with it, and prove with a real `terraform` run that the change behaves as intended,
before anything is merged or released.

Repositories involved:

| Repository | Role | Path used in this guide |
|---|---|---|
| `terraform-provider-openapi` (this repo, the **fork**) | the generic engine: turns the CMAPI Swagger document into Terraform resources and does the create/read/update/delete calls | `$FORK` |
| `terraform-provider-instaclustr` (the **wrapper**) | a 36 line `main.go` that imports the fork, points it at the CMAPI Swagger URL and serves it as the `instaclustr` provider | `$WRAPPER` |

```sh
export FORK=/Users/<you>/Documents/Development/Instaclustr/source/terraform-provider-openapi
export WRAPPER=/Users/<you>/Documents/Development/Instaclustr/source/terraform-provider-instaclustr
```

> Everything below was run on macOS (Apple Silicon) with Go 1.24.4 and Terraform 1.12.2, using a local stub API.
> **Not tested:** a run against the real Instaclustr API. The wrapper's provider arguments (credentials) were not
> examined; see [section 6](#6-running-against-the-real-instaclustr-api).

- [1. How the wrapper uses the fork](#1-how-the-wrapper-uses-the-fork)
- [2. Prerequisites](#2-prerequisites)
- [3. Point the wrapper at your local fork](#3-point-the-wrapper-at-your-local-fork)
- [4. Build and check the binary](#4-build-and-check-the-binary)
- [5. Test with Terraform against a stub API](#5-test-with-terraform-against-a-stub-api)
- [6. Running against the real Instaclustr API](#6-running-against-the-real-instaclustr-api)
- [7. Day-to-day loop](#7-day-to-day-loop)
- [8. Sharing the change: pin a pushed commit](#8-sharing-the-change-pin-a-pushed-commit)
- [9. Troubleshooting](#9-troubleshooting)
- [10. Cheat sheet](#10-cheat-sheet)

## 1. How the wrapper uses the fork

`$WRAPPER/go.mod` contains:

```
require  github.com/dikhan/terraform-provider-openapi/v3 v3.0.0
replace  github.com/dikhan/terraform-provider-openapi/v3 v3.0.0 =>
         github.com/instaclustr/terraform-provider-openapi/v3 v3.0.1-0.20250228052515-445543699e6b
```

- The wrapper imports the **upstream** module path, and `replace` swaps in the **fork** at one exact commit
  (`445543699e6b`, the tip of the fork's `feature/instaclustr-releases` branch when it was last bumped).
- So a change in the fork reaches the Instaclustr provider only when that `replace` points at it. To test locally you
  change **only that one `replace` line**. Nothing else in `go.mod` moves.
- At runtime the wrapper downloads the Swagger document from
  `$IC_API_URL/cluster-management/v2/swagger-for-terraform.yaml` (default `https://api.instaclustr.com`) every time the
  provider process starts. `IC_API_URL` is the only knob, which is what makes a local stub API possible.

## 2. Prerequisites

| Need | Notes |
|---|---|
| Go 1.23 or later | the wrapper's `go.mod` says `go 1.23.0`. The fork itself targets Go 1.17 and compiles fine under a newer Go. |
| Terraform CLI | any recent version. Verified with 1.12.2. |
| Both repositories cloned | any location; this guide uses `$FORK` and `$WRAPPER` |
| Python 3 | only for the stub API in section 5 |
| Your fork checkout on the branch you want to test | `git -C $FORK branch --show-current`. Uncommitted edits are picked up too. |

If your shell exports `GOROOT`, make sure it matches the Go you are using (`go env GOROOT`).

## 3. Point the wrapper at your local fork

Three ways, all verified. They change the same single line.

The change to `$WRAPPER/go.mod`, line 80:

```diff
-replace github.com/dikhan/terraform-provider-openapi/v3 v3.0.0 => github.com/instaclustr/terraform-provider-openapi/v3 v3.0.1-0.20250228052515-445543699e6b
+replace github.com/dikhan/terraform-provider-openapi/v3 v3.0.0 => /Users/<you>/Documents/Development/Instaclustr/source/terraform-provider-openapi
```

A directory replacement needs no `go.sum` changes and always uses the files currently on disk.

### Option 1 (recommended): an alternate go.mod file with `-modfile`

The tracked `go.mod` and `go.sum` are never touched, so a local path cannot be committed by accident.

```sh
cd $WRAPPER
cp go.mod go.local.mod && cp go.sum go.local.sum
go mod edit -modfile=go.local.mod \
  -replace=github.com/dikhan/terraform-provider-openapi/v3@v3.0.0=$FORK
printf 'go.local.mod\ngo.local.sum\n' >> .git/info/exclude      # keep them out of git status
```

Every Go command that should use the fork then needs `-modfile=go.local.mod`
(`go build`, `go vet`, `go run`, `go test`).

### Option 2: edit `go.mod` directly

```sh
cd $WRAPPER
go mod edit -replace=github.com/dikhan/terraform-provider-openapi/v3@v3.0.0=$FORK
# ... test ...
git checkout go.mod go.sum        # undo when finished
```

Simplest, but `go.mod` now holds a path that only exists on your machine. Do not commit it.

### Option 3: a Go workspace

```sh
cd $WRAPPER
go work init . $FORK
printf 'go.work\ngo.work.sum\n' >> .git/info/exclude
```

Plain `go build` then uses the fork. The workspace overrides the `replace` in `go.mod` for every Go command in that
directory, which is easy to forget. Switch it off with `GOWORK=off`, or delete `go.work`.

## 4. Build and check the binary

Terraform finds a development provider by file name, so name the binary `terraform-provider-instaclustr`.
`bin/` is already in the wrapper's `.gitignore`.

```sh
cd $WRAPPER
mkdir -p bin
go build -modfile=go.local.mod -o bin/terraform-provider-instaclustr main.go     # option 1
# go build -o bin/terraform-provider-instaclustr main.go                         # options 2 and 3
```

**Check that the binary really contains the fork code.** A binary that silently kept the pinned version is the most
common mistake:

```sh
go version -m bin/terraform-provider-instaclustr | grep terraform-provider-openapi
```

| What you see | Meaning |
|---|---|
| `=> /Users/<you>/.../terraform-provider-openapi (devel)` | built from your local checkout (options 1 and 2) |
| `dep github.com/dikhan/terraform-provider-openapi/v3 (devel)` | built from your local checkout via the workspace (option 3) |
| `=> github.com/instaclustr/terraform-provider-openapi/v3 v3.0.1-0.20250228052515-445543699e6b` | **still the pinned version**, your change is not in it |

You can also look for a function that only exists in your change (replace the name with one of yours):

```sh
go tool nm bin/terraform-provider-instaclustr | grep -c findIgnoredAttributePaths     # 1 = linked in, 0 = absent
```

The wrapper has no tests of its own; `go vet -modfile=go.local.mod ./...` is its only static check (passes).
Run the fork's unit tests in the fork (`cd $FORK && go test ./openapi/...`).

## 5. Test with Terraform against a stub API

The provider only needs something that serves a Swagger document at
`<IC_API_URL>/cluster-management/v2/swagger-for-terraform.yaml` and the resource endpoints it describes. A tiny
stub gives you full control: you can see exactly which request bodies the provider sends, and you can change values
on the "API side" to imitate edits made in the Instaclustr console.

### 5.1 Create the scratch directory and the stub

```sh
export T=~/tf-local-test
mkdir -p $T/plugins $T/work
# the Swagger template (host is filled in by the stub): a cdn resource with `label` and `node_size`
cp $FORK/tests/e2e/data/gray_box_test_data/ignore-changes/openapi.yaml $T/swagger.tmpl
cp $WRAPPER/bin/terraform-provider-instaclustr $T/plugins/

cat > $T/stub_api.py <<'EOF'
# Minimal stub API for testing a provider build.
#  - serves the swagger document at any path ending in swagger-for-terraform.yaml
#  - stores one "cdn" at /v1/cdns; every PUT body (an update, not the initial create) is appended to the log file
#  - POST /_console changes values on the stored cdn, imitating an edit made outside Terraform
import json, sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
PORT = int(sys.argv[1]); SWAGGER = open(sys.argv[2]).read(); LOG = sys.argv[3]
open(LOG, "w").close()      # create (or empty) the log at startup; a PUT appends one JSON line to it
state = {"cdn": None}
class H(BaseHTTPRequestHandler):
    def log_message(self, *a): pass
    def _send(self, code, body=None):
        self.send_response(code); self.send_header("Content-Type", "application/json"); self.end_headers()
        if body is not None: self.wfile.write(json.dumps(body).encode())
    def _body(self):
        n = int(self.headers.get("Content-Length", 0)); return json.loads(self.rfile.read(n) or b"{}")
    def do_GET(self):
        if self.path.endswith("swagger-for-terraform.yaml"):
            self.send_response(200); self.end_headers()
            self.wfile.write((SWAGGER % ("127.0.0.1:%d" % PORT)).encode()); return
        if state["cdn"] is None: return self._send(404)
        self._send(200, state["cdn"])
    def do_POST(self):
        b = self._body()
        if self.path == "/_console":
            state["cdn"].update(b); return self._send(200, state["cdn"])
        b["id"] = "someid"; state["cdn"] = b; self._send(201, b)
    def do_PUT(self):
        b = self._body()
        with open(LOG, "a") as f: f.write(json.dumps(b, sort_keys=True) + "\n")
        b["id"] = "someid"; state["cdn"] = b; self._send(200, b)
    def do_DELETE(self):
        state["cdn"] = None; self._send(204)
ThreadingHTTPServer(("127.0.0.1", PORT), H).serve_forever()
EOF

python3 $T/stub_api.py 18090 $T/swagger.tmpl $T/puts.log &      # leave running; stop it later with: pkill -f stub_api.py
```

### 5.2 Tell Terraform to use your build

`dev_overrides` makes Terraform use the binary in a directory instead of downloading a provider. No `terraform init`
is needed.

```sh
cat > $T/terraformrc <<EOF
provider_installation {
  dev_overrides { "registry.terraform.io/hashicorp/instaclustr" = "$T/plugins" }
  direct {}
}
EOF
export TF_CLI_CONFIG_FILE=$T/terraformrc
export IC_API_URL=http://127.0.0.1:18090
```

Terraform prints a warning that development overrides are in effect; that is expected.
The resource type is `instaclustr_cdn_v1` (provider name `instaclustr` + the resource name from the Swagger
document).

### 5.3 Run the scenario

Scenario for the INS-45117 change (`lifecycle { ignore_changes }`), run with `terraform apply -refresh=false`
because that is the hardest case: the state is stale compared to the API.

```sh
cd $T/work

# 1. create
cat > main.tf <<'EOF'
resource "instaclustr_cdn_v1" "my_cdn" {
  label     = "a"
  node_size = "small"
}
EOF
terraform apply -auto-approve

# 2. someone changes node_size in the console, outside Terraform
curl -s -X POST localhost:18090/_console -d '{"node_size":"xlarge"}'

# 3. update label; node_size is ignored in the configuration
cat > main.tf <<'EOF'
resource "instaclustr_cdn_v1" "my_cdn" {
  label     = "b"
  node_size = "large"
  lifecycle {
    ignore_changes = [node_size]
  }
}
EOF
terraform apply -refresh=false -auto-approve

# 4. what did the API receive?
cat $T/puts.log
```

`puts.log` only records **updates (PUT)**. The create in step 1 is a POST and is not logged, so the file is empty until
step 3 has run. An empty file after step 3 means no update request was sent (for example the plan was empty); a missing
file means the stub is not the one Terraform talked to (see the troubleshooting table).

Expected with the INS-45117 change built in: `{"label": "b", "node_size": "xlarge"}`. The console value survives.

### 5.4 Compare with the pinned (unfixed) provider

Build the wrapper again with its original `go.mod` (no `-modfile`), put that binary in a second directory, and
point a second CLI config at it:

```sh
cd $WRAPPER && go build -o $T/plugins-pinned/terraform-provider-instaclustr main.go    # mkdir the directory first
sed "s|$T/plugins|$T/plugins-pinned|" $T/terraformrc > $T/terraformrc.pinned
# repeat section 5.3 with TF_CLI_CONFIG_FILE=$T/terraformrc.pinned, a fresh work directory,
# and a fresh stub (stop and restart it so its state and puts.log are empty)
```

Result observed on the unfixed pin `445543699e6b`: `{"label": "b", "node_size": "large"}`. The configured value
overwrote the console's `xlarge`, which is the bug. Side by side:

| Build of the wrapper | PUT received by the API |
|---|---|
| local fork (INS-45117 change) | `{"label": "b", "node_size": "xlarge"}` |
| pinned `445543699e6b` | `{"label": "b", "node_size": "large"}` |

### 5.5 Clean up

```sh
cd $T/work && terraform destroy -auto-approve
pkill -f stub_api.py
unset TF_CLI_CONFIG_FILE IC_API_URL
```

### 5.6 Using the stub for other scenarios

The stub speaks the Swagger in `tests/e2e/data/gray_box_test_data/`. Any of the sibling directories
(for example `ignore-changes-nested/`, with a nested `settings` object) can be used the same way: copy its
`openapi.yaml` to `swagger.tmpl` and write matching `.tf` files. For a different kind of change, adapt the stub or
the Swagger file; the stub is only 33 lines.

## 6. Running against the real Instaclustr API

Leave `IC_API_URL` unset and the wrapper fetches `https://api.instaclustr.com/cluster-management/v2/swagger-for-terraform.yaml`
(set `IC_API_URL` to target another environment, for example a locally running API). The `dev_overrides` setup from
section 5.2 is the same.

This guide did **not** test that: the provider's credential arguments and the shape of real cluster resources were
not examined. Use a test account or a non-production environment, and review `terraform plan` before every apply.
Anything destructive that the change under test could influence (updates to real clusters) should be tried on
throwaway clusters first.

## 7. Day-to-day loop

```sh
# edit code in $FORK, then:
cd $FORK && go test ./openapi/ -count=1                       # fork unit tests
cd $WRAPPER && go build -modfile=go.local.mod -o $T/plugins/terraform-provider-instaclustr main.go
cd $T/work && terraform plan                                    # or apply, as in 5.3
```

- The fork is compiled fresh on every wrapper build, so there is nothing to publish or copy between the repositories.
- Restart nothing: Terraform starts a new provider process per command. Restart the stub only to reset its state.
- Before you consider the change done, run the fork's own quality gates (see `docs/developer_setup.md`).

## 8. Sharing the change: pin a pushed commit

A local path only works on your machine. To let a colleague (or a CI build of the wrapper) test the same code, push
the fork branch and pin its commit. Go needs a pseudo-version for it:

```
v3.0.1-0.<commit time, UTC, YYYYMMDDHHMMSS>-<first 12 characters of the commit hash>
```

```sh
cd $FORK
c=$(git rev-parse HEAD)
echo "v3.0.1-0.$(TZ=UTC git log -1 --format=%cd --date=format-local:%Y%m%d%H%M%S $c)-${c:0:12}"
```

(`v3.0.1-0` comes from the fork's latest tag `v3.0.0`.) For the INS-45117 branch that gave
`v3.0.1-0.20261126033049-4c65cc62057e`. Use it in the wrapper:

```diff
-replace github.com/dikhan/terraform-provider-openapi/v3 v3.0.0 => github.com/instaclustr/terraform-provider-openapi/v3 v3.0.1-0.20250228052515-445543699e6b
+replace github.com/dikhan/terraform-provider-openapi/v3 v3.0.0 => github.com/instaclustr/terraform-provider-openapi/v3 v3.0.1-0.20261126033049-4c65cc62057e
```

```sh
cd $WRAPPER
go mod edit -modfile=go.local.mod \
  -replace=github.com/dikhan/terraform-provider-openapi/v3@v3.0.0=github.com/instaclustr/terraform-provider-openapi/v3@<pseudo-version>
GOFLAGS=-mod=mod go build -modfile=go.local.mod -o bin/terraform-provider-instaclustr main.go
```

Go downloads the module from GitHub and `go.local.sum` gains two lines for it (a `h1:` line and a `/go.mod h1:` line).
Verified with the commit above. Rules:

- The commit must exist on GitHub. Pushing the branch is enough; if the branch is later deleted or rewritten and the
  commit becomes unreachable, the pin stops resolving.
- Amending, rebasing or squashing changes the hash, so the pseudo-version has to be recomputed.
- A feature-branch pin is for testing only. **For a real release, re-pin to the commit on `feature/instaclustr-releases`
  after the pull request is merged**, then change `VERSION` in the wrapper's `Makefile` through its release process
  (the wrapper's CircleCI builds and signs the release when a `v*` tag is pushed). That release flow was read, not run.

## 9. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `go version -m` still shows `…20250228052515-445543699e6b` | built without `-modfile=go.local.mod` (option 1), or the `replace` edit was reverted. Rebuild with the flag. |
| `go: updates to go.mod needed` or `missing go.sum entry` | add `GOFLAGS=-mod=mod` for the first build (pseudo-version pin), or run `go mod tidy -modfile=go.local.mod` if you added a dependency in the fork |
| `version "go1.24.x" does not match go tool version` | an exported `GOROOT` points at a different Go than the `go` on your `PATH` |
| `terraform plan` says it cannot find the provider | the binary must be named exactly `terraform-provider-instaclustr` and the `dev_overrides` key must be `registry.terraform.io/hashicorp/instaclustr` (the source of a configuration without `required_providers`) |
| `Failed to initialize the terraform provider` / connection refused | the stub is not running or `IC_API_URL` is wrong. The provider fetches Swagger at startup, so every Terraform command needs the API reachable. |
| address already in use when starting the stub | pick another port (and update `IC_API_URL`), or `pkill -f stub_api.py` |
| `puts.log` does not exist or stays empty | (a) `$T` was not set in the shell that started the stub, so the log path became `/puts.log`: run `echo $T`, then restart the stub. (b) Stub started with an older copy of the script that only created the file on the first PUT: restart it with the script from section 5.1. (c) Only the create has run: the log records updates, not the initial POST. (d) `IC_API_URL` points at another port than the stub, so Terraform never reached it: check `echo $IC_API_URL` and `curl -s localhost:18090/cluster-management/v2/swagger-for-terraform.yaml \| head -3`. |
| stale results between runs | restart the stub and delete `terraform.tfstate*` in the work directory |
| `zsh: no matches found: terraform.tfstate*` | harmless in zsh when no state file exists yet |
| `go.work` makes unrelated Go commands use the fork | `GOWORK=off`, or remove `go.work` |
| a local path ended up in a commit | `git checkout go.mod go.sum` in the wrapper and use option 1 next time |

## 10. Cheat sheet

```sh
export FORK=...; export WRAPPER=...; export T=~/tf-local-test

# point the wrapper at the fork (tracked files untouched)
cd $WRAPPER && cp go.mod go.local.mod && cp go.sum go.local.sum
go mod edit -modfile=go.local.mod -replace=github.com/dikhan/terraform-provider-openapi/v3@v3.0.0=$FORK
go build -modfile=go.local.mod -o $T/plugins/terraform-provider-instaclustr main.go
go version -m $T/plugins/terraform-provider-instaclustr | grep terraform-provider-openapi    # expect "=> $FORK (devel)"

# run
python3 $T/stub_api.py 18090 $T/swagger.tmpl $T/puts.log &
export TF_CLI_CONFIG_FILE=$T/terraformrc IC_API_URL=http://127.0.0.1:18090
cd $T/work && terraform apply -auto-approve

# undo
pkill -f stub_api.py; unset TF_CLI_CONFIG_FILE IC_API_URL; rm $WRAPPER/go.local.mod $WRAPPER/go.local.sum
```
