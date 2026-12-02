#!/usr/bin/env bash
# Sets up a local build of the Instaclustr Terraform provider (WRAPPER) that uses this
# repository (FORK). See docs/testing_instaclustr_provider_with_local_fork.md.
#
# What it does (the tracked go.mod/go.sum of the wrapper are never touched):
#   1. creates go.local.mod / go.local.sum in WRAPPER with a replace pointing at FORK
#   2. builds the provider into $T/plugins/terraform-provider-instaclustr
#   3. verifies the binary contains the local fork code
#   4. writes $T/terraformrc (dev_overrides) and $T/env.sh
#
# Usage:
#   scripts/setup_local_provider_test.sh [-w WRAPPER_DIR] [-t TEST_DIR] [-a IC_API_URL]
#   source "$T/env.sh"      # afterwards, in the shell where you run terraform
#
# Defaults: FORK = the repo containing this script
#           WRAPPER = sibling directory ../terraform-provider-instaclustr
#           T = ~/tf-local-test
set -euo pipefail

FORK="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WRAPPER="$(dirname "$FORK")/terraform-provider-instaclustr"
T="$HOME/tf-local-test"
API_URL=""

while getopts "w:t:a:h" opt; do
  case $opt in
    w) WRAPPER="$OPTARG" ;;
    t) T="$OPTARG" ;;
    a) API_URL="$OPTARG" ;;
    *) sed -n '2,17p' "${BASH_SOURCE[0]}"; exit 1 ;;
  esac
done

die() { echo "ERROR: $*" >&2; exit 1; }

command -v go >/dev/null        || die "go not found on PATH"
command -v terraform >/dev/null || echo "WARNING: terraform not found on PATH"
[ -f "$FORK/go.mod" ]           || die "FORK not a Go module: $FORK"
[ -f "$WRAPPER/go.mod" ]        || die "WRAPPER not found: $WRAPPER (use -w)"
[ -f "$WRAPPER/main.go" ]       || die "no main.go in $WRAPPER"

if [ -n "${GOROOT:-}" ] && [ "$(go env GOROOT)" != "$GOROOT" ]; then
  echo "WARNING: exported GOROOT ($GOROOT) differs from go env GOROOT ($(go env GOROOT))"
fi

echo "FORK    = $FORK  (branch: $(git -C "$FORK" branch --show-current 2>/dev/null || echo '?'))"
echo "WRAPPER = $WRAPPER"
echo "T       = $T"

# 1. alternate go.mod pointing at the local fork
cd "$WRAPPER"
cp go.mod go.local.mod
cp go.sum go.local.sum
go mod edit -modfile=go.local.mod \
  -replace="github.com/dikhan/terraform-provider-openapi/v3@v3.0.0=$FORK"

# keep the local files out of git status (idempotent)
EXCLUDE="$(git rev-parse --git-path info/exclude 2>/dev/null || true)"
if [ -n "$EXCLUDE" ]; then
  mkdir -p "$(dirname "$EXCLUDE")"
  for f in go.local.mod go.local.sum; do
    grep -qxF "$f" "$EXCLUDE" 2>/dev/null || echo "$f" >> "$EXCLUDE"
  done
fi

# 2. build
mkdir -p "$T/plugins" "$T/work"
BIN="$T/plugins/terraform-provider-instaclustr"
go build -modfile=go.local.mod -o "$BIN" main.go

# 3. verify the fork is linked in
if go version -m "$BIN" | grep terraform-provider-openapi | grep -q "=> $FORK"; then
  echo "OK: binary built from local fork"
else
  go version -m "$BIN" | grep terraform-provider-openapi || true
  die "binary does NOT use the local fork"
fi

# 4. terraform CLI config + env file
cat > "$T/terraformrc" <<EOF
provider_installation {
  dev_overrides { "registry.terraform.io/hashicorp/instaclustr" = "$T/plugins" }
  direct {}
}
EOF

{
  echo "export FORK=\"$FORK\""
  echo "export WRAPPER=\"$WRAPPER\""
  echo "export T=\"$T\""
  echo "export TF_CLI_CONFIG_FILE=\"$T/terraformrc\""
  if [ -n "$API_URL" ]; then
    echo "export IC_API_URL=\"$API_URL\""
  else
    echo "# IC_API_URL unset -> https://api.instaclustr.com (set it to use a stub or other environment)"
  fi
} > "$T/env.sh"

cat <<EOF

Done. Next:
  source "$T/env.sh"
  cd "$T/work" && terraform plan     # no 'terraform init' needed with dev_overrides

Rebuild after changing the fork:
  cd "$WRAPPER" && go build -modfile=go.local.mod -o "$BIN" main.go

Undo:
  rm "$WRAPPER/go.local.mod" "$WRAPPER/go.local.sum"; rm -rf "$T"
EOF
