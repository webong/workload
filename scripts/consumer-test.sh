#!/usr/bin/env bash
set -euo pipefail

# Runs integration/testdata/consumer as an outside application: a fresh module in a
# temporary directory outside this repository, built against a released workload from
# the public Go module proxy (the latest release unless WORKLOAD_CONSUMER_VERSION names
# one). Nothing in this checkout is compiled into it.
engine="${1:-docker}"
case "$engine" in docker|podman|apple-container) ;; *) printf 'usage: %s [docker|podman|apple-container]\n' "$0" >&2; exit 2 ;; esac
version="${WORKLOAD_CONSUMER_VERSION:-latest}"
root="$(cd "$(dirname "$0")/.." && pwd)"
dir="$(mktemp -d "${TMPDIR:-/tmp}/workload-consumer.XXXXXXXX")"
trap 'rm -rf "$dir"' EXIT

cp "$root/integration/testdata/consumer/main.go" "$dir/"
cd "$dir"
export GOFLAGS=-mod=mod GOPROXY=https://proxy.golang.org GONOSUMDB= GOPRIVATE= GOWORK=off
go mod init example.test/consumer >/dev/null 2>&1
go get "github.com/webong/workload@$version"
if grep -q '=>' go.mod; then
  printf 'consumer module has a replace directive:\n' >&2
  cat go.mod >&2
  exit 1
fi
go list -m all
go vet .
go build -o consumer .
./consumer -engine "$engine"
