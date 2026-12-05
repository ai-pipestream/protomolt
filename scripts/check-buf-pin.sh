#!/usr/bin/env bash
# Every Buf CLI pin in the repository must name the same version (#1061). The console
# generation scripts refuse any other CLI, so a worker image, CI job or document that
# pins a different Buf cannot run the repository's own checks with its toolchain. The
# version guards stay exact; this script only proves the pins agree.
#
# Pin sites, one version each:
#   - apps/console/scripts/proto-stubs.sh and coordination-contract.sh (buf_version=)
#   - .github/workflows/*.yml bufbuild/buf-action steps (version: '...')
#   - apps/agent-host/Dockerfile.workers (ARG BUF_IMAGE=bufbuild/buf:<version>@sha256:...)
#   - docs/operations/building.md, docs/transform/validation.md, docs/apps/console.md
#
# With a buf on the PATH, its reported version must match the pin as well, so the job
# that runs this check also proves it generates with the pinned CLI.
set -euo pipefail
repo_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
cd "$repo_dir"

expected=$(sed -n 's/^buf_version=\([0-9][0-9.]*\)$/\1/p' apps/console/scripts/proto-stubs.sh)
if [[ -z "$expected" ]]; then
  echo "check-buf-pin: apps/console/scripts/proto-stubs.sh has no buf_version= pin" >&2
  exit 1
fi
status=0
# $1 file, $2 what the pin is, $3... every version string found at that site
check() {
  local file=$1 what=$2
  shift 2
  if [[ $# -eq 0 ]]; then
    echo "check-buf-pin: $file: no $what found" >&2
    status=1
    return
  fi
  local found
  for found in "$@"; do
    if [[ "$found" != "$expected" ]]; then
      echo "check-buf-pin: $file: $what is $found, expected $expected" >&2
      status=1
    fi
  done
}

mapfile -t versions < <(sed -n 's/^buf_version=\([0-9][0-9.]*\)$/\1/p' apps/console/scripts/coordination-contract.sh)
check apps/console/scripts/coordination-contract.sh "buf_version pin" "${versions[@]}"

for workflow in .github/workflows/*.yml; do
  if grep -q 'bufbuild/buf-action' "$workflow"; then
    # A version belongs only to its action step. Report an omitted pin even
    # when another Buf step in the same workflow has a valid version.
    mapfile -t versions < <(awk '
      /^[[:space:]]*- / {
        if (buf && !pinned) print "missing"
        buf = pinned = 0
      }
      /^[[:space:]]*(- )?uses: bufbuild\/buf-action@/ { buf = 1 }
      buf && $1 == "version:" {
        gsub(/[\047"]/, "", $2)
        print $2
        pinned = 1
      }
      END { if (buf && !pinned) print "missing" }
    ' "$workflow")
    check "$workflow" "buf-action version" "${versions[@]}"
  fi
done

mapfile -t versions < <(sed -n 's/^ARG BUF_IMAGE=bufbuild\/buf:\([0-9][0-9.]*\)@sha256:[0-9a-f]\{64\}$/\1/p' apps/agent-host/Dockerfile.workers)
check apps/agent-host/Dockerfile.workers "BUF_IMAGE tag" "${versions[@]}"

mapfile -t versions < <(grep -oE '(buf|\[buf\]\([^)]+\)|pins|pinned at) [0-9]+\.[0-9]+\.[0-9]+' docs/operations/building.md | grep -oE '[0-9]+\.[0-9]+\.[0-9]+')
check docs/operations/building.md "documented buf version" "${versions[@]}"
mapfile -t versions < <(grep -oE 'buf [0-9]+\.[0-9]+\.[0-9]+' docs/apps/console.md | grep -oE '[0-9]+\.[0-9]+\.[0-9]+')
check docs/apps/console.md "documented buf version" "${versions[@]}"
mapfile -t versions < <(grep -oE 'Buf CLI[^|]*\| `[0-9]+\.[0-9]+\.[0-9]+`' docs/transform/validation.md | grep -oE '[0-9]+\.[0-9]+\.[0-9]+')
check docs/transform/validation.md "Buf CLI table row" "${versions[@]}"

if command -v buf >/dev/null 2>&1; then
  installed=$(buf --version)
  if [[ "$installed" != "$expected" ]]; then
    echo "check-buf-pin: buf on PATH is $installed, pins say $expected" >&2
    status=1
  fi
fi

if [[ $status -eq 0 ]]; then
  echo "check-buf-pin: every Buf pin is $expected"
fi
exit $status
