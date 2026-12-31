#!/usr/bin/env bash
# Exercise distinct workflow invocations against local Forgejo and GitHub repositories.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_OBJECT_DIRECTORY GIT_COMMON_DIR
export GIT_ALLOW_PROTOCOL=file GITHUB_REPOSITORY_SLUG=local/test GITHUB_FORWARD_TOKEN=fixture
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
git init -q -b main "$scratch/forgejo"
cd "$scratch/forgejo"
git config user.name "Forward test"
git config user.email "forward@example.invalid"
git commit -q --allow-empty -m "Initially mirrored"
base=$(git rev-parse HEAD)
git clone -q --bare . "$scratch/github"
git clone -q . "$scratch/checkout"
cd "$scratch/checkout"
source "$here/github-main.sh"
git config "url.$scratch/github.insteadOf" "$GITHUB_URL"

# Only the REST API is simulated. Save the PR creation time between processes.
curl() {
  local out='' method='' body='' result status=200 url=${!#}
  while [ "$#" -gt 0 ]; do
    case "$1" in
      -o) out=$2; shift ;;
      -X) method=$2; shift ;;
      --data) body=${2#@}; shift ;;
    esac
    shift
  done
  case "$method $url" in
    'GET '*/pulls\?state=open\&base=main\&head=local:forward/main)
      if [ ! -f opened ]; then
        result='[]'
      elif [ -f stale-list ]; then
        if [ -f moved-ref ]; then
          git -C ../github update-ref refs/heads/forward/main "$(git rev-parse HEAD^)"
        fi
        result=$(jq -s '.' stale-list)
      else
        result=$(jq -s '.' current-pr)
      fi
      if [ -f fail-list ]; then status=503; fi ;;
    'POST '*/pulls)
      jq -e '.base=="main" and .head=="forward/main"' "$body" >/dev/null
      test ! -f opened
      date -u +%FT%TZ > opened
      jq -n --argjson number "$(cat number)" --arg sha "$(git rev-parse HEAD)" --arg date "$(cat opened)" \
        '{number:$number,state:"open",created_at:$date,base:{ref:"main"},
          head:{ref:"forward/main",sha:$sha,repo:{full_name:"local/test"}}}' > current-pr
      result=$(cat current-pr)
      status=201
      if [ -f fail-create ]; then status=403; fi ;;
    'GET '*/pulls/42)
      echo read >> detail-reads
      if [ -f change-pr ]; then result=$(jq '.state="closed"' current-pr); else result=$(cat current-pr); fi
      if [ -f fail-detail ]; then status=404; fi ;;
    'PATCH '*)
      touch close-attempt
      echo '{"message":"Forbidden"}'
      return ;;
    'GET '*/protection/required_status_checks) result='{"contexts":["extra"]}' ;;
    'GET '*/rules/branches/main) result='[]' ;;
    'GET '*/check-runs\?*)
      result=$(cat checks)
      if [ -f advance ]; then
        git -C ../forgejo commit -q --allow-empty -m "Concurrent merge"
        git -C ../forgejo push -q ../github HEAD:refs/heads/forward/main
        jq --arg sha "$(git -C ../forgejo rev-parse HEAD)" '.head.sha=$sha' current-pr > updated
        mv updated current-pr
      fi ;;
    *) echo "unexpected request $method $url" >&2; return 1 ;;
  esac
  printf '%s' "$result" > "$out"
  printf '%s' "$status"
}
export -f curl

merge_next() {
  git -C ../forgejo commit -q --allow-empty -m "$1"
  git pull -q --ff-only
  head=$(git rev-parse HEAD)
}
forward() {
  timeout 15 bash "$here/forward-main-to-github.sh" >log 2>&1 || { cat log >&2; return 1; }
}
still_waiting() {
  test "$(git -C ../github rev-parse main)" = "$base"
  test "$(git -C ../github rev-parse forward/main)" = "$head"
  test ! -f close-attempt
}

git -c user.name=t -c user.email=t@example.invalid commit -q --allow-empty -m "Unmerged branch"
if forward 2>failure; then exit 1; fi
grep -q 'outside Forgejo main' failure
test ! -f opened
git checkout -q -B main "$base"

echo 42 > number
merge_next "First merge"
echo '{"check_runs":[]}' > checks
# A plausible response body cannot authorize use of an unsuccessful request.
touch fail-list
if forward 2>failure; then exit 1; fi
grep -q 'HTTP 503' failure
test ! -f opened
still_waiting
rm fail-list

touch fail-create
if forward 2>failure; then exit 1; fi
grep -q 'HTTP 403' failure
still_waiting
rm fail-create opened current-pr
forward
grep -q 'Pending checks for forward PR #42: 6' log
still_waiting

# A new merge advances the same PR. Its previous green checks cannot authorize a new commit.
jq -n --arg sha "$head" '{check_runs: (["build (25)", "conformance", "integration", "console",
  "mcp-inspector", "extra"] | map({name:., status:"completed", conclusion:"success",
    head_sha:$sha, pull_requests:[{number:42,head:{sha:$sha}}]}))}' > checks
merge_next "Second merge"
if forward 2>failure; then exit 1; fi
grep -q 'Expected an open forward PR' failure
still_waiting
# The list still points at the first merge. A detail response for another
# PR or a list entry from a fork must never authorize the second merge.
cp current-pr stale-list
jq --arg sha "$head" '.head.sha=$sha | .number=43' stale-list > current-pr
if forward 2>failure; then exit 1; fi
grep -q 'Expected an open forward PR' failure
still_waiting
jq '.number=42' current-pr > updated
mv updated current-pr
cp stale-list previous-pr
jq '.head.repo.full_name="fork/test"' previous-pr > stale-list
: > detail-reads
if forward 2>failure; then exit 1; fi
test ! -s detail-reads
still_waiting

# A changed live ref must stop the forward before an apparently fresh PR
# response can be used. The next invocation will push the candidate again.
mv previous-pr stale-list
touch moved-ref
if forward 2>failure; then exit 1; fi
grep -q 'Could not verify the updated branch' failure
test ! -s detail-reads
test "$(git -C ../github rev-parse main)" = "$base"
test "$(git -C ../github rev-parse forward/main)" = "$(git rev-parse HEAD^)"
rm moved-ref

# A fresh body on a failed detail read cannot authorize even a pending check.
touch fail-detail
if forward 2>failure; then exit 1; fi
grep -q 'HTTP 404' failure
test "$(wc -l < detail-reads)" -eq 1
still_waiting
rm fail-detail
: > detail-reads

# A valid detail response can recover the exact new head, but the previous
# commit's green checks are still ineligible and the runner exits immediately.
forward
test "$(wc -l < detail-reads)" -eq 1
grep -q 'Pending checks for forward PR #42: 6' log
still_waiting
rm stale-list

jq --arg sha "$head" '.check_runs[] |= (.head_sha=$sha | .pull_requests[0].head.sha=$sha)' checks > green
jq '.check_runs[-1].conclusion="failure"' green > checks
if forward 2>failure; then exit 1; fi
grep -q 'extra(failure)' failure
still_waiting

# Pending time is measured from creation even after the PR receives a new head.
jq '.created_at="2000-01-01T00:00:00Z"' current-pr > updated
mv updated current-pr
jq 'del(.check_runs[-1])' green > checks
if forward 2>failure; then exit 1; fi
grep -q 'waited at least 90 minutes.*: 1[.]' failure
still_waiting

cp green checks
touch fail-detail
if forward 2>failure; then exit 1; fi
grep -q 'HTTP 404' failure
still_waiting
rm fail-detail
touch change-pr
if forward 2>failure; then exit 1; fi
grep -q 'changed during checks' failure
still_waiting
rm change-pr

# Another workflow pushes a new head while this one reads green check results.
touch advance
forward
rm advance
git pull -q --ff-only
head=$(git rev-parse HEAD)
test "$head" = "$(jq -r '.head.sha' current-pr)"
still_waiting

jq --arg sha "$head" '.check_runs[] |= (.head_sha=$sha | .pull_requests[0].head.sha=$sha)' green > checks
forward
test "$(git -C ../github rev-parse main)" = "$head"
test "$(git -C ../github rev-parse forward/main)" = "$head"
test ! -f close-attempt
forward
grep -q 'nothing to forward' log
# On the next merge the old PR is no longer open. The retained branch can
# advance again, but stale green checks from the previous PR cannot be used.
base=$head
rm opened
echo 43 > number
merge_next "Next forward"
forward
grep -q 'Pending checks for forward PR #43: 6' log
still_waiting
echo 'ok successive merges release the runner and only a fully checked head advances main'
