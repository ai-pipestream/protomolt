#!/usr/bin/env bash
# Self-test for the main-forward check gate. All Git writes use temporary repositories.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
# shellcheck disable=SC1091
source "$here/forward-main-checks.sh"

failures=0
assert_eq() {
  local label=$1 expected=$2 actual=$3
  if [ "$expected" != "$actual" ]; then
    echo "FAIL ${label}" >&2
    echo "  expected: ${expected}" >&2
    echo "  actual:   ${actual}" >&2
    failures=$((failures + 1))
  else
    echo "ok ${label}"
  fi
}

assert_fail() {
  local label=$1
  shift
  local err
  if err=$("$@" 2>&1); then
    echo "FAIL ${label}: expected a failed policy read" >&2
    failures=$((failures + 1))
  else
    echo "ok ${label}"
    grep -Fq 'GitHub main was not moved' <<< "$err" || {
      echo "FAIL ${label}: missing explicit stop" >&2
      failures=$((failures + 1))
    }
  fi
}

documented=$(documented_ci_contexts)
absent=$(required_contexts 404 '{"message":"Required status checks not enabled","status":"404"}' 200 '[]')
assert_eq "absent protection keeps the documented contexts" "$documented" "$absent"

empty_policy=$(required_contexts 200 '{"strict":false,"contexts":[],"checks":[]}' 200 '[]')
assert_eq "empty protection is not an empty policy" "$documented" "$empty_policy"

extra=$(required_contexts 200 '{"contexts":["lint"],"checks":[{"context":"build (25)"}]}' 200 '[
  {"type":"required_status_checks","parameters":{"required_status_checks":[{"context":"ruleset-check"}],"contexts":["legacy-check"]}}
]')
assert_eq "configured contexts are added" "$(printf '%s\n' "$documented" lint ruleset-check legacy-check)" "$extra"

assert_fail "auth failure on protection" required_contexts 401 '{"message":"Bad credentials"}' 200 '[]'
assert_fail "auth failure on rules" required_contexts 404 '{"message":"Required status checks not enabled"}' 403 '{"message":"Resource not accessible"}'
assert_fail "transport failure" required_contexts 000 '' 200 '[]'
assert_fail "protection server error" required_contexts 500 '{"message":"oops"}' 200 '[]'
assert_fail "rules server error" required_contexts 404 '{"message":"Required status checks not enabled"}' 502 '<html>'
assert_fail "malformed protection" required_contexts 200 '{"message":"not a policy"}' 200 '[]'
assert_fail "protection contexts string" required_contexts 200 '{"contexts":"must-pass","checks":[]}' 200 '[]'
assert_fail "protection contexts number" required_contexts 200 '{"contexts":5,"checks":[]}' 200 '[]'
assert_fail "protection checks not an array" required_contexts 200 '{"contexts":[],"checks":"lint"}' 200 '[]'
assert_fail "protection check context number" required_contexts 200 '{"contexts":[],"checks":[{"context":1}]}' 200 '[]'
assert_fail "rules checks string" required_contexts 200 '{"contexts":[],"checks":[]}' 200 '[{"type":"required_status_checks","parameters":{"required_status_checks":"must-pass"}}]'
assert_fail "rules contexts object" required_contexts 200 '{"contexts":[],"checks":[]}' 200 '[{"type":"required_status_checks","parameters":{"contexts":{"name":"lint"}}}]'
assert_fail "rules parameters missing" required_contexts 404 '{"message":"Required status checks not enabled"}' 200 '[{"type":"required_status_checks"}]'
for invalid_list in false null; do
  assert_fail "protection contexts ${invalid_list}" required_contexts 200 "{\"contexts\":${invalid_list},\"checks\":[]}" 200 '[]'
  assert_fail "protection checks ${invalid_list}" required_contexts 200 "{\"contexts\":[],\"checks\":${invalid_list}}" 200 '[]'
  assert_fail "rules checks ${invalid_list}" required_contexts 404 '{}' 200 "[{\"type\":\"required_status_checks\",\"parameters\":{\"required_status_checks\":${invalid_list}}}]"
  assert_fail "rules contexts ${invalid_list}" required_contexts 404 '{}' 200 "[{\"type\":\"required_status_checks\",\"parameters\":{\"contexts\":${invalid_list}}}]"
done

empty_rule=$(required_contexts 200 '{"contexts":[],"checks":[]}' 200 '[{"type":"required_status_checks","parameters":{}},{"type":"deletion","parameters":{"weird":1}}]')
assert_eq "other rule types and empty parameters add nothing" "$documented" "$empty_rule"

success_runs='{"check_runs":[
  {"name":"build (25)","status":"completed","conclusion":"success","started_at":"2026-10-23T00:00:00Z"},
  {"name":"console","status":"completed","conclusion":"success","started_at":"2026-10-23T00:00:00Z"},
  {"name":"conformance","status":"completed","conclusion":"neutral","started_at":"2026-10-23T00:00:00Z"},
  {"name":"mcp-inspector","status":"completed","conclusion":"success","started_at":"2026-10-23T00:00:00Z"},
  {"name":"integration","status":"completed","conclusion":"skipped","started_at":"2026-10-23T00:00:00Z"}
]}'
# Give the policy fixtures the same association as a run on the open forward PR.
evaluate_pr_fixture() {
  local runs
  runs=$(jq '.check_runs[] |= . + {
    head_sha: "candidate", pull_requests: [{number: 42, head: {sha: "candidate"}}]
  }' <<< "$1")
  evaluate_required_checks "$runs" "$documented" 42 candidate
}

evaluate_pr_fixture "$success_runs"
assert_eq "successful checks" "0|" "${pending_checks}|${failed_checks}"

pending_runs='{"check_runs":[
  {"name":"build (25)","status":"completed","conclusion":"success","started_at":"2026-10-23T00:00:00Z"},
  {"name":"console","status":"in_progress","conclusion":null,"started_at":"2026-10-23T00:00:01Z"},
  {"name":"conformance","status":"queued","conclusion":null,"started_at":"2026-10-23T00:00:01Z"}
]}'
evaluate_pr_fixture "$pending_runs"
assert_eq "pending and missing checks" "4|" "${pending_checks}|${failed_checks}"

failed_runs='{"check_runs":[
  {"name":"build (25)","status":"completed","conclusion":"failure","started_at":"2026-10-23T00:00:00Z"},
  {"name":"build (25)","status":"completed","conclusion":"success","started_at":"2026-10-23T00:00:02Z"},
  {"name":"console","status":"completed","conclusion":"cancelled","started_at":"2026-10-23T00:00:00Z"},
  {"name":"conformance","status":"completed","conclusion":"success","started_at":"2026-10-23T00:00:00Z"},
  {"name":"mcp-inspector","status":"completed","conclusion":"success","started_at":"2026-10-23T00:00:00Z"},
  {"name":"integration","status":"completed","conclusion":"success","started_at":"2026-10-23T00:00:00Z"}
]}'
evaluate_pr_fixture "$failed_runs"
assert_eq "latest failure is the one that counts" "0| console(cancelled)" "${pending_checks}|${failed_checks}"

# A dispatch and a different PR can both be green on the same commit before
# GitHub registers the forward PR's checks. Neither permits a fast-forward.
earlier_runs='{"check_runs":[
  {"name":"console","head_sha":"candidate","status":"completed","conclusion":"success","pull_requests":[]},
  {"name":"console","head_sha":"candidate","status":"completed","conclusion":"success",
   "pull_requests":[{"number":41,"head":{"sha":"candidate"}}]},
  {"name":"console","head_sha":"other","status":"completed","conclusion":"success",
   "pull_requests":[{"number":42,"head":{"sha":"candidate"}}]},
  {"name":"console","head_sha":"candidate","status":"completed","conclusion":"success",
   "pull_requests":[{"number":42,"head":{"sha":"other"}}]}
]}'
evaluate_required_checks "$earlier_runs" console 42 candidate
assert_eq "wait for the forward PR on this commit" "1|" "${pending_checks}|${failed_checks}"
assert_fail "malformed check-runs response" evaluate_required_checks '{"check_runs":{}}' console 42 candidate

queued=$(jq '.check_runs += [{
  name:"console", head_sha:"candidate", status:"queued", started_at:null,
  pull_requests:[{number:41,head:{sha:"candidate"}},{number:42,head:{sha:"candidate"}}]
}]' <<< "$earlier_runs")
evaluate_required_checks "$queued" console 42 candidate
assert_eq "queued forward check keeps the gate closed" "1|" "${pending_checks}|${failed_checks}"

failed=$(jq '.check_runs[-1] += {
  status:"completed", conclusion:"failure", started_at:"2026-10-23T00:00:00Z"
}' <<< "$queued")
evaluate_required_checks "$failed" console 42 candidate
assert_eq "fresh failure stops the forward" "0| console(failure)" "${pending_checks}|${failed_checks}"

passed=$(jq '.check_runs[-1].conclusion = "success"' <<< "$failed")
evaluate_required_checks "$passed" console 42 candidate
assert_eq "fresh success permits the forward" "0|" "${pending_checks}|${failed_checks}"

rerun=$(jq '.check_runs += [.check_runs[-1] + {
  status:"queued", started_at:null, conclusion:null
}]' <<< "$passed")
evaluate_required_checks "$rerun" console 42 candidate
assert_eq "queued rerun supersedes a completed check" "1|" "${pending_checks}|${failed_checks}"

# Exercise the same ancestry guard as the forward against two independent roots.
(
  unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_OBJECT_DIRECTORY GIT_COMMON_DIR
  scratch=$(mktemp -d)
  trap 'rm -rf "$scratch"' EXIT
  cd "$scratch"
  git init -q -b main
  git config user.name "Forward test"
  git config user.email "forward@example.invalid"
  tree=$(git mktree </dev/null)
  main=$(git commit-tree "$tree" -m "GitHub main")
  git update-ref refs/heads/main "$main"
  candidate=$(git commit-tree "$tree" -m "Diverged candidate")
  GITHUB_REPOSITORY_SLUG=local/test
  GITHUB_FORWARD_TOKEN=fixture
  source "$here/github-main.sh"
  GITHUB_URL=$scratch
  require_github_main_ancestor "$(git commit-tree "$tree" -p "$main" -m "Descendant")"
  if require_github_main_ancestor "$candidate" >guard.log 2>&1; then
    echo "FAIL the forward accepted a diverged main" >&2
    exit 1
  fi
  grep -Fq 'Forwarding would clobber' guard.log
  echo "ok a diverged GitHub main stops the forward"
)

# A queued forward must give way to the run of a newer main, and to nothing else.
newer_main_cases() (
  unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_OBJECT_DIRECTORY GIT_COMMON_DIR
  scratch=$(mktemp -d)
  trap 'rm -rf "$scratch"' EXIT
  git init -q -b main "$scratch/forgejo"
  cd "$scratch/forgejo"
  git config user.name "Forward test"
  git config user.email "forward@example.invalid"
  git commit -q --allow-empty -m "First merge"
  first=$(git rev-parse HEAD)
  git clone -q "$scratch/forgejo" "$scratch/checkout"
  cd "$scratch/checkout"
  echo "head|$(newer_forgejo_main "$first")"
  git -C "$scratch/forgejo" commit -q --allow-empty -m "Second merge"
  second=$(git -C "$scratch/forgejo" rev-parse HEAD)
  [ "$(newer_forgejo_main "$first")" = "$second" ] && echo "passed|second"
  unrelated=$(git -c user.name=t -c user.email=t@example.invalid commit-tree "$(git mktree </dev/null)" -m "Unrelated")
  echo "unrelated|$(newer_forgejo_main "$unrelated")"
  ahead=$(git -c user.name=t -c user.email=t@example.invalid commit-tree "$(git mktree </dev/null)" -p "$second" -m "Ahead")
  echo "ahead|$(newer_forgejo_main "$ahead")"
  # The whole script. Git may only use local files, so a run that goes on to
  # GitHub fails there and says so.
  forward() { # label
    local out status=0
    out=$(GITHUB_REPOSITORY_SLUG=local/test GITHUB_FORWARD_TOKEN=fixture GIT_ALLOW_PROTOCOL=file \
      bash "$here/forward-main-to-github.sh" 2>&1) || status=$?
    case "$out" in
      *"transport 'https' not allowed"*) echo "$1|asked GitHub, exit $status" ;;
      *"Forgejo main could not be read"*) echo "$1|stopped, exit $status" ;;
      *) echo "$1|ended, exit $status" ;;
    esac
  }
  git checkout -q "$first"
  forward replaced
  git checkout -q "$second"
  forward newest
  git remote set-url origin "$scratch/missing"
  forward unreadable
  return 0
)
newer_main_results=$(newer_main_cases 2>&1)
assert_eq "only a newer main ends a forward" \
  "$(printf '%s\n' 'head|' 'passed|second' 'unrelated|' 'ahead|')" "$(head -4 <<< "$newer_main_results")"
assert_eq "only the newest commit is forwarded, and only when main can be read" \
  "$(printf '%s\n' 'replaced|ended, exit 0' 'newest|asked GitHub, exit 128' 'unreadable|stopped, exit 1')" \
  "$(tail -n +5 <<< "$newer_main_results")"
no_forgejo=$(mktemp -d)
git init -q "$no_forgejo"
unreadable_forgejo_main() { (cd "$no_forgejo" && newer_forgejo_main HEAD); }
assert_fail "unreadable Forgejo main" unreadable_forgejo_main
git -C "$no_forgejo" -c user.name=t -c user.email=t@example.invalid commit -q --allow-empty -m "Main"
git -C "$no_forgejo" branch -q -M main
git -C "$no_forgejo" remote add origin "$no_forgejo"
unknown_commit() { (cd "$no_forgejo" && newer_forgejo_main 0123456789012345678901234567890123456789); }
assert_fail "a commit that cannot be compared" unknown_commit
rm -rf "$no_forgejo"

script="$here/forward-main-to-github.sh"
helper="$here/forward-main-checks.sh"
grep -q 'require_github_main_ancestor' "$script"
grep -q 'refs/heads/main' "$script"
grep -q 'required_contexts' "$script"
grep -q 'evaluate_required_checks' "$script"
grep -q 'filter=all' "$script"
if grep -n '|| true' "$script" "$helper"; then
  echo "FAIL a forward script ignores a command failure" >&2
  failures=$((failures + 1))
else
  echo "ok forward scripts do not ignore a command failure"
fi
if grep -q -- '--force' "$script"; then
  echo "FAIL forward script force-pushes" >&2
  failures=$((failures + 1))
else
  echo "ok forward script does not force-push"
fi

if [ "$failures" -ne 0 ]; then
  echo "${failures} failed" >&2
  exit 1
fi
bash "$here/forward-lifecycle-test.sh"
echo "all forward check tests passed"
