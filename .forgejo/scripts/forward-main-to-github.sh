#!/usr/bin/env bash
# Forwards the current Forgejo main head to GitHub main as a fast-forward.
#
# A run whose commit main has already moved past ends at once. It would hold a
# runner and a full GitHub CI run for a commit that the newest run forwards too.
#
# Steps, each failing loudly:
#   1. GitHub main must already be an ancestor of the head (no clobbering).
#   2. The head is pushed to a GitHub branch and a pull request is opened so the
#      required status checks run on this exact commit. Nothing is merged on
#      GitHub; the pull request exists only to attach check runs to the commit.
#   3. The documented CI contexts, plus any contexts configured on branch
#      protection or branch rules, must have a successful check run. A missing
#      protection configuration does not waive them. An API or auth failure
#      stops the forward. GitHub main is then pushed to the head without force.
#   4. GitHub marks the PR merged when its head reaches the default branch.
#
# Environment: see github-main.sh. Optional:
#   FORWARD_WAIT_MINUTES   age at which pending checks fail the workflow (default 90)
set -euo pipefail
source "$(dirname "$0")/github-main.sh"
source "$(dirname "$0")/forward-main-checks.sh"

GITHUB_API="https://api.github.com/repos/${GITHUB_REPOSITORY_SLUG}"

# Writes the response body to the given file and prints the HTTP status.
# A transport failure stops the forward; an HTTP error status is returned.
gh_http() { # outfile method path [json-body-file]
  local out=$1 method=$2 path=$3 status
  local -a data=()
  if [ -n "${4:-}" ]; then
    data=(-H 'Content-Type: application/json' --data "@$4")
  fi
  status=$(curl -sS -o "$out" -w '%{http_code}' -X "$method" \
    -H "Authorization: token $GITHUB_FORWARD_TOKEN" \
    -H 'Accept: application/vnd.github+json' \
    "${data[@]}" "${GITHUB_API}${path}") || {
    echo "::error::GitHub API request failed (${method} ${path}). GitHub main was not moved." >&2
    exit 1
  }
  printf '%s' "$status"
}

# PR identity is authoritative only on a successful GitHub read or creation.
pr_api() { # method path [json-body-file]
  local response status expected=200
  if [ "$1" = POST ]; then expected=201; fi
  response=$(mktemp) || return 1
  if ! status=$(gh_http "$response" "$@"); then
    rm -f "$response"
    return 1
  fi
  if [ "$status" != "$expected" ]; then
    rm -f "$response"
    echo "::error::GitHub PR request failed ($1 $2, HTTP $status). GitHub main was not moved." >&2
    return 1
  fi
  local result
  result=$(cat "$response") || return 1
  rm -f "$response"
  printf '%s' "$result"
}

head=$(git rev-parse HEAD)
short=${head:0:12}
wait_minutes=${FORWARD_WAIT_MINUTES:-90}

require_current_main() {
  local newer
  newer=$(newer_forgejo_main "$head")
  if [ -n "$newer" ]; then
    echo "Forgejo main is already at ${newer:0:12}; the next forward takes ${short} with it"
    exit 0
  fi

  # A dispatch on another branch must never advance the shared forward branch.
  if [ "$(git rev-parse FETCH_HEAD)" != "$head" ]; then
    echo "::error::This checkout is outside Forgejo main. GitHub main was not moved." >&2
    exit 1
  fi
}
require_current_main
require_github_main_ancestor "$head"
github_main=$(git rev-parse refs/remotes/github-main/main)
if [ "$github_main" = "$head" ]; then
  echo "GitHub main already at ${short}; nothing to forward"
  exit 0
fi

# A newer merge advances the same PR. GitHub starts fresh checks on its new
# head, and the PR creation time still measures how long the mirror has lagged.
branch=forward/main
git "${GIT_AUTH[@]}" push --quiet "$GITHUB_URL" "${head}:refs/heads/${branch}"
pr=$(pr_api GET "/pulls?state=open&base=main&head=${GITHUB_REPOSITORY_SLUG%%/*}:${branch}" |
  jq -ce 'if type == "array" and length <= 1 then .[0] // {} else error("invalid forward PR list") end')
forward_pr_number() {
  jq -er --arg head "${2:-$head}" --arg branch "$branch" --arg repo "$GITHUB_REPOSITORY_SLUG" '
    select(.state == "open" and .base.ref == "main" and .head.repo.full_name == $repo
      and .head.ref == $branch and .head.sha == $head)
    | .number | numbers | select(. > 0 and . == floor)' <<< "$1"
}

# The open PR list can still describe the previous commit just after the push.
# Consult the individual PR once, only for an older head of this same branch.
refresh_forward_pr() {
  local previous number live refreshed current
  previous=$(jq -er '.head.sha | strings' <<< "$1") || return 1
  number=$(forward_pr_number "$1" "$previous") || return 1
  case "$previous" in ''|*[!0-9a-f]*) return 1 ;; esac
  [ "${#previous}" -eq "${#head}" ] || return 1
  [ "$previous" != "$head" ] || return 1
  git merge-base --is-ancestor "$previous" "$head" || return 1
  live=$(git "${GIT_AUTH[@]}" ls-remote --exit-code --refs "$GITHUB_URL" "refs/heads/$branch") || return 1
  [ "$live" = "$head"$'\t'"refs/heads/$branch" ] || return 1
  refreshed=$(pr_api GET "/pulls/${number}") || return 1
  current=$(forward_pr_number "$refreshed") || return 1
  [ "$current" = "$number" ] || return 1
  printf '%s' "$refreshed"
}

if [ "$pr" = '{}' ]; then
  body_file=$(mktemp)
  jq -n --arg head "$branch" '{
    title:"Forward Forgejo main to GitHub main", head:$head, base:"main",
    body:"CI only. Each Forgejo merge advances this branch. The forward checks the latest head before fast-forwarding GitHub main. Do not merge this PR."
  }' > "$body_file"
  if ! pr=$(pr_api POST /pulls "$body_file"); then
    rm -f "$body_file"
    exit 1
  fi
  rm -f "$body_file"
elif ! forward_pr_number "$pr" >/dev/null; then
  if ! pr=$(refresh_forward_pr "$pr"); then
    echo "::error::Expected an open forward PR for ${short}. Could not verify the updated branch and PR. GitHub main was not moved." >&2
    exit 1
  fi
fi
if ! pr_number=$(forward_pr_number "$pr"); then
  echo "::error::Unexpected response when creating the forward PR for ${short}. GitHub main was not moved." >&2
  exit 1
fi
opened=$(jq -er '.created_at | fromdateiso8601' <<< "$pr")
echo "Checking forward pull request #${pr_number} on ${short}"

protection_file=$(mktemp)
rules_file=$(mktemp)
protection_status=$(gh_http "$protection_file" GET /branches/main/protection/required_status_checks)
rules_status=$(gh_http "$rules_file" GET /rules/branches/main)
if ! contexts=$(required_contexts "$protection_status" "$(cat "$protection_file")" "$rules_status" "$(cat "$rules_file")"); then
  rm -f "$protection_file" "$rules_file"
  exit 1
fi
rm -f "$protection_file" "$rules_file"
if [ "$protection_status" = 404 ]; then
  echo "GitHub branch protection has no required status checks (HTTP 404). The documented CI contexts are still required."
fi
echo "Required checks:"
printf '%s\n' "$contexts" | sed 's/^/  /'

check_forward() {
  local runs_file combined page page_file runs_status count
  # filter=latest keeps one completed attempt per name and omits a queued
  # rerun, so the gate would see the previous success and move main. Read
  # every page before deciding.
  runs_file=$(mktemp)
  combined='{"check_runs":[]}'
  page=1
  while :; do
    page_file=$(mktemp)
    runs_status=$(gh_http "$page_file" GET "/commits/${head}/check-runs?per_page=100&filter=all&page=${page}")
    if [ "$runs_status" != 200 ]; then
      echo "::error::Cannot read check runs for ${short} (HTTP ${runs_status}). GitHub main was not moved; pull request #${pr_number} stays open." >&2
      rm -f "$runs_file" "$page_file"
      exit 1
    fi
    if ! jq -e '.check_runs | type == "array"' "$page_file" >/dev/null; then
      echo "::error::GitHub check-runs page ${page} for ${short} has no check_runs array. GitHub main was not moved." >&2
      rm -f "$runs_file" "$page_file"
      exit 1
    fi
    count=$(jq '.check_runs | length' "$page_file")
    combined=$(jq -s '{check_runs: (.[0].check_runs + .[1].check_runs)}' <(printf '%s\n' "$combined") "$page_file")
    rm -f "$page_file"
    if [ "$count" -lt 100 ]; then
      break
    fi
    page=$((page + 1))
    if [ "$page" -gt 10 ]; then
      echo "::error::GitHub returned more than 1000 check runs for ${short}. GitHub main was not moved." >&2
      rm -f "$runs_file"
      exit 1
    fi
  done
  printf '%s\n' "$combined" > "$runs_file"
  if ! evaluate_required_checks "$(cat "$runs_file")" "$contexts" "$pr_number" "$head"; then
    rm -f "$runs_file"
    exit 1
  fi
  rm -f "$runs_file"
  if [ -n "$failed_checks" ]; then
    echo "::error::required checks failed on ${short}:${failed_checks}. GitHub main was not moved; pull request #${pr_number} stays open for inspection." >&2
    exit 1
  fi
  if [ "$pending_checks" -gt 0 ]; then
    if [ "$(date +%s)" -ge "$((opened + wait_minutes * 60))" ]; then
      echo "::error::Forward PR #${pr_number} has waited at least ${wait_minutes} minutes. Pending checks on ${short}: ${pending_checks}. GitHub main was not moved." >&2
      exit 1
    fi
    echo "Pending checks for forward PR #${pr_number}: ${pending_checks}. The next scheduled run will check again."
    exit 0
  fi
}
check_forward

# A push can supersede this run while GitHub is returning check pages.
require_current_main
latest_pr=$(pr_api GET "/pulls/${pr_number}")
if ! latest_number=$(forward_pr_number "$latest_pr") || [ "$latest_number" != "$pr_number" ]; then
  echo "::error::Forward PR #${pr_number} changed during checks. GitHub main was not moved." >&2
  exit 1
fi
echo "Fast-forwarding GitHub main to ${short}"
if ! git "${GIT_AUTH[@]}" push --quiet "$GITHUB_URL" "${head}:refs/heads/main"; then
  echo "::error::GitHub refused the fast-forward of main to ${short}. Nothing was forced. Inspect GitHub main and pull request #${pr_number}." >&2
  exit 1
fi

# GitHub marks a PR merged when its head reaches main. An explicit close or
# branch deletion here could discard a newer head pushed by a concurrent run.
echo "GitHub main advanced to ${short} after checks on PR #${pr_number}"
