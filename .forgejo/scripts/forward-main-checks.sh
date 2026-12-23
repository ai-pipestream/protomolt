#!/usr/bin/env bash
# Check-policy helpers for the Forgejo-to-GitHub main forward.
#
# The documented CI contexts are always required. Contexts configured on GitHub
# branch protection or branch rules are required in addition. An absent
# protection configuration is not an empty policy, and an API or auth failure
# is not a successful read.
set -euo pipefail

# Prints the current Forgejo main when it has moved past the given commit, and
# nothing when the commit is still its head or is not part of it. The push that
# moved main normally started its own forward run. A merge whose message skips CI
# starts none; it and the commits before it go with the next merge. A failed
# fetch is not an answer.
newer_forgejo_main() { # full commit hash
  local commit=$1 current status=0
  if ! git fetch --quiet origin refs/heads/main; then
    echo "Forgejo main could not be read. GitHub main was not moved." >&2
    return 1
  fi
  current=$(git rev-parse FETCH_HEAD) || return 1
  [ "$current" != "$commit" ] || return 0
  git merge-base --is-ancestor "$commit" "$current" || status=$?
  case "$status" in
    0) printf '%s\n' "$current" ;;
    1) ;;
    *)
      echo "Forgejo main could not be compared with ${commit}. GitHub main was not moved." >&2
      return 1
      ;;
  esac
}

# Job names from .github/workflows/ci.yml. The build job's matrix value is the
# check-run name GitHub records.
documented_ci_contexts() {
  printf '%s\n' 'build (25)' 'console' 'conformance' 'mcp-inspector' 'integration'
}

# Prints the contexts the forward must see succeed, one per line.
# Arguments: protection HTTP status, protection body, rules HTTP status, rules body.
# A status other than 200, or 404 for the protection endpoint only, is a failed read.
required_contexts() {
  local protection_status=$1 protection_body=$2 rules_status=$3 rules_body=$4
  local configured
  case "$protection_status" in
    200|404) ;;
    *)
      echo "Cannot read GitHub branch protection required status checks (HTTP ${protection_status}). GitHub main was not moved." >&2
      return 1
      ;;
  esac
  if [ "$rules_status" != 200 ]; then
    echo "Cannot read GitHub branch rules (HTTP ${rules_status}). GitHub main was not moved." >&2
    return 1
  fi
  if ! printf '%s' "$rules_body" | jq -e 'type == "array"' >/dev/null; then
    echo "GitHub branch rules response is not a rules array. GitHub main was not moved." >&2
    return 1
  fi
  if ! printf '%s' "$rules_body" | jq -e '
    all(.[]; type == "object")
    and all(.[] | select(.type == "required_status_checks");
      (.parameters | type == "object"
        and (if has("required_status_checks") then
          (.required_status_checks | type == "array"
            and all(.[]; type == "object" and (.context | type == "string")))
          else true end)
        and (if has("contexts") then
          (.contexts | type == "array" and all(.[]; type == "string"))
          else true end)))
  ' >/dev/null; then
    echo "GitHub branch rules status-check list is malformed. GitHub main was not moved." >&2
    return 1
  fi
  if [ "$protection_status" = 200 ]; then
    if ! printf '%s' "$protection_body" | jq -e '
      type == "object" and (has("contexts") or has("checks"))
      and (if has("contexts") then
        (.contexts | type == "array" and all(.[]; type == "string"))
        else true end)
      and (if has("checks") then
        (.checks | type == "array"
          and all(.[]; type == "object" and (.context | type == "string")))
        else true end)
    ' >/dev/null; then
      echo "GitHub branch protection status-check list is malformed. GitHub main was not moved." >&2
      return 1
    fi
  fi
  if ! configured=$(
    {
      if [ "$protection_status" = 200 ]; then
        printf '%s' "$protection_body" | jq -r '.contexts // [] | .[]'
        printf '%s' "$protection_body" | jq -r '.checks // [] | .[].context'
      fi
      printf '%s' "$rules_body" | jq -r '
        .[] | select(.type == "required_status_checks") | .parameters
        | (.required_status_checks // [] | .[].context), (.contexts // [] | .[])'
    } | awk 'NF && !seen[$0]++'
  ); then
    echo "GitHub check policy could not be parsed. GitHub main was not moved." >&2
    return 1
  fi
  {
    documented_ci_contexts
    printf '%s\n' "$configured"
  } | awk 'NF && !seen[$0]++'
}

# The commit endpoint also returns checks from other branches and dispatches.
# Count a context only when GitHub associates it with this PR and its exact head.
evaluate_required_checks() {
  local runs_body=$1 contexts=$2 pr_number=$3 head=$4 runs context state
  pending_checks=0
  failed_checks=""
  if ! runs=$(jq -ce --argjson pr "$pr_number" --arg head "$head" '
    .check_runs | arrays | map(select(
      .head_sha == $head and any(.pull_requests[]?; .number == $pr and .head.sha == $head)
    ))' <<< "$runs_body"); then
    echo "Invalid GitHub check-runs response for PR #${pr_number}. GitHub main was not moved." >&2
    return 1
  fi
  while IFS= read -r context; do
    [ -n "$context" ] || continue
    # A queued rerun can lack a start time while the previous result is still visible.
    state=$(printf '%s' "$runs" | jq -r --arg n "$context" '
      map(select(.name == $n))
      | sort_by(.started_at == null and .status != "completed", .started_at, .id) | last
      | "\(.status // "missing")/\(.conclusion // "")"')
    case "$state" in
      completed/success|completed/neutral|completed/skipped) ;;
      completed/*) failed_checks="${failed_checks} ${context}(${state#completed/})" ;;
      *) pending_checks=$((pending_checks + 1)) ;;
    esac
  done <<< "$contexts"
}
