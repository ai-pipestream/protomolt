#!/usr/bin/env bash
set -euo pipefail

data="${1:-${RUNNER_TEMP:-}/public-maven}"
mirror_url="${PROTOMOLT_PUBLIC_MAVEN_URL:-http://127.0.0.1:18081/releases}"
details_url="${mirror_url%/releases}/api/maven/details/releases"

echo "=== Public Maven mirror status ==="
if [[ -d "$data/repositories/releases" ]]; then
  file_count=$(find "$data/repositories/releases" -type f | wc -l | tr -d ' ')
  cache_size=$(du -sh "$data/repositories/releases" | awk '{print $1}')
  echo "cached release artifacts: ${file_count} files (${cache_size})"
else
  echo "cached release directory not present: $data/repositories/releases"
fi

if curl --fail --silent --show-error --max-time 2 --output /dev/null "$details_url"; then
  echo "loopback mirror reachable: $details_url"
else
  echo "loopback mirror unreachable: $details_url"
fi

log="$data/server.log"
if [[ ! -f "$log" ]]; then
  echo "mirror log not found: $log"
  exit 0
fi

# Reposilite stores what upstream serves but not what it lacks, so every run
# asks again for a path that no upstream holds. Behind a throttled upstream
# that question gets a 429, which Gradle treats as fatal. Warn once per path
# that no proxied repository served, with the answers it got, to show which
# requests the build should stop making. The log alone cannot tell: it names the
# URL that answered, and the Plugin Portal redirects some artifacts to a host
# with another layout. The mirror stores what it serves, so a stored path is no miss.
echo "=== Paths no upstream served ==="
action_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
upstreams=$(jq -r '.maven.repositories[].proxied[]?.reference | select(startswith("http"))' "$action_dir/repositories.json")
misses=$(
  UPSTREAMS="$upstreams" awk '
    BEGIN { upstream_count = split(ENVIRON["UPSTREAMS"], upstreams, "\n") }
    index($0, "HttpRemoteClient | ") && index($0, " responded with ") {
      for (i = 2; i < NF - 1; i++) {
        if ($i == "responded" && $(i + 1) == "with") {
          url = $(i - 1)
          status = $(i + 2)
          break
        }
      }
      path = url
      source = "unknown upstream"
      for (u = 1; u <= upstream_count; u++) {
        if (index(url, upstreams[u] "/") == 1) {
          path = substr(url, length(upstreams[u]) + 2)
          source = upstreams[u]
        }
      }
      if (status == "200") {
        served[path] = 1
        next
      }
      count[path]++
      answer = status " from " source
      if (!((path, answer) in seen)) {
        seen[path, answer] = 1
        answers[path] = answers[path] (answers[path] == "" ? "" : ", ") answer
      }
    }
    END {
      for (path in count) {
        if (!(path in served)) {
          printf "%s\t%d upstream answers: %s\n", path, count[path], answers[path]
        }
      }
    }
  ' "$log" | sort
)
warned=0
while IFS=$'\t' read -r path answers; do
  # URLs may be percent-encoded; stored file names are not.
  printf -v stored '%b' "${path//'%'/\\x}"
  if [[ -z "$path" || -f "$data/repositories/releases/$stored" ]]; then
    continue
  fi
  # A workflow command decodes percent escapes, which a URL may contain.
  printf '::warning title=Not served by any Maven upstream::%s (%s)\n' "${path//'%'/%25}" "$answers"
  warned=1
done <<< "$misses"
if (( warned == 0 )); then
  echo "none recorded"
fi

echo "=== Upstream HTTP failures and mirror errors ==="
anomalies=$(
  awk '
    /HttpRemoteClient \| .* responded with / {
      if ($0 !~ / responded with (200|404) /) {
        print
      }
      next
    }
    /ErrorResponse\(status=/ {
      if ($0 !~ /ErrorResponse\(status=404,/) {
        print
      }
      next
    }
    / (WARN|ERROR) \| / {
      print
    }
  ' "$log"
)
if [[ -n "$anomalies" ]]; then
  printf '%s\n' "$anomalies"
else
  echo "none recorded"
fi

echo "=== Recent public Maven mirror activity ==="
grep -E '( (INFO|WARN|ERROR) \| |DEBUG \| (GET|HEAD|HttpRemoteClient|FIND) )' "$log" | tail -n 80 || tail -n 80 "$log"
