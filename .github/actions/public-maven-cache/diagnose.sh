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
