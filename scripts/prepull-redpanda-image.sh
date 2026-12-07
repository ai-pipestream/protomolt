#!/usr/bin/env bash
# Pre-pulls the pinned Redpanda fixture image before Gradle or Compose starts
# concurrent Kafka containers (#1134).
#
# By default:
#   1. Verifies that gradle/libs.versions.toml (redpanda-image),
#      docker-compose.integration.yml (services.kafka.image), and every Java
#      RedpandaContainer fallback literal pin the exact same image tag.
#   2. Reuses the local Docker daemon image cache when the pinned tag is already
#      present (unless --pull is passed).
#   3. Pulls with bounded retries, exponential backoff, and a per-attempt timeout.
#   4. On any failed attempt, logs docker pull stderr alongside DNS, Registry V2
#      /v2/ and manifest HTTP status, rate-limit headers, OCI error body, and
#      Docker disk headroom (without ever logging auth tokens).
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

CHECK_PINS_ONLY=0
FORCE_PULL=0
IMAGE_OVERRIDE=""
ATTEMPTS="${REDPANDA_PREPULL_ATTEMPTS:-4}"
TIMEOUT_SECONDS="${REDPANDA_PREPULL_TIMEOUT_SECONDS:-240}"
BACKOFF_SECONDS="${REDPANDA_PREPULL_BACKOFF_SECONDS:-5}"

usage() {
  cat <<'EOF'
Usage: scripts/prepull-redpanda-image.sh [options]

Options:
  --check-pins            Verify Redpanda image pins agree across catalog, compose,
                          and Java test fixtures without calling Docker or the network.
  --image <ref>           Pull an explicit image reference (skips repo pin check).
  --pull                  Run docker pull even if the image is already cached locally.
  --attempts <n>          Maximum pull attempts (default: 4).
  --timeout-seconds <s>   Per-attempt docker pull timeout in seconds (default: 240).
  --backoff-seconds <s>   Initial backoff in seconds, doubled per retry (default: 5).
  -h, --help              Show this help text.
EOF
}

is_positive_int() {
  case "${1:-}" in
    ''|*[!0-9]*|0) return 1 ;;
    *) return 0 ;;
  esac
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --check-pins)
      CHECK_PINS_ONLY=1
      shift
      ;;
    --pull)
      FORCE_PULL=1
      shift
      ;;
    --image)
      [ "$#" -ge 2 ] || { echo "missing value for --image" >&2; exit 2; }
      IMAGE_OVERRIDE="$2"
      shift 2
      ;;
    --attempts)
      [ "$#" -ge 2 ] || { echo "missing value for --attempts" >&2; exit 2; }
      ATTEMPTS="$2"
      shift 2
      ;;
    --timeout-seconds)
      [ "$#" -ge 2 ] || { echo "missing value for --timeout-seconds" >&2; exit 2; }
      TIMEOUT_SECONDS="$2"
      shift 2
      ;;
    --backoff-seconds)
      [ "$#" -ge 2 ] || { echo "missing value for --backoff-seconds" >&2; exit 2; }
      BACKOFF_SECONDS="$2"
      shift 2
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

is_positive_int "$ATTEMPTS" || { echo "--attempts must be a positive integer: $ATTEMPTS" >&2; exit 2; }
is_positive_int "$TIMEOUT_SECONDS" || { echo "--timeout-seconds must be a positive integer: $TIMEOUT_SECONDS" >&2; exit 2; }
is_positive_int "$BACKOFF_SECONDS" || { echo "--backoff-seconds must be a positive integer: $BACKOFF_SECONDS" >&2; exit 2; }

verify_and_extract_pin() {
  python3 - "$ROOT_DIR" "$CHECK_PINS_ONLY" <<'PYEOF'
import pathlib
import re
import sys

root = pathlib.Path(sys.argv[1])
verbose = sys.argv[2] == "1"

toml_path = root / "gradle" / "libs.versions.toml"
toml_text = toml_path.read_text(encoding="utf-8")
match = re.search(r'(?m)^redpanda-image\s*=\s*"([^"]+)"\s*$', toml_text)
if not match:
    print("FAIL: gradle/libs.versions.toml is missing redpanda-image", file=sys.stderr)
    sys.exit(1)
expected = match.group(1).strip()
if not expected.startswith("docker.redpanda.com/redpandadata/redpanda:"):
    print(f"FAIL: unexpected redpanda-image format in gradle/libs.versions.toml: {expected}", file=sys.stderr)
    sys.exit(1)

compose_path = root / "docker-compose.integration.yml"
compose_text = compose_path.read_text(encoding="utf-8")
compose_images = re.findall(r'(?m)^\s*image:\s*(docker\.redpanda\.com/redpandadata/redpanda:[^\s#]+)\s*$', compose_text)
if not compose_images:
    print("FAIL: docker-compose.integration.yml has no Redpanda image pin", file=sys.stderr)
    sys.exit(1)
for image in compose_images:
    if image != expected:
        print(
            f"FAIL: docker-compose.integration.yml pins {image}, expected {expected} from gradle/libs.versions.toml",
            file=sys.stderr,
        )
        sys.exit(1)

java_files = []
for pattern in ("**/src/test/java/**/*.java", "**/src/eval/java/**/*.java"):
    for path in sorted(root.glob(pattern)):
        if "build" in path.parts:
            continue
        text = path.read_text(encoding="utf-8")
        if "new RedpandaContainer(" not in text and "docker.redpanda.com/redpandadata/redpanda:" not in text:
            continue
        rel = path.relative_to(root)
        java_files.append(rel)
        if '"protomolt.test.redpanda.image"' not in text:
            print(f"FAIL: {rel} constructs RedpandaContainer without reading protomolt.test.redpanda.image", file=sys.stderr)
            sys.exit(1)
        literals = re.findall(r'"(docker\.redpanda\.com/redpandadata/redpanda:[^"]+)"', text)
        if not literals:
            print(f"FAIL: {rel} is missing the fallback Redpanda image literal", file=sys.stderr)
            sys.exit(1)
        for literal in literals:
            if literal != expected:
                print(
                    f"FAIL: {rel} pins fallback {literal}, expected {expected} from gradle/libs.versions.toml",
                    file=sys.stderr,
                )
                sys.exit(1)

if not java_files:
    print("FAIL: found zero Java RedpandaContainer test fixtures", file=sys.stderr)
    sys.exit(1)

if verbose:
    print(f"Redpanda image pin OK: {expected} (catalog, docker-compose.integration.yml, and {len(java_files)} Java test fixtures agree)")
else:
    print(expected)
PYEOF
}

if [ "$CHECK_PINS_ONLY" -eq 1 ]; then
  verify_and_extract_pin
  exit 0
fi

if [ -n "$IMAGE_OVERRIDE" ]; then
  IMAGE="$IMAGE_OVERRIDE"
else
  IMAGE="$(verify_and_extract_pin)"
fi

diagnose_pull_failure() {
  local image_ref="$1"
  echo "--- Redpanda registry and host diagnostics for ${image_ref} ---" >&2
  python3 - "$image_ref" <<'PYEOF' >&2 || true
import json
import re
import socket
import sys
import urllib.error
import urllib.parse
import urllib.request

image = sys.argv[1].strip()
# Split <registry>/<repository>[:<tag>|@<digest>]
if "@" in image:
    name_part, ref = image.split("@", 1)
else:
    slash_at = image.rfind("/")
    colon_at = image.rfind(":")
    if colon_at > slash_at:
        name_part, ref = image[:colon_at], image[colon_at + 1 :]
    else:
        name_part, ref = image, "latest"

first_slash = name_part.find("/")
if first_slash <= 0 or ("." not in name_part[:first_slash] and ":" not in name_part[:first_slash] and name_part[:first_slash] != "localhost"):
    registry = "registry-1.docker.io"
    repo = name_part if "/" in name_part else f"library/{name_part}"
else:
    registry = name_part[:first_slash]
    repo = name_part[first_slash + 1 :]

host, _, port_str = registry.partition(":")
port = int(port_str) if port_str else 443

print(f"diag.parsed: registry={registry} repository={repo} reference={ref}")
try:
    infos = socket.getaddrinfo(host, port, type=socket.SOCK_STREAM)
    addrs = sorted({info[4][0] for info in infos})
    print(f"diag.dns: {host}:{port} -> {', '.join(addrs)}")
except OSError as exc:
    print(f"diag.dns: FAILED resolving {host}:{port}: {exc.__class__.__name__}: {exc}")
    sys.exit(0)

DIAG_HEADERS = (
    "docker-distribution-api-version",
    "www-authenticate",
    "location",
    "docker-content-digest",
    "docker-ratelimit-source",
    "ratelimit-limit",
    "ratelimit-remaining",
    "x-ratelimit-limit",
    "x-ratelimit-remaining",
    "retry-after",
    "server",
    "cf-ray",
    "x-cache",
    "date",
)

# docker.redpanda.com routes User-Agent: docker/* via HTTP 302 to registry-1.docker.io
# (charging rate limits to the runner IP) while proxying non-docker User-Agents through
# its own NAT IPs. Send a docker/* User-Agent and trace each redirect hop explicitly so
# diagnostics match what dockerd actually experiences.
DOCKER_UA = "docker/28.0-protomolt-diag"

ACCEPT_MANIFESTS = ", ".join(
    [
        "application/vnd.oci.image.index.v1+json",
        "application/vnd.docker.distribution.manifest.list.v2+json",
        "application/vnd.oci.image.manifest.v1+json",
        "application/vnd.docker.distribution.manifest.v2+json",
    ]
)


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_OPENER = urllib.request.build_opener(_NoRedirect)


def request_diag(label, url, method="GET", headers=None, include_error_body=False):
    merged_headers = {"User-Agent": DOCKER_UA}
    if headers:
        merged_headers.update(headers)
    req = urllib.request.Request(url, method=method, headers=merged_headers)
    status = None
    reason = ""
    resp_headers = {}
    body_bytes = b""
    try:
        with _OPENER.open(req, timeout=15) as resp:
            status = resp.status
            reason = resp.reason
            resp_headers = {k.lower(): v for k, v in resp.headers.items()}
            if include_error_body and status >= 400:
                body_bytes = resp.read(512)
    except urllib.error.HTTPError as err:
        status = err.code
        reason = err.reason
        resp_headers = {k.lower(): v for k, v in err.headers.items()} if err.headers else {}
        if include_error_body and status >= 400:
            try:
                body_bytes = err.read(512)
            except OSError:
                body_bytes = b""
    except Exception as exc:
        print(f"diag.{label}: ERROR {method} {url} -> {exc.__class__.__name__}: {exc}")
        return None, {}

    summary = [f"HTTP {status} {reason}".strip()]
    for key in DIAG_HEADERS:
        if key in resp_headers:
            val = resp_headers[key]
            # Redact any unexpected credential parameter while keeping realm/service/scope.
            if key == "www-authenticate" and "token=" in val.lower():
                val = re.sub(r'(?i)(token=)[^,\s"]+', r"\1<redacted>", val)
            if key == "location" and "?" in val:
                q_base, q_str = val.split("?", 1)
                val = f"{q_base}?<query-redacted:{len(q_str)}chars>"
            summary.append(f"{key}={val}")
    print(f"diag.{label}: {method} {url} -> " + "; ".join(summary))
    if include_error_body and body_bytes:
        snippet = body_bytes.decode("utf-8", errors="replace").replace("\n", " ").strip()
        print(f"diag.{label}.body: {snippet[:400]}")
    return status, resp_headers


def allowed_token_forward_host(target_url, orig_host, token_service):
    parsed = urllib.parse.urlparse(target_url)
    if parsed.scheme != "https" or not parsed.hostname:
        return False
    h = parsed.hostname.lower()
    if h == orig_host.lower():
        return True
    if token_service and "docker.io" in token_service.lower() and (h == "registry-1.docker.io" or h.endswith(".docker.io")):
        return True
    return False


def acquire_anonymous_bearer(auth_value):
    if not auth_value or not auth_value.lower().startswith("bearer "):
        return None, None
    params = dict(re.findall(r'([a-zA-Z_]+)="([^"]*)"', auth_value))
    realm = params.get("realm")
    svc = params.get("service")
    scope = params.get("scope") or f"repository:{repo}:pull"
    if not realm:
        return None, svc
    query = {"scope": scope}
    if svc:
        query["service"] = svc
    token_url = f"{realm}?{urllib.parse.urlencode(query)}"
    try:
        token_req = urllib.request.Request(token_url, headers={"User-Agent": DOCKER_UA})
        with urllib.request.urlopen(token_req, timeout=15) as token_resp:
            payload = json.loads(token_resp.read(65536).decode("utf-8"))
            tok = payload.get("token") or payload.get("access_token")
            print(
                f"diag.token: GET {realm} (service={svc or '<none>'}, scope={scope})"
                f" -> HTTP {token_resp.status} (anonymous token acquired, length={len(tok or '')})"
            )
            return tok, svc
    except urllib.error.HTTPError as err:
        err_body = ""
        try:
            err_body = err.read(256).decode("utf-8", errors="replace").strip()
        except OSError:
            pass
        print(f"diag.token: GET {realm} -> HTTP {err.code} {err.reason} {err_body}".strip())
    except Exception as exc:
        print(f"diag.token: GET {realm} -> {exc.__class__.__name__}: {exc}")
    return None, svc


v2_url = f"https://{registry}/v2/"
v2_status, v2_headers = request_diag("v2_ping", v2_url, method="GET", include_error_body=True)
if v2_status in (301, 302, 307, 308) and "location" in v2_headers:
    v2_redirect = urllib.parse.urljoin(v2_url, v2_headers["location"])
    v2_status, v2_headers = request_diag("v2_redirect_ping", v2_redirect, method="GET", include_error_body=True)

manifest_url = f"https://{registry}/v2/{repo}/manifests/{urllib.parse.quote(ref, safe=':@')}"
bearer_token = None
service = None
if v2_status == 401:
    bearer_token, service = acquire_anonymous_bearer(v2_headers.get("www-authenticate", ""))

manifest_headers = {"Accept": ACCEPT_MANIFESTS}
if bearer_token:
    manifest_headers["Authorization"] = f"Bearer {bearer_token}"

m_status, m_headers = request_diag("manifest_head", manifest_url, method="HEAD", headers=manifest_headers)
target_manifest_url = manifest_url
target_headers = dict(manifest_headers)
if m_status in (301, 302, 307, 308) and "location" in m_headers:
    redirect_url = urllib.parse.urljoin(manifest_url, m_headers["location"])
    target_manifest_url = redirect_url
    target_headers = {"Accept": ACCEPT_MANIFESTS}
    if bearer_token and allowed_token_forward_host(redirect_url, host, service):
        target_headers["Authorization"] = f"Bearer {bearer_token}"
    m_status, m_headers = request_diag("manifest_redirect_head", target_manifest_url, method="HEAD", headers=target_headers)

if m_status == 401 and not bearer_token:
    bearer_token, service = acquire_anonymous_bearer(m_headers.get("www-authenticate", ""))
    if bearer_token:
        target_headers["Authorization"] = f"Bearer {bearer_token}"
        m_status, m_headers = request_diag("manifest_auth_head", target_manifest_url, method="HEAD", headers=target_headers)

if m_status is not None and m_status >= 400:
    request_diag("manifest_get", target_manifest_url, method="GET", headers=target_headers, include_error_body=True)
PYEOF
  if [ -d /var/lib/docker ]; then
    df -h /var/lib/docker >&2 || true
  else
    df -h "$ROOT_DIR" >&2 || true
  fi
  echo "--- end Redpanda diagnostics ---" >&2
}

if [ "$FORCE_PULL" -eq 0 ] && docker image inspect "$IMAGE" >/dev/null 2>&1; then
  cached_info="$(docker image inspect --format '{{.Id}} {{json .RepoDigests}}' "$IMAGE" 2>/dev/null || echo "$IMAGE")"
  echo "== Redpanda fixture image already cached locally: ${IMAGE} (${cached_info})"
  exit 0
fi

pull_log="$(mktemp "${TMPDIR:-/tmp}/prepull-redpanda.XXXXXX.log")"
trap 'rm -f "$pull_log"' EXIT

delay="$BACKOFF_SECONDS"
attempt=1
while [ "$attempt" -le "$ATTEMPTS" ]; do
  started_at="$(date +%s)"
  echo "== [attempt ${attempt}/${ATTEMPTS}] Pulling ${IMAGE} (timeout ${TIMEOUT_SECONDS}s)"
  set +e
  if command -v timeout >/dev/null 2>&1; then
    timeout "${TIMEOUT_SECONDS}s" docker pull "$IMAGE" >"$pull_log" 2>&1
    rc=$?
  else
    docker pull "$IMAGE" >"$pull_log" 2>&1
    rc=$?
  fi
  set -e
  elapsed=$(( $(date +%s) - started_at ))

  if [ "$rc" -eq 0 ]; then
    pulled_info="$(docker image inspect --format '{{.Id}} {{json .RepoDigests}}' "$IMAGE" 2>/dev/null || echo "$IMAGE")"
    echo "== Pulled ${IMAGE} in ${elapsed}s (${pulled_info})"
    exit 0
  fi

  if [ "$rc" -eq 124 ] || [ "$rc" -eq 137 ]; then
    echo "== [attempt ${attempt}/${ATTEMPTS}] docker pull timed out after ${elapsed}s (exit ${rc})" >&2
  else
    echo "== [attempt ${attempt}/${ATTEMPTS}] docker pull failed after ${elapsed}s (exit ${rc})" >&2
  fi
  echo "--- docker pull output ---" >&2
  cat "$pull_log" >&2 || true
  diagnose_pull_failure "$IMAGE"

  if [ "$attempt" -lt "$ATTEMPTS" ]; then
    echo "== Retrying ${IMAGE} in ${delay}s..." >&2
    sleep "$delay"
    delay=$(( delay * 2 ))
  fi
  attempt=$(( attempt + 1 ))
done

echo "FAIL: exhausted ${ATTEMPTS} attempts pulling ${IMAGE}" >&2
exit 1
