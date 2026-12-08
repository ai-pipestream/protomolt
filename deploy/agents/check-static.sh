#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."

PROTOMOLT_VERSION=1.2.3 docker compose -f deploy/agents/compose.yml \
  config --format json | jq -e '
    (.services | all(.[]; has("build") | not)) and
    (.services.serve.ports | length == 2) and
    (.services.serve.user == "10001:10001") and
    (.services["fixture-worker"].user == "10001:10001") and
    ([.services[].ports[]?] | all(.[]; .host_ip == "127.0.0.1")) and
    (.services["fixture-worker"].volumes | map(.source) | sort ==
      ["agent-state", "agent-workspace", "coordination-secret", "evidence-data"]) and
    ([.services["fixture-worker"].volumes[].source] | index("operator-secret") == null) and
    ([.services["fixture-worker"].volumes[].source] | index("signing-identity") == null) and
    ([.services["fixture-worker"].volumes[] | select(.source == "evidence-data") | .target] == ["/workspace/artifacts"]) and
    ([.services.serve.volumes[] | select(.source == "evidence-data") | .target] == ["/data/evidence"]) and
    (.services.rustfs.environment.RUSTFS_SECRET_KEY_FILE == "/run/s3/secret-key") and
    (.services["repo-postgres"].environment.POSTGRES_PASSWORD_FILE == "/run/database/password") and
    (.services.serve.environment.PROTOMOLT_ACCESS_POLICY == "/run/authz/policy.json")
  ' >/dev/null

PROTOMOLT_VERSION=1.2.3 KIMI_CODE_DIR=/tmp/protomolt-kimi-example \
  KIMI_AGENT_UID=1000 KIMI_AGENT_GID=1000 \
  docker compose -f deploy/agents/compose.yml -f deploy/agents/compose.kimi.yml \
    --profile kimi config --format json | jq -e '
      (.services | all(.[]; has("build") | not)) and
      ([.services["kimi-worker"].volumes[].source]
        | all(.[]; . != "operator-secret" and . != "console-secret"
          and . != "signing-identity" and . != "transcript-secret"
          and . != "database-secret" and . != "s3-secret")) and
      ([.services["kimi-worker"].volumes[] | select(.source == "evidence-data") | .target] == ["/workspace/artifacts"])
      and (.services["kimi-worker"].user == "1000:10001")
      and (.services["kimi-worker"].group_add == ["1000"])
    ' >/dev/null

docker compose -f deploy/agents/compose.yml -f deploy/agents/compose.kimi.yml \
  --profile kimi --profile acp config --no-interpolate --format json | jq -e '
    .services
    | (.bootstrap.image | test("^\\$\\{PROTOMOLT_ALPINE_IMAGE:-alpine:[^:$}@ ]+\\}$"))
    and (.bootstrap.image == .["kimi-init"].image)
    and (.rustfs.image | test("^\\$\\{PROTOMOLT_RUSTFS_IMAGE:-rustfs/rustfs:[^:$}@ ]+\\}$"))
    and (.["rustfs-init"].image | test("^\\$\\{PROTOMOLT_CURL_IMAGE:-curlimages/curl:[^:$}@ ]+\\}$"))
    and (.["repo-postgres"].image | test("^\\$\\{PROTOMOLT_POSTGRES_IMAGE:-postgres:[^:$}@ ]+\\}$"))
    and (.["repo-init"].image | test("^\\$\\{PROTOMOLT_GRPCURL_IMAGE:-fullstorydev/grpcurl:[^:$}@ ]+\\}$"))
  ' >/dev/null

PROTOMOLT_VERSION=1.2.3 \
  PROTOMOLT_SERVE_IMAGE=example/serve@sha256:1111111111111111111111111111111111111111111111111111111111111111 \
  PROTOMOLT_REPO_IMAGE=example/repo@sha256:2222222222222222222222222222222222222222222222222222222222222222 \
  PROTOMOLT_AGENT_IMAGE=example/agent@sha256:3333333333333333333333333333333333333333333333333333333333333333 \
  PROTOMOLT_ALPINE_IMAGE=alpine@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa \
  PROTOMOLT_ACP_IMAGE=example/acp@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb \
  PROTOMOLT_RUSTFS_IMAGE=rustfs/rustfs@sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc \
  PROTOMOLT_CURL_IMAGE=curlimages/curl@sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd \
  PROTOMOLT_POSTGRES_IMAGE=postgres@sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee \
  PROTOMOLT_GRPCURL_IMAGE=fullstorydev/grpcurl@sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff \
  KIMI_CODE_DIR=/tmp/protomolt-kimi-example \
  KIMI_AGENT_UID=1000 KIMI_AGENT_GID=1000 \
  docker compose -f deploy/agents/compose.yml -f deploy/agents/compose.kimi.yml \
    --profile kimi --profile acp config --format json | jq -e '
      .services.serve.image == "example/serve@sha256:1111111111111111111111111111111111111111111111111111111111111111"
      and .services["signing-init"].image == "example/serve@sha256:1111111111111111111111111111111111111111111111111111111111111111"
      and .services["repo-service"].image == "example/repo@sha256:2222222222222222222222222222222222222222222222222222222222222222"
      and .services["fixture-worker"].image == "example/agent@sha256:3333333333333333333333333333333333333333333333333333333333333333"
      and .services["kimi-worker"].image == "example/agent@sha256:3333333333333333333333333333333333333333333333333333333333333333"
      and .services.bootstrap.image == "alpine@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
      and .services["kimi-init"].image == "alpine@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
      and .services["acp-agent"].image == "example/acp@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
      and .services.rustfs.image == "rustfs/rustfs@sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
      and .services["rustfs-init"].image == "curlimages/curl@sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
      and .services["repo-postgres"].image == "postgres@sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
      and .services["repo-init"].image == "fullstorydev/grpcurl@sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
      and (.services["acp-agent"].environment.PROTOMOLT_GRPC_ALLOWED_CIDRS == "172.16.0.0/12,192.168.0.0/16")
      and (.services["acp-agent"].volumes | map(.source) == ["coordination-secret"])
      and ([.services["acp-agent"].volumes[].source] | index("operator-secret") == null)
      and ([.services["acp-agent"].volumes[].source] | index("signing-identity") == null)
    ' >/dev/null

echo 'agent starter Compose static checks passed'
