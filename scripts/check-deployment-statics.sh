#!/usr/bin/env bash
# Static, in-process checks for the deployment package: no containers, no GPU,
# no live calls. Verifies shell syntax, YAML parses, secret placeholders stay
# out of the compose files (values come from stack variables), the Dockerfiles
# copy real Gradle distribution layouts, and the authored files carry no em
# dashes. Runs shellcheck only when it is installed.
set -euo pipefail

cd "$(dirname "$0")/.."

say()  { printf '== %s\n' "$*"; }
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }

say "shell syntax: bash -n on every script"
for script in scripts/*.sh core/codegen/provenance/*.sh; do
  bash -n "$script" || fail "bash -n $script"
done
for script in deploy/*/*.sh; do
  bash -n "$script" || fail "bash -n $script"
done
echo "bash -n OK for repository deployment scripts"

if command -v shellcheck >/dev/null; then
  shellcheck -S warning scripts/*.sh core/codegen/provenance/*.sh || fail "shellcheck findings"
  echo "shellcheck OK"
else
  echo "SKIP: shellcheck not installed"
fi

say "yaml parses: compose files and workflows"
python3 - <<'PYEOF'
import sys
try:
    import yaml
except ImportError:
    print("SKIP: pyyaml not installed")
    sys.exit(0)
for path in [
    "deploy/agents/compose.yml",
    "deploy/agents/compose.kimi.yml",
    "deploy/authoring/compose.yml",
    "deploy/starter/compose.yml",
    "deploy/document-platform/compose.yml",
    "deploy/document-platform/compose-roles.yml",
    "deploy/portainer/compose.yml",
    "deploy/krick/compose.yml",
    "deploy/nano1/compose.yml",
    "docker-compose.yml",
    ".github/workflows/ci.yml",
    ".github/workflows/agents-starter-publish.yml",
    ".github/workflows/authoring-starter-publish.yml",
    ".github/workflows/starter-publish.yml",
    ".github/workflows/docker-publish.yml",
    ".github/workflows/docker-hub-publish.yml",
    ".github/workflows/nano1-arm64-smoke.yml",
    ".forgejo/workflows/publish-registry.yml",
    ".forgejo/workflows/tei-integration.yml",
    ".forgejo/workflows/iggy-integration.yml",
]:
    with open(path) as handle:
        yaml.safe_load(handle)
    print("yaml OK", path)
PYEOF

say "wasm provenance patch: apt TLS and Release validity checks remain enabled"
python3 - <<'PYEOF'
import re, sys

patch_path = "core/codegen/provenance/pin-generator-inputs.patch"
lines = open(patch_path, encoding="utf-8").read().splitlines()

# Verify every unified-diff hunk header matches its line counts.
i = 0
hunks = 0
while i < len(lines):
    line = lines[i]
    match = re.match(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@", line)
    if not match:
        i += 1
        continue
    hunks += 1
    expected_old = int(match.group(2) or "1")
    expected_new = int(match.group(4) or "1")
    actual_old = 0
    actual_new = 0
    i += 1
    while i < len(lines):
        body = lines[i]
        if body.startswith("diff --git ") or body.startswith("@@ "):
            break
        if body.startswith("\\ No newline at end of file"):
            i += 1
            continue
        if body.startswith("-"):
            actual_old += 1
        elif body.startswith("+"):
            actual_new += 1
        elif body.startswith(" "):
            actual_old += 1
            actual_new += 1
        else:
            print(f"{patch_path}:{i + 1}: unexpected line in hunk: {body}")
            sys.exit(1)
        i += 1
    if (actual_old, actual_new) != (expected_old, expected_new):
        print(f"{patch_path}: hunk count mismatch for '{line}': got -,{actual_old} +,{actual_new}")
        sys.exit(1)
if hunks == 0:
    print(f"{patch_path}: found no unified-diff hunks")
    sys.exit(1)

added = "\n".join(line[1:] for line in lines if line.startswith("+") and not line.startswith("+++ "))
forbidden_patterns = [
    (r"(?i)verify-peer\s*(?:=|\s)\s*[\"']?(?:false|0)\b", "disables apt Verify-Peer"),
    (r"(?i)verify-host\s*(?:=|\s)\s*[\"']?(?:false|0)\b", "disables apt Verify-Host"),
    (r"(?i)check-valid-until\s*(?:=|\s)\s*[\"']?(?:false|0)\b", "disables apt Check-Valid-Until"),
    (r"--allow-insecure-repositories|--allow-unauthenticated|\[[^\]]*trusted\s*=\s*yes", "weakens apt signature verification"),
    (r"http://snapshot\.ubuntu\.com/", "uses plain HTTP instead of HTTPS for snapshot.ubuntu.com"),
]
for pattern, reason in forbidden_patterns:
    if re.search(pattern, added):
        print(f"{patch_path}: {reason}")
        sys.exit(1)

SOURCES_REWRITE_SED = "sed -i"
ARCHIVE_HOST_REWRITE = "s|http://archive.ubuntu.com/ubuntu/|https://snapshot.ubuntu.com/ubuntu/"
SECURITY_HOST_REWRITE = "s|http://security.ubuntu.com/ubuntu/|https://snapshot.ubuntu.com/ubuntu/"
UBUNTU_SOURCES_FILE = "/etc/apt/sources.list.d/ubuntu.sources"
LEFTOVER_HOST_GREP = "! grep -q -e 'archive.ubuntu.com' -e 'security.ubuntu.com' -e 'ports.ubuntu.com' -e '^URIs:.*http://'"

def provenance_gap(text):
    required_snippets = [
        "ADD --checksum=sha256:",
        "ca-certificates_",
        "test -s /etc/ssl/certs/ca-certificates.crt",
        "https://snapshot.ubuntu.com/ubuntu/",
        "apt-get --error-on=any update",
        SOURCES_REWRITE_SED,
        ARCHIVE_HOST_REWRITE,
        SECURITY_HOST_REWRITE,
        UBUNTU_SOURCES_FILE,
        LEFTOVER_HOST_GREP,
    ]
    for snippet in required_snippets:
        if snippet not in text:
            return f"missing required provenance step: {snippet}"
    update_at = text.find("apt-get --error-on=any update")
    archive_at = text.find(ARCHIVE_HOST_REWRITE)
    # The sed must be the one whose arguments start with the archive rewrite; an unrelated
    # sed -i elsewhere in the patch (patch_protobuf.sh has one) does not count.
    sed_at = text.rfind(SOURCES_REWRITE_SED, 0, archive_at)
    if sed_at < 0 or any(ch not in " \t\r\n\\-e'" for ch in text[sed_at + len(SOURCES_REWRITE_SED):archive_at]):
        return f"missing required provenance step: {SOURCES_REWRITE_SED} on {UBUNTU_SOURCES_FILE}"
    security_at = text.find(SECURITY_HOST_REWRITE)
    sources_at = text.find(UBUNTU_SOURCES_FILE)
    grep_at = text.find(LEFTOVER_HOST_GREP)
    if not (sed_at < archive_at < security_at < sources_at < grep_at < update_at):
        return "ubuntu.sources rewrite and leftover-host grep must run before apt-get update"
    return None

gap = provenance_gap(added)
if gap:
    print(f"{patch_path}: {gap}")
    sys.exit(1)

def without_line(text, needle):
    return "\n".join(line for line in text.splitlines() if needle not in line)

for needle in (SOURCES_REWRITE_SED, LEFTOVER_HOST_GREP):
    if provenance_gap(without_line(added, needle)) is None:
        print(f"negative fixture still passed after removing the line containing {needle!r}")
        sys.exit(1)

# Removing only the ubuntu.sources sed must be refused even though another sed -i remains.
only_rewrite_sed_removed = "\n".join(
    line for line in added.splitlines() if line.strip() != "&& sed -i \\")
if only_rewrite_sed_removed == added or SOURCES_REWRITE_SED not in only_rewrite_sed_removed:
    print("negative fixture for the ubuntu.sources sed did not remove exactly that line")
    sys.exit(1)
if provenance_gap(only_rewrite_sed_removed) is None:
    print("negative fixture still passed after removing only the ubuntu.sources sed")
    sys.exit(1)

print(f"wasm provenance patch OK ({hunks} hunks, CA bundle pinned, apt TLS and Check-Valid-Until intact)")
PYEOF

say "nano1 workflow: trusted manual dispatch only"
python3 - <<'PYEOF'
import re, sys
path = ".github/workflows/nano1-arm64-smoke.yml"
text = open(path).read()
if not re.search(r"(?m)^on:\s*\n\s+workflow_dispatch:\s*$", text):
    print(path, "must use workflow_dispatch as its only trigger")
    sys.exit(1)
for forbidden in ["pull_request:", "push:", "pull_request_target:"]:
    if forbidden in text:
        print(path, "contains forbidden trigger", forbidden)
        sys.exit(1)
if "runs-on: [self-hosted, Linux, ARM64, nano1]" not in text:
    print(path, "must select the dedicated nano1 runner")
    sys.exit(1)
if "permissions:\n  contents: read" not in text:
    print(path, "must retain read-only repository permissions")
    sys.exit(1)
print("nano1 workflow is manual-only with read-only repository permissions")
PYEOF

say "nano1 deployment statics"
deploy/nano1/check-deployment-statics.sh

say "portainer jobs-init: creates the jobs database only when it is missing"
deploy/portainer/test/jobs-init-test.sh

say "compose semantics: secrets use required stack variables, never literals"
python3 - <<'PYEOF'
import re, sys
text = open("deploy/portainer/compose.yml").read()
required = [
    "PROTOMOLT_API_TOKEN",
    "PROTOMOLT_RUSTFS_SECRET_KEY",
    "PROTOMOLT_KEYCLOAK_ADMIN_PASSWORD",
    "PROTOMOLT_KEYCLOAK_CLIENT_SECRET",
    "PROTOMOLT_TRANSCRIPT_KEY",
    "PROTOMOLT_REPO_DB_PASSWORD",
]
for name in required:
    if "${%s:?" % name not in text:
        print("missing required stack variable placeholder:", name)
        sys.exit(1)
print("portainer compose requires", len(required), "secret stack variables")
for flag in ["--mesh-cluster-id", "--mesh-created-at"]:
    if flag not in text:
        print("portainer compose is missing mesh option", flag)
        sys.exit(1)
print("portainer compose enables the durable mesh directory")

krick = open("deploy/krick/compose.yml").read()
if "${PROTOMOLT_MCP_TOKEN:?" not in krick:
    print("krick compose must require PROTOMOLT_MCP_TOKEN")
    sys.exit(1)
if krick.count("~/.gitconfig:/home/protomolt/.gitconfig:ro") != 2:
    print("krick agents must receive the host git config read-only")
    sys.exit(1)
if krick.count("/work/main/dev-tools/protomolt/.git") != 4:
    print("krick agents must receive linked-worktree git metadata")
    sys.exit(1)
print("krick compose requires PROTOMOLT_MCP_TOKEN")
print("krick compose mounts git config read-only for both agents")
print("krick compose mounts linked-worktree git metadata for both agents")
PYEOF

say "postgres volumes match the data path of the image major they pin"
python3 - <<'PYEOF'
import sys
try:
    import yaml
except ImportError:
    print("SKIP: pyyaml not installed")
    sys.exit(0)

# The official postgres images moved where the server keeps its cluster. Through
# 17, PGDATA and the declared VOLUME were both /var/lib/postgresql/data. From 18,
# PGDATA is /var/lib/postgresql/<major>/docker and the VOLUME is the parent.
# Pairing an 18 image with the 17 path fails silently rather than loudly: the
# server initialises a fresh cluster on a path the compose file does not mount,
# reports healthy on an empty database, and loses it on the next recreate. A
# major bump that "needs no source changes" is exactly how that arrives, so the
# pairing is checked here rather than discovered on a deploy.
LEGACY = "/var/lib/postgresql/data"
PARENT = "/var/lib/postgresql"


def image_major(tag):
    """Leading integer of a tag: 18.6-alpine and 18-alpine both give 18."""
    digits = ""
    for char in tag:
        if not char.isdigit():
            break
        digits += char
    return int(digits) if digits else None


def postgres_tag(image):
    if image.startswith("postgres:"):
        return image.split(":", 1)[1]
    prefix = "${PROTOMOLT_POSTGRES_IMAGE:-postgres:"
    if image.startswith(prefix) and image.endswith("}"):
        return image[len(prefix):-1]
    return None


checked = 0
for path in [
    "deploy/agents/compose.yml",
    "deploy/authoring/compose.yml",
    "deploy/document-platform/compose.yml",
    "deploy/document-platform/compose-roles.yml",
    "deploy/portainer/compose.yml",
    "deploy/krick/compose.yml",
    "deploy/nano1/compose.yml",
    "docker-compose.yml",
]:
    with open(path) as handle:
        document = yaml.safe_load(handle) or {}
    for name, service in (document.get("services") or {}).items():
        image = (service or {}).get("image") or ""
        tag = postgres_tag(image)
        if tag is None:
            continue
        if service.get("entrypoint") is not None:
            # The image is also the psql client: jobs-init runs one command and
            # exits, with no data directory to place. Overriding the entrypoint
            # is what separates those from a server, so they are skipped rather
            # than made to carry a volume they never write.
            continue
        major = image_major(tag)
        if major is None:
            print(f"{path}: {name} pins a postgres tag with no readable major: {image}")
            sys.exit(1)
        expected = PARENT if major >= 18 else LEGACY
        mounted = [
            entry.split(":")[1]
            for entry in (service.get("volumes") or [])
            if isinstance(entry, str) and ":" in entry
        ]
        found = [target for target in mounted if target in (LEGACY, PARENT)]
        if found != [expected]:
            print(f"{path}: {name} runs {image}, whose PGDATA lives under {expected},")
            print(f"  but the service mounts {found or 'nothing'} there.")
            print("  A postgres major bump moves PGDATA; move the volume with it.")
            sys.exit(1)
        checked += 1
print("postgres services mount the path their image major uses:", checked)
PYEOF

say "dockerfiles: COPY sources match the Gradle installDist layout"
python3 - <<'PYEOF'
import os, sys
pairs = [
    ("apps/serve/Dockerfile", "build/install/protomolt-serve", "apps/serve/build.gradle", "protomolt-serve"),
    ("apps/serve/Dockerfile.dhi", "build/install/protomolt-serve", "apps/serve/build.gradle", "protomolt-serve"),
    ("repo/service/Dockerfile", "build/install/protomolt-repo-service", "repo/service/build.gradle", "protomolt-repo-service"),
    ("apps/document-platform/Dockerfile", "build/install/protomolt-document-platform", "apps/document-platform/build.gradle", "protomolt-document-platform"),
    ("apps/agent-host/Dockerfile", "build/install/protomolt-agent-host", "apps/agent-host/build.gradle", "protomolt-agent-host"),
    ("apps/agent-host/Dockerfile.workers", "build/install/protomolt-agent-host", "apps/agent-host/build.gradle", "protomolt-agent-host"),
]
for dockerfile, copy_source, gradle_file, distribution in pairs:
    text = open(dockerfile).read()
    if "COPY %s" % copy_source not in text:
        print(dockerfile, "does not COPY", copy_source)
        sys.exit(1)
    gradle = open(gradle_file).read()
    if "application" not in gradle:
        print(gradle_file, "applies no application plugin; the distribution cannot build")
        sys.exit(1)
    print("dockerfile OK", dockerfile, "->", copy_source)

dhi = open("apps/serve/Dockerfile.dhi").read()
from_lines = [line for line in dhi.splitlines() if line.startswith("FROM ")]
if not any("dhi.io/eclipse-temurin:25-debian13@sha256:" in line for line in from_lines):
    print("Dockerfile.dhi runtime must be digest-pinned dhi.io/eclipse-temurin:25-debian13")
    sys.exit(1)
if not any("dhi.io/eclipse-temurin:25-jdk-debian13-dev@sha256:" in line for line in from_lines):
    print("Dockerfile.dhi staged image must be digest-pinned dhi.io/eclipse-temurin:25-jdk-debian13-dev")
    sys.exit(1)
if any("alpine" in line for line in from_lines):
    print("Dockerfile.dhi must stay on Debian 13; do not use Alpine DHI tags")
    sys.exit(1)
if 'ENTRYPOINT ["java", "-cp", "/opt/protomolt-serve/lib/*", "ai.protomolt.proto.serve.ProtoMoltServe"]' not in dhi:
    print("Dockerfile.dhi must enter via java -cp (shell-less DHI has no Gradle start script)")
    sys.exit(1)
if any(line.startswith("HEALTHCHECK") for line in dhi.splitlines()):
    print("Dockerfile.dhi must not declare a HEALTHCHECK; the runtime image has no shell")
    sys.exit(1)
if "USER 10001" in dhi:
    print("Dockerfile.dhi must keep DHI nonroot (65532), not the GHCR uid 10001")
    sys.exit(1)
print("Dockerfile.dhi is a digest-pinned Debian 13 DHI runtime with a java -cp entrypoint")

agent_host = open("apps/agent-host/Dockerfile").read()
# The requirement is javac, not a particular release: this image runs delegated builds
# and tests. Asserting a version literal made the check fail the moment the JDK baseline
# moved, while a -jre image of the pinned version would have passed it.
temurin_bases = [line.split(None, 1)[1].split()[0]
                 for line in agent_host.splitlines()
                 if line.startswith("FROM eclipse-temurin:")]
if not temurin_bases:
    print("agent-host image must build on an eclipse-temurin base")
    sys.exit(1)
if not all(base.endswith("-jdk") for base in temurin_bases):
    print("agent-host image must include javac for delegated build and test work,",
          "found:", ", ".join(temurin_bases))
    sys.exit(1)
print("agent-host image includes a JDK for delegated build and test work")
if "chmod 755 /home/protomolt" not in agent_host:
    print("agent-host image home must be readable by provider file watchers")
    sys.exit(1)
print("agent-host image home is readable by provider file watchers")

workers = open("apps/agent-host/Dockerfile.workers").read()
for target in ["common", "java", "cpp"]:
    if " AS %s" % target not in workers:
        print("worker Dockerfile is missing target", target)
        sys.exit(1)
for tool in ["buf", "bun", "docker", "grpcurl", "protoc", "uv"]:
    if tool not in workers:
        print("worker Dockerfile is missing common tool", tool)
        sys.exit(1)
for version in ["25.0.5.1+2-tem", "26.0.2.1+1-tem", "25.6.5.1-graalce"]:
    if version not in workers:
        print("worker Java target is missing SDKMAN candidate", version)
        sys.exit(1)
if "protobuf-compiler-grpc" not in workers or "protoc-gen-grpc-java" not in workers:
    print("worker language targets must carry their gRPC generators")
    sys.exit(1)
print("worker images carry common gRPC tools and pinned Java SDKs")
PYEOF

say "mcp-inspector lane: engines.node matches pinned @modelcontextprotocol/inspector"
python3 - <<'PYEOF'
import json, sys

with open("tests/mcp-inspector/package.json", encoding="utf-8") as handle:
    manifest = json.load(handle)
with open("tests/mcp-inspector/package-lock.json", encoding="utf-8") as handle:
    lock = json.load(handle)

inspector_pkg = "@modelcontextprotocol/inspector"
inspector_meta = lock.get("packages", {}).get(f"node_modules/{inspector_pkg}", {})
inspector_node = (inspector_meta.get("engines") or {}).get("node", "").strip()
if not inspector_node:
    print(f"tests/mcp-inspector/package-lock.json is missing engines.node on {inspector_pkg}")
    sys.exit(1)

manifest_node = (manifest.get("engines") or {}).get("node", "").strip()
lock_root_node = (lock.get("packages", {}).get("", {}).get("engines") or {}).get("node", "").strip()
if manifest_node != inspector_node:
    print(f"tests/mcp-inspector/package.json engines.node ({manifest_node!r}) != {inspector_pkg} ({inspector_node!r})")
    sys.exit(1)
if lock_root_node != inspector_node:
    print(f"tests/mcp-inspector/package-lock.json root engines.node ({lock_root_node!r}) != {inspector_pkg} ({inspector_node!r})")
    sys.exit(1)

manifest_ver = (manifest.get("devDependencies") or {}).get(inspector_pkg)
lock_root_ver = (lock.get("packages", {}).get("", {}).get("devDependencies") or {}).get(inspector_pkg)
pinned_ver = inspector_meta.get("version")

def version_gap(manifest_version, lock_root_version, pinned_version):
    if manifest_version != pinned_version or lock_root_version != pinned_version:
        return (
            f"version mismatch: package.json={manifest_version!r}, "
            f"lock root={lock_root_version!r}, pinned={pinned_version!r}"
        )
    return None

gap = version_gap(manifest_ver, lock_root_ver, pinned_ver)
if gap:
    print(f"tests/mcp-inspector {gap}")
    sys.exit(1)

mismatch = f"{pinned_ver}-mismatch"
fixtures = (
    ("package.json", mismatch, lock_root_ver, pinned_ver),
    ("lock root", manifest_ver, mismatch, pinned_ver),
    ("pinned inspector", manifest_ver, lock_root_ver, mismatch),
)
for label, fixture_manifest, fixture_lock, fixture_pinned in fixtures:
    if version_gap(fixture_manifest, fixture_lock, fixture_pinned) is None:
        print(f"version mismatch fixture was accepted for {label}")
        sys.exit(1)
print(f"mcp-inspector {pinned_ver} and lane manifests agree on engines.node: {inspector_node}")
PYEOF

say "starter publish workflows: external images derive from Compose defaults and assert rendered digests"
python3 - <<'PYEOF'
import re, sys
try:
    import yaml
except ImportError:
    print("SKIP: pyyaml not installed")
    sys.exit(0)

SPECS = [
    (
        ".github/workflows/agents-starter-publish.yml",
        ["deploy/agents/compose.yml", "deploy/agents/compose.kimi.yml"],
        [
            ("bootstrap", "PROTOMOLT_ALPINE_IMAGE", "alpine", "ALPINE_TAG", "ALPINE_DIGEST", "alpine"),
            ("kimi-init", "PROTOMOLT_ALPINE_IMAGE", "alpine", "ALPINE_TAG", "ALPINE_DIGEST", "alpine"),
            ("rustfs", "PROTOMOLT_RUSTFS_IMAGE", "rustfs/rustfs", "RUSTFS_TAG", "RUSTFS_DIGEST", "rustfs"),
            ("rustfs-init", "PROTOMOLT_CURL_IMAGE", "curlimages/curl", "CURL_TAG", "CURL_DIGEST", "curl"),
            ("repo-postgres", "PROTOMOLT_POSTGRES_IMAGE", "postgres", "POSTGRES_TAG", "POSTGRES_DIGEST", "postgres"),
            ("repo-init", "PROTOMOLT_GRPCURL_IMAGE", "fullstorydev/grpcurl", "GRPCURL_TAG", "GRPCURL_DIGEST", "grpcurl"),
        ],
    ),
    (
        ".github/workflows/authoring-starter-publish.yml",
        ["deploy/authoring/compose.yml"],
        [
            ("bootstrap", "PROTOMOLT_ALPINE_IMAGE", "alpine", "ALPINE_TAG", "ALPINE_DIGEST", "alpine"),
            ("rustfs", "PROTOMOLT_RUSTFS_IMAGE", "rustfs/rustfs", "RUSTFS_TAG", "RUSTFS_DIGEST", "rustfs"),
            ("rustfs-init", "PROTOMOLT_CURL_IMAGE", "curlimages/curl", "CURL_TAG", "CURL_DIGEST", "curl"),
            ("repo-postgres", "PROTOMOLT_POSTGRES_IMAGE", "postgres", "POSTGRES_TAG", "POSTGRES_DIGEST", "postgres"),
            ("jobs-postgres", "PROTOMOLT_POSTGRES_IMAGE", "postgres", "POSTGRES_TAG", "POSTGRES_DIGEST", "postgres"),
            ("repo-init", "PROTOMOLT_GRPCURL_IMAGE", "fullstorydev/grpcurl", "GRPCURL_TAG", "GRPCURL_DIGEST", "grpcurl"),
        ],
    ),
]


def jq_service_expr(service):
    return f".{service}.image" if "-" not in service else f'.["{service}"].image'


def starter_publish_gap(assemble_script, services_map, bindings):
    for match in re.finditer(r"(?m)^\s*[A-Z_]+_DIGEST=\$\(multiarch_digest\s+([^\)]+)\)", assemble_script):
        arg = match.group(1).strip()
        if not re.fullmatch(r'"\$[A-Z_]+_TAG"', arg):
            return f"multiarch_digest must take a derived $_TAG variable, got {arg}"
    seen_defaults = {}
    for service, env_var, repo, tag_var, digest_var, jq_arg in bindings:
        image = (services_map.get(service) or {}).get("image") or ""
        prefix = f"${{{env_var}:-{repo}:"
        if not (image.startswith(prefix) and image.endswith("}")):
            return f"service {service} image {image!r} does not declare {prefix}<tag>}}"
        default_ref = image[len(f"${{{env_var}:-"):-1]
        tag_part = default_ref[len(repo) + 1:]
        if not tag_part or any(ch in default_ref for ch in "$}@ "):
            return f"service {service} default image ref is malformed: {default_ref!r}"
        if env_var in seen_defaults and seen_defaults[env_var] != default_ref:
            return f"shared {env_var} default differs across services: {seen_defaults[env_var]} != {default_ref}"
        seen_defaults[env_var] = default_ref
        call = f"compose_default_tag {service} {env_var} {repo}"
        if call not in assemble_script:
            return f"missing Compose tag derivation: {call}"
        digest_call = f'{digest_var}=$(multiarch_digest "${tag_var}")'
        if digest_call not in assemble_script:
            return f"missing derived multiarch_digest call: {digest_call}"
        arg_bind = f'--arg {jq_arg} "{repo}@${digest_var}"'
        if arg_bind not in assemble_script:
            return f"missing rendered-bundle jq arg binding: {arg_bind}"
        service_assert = f"{jq_service_expr(service)} == ${jq_arg}"
        if service_assert not in assemble_script:
            return f"missing rendered-bundle jq service assertion: {service_assert}"
    return None


for workflow_path, compose_paths, bindings in SPECS:
    with open(workflow_path, encoding="utf-8") as handle:
        workflow = yaml.safe_load(handle)
    steps = (((workflow.get("jobs") or {}).get("bundle") or {}).get("steps") or [])
    assemble = next((step.get("run") for step in steps if step.get("id") == "assemble"), None)
    if not assemble:
        print(f"{workflow_path}: missing bundle.steps[id=assemble].run")
        sys.exit(1)
    merged_services = {}
    for compose_path in compose_paths:
        with open(compose_path, encoding="utf-8") as handle:
            doc = yaml.safe_load(handle) or {}
        merged_services.update(doc.get("services") or {})
    gap = starter_publish_gap(assemble, merged_services, bindings)
    if gap:
        print(f"{workflow_path}: {gap}")
        sys.exit(1)

    # Negative self-tests: literal multiarch_digest pin, missing rendered-digest check,
    # and diverging shared defaults must all be refused.
    literal_pin = assemble.replace('multiarch_digest "$POSTGRES_TAG"', "multiarch_digest postgres:18.6-alpine")
    if literal_pin == assemble or starter_publish_gap(literal_pin, merged_services, bindings) is None:
        print(f"{workflow_path}: negative fixture accepted literal multiarch_digest tag")
        sys.exit(1)
    missing_assert = assemble.replace('.["repo-postgres"].image == $postgres', ".bootstrap.image == $alpine")
    if missing_assert == assemble or starter_publish_gap(missing_assert, merged_services, bindings) is None:
        print(f"{workflow_path}: negative fixture accepted missing repo-postgres digest assertion")
        sys.exit(1)
    print("starter publish parity OK", workflow_path)

authoring_services = {}
with open("deploy/authoring/compose.yml", encoding="utf-8") as handle:
    authoring_services.update((yaml.safe_load(handle) or {}).get("services") or {})
diverged = {k: dict(v) for k, v in authoring_services.items()}
diverged["jobs-postgres"]["image"] = "${PROTOMOLT_POSTGRES_IMAGE:-postgres:18.6-alpine}"
with open(".github/workflows/authoring-starter-publish.yml", encoding="utf-8") as handle:
    authoring_assemble = next(
        s["run"] for s in yaml.safe_load(handle)["jobs"]["bundle"]["steps"] if s.get("id") == "assemble"
    )
if starter_publish_gap(authoring_assemble, diverged, SPECS[1][2]) is None:
    print("negative fixture accepted diverging repo-postgres and jobs-postgres defaults")
    sys.exit(1)
PYEOF

say "no em dashes in authored deployment files"
python3 - <<'PYEOF'
import glob, sys
paths = []
for pattern in ["deploy/krick/*", "deploy/portainer/*", "deploy/nano1/*",
                "deploy/workers/*", "deploy/agents/*", "deploy/authoring/*",
                "core/codegen/provenance/*",
                ".github/workflows/agents-starter-publish.yml",
                ".github/workflows/authoring-starter-publish.yml",
                "scripts/agent-host-live.sh", "scripts/check-deployment-statics.sh",
                "scripts/nano1-worker-build-smoke.sh", "scripts/prepull-redpanda-image.sh",
                "repo/service/Dockerfile", "apps/agent-host/Dockerfile",
                "apps/agent-host/Dockerfile.workers"]:
    paths.extend(p for p in glob.glob(pattern) if not p.endswith("/"))
bad = []
for path in paths:
    try:
        text = open(path, encoding="utf-8").read()
    except (IsADirectoryError, UnicodeDecodeError):
        continue
    if "\u2014" in text or "\u2013" in text:
        bad.append(path)
if bad:
    print("em dash found in:", ", ".join(bad))
    sys.exit(1)
print("no em dashes in", len(paths), "files")
PYEOF

say "redpanda fixture image pin agrees across catalog, compose, and Java tests"
scripts/prepull-redpanda-image.sh --check-pins

say "Apicurio registry image agrees across the catalog, Compose, and Java test fixtures"
python3 - <<'PYEOF'
from pathlib import Path
import tomllib

def compact(source):
    """Java or Gradle code without comments or layout; strings are kept whole."""
    kept, i, quote = [], 0, None
    while i < len(source):
        pair = source[i:i + 2]
        if quote:
            if source[i] == "\\":
                kept.append(pair)
                i += 2
                continue
            if source[i] == quote:
                quote = None
        elif pair == "//":
            end = source.find("\n", i)
            i = len(source) if end < 0 else end
            continue
        elif pair == "/*":
            end = source.find("*/", i + 2)
            if end < 0:
                raise SystemExit("unterminated block comment")
            i = end + 2
            continue
        elif source[i] in "\"'":
            quote = source[i]
        elif source[i].isspace():
            i += 1
            continue
        kept.append(source[i])
        i += 1
    return "".join(kept)

def apicurio_gap(versions, gradle, compose, fixtures):
    # build.gradle reads the apicurio-image key, so a catalog without it must
    # fail here even when the SDK version equals the image tag.
    tag = versions["apicurio-image"]
    repository = "apicurio/apicurio-registry"
    image = f"{repository}:{tag}"
    name = "protomolt.test.apicurio.image"

    def stray(code, expected):
        # Every image named in code must be the expected one, so a correct
        # copy elsewhere cannot stand in for the one that is used.
        return any(not rest.startswith(expected) for rest in code.split(repository + ":")[1:])

    injected = '${libs.versions.apicurio.image.get()}"'
    code = compact(gradle)
    spellings = (f"""systemProperty{paren}{q}{name}{q},"{repository}:{injected}"""
                 for paren in ("", "(") for q in ("'", '"'))
    if code.count(name) != 1 or not any(s in code for s in spellings) or stray(code, injected):
        return f"build.gradle must set '{name}' once, to the apicurio-image catalog version"
    pins = []
    for line in compose.splitlines():
        entry = line.split(" #")[0].strip()
        if repository in entry and not entry.startswith("#"):
            key, _, value = entry.partition(":")
            pins.append((key, value.strip().strip("\"'")))
    if not pins or any(pin != ("image", image) for pin in pins):
        return f"every Apicurio registry in Compose must use {image}"
    default = f'System.getProperty("{name}","{image}")'
    for path, text in fixtures.items():
        code = compact(text)
        if default not in code or stray(code, f'{tag}"'):
            return f"{path} must default to {image} and name no other registry image"
    return None

with open("gradle/libs.versions.toml", "rb") as catalog:
    versions = tomllib.load(catalog)["versions"]
gradle = Path("build.gradle").read_text()
compose = Path("docker-compose.integration.yml").read_text()
fixtures = {}
for module in ("schema/apicurio/runtime", "schema/confluent"):
    fixture, = Path(module, "src/test/java").rglob("ApicurioRegistryContainer.java")
    fixtures[fixture] = fixture.read_text()
gap = apicurio_gap(versions, gradle, compose, fixtures)
if gap:
    raise SystemExit(gap)

# Self-tests on small inputs, so they do not depend on how the tree is laid out.
name = "protomolt.test.apicurio.image"
pinned = "apicurio/apicurio-registry:1.0.0"
stale = "apicurio/apicurio-registry:0.0.0"
keyed = '"apicurio/apicurio-registry:${libs.versions.apicurio.image.get()}"'
sdk = keyed.replace("apicurio.image.get", "apicurio.get")
assign = f"systemProperty '{name}', {keyed}\n"
call = f'System.getProperty("{name}", "{pinned}");\n'
old_call = call.replace(pinned, stale)
good = {"versions": {"apicurio-image": "1.0.0"}, "gradle": assign,
        "compose": f"    image: {pinned}\n", "fixtures": {"Fixture.java": call}}

def check(**change):
    return apicurio_gap(**{**good, **change})

for label, change in (
    ("the plain spelling", {}),
    ("a quoted, commented Compose pin", {"compose": f'    image:  "{pinned}" # registry\n'}),
    ("a parenthesized assignment", {"gradle": f'systemProperty("{name}", {keyed})\n'}),
    ("a wrapped default", {"fixtures": {"Fixture.java": call.replace("(", "(\n    ").replace(", ", ",\n    ")}}),
):
    if check(**change) is not None:
        raise SystemExit(f"self-test refused {label}")
for label, change in (
    ("build.gradle reading the SDK key", {"gradle": assign.replace(keyed, sdk)}),
    ("a second Gradle assignment", {"gradle": assign + f'systemProperty "{name}", "other"\n'}),
    ("a renamed system property", {"gradle": assign.replace(name, name + ".other")}),
    ("a Gradle pin kept in a comment", {"gradle": assign.replace(keyed, f'"{stale}" // {keyed}')}),
    ("a space inside the property name", {"gradle": assign.replace(name, name.replace(".", ". ", 1))}),
    ("a space inside the default image", {"fixtures": {"Fixture.java": call.replace(":1.0.0", ": 1.0.0")}}),
    ("a second Compose pin", {"compose": good["compose"] + f"    image: {stale}\n"}),
    ("a stale default", {"fixtures": {"Fixture.java": old_call}}),
    ("a default in a block comment", {"fixtures": {"Fixture.java": f"/*\n{call}*/\n{old_call}"}}),
    ("a default in a trailing comment", {"fixtures": {"Fixture.java": old_call.rstrip() + " // " + call}}),
    ("a default in an unused field", {"fixtures": {"Fixture.java": old_call + "String UNUSED = " + call}}),
):
    if check(**change) is None:
        raise SystemExit(f"self-test accepted {label}")
try:
    check(versions={"apicurio": "1.0.0"})
except KeyError as missing:
    if missing.args != ("apicurio-image",):
        raise
else:
    raise SystemExit("self-test accepted a catalog without apicurio-image")
PYEOF

say "environment variables documented"
scripts/check-env-vars-documented.sh

say "PASS: deployment statics"
