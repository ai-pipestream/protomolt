#!/usr/bin/env bash
# Keeps CI's copies of the Docker Hub images its tests start.
#
# Docker Hub limits anonymous pulls per address, and hosted runners share
# addresses, so a job can be refused on its first pull. The images are therefore
# copied once to a registry that does not limit CI and are pulled from there.
# The list is .github/ci-images.txt: the jobs that use an image, then the image.
#
#   ci-images.sh restore <job>   Pull the job's images from the copies and give
#                                them their own names, so that Compose and
#                                Testcontainers find them locally. Pull missing copies from
#                                Docker Hub before Compose starts.
#   ci-images.sh restore-ci <job>  Log in for one restore and always log out.
#   ci-images.sh save            Copy every listed image that has no copy yet.
#   ci-images.sh check           Fail when a Docker Hub image that the
#                                integration stack or a test names is not listed.
#
# CI_IMAGES_REPOSITORY names the repository of the copies. Each image is one tag.
# A copy is never replaced: to take a newer build of a tag that moves, such as
# postgres:19-alpine, delete the copy.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

list=.github/ci-images.txt
repository="${CI_IMAGES_REPOSITORY:-ghcr.io/ai-pipestream/protomolt-ci-images}"

# images [job]: the listed images, or those of one job.
images() {
  awk -v job="${1:-}" '
    /^[[:space:]]*(#|$)/ { next }
    { n = split($1, jobs, ","); for (i = 1; i <= n; i++) if (job == "" || jobs[i] == job) { print $2; break } }
  ' "$list"
}

copy_of() {
  printf '%s:%s\n' "$repository" "${1//[\/:]/_}"
}

restore_one() {
  local image="$1" copy
  copy=$(copy_of "$image")
  if python3 scripts/registry_retry.py pull "$copy"; then
    docker tag "$copy" "$image" || return 1
    echo "from the copy: $image"
  else
    # The pinned Redpanda fixture has its own pull and diagnostics step.
    if [[ "$image" != docker.redpanda.com/* ]]; then
      echo "pulling from Docker Hub: $image"
      python3 scripts/registry_retry.py pull "$image"
    fi
  fi
}

save_one() {
  local image="$1" copy
  copy=$(copy_of "$image")
  if docker buildx imagetools inspect "$copy" >/dev/null 2>&1; then
    echo "already copied: $image"
    return
  fi
  python3 scripts/registry_retry.py pull "$image" &&
    docker tag "$image" "$copy" &&
    docker push --quiet "$copy" >/dev/null || return 1
  # Hosted runners have too little disk for all of them at once.
  docker image rm "$image" "$copy" >/dev/null
  echo "copied: $image"
}

logout_ghcr() {
  local status=$?
  if ! docker logout ghcr.io && (( status == 0 )); then
    exit 1
  fi
  exit "$status"
}

case "${1:-}" in
  restore|restore-ci)
    job="${2:?Name the job}"
    if [[ "$1" == restore-ci ]]; then
      trap logout_ghcr EXIT
      python3 scripts/registry_retry.py login ghcr.io \
        || echo "::warning::No access to the image copies. Trying public pulls."
      unset REGISTRY_USER REGISTRY_TOKEN
    fi
    export -f restore_one copy_of
    export repository
    images "$job" | xargs -r -P 4 -I {} bash -c 'restore_one "$1"' _ {}
    ;;
  save)
    failed=0
    while read -r image; do
      if ! save_one "$image"; then
        echo "::warning title=CI image not copied::$image (the next push to main tries again)"
        failed=1
      fi
    done < <(images)
    exit "$failed"
    ;;
  check)
    # The version catalog holds some tags; the root build.gradle puts them after the image names.
    tag_of() { sed -n "s/^$1-image = \"\(.*\)\"$/\1/p" gradle/libs.versions.toml; }
    used=$(
      sed -n 's/^ *image: *//p' docker-compose.integration.yml
      git grep -hoE '"([a-z0-9.-]+/)?[a-z0-9_-]+/[a-z][a-z0-9._-]+:v?[0-9][A-Za-z0-9._-]*"|(parse|Container)\("[a-z0-9_-]+:[A-Za-z0-9._-]+"' \
        -- '*/src/test/*.java' '*/src/testFixtures/*.java' | grep -oE '"[^"]+"$' | tr -d '"'
      echo "apicurio/apicurio-registry:$(tag_of apicurio)"
      echo "localstack/localstack:$(tag_of localstack)"
      echo "opensearchproject/opensearch:$(tag_of opensearch)"
      echo "qdrant/qdrant:$(tag_of qdrant)"
      echo "solr:$(tag_of solr)"
      tag_of redpanda
    )
    unlisted=$(comm -23 <(grep -vE '^(ghcr|quay)\.io/' <<< "$used" | sort -u) <(images | sort -u))
    if [[ -n "$unlisted" ]]; then
      printf 'FAIL: not in %s:\n%s\n' "$list" "$unlisted" >&2
      exit 1
    fi
    echo "CI image list OK: $(images | wc -l) images"
    ;;
  *)
    sed -n '2,/^set /{/^set /d;s/^# \{0,1\}//;p}' "${BASH_SOURCE[0]}" >&2
    exit 2
    ;;
esac
