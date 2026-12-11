#!/usr/bin/env bash
set -euo pipefail

data="$RUNNER_TEMP/public-maven"
mkdir -p "$data"
jar="$data/reposilite.jar"
if [[ ! -f "$jar" ]]; then
  curl --fail --silent --show-error --location --connect-timeout 10 --max-time 120 --retry 2 \
    https://maven.reposilite.com/releases/com/reposilite/reposilite/3.6.8/reposilite-3.6.8-all.jar -o "$jar"
fi
echo "4df50de5be2e772caa9574525f2adc54bbbf6c2b34c3acd403632cfea15971e8  $jar" | sha256sum --check

action_dir=$(cd "$GITHUB_ACTION_PATH" && pwd)
(
  cd "$data"
  exec java -Xmx192m --enable-native-access=ALL-UNNAMED -Dreposilite.status.remote-version-check=false -jar "$jar" \
    --no-color --level=DEBUG \
    --hostname=127.0.0.1 --port=18081 --disable-it --working-directory="$data" \
    --shared-configuration="$action_dir/repositories.json"
) > "$data/server.log" 2>&1 < /dev/null &
pid=$!
for _ in {1..30}; do
  if ! kill -0 "$pid" 2>/dev/null; then
    cat "$data/server.log" >&2
    exit 1
  fi
  if [[ -f "$data/.local/reposilite.address" ]] &&
      curl --fail --silent --max-time 2 --output /dev/null http://127.0.0.1:18081/api/maven/details/releases; then
    # Reposilite passes an upstream 429 from Central or the Plugin Portal
    # straight to Gradle. Gradle's default is 3 tries 1 s and 2 s apart, after
    # which it disables the whole repository (runs 48169699082, 48602804236).
    # 6 tries from a 2 s backoff ride out about a minute of throttling.
    mkdir -p "$RUNNER_TEMP/toolkit-gradle-home"
    cat >> "$RUNNER_TEMP/toolkit-gradle-home/gradle.properties" <<'PROPS'
systemProp.org.gradle.internal.repository.max.tentatives=6
systemProp.org.gradle.internal.repository.initial.backoff=2000
PROPS
    echo "GRADLE_USER_HOME=$RUNNER_TEMP/toolkit-gradle-home" >> "$GITHUB_ENV"
    echo 'PROTOMOLT_PUBLIC_MAVEN_URL=http://127.0.0.1:18081/releases' >> "$GITHUB_ENV"
    exit 0
  fi
  sleep 1
done
echo 'Timed out starting the public Maven mirror' >&2
cat "$data/server.log" >&2 || true
exit 1
