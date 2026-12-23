#!/usr/bin/env bash
set -euo pipefail

data="$RUNNER_TEMP/public-maven"
mkdir -p "$data"
jar="$data/reposilite.jar"
checksum="4df50de5be2e772caa9574525f2adc54bbbf6c2b34c3acd403632cfea15971e8  $jar"
# The restored cache may come from before a mirror upgrade and hold the old jar.
if [[ ! -f "$jar" ]] || ! sha256sum --check --status <<< "$checksum"; then
  curl --fail --silent --show-error --location --connect-timeout 10 --max-time 120 --retry 2 \
    https://maven.reposilite.com/releases/com/reposilite/reposilite/3.6.8/reposilite-3.6.8-all.jar -o "$jar"
fi
sha256sum --check <<< "$checksum"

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
    gradle_home="$RUNNER_TEMP/toolkit-gradle-home"
    bash "$GITHUB_ACTION_PATH/configure-gradle.sh" "$gradle_home"
    echo "GRADLE_USER_HOME=$gradle_home" >> "$GITHUB_ENV"
    echo 'PROTOMOLT_PUBLIC_MAVEN_URL=http://127.0.0.1:18081/releases' >> "$GITHUB_ENV"
    exit 0
  fi
  sleep 1
done
echo 'Timed out starting the public Maven mirror' >&2
cat "$data/server.log" >&2 || true
exit 1
