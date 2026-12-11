#!/usr/bin/env bash
# Use the console's locked Playwright runtime so starter checks exercise the same Chromium build.
set -euo pipefail
cd "$(dirname "$0")/../.."
: "${RUNNER_TEMP:?}" "${GITHUB_ENV:?}"
INSTALL_DIR="$RUNNER_TEMP/protomolt-agents-playwright"
PLAYWRIGHT_VERSION=$(jq -er '.packages["node_modules/playwright"].version | strings | select(length > 0)' \
  apps/console/package-lock.json) || {
  echo "The console lockfile must specify the Playwright runtime version" >&2
  exit 1
}
npm install --prefix "$INSTALL_DIR" --no-save --package-lock=false "playwright@$PLAYWRIGHT_VERSION"
"$INSTALL_DIR/node_modules/.bin/playwright" install --with-deps chromium
CHROME_BIN=$(node -e 'console.log(require(process.argv[1]).chromium.executablePath())' \
  "$INSTALL_DIR/node_modules/playwright")
test -x "$CHROME_BIN"
printf 'CHROME_BIN=%s\n' "$CHROME_BIN" >> "$GITHUB_ENV"
"$CHROME_BIN" --version
