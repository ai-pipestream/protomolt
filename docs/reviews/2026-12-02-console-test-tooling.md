# December 2 console test tooling override

| Dependency | Main | Verified version | Reached through |
|---|---|---|---|
| glob | 13.0.7 | 14.0.7 | @vue/test-utils 2.6.0, js-beautify 2.0.3 |
| editorconfig | 3.0.2 | 4.0.2 | @vue/test-utils 2.6.0, js-beautify 2.0.3 |
| minimatch | 10.2.6 | 11.0.10 | glob and editorconfig |

On main, the full console audit reported five moderate package entries from three advisories: glob [GHSA-qxr8-q827-836c](https://github.com/advisories/GHSA-qxr8-q827-836c) and minimatch [GHSA-g3hv-75wg-m249](https://github.com/advisories/GHSA-g3hv-75wg-m249) and [GHSA-c859-jr93-m5j4](https://github.com/advisories/GHSA-c859-jr93-m5j4). The first fixed releases are glob 14.0.6 and minimatch 11.0.8, and minimatch 10 has no fixed release. js-beautify 2.0.3 is the latest release and declares glob ^13.0.6 and editorconfig ^3.0.2, so no published @vue/test-utils or js-beautify release can select them. [glob #1029](https://git.rokkon.com/ai-pipestream/protomolt/issues/1029) · [minimatch #1030](https://git.rokkon.com/ai-pipestream/protomolt/issues/1030)

## Compatibility decision

- **js-beautify override.** `apps/console/package.json` overrides glob and editorconfig for js-beautify 2.0.3 only. glob 14 and editorconfig 4 both declare minimatch 11, so minimatch itself is not overridden. @vue/test-utils 2.6.0 bundles the beautifier into its own files, and `html()` loads none of these packages. They run only behind the `js-beautify`, `html-beautify` and `css-beautify` commands, which call `glob.hasMagic()`, `globSync()` with `absolute` and `ignore`, and `editorconfig.parseSync()`.
- **glob 14, not 15.** glob 15.0.0 is the `latest` tag and is also outside the advisory range. The override uses 14.0.7, the `v14-legacy` tag, because it is the smallest step from the declared 13 line that carries the fix. glob 15 moves to path-scurry 4 and drops minipass, and it was not run against the beautifier commands. A Renovate proposal to raise the override to 15 needs its own qualification.
- **Node floor.** editorconfig 4.0.2 requires Node 22 or newer and its commander 15.1.0 requires 22.12.0. This does not raise the console's floor. jsdom 31.0.1 already limits a development install to Node 22.22.2, 24.15.0 or 26 and newer, and CI uses Node 26. No production dependency changed.
- **Removal.** Delete the override when a @vue/test-utils release drops js-beautify from its dependencies, as its main branch already has, or when js-beautify publishes ranges that admit the fixed releases. A js-beautify release other than 2.0.3 is not overridden, so the audit reports the advisories again if it keeps the old ranges.

## Verification

Node 26.14.0 and npm 11.21.3 installed the lockfile without changing its checksum, and npm 10.9.9 on Node 22.23.5 installed it cleanly too. Every changed lockfile entry is reachable only through js-beautify. The full and production-only npm audits both reported zero vulnerabilities. All 815 console unit tests passed, type checking passed, and the production build output matched main byte for byte.

The three beautifier commands ran with `--editorconfig` on a fixture of magic, brace, `node_modules` and `.git` globs. Their output and the rewritten files matched main byte for byte, including tab indentation and a 40 column wrap from a nested section. `html()` output also matched. The glob advisory's reproduction payload took about 8.5 seconds as a pattern or an ignore entry on main and now fails with a `RangeError` in about 25 milliseconds.
