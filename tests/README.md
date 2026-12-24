# tests/

Cross-module test infrastructure that belongs to no single library.

| Gradle project | Directory | What it is |
|---|---|---|
| `:protomolt-system-tests` | `tests/system` | Unpublished end-to-end system tests exercising the toolkit across module boundaries, plus the generator behind `docs/generated/action-inventory.json` |
| none (Node) | `tests/mcp-inspector` | MCP compatibility lane: the pinned official MCP Inspector CLI against the stdio and streamable-HTTP servers; see [its README](mcp-inspector/README.md) |
| none (single-file Java) | `tests/public-maven-cache` | Source-launched checks: one (`java tests/public-maven-cache/RetryPropertiesTest.java`) that the public Maven cache action's `configure-gradle.sh` writes Gradle's repository retry properties without corrupting an existing `gradle.properties`, one (`java tests/public-maven-cache/DiagnoseWarningsTest.java`) that its `diagnose.sh` warns about exactly the paths no upstream served, one (`java tests/public-maven-cache/StaleMirrorJarTest.java`) that its `start.sh` replaces a restored jar whose checksum is not the pinned one, one (`java tests/public-maven-cache/CarryOverTest.java`) that `start.sh` carries over the releases of an older cache, and one (`java tests/public-maven-cache/MirrorFrontTest.java`) that `MirrorFront.java` remembers the paths no upstream has; all run by toolkit-consumer's `candidate-consumer` job |

Refresh the checked-in action inventory after changing action registration:

```shell
./gradlew :protomolt-system-tests:generateActionInventory --max-workers=2
```

The inventory check compares that document with the running catalogs, so
stale names or manual count claims fail the build. See
[building and testing](../docs/operations/building.md).
