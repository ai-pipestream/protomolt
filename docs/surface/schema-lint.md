# Lint a protobuf schema

Run `lint-schema` before publishing a schema to catch missing documentation,
unused types and contradictory options. The CLI, MCP and the `LintSchema`
RPC use the same action and require the schema read scope.

## Run the CLI

Save a request as `request.json`. This one checks a field that a search client
expects to query and an enum that the public message never uses.

```json
{
  "schema": {
    "root": "book.proto",
    "sources": {
      "book.proto": "syntax = \"proto3\"; package library; message Book { string title = 1; } enum State { UNKNOWN = 0; }"
    }
  },
  "entryTypes": ["library.Book"],
  "searchableFields": ["library.Book.title"]
}
```

```shell
protomolt-cli lint-schema --format terminal --input-file request.json
protomolt-cli lint-schema --format plain < request.json
protomolt-cli lint-schema --strict < request.json > report.json
```

The first two commands exit 0 with warnings. The third writes the same
findings as JSON and exits 1. Any fatal or error finding returns 1 even
without `--strict`. Invalid CLI arguments or unreadable JSON return 2.
Terminal output groups each message with its location and shows the total.
Plain output uses one line per finding. JSON is the default.

## Select the input

Use a [schema source](actions.md) with one of `sources`, `descriptorSetBase64`
or a registered message `type`. Include the imported option definitions
when supplying sources. A root path or type selects its file. Otherwise the
action checks files outside the import dependencies. Imported declarations
are available for linking and reachability.

Use `subject` to select a single file by exact import path within the resolved
schema. With no `schema`, the host looks up that path among registered message
descriptors. For example, a host with the shop demo loaded accepts
`{"subject":"demo/shop/v1/shop.proto"}`. The standalone CLI has no remote
registry connection. To check a particular registry version or an alias,
pass its exported schema and use the file path in that export.

RPC request and response types and any fully qualified `entryTypes` are public
roots. When neither is present, all top-level messages and enums are public.
References through fields, including map values, keep types reachable.
Synthetic map entries receive no findings.

List fully qualified names in `searchableFields` or set the field's
`meta.v1` label `searchable` to the string `true`. These fields need an explicit
enabled indexing hint.

## Read the report

The [JSON report schema](lint-report.schema.json) describes the `issues`
array. A clean report is `{"issues":[]}`. Match on `ruleId` and `severity`.
Each finding names its import path in `file` and its fully qualified element
in `path`. Resolution failures use `/schema` and use `<schema>` when the file
is unknown. Invalid selection names use `<request>` and the request field path.

| Rule ID | Severity | Message template |
|---|---|---|
| `source.unresolved` | Fatal | Cannot resolve schema: {reason} |
| `target.unknown` | Fatal | Unknown lint target: {name} |
| `meta.description` | Warning | Add a meta.v1 description to this {element}. |
| `type.unused` | Warning | This {type} is unreachable from the entry types. |
| `index.missing` | Warning | Declare an indexing hint for this searchable field. |
| `index.disabled` | Error | This searchable field disables indexing. |
| `index.invalid` | Error | Invalid index hint: {reason} |
| `validation.invalid` | Error | Invalid field rule: {reason} |
| `validation.bounds` | Error | The declared {unit} constraints cannot all hold. |

Description checks cover messages and fields, including blank descriptions.
Bounds checks compare exact, minimum and maximum lengths in characters or
bytes, item counts and map sizes, including rules inside collections.
Numeric rules can describe disjoint ranges. The linter leaves their evaluation
and arbitrary CEL expressions to the validator.

The CLI test suite runs the shipped shop schema with its metadata, validation
and index options and validates the JSON output against the published schema.

```shell
./gradlew :protomolt-cli:test --tests '*LintSchemaCliTest'
```
