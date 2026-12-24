# Agent host

`protomolt-agent-host` keeps a coding agent (Codex, Kimi, Cursor, Antigravity,
Muse Code), a local OpenAI-compatible model, or the worker-only fixture attached
to the delegation tools on a ProtoMolt server. The server remains the
coordinator and transcript authority. The host owns the model process, local
workspace, MCP cursor, and provider session. The `PROTOMOLT_AGENT_*`
variables that seed the command-line flags are in the
[environment-variable reference](../operations/environment-variables.md).

The host long-polls `/mcp` over a pooled connection: HTTP/2 over TLS, HTTP/1.1
for an `http` URL. A model receives only events relevant to its role and must
return a JSON command batch. The host checks all of the following before calling
a tool:

- every relevant event cursor appears exactly once and in order;
- the tool is allowed for the configured worker or coordinator role;
- worker and coordinator identities cannot be overridden by model output;
- the command count is between 1 and 16;
- every command is the delegation verb's own request message; and
- every MCP command succeeds before the saved cursor advances.

A command's arguments are the canonical proto3 JSON of the request message the
verb takes: `delegation-accept` carries an `AcceptTaskRequest`,
`delegation-reject` a `RejectTaskRequest`,
`delegation-candidate` a `SubmitCandidateRequest`, and so on for the other
delegation commands. The host parses the arguments into that message, refusing
any member no field declares, and applies the message's own validation rules.
Those are the rules the coordinator applies when the call arrives, message-level
CEL included. A refusal quotes the rule's own words, so the repair turn reads
`command 0 delegation-candidate: candidate a completion candidate must
reference at least one commit or artifact; saying done is not evidence` rather
than a paraphrase. `host-ack` is the one command with no request message: it is
host-local, takes a single bounded `reason`, and records an explicit decision to
take no protocol action.

The command schema offered to providers that take a structured-output schema,
and the argument contract stated in the prompt, are rendered from the same
request descriptors. Every object in the schema is closed and names every
member it accepts; a member the message does not require is offered as
nullable, because proto3 JSON reads a null as the field being absent. The
identity members the host sets itself (the worker id on a worker command, the
sender and recipient on a message) are left out of what the model is asked
for. A rule added to `delegation_actions.proto` therefore reaches the prompt,
the schema, and the check on the reply without a second edit here.

Invalid model output gets one repair turn. A second invalid response leaves the
cursor unchanged so the event batch remains available after restart.

A rejected model reply (the parse, required-action, or deliverable-contract
checks) is a `ModelReplyException`, tracked separately from transport, MCP,
and provider failures. `run()` backs it off in minutes instead of seconds —
1, 2, 4, 8, capped at 15 — because retrying the identical batch on a short
clock just resends the same bad prompt and, with a process model whose
context grows every turn, burns tokens without changing the outcome.
Consecutive rejections on the same saved cursor count as one batch; a
successful batch, or a rejection after the cursor has advanced, resets the
count. After `--max-batch-failures` consecutive rejections on one batch
(default 6) the host gives up: it logs the batch's cursor, the rejection
count, and the last reason, closes the provider, and stops, leaving the cursor untouched so a
restart re-presents the same batch to an operator or a fixed model instead
of retrying it forever. `protomolt-agent-host` then exits with status 3.
Every other `AgentHostException` keeps the original uncapped seconds-scale
retry.

## Deliverable contracts

An offer whose spec names a deliverable contract (see
[Agent delegation](../transform/delegation.md#deliverable-contract)) reaches the model
with the contract's type name and its rendered JSON Schema in place of the descriptor
bytes, and the prompt names the type each open task's candidate must return. The host
keeps every contract it was offered in its state file, keyed by task, so a restart still
knows how to read a deliverable. A candidate's `result` is parsed with the contract's
type and checked with the coordinator's own gate before the command is sent: a missing
result, a result for a task without a contract, a wrong type, or a rule violation is
a repair turn here, worded as the coordinator would word it, and never costs an attempt.
Providers with enforced structured output receive the schema again whenever the known
contracts change; with no contract known the schema leaves the deliverable out, since an
open object is not expressible to a strict endpoint.

A model that narrates around its answer is not invalid output. The ACP
provider joins every message chunk of a turn, so a Kimi reply arrives as the
notes it wrote between tool calls followed by the command batch, sometimes in a
Markdown fence; the host takes the last complete JSON object in the reply as
the turn and ignores the text around it. A reply that stops one or more closing
braces or brackets short of a well-formed object is completed before parsing;
that is the only repair applied. A reply with no complete object is still
rejected, and the rejection names the line and column where parsing failed so
the repair prompt tells the model what to fix.

## Build

```shell
./gradlew :protomolt-agent-host:installDist
```

The launcher is
`apps/agent-host/build/install/protomolt-agent-host/bin/protomolt-agent-host`.
The MCP endpoint must be the ProtoMolt serve endpoint, such as
`https://protomolt.rokkon.com/mcp`. A schema registry endpoint does not expose
the delegation tools.

A container image carrying the launcher and the Codex CLI is built from
`apps/agent-host/Dockerfile` (the distribution must be built first). The Kimi
CLI ships inside its own configuration directory and enters the container
through a mount; provider authentication is always mounted, never baked in.
[deploy/krick/](../../deploy/krick/README.md) defines the workstation stack
that runs one Kimi worker and one Codex coordinator from the published
`ghcr.io/ai-pipestream/protomolt-worker-java:edge` image, plus the exact
host-Java commands for the same two agents.

Persistent coding workers can instead use the language-specific Java and C++
images. They add compilers, build systems, gRPC generators, and common agent
tools while preserving the same agent-host entrypoint and provider behavior.
See [Coding workers](coding-workers.md) for the image and security boundaries.

## Fixture worker

For the coordination starter, `--provider fixture --role worker` runs a
deterministic worker through the same MCP transport and command gates. It
accepts only offers whose objective begins `Produce a coordination report`,
whose sole required check is `fixture-report-valid`, and whose deliverable is
the reviewed `CoordinationReport` shape. Other offers receive
`delegation-reject`; the fixture cannot act as a coordinator. For a supported
offer it writes validated protobuf bytes to `<workspace>/artifacts/<sha256>`
and submits a candidate with that digest and a fixture-only check. The check
means the report passed the offered runtime validator and its bytes were
stored; it does not claim a build, external test, or repository commit.

Example worker options are `--provider fixture --role worker --identity
fixture-worker --workspace /var/lib/protomolt/fixture --state
/var/lib/protomolt/fixture/host.json`, alongside the normal `--endpoint` and
credential options. The workspace must persist across restarts. A coordinator
on another host needs access to the artifact bytes separately; the candidate
contains only the content digest. The fixture limits each poll to eight events
so an offer's accept and candidate commands fit the host's 16-command turn cap.

## Kimi worker

Kimi runs as one long-lived `kimi acp` child process. Its ACP session id is
saved before event processing. A replacement host uses `session/load` to
continue the same Kimi conversation.

```shell
export PROTOMOLT_MCP_TOKEN='replace-with-the-server-token'

apps/agent-host/build/install/protomolt-agent-host/bin/protomolt-agent-host \
  --endpoint https://protomolt.rokkon.com/mcp \
  --role worker \
  --identity kimi-worker \
  --provider kimi \
  --workspace /work/worktrees/protomolt/kimi \
  --state /var/lib/protomolt/agents/kimi-worker.json \
  --token-env PROTOMOLT_MCP_TOKEN
```

The default ACP permission policy selects an `allow_once` choice only when it
is the sole allow choice. Multiple choices, including questions represented as
permission choices, are cancelled instead of guessed. Use
`--acp-permissions reject` for a read-only agent.

## Codex coordinator

Codex runs one `codex exec --json` process per turn with a JSON output schema,
the workspace-write sandbox, and automatic approval review. The first turn
saves the returned thread id. Later turns use `codex exec resume`.

A coordinator can start with a plain-text bootstrap objective. The objective
must produce at least one `delegation-offer`. It is done once the coordinator
has one of the offers, and the saved state prevents it from running again. Until
then the host works on no events. When the coordinator refuses every offer for
good, the model gets the objective again at once, with the refused commands and
the reasons (see [A command that cannot go
through](#a-command-that-cannot-go-through)). If it repeats the mistake, or
answers without an offer or with something the host cannot read, the pauses and
the limit described there apply: the host exits with status 3 and the reason,
and the next start begins with the objective and the refusals again.

```shell
printf '%s\n' \
  'Delegate the implementation to kimi-worker, review its evidence, and request corrections when checks are incomplete.' \
  > /var/lib/protomolt/agents/codex-objective.txt

apps/agent-host/build/install/protomolt-agent-host/bin/protomolt-agent-host \
  --endpoint https://protomolt.rokkon.com/mcp \
  --role coordinator \
  --identity codex-coordinator \
  --provider codex \
  --workspace /work/worktrees/protomolt/codex \
  --state /var/lib/protomolt/agents/codex-coordinator.json \
  --bootstrap /var/lib/protomolt/agents/codex-objective.txt \
  --token-env PROTOMOLT_MCP_TOKEN
```

The objective file is input, not a credential. Provider authentication stays
in the normal Codex and Kimi configuration directories. The MCP bearer token
is read from the environment named by `--token-env`; token material is not
accepted as a command-line option or written to host state.

## Provider registry and host bid routing

`WorkerProviderRegistry` discovers `WorkerProviderFactory` implementations
through `ServiceLoader` and programmatic registration, pre-registering the
built-in `codex`, `kimi`, `openai`, `cursor`, `antigravity`, `muse`, and
`fixture` adapters while keeping provider authentication and process lifecycle
strictly inside each adapter.

A worker host can advertise one or more `ModelProfile` declarations with
`--profiles <profiles.json>` (`PROTOMOLT_AGENT_PROFILES`) and apply a host bid
`RoutingPolicy` with `--routing-policy <policy.json>`
(`PROTOMOLT_AGENT_ROUTING_POLICY`). When an offer arrives, the host runs the
shared `RoutingEvaluator` over the profiles it can serve (intersected with any
`allowed_profile_ids` set by the poster's policy):

- if no local profile survives the `REQUIRE` and `EXCLUDE` rules, the host
  emits `delegation-reject` naming the refusal diagnostics;
- otherwise it switches the provider to the winning profile, stamps the chosen
  `profileId` onto `delegation-accept`, and records measured `modelUsed`,
  `inputTokens`, and `outputTokens` onto `delegation-candidate` for transcript
  settlement and empirical `profile.score[tag]` updates.

Selected task profiles and accumulated token counters persist in an atomic
owner-only `.routing.json` sidecar beside `--state` so host restarts preserve
profile binding and usage accounting.

## OpenAI-compatible worker

`--provider openai` attaches a local or remote OpenAI-compatible
chat-completions endpoint, such as an Intel llm-scaler-vllm sidecar or a
hosted OpenAI-compatible inference gateway. This provider requires
`--provider-endpoint` with the server base URL and `--model` (or `--profiles`)
with the served model id; `--provider-endpoint` and `--provider-token-env` are
rejected for other providers.

When the endpoint requires bearer authentication, pass
`--provider-token-env <ENV_NAME>` (or `PROTOMOLT_AGENT_PROVIDER_TOKEN_ENV`)
naming the environment variable that holds the token:

```shell
export OPENAI_GATEWAY_TOKEN='replace-with-provider-token'

apps/agent-host/build/install/protomolt-agent-host/bin/protomolt-agent-host \
  --endpoint https://protomolt.rokkon.com/mcp \
  --role worker \
  --identity glimmer-worker \
  --provider openai \
  --provider-endpoint http://127.0.0.1:8011/v1 \
  --provider-token-env OPENAI_GATEWAY_TOKEN \
  --model muse-glimmer-30b \
  --workspace /work/worktrees/protomolt/glimmer \
  --state /var/lib/protomolt/agents/glimmer-worker.json \
  --token-env PROTOMOLT_MCP_TOKEN
```

The provider posts each turn to `<base>/chat/completions` with a strict JSON
schema response request, so the host-side check against the request messages
still validates every reply and a malformed reply gets the same single repair
turn as the process providers. A bounded in-memory conversation lets the repair
turn see the rejected answer. When `--provider-token-env` is omitted, no
`Authorization` header is sent, matching a loopback sidecar. When set, the
named variable is resolved at call time to send `Authorization: Bearer <token>`,
fails fast with a secret-free error if unset or blank, and is never stored in
host state, echoed in `toString()`, or copied into exceptions. Endpoint
response bodies are never copied into error messages, and response `model` and
`usage` fields feed settlement telemetry.

[deploy/krick-1/](../../deploy/krick-1/README.md) runs a Muse Glimmer sidecar
and one worker per provider on the krick-1 workstation.

## Local worker sidecar (`--provider sidecar`)

`--provider sidecar` runs each turn on a local coding worker behind
`WorkerSidecarServer`, a loopback-only mutual-TLS gRPC service
(`worker_sidecar.proto`). The host keeps the coordinator session, the cursor
and every transcript write; the sidecar only executes bounded workspace turns.
The `PROTOMOLT_SIDECAR_*` variables in
[environment variables](../operations/environment-variables.md) configure TLS,
peer identity and path bounds.

A sidecar turn always runs for exactly one task attempt:

- A batch holding events of several tasks becomes one turn per task.
- The attempt, the allowed paths and the resume point come from that task's
  latest offer to this worker: the one in the batch, or else the one the
  coordinator's transcript recorded at or before the batch
  (`delegation-transcript`). A task with no recorded offer, or a frame after the
  offer that names another attempt, fails the batch rather than guess.
- Progress and checkpoints the sidecar streams are published as
  `delegation-progress` and `delegation-checkpoint`, with idempotency keys
  `sidecar:<task>:<attempt>:<kind>:<seq>:<digest>`. The digest covers the turn's
  first event cursor, the prompt phase (initial or repair), the frame and the
  earlier frames of its kind in the same execution. Each execution can restart
  its sequence at one: a replay that streams the same frames records nothing
  twice, and a retry that streams different ones records them. For an attempt
  this worker already accepted they are published while the turn runs. For an
  attempt the turn is still deciding on, they are written into the pending-command log right after
  the turn's own accept, so they are published durably and in order; if the
  turn does not accept, the turn fails. A turn can also run for an attempt that is
  over, for example when its candidate was accepted. Its frames can never be recorded,
  so the host says so on standard error, leaves them out, and goes on.
- A frame is given up at once only when its own contents were refused. Everything else
  waits and is tried again until the turn ends. The host goes by the HTTP status and
  the error code, never by the message:

  | Answer | What the host does |
  |---|---|
  | The contents are refused (see the next table) | The frame is tried once and reported at once. The later ones are sent, in order. A retry of the turn gets the same answer, unless an operator raises a size limit in between. |
  | Any other answer, or none | The frame is sent again. |

  These answers are about the contents, and no others:

  | Answer | Where it comes from |
  |---|---|
  | `invalid-input` | `CatalogContract`: the arguments do not fit the request message of the tool. Or `DelegationValidation`: the frame built from the arguments breaks a rule, for example with a resume token of spaces. |
  | `delegation-rejected` | `DelegationValidation` in a coordinator of an earlier version, for the same reason. |
  | `idempotency-conflict` | `DelegationAction`: the transcript has the key with other contents. |
  | `request-too-large` | `ActionCatalog`: the request is over the size limit of this worker. |
  | HTTP 413 | `McpHttpHandler`, or a proxy before it: the body is over the size limit of the server. |

- The pauses between two tries grow from 200 milliseconds to 5 seconds. A new checkpoint
  cuts the pause of the checkpoint it waits for down to 200 milliseconds, because the
  lease can end during a pause. Only the pauses after closed worker streams keep growing,
  for the reason given below. The key of a frame stays the same, so it is recorded
  once. When the MCP session is gone the host opens a new one, and when the coordinator
  has closed or forgotten the worker's stream it registers the worker again. HTTP 400 and
  403 can be about the session or about something else, so for each tool they open a new
  one at most once in five minutes, unless that tool has answered on the new one since.
- Every later frame waits behind a checkpoint that waits, so checkpoints are recorded in
  the order in which they were streamed, and a re-offer resumes from the latest of them.
  A progress note that waits holds back later notes only.
- When a frame comes for an attempt that is over, the coordinator answers
  `task-moved-on`, or `task-not-assigned` when another worker has the task. The host then
  treats the attempt like one that was cancelled: it opens no further stream, and a frame
  that fails is given up together with the later ones of its kind.
- The coordinator closes the worker's stream, with `worker-stream-failed`, while the
  worker's candidate for the task is under review and when it cannot save a frame, and one
  of an earlier version also when the attempt is over. The answer does not say which. The
  coordinator writes every stream into its transcript, which has a limited number of
  entries, so a turn must not go on opening them. A frame that has closed five new streams
  opened for it is therefore given up, together with the later ones of its kind. The
  pauses before the second to fifth stream are at least 200, 400, 800 and 1,600
  milliseconds, also when new checkpoints arrive, so a coordinator that cannot save has
  three seconds to recover. A registration that fails opens no stream and does not count.
- When one kind of frame is given up, the other is still sent. A note that can never be
  saved therefore costs no checkpoint. It costs up to ten streams, because each of its
  five tries also closes the stream that the next checkpoint needs.
- `resource-exhausted` and HTTP 429 mean that the request budget of this worker is
  used up (see [scopes and budgets](../design/authorization-scopes.md)). The next
  try then comes after 5 seconds, or earlier when a new checkpoint arrives, but
  never less than 200 milliseconds after the last one. Until nothing waits any
  more, checkpoints go ahead of notes, and the notes are sent 5 seconds apart, so
  that they do not use up the new budget as well.
- When the turn ends, the frames that still wait are sent without pauses, and one is
  given up when two tries fail that began after the end. Earlier tries do not count,
  also not one that is under way when the turn ends, so an MCP session that is gone
  by then costs one try and not the frame. Checkpoints go ahead of a note that has
  failed. The end of a turn never waits for a new budget; if the budget is short,
  what is left goes to the checkpoints first. A turn with any frame that was not
  recorded fails, and its retry sends the missing frames again.
- The provider never waits for this. About 8 million characters of checkpoints and as
  many of progress notes can wait. A frame that finds no room is not recorded and
  fails the turn, and after a checkpoint without room no later one is sent. A
  checkpoint that is longer than that on its own holds back nothing.
- While the turn runs, a second MCP session long-polls the feed past the batch.
  It asks only for the coordinator's frames of the task, so the notes and
  checkpoints that the turn records cost no further requests.
  A cancellation or expiry of the attempt is delivered to the sidecar at once;
  the turn stops, its events count as handled without commands, and the
  closing frame reaches the model on the next batch. An attempt already
  closed in the batch, or before the turn starts, gets no turn at all.

On the sidecar, a hard deadline, a cancellation or a client disconnect
interrupts the executor and forcibly kills every child process it handed over
with `TaskEventEmitter.ownProcess`, descendants included. Cleanup runs once,
after the executor has returned and those processes have exited, and before
the result is sent; until then the attempt stays reserved. An executor that
writes to the workspace from its own thread and ignores interruption cannot be
stopped, so real executors do their workspace work in an owned child process.

## Cursor worker

`--provider cursor` runs a dedicated `CursorAgentProvider` over `agent acp`,
the ACP server the Cursor CLI ships. Cursor advertises the `cursor_login`
authentication method, which the provider runs after the handshake; the
credential itself stays in the CLI's existing login or `CURSOR_API_KEY` in the
host's environment. Cursor also raises two blocking extension requests during a
turn, and an unattended host answers both without a person: a multiple-choice
question is skipped with a reason that sends the agent to the coordinator
through `delegation-message`, and a plan is accepted. The ACP session id is
saved and reloaded across host restarts.

```shell
apps/agent-host/build/install/protomolt-agent-host/bin/protomolt-agent-host \
  --endpoint https://protomolt.rokkon.com/mcp \
  --role worker \
  --identity cursor-worker \
  --provider cursor \
  --model auto \
  --workspace /work/worktrees/protomolt/cursor \
  --state /var/lib/protomolt/agents/cursor-worker.json \
  --token-env PROTOMOLT_MCP_TOKEN
```

Cursor supports both explicit model profiles (passing `--model <id>` to
`agent acp`, for example `claude-4-sonnet`) and Cursor's provider-selected
`auto` profile (`--model auto` or a `ModelProfile` with
`provider_selected = true`). When running under `auto`, the adapter captures
the concrete model identifier reported by the ACP session updates or prompt
result and records it as `model_used` in candidate settlement evidence so the
transcript ledger records which concrete model executed the turn. A Cursor team
administrator can disable headless use for the whole organisation, which stops
`agent acp` as well; check that setting before relying on unattended runs.

## Antigravity worker

`--provider antigravity` runs one `agy` process per turn over the CLI's
stream-json pipe: the packet goes in as one `user` line on stdin, the answer
is the terminal `result` event, and `--json-schema` makes the CLI enforce the
host's closed command schema on that answer, which no other provider gets
from its vendor. The conversation id from the first turn is saved and passed
as `--conversation` on every later one, so the model keeps its context across
turns and host restarts. `--model` selects the Antigravity model.

```shell
apps/agent-host/build/install/protomolt-agent-host/bin/protomolt-agent-host \
  --endpoint https://protomolt.rokkon.com/mcp \
  --role worker \
  --identity agy-worker \
  --provider antigravity \
  --model gemini-3.7-flash-high \
  --workspace /work/worktrees/protomolt/agy \
  --state /var/lib/protomolt/agents/agy-worker.json \
  --token-env PROTOMOLT_MCP_TOKEN
```

Use Antigravity CLI 1.1.24 or later: earlier builds hang on exit when both
stdout and stderr are pipes, which is what a child process launched from the
host always has. Every turn is a separate process, so the usage numbers on
each result are per turn and the provider sums them for the session.

## Muse Code worker

`--provider muse` runs one long-lived `muse serve` session host and speaks
MSP, Muse's JSON-RPC session protocol, over its stdio. The host starts one
session in the workspace with the `allowAll` approval mode, so no tool call
waits for a person, and resumes that session across host restarts; when the
serve process no longer has it, a fresh session is started and the new id is
saved. `--model` selects the Muse model. The turn's token usage comes from
the host's own accounting and is summed for the session.

```shell
apps/agent-host/build/install/protomolt-agent-host/bin/protomolt-agent-host \
  --endpoint https://protomolt.rokkon.com/mcp \
  --role worker \
  --identity muse-worker \
  --provider muse \
  --model muse-spark-1.3 \
  --muse-sandbox off \
  --workspace /work/worktrees/protomolt/muse \
  --state /var/lib/protomolt/agents/muse-worker.json \
  --token-env PROTOMOLT_MCP_TOKEN
```

Sandbox posture is fixed when `muse serve` starts and is the operator's
choice. Muse's default sandbox has no network and no writable home, so a
worker that must run Gradle or fetch from a git remote needs
`--muse-sandbox off`; leave it on for a review-only worker. The host always
passes `--trust-workspace`, which is what lets the checkout's own skills and
rules load. Exit code 5 from `muse serve` means the installed build has no
SDK surface and will not serve; the host reports that once and exits rather
than retrying. Remote MCP servers over HTTP are documented for Muse but were
not wired in the 1.0.3 build; the worker skill reaches the coordinator through
the host, not through Muse's own MCP configuration.

## Recovery

The state file is replaced atomically and uses owner read/write permissions on
POSIX filesystems. It contains:

- the role, identity, provider, and normalized workspace;
- the last committed delegation cursor, and the id of the frame there;
- the provider session: a Kimi or Cursor ACP session id, a Codex thread id, an
  Antigravity conversation id, or a Muse session id;
- whether the bootstrap turn completed; and
- a parsed command batch and next command position when execution is pending.

The server transcript remains the lifecycle authority. Configure the serve
process with repository-backed delegation storage so server restarts preserve
the cursor and worker sequence scopes. See [gRPC service](../surface/grpc-service.md)
for the repository endpoint, object, and encryption-key reference settings.
The NAS coordinator stack wires all of it: [deploy/portainer/](../../deploy/portainer/README.md)
runs a repo-service beside the coordinator and documents the transcript key
variable.

If the local state has a nonzero cursor but the server no longer knows the
worker, the host stops rather than registering a new identity against a lost
transcript. When the loss is real, which is what a coordinator redeployed over
empty volumes means, rerun with `--reset-on-transcript-loss`: the host reports
the cursor and any partly executed batch it is discarding, drops them, keeps
the provider session (it belongs to the agent, not to the coordinator that
forgot it), and registers from the start. The flag is off by default because
resuming against a transcript that is gone would invent continuity.

A cursor alone does not show the loss, because a new transcript counts its
events from the start again. So after each poll, with or without events, and
before the objective, the host reads the event at its cursor again and compares
the id of the frame. When the coordinator has no event there, or another one, the
host runs no turn, keeps its state, says so on standard error, and tries again
after some seconds. With `--once` it exits with status 2. The wait ends by itself
when the coordinator was only behind another one on the same stored transcript:
the question makes it look at what is stored. It also ends when the lost
transcript is back. When the loss is real, rerun with
`--reset-on-transcript-loss`. One start with it is enough: the state file remembers
that the old event is lost. A host in the coordinator role then keeps its cursor
and goes on once the new feed has passed it. A state file of an older host version
has no id. The host then takes the one that the coordinator has.

A pending command batch resumes at the next locally recorded
command. There is still a narrow ambiguity if a remote mutation succeeds and
the machine fails before its local command position is saved. Caller-supplied
idempotency keys on MCP mutation tools are needed to close that final gap.

### A command that cannot go through

A pending command is given up only when a coordinator that still holds the
events the command answers says that it can never take it: the command comes too
late, it is about something the coordinator has no record of, or its contents
are refused. Every other command that fails waits and is tried again, also after
a restart, and the commands and events behind it wait with it.

| Answer | What it says | Where it comes from |
|---|---|---|
| `task-moved-on` | The attempt, the offer, or the candidate that the command is about is over or is not the one that is open, or somebody else has offered the task already. | `TaskRuntime.requireStillOpenFor`, before a worker's frame goes to its stream; `CoordinatorTaskDispatch` for an offer and a cancellation; `CoordinatorReviewSettlement` for a review |
| `task-not-assigned` | Another worker has the task. | `TaskRuntime.requireAssignedTo`, for a worker's frame and for a message to a worker |
| `delegation-not-recorded` | The transcript does not have the task, or the checkpoint that an offer resumes from. | `DelegationCoordinatorState` |
| `invalid-input`, `idempotency-conflict`, `request-too-large`, HTTP 413 | The contents are refused. | See the [table for a running turn](#local-worker-sidecar---provider-sidecar) |

Two answers look final and are not. `delegation-rejected` also comes for a
worker that has not registered yet, and from a coordinator that cannot save.
`worker-stream-failed` also comes for a frame that is only early, such as
progress behind the worker's own candidate, which goes through after a revision
request. An offer that the coordinator's routing policy refuses for this worker
gets `delegation-rejected` as well: it can go through once the worker registers
with other profiles, and until then it holds up the host.

Before the host gives a command up, it reads the last event that the command
answers. When the coordinator does not have that event, the command waits as
described above for a lost transcript. The check does not see that a coordinator
has lost only what the same batch of commands had recorded since that event.

This is which coordinator could give one of the answers wrongly, and what
prevents it:

| Answer | A coordinator that could give it wrongly | What prevents it |
|---|---|---|
| `task-moved-on`, `task-not-assigned`, `delegation-not-recorded` | One that has not seen yet what another one stored on the same transcript | It looks at the stored transcript before it answers, see [Agent delegation](../transform/delegation.md#requests-that-cannot-go-through). When it cannot read it, the answer is `delegation-unavailable`, and the command waits. |
| The same three | One that has lost the transcript | The host reads the last event that the command answers, and the command waits. |
| `invalid-input` | One that does not know the offer yet that declares the type of a result | It looks at the stored transcript first, as above. |
| `invalid-input` | One of an older version, which does not know a field of the command | Nothing. Update the coordinator before its hosts use the field. |
| `idempotency-conflict` | None: it rests on an entry that the coordinator has, and entries do not change | |
| `request-too-large`, HTTP 413 | One with a smaller limit than the others, or a proxy in front of it | Nothing. Give all of them the same limits. |

Whoever sent the command learns of it in two ways:

- The host writes one line to standard error, with the task, the tool, the error
  code, and the coordinator's answer. It keeps the whole command in a file under
  `<state file>.undelivered/`, and the line names that file. The host never
  deletes these files.
- The model gets the command back in its next packet, under
  `undeliveredCommands`, with the code, the coordinator's answer, and the file.
  Arguments of more than 4,000 characters are left out there. The state file
  holds the notice until the model has answered that packet, so a restart does
  not lose it. At most 20 notices wait; the oldest go first.

A worker's model is told with its next event, and the coordinator sends one when
the attempt ends. A provider that runs one turn per task is told only of the
commands of that task, and it gets no turn for the event that ends the attempt.
So it is told when the same task is offered to this worker again. Until then the
notice waits, and the line and the file are all that shows the refusal.

A coordinator's model may have nothing left to wait for, for example when its
only offer was refused. So when a poll brings no events, or only events that no
turn is for, the host in the coordinator role runs a turn whose packet has no
events, only the `undeliveredCommands`. The model answers with new commands or
with `host-ack`.

When the new commands are refused for good as well, or the answer cannot be read
after its repair turn, the next such turn waits 1, 2, 4, 8, and then 15 minutes.
Events are worked on during the pause, and a turn for an event has the notices
too. After `--max-batch-failures` failed turns in a row (default 6) the host
prints the last refusal and exits with status 3. The notices stay in the state
file, so the next start tells the model again. The count starts again when
nothing is left to correct, when the objective of a bootstrap has its first offer,
and when the model corrects its mistake in a turn for an event and something else
is refused there. A turn without events that gets a part of its commands through
still counts: a model that offers a new task each time and repeats its mistake
would never stop otherwise.

A command can be reported although an earlier try went through, when the host
stopped before it noted the success, or when the answer was lost. For an offer the
report is all that happens: the host gives an offer without a task id one before it
saves it, so the second try names the same task and is refused.

### What the host does after each turn

This is what a host in the coordinator role does with the answers of its model.
"The notice" is a command that was given up and that the model was not told of
before the turn. The turns for the objective are those of `--bootstrap`.

| Answer of the model | Turn for events | Turn for a notice alone | Turn for the objective |
|---|---|---|---|
| Commands that go through, one of them an offer | Goes on. | Goes on. | The objective is done, the count starts again. |
| `host-ack` alone | Goes on, and forgets the notice. | Goes on, and forgets the notice. | Asks once more in the same turn, then counts the turn and pauses. |
| A command is refused for good | Tells the model in a turn for the notice, at once. During a pause it waits for the end of the pause, unless this is a new mistake. | Counts the turn, pauses, and tells the model again. | Offers were refused, for the first time: gives the objective and the notice again at once. After that: counts the turn and pauses. When another offer went through, the objective is done, and the model is told at once. |
| Cannot be read, or leaves out what the events require | Asks once more, then repeats the turn after 1, 2, 4, 8, 15 minutes, with a limit of its own. | Asks once more, then counts the turn and pauses. | Asks once more, then counts the turn and pauses. |
| None, the provider failed | Asks once more, then repeats the turn after 1 to 16 seconds, without a limit. | As for events. | Asks once more, then exits with status 2. |

At the limit the host exits with status 3. With `--once` there is no second turn,
no pause, and no count: the host exits with status 2 where the table says anything
but "goes on" or "is done". When the coordinator does not have the transcript, no
turn runs, and the host waits, or exits with status 2 with `--once` and for the
objective. In all of these cases the state file still has the notices and the
events, and the next start goes on from there.

## A turn that accepts without submitting

A worker turn runs only when the coordinator sends a frame, and the host filters
out the worker's own frames. So a turn that accepts a task and submits no
candidate for it leaves that task where nothing can move it: the coordinator is
waiting for the worker, and the worker is waiting for an event that will not
arrive unless the coordinator sends one for some other reason. The task sits
until its lease expires, which can be many minutes later and carries no
explanation.

The host reports that as it happens, naming the task and the commands the turn
actually returned:

```
agent-host: accepted task <id> and submitted no candidate for it. This turn
returned [delegation-accept]. A worker turn runs only on a coordinator frame, so
unless the coordinator sends another one this task will not progress and its
lease will expire unworked.
```

It is a report rather than a refusal. Accepting now and finishing on a later
frame is legitimate when the coordinator has more to say, so the host does not
pretend to know the task is doomed. What it removes is the case where a stalled
task and a task still being worked on look identical from outside.

A model that reliably returns only an accept is not a host fault, and this
message is how you tell that apart from a slow one.

Use `--once` to connect, perform one poll, and exit for deployment smoke tests.
With `--bootstrap` it first makes one attempt at the objective, unless that is
done already. Nothing is tried again, and there are no pauses. A host in the
coordinator role exits with status 2 when the coordinator has no offer for the
objective, or when a command was [given up](#a-command-that-cannot-go-through)
that the model has to be told of. The next start tells it. A host in the worker
role reports the command and exits with status 0, because its model is told with an
event.
