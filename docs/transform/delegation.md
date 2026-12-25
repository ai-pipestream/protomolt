# Agent delegation

The delegation module provides a provider-neutral bidirectional gRPC contract,
an in-process coordinator, a worker adapter boundary, and deterministic
transcript validation.

The protobuf contracts are
[`delegation.proto`](../../transform/delegation/proto/src/main/proto/ai/protomolt/proto/delegation/v1/delegation.proto),
[`routing.proto`](../../transform/delegation/proto/src/main/proto/ai/protomolt/proto/delegation/v1/routing.proto),
and
[`delegation_actions.proto`](../../transform/delegation/proto/src/main/proto/ai/protomolt/proto/delegation/v1/delegation_actions.proto).

The LLM does not own the gRPC stream. A worker adapter keeps the stream open,
invokes the configured provider, turns provider activity into structured
frames, and applies coordinator decisions.

## Session handshake

Each worker opens one `AgentDelegationService.Delegate` stream and sends a
`WorkerHello` as its first frame. The hello declares:

- a stable worker identity;
- protocol version;
- provider and model metadata;
- optional `profile_ids` and `ModelProfile` declarations for the models the
  worker host can serve; and
- bounded capability names and descriptions.

The coordinator replies with an admission decision before sending work. One
stream represents one worker session.

A refused hello changes nothing for a worker that is already connected under
the same identity: it keeps its stream, its session, and its tasks. That holds
for a hello with the wrong sequence, a hello that was already recorded, and a
hello that the admission policy refuses. When no admitted worker is connected
under that identity, the refusal of the admission policy is recorded, and the
worker gets no new work until it is admitted again. It may say hello or register
again at any time: a refused stream that is still open does not hold the
identity.

Only the first refusal after an admission is recorded, so a refused worker that
keeps trying does not fill the transcript. A transcript therefore shows when a
worker was refused, but not how often it tried after that, nor whether the
reason changed. The later refusals are in the log of the coordinator.

The answer tells the worker what became of its hello:

| Answer | Meaning | Number of the next hello |
|---|---|---|
| Admission decision | The hello and the decision are recorded | The next one |
| `PERMISSION_DENIED` and the reason | Refused and not recorded: an admitted worker is connected under that identity, the last recorded answer is a refusal too, or the decision cannot be recorded | The same one |
| `FAILED_PRECONDITION` | The number is higher than the one that this coordinator expects. If the worker counted right, the coordinator has not read the last hellos yet, which another coordinator recorded | The same one, until the coordinator has read them. A hello does not make it read them: it does so when it next looks after a lease, or on a reload |
| `INVALID_ARGUMENT` | The hello itself is wrong, for example its number was used before, or it was already recorded | The expected one, which the error names if the number was used before, also [for a program to read](#the-coordinator-tells-the-worker-the-next-numbers). `DelegationWorker` takes it at once |
| Any other error | The hello may or may not be recorded, for example because the admission policy failed or the save did | Try the same one first |

The frame id and the number are checked before the admission policy is asked. A
number that this coordinator knows to be wrong therefore never gets
`PERMISSION_DENIED`, which would tell the worker to keep it.

`DelegationWorker` and the bridge follow this by themselves. A registration
through the bridge gets a refusal as `admitted: false` with the reason, recorded
or not, and its stream is closed.

A hello and the answer to it are saved together. When that save fails, neither
counts, and a worker that is already connected goes on after the reload.
Coordinators that share a transcript know only their own connections. When one
of them records a refusal of a worker that is connected to another one, that
one ends the stream with `UNAVAILABLE` when it next reads the transcript, and
the worker connects again and keeps its tasks.

The current coordinator closes a worker stream when it rejects a worker frame,
including a completion candidate that violates its deliverable contract. The
invalid candidate is not appended or sent for review. Catalog, MCP, and remote
ACP callers receive `worker-stream-failed` and must register the same worker
again before submitting a correction. A frame from one of these callers that
can never be recorded does not get that far: the coordinator refuses it with one
of the codes under [Requests that cannot go through](#requests-that-cannot-go-through),
and the stream stays open. Reconnection preserves recorded task
history; it does not create another attempt or waive its contract. Read the
current task state before retrying so the attempt, revision, and lease remain
valid. A client-side JSON parsing error does not reach or close the stream.

A keyed request that arrives while the coordinator cannot reach its transcript
fails with `delegation-unavailable`. That is not a refusal: send the same request
with the same idempotency key again. A failed save also closes the worker's
stream, so a worker frame may first need the registration described above.

## Task lifecycle

The coordinator offers a bounded `TaskSpec` with:

- an objective;
- allowed repository or workspace scope;
- constraints;
- required acceptance checks;
- context artifact references;
- an optional deliverable contract naming the message the task must produce
  (see [Deliverable contract](#deliverable-contract)); and
- a lease duration and expiry.

The worker accepts or rejects the offer. `delegation-reject` exposes the
existing rejection frame through the catalog and MCP surface. It requires the
addressed worker, task, current offered attempt, reason, and retryable hint.
Rejection ends that attempt; the hint does not create a new offer. An accepted
attempt may send heartbeats, monotonic progress, and resumable checkpoints.
The coordinator may renew or expire the lease. Heartbeat and lease renewal
remain gRPC stream frames; a worker joined over MCP keeps an attempt alive
with progress and checkpoints, and gets more time only through a new offer
that names its last checkpoint. A later attempt can resume from a recorded
checkpoint.

The lease covers the worker's obligation and ends with its completion
candidate: a submitted candidate waits for review without a deadline, however
long the reviewer takes and whether or not the coordinator restarts meanwhile.
A revision request hands the task back with a renewal, so the worker has a
full lease duration from that moment, or its recorded expiry if that is later.

A worker cannot mark its own task complete. It submits a completion candidate
with evidence for every required check and at least one commit or artifact
reference, plus the typed deliverable when the spec named one. The coordinator either accepts that revision or requests another
revision with structured feedback. External reviews must name the inspected
candidate's `attempt` and `revision`; a stale or missing identity is refused
rather than applied to whichever candidate is current when the review arrives.

Blocked, failed, cancelled, rejected, expired, and accepted attempts are
terminal. Task messages are the one exception after acceptance: the worker's
end-of-task token note and the coordinator's reply still flow, because they
settle the books without moving the lifecycle. Reassignment uses a new attempt and lease. Coordinator cancellation
wins a race with a later completion candidate.

## Deliverable contract

A task spec may also name the message the task must produce. `TaskSpec.contract`
is a `DeliverableContract`:

- `descriptor_set`: a serialized `FileDescriptorSet` defining the deliverable
  message and the files it imports. It travels with the offer, so the rules a
  deliverable is held to are the rules the coordinator stated when the task
  opened, not whatever the running process has on its classpath, and a worker
  needs no registry, no shared build, and no protoc. One frame is capped at
  1 MiB, which bounds a practical set well below the field's 4 MiB limit.
- `type_name`: the full proto name of the deliverable message inside that set.
- `json_schema`: the JSON schema of that message. Leave it empty on the offer
  request: the coordinator renders it with `ProtoJsonSchemaGenerator` from the
  descriptor set and writes it onto the spec that goes on the wire.

An offer naming a type its own descriptor set does not define is refused while
the caller still holds it (`invalid-input` on `delegation-offer`).

`CompletionCandidate.result` is the deliverable, packed as a
`google.protobuf.Any`. When the spec declares a contract the reducer checks it
before any reviewer reads the summary, and every problem is a finding of kind
`contract`:

| Situation | Finding |
|---|---|
| Spec declares a contract, candidate has no `result` | `... declares a deliverable contract for X and the candidate carries no result` |
| `result.type_url` does not end in `/<type_name>` | `the deliverable is a Y but the task's contract names X` |
| The packed bytes do not parse as the named type | `the deliverable does not parse as X: ...` |
| A declared rule fails | `the deliverable violates <ruleId> at result.<path>: <rule message>` |
| Candidate has a `result` but the spec declares no contract | `... the offer's spec declares no deliverable contract; an unstated deliverable cannot be checked` |

The rules come from the contract's own descriptor set, parsed with the house
option extensions registered, so declared field rules and message CEL inside it
are options rather than unknown fields. The deliverable is unpacked into a
`DynamicMessage` and run through `ProtoValidator.forMessageType`, exactly the
way the index write path validates a payload unpacked from an `Any`; violation
paths are prefixed with `result`. Linked descriptors and their validators are
cached by the bytes of the descriptor set, because a transcript is reduced from
the beginning on each appended frame.

A task whose spec declares no contract behaves exactly as before: the required
acceptance checks alone decide whether a candidate is reviewable.

### The JSON form

Over gRPC the `Any` is bytes and needs nothing. Over the catalog verbs the
candidate is proto3 JSON, where an `Any` is written as its own members under a
`@type` URL:

```json
{
  "workerId": "worker-kimi-1",
  "taskId": "…",
  "candidate": {
    "attempt": 1,
    "revision": 1,
    "summary": "the review report is written",
    "evidence": [{"checkName": "unit-tests", "verdict": "CHECK_VERDICT_PASSED",
                  "ranAt": "2026-09-04T12:00:00Z", "detail": "312 tests, 0 failures"}],
    "commits": [{"repository": "…", "commit": "…", "subject": "…"}],
    "result": {
      "@type": "type.googleapis.com/delivery.v1.ReviewReport",
      "headline": "the parser handles nested oneofs",
      "findings": 4
    }
  }
}
```

`@type` is the only accepted spelling of the deliverable's type; there is no
wrapper member and no side channel for the type name. A JSON parser can only
build a packed message when it can locate the type, and the deliverable's type
is not one the server was compiled with, so the delegation verbs publish a type
registry built from the contracts of the coordinator's live tasks. That
registry is used on the way in by `delegation-candidate` and on the way out by
`delegation-watch` and `delegation-transcript`, which print recorded frames
back.

## Ordering and idempotency

Every frame has a sender-generated `frame_id` and a sequence number scoped to
its lane, task, and attempt. An identical duplicate is idempotent. Reusing a
frame ID with different bytes is a conflict. Sequence gaps and rewinds are
invalid transcript findings.

This envelope supports at-least-once delivery without allowing duplicate or
reordered frames to advance task state.

### Caller idempotency keys

The MCP mutation verbs take an optional `idempotency_key`. The coordinator
scopes a key to the authenticated caller, operation and target (a task,
a worker or the whole coordinator). The caller comes from the authenticated
MCP session. A scoped principal named `operator` and the process credential
have separate key spaces. Credentials and session IDs stay out of the
binding, so rotating credentials for the same principal preserves retries.

For `delegation-review-retry`, the required `retry_id` serves as the key.
The UUID identifies one retry across all tasks. Only the originating caller
can replay its result. A deadline failure recorded before the retry starts
is a separate coordinator event.

Every entry appended by a keyed request includes a `RequestBinding` with
that identity and the SHA-256 of the deterministic request encoding. The
compare-and-set write commits the binding with the effect. A binding without
a principal cannot identify a caller and cannot satisfy a retry.

- A retry by the same caller with the same request reconstructs the response
  from the committed entries and appends nothing.
- Changing the request within the same key space yields
  `idempotency-conflict`.
- Two callers can reuse an optional `idempotency_key` independently. Generated task IDs include
  caller identity. Explicit task IDs still name one task across all callers.
- After a lost acknowledgement, fenced publication or restart, the
  coordinator reloads the authoritative transcript to find the committed
  write. An unavailable transcript fails the call.

A worker registration lasts only for the admitted session. A keyed
`delegation-worker-register` retry by the same caller returns the same live
registration. Once the session ends, the call registers again.

### Automatic re-offer

A task whose attempt expired after recording a checkpoint is offered again
automatically only when its `TaskSpec.auto_reoffer` policy says so. The policy
caps the attempt number (`max_attempt`), limits how long after the expiry a
re-offer may start (`resume_window`), and says whether a worker other than the
original one may take it (`allow_other_workers`). The coordinator that expires
the lease checks the window at the time of the expiry, so when saving the expiry
takes longer than the window, the re-offer still goes out, after the window has
ended. A task without the policy, including every task recorded before the field
existed, waits for an explicit offer with `resume_from`.

The re-offer is routed for the new attempt under the policy recorded on the
expired offer, or under the coordinator's policy when the offer records none. A
rule that reads `offer.attempt` can therefore change its answer. When the policy
refuses every connected worker that may take the task, or one of its
rules cannot be evaluated, the task stays expired and the next worker
registration tries again. The coordinator logs one warning per refused attempt
with the task id and attempt number. The warning leaves out the policy's rules;
only a rule that could not be evaluated is named, with its error. Routing a
worker stops at the first such rule, so one warning names one rule. A later
sweep that stops at another rule logs that one too. A restarted coordinator
warns again. If an expiry or a re-offer fails on the lease timer, the
coordinator logs an error with the cause. When the failure was a save, later
calls carry the same cause until the transcript is reloaded. The reload arms
every live lease again, also when its worker is disconnected, so a lease that
elapsed in the meantime expires and its task can move to another worker. It also
offers again the tasks that have expired and still wait for their automatic
re-offer.

When another coordinator has written to the same transcript, the save of a lease
timer is refused. The coordinator then takes over the stored transcript at once
and looks at the lease again, so it stays usable and does not expire a lease
that the other one renewed. A task whose expiry the other one saved first is
still offered again automatically. If the other one keeps writing in between,
the timer tries again after a pause that grows from 100 milliseconds to 10
seconds, and logs a warning from the second refusal on. A refusal that is no
conflict, such as a missing writer grant, is not tried again: it is logged with
its cause, and the coordinator stays fenced until a reload. The same happens
when the stored transcript does not continue the one that the coordinator knows,
for example because an older copy was restored.

A coordinator does not watch the stored transcript, so it learns what another
one wrote only when it saves or loads. It loads when a request shows that it can
be behind:

- when it would refuse the request for good because of what it knows about the
  task, see [Requests that cannot go through](#requests-that-cannot-go-through);
- when a caller of `delegation-watch` has read further in the feed than this
  coordinator knows it.

A request that goes through costs no load, and neither does a watch at the end of
the feed. When the load fails, the caller gets `delegation-unavailable` and can
try again. The coordinator is not fenced, because no save is in doubt.

It also loads by itself at the times until which the other one can have started a
lease that it does not know:

- the deadline of an open offer, because a worker may have accepted it there;
- the end of the `resume_window` of an expired task that was not offered again;
- the deadline of a running review that another coordinator started, because the
  candidate may have been handed back.

It looks at each of these times, and once more when a save that the other
coordinator began just before must have ended. That is the `saveTimeout()` of
the `TranscriptRepository` later: for the repository service the RPC timeout,
30 seconds by default. A look is done once this coordinator has saved or loaded
the transcript at that time or later. If it has not, it loads. One load finds
everything stored until then, also tasks that this coordinator has never seen,
and gives every lease its timer. Looks that are due together share one load.

A coordinator also ends a review that another one started and did not end. It
waits until the deadline of the review plus the `saveTimeout()`, because a
verdict that was reached in time can still be under way until then. If the
review still runs after that, it fails with the reason "deadline", and
`delegation-review-retry` can start it again. A coordinator that is still there
ends its own review at the deadline, without the extra time. If two of them do
it at the same moment, one save is refused, and that coordinator takes over
what the other one wrote. A verdict in the last moment is safe while the time
that its save takes and the difference between the two clocks together stay
below the `saveTimeout()`. Otherwise the other coordinator can end the review
first, and the verdict is refused. A reload by the operator does not wait: it fails
every review that is still running as interrupted, and so does a coordinator that
starts. When its clock is behind the start of the review, the failure carries the
time of that start, and the log has a warning with both times.

A load that fails does not fence the coordinator. It is tried again after a
pause, eight times in a row at most. Calls do not wait for these loads. After
the last look nothing is loaded any more: work that the other coordinator starts
later, such as a new task, a new offer by a poster or a late verdict on a
candidate, is found at the next save, reload, known deadline, or request as
above.

This finds every lease that another coordinator started in time and that is
stored before the second look, on the clock of the coordinator that looks. So
the time that the save takes and the difference between the two clocks must
together stay below the save timeout, and one of the tries of the second look
has to work. A write that the storage completes later, although its caller has
given up, can still be missed until the next save, reload or known deadline.

The first offer committed for an expired task wins, whether a poster or the
automatic re-offer committed it. An explicit offer that arrives after the
automatic re-offer is refused with the attempt and worker already open. A
poster who opted in but no longer wants the task resumed cancels the expired
task: that holds it stopped across worker reconnects, and an explicit offer
still resumes it later.

## Transcript validation

`DelegationReducer` replays a `Transcript` without external calls or state
changes. It reports findings for:

- illegal lifecycle transitions;
- stale leases, attempts, workers, or revisions;
- missing acceptance evidence;
- conflicting duplicates and sequence gaps;
- checkpoint regression;
- completion after cancellation; and
- changes after a terminal state.

- a deliverable that is absent, of the wrong type, unparseable, or in breach of
  a rule the task's contract declares.

The reducer never repairs input. `DelegationValidation` handles structural
contract validation before lifecycle replay. The delegation, review, worker
sidecar, storage, and receipt schemas pair native `validate.v1` constraints
with portable `buf.validate` rules.

## Durable transcripts

`TranscriptRepository` is the coordinator's persistence boundary.
`InMemoryTranscriptRepository` supports tests and process-local deployments.
`RepositoryServiceTranscriptRepository` stores an encrypted snapshot through
the repository service v2 `SaveDocument` and `GetDocument` RPCs.

The repository-service adapter:

- validates and reduces the complete transcript before each write;
- encrypts it locally with AES-256-GCM and a unique 12-byte nonce;
- binds the drive, object key, and key reference as authenticated data;
- verifies the repository service's save acknowledgement (operation id,
  address, and the expected next revision) before accepting a write;
- verifies the encryption tag, plaintext digest, entry count, structural
  validation, and lifecycle reduction on read; and
- restores the coordinator's task projection, event cursors, duplicate-frame
  state, and coordinator sequence counters during construction.

The repository service and its S3-compatible backing store receive only the
encrypted envelope. If repository service uses its Redis cache, the cached
value is the same ciphertext. ProtoMolt does not depend on an S3 or Redis
client for transcript persistence.

`EnvRepositoryStateKeyResolver` accepts references such as
`env:PROTOMOLT_TRANSCRIPT_KEY`. The environment variable contains a
base64-encoded 32-byte key. The reference is persisted in the envelope; the
key is resolved immediately before encryption or decryption and is never
stored or included in an exception.

```java
TranscriptRepository transcripts = new RepositoryServiceTranscriptRepository(
        repositoryServiceStub,
        "protomolt",
        "delegation/coordinator-a/transcript.pb.enc",
        "env:PROTOMOLT_TRANSCRIPT_KEY",
        new EnvRepositoryStateKeyResolver());

InProcessDelegationCoordinator coordinator =
        new InProcessDelegationCoordinator(
                admissionPolicy, candidateReviewer, clock, transcripts);
```

A candidate's typed deliverable is transcript state like any other frame field:
the snapshot is protobuf, so a recorded `result` round-trips through the
encrypted envelope and is restored with the rest of the task.

Every accepted frame is durable before it enters the event feed or reaches a
worker. A failed write does not consume a coordinator sequence, mutate task
state, or expose a memory-only event. After a restart, the leases and open
offers of a worker get their expiry timers back with its next hello, unless that
has a wrong number or frame id. It does not matter whether the worker is
admitted, and a lease that has elapsed expires then. A candidate awaiting review
is not affected.

Every hello also wakes the timers of all leases whose time has passed on the
clock. So a lease that ended while the machine slept, or before the clock was
set forward, expires as soon as any worker connects.

Both `TranscriptRepository` implementations validate every candidate snapshot
against `DelegationValidation` and `DelegationReducer` before mutating durable
state: null snapshots throw `NullPointerException`, and invalid identifiers,
out-of-order sequences, conflicting duplicate frame IDs, or truncated or
divergent histories fail fast with `IllegalArgumentException` while leaving the
confirmed snapshot intact. Identical snapshots remain acceptable.

The repository-service adapter writes a complete snapshot and limits plaintext
to 8 MiB. It rejects unknown protobuf fields on both writes and reads, and its
v2 `SaveDocument` uses the confirmed document revision as a compare-and-set
precondition (`none` for first creation). A stale writer cannot overwrite a
newer revision, and `load()` enforces monotonic revision progression so stale or
mutated reads fail closed instead of regressing the CAS token. The in-memory
repository enforces the same history rule under a single lock over immutable
protobuf snapshots: every previously confirmed entry, including entry-level
unknown fields, must remain an exact prefix of the candidate, and
snapshot-level unknown fields must stay unchanged.

A coordinator whose publication conflicts or becomes uncertain refuses further
mutations, transcript reads, event reads, and state queries. Pending event watches
wake and report the publication failure. Recreate the coordinator over a
fresh repository load to resume from confirmed history; the durable adapter also
fails closed after any read failure or unconfirmed write and requires a new
instance for recovery. This fencing prevents lost updates, but does not provide
leader election, automatic conflict retry, or live synchronization between
coordinator projections. Deployments should still route mutations through one
logical coordinator unless they manage conflict recovery themselves.

The NAS coordinator deployment wires this end to end:
[deploy/portainer/](../../deploy/portainer/README.md) runs a repo-service
against the stack's RustFS bucket, creates the transcript drive, passes
`--delegation-repo-endpoint` to the coordinator, and keeps the encryption key
in a Portainer stack variable.

## Stream replacement and restart

Sequence scopes are per worker identity, not per physical stream. A
replacement stream for the same worker id must continue every scope from the
recorded transcript: a stream that rewinds a scope is rejected by the
reducer, and a scope the transcript has never seen starts at 1.

The coordinator exposes `workerResumption(workerId)`, the per-scope frame,
progress, and checkpoint high-water marks rebuilt from the recorded
transcript. `DelegationBridge.registerWorker` seeds a replacement stream from
it. A worker whose stream failed, or whose server restarted over a durable
transcript, re-registers through the same verb and resumes with no reducer
rejection, no duplicated frame, and no lost frame; a frame the dead stream
consumed but the coordinator never recorded is legitimately re-sent under its
original sequence. A second registration while the current stream is still
live fails fast, because two live senders would race the scopes.

Restored workers remain visible in the worker directory as admitted and
disconnected. Only a new offer needs a live stream. The coordinator frames that
settle an attempt (verdicts, revision requests, cancellations, and expiries)
are recorded and sequenced against the task's worker whether or not its stream
is up, so a review does not wait on the worker's connection. They are also
recorded when the worker was refused admission as it came back, so its lease
still expires, and its task can be cancelled, reviewed, or offered to another
worker. The refused stream gets none of these frames. A message needs an
admitted worker, but not a live stream. A worker that re-registers reads all of
them from the event feed after its saved cursor. Agent hosts use the directory
state to re-register before retrying a durable pending command. If the
coordinator rejects a worker frame, the MCP call fails, the directory changes
to disconnected, and the rejected frame does not advance the transcript or the
host's pending-command position.

`DelegationWorker` opens a replacement stream by calling `start()` again
after the stream terminates. Its per-scope sequence counters live on the
worker instance, so the re-hello and every later frame continue the recorded
scopes while the coordinator still holds the transcript. Only a frame that
passes the contract checks takes its numbers. A message, progress event,
checkpoint, or heartbeat that the client refuses throws to its caller, and the
next one is sent as if it had never been asked for. Several threads may send at
the same time. Two boundaries stay loud rather than silently repaired:

- a coordinator that lost the transcript entirely (the in-memory store across
  a restart) rejects the continued hello as a sequence gap. Run the durable
  store, or restart the workers when the server restarts; and
- a frame that the coordinator refuses, such as a candidate that violates its
  contract, ends the stream, and `DelegationWorker` gives its attempt up.

### The coordinator tells the worker the next numbers

A worker does not have to try out which number comes next. It hears it three times:

| When | What the worker gets | What `DelegationWorker` does |
|---|---|---|
| Its hello has a wrong number | The status as always, and a `HelloRefusal` in the binary trailer `ai.protomolt.proto.delegation.v1.HelloRefusal-bin` with the `expected_seq` | It sends the hello again at once with that number, within the same `start()`. It does that once for each `start()` |
| It is admitted | `resumption` in the admission: every open task (offered, leased, or under review) with its attempt and the numbers of the next frame, message, progress event, and checkpoint | It gives up every attempt that is not open any more, for example because it was cancelled meanwhile. What it still has and the coordinator does not gets the expected numbers, so a frame that is gone leaves no gap |
| It gets an offer | The same numbers for the offered attempt, as `open_task` of the frame. The messages of a task are counted over all its attempts, and the earlier ones may be over since long before the admission | It goes on with the number of the next message, unless it has counted further itself |

So a new program that takes over the worker id of an earlier one is admitted on
its second connection, however many hellos are recorded. It does not take over
the work: the offers and unsent results of the earlier program were in its
memory. Those attempts end with their leases, and the coordinator can offer the
tasks again. The new program can send messages about the open tasks at once, and
about any other task when it gets the next offer. When a `DelegationWorker` comes
back and an attempt is over, its log names it: with a warning if the attempt had
sent no result or failure yet, because its work is lost, and otherwise in one
line for all, because the result may well have arrived.

Two programs that run at the same time under one worker id would push each other
out again and again. So as long as an admitted stream of the worker is connected,
the coordinator does not give the number away. `HelloRefusal` then has
`worker_connected` instead, and the error text says that the worker is still
connected. The client then moves on by one number for each `start()`, as it did
before there was a `HelloRefusal`. That still gets it in after enough tries, for
example when a machine went down and the coordinator has not noticed yet. The
program that is pushed out keeps its results and sends them when it is admitted
again. Give each program a worker id of its own. With two coordinators on one
store, each one knows only its own streams, so the second one gives the number
away while the worker is connected to the first one.

A number that is lower than the last one is not taken over. That coordinator has
not recorded all hellos, but another one may have.

Both sides work with an earlier version of the other. An earlier client ignores
the new fields. An earlier coordinator does not send them, and then the client
counts up, one number for each `start()`, and learns of a cancellation only when
the coordinator refuses its next frame about the task. The numbers are not
stored with the admission or the offer, so an earlier coordinator can still load the
transcript. A worker with more than 4,096 open tasks gets no `resumption`.

### Frames that were lost

A frame can be lost with its stream before the coordinator recorded it, and the
coordinator reads nothing behind a frame that it refuses. The worker cannot see
either of that. So `DelegationWorker` keeps what it has sent, up to the last
1,000 frames, and sends it again after the next admission. When there
are more, the oldest frame goes, because it has most likely arrived, and the log
of the worker names every result that goes. The coordinator passes over the frames
that it has recorded. The start of the review of a candidate shows that
everything before the candidate is recorded, and nothing of that is sent again.

One refused task therefore costs its worker one connection, and no other task
loses anything. The error of a refused frame carries the `frame_id` in the
trailer `protomolt-refused-frame-id`. That is how the worker knows which attempt
to give up. The trailer is empty when no frame is to blame: another stream has
taken the worker over, or a save failed as described below. A refused `sendMessage` is lost, and the log of
the worker says so. The attempt goes on then.

An error without that trailer comes from a coordinator of an earlier version, or
from elsewhere, for example because a frame is larger than the server allows.
`DelegationWorker` cannot know the frame then. It gives an attempt up only if
the error is `INVALID_ARGUMENT` and nothing but frames of that attempt went over
the stream. Otherwise it begins each new stream with the frames of another task.
The results of the other tasks get through, but it can take one or two
connections for each task that the worker has. A frame that comes first on two
streams that end like this is not sent a third time, because it may be the bad
one. After `INVALID_ARGUMENT` it is not even sent a second time. The log says
which task that is about. If it was a result, and the coordinator has not
recorded it, the attempt ends with its lease. `UNAVAILABLE` says nothing about
the frames, and neither does a save that failed because another coordinator had
written, or a frame that came while the coordinator waited for its reload after
a failed save: then everything is sent again, however often that happens. When
the call that sends a frame fails on the worker's own side, `DelegationWorker`
knows which frame that is. It sends it once more behind the others, and then not
again, and the log says so. No other task loses anything, and if the frame was a
message that never went out, the other messages of its task still arrive. A
frame that gRPC refuses only after that call, because the stub has a limit for
outbound messages, is not named, and counts like an error without a name.

A hello that got no answer does not leave a gap. The next `start()` sends the
same number again. If the earlier hello was recorded after all, the coordinator
refuses that number and says which one is next, as described above. A
`DelegationWorker` that was refused can call `start()` again as soon as
`awaitAdmission` has returned.

Until the coordinator has admitted the worker, `DelegationWorker` sends nothing
but the hello, however many calls of `start()` that takes. Meanwhile the tasks go
on:

| While the worker is not admitted | What `DelegationWorker` does |
|---|---|
| A task ends, well or badly | The result waits, and is sent as soon as the worker is admitted |
| A task reports progress, a checkpoint, or a heartbeat | The last report of each kind waits, and is sent before the result |
| Somebody calls `sendMessage` | It throws, and the message is not sent. If a runner fails because of that, its attempt ends without a result. A failure would be final, while a lease that ends lets the coordinator offer the task again |
| The lease of an attempt ends | The attempt is given up, because the coordinator would refuse everything about it and end the new stream. The task can come back as a new attempt |
| Somebody calls `close()` | Nothing waits any more, and nothing is sent |

### What a worker can still lose

- A program that ends takes its results that did not arrive with it. The task
  comes back as a new attempt when the lease has ended.
- When more than 1,000 frames wait, the oldest ones go. The later ones still
  arrive, but a result that had to go is lost, and the log names it.
- A verdict that the coordinator records while the worker is away is not sent to
  it later. After an acceptance the task is not open any more, which the worker
  learns with its admission. After a revision request the attempt ends with its
  lease.

## Security boundary

Task frames carry bounded instructions, evidence, and artifact references.
They do not grant filesystem, network, provider, or repository authority.
Worker adapters must enforce the declared scope and obtain credentials from
their host environment.

Transcript fields have validation and sensitivity metadata. They have no
search-index annotations because transcripts are replay records, not search
documents.

## Runtime integration

`InProcessDelegationCoordinator` implements the generated gRPC service. It
handles admission, offers, leases, progress, checkpoints, cancellation, and
candidate review. Each accepted frame is appended to a replayable transcript
and checked against `DelegationReducer`.

`CandidateReviewer` runs on a virtual thread and can accept a candidate,
request a revision, or leave it pending for external review. Reviewers can
inspect referenced commits and artifacts before accepting reported evidence.
An opt-in workflow-authoring mount selects its independent reviewer only for
offers naming the authoring deliverable contract. It requires a pinned policy
artifact, persistent transcript, workflow evidence and authorization storage,
registry, jobs database, operator API token, and available receipt trust before
serve opens listeners. Other contracts retain manual review. The review and
launch paths resolve the current trust snapshot for each operation, so later
trust changes are not silently frozen at mount time.
Set `--workflow-authoring-policy-sha256` (or
`PROTOMOLT_WORKFLOW_AUTHORING_POLICY_SHA256`) to the lowercase digest of the
already stored, unredacted protobuf policy, and
`--workflow-authoring-authorization-dir` (or
`PROTOMOLT_WORKFLOW_AUTHORING_AUTHORIZATION_DIR`) to a persistent directory.
Both options are required together; an explicit workflow workspace supplies
the existing artifact and run repositories. The launch ledger should live on
the same persistent server volume, outside the artifact content directory.

Candidate preparation is a separate opt-in mount. Set
`--workflow-preparation-intent-dir` (or
`PROTOMOLT_WORKFLOW_PREPARATION_INTENT_DIR`) to a persistent directory and
`--workflow-preparation-template-provider` (or
`PROTOMOLT_WORKFLOW_PREPARATION_TEMPLATE_PROVIDER`) to the ID of exactly one
trusted `WorkflowSourceTemplateProvider` installed on the server classpath.
Both are required, along with workflow authoring, durable delegation transcripts,
receipt signing (`PROTOMOLT_RECEIPT_KEY_FILE`, `PROTOMOLT_RECEIPT_KEY_ID`, and
`PROTOMOLT_RECEIPT_ISSUER`), and a trust snapshot that accepts that signer.
Serve checks these prerequisites before opening listeners. Preparation uses
the same pinned policy, artifacts, run evidence, runner, and current trust
source as authoring; its intent ledger belongs on a persistent server volume.
The `prepare-workflow-candidate` action requires `workflow-author` scope and
uses the authenticated worker identity as the task holder. The normal task
console does not grant that scope. Preparation does not accept, promote, or
launch the workflow; those remain separate authority transitions.

A reviewer infrastructure exception currently leaves the candidate pending;
the in-process `reviewFailure` is transient and a restored candidate is not
automatically reviewed again. Recovery needs a separate, attempt/revision-bound
query and retry contract. Re-running live fixtures without a defined
idempotency or durable per-fixture record could repeat side effects.

`waitForEvent` blocks until a task event appears after a caller-owned cursor or
the timeout expires. It is suitable for an MCP long-poll tool and is safe to
call from a virtual thread.

`DelegationWorker` owns the gRPC stream and invokes a `WorkerRunner` on virtual
threads. The runner receives a task offer, optional revision feedback, and
callbacks for progress, checkpoints, heartbeats, and cancellation. A Kimi,
Codex, Cursor, or local-model adapter only needs to implement `WorkerRunner`.

`ScriptedWorkerRunner` provides deterministic in-process task and revision
scenarios without a provider, container, or GPU.

Deployments choose their admission policy, candidate reviewer, transcript
repository, and provider adapter. The coordinator does not grant repository,
artifact, or provider credentials to a worker.

## Task messages

Questions, answers, guidance, and notes ride the same stream as lifecycle
frames. A `TaskMessage` carries a message id, sender, recipient, task id,
kind, an optional reply-to, bounded text, artifact references, and a
timestamp. It is recorded in the transcript and sequenced like any other
frame, but it never moves the lifecycle: it is not progress, not a
checkpoint, and not a review path. The reducer still checks it: the named
sender must be the stream's worker on the worker lane, and a coordinator
message must address the stream's worker. Messages are also the only frames
allowed after acceptance, so a task can close its token accounting after the
verdict; any other post-terminal frame is a finding.

A message belongs to the worker that has the task at that moment, in both
directions. The coordinator refuses a worker's message about another worker's
task, and a coordinator message to a worker that does not have the task, before
anything is stored. The same holds for every other frame that a worker sends
about a task. A worker whose task has moved to another worker can therefore not
send a late message about it. `delegation-message` refuses such a message with
`task-not-assigned`, in both directions, and the worker's stream stays open.
Sending the same request again does not help. Address the worker that has the
task now.

Earlier versions stored such messages, and then no coordinator could load the
transcript again. It loads now. The entries stay in the transcript and in the
event feed, but they change no task and do not count for a model profile. Each
load logs one warning with their number and the first of them. A stored frame
that would change another worker's task still stops the load, with an error that
names the frame.

Messages obey the same durability rule as lifecycle frames: a message is
durable before it becomes visible to watchers and cursors, a failed
repository append never publishes it, and a restart restores recorded
messages without touching task phase.

## Model profiles, routing policies, and empirical scorecards

`ModelProfile` and `RoutingPolicy` in `routing.proto` turn model capability,
pricing, routing decisions, and empirical outcomes into registry-validated data:

- `ModelProfile` declares `profile_id`, `provider`, `model_id`, `model_version`,
  rated `tier_tags` and `skill_tags` validated against
  [Work tiers and skill tags](../design/work-tags.md), `structured_output`
  (`NONE`, `PROMPTED`, `ENFORCED`), `tool_use`, `context_window`,
  `latency_class`, `max_turn`, `cost_input` and `cost_output` per million tokens
  with `currency`, `provider_selected` (for provider-routed profiles such as
  Cursor's `auto`), and an empirical `map<string, TagScorecard> score` keyed by
  work tag.
- `RoutingPolicy` is an ordered list of
  `RoutingRule { id, when, action, weight, message }` entries where `action` is
  `REQUIRE`, `EXCLUDE`, or `PREFER`, and `when` is a CEL boolean predicate over
  two typed protobuf inputs: `offer` (`RoutingOffer`, carrying the `TaskSpec`,
  lease duration, parsed tier/tags, and deliverable contract metadata) and
  `profile` (`ModelProfile`). Short enum constants (`NONE`, `PROMPTED`,
  `ENFORCED`, `FAST`, `STANDARD`, `DEEP`) are bound in the CEL environment so a
  rule such as `!has(offer.spec.contract) || profile.structured_output == ENFORCED`
  type-checks cleanly.
- When a `RoutingPolicy` config document is published to the schema registry,
  `ConfigSupport.gate` compiles every rule through the shared CEL compiler
  against the `RoutingOffer` and `ModelProfile` descriptors and verifies a
  `bool` return type, rejecting unknown fields or non-boolean expressions at
  write time rather than when a task is offered.

`RoutingEvaluator` runs the same deterministic algorithm on both the poster's
policy in the coordinator and the provider host's bid policy in `agent-host`:

1. enforce declared work-tag tier and skill coverage from the offer's constraint
   header;
2. apply every `REQUIRE` and `EXCLUDE` rule as a hard filter, recording refusal
   `message` reasons on filtered profiles;
3. sum `PREFER` weights across surviving profiles; and
4. break ties deterministically on unit cost (`cost_input + cost_output`, then
   `cost_input`, then `currency`), and finally lexicographically on
   `profile_id`.

In the coordinator, `routeOffer` (`delegation-route` / `DelegationService.RouteTask`)
evaluates all connected workers' registered profiles against the active poster
policy (or a per-call `RoutingPolicy` override), dispatches the `TaskOffer` with
`selected_profile_id` and `allowed_profile_ids`, and `verifyAcceptance` checks
the worker's `TaskAccept.profile_id` against the poster policy before accepting
the bid.

The coordinator retains the per-task override in the authoritative transcript
so it can check bids and re-offer a checkpoint after a restart. Worker streams,
catalog replies and event reads carry the selected and allowed profile IDs
without the poster's rules. Event reads also omit request bindings. A signed
work-record export that contains either private field discloses a projected
transcript and records the masked paths and source manifest digest. The
original entries remain available to the coordinator for replay and review.

For explicit disclosures, pass the source export’s manifest digest as
`disclose_of`. The issuer checks that it can reproduce that digest for the
same task before signing. A transparency log retains the record identity,
prior digest and explicit masking inputs needed to check chained exports
after restart. Keep every inherited mask when adding new ones. Without a
log, use the default source record ID and no prior digest so the issuer can
reconstruct the original export, including automatic coordinator masking.

For workflow authoring, omit `idempotency_key` on `delegation-offer` and
`delegation-route`. Also omit the `policy` override on `delegation-route`. A key alone adds a private request binding. Even if the
coordinator accepts the offer, assignment discovery omits it and context reads
return `INACTIVE`. Both need the exact offer bytes and digest, which cannot be
disclosed with private fields. Event reads use the worker projection.

On completion or settlement, workers record `TaskSettlement` (`profile_id`,
concrete `model_used`, `input_tokens`, and `output_tokens`) on candidate frames
or settlement `TaskMessage` frames, and `CompletionAccepted` records the
settled `profile_id` and `model_used`. `ProfileScorecards` projects the
authoritative transcript idempotently onto registered `ModelProfile` entries,
updating `accepted`, `revised`, `cancelled`, and `failed` counts, token totals,
and wall time per work tag (`profile.score[tag]`) and syncing them to
`ModelProfileStore` so subsequent CEL rules branch on observed outcomes across
restarts.

## Live MCP surface

`DelegationBridge` adapts one in-process coordinator to request/response
callers. It opens a real delegation stream per worker, keeps it open while
MCP sessions come and go, validates every worker frame before it touches
the stream, and mirrors the wire sequencing. It holds no lifecycle logic;
every admission, transition, and review decision remains the coordinator's
and the reducer's. When a worker's stream fails or the server restarts, the
same registration verb opens the replacement stream, seeded from the recorded
transcript as described under stream replacement above.

`DelegationActions` registers the bridge as fourteen catalog verbs, which the
MCP server exposes as tools: worker registration and discovery
(`delegation-worker-register`, `delegation-worker-list`), explicit and
policy-routed task offers (`delegation-offer`, `delegation-route`), worker
responses (`delegation-accept`, `delegation-reject`, `delegation-progress`,
`delegation-checkpoint`, `delegation-candidate`), review and cancellation
(`delegation-review`, `delegation-cancel`), structured messaging
(`delegation-message`), event watching (`delegation-watch`), and transcript
inspection (`delegation-transcript`).

Each verb takes one request message and returns one response message, both
declared in `delegation_actions.proto` alongside the stream contract. The
envelope is that request's canonical proto3 JSON: there is no wrapper member,
the verb's published schema is derived from the descriptor, and the request's
declared rules are checked on the catalog path, which does not sit behind the
validating gRPC interceptor.

Review clients must send `attempt` and `revision` from the inspected completion
with `taskId`. Missing or out-of-range selectors fail contract validation;
selectors that differ from the current candidate fail before a verdict is
recorded. Upgrade clients and coordinator together: these fields are additive
on the protobuf wire, but old review requests that omit them are intentionally
refused. Never retry a stale verdict by replacing its selectors without reviewing
the new candidate. The browser clears draft verdicts when its candidate changes.

### Requests that cannot go through

These error codes say that the same request will never go through, so its sender
can stop sending it:

| Code | Meaning |
|---|---|
| `task-moved-on` | The task is not at the point that the request is for, and the request must not wait for it. The attempt or the candidate it names is over or is not the one that is open, the offer ran out or was decided, the revision was submitted already, there is no open attempt to cancel, or an offer comes for a task that has an open attempt or is accepted. |
| `task-not-assigned` | Another worker has the task. |
| `delegation-not-recorded` | The transcript does not have the task, or the checkpoint that the offer resumes from. |
| `invalid-input` | The request, or the frame that is built from it, breaks a rule of the contract. |
| `idempotency-conflict` | The key was used for another request. |

The first three depend on what the coordinator knows about the task. Another
coordinator on the same stored transcript can know more, so before it gives one of
them, the coordinator looks at the stored transcript and runs the request again.
The second answer counts. It does the same before it calls the type of a
candidate's result unknown. A request with an idempotency key gets the first
answer then when the other coordinator has recorded it. When the transcript
cannot be read, or is not the one that this coordinator knows, the answer is
`delegation-unavailable`.

A worker gets the first three only on a stream that this coordinator has
admitted. For every other sender the answer is about the stream or the worker,
and says nothing about the task.

`delegation-rejected` says less. It also comes for an offer to a worker that has
not registered yet, and from a coordinator that is closed or cannot save, so the
same request can go through later. A worker's frame that is only early closes the
stream with `worker-stream-failed`: progress, for example, while the worker's
candidate is under review.

The answer can also come for a request that went through before, when the first
answer was lost. A request with an idempotency key gets the first answer again.

`delegation-watch` is a long poll over the coordinator's cursor-addressable
event feed. The caller passes its last cursor and a bounded timeout; the
call blocks on a virtual thread until an event appears or the timeout
elapses, then returns a bounded batch and the resumption cursor. MCP
sessions are transport state only: a worker that disconnects and reconnects
resumes its watch from the saved cursor and sees exactly the frames after
it, with no lost or duplicated events. `taskId` restricts the watch to one
task, and `lane` to the frames of one side. Every frame that a worker sends is
an event too, so a worker that only waits for the coordinator asks for
`LANE_COORDINATOR`. Otherwise each of its own frames ends the call.

`protomolt-serve` creates one coordinator per server and mounts
the verbs and the delegation resources on its `/mcp` endpoint. The
resources are bounded and read-only: `protomolt://delegation/workers`,
`protomolt://delegation/tasks`, and
`protomolt://delegation/tasks/{taskId}/transcript` (addressable through the
advertised resource template). The coordinator keeps its transcript in memory
by default; with `--delegation-repo-endpoint` it persists encrypted through
the repository service, so a server restart restores every task, cursor, and
sequence scope and a re-registering worker resumes where the record left off.
See [Running everything: protomolt-serve](../surface/grpc-service.md) for the
flag set.

A Claude Code session joins either role through the `protomolt-worker` skill
(`.claude/skills/protomolt-worker/SKILL.md`): registration with skill tags from
[Work tiers and skill tags](../design/work-tags.md), the watch loop, evidence
shape, review steps, and the end-of-task token note.
