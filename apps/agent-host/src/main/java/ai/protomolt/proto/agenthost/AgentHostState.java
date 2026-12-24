package ai.protomolt.proto.agenthost;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * Durable cursor, provider identity, and partially executed command batch.
 *
 * @param cursorFrameId the id of the frame at {@code cursor}, by which the host knows the transcript
 *     again; empty when it has read nothing, or in a file of an older host
 * @param undelivered the commands that were given up and that the model was not told of yet, oldest
 *     first
 */
record AgentHostState(String identity, AgentRole role, String provider, String workspace,
                      long cursor,
                      @JsonInclude(JsonInclude.Include.NON_EMPTY) String cursorFrameId,
                      String providerSessionId, boolean bootstrapped,
                      PendingTurn pending, Map<String, String> contracts,
                      @JsonInclude(JsonInclude.Include.NON_EMPTY)
                      List<UndeliveredCommand> undelivered) {

    /**
     * How many undelivered commands wait until the model is told. A model that gets one turn per
     * task may never get another turn for the task of such a command.
     */
    static final int MAX_UNDELIVERED = 20;

    /**
     * @param targetFrameId the id of the frame at {@code targetCursor}, by which the host knows the
     *     transcript again; empty when it did not read that frame
     */
    record PendingTurn(long targetCursor, List<Long> eventCursors,
                       List<AgentTurn.Command> commands, int nextCommand,
                       boolean bootstrap,
                       @JsonInclude(JsonInclude.Include.NON_EMPTY) String targetFrameId) {
        PendingTurn(long targetCursor, List<Long> eventCursors, List<AgentTurn.Command> commands,
                    int nextCommand, boolean bootstrap) {
            this(targetCursor, eventCursors, commands, nextCommand, bootstrap, "");
        }

        PendingTurn {
            targetFrameId = targetFrameId == null ? "" : targetFrameId;
            eventCursors = List.copyOf(eventCursors);
            commands = List.copyOf(commands);
            if (targetCursor < 0 || nextCommand < 0 || nextCommand > commands.size()) {
                throw new IllegalArgumentException("invalid pending turn position");
            }
        }

        PendingTurn advanced() {
            return new PendingTurn(targetCursor, eventCursors, commands, nextCommand + 1,
                    bootstrap, targetFrameId);
        }
    }

    AgentHostState {
        if (identity == null || identity.isBlank() || role == null
                || provider == null || provider.isBlank() || workspace == null
                || workspace.isBlank() || cursor < 0) {
            throw new IllegalArgumentException("invalid agent host state");
        }
        cursorFrameId = cursorFrameId == null ? "" : cursorFrameId;
        providerSessionId = providerSessionId == null ? "" : providerSessionId;
        // The deliverable contracts of the tasks this host was offered, by task id, as the
        // contract message's proto3 JSON; a state file written before contracts existed has
        // none.
        contracts = contracts == null ? Map.of() : Map.copyOf(contracts);
        undelivered = undelivered == null ? List.of() : List.copyOf(undelivered);
    }

    static AgentHostState initial(String identity, AgentRole role, String provider,
                                  String workspace) {
        return new AgentHostState(identity, role, provider, workspace, 0, "", "", false, null,
                Map.of(), List.of());
    }

    AgentHostState withProviderSession(String sessionId) {
        return new AgentHostState(identity, role, provider, workspace, cursor, cursorFrameId, sessionId,
                bootstrapped, pending, contracts, undelivered);
    }

    AgentHostState withPending(PendingTurn turn) {
        return new AgentHostState(identity, role, provider, workspace, cursor, cursorFrameId,
                providerSessionId, bootstrapped, turn, contracts, undelivered);
    }

    AgentHostState commandAdvanced() {
        return withPending(pending.advanced());
    }

    /** Goes on behind a pending command that was given up, and remembers it for the model. */
    AgentHostState commandGivenUp(UndeliveredCommand command) {
        List<UndeliveredCommand> all = new ArrayList<>(undelivered);
        all.add(command);
        return withUndelivered(all.subList(Math.max(0, all.size() - MAX_UNDELIVERED), all.size()))
                .commandAdvanced();
    }

    /** The model was told of these undelivered commands. */
    AgentHostState withoutUndelivered(Collection<UndeliveredCommand> told) {
        return withUndelivered(undelivered.stream().filter(command -> !told.contains(command)).toList());
    }

    private AgentHostState withUndelivered(List<UndeliveredCommand> commands) {
        return new AgentHostState(identity, role, provider, workspace, cursor, cursorFrameId,
                providerSessionId, bootstrapped, pending, contracts, commands);
    }

    AgentHostState completePending() {
        return new AgentHostState(identity, role, provider, workspace,
                pending.targetCursor(), pending.targetFrameId(), providerSessionId,
                bootstrapped || pending.bootstrap() && offersATask(), null, contracts, undelivered);
    }

    /**
     * Whether the coordinator has one of the offers of the pending bootstrap. All undelivered commands
     * are from the same batch then, because the model was told of the earlier ones with the objective.
     */
    private boolean offersATask() {
        long offers = pending.commands().stream()
                .filter(command -> AgentCommands.OFFER.equals(command.tool())).count();
        return undelivered.stream().filter(UndeliveredCommand::isRefusedOffer).count() < offers;
    }

    /** The host has read the feed up to this cursor, which is the place of this frame. */
    AgentHostState withCursor(long nextCursor, String frameId) {
        return new AgentHostState(identity, role, provider, workspace, nextCursor, frameId,
                providerSessionId, bootstrapped, pending, contracts, undelivered);
    }

    /**
     * Drops everything that indexes into a coordinator transcript: the cursor, any partly
     * executed batch, and the record of having bootstrapped. The provider session is kept,
     * because it belongs to the agent rather than to the coordinator that forgot it.
     */
    AgentHostState withoutTranscriptPosition() {
        return new AgentHostState(identity, role, provider, workspace, 0, "",
                providerSessionId, false, null, Map.of(), undelivered);
    }

    AgentHostState withContracts(Map<String, String> known) {
        return new AgentHostState(identity, role, provider, workspace, cursor, cursorFrameId,
                providerSessionId, bootstrapped, pending, known, undelivered);
    }
}
