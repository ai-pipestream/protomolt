package ai.protomolt.proto.agenthost;

/**
 * A provider turn stopped because its task attempt was cancelled, by the coordinator or by
 * the host, before it produced a reply. Unlike a failed turn it is never repaired with a
 * second prompt: the work it was doing is no longer wanted.
 */
public final class TurnCancelledException extends AgentHostException {

    public TurnCancelledException(String message) {
        super(message);
    }
}
