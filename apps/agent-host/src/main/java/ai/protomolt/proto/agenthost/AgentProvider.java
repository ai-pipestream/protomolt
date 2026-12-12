package ai.protomolt.proto.agenthost;

import com.fasterxml.jackson.databind.node.ObjectNode;
import ai.protomolt.proto.delegation.v1.DeliverableContract;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import java.util.Map;
import java.util.Optional;

/** One resumable model session driven by event packets from the delegation coordinator. */
public interface AgentProvider extends AutoCloseable {

    /** Provider name recorded with the worker advertisement and local state. */
    String name();

    /** Provider-owned session id after initialization, or an empty string before it exists. */
    String sessionId();

    /** Runs one turn and returns the final response text. */
    String prompt(String prompt);

    /**
     * Token counters for the provider session so far: prompt and output tokens as the
     * provider reports them, summed over every turn of this host's session. Empty when the
     * provider exposes no usage. The marketplace settles tokens at the end of a task from
     * these numbers; they are never an estimate.
     */
    default java.util.Optional<Usage> usage() {
        return java.util.Optional.empty();
    }

    /** Cumulative prompt and output tokens of one provider session. */
    record Usage(long promptTokens, long outputTokens) {
        public Usage plus(long prompt, long output) {
            return new Usage(promptTokens + prompt, outputTokens + output);
        }

        public long total() {
            return promptTokens + outputTokens;
        }
    }

    /**
     * Receives the output schema the host expects the next replies to follow. Providers
     * with enforced structured output install it; a provider that can only be asked in the
     * prompt ignores it. Called before the first prompt and whenever the deliverable
     * contracts the host knows change the schema.
     */
    default void outputSchema(ObjectNode schema) {
    }

    /** Supplies the exact offered contracts to providers that validate local fixture output. */
    default void deliverableContracts(Map<String, DeliverableContract> contracts) {
    }

    /**
     * Concrete model identifier reported by the provider on the most recent turn, when
     * known. Essential for provider-selected profiles such as Cursor's {@code auto} mode.
     */
    default Optional<String> modelUsed() {
        return Optional.empty();
    }

    /**
     * Selects the active {@link ModelProfile} before executing turns for a routed task on a
     * multi-profile worker host.
     */
    default void selectProfile(ModelProfile profile) {
    }

    @Override
    void close();
}
