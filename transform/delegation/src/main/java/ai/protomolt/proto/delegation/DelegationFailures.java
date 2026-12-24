package ai.protomolt.proto.delegation;

import ai.protomolt.proto.actions.ActionException;
import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;

/** The stable error codes the delegation verbs report. */
final class DelegationFailures {

    private DelegationFailures() {
    }

    /** The named worker has no live bridge session. */
    static ActionException unknownWorker(String workerId) {
        ObjectNode details = JsonNodeFactory.instance.objectNode();
        details.put("workerId", workerId);
        return new ActionException("unknown-worker",
                "Worker '" + workerId + "' is not registered; call delegation-worker-register",
                details);
    }

    /** The task belongs to another worker, so the request fails until the recipient has it again. */
    static ActionException notAssigned(String detail) {
        return new ActionException("task-not-assigned", detail);
    }

    /** The worker's delegation stream already failed; re-register to continue. */
    static ActionException streamFailed(String workerId, String detail) {
        ObjectNode details = JsonNodeFactory.instance.objectNode();
        details.put("workerId", workerId);
        return new ActionException("worker-stream-failed",
                "Worker stream for '" + workerId + "' failed: " + detail, details);
    }

    /** The coordinator refused the operation (unknown task, stale phase, bad frame). */
    static ActionException rejected(String detail) {
        return new ActionException("delegation-rejected", detail);
    }

    /**
     * The coordinator cannot reach its transcript. It has not refused the operation: the same
     * keyed request can succeed once the transcript is back.
     */
    static ActionException unavailable(String detail, Throwable cause) {
        return new ActionException("delegation-unavailable", detail, null, cause);
    }

    /** Caller reused an idempotency key with a different request payload. */
    static ActionException idempotencyConflict(String operation, String idempotencyKey) {
        ObjectNode details = JsonNodeFactory.instance.objectNode();
        details.put("operation", operation);
        details.put("idempotencyKey", idempotencyKey);
        return new ActionException("idempotency-conflict",
                "Idempotency key '" + idempotencyKey + "' for '" + operation
                        + "' was already used with a different request payload",
                details);
    }
}
