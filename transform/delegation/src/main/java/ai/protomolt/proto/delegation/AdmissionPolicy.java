package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.v1.WorkerHello;

import java.util.Objects;

/** Decides whether a worker hello may open a delegation session. */
@FunctionalInterface
public interface AdmissionPolicy {

    /**
     * Reviews one worker hello. A refusal is recorded, except for two cases, in which it only ends
     * the new stream: an admitted worker is connected under the same id, or the last recorded
     * answer to this worker is a refusal too. A policy that throws has decided nothing: the stream
     * ends with an error, and the worker may try again.
     *
     * @param hello validated worker metadata, of a hello whose frame id and number are right
     * @return the admission decision
     */
    Decision admit(WorkerHello hello);

    /** Admits every structurally valid worker. */
    static AdmissionPolicy allowAll() {
        return hello -> Decision.admit();
    }

    /** One admission outcome. */
    record Decision(boolean admitted, String reason) {

        /** Creates an admitted outcome. */
        public static Decision admit() {
            return new Decision(true, "");
        }

        /** Creates a rejected outcome with a bounded explanation. */
        public static Decision reject(String reason) {
            return new Decision(false, Objects.requireNonNull(reason, "reason"));
        }

        public Decision {
            Objects.requireNonNull(reason, "reason");
            if (!admitted && reason.isBlank()) {
                throw new IllegalArgumentException("a rejected worker needs a reason");
            }
        }
    }
}
