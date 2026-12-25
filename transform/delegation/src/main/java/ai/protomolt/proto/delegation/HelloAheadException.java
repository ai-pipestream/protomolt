package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.v1.HelloRefusal;

/**
 * The number of a hello is higher than the one this coordinator expects, so nothing was stored. The
 * number can still be right: another coordinator may have recorded the hellos before it.
 */
final class HelloAheadException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final HelloRefusal refusal;

    HelloAheadException(long sequence, long expected, boolean connected) {
        super("frame seq " + sequence + " skips expected seq " + expected
                + "; this coordinator has not recorded the hellos before it");
        this.refusal = HelloNumbers.refusal(expected, connected);
    }

    HelloRefusal refusal() {
        return refusal;
    }
}
