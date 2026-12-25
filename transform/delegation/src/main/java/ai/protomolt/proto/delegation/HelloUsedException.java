package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.v1.HelloRefusal;

/** The number of a hello was used by an earlier one, so nothing was stored. */
final class HelloUsedException extends IllegalArgumentException {

    private static final long serialVersionUID = 1L;

    private final HelloRefusal refusal;

    HelloUsedException(long sequence, long expected, boolean connected) {
        super("frame seq " + sequence + " rewinds the scope's next expected seq " + expected
                + "; a hello with this number was already recorded"
                + (connected ? ", and the worker is still connected on another stream" : ""));
        this.refusal = HelloNumbers.refusal(expected, connected);
    }

    HelloRefusal refusal() {
        return refusal;
    }
}
