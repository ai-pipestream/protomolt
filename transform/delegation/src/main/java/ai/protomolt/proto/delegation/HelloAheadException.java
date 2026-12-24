package ai.protomolt.proto.delegation;

/**
 * The number of a hello is higher than the one this coordinator expects, so nothing was stored. The
 * number can still be right: another coordinator may have recorded the hellos before it.
 */
final class HelloAheadException extends RuntimeException {
    HelloAheadException(long sequence, long expected) {
        super("frame seq " + sequence + " skips expected seq " + expected
                + "; this coordinator has not recorded the hellos before it");
    }
}
