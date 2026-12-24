package ai.protomolt.proto.delegation;

/**
 * A hello was refused and nothing about it was stored, so its frame number stays free. The message
 * is the reason of the refusal.
 */
final class HelloRefusedException extends RuntimeException {
    HelloRefusedException(String reason) {
        super(reason);
    }
}
