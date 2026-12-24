package ai.protomolt.proto.delegation;

/**
 * The coordinator would refuse a request for good, but it could not read the stored transcript, so
 * another coordinator can know better. The same request can go through later.
 */
final class RefusalNotConfirmedException extends IllegalStateException {
    RefusalNotConfirmedException(Exception refusal, RuntimeException unread) {
        super("the stored transcript could not be read to confirm this refusal: " + refusal.getMessage(), unread);
        addSuppressed(refusal);
    }
}
