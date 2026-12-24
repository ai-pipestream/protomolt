package ai.protomolt.proto.delegation;

/**
 * The coordinator had to look at the stored transcript before it could answer a request, because
 * another coordinator can know more, and it could not read it. The same request can go through later.
 */
final class TranscriptUnreadException extends IllegalStateException {
    TranscriptUnreadException(String purpose, RuntimeException unread) {
        super("the stored transcript could not be read to " + purpose, unread);
    }
}
