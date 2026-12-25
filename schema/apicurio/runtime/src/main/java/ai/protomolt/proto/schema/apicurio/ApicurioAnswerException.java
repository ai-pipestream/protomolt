package ai.protomolt.proto.schema.apicurio;

/**
 * Apicurio, or something in front of it, gave an answer that does not say what was asked for. The
 * message names what is wrong with it and goes on from a sentence such as "failed while listing".
 */
final class ApicurioAnswerException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    ApicurioAnswerException(String message) {
        super(message);
    }
}
