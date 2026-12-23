package ai.protomolt.proto.registry;

/**
 * A candidate schema failed compilation at registration time — unparseable text, or imports
 * that do not link against the schema's resolved references. Carries the compiler's message.
 */
public class InvalidSchemaException extends RegistryStoreException {

    private static final long serialVersionUID = 1L;

    public InvalidSchemaException(String subject, String compileMessage) {
        this(subject, compileMessage, null);
    }

    public InvalidSchemaException(String subject, String compileMessage, Throwable cause) {
        super("Invalid schema for subject " + subject + ": " + compileMessage, cause);
    }
}
