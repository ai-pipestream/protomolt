package ai.protomolt.proto.registry;

/**
 * Thrown when an operation addresses a registry scope branch that does not exist.
 */
public final class ScopeNotFoundException extends RegistryStoreException {

    private static final long serialVersionUID = 1L;

    private final String scope;

    /**
     * Creates a missing-scope exception for {@code scope}.
     *
     * @param scope validated scope identifier
     */
    public ScopeNotFoundException(String scope) {
        super("Registry scope '" + scope + "' does not exist");
        this.scope = scope;
    }

    /**
     * Returns the missing scope identifier.
     *
     * @return scope name
     */
    public String scope() {
        return scope;
    }
}
