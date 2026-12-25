package ai.protomolt.proto.delegation;

import java.util.function.Supplier;

/** The frame that a request asks for breaks a rule of the contract, whatever the task's state is. */
final class InvalidContentsException extends IllegalArgumentException {

    private InvalidContentsException(IllegalArgumentException broken) {
        super(broken.getMessage(), broken);
    }

    /** Runs a check of the contents alone and marks its refusal as one. */
    static void check(Runnable rules) {
        build(() -> {
            rules.run();
            return null;
        });
    }

    /** Builds a value whose constructor checks the contents alone. */
    static <T> T build(Supplier<T> value) {
        try {
            return value.get();
        } catch (IllegalArgumentException broken) {
            throw new InvalidContentsException(broken);
        }
    }
}
