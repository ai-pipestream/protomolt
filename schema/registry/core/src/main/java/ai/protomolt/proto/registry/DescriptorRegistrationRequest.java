package ai.protomolt.proto.registry;

import com.google.protobuf.ByteString;

import java.util.Objects;

/**
 * Request to register a compiled binary {@code google.protobuf.FileDescriptorSet} under a subject.
 *
 * <p>When {@code entryFile} is empty, the validator selects the subject-matching file, the sole
 * file in a single-file set, or the unique unreferenced root file in the dependency graph. When
 * {@code operationId} is non-empty, repeating the same {@code operationId} with identical
 * {@code subject}, resolved {@code entryFile}, and {@code descriptorSet} bytes replays the prior
 * registration idempotently, while reusing it with altered parameters raises
 * {@link OperationConflictException}.</p>
 *
 * @param subject       target subject name
 * @param descriptorSet raw serialized {@code FileDescriptorSet} bytes
 * @param entryFile     optional target {@code .proto} file name within {@code descriptorSet}
 * @param operationId   optional caller-supplied idempotency key (empty when omitted)
 */
public record DescriptorRegistrationRequest(
        String subject,
        ByteString descriptorSet,
        String entryFile,
        String operationId) {

    /** Maximum accepted length for {@code operationId}. */
    public static final int MAX_OPERATION_ID_LENGTH = 256;

    public DescriptorRegistrationRequest {
        RegistrationSupport.requireSubject(subject);
        Objects.requireNonNull(descriptorSet, "descriptorSet");
        entryFile = normalizeOptional(entryFile);
        operationId = validateOperationId(normalizeOptional(operationId));
    }

    /** Creates a request without an explicit entry file or operation identifier. */
    public static DescriptorRegistrationRequest of(String subject, ByteString descriptorSet) {
        return new DescriptorRegistrationRequest(subject, descriptorSet, "", "");
    }

    /** Creates a request with an explicit operation identifier and automatic entry-file selection. */
    public static DescriptorRegistrationRequest withOperationId(
            String subject,
            ByteString descriptorSet,
            String operationId) {
        return new DescriptorRegistrationRequest(subject, descriptorSet, "", operationId);
    }

    private static String normalizeOptional(String raw) {
        if (raw == null) {
            return "";
        }
        String trimmed = raw.trim();
        return trimmed.isEmpty() ? "" : trimmed;
    }

    private static String validateOperationId(String operationId) {
        if (operationId.isEmpty()) {
            return "";
        }
        if (operationId.length() > MAX_OPERATION_ID_LENGTH) {
            throw new IllegalArgumentException(
                    "operationId exceeds " + MAX_OPERATION_ID_LENGTH + " characters");
        }
        for (int i = 0; i < operationId.length(); i++) {
            char c = operationId.charAt(i);
            if (c <= 0x1F || c == 0x7F) {
                throw new IllegalArgumentException(
                        "operationId must not contain control characters");
            }
        }
        return operationId;
    }
}
