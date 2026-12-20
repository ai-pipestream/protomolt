package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.contract.DelegationValidation;
import ai.protomolt.proto.delegation.v1.RequestBinding;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.Message;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;

/**
 * Caller-supplied idempotency for the mutating delegation catalog actions.
 *
 * <p>A keyed request is identified by a {@link RequestBinding}: the action, the scope its key
 * is unique within, the key, and the SHA-256 of the request's deterministic protobuf encoding.
 * The binding is stored on the transcript entries the request commits, so the transcript is
 * the only record of what a key did.</p>
 */
final class DelegationIdempotency {

    private DelegationIdempotency() {
    }

    /** The validated binding of one keyed request. */
    static RequestBinding binding(String operation, String scope, String idempotencyKey,
                                  Message request) {
        RequestBinding binding = RequestBinding.newBuilder()
                .setOperation(operation)
                .setScope(scope == null || scope.isEmpty() ? "global" : scope)
                .setIdempotencyKey(idempotencyKey)
                .setRequestSha256(fingerprint(request))
                .build();
        DelegationValidation.validate(binding);
        return binding;
    }

    /** The lowercase SHA-256 hex digest of a message's deterministic protobuf encoding. */
    static String fingerprint(Message request) {
        Objects.requireNonNull(request, "request");
        try {
            ByteArrayOutputStream buffer = new ByteArrayOutputStream();
            CodedOutputStream coded = CodedOutputStream.newInstance(buffer);
            coded.useDeterministicSerialization();
            request.writeTo(coded);
            coded.flush();
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(digest.digest(buffer.toByteArray()));
        } catch (IOException | NoSuchAlgorithmException e) {
            throw new IllegalStateException("failed to fingerprint delegation request", e);
        }
    }

    /**
     * Derives a deterministic lowercase RFC 4122 UUID from a keyed offer so retries after a
     * crash or lost acknowledgement converge on the same task identity.
     */
    static String deterministicTaskId(String operation, String scope, String idempotencyKey) {
        Objects.requireNonNull(operation, "operation");
        Objects.requireNonNull(scope, "scope");
        Objects.requireNonNull(idempotencyKey, "idempotencyKey");
        if (operation.isBlank() || idempotencyKey.isBlank()) {
            throw new IllegalArgumentException("operation and idempotencyKey must not be blank");
        }
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update("protomolt-delegation-task-id-v1\0".getBytes(StandardCharsets.UTF_8));
            digest.update(operation.getBytes(StandardCharsets.UTF_8));
            digest.update((byte) 0);
            digest.update(scope.getBytes(StandardCharsets.UTF_8));
            digest.update((byte) 0);
            digest.update(idempotencyKey.getBytes(StandardCharsets.UTF_8));
            byte[] hash = digest.digest();
            hash[6] = (byte) ((hash[6] & 0x0f) | 0x50);
            hash[8] = (byte) ((hash[8] & 0x3f) | 0x80);
            String hex = HexFormat.of().formatHex(hash, 0, 16);
            return hex.substring(0, 8) + "-"
                    + hex.substring(8, 12) + "-"
                    + hex.substring(12, 16) + "-"
                    + hex.substring(16, 20) + "-"
                    + hex.substring(20, 32);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("failed to derive deterministic task UUID", e);
        }
    }
}
