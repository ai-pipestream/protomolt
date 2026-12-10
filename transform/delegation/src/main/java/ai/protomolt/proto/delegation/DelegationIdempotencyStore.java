package ai.protomolt.proto.delegation;

import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.Message;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;

/**
 * Durable idempotency ledger for mutating delegation actions.
 *
 * <p>Entries are keyed by {@code (operation, scope, idempotencyKey)} and store the canonical
 * SHA-256 fingerprint of the validated request alongside the serialized protobuf response bytes.
 * Exact replays return the recorded response without duplicating transcript events; conflicting
 * payloads under the same key fail closed.</p>
 */
public interface DelegationIdempotencyStore {

    /** Stable composite key for one idempotent delegation mutation. */
    record Key(String operation, String scope, String idempotencyKey) {
        public Key {
            if (operation == null || operation.isBlank()) {
                throw new IllegalArgumentException("operation must not be blank");
            }
            Objects.requireNonNull(scope, "scope");
            if (idempotencyKey == null || idempotencyKey.isBlank()) {
                throw new IllegalArgumentException("idempotencyKey must not be blank");
            }
        }
    }

    /** Persisted request fingerprint and serialized response for one idempotency key. */
    record Entry(Key key, String requestSha256, String responseTypeName, byte[] responseBytes) {
        public Entry {
            Objects.requireNonNull(key, "key");
            if (requestSha256 == null || requestSha256.length() != 64) {
                throw new IllegalArgumentException("requestSha256 must be a 64-char hex digest");
            }
            if (responseTypeName == null || responseTypeName.isBlank()) {
                throw new IllegalArgumentException("responseTypeName must not be blank");
            }
            Objects.requireNonNull(responseBytes, "responseBytes");
            responseBytes = responseBytes.clone();
        }

        @Override
        public byte[] responseBytes() {
            return responseBytes.clone();
        }
    }

    /** Looks up a previously committed idempotency record by composite key. */
    Optional<Entry> find(Key key);

    /**
     * Records one committed idempotency entry. If an entry already exists for {@code entry.key()}
     * with a different {@code requestSha256}, implementations must fail closed with
     * {@link IllegalStateException}.
     */
    void record(Entry entry);

    /** Returns an ephemeral thread-safe in-memory idempotency store. */
    static DelegationIdempotencyStore inMemory() {
        return new InMemoryDelegationIdempotencyStore();
    }

    /** Returns a file-backed durable idempotency store that survives process restarts. */
    static DelegationIdempotencyStore fileBacked(Path storageFile) {
        return new FileDelegationIdempotencyStore(storageFile);
    }

    /** Computes the canonical lowercase SHA-256 hex digest of a protobuf message. */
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
}
