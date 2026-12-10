package ai.protomolt.proto.nlp.turboembed;

import java.io.IOException;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;
import turbo.audit.v1.PiiAccessEvent;

/**
 * Restart-safe filesystem implementation of {@link PiiAuditStore} storing native
 * protobuf binary payloads with atomic writes and canonical idempotency verification.
 */
public final class FilePiiAuditStore implements PiiAuditStore {

    private static final String PROTO_EXT = ".binpb";

    private final Path rootDir;
    private final Object ioLock = new Object();

    /** Opens or initializes a durable PII audit store rooted at {@code rootDir}. */
    public FilePiiAuditStore(Path rootDir) {
        this.rootDir = Objects.requireNonNull(rootDir, "rootDir");
        try {
            Files.createDirectories(rootDir);
        } catch (IOException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to initialize PII audit store directory",
                    e);
        }
    }

    @Override
    public RecordOutcome record(PiiAccessEvent event) {
        Objects.requireNonNull(event, "event");
        String eventId = event.getEventId();
        if (!HexAndDigestSupport.isLowerHex(eventId, HexAndDigestSupport.SHA256_HEX_LEN)) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.AUDIT_FAILED,
                    "event_id must be 64 lowercase hexadecimal characters");
        }
        synchronized (ioLock) {
            Path target = eventFile(eventId);
            if (Files.exists(target)) {
                PiiAccessEvent existing = readEvent(target);
                if (!sameImmutablePayload(existing, event)) {
                    throw new NlpRetentionException(
                            NlpRetentionException.Code.OPERATION_KEY_CONFLICT,
                            "conflicting PII audit event payload for existing event_id");
                }
                return RecordOutcome.IDEMPOTENT_REPLAY;
            }
            writeAtomic(target, event.toByteArray());
            return RecordOutcome.RECORDED_NEW;
        }
    }

    @Override
    public Optional<PiiAccessEvent> findByEventId(String eventId) {
        if (!HexAndDigestSupport.isLowerHex(eventId, HexAndDigestSupport.SHA256_HEX_LEN)) {
            return Optional.empty();
        }
        synchronized (ioLock) {
            Path target = eventFile(eventId);
            if (!Files.exists(target)) {
                return Optional.empty();
            }
            return Optional.of(readEvent(target));
        }
    }

    @Override
    public List<PiiAccessEvent> listAll() {
        synchronized (ioLock) {
            List<PiiAccessEvent> results = new ArrayList<>();
            try (Stream<Path> files = Files.list(rootDir)) {
                for (Path file : files.toList()) {
                    if (file.getFileName().toString().endsWith(PROTO_EXT)) {
                        results.add(readEvent(file));
                    }
                }
            } catch (IOException e) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.STORAGE_FAILURE,
                        "failed to list PII audit records",
                        e);
            }
            results.sort(Comparator.comparing(PiiAccessEvent::getEventId));
            return List.copyOf(results);
        }
    }

    /**
     * Compares all immutable event fields while ignoring {@code attempt_id} and
     * {@code time_unix_nanos} as specified by the Turboembed audit contract.
     */
    static boolean sameImmutablePayload(PiiAccessEvent a, PiiAccessEvent b) {
        PiiAccessEvent normA = a.toBuilder().clearAttemptId().clearTimeUnixNanos().build();
        PiiAccessEvent normB = b.toBuilder().clearAttemptId().clearTimeUnixNanos().build();
        return normA.equals(normB);
    }

    private Path eventFile(String eventId) {
        return rootDir.resolve(eventId + PROTO_EXT);
    }

    private PiiAccessEvent readEvent(Path file) {
        try {
            return PiiAccessEvent.parseFrom(Files.readAllBytes(file));
        } catch (IOException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to read PII audit event protobuf bytes",
                    e);
        }
    }

    private void writeAtomic(Path target, byte[] bytes) {
        Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
        try {
            Files.write(tmp, bytes);
        } catch (IOException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to write PII audit event temporary file",
                    e);
        }
        try {
            Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            try {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
            } catch (IOException ex) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.STORAGE_FAILURE,
                        "failed to move PII audit event file into place",
                        ex);
            }
        } catch (IOException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to commit PII audit event file",
                    e);
        }
    }
}
