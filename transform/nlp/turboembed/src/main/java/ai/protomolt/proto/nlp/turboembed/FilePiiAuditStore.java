package ai.protomolt.proto.nlp.turboembed;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;
import turbo.audit.v1.PiiAccessEvent;

/**
 * Restart-safe, multi-writer-safe filesystem implementation of {@link PiiAuditStore}
 * storing native protobuf binary payloads with cross-process file locking, fsynced
 * atomic commits, and canonical idempotency verification.
 */
public final class FilePiiAuditStore implements PiiAuditStore {

    private static final String PROTO_EXT = ".binpb";
    private static final String LOCK_FILE = ".audit.lock";
    private static final String TEMP_PREFIX = ".audit-";

    private final Path rootDir;
    private final Path lockFile;
    private final DurableFileSupport.Faults faults;

    /** Opens or initializes a durable PII audit store rooted at {@code rootDir}. */
    public FilePiiAuditStore(Path rootDir) {
        this(rootDir, DurableFileSupport.Faults.NONE);
    }

    /** As {@link #FilePiiAuditStore(Path)}, failing commits where {@code faults} says (tests). */
    FilePiiAuditStore(Path rootDir, DurableFileSupport.Faults faults) {
        this.rootDir = Objects.requireNonNull(rootDir, "rootDir");
        this.faults = Objects.requireNonNull(faults, "faults");
        this.lockFile = rootDir.resolve(LOCK_FILE);
        DurableFileSupport.ensureDirectory(rootDir, faults);
        // A crash before the rename leaves a temporary copy of an audit event behind.
        DurableFileSupport.withExclusiveLock(lockFile, () ->
                DurableFileSupport.removeStaleTempFiles(rootDir, TEMP_PREFIX, 1));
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
        return DurableFileSupport.withExclusiveLock(lockFile, () -> {
            Path target = eventFile(eventId);
            if (Files.exists(target)) {
                PiiAccessEvent existing = readEvent(target);
                if (!sameImmutablePayload(existing, event)) {
                    throw new NlpRetentionException(
                            NlpRetentionException.Code.OPERATION_KEY_CONFLICT,
                            "conflicting PII audit event payload for existing event_id");
                }
                DurableFileSupport.syncDirectory(rootDir, faults);
                return RecordOutcome.IDEMPOTENT_REPLAY;
            }
            DurableFileSupport.writeAtomicDurable(target, TEMP_PREFIX, event.toByteArray(), faults);
            return RecordOutcome.RECORDED_NEW;
        });
    }

    @Override
    public Optional<PiiAccessEvent> findByEventId(String eventId) {
        if (!HexAndDigestSupport.isLowerHex(eventId, HexAndDigestSupport.SHA256_HEX_LEN)) {
            return Optional.empty();
        }
        return DurableFileSupport.withExclusiveLock(lockFile, () -> {
            Path target = eventFile(eventId);
            if (!Files.exists(target)) {
                return Optional.empty();
            }
            return Optional.of(readEvent(target));
        });
    }

    @Override
    public List<PiiAccessEvent> listAll() {
        return DurableFileSupport.withExclusiveLock(lockFile, () -> {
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
        });
    }

    /**
     * Compares all immutable event fields while ignoring {@code attempt_id} and
     * {@code time_unix_nanos} as specified by the Turboembed audit contract.
     */
    static boolean sameImmutablePayload(PiiAccessEvent a, PiiAccessEvent b) {
        return immutablePayload(a).equals(immutablePayload(b));
    }

    private static PiiAccessEvent immutablePayload(PiiAccessEvent event) {
        return event.toBuilder()
                .clearAttemptId()
                .clearTimeUnixNanos()
                .clearEffective()
                .addAllEffective(TurboAuditEventId.orderedGrants(event))
                .build();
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
}
