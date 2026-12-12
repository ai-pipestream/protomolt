package ai.protomolt.proto.nlp.turboembed;

import ai.protomolt.proto.nlp.v1.NlpInputBinding;
import ai.protomolt.proto.nlp.v1.RetainedNlpEnvelope;
import ai.protomolt.proto.repo.v1.NodeAddress;
import com.google.protobuf.CodedOutputStream;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Stream;

/**
 * Restart-safe filesystem implementation of {@link NlpEnvelopeStore} storing each
 * operation's intent and native protobuf {@link RetainedNlpEnvelope} payload in a
 * single crash-atomic record file protected by cross-process file locking.
 *
 * <p>Records live at {@code records/<addressKey>/<envelopeKey>/<sha256(operation_key)>.rec},
 * where {@code addressKey} is the SHA-256 of the document address and {@code envelopeKey}
 * is {@link #envelopeStorageKey}. A lookup reads only the records of the address (or of
 * the exact revision and parse artifact) it names, so a corrupt or very large record of
 * another document never touches it.
 */
public final class FileNlpEnvelopeStore implements NlpEnvelopeStore {

    private static final String RECORDS_DIR = "records";
    private static final String LOCK_FILE = ".store.lock";
    private static final String RECORD_EXT = ".rec";
    private static final String TEMP_PREFIX = ".env-";
    private static final int RECORD_MAGIC = 0x504D4E45;
    private static final int RECORD_VERSION = 1;
    /** records/address/envelope/file. */
    private static final int LAYOUT_DEPTH = 3;

    private record StoredRecord(OperationIntent intent, RetainedNlpEnvelope envelope) {
    }

    private final Path recordsDir;
    private final Path lockFile;
    private final DurableFileSupport.Faults faults;

    /** Opens or initializes a durable envelope store rooted at {@code rootDir}. */
    public FileNlpEnvelopeStore(Path rootDir) {
        this(rootDir, DurableFileSupport.Faults.NONE);
    }

    /** As {@link #FileNlpEnvelopeStore(Path)}, failing commits where {@code faults} says (tests). */
    FileNlpEnvelopeStore(Path rootDir, DurableFileSupport.Faults faults) {
        Objects.requireNonNull(rootDir, "rootDir");
        this.faults = Objects.requireNonNull(faults, "faults");
        this.recordsDir = rootDir.resolve(RECORDS_DIR);
        this.lockFile = rootDir.resolve(LOCK_FILE);
        DurableFileSupport.ensureDirectory(rootDir, faults);
        DurableFileSupport.ensureDirectory(recordsDir, faults);
        // A crash between createTempFile and the rename leaves a temp file that can be
        // as large as a graph and hold PII-bearing TGRF bytes; nothing else removes it.
        DurableFileSupport.withExclusiveLock(lockFile, () ->
                DurableFileSupport.removeStaleTempFiles(recordsDir, TEMP_PREFIX, LAYOUT_DEPTH));
    }

    @Override
    public RetainedNlpEnvelope saveIdempotent(OperationIntent intent, RetainedNlpEnvelope envelope) {
        Objects.requireNonNull(intent, "intent");
        Objects.requireNonNull(envelope, "envelope");
        NlpInputBinding binding = envelope.getInputBinding();
        String key = envelopeStorageKey(
                binding.getDocumentAddress(), binding.getDocumentRevision(), binding.getParseArtifactId());
        if (!key.equals(intent.envelopeKey())
                || !intent.operationKey().equals(envelope.getReceipt().getOperationKey())) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INVALID_BINDING,
                    "operation intent must identify the supplied envelope");
        }
        Path addressDir = addressDir(binding.getDocumentAddress());
        return DurableFileSupport.withExclusiveLock(lockFile, () -> {
            Optional<Path> stored = operationFile(addressDir, intent.operationKey());
            if (stored.isEmpty()) {
                Path target = addressDir.resolve(key).resolve(operationFileName(intent.operationKey()));
                DurableFileSupport.ensureDirectory(addressDir, faults);
                DurableFileSupport.ensureDirectory(target.getParent(), faults);
                DurableFileSupport.writeAtomicDurable(
                        target, TEMP_PREFIX, encodeRecord(intent, envelope), faults);
                return envelope;
            }
            Path target = stored.get();
            StoredRecord existing = readRecord(target);
            if (!existing.intent().equals(intent)
                    || !existing.envelope().getInputBinding().equals(binding)
                    || !existing.envelope().getReceipt().getOperationKey().equals(intent.operationKey())) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.OPERATION_KEY_CONFLICT,
                        "operation_key reused with altered input or processing configuration");
            }
            if (sameResult(existing.envelope(), envelope)) {
                DurableFileSupport.syncDirectory(target.getParent(), faults);
                return existing.envelope();
            }
            if (!existing.envelope().getReceipt().getTerminalReceiptReceived()
                    && envelope.getReceipt().getTerminalReceiptReceived()) {
                // The one forward transition: a non-terminal checkpoint settles into the
                // terminal result of the same operation, replaced in a single rename.
                DurableFileSupport.writeAtomicDurable(
                        target, TEMP_PREFIX, encodeRecord(intent, envelope), faults);
                return envelope;
            }
            throw new NlpRetentionException(
                    NlpRetentionException.Code.OPERATION_KEY_CONFLICT,
                    "operation_key already retains a different "
                            + (existing.envelope().getReceipt().getTerminalReceiptReceived()
                                    ? "terminal" : "non-terminal")
                            + " envelope (status "
                            + existing.envelope().getReceipt().getStatus()
                            + "); only a non-terminal checkpoint is replaced, by a terminal result");
        });
    }

    @Override
    public Optional<RetainedNlpEnvelope> findByOperationKey(NodeAddress address, String operationKey) {
        Objects.requireNonNull(address, "address");
        Objects.requireNonNull(operationKey, "operationKey");
        Path addressDir = addressDir(address);
        return DurableFileSupport.withExclusiveLock(lockFile, () -> {
            Optional<Path> target = operationFile(addressDir, operationKey);
            if (target.isEmpty()) {
                return Optional.empty();
            }
            StoredRecord record = readRecord(target.get());
            requirePlacement(record, address, target.get());
            if (!operationKey.equals(record.intent().operationKey())) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.STORAGE_FAILURE,
                        "retained NLP envelope record does not hold the operation key its name encodes");
            }
            return Optional.of(record.envelope());
        });
    }

    @Override
    public Optional<RetainedNlpEnvelope> findByAddressAndRevision(
            NodeAddress address, long documentRevision, String parseArtifactId) {
        List<RetainedNlpEnvelope> matches =
                listByAddressAndRevision(address, documentRevision, parseArtifactId);
        if (matches.size() > 1) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.AMBIGUOUS_ENVELOPE,
                    matches.size() + " operations retained envelopes for this document revision and"
                            + " parse artifact; name the operation key to choose one");
        }
        return matches.isEmpty() ? Optional.empty() : Optional.of(matches.get(0));
    }

    @Override
    public List<RetainedNlpEnvelope> listByAddressAndRevision(
            NodeAddress address, long documentRevision, String parseArtifactId) {
        Objects.requireNonNull(address, "address");
        Objects.requireNonNull(parseArtifactId, "parseArtifactId");
        Path envelopeDir = addressDir(address)
                .resolve(envelopeStorageKey(address, documentRevision, parseArtifactId));
        return DurableFileSupport.withExclusiveLock(lockFile, () -> {
            List<RetainedNlpEnvelope> matches = new ArrayList<>();
            for (Path file : recordFiles(envelopeDir)) {
                StoredRecord record = readRecord(file);
                requirePlacement(record, address, file);
                matches.add(record.envelope());
            }
            matches.sort(Comparator.comparing(e -> e.getReceipt().getOperationKey()));
            return List.copyOf(matches);
        });
    }

    @Override
    public List<RetainedNlpEnvelope> listByAddress(NodeAddress address) {
        Objects.requireNonNull(address, "address");
        Path addressDir = addressDir(address);
        return DurableFileSupport.withExclusiveLock(lockFile, () -> {
            List<RetainedNlpEnvelope> matches = new ArrayList<>();
            for (Path envelopeDir : subdirectories(addressDir)) {
                for (Path file : recordFiles(envelopeDir)) {
                    StoredRecord record = readRecord(file);
                    requirePlacement(record, address, file);
                    matches.add(record.envelope());
                }
            }
            matches.sort(Comparator
                    .comparingLong((RetainedNlpEnvelope e) -> e.getInputBinding().getDocumentRevision())
                    .thenComparing(e -> e.getReceipt().getOperationKey()));
            return List.copyOf(matches);
        });
    }

    /** Computes a filesystem-safe deterministic key for an address, revision, and parse artifact. */
    public static String envelopeStorageKey(
            NodeAddress address, long documentRevision, String parseArtifactId) {
        NlpInputBinding key = NlpInputBinding.newBuilder()
                .setDocumentAddress(address)
                .setDocumentRevision(documentRevision)
                .setParseArtifactId(parseArtifactId)
                .build();
        return HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256(key.toByteArray()));
    }

    /**
     * Same result: equal once {@code attempt_id} and {@code recorded_at}, which a retry of
     * the same operation legitimately changes, are cleared from the receipt.
     */
    private static boolean sameResult(RetainedNlpEnvelope stored, RetainedNlpEnvelope retry) {
        return withoutAttempt(stored).equals(withoutAttempt(retry));
    }

    private static RetainedNlpEnvelope withoutAttempt(RetainedNlpEnvelope envelope) {
        return envelope.toBuilder()
                .setReceipt(envelope.getReceipt().toBuilder().clearAttemptId().clearRecordedAt())
                .build();
    }

    private Path addressDir(NodeAddress address) {
        return recordsDir.resolve(
                HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256(address.toByteArray())));
    }

    private static String operationFileName(String operationKey) {
        return HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256Utf8(operationKey)) + RECORD_EXT;
    }

    /** The record of {@code operationKey} under {@code addressDir}, whichever revision it binds. */
    private static Optional<Path> operationFile(Path addressDir, String operationKey) {
        String name = operationFileName(operationKey);
        Path found = null;
        for (Path envelopeDir : subdirectories(addressDir)) {
            Path candidate = envelopeDir.resolve(name);
            if (Files.isRegularFile(candidate)) {
                if (found != null) {
                    throw new NlpRetentionException(
                            NlpRetentionException.Code.STORAGE_FAILURE,
                            "one operation key has records under two revisions of the same address");
                }
                found = candidate;
            }
        }
        return Optional.ofNullable(found);
    }

    private static void requirePlacement(StoredRecord record, NodeAddress address, Path file) {
        NlpInputBinding binding = record.envelope().getInputBinding();
        String expectedDir = envelopeStorageKey(
                binding.getDocumentAddress(), binding.getDocumentRevision(), binding.getParseArtifactId());
        if (!binding.getDocumentAddress().equals(address)
                || !expectedDir.equals(record.intent().envelopeKey())
                || !expectedDir.equals(file.getParent().getFileName().toString())) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "retained NLP envelope record is stored outside its address and revision");
        }
    }

    private static List<Path> subdirectories(Path dir) {
        if (!Files.isDirectory(dir)) {
            return List.of();
        }
        try (Stream<Path> entries = Files.list(dir)) {
            return entries.filter(Files::isDirectory).sorted().toList();
        } catch (IOException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to list retained NLP envelope directories",
                    e);
        }
    }

    private static List<Path> recordFiles(Path dir) {
        if (!Files.isDirectory(dir)) {
            return List.of();
        }
        try (Stream<Path> entries = Files.list(dir)) {
            return entries.filter(p -> p.getFileName().toString().endsWith(RECORD_EXT)).sorted().toList();
        } catch (IOException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to list retained NLP envelopes",
                    e);
        }
    }

    private static byte[] encodeRecord(OperationIntent intent, RetainedNlpEnvelope envelope) {
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        // Write the small intent first so the graph can be appended without growing a second graph-sized buffer.
        try (DataOutputStream out = new DataOutputStream(baos)) {
            out.writeInt(RECORD_MAGIC);
            out.writeInt(RECORD_VERSION);
            writeUtf8(out, intent.operationKey());
            writeUtf8(out, intent.sourceTextSha256());
            writeUtf8(out, intent.parseArtifactDigestHex());
            writeUtf8(out, intent.processingConfigDigestHex());
            writeUtf8(out, intent.envelopeKey());
            out.writeInt(envelope.getSerializedSize());
        } catch (IOException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to encode retained NLP envelope record",
                    e);
        }
        byte[] header = baos.toByteArray();
        byte[] record = Arrays.copyOf(header, Math.addExact(header.length, envelope.getSerializedSize()));
        CodedOutputStream payload = CodedOutputStream.newInstance(
                record, header.length, envelope.getSerializedSize());
        try {
            envelope.writeTo(payload);
            payload.checkNoSpaceLeft();
            return record;
        } catch (IOException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to encode retained NLP envelope payload",
                    e);
        }
    }

    private static StoredRecord readRecord(Path file) {
        try {
            byte[] raw = Files.readAllBytes(file);
            try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(raw))) {
                int magic = in.readInt();
                int version = in.readInt();
                if (magic != RECORD_MAGIC || version != RECORD_VERSION) {
                    throw new IOException("unexpected envelope record header");
                }
                OperationIntent intent = new OperationIntent(
                        readUtf8(in),
                        readUtf8(in),
                        readUtf8(in),
                        readUtf8(in),
                        readUtf8(in));
                int envLen = in.readInt();
                // The byte-array stream reports the exact number of bytes remaining in this record.
                if (envLen <= 0 || envLen != in.available()) {
                    throw new IOException("invalid envelope payload length: " + envLen);
                }
                return new StoredRecord(intent,
                        RetainedNlpEnvelope.parser().parseFrom(raw, raw.length - envLen, envLen));
            }
        } catch (IOException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to read retained NLP envelope record",
                    e);
        }
    }

    private static void writeUtf8(DataOutputStream out, String value) throws IOException {
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        out.writeInt(bytes.length);
        out.write(bytes);
    }

    private static String readUtf8(DataInputStream in) throws IOException {
        int len = in.readInt();
        if (len < 0 || len > in.available()) {
            throw new IOException("corrupt intent string length: " + len);
        }
        byte[] bytes = in.readNBytes(len);
        if (bytes.length != len) {
            throw new IOException("truncated intent record");
        }
        return new String(bytes, StandardCharsets.UTF_8);
    }
}
