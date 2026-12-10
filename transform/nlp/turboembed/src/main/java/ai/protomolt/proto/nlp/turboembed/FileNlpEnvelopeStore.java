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
 */
public final class FileNlpEnvelopeStore implements NlpEnvelopeStore {

    private static final String RECORDS_DIR = "records";
    private static final String LOCK_FILE = ".store.lock";
    private static final String RECORD_EXT = ".rec";
    private static final String TEMP_PREFIX = ".env-";
    private static final int RECORD_MAGIC = 0x504D4E45;
    private static final int RECORD_VERSION = 1;

    private record StoredRecord(OperationIntent intent, RetainedNlpEnvelope envelope) {
    }

    private final Path recordsDir;
    private final Path lockFile;

    /** Opens or initializes a durable envelope store rooted at {@code rootDir}. */
    public FileNlpEnvelopeStore(Path rootDir) {
        Objects.requireNonNull(rootDir, "rootDir");
        this.recordsDir = rootDir.resolve(RECORDS_DIR);
        this.lockFile = rootDir.resolve(LOCK_FILE);
        try {
            Files.createDirectories(recordsDir);
        } catch (IOException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to initialize NLP envelope store directories",
                    e);
        }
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
        return DurableFileSupport.withExclusiveLock(lockFile, () -> {
            Path target = recordFile(intent.operationKey());
            if (Files.exists(target)) {
                StoredRecord existing = readRecord(target);
                if (!existing.intent().equals(intent)
                        || !existing.envelope().getInputBinding().equals(binding)
                        || !existing.envelope().getReceipt().getOperationKey().equals(intent.operationKey())) {
                    throw new NlpRetentionException(
                            NlpRetentionException.Code.OPERATION_KEY_CONFLICT,
                            "operation_key reused with altered input or processing configuration");
                }
                DurableFileSupport.syncDirectory(recordsDir);
                return existing.envelope();
            }
            byte[] encoded = encodeRecord(intent, envelope);
            DurableFileSupport.writeAtomicDurable(target, TEMP_PREFIX, encoded);
            return envelope;
        });
    }

    @Override
    public Optional<RetainedNlpEnvelope> findByOperationKey(String operationKey) {
        Objects.requireNonNull(operationKey, "operationKey");
        return DurableFileSupport.withExclusiveLock(lockFile, () -> {
            Path target = recordFile(operationKey);
            if (!Files.exists(target)) {
                return Optional.empty();
            }
            StoredRecord record = readRecord(target);
            if (!operationKey.equals(record.intent().operationKey())) {
                return Optional.empty();
            }
            return Optional.of(record.envelope());
        });
    }

    @Override
    public Optional<RetainedNlpEnvelope> findByAddressAndRevision(
            NodeAddress address, long documentRevision, String parseArtifactId) {
        List<RetainedNlpEnvelope> matches =
                listByAddressAndRevision(address, documentRevision, parseArtifactId);
        return matches.isEmpty() ? Optional.empty() : Optional.of(matches.get(0));
    }

    @Override
    public List<RetainedNlpEnvelope> listByAddressAndRevision(
            NodeAddress address, long documentRevision, String parseArtifactId) {
        Objects.requireNonNull(address, "address");
        Objects.requireNonNull(parseArtifactId, "parseArtifactId");
        String targetKey = envelopeStorageKey(address, documentRevision, parseArtifactId);
        return DurableFileSupport.withExclusiveLock(lockFile, () -> {
            List<RetainedNlpEnvelope> matches = new ArrayList<>();
            for (StoredRecord record : scanRecords()) {
                NlpInputBinding binding = record.envelope().getInputBinding();
                if (targetKey.equals(record.intent().envelopeKey())
                        && binding.getDocumentAddress().equals(address)
                        && binding.getDocumentRevision() == documentRevision
                        && binding.getParseArtifactId().equals(parseArtifactId)) {
                    matches.add(record.envelope());
                }
            }
            matches.sort(Comparator.comparing(e -> e.getReceipt().getOperationKey()));
            return List.copyOf(matches);
        });
    }

    @Override
    public List<RetainedNlpEnvelope> listByAddress(NodeAddress address) {
        Objects.requireNonNull(address, "address");
        return DurableFileSupport.withExclusiveLock(lockFile, () -> {
            List<RetainedNlpEnvelope> matches = new ArrayList<>();
            for (StoredRecord record : scanRecords()) {
                if (record.envelope().getInputBinding().getDocumentAddress().equals(address)) {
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

    private Path recordFile(String operationKey) {
        String hash = HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256Utf8(operationKey));
        return recordsDir.resolve(hash + RECORD_EXT);
    }

    private List<StoredRecord> scanRecords() {
        List<StoredRecord> records = new ArrayList<>();
        try (Stream<Path> files = Files.list(recordsDir)) {
            for (Path file : files.toList()) {
                if (file.getFileName().toString().endsWith(RECORD_EXT)) {
                    records.add(readRecord(file));
                }
            }
        } catch (IOException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to list retained NLP envelopes",
                    e);
        }
        return records;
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
