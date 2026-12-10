package ai.protomolt.proto.nlp.turboembed;

import ai.protomolt.proto.nlp.v1.NlpInputBinding;
import ai.protomolt.proto.nlp.v1.RetainedNlpEnvelope;
import ai.protomolt.proto.repo.v1.NodeAddress;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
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

/**
 * Restart-safe filesystem implementation of {@link NlpEnvelopeStore} storing native
 * protobuf binary payloads (no protobuf-to-JSON round-trips) with atomic writes.
 */
public final class FileNlpEnvelopeStore implements NlpEnvelopeStore {

    private static final String ENVELOPES_DIR = "envelopes";
    private static final String OPERATIONS_DIR = "operations";
    private static final String PROTO_EXT = ".binpb";
    private static final String INTENT_EXT = ".intent";

    private final Path envelopesDir;
    private final Path operationsDir;
    private final Object ioLock = new Object();

    /** Opens or initializes a durable envelope store rooted at {@code rootDir}. */
    public FileNlpEnvelopeStore(Path rootDir) {
        Objects.requireNonNull(rootDir, "rootDir");
        this.envelopesDir = rootDir.resolve(ENVELOPES_DIR);
        this.operationsDir = rootDir.resolve(OPERATIONS_DIR);
        try {
            Files.createDirectories(envelopesDir);
            Files.createDirectories(operationsDir);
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
        if (!key.equals(intent.envelopeKey()) || !intent.operationKey().equals(envelope.getReceipt().getOperationKey())) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.INVALID_BINDING,
                    "operation intent must identify the supplied envelope");
        }
        synchronized (ioLock) {
            Path intentFile = intentFile(intent.operationKey());
            if (Files.exists(intentFile)) {
                OperationIntent existing = readIntent(intentFile);
                if (!existing.equals(intent)) {
                    throw new NlpRetentionException(
                            NlpRetentionException.Code.OPERATION_KEY_CONFLICT,
                            "operation_key reused with altered input or processing configuration");
                }
                RetainedNlpEnvelope saved = readEnvelope(envelopesDir.resolve(key + PROTO_EXT));
                if (!saved.getInputBinding().equals(binding)
                        || !saved.getReceipt().getOperationKey().equals(intent.operationKey())) {
                    throw new NlpRetentionException(
                            NlpRetentionException.Code.OPERATION_KEY_CONFLICT,
                            "stored envelope does not match the requested operation and input");
                }
                return saved;
            }
            Path envelopeFile = envelopesDir.resolve(intent.envelopeKey() + PROTO_EXT);
            writeAtomic(envelopeFile, envelope.toByteArray());
            writeIntentAtomic(intentFile, intent);
            return envelope;
        }
    }

    @Override
    public Optional<RetainedNlpEnvelope> findByAddressAndRevision(
            NodeAddress address, long documentRevision, String parseArtifactId) {
        Objects.requireNonNull(address, "address");
        Objects.requireNonNull(parseArtifactId, "parseArtifactId");
        String key = envelopeStorageKey(address, documentRevision, parseArtifactId);
        synchronized (ioLock) {
            Path file = envelopesDir.resolve(key + PROTO_EXT);
            if (!Files.exists(file)) {
                return Optional.empty();
            }
            return Optional.of(readEnvelope(file));
        }
    }

    @Override
    public List<RetainedNlpEnvelope> listByAddress(NodeAddress address) {
        Objects.requireNonNull(address, "address");
        synchronized (ioLock) {
            List<RetainedNlpEnvelope> matches = new ArrayList<>();
            try (Stream<Path> files = Files.list(envelopesDir)) {
                for (Path file : files.toList()) {
                    if (!file.getFileName().toString().endsWith(PROTO_EXT)) {
                        continue;
                    }
                    RetainedNlpEnvelope env = readEnvelope(file);
                    if (env.getInputBinding().getDocumentAddress().equals(address)) {
                        matches.add(env);
                    }
                }
            } catch (IOException e) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.STORAGE_FAILURE,
                        "failed to list retained NLP envelopes",
                        e);
            }
            matches.sort(Comparator.comparingLong(
                    e -> e.getInputBinding().getDocumentRevision()));
            return List.copyOf(matches);
        }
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

    private Path intentFile(String operationKey) {
        String hash = HexAndDigestSupport.toLowerHex(HexAndDigestSupport.sha256Utf8(operationKey));
        return operationsDir.resolve(hash + INTENT_EXT);
    }

    private RetainedNlpEnvelope readEnvelope(Path file) {
        try {
            return RetainedNlpEnvelope.parseFrom(Files.readAllBytes(file));
        } catch (IOException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to read retained NLP envelope protobuf bytes",
                    e);
        }
    }

    private void writeIntentAtomic(Path target, OperationIntent intent) {
        Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
        try (DataOutputStream out = new DataOutputStream(Files.newOutputStream(tmp))) {
            writeUtf8(out, intent.operationKey());
            writeUtf8(out, intent.sourceTextSha256());
            writeUtf8(out, intent.parseArtifactDigestHex());
            writeUtf8(out, intent.processingConfigDigestHex());
            writeUtf8(out, intent.envelopeKey());
        } catch (IOException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to write operation intent record",
                    e);
        }
        moveAtomic(tmp, target);
    }

    private OperationIntent readIntent(Path file) {
        try (DataInputStream in = new DataInputStream(Files.newInputStream(file))) {
            return new OperationIntent(
                    readUtf8(in),
                    readUtf8(in),
                    readUtf8(in),
                    readUtf8(in),
                    readUtf8(in));
        } catch (IOException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to read operation intent record",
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
        if (len < 0 || len > 1_048_576) {
            throw new IOException("corrupt intent string length: " + len);
        }
        byte[] bytes = in.readNBytes(len);
        if (bytes.length != len) {
            throw new IOException("truncated intent record");
        }
        return new String(bytes, StandardCharsets.UTF_8);
    }

    private void writeAtomic(Path target, byte[] bytes) {
        Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
        try {
            Files.write(tmp, bytes);
        } catch (IOException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to write protobuf payload",
                    e);
        }
        moveAtomic(tmp, target);
    }

    private static void moveAtomic(Path tmp, Path target) {
        try {
            Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            try {
                Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
            } catch (IOException ex) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.STORAGE_FAILURE,
                        "failed to move temporary store file into place",
                        ex);
            }
        } catch (IOException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to commit temporary store file",
                    e);
        }
    }
}
