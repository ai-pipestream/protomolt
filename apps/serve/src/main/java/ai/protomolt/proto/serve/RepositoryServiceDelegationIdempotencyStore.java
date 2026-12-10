package ai.protomolt.proto.serve;

import ai.protomolt.proto.delegation.DelegationIdempotencyStore;
import ai.protomolt.proto.delegation.repository.EncryptedRepositoryStateCodec;
import ai.protomolt.proto.delegation.repository.RepositoryStateDocuments;
import ai.protomolt.proto.delegation.repository.RepositoryStateKeyResolver;
import ai.protomolt.proto.delegation.storage.v1.EncryptedRepositoryState;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.GetDocumentResponse;
import ai.protomolt.proto.repo.v2.SaveDocumentResponse;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * Durable repository-service-backed {@link DelegationIdempotencyStore} for {@code protomolt-serve}.
 *
 * <p>Persists the idempotency ledger as an encrypted repository document alongside the delegation
 * transcript using compare-and-set document revisions, so retry keys survive serve restarts and
 * reconcile cleanly across concurrent writers.</p>
 */
final class RepositoryServiceDelegationIdempotencyStore implements DelegationIdempotencyStore {

    static final String CONTENT_TYPE = "application/vnd.protomolt.delegation-idempotency+text";
    private static final String HEADER = "protomolt-delegation-idempotency-v1";
    private static final int FIELD_COUNT = 6;
    private static final int MAX_CAS_RETRIES = 4;

    private final DocumentServiceGrpc.DocumentServiceBlockingStub documents;
    private final String driveName;
    private final String objectKey;
    private final String writeKeyReference;
    private final EncryptedRepositoryStateCodec codec;
    private final Duration rpcTimeout;
    private final ReentrantLock lock = new ReentrantLock();
    private final Map<Key, Entry> entries = new LinkedHashMap<>();
    private long confirmedRevision;

    RepositoryServiceDelegationIdempotencyStore(
            DocumentServiceGrpc.DocumentServiceBlockingStub documents,
            String driveName, String objectKey, String keyReference,
            RepositoryStateKeyResolver keys, Duration rpcTimeout) {
        this.documents = Objects.requireNonNull(documents, "documents");
        this.driveName = requireText(driveName, "driveName");
        this.objectKey = requireText(objectKey, "objectKey");
        this.writeKeyReference = requireText(keyReference, "keyReference");
        this.codec = new EncryptedRepositoryStateCodec(Objects.requireNonNull(keys, "keys"));
        this.rpcTimeout = Objects.requireNonNull(rpcTimeout, "rpcTimeout");
        loadFromRepository();
    }

    static String idempotencyObjectKey(String transcriptObjectKey) {
        return requireText(transcriptObjectKey, "transcriptObjectKey") + ".idempotency";
    }

    @Override
    public Optional<Entry> find(Key key) {
        Objects.requireNonNull(key, "key");
        lock.lock();
        try {
            Entry cached = entries.get(key);
            if (cached != null) {
                return Optional.of(cached);
            }
            loadFromRepository();
            return Optional.ofNullable(entries.get(key));
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void record(Entry entry) {
        Objects.requireNonNull(entry, "entry");
        lock.lock();
        try {
            for (int attempt = 0; attempt < MAX_CAS_RETRIES; attempt++) {
                Entry existing = entries.get(entry.key());
                if (existing != null) {
                    if (!existing.requestSha256().equals(entry.requestSha256())) {
                        throw new IllegalStateException(
                                "idempotency key already used with a different request payload");
                    }
                    return;
                }
                Map<Key, Entry> candidate = new LinkedHashMap<>(entries);
                candidate.put(entry.key(), entry);
                byte[] plaintext = encodeLedger(candidate);
                EncryptedRepositoryState envelope = codec.encrypt(
                        plaintext, CONTENT_TYPE, candidate.size(),
                        writeKeyReference, storageContext());
                var request = RepositoryStateDocuments.save(
                        driveName, objectKey, envelope, confirmedRevision);
                try {
                    SaveDocumentResponse response = callInDetachedContext(
                            () -> callStub().saveDocument(request));
                    confirmedRevision = RepositoryStateDocuments.confirmSaved(
                            request, response, "idempotency ledger");
                    entries.put(entry.key(), entry);
                    return;
                } catch (StatusRuntimeException e) {
                    Status.Code code = e.getStatus().getCode();
                    if (code == Status.Code.ABORTED || code == Status.Code.FAILED_PRECONDITION) {
                        loadFromRepository();
                        continue;
                    }
                    throw e;
                }
            }
            throw new IllegalStateException(
                    "failed to persist delegation idempotency ledger after CAS retries");
        } finally {
            lock.unlock();
        }
    }

    private void loadFromRepository() {
        var request = RepositoryStateDocuments.get(driveName, objectKey);
        GetDocumentResponse response;
        try {
            response = callInDetachedContext(() -> callStub().getDocument(request));
        } catch (StatusRuntimeException e) {
            if (e.getStatus().getCode() == Status.Code.NOT_FOUND) {
                return;
            }
            throw e;
        }
        long revision = RepositoryStateDocuments.confirmLoaded(
                request, response, "idempotency ledger");
        EncryptedRepositoryState envelope = RepositoryStateDocuments.envelopeOf(
                response.getDocument(), "idempotency ledger");
        byte[] plaintext = codec.decrypt(envelope, CONTENT_TYPE, storageContext());
        Map<Key, Entry> loaded = decodeLedger(plaintext);
        entries.clear();
        entries.putAll(loaded);
        confirmedRevision = revision;
    }

    private String storageContext() {
        return driveName + "\n" + objectKey;
    }

    private DocumentServiceGrpc.DocumentServiceBlockingStub callStub() {
        return documents.withMaxInboundMessageSize(16 * 1024 * 1024)
                .withDeadlineAfter(rpcTimeout.toNanos(), TimeUnit.NANOSECONDS);
    }

    private static <T> T callInDetachedContext(Supplier<T> call) {
        Context detached = Context.current().fork();
        Context previous = detached.attach();
        try {
            return call.get();
        } finally {
            detached.detach(previous);
        }
    }

    private static byte[] encodeLedger(Map<Key, Entry> ledger) {
        StringBuilder out = new StringBuilder(HEADER).append('\n');
        for (Entry entry : ledger.values()) {
            out.append(encodeToken(entry.key().operation())).append('\t')
                    .append(encodeToken(entry.key().scope())).append('\t')
                    .append(encodeToken(entry.key().idempotencyKey())).append('\t')
                    .append(entry.requestSha256()).append('\t')
                    .append(encodeToken(entry.responseTypeName())).append('\t')
                    .append(Base64.getEncoder().encodeToString(entry.responseBytes()))
                    .append('\n');
        }
        return out.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static Map<Key, Entry> decodeLedger(byte[] plaintext) {
        String text = new String(plaintext, StandardCharsets.UTF_8);
        Map<Key, Entry> result = new LinkedHashMap<>();
        int lineStart = 0;
        boolean headerChecked = false;
        while (lineStart < text.length()) {
            int lineEnd = text.indexOf('\n', lineStart);
            if (lineEnd < 0) {
                lineEnd = text.length();
            }
            String line = text.substring(lineStart, lineEnd);
            lineStart = lineEnd + 1;
            if (!headerChecked) {
                if (!HEADER.equals(line)) {
                    throw new IllegalStateException("corrupt delegation idempotency ledger header");
                }
                headerChecked = true;
                continue;
            }
            if (line.isEmpty()) {
                continue;
            }
            Entry entry = parseLine(line);
            result.put(entry.key(), entry);
        }
        return result;
    }

    private static Entry parseLine(String line) {
        String[] parts = splitTabs(line);
        if (parts.length != FIELD_COUNT) {
            throw new IllegalStateException("corrupt delegation idempotency ledger entry");
        }
        try {
            Key key = new Key(decodeToken(parts[0]), decodeToken(parts[1]), decodeToken(parts[2]));
            return new Entry(key, parts[3], decodeToken(parts[4]),
                    Base64.getDecoder().decode(parts[5]));
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("corrupt delegation idempotency ledger entry", e);
        }
    }

    private static String[] splitTabs(String line) {
        String[] result = new String[FIELD_COUNT];
        int start = 0;
        for (int i = 0; i < FIELD_COUNT - 1; i++) {
            int tab = line.indexOf('\t', start);
            if (tab < 0) {
                return new String[0];
            }
            result[i] = line.substring(start, tab);
            start = tab + 1;
        }
        if (line.indexOf('\t', start) >= 0) {
            return new String[0];
        }
        result[FIELD_COUNT - 1] = line.substring(start);
        return result;
    }

    private static String encodeToken(String value) {
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static String decodeToken(String encoded) {
        return new String(Base64.getUrlDecoder().decode(encoded), StandardCharsets.UTF_8);
    }

    private static String requireText(String value, String name) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value;
    }
}
