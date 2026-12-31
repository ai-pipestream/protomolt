package ai.protomolt.proto.registry;

import com.google.protobuf.ByteString;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Heap-only {@link SchemaRegistryStore} for tests and embedding. Runs the same registration
 * pipeline as the git store (reference verification, write gate, compile verification); state
 * is guarded by a single {@link ReentrantLock}.
 */
public final class InMemorySchemaRegistryStore implements SchemaRegistryStore {

    private final ReentrantLock lock = new ReentrantLock();
    private final Map<String, Subject> subjects = new TreeMap<>();
    private final Map<Integer, StoredSchema> byGlobalId = new HashMap<>();
    private final Map<String, ByteString> descriptorSets = new HashMap<>();
    private final Map<String, OperationRecord> operations = new HashMap<>();
    private final WriteGate writeGate;
    private String globalMode = CompatibilityModes.DEFAULT_GLOBAL;
    private int nextGlobalId = 1;

    private static final class Subject {
        final List<StoredSchema> versions = new ArrayList<>();
        final Map<Integer, ArtifactMeta> artifacts = new HashMap<>();
        String mode;
    }

    private record ArtifactMeta(
            String entryFile,
            String descriptorSha256,
            String canonicalFingerprint) {
    }

    private record OperationRecord(
            String operationId,
            String subject,
            String entryFile,
            String descriptorSha256,
            int version) {
    }

    public InMemorySchemaRegistryStore() {
        this(null);
    }

    /** Creates a store enforcing compatibility through the given gate. */
    public InMemorySchemaRegistryStore(WriteGate writeGate) {
        this.writeGate = writeGate;
    }

    @Override
    public List<String> subjects() {
        lock.lock();
        try {
            return subjects.entrySet().stream()
                    .filter(entry -> !entry.getValue().versions.isEmpty())
                    .map(Map.Entry::getKey)
                    .toList();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public List<Integer> versions(String subject) {
        lock.lock();
        try {
            Subject state = subjects.get(subject);
            if (state == null) {
                return List.of();
            }
            return state.versions.stream().map(StoredSchema::version).toList();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Optional<StoredSchema> version(String subject, int version) {
        lock.lock();
        try {
            Subject state = subjects.get(subject);
            if (state == null || version < 1 || version > state.versions.size()) {
                return Optional.empty();
            }
            return Optional.of(state.versions.get(version - 1));
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Optional<StoredSchema> latest(String subject) {
        lock.lock();
        try {
            Subject state = subjects.get(subject);
            if (state == null || state.versions.isEmpty()) {
                return Optional.empty();
            }
            return Optional.of(state.versions.getLast());
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Optional<StoredSchema> byGlobalId(int globalId) {
        lock.lock();
        try {
            return Optional.ofNullable(byGlobalId.get(globalId));
        } finally {
            lock.unlock();
        }
    }

    @Override
    public boolean supportsDescriptorSets() {
        return true;
    }

    @Override
    public Optional<ByteString> descriptorSet(String fingerprint) {
        DescriptorSetArtifacts.requireFingerprint(fingerprint);
        lock.lock();
        try {
            return Optional.ofNullable(descriptorSets.get(fingerprint));
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void putDescriptorSet(String fingerprint, ByteString descriptorSet) {
        DescriptorSetArtifacts.validate(fingerprint, descriptorSet);
        lock.lock();
        try {
            descriptorSets.putIfAbsent(fingerprint, descriptorSet);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Optional<DescriptorRegistrationResult.Artifact> versionDescriptorArtifact(
            String subject,
            int version) {
        lock.lock();
        try {
            Subject state = subjects.get(subject);
            if (state == null) {
                return Optional.empty();
            }
            ArtifactMeta meta = state.artifacts.get(version);
            if (meta == null) {
                return Optional.empty();
            }
            ByteString bytes = descriptorSets.get(meta.descriptorSha256());
            if (bytes == null) {
                throw new RegistryStoreException(
                        "Subject '" + subject + "' version " + version
                                + " records binary descriptor " + meta.descriptorSha256()
                                + ", but its bytes are missing");
            }
            return Optional.of(new DescriptorRegistrationResult.Artifact(
                    meta.entryFile(),
                    meta.descriptorSha256(),
                    meta.canonicalFingerprint(),
                    bytes));
        } finally {
            lock.unlock();
        }
    }

    @Override
    public DescriptorRegistrationResult registerDescriptorSet(DescriptorRegistrationRequest request)
            throws RegistryStoreException {
        Objects.requireNonNull(request, "request");
        lock.lock();
        try {
            if (!request.operationId().isEmpty()) {
                OperationRecord existingOp = operations.get(request.operationId());
                if (existingOp != null) {
                    return verifyAndReplayOperation(request, existingOp);
                }
            }
            BinaryDescriptorValidator.ValidatedDescriptorSet validated =
                    BinaryDescriptorValidator.validate(
                            request.subject(), request.descriptorSet(), request.entryFile());
            DescriptorRegistrationResult.Artifact artifact = validated.artifact();

            StoredSchema matched = findByBinaryArtifact(request.subject(), artifact);
            if (matched != null) {
                recordOperationIfPresent(request.operationId(), request.subject(), artifact, matched);
                return new DescriptorRegistrationResult(
                        matched, artifact, request.operationId(), true);
            }

            List<StoredSchema> history = RegistrationSupport.history(this, request.subject());
            RegistrationSupport.enforceDescriptorWriteGate(
                    writeGate, this, request.subject(), history, validated);

            var score = RegistrationSupport.scoreBinary(this, request.subject(), validated);
            Subject state = subjects.computeIfAbsent(request.subject(), name -> new Subject());
            int version = state.versions.size() + 1;
            StoredSchema stored = new StoredSchema(
                    request.subject(),
                    version,
                    nextGlobalId++,
                    validated.entrySchemaText(),
                    List.of(),
                    artifact.descriptorSha256(), Optional.of(score));
            descriptorSets.putIfAbsent(artifact.descriptorSha256(), artifact.descriptorSet());
            state.versions.add(stored);
            state.artifacts.put(
                    version,
                    new ArtifactMeta(
                            artifact.entryFile(),
                            artifact.descriptorSha256(),
                            artifact.canonicalFingerprint()));
            byGlobalId.put(stored.globalId(), stored);
            recordOperationIfPresent(request.operationId(), request.subject(), artifact, stored);
            return new DescriptorRegistrationResult(
                    stored, artifact, request.operationId(), false);
        } finally {
            lock.unlock();
        }
    }

    private DescriptorRegistrationResult verifyAndReplayOperation(
            DescriptorRegistrationRequest request,
            OperationRecord existingOp) {
        if (!existingOp.subject().equals(request.subject())) {
            throw new OperationConflictException(
                    existingOp.operationId(),
                    existingOp.subject(),
                    existingOp.descriptorSha256(),
                    "target subject '" + request.subject()
                            + "' differs from '" + existingOp.subject() + "'");
        }
        String candidateSha = DescriptorSetArtifacts.sha256(request.descriptorSet());
        if (!existingOp.descriptorSha256().equals(candidateSha)) {
            throw new OperationConflictException(
                    existingOp.operationId(),
                    existingOp.subject(),
                    existingOp.descriptorSha256(),
                    "descriptor payload sha256 '" + candidateSha
                            + "' differs from recorded payload");
        }
        // The bytes match, so an omitted entry file resolves as it would for a first registration.
        String entryFile = request.entryFile().isEmpty()
                ? BinaryDescriptorValidator.resolveEntryFile(
                        request.subject(), request.descriptorSet(), "")
                : request.entryFile();
        if (!existingOp.entryFile().equals(entryFile)) {
            throw new OperationConflictException(
                    existingOp.operationId(),
                    existingOp.subject(),
                    existingOp.descriptorSha256(),
                    "entryFile '" + entryFile
                            + "' differs from '" + existingOp.entryFile() + "'");
        }
        StoredSchema stored = version(existingOp.subject(), existingOp.version())
                .orElseThrow(() -> new RegistryStoreException(
                        "Recorded operation references missing version " + existingOp.version()));
        DescriptorRegistrationResult.Artifact artifact =
                versionDescriptorArtifact(existingOp.subject(), existingOp.version())
                        .orElseThrow(() -> new RegistryStoreException(
                                "Recorded operation references missing binary artifact"));
        return new DescriptorRegistrationResult(stored, artifact, existingOp.operationId(), true);
    }

    private StoredSchema findByBinaryArtifact(
            String subject,
            DescriptorRegistrationResult.Artifact candidate) {
        Subject state = subjects.get(subject);
        if (state == null) {
            return null;
        }
        for (StoredSchema stored : state.versions) {
            ArtifactMeta meta = state.artifacts.get(stored.version());
            if (meta != null
                    && meta.descriptorSha256().equals(candidate.descriptorSha256())
                    && meta.entryFile().equals(candidate.entryFile())) {
                return stored;
            }
        }
        return null;
    }

    private void recordOperationIfPresent(
            String operationId,
            String subject,
            DescriptorRegistrationResult.Artifact artifact,
            StoredSchema stored) {
        if (!operationId.isEmpty()) {
            operations.put(
                    operationId,
                    new OperationRecord(
                            operationId,
                            subject,
                            artifact.entryFile(),
                            artifact.descriptorSha256(),
                            stored.version()));
        }
    }

    @Override
    public Optional<StoredSchema> findByContent(String subject, String schemaText,
                                                List<SchemaReference> references) {
        List<SchemaReference> refs = references == null ? List.of() : List.copyOf(references);
        lock.lock();
        try {
            Subject state = subjects.get(subject);
            if (state == null) {
                return Optional.empty();
            }
            return state.versions.stream()
                    .filter(stored -> SchemaContents.sameContent(stored, schemaText, refs))
                    .findFirst();
        } finally {
            lock.unlock();
        }
    }

    @Override
    public StoredSchema register(String subject, String schemaText, List<SchemaReference> references)
            throws RegistryStoreException {
        RegistrationSupport.requireSubject(subject);
        List<SchemaReference> refs = references == null ? List.of() : List.copyOf(references);
        lock.lock();
        try {
            RegistrationSupport.verifyReferences(this, refs);
            Optional<StoredSchema> existing = findByContent(subject, schemaText, refs);
            if (existing.isPresent()) {
                return existing.get();
            }
            List<StoredSchema> history = RegistrationSupport.history(this, subject);
            RegistrationSupport.enforceWriteGate(writeGate, this, subject, history, schemaText, refs);
            var score = RegistrationSupport.compileCandidate(this, subject, schemaText, refs);

            Subject state = subjects.computeIfAbsent(subject, name -> new Subject());
            StoredSchema stored = new StoredSchema(subject, state.versions.size() + 1, nextGlobalId++,
                    schemaText, refs, SchemaContents.contentHash(schemaText, refs), Optional.of(score));
            state.versions.add(stored);
            byGlobalId.put(stored.globalId(), stored);
            return stored;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Optional<String> compatibilityMode(String subject) {
        lock.lock();
        try {
            Subject state = subjects.get(subject);
            return state == null ? Optional.empty() : Optional.ofNullable(state.mode);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void setCompatibilityMode(String subject, String mode) {
        RegistrationSupport.requireSubject(subject);
        CompatibilityModes.requireValid(mode);
        lock.lock();
        try {
            subjects.computeIfAbsent(subject, name -> new Subject()).mode = mode;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public String globalCompatibilityMode() {
        lock.lock();
        try {
            return globalMode;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void setGlobalCompatibilityMode(String mode) {
        CompatibilityModes.requireValid(mode);
        lock.lock();
        try {
            globalMode = mode;
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void close() {
        // nothing to release
    }
}
