package ai.protomolt.proto.schema.registry.git;

import ai.protomolt.proto.registry.BinaryDescriptorValidator;
import ai.protomolt.proto.registry.CompatibilityModes;
import ai.protomolt.proto.registry.CompatibilityWriteGate;
import ai.protomolt.proto.registry.ConcurrentRegistrationConflictException;
import ai.protomolt.proto.registry.DescriptorRegistrationResult;
import ai.protomolt.proto.registry.DescriptorSetArtifacts;
import ai.protomolt.proto.registry.InvalidSchemaException;
import ai.protomolt.proto.registry.ReferenceNotFoundException;
import ai.protomolt.proto.registry.RegistrationSupport;
import ai.protomolt.proto.registry.RegistryStoreException;
import ai.protomolt.proto.registry.SchemaContents;
import ai.protomolt.proto.registry.SchemaReference;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import ai.protomolt.proto.registry.ScopeNotFoundException;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore.PromotedSubject;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore.ScopeInfo;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore.ScopePromotionRequest;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore.ScopePromotionResult;
import ai.protomolt.proto.registry.StoredSchema;
import com.google.protobuf.ByteString;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.Ref;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/**
 * Package-private branch-per-scope coordinator for {@link GitSchemaRegistryStore}.
 *
 * <p>Stores each scope on an isolated Git reference under {@code refs/heads/scopes/<scope>} and
 * executes multi-subject promotions into {@code HEAD} as a single compare-and-swap commit after
 * validating transitive references, schema compilation, binary descriptor linkage, and target
 * compatibility.</p>
 */
final class RegistryScopes {

    static final String SCOPES_REF_PREFIX = "refs/heads/scopes/";

    private final GitSchemaRegistryStore owner;
    private final ConcurrentMap<String, ScopedGitRegistryStore> views = new ConcurrentHashMap<>();
    private final ConcurrentMap<String, ScopedGitRegistryStore> existingViews =
            new ConcurrentHashMap<>();

    RegistryScopes(GitSchemaRegistryStore owner) {
        this.owner = Objects.requireNonNull(owner, "owner");
    }

    static String scopeRefName(String scope) {
        ScopedSchemaRegistryStore.requireScopeName(scope);
        return SCOPES_REF_PREFIX + scope;
    }

    List<String> scopes() {
        try {
            List<String> names = new ArrayList<>();
            for (Ref ref : owner.repository().getRefDatabase().getRefsByPrefix(SCOPES_REF_PREFIX)) {
                String refName = ref.getName();
                if (!refName.startsWith(SCOPES_REF_PREFIX)) {
                    continue;
                }
                String candidate = refName.substring(SCOPES_REF_PREFIX.length());
                if (isValidScopeSegment(candidate)) {
                    names.add(candidate);
                }
            }
            return names.stream().sorted().toList();
        } catch (IOException e) {
            throw new RegistryStoreException("Failed listing registry scope branches", e);
        }
    }

    Optional<ScopeInfo> scopeInfo(String scope) {
        String refName = scopeRefName(scope);
        try {
            ObjectId tip = RegistryGitObjects.refCommit(owner.repository(), refName);
            if (tip == null) {
                return Optional.empty();
            }
            RegistryIndex loaded = RegistryIndex.load(owner.repository(), owner.json(), tip);
            return Optional.of(new ScopeInfo(scope, tip.getName(), loaded.subjects()));
        } catch (IOException e) {
            throw new RegistryStoreException("Failed reading registry scope '" + scope + "'", e);
        }
    }

    ScopeInfo createScope(String scope) {
        String refName = scopeRefName(scope);
        return owner.locked(() -> {
            ObjectId existing = RegistryGitObjects.refCommit(owner.repository(), refName);
            if (existing != null) {
                RegistryIndex idx = RegistryIndex.load(owner.repository(), owner.json(), existing);
                return new ScopeInfo(scope, existing.getName(), idx.subjects());
            }
            ObjectId mainHead = RegistryGitObjects.headCommit(owner.repository());
            if (mainHead != null) {
                try {
                    RegistryGitObjects.updateRefCas(
                            owner.repository(),
                            new RegistryGitObjects.RefAdvance(
                                    refName,
                                    owner.author(),
                                    "Fork registry scope " + scope,
                                    null,
                                    mainHead));
                } catch (RegistryGitObjects.HeadChangedException e) {
                    throw new ConcurrentRegistrationConflictException(
                            "Registry scope '" + scope + "' was created concurrently", e);
                }
                RegistryIndex idx = RegistryIndex.load(owner.repository(), owner.json(), mainHead);
                return new ScopeInfo(scope, mainHead.getName(), idx.subjects());
            }
            byte[] initialRegistry = RegistryMetadata.registryJson(
                            owner.json(), CompatibilityModes.DEFAULT_GLOBAL, 1)
                    .getBytes(StandardCharsets.UTF_8);
            RegistryGitObjects.CommitSpec spec = new RegistryGitObjects.CommitSpec(
                    refName,
                    null,
                    null,
                    owner.author(),
                    "Initialize registry scope " + scope,
                    false);
            String commitId;
            try {
                commitId = RegistryGitObjects.commitToRef(
                        owner.repository(),
                        spec,
                        Map.of(RegistryLayout.REGISTRY_FILE, Optional.of(initialRegistry)),
                        owner.writeHook());
            } catch (RegistryGitObjects.HeadChangedException e) {
                throw new ConcurrentRegistrationConflictException(
                        "Registry scope '" + scope + "' was created concurrently", e);
            }
            return new ScopeInfo(scope, commitId, List.of());
        });
    }

    boolean deleteScope(String scope) {
        String refName = scopeRefName(scope);
        return owner.locked(() -> {
            ObjectId tip = RegistryGitObjects.refCommit(owner.repository(), refName);
            ScopedGitRegistryStore view = views.remove(scope);
            if (view != null) {
                view.invalidateCache();
            }
            ScopedGitRegistryStore existingView = existingViews.get(scope);
            if (existingView != null) {
                existingView.invalidateCache();
            }
            if (tip == null) {
                return false;
            }
            try {
                return RegistryGitObjects.deleteRefCas(owner.repository(), refName, tip);
            } catch (RegistryGitObjects.HeadChangedException e) {
                throw new ConcurrentRegistrationConflictException(
                        "Registry scope '" + scope + "' moved concurrently during delete", e);
            }
        });
    }

    ScopedGitRegistryStore forScope(String scope) {
        ScopedSchemaRegistryStore.requireScopeName(scope);
        return views.computeIfAbsent(
                scope, name -> new ScopedGitRegistryStore(owner, name, false));
    }

    ScopedGitRegistryStore forExistingScope(String scope) {
        ScopedSchemaRegistryStore.requireScopeName(scope);
        return existingViews.computeIfAbsent(
                scope, name -> new ScopedGitRegistryStore(owner, name, true));
    }

    boolean scopeExists(String scope) {
        ScopedSchemaRegistryStore.requireScopeName(scope);
        try {
            return RegistryGitObjects.refCommit(owner.repository(), scopeRefName(scope)) != null;
        } catch (IOException e) {
            throw new RegistryStoreException("Failed reading registry scope '" + scope + "'", e);
        }
    }

    void invalidateAllScopeCaches() {
        views.values().forEach(ScopedGitRegistryStore::invalidateCache);
        existingViews.values().forEach(ScopedGitRegistryStore::invalidateCache);
    }

    ScopePromotionResult promoteScope(ScopePromotionRequest request) {
        Objects.requireNonNull(request, "request");
        String scope = request.scope();
        String refName = scopeRefName(scope);
        return owner.locked(() -> {
            ObjectId scopeTip = RegistryGitObjects.refCommit(owner.repository(), refName);
            if (scopeTip == null) {
                throw new ScopeNotFoundException(scope);
            }
            verifyExpectedCommit(
                    "Scope '" + scope + "'", request.expectedScopeCommit(), scopeTip.getName());
            ObjectId expectedMainHead = RegistryGitObjects.headCommit(owner.repository());
            String mainSha = expectedMainHead == null ? "" : expectedMainHead.getName();
            verifyExpectedCommit("Target HEAD", request.expectedTargetCommit(), mainSha);

            RegistryIndex scopeIndex =
                    RegistryIndex.load(owner.repository(), owner.json(), scopeTip);
            RegistryIndex mainIndex =
                    RegistryIndex.load(owner.repository(), owner.json(), expectedMainHead);
            List<VersionKey> order = resolvePromotionOrder(scope, scopeIndex, request.subjects());

            PromotionSession session = new PromotionSession(
                    owner, expectedMainHead, scopeTip, mainIndex, scopeIndex);
            for (VersionKey key : order) {
                session.promoteVersion(key.subject(), key.version());
            }
            if (session.stagedChanges().isEmpty()) {
                return new ScopePromotionResult(
                        scope, scopeTip.getName(), mainSha, List.of(), true);
            }
            String newMainCommit = owner.commitMainForPromotion(
                    expectedMainHead,
                    "Promote registry scope " + scope
                            + " (" + session.promoted().size() + " version(s))",
                    session.stagedChanges());
            return new ScopePromotionResult(
                    scope, scopeTip.getName(), newMainCommit, session.promoted(), false);
        });
    }

    private static void verifyExpectedCommit(String label, String expected, String actual) {
        if (!expected.isEmpty() && !expected.equals(actual)) {
            throw new ConcurrentRegistrationConflictException(
                    label + " commit moved concurrently (expected '" + expected
                            + "', actual '" + (actual.isEmpty() ? "unborn" : actual) + "')",
                    null);
        }
    }

    private record VersionKey(String subject, int version) {}

    private static List<VersionKey> resolvePromotionOrder(
            String scope,
            RegistryIndex scopeIndex,
            Set<String> requestedSubjects) {
        Set<String> roots;
        if (requestedSubjects.isEmpty()) {
            roots = new LinkedHashSet<>(scopeIndex.subjects());
        } else {
            roots = new LinkedHashSet<>();
            for (String subject : requestedSubjects) {
                if (scopeIndex.versions(subject).isEmpty()) {
                    throw new IllegalArgumentException(
                            "Subject '" + subject + "' does not exist in scope '" + scope + "'");
                }
                roots.add(subject);
            }
        }
        // Preserve the history of each selected subject. Cross-subject edges depend on
        // an exact version, so an import of an older version need not form a cycle.
        var pending = new ArrayDeque<>(roots);
        Map<VersionKey, Integer> remaining = new LinkedHashMap<>();
        Map<VersionKey, List<VersionKey>> dependents = new HashMap<>();
        while (!pending.isEmpty()) {
            String subject = pending.removeFirst();
            VersionKey previous = null;
            for (int version : scopeIndex.versions(subject)) {
                var key = new VersionKey(subject, version);
                Set<VersionKey> dependencies = new LinkedHashSet<>();
                if (previous != null) {
                    dependencies.add(previous);
                }
                for (SchemaReference ref : scopeIndex.version(subject, version).orElseThrow().references()) {
                    if (scopeIndex.version(ref.subject(), ref.version()).isEmpty()) {
                        throw new ReferenceNotFoundException(ref);
                    }
                    if (roots.add(ref.subject())) {
                        pending.addLast(ref.subject());
                    }
                    dependencies.add(new VersionKey(ref.subject(), ref.version()));
                }
                remaining.put(key, dependencies.size());
                for (VersionKey dependency : dependencies) {
                    dependents.computeIfAbsent(dependency, ignored -> new ArrayList<>()).add(key);
                }
                previous = key;
            }
        }

        var ready = new ArrayDeque<VersionKey>();
        remaining.forEach((key, count) -> {
            if (count == 0) {
                ready.addLast(key);
            }
        });
        List<VersionKey> ordered = new ArrayList<>();
        while (!ready.isEmpty()) {
            var next = ready.removeFirst();
            ordered.add(next);
            remaining.remove(next);
            for (VersionKey child : dependents.getOrDefault(next, List.of())) {
                if (remaining.merge(child, -1, Integer::sum) == 0) {
                    ready.addLast(child);
                }
            }
        }
        if (!remaining.isEmpty()) {
            VersionKey blocked = remaining.keySet().iterator().next();
            throw new InvalidSchemaException(blocked.subject(),
                    "cyclic schema references block promotion of version " + blocked.version());
        }
        return ordered;
    }

    private static boolean isValidScopeSegment(String candidate) {
        try {
            ScopedSchemaRegistryStore.requireScopeName(candidate);
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    /**
     * Stages multi-subject version promotions against a read-through mutable projection of
     * {@code HEAD} before flushing a single atomic Git commit.
     */
    private static final class PromotionSession implements SchemaRegistryStore {

        private final GitSchemaRegistryStore owner;
        private final ObjectId expectedMainHead;
        private final ObjectId scopeTip;
        private final RegistryIndex scopeIndex;
        private final SchemaRegistryStore.WriteGate effectiveGate;
        private final String globalMode;
        private final Map<String, List<StoredSchema>> histories = new TreeMap<>();
        private final Map<Integer, StoredSchema> schemasByGlobalId = new HashMap<>();
        private final Map<String, String> subjectModes = new HashMap<>();
        private final Map<VersionKey, RegistryMetadata.BinaryArtifactRef> binaryRefs =
                new HashMap<>();
        private final Map<String, ByteString> descriptors = new HashMap<>();
        private final Map<VersionKey, Integer> mappedVersions = new HashMap<>();
        private final Map<String, Optional<byte[]>> stagedChanges = new TreeMap<>();
        private final List<PromotedSubject> promoted = new ArrayList<>();
        private int nextGlobalId;

        PromotionSession(
                GitSchemaRegistryStore owner,
                ObjectId expectedMainHead,
                ObjectId scopeTip,
                RegistryIndex mainIndex,
                RegistryIndex scopeIndex) {
            this.owner = owner;
            this.expectedMainHead = expectedMainHead;
            this.scopeTip = scopeTip;
            this.scopeIndex = scopeIndex;
            this.effectiveGate = owner.writeGate() != null
                    ? owner.writeGate()
                    : new CompatibilityWriteGate();
            this.globalMode = mainIndex.globalMode();
            this.nextGlobalId = mainIndex.nextGlobalId();
            seedFromMain(mainIndex);
        }

        private void seedFromMain(RegistryIndex mainIndex) {
            for (String subject : mainIndex.subjects()) {
                List<StoredSchema> list = new ArrayList<>();
                for (int v : mainIndex.versions(subject)) {
                    StoredSchema mainSchema = mainIndex.version(subject, v).orElseThrow();
                    list.add(mainSchema);
                    schemasByGlobalId.put(mainSchema.globalId(), mainSchema);
                    mainIndex.binaryArtifactRef(subject, v)
                            .ifPresent(ref -> binaryRefs.put(new VersionKey(subject, v), ref));
                }
                histories.put(subject, list);
                mainIndex.compatibilityMode(subject)
                        .ifPresent(mode -> subjectModes.put(subject, mode));
            }
        }

        Map<String, Optional<byte[]>> stagedChanges() {
            return stagedChanges;
        }

        List<PromotedSubject> promoted() {
            return List.copyOf(promoted);
        }

        void promoteVersion(String subject, int scopeVersion) throws IOException {
            var binaryRef = scopeIndex.binaryArtifactRef(subject, scopeVersion);
            if (binaryRef.isPresent()) {
                promoteBinaryVersion(subject, scopeVersion, binaryRef.get());
            } else {
                promoteTextVersion(subject, scopeVersion, scopeIndex.version(subject, scopeVersion).orElseThrow());
            }
        }

        private void promoteBinaryVersion(
                String subject,
                int scopeVersion,
                RegistryMetadata.BinaryArtifactRef ref) throws IOException {
            ByteString rawBytes = loadDescriptorFromCommit(scopeTip, ref.descriptorSha256());
            BinaryDescriptorValidator.ValidatedDescriptorSet validated =
                    BinaryDescriptorValidator.validate(subject, rawBytes, ref.entryFile());
            Optional<StoredSchema> existing =
                    findExistingBinary(subject, ref.descriptorSha256(), ref.entryFile());
            if (existing.isPresent()) {
                mappedVersions.put(
                        new VersionKey(subject, scopeVersion), existing.get().version());
                return;
            }
            List<StoredSchema> history = List.copyOf(
                    histories.getOrDefault(subject, List.of()));
            RegistrationSupport.enforceDescriptorWriteGate(
                    effectiveGate, this, subject, history, validated);

            int targetVersion = history.size() + 1;
            int globalId = nextGlobalId++;
            StoredSchema stored = new StoredSchema(
                    subject,
                    targetVersion,
                    globalId,
                    validated.entrySchemaText(),
                    List.of(),
                    ref.descriptorSha256());
            histories.computeIfAbsent(subject, ignored -> new ArrayList<>()).add(stored);
            schemasByGlobalId.put(globalId, stored);
            binaryRefs.put(new VersionKey(subject, targetVersion), ref);
            descriptors.putIfAbsent(ref.descriptorSha256(), rawBytes);
            stageDescriptorIfAbsentOnMain(ref.descriptorSha256(), rawBytes);
            stageSubjectVersion(subject, stored, ref);
            mappedVersions.put(new VersionKey(subject, scopeVersion), targetVersion);
            promoted.add(new PromotedSubject(subject, scopeVersion, targetVersion, globalId, true));
        }

        private void promoteTextVersion(
                String subject,
                int scopeVersion,
                StoredSchema sourceSchema) {
            List<SchemaReference> remapped = remapReferences(sourceSchema.references());
            RegistrationSupport.verifyReferences(this, remapped);
            Optional<StoredSchema> existing =
                    findByContent(subject, sourceSchema.schemaText(), remapped);
            if (existing.isPresent()) {
                mappedVersions.put(
                        new VersionKey(subject, scopeVersion), existing.get().version());
                return;
            }
            List<StoredSchema> history = List.copyOf(
                    histories.getOrDefault(subject, List.of()));
            RegistrationSupport.enforceWriteGate(
                    effectiveGate, this, subject, history, sourceSchema.schemaText(), remapped);
            RegistrationSupport.compileCandidate(
                    this, subject, sourceSchema.schemaText(), remapped);

            int targetVersion = history.size() + 1;
            int globalId = nextGlobalId++;
            StoredSchema stored = new StoredSchema(
                    subject,
                    targetVersion,
                    globalId,
                    sourceSchema.schemaText(),
                    remapped,
                    SchemaContents.contentHash(sourceSchema.schemaText(), remapped));
            histories.computeIfAbsent(subject, ignored -> new ArrayList<>()).add(stored);
            schemasByGlobalId.put(globalId, stored);
            stageSubjectVersion(subject, stored, null);
            mappedVersions.put(new VersionKey(subject, scopeVersion), targetVersion);
            promoted.add(
                    new PromotedSubject(subject, scopeVersion, targetVersion, globalId, false));
        }

        private List<SchemaReference> remapReferences(List<SchemaReference> sourceRefs) {
            if (sourceRefs.isEmpty()) {
                return List.of();
            }
            List<SchemaReference> out = new ArrayList<>(sourceRefs.size());
            for (SchemaReference ref : sourceRefs) {
                Integer targetVer = mappedVersions.get(new VersionKey(ref.subject(), ref.version()));
                if (targetVer == null) {
                    throw new ReferenceNotFoundException(ref);
                }
                out.add(new SchemaReference(ref.name(), ref.subject(), targetVer));
            }
            return List.copyOf(out);
        }

        private Optional<StoredSchema> findExistingBinary(
                String subject,
                String sha256,
                String entryFile) {
            for (StoredSchema stored : histories.getOrDefault(subject, List.of())) {
                RegistryMetadata.BinaryArtifactRef ref =
                        binaryRefs.get(new VersionKey(subject, stored.version()));
                if (ref != null
                        && ref.descriptorSha256().equals(sha256)
                        && ref.entryFile().equals(entryFile)) {
                    return Optional.of(stored);
                }
            }
            return Optional.empty();
        }

        private ByteString loadDescriptorFromCommit(ObjectId commit, String sha256)
                throws IOException {
            ByteString cachedBytes = descriptors.get(sha256);
            if (cachedBytes != null) {
                return cachedBytes;
            }
            String relPath = owner.layout().descriptorRelPath(sha256);
            byte[] raw = RegistryGitObjects.blob(
                    owner.repository(), commit, relPath, DescriptorSetArtifacts.MAX_BYTES);
            if (raw == null) {
                throw new RegistryStoreException(
                        "Missing committed descriptor blob for fingerprint " + sha256);
            }
            ByteString validated = ByteString.copyFrom(raw);
            DescriptorSetArtifacts.validate(sha256, validated);
            descriptors.put(sha256, validated);
            return validated;
        }

        private void stageDescriptorIfAbsentOnMain(String sha256, ByteString bytes)
                throws IOException {
            String relPath = owner.layout().descriptorRelPath(sha256);
            if (stagedChanges.containsKey(relPath)) {
                return;
            }
            byte[] onMain = RegistryGitObjects.blob(
                    owner.repository(),
                    expectedMainHead,
                    relPath,
                    DescriptorSetArtifacts.MAX_BYTES);
            if (onMain == null) {
                stagedChanges.put(relPath, Optional.of(bytes.toByteArray()));
            }
        }

        private void stageSubjectVersion(
                String subject,
                StoredSchema stored,
                RegistryMetadata.BinaryArtifactRef binaryRef) {
            String dir = owner.layout().subjectDir(subject);
            stagedChanges.put(
                    dir + "/v" + stored.version() + ".proto",
                    Optional.of(stored.schemaText().getBytes(StandardCharsets.UTF_8)));
            stagedChanges.put(
                    dir + "/v" + stored.version() + ".json",
                    Optional.of(RegistryMetadata.metadataJson(owner.json(), stored, binaryRef)
                            .getBytes(StandardCharsets.UTF_8)));
            stagedChanges.put(
                    RegistryLayout.REGISTRY_FILE,
                    Optional.of(RegistryMetadata.registryJson(
                                    owner.json(), globalMode, nextGlobalId)
                            .getBytes(StandardCharsets.UTF_8)));
        }

        @Override
        public List<String> subjects() {
            return histories.entrySet().stream()
                    .filter(e -> !e.getValue().isEmpty())
                    .map(Map.Entry::getKey)
                    .toList();
        }

        @Override
        public List<Integer> versions(String subject) {
            return histories.getOrDefault(subject, List.of()).stream()
                    .map(StoredSchema::version)
                    .toList();
        }

        @Override
        public Optional<StoredSchema> version(String subject, int version) {
            List<StoredSchema> list = histories.get(subject);
            if (list == null || version < 1 || version > list.size()) {
                return Optional.empty();
            }
            return Optional.of(list.get(version - 1));
        }

        @Override
        public Optional<StoredSchema> latest(String subject) {
            List<StoredSchema> list = histories.get(subject);
            return list == null || list.isEmpty()
                    ? Optional.empty()
                    : Optional.of(list.getLast());
        }

        @Override
        public Optional<StoredSchema> byGlobalId(int globalId) {
            return Optional.ofNullable(schemasByGlobalId.get(globalId));
        }

        @Override
        public boolean supportsDescriptorSets() {
            return true;
        }

        @Override
        public Optional<ByteString> descriptorSet(String fingerprint) {
            ByteString mem = descriptors.get(fingerprint);
            if (mem != null) {
                return Optional.of(mem);
            }
            try {
                if (expectedMainHead == null) {
                    return Optional.empty();
                }
                byte[] raw = RegistryGitObjects.blob(
                        owner.repository(),
                        expectedMainHead,
                        owner.layout().descriptorRelPath(fingerprint),
                        DescriptorSetArtifacts.MAX_BYTES);
                if (raw == null) {
                    return Optional.empty();
                }
                ByteString bytes = ByteString.copyFrom(raw);
                DescriptorSetArtifacts.validate(fingerprint, bytes);
                return Optional.of(bytes);
            } catch (IOException e) {
                throw new RegistryStoreException("Failed reading descriptor " + fingerprint, e);
            }
        }

        @Override
        public Optional<DescriptorRegistrationResult.Artifact> versionDescriptorArtifact(
                String subject,
                int version) {
            RegistryMetadata.BinaryArtifactRef ref =
                    binaryRefs.get(new VersionKey(subject, version));
            if (ref == null) {
                return Optional.empty();
            }
            return descriptorSet(ref.descriptorSha256())
                    .map(bytes -> new DescriptorRegistrationResult.Artifact(
                            ref.entryFile(),
                            ref.descriptorSha256(),
                            ref.canonicalFingerprint(),
                            bytes));
        }

        @Override
        public Optional<StoredSchema> findByContent(
                String subject,
                String schemaText,
                List<SchemaReference> references) {
            List<SchemaReference> refs = references == null ? List.of() : List.copyOf(references);
            return histories.getOrDefault(subject, List.of()).stream()
                    .filter(stored -> SchemaContents.sameContent(stored, schemaText, refs))
                    .findFirst();
        }

        @Override
        public StoredSchema register(
                String subject,
                String schemaText,
                List<SchemaReference> references) {
            throw new UnsupportedOperationException("PromotionSession is a staging view");
        }

        @Override
        public Optional<String> compatibilityMode(String subject) {
            return Optional.ofNullable(subjectModes.get(subject));
        }

        @Override
        public void setCompatibilityMode(String subject, String mode) {
            throw new UnsupportedOperationException("PromotionSession is a staging view");
        }

        @Override
        public String globalCompatibilityMode() {
            return globalMode;
        }

        @Override
        public void setGlobalCompatibilityMode(String mode) {
            throw new UnsupportedOperationException("PromotionSession is a staging view");
        }

        @Override
        public void close() {
        }
    }
}
