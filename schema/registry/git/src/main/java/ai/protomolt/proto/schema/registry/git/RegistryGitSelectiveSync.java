package ai.protomolt.proto.schema.registry.git;

import ai.protomolt.proto.grpc.policy.OutboundJGitTransport;
import ai.protomolt.proto.registry.BinaryDescriptorValidator;
import ai.protomolt.proto.registry.DescriptorRegistrationRequest;
import ai.protomolt.proto.registry.DescriptorRegistrationResult;
import ai.protomolt.proto.registry.DescriptorSetArtifacts;
import ai.protomolt.proto.registry.FederationPeer;
import ai.protomolt.proto.registry.InvalidSchemaException;
import ai.protomolt.proto.registry.RegistrationSupport;
import ai.protomolt.proto.registry.RegistryStoreException;
import ai.protomolt.proto.registry.SchemaContents;
import ai.protomolt.proto.registry.SchemaReference;
import ai.protomolt.proto.registry.SchemaVersionView;
import ai.protomolt.proto.registry.SelectiveRegistryFederation;
import ai.protomolt.proto.registry.StoreFederationPeer;
import ai.protomolt.proto.registry.StoredSchema;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Repository;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Package-private bidirectional subject-selective Git-to-Git pull and push implementation for
 * {@link RegistryFederation}.
 *
 * <p>Reads and constructs Git trees directly from JGit object storage and routes every fetch and
 * push operation through {@link OutboundJGitTransport} so {@code OutboundChannelPolicy} is enforced
 * on both directions while unselected subjects, workflows, and configuration documents remain
 * untouched.</p>
 */
final class RegistryGitSelectiveSync {

    private static final PersonIdent FEDERATION_AUTHOR =
            new PersonIdent("protomolt-federation", "federation@localhost");

    private RegistryGitSelectiveSync() {
    }

    static SelectiveRegistryFederation.SyncReport pullSelected(
            RegistryGitRemote remote,
            SelectiveRegistryFederation.Options options) {
        Objects.requireNonNull(remote, "remote");
        Objects.requireNonNull(options, "options");

        String remoteName = remote.name();
        GitSchemaRegistryStore localStore = remote.store();
        Repository repository = localStore.git().getRepository();
        RegistryRemoteBranches.Tip remoteTip = remote.fetch().toRead(repository);
        ObjectMapper json = new ObjectMapper();
        RegistryLayout layout = new RegistryLayout(Path.of("/remote-" + remoteName));

        RegistryIndex remoteIndex;
        try {
            remoteIndex = RegistryIndex.load(repository, json, remoteTip.commitId());
        } catch (IOException e) {
            throw new RegistryStoreException(
                    "Failed loading fetched tree of remote '" + remoteName + "'", e);
        }

        FederationPeer remotePeer = new RemoteCommitReadPeer(
                "git-remote:" + remoteName,
                new RemoteSnapshot(repository, remoteTip.commitId(), layout, remoteIndex));
        FederationPeer localPeer = StoreFederationPeer.of(localStore, "git:local");
        return SelectiveRegistryFederation.mirror(remotePeer, localPeer, options);
    }

    static SelectiveRegistryFederation.SyncReport pushSelected(
            RegistryGitRemote remote,
            SelectiveRegistryFederation.Options options) {
        Objects.requireNonNull(remote, "remote");
        Objects.requireNonNull(options, "options");

        String remoteName = remote.name();
        GitSchemaRegistryStore localStore = remote.store();
        Repository repository = localStore.git().getRepository();
        RegistryRemoteBranches branches = remote.fetchToExtend();
        ObjectId base = branches.isEmpty() ? null : branches.toExtend(repository).commitId();
        ObjectMapper json = new ObjectMapper();
        RegistryLayout layout = new RegistryLayout(Path.of("/remote-" + remoteName));

        RegistryIndex baseIndex;
        try {
            baseIndex = RegistryIndex.load(repository, json, base);
        } catch (IOException e) {
            throw new RegistryStoreException(
                    "Failed loading remote base tree for push to '" + remoteName + "'", e);
        }

        RemoteStagingPeer stagingPeer = new RemoteStagingPeer(
                "git-remote:" + remoteName,
                new RemoteSnapshot(repository, base, layout, baseIndex),
                json);
        FederationPeer localPeer = StoreFederationPeer.of(localStore, "git:local");
        SelectiveRegistryFederation.SyncReport report =
                SelectiveRegistryFederation.mirror(localPeer, stagingPeer, options);

        if (stagingPeer.stagedChanges().isEmpty()) {
            return report;
        }

        ObjectId newCommit;
        try {
            newCommit = RegistryGitObjects.buildDetachedCommit(
                    repository,
                    base,
                    FEDERATION_AUTHOR,
                    "Federate selected subjects to " + remoteName,
                    stagingPeer.stagedChanges());
        } catch (IOException e) {
            throw new RegistryStoreException(
                    "Failed building selective push commit for remote '" + remoteName + "'", e);
        }

        if (branches.isEmpty()) {
            remote.pushFirst(newCommit);
        } else {
            remote.push(branches.head(), base, newCommit);
        }
        return report;
    }

    private record RemoteSnapshot(
            Repository repository,
            ObjectId commitId,
            RegistryLayout layout,
            RegistryIndex index) {
    }

    private static Optional<ByteString> readCommitDescriptorBlob(
            Repository repository,
            ObjectId commit,
            RegistryLayout layout,
            String fingerprint) {
        if (commit == null) {
            return Optional.empty();
        }
        String relPath = layout.descriptorRelPath(fingerprint);
        try {
            byte[] raw = RegistryGitObjects.blob(
                    repository, commit, relPath, DescriptorSetArtifacts.MAX_BYTES);
            if (raw == null) {
                return Optional.empty();
            }
            ByteString bytes = ByteString.copyFrom(raw);
            DescriptorSetArtifacts.validate(fingerprint, bytes);
            return Optional.of(bytes);
        } catch (IOException e) {
            throw new RegistryStoreException(
                    "Failed reading descriptor blob " + fingerprint + " from remote tree", e);
        }
    }

    /** Read-only {@link FederationPeer} over a fetched remote Git commit tree. */
    private static final class RemoteCommitReadPeer implements FederationPeer {
        private final String target;
        private final RemoteSnapshot snapshot;

        RemoteCommitReadPeer(String target, RemoteSnapshot snapshot) {
            this.target = target;
            this.snapshot = snapshot;
        }

        @Override
        public String target() {
            return target;
        }

        @Override
        public List<String> subjects() {
            return snapshot.index().subjects();
        }

        @Override
        public List<FederatedVersion> history(String subject) {
            RegistrationSupport.requireSubject(subject);
            RegistryIndex index = snapshot.index();
            List<Integer> versions = index.versions(subject);
            if (versions.isEmpty()) {
                return List.of();
            }
            List<FederatedVersion> out = new ArrayList<>(versions.size());
            for (int v : versions) {
                StoredSchema stored = index.version(subject, v).orElseThrow();
                List<FederatedReference> refs = stored.references().stream()
                        .map(r -> new FederatedReference(
                                r.name(), r.subject(), Integer.toString(r.version())))
                        .toList();
                DescriptorRegistrationResult.Artifact binary = index.binaryArtifactRef(subject, v)
                        .map(ref -> ref.artifact(subject, v, readCommitDescriptorBlob(
                                snapshot.repository(),
                                snapshot.commitId(),
                                snapshot.layout(),
                                ref.descriptorSha256())))
                        .orElse(null);
                out.add(new FederatedVersion(
                        subject, Integer.toString(v), stored.schemaText(), refs, binary));
            }
            return List.copyOf(out);
        }

        @Override
        public Optional<String> compatibilityMode(String subject) {
            RegistryIndex index = snapshot.index();
            return Optional.of(index.compatibilityMode(subject).orElseGet(index::globalMode));
        }

        @Override
        public RegisteredVersion registerTextVersion(
                String subject,
                String schemaText,
                List<FederatedReference> references) {
            throw new UnsupportedOperationException("RemoteCommitReadPeer is read-only");
        }
    }

    /**
     * Staging {@link FederationPeer} seeded from a remote Git commit's {@link RegistryIndex} that
     * accumulates path-level Git tree changes for selected subjects without disturbing any
     * unselected paths on the remote tree.
     */
    private static final class RemoteStagingPeer implements FederationPeer, SchemaVersionView {
        private final Map<String, TreeMap<Integer, StoredSchema>> stagedVersions = new HashMap<>();
        private final String target;
        private final RemoteSnapshot snapshot;
        private final ObjectMapper json;
        private final Map<String, List<FederatedVersion>> workingHistories = new TreeMap<>();
        private final Map<String, ByteString> stagedDescriptors = new HashMap<>();
        private final Map<String, RegistryMetadata.CommittedOperation> stagedOperations =
                new HashMap<>();
        private final Map<String, Optional<byte[]>> stagedChanges = new TreeMap<>();
        private int nextGlobalId;

        RemoteStagingPeer(String target, RemoteSnapshot snapshot, ObjectMapper json) {
            this.target = target;
            this.snapshot = snapshot;
            this.json = json;
            this.nextGlobalId = snapshot.index().nextGlobalId();
        }

        Map<String, Optional<byte[]>> stagedChanges() {
            return stagedChanges;
        }

        @Override
        public String target() {
            return target;
        }

        @Override
        public boolean supportsBinaryDescriptorSets() {
            return true;
        }

        @Override
        public List<String> subjects() {
            TreeMap<String, Boolean> all = new TreeMap<>();
            snapshot.index().subjects().forEach(s -> all.put(s, Boolean.TRUE));
            workingHistories.keySet().forEach(s -> all.put(s, Boolean.TRUE));
            return List.copyOf(all.keySet());
        }

        @Override
        public Optional<StoredSchema> version(String subject, int version) {
            var staged = stagedVersions.get(subject);
            if (staged != null && staged.containsKey(version)) {
                return Optional.of(staged.get(version));
            }
            return snapshot.index().version(subject, version);
        }

        @Override
        public Optional<StoredSchema> latest(String subject) {
            var staged = stagedVersions.get(subject);
            return staged == null ? snapshot.index().latest(subject)
                    : Optional.of(staged.lastEntry().getValue());
        }

        @Override
        public List<FederatedVersion> history(String subject) {
            RegistrationSupport.requireSubject(subject);
            List<FederatedVersion> staged = workingHistories.get(subject);
            if (staged != null) {
                return List.copyOf(staged);
            }
            List<FederatedVersion> loaded =
                    new RemoteCommitReadPeer(target, snapshot).history(subject);
            workingHistories.put(subject, new ArrayList<>(loaded));
            return loaded;
        }

        @Override
        public Optional<String> compatibilityMode(String subject) {
            RegistryIndex baseIndex = snapshot.index();
            return Optional.of(
                    baseIndex.compatibilityMode(subject).orElseGet(baseIndex::globalMode));
        }

        @Override
        public RegisteredVersion registerTextVersion(
                String subject,
                String schemaText,
                List<FederatedReference> references) {
            List<FederatedVersion> current = ensureHistory(subject);
            for (FederatedVersion v : current) {
                if (v.schemaText().equals(schemaText) && v.references().equals(references)) {
                    return new RegisteredVersion(v.versionLabel(), false);
                }
            }
            List<SchemaReference> schemaRefs = parseSchemaReferences(subject, references);
            var score = RegistrationSupport.compileCandidate(this, subject, schemaText, schemaRefs);
            int versionNum = current.size() + 1;
            int globalId = nextGlobalId++;
            StoredSchema stored = new StoredSchema(
                    subject,
                    versionNum,
                    globalId,
                    schemaText,
                    schemaRefs,
                    SchemaContents.contentHash(schemaText, schemaRefs), Optional.of(score));
            stageVersionFiles(subject, stored, null);
            current.add(new FederatedVersion(
                    subject, Integer.toString(versionNum), schemaText, references, null));
            return new RegisteredVersion(Integer.toString(versionNum), true);
        }

        @Override
        public RegisteredVersion registerBinaryVersion(
                String subject,
                DescriptorRegistrationResult.Artifact artifact,
                String operationId) {
            DescriptorRegistrationRequest request = new DescriptorRegistrationRequest(
                    subject, artifact.descriptorSet(), artifact.entryFile(), operationId);
            List<FederatedVersion> current = ensureHistory(subject);
            Optional<RegistryMetadata.CommittedOperation> recorded =
                    recordedOperation(request.operationId());
            if (recorded.isPresent()) {
                RegistryBinaryRegistrations.requireSameIntent(recorded.get(), request);
                int version = recorded.get().version();
                if (version > current.size()) {
                    throw new RegistryStoreException(
                            "Committed operation '" + request.operationId()
                                    + "' references missing version " + version);
                }
                return new RegisteredVersion(Integer.toString(version), false);
            }
            for (FederatedVersion v : current) {
                if (v.binaryArtifact() != null
                        && v.binaryArtifact().descriptorSha256()
                                .equals(artifact.descriptorSha256())
                        && v.binaryArtifact().entryFile().equals(artifact.entryFile())) {
                    stageOperation(request, artifact, Integer.parseInt(v.versionLabel()));
                    return new RegisteredVersion(v.versionLabel(), false);
                }
            }
            BinaryDescriptorValidator.ValidatedDescriptorSet validated =
                    BinaryDescriptorValidator.validate(
                            subject, artifact.descriptorSet(), artifact.entryFile());
            var score = RegistrationSupport.scoreBinary(this, subject, validated);
            int versionNum = current.size() + 1;
            int globalId = nextGlobalId++;
            StoredSchema stored = new StoredSchema(
                    subject,
                    versionNum,
                    globalId,
                    validated.entrySchemaText(),
                    List.of(),
                    artifact.descriptorSha256(), Optional.of(score));
            RegistryMetadata.BinaryArtifactRef ref = new RegistryMetadata.BinaryArtifactRef(
                    artifact.entryFile(),
                    artifact.descriptorSha256(),
                    artifact.canonicalFingerprint());
            stageDescriptorBlob(artifact);
            stageVersionFiles(subject, stored, ref);
            stageOperation(request, artifact, versionNum);
            current.add(new FederatedVersion(
                    subject,
                    Integer.toString(versionNum),
                    validated.entrySchemaText(),
                    List.of(),
                    artifact));
            return new RegisteredVersion(Integer.toString(versionNum), true);
        }

        /** The operation the remote commit, or this push so far, records under the id. */
        private Optional<RegistryMetadata.CommittedOperation> recordedOperation(
                String operationId) {
            if (operationId.isEmpty()) {
                return Optional.empty();
            }
            RegistryMetadata.CommittedOperation staged = stagedOperations.get(operationId);
            if (staged != null) {
                return Optional.of(staged);
            }
            String path = snapshot.layout().operationRelPath(operationId);
            try {
                byte[] raw = RegistryGitObjects.blob(
                        snapshot.repository(), snapshot.commitId(), path);
                return raw == null
                        ? Optional.empty()
                        : Optional.of(RegistryMetadata.readOperation(json, path, raw));
            } catch (IOException e) {
                throw new RegistryStoreException(
                        "Failed reading operation record " + path + " from remote tree", e);
            }
        }

        private void stageOperation(
                DescriptorRegistrationRequest request,
                DescriptorRegistrationResult.Artifact artifact,
                int version) {
            if (request.operationId().isEmpty()) {
                return;
            }
            RegistryMetadata.CommittedOperation operation =
                    new RegistryMetadata.CommittedOperation(
                            request.operationId(),
                            request.subject(),
                            artifact.entryFile(),
                            artifact.descriptorSha256(),
                            version);
            stagedOperations.put(request.operationId(), operation);
            stagedChanges.put(
                    snapshot.layout().operationRelPath(request.operationId()),
                    Optional.of(RegistryMetadata.operationJson(json, operation)
                            .getBytes(StandardCharsets.UTF_8)));
        }

        private List<FederatedVersion> ensureHistory(String subject) {
            if (!workingHistories.containsKey(subject)) {
                history(subject);
            }
            return workingHistories.get(subject);
        }

        private void stageDescriptorBlob(DescriptorRegistrationResult.Artifact artifact) {
            String sha = artifact.descriptorSha256();
            if (stagedDescriptors.containsKey(sha)) {
                return;
            }
            if (readCommitDescriptorBlob(
                    snapshot.repository(), snapshot.commitId(), snapshot.layout(), sha).isEmpty()) {
                stagedChanges.put(
                        snapshot.layout().descriptorRelPath(sha),
                        Optional.of(artifact.descriptorSet().toByteArray()));
            }
            stagedDescriptors.put(sha, artifact.descriptorSet());
        }

        private void stageVersionFiles(
                String subject,
                StoredSchema stored,
                RegistryMetadata.BinaryArtifactRef binaryRef) {
            stagedVersions.computeIfAbsent(subject, ignored -> new TreeMap<>()).put(stored.version(), stored);
            String dir = snapshot.layout().subjectDir(subject);
            stagedChanges.put(
                    dir + "/v" + stored.version() + ".proto",
                    Optional.of(stored.schemaText().getBytes(StandardCharsets.UTF_8)));
            stagedChanges.put(
                    dir + "/v" + stored.version() + ".json",
                    Optional.of(RegistryMetadata.metadataJson(json, stored, binaryRef)
                            .getBytes(StandardCharsets.UTF_8)));
            stagedChanges.put(
                    RegistryLayout.REGISTRY_FILE,
                    Optional.of(RegistryMetadata.registryJson(
                                    json, snapshot.index().globalMode(), nextGlobalId)
                            .getBytes(StandardCharsets.UTF_8)));
        }

        private static List<SchemaReference> parseSchemaReferences(
                String subject,
                List<FederatedReference> references) {
            List<SchemaReference> out = new ArrayList<>(references.size());
            for (FederatedReference ref : references) {
                try {
                    out.add(new SchemaReference(
                            ref.name(), ref.subject(), Integer.parseInt(ref.versionLabel())));
                } catch (NumberFormatException e) {
                    throw new InvalidSchemaException(
                            subject,
                            "non-numeric reference version '" + ref.versionLabel() + "'",
                            e);
                }
            }
            return out;
        }
    }
}
