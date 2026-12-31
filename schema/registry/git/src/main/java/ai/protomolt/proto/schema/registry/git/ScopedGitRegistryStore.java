package ai.protomolt.proto.schema.registry.git;

import ai.protomolt.proto.grpc.workflow.WorkflowValidation;
import ai.protomolt.proto.grpc.workflow.v1.VersionedWorkflow;
import ai.protomolt.proto.registry.CompatibilityModes;
import ai.protomolt.proto.registry.ConcurrentRegistrationConflictException;
import ai.protomolt.proto.registry.ConfigDocumentStore;
import ai.protomolt.proto.registry.DescriptorRegistrationRequest;
import ai.protomolt.proto.registry.DescriptorRegistrationResult;
import ai.protomolt.proto.registry.DescriptorSetArtifacts;
import ai.protomolt.proto.registry.RegistrationSupport;
import ai.protomolt.proto.registry.RegistryStoreException;
import ai.protomolt.proto.registry.SchemaContents;
import ai.protomolt.proto.registry.SchemaReference;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore;
import ai.protomolt.proto.registry.StoredSchema;
import ai.protomolt.proto.registry.WorkflowDocumentStore;
import com.google.protobuf.ByteString;
import org.eclipse.jgit.lib.ObjectId;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Isolated {@link SchemaRegistryStore} view bound to {@code refs/heads/scopes/<scope>}.
 *
 * <p>Reads observe the committed tree of {@code refs/heads/scopes/<scope>} (or {@code HEAD} until
 * the scope branch is created). Writes fork from {@code HEAD} on first mutation when the scope ref
 * does not yet exist and advance only {@code refs/heads/scopes/<scope>} by compare-and-swap, never
 * touching {@code HEAD}, {@code .git/index}, the working tree, or sibling scopes. A view built
 * with {@code requireExisting} refuses a write when the scope ref is missing instead of forking
 * it, so a write racing a scope delete fails rather than resurrecting the scope.</p>
 */
final class ScopedGitRegistryStore implements ConfigDocumentStore, WorkflowDocumentStore {

    private record PinnedIndex(ObjectId commitId, RegistryIndex index) {
    }

    private final GitSchemaRegistryStore owner;
    private final String scope;
    private final String refName;
    private final RegistryDocuments documents;
    private final boolean requireExisting;
    private volatile PinnedIndex cached;

    ScopedGitRegistryStore(GitSchemaRegistryStore owner, String scope, boolean requireExisting) {
        this.owner = Objects.requireNonNull(owner, "owner");
        this.requireExisting = requireExisting;
        ScopedSchemaRegistryStore.requireScopeName(scope);
        this.scope = scope;
        this.refName = RegistryScopes.scopeRefName(scope);
        this.documents = new RegistryDocuments(
                owner.git(), owner.layout(), this::effectiveTip);
    }

    String scope() {
        return scope;
    }

    void invalidateCache() {
        cached = null;
    }

    @Override
    public List<String> subjects() {
        return index().subjects();
    }

    @Override
    public List<Integer> versions(String subject) {
        return index().versions(subject);
    }

    @Override
    public Optional<StoredSchema> version(String subject, int version) {
        return index().version(subject, version);
    }

    @Override
    public Optional<StoredSchema> latest(String subject) {
        return index().latest(subject);
    }

    @Override
    public Optional<StoredSchema> byGlobalId(int globalId) {
        return index().byGlobalId(globalId);
    }

    @Override
    public boolean supportsDescriptorSets() {
        return true;
    }

    @Override
    public Optional<ByteString> descriptorSet(String fingerprint) {
        return documents.descriptorSet(fingerprint);
    }

    @Override
    public void putDescriptorSet(String fingerprint, ByteString descriptorSet) {
        DescriptorSetArtifacts.validate(fingerprint, descriptorSet);
        owner.locked(() -> {
            ObjectId scopeTip = scopeTip();
            documents.commitDescriptorSet(
                    fingerprint,
                    descriptorSet,
                    (baseCommit, message, changes) ->
                            commitScopeChanges(scopeTip, baseCommit, message, changes));
            return null;
        });
    }

    @Override
    public Optional<DescriptorRegistrationResult.Artifact> versionDescriptorArtifact(
            String subject,
            int version) {
        return index().versionDescriptorArtifact(subject, version, this);
    }

    @Override
    public DescriptorRegistrationResult registerDescriptorSet(DescriptorRegistrationRequest request)
            throws RegistryStoreException {
        Objects.requireNonNull(request, "request");
        return owner.locked(() -> {
            ObjectId scopeTip = scopeTip();
            ObjectId baseCommit = scopeTip != null
                    ? scopeTip
                    : RegistryGitObjects.headCommit(owner.repository());
            RegistryBinaryRegistrations.Context ctx = new RegistryBinaryRegistrations.Context(
                    owner.repository(),
                    owner.layout(),
                    owner.json(),
                    owner.writeGate(),
                    (expectedBase, message, changes) ->
                            commitScopeChanges(scopeTip, expectedBase, message, changes));
            RegistryBinaryRegistrations.Outcome outcome =
                    RegistryBinaryRegistrations.register(ctx, baseCommit, this, request);
            ObjectId postTip = scopeTip();
            if (postTip != null) {
                cached = new PinnedIndex(postTip, outcome.index());
            }
            return outcome.result();
        });
    }

    @Override
    public Optional<StoredSchema> findByContent(
            String subject,
            String schemaText,
            List<SchemaReference> references) {
        return index().findByContent(subject, schemaText, references);
    }

    @Override
    public StoredSchema register(
            String subject,
            String schemaText,
            List<SchemaReference> references) throws RegistryStoreException {
        RegistrationSupport.requireSubject(subject);
        Objects.requireNonNull(schemaText, "schemaText");
        List<SchemaReference> refs = references == null ? List.of() : List.copyOf(references);
        return owner.locked(() -> {
            ObjectId scopeTip = scopeTip();
            ObjectId baseCommit = scopeTip != null
                    ? scopeTip
                    : RegistryGitObjects.headCommit(owner.repository());
            RegistryIndex fresh = RegistryIndex.load(owner.repository(), owner.json(), baseCommit);
            SchemaRegistryStore view = fresh.readOnlyView(this);
            RegistrationSupport.verifyReferences(view, refs);
            Optional<StoredSchema> existing = view.findByContent(subject, schemaText, refs);
            if (existing.isPresent()) {
                cached = new PinnedIndex(baseCommit, fresh);
                return existing.get();
            }
            List<StoredSchema> history = RegistrationSupport.history(view, subject);
            RegistrationSupport.enforceWriteGate(
                    owner.writeGate(), view, subject, history, schemaText, refs);
            var score = RegistrationSupport.compileCandidate(view, subject, schemaText, refs);

            int version = history.isEmpty() ? 1 : history.getLast().version() + 1;
            StoredSchema stored = new StoredSchema(
                    subject,
                    version,
                    fresh.nextGlobalId(),
                    schemaText,
                    refs,
                    SchemaContents.contentHash(schemaText, refs), Optional.of(score));

            String subjectDir = owner.layout().subjectDir(subject);
            Map<String, Optional<byte[]>> changes = new TreeMap<>();
            changes.put(
                    subjectDir + "/v" + version + ".proto",
                    Optional.of(schemaText.getBytes(StandardCharsets.UTF_8)));
            changes.put(
                    subjectDir + "/v" + version + ".json",
                    Optional.of(RegistryMetadata.metadataJson(owner.json(), stored)
                            .getBytes(StandardCharsets.UTF_8)));
            changes.put(
                    RegistryLayout.REGISTRY_FILE,
                    Optional.of(RegistryMetadata.registryJson(
                                    owner.json(), fresh.globalMode(), fresh.nextGlobalId() + 1)
                            .getBytes(StandardCharsets.UTF_8)));

            String commitId = commitScopeChanges(
                    scopeTip,
                    baseCommit,
                    "Register " + subject + " v" + version + " [scope:" + scope + "]",
                    changes);
            ObjectId newId = ObjectId.fromString(commitId);
            cached = new PinnedIndex(
                    newId, RegistryIndex.load(owner.repository(), owner.json(), newId));
            return stored;
        });
    }

    @Override
    public Optional<String> compatibilityMode(String subject) {
        return index().compatibilityMode(subject);
    }

    @Override
    public String globalCompatibilityMode() {
        return index().globalMode();
    }

    @Override
    public void setCompatibilityMode(String subject, String mode) {
        RegistrationSupport.requireSubject(subject);
        CompatibilityModes.requireValid(mode);
        owner.locked(() -> {
            ObjectId scopeTip = scopeTip();
            ObjectId baseCommit = scopeTip != null
                    ? scopeTip
                    : RegistryGitObjects.headCommit(owner.repository());
            RegistryIndex.load(owner.repository(), owner.json(), baseCommit);
            String configPath = owner.layout().subjectDir(subject) + "/"
                    + RegistryLayout.CONFIG_FILE;
            byte[] payload = owner.json().createObjectNode()
                    .put("compatibility", mode)
                    .toPrettyString()
                    .getBytes(StandardCharsets.UTF_8);
            String commitId = commitScopeChanges(
                    scopeTip,
                    baseCommit,
                    "Set compatibility " + subject + " " + mode + " [scope:" + scope + "]",
                    Map.of(configPath, Optional.of(payload)));
            ObjectId newId = ObjectId.fromString(commitId);
            cached = new PinnedIndex(
                    newId, RegistryIndex.load(owner.repository(), owner.json(), newId));
            return null;
        });
    }

    @Override
    public void setGlobalCompatibilityMode(String mode) {
        CompatibilityModes.requireValid(mode);
        owner.locked(() -> {
            ObjectId scopeTip = scopeTip();
            ObjectId baseCommit = scopeTip != null
                    ? scopeTip
                    : RegistryGitObjects.headCommit(owner.repository());
            RegistryIndex fresh = RegistryIndex.load(owner.repository(), owner.json(), baseCommit);
            byte[] payload = RegistryMetadata.registryJson(
                            owner.json(), mode, fresh.nextGlobalId())
                    .getBytes(StandardCharsets.UTF_8);
            String commitId = commitScopeChanges(
                    scopeTip,
                    baseCommit,
                    "Set global compatibility " + mode + " [scope:" + scope + "]",
                    Map.of(RegistryLayout.REGISTRY_FILE, Optional.of(payload)));
            ObjectId newId = ObjectId.fromString(commitId);
            cached = new PinnedIndex(
                    newId, RegistryIndex.load(owner.repository(), owner.json(), newId));
            return null;
        });
    }

    @Override
    public void putWorkflow(String name, String workflowJson) throws RegistryStoreException {
        RegistryLayout.requireWorkflowName(name);
        Objects.requireNonNull(workflowJson, "workflowJson");
        owner.locked(() -> {
            ObjectId scopeTip = scopeTip();
            documents.commitWorkflowJson(
                    name,
                    workflowJson,
                    (baseCommit, message, changes) ->
                            commitScopeChanges(scopeTip, baseCommit, message, changes));
            return null;
        });
    }

    @Override
    public Optional<String> workflow(String name) throws RegistryStoreException {
        return documents.workflow(name);
    }

    @Override
    public List<String> workflows() throws RegistryStoreException {
        return documents.workflows();
    }

    void putPromotedWorkflow(VersionedWorkflow workflow) throws RegistryStoreException {
        Objects.requireNonNull(workflow, "workflow");
        WorkflowValidation.validate(workflow);
        owner.locked(() -> {
            ObjectId scopeTip = scopeTip();
            documents.commitPromotedWorkflow(
                    workflow,
                    (baseCommit, message, changes) ->
                            commitScopeChanges(scopeTip, baseCommit, message, changes));
            return null;
        });
    }

    @Override
    public String putConfig(String name, String envelopeJson) throws RegistryStoreException {
        RegistryLayout.requireDocumentName(name, "Config");
        Objects.requireNonNull(envelopeJson, "envelopeJson");
        return owner.locked(() -> {
            ObjectId scopeTip = scopeTip();
            return documents.commitConfig(
                    name,
                    envelopeJson,
                    (baseCommit, message, changes) ->
                            commitScopeChanges(scopeTip, baseCommit, message, changes));
        });
    }

    @Override
    public Optional<String> config(String name) throws RegistryStoreException {
        return documents.config(name);
    }

    @Override
    public Optional<String> configVersion(String name) throws RegistryStoreException {
        return documents.configVersion(name);
    }

    @Override
    public List<String> configs() throws RegistryStoreException {
        return documents.configs();
    }

    @Override
    public void refresh() {
        owner.locked(() -> {
            cached = null;
            return null;
        });
    }

    @Override
    public void close() {
        // Scoped view shares the parent GitSchemaRegistryStore lifecycle.
    }

    private ObjectId scopeTip() throws IOException {
        return RegistryGitObjects.refCommit(owner.repository(), refName);
    }

    private ObjectId effectiveTip() throws IOException {
        ObjectId tip = scopeTip();
        return tip != null ? tip : RegistryGitObjects.headCommit(owner.repository());
    }

    private String commitScopeChanges(
            ObjectId expectedScopeTip,
            ObjectId baseCommit,
            String message,
            Map<String, Optional<byte[]>> changes) {
        if (requireExisting && expectedScopeTip == null) {
            cached = null;
            throw new ConcurrentRegistrationConflictException(
                    "Registry scope '" + scope + "' no longer exists; the write is refused"
                            + " rather than forking the scope again from HEAD",
                    new IllegalStateException("scope ref " + refName + " is missing"));
        }
        try {
            RegistryGitObjects.CommitSpec spec = new RegistryGitObjects.CommitSpec(
                    refName,
                    expectedScopeTip,
                    baseCommit,
                    owner.author(),
                    message,
                    false);
            return RegistryGitObjects.commitToRef(
                    owner.repository(), spec, changes, owner.writeHook());
        } catch (RegistryGitObjects.CorruptTreeException e) {
            cached = null;
            throw new RegistryStoreException(
                    "Registry scope '" + scope + "' tree is corrupt", e);
        } catch (RegistryGitObjects.HeadChangedException e) {
            cached = null;
            throw new ConcurrentRegistrationConflictException(
                    "Registry scope '" + scope + "' write refused due to concurrent ref update",
                    e);
        } catch (IOException e) {
            cached = null;
            throw new RegistryStoreException(
                    "Registry scope '" + scope + "' write failed", e);
        }
    }

    private RegistryIndex index() {
        try {
            ObjectId currentTip = effectiveTip();
            PinnedIndex snapshot = cached;
            if (snapshot != null && Objects.equals(snapshot.commitId(), currentTip)) {
                return snapshot.index();
            }
        } catch (IOException ignored) {
            // Fall through to locked reload for authoritative error reporting.
        }
        return owner.locked(() -> {
            ObjectId currentTip = effectiveTip();
            PinnedIndex snapshot = cached;
            if (snapshot != null && Objects.equals(snapshot.commitId(), currentTip)) {
                return snapshot.index();
            }
            RegistryIndex loaded = RegistryIndex.load(
                    owner.repository(), owner.json(), currentTip);
            cached = new PinnedIndex(currentTip, loaded);
            return loaded;
        });
    }
}
