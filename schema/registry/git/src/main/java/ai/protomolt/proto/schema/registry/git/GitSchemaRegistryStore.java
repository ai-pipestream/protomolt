package ai.protomolt.proto.schema.registry.git;

import ai.protomolt.proto.registry.ConfigDocumentStore;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore;
import ai.protomolt.proto.registry.WorkflowDocumentStore;

import ai.protomolt.proto.registry.CompatibilityModes;
import ai.protomolt.proto.registry.ConcurrentRegistrationConflictException;
import ai.protomolt.proto.registry.DescriptorRegistrationRequest;
import ai.protomolt.proto.registry.DescriptorRegistrationResult;
import ai.protomolt.proto.registry.DescriptorSetArtifacts;
import ai.protomolt.proto.registry.RegistrationSupport;
import ai.protomolt.proto.registry.RegistryStoreException;
import ai.protomolt.proto.registry.SchemaContents;
import ai.protomolt.proto.registry.SchemaReference;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import ai.protomolt.proto.registry.StoredSchema;

import ai.protomolt.proto.grpc.workflow.WorkflowValidation;
import ai.protomolt.proto.grpc.workflow.v1.VersionedWorkflow;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.PersonIdent;
import org.eclipse.jgit.lib.Repository;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A git repository <em>is</em> the storage: every {@code register}/{@code setCompatibilityMode}
 * is one commit, so the registry's full history is a plain git log and can be pushed, pulled
 * and reviewed like any other repo.
 *
 * <h2>Object authority</h2>
 * <p>All production reads answer from the committed HEAD tree through
 * {@link RegistryGitObjects}; the working tree is never consulted, so stale, edited or
 * absent working-tree files change nothing. All writes insert blobs, trees and one commit
 * with {@code ObjectInserter} and advance HEAD only through a {@code RefUpdate}
 * compare-and-swap against the exact commit HEAD named when the write started. On non-bare
 * repositories, {@code .git/index} ({@code DirCache}) is updated alongside HEAD for only the
 * touched registry paths while preserving unrelated staged entries, so subsequent porcelain
 * commits preserve both registered files and staged user work; bare repositories have no index
 * and skip {@code DirCache}. The working tree itself is never written: a non-bare repository
 * stays usable for {@code git log}, review and porcelain commits, and its working tree simply
 * does not reflect registry state (a manual {@code git reset --hard} materializes HEAD into
 * the working tree without affecting the store).</p>
 *
 * <h2>Layout</h2>
 * <pre>
 * registry.json                              global compatibility mode + next globalId counter
 * subjects/&lt;url-encoded-subject&gt;/v&lt;N&gt;.proto  schema text
 * subjects/&lt;url-encoded-subject&gt;/v&lt;N&gt;.json   metadata: references, globalId, contentHash
 * subjects/&lt;url-encoded-subject&gt;/config.json per-subject compatibility mode, when set
 * workflows/&lt;url-encoded-name&gt;.json         stored workflow definition
 * workflow-versions/&lt;url-encoded-name&gt;/&lt;url-encoded-version&gt;.pb  immutable promoted version
 * descriptors/sha256/&lt;fingerprint&gt;.pb         content-addressed descriptor set
 * </pre>
 *
 * <h2>Bare repositories</h2>
 * <p>An existing bare repository (a directory that already has the shape of a git directory)
 * is opened as-is and behaves identically to a non-bare one; {@link Builder#bareInit(boolean)
 * bareInit} initializes a new repository bare. Non-bare initialization remains the default,
 * and the {@code git} provider configuration is unchanged.</p>
 *
 * <h2>Concurrency and failures</h2>
 * <p>Writes and initial index loads are serialized with a JVM lock (shared per lock-file path,
 * so two stores in one JVM never race or hit {@code OverlappingFileLockException}) plus a file
 * lock on {@code registry.lock} (the same idiom as the gather module's {@code GitCloneCache}),
 * so two stores on one repository, in the same JVM or different processes, cannot corrupt it.
 * Cached reads are lock-free off an immutable in-memory index built from one pinned commit.
 * Validation and compilation during {@link #register} run against a private read-only view of
 * the pre-write HEAD snapshot without publishing it to concurrent readers; once a schema or
 * compatibility-mode commit lands, the store atomically publishes the committed post-write
 * index before releasing the lock. {@link #refresh()} acquires the JVM lock to drop the cached
 * index for commits made externally (e.g. an out-of-band {@code git pull}).</p>
 *
 * <p>The compare-and-swap rejects a write when anything advanced HEAD after the write read
 * it (an external commit, another registry not honoring the lock file): the write is refused,
 * the external commit is never overwritten, and the store drops its cached index under the lock
 * so the next read reloads HEAD. A failure before the ref update leaves HEAD untouched; the
 * unreachable objects a failed write inserted are harmless and left for normal Git GC. A failure
 * after the ref update is an ambiguous outcome (the commit may or may not have landed), so the
 * store drops its cached index and recovery is to {@link #refresh()} (re-read HEAD) before
 * retrying, never to force or reset.</p>
 */
public final class GitSchemaRegistryStore
        implements ConfigDocumentStore, WorkflowDocumentStore, ScopedSchemaRegistryStore {

    private static final ConcurrentMap<Path, ReentrantLock> JVM_LOCKS = new ConcurrentHashMap<>();

    private final Path repoDir;
    private final RegistryLayout layout;
    private final Path lockFile;
    private final ReentrantLock jvmLock;
    private final Git git;
    private final Repository repository;
    private final RegistryDocuments documents;
    private final RegistryScopes scopes;
    private final WriteGate writeGate;
    private final PersonIdent author;
    private final ObjectMapper json = new ObjectMapper();

    private volatile RegistryIndex index;
    private volatile RegistryGitObjects.WriteHook writeHook = RegistryGitObjects.WriteHook.NONE;

    private GitSchemaRegistryStore(Builder builder) {
        this.repoDir = builder.repositoryDir.toAbsolutePath().normalize();
        this.layout = new RegistryLayout(repoDir);
        this.lockFile = repoDir.resolve(RegistryLayout.LOCK_FILE);
        this.jvmLock = JVM_LOCKS.computeIfAbsent(lockFile, path -> new ReentrantLock());
        this.writeGate = builder.writeGate;
        this.author = new PersonIdent(builder.authorName, builder.authorEmail);
        this.git = openOrInit(repoDir, builder.bareInit);
        this.repository = git.getRepository();
        this.documents = new RegistryDocuments(git, layout);
        this.scopes = new RegistryScopes(this);
    }

    public static Builder builder() {
        return new Builder();
    }

    private static Git openOrInit(Path repoDir, boolean bareInit) {
        try {
            if (Files.isDirectory(repoDir.resolve(".git"))) {
                return Git.open(repoDir.toFile());
            }
            if (RegistryLayout.isGitDirectory(repoDir)) {
                return Git.open(repoDir.toFile()); // an existing bare repository
            }
            Files.createDirectories(repoDir);
            return Git.init().setDirectory(repoDir.toFile()).setBare(bareInit).call();
        } catch (Exception e) {
            throw new RegistryStoreException("Failed to open git registry at " + repoDir, e);
        }
    }

    /** Test-only fault injection between the stages of one write; production uses {@code NONE}. */
    GitSchemaRegistryStore writeHook(RegistryGitObjects.WriteHook hook) {
        this.writeHook = Objects.requireNonNull(hook, "hook");
        return this;
    }

    // ---------------------------------------------------------------- reads (lock-free)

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
        locked(() -> {
            documents.commitDescriptorSet(fingerprint, descriptorSet, this::commitChanges);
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
        return locked(() -> {
            RegistryBinaryRegistrations.Context ctx = new RegistryBinaryRegistrations.Context(
                    repository, layout, json, writeGate, this::commitChanges);
            RegistryBinaryRegistrations.Outcome outcome =
                    RegistryBinaryRegistrations.register(ctx, this, request);
            index = outcome.index();
            return outcome.result();
        });
    }

    @Override
    public Optional<StoredSchema> findByContent(
            String subject, String schemaText, List<SchemaReference> references) {
        return index().findByContent(subject, schemaText, references);
    }

    @Override
    public Optional<String> compatibilityMode(String subject) {
        return index().compatibilityMode(subject);
    }

    @Override
    public String globalCompatibilityMode() {
        return index().globalMode();
    }

    /** Drops the in-memory index under the JVM lock; the next read re-scans the committed HEAD tree. */
    @Override
    public void refresh() {
        jvmLock.lock();
        try {
            index = null;
            scopes.invalidateAllScopeCaches();
        } finally {
            jvmLock.unlock();
        }
    }

    // ---------------------------------------------------------------- branch-per-scope workflows

    @Override
    public List<String> scopes() throws RegistryStoreException {
        return scopes.scopes();
    }

    @Override
    public Optional<ScopeInfo> scopeInfo(String scope) throws RegistryStoreException {
        return scopes.scopeInfo(scope);
    }

    @Override
    public ScopeInfo createScope(String scope) throws RegistryStoreException {
        return scopes.createScope(scope);
    }

    @Override
    public boolean deleteScope(String scope) throws RegistryStoreException {
        return scopes.deleteScope(scope);
    }

    @Override
    public SchemaRegistryStore forScope(String scope) {
        return scopes.forScope(scope);
    }

    @Override
    public boolean scopeExists(String scope) throws RegistryStoreException {
        return scopes.scopeExists(scope);
    }

    @Override
    public SchemaRegistryStore forExistingScope(String scope) {
        return scopes.forExistingScope(scope);
    }

    @Override
    public ScopePromotionResult promoteScope(ScopePromotionRequest request)
            throws RegistryStoreException {
        return scopes.promoteScope(request);
    }

    // ---------------------------------------------------------------- writes (locked commits)

    @Override
    public StoredSchema register(String subject, String schemaText, List<SchemaReference> references)
            throws RegistryStoreException {
        RegistrationSupport.requireSubject(subject);
        Objects.requireNonNull(schemaText, "schemaText");
        List<SchemaReference> refs = references == null ? List.of() : List.copyOf(references);
        return locked(() -> {
            ObjectId expectedHead = RegistryGitObjects.headCommit(repository);
            RegistryIndex fresh = RegistryIndex.load(repository, json, expectedHead);
            SchemaRegistryStore view = fresh.readOnlyView(this);
            RegistrationSupport.verifyReferences(view, refs);
            Optional<StoredSchema> existing = view.findByContent(subject, schemaText, refs);
            if (existing.isPresent()) {
                index = fresh;
                return existing.get();
            }
            List<StoredSchema> history = RegistrationSupport.history(view, subject);
            RegistrationSupport.enforceWriteGate(writeGate, view, subject, history, schemaText, refs);
            var score = RegistrationSupport.compileCandidate(view, subject, schemaText, refs);

            int version = history.isEmpty() ? 1 : history.getLast().version() + 1;
            StoredSchema stored = new StoredSchema(subject, version, fresh.nextGlobalId(),
                    schemaText, refs, SchemaContents.contentHash(schemaText, refs), Optional.of(score));

            String subjectDir = layout.subjectDir(subject);
            String protoPath = subjectDir + "/v" + version + ".proto";
            String metaPath = subjectDir + "/v" + version + ".json";
            Map<String, Optional<byte[]>> changes = new TreeMap<>();
            changes.put(protoPath, Optional.of(schemaText.getBytes(StandardCharsets.UTF_8)));
            changes.put(metaPath, Optional.of(
                    RegistryMetadata.metadataJson(json, stored).getBytes(StandardCharsets.UTF_8)));
            changes.put(RegistryLayout.REGISTRY_FILE, Optional.of(RegistryMetadata.registryJson(
                    json, fresh.globalMode(), fresh.nextGlobalId() + 1)
                    .getBytes(StandardCharsets.UTF_8)));

            String commitId = commitChanges(
                    expectedHead, "Register " + subject + " v" + version, changes);
            index = RegistryIndex.load(repository, json, ObjectId.fromString(commitId));
            return stored;
        });
    }

    /**
     * Stores a named workflow definition (an opaque JSON document to this store), one commit
     * per put under {@code workflows/<name>.json}. The registry server gates writes with
     * {@code check-workflow}; the store only persists and versions via Git history.
     */
    @Override
    public void putWorkflow(String name, String workflowJson) throws RegistryStoreException {
        RegistryLayout.requireWorkflowName(name);
        Objects.requireNonNull(workflowJson, "workflowJson");
        locked(() -> {
            documents.commitWorkflowJson(name, workflowJson, this::commitChanges);
            return null;
        });
    }

    /** The named workflow's JSON document from HEAD, when present. */
    @Override
    public Optional<String> workflow(String name) throws RegistryStoreException {
        return documents.workflow(name);
    }

    /** Every stored workflow name from HEAD, sorted. */
    @Override
    public List<String> workflows() throws RegistryStoreException {
        return documents.workflows();
    }

    // ---------------------------------------------------------------- promoted workflows

    /**
     * Stores one immutable promoted workflow version, one commit per version under
     * {@code workflow-versions/<name>/<version>.pb} (serialized {@link VersionedWorkflow};
     * binary, never JSON). The candidate is fully validated first: malformed identities,
     * fingerprints, or a content fingerprint that does not match the workflow bytes are
     * rejected before anything touches the repository.
     *
     * <p>Promotion is immutable: saving a version that already exists is a no-op when the
     * stored bytes are identical (idempotent re-promotion) and refused otherwise. The
     * working tree is never consulted, so a working-tree file at the version path neither
     * blocks nor alters a promotion; only HEAD is authoritative.</p>
     *
     * @throws IllegalArgumentException when the workflow violates the contract or the version
     *         already exists with different content
     */
    public void putWorkflow(VersionedWorkflow workflow) throws RegistryStoreException {
        Objects.requireNonNull(workflow, "workflow");
        WorkflowValidation.validate(workflow);
        locked(() -> {
            documents.commitPromotedWorkflow(workflow, this::commitChanges);
            return null;
        });
    }

    /** One exact promoted workflow version, when present; stored bytes are re-validated. */
    public Optional<VersionedWorkflow> workflow(String name, String version)
            throws RegistryStoreException {
        return documents.workflow(name, version);
    }

    /** All promoted versions of one workflow, ascending by version name. */
    public List<VersionedWorkflow> workflowVersions(String name) throws RegistryStoreException {
        return documents.workflowVersions(name);
    }

    /** Every workflow holding at least one promoted version, sorted. */
    public List<String> workflowNames() throws RegistryStoreException {
        return documents.workflowNames();
    }

    /**
     * Stores one config document envelope per put under
     * {@code configs/<name>.json}. The registry server gates writes (type
     * resolution against the registered schemas, strict parse, and the
     * type's own declared rules); the store only persists and versions via
     * Git history.
     *
     * @param name the config subject
     * @param envelopeJson the envelope document
     * @return the commit id: the document's version
     */
    @Override
    public String putConfig(String name, String envelopeJson) throws RegistryStoreException {
        RegistryLayout.requireDocumentName(name, "Config");
        Objects.requireNonNull(envelopeJson, "envelopeJson");
        return locked(() -> documents.commitConfig(name, envelopeJson, this::commitChanges));
    }

    /** The named config document's envelope JSON from HEAD, when present. */
    @Override
    public Optional<String> config(String name) throws RegistryStoreException {
        return documents.config(name);
    }

    /**
     * The named config document's version: the last commit that touched
     * it, or empty when the document does not exist.
     */
    @Override
    public Optional<String> configVersion(String name) throws RegistryStoreException {
        return documents.configVersion(name);
    }

    /** Every stored config subject from HEAD, sorted. */
    @Override
    public List<String> configs() throws RegistryStoreException {
        return documents.configs();
    }

    @Override
    public void setCompatibilityMode(String subject, String mode) {
        RegistrationSupport.requireSubject(subject);
        CompatibilityModes.requireValid(mode);
        locked(() -> {
            ObjectId expectedHead = RegistryGitObjects.headCommit(repository);
            RegistryIndex.load(repository, json, expectedHead);
            String subjectDir = layout.subjectDir(subject);
            String configPath = subjectDir + "/" + RegistryLayout.CONFIG_FILE;
            String commitId = commitChanges(expectedHead,
                    "Set compatibility " + subject + " " + mode, Map.of(configPath,
                            Optional.of(json.createObjectNode().put("compatibility", mode)
                                    .toPrettyString().getBytes(StandardCharsets.UTF_8))));
            index = RegistryIndex.load(repository, json, ObjectId.fromString(commitId));
            return null;
        });
    }

    @Override
    public void setGlobalCompatibilityMode(String mode) {
        CompatibilityModes.requireValid(mode);
        locked(() -> {
            ObjectId expectedHead = RegistryGitObjects.headCommit(repository);
            RegistryIndex fresh = RegistryIndex.load(repository, json, expectedHead);
            String commitId = commitChanges(expectedHead, "Set global compatibility " + mode,
                    Map.of(RegistryLayout.REGISTRY_FILE, Optional.of(RegistryMetadata.registryJson(
                            json, mode, fresh.nextGlobalId()).getBytes(StandardCharsets.UTF_8))));
            index = RegistryIndex.load(repository, json, ObjectId.fromString(commitId));
            return null;
        });
    }

    @Override
    public void close() {
        git.close();
    }

    /** The underlying git handle, for same-package collaborators ({@link RegistryFederation}). */
    Git git() {
        return git;
    }

    Repository repository() {
        return repository;
    }

    RegistryLayout layout() {
        return layout;
    }

    ObjectMapper json() {
        return json;
    }

    WriteGate writeGate() {
        return writeGate;
    }

    PersonIdent author() {
        return author;
    }

    RegistryGitObjects.WriteHook writeHook() {
        return writeHook;
    }

    String commitMainForPromotion(
            ObjectId expectedHead,
            String message,
            Map<String, Optional<byte[]>> changes) throws IOException {
        String commitId = commitChanges(expectedHead, message, changes);
        index = RegistryIndex.load(repository, json, ObjectId.fromString(commitId));
        return commitId;
    }

    // ---------------------------------------------------------------- locking

    @FunctionalInterface
    interface WriteAction<T> {
        T run() throws Exception;
    }

    /**
     * Serializes a write with the shared JVM lock plus a {@code registry.lock} file lock,
     * mirroring {@code GitCloneCache}: the JVM lock covers stores inside this process, the
     * file lock covers other processes on the same repository. Reentrant entry on the thread
     * already holding {@code jvmLock} reuses the outer frame's JVM lock and {@link FileLock}
     * rather than opening a second channel (which would fail with
     * {@code OverlappingFileLockException}).
     */
    <T> T locked(WriteAction<T> action) {
        if (jvmLock.isHeldByCurrentThread()) {
            return runUnderHeldLock(action);
        }
        jvmLock.lock();
        try (FileChannel channel = FileChannel.open(lockFile,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                FileLock _ = channel.lock()) {
            return runUnderHeldLock(action);
        } catch (RegistryStoreException | IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            throw new RegistryStoreException("Registry write failed at " + repoDir, e);
        } finally {
            jvmLock.unlock();
        }
    }

    private <T> T runUnderHeldLock(WriteAction<T> action) {
        try {
            return action.run();
        } catch (RegistryStoreException | IllegalArgumentException e) {
            throw e;
        } catch (Exception e) {
            throw new RegistryStoreException("Registry write failed at " + repoDir, e);
        }
    }

    // ---------------------------------------------------------------- git plumbing

    /**
     * One atomic write: insert the changed blobs, rebuild the touched trees from
     * {@code expectedHead}, insert one commit, and advance HEAD by compare-and-swap against
     * {@code expectedHead}. Pre-ref failures leave HEAD untouched; any failure clears the
     * cached index under the lock so the next read reloads HEAD.
     */
    private String commitChanges(
            ObjectId expectedHead, String message, Map<String, Optional<byte[]>> changes) {
        try {
            return RegistryGitObjects.commit(
                    repository, expectedHead, author, message, changes, writeHook);
        } catch (RegistryGitObjects.CorruptTreeException e) {
            index = null;
            throw new RegistryStoreException("Registry tree is corrupt at " + repoDir, e);
        } catch (RegistryGitObjects.HeadChangedException e) {
            index = null; // HEAD moved externally: the next read must reload it
            throw new ConcurrentRegistrationConflictException(
                    "Registry write refused at " + repoDir, e);
        } catch (IOException e) {
            index = null;
            throw new RegistryStoreException("Registry write failed at " + repoDir, e);
        }
    }

    private RegistryIndex index() {
        RegistryIndex current = index;
        if (current != null) {
            return current;
        }
        return locked(() -> {
            RegistryIndex cached = index;
            if (cached != null) {
                return cached;
            }
            RegistryIndex loaded = RegistryIndex.load(
                    repository, json, RegistryGitObjects.headCommit(repository));
            index = loaded;
            return loaded;
        });
    }

    // ---------------------------------------------------------------- builder

    /** Builder for {@link GitSchemaRegistryStore}. */
    public static final class Builder {

        private Path repositoryDir;
        private WriteGate writeGate;
        private boolean bareInit;
        private String authorName = "protomolt-registry";
        private String authorEmail = "registry@localhost";

        private Builder() {
        }

        /**
         * Directory of the registry repository; initialized when absent (non-bare by
         * default, bare with {@link #bareInit(boolean)}). An existing bare or non-bare
         * repository is opened as-is, whatever the flag says.
         */
        public Builder repositoryDir(Path repositoryDir) {
            this.repositoryDir = Objects.requireNonNull(repositoryDir, "repositoryDir");
            return this;
        }

        /** Optional compatibility write gate. */
        public Builder writeGate(WriteGate writeGate) {
            this.writeGate = writeGate;
            return this;
        }

        /** Initializes a new repository bare when the directory is absent; default non-bare. */
        public Builder bareInit(boolean bareInit) {
            this.bareInit = bareInit;
            return this;
        }

        /** Author/committer identity for registry commits. */
        public Builder author(String name, String email) {
            this.authorName = Objects.requireNonNull(name, "name");
            this.authorEmail = Objects.requireNonNull(email, "email");
            return this;
        }

        public GitSchemaRegistryStore build() {
            Objects.requireNonNull(repositoryDir, "repositoryDir is required");
            return new GitSchemaRegistryStore(this);
        }
    }
}
