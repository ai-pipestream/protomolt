package ai.protomolt.proto.schema.registry.git;

import ai.protomolt.proto.grpc.workflow.WorkflowValidation;
import ai.protomolt.proto.grpc.workflow.v1.VersionedWorkflow;
import ai.protomolt.proto.registry.DescriptorSetArtifacts;
import ai.protomolt.proto.registry.RegistryStoreException;

import com.google.protobuf.ByteString;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.Repository;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Committed-tree reads and compare-and-swap commit preparation for the non-schema lanes of
 * {@link GitSchemaRegistryStore}: content-addressed descriptor sets, workflow JSON documents,
 * immutable promoted {@link VersionedWorkflow} protobuf blobs, and configuration envelopes.
 *
 * <p>Reads consult only committed objects at {@code HEAD} through {@link RegistryGitObjects}
 * (plus {@code git log} for configuration version commit identifiers). Writes execute under the
 * owning store's JVM and file locks and delegate compare-and-swap commit execution through
 * {@link Committer}.
 */
final class RegistryDocuments {

    /** Resolves the active branch tip commit for committed-tree reads and CAS writes. */
    @FunctionalInterface
    interface TipResolver {
        ObjectId resolve() throws IOException;
    }

    /** Executes one compare-and-swap commit against {@code expectedHead} under the store lock. */
    @FunctionalInterface
    interface Committer {
        String commit(
                ObjectId expectedHead, String message, Map<String, Optional<byte[]>> changes);
    }

    private final Git git;
    private final Repository repository;
    private final RegistryLayout layout;
    private final TipResolver tipResolver;

    RegistryDocuments(Git git, RegistryLayout layout) {
        this(git, layout, () -> RegistryGitObjects.headCommit(git.getRepository()));
    }

    RegistryDocuments(Git git, RegistryLayout layout, TipResolver tipResolver) {
        this.git = Objects.requireNonNull(git, "git");
        this.repository = git.getRepository();
        this.layout = Objects.requireNonNull(layout, "layout");
        this.tipResolver = Objects.requireNonNull(tipResolver, "tipResolver");
    }

    // ---------------------------------------------------------------- descriptor sets

    /**
     * Reads and validates a content-addressed descriptor set from {@code HEAD}, distinguishing
     * an absent artifact from an unreadable object database or corrupt committed tree.
     */
    Optional<ByteString> descriptorSet(String fingerprint) {
        DescriptorSetArtifacts.requireFingerprint(fingerprint);
        String relative = layout.descriptorRelPath(fingerprint);
        byte[] bytes;
        try {
            bytes = RegistryGitObjects.blob(
                    repository, tipResolver.resolve(), relative, DescriptorSetArtifacts.MAX_BYTES);
        } catch (RegistryGitObjects.ObjectTooLargeException invalid) {
            throw new IllegalArgumentException("descriptor set exceeds the 16 MiB limit", invalid);
        } catch (RegistryGitObjects.CorruptTreeException corrupt) {
            throw new RegistryStoreException("Failed to read descriptor " + fingerprint, corrupt);
        } catch (IOException unavailable) {
            throw unavailableDescriptors(unavailable);
        }
        if (bytes == null) {
            // An absent artifact is meaningful only while the backing repository is readable:
            // a vanished object database (moved or deleted repository) is unavailability.
            if (!repository.getObjectDatabase().exists()) {
                throw unavailableDescriptors(new IOException("object database is not readable"));
            }
            return Optional.empty();
        }
        ByteString descriptorSet = ByteString.copyFrom(bytes);
        DescriptorSetArtifacts.validate(fingerprint, descriptorSet);
        return Optional.of(descriptorSet);
    }

    /**
     * Commits a pre-validated descriptor set under {@code descriptors/sha256/<fingerprint>.pb}
     * if absent at {@code HEAD}, or verifies existing committed bytes when already present.
     */
    void commitDescriptorSet(
            String fingerprint, ByteString descriptorSet, Committer committer) throws IOException {
        ObjectId expectedHead = tipResolver.resolve();
        String relative = layout.descriptorRelPath(fingerprint);
        byte[] committed;
        try {
            committed = RegistryGitObjects.blob(
                    repository, expectedHead, relative, DescriptorSetArtifacts.MAX_BYTES);
        } catch (RegistryGitObjects.ObjectTooLargeException invalid) {
            throw new IllegalArgumentException("descriptor set exceeds the 16 MiB limit", invalid);
        } catch (IOException e) {
            throw new RegistryStoreException("Failed to read descriptor " + fingerprint, e);
        }
        if (committed != null) {
            DescriptorSetArtifacts.validate(fingerprint, ByteString.copyFrom(committed));
            return;
        }
        committer.commit(expectedHead, "Store descriptor " + fingerprint,
                Map.of(relative, Optional.of(descriptorSet.toByteArray())));
    }

    // ---------------------------------------------------------------- workflow JSON documents

    /** Commits a pre-validated workflow JSON document under {@code workflows/<encoded>.json}. */
    void commitWorkflowJson(String name, String workflowJson, Committer committer)
            throws IOException {
        ObjectId expectedHead = tipResolver.resolve();
        String path = RegistryLayout.WORKFLOWS_DIR + "/" + RegistryLayout.encode(name) + ".json";
        committer.commit(expectedHead, "Put workflow " + name,
                Map.of(path, Optional.of(workflowJson.getBytes(StandardCharsets.UTF_8))));
    }

    /** Reads the named workflow JSON document from {@code HEAD}, when present. */
    Optional<String> workflow(String name) throws RegistryStoreException {
        RegistryLayout.requireWorkflowName(name);
        String path = RegistryLayout.WORKFLOWS_DIR + "/" + RegistryLayout.encode(name) + ".json";
        byte[] bytes = headBlobOrThrow("Failed to read workflow " + name, path);
        return bytes == null
                ? Optional.empty()
                : Optional.of(new String(bytes, StandardCharsets.UTF_8));
    }

    /** Lists every stored workflow JSON document name from {@code HEAD}, sorted ascending. */
    List<String> workflows() throws RegistryStoreException {
        return documentNames(RegistryLayout.WORKFLOWS_DIR, "Failed to list workflows");
    }

    // ---------------------------------------------------------------- promoted workflows

    /**
     * Commits a pre-validated immutable {@link VersionedWorkflow} binary artifact under
     * {@code workflow-versions/<name>/<version>.pb}, short-circuiting idempotent re-promotions
     * and refusing divergent bytes for an existing version.
     */
    void commitPromotedWorkflow(VersionedWorkflow workflow, Committer committer)
            throws IOException {
        ObjectId expectedHead = tipResolver.resolve();
        String path = layout.workflowPath(workflow.getWorkflow().getName(), workflow.getVersion());
        byte[] bytes = workflow.toByteArray();
        byte[] committed = committedWorkflowBytes(expectedHead, path);
        if (committed != null) {
            if (Arrays.equals(committed, bytes)) {
                return; // idempotent re-promotion of identical content
            }
            throw new IllegalArgumentException("workflow " + workflow.getWorkflow().getName()
                    + " version " + workflow.getVersion()
                    + " is immutable: the stored content differs");
        }
        committer.commit(expectedHead, "Promote workflow " + workflow.getWorkflow().getName()
                + " " + workflow.getVersion(), Map.of(path, Optional.of(bytes)));
    }

    /** Reads and re-validates one promoted workflow version from {@code HEAD}, when present. */
    Optional<VersionedWorkflow> workflow(String name, String version)
            throws RegistryStoreException {
        WorkflowValidation.validateName(name, "workflow.name");
        WorkflowValidation.validateName(version, "versioned_workflow.version");
        String relative = layout.workflowPath(name, version);
        byte[] committed = committedWorkflowBytes(relative);
        if (committed == null) {
            return Optional.empty();
        }
        try {
            return Optional.of(readWorkflow(committed));
        } catch (IOException e) {
            throw new RegistryStoreException("Failed to read workflow " + name, e);
        }
    }

    /** Lists all promoted versions of {@code name} from {@code HEAD}, ascending by tree order. */
    List<VersionedWorkflow> workflowVersions(String name) throws RegistryStoreException {
        WorkflowValidation.validateName(name, "workflow.name");
        try {
            return workflowVersions(tipResolver.resolve(), name);
        } catch (IOException e) {
            throw new RegistryStoreException("Failed to list workflow versions for " + name, e);
        }
    }

    /** Lists every workflow name holding at least one promoted version at the active tip, sorted. */
    List<String> workflowNames() throws RegistryStoreException {
        try {
            ObjectId head = tipResolver.resolve();
            List<String> names = new ArrayList<>();
            for (RegistryGitObjects.TreeChild child : RegistryGitObjects.children(
                    repository, head, RegistryLayout.WORKFLOW_VERSIONS_DIR)) {
                if (!child.isTree()) {
                    continue;
                }
                String name = RegistryLayout.decode(child.name());
                if (!workflowVersions(head, name).isEmpty()) {
                    names.add(name);
                }
            }
            return names.stream().sorted().toList();
        } catch (IOException e) {
            throw new RegistryStoreException("Failed to list workflows", e);
        }
    }

    // ---------------------------------------------------------------- config envelopes

    /**
     * Commits a pre-validated configuration envelope under {@code configs/<encoded>.json} and
     * returns the new commit identifier.
     */
    String commitConfig(String name, String envelopeJson, Committer committer) throws IOException {
        ObjectId expectedHead = tipResolver.resolve();
        String path = RegistryLayout.CONFIGS_DIR + "/" + RegistryLayout.encode(name) + ".json";
        return committer.commit(expectedHead, "Put config " + name,
                Map.of(path, Optional.of(envelopeJson.getBytes(StandardCharsets.UTF_8))));
    }

    /** Reads the named configuration envelope JSON from the active tip, when present. */
    Optional<String> config(String name) throws RegistryStoreException {
        RegistryLayout.requireDocumentName(name, "Config");
        String path = RegistryLayout.CONFIGS_DIR + "/" + RegistryLayout.encode(name) + ".json";
        byte[] bytes = headBlobOrThrow("Failed to read config " + name, path);
        return bytes == null
                ? Optional.empty()
                : Optional.of(new String(bytes, StandardCharsets.UTF_8));
    }

    /**
     * Resolves the last commit identifier that touched {@code configs/<encoded>.json}, or empty
     * when no committed configuration document exists at the active tip.
     */
    Optional<String> configVersion(String name) throws RegistryStoreException {
        RegistryLayout.requireDocumentName(name, "Config");
        String path = RegistryLayout.CONFIGS_DIR + "/" + RegistryLayout.encode(name) + ".json";
        if (headBlobOrThrow("Failed to read config version " + name, path) == null) {
            return Optional.empty();
        }
        try {
            ObjectId tip = tipResolver.resolve();
            if (tip == null) {
                return Optional.empty();
            }
            for (var commit : git.log().add(tip).addPath(path).setMaxCount(1).call()) {
                return Optional.of(commit.getName());
            }
            return Optional.empty();
        } catch (Exception e) {
            throw new RegistryStoreException("Failed to read config version " + name, e);
        }
    }

    /** Lists every stored configuration subject from {@code HEAD}, sorted ascending. */
    List<String> configs() throws RegistryStoreException {
        return documentNames(RegistryLayout.CONFIGS_DIR, "Failed to list configs");
    }

    // ---------------------------------------------------------------- internal helpers

    private List<VersionedWorkflow> workflowVersions(ObjectId head, String name)
            throws IOException {
        String dir = RegistryLayout.WORKFLOW_VERSIONS_DIR + "/" + RegistryLayout.encode(name);
        List<VersionedWorkflow> versions = new ArrayList<>();
        for (RegistryGitObjects.TreeChild child
                : RegistryGitObjects.children(repository, head, dir)) {
            if (!child.name().endsWith(".pb") || !child.isBlob()) {
                continue;
            }
            String relative = dir + "/" + child.name();
            byte[] committed = committedWorkflowBytes(head, relative);
            if (committed == null) {
                continue;
            }
            versions.add(readWorkflow(committed));
        }
        return List.copyOf(versions);
    }

    private static VersionedWorkflow readWorkflow(byte[] bytes) throws IOException {
        VersionedWorkflow workflow = VersionedWorkflow.parseFrom(bytes);
        // Stored bytes answer to the same contract as fresh promotions: a corrupted or
        // hand-edited commit fails loudly here instead of serving an invalid workflow.
        WorkflowValidation.validate(workflow);
        return workflow;
    }

    /** The active committed tip, rather than a working-tree file, is the durable boundary. */
    private byte[] committedWorkflowBytes(String relative) {
        try {
            return committedWorkflowBytes(tipResolver.resolve(), relative);
        } catch (IOException e) {
            throw new RegistryStoreException("Failed to verify committed workflow " + relative, e);
        }
    }

    private byte[] committedWorkflowBytes(ObjectId commit, String relative) {
        try {
            return RegistryGitObjects.blob(
                    repository, commit, relative, WorkflowValidation.MAX_WORKFLOW_BYTES);
        } catch (IOException e) {
            throw new RegistryStoreException("Failed to verify committed workflow " + relative, e);
        }
    }

    private byte[] headBlobOrThrow(String message, String path) throws RegistryStoreException {
        try {
            return RegistryGitObjects.blob(repository, tipResolver.resolve(), path);
        } catch (IOException e) {
            throw new RegistryStoreException(message, e);
        }
    }

    private static RegistryStoreException unavailableDescriptors(IOException cause) {
        return new RegistryStoreException("Descriptor repository is unavailable", cause);
    }

    private List<String> documentNames(String dir, String failureMessage) {
        try {
            return RegistryGitObjects.children(repository, tipResolver.resolve(), dir).stream()
                    .filter(child -> child.name().endsWith(".json") && child.isBlob())
                    .map(child -> RegistryLayout.decode(
                            child.name().substring(0, child.name().length() - ".json".length())))
                    .sorted()
                    .toList();
        } catch (IOException e) {
            throw new RegistryStoreException(failureMessage, e);
        }
    }
}
