package ai.protomolt.proto.schema.registry.git;

import ai.protomolt.proto.registry.BinaryDescriptorValidator;
import ai.protomolt.proto.registry.DescriptorRegistrationRequest;
import ai.protomolt.proto.registry.DescriptorRegistrationResult;
import ai.protomolt.proto.registry.DescriptorSetArtifacts;
import ai.protomolt.proto.registry.OperationConflictException;
import ai.protomolt.proto.registry.RegistrationSupport;
import ai.protomolt.proto.registry.RegistryStoreException;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import ai.protomolt.proto.registry.StoredSchema;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.Repository;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Package-private atomic Git persistence and operation-ledger replay for binary
 * {@code FileDescriptorSet} registrations on {@link GitSchemaRegistryStore}.
 *
 * <p>All paths touched by a registration (the content-addressed descriptor blob, subject version
 * {@code .proto} and {@code .json} metadata, global {@code registry.json} counter, and optional
 * {@code operations/<encoded>.json} ledger record) commit atomically in a single compare-and-swap
 * ref update against {@code expectedHead}.</p>
 */
final class RegistryBinaryRegistrations {

    /** Dependencies from the owning {@link GitSchemaRegistryStore}. */
    record Context(
            Repository repository,
            RegistryLayout layout,
            ObjectMapper json,
            SchemaRegistryStore.WriteGate writeGate,
            RegistryDocuments.Committer committer) {
    }

    /** Committed or replayed registration result plus the active post-operation {@link RegistryIndex}. */
    record Outcome(RegistryIndex index, DescriptorRegistrationResult result) {
    }

    private RegistryBinaryRegistrations() {
    }

    static Outcome register(
            Context ctx,
            SchemaRegistryStore owner,
            DescriptorRegistrationRequest request) throws IOException {
        return register(
                ctx,
                RegistryGitObjects.headCommit(ctx.repository()),
                owner,
                request);
    }

    static Outcome register(
            Context ctx,
            ObjectId expectedHead,
            SchemaRegistryStore owner,
            DescriptorRegistrationRequest request) throws IOException {
        Objects.requireNonNull(ctx, "ctx");
        Objects.requireNonNull(owner, "owner");
        Objects.requireNonNull(request, "request");

        if (!request.operationId().isEmpty()) {
            String opPath = ctx.layout().operationRelPath(request.operationId());
            byte[] opBytes = RegistryGitObjects.blob(ctx.repository(), expectedHead, opPath);
            if (opBytes != null) {
                RegistryMetadata.CommittedOperation existingOp =
                        RegistryMetadata.readOperation(ctx.json(), opPath, opBytes);
                return verifyAndReplay(ctx, expectedHead, request, existingOp);
            }
        }

        BinaryDescriptorValidator.ValidatedDescriptorSet validated =
                BinaryDescriptorValidator.validate(
                        request.subject(), request.descriptorSet(), request.entryFile());
        DescriptorRegistrationResult.Artifact artifact = validated.artifact();

        RegistryIndex fresh = RegistryIndex.load(ctx.repository(), ctx.json(), expectedHead);
        Optional<StoredSchema> existingVersion = fresh.findByBinaryArtifact(
                request.subject(), artifact.descriptorSha256(), artifact.entryFile());
        if (existingVersion.isPresent()) {
            StoredSchema matched = existingVersion.get();
            RegistryIndex activeIndex = fresh;
            if (!request.operationId().isEmpty()) {
                activeIndex = commitOperationOnly(ctx, expectedHead, request, artifact, matched);
            }
            return new Outcome(
                    activeIndex,
                    new DescriptorRegistrationResult(
                            matched, artifact, request.operationId(), true));
        }

        SchemaRegistryStore view = fresh.readOnlyView(owner);
        List<StoredSchema> history = RegistrationSupport.history(view, request.subject());
        RegistrationSupport.enforceDescriptorWriteGate(
                ctx.writeGate(), view, request.subject(), history, validated);

        var score = RegistrationSupport.scoreBinary(view, request.subject(), validated);
        int version = history.isEmpty() ? 1 : history.getLast().version() + 1;
        StoredSchema stored = new StoredSchema(
                request.subject(),
                version,
                fresh.nextGlobalId(),
                validated.entrySchemaText(),
                List.of(),
                artifact.descriptorSha256(), Optional.of(score));

        PendingCommit pending = new PendingCommit(expectedHead, fresh, request, artifact, stored);
        Map<String, Optional<byte[]>> changes = buildAtomicCommitChanges(ctx, pending);
        String commitId = ctx.committer().commit(
                expectedHead,
                "Register binary descriptor " + request.subject() + " v" + version,
                changes);
        RegistryIndex committed = RegistryIndex.load(
                ctx.repository(), ctx.json(), ObjectId.fromString(commitId));
        return new Outcome(
                committed,
                new DescriptorRegistrationResult(
                        stored, artifact, request.operationId(), false));
    }

    private record PendingCommit(
            ObjectId expectedHead,
            RegistryIndex fresh,
            DescriptorRegistrationRequest request,
            DescriptorRegistrationResult.Artifact artifact,
            StoredSchema stored) {
    }

    /**
     * Checks that {@code request} repeats the registration {@code existingOp} recorded: same
     * subject, same bytes, same resolved entry file.
     *
     * @throws OperationConflictException when any of them differs
     */
    static void requireSameIntent(
            RegistryMetadata.CommittedOperation existingOp,
            DescriptorRegistrationRequest request) {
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
    }

    private static Outcome verifyAndReplay(
            Context ctx,
            ObjectId expectedHead,
            DescriptorRegistrationRequest request,
            RegistryMetadata.CommittedOperation existingOp) throws IOException {
        requireSameIntent(existingOp, request);

        RegistryIndex fresh = RegistryIndex.load(ctx.repository(), ctx.json(), expectedHead);
        StoredSchema stored = fresh.version(existingOp.subject(), existingOp.version())
                .orElseThrow(() -> new RegistryStoreException(
                        "Committed operation '" + existingOp.operationId()
                                + "' references missing version " + existingOp.version()));
        RegistryMetadata.BinaryArtifactRef ref =
                fresh.binaryArtifactRef(existingOp.subject(), existingOp.version())
                        .orElseThrow(() -> new RegistryStoreException(
                                "Committed operation '" + existingOp.operationId()
                                        + "' references non-binary version "
                                        + existingOp.version()));
        ByteString bytes = loadCommittedDescriptor(ctx, expectedHead, ref.descriptorSha256());
        DescriptorRegistrationResult.Artifact artifact = new DescriptorRegistrationResult.Artifact(
                ref.entryFile(),
                ref.descriptorSha256(),
                ref.canonicalFingerprint(),
                bytes);
        return new Outcome(
                fresh,
                new DescriptorRegistrationResult(stored, artifact, existingOp.operationId(), true));
    }

    private static ByteString loadCommittedDescriptor(
            Context ctx,
            ObjectId commit,
            String sha256) throws IOException {
        String relPath = ctx.layout().descriptorRelPath(sha256);
        byte[] raw = RegistryGitObjects.blob(
                ctx.repository(), commit, relPath, DescriptorSetArtifacts.MAX_BYTES);
        if (raw == null) {
            throw new RegistryStoreException(
                    "Missing committed descriptor blob for fingerprint " + sha256);
        }
        ByteString bytes = ByteString.copyFrom(raw);
        DescriptorSetArtifacts.validate(sha256, bytes);
        return bytes;
    }

    private static RegistryIndex commitOperationOnly(
            Context ctx,
            ObjectId expectedHead,
            DescriptorRegistrationRequest request,
            DescriptorRegistrationResult.Artifact artifact,
            StoredSchema matched) throws IOException {
        String opPath = ctx.layout().operationRelPath(request.operationId());
        RegistryMetadata.CommittedOperation record = new RegistryMetadata.CommittedOperation(
                request.operationId(),
                request.subject(),
                artifact.entryFile(),
                artifact.descriptorSha256(),
                matched.version());
        String commitId = ctx.committer().commit(
                expectedHead,
                "Record binary descriptor operation " + request.operationId(),
                Map.of(opPath, Optional.of(
                        RegistryMetadata.operationJson(ctx.json(), record)
                                .getBytes(StandardCharsets.UTF_8))));
        return RegistryIndex.load(ctx.repository(), ctx.json(), ObjectId.fromString(commitId));
    }

    private static Map<String, Optional<byte[]>> buildAtomicCommitChanges(
            Context ctx,
            PendingCommit pending) throws IOException {
        DescriptorRegistrationRequest request = pending.request();
        DescriptorRegistrationResult.Artifact artifact = pending.artifact();
        StoredSchema stored = pending.stored();
        RegistryMetadata.BinaryArtifactRef binaryRef = new RegistryMetadata.BinaryArtifactRef(
                artifact.entryFile(),
                artifact.descriptorSha256(),
                artifact.canonicalFingerprint());
        Map<String, Optional<byte[]>> changes = new TreeMap<>();
        String subjectDir = ctx.layout().subjectDir(request.subject());
        String protoPath = subjectDir + "/v" + stored.version() + ".proto";
        String metaPath = subjectDir + "/v" + stored.version() + ".json";
        changes.put(protoPath, Optional.of(stored.schemaText().getBytes(StandardCharsets.UTF_8)));
        changes.put(metaPath, Optional.of(
                RegistryMetadata.metadataJson(ctx.json(), stored, binaryRef)
                        .getBytes(StandardCharsets.UTF_8)));
        changes.put(RegistryLayout.REGISTRY_FILE, Optional.of(
                RegistryMetadata.registryJson(
                                ctx.json(),
                                pending.fresh().globalMode(),
                                pending.fresh().nextGlobalId() + 1)
                        .getBytes(StandardCharsets.UTF_8)));

        String descriptorPath = ctx.layout().descriptorRelPath(artifact.descriptorSha256());
        byte[] existingDescriptor = RegistryGitObjects.blob(
                ctx.repository(),
                pending.expectedHead(),
                descriptorPath,
                DescriptorSetArtifacts.MAX_BYTES);
        if (existingDescriptor == null) {
            changes.put(descriptorPath, Optional.of(artifact.descriptorSet().toByteArray()));
        } else {
            DescriptorSetArtifacts.validate(
                    artifact.descriptorSha256(), ByteString.copyFrom(existingDescriptor));
        }

        if (!request.operationId().isEmpty()) {
            String opPath = ctx.layout().operationRelPath(request.operationId());
            RegistryMetadata.CommittedOperation opRecord = new RegistryMetadata.CommittedOperation(
                    request.operationId(),
                    request.subject(),
                    artifact.entryFile(),
                    artifact.descriptorSha256(),
                    stored.version());
            changes.put(opPath, Optional.of(
                    RegistryMetadata.operationJson(ctx.json(), opRecord)
                            .getBytes(StandardCharsets.UTF_8)));
        }
        return changes;
    }
}
