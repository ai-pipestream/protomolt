package ai.protomolt.proto.schema.registry.git;

import ai.protomolt.proto.registry.CompatibilityModes;
import ai.protomolt.proto.registry.DescriptorRegistrationResult;
import ai.protomolt.proto.registry.DescriptorSetArtifacts;
import ai.protomolt.proto.registry.DocumentationScore;
import ai.protomolt.proto.registry.RegistryStoreException;
import ai.protomolt.proto.registry.SchemaReference;
import ai.protomolt.proto.registry.StoredSchema;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Package-private metadata JSON transformations for {@link GitSchemaRegistryStore}:
 * the per-version metadata document, the global registry document, and the
 * checked reads of both.
 *
 * <p>Pure document/model transformations only: content comes from committed
 * objects ({@link RegistryGitObjects}), and locking and commits stay in
 * {@link GitSchemaRegistryStore}, so the JSON shapes here are the store's
 * persisted formats and must not drift.
 */
final class RegistryMetadata {

    private RegistryMetadata() {}

    /** Optional binary descriptor-set linkage persisted inside {@code v<N>.json}. */
    record BinaryArtifactRef(
            String entryFile,
            String descriptorSha256,
            String canonicalFingerprint) {

        /**
         * The artifact this linkage names, given what storage holds under its fingerprint.
         *
         * @throws RegistryStoreException when {@code bytes} is empty: the version is recorded as
         *                                binary, so absent bytes are damage, not a text version
         */
        DescriptorRegistrationResult.Artifact artifact(
                String subject, int version, Optional<ByteString> bytes) {
            return new DescriptorRegistrationResult.Artifact(
                    entryFile,
                    descriptorSha256,
                    canonicalFingerprint,
                    bytes.orElseThrow(() -> new RegistryStoreException(
                            "Subject '" + subject + "' version " + version
                                    + " records binary descriptor " + descriptorSha256
                                    + ", but its bytes are missing")));
        }
    }

    /** Committed operation ledger document under {@code operations/<encoded>.json}. */
    record CommittedOperation(
            String operationId,
            String subject,
            String entryFile,
            String descriptorSha256,
            int version) {
    }

    /** The {@code v<N>.json} metadata document for one stored schema version. */
    static String metadataJson(ObjectMapper json, StoredSchema stored) {
        return metadataJson(json, stored, null);
    }

    /** The {@code v<N>.json} metadata document with optional preserved binary descriptor linkage. */
    static String metadataJson(
            ObjectMapper json,
            StoredSchema stored,
            BinaryArtifactRef binaryRef) {
        ObjectNode node = json.createObjectNode()
                .put("globalId", stored.globalId())
                .put("contentHash", stored.contentHash());
        stored.documentationScore().ifPresent(score -> node.putObject("documentationScore")
                .put("documented", score.documented())
                .put("eligible", score.eligible())
                .put("owner", score.owner())
                .put("license", score.license())
                .put("versionNotes", score.versionNotes())
                .put("reusedBy", score.reusedBy())
                .put("total", score.total()));
        ArrayNode array = node.putArray("references");
        for (SchemaReference reference : stored.references()) {
            array.addObject()
                    .put("name", reference.name())
                    .put("subject", reference.subject())
                    .put("version", reference.version());
        }
        if (binaryRef != null) {
            node.put("entryFile", binaryRef.entryFile())
                    .put("descriptorSha256", binaryRef.descriptorSha256())
                    .put("canonicalFingerprint", binaryRef.canonicalFingerprint());
        }
        return node.toPrettyString();
    }

    /** Serializes one committed operation record for {@code operations/<encoded>.json}. */
    static String operationJson(ObjectMapper json, CommittedOperation op) {
        ObjectNode node = json.createObjectNode()
                .put("operationId", op.operationId())
                .put("subject", op.subject())
                .put("entryFile", op.entryFile())
                .put("descriptorSha256", op.descriptorSha256())
                .put("version", op.version());
        return node.toPrettyString();
    }

    /** Reads and validates a committed operation record from {@code operations/<encoded>.json}. */
    static CommittedOperation readOperation(ObjectMapper json, String source, byte[] bytes) {
        JsonNode node = readMetadata(json, source, bytes);
        String operationId = node.path("operationId").asText("");
        String subject = node.path("subject").asText("");
        String entryFile = node.path("entryFile").asText("");
        String sha256 = node.path("descriptorSha256").asText("");
        int version = node.path("version").asInt(-1);
        if (operationId.isBlank() || subject.isBlank() || entryFile.isBlank() || version < 1) {
            throw new RegistryStoreException("Invalid operation metadata in " + source);
        }
        try {
            DescriptorSetArtifacts.requireFingerprint(sha256);
        } catch (IllegalArgumentException e) {
            throw new RegistryStoreException("Invalid operation fingerprint in " + source, e);
        }
        return new CommittedOperation(operationId, subject, entryFile, sha256, version);
    }

    /** The global {@code registry.json} document: compatibility mode plus id counter. */
    static String registryJson(ObjectMapper json, String globalMode, int nextGlobalId) {
        ObjectNode node = json.createObjectNode()
                .put("compatibility", globalMode)
                .put("nextGlobalId", nextGlobalId);
        return node.toPrettyString();
    }

    /** Reads one metadata document from committed bytes, requiring a JSON object at its root. */
    static JsonNode readMetadata(ObjectMapper json, String source, byte[] bytes) {
        try {
            JsonNode node = json.readTree(new String(bytes, StandardCharsets.UTF_8));
            if (node == null || !node.isObject()) {
                throw new RegistryStoreException("Expected a metadata object in " + source);
            }
            return node;
        } catch (IOException e) {
            throw new RegistryStoreException("Cannot read registry metadata " + source, e);
        }
    }

    /** The validated {@code compatibility} value of a metadata document. */
    static String readCompatibility(JsonNode node, String source) {
        JsonNode value = node.path("compatibility");
        if (!value.isTextual() || !CompatibilityModes.isValid(value.textValue())) {
            throw new RegistryStoreException("Invalid compatibility policy in " + source);
        }
        return value.textValue();
    }

    /** The schema references recorded in one version's metadata document. */
    static List<SchemaReference> referencesOf(JsonNode meta) {
        List<SchemaReference> references = new ArrayList<>();
        for (JsonNode reference : meta.path("references")) {
            references.add(new SchemaReference(
                    reference.path("name").asText(),
                    reference.path("subject").asText(),
                    reference.path("version").asInt()));
        }
        return references;
    }

    /** One stored schema version assembled from its schema text and metadata document. */
    static StoredSchema storedSchema(String subject, int version, String schemaText, JsonNode meta) {
        return new StoredSchema(subject, version,
                meta.path("globalId").asInt(), schemaText, referencesOf(meta),
                meta.path("contentHash").asText(), readScore(meta, subject, version));
    }

    private static Optional<DocumentationScore> readScore(JsonNode meta, String subject, int version) {
        JsonNode node = meta.get("documentationScore");
        if (node == null) {
            return Optional.empty();
        }
        try {
            var score = new DocumentationScore(
                    scoreCount(node, "documented"), scoreCount(node, "eligible"),
                    scoreFlag(node, "owner"), scoreFlag(node, "license"),
                    scoreFlag(node, "versionNotes"), scoreCount(node, "reusedBy"));
            if (scoreCount(node, "total") != score.total()) {
                throw new IllegalArgumentException("Score total disagrees with its breakdown");
            }
            return Optional.of(score);
        } catch (IllegalArgumentException e) {
            throw new RegistryStoreException(
                    "Invalid documentation score for " + subject + " version " + version, e);
        }
    }

    private static int scoreCount(JsonNode node, String name) {
        var value = node.path(name);
        if (!value.isIntegralNumber() || !value.canConvertToInt()) {
            throw new IllegalArgumentException("Expected integer for " + name);
        }
        return value.intValue();
    }

    private static boolean scoreFlag(JsonNode node, String name) {
        var value = node.path(name);
        if (!value.isBoolean()) {
            throw new IllegalArgumentException("Expected boolean for " + name);
        }
        return value.booleanValue();
    }

    /** Extracts optional preserved binary descriptor linkage from {@code v<N>.json}. */
    static Optional<BinaryArtifactRef> binaryArtifactRefOf(JsonNode meta, String source) {
        JsonNode shaNode = meta.get("descriptorSha256");
        if (shaNode == null || shaNode.isNull() || shaNode.asText("").isBlank()) {
            return Optional.empty();
        }
        String sha = shaNode.asText();
        String entryFile = meta.path("entryFile").asText("");
        String canonical = meta.path("canonicalFingerprint").asText(sha);
        if (entryFile.isBlank()) {
            throw new RegistryStoreException("Missing entryFile in binary metadata " + source);
        }
        try {
            DescriptorSetArtifacts.requireFingerprint(sha);
            DescriptorSetArtifacts.requireFingerprint(canonical);
        } catch (IllegalArgumentException e) {
            throw new RegistryStoreException("Invalid binary fingerprint in " + source, e);
        }
        return Optional.of(new BinaryArtifactRef(entryFile, sha, canonical));
    }
}
