package ai.protomolt.proto.schema.registry.git;

import ai.protomolt.proto.registry.CompatibilityModes;
import ai.protomolt.proto.registry.DescriptorRegistrationResult;
import ai.protomolt.proto.registry.RegistryStoreException;
import ai.protomolt.proto.registry.SchemaContents;
import ai.protomolt.proto.registry.SchemaReference;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import ai.protomolt.proto.registry.StoredSchema;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.Repository;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.TreeMap;

/**
 * Immutable in-memory schema snapshot built from a single pinned Git commit.
 *
 * <p>Lock-free reads in {@link GitSchemaRegistryStore} query the active {@code RegistryIndex}
 * snapshot directly, while writes load a fresh snapshot from the expected {@code HEAD} commit
 * and validate candidate registrations through {@link #readOnlyView(SchemaRegistryStore)}
 * before publishing the post-commit snapshot.
 */
final class RegistryIndex {

    private final Map<String, SubjectEntry> subjects;
    private final Map<Integer, StoredSchema> byGlobalId;
    private final String globalMode;
    private final int nextGlobalId;

    private record SubjectEntry(
            Map<Integer, StoredSchema> versions,
            Map<Integer, RegistryMetadata.BinaryArtifactRef> binaryArtifacts,
            String mode) {
        private SubjectEntry {
            versions = Map.copyOf(versions);
            binaryArtifacts = Map.copyOf(binaryArtifacts);
        }
    }

    private RegistryIndex(
            Map<String, SubjectEntry> subjects,
            Map<Integer, StoredSchema> byGlobalId,
            String globalMode,
            int nextGlobalId) {
        this.subjects = Map.copyOf(subjects);
        this.byGlobalId = Map.copyOf(byGlobalId);
        this.globalMode = Objects.requireNonNull(globalMode, "globalMode");
        this.nextGlobalId = nextGlobalId;
    }

    /**
     * Reconstructs the complete in-memory schema snapshot from one pinned commit, or returns
     * empty defaults when {@code head} is {@code null} (an unborn branch).
     */
    static RegistryIndex load(Repository repository, ObjectMapper json, ObjectId head)
            throws IOException {
        String globalMode = CompatibilityModes.DEFAULT_GLOBAL;
        int nextGlobalId = 1;
        byte[] registryBytes = RegistryGitObjects.blob(repository, head, RegistryLayout.REGISTRY_FILE);
        if (registryBytes != null) {
            JsonNode node = RegistryMetadata.readMetadata(
                    json, RegistryLayout.REGISTRY_FILE, registryBytes);
            globalMode = RegistryMetadata.readCompatibility(node, RegistryLayout.REGISTRY_FILE);
            JsonNode counter = node.path("nextGlobalId");
            if (!counter.isIntegralNumber() || !counter.canConvertToInt() || counter.intValue() < 1) {
                throw new RegistryStoreException(
                        "Invalid nextGlobalId in " + RegistryLayout.REGISTRY_FILE);
            }
            nextGlobalId = counter.intValue();
        }

        // Subject files of the whole tree in one walk: subjects/<encoded>/<file> -> bytes.
        Map<String, byte[]> files =
                RegistryGitObjects.blobsUnder(repository, head, RegistryLayout.SUBJECTS_DIR);
        Map<String, Map<String, byte[]>> bySubjectDir = new TreeMap<>();
        for (Map.Entry<String, byte[]> file : files.entrySet()) {
            List<String> parts = splitOnSlash(file.getKey());
            if (parts.size() != 3 || !parts.get(0).equals(RegistryLayout.SUBJECTS_DIR)) {
                continue; // the layout is subjects/<encoded>/<file>; anything else is noise
            }
            bySubjectDir.computeIfAbsent(parts.get(1), key -> new TreeMap<>())
                    .put(parts.get(2), file.getValue());
        }

        Map<String, SubjectEntry> subjects = new TreeMap<>();
        Map<Integer, StoredSchema> byGlobalId = new TreeMap<>();
        for (Map.Entry<String, Map<String, byte[]>> subjectDir : bySubjectDir.entrySet()) {
            String subject = RegistryLayout.decode(subjectDir.getKey());
            SubjectEntry entry = loadSubject(
                    json, subject, subjectDir.getKey(), subjectDir.getValue());
            subjects.put(subject, entry);
            entry.versions().values().forEach(s -> byGlobalId.put(s.globalId(), s));
        }
        // Guard against a stale counter after external commits: never reuse a globalId.
        for (int globalId : byGlobalId.keySet()) {
            nextGlobalId = Math.max(nextGlobalId, globalId + 1);
        }
        return new RegistryIndex(subjects, byGlobalId, globalMode, nextGlobalId);
    }

    /** All subjects holding at least one committed version, sorted lexicographically. */
    List<String> subjects() {
        // Map.copyOf drops iteration order; sort on the way out.
        return subjects.entrySet().stream()
                .filter(entry -> !entry.getValue().versions().isEmpty())
                .map(Map.Entry::getKey)
                .sorted()
                .toList();
    }

    /** Committed versions of {@code subject} in ascending order, or empty when unknown. */
    List<Integer> versions(String subject) {
        SubjectEntry entry = subjects.get(subject);
        return entry == null ? List.of() : entry.versions().keySet().stream().sorted().toList();
    }

    /** One committed schema version for {@code subject}, when present. */
    Optional<StoredSchema> version(String subject, int version) {
        SubjectEntry entry = subjects.get(subject);
        return entry == null ? Optional.empty() : Optional.ofNullable(entry.versions().get(version));
    }

    /** Highest committed schema version for {@code subject}, when present. */
    Optional<StoredSchema> latest(String subject) {
        SubjectEntry entry = subjects.get(subject);
        if (entry == null || entry.versions().isEmpty()) {
            return Optional.empty();
        }
        int highest = entry.versions().keySet().stream().mapToInt(Integer::intValue).max().orElseThrow();
        return Optional.of(entry.versions().get(highest));
    }

    /** Schema registered under {@code globalId}, when present. */
    Optional<StoredSchema> byGlobalId(int globalId) {
        return Optional.ofNullable(byGlobalId.get(globalId));
    }

    /** Earliest version of {@code subject} with identical schema text and references. */
    Optional<StoredSchema> findByContent(
            String subject, String schemaText, List<SchemaReference> references) {
        List<SchemaReference> refs = references == null ? List.of() : List.copyOf(references);
        SubjectEntry entry = subjects.get(subject);
        if (entry == null) {
            return Optional.empty();
        }
        return entry.versions().keySet().stream().sorted()
                .map(entry.versions()::get)
                .filter(stored -> SchemaContents.sameContent(stored, schemaText, refs))
                .findFirst();
    }

    /** Earliest version of {@code subject} carrying identical binary descriptor sha256 and entryFile. */
    Optional<StoredSchema> findByBinaryArtifact(
            String subject,
            String descriptorSha256,
            String entryFile) {
        SubjectEntry entry = subjects.get(subject);
        if (entry == null) {
            return Optional.empty();
        }
        for (int v : entry.versions().keySet().stream().sorted().toList()) {
            RegistryMetadata.BinaryArtifactRef ref = entry.binaryArtifacts().get(v);
            if (ref != null
                    && ref.descriptorSha256().equals(descriptorSha256)
                    && ref.entryFile().equals(entryFile)) {
                return Optional.ofNullable(entry.versions().get(v));
            }
        }
        return Optional.empty();
    }

    /** Optional preserved binary descriptor metadata for {@code subject} at {@code version}. */
    Optional<RegistryMetadata.BinaryArtifactRef> binaryArtifactRef(String subject, int version) {
        SubjectEntry entry = subjects.get(subject);
        return entry == null
                ? Optional.empty()
                : Optional.ofNullable(entry.binaryArtifacts().get(version));
    }

    /** Resolves the preserved binary descriptor artifact for {@code subject} at {@code version}. */
    Optional<DescriptorRegistrationResult.Artifact> versionDescriptorArtifact(
            String subject,
            int version,
            SchemaRegistryStore descriptorSource) {
        Optional<RegistryMetadata.BinaryArtifactRef> ref = binaryArtifactRef(subject, version);
        if (ref.isEmpty()) {
            return Optional.empty();
        }
        RegistryMetadata.BinaryArtifactRef meta = ref.get();
        return descriptorSource.descriptorSet(meta.descriptorSha256())
                .map(bytes -> new DescriptorRegistrationResult.Artifact(
                        meta.entryFile(),
                        meta.descriptorSha256(),
                        meta.canonicalFingerprint(),
                        bytes));
    }

    /** Per-subject compatibility mode, or empty when the global mode applies. */
    Optional<String> compatibilityMode(String subject) {
        SubjectEntry entry = subjects.get(subject);
        return entry == null ? Optional.empty() : Optional.ofNullable(entry.mode());
    }

    /** Global compatibility mode from {@code registry.json} (or default when unborn). */
    String globalMode() {
        return globalMode;
    }

    /** Monotonic next store-wide schema identifier to allocate on registration. */
    int nextGlobalId() {
        return nextGlobalId;
    }

    /**
     * Returns a read-only {@link SchemaRegistryStore} view over this pinned snapshot so
     * reference verification, write-gate enforcement, and candidate compilation run against
     * pre-commit state without exposing uncommitted state to concurrent readers.
     */
    SchemaRegistryStore readOnlyView(SchemaRegistryStore descriptorSource) {
        Objects.requireNonNull(descriptorSource, "descriptorSource");
        return new ReadOnlyView(descriptorSource);
    }

    private static SubjectEntry loadSubject(
            ObjectMapper json, String subject, String encodedDir, Map<String, byte[]> files)
            throws IOException {
        TreeMap<Integer, StoredSchema> versions = new TreeMap<>();
        TreeMap<Integer, RegistryMetadata.BinaryArtifactRef> binaryArtifacts = new TreeMap<>();
        String mode = null;
        byte[] config = files.get(RegistryLayout.CONFIG_FILE);
        if (config != null) {
            String source = RegistryLayout.SUBJECTS_DIR + "/" + encodedDir + "/"
                    + RegistryLayout.CONFIG_FILE;
            mode = RegistryMetadata.readCompatibility(
                    RegistryMetadata.readMetadata(json, source, config), source);
        }
        for (Map.Entry<String, byte[]> file : files.entrySet()) {
            int version = RegistryLayout.versionNumber(file.getKey());
            if (version < 0) {
                continue;
            }
            String schemaText = new String(file.getValue(), StandardCharsets.UTF_8);
            String metaFile = "v" + version + ".json";
            byte[] metaBytes = files.get(metaFile);
            if (metaBytes == null) {
                throw new RegistryStoreException("Missing metadata for " + subject + " v" + version);
            }
            String metaSource = RegistryLayout.SUBJECTS_DIR + "/" + encodedDir + "/" + metaFile;
            JsonNode meta = json.readTree(new String(metaBytes, StandardCharsets.UTF_8));
            versions.put(version, RegistryMetadata.storedSchema(subject, version, schemaText, meta));
            RegistryMetadata.binaryArtifactRefOf(meta, metaSource)
                    .ifPresent(ref -> binaryArtifacts.put(version, ref));
        }
        return new SubjectEntry(versions, binaryArtifacts, mode);
    }

    /**
     * Splits a repository-relative path on {@code '/'} without regular expressions: one entry
     * per segment, with trailing empty segments dropped and all others retained.
     */
    private static List<String> splitOnSlash(String path) {
        List<String> parts = new ArrayList<>();
        int start = 0;
        int slash;
        while ((slash = path.indexOf('/', start)) >= 0) {
            parts.add(path.substring(start, slash));
            start = slash + 1;
        }
        parts.add(path.substring(start));
        int end = parts.size();
        while (end > 0 && parts.get(end - 1).isEmpty()) {
            end--;
        }
        return parts.subList(0, end);
    }

    private final class ReadOnlyView implements SchemaRegistryStore {

        private final SchemaRegistryStore descriptorSource;

        private ReadOnlyView(SchemaRegistryStore descriptorSource) {
            this.descriptorSource = descriptorSource;
        }

        @Override
        public List<String> subjects() {
            return RegistryIndex.this.subjects();
        }

        @Override
        public List<Integer> versions(String subject) {
            return RegistryIndex.this.versions(subject);
        }

        @Override
        public Optional<StoredSchema> version(String subject, int version) {
            return RegistryIndex.this.version(subject, version);
        }

        @Override
        public Optional<StoredSchema> latest(String subject) {
            return RegistryIndex.this.latest(subject);
        }

        @Override
        public Optional<StoredSchema> byGlobalId(int globalId) {
            return RegistryIndex.this.byGlobalId(globalId);
        }

        @Override
        public boolean supportsDescriptorSets() {
            return descriptorSource.supportsDescriptorSets();
        }

        @Override
        public Optional<ByteString> descriptorSet(String fingerprint) {
            return descriptorSource.descriptorSet(fingerprint);
        }

        @Override
        public Optional<DescriptorRegistrationResult.Artifact> versionDescriptorArtifact(
                String subject,
                int version) {
            return RegistryIndex.this.versionDescriptorArtifact(subject, version, descriptorSource);
        }

        @Override
        public Optional<StoredSchema> findByContent(
                String subject, String schemaText, List<SchemaReference> references) {
            return RegistryIndex.this.findByContent(subject, schemaText, references);
        }

        @Override
        public Optional<String> compatibilityMode(String subject) {
            return RegistryIndex.this.compatibilityMode(subject);
        }

        @Override
        public String globalCompatibilityMode() {
            return RegistryIndex.this.globalMode();
        }

        @Override
        public StoredSchema register(
                String subject, String schemaText, List<SchemaReference> references) {
            throw new UnsupportedOperationException("IndexView is read-only");
        }

        @Override
        public void setCompatibilityMode(String subject, String mode) {
            throw new UnsupportedOperationException("IndexView is read-only");
        }

        @Override
        public void setGlobalCompatibilityMode(String mode) {
            throw new UnsupportedOperationException("IndexView is read-only");
        }

        @Override
        public void close() {
            // Read-only view over an in-memory snapshot.
        }
    }
}
