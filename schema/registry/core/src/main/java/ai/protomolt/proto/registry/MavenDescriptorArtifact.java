package ai.protomolt.proto.registry;

import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoCompilationException;
import ai.protomolt.proto.sources.ProtoSource;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import com.fasterxml.jackson.core.util.DefaultIndenter;
import com.fasterxml.jackson.core.util.DefaultPrettyPrinter;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.LocalDateTime;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeMap;
import java.util.zip.CRC32;
import java.util.zip.ZipEntry;
import java.util.zip.ZipOutputStream;

/**
 * Bit-for-bit reproducible Maven descriptor artifact built from registered protobuf subjects or a
 * validated {@link FileDescriptorSet}.
 *
 * <p>Packages both the {@code .proto} source files at their canonical import paths (so
 * {@code MavenProtoGatherer} and {@code JarProtoGatherer} resolve them directly) and the canonical
 * binary {@code FileDescriptorSet} at {@link #DESCRIPTOR_SET_ENTRY} alongside deterministic
 * provenance metadata at {@link #METADATA_ENTRY} and {@link #MANIFEST_ENTRY}.</p>
 */
public final class MavenDescriptorArtifact {

    /** Canonical JAR manifest entry path. */
    public static final String MANIFEST_ENTRY = "META-INF/MANIFEST.MF";
    /** Canonical binary {@link FileDescriptorSet} entry path inside the published JAR. */
    public static final String DESCRIPTOR_SET_ENTRY = "META-INF/protomolt/descriptor-set.pb";
    /** Canonical provenance JSON entry path inside the published JAR. */
    public static final String METADATA_ENTRY = "META-INF/protomolt/descriptor-metadata.json";

    private static final LocalDateTime FIXED_ZIP_TIME = LocalDateTime.of(2020, 1, 1, 0, 0, 0);
    private static final ObjectMapper CANONICAL_JSON = createCanonicalMapper();
    private static final ProtoSourceCompiler COMPILER = new ProtoSourceCompiler();

    /**
     * Provenance record for one registry subject version included in a published Maven artifact.
     *
     * @param subject     registry subject name
     * @param version     1-based registry subject version, or {@link #UNREGISTERED} for a
     *                    descriptor set packaged without being registered
     * @param contentHash subject version content hash recorded in the registry, or the
     *                    descriptor set's SHA-256 when unregistered
     */
    public record SubjectProvenance(String subject, int version, String contentHash) {

        /** Version of a descriptor set packaged directly, never registered under the subject. */
        public static final int UNREGISTERED = 0;

        public SubjectProvenance {
            RegistrationSupport.requireSubject(subject);
            if (version < UNREGISTERED) {
                throw new IllegalArgumentException(
                        "version must be positive, or 0 when unregistered");
            }
            Objects.requireNonNull(contentHash, "contentHash");
        }

        /** Whether this subject version exists in a registry. */
        public boolean registered() {
            return version != UNREGISTERED;
        }
    }

    private final MavenCoordinate coordinate;
    private final ByteString descriptorSetBytes;
    private final String descriptorSha256;
    private final String canonicalFingerprint;
    private final List<SubjectProvenance> subjects;
    private final Map<String, String> protoFiles;
    private final ByteString jarBytes;
    private final String jarSha256;
    private final String jarSha1;
    private final String jarMd5;
    private final String pomXml;
    private final String pomSha256;
    private final String pomSha1;
    private final String pomMd5;

    private MavenDescriptorArtifact(
            MavenCoordinate coordinate,
            ByteString descriptorSetBytes,
            String canonicalFingerprint,
            List<SubjectProvenance> subjects,
            Map<String, String> protoFiles) {
        this.coordinate = Objects.requireNonNull(coordinate, "coordinate");
        this.descriptorSetBytes = Objects.requireNonNull(descriptorSetBytes, "descriptorSetBytes");
        this.descriptorSha256 = sha256(descriptorSetBytes.toByteArray());
        this.canonicalFingerprint =
                Objects.requireNonNull(canonicalFingerprint, "canonicalFingerprint");
        this.subjects = List.copyOf(subjects);
        this.protoFiles = Collections.unmodifiableMap(new TreeMap<>(protoFiles));

        JarInputs inputs = new JarInputs(
                coordinate,
                this.descriptorSetBytes.toByteArray(),
                this.descriptorSha256,
                this.canonicalFingerprint,
                this.subjects,
                this.protoFiles);
        byte[] builtJar = buildDeterministicJar(inputs);
        this.jarBytes = ByteString.copyFrom(builtJar);
        this.jarSha256 = sha256(builtJar);
        this.jarSha1 = digest("SHA-1", builtJar);
        this.jarMd5 = digest("MD5", builtJar);

        this.pomXml = buildDeterministicPom(coordinate);
        byte[] pomBytes = this.pomXml.getBytes(StandardCharsets.UTF_8);
        this.pomSha256 = sha256(pomBytes);
        this.pomSha1 = digest("SHA-1", pomBytes);
        this.pomMd5 = digest("MD5", pomBytes);
    }

    /** Builds a reproducible Maven artifact from the latest version of {@code subject}. */
    public static MavenDescriptorArtifact fromSubject(
            SchemaRegistryStore store,
            MavenCoordinate coordinate,
            String subject) {
        Objects.requireNonNull(store, "store");
        RegistrationSupport.requireSubject(subject);
        StoredSchema latest = store.latest(subject)
                .orElseThrow(() -> new IllegalArgumentException(
                        "Subject '" + subject + "' does not exist in store"));
        return fromSubjectVersion(store, coordinate, subject, latest.version());
    }

    /** Builds a reproducible Maven artifact from an explicit {@code version} of {@code subject}. */
    public static MavenDescriptorArtifact fromSubjectVersion(
            SchemaRegistryStore store,
            MavenCoordinate coordinate,
            String subject,
            int version) {
        Objects.requireNonNull(store, "store");
        RegistrationSupport.requireSubject(subject);
        return fromSubjectVersions(store, coordinate, Map.of(subject, version));
    }

    /** Builds a reproducible Maven artifact bundling the latest versions of {@code subjects}. */
    public static MavenDescriptorArtifact fromSubjects(
            SchemaRegistryStore store,
            MavenCoordinate coordinate,
            Collection<String> subjects) {
        Objects.requireNonNull(store, "store");
        Objects.requireNonNull(subjects, "subjects");
        if (subjects.isEmpty()) {
            throw new IllegalArgumentException("At least one subject is required");
        }
        Map<String, Integer> versions = new TreeMap<>();
        for (String subject : subjects) {
            RegistrationSupport.requireSubject(subject);
            StoredSchema latest = store.latest(subject)
                    .orElseThrow(() -> new IllegalArgumentException(
                            "Subject '" + subject + "' does not exist in store"));
            versions.put(subject, latest.version());
        }
        return fromSubjectVersions(store, coordinate, versions);
    }

    /**
     * Builds a reproducible Maven artifact from explicit {@code subject -> version} mappings,
     * including all transitive schema references in deterministic order. A target version that
     * another target references is packaged once, under the import path the reference names;
     * under its own synthesized file name as well, its types would be defined twice.
     */
    public static MavenDescriptorArtifact fromSubjectVersions(
            SchemaRegistryStore store,
            MavenCoordinate coordinate,
            Map<String, Integer> subjectVersions) {
        Objects.requireNonNull(store, "store");
        Objects.requireNonNull(coordinate, "coordinate");
        Objects.requireNonNull(subjectVersions, "subjectVersions");
        if (subjectVersions.isEmpty()) {
            throw new IllegalArgumentException("At least one subject version is required");
        }

        TreeMap<String, Integer> sortedTargets = new TreeMap<>(subjectVersions);
        List<SubjectProvenance> provenance = new ArrayList<>(sortedTargets.size());
        TreeMap<String, String> mergedProtos = new TreeMap<>();
        Set<SubjectVersion> referenced = sortedTargets.size() == 1
                ? Set.of() : referencedVersions(store, sortedTargets);
        DescriptorRegistrationResult.Artifact singleBinary = null;

        for (Map.Entry<String, Integer> target : sortedTargets.entrySet()) {
            String subject = target.getKey();
            int version = Objects.requireNonNull(target.getValue(), "version");
            RegistrationSupport.requireSubject(subject);
            StoredSchema stored = store.version(subject, version)
                    .orElseThrow(() -> new IllegalArgumentException(
                            "Subject '" + subject + "' version " + version + " not found"));
            provenance.add(new SubjectProvenance(subject, version, stored.contentHash()));

            if (sortedTargets.size() == 1) {
                Optional<DescriptorRegistrationResult.Artifact> preserved =
                        store.versionDescriptorArtifact(subject, version);
                if (preserved.isPresent() && stored.references().isEmpty()) {
                    singleBinary = preserved.get();
                }
            }

            StoredSchemaSources.Resolved root = StoredSchemaSources.resolve(store, stored);
            ProtoSourceSet resolved = root.sources();
            boolean packagedByReference = referenced.contains(new SubjectVersion(subject, version));
            for (String path : resolved.paths()) {
                if (packagedByReference && path.equals(root.rootPath())) {
                    continue;
                }
                validateSafeProtoEntryPath(subject, path);
                ProtoSource source = resolved.get(path).orElseThrow();
                String prior = mergedProtos.putIfAbsent(path, source.content());
                if (prior != null && !prior.equals(source.content())) {
                    throw new InvalidSchemaException(
                            subject,
                            "Conflicting .proto source definitions for import path '" + path + "'");
                }
            }
        }

        if (singleBinary != null) {
            BinaryDescriptorValidator.ValidatedDescriptorSet validated =
                    BinaryDescriptorValidator.validate(
                            provenance.getFirst().subject(),
                            singleBinary.descriptorSet(),
                            singleBinary.entryFile());
            FileDescriptorSet canonicalSet = topologicallyOrdered(validated.parsedSet());
            return new MavenDescriptorArtifact(
                    coordinate,
                    canonicalSet.toByteString(),
                    DescriptorFingerprints.fingerprint(canonicalSet),
                    provenance,
                    mergedProtos);
        }

        ProtoSourceSet.Builder sourceBuilder = ProtoSourceSet.builder();
        mergedProtos.forEach((path, content) ->
                sourceBuilder.add(path, content, "maven:" + coordinate.toCanonicalString()));
        CompiledProtos compiled;
        try {
            compiled = COMPILER.compile(sourceBuilder.build());
        } catch (ProtoCompilationException e) {
            throw new InvalidSchemaException(
                    provenance.getFirst().subject(), e.getMessage(), e);
        }
        FileDescriptorSet canonicalSet = topologicallyOrdered(compiled.descriptorSet());
        return new MavenDescriptorArtifact(
                coordinate,
                canonicalSet.toByteString(),
                DescriptorFingerprints.fingerprint(canonicalSet),
                provenance,
                mergedProtos);
    }

    private record SubjectVersion(String subject, int version) {
    }

    /** Every subject version the targets reference, directly or through other references. */
    private static Set<SubjectVersion> referencedVersions(
            SchemaRegistryStore store, Map<String, Integer> targets) {
        ArrayDeque<SchemaReference> pending = new ArrayDeque<>();
        targets.forEach((subject, version) -> store.version(subject, version)
                .ifPresent(stored -> pending.addAll(stored.references())));
        Set<SubjectVersion> referenced = new HashSet<>();
        while (!pending.isEmpty()) {
            SchemaReference reference = pending.pop();
            if (referenced.add(new SubjectVersion(reference.subject(), reference.version()))) {
                pending.addAll(store.version(reference.subject(), reference.version())
                        .orElseThrow(() -> new ReferenceNotFoundException(reference))
                        .references());
            }
        }
        return referenced;
    }

    /**
     * Builds a reproducible Maven artifact directly from a validated binary
     * {@link FileDescriptorSet}.
     */
    public static MavenDescriptorArtifact fromDescriptorSet(
            MavenCoordinate coordinate,
            String subject,
            ByteString rawDescriptorSet,
            String entryFile) {
        Objects.requireNonNull(coordinate, "coordinate");
        BinaryDescriptorValidator.ValidatedDescriptorSet validated =
                BinaryDescriptorValidator.validate(subject, rawDescriptorSet, entryFile);
        ProtoSourceSet sourceSet =
                validated.toProtoSourceSet("maven:" + coordinate.toCanonicalString());
        TreeMap<String, String> protos = new TreeMap<>();
        for (String path : sourceSet.paths()) {
            validateSafeProtoEntryPath(subject, path);
            protos.put(path, sourceSet.get(path).orElseThrow().content());
        }
        FileDescriptorSet canonicalSet = topologicallyOrdered(validated.parsedSet());
        // Not registered: record no registry version rather than invent "v1".
        List<SubjectProvenance> provenance = List.of(new SubjectProvenance(
                subject, SubjectProvenance.UNREGISTERED, validated.artifact().descriptorSha256()));
        return new MavenDescriptorArtifact(
                coordinate,
                canonicalSet.toByteString(),
                DescriptorFingerprints.fingerprint(canonicalSet),
                provenance,
                protos);
    }

    public MavenCoordinate coordinate() { return coordinate; }
    public ByteString descriptorSetBytes() { return descriptorSetBytes; }
    public String descriptorSha256() { return descriptorSha256; }
    public String canonicalFingerprint() { return canonicalFingerprint; }
    public List<SubjectProvenance> subjects() { return subjects; }
    public Map<String, String> protoFiles() { return protoFiles; }
    public ByteString jarBytes() { return jarBytes; }
    public String jarSha256() { return jarSha256; }
    public String jarSha1() { return jarSha1; }
    public String jarMd5() { return jarMd5; }
    public String pomXml() { return pomXml; }
    public String pomSha256() { return pomSha256; }
    public String pomSha1() { return pomSha1; }
    public String pomMd5() { return pomMd5; }

    static String sha256(byte[] bytes) {
        return digest("SHA-256", bytes);
    }

    static String digest(String algorithm, byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance(algorithm).digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(algorithm + " digest unavailable", e);
        }
    }

    private static FileDescriptorSet topologicallyOrdered(FileDescriptorSet set) {
        Map<String, FileDescriptorProto> byName = new TreeMap<>();
        for (FileDescriptorProto file : set.getFileList()) {
            byName.put(file.getName(), file);
        }
        LinkedHashSet<String> ordered = new LinkedHashSet<>();
        Set<String> visiting = new HashSet<>();
        for (String name : byName.keySet()) {
            visitFile(name, byName, ordered, visiting);
        }
        FileDescriptorSet.Builder out = FileDescriptorSet.newBuilder();
        for (String name : ordered) {
            out.addFile(byName.get(name));
        }
        return out.build();
    }

    private static void visitFile(
            String name,
            Map<String, FileDescriptorProto> byName,
            LinkedHashSet<String> ordered,
            Set<String> visiting) {
        if (ordered.contains(name) || !byName.containsKey(name) || !visiting.add(name)) {
            return;
        }
        for (String dep : BinaryDescriptorValidator.importsOf(byName.get(name))) {
            visitFile(dep, byName, ordered, visiting);
        }
        visiting.remove(name);
        ordered.add(name);
    }

    private static void validateSafeProtoEntryPath(String subject, String path) {
        if (path == null || path.isEmpty() || !path.endsWith(".proto")
                || path.startsWith("/") || path.indexOf('\\') >= 0
                || path.startsWith("META-INF/")) {
            throw new InvalidSchemaException(subject, "Unsafe JAR proto entry path: '" + path + "'");
        }
        int start = 0;
        while (start <= path.length()) {
            int slash = path.indexOf('/', start);
            String segment = slash < 0 ? path.substring(start) : path.substring(start, slash);
            if (segment.isEmpty() || ".".equals(segment) || "..".equals(segment)) {
                throw new InvalidSchemaException(
                        subject, "Unsafe JAR proto entry path: '" + path + "'");
            }
            if (slash < 0) {
                break;
            }
            start = slash + 1;
        }
    }

    private record JarInputs(
            MavenCoordinate coordinate,
            byte[] descriptorBytes,
            String descriptorSha256,
            String canonicalFingerprint,
            List<SubjectProvenance> subjects,
            Map<String, String> protoFiles) {
    }

    private static byte[] buildDeterministicJar(JarInputs inputs) {
        Map<String, byte[]> sortedEntries = new TreeMap<>();
        sortedEntries.put(DESCRIPTOR_SET_ENTRY, inputs.descriptorBytes());
        sortedEntries.put(METADATA_ENTRY, buildMetadataJson(inputs));
        inputs.protoFiles().forEach((path, text) ->
                sortedEntries.put(path, text.getBytes(StandardCharsets.UTF_8)));

        byte[] manifestBytes = buildManifestBytes(inputs);

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (ZipOutputStream zip = new ZipOutputStream(baos, StandardCharsets.UTF_8)) {
            writeDeterministicEntry(zip, MANIFEST_ENTRY, manifestBytes);
            for (Map.Entry<String, byte[]> entry : sortedEntries.entrySet()) {
                writeDeterministicEntry(zip, entry.getKey(), entry.getValue());
            }
        } catch (IOException e) {
            throw new IllegalStateException("Failed serializing in-memory descriptor JAR", e);
        }
        return baos.toByteArray();
    }

    /**
     * Writes {@code content} uncompressed ({@link ZipEntry#STORED}) with its size and CRC-32 set
     * up front. Deflated bytes depend on the zlib the JVM links (bundled, system, zlib-ng), so
     * only stored entries make the JAR's bytes, and the write-once hash, a function of this code.
     */
    private static void writeDeterministicEntry(ZipOutputStream zip, String name, byte[] content)
            throws IOException {
        ZipEntry entry = new ZipEntry(name);
        entry.setTimeLocal(FIXED_ZIP_TIME);
        entry.setExtra(null);
        entry.setMethod(ZipEntry.STORED);
        entry.setSize(content.length);
        entry.setCompressedSize(content.length);
        CRC32 crc = new CRC32();
        crc.update(content);
        entry.setCrc(crc.getValue());
        zip.putNextEntry(entry);
        zip.write(content);
        zip.closeEntry();
    }

    private static byte[] buildManifestBytes(JarInputs inputs) {
        Map<String, String> attrs = new LinkedHashMap<>();
        attrs.put("Manifest-Version", "1.0");
        attrs.put("Created-By", "protomolt-registry");
        attrs.put("Protomolt-Coordinate", inputs.coordinate().toCanonicalString());
        attrs.put("Protomolt-Descriptor-Sha256", inputs.descriptorSha256());
        attrs.put("Protomolt-Canonical-Fingerprint", inputs.canonicalFingerprint());
        List<String> subjectLabels = inputs.subjects().stream()
                .map(s -> encodeManifestLabel(s.subject())
                        + (s.registered() ? "@v" + s.version() : "@unregistered"))
                .toList();
        attrs.put("Protomolt-Subjects", String.join(",", subjectLabels));

        StringBuilder sb = new StringBuilder();
        for (Map.Entry<String, String> attr : attrs.entrySet()) {
            appendManifestLine(sb, attr.getKey() + ": " + attr.getValue());
        }
        sb.append("\r\n");
        return sb.toString().getBytes(StandardCharsets.UTF_8);
    }

    /**
     * Percent-encodes control characters and the label separators ({@code ,} {@code @}
     * {@code %}) in a subject name, so a subject cannot inject manifest headers or blur where
     * one label ends.
     */
    static String encodeManifestLabel(String subject) {
        StringBuilder out = new StringBuilder(subject.length());
        byte[] utf8 = subject.getBytes(StandardCharsets.UTF_8);
        for (byte raw : utf8) {
            int b = raw & 0xFF;
            if (b < 0x20 || b == 0x7F || b == ',' || b == '@' || b == '%') {
                out.append('%').append(HEX[b >> 4]).append(HEX[b & 0xF]);
            } else {
                out.append((char) b);
            }
        }
        return new String(out.toString().getBytes(StandardCharsets.ISO_8859_1),
                StandardCharsets.UTF_8);
    }

    private static final char[] HEX = "0123456789ABCDEF".toCharArray();

    private static void appendManifestLine(StringBuilder sb, String line) {
        byte[] utf8 = line.getBytes(StandardCharsets.UTF_8);
        if (utf8.length <= 70) {
            sb.append(line).append("\r\n");
            return;
        }
        int lineBytes = 0;
        boolean continuation = false;
        for (int i = 0; i < line.length(); ) {
            int cp = line.codePointAt(i);
            int charBytes = Character.toString(cp).getBytes(StandardCharsets.UTF_8).length;
            int limit = continuation ? 69 : 70;
            if (lineBytes + charBytes > limit) {
                sb.append("\r\n ");
                lineBytes = 0;
                continuation = true;
            }
            sb.appendCodePoint(cp);
            lineBytes += charBytes;
            i += Character.charCount(cp);
        }
        sb.append("\r\n");
    }

    private static byte[] buildMetadataJson(JarInputs inputs) {
        MavenCoordinate coordinate = inputs.coordinate();
        ObjectNode root = CANONICAL_JSON.createObjectNode();
        root.put("groupId", coordinate.groupId());
        root.put("artifactId", coordinate.artifactId());
        root.put("version", coordinate.version());
        if (!coordinate.classifier().isEmpty()) {
            root.put("classifier", coordinate.classifier());
        }
        root.put("descriptorSha256", inputs.descriptorSha256());
        root.put("canonicalFingerprint", inputs.canonicalFingerprint());

        ArrayNode subjectArray = root.putArray("subjects");
        for (SubjectProvenance s : inputs.subjects()) {
            subjectArray.addObject()
                    .put("subject", s.subject())
                    .put("registered", s.registered())
                    .put("version", s.version())
                    .put("contentHash", s.contentHash());
        }
        ArrayNode protoArray = root.putArray("protoFiles");
        for (Map.Entry<String, String> file : inputs.protoFiles().entrySet()) {
            protoArray.addObject()
                    .put("path", file.getKey())
                    .put("sha256", sha256(file.getValue().getBytes(StandardCharsets.UTF_8)));
        }
        try {
            DefaultPrettyPrinter printer = new DefaultPrettyPrinter();
            DefaultIndenter indenter = new DefaultIndenter("  ", "\n");
            printer.indentObjectsWith(indenter);
            printer.indentArraysWith(indenter);
            return (CANONICAL_JSON.writer(printer).writeValueAsString(root) + "\n")
                    .getBytes(StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("Failed serializing descriptor metadata JSON", e);
        }
    }

    /**
     * The POM depends on the group, artifact and version only: one {@code .pom} serves every
     * classifier of a version, so per-artifact facts (descriptor hash, fingerprint) live in each
     * JAR's manifest and metadata instead.
     */
    private static String buildDeterministicPom(MavenCoordinate coordinate) {
        return "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
                + "<project xmlns=\"http://maven.apache.org/POM/4.0.0\"\n"
                + "         xmlns:xsi=\"http://www.w3.org/2001/XMLSchema-instance\"\n"
                + "         xsi:schemaLocation=\"http://maven.apache.org/POM/4.0.0"
                + " https://maven.apache.org/xsd/maven-4.0.0.xsd\">\n"
                + "  <modelVersion>4.0.0</modelVersion>\n"
                + "  <groupId>" + escapeXml(coordinate.groupId()) + "</groupId>\n"
                + "  <artifactId>" + escapeXml(coordinate.artifactId()) + "</artifactId>\n"
                + "  <version>" + escapeXml(coordinate.version()) + "</version>\n"
                + "  <packaging>jar</packaging>\n"
                + "</project>\n";
    }

    static String escapeXml(String text) {
        StringBuilder out = new StringBuilder(text.length());
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            switch (c) {
                case '&' -> out.append("&amp;");
                case '<' -> out.append("&lt;");
                case '>' -> out.append("&gt;");
                case '"' -> out.append("&quot;");
                case '\'' -> out.append("&apos;");
                default -> out.append(c);
            }
        }
        return out.toString();
    }

    private static ObjectMapper createCanonicalMapper() {
        ObjectMapper mapper = new ObjectMapper();
        mapper.configure(SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true);
        return mapper;
    }
}
