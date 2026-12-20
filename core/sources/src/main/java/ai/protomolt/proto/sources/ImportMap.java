package ai.protomolt.proto.sources;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Immutable offline import map binding {@code .proto} import paths and schema/ontology IRIs
 * to local files, with optional confined-root enforcement and SHA-256 digest locking.
 *
 * <p>Mapped entries resolve fail-closed: a missing, non-regular, unreadable, oversized,
 * root-escaping, or digest-mismatched target immediately throws {@link ImportMapException}
 * rather than silently falling back to remote gatherers.</p>
 */
public final class ImportMap {

    /** Default ceiling (16 MiB) for a single mapped {@code .proto} file or import-map JSON file. */
    public static final long DEFAULT_MAX_FILE_BYTES = 16L * 1024L * 1024L;

    private static final int SHA256_HEX_LENGTH = 64;
    private static final int READ_BUFFER_BYTES = 8192;
    private static final String SHA256_ALGORITHM = "SHA-256";
    private static final String ORIGIN_PREFIX = "import-map:";
    private static final String IMPORT_MAP_DOCUMENT_LABEL = "<import-map>";

    private static final ImportMap EMPTY =
            builder(Path.of("").toAbsolutePath().normalize()).build();

    private final Path baseDir;
    private final Path confinedRoot;
    private final long maxFileBytes;
    private final Map<String, ImportMapEntry> entries;

    private ImportMap(
            Path baseDir,
            Path confinedRoot,
            long maxFileBytes,
            Map<String, ImportMapEntry> entries) {
        this.baseDir = baseDir;
        this.confinedRoot = confinedRoot;
        this.maxFileBytes = maxFileBytes;
        this.entries = entries;
    }

    /** Returns an empty import map. */
    public static ImportMap empty() {
        return EMPTY;
    }

    /**
     * Creates a builder resolving relative mapped paths against {@code baseDir}.
     *
     * @param baseDir base directory for relative target paths
     * @return new builder
     */
    public static Builder builder(Path baseDir) {
        return new Builder(baseDir);
    }

    /**
     * Parses a JSON import-map document, resolving relative target paths against {@code baseDir}.
     *
     * @param json    JSON import-map text
     * @param baseDir base directory for relative target paths
     * @return immutable import map
     * @throws ImportMapException on malformed JSON, unknown fields, invalid keys/paths, or invalid digests
     */
    public static ImportMap parse(String json, Path baseDir) {
        return parse(json, baseDir, null);
    }

    /**
     * Parses a JSON import-map document, resolving relative target paths against {@code baseDir}
     * and rejecting any resolved path that escapes {@code confinedRoot} (when non-null).
     *
     * @param json         JSON import-map text
     * @param baseDir      base directory for relative target paths
     * @param confinedRoot optional root directory every resolved target path must stay within
     * @return immutable import map
     * @throws ImportMapException on malformed JSON, unknown fields, root escape, or invalid digests
     */
    public static ImportMap parse(String json, Path baseDir, Path confinedRoot) {
        Objects.requireNonNull(json, "json");
        Objects.requireNonNull(baseDir, "baseDir");
        Builder builder = builder(baseDir);
        if (confinedRoot != null) {
            builder.confinedRoot(confinedRoot);
        }
        ImportMapJsonParser.parseInto(json, builder);
        return builder.build();
    }

    /**
     * Loads and parses a JSON import-map file from disk, resolving relative target paths against
     * the import-map file's parent directory.
     *
     * @param importMapFile path to the JSON import-map file
     * @return immutable import map
     * @throws ImportMapException if the file cannot be read or fails strict validation
     */
    public static ImportMap load(Path importMapFile) {
        return load(importMapFile, null);
    }

    /**
     * Loads and parses a JSON import-map file from disk, resolving relative target paths against
     * the import-map file's parent directory and confining targets to {@code confinedRoot}
     * (when non-null).
     *
     * @param importMapFile path to the JSON import-map file
     * @param confinedRoot  optional root directory every resolved target path must stay within
     * @return immutable import map
     * @throws ImportMapException if the file cannot be read or fails strict validation
     */
    public static ImportMap load(Path importMapFile, Path confinedRoot) {
        Objects.requireNonNull(importMapFile, "importMapFile");
        validatePathObject(importMapFile);
        Path normalized = importMapFile.toAbsolutePath().normalize();
        Path parent = normalized.getParent();
        if (parent == null) {
            throw new ImportMapException("Import map file has no parent directory: " + normalized);
        }
        verifyExistingReadableRegularFile(IMPORT_MAP_DOCUMENT_LABEL, normalized);
        byte[] bytes = readBoundedBytes(IMPORT_MAP_DOCUMENT_LABEL, normalized, DEFAULT_MAX_FILE_BYTES);
        String json = decodeUtf8(IMPORT_MAP_DOCUMENT_LABEL, normalized, bytes);
        return parse(json, parent, confinedRoot);
    }

    /**
     * Computes the 64-character lowercase hexadecimal SHA-256 digest of {@code bytes}.
     *
     * @param bytes byte content to hash
     * @return 64 lowercase hex digits
     */
    public static String sha256Hex(byte[] bytes) {
        Objects.requireNonNull(bytes, "bytes");
        try {
            MessageDigest digest = MessageDigest.getInstance(SHA256_ALGORITHM);
            return HexFormat.of().formatHex(digest.digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm is unavailable", e);
        }
    }

    /** Base directory against which relative target paths were resolved. */
    public Path baseDir() {
        return baseDir;
    }

    /** Optional confined root directory that every resolved target must remain inside. */
    public Optional<Path> confinedRoot() {
        return Optional.ofNullable(confinedRoot);
    }

    /** Maximum permitted byte size of a single mapped {@code .proto} file. */
    public long maxFileBytes() {
        return maxFileBytes;
    }

    /** Whether this map contains zero entries. */
    public boolean isEmpty() {
        return entries.isEmpty();
    }

    /** Number of mapped import keys. */
    public int size() {
        return entries.size();
    }

    /** Whether {@code key} is mapped in this import map. */
    public boolean contains(String key) {
        Objects.requireNonNull(key, "key");
        return entries.containsKey(key);
    }

    /** Mapped import keys in deterministic insertion order. */
    public Set<String> keys() {
        return entries.keySet();
    }

    /** Unmodifiable view of all entries keyed by import path or IRI in insertion order. */
    public Map<String, ImportMapEntry> entries() {
        return entries;
    }

    /** Looks up the raw entry metadata for {@code key} without touching the filesystem. */
    public Optional<ImportMapEntry> entry(String key) {
        Objects.requireNonNull(key, "key");
        return Optional.ofNullable(entries.get(key));
    }

    /**
     * Resolves {@code key} to a verified {@link ProtoSource} if {@code key} is present in this
     * import map, or returns {@link Optional#empty()} when {@code key} is unmapped.
     *
     * <p>When {@code key} is mapped, resolution is fail-closed: missing files, non-regular files,
     * symlink escapes outside {@link #confinedRoot()}, files exceeding {@link #maxFileBytes()},
     * invalid UTF-8, and SHA-256 mismatches throw {@link ImportMapException}.</p>
     *
     * @param key import path or schema IRI
     * @return verified source when mapped, or empty when unmapped
     * @throws ImportMapException if {@code key} is mapped and its target fails verification
     */
    public Optional<ProtoSource> resolve(String key) {
        Objects.requireNonNull(key, "key");
        ImportMapEntry entry = entries.get(key);
        if (entry == null) {
            return Optional.empty();
        }
        return Optional.of(readAndVerify(entry));
    }

    /**
     * Resolves a required mapped {@code key} to a verified {@link ProtoSource}.
     *
     * @param key import path or schema IRI that must exist in this map
     * @return verified source
     * @throws ImportMapException if {@code key} is unmapped or its target fails verification
     */
    public ProtoSource resolveRequired(String key) {
        Objects.requireNonNull(key, "key");
        ImportMapEntry entry = entries.get(key);
        if (entry == null) {
            throw new ImportMapException("Import key is not mapped: '" + key + "'");
        }
        return readAndVerify(entry);
    }

    /**
     * Resolves and verifies every entry in this import map in deterministic insertion order.
     *
     * @return verified {@link ProtoSourceSet} containing every mapped source
     * @throws ImportMapException if any mapped target fails verification
     */
    public ProtoSourceSet resolveAll() {
        ProtoSourceSet.Builder builder = ProtoSourceSet.builder();
        for (ImportMapEntry entry : entries.values()) {
            builder.add(readAndVerify(entry));
        }
        return builder.build();
    }

    private ProtoSource readAndVerify(ImportMapEntry entry) {
        String key = entry.key();
        Path target = entry.path();
        verifyExistingReadableRegularFile(key, target);
        if (confinedRoot != null) {
            verifyRealPathConfinement(key, target, confinedRoot);
        }
        byte[] bytes = readBoundedBytes(key, target, maxFileBytes);
        if (entry.sha256().isPresent()) {
            String expected = entry.sha256().orElseThrow();
            String actual = sha256Hex(bytes);
            if (!expected.equals(actual)) {
                throw new ImportMapException(
                        "SHA-256 digest mismatch for mapped import '" + key + "' (" + target
                                + "): expected " + expected + ", actual " + actual);
            }
        }
        String content = decodeUtf8(key, target, bytes);
        return new ProtoSource(key, content, ORIGIN_PREFIX + target);
    }

    private static void verifyExistingReadableRegularFile(String key, Path target) {
        if (!Files.exists(target)) {
            throw new ImportMapException(
                    "Mapped proto file for import '" + key + "' does not exist: " + target);
        }
        if (!Files.isRegularFile(target)) {
            throw new ImportMapException(
                    "Mapped path for import '" + key + "' is not a regular file: " + target);
        }
        if (!Files.isReadable(target)) {
            throw new ImportMapException(
                    "Mapped proto file for import '" + key + "' is not readable: " + target);
        }
    }

    private static void verifyRealPathConfinement(String key, Path target, Path confinedRoot) {
        Path realTarget;
        Path realRoot;
        try {
            realTarget = target.toRealPath();
            realRoot = Files.exists(confinedRoot) ? confinedRoot.toRealPath() : confinedRoot;
        } catch (IOException e) {
            throw new ImportMapException(
                    "Failed to resolve real path for mapped import '" + key + "': " + target, e);
        }
        if (!realTarget.startsWith(realRoot)) {
            throw new ImportMapException(
                    "Mapped path for import '" + key + "' escapes confined root "
                            + realRoot + ": " + realTarget);
        }
    }

    private static byte[] readBoundedBytes(String key, Path target, long maxBytes) {
        try {
            long declaredSize = Files.size(target);
            if (declaredSize > maxBytes) {
                throw new ImportMapException(
                        "Mapped proto file for import '" + key + "' (" + declaredSize
                                + " bytes) exceeds maximum allowed size of " + maxBytes
                                + " bytes: " + target);
            }
            ByteArrayOutputStream out = new ByteArrayOutputStream(
                    (int) Math.min(Math.max(declaredSize, 64L), READ_BUFFER_BYTES));
            byte[] buffer = new byte[READ_BUFFER_BYTES];
            long total = 0L;
            try (InputStream in = Files.newInputStream(target)) {
                int read;
                while ((read = in.read(buffer)) != -1) {
                    total += read;
                    if (total > maxBytes) {
                        throw new ImportMapException(
                                "Mapped proto file for import '" + key
                                        + "' exceeds maximum allowed size of " + maxBytes
                                        + " bytes: " + target);
                    }
                    out.write(buffer, 0, read);
                }
            }
            return out.toByteArray();
        } catch (IOException e) {
            throw new ImportMapException(
                    "Failed reading mapped proto file for import '" + key + "': " + target, e);
        }
    }

    private static String decodeUtf8(String key, Path target, byte[] bytes) {
        CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT);
        try {
            return decoder.decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException e) {
            throw new ImportMapException(
                    "Mapped proto file for import '" + key + "' is not valid UTF-8: " + target, e);
        }
    }

    static void validateKey(String key) {
        if (key.isBlank()) {
            throw new ImportMapException("Import key must not be blank");
        }
        if (key.indexOf('\0') >= 0) {
            throw new ImportMapException("Import key must not contain NUL bytes");
        }
        if (!key.equals(key.trim())) {
            throw new ImportMapException(
                    "Import key must not contain leading or trailing whitespace: '" + key + "'");
        }
        for (int i = 0; i < key.length(); i++) {
            char c = key.charAt(i);
            if (c == '\r' || c == '\n') {
                throw new ImportMapException("Import key must not contain line breaks");
            }
        }
    }

    static void validateRawPath(String rawPath) {
        if (rawPath.isBlank()) {
            throw new ImportMapException("Mapped file path must not be blank");
        }
        if (rawPath.indexOf('\0') >= 0) {
            throw new ImportMapException("Mapped file path must not contain NUL bytes");
        }
    }

    static void validatePathObject(Path path) {
        String text = path.toString();
        if (text.isBlank()) {
            throw new ImportMapException("Mapped file path must not be blank");
        }
        if (text.indexOf('\0') >= 0) {
            throw new ImportMapException("Mapped file path must not contain NUL bytes");
        }
    }

    static void validateSha256Hex(String sha256) {
        if (sha256.length() != SHA256_HEX_LENGTH) {
            throw new ImportMapException(
                    "Invalid sha256 digest '" + sha256 + "': expected 64 lowercase hex digits");
        }
        for (int i = 0; i < SHA256_HEX_LENGTH; i++) {
            char c = sha256.charAt(i);
            boolean isDigit = c >= '0' && c <= '9';
            boolean isLowerHex = c >= 'a' && c <= 'f';
            if (!isDigit && !isLowerHex) {
                throw new ImportMapException(
                        "Invalid sha256 digest '" + sha256 + "': expected 64 lowercase hex digits");
            }
        }
    }

    /** Builder for {@link ImportMap}. */
    public static final class Builder {

        private final Path baseDir;
        private final Map<String, ImportMapEntry> entries = new LinkedHashMap<>();
        private Path confinedRoot;
        private long maxFileBytes = DEFAULT_MAX_FILE_BYTES;

        private Builder(Path baseDir) {
            Objects.requireNonNull(baseDir, "baseDir");
            if (baseDir.toString().indexOf('\0') >= 0) {
                throw new ImportMapException("Base directory path must not contain NUL bytes");
            }
            this.baseDir = baseDir.toAbsolutePath().normalize();
            validatePathObject(this.baseDir);
        }

        /**
         * Confines every resolved target path in the built map to {@code confinedRoot}.
         *
         * @param confinedRoot root directory that no mapped path may escape
         * @return this builder
         */
        public Builder confinedRoot(Path confinedRoot) {
            Objects.requireNonNull(confinedRoot, "confinedRoot");
            if (confinedRoot.toString().indexOf('\0') >= 0) {
                throw new ImportMapException("Confined root path must not contain NUL bytes");
            }
            this.confinedRoot = confinedRoot.toAbsolutePath().normalize();
            validatePathObject(this.confinedRoot);
            return this;
        }

        /**
         * Sets the maximum allowed byte size for each mapped {@code .proto} file.
         *
         * @param maxFileBytes positive byte ceiling
         * @return this builder
         */
        public Builder maxFileBytes(long maxFileBytes) {
            if (maxFileBytes <= 0L) {
                throw new IllegalArgumentException("maxFileBytes must be positive: " + maxFileBytes);
            }
            this.maxFileBytes = maxFileBytes;
            return this;
        }

        /** Maps {@code key} to {@code rawPath} resolved relative to {@code baseDir} without a digest lock. */
        public Builder put(String key, String rawPath) {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(rawPath, "rawPath");
            return putResolved(key, resolveRawPath(key, rawPath), Optional.empty());
        }

        /** Maps {@code key} to {@code rawPath} resolved relative to {@code baseDir} with a SHA-256 lock. */
        public Builder put(String key, String rawPath, String sha256) {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(rawPath, "rawPath");
            Objects.requireNonNull(sha256, "sha256");
            return putResolved(key, resolveRawPath(key, rawPath), Optional.of(sha256));
        }

        /** Maps {@code key} to {@code path} (resolved against {@code baseDir} when relative). */
        public Builder put(String key, Path path) {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(path, "path");
            validatePathObject(path);
            return putResolved(key, baseDir.resolve(path).normalize(), Optional.empty());
        }

        /** Maps {@code key} to {@code path} with a SHA-256 lock. */
        public Builder put(String key, Path path, String sha256) {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(path, "path");
            Objects.requireNonNull(sha256, "sha256");
            validatePathObject(path);
            return putResolved(key, baseDir.resolve(path).normalize(), Optional.of(sha256));
        }

        /** Adds a pre-built {@link ImportMapEntry}, resolving relative paths against {@code baseDir}. */
        public Builder put(ImportMapEntry entry) {
            Objects.requireNonNull(entry, "entry");
            return putResolved(
                    entry.key(),
                    baseDir.resolve(entry.path()).normalize(),
                    entry.sha256());
        }

        private Path resolveRawPath(String key, String rawPath) {
            validateRawPath(rawPath);
            try {
                Path parsed = baseDir.getFileSystem().getPath(rawPath);
                return baseDir.resolve(parsed).normalize();
            } catch (InvalidPathException e) {
                throw new ImportMapException(
                        "Invalid file path '" + rawPath + "' for import '" + key + "'", e);
            }
        }

        private Builder putResolved(String key, Path resolvedPath, Optional<String> sha256) {
            ImportMapEntry normalized = new ImportMapEntry(key, resolvedPath, sha256);
            if (entries.containsKey(key)) {
                throw new ImportMapException("Duplicate import key in import map: '" + key + "'");
            }
            entries.put(key, normalized);
            return this;
        }

        /**
         * Builds the immutable {@link ImportMap}, verifying root confinement for every entry when
         * {@link #confinedRoot(Path)} is configured.
         *
         * @return immutable import map
         * @throws ImportMapException if any entry escapes the configured {@code confinedRoot}
         */
        public ImportMap build() {
            if (confinedRoot != null) {
                for (ImportMapEntry entry : entries.values()) {
                    if (!entry.path().startsWith(confinedRoot)) {
                        throw new ImportMapException(
                                "Mapped path for import '" + entry.key()
                                        + "' escapes confined root " + confinedRoot
                                        + ": " + entry.path());
                    }
                }
            }
            return new ImportMap(
                    baseDir,
                    confinedRoot,
                    maxFileBytes,
                    Collections.unmodifiableMap(new LinkedHashMap<>(entries)));
        }
    }
}
