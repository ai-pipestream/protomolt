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
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Immutable offline import map binding {@code .proto} import paths and schema/ontology IRIs
 * to local files, with default confined-root enforcement and optional SHA-256 digest locking.
 *
 * <p>By default, every factory ({@link #builder(Path)}, {@link #parse(String, Path)}, and
 * {@link #load(Path)}) confines resolved target files to {@link #baseDir()} (for
 * {@link #load(Path)}, the JSON file's parent directory). Callers that intentionally map files
 * outside {@code baseDir} must either supply an explicit wider {@code confinedRoot} or opt out
 * with {@link Builder#unconfined()} or {@link #loadUnconfined(Path)}.</p>
 *
 * <p>Mapped entries resolve fail-closed: a missing, non-regular, unreadable, oversized,
 * root-escaping, or digest-mismatched target immediately throws {@link ImportMapException}
 * rather than silently falling back to remote gatherers.</p>
 *
 * <p>Confinement is checked before the file is opened. A process that can replace a parent
 * directory with a symlink in between can redirect the read, so lock an entry with SHA-256
 * when others can write below the root.</p>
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

    private record LoadedJson(Path parentDir, String json) {
    }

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

    /**
     * Returns an empty import map.
     *
     * @return immutable empty import map
     */
    public static ImportMap empty() {
        return EMPTY;
    }

    /**
     * Creates a builder resolving relative mapped paths against {@code baseDir} and confining
     * resolved targets to {@code baseDir} by default.
     *
     * @param baseDir base directory for relative target paths and default confined root
     * @return new builder
     */
    public static Builder builder(Path baseDir) {
        return new Builder(baseDir);
    }

    /**
     * Parses a JSON import-map document, resolving relative target paths against {@code baseDir}
     * and confining every resolved target path to {@code baseDir}.
     *
     * @param json    JSON import-map text
     * @param baseDir base directory for relative target paths and confined root
     * @return immutable import map
     * @throws ImportMapException on malformed JSON, unknown fields, root escape, or invalid digests
     */
    public static ImportMap parse(String json, Path baseDir) {
        Objects.requireNonNull(json, "json");
        Objects.requireNonNull(baseDir, "baseDir");
        Builder builder = builder(baseDir);
        ImportMapJsonParser.parseInto(json, builder);
        return builder.build();
    }

    /**
     * Parses a JSON import-map document, resolving relative target paths against {@code baseDir}
     * and rejecting any resolved path that escapes {@code confinedRoot}.
     *
     * @param json         JSON import-map text
     * @param baseDir      base directory for relative target paths
     * @param confinedRoot required root directory every resolved target path must stay within
     * @return immutable import map
     * @throws ImportMapException on malformed JSON, unknown fields, root escape, or invalid digests
     */
    public static ImportMap parse(String json, Path baseDir, Path confinedRoot) {
        Objects.requireNonNull(json, "json");
        Objects.requireNonNull(baseDir, "baseDir");
        Objects.requireNonNull(confinedRoot, "confinedRoot");
        Builder builder = builder(baseDir).confinedRoot(confinedRoot);
        ImportMapJsonParser.parseInto(json, builder);
        return builder.build();
    }

    /**
     * Loads and parses a JSON import-map file from disk, resolving relative target paths against
     * the import-map file's parent directory and confining targets to that parent directory.
     *
     * @param importMapFile path to the JSON import-map file
     * @return immutable import map confined to the file's parent directory
     * @throws ImportMapException if the file cannot be read or fails strict validation
     */
    public static ImportMap load(Path importMapFile) {
        Objects.requireNonNull(importMapFile, "importMapFile");
        LoadedJson loaded = readImportMapJson(importMapFile);
        return parse(loaded.json(), loaded.parentDir(), loaded.parentDir());
    }

    /**
     * Loads and parses a JSON import-map file from disk, resolving relative target paths against
     * the import-map file's parent directory and confining targets to {@code confinedRoot}.
     *
     * @param importMapFile path to the JSON import-map file
     * @param confinedRoot  required root directory every resolved target path must stay within
     * @return immutable import map
     * @throws ImportMapException if the file cannot be read or fails strict validation
     */
    public static ImportMap load(Path importMapFile, Path confinedRoot) {
        Objects.requireNonNull(importMapFile, "importMapFile");
        Objects.requireNonNull(confinedRoot, "confinedRoot");
        LoadedJson loaded = readImportMapJson(importMapFile);
        return parse(loaded.json(), loaded.parentDir(), confinedRoot);
    }

    /**
     * Loads and parses a JSON import-map file from disk without root confinement, allowing mapped
     * entries to reference targets outside the import-map file's parent directory.
     *
     * @param importMapFile path to the JSON import-map file
     * @return unconfined immutable import map
     * @throws ImportMapException if the file cannot be read or fails strict syntax/digest validation
     */
    public static ImportMap loadUnconfined(Path importMapFile) {
        Objects.requireNonNull(importMapFile, "importMapFile");
        LoadedJson loaded = readImportMapJson(importMapFile);
        Builder builder = builder(loaded.parentDir()).unconfined();
        ImportMapJsonParser.parseInto(loaded.json(), builder);
        return builder.build();
    }

    private static LoadedJson readImportMapJson(Path importMapFile) {
        validatePathObject(importMapFile);
        Path normalized = importMapFile.toAbsolutePath().normalize();
        Path parent = normalized.getParent();
        if (parent == null) {
            throw new ImportMapException("Import map file has no parent directory: " + normalized);
        }
        Path realFile = resolveVerifiedRealFile(IMPORT_MAP_DOCUMENT_LABEL, normalized, null);
        byte[] bytes = readBoundedBytes(IMPORT_MAP_DOCUMENT_LABEL, realFile, DEFAULT_MAX_FILE_BYTES);
        String json = decodeUtf8(IMPORT_MAP_DOCUMENT_LABEL, realFile, bytes);
        return new LoadedJson(parent, json);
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

    /**
     * Base directory against which relative target paths were resolved.
     *
     * @return normalized absolute base directory
     */
    public Path baseDir() {
        return baseDir;
    }

    /**
     * Optional confined root directory that every resolved target must remain inside.
     *
     * @return confined root directory, or empty when explicitly configured as unconfined
     */
    public Optional<Path> confinedRoot() {
        return Optional.ofNullable(confinedRoot);
    }

    /**
     * Whether this map contains zero entries.
     *
     * @return {@code true} if no imports are mapped
     */
    public boolean isEmpty() {
        return entries.isEmpty();
    }

    /**
     * Whether {@code key} is mapped in this import map. Every spelling the compiler reads as the
     * same import, such as {@code a//b.proto} and {@code a/b.proto}, gives the same answer.
     *
     * @param key import path or schema IRI
     * @return {@code true} if {@code key} is mapped
     */
    public boolean contains(String key) {
        Objects.requireNonNull(key, "key");
        return entries.containsKey(ProtoImports.lookupPath(key));
    }

    /**
     * Resolves {@code key} to a verified {@link ProtoSource} if {@code key} is present in this
     * import map, or returns {@link Optional#empty()} when {@code key} is unmapped. As in
     * {@link #contains(String)}, the authored spelling of an import reaches its entry.
     *
     * <p>When {@code key} is mapped, resolution is fail-closed: missing files, non-regular files,
     * symlink escapes outside {@link #confinedRoot()}, files exceeding the configured byte cap,
     * invalid UTF-8, and SHA-256 mismatches throw {@link ImportMapException}.</p>
     *
     * @param key import path or schema IRI
     * @return verified source when mapped, or empty when unmapped
     * @throws ImportMapException if {@code key} is mapped and its target fails verification
     */
    public Optional<ProtoSource> resolve(String key) {
        Objects.requireNonNull(key, "key");
        ImportMapEntry entry = entries.get(ProtoImports.lookupPath(key));
        if (entry == null) {
            return Optional.empty();
        }
        return Optional.of(readAndVerify(entry));
    }

    /**
     * Package-private helper resolving a required mapped {@code key} to a verified {@link ProtoSource}.
     *
     * @param key import path or schema IRI that must exist in this map
     * @return verified source
     * @throws ImportMapException if {@code key} is unmapped or its target fails verification
     */
    ProtoSource resolveRequired(String key) {
        Objects.requireNonNull(key, "key");
        ImportMapEntry entry = entries.get(ProtoImports.lookupPath(key));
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
        Path realTarget = resolveVerifiedRealFile(key, target, confinedRoot);
        byte[] bytes = readBoundedBytes(key, realTarget, maxFileBytes);
        if (entry.sha256().isPresent()) {
            String expected = entry.sha256().orElseThrow();
            String actual = sha256Hex(bytes);
            if (!expected.equals(actual)) {
                throw new ImportMapException(
                        "SHA-256 digest mismatch for mapped import '" + key + "' (" + realTarget
                                + "): expected " + expected + ", actual " + actual);
            }
        }
        String content = decodeUtf8(key, realTarget, bytes);
        return new ProtoSource(key, content, ORIGIN_PREFIX + realTarget);
    }

    private static Path resolveVerifiedRealFile(String key, Path target, Path confinedRoot) {
        Path realTarget;
        try {
            realTarget = target.toRealPath();
        } catch (NoSuchFileException e) {
            throw new ImportMapException(
                    "Mapped proto file for import '" + key + "' does not exist: " + target, e);
        } catch (IOException e) {
            throw new ImportMapException(
                    "Failed to resolve real path for mapped import '" + key + "': " + target, e);
        }
        if (confinedRoot != null) {
            Path realRoot;
            try {
                realRoot = confinedRoot.toRealPath();
            } catch (IOException e) {
                throw new ImportMapException(
                        "Failed to resolve confined root " + confinedRoot
                                + " for mapped import '" + key + "'",
                        e);
            }
            if (!realTarget.startsWith(realRoot)) {
                throw new ImportMapException(
                        "Mapped path for import '" + key + "' escapes confined root "
                                + realRoot + ": " + realTarget);
            }
        }
        if (!Files.isRegularFile(realTarget, LinkOption.NOFOLLOW_LINKS)) {
            throw new ImportMapException(
                    "Mapped path for import '" + key + "' is not a regular file: " + realTarget);
        }
        if (!Files.isReadable(realTarget)) {
            throw new ImportMapException(
                    "Mapped proto file for import '" + key + "' is not readable: " + realTarget);
        }
        return realTarget;
    }

    private static byte[] readBoundedBytes(String key, Path realTarget, long maxBytes) {
        try {
            long declaredSize = Files.size(realTarget);
            if (declaredSize > maxBytes) {
                throw new ImportMapException(
                        "Mapped proto file for import '" + key + "' (" + declaredSize
                                + " bytes) exceeds maximum allowed size of " + maxBytes
                                + " bytes: " + realTarget);
            }
            int initialCapacity = (int) Math.min(Math.max(declaredSize, 64L), READ_BUFFER_BYTES);
            ByteArrayOutputStream out = new ByteArrayOutputStream(initialCapacity);
            byte[] buffer = new byte[READ_BUFFER_BYTES];
            long total = 0L;
            try (InputStream in = Files.newInputStream(realTarget, LinkOption.NOFOLLOW_LINKS)) {
                int read;
                while ((read = in.read(buffer)) != -1) {
                    total += read;
                    if (total > maxBytes) {
                        throw new ImportMapException(
                                "Mapped proto file for import '" + key
                                        + "' exceeds maximum allowed size of " + maxBytes
                                        + " bytes: " + realTarget);
                    }
                    out.write(buffer, 0, read);
                }
            }
            return out.toByteArray();
        } catch (IOException e) {
            throw new ImportMapException(
                    "Failed reading mapped proto file for import '" + key + "': " + realTarget, e);
        }
    }

    private static String decodeUtf8(String key, Path realTarget, byte[] bytes) {
        CharsetDecoder decoder = StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT);
        try {
            return decoder.decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException e) {
            throw new ImportMapException(
                    "Mapped proto file for import '" + key + "' is not valid UTF-8: " + realTarget, e);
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
        // A key no import can look up would leave its file and digest lock unused.
        if (key.endsWith("/")) {
            throw new ImportMapException("Import key must name a file, not a directory: '" + key + "'");
        }
        String lookupPath = ProtoImports.lookupPath(key);
        if (!key.equals(lookupPath)) {
            throw new ImportMapException("Import key '" + key
                    + "' is never looked up; the compiler reads it as '" + lookupPath + "'");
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

    /** Builder for {@link ImportMap}, confined to {@code baseDir} by default. */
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
            this.confinedRoot = this.baseDir;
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
         * Disables root confinement so mapped entries may reference files outside {@code baseDir}.
         *
         * @return this builder
         */
        public Builder unconfined() {
            this.confinedRoot = null;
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

        /**
         * Maps {@code key} to {@code rawPath} resolved relative to {@code baseDir} without a
         * digest lock.
         *
         * @param key     import path or schema IRI
         * @param rawPath local target file path (relative to {@code baseDir} or absolute)
         * @return this builder
         */
        public Builder put(String key, String rawPath) {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(rawPath, "rawPath");
            return putResolved(key, resolveRawPath(key, rawPath), Optional.empty());
        }

        /**
         * Maps {@code key} to {@code rawPath} resolved relative to {@code baseDir} with a
         * 64-character lowercase hexadecimal SHA-256 lock.
         *
         * @param key     import path or schema IRI
         * @param rawPath local target file path (relative to {@code baseDir} or absolute)
         * @param sha256  expected 64-character lowercase hexadecimal SHA-256 digest
         * @return this builder
         */
        public Builder put(String key, String rawPath, String sha256) {
            Objects.requireNonNull(key, "key");
            Objects.requireNonNull(rawPath, "rawPath");
            Objects.requireNonNull(sha256, "sha256");
            return putResolved(key, resolveRawPath(key, rawPath), Optional.of(sha256));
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
         * Builds the immutable {@link ImportMap}, verifying root confinement for every entry
         * unless {@link #unconfined()} was selected.
         *
         * @return immutable import map
         * @throws ImportMapException if any entry escapes the configured {@code confinedRoot}
         */
        public ImportMap build() {
            if (confinedRoot != null) {
                for (ImportMapEntry entry : entries.values()) {
                    if (!entry.path().startsWith(confinedRoot)
                            && !realPrefix(entry.path()).startsWith(realPrefix(confinedRoot))) {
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

        /**
         * {@code path} with the links of its existing part followed, so that two spellings of one
         * directory compare equal. Reading a file checks its complete real path again.
         */
        private static Path realPrefix(Path path) {
            for (Path existing = path; existing != null; existing = existing.getParent()) {
                try {
                    return existing.toRealPath().resolve(existing.relativize(path)).normalize();
                } catch (NoSuchFileException missing) {
                    // Go on with the parent: the file may be written after the map is built.
                } catch (IOException e) {
                    throw new ImportMapException("Failed to resolve real path of " + existing, e);
                }
            }
            return path;
        }
    }
}
