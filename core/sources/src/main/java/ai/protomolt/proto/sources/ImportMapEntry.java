package ai.protomolt.proto.sources;

import java.nio.file.Path;
import java.util.Objects;
import java.util.Optional;

/**
 * One immutable mapping inside an {@link ImportMap}, binding an import key (a {@code .proto}
 * import path or a schema/ontology IRI) to a normalized local {@link Path} and an optional
 * 64-character lowercase hexadecimal SHA-256 digest lock.
 *
 * @param key    the import identifier as written in {@code import "...";} statements
 * @param path   normalized local filesystem path backing {@code key}
 * @param sha256 optional expected SHA-256 hex digest (64 lowercase hex digits)
 */
public record ImportMapEntry(String key, Path path, Optional<String> sha256) {

    /**
     * Validates non-null arguments, non-blank NUL-free import key and path, and lowercase
     * 64-character hexadecimal SHA-256 syntax when present.
     *
     * @throws ImportMapException if {@code key}, {@code path}, or {@code sha256} is malformed
     */
    public ImportMapEntry {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(path, "path");
        Objects.requireNonNull(sha256, "sha256");
        ImportMap.validateKey(key);
        ImportMap.validatePathObject(path);
        sha256.ifPresent(ImportMap::validateSha256Hex);
        path = path.normalize();
    }

    /**
     * Creates an unlocked entry mapping {@code key} to {@code path}.
     *
     * @param key  import path or schema IRI
     * @param path local target path
     * @return unlocked import-map entry
     */
    public static ImportMapEntry of(String key, Path path) {
        return new ImportMapEntry(key, path, Optional.empty());
    }

    /**
     * Creates a digest-locked entry mapping {@code key} to {@code path} with an expected
     * SHA-256 digest.
     *
     * @param key    import path or schema IRI
     * @param path   local target path
     * @param sha256 64 lowercase hexadecimal digits
     * @return digest-locked import-map entry
     */
    public static ImportMapEntry locked(String key, Path path, String sha256) {
        Objects.requireNonNull(sha256, "sha256");
        return new ImportMapEntry(key, path, Optional.of(sha256));
    }
}
