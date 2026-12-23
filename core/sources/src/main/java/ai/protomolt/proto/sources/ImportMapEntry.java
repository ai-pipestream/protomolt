package ai.protomolt.proto.sources;

import java.nio.file.Path;
import java.util.Objects;
import java.util.Optional;

/**
 * Package-private immutable mapping inside an {@link ImportMap}, binding an import key
 * (a {@code .proto} import path or a schema/ontology IRI) to a normalized local {@link Path}
 * and an optional 64-character lowercase hexadecimal SHA-256 digest lock.
 *
 * @param key    the import identifier as written in {@code import "...";} statements
 * @param path   normalized local filesystem path backing {@code key}
 * @param sha256 optional expected SHA-256 hex digest (64 lowercase hex digits)
 */
record ImportMapEntry(String key, Path path, Optional<String> sha256) {

    ImportMapEntry {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(path, "path");
        Objects.requireNonNull(sha256, "sha256");
        ImportMap.validateKey(key);
        ImportMap.validatePathObject(path);
        sha256.ifPresent(ImportMap::validateSha256Hex);
        path = path.normalize();
    }
}
