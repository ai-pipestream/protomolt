package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.config.ConceptSchemeMounts;
import ai.protomolt.proto.config.ConfigSource;
import ai.protomolt.proto.config.DistributedConfig;
import ai.protomolt.proto.types.ConceptScheme;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Loads and validates binary protobuf {@link ConceptScheme} files and directories for
 * {@link RepoServices#loadConceptSchemes(List)}.
 */
final class ConceptSchemeFiles {

    private ConceptSchemeFiles() {
    }

    static ConceptSchemeMounts load(List<Path> paths) {
        Objects.requireNonNull(paths, "paths");
        if (paths.isEmpty()) {
            return ConceptSchemeMounts.empty();
        }
        Map<String, ConfigSource.Fetched> loaded = new LinkedHashMap<>();
        for (Path entry : paths) {
            Objects.requireNonNull(entry, "path entry");
            loadEntry(entry, loaded);
        }
        if (loaded.isEmpty()) {
            return ConceptSchemeMounts.empty();
        }
        List<String> schemeIds = new ArrayList<>(loaded.size());
        Map<String, ConfigSource.Fetched> bySubject = new LinkedHashMap<>();
        for (Map.Entry<String, ConfigSource.Fetched> item : loaded.entrySet()) {
            schemeIds.add(item.getKey());
            bySubject.put(ConceptSchemeMounts.SUBJECT_PREFIX + item.getKey(), item.getValue());
        }
        ConfigSource source = subject -> Optional.ofNullable(bySubject.get(subject));
        try (DistributedConfig distributed = DistributedConfig.over(source)) {
            ConceptSchemeMounts mounts = ConceptSchemeMounts.follow(distributed, schemeIds);
            var refresh = distributed.refresh();
            if (!refresh.refused().isEmpty()) {
                var first = refresh.refused().getFirst();
                throw new IllegalArgumentException(
                        "Invalid concept scheme '" + first.subject() + "': " + first.reason());
            }
            return mounts;
        }
    }

    private static void loadEntry(Path entry, Map<String, ConfigSource.Fetched> loaded) {
        String raw = entry.toString();
        int eq = raw.indexOf('=');
        if (eq > 0 && !Files.exists(entry)) {
            String schemeId = raw.substring(0, eq).trim();
            Path file = Path.of(raw.substring(eq + 1).trim());
            loadSingleFile(schemeId, file, loaded);
            return;
        }
        if (!Files.exists(entry)) {
            throw new IllegalArgumentException("Concept scheme path does not exist: " + entry);
        }
        if (Files.isDirectory(entry)) {
            try (var stream = Files.list(entry)) {
                List<Path> files = stream
                        .filter(Files::isRegularFile)
                        .filter(ConceptSchemeFiles::isSupportedFile)
                        .sorted(Comparator.comparing(p -> p.getFileName().toString()))
                        .toList();
                for (Path file : files) {
                    loadSingleFile(schemeIdFromFileName(file), file, loaded);
                }
            } catch (IOException failure) {
                throw new IllegalArgumentException(
                        "Failed to list concept scheme directory " + entry + ": "
                                + failure.getMessage(),
                        failure);
            }
        } else {
            loadSingleFile(schemeIdFromFileName(entry), entry, loaded);
        }
    }

    private static boolean isSupportedFile(Path file) {
        String name = file.getFileName().toString().toLowerCase(Locale.ROOT);
        return name.endsWith(".pb") || name.endsWith(".binpb");
    }

    private static String schemeIdFromFileName(Path file) {
        String name = file.getFileName().toString();
        String lower = name.toLowerCase(Locale.ROOT);
        if (lower.endsWith(".binpb")) {
            return name.substring(0, name.length() - ".binpb".length());
        }
        if (lower.endsWith(".pb")) {
            return name.substring(0, name.length() - ".pb".length());
        }
        return name;
    }

    private static void loadSingleFile(
            String schemeId, Path file, Map<String, ConfigSource.Fetched> out) {
        if (schemeId == null || schemeId.isBlank()) {
            throw new IllegalArgumentException(
                    "Concept scheme ID must not be blank for file: " + file);
        }
        if (!Files.isRegularFile(file)) {
            throw new IllegalArgumentException("Concept scheme file does not exist: " + file);
        }
        if (!isSupportedFile(file)) {
            throw new IllegalArgumentException(
                    "Concept scheme file must be a binary protobuf (.pb or .binpb): " + file);
        }
        if (out.containsKey(schemeId)) {
            throw new IllegalArgumentException(
                    "Duplicate concept scheme ID '" + schemeId + "' at " + file);
        }
        try {
            ConceptScheme scheme = ConceptScheme.parseFrom(Files.readAllBytes(file));
            byte[] encoded = scheme.toByteArray();
            String version = HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(encoded)).substring(0, 16);
            out.put(schemeId, new ConfigSource.Fetched(version, encoded));
        } catch (IOException | NoSuchAlgorithmException failure) {
            throw new IllegalArgumentException(
                    "Failed to load concept scheme '" + schemeId + "' from " + file + ": "
                            + failure.getMessage(),
                    failure);
        }
    }
}
