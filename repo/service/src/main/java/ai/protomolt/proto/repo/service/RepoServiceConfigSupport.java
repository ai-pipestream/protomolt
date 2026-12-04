package ai.protomolt.proto.repo.service;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/** Environment aliases, defaults, and path parsing for {@link RepoServiceConfig}. */
final class RepoServiceConfigSupport {

    private RepoServiceConfigSupport() {
    }

    static int defaultRedisTtlSeconds(String blobStore) {
        if (blobStore == null) {
            return RepoServiceConfig.DEFAULT_REDIS_TTL_SECONDS;
        }
        String normalized = blobStore.trim().toLowerCase(java.util.Locale.ROOT);
        return RepoServiceConfig.BLOB_STORE_S3_VALKEY_CACHE.equals(normalized)
                || RepoServiceConfig.BLOB_STORE_S3_REDIS_CACHE.equals(normalized)
                ? RepoServiceConfig.DEFAULT_REDIS_CACHE_TTL_SECONDS
                : RepoServiceConfig.DEFAULT_REDIS_TTL_SECONDS;
    }

    static String alias(java.util.Map<String, String> environment, String preferred, String legacy) {
        if (environment.containsKey(preferred) && environment.containsKey(legacy)
                && !java.util.Objects.equals(environment.get(preferred), environment.get(legacy))) {
            throw new IllegalArgumentException(preferred + " conflicts with " + legacy);
        }
        return environment.containsKey(preferred) ? preferred : legacy;
    }

    static List<Path> parseConceptSchemePaths(java.util.Map<String, String> environment) {
        String raw = blankToNull(environment.get(RepoServiceConfig.ENV_CONCEPT_SCHEMES));
        if (raw == null) {
            raw = blankToNull(environment.get(RepoServiceConfig.ENV_CONCEPT_SCHEME_PATHS));
        }
        return parseConceptSchemePaths(raw);
    }

    static List<Path> parseConceptSchemePaths(String raw) {
        if (raw == null || raw.isBlank()) {
            return List.of();
        }
        List<Path> paths = new ArrayList<>();
        int start = 0;
        int len = raw.length();
        for (int i = 0; i <= len; i++) {
            char c = i < len ? raw.charAt(i) : ',';
            if (c == ',' || c == ';') {
                String trimmed = raw.substring(start, i).trim();
                if (!trimmed.isEmpty()) {
                    paths.add(Path.of(trimmed));
                }
                start = i + 1;
            }
        }
        return List.copyOf(paths);
    }

    static String blankToNull(String value) {
        return value == null || value.isBlank() ? null : value.trim();
    }
}
