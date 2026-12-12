package ai.protomolt.proto.repo.service;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/** Environment aliases, defaults, normalization, and path parsing for {@link RepoServiceConfig}. */
final class RepoServiceConfigSupport {

    private RepoServiceConfigSupport() {
    }

    static String normalizeBlobStore(String blobStore, boolean s3ConditionalWrites) {
        String resolved = (blobStore == null || blobStore.isBlank())
                ? RepoServiceConfig.BLOB_STORE_S3
                : blobStore.trim().toLowerCase(Locale.ROOT);
        if (resolved.equals(RepoServiceConfig.BLOB_STORE_REPO)
                || resolved.equals(RepoServiceConfig.BLOB_STORE_REPO_INPROCESS)) {
            throw new IllegalArgumentException("Remote repository blob storage is retired: " + resolved);
        }
        if (!resolved.equals(RepoServiceConfig.BLOB_STORE_S3)
                && !resolved.equals(RepoServiceConfig.BLOB_STORE_VALKEY)
                && !resolved.equals(RepoServiceConfig.BLOB_STORE_S3_VALKEY_CACHE)
                && !resolved.equals(RepoServiceConfig.BLOB_STORE_REDIS)
                && !resolved.equals(RepoServiceConfig.BLOB_STORE_S3_REDIS_CACHE)) {
            throw new IllegalArgumentException(RepoServiceConfig.ENV_BLOB_STORE
                    + " must be one of s3|valkey|s3-valkey-cache|redis|s3-redis-cache");
        }
        if (s3ConditionalWrites
                && !resolved.equals(RepoServiceConfig.BLOB_STORE_S3)
                && !resolved.equals(RepoServiceConfig.BLOB_STORE_S3_VALKEY_CACHE)
                && !resolved.equals(RepoServiceConfig.BLOB_STORE_S3_REDIS_CACHE)) {
            throw new IllegalArgumentException(RepoServiceConfig.ENV_S3_CONDITIONAL_WRITES
                    + " requires s3, s3-valkey-cache or s3-redis-cache backing storage");
        }
        return resolved;
    }

    static String normalizePurgeQueue(String purgeQueue, String kafkaBootstrapServers) {
        String resolved = (purgeQueue == null || purgeQueue.isBlank())
                ? RepoServiceConfig.PURGE_QUEUE_JDBC
                : purgeQueue.trim().toLowerCase(Locale.ROOT);
        if (!resolved.equals(RepoServiceConfig.PURGE_QUEUE_JDBC)
                && !resolved.equals(RepoServiceConfig.PURGE_QUEUE_KAFKA)) {
            throw new IllegalArgumentException(
                    RepoServiceConfig.ENV_PURGE_QUEUE + " must be one of jdbc|kafka");
        }
        if (resolved.equals(RepoServiceConfig.PURGE_QUEUE_KAFKA) && kafkaBootstrapServers == null) {
            throw new IllegalArgumentException(RepoServiceConfig.ENV_KAFKA_BOOTSTRAP_SERVERS
                    + " is required when " + RepoServiceConfig.ENV_PURGE_QUEUE + "="
                    + RepoServiceConfig.PURGE_QUEUE_KAFKA);
        }
        return resolved;
    }

    static RepoOutboxConfig resolveOutbox(
            RepoOutboxConfig outbox, String kafkaBootstrapServers, String purgeQueue) {
        if (outbox == null) {
            return kafkaBootstrapServers != null ? RepoOutboxConfig.kafka() : RepoOutboxConfig.off();
        }
        boolean kafkaUsedOnlyForPurge = RepoServiceConfig.PURGE_QUEUE_KAFKA.equals(purgeQueue);
        if (outbox.kafkaEnabled() && kafkaBootstrapServers == null) {
            throw new IllegalArgumentException(RepoServiceConfig.ENV_KAFKA_BOOTSTRAP_SERVERS
                    + " is required when " + RepoOutboxConfig.ENV_OUTBOX_TRANSPORT + "=kafka");
        }
        if (!outbox.kafkaEnabled() && kafkaBootstrapServers != null && !kafkaUsedOnlyForPurge) {
            throw new IllegalArgumentException(RepoServiceConfig.ENV_KAFKA_BOOTSTRAP_SERVERS
                    + " conflicts with outbox choice " + outbox.choice());
        }
        return outbox;
    }

    static int defaultRedisTtlSeconds(String blobStore) {
        if (blobStore == null) {
            return RepoServiceConfig.DEFAULT_REDIS_TTL_SECONDS;
        }
        String normalized = blobStore.trim().toLowerCase(Locale.ROOT);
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
