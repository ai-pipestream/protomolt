package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.repo.codec.RepositoryNamespaces;
import ai.protomolt.proto.repo.container.ledger.DriveRecord;
import java.nio.charset.StandardCharsets;
import java.util.Base64;

/** Physical namespace and temporary-drive identity helpers. */
final class DriveNamespaces {

    static final String TEMPORARY_PREFIX = "protomolt:temporary:v1:";
    private static final String TEMPORARY_NAMESPACE = "redis-expiring:";
    static final String DOCUMENTS_SUBPATH = "documents";

    private DriveNamespaces() {
    }

    record PhysicalNamespace(String canonicalProvider, String endpoint, String namespace) {}

    static PhysicalNamespace physicalNamespace(
            DriveRecord drive,
            String provider,
            String endpoint,
            String keyPrefix,
            String writePolicy,
            String region,
            boolean pathStyle,
            int ttlSeconds) {
        if (drive.bucket == null || drive.bucket.isBlank()) {
            return null;
        }
        String prefix = RepositoryNamespaces.under(
                drive.prefix == null ? "" : RepoV2Wiring.stripLeadingSlashes(drive.prefix),
                DOCUMENTS_SUBPATH);
        String canonicalProvider = "s3".equals(provider) ? "s3" : "redis";
        String encodedNamespace = formatNamespace(
                provider, region, pathStyle, ttlSeconds, writePolicy, keyPrefix, drive.bucket, prefix);
        return new PhysicalNamespace(canonicalProvider, endpoint, encodedNamespace);
    }

    static String formatNamespace(
            String provider,
            String region,
            boolean pathStyle,
            int ttlSeconds,
            String writePolicy,
            String keyPrefix,
            String bucket,
            String prefix) {
        if ("s3".equals(provider)) {
            return region.isEmpty()
                    ? bucket + "/" + prefix
                    : "s3:" + encode(region) + ":" + (pathStyle ? "path:" : "virtual:") + bucket + "/" + prefix;
        }
        String retention = ttlSeconds > 0 ? TEMPORARY_NAMESPACE + ttlSeconds + ":" : "redis:";
        return retention + writePolicy + ":" + encode(keyPrefix) + ":" + encode(bucket) + ":" + encode(prefix);
    }

    /** Encodes temporary identity under a prefix rejected for durable drive configurations. */
    static String temporaryKeyPrefix(String configuredPrefix, int ttlSeconds) {
        if (ttlSeconds <= 0) {
            throw new IllegalArgumentException("Temporary drives need a positive TTL");
        }
        return TEMPORARY_PREFIX + ttlSeconds + ":" + encode(configuredPrefix);
    }

    static boolean temporaryNamespace(String namespace) {
        return namespace.startsWith(TEMPORARY_NAMESPACE);
    }

    private static String encode(String value) {
        return Base64.getUrlEncoder()
                .withoutPadding()
                .encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }
}
