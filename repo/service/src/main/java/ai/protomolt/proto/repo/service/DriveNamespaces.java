package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.repo.codec.RepositoryNamespaces;
import ai.protomolt.proto.repo.container.ledger.DriveRecord;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Objects;

/** Physical namespace and temporary-drive identity helpers. */
final class DriveNamespaces {

    static final String TEMPORARY_PREFIX = "protomolt:temporary:v1:";
    static final String DOCUMENTS_SUBPATH = "documents";
    private static final String TEMPORARY_NAMESPACE = "redis-expiring:";
    private static final String PROVIDER_S3 = "s3";
    private static final String PROVIDER_REDIS = "redis";
    private static final String WRITE_POLICY_REPLACE = "replace";
    private static final String S3_PATH_ADDRESSING = "path:";
    private static final String S3_VIRTUAL_ADDRESSING = "virtual:";

    private DriveNamespaces() {
    }

    /** Canonical physical target of a drive record in the stack catalog. */
    record PhysicalNamespace(String canonicalProvider, String endpoint, String namespace) {
        PhysicalNamespace {
            Objects.requireNonNull(canonicalProvider, "canonicalProvider");
            Objects.requireNonNull(endpoint, "endpoint");
            Objects.requireNonNull(namespace, "namespace");
        }
    }

    /**
     * Backing attributes that determine physical stack namespace encoding across S3 and
     * Redis-compatible stores.
     */
    record NamespaceSpec(
            String provider,
            String region,
            boolean pathStyle,
            int ttlSeconds,
            String writePolicy,
            String keyPrefix) {
        NamespaceSpec {
            Objects.requireNonNull(provider, "provider");
            Objects.requireNonNull(region, "region");
            Objects.requireNonNull(writePolicy, "writePolicy");
            Objects.requireNonNull(keyPrefix, "keyPrefix");
        }

        static NamespaceSpec s3(String region, boolean pathStyle) {
            return new NamespaceSpec(PROVIDER_S3, region, pathStyle, 0, WRITE_POLICY_REPLACE, "");
        }

        static NamespaceSpec redis(
                String provider, int ttlSeconds, String writePolicy, String keyPrefix) {
            return new NamespaceSpec(provider, "", false, ttlSeconds, writePolicy, keyPrefix);
        }
    }

    /**
     * Resolves the canonical physical namespace for {@code drive}, or {@code null} when the drive
     * has not yet bound a non-blank bucket.
     */
    static PhysicalNamespace physicalNamespace(
            DriveRecord drive, String endpoint, NamespaceSpec spec) {
        Objects.requireNonNull(drive, "drive");
        Objects.requireNonNull(spec, "spec");
        if (drive.bucket == null || drive.bucket.isBlank()) {
            return null;
        }
        String prefix = RepositoryNamespaces.under(
                drive.prefix == null ? "" : RepoV2Wiring.stripLeadingSlashes(drive.prefix),
                DOCUMENTS_SUBPATH);
        String canonicalProvider = PROVIDER_S3.equals(spec.provider()) ? PROVIDER_S3 : PROVIDER_REDIS;
        String encodedNamespace = formatNamespace(spec, drive.bucket, prefix);
        return new PhysicalNamespace(canonicalProvider, endpoint, encodedNamespace);
    }

    /** Encodes the catalog stack namespace for a resolved backing specification and bucket path. */
    static String formatNamespace(NamespaceSpec spec, String bucket, String prefix) {
        Objects.requireNonNull(spec, "spec");
        if (PROVIDER_S3.equals(spec.provider())) {
            return spec.region().isEmpty()
                    ? bucket + "/" + prefix
                    : PROVIDER_S3 + ":" + encode(spec.region()) + ":"
                            + (spec.pathStyle() ? S3_PATH_ADDRESSING : S3_VIRTUAL_ADDRESSING)
                            + bucket + "/" + prefix;
        }
        String retention = spec.ttlSeconds() > 0
                ? TEMPORARY_NAMESPACE + spec.ttlSeconds() + ":"
                : PROVIDER_REDIS + ":";
        return retention + spec.writePolicy() + ":"
                + encode(spec.keyPrefix()) + ":" + encode(bucket) + ":" + encode(prefix);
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
