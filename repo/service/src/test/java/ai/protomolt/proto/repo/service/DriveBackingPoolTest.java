package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.repo.blob.spi.*;
import ai.protomolt.proto.repo.container.ledger.DriveRecord;
import ai.protomolt.proto.repo.v1.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;

class DriveBackingPoolTest {
    private static final BlobStore STORE = (BlobStore) java.lang.reflect.Proxy.newProxyInstance(
            BlobStore.class.getClassLoader(), new Class<?>[]{BlobStore.class},
            (proxy, method, args) -> { throw new AssertionError("No byte IO expected"); });
    private static final RepoServiceConfig CONFIG = RepoServiceConfig.fromEnvironment(Map.of());
    private static final RepoStorageWiring.Wired DEFAULTS = new RepoStorageWiring.Wired(
            STORE, name -> {}, null, (bucket, key) -> true);

    @Test void sharesCompleteConfigurationAndClosesOnceInReverseOrder() {
        var closed = new ArrayList<String>();
        var opened = new AtomicInteger();
        var providers = BlobStores.of(List.of(provider(opened, closed, Set.of(
                BlobCapability.NON_EXPIRING_WRITES, BlobCapability.PHYSICAL_RECLAMATION))));
        var pool = new DriveBackingPool(CONFIG, providers, DEFAULTS);
        var first = pool.resolve(s3("http://first:9000"));
        assertThat(pool.resolve(s3("http://first:9000"))).isSameAs(first);
        assertThat(pool.resolve(s3("http://second:9000"))).isNotSameAs(first);
        assertThat(opened).hasValue(2);
        pool.close();
        pool.close();
        assertThat(closed).containsExactly("http://second:9000", "http://first:9000");
        assertThatThrownBy(() -> pool.resolve(s3("http://first:9000")))
                .isInstanceOf(IllegalStateException.class).hasMessageContaining("closed");
    }

    @Test void omittedConfigurationBorrowsHostLifetimeWithoutOpeningAnotherProvider() {
        var record = new DriveRecord(); record.provider = "s3";
        try (var pool = new DriveBackingPool(CONFIG, BlobStores.of(List.of()), DEFAULTS)) {
            assertThat(pool.resolve(record).store()).isSameAs(STORE);
            assertThat(pool.resolve(record).provider()).isEqualTo("s3");
            assertThat(pool.resolve(record).endpoint()).isEmpty();
        }
    }

    @Test void failedCapabilityQualificationClosesAndDoesNotPoisonPool() {
        var opened = new AtomicInteger(); var closed = new ArrayList<String>();
        var providers = BlobStores.of(List.of(provider(opened, closed, Set.of())));
        try (var pool = new DriveBackingPool(CONFIG, providers, DEFAULTS)) {
            for (int attempt = 0; attempt < 2; attempt++)
                assertThatThrownBy(() -> pool.resolve(s3("http://first:9000")))
                        .hasMessageContaining("retention capabilities");
        }
        assertThat(opened).hasValue(2);
        assertThat(closed).containsExactly("http://first:9000", "http://first:9000");
    }

    @Test void resolvesCredentialsExplicitlyAndNeverFallsBackWhenMissing() {
        var seen = new ArrayList<Map<String, String>>();
        var provider = new BlobStoreProvider() {
            public String id() { return "s3"; }
            public OpenedBlobStore open(Map<String, String> options) {
                seen.add(options);
                return handle(() -> {});
            }
        };
        var env = Map.of("OTHER_ACCESS_KEY_ID", "access", "OTHER_SECRET_ACCESS_KEY", "secret");
        try (var pool = new DriveBackingPool(CONFIG, BlobStores.of(List.of(provider)), DEFAULTS, env::get)) {
            var record = s3("http://other:9000"); record.credentialsRef = "env:OTHER";
            pool.resolve(record);
            assertThat(seen.getFirst()).containsEntry("access-key", "access").containsEntry("secret-key", "secret");
            record.credentialsRef = "env:MISSING";
            assertThatThrownBy(() -> pool.resolve(record)).hasMessageContaining("incomplete");
            record.credentialsRef = "unknown:OTHER";
            assertThatThrownBy(() -> pool.resolve(record)).hasMessageContaining("env:, profile: or host:default");
            assertThat(seen).hasSize(1);
            record.credentialsRef = "profile:archive";
            pool.resolve(record);
            assertThat(seen.getLast()).containsEntry("credentials-mode", "profile")
                    .containsEntry("profile-name", "archive").doesNotContainKeys("access-key", "secret-key");
        }
    }

    @Test void aNewEndpointNeverImplicitlyReceivesHostCredentials() {
        try (var pool = new DriveBackingPool(CONFIG, BlobStores.of(List.of()), DEFAULTS)) {
            var record = s3("http://another:9000"); record.credentialsRef = null;
            assertThatThrownBy(() -> pool.resolve(record)).hasMessageContaining("explicit credentials_ref");
        }
    }

    @Test void managedStreamingKeepsItsCapabilityGateAndClosesRejectedProvider() {
        var opened = new AtomicInteger(); var closed = new ArrayList<String>();
        var config = CONFIG.withManagedStorage(new ManagedStoragePolicy("generation", "realm", true));
        var providers = BlobStores.of(List.of(provider(opened, closed,
                Set.of(BlobCapability.NON_EXPIRING_WRITES, BlobCapability.PHYSICAL_RECLAMATION))));
        try (var pool = new DriveBackingPool(config, providers, DEFAULTS)) {
            assertThatThrownBy(() -> pool.resolve(s3("http://other:9000"))).hasMessageContaining("retention capabilities");
        }
        assertThat(closed).containsExactly("http://other:9000");
    }

    @Test void secretsCannotBeStoredInRedisProviderConfiguration() {
        try (var pool = new DriveBackingPool(CONFIG, BlobStores.of(List.of()), DEFAULTS)) {
            var drive = new DriveRecord(); drive.provider = "valkey";
            drive.writeProviderConfig(DriveProviderConfig.newBuilder().setRedis(RedisDriveConfig.newBuilder()
                    .setUri("redis://user:password-not-public@host:6379")).build());
            assertThatThrownBy(() -> pool.resolve(drive)).hasMessageContaining("must not contain credentials")
                    .hasMessageNotContaining("password-not-public");
        }
    }

    @Test void refusesExpiryOnQualifiedHostsAndIdentityOverridesBeforeProviderOpen() {
        var config = CONFIG.withManagedStorage(new ManagedStoragePolicy("generation", "realm", true));
        try (var pool = new DriveBackingPool(config, BlobStores.of(List.of()), DEFAULTS)) {
            var redis = new DriveRecord(); redis.provider = "valkey";
            redis.writeProviderConfig(DriveProviderConfig.newBuilder().setRedis(RedisDriveConfig.newBuilder()
                    .setUri("redis://host:6379").setTtlSeconds(5)).build());
            assertThatThrownBy(() -> pool.resolve(redis)).hasMessageContaining("expiring drives");
            var s3 = s3("http://host:9000");
            s3.writeProviderConfig(s3.readProviderConfig().toBuilder().putOptions("endpoint", "http://other:9000").build());
            assertThatThrownBy(() -> pool.resolve(s3)).hasMessageContaining("Unsupported per-drive tuning option");
        }
    }

    @Test void redisNamespacesIncludePrefixWithoutCollisionsAndEndpointsExcludeCredentials() {
        var provider = new BlobStoreProvider() {
            public String id() { return "valkey"; }
            public OpenedBlobStore open(Map<String, String> options) { return handle(() -> {}); }
        };
        try (var pool = new DriveBackingPool(CONFIG, BlobStores.of(List.of(provider)), DEFAULTS, Map.of("KV_USERNAME", "user", "KV_PASSWORD", "secret")::get)) {
            var record = new DriveRecord(); record.provider = "valkey"; record.credentialsRef = "env:KV";
            var redis = RedisDriveConfig.newBuilder().setUri("redis://host:6379/2");
            record.writeProviderConfig(DriveProviderConfig.newBuilder().setRedis(redis).build());
            var a = pool.resolve(record);
            record.writeProviderConfig(DriveProviderConfig.newBuilder().setRedis(redis.setKeyPrefix("p:")).build());
            var b = pool.resolve(record);
            assertThat(a.endpoint()).isEqualTo("redis://host:6379/2");
            assertThat(a.namespace("bucket", "documents")).isNotEqualTo(b.namespace("bucket", "documents"));
        }
    }

    @Test void redisWritePoliciesAreDistinctPhysicalNamespaces() {
        var replace = new DriveBackingPool.Backing("valkey", "redis://host:6379", STORE,
                name -> {}, (bucket, key) -> true, "prefix", "replace");
        var createOnly = new DriveBackingPool.Backing("valkey", "redis://host:6379", STORE,
                name -> {}, (bucket, key) -> true, "prefix", "create-only");
        assertThat(replace.namespace("bucket", "documents"))
                .isNotEqualTo(createOnly.namespace("bucket", "documents"));
    }

    @Test void s3RegionsAndAddressingModesCannotAliasOneStackNamespace() {
        var a = new DriveBackingPool.Backing("s3", "", STORE, name -> {}, (bucket, key) -> true,
                "", "replace", "us-east-1", false);
        var b = new DriveBackingPool.Backing("s3", "", STORE, name -> {}, (bucket, key) -> true,
                "", "replace", "cn-north-1", false);
        var path = new DriveBackingPool.Backing("s3", "", STORE, name -> {}, (bucket, key) -> true,
                "", "replace", "us-east-1", true);
        assertThat(a.namespace("bucket", "documents")).isNotEqualTo(b.namespace("bucket", "documents"))
                .isNotEqualTo(path.namespace("bucket", "documents"));
    }

    @Test void temporaryRedisDrivePropagatesTtlAndQualifiesOnObjectExpiry() {
        var opened = new AtomicInteger(); var closed = new ArrayList<String>(); var seen = new ArrayList<Map<String, String>>();
        var provider = new BlobStoreProvider() {
            public String id() { return "valkey"; }
            public OpenedBlobStore open(Map<String, String> options) {
                opened.incrementAndGet(); seen.add(options);
                // Deliberately no NON_EXPIRING_WRITES: a temporary drive must not need it.
                return new OpenedBlobStore(STORE, () -> closed.add(options.get("uri")),
                        Set.of(BlobCapability.OBJECT_EXPIRY, BlobCapability.PHYSICAL_RECLAMATION), name -> {}, (bucket, key) -> true);
            }
        };
        try (var pool = new DriveBackingPool(CONFIG, BlobStores.of(List.of(provider)), DEFAULTS)) {
            var backing = pool.resolve(redis("redis://host:6379", 300));
            String prefix = DriveNamespaces.temporaryKeyPrefix("", 300);
            assertThat(seen.getFirst()).containsEntry("ttl-seconds", "300").containsEntry("key-prefix", prefix);
            assertThat(backing.namespace("bucket", "documents")).isEqualTo("redis-expiring:300:replace:"
                    + encode(prefix) + ":" + encode("bucket") + ":" + encode("documents"));
            assertThat(DriveNamespaces.temporaryNamespace(backing.namespace("bucket", "documents"))).isTrue();
            assertThat(pool.resolve(redis("redis://host:6379", 300))).isSameAs(backing);
            assertThat(pool.resolve(redis("redis://host:6379", 120))).isNotSameAs(backing);
            assertThat(opened).hasValue(2);
        }
    }

    @Test void temporaryDriveWithoutObjectExpiryIsRefusedAndClosesProvider() {
        var opened = new AtomicInteger(); var closed = new ArrayList<String>();
        var provider = new BlobStoreProvider() {
            public String id() { return "valkey"; }
            public OpenedBlobStore open(Map<String, String> options) {
                opened.incrementAndGet();
                return new OpenedBlobStore(STORE, () -> closed.add(options.get("uri")),
                        Set.of(BlobCapability.PHYSICAL_RECLAMATION), name -> {}, (bucket, key) -> true);
            }
        };
        try (var pool = new DriveBackingPool(CONFIG, BlobStores.of(List.of(provider)), DEFAULTS)) {
            assertThatThrownBy(() -> pool.resolve(redis("redis://host:6379", 60)))
                    .hasMessageContaining("retention capabilities");
            assertThat(opened).hasValue(1);
            assertThat(closed).containsExactly("redis://host:6379");
        }
    }

    @Test void retentionQualifiedHostRefusesTemporaryDriveBeforeOpeningProvider() {
        var config = CONFIG.withManagedStorage(new ManagedStoragePolicy("generation", "realm", true));
        var opened = new AtomicInteger();
        var provider = new BlobStoreProvider() {
            public String id() { return "valkey"; }
            public OpenedBlobStore open(Map<String, String> options) {
                opened.incrementAndGet();
                return new OpenedBlobStore(STORE, () -> {},
                        Set.of(BlobCapability.NON_EXPIRING_WRITES, BlobCapability.PHYSICAL_RECLAMATION,
                                BlobCapability.STREAMING_WRITE, BlobCapability.OBJECT_EXPIRY), name -> {}, (bucket, key) -> true);
            }
        };
        try (var pool = new DriveBackingPool(config, BlobStores.of(List.of(provider)), DEFAULTS)) {
            assertThatThrownBy(() -> pool.resolve(redis("redis://host:6379", 60)))
                    .hasMessageContaining("expiring drives");
            assertThat(opened).hasValue(0);
            pool.resolve(redis("redis://host:6379", 0));
            assertThat(opened).hasValue(1);
        }
    }

    @Test void boundedHostRefusesTemporaryDriveBeforeOpeningProvider() {
        var opened = new AtomicInteger();
        var provider = new BlobStoreProvider() {
            public String id() { return "valkey"; }
            public OpenedBlobStore open(Map<String, String> options) {
                opened.incrementAndGet();
                return handle(() -> {});
            }
        };
        try (var pool = new DriveBackingPool(CONFIG, BlobStores.of(List.of(provider)), DEFAULTS, true,
                environment -> null)) {
            assertThatThrownBy(() -> pool.resolve(redis("redis://host:6379", 60)))
                    .hasMessageContaining("create-only");
            assertThat(opened).hasValue(0);
        }
    }

    @Test void negativeTtlIsRefusedBeforeOpeningProvider() {
        var opened = new AtomicInteger();
        var provider = new BlobStoreProvider() {
            public String id() { return "valkey"; }
            public OpenedBlobStore open(Map<String, String> options) {
                opened.incrementAndGet();
                return handle(() -> {});
            }
        };
        try (var pool = new DriveBackingPool(CONFIG, BlobStores.of(List.of(provider)), DEFAULTS)) {
            assertThatThrownBy(() -> pool.resolve(redis("redis://host:6379", -5)))
                    .hasMessageContaining("must not be negative");
            assertThat(opened).hasValue(0);
        }
    }

    @Test void temporaryNamespacesIsolateTtlAndKeepDurableIdentityByteForByte() {
        var provider = new BlobStoreProvider() {
            public String id() { return "valkey"; }
            public OpenedBlobStore open(Map<String, String> options) {
                return new OpenedBlobStore(STORE, () -> {},
                        Set.of(BlobCapability.NON_EXPIRING_WRITES, BlobCapability.OBJECT_EXPIRY,
                                BlobCapability.PHYSICAL_RECLAMATION), name -> {}, (bucket, key) -> true);
            }
        };
        try (var pool = new DriveBackingPool(CONFIG, BlobStores.of(List.of(provider)), DEFAULTS)) {
            var durable = pool.resolve(redis("redis://host:6379", 0, "p:"));
            var shortTtl = pool.resolve(redis("redis://host:6379", 60, "p:"));
            var longTtl = pool.resolve(redis("redis://host:6379", 120, "p:"));
            // The zero-TTL namespace is exactly the identity a pre-temporary host recorded.
            assertThat(durable.namespace("bucket", "documents")).isEqualTo("redis:replace:"
                    + encode("p:") + ":" + encode("bucket") + ":" + encode("documents"));
            assertThat(shortTtl.namespace("bucket", "documents"))
                    .isNotEqualTo(durable.namespace("bucket", "documents"))
                    .isNotEqualTo(longTtl.namespace("bucket", "documents"));
            assertThat(shortTtl.namespace("bucket", "documents"))
                    .contains(encode(DriveNamespaces.temporaryKeyPrefix("p:", 60)));
            assertThatThrownBy(() -> pool.resolve(redis("redis://host:6379", 0,
                    DriveNamespaces.temporaryKeyPrefix("p:", 60))))
                    .hasMessageContaining("reserved temporary-drive prefix");
        }
    }

    @Test void temporaryKeyPrefixEncodesIdentityAndRejectsDurablePrefixCollision() {
        assertThat(DriveNamespaces.temporaryKeyPrefix("p:", 60))
                .isEqualTo("protomolt:temporary:v1:60:cDo");
        assertThat(DriveNamespaces.temporaryKeyPrefix("", 60))
                .isEqualTo("protomolt:temporary:v1:60:");
        assertThat(DriveNamespaces.temporaryKeyPrefix("p:ttl=60", 60))
                .isNotEqualTo(DriveNamespaces.temporaryKeyPrefix("p", 60));
        assertThat(DriveNamespaces.temporaryKeyPrefix("p", 60))
                .isNotEqualTo(DriveNamespaces.temporaryKeyPrefix("p", 120));
        assertThatThrownBy(() -> DriveNamespaces.temporaryKeyPrefix("p", 0))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test void driveNamespacesEncodesPhysicalAndStackNamespacesAcrossProviders() {
        var unregionalS3 = DriveNamespaces.NamespaceSpec.s3("", false);
        var virtualS3 = DriveNamespaces.NamespaceSpec.s3("us-east-1", false);
        var pathS3 = DriveNamespaces.NamespaceSpec.s3("us-east-1", true);
        assertThat(DriveNamespaces.formatNamespace(unregionalS3, "bucket-a", "documents"))
                .isEqualTo("bucket-a/documents");
        assertThat(DriveNamespaces.formatNamespace(virtualS3, "bucket-a", "sub/documents"))
                .isEqualTo("s3:" + encode("us-east-1") + ":virtual:bucket-a/sub/documents");
        assertThat(DriveNamespaces.formatNamespace(pathS3, "bucket-a", "sub/documents"))
                .isEqualTo("s3:" + encode("us-east-1") + ":path:bucket-a/sub/documents");
        assertThat(DriveNamespaces.temporaryNamespace(
                DriveNamespaces.formatNamespace(pathS3, "bucket-a", "documents"))).isFalse();

        var valkeyDurable = DriveNamespaces.NamespaceSpec.redis("valkey", 0, "replace", "ns:");
        var redisDurable = DriveNamespaces.NamespaceSpec.redis("redis", 0, "replace", "ns:");
        var redisCreateOnly = DriveNamespaces.NamespaceSpec.redis("redis", 0, "create-only", "ns:");
        String tempPrefix = DriveNamespaces.temporaryKeyPrefix("ns:", 90);
        var valkeyExpiring = DriveNamespaces.NamespaceSpec.redis("valkey", 90, "replace", tempPrefix);

        assertThat(DriveNamespaces.formatNamespace(valkeyDurable, "bucket-a", "documents"))
                .isEqualTo("redis:replace:" + encode("ns:") + ":" + encode("bucket-a") + ":" + encode("documents"))
                .isEqualTo(DriveNamespaces.formatNamespace(redisDurable, "bucket-a", "documents"))
                .isNotEqualTo(DriveNamespaces.formatNamespace(redisCreateOnly, "bucket-a", "documents"));
        String expiringEncoded = DriveNamespaces.formatNamespace(valkeyExpiring, "bucket-a", "documents");
        assertThat(expiringEncoded)
                .isEqualTo("redis-expiring:90:replace:" + encode(tempPrefix) + ":"
                        + encode("bucket-a") + ":" + encode("documents"));
        assertThat(DriveNamespaces.temporaryNamespace(expiringEncoded)).isTrue();

        var unbound = new DriveRecord();
        assertThat(DriveNamespaces.physicalNamespace(unbound, "http://s3:9000", pathS3)).isNull();
        unbound.bucket = "   ";
        assertThat(DriveNamespaces.physicalNamespace(unbound, "http://s3:9000", pathS3)).isNull();

        var s3Drive = new DriveRecord();
        s3Drive.bucket = "bucket-a";
        s3Drive.prefix = "///nested/dir";
        var s3Physical = DriveNamespaces.physicalNamespace(s3Drive, "http://s3:9000", pathS3);
        assertThat(s3Physical).isEqualTo(new DriveNamespaces.PhysicalNamespace(
                "s3",
                "http://s3:9000",
                "s3:" + encode("us-east-1") + ":path:bucket-a/nested/dir/documents"));

        var valkeyDrive = new DriveRecord();
        valkeyDrive.bucket = "bucket-a";
        valkeyDrive.prefix = "/shared";
        var redisDrive = new DriveRecord();
        redisDrive.bucket = "bucket-a";
        redisDrive.prefix = "shared";
        var valkeyPhysical = DriveNamespaces.physicalNamespace(valkeyDrive, "redis://host:6379/0", valkeyDurable);
        var redisPhysical = DriveNamespaces.physicalNamespace(redisDrive, "redis://host:6379/0", redisDurable);
        assertThat(valkeyPhysical)
                .isEqualTo(redisPhysical)
                .extracting(DriveNamespaces.PhysicalNamespace::canonicalProvider)
                .isEqualTo("redis");

        var expiringPhysical = DriveNamespaces.physicalNamespace(valkeyDrive, "redis://host:6379/0", valkeyExpiring);
        assertThat(expiringPhysical.canonicalProvider()).isEqualTo("redis");
        assertThat(DriveNamespaces.temporaryNamespace(expiringPhysical.namespace())).isTrue();

        assertThatThrownBy(() -> new DriveNamespaces.NamespaceSpec(null, "", false, 0, "replace", ""))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> DriveNamespaces.physicalNamespace(null, "", pathS3))
                .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> DriveNamespaces.formatNamespace(null, "bucket-a", "documents"))
                .isInstanceOf(NullPointerException.class);
    }

    @Test void perDriveReadThroughCachePoolsSharedHandlesAndIsolatesCacheNamespaceByS3Backend() {
        var s3Opened = new AtomicInteger();
        var s3Closed = new ArrayList<String>();
        var cacheOpened = new AtomicInteger();
        var cacheClosed = new ArrayList<String>();
        var cacheSeen = new ArrayList<Map<String, String>>();
        var s3Reclaimed = new ArrayList<String>();
        var cacheDeleted = new ArrayList<String>();

        var s3Provider = new BlobStoreProvider() {
            public String id() { return "s3"; }
            public OpenedBlobStore open(Map<String, String> options) {
                s3Opened.incrementAndGet();
                return new OpenedBlobStore(STORE, () -> s3Closed.add(options.get("endpoint")),
                        Set.of(BlobCapability.NON_EXPIRING_WRITES, BlobCapability.PHYSICAL_RECLAMATION,
                                BlobCapability.STREAMING_WRITE),
                        name -> {}, (bucket, key) -> s3Reclaimed.add(bucket + "/" + key));
            }
        };
        var cacheStore = (BlobStore) java.lang.reflect.Proxy.newProxyInstance(
                BlobStore.class.getClassLoader(), new Class<?>[]{BlobStore.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "delete" -> cacheDeleted.add(args[0] + "/" + args[1]);
                    case "headObject" -> { throw new BlobStore.BlobNotFoundException("absent"); }
                    default -> { throw new AssertionError("Unexpected cache method: " + method.getName()); }
                });
        var valkeyProvider = new BlobStoreProvider() {
            public String id() { return "valkey"; }
            public OpenedBlobStore open(Map<String, String> options) {
                cacheOpened.incrementAndGet();
                cacheSeen.add(options);
                return new OpenedBlobStore(cacheStore, () -> cacheClosed.add(options.get("uri") + "|" + options.get("key-prefix")),
                        Set.of(BlobCapability.OBJECT_EXPIRY, BlobCapability.PHYSICAL_RECLAMATION),
                        name -> {}, (bucket, key) -> true);
            }
        };
        var env = Map.of("CACHE_A_PASSWORD", "secret-a", "CACHE_A_USERNAME", "cache-user");
        var pool = new DriveBackingPool(CONFIG, BlobStores.of(List.of(s3Provider, valkeyProvider)), DEFAULTS, env::get);

        var cacheConfigA = DriveCacheConfig.newBuilder()
                .setUri("redis://cache:6379/1")
                .setTtlSeconds(60)
                .setMaxCacheableBytes(2048)
                .setKeyPrefix("shared:")
                .setCredentialsRef("env:CACHE_A")
                .build();

        // Two drives on the same S3 endpoint and identical cache config share both handles
        var drive1 = s3WithCache("http://s3-one:9000", "us-east-1", true, cacheConfigA);
        var backing1 = pool.resolve(drive1);
        assertThat(pool.resolve(drive1)).isSameAs(backing1);
        assertThat(backing1.provider()).isEqualTo("s3");
        assertThat(backing1.endpoint()).isEqualTo("http://s3-one:9000");
        assertThat(backing1.temporary()).isFalse();
        assertThat(backing1.store()).isInstanceOf(ai.protomolt.proto.repo.blob.cache.CachingBlobStore.class);
        assertThat(s3Opened).hasValue(1);
        assertThat(cacheOpened).hasValue(1);
        assertThat(cacheSeen.getFirst())
                .containsEntry("uri", "redis://cache-user:secret-a@cache:6379/1")
                .containsEntry("ttl-seconds", "60")
                .containsEntry("max-object-bytes", "2048")
                .containsEntry("key-prefix", "shared:");

        // A drive on a DIFFERENT S3 endpoint with the SAME resolved cache config shares the cache
        // handle but gets a distinct CachingBlobStore with an isolated cacheNamespace!
        var drive2 = s3WithCache("http://s3-two:9000", "us-east-1", true, cacheConfigA);
        var backing2 = pool.resolve(drive2);
        assertThat(backing2).isNotSameAs(backing1);
        assertThat(s3Opened).hasValue(2);
        assertThat(cacheOpened).hasValue(1);
        var caching1 = (ai.protomolt.proto.repo.blob.cache.CachingBlobStore) backing1.store();
        var caching2 = (ai.protomolt.proto.repo.blob.cache.CachingBlobStore) backing2.store();
        assertThat(caching1.cacheNamespace()).isNotEqualTo(caching2.cacheNamespace());
        assertThat(caching1.cacheBucket("same-bucket")).isNotEqualTo(caching2.cacheBucket("same-bucket"));

        // An uncached drive on http://s3-one:9000 reuses the S3 handle without wrapping in a cache
        var uncached1 = pool.resolve(s3("http://s3-one:9000"));
        assertThat(s3Opened).hasValue(2);
        assertThat(uncached1.store()).isSameAs(STORE);

        // Composed reclaimer reclaims from S3 and strictly evicts from the isolated cache bucket
        assertThat(backing1.reclaimer().reclaim("same-bucket", "doc/key")).isTrue();
        assertThat(s3Reclaimed).containsExactly("same-bucket/doc/key");
        assertThat(cacheDeleted).containsExactly(caching1.cacheBucket("same-bucket") + "/doc/key");

        pool.close();
        assertThat(cacheClosed).containsExactly("redis://cache-user:secret-a@cache:6379/1|shared:");
        assertThat(s3Closed).containsExactlyInAnyOrder("http://s3-one:9000", "http://s3-two:9000");
    }

    @Test void refusesInvalidPerDriveReadThroughCacheConfigurationsAndClosesOpenedHandlesOnFailure() {
        var s3Opened = new AtomicInteger();
        var s3Closed = new ArrayList<String>();
        var s3Provider = provider(s3Opened, s3Closed, Set.of(
                BlobCapability.NON_EXPIRING_WRITES, BlobCapability.PHYSICAL_RECLAMATION, BlobCapability.STREAMING_WRITE));
        var nonExpiringCache = new BlobStoreProvider() {
            public String id() { return "redis"; }
            public OpenedBlobStore open(Map<String, String> options) {
                return new OpenedBlobStore(STORE, () -> s3Closed.add("cache:" + options.get("uri")),
                        Set.of(BlobCapability.PHYSICAL_RECLAMATION), name -> {}, (bucket, key) -> true);
            }
        };
        try (var pool = new DriveBackingPool(CONFIG, BlobStores.of(List.of(s3Provider, nonExpiringCache)), DEFAULTS)) {
            var baseCache = DriveCacheConfig.newBuilder()
                    .setProvider("valkey")
                    .setUri("redis://cache:6379")
                    .setTtlSeconds(60)
                    .setMaxCacheableBytes(1024)
                    .build();

            // Invalid provider, blank URI, non-positive TTL/maxCacheableBytes, inline credentials, reserved prefix
            assertThatThrownBy(() -> pool.resolve(s3WithCache("http://s3:9000", "us-east-1", true,
                    baseCache.toBuilder().setProvider("memcached").build())))
                    .hasMessageContaining("valkey or redis");
            assertThatThrownBy(() -> pool.resolve(s3WithCache("http://s3:9000", "us-east-1", true,
                    baseCache.toBuilder().clearUri().build())))
                    .hasMessageContaining("non-blank uri");
            assertThatThrownBy(() -> pool.resolve(s3WithCache("http://s3:9000", "us-east-1", true,
                    baseCache.toBuilder().setTtlSeconds(0).build())))
                    .hasMessageContaining("ttl_seconds must be positive");
            assertThatThrownBy(() -> pool.resolve(s3WithCache("http://s3:9000", "us-east-1", true,
                    baseCache.toBuilder().setTtlSeconds(-5).build())))
                    .hasMessageContaining("ttl_seconds must be positive");
            assertThatThrownBy(() -> pool.resolve(s3WithCache("http://s3:9000", "us-east-1", true,
                    baseCache.toBuilder().setMaxCacheableBytes(0).build())))
                    .hasMessageContaining("max_cacheable_bytes must be positive");
            assertThatThrownBy(() -> pool.resolve(s3WithCache("http://s3:9000", "us-east-1", true,
                    baseCache.toBuilder().setUri("redis://user:secret@cache:6379").build())))
                    .hasMessageContaining("must not contain credentials")
                    .hasMessageNotContaining("secret");
            assertThatThrownBy(() -> pool.resolve(s3WithCache("http://s3:9000", "us-east-1", true,
                    baseCache.toBuilder().setKeyPrefix(DriveNamespaces.temporaryKeyPrefix("p", 60)).build())))
                    .hasMessageContaining("reserved temporary-drive prefix");
            assertThatThrownBy(() -> pool.resolve(s3WithCache("http://s3:9000", "us-east-1", true,
                    baseCache.toBuilder().setCredentialsRef("env:MISSING_CACHE").build())))
                    .hasMessageContaining("incomplete");
            assertThat(s3Opened).hasValue(0);

            // When cache provider lacks OBJECT_EXPIRY, both the cache handle and newly opened S3 handle close
            assertThatThrownBy(() -> pool.resolve(s3WithCache("http://s3-fail:9000", "us-east-1", true,
                    baseCache.toBuilder().setProvider("redis").build())))
                    .hasMessageContaining("expiry and reclamation capabilities");
            assertThat(s3Opened).hasValue(1);
            assertThat(s3Closed).containsExactly("cache:redis://cache:6379", "http://s3-fail:9000");
        }
    }

    private static DriveRecord s3WithCache(
            String endpoint, String region, boolean pathStyle, DriveCacheConfig cache) {
        var record = new DriveRecord();
        record.provider = "s3";
        record.region = region;
        record.credentialsRef = "host:default";
        record.writeProviderConfig(DriveProviderConfig.newBuilder()
                .setS3(S3DriveConfig.newBuilder()
                        .setEndpointOverride(endpoint)
                        .setForcePathStyle(pathStyle)
                        .setReadThroughCache(cache))
                .build());
        return record;
    }

    private static DriveRecord redis(String uri, int ttlSeconds) {
        return redis(uri, ttlSeconds, "");
    }

    private static DriveRecord redis(String uri, int ttlSeconds, String keyPrefix) {
        var record = new DriveRecord(); record.provider = "valkey";
        record.writeProviderConfig(DriveProviderConfig.newBuilder().setRedis(RedisDriveConfig.newBuilder()
                .setUri(uri).setTtlSeconds(ttlSeconds).setKeyPrefix(keyPrefix)).build());
        return record;
    }

    private static String encode(String value) {
        return Base64.getUrlEncoder().withoutPadding().encodeToString(value.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    @Test void slowResolveDoesNotBlockUnrelatedNamespacesAndDeduplicatesSameIdentity() throws Exception {
        var slowEntered = new java.util.concurrent.CountDownLatch(1);
        var releaseSlow = new java.util.concurrent.CountDownLatch(1);
        var slowOpened = new AtomicInteger();
        var fastOpened = new AtomicInteger();
        var closed = java.util.Collections.synchronizedList(new ArrayList<String>());
        var slowStore = uniqueStore("slow");

        var s3Provider = new BlobStoreProvider() {
            public String id() { return "s3"; }
            public OpenedBlobStore open(Map<String, String> options) {
                String endpoint = options.get("endpoint");
                if (endpoint.toLowerCase(Locale.ROOT).contains("slow")) {
                    slowOpened.incrementAndGet();
                    slowEntered.countDown();
                    try {
                        if (!releaseSlow.await(10, java.util.concurrent.TimeUnit.SECONDS)) {
                            throw new AssertionError("Timed out waiting to release slow open");
                        }
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError(interrupted);
                    }
                    return new OpenedBlobStore(slowStore, () -> closed.add("slow"),
                            Set.of(BlobCapability.NON_EXPIRING_WRITES, BlobCapability.PHYSICAL_RECLAMATION),
                            name -> {}, (bucket, key) -> true);
                }
                fastOpened.incrementAndGet();
                BlobStore distinctFast = uniqueStore(endpoint);
                return new OpenedBlobStore(distinctFast, () -> closed.add(endpoint),
                        Set.of(BlobCapability.NON_EXPIRING_WRITES, BlobCapability.PHYSICAL_RECLAMATION),
                        name -> {}, (bucket, key) -> true);
            }
        };

        var pool = new DriveBackingPool(CONFIG, BlobStores.of(List.of(s3Provider)), DEFAULTS);
        try (var executor = java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor()) {
            var slowFirst = executor.submit(() -> pool.resolve(s3("http://slow:9000", "bucket-slow", "a")));
            assertThat(slowEntered.await(5, java.util.concurrent.TimeUnit.SECONDS)).isTrue();

            // Normalized equivalent endpoint joins the in-flight open instead of opening a second handle
            var slowAlias = executor.submit(() -> pool.resolve(s3("http://SLOW:9000/", "bucket-slow", "a")));

            // Unrelated endpoints complete promptly while http://slow:9000 is still blocked inside open()
            var fastA = executor.submit(() -> pool.resolve(s3("http://fast-a:9000", "bucket-a", "a")));
            var fastB = executor.submit(() -> pool.resolve(s3("http://fast-b:9000", "bucket-b", "b")));
            assertThat(fastA.get(2, java.util.concurrent.TimeUnit.SECONDS).endpoint()).isEqualTo("http://fast-a:9000");
            assertThat(fastB.get(2, java.util.concurrent.TimeUnit.SECONDS).endpoint()).isEqualTo("http://fast-b:9000");
            assertThat(fastOpened).hasValue(2);
            assertThat(slowFirst.isDone()).isFalse();

            releaseSlow.countDown();
            var resolvedSlow1 = slowFirst.get(5, java.util.concurrent.TimeUnit.SECONDS);
            var resolvedSlow2 = slowAlias.get(5, java.util.concurrent.TimeUnit.SECONDS);
            assertThat(resolvedSlow2).isSameAs(resolvedSlow1);
            assertThat(resolvedSlow1.store()).isSameAs(slowStore);
            assertThat(slowOpened).hasValue(1);
        } finally {
            releaseSlow.countDown();
            pool.close();
        }
        assertThat(closed).containsExactlyInAnyOrder("slow", "http://fast-a:9000", "http://fast-b:9000");
    }

    @Test void redisAndValkeyAliasesAndHostDefaultsShareOneCanonicalStoreHandle() {
        var opened = new AtomicInteger();
        var closed = java.util.Collections.synchronizedList(new ArrayList<String>());
        BlobStoreProvider valkeyProvider = new BlobStoreProvider() {
            public String id() { return "valkey"; }
            public String identityProviderId() { return "redis"; }
            public OpenedBlobStore open(Map<String, String> options) {
                int n = opened.incrementAndGet();
                return new OpenedBlobStore(uniqueStore("valkey-" + n), () -> closed.add("valkey:" + options.get("uri")),
                        Set.of(BlobCapability.NON_EXPIRING_WRITES, BlobCapability.PHYSICAL_RECLAMATION),
                        name -> {}, (bucket, key) -> true);
            }
        };
        BlobStoreProvider redisProvider = new BlobStoreProvider() {
            public String id() { return "redis"; }
            public OpenedBlobStore open(Map<String, String> options) {
                int n = opened.incrementAndGet();
                return new OpenedBlobStore(uniqueStore("redis-" + n), () -> closed.add("redis:" + options.get("uri")),
                        Set.of(BlobCapability.NON_EXPIRING_WRITES, BlobCapability.PHYSICAL_RECLAMATION),
                        name -> {}, (bucket, key) -> true);
            }
        };

        try (var pool = new DriveBackingPool(CONFIG, BlobStores.of(List.of(valkeyProvider, redisProvider)), DEFAULTS)) {
            var valkeyDrive = redisDrive("valkey", "redis://HOST:6379", 0, "aliases", 4096L, "shared-bucket", "/same");
            var redisDrive = redisDrive("redis", "redis://host:6379/00", 0, "aliases", 4096L, "shared-bucket", "same");

            var first = pool.resolve(valkeyDrive);
            var second = pool.resolve(redisDrive);
            assertThat(opened).as("compatible valkey and redis aliases open one physical store").hasValue(1);
            assertThat(second.store()).isSameAs(first.store());
            assertThat(second.identity()).isEqualTo(first.identity());
            assertThat(first.endpoint()).isEqualTo("redis://host:6379/0");
            assertThat(second.endpoint()).isEqualTo("redis://host:6379/0");
            assertThat(first.namespace("shared-bucket", "same/documents"))
                    .isEqualTo(second.namespace("shared-bucket", "same/documents"));
        }
        assertThat(closed).hasSize(1);

        // Host defaults registered under either "redis" or "valkey" share their handle across both aliases
        for (String hostMode : List.of("valkey", "redis")) {
            var hostConfig = RepoServiceConfig.fromEnvironment(Map.of(
                    RepoServiceConfig.ENV_BLOB_STORE, hostMode,
                    RepoServiceConfig.ENV_VALKEY_URI, "redis://localhost:6379"));
            try (var pool = new DriveBackingPool(hostConfig, BlobStores.of(List.of()), DEFAULTS)) {
                var inheritedValkey = new DriveRecord();
                inheritedValkey.provider = "valkey";
                inheritedValkey.bucket = "host-b";
                inheritedValkey.prefix = "same";

                var explicitRedis = redisDrive(
                        "redis",
                        "redis://LOCALHOST:6379/00",
                        0,
                        "",
                        hostConfig.redisMaxObjectBytes(),
                        "host-b",
                        "same");
                var explicitValkey = redisDrive(
                        "valkey",
                        "redis://localhost:6379/0",
                        0,
                        "",
                        hostConfig.redisMaxObjectBytes(),
                        "host-b",
                        "same");

                assertThat(pool.resolve(inheritedValkey).store()).isSameAs(STORE);
                assertThat(pool.resolve(explicitRedis).store()).isSameAs(STORE);
                assertThat(pool.resolve(explicitValkey).store()).isSameAs(STORE);
            }
        }
    }

    @Test void conflictingOptionsForSamePhysicalNamespaceFailInsteadOfLettingFirstCallerWin() {
        var opened = new AtomicInteger();
        BlobStoreProvider valkeyProvider = new BlobStoreProvider() {
            public String id() { return "valkey"; }
            public OpenedBlobStore open(Map<String, String> options) {
                opened.incrementAndGet();
                return handle(() -> {});
            }
        };
        BlobStoreProvider redisProvider = new BlobStoreProvider() {
            public String id() { return "redis"; }
            public OpenedBlobStore open(Map<String, String> options) {
                opened.incrementAndGet();
                return handle(() -> {});
            }
        };
        var env = Map.of("KV_A_PASSWORD", "secret-a", "KV_B_PASSWORD", "secret-b");
        try (var pool = new DriveBackingPool(
                CONFIG, BlobStores.of(List.of(valkeyProvider, redisProvider)), DEFAULTS, env::get)) {
            var first = redisDrive("valkey", "redis://host:6379", 0, "ns", 1024L, "bucket-1", "/docs");
            first.credentialsRef = "env:KV_A";
            pool.resolve(first);
            assertThat(opened).hasValue(1);

            // Different max_object_bytes on the same physical namespace is refused before opening another handle
            var conflictingLimit = redisDrive("redis", "redis://HOST:6379/00", 0, "ns", 8192L, "bucket-1", "docs");
            conflictingLimit.credentialsRef = "env:KV_A";
            assertThatThrownBy(() -> pool.resolve(conflictingLimit))
                    .isInstanceOfSatisfying(ai.protomolt.proto.repo.spi.RepositoryException.class, failure ->
                            assertThat(failure.code())
                                    .isEqualTo(ai.protomolt.proto.repo.spi.RepositoryException.Code.FAILED_PRECONDITION))
                    .hasMessageContaining("conflicts");
            assertThat(opened).hasValue(1);

            // Different credentials on the same physical namespace are also refused without echoing secrets
            var conflictingCreds = redisDrive("redis", "redis://host:6379/0", 0, "ns", 1024L, "bucket-1", "docs");
            conflictingCreds.credentialsRef = "env:KV_B";
            assertThatThrownBy(() -> pool.resolve(conflictingCreds))
                    .hasMessageContaining("conflicts")
                    .hasMessageNotContaining("secret-b");
            assertThat(opened).hasValue(1);

            // A different prefix on the same endpoint and bucket is a distinct physical namespace and succeeds
            var distinctNamespace = redisDrive("redis", "redis://host:6379/0", 0, "ns", 8192L, "bucket-1", "other");
            distinctNamespace.credentialsRef = "env:KV_A";
            assertThat(pool.resolve(distinctNamespace)).isNotNull();
            assertThat(opened).hasValue(2);
        }

        // S3 drives targeting the same (endpoint, region, pathStyle, bucket, prefix) cannot mix cached and uncached
        var s3Opened = new AtomicInteger();
        var s3Provider = provider(s3Opened, new ArrayList<>(), Set.of(
                BlobCapability.NON_EXPIRING_WRITES, BlobCapability.PHYSICAL_RECLAMATION));
        var cacheProvider = new BlobStoreProvider() {
            public String id() { return "valkey"; }
            public OpenedBlobStore open(Map<String, String> options) {
                return new OpenedBlobStore(uniqueStore("cache"), () -> {},
                        Set.of(BlobCapability.OBJECT_EXPIRY, BlobCapability.PHYSICAL_RECLAMATION),
                        name -> {}, (bucket, key) -> true);
            }
        };
        try (var pool = new DriveBackingPool(
                CONFIG, BlobStores.of(List.of(s3Provider, cacheProvider)), DEFAULTS)) {
            var cache = DriveCacheConfig.newBuilder()
                    .setProvider("valkey")
                    .setUri("redis://cache:6379")
                    .setTtlSeconds(60)
                    .setMaxCacheableBytes(1024)
                    .build();
            var cached = s3WithCache("http://s3-shared:9000", "us-east-1", true, cache);
            cached.bucket = "shared-bucket";
            cached.prefix = "shared-prefix";
            pool.resolve(cached);

            var uncachedSameNamespace = s3("http://s3-shared:9000", "shared-bucket", "shared-prefix");
            assertThatThrownBy(() -> pool.resolve(uncachedSameNamespace))
                    .hasMessageContaining("conflicts");

            var uncachedDistinctPrefix = s3("http://s3-shared:9000", "shared-bucket", "other-prefix");
            assertThat(pool.resolve(uncachedDistinctPrefix).store()).isSameAs(STORE);
            assertThat(s3Opened).hasValue(1);
        }
    }

    private static BlobStore uniqueStore(String label) {
        return (BlobStore) java.lang.reflect.Proxy.newProxyInstance(
                BlobStore.class.getClassLoader(), new Class<?>[]{BlobStore.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "equals" -> proxy == args[0];
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "toString" -> "BlobStore[" + label + "]";
                    default -> throw new AssertionError("No byte IO expected on " + label);
                });
    }

    private static DriveRecord redisDrive(
            String provider, String uri, int ttlSeconds, String keyPrefix, long maxObjectBytes,
            String bucket, String prefix) {
        var record = new DriveRecord();
        record.provider = provider;
        record.bucket = bucket;
        record.prefix = prefix;
        record.writeProviderConfig(DriveProviderConfig.newBuilder()
                .setRedis(RedisDriveConfig.newBuilder()
                        .setUri(uri)
                        .setTtlSeconds(ttlSeconds)
                        .setKeyPrefix(keyPrefix)
                        .setMaxObjectBytes(maxObjectBytes))
                .build());
        return record;
    }

    private static DriveRecord s3(String endpoint) {
        return s3(endpoint, null, null);
    }

    private static DriveRecord s3(String endpoint, String bucket, String prefix) {
        var record = new DriveRecord(); record.provider = "s3"; record.region = "us-east-1";
        record.bucket = bucket;
        record.prefix = prefix;
        record.credentialsRef = "host:default";
        record.writeProviderConfig(DriveProviderConfig.newBuilder().setS3(S3DriveConfig.newBuilder()
                .setEndpointOverride(endpoint).setForcePathStyle(true)).build());
        return record;
    }
    private static OpenedBlobStore handle(AutoCloseable close) {
        return new OpenedBlobStore(STORE, close, Set.of(BlobCapability.NON_EXPIRING_WRITES,
                BlobCapability.PHYSICAL_RECLAMATION), name -> {}, (bucket, key) -> true);
    }
    private static BlobStoreProvider provider(AtomicInteger opened, List<String> closed, Set<BlobCapability> capabilities) {
        return new BlobStoreProvider() {
            public String id() { return "s3"; }
            public OpenedBlobStore open(Map<String, String> options) {
                opened.incrementAndGet();
                return new OpenedBlobStore(STORE, () -> closed.add(options.get("endpoint")), capabilities,
                        name -> {}, (bucket, key) -> true);
            }
        };
    }
}
