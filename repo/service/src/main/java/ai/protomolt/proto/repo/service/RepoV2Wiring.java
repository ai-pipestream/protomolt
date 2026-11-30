package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.authz.AuthenticatedCaller;
import ai.protomolt.proto.config.ConceptSchemeMounts;
import ai.protomolt.proto.repo.accession.AccessionGrpcService;
import ai.protomolt.proto.repo.accession.DocumentDeletes;
import ai.protomolt.proto.repo.accession.DocumentLists;
import ai.protomolt.proto.repo.accession.DocumentPurges;
import ai.protomolt.proto.repo.accession.DocumentReads;
import ai.protomolt.proto.repo.accession.DocumentSaves;
import ai.protomolt.proto.repo.accession.DocumentUploads;
import ai.protomolt.proto.repo.accession.OutboxRelay;
import ai.protomolt.proto.repo.admission.BuiltinDocumentSchema;
import ai.protomolt.proto.repo.admission.DocumentSchemaAdmission;
import ai.protomolt.proto.repo.admission.DocumentSchemas;
import ai.protomolt.proto.repo.blob.spi.BlobStore;
import ai.protomolt.proto.repo.catalog.CatalogConfig;
import ai.protomolt.proto.repo.catalog.CatalogException;
import ai.protomolt.proto.repo.catalog.PostgresCatalog;
import ai.protomolt.proto.repo.codec.RepositoryNamespaces;
import ai.protomolt.proto.repo.container.ledger.DriveLedger;
import ai.protomolt.proto.repo.container.ledger.DriveRecord;
import ai.protomolt.proto.repo.spi.PurgeAuthorization;
import ai.protomolt.proto.repo.spi.RepositoryCaller;
import ai.protomolt.proto.repo.spi.RepositoryException;
import ai.protomolt.proto.repo.stack.BlobStoreStack;
import ai.protomolt.proto.repo.stack.Stack;
import ai.protomolt.proto.repo.v2.StackRecord;
import ai.protomolt.proto.validate.spi.ConceptSchemeCatalog;
import java.time.Clock;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Builds the parts-based v2 document stack: the catalog in its own schema on
 * the ledger database, the dynamic per-account drive resolution onto pooled
 * provider backends, the save/read/delete/list/purge operations, the
 * accession service, the internal step credential, and the Kafka outbox
 * relay when eventing is configured. A builder only: the catalog and the
 * publisher register with the caller's {@link OwnedResources} in the same
 * order as before, and the caller owns start/stop and the close order.
 */
final class RepoV2Wiring {

    private RepoV2Wiring() {
    }

    /**
     * What the v2 wiring produced; {@code relay} is null without Kafka eventing.
     * The drives, resolver and limits are the ones the saves run with, for a
     * host that writes through its own {@link DocumentSaves} over the same store.
     */
    record Wired(PostgresCatalog catalog, DocumentUploads uploads, OutboxRelay relay,
            AccessionGrpcService accession, DocumentSaves.Drives drives,
            DocumentSchemaAdmission.Resolver resolver, DocumentSchemaAdmission.Limits limits) {
    }

    /**
     * Wires the v2 document service.
     *
     * @param catalogSchema the schema the catalog migrates into on the ledger database
     * @param admittedSchemas the module-contributed schema definitions, read per admission
     * @param reflectedSchemas the definition of a type URL nothing compiled in defines, as a
     *        configured reflection source serves it at this admission; {@code null} when no
     *        source knows the type or none is configured
     * @param bindCaller the composition's v2 caller binding
     * @param readBudget the host read byte budget verified reads reserve on
     * @param conceptSchemes the host's mounted concept schemes, read per save and per
     *        concept-filtered page; {@link ConceptSchemeMounts#empty()} when none are configured
     */
    static Wired wire(RepoServiceConfig config, OwnedResources owned, DriveLedger driveLedger,
            DriveBackingPool pool, String catalogSchema,
            Supplier<Map<String, DocumentSchemaAdmission.Definition>> admittedSchemas,
            Function<String, DocumentSchemaAdmission.Definition> reflectedSchemas,
            Function<AuthenticatedCaller, RepositoryCaller> bindCaller, ReadByteBudget readBudget,
            Supplier<ConceptSchemeMounts> conceptSchemes) {
        return wire(config, owned, driveLedger, pool, catalogSchema, admittedSchemas,
                reflectedSchemas, bindCaller, readBudget, conceptSchemes, false);
    }

    static Wired wire(RepoServiceConfig config, OwnedResources owned, DriveLedger driveLedger,
            DriveBackingPool pool, String catalogSchema,
            Supplier<Map<String, DocumentSchemaAdmission.Definition>> admittedSchemas,
            Function<String, DocumentSchemaAdmission.Definition> reflectedSchemas,
            Function<AuthenticatedCaller, RepositoryCaller> bindCaller, ReadByteBudget readBudget,
            Supplier<ConceptSchemeMounts> conceptSchemes, boolean admitExternalSchemas) {
        // The parts-based v2 document service. The catalog shares the ledger's
        // database in its own schema; the ledger's Flyway history occupies the
        // default one.
        final PostgresCatalog catalog = owned.add(new PostgresCatalog(
                new CatalogConfig(config.ledger().jdbcUrl(),
                        config.ledger().username(), config.ledger().password(), config.ledger().maxPoolSize()),
                catalogSchema));
        var v2Drives = drives(catalog, driveLedger, pool);
        var limits = DocumentSchemaAdmission.Limits.SERVICE_DEFAULTS;
        DocumentSchemaAdmission.Resolver builtinSchemas =
                selection -> {
                    if (selection.typeUrl().equals("type.googleapis.com/ai.protomolt.proto.repo.v1.SearchMetadata"))
                        return BuiltinDocumentSchema.definition(
                                ai.protomolt.proto.repo.v1.SearchMetadata.getDescriptor());
                    // Module-contributed schemas (the fleet document model).
                    var contributed = admittedSchemas.get().get(selection.typeUrl());
                    if (contributed != null) return contributed;
                    // A type only a producing service defines, read from that service
                    // over server reflection. Compiled-in definitions always win.
                    return reflectedSchemas.apply(selection.typeUrl());
                };
        // Bound concept tags are decided against the mounts the host has at
        // the save (requirements §17); with none mounted they refuse
        // fail-closed. Listings, and ResolveLink through them, expand concept
        // filters against the same mounts.
        Supplier<ConceptSchemeCatalog> mountedConcepts = conceptSchemes::get;
        // The save budget, sized like the read budget but tracked in its own
        // pool (up to 2x DOCUMENT_PLATFORM_READ_BUDGET_BYTES across concurrent
        // reads and saves): a unary save reserves its split fragments and
        // extracted inline raw-blob bytes from admission until the revision
        // commits, and a streamed upload reserves per received chunk. An
        // over-budget save is RESOURCE_EXHAUSTED ("Save buffer budget exhausted")
        // before any stack write.
        var v2Saves = new DocumentSaves(catalog, v2Drives,
                admitExternalSchemas
                        ? ai.protomolt.proto.repo.accession.external.ExternalPublicationSchemas
                                .compose(builtinSchemas)
                        : builtinSchemas,
                limits, ReadByteBudget.forSaves(config.readBudgetBytes()), Clock.systemUTC(),
                DocumentSchemas.compiled(), false, mountedConcepts);
        var v2Uploads = new DocumentUploads(v2Saves);
        var accession = new AccessionGrpcService(v2Saves, v2Uploads,
                new DocumentReads(catalog, v2Drives, limits,
                        // Verified reads buffer typed parts, so they draw on a real host
                        // byte budget; a read past the budget is RESOURCE_EXHAUSTED
                        // before anything is allocated.
                        readBudget, Clock.systemUTC()),
                new DocumentDeletes(catalog, Clock.systemUTC()),
                new DocumentLists(catalog, conceptSchemes),
                new DocumentPurges(catalog, v2Drives,
                        (identity, tenant) -> new PurgeAuthorization.Decision(false, false),
                        Clock.systemUTC()),
                bindCaller);
        // Co-mounted step writers (the parse coordinator) save with process
        // authority; the step-save interceptor rebinds those calls to this
        // credential. Idempotent across nodes sharing this catalog.
        if (catalog.credential("repo-service", RepoStepSaveRebinding.INTERNAL_STEP_CREDENTIAL_ID).isEmpty()) {
            try {
                catalog.registerCredential("repo-service",
                        RepoStepSaveRebinding.INTERNAL_STEP_CREDENTIAL_ID, "internal-step-writer");
            } catch (CatalogException concurrent) {
                if (concurrent.unavailable()
                        || catalog.credential("repo-service",
                                RepoStepSaveRebinding.INTERNAL_STEP_CREDENTIAL_ID).isEmpty()) {
                    throw concurrent;
                }
            }
        }
        OutboxRelay relay = null;
        if (config.kafkaEnabled()) {
            var publisher = owned.add(new KafkaOutboxPublisher(config.kafkaBootstrapServers(),
                    config.kafkaTopic(), config.schemaRegistryUrl()));
            relay = new OutboxRelay(catalog, publisher);
        }
        return new Wired(catalog, v2Uploads, relay, accession, v2Drives, builtinSchemas, limits);
    }

    /**
     * The per-account drive resolution onto pooled provider backends, shared by the
     * serving composition and the local maintenance composition so both resolve a
     * revision's stack the same way. A drive resolves by name per save and by
     * recorded stack id per read; the catalog stays the namespace authority.
     */
    static DocumentSaves.Drives drives(PostgresCatalog catalog, DriveLedger driveLedger,
            DriveBackingPool pool) {
        var v2Stacks = new ConcurrentHashMap<String, Stack>();
        StackOpener openStack = new StackOpener() {
            @Override
            public Stack open(String id, DriveRecord record, String prefix) {
                return open(id, record, prefix, pool.resolve(record));
            }

            @Override
            public Stack open(String id, DriveRecord record, String prefix, DriveBackingPool.Backing backing) {
                var resolved = backing != null ? backing : pool.resolve(record);
                return new BlobStoreStack(id, new StackBlobStore(resolved.store(), resolved.reclaimer()),
                        record.bucket, prefix);
            }
        };
        Function<DriveRecord, Stack> stackForDrive = driveStacks(catalog::registerStack,
                openStack, pool::resolve, v2Stacks, (drive, backing, prefix, current) -> {
                    var legacy = pool.legacyIdentity(drive, backing, prefix);
                    if (legacy == null || legacy.equals(current)) return current;
                    // Only an exact pre-existing host-default identity qualifies. No
                    // inferred endpoint or namespace migration of retained references.
                    var existing = catalog.stack(legacy.getStackId())
                            .or(() -> catalog.stack(legacy.getProvider(), legacy.getEndpoint(), legacy.getNamespace()));
                    return existing.filter(row -> row.getProvider().equals(legacy.getProvider())
                            && row.getEndpoint().equals(legacy.getEndpoint())
                            && row.getNamespace().equals(legacy.getNamespace())).orElse(current);
                });
        return DocumentSaves.Drives.dynamic("intake",
                (accountId, driveName) -> driveLedger.findByName(accountId, driveName)
                        .or(() -> "default".equals(driveName) ? driveLedger.findByName(accountId, "intake")
                                : Optional.<DriveRecord>empty())
                        .map(stackForDrive),
                stackId -> {
                    var cached = v2Stacks.get(stackId);
                    if (cached != null) return Optional.of(cached);
                    // A peer host may have written the revision; resolve the drive directly by primary key.
                    if (!stackId.startsWith("stack-")) return Optional.empty();
                    final UUID driveId;
                    try {
                        driveId = UUID.fromString(stackId.substring("stack-".length()));
                    } catch (IllegalArgumentException malformed) {
                        return Optional.empty();
                    }
                    return driveLedger.findById(driveId).map(stackForDrive);
                },
                temporaryDrive(catalog, driveLedger));
    }

    /** Classifies the recorded physical identity, including aliases created by another drive. */
    private static java.util.function.Function<String, Optional<Boolean>> temporaryDrive(
            PostgresCatalog catalog, DriveLedger driveLedger) {
        return stackId -> {
            var recorded = catalog.stack(stackId);
            if (recorded.isPresent())
                return recorded.map(row -> DriveBackingPool.temporaryNamespace(row.getNamespace()));
            if (!stackId.startsWith("stack-")) return Optional.empty();
            final UUID driveId;
            try {
                driveId = UUID.fromString(stackId.substring("stack-".length()));
            } catch (IllegalArgumentException malformed) {
                return Optional.empty();
            }
            return driveLedger.findById(driveId).map(record -> {
                var stored = record.readProviderConfig();
                return stored != null && stored.hasRedis() && stored.getRedis().getTtlSeconds() > 0;
            });
        };
    }

    /** Opens one stack for a resolved namespace; the composition supplies the blob store. */
    @FunctionalInterface
    interface StackOpener {
        Stack open(String stackId, DriveRecord record, String prefix);

        default Stack open(String stackId, DriveRecord record, String prefix, DriveBackingPool.Backing backing) {
            return open(stackId, record, prefix);
        }
    }

    /**
     * Resolves a drive to its stack with a per-drive cache in front of the
     * catalog: only a drive's first resolve runs {@code registerStack} (the
     * catalog's INSERT ON CONFLICT plus SELECT write transaction); repeated
     * by-name resolves of a cached drive make zero catalog calls. The catalog
     * stays the namespace authority: the returned stack id (which can differ
     * from {@code stack-<driveId>} when two drives name one namespace) keys
     * the shared by-id cache, verified against the backing's canonical store
     * identity so conflicting store configurations for one namespace fail
     * explicitly rather than letting the first caller win. A
     * {@code registerStack} or stack-open failure propagates unchanged and
     * caches nothing.
     */
    static Function<DriveRecord, Stack> driveStacks(Function<StackRecord, String> registerStack,
            StackOpener openStack, String selectedDriveProvider, String s3Endpoint,
            ConcurrentHashMap<String, Stack> stacksById) {
        return driveStacks(registerStack, openStack,
                record -> new DriveBackingPool.Backing(selectedDriveProvider,
                        s3Endpoint == null ? "" : s3Endpoint, null, null, null), stacksById);
    }

    static Function<DriveRecord, Stack> driveStacks(Function<StackRecord, String> registerStack,
            StackOpener openStack, Function<DriveRecord, DriveBackingPool.Backing> backings,
            ConcurrentHashMap<String, Stack> stacksById) {
        return driveStacks(registerStack, openStack, backings, stacksById,
                (drive, backing, prefix, current) -> current);
    }

    @FunctionalInterface
    interface StackIdentity {
        StackRecord resolve(DriveRecord drive, DriveBackingPool.Backing backing, String prefix, StackRecord current);
    }

    static Function<DriveRecord, Stack> driveStacks(Function<StackRecord, String> registerStack,
            StackOpener openStack, Function<DriveRecord, DriveBackingPool.Backing> backings,
            ConcurrentHashMap<String, Stack> stacksById, StackIdentity identity) {
        var stacksByDrive = new ConcurrentHashMap<UUID, Stack>();
        var driveFlights = new ConcurrentHashMap<UUID, CompletableFuture<Stack>>();
        var stackFlights = new ConcurrentHashMap<String, CompletableFuture<Stack>>();
        var stackIdentities = new ConcurrentHashMap<String, DriveStoreIdentities.BackingIdentity>();
        return record -> singleFlight(stacksByDrive, driveFlights, record.driveId, () -> {
            String prefix = RepositoryNamespaces.under(
                    record.prefix == null ? "" : stripLeadingSlashes(record.prefix), "documents");
            var backing = backings.apply(record);
            String stackId = registerStack.apply(identity.resolve(record, backing, prefix, StackRecord.newBuilder()
                    .setStackId("stack-" + record.driveId)
                    .setProvider(backing.provider())
                    .setEndpoint(backing.endpoint())
                    .setNamespace(backing.namespace(record.bucket, prefix))
                    .build()));
            var desiredIdentity = backing.identity();
            if (desiredIdentity != null) {
                var established = stackIdentities.get(stackId);
                if (established != null && !established.equals(desiredIdentity)) {
                    throw new RepositoryException(
                            RepositoryException.Code.FAILED_PRECONDITION,
                            "Drive store configuration conflicts with canonical stack " + stackId);
                }
            }
            Stack resolvedStack = singleFlight(stacksById, stackFlights, stackId, () -> {
                if (desiredIdentity != null) {
                    var bound = stackIdentities.putIfAbsent(stackId, desiredIdentity);
                    if (bound != null && !bound.equals(desiredIdentity)) {
                        throw new RepositoryException(
                                RepositoryException.Code.FAILED_PRECONDITION,
                                "Drive store configuration conflicts with canonical stack " + stackId);
                    }
                }
                try {
                    return openStack.open(stackId, record, prefix, backing);
                } catch (RuntimeException | Error failure) {
                    if (desiredIdentity != null && !stacksById.containsKey(stackId)) {
                        stackIdentities.remove(stackId, desiredIdentity);
                    }
                    throw failure;
                }
            });
            if (desiredIdentity != null) {
                var bound = stackIdentities.putIfAbsent(stackId, desiredIdentity);
                if (bound != null && !bound.equals(desiredIdentity)) {
                    throw new RepositoryException(
                            RepositoryException.Code.FAILED_PRECONDITION,
                            "Drive store configuration conflicts with canonical stack " + stackId);
                }
            }
            return resolvedStack;
        });
    }

    private static <K, V> V singleFlight(
            ConcurrentHashMap<K, V> resolved,
            ConcurrentHashMap<K, CompletableFuture<V>> flights,
            K key,
            Supplier<V> supplier) {
        V cached = resolved.get(key);
        if (cached != null) {
            return cached;
        }
        CompletableFuture<V> created = new CompletableFuture<>();
        CompletableFuture<V> existing = flights.putIfAbsent(key, created);
        if (existing != null) {
            return awaitFlight(existing);
        }
        try {
            V rechecked = resolved.get(key);
            V value = rechecked != null ? rechecked : supplier.get();
            resolved.putIfAbsent(key, value);
            V canonical = resolved.get(key);
            created.complete(canonical);
            return canonical;
        } catch (RuntimeException | Error failure) {
            created.completeExceptionally(failure);
            throw failure;
        } finally {
            flights.remove(key, created);
        }
    }

    private static <V> V awaitFlight(CompletableFuture<V> flight) {
        try {
            return flight.join();
        } catch (CompletionException wrapped) {
            Throwable cause = wrapped.getCause();
            if (cause instanceof RuntimeException runtime) {
                throw runtime;
            }
            if (cause instanceof Error error) {
                throw error;
            }
            throw wrapped;
        }
    }

    /**
     * Strips leading {@code '/'} characters without regex, matching
     * {@code replaceFirst("^/+", "")} exactly: an empty or all-slash input
     * produces the empty string, and an input with no leading slash comes
     * back unchanged.
     */
    static String stripLeadingSlashes(String value) {
        int start = 0;
        while (start < value.length() && value.charAt(start) == '/') {
            start++;
        }
        return value.substring(start);
    }

    /**
     * Adapts a {@link BlobStore} for {@link BlobStoreStack}, providing range stream and
     * object length fallbacks over {@link BlobStore#get(String, String, String)} when the
     * backing store (such as {@code RedisBlobStore} or a dynamic proxy) does not override
     * {@link BlobStore#openStream(String, String, long, long)} or
     * {@link BlobStore#objectLength(String, String)}.
     */
    private static final class StackBlobStore implements BlobStore {
        private final BlobStore delegate;

        private final ai.protomolt.proto.repo.blob.spi.ObjectReclaimer reclaimer;

        StackBlobStore(BlobStore delegate, ai.protomolt.proto.repo.blob.spi.ObjectReclaimer reclaimer) {
            this.reclaimer = reclaimer;
            this.delegate = java.util.Objects.requireNonNull(delegate, "delegate");
        }

        @Override
        public PutResult put(PutSpec spec, byte[] body) {
            return delegate.put(spec, body);
        }

        @Override
        public PutResult put(PutSpec spec, java.io.InputStream body, long contentLength) {
            return delegate.put(spec, body, contentLength);
        }

        @Override
        public PutResult putMultipart(PutSpec spec, java.io.InputStream body, int partSize) {
            return delegate.putMultipart(spec, body, partSize);
        }

        @Override
        public PutResult conditionalPut(PutSpec spec, byte[] body, WriteCondition condition) {
            return delegate.conditionalPut(spec, body, condition);
        }

        @Override
        public GetResult get(String bucket, String key, String versionId) {
            return delegate.get(bucket, key, versionId);
        }

        @Override
        public GetResult getBounded(String bucket, String key, String versionId, int maxBytes) {
            return delegate.getBounded(bucket, key, versionId, maxBytes);
        }

        @Override
        public GetResult getForUpdate(String bucket, String key) {
            return delegate.getForUpdate(bucket, key);
        }

        @Override
        public java.io.InputStream openStream(String bucket, String key, long offset, long length) {
            try {
                return delegate.openStream(bucket, key, offset, length);
            } catch (UnsupportedOperationException unsupported) {
                byte[] data = delegate.get(bucket, key, null).data();
                if (offset < 0 || offset > data.length) {
                    throw new IllegalArgumentException(
                            "offset " + offset + " is out of bounds for length " + data.length);
                }
                int start = (int) offset;
                int count = length < 0
                        ? data.length - start
                        : (int) Math.min(length, data.length - start);
                return new java.io.ByteArrayInputStream(data, start, count);
            }
        }

        @Override
        public java.io.InputStream openStream(
                String bucket, String key, String versionId, long offset, long length) {
            if (versionId == null) {
                return openStream(bucket, key, offset, length);
            }
            return delegate.openStream(bucket, key, versionId, offset, length);
        }

        @Override
        public java.io.InputStream openVerifiedStream(
                String bucket, String key, long expectedLength, String expectedSha256Hex) {
            try {
                return delegate.openVerifiedStream(bucket, key, expectedLength, expectedSha256Hex);
            } catch (UnsupportedOperationException unsupported) {
                return openStream(bucket, key, 0, -1);
            }
        }

        @Override
        public long objectLength(String bucket, String key) {
            try {
                return delegate.objectLength(bucket, key);
            } catch (UnsupportedOperationException unsupported) {
                return delegate.get(bucket, key, null).data().length;
            }
        }

        @Override
        public void copy(String srcBucket, String srcKey, String dstBucket, String dstKey) {
            delegate.copy(srcBucket, srcKey, dstBucket, dstKey);
        }

        @Override
        public boolean delete(String bucket, String key) {
            if (!reclaimer.reclaim(bucket, key))
                throw new IllegalStateException("Physical reclamation requires another pass");
            return true;
        }

        @Override
        public BatchDeleteResult deleteAll(String bucket, java.util.List<String> keys) {
            return delegate.deleteAll(bucket, keys);
        }

        @Override
        public java.util.List<ListedObject> list(String bucket, String prefix) {
            return delegate.list(bucket, prefix);
        }

        @Override
        public void headBucket(String bucket) {
            delegate.headBucket(bucket);
        }

        @Override
        public void headObject(String bucket, String key) {
            delegate.headObject(bucket, key);
        }
    }
}
