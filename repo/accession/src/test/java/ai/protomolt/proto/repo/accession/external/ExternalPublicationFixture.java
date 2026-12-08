package ai.protomolt.proto.repo.accession.external;

/**
 * Shared harness for the external publication integration suites.
 *
 * <p>Holds the container lifecycle, the gRPC + catalog + S3 wiring, the
 * simulated managed-search provider, and the small assertion helpers so each
 * focused {@code *IT} suite covers one behavior without duplicating setup.
 */

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.authz.AuthenticatedCaller;
import ai.protomolt.proto.authz.CredentialBinding;
import ai.protomolt.proto.authz.grpc.CallerContexts;
import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.grpc.profile.FileSystemServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.v1.HealthProbe;
import ai.protomolt.proto.grpc.profile.v1.MethodPolicy;
import ai.protomolt.proto.grpc.profile.v1.Operation;
import ai.protomolt.proto.grpc.profile.v1.SchemaSource;
import ai.protomolt.proto.grpc.profile.v1.ServiceEndpoint;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.grpc.profile.v1.SourceKind;
import ai.protomolt.proto.grpc.profile.v1.Transport;
import ai.protomolt.proto.grpc.workspace.EnvProfileCredentialResolver;
import ai.protomolt.proto.receipt.Completeness;
import ai.protomolt.proto.receipt.CompletenessStatus;
import ai.protomolt.proto.receipt.KeyState;
import ai.protomolt.proto.receipt.RecordKeys;
import ai.protomolt.proto.receipt.RecordSigner;
import ai.protomolt.proto.receipt.SignatureAlgorithm;
import ai.protomolt.proto.receipt.SignedWorkRecord;
import ai.protomolt.proto.receipt.TrustSnapshot;
import ai.protomolt.proto.receipt.TrustedIssuer;
import ai.protomolt.proto.receipt.TrustedKey;
import ai.protomolt.proto.receipt.WorkRecord;
import ai.protomolt.proto.repo.accession.AccessionGrpcService;
import ai.protomolt.proto.repo.accession.DocumentDeletes;
import ai.protomolt.proto.repo.accession.DocumentLists;
import ai.protomolt.proto.repo.accession.DocumentPurges;
import ai.protomolt.proto.repo.accession.DocumentReads;
import ai.protomolt.proto.repo.accession.DocumentSaves;
import ai.protomolt.proto.repo.admission.DocumentSchemaAdmission;
import ai.protomolt.proto.repo.blob.s3.S3BlobStore;
import ai.protomolt.proto.repo.catalog.CatalogConfig;
import ai.protomolt.proto.repo.catalog.PostgresCatalog;
import ai.protomolt.proto.repo.external.v1.ExternalBindingLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalLink;
import ai.protomolt.proto.repo.external.v1.ExternalPendingPhase;
import ai.protomolt.proto.repo.external.v1.ExternalProcessingIdentity;
import ai.protomolt.proto.repo.external.v1.ExternalProjectionLifecycle;
import ai.protomolt.proto.repo.external.v1.ExternalProviderEvidence;
import ai.protomolt.proto.repo.external.v1.ExternalProviderSettlement;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOperationRecord;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalPurgePreparation;
import ai.protomolt.proto.repo.external.v1.ExternalIdentityProof;
import ai.protomolt.proto.repo.external.v1.ExternalRetentionPolicy;
import ai.protomolt.proto.repo.external.v1.ExternalServingVisibility;
import ai.protomolt.proto.repo.external.v1.ExternalSystemBinding;
import ai.protomolt.proto.repo.external.v1.ManagedSearchIdentity;
import ai.protomolt.proto.repo.spi.PurgeAuthorization;
import ai.protomolt.proto.repo.spi.RepositoryCaller;
import ai.protomolt.proto.repo.spi.RepositoryCredentialBinding;
import ai.protomolt.proto.repo.stack.BlobStoreStack;
import ai.protomolt.proto.repo.v1.Access;
import ai.protomolt.proto.repo.v1.AccessRule;
import ai.protomolt.proto.repo.v1.Blob;
import ai.protomolt.proto.repo.v1.BlobBag;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v1.ParseStatus;
import ai.protomolt.proto.repo.v1.ParserResult;
import ai.protomolt.proto.repo.v1.Principal;
import ai.protomolt.proto.repo.v1.PublicationSchemaCondition;
import ai.protomolt.proto.repo.v1.RepositorySchemaAsset;
import ai.protomolt.proto.repo.v1.SchemaCompilationOrigin;
import ai.protomolt.proto.repo.v1.SchemaCompilationProvenance;
import ai.protomolt.proto.repo.v1.SchemaCompilerEvidence;
import ai.protomolt.proto.repo.v1.SchemaToolIdentity;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import ai.protomolt.proto.repo.v2.DeleteDocumentRequest;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.DocumentTarget;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.PartWrite;
import ai.protomolt.proto.repo.v2.PurgeDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveOwner;
import ai.protomolt.proto.repo.v2.StackRecord;
import ai.protomolt.proto.repo.v2.WriteAction;
import ai.protomolt.proto.repo.v2.WriterCredential;
import ai.protomolt.proto.repo.v2.WriterGrant;
import ai.protomolt.proto.schema.registry.git.GitSchemaRegistryStore;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Duration;
import com.google.protobuf.Int64Value;
import com.google.protobuf.Timestamp;
import io.grpc.Contexts;
import io.grpc.ManagedChannel;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyPair;
import java.sql.DriverManager;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import org.testcontainers.localstack.LocalStackContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.http.urlconnection.UrlConnectionHttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;

final class ExternalPublicationFixture {

    private ExternalPublicationFixture() {}

    private static final PostgreSQLContainer POSTGRES =
            new PostgreSQLContainer("postgres:19-alpine");
    private static final LocalStackContainer S3 =
            new LocalStackContainer(DockerImageName.parse("localstack/localstack:3.8"))
                    .withServices("s3");
    private static final String BUCKET = "repo-external-publication-it";
    private static final String ISSUER = "test-issuer";
    static final String SECRET_TOKEN_V1 = "SUPER_SECRET_BEARER_TOKEN_V1_NEVER_PERSIST";
    static final String SECRET_TOKEN_V2 = "SUPER_SECRET_BEARER_TOKEN_V2_NEVER_PERSIST";
    static final String SHA_NLP_IN = "11".repeat(32);
    static final String SHA_NLP_OUT = "22".repeat(32);
    static final String SHA_NLP_RCPT = "33".repeat(32);
    static final String SHA_GEN = "44".repeat(32);
    static final String SHA_MANIFEST = "55".repeat(32);

    private static final AtomicInteger DB_COUNTER = new AtomicInteger();
    private static S3Client s3Client;

    private static synchronized void ensureContainersStarted() {
        if (s3Client != null) {
            return;
        }
        POSTGRES.start();
        S3.start();
        s3Client = S3Client.builder()
                .endpointOverride(URI.create(S3.getEndpoint().toString()))
                .region(Region.of(S3.getRegion()))
                .forcePathStyle(true)
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create(S3.getAccessKey(), S3.getSecretKey())))
                .httpClient(UrlConnectionHttpClient.create())
                .build();
        s3Client.createBucket(CreateBucketRequest.builder().bucket(BUCKET).build());
    }

    static NodeAddress sourceAddress(String accountId, String docId) {
        return NodeAddress.newBuilder()
                .setAccountId(accountId)
                .setGraphId("intake:" + accountId)
                .setGraphAddressId("ds-1")
                .setDocId(docId)
                .build();
    }

    /** Refused because the purge ID was never prepared, not by some other precondition. */
    static void assertRefusedAsUnprepared(Runnable action) {
        assertThatThrownBy(action::run)
                .isInstanceOfSatisfying(StatusRuntimeException.class, ex -> {
                    assertThat(ex.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
                    assertThat(ex.getStatus().getDescription()).contains("was not prepared");
                });
    }

    /** Refused by the moved-endpoint check itself, not by some other precondition. */
    static void assertRefusedAsMoved(Runnable action) {
        assertThatThrownBy(action::run)
                .isInstanceOfSatisfying(StatusRuntimeException.class, ex -> {
                    assertThat(ex.getStatus().getCode()).isEqualTo(Status.Code.FAILED_PRECONDITION);
                    assertThat(ex.getStatus().getDescription())
                            .contains("nothing is sent to a different endpoint");
                });
    }

    static void assertGrpcCode( Runnable action, Status.Code expectedCode) {
        assertThatThrownBy(action::run)
                .isInstanceOfSatisfying(
                        StatusRuntimeException.class,
                        ex -> assertThat(ex.getStatus().getCode()).isEqualTo(expectedCode));
    }

    static ServiceProfile serviceProfile(
            String profileName,
            String endpointName,
            String host,
            int port,
            Transport transport,
            String credentialRef) {
        String fp = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        return ServiceProfile.newBuilder()
                .setName(profileName)
                .addEndpoints(ServiceEndpoint.newBuilder()
                        .setName(endpointName)
                        .setHost(host)
                        .setPort(port)
                        .setTransport(transport)
                        .setCredentialRef(credentialRef)
                        .build())
                .setSchemaSource(SchemaSource.newBuilder()
                        .setKind(SourceKind.SOURCE_KIND_ARTIFACT)
                        .setSourceRef("registry://descriptors/" + profileName)
                        .setDescriptorFingerprint(fp)
                        .setDescriptorArtifactRef(fp)
                        .build())
                .setHealthProbe(HealthProbe.newBuilder()
                        .setMethod("grpc.health.v1.Health/Check")
                        .setService("protomolt.search.v1.ManagedSearchService")
                        .setTimeout(Duration.newBuilder().setSeconds(2).build())
                        .setEnabled(true)
                        .build())
                .addMethodPolicies(MethodPolicy.newBuilder()
                        .setMethod("protomolt.search.v1.ManagedSearchService/Publish")
                        .addOperation(Operation.OPERATION_MUTATING)
                        .addOperation(Operation.OPERATION_IDEMPOTENT)
                        .setDeadline(Duration.newBuilder().setSeconds(5).build())
                        .setMaxAttempts(2)
                        .build())
                .setDescription("External system profile " + profileName)
                .build();
    }

    record CallerIdentity(
            Caller caller,
            AuthenticatedCaller authenticated,
            RepositoryCaller repoCaller,
            boolean purgeAdmin) {
    }

    /**
     * Full repository + config-lane + service-profile + signed-receipt integration harness.
     */
    static final class Harness implements AutoCloseable {
        final String jdbcUrl;
        final String stackId;
        final String s3Prefix;
        final PostgresCatalog catalog;
        final GitSchemaRegistryStore gitRegistry;
        final FileSystemServiceProfileRepository profileRepo;
        final Server server;
        final ManagedChannel channel;
        final DocumentServiceGrpc.DocumentServiceBlockingStub stub;
        final ExternalBindingStore bindingStore;
        final ExternalPublicationCoordinator coordinator;

        final CallerIdentity alphaAlice;
        final CallerIdentity alphaBob;
        final CallerIdentity betaMallory;
        final AtomicReference<CallerIdentity> activeCaller;

        private Harness(
                String jdbcUrl,
                String stackId,
                String s3Prefix,
                PostgresCatalog catalog,
                GitSchemaRegistryStore gitRegistry,
                FileSystemServiceProfileRepository profileRepo,
                Server server,
                ManagedChannel channel,
                ExternalBindingStore bindingStore,
                ExternalPublicationCoordinator coordinator,
                CallerIdentity alphaAlice,
                CallerIdentity alphaBob,
                CallerIdentity betaMallory,
                AtomicReference<CallerIdentity> activeCaller) {
            this.jdbcUrl = jdbcUrl;
            this.stackId = stackId;
            this.s3Prefix = s3Prefix;
            this.catalog = catalog;
            this.gitRegistry = gitRegistry;
            this.profileRepo = profileRepo;
            this.server = server;
            this.channel = channel;
            this.stub = DocumentServiceGrpc.newBlockingStub(channel);
            this.bindingStore = bindingStore;
            this.coordinator = coordinator;
            this.alphaAlice = alphaAlice;
            this.alphaBob = alphaBob;
            this.betaMallory = betaMallory;
            this.activeCaller = activeCaller;
        }

        static Harness boot(Path tempDir, SimulatedManagedSearchProvider provider) throws Exception {
            ensureContainersStarted();
            String dbName = "ext_pub_" + DB_COUNTER.incrementAndGet() + "_" + System.nanoTime();
            try (var conn = DriverManager.getConnection(
                    POSTGRES.getJdbcUrl(), POSTGRES.getUsername(), POSTGRES.getPassword())) {
                conn.createStatement().execute("CREATE DATABASE " + dbName);
            }
            String jdbcUrl = replaceDatabaseInJdbcUrl(POSTGRES.getJdbcUrl(), dbName);
            PostgresCatalog catalog = new PostgresCatalog(
                    new CatalogConfig(jdbcUrl, POSTGRES.getUsername(), POSTGRES.getPassword(), 8));
            String s3Prefix = "ext-it/" + UUID.randomUUID();
            String stackId = catalog.registerStack(StackRecord.newBuilder()
                    .setStackId("stack-" + UUID.randomUUID())
                    .setProvider("s3")
                    .setEndpoint(S3.getEndpoint().toString())
                    .setNamespace(BUCKET + "/" + s3Prefix)
                    .build());

            CallerIdentity alice = provisionCaller(catalog, "tenant-alpha", "alice", true);
            CallerIdentity bob = provisionCaller(catalog, "tenant-alpha", "bob", false);
            CallerIdentity mallory = provisionCaller(catalog, "tenant-beta", "mallory", false);

            Path gitDir = tempDir.resolve("git-config-lane");
            GitSchemaRegistryStore gitRegistry = GitSchemaRegistryStore.builder()
                    .repositoryDir(gitDir)
                    .build();
            ExternalPublicationProtoSources.registerInConfigStore(gitRegistry);

            Path profilesDir = tempDir.resolve("service-profiles");
            FileSystemServiceProfileRepository profileRepo =
                    new FileSystemServiceProfileRepository(profilesDir);
            profileRepo.save(serviceProfile(
                    "search-profile-v1",
                    "ingest",
                    "search-v1.internal",
                    9443,
                    Transport.TRANSPORT_TLS,
                    "env:PROTOMOLT_TEST_SEARCH_TOKEN_V1"));
            profileRepo.save(serviceProfile(
                    "search-profile-v2",
                    "ingest-tls",
                    "search-v2.internal",
                    9444,
                    Transport.TRANSPORT_TLS,
                    "env:PROTOMOLT_TEST_SEARCH_TOKEN_V2"));

            return wireRuntime(
                    jdbcUrl,
                    stackId,
                    s3Prefix,
                    catalog,
                    gitRegistry,
                    profileRepo,
                    alice,
                    bob,
                    mallory,
                    provider);
        }

        static Harness restart(
                Path tempDir,
                String jdbcUrl,
                String stackId,
                String s3Prefix,
                CallerIdentity alice,
                CallerIdentity bob,
                CallerIdentity mallory,
                SimulatedManagedSearchProvider provider) throws IOException {
            PostgresCatalog catalog = new PostgresCatalog(
                    new CatalogConfig(jdbcUrl, POSTGRES.getUsername(), POSTGRES.getPassword(), 8));
            GitSchemaRegistryStore gitRegistry = GitSchemaRegistryStore.builder()
                    .repositoryDir(tempDir.resolve("git-config-lane"))
                    .build();
            FileSystemServiceProfileRepository profileRepo =
                    new FileSystemServiceProfileRepository(tempDir.resolve("service-profiles"));
            return wireRuntime(
                    jdbcUrl,
                    stackId,
                    s3Prefix,
                    catalog,
                    gitRegistry,
                    profileRepo,
                    alice,
                    bob,
                    mallory,
                    provider);
        }

        private static Harness wireRuntime(
                String jdbcUrl,
                String stackId,
                String s3Prefix,
                PostgresCatalog catalog,
                GitSchemaRegistryStore gitRegistry,
                FileSystemServiceProfileRepository profileRepo,
                CallerIdentity alice,
                CallerIdentity bob,
                CallerIdentity mallory,
                SimulatedManagedSearchProvider provider) throws IOException {
            Clock clock = Clock.fixed(Instant.parse("2026-11-14T04:00:00Z"), ZoneOffset.UTC);
            BlobStoreStack stack = new BlobStoreStack(
                    stackId, new S3BlobStore(s3Client), BUCKET, s3Prefix);
            DocumentSaves.Drives drives = new DocumentSaves.Drives("default", Map.of("default", stack));
            DocumentSchemaAdmission.Resolver schemaResolver =
                    ExternalPublicationSchemas.compose(int64PayloadResolver());
            DocumentSaves saves = new DocumentSaves(
                    catalog,
                    drives,
                    schemaResolver,
                    DocumentSchemaAdmission.Limits.SERVICE_DEFAULTS,
                    bytes -> () -> {},
                    clock);
            DocumentReads reads = new DocumentReads(
                    catalog,
                    drives,
                    DocumentSchemaAdmission.Limits.SERVICE_DEFAULTS,
                    bytes -> () -> {});
            DocumentDeletes deletes = new DocumentDeletes(catalog, clock);
            DocumentLists lists = new DocumentLists(catalog);

            AtomicReference<CallerIdentity> activeCaller = new AtomicReference<>(alice);
            Map<String, CallerIdentity> byName = Map.of(
                    alice.caller().name(), alice,
                    bob.caller().name(), bob,
                    mallory.caller().name(), mallory);

            DocumentPurges purges = new DocumentPurges(
                    catalog,
                    drives,
                    (boundCaller, accountId) -> {
                        CallerIdentity id = byName.get(boundCaller.principalName());
                        boolean allowed = id != null
                                && id.purgeAdmin()
                                && boundCaller.accountIds().contains(accountId);
                        return new PurgeAuthorization.Decision(allowed, allowed);
                    },
                    clock);

            AccessionGrpcService grpcService = new AccessionGrpcService(
                    saves,
                    reads,
                    deletes,
                    lists,
                    purges,
                    authenticated -> byName.get(authenticated.caller().name()).repoCaller());

            String serverName = "ext-pub-it-" + UUID.randomUUID();
            Server server = InProcessServerBuilder.forName(serverName)
                    .directExecutor()
                    .addService(ServerInterceptors.intercept(grpcService,
                            new ai.protomolt.proto.repo.accession.ExternalRecordAuthority(), new ServerInterceptor() {
                        @Override
                        public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                                ServerCall<ReqT, RespT> call,
                                Metadata headers,
                                ServerCallHandler<ReqT, RespT> next) {
                            CallerIdentity current = activeCaller.get();
                            return Contexts.interceptCall(
                                    io.grpc.Context.current()
                                            .withValue(CallerContexts.CALLER, current.caller())
                                            .withValue(
                                                    CallerContexts.AUTHENTICATED_CALLER,
                                                    current.authenticated()),
                                    call,
                                    headers,
                                    next);
                        }
                    }))
                    .build()
                    .start();
            ManagedChannel channel = InProcessChannelBuilder.forName(serverName)
                    .directExecutor()
                    .build();

            Map<String, String> secretEnv = Map.of(
                    "env:PROTOMOLT_TEST_SEARCH_TOKEN_V1", SECRET_TOKEN_V1,
                    "env:PROTOMOLT_TEST_SEARCH_TOKEN_V2", SECRET_TOKEN_V2);
            EnvProfileCredentialResolver credentialResolver = new EnvProfileCredentialResolver(
                    Set.of(
                            new EnvProfileCredentialResolver.Binding(
                                    "search-profile-v1",
                                    "ingest",
                                    "search-v1.internal",
                                    9443,
                                    Transport.TRANSPORT_TLS,
                                    "env:PROTOMOLT_TEST_SEARCH_TOKEN_V1"),
                            new EnvProfileCredentialResolver.Binding(
                                    "search-profile-v1", "ingest", "search-v1.internal", 9443,
                                    Transport.TRANSPORT_TLS, "env:PROTOMOLT_TEST_SEARCH_TOKEN_V2"),
                            new EnvProfileCredentialResolver.Binding(
                                    "search-profile-v1",
                                    "ingest",
                                    "decommissioned-host.internal",
                                    9999,
                                    Transport.TRANSPORT_TLS,
                                    "env:PROTOMOLT_TEST_SEARCH_TOKEN_V1"),
                            new EnvProfileCredentialResolver.Binding(
                                    "search-profile-v2",
                                    "ingest-tls",
                                    "search-v2.internal",
                                    9444,
                                    Transport.TRANSPORT_TLS,
                                    "env:PROTOMOLT_TEST_SEARCH_TOKEN_V2")),
                    secretEnv::get);

            ExternalBindingStore bindingStore = new ExternalBindingStore(
                    channel, profileRepo, credentialResolver, gitRegistry, "default",
                    alice.repoCaller().identities(), clock);
            ExternalProviderVerifier verifier = new ExternalProviderVerifier(
                    provider.trustSnapshot, true);
            ExternalPublicationCoordinator coordinator = new ExternalPublicationCoordinator(
                    channel, bindingStore, provider, verifier, "default",
                    () -> activeCaller.get().repoCaller(), clock);

            return new Harness(
                    jdbcUrl,
                    stackId,
                    s3Prefix,
                    catalog,
                    gitRegistry,
                    profileRepo,
                    server,
                    channel,
                    bindingStore,
                    coordinator,
                    alice,
                    bob,
                    mallory,
                    activeCaller);
        }

        void useCaller(CallerIdentity identity) {
            activeCaller.set(identity);
        }

        ExternalSystemBinding saveActiveBinding(
                String accountId,
                String bindingId,
                String profileId,
                String endpointId,
                String dataset,
                String namespace,
                ExternalRetentionPolicy retentionPolicy,
                String operationId) {
            return bindingStore.saveBinding(new ExternalBindingStore.BindingSpec(
                    accountId,
                    bindingId,
                    "protomolt-managed-search",
                    profileId,
                    endpointId,
                    dataset,
                    namespace,
                    "managed-search/v1",
                    retentionPolicy,
                    ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_MANAGED_SEARCH,
                    Map.of("environment", "integration-test"),
                    operationId));
        }

        void saveSourceDocument(
                String operationId,
                NodeAddress address,
                long expectedRevision,
                String title,
                String... permittedPrincipals) {
            saveSourceDocument(operationId, address, expectedRevision, title,
                    List.of(permittedPrincipals), List.of());
        }

        /** Saves a source document that {@code writers} may read and write and {@code readers} may only read. */
        void saveSourceDocument(
                String operationId,
                NodeAddress address,
                long expectedRevision,
                String title,
                List<String> writers,
                List<String> readers) {
            DocumentSecurity.Builder sec = DocumentSecurity.newBuilder();
            for (String p : writers) {
                sec.addPermissions(AccessRule.newBuilder()
                        .setIdentityType("service")
                        .setIdentity(p)
                        .setAccess(Access.ACCESS_READ));
                sec.addPermissions(AccessRule.newBuilder()
                        .setIdentityType("service")
                        .setIdentity(p)
                        .setAccess(Access.ACCESS_WRITE));
            }
            for (String p : readers) {
                sec.addPermissions(AccessRule.newBuilder()
                        .setIdentityType("service")
                        .setIdentity(p)
                        .setAccess(Access.ACCESS_READ));
            }
            byte[] rawBytes = ("payload of " + title).getBytes(StandardCharsets.UTF_8);
            Document doc = Document.newBuilder()
                    .setDocId(address.getDocId())
                    .setOwnership(OwnershipContext.newBuilder()
                            .setAccountId(address.getAccountId())
                            .setDatasourceId("ds-1")
                            .setSecurity(sec.build()))
                    .setSearchMetadata(SearchMetadata.newBuilder()
                            .setTitle(title)
                            .setBody("searchable body of " + title))
                    .setStructuredData(Any.pack(Int64Value.of(42L)))
                    .setBlobBag(BlobBag.newBuilder()
                            .setBlob(Blob.newBuilder()
                                    .setBlobId("b1")
                                    .setSizeBytes(rawBytes.length)
                                    .setData(ByteString.copyFrom(rawBytes))))
                    .putParserResults("tika", ParserResult.newBuilder()
                            .setParserName("tika")
                            .setParserVersion("2.9")
                            .setStatus(ParseStatus.PARSE_STATUS_OK)
                            .build())
                    .build();

            ExpectedRevision expected = expectedRevision == 0L
                    ? ExpectedRevision.newBuilder().setNone(true).build()
                    : ExpectedRevision.newBuilder().setRevision(expectedRevision).build();

            stub.saveDocument(SaveDocumentRequest.newBuilder()
                    .setOperationId(operationId)
                    .setTarget(DocumentTarget.newBuilder().setAddress(address))
                    .setExpected(expected)
                    .setDocument(doc)
                    .addWrites(PartWrite.newBuilder()
                            .setSelector(PartSelector.newBuilder()
                                    .setPart(DocumentPart.DOCUMENT_PART_CORE))
                            .setAction(WriteAction.WRITE_ACTION_PUT))
                    .addWrites(PartWrite.newBuilder()
                            .setSelector(PartSelector.newBuilder()
                                    .setPart(DocumentPart.DOCUMENT_PART_BLOBS))
                            .setAction(WriteAction.WRITE_ACTION_PUT))
                    .addWrites(PartWrite.newBuilder()
                            .setSelector(PartSelector.newBuilder()
                                    .setPart(DocumentPart.DOCUMENT_PART_PARSED))
                            .setAction(WriteAction.WRITE_ACTION_PUT))
                    .setDrive("default")
                    .setOwner(SaveOwner.newBuilder()
                            .setIntake(IntakeOrigin.newBuilder().setDatasourceId("ds-1")))
                    .build());
        }

        private static CallerIdentity provisionCaller(
                PostgresCatalog catalog,
                String accountId,
                String principalName,
                boolean purgeAdmin) {
            UUID credId = UUID.randomUUID();
            catalog.registerCredential(ISSUER, credId, principalName);
            installIntakeGrant(catalog, accountId, credId, "ds-1");
            installIntakeGrant(
                    catalog,
                    accountId,
                    credId,
                    ExternalPublicationCoordinates.DEFAULT_BINDINGS_DATASOURCE_ID);
            installIntakeGrant(
                    catalog,
                    accountId,
                    credId,
                    ExternalPublicationCoordinates.DEFAULT_PUBLICATIONS_DATASOURCE_ID);

            Caller caller = Caller.scoped(principalName, Set.of());
            AuthenticatedCaller authenticated = new AuthenticatedCaller(
                    caller, Optional.of(new CredentialBinding(ISSUER, credId, 1L)));
            RepositoryCaller repoCaller = new RepositoryCaller(
                    principalName,
                    false,
                    Set.of(accountId),
                    Set.of(Principal.newBuilder()
                            .setIdentityType("service")
                            .setIdentity(principalName)
                            .build()),
                    Optional.of(new RepositoryCredentialBinding(ISSUER, credId, 1L)));
            return new CallerIdentity(caller, authenticated, repoCaller, purgeAdmin);
        }

        private static void installIntakeGrant(
                PostgresCatalog catalog, String accountId, UUID credId, String datasourceId) {
            catalog.installGrant(WriterGrant.newBuilder()
                    .setGrantId("grant-" + datasourceId + "-" + UUID.randomUUID())
                    .setAccountId(accountId)
                    .setCredential(WriterCredential.newBuilder()
                            .setIssuer(ISSUER)
                            .setCredentialId(credId.toString()))
                    .setIntake(IntakeOrigin.newBuilder().setDatasourceId(datasourceId))
                    .setAllowCreate(true)
                    .build());
        }

        private static DocumentSchemaAdmission.Resolver int64PayloadResolver() {
            String int64Url = "type.googleapis.com/" + Int64Value.getDescriptor().getFullName();
            var closure = DescriptorFingerprints.closure(Int64Value.getDescriptor());
            ByteString bytes = closure.toByteString();
            RepositorySchemaAsset metadata = RepositorySchemaAsset.newBuilder()
                    .setTypeUrl(int64Url)
                    .setArtifactSha256(ExternalOperationKeys.sha256Hex(bytes.toByteArray()))
                    .setSchema(PublicationSchemaCondition.newBuilder()
                            .setTypeName(Int64Value.getDescriptor().getFullName())
                            .setDescriptorFingerprint(DescriptorFingerprints.fingerprint(closure)))
                    .setCompilation(SchemaCompilationProvenance.newBuilder()
                            .setOrigin(SchemaCompilationOrigin.SCHEMA_COMPILATION_ORIGIN_IMPORTED_DESCRIPTOR)
                            .setEvidence(SchemaCompilerEvidence.SCHEMA_COMPILER_EVIDENCE_UNKNOWN)
                            .setUnknownCompilerReason("well-known type compiled into protobuf-java")
                            .setAdmissionRuntime(SchemaToolIdentity.newBuilder()
                                    .setName("protobuf-java")
                                    .setVersion("test")))
                    .build();
            DocumentSchemaAdmission.Definition def =
                    new DocumentSchemaAdmission.Definition(metadata, bytes, Optional.empty());
            return selection -> int64Url.equals(selection.typeUrl()) ? def : null;
        }

        private static String replaceDatabaseInJdbcUrl(String baseJdbcUrl, String dbName) {
            int qIndex = baseJdbcUrl.indexOf('?');
            String withoutQuery = qIndex >= 0 ? baseJdbcUrl.substring(0, qIndex) : baseJdbcUrl;
            String query = qIndex >= 0 ? baseJdbcUrl.substring(qIndex) : "";
            int lastSlash = withoutQuery.lastIndexOf('/');
            return withoutQuery.substring(0, lastSlash + 1) + dbName + query;
        }

        @Override
        public void close() {
            channel.shutdownNow();
            server.shutdownNow();
            gitRegistry.close();
            catalog.close();
        }
    }

    /**
     * Stateful simulated managed-search provider issuing Ed25519-signed {@link SignedWorkRecord}
     * receipts and modeling distinct acceptance, catalog publication, serving visibility,
     * rejections, and lost replies.
     */
    static final class SimulatedManagedSearchProvider implements ExternalProviderGateway {
        static final Metadata.Key<String> AUTHORIZATION_KEY =
                Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
        private static final Timestamp VERIFIED_TIME =
                Timestamp.newBuilder().setSeconds(1_794_628_800L).build();

        final TrustSnapshot trustSnapshot;
        private final RecordSigner receiptSigner;
        private final AtomicLong seqCounter = new AtomicLong(100L);
        private final AtomicLong epochCounter = new AtomicLong(10L);
        final AtomicInteger executeCalls = new AtomicInteger();
        final AtomicInteger statusCalls = new AtomicInteger();
        final AtomicReference<String> lastAuthorizationHeader = new AtomicReference<>();
        final Map<String, ExternalProviderEvidence> recordedByOperation = new ConcurrentHashMap<>();
        final Map<String, ProviderCallRequest> requestByOperation = new ConcurrentHashMap<>();
        volatile Function<ProviderCallRequest, ProviderCallResult> nextExecuteBehavior;
        volatile Function<ProviderStatusQuery, ProviderStatusResult> nextStatusBehavior;

        SimulatedManagedSearchProvider() {
            KeyPair pair = RecordKeys.generate();
            this.receiptSigner = new RecordSigner("provider-key-1", pair.getPrivate());
            this.trustSnapshot = TrustSnapshot.newBuilder()
                    .addIssuers(TrustedIssuer.newBuilder()
                            .setIssuer("managed-search-provider")
                            .addSubjectKinds("workflow-run")
                            .addKeys(TrustedKey.newBuilder()
                                    .setKeyId("provider-key-1")
                                    .setAlgorithm(SignatureAlgorithm.SIGNATURE_ALGORITHM_ED25519)
                                    .setPublicKey(ByteString.copyFrom(
                                            RecordKeys.rawPublicKey(pair.getPublic())))
                                    .setState(KeyState.KEY_STATE_ACTIVE)))
                    .build();
        }

        @Override
        public ProviderCallResult execute(ProviderCallRequest context) {
            executeCalls.incrementAndGet();
            requestByOperation.put(context.operationId(), context);
            String authHeader = context.auth().resolvedHeaders().get(AUTHORIZATION_KEY);
            if (authHeader == null || !authHeader.startsWith("Bearer ")) {
                throw Status.UNAUTHENTICATED
                        .withDescription("Missing outbound Bearer credential header")
                        .asRuntimeException();
            }
            lastAuthorizationHeader.set(authHeader);

            Function<ProviderCallRequest, ProviderCallResult> custom = nextExecuteBehavior;
            if (custom != null) {
                nextExecuteBehavior = null;
                return custom.apply(context);
            }

            return switch (context.intent().getAction()) {
                case EXTERNAL_PUBLICATION_ACTION_PUBLISH -> {
                    long seq = seqCounter.incrementAndGet();
                    long epoch = epochCounter.incrementAndGet();
                    ExternalProviderEvidence evidence = buildPublishedEvidence(
                            context, 1L, seq, epoch, SHA_MANIFEST,
                            ExternalServingVisibility.EXTERNAL_SERVING_VISIBILITY_UNKNOWN);
                    recordedByOperation.put(context.operationId(), evidence);
                    yield new ProviderCallResult.Receipt(evidence);
                }
                case EXTERNAL_PUBLICATION_ACTION_DELETE -> {
                    ExternalProviderEvidence delEvidence = buildDeletedEvidence(context);
                    recordedByOperation.put(context.operationId(), delEvidence);
                    yield new ProviderCallResult.Receipt(delEvidence);
                }
                default -> throw new IllegalStateException("Unexpected action");
            };
        }

        @Override
        public ProviderStatusResult queryStatus(ProviderStatusQuery query) {
            statusCalls.incrementAndGet();
            String authHeader = query.auth().resolvedHeaders().get(AUTHORIZATION_KEY);
            if (authHeader == null || !authHeader.startsWith("Bearer ")) {
                throw Status.UNAUTHENTICATED
                        .withDescription("Missing outbound Bearer credential header")
                        .asRuntimeException();
            }
            Function<ProviderStatusQuery, ProviderStatusResult> customStatus = nextStatusBehavior;
            if (customStatus != null) {
                nextStatusBehavior = null;
                return customStatus.apply(query);
            }
            ExternalProviderEvidence recorded = recordedByOperation.get(query.operationId());
            if (recorded == null) {
                return new ProviderStatusResult.NoRecordedOutcome(
                        "Operation not yet observed by provider");
            }
            return new ProviderStatusResult.Receipt(recorded);
        }

        ProviderCallResult acceptOnly(
                ProviderCallRequest ctx, long acceptedVer, long acceptedSeq) {
            requestByOperation.put(ctx.operationId(), ctx);
            ByteString docKey = ByteString.copyFrom(ExternalPublicationCoordinates.logicalSourceKey(
                    ctx.intent().getSourceAddress()));
            ExternalProviderEvidence unsigned = unsignedBaseBuilder(ctx)
                    .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_ACCEPTED_ONLY)
                    .setManagedSearch(ManagedSearchIdentity.newBuilder()
                            .setHistoryId(ByteString.copyFrom(new byte[16]))
                            .setDocumentKey(docKey)
                            .setIndexKey(ByteString.copyFromUtf8(ctx.auth().binding().getDataset()))
                            .setAcceptedVersion(acceptedVer)
                            .setAcceptedSequence(acceptedSeq)
                            .setServingVisibility(
                                    ExternalServingVisibility.EXTERNAL_SERVING_VISIBILITY_UNKNOWN))
                    .build();
            ExternalProviderEvidence evidence = signEvidence(ctx, unsigned);
            recordedByOperation.put(ctx.operationId(), evidence);
            return new ProviderCallResult.Receipt(evidence);
        }

        void commitCatalogPublication(
                String operationId, long catalogEpoch, String afterManifestSha256) {
            ProviderCallRequest ctx = requestByOperation.get(operationId);
            ExternalProviderEvidence current = recordedByOperation.get(operationId);
            ExternalProviderEvidence promotedUnsigned = current.toBuilder()
                    .setProviderReceiptId("rcpt-" + UUID.randomUUID())
                    .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_PUBLISHED)
                    .setExternalVersion("epoch-" + catalogEpoch)
                    .setManagedSearch(current.getManagedSearch().toBuilder()
                            .setPublishedCatalogEpoch(catalogEpoch)
                            .setAfterManifestSha256(afterManifestSha256))
                    .build();
            recordedByOperation.put(operationId, signEvidence(ctx, promotedUnsigned));
        }

        void markServingVisible(String operationId, ExternalServingVisibility visibility) {
            ExternalProviderEvidence current = recordedByOperation.get(operationId);
            ExternalProviderEvidence updated = current.toBuilder()
                    .setManagedSearch(current.getManagedSearch().toBuilder()
                            .setServingVisibility(visibility))
                    .build();
            recordedByOperation.put(operationId, updated);
        }

        void recordPublishedSilently(
                ProviderCallRequest ctx,
                long acceptedVer,
                long acceptedSeq,
                long epoch,
                String manifestSha) {
            requestByOperation.put(ctx.operationId(), ctx);
            recordedByOperation.put(
                    ctx.operationId(),
                    buildPublishedEvidence(
                            ctx,
                            acceptedVer,
                            acceptedSeq,
                            epoch,
                            manifestSha,
                            ExternalServingVisibility.EXTERNAL_SERVING_VISIBILITY_UNKNOWN));
        }

        void recordRejectedSilently(ProviderCallRequest ctx, String code) {
            requestByOperation.put(ctx.operationId(), ctx);
            ExternalProviderEvidence unsigned = unsignedBaseBuilder(ctx)
                    .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_REJECTED)
                    .setDiagnosticCode(code)
                    .build();
            recordedByOperation.put(ctx.operationId(), signEvidence(ctx, unsigned));
        }

        ProviderCallResult rejected(
                ProviderCallRequest ctx, String code, String reason) {
            requestByOperation.put(ctx.operationId(), ctx);
            ExternalProviderEvidence unsigned = unsignedBaseBuilder(ctx)
                    .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_REJECTED)
                    .setDiagnosticCode(code)
                    .build();
            ExternalProviderEvidence rej = signEvidence(ctx, unsigned);
            recordedByOperation.put(ctx.operationId(), rej);
            return new ProviderCallResult.Receipt(rej);
        }

        ExternalProviderEvidence unsignedPublishedEvidence(
                ProviderCallRequest ctx,
                long acceptedVer,
                long acceptedSeq,
                long epoch,
                String manifestSha) {
            ByteString docKey = ByteString.copyFrom(ExternalPublicationCoordinates.logicalSourceKey(
                    ctx.intent().getSourceAddress()));
            return unsignedBaseBuilder(ctx)
                    .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_PUBLISHED)
                    .setExternalVersion("epoch-" + epoch)
                    .setManagedSearch(ManagedSearchIdentity.newBuilder()
                            .setHistoryId(ByteString.copyFrom(new byte[16]))
                            .setDocumentKey(docKey)
                            .setIndexKey(ByteString.copyFromUtf8(ctx.auth().binding().getDataset()))
                            .setAcceptedVersion(acceptedVer)
                            .setAcceptedSequence(acceptedSeq)
                            .setPublishedCatalogEpoch(epoch)
                            .setAfterManifestSha256(manifestSha)
                            .setServingVisibility(
                                    ExternalServingVisibility.EXTERNAL_SERVING_VISIBILITY_UNKNOWN))
                    .build();
        }

        private ExternalProviderEvidence buildPublishedEvidence(
                ProviderCallRequest ctx,
                long acceptedVer,
                long acceptedSeq,
                long epoch,
                String manifestSha,
                ExternalServingVisibility visibility) {
            ByteString docKey = ByteString.copyFrom(ExternalPublicationCoordinates.logicalSourceKey(
                    ctx.intent().getSourceAddress()));
            ExternalProviderEvidence unsigned = unsignedBaseBuilder(ctx)
                    .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_PUBLISHED)
                    .setExternalVersion("epoch-" + epoch)
                    .setManagedSearch(ManagedSearchIdentity.newBuilder()
                            .setHistoryId(ByteString.copyFrom(new byte[16]))
                            .setDocumentKey(docKey)
                            .setIndexKey(ByteString.copyFromUtf8(ctx.auth().binding().getDataset()))
                            .setAcceptedVersion(acceptedVer)
                            .setAcceptedSequence(acceptedSeq)
                            .setPublishedCatalogEpoch(epoch)
                            .setAfterManifestSha256(manifestSha)
                            .setServingVisibility(visibility))
                    .build();
            return signEvidence(ctx, unsigned);
        }

        ExternalProviderEvidence buildDeletedEvidence(ProviderCallRequest ctx) {
            ExternalProviderEvidence unsigned = unsignedBaseBuilder(ctx)
                    .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_DELETED)
                    .build();
            return signEvidence(ctx, unsigned);
        }

        private ExternalProviderEvidence.Builder unsignedBaseBuilder(ProviderCallRequest ctx) {
            String slugId = "rcpt-" + UUID.randomUUID();
            return ExternalProviderEvidence.newBuilder()
                    .setProvider(ctx.auth().binding().getProvider())
                    .setContractVersion(ctx.auth().binding().getContractVersion())
                    .setVerifiedServiceProfileId(ctx.auth().serviceProfile().getName())
                    .setVerifiedServiceEndpointId(ctx.auth().serviceEndpoint().getName())
                    .setCredentialBindingSha256(ctx.auth().credentialBindingSha256())
                    .setExternalObjectId(ctx.intent().getExternalObjectId())
                    .setRequestIntentSha256(ctx.intentSha256())
                    .setReceiptSha256("0".repeat(64))
                    .setProviderReceiptId(slugId)
                    .setVerifiedAt(VERIFIED_TIME);
        }

        private ExternalProviderEvidence signEvidence(
                ProviderCallRequest ctx, ExternalProviderEvidence unsigned) {
            String slugId = unsigned.getProviderReceiptId();
            Completeness completeness = Completeness.newBuilder()
                    .setStatus(CompletenessStatus.COMPLETENESS_STATUS_COMPLETE)
                    .setPolicyId("external-publication-receipt")
                    .setPolicyVersion("1.0")
                    .setPolicySha256("66".repeat(32))
                    .build();
            WorkRecord manifest = ExternalProviderVerifier.buildBoundWorkRecord(
                    new ExternalProviderVerifier.WorkRecordIssuance(
                            slugId,
                            "managed-search-provider",
                            "provider-key-1",
                            "managed-search-publication",
                            slugId,
                            VERIFIED_TIME,
                            completeness),
                    unsigned,
                    ctx.auth().binding(),
                    ctx.intentSha256());
            SignedWorkRecord signed = receiptSigner.sign(manifest);
            ByteString signedBytes = signed.toByteString();
            String receiptSha = ExternalOperationKeys.sha256Hex(signedBytes.toByteArray());
            return unsigned.toBuilder()
                    .setReceiptSha256(receiptSha)
                    .setSignedWorkRecordBytes(signedBytes)
                    .build();
        }
    }
}
