package ai.protomolt.proto.repo.service;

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
import ai.protomolt.proto.repo.accession.external.ExternalProviderVerifier;
import ai.protomolt.proto.repo.accession.external.ExternalPublicationCoordinates;
import ai.protomolt.proto.repo.external.v1.ExecuteExternalOperationRequest;
import ai.protomolt.proto.repo.external.v1.ExecuteExternalOperationResponse;
import ai.protomolt.proto.repo.external.v1.ExternalIdentityProof;
import ai.protomolt.proto.repo.external.v1.ExternalProviderEvidence;
import ai.protomolt.proto.repo.external.v1.ExternalProviderNoRecordedOutcome;
import ai.protomolt.proto.repo.external.v1.ExternalProviderSettlement;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationAction;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationIntent;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationProviderServiceGrpc;
import ai.protomolt.proto.repo.external.v1.ExternalServingVisibility;
import ai.protomolt.proto.repo.external.v1.ExternalSystemBinding;
import ai.protomolt.proto.repo.external.v1.ManagedSearchIdentity;
import ai.protomolt.proto.repo.external.v1.QueryExternalOperationStatusRequest;
import ai.protomolt.proto.repo.external.v1.QueryExternalOperationStatusResponse;
import com.google.protobuf.ByteString;
import com.google.protobuf.Timestamp;
import io.grpc.Context;
import io.grpc.Contexts;
import io.grpc.Grpc;
import io.grpc.Metadata;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerCredentials;
import io.grpc.ServerInterceptor;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import java.io.IOException;
import java.security.KeyPair;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

/**
 * Live Netty gRPC {@code ExternalPublicationProviderService} fixture supporting
 * bearer authentication, mutual TLS, Ed25519 {@link SignedWorkRecord} receipts,
 * unsigned receipts, staged managed-search acceptance/publication/serving
 * visibility, lost replies, rejections, and forged-signature failure cases.
 */
final class LiveExternalProviderServer implements AutoCloseable {

    static final Metadata.Key<String> AUTHORIZATION_KEY =
            Metadata.Key.of("authorization", Metadata.ASCII_STRING_MARSHALLER);
    private static final Context.Key<String> PRESENTED_AUTH =
            Context.key("provider-presented-authorization");
    private static final Timestamp VERIFIED_TIME =
            Timestamp.newBuilder().setSeconds(1_794_628_800L).build();
    private static final String DEFAULT_MANIFEST_SHA = "55".repeat(32);

    final TrustSnapshot trustSnapshot;
    final AtomicInteger executeCalls = new AtomicInteger();
    final AtomicInteger statusCalls = new AtomicInteger();
    final AtomicReference<String> lastAuthorizationHeader = new AtomicReference<>();
    final AtomicReference<String> expectedBearerToken = new AtomicReference<>();
    final AtomicBoolean signReceipts = new AtomicBoolean(true);
    final Map<String, ExternalProviderEvidence> recordedByOperation = new ConcurrentHashMap<>();
    final Map<String, ExecuteExternalOperationRequest> requestByOperation =
            new ConcurrentHashMap<>();

    volatile Function<ExecuteExternalOperationRequest, ExecuteExternalOperationResponse>
            nextExecuteBehavior;
    volatile Function<QueryExternalOperationStatusRequest, QueryExternalOperationStatusResponse>
            nextStatusBehavior;

    private final RecordSigner receiptSigner;
    private final RecordSigner untrustedSigner;
    private final AtomicLong seqCounter = new AtomicLong(100L);
    private final AtomicLong epochCounter = new AtomicLong(10L);
    private final Server server;

    private LiveExternalProviderServer(
            String expectedBearer, ServerCredentials customTlsCredentials) throws IOException {
        KeyPair trustedPair = RecordKeys.generate();
        KeyPair untrustedPair = RecordKeys.generate();
        this.receiptSigner = new RecordSigner("provider-key-1", trustedPair.getPrivate());
        this.untrustedSigner = new RecordSigner("provider-key-1", untrustedPair.getPrivate());
        this.trustSnapshot = TrustSnapshot.newBuilder()
                .addIssuers(TrustedIssuer.newBuilder()
                        .setIssuer("managed-search-provider")
                        .addSubjectKinds("workflow-run")
                        .addKeys(TrustedKey.newBuilder()
                                .setKeyId("provider-key-1")
                                .setAlgorithm(SignatureAlgorithm.SIGNATURE_ALGORITHM_ED25519)
                                .setPublicKey(ByteString.copyFrom(
                                        RecordKeys.rawPublicKey(trustedPair.getPublic())))
                                .setState(KeyState.KEY_STATE_ACTIVE)))
                .build();
        this.expectedBearerToken.set(expectedBearer);

        var service = ServerInterceptors.intercept(new ServiceImpl(), authInterceptor());
        ServerBuilder<?> builder = customTlsCredentials == null
                ? NettyServerBuilder.forPort(0)
                : Grpc.newServerBuilderForPort(0, customTlsCredentials);
        this.server = builder.addService(service).build().start();
    }

    static LiveExternalProviderServer startPlaintext(String expectedBearer) throws IOException {
        return new LiveExternalProviderServer(expectedBearer, null);
    }

    static LiveExternalProviderServer startTls(
            String expectedBearer, ServerCredentials tlsCredentials) throws IOException {
        return new LiveExternalProviderServer(
                expectedBearer, Objects.requireNonNull(tlsCredentials, "tlsCredentials"));
    }

    int port() {
        return server.getPort();
    }

    ExecuteExternalOperationResponse acceptOnlyResponse(
            ExecuteExternalOperationRequest req, long acceptedVersion, long acceptedSequence) {
        requestByOperation.put(req.getOperationId(), req);
        ByteString docKey = ByteString.copyFrom(
                ExternalPublicationCoordinates.logicalSourceKey(
                        req.getIntent().getSourceAddress()));
        ExternalProviderEvidence unsigned = baseEvidence(req)
                .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_ACCEPTED_ONLY)
                .setManagedSearch(ManagedSearchIdentity.newBuilder()
                        .setHistoryId(ByteString.copyFrom(new byte[16]))
                        .setDocumentKey(docKey)
                        .setIndexKey(ByteString.copyFromUtf8(req.getBinding().getDataset()))
                        .setAcceptedVersion(acceptedVersion)
                        .setAcceptedSequence(acceptedSequence)
                        .setServingVisibility(
                                ExternalServingVisibility.EXTERNAL_SERVING_VISIBILITY_UNKNOWN))
                .build();
        ExternalProviderEvidence maybeSigned = maybeSign(
                unsigned, req.getBinding(), req.getIntentSha256(), receiptSigner);
        recordedByOperation.put(req.getOperationId(), maybeSigned);
        return ExecuteExternalOperationResponse.newBuilder().setEvidence(maybeSigned).build();
    }

    void commitCatalogPublication(String operationId, long catalogEpoch, String manifestSha256) {
        ExecuteExternalOperationRequest req =
                Objects.requireNonNull(requestByOperation.get(operationId), "operation request");
        ExternalProviderEvidence current =
                Objects.requireNonNull(recordedByOperation.get(operationId), "recorded evidence");
        ExternalProviderEvidence promoted = current.toBuilder()
                .setProviderReceiptId("rcpt-" + UUID.randomUUID())
                .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_PUBLISHED)
                .setExternalVersion("epoch-" + catalogEpoch)
                .setManagedSearch(current.getManagedSearch().toBuilder()
                        .setPublishedCatalogEpoch(catalogEpoch)
                        .setAfterManifestSha256(manifestSha256))
                .clearSignedWorkRecordBytes()
                .build();
        recordedByOperation.put(
                operationId,
                maybeSign(promoted, req.getBinding(), req.getIntentSha256(), receiptSigner));
    }

    void markServingVisible(String operationId, ExternalServingVisibility visibility) {
        ExternalProviderEvidence current =
                Objects.requireNonNull(recordedByOperation.get(operationId), "recorded evidence");
        recordedByOperation.put(
                operationId,
                current.toBuilder()
                        .setManagedSearch(
                                current.getManagedSearch().toBuilder().setServingVisibility(visibility))
                        .build());
    }

    void recordPublishedSilently(ExecuteExternalOperationRequest req) {
        requestByOperation.put(req.getOperationId(), req);
        recordedByOperation.put(req.getOperationId(), buildPublishedEvidence(req, receiptSigner));
    }

    void recordDeletedSilently(ExecuteExternalOperationRequest req) {
        requestByOperation.put(req.getOperationId(), req);
        recordedByOperation.put(req.getOperationId(), buildDeletedEvidence(req, receiptSigner));
    }

    ExecuteExternalOperationResponse forgedSignatureResponse(ExecuteExternalOperationRequest req) {
        requestByOperation.put(req.getOperationId(), req);
        ExternalProviderEvidence forged = buildPublishedEvidence(req, untrustedSigner);
        return ExecuteExternalOperationResponse.newBuilder().setEvidence(forged).build();
    }

    ExecuteExternalOperationResponse rejectedEvidenceResponse(
            ExecuteExternalOperationRequest req, String diagnosticCode) {
        requestByOperation.put(req.getOperationId(), req);
        ExternalProviderEvidence unsigned = baseEvidence(req)
                .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_REJECTED)
                .setDiagnosticCode(diagnosticCode)
                .build();
        ExternalProviderEvidence evidence = maybeSign(
                unsigned, req.getBinding(), req.getIntentSha256(), receiptSigner);
        recordedByOperation.put(req.getOperationId(), evidence);
        return ExecuteExternalOperationResponse.newBuilder().setEvidence(evidence).build();
    }

    private ExternalProviderEvidence buildPublishedEvidence(
            ExecuteExternalOperationRequest req, RecordSigner signer) {
        long seq = seqCounter.incrementAndGet();
        long epoch = epochCounter.incrementAndGet();
        ExternalProviderEvidence.Builder builder = baseEvidence(req)
                .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_PUBLISHED)
                .setExternalVersion("epoch-" + epoch);
        if (req.getBinding().getRequiredIdentityProof()
                == ExternalIdentityProof.EXTERNAL_IDENTITY_PROOF_MANAGED_SEARCH) {
            ByteString docKey = ByteString.copyFrom(
                    ExternalPublicationCoordinates.logicalSourceKey(
                            req.getIntent().getSourceAddress()));
            builder.setManagedSearch(ManagedSearchIdentity.newBuilder()
                    .setHistoryId(ByteString.copyFrom(new byte[16]))
                    .setDocumentKey(docKey)
                    .setIndexKey(ByteString.copyFromUtf8(req.getBinding().getDataset()))
                    .setAcceptedVersion(1L)
                    .setAcceptedSequence(seq)
                    .setPublishedCatalogEpoch(epoch)
                    .setAfterManifestSha256(DEFAULT_MANIFEST_SHA)
                    .setServingVisibility(
                            ExternalServingVisibility.EXTERNAL_SERVING_VISIBILITY_UNKNOWN));
        }
        return maybeSign(builder.build(), req.getBinding(), req.getIntentSha256(), signer);
    }

    private ExternalProviderEvidence buildDeletedEvidence(
            ExecuteExternalOperationRequest req, RecordSigner signer) {
        ExternalProviderEvidence unsigned = baseEvidence(req)
                .setSettlement(ExternalProviderSettlement.EXTERNAL_PROVIDER_SETTLEMENT_DELETED)
                .build();
        return maybeSign(unsigned, req.getBinding(), req.getIntentSha256(), signer);
    }

    private static ExternalProviderEvidence.Builder baseEvidence(
            ExecuteExternalOperationRequest req) {
        ExternalSystemBinding binding = req.getBinding();
        ExternalPublicationIntent intent = req.getIntent();
        String receiptId = "rcpt-" + UUID.randomUUID();
        return ExternalProviderEvidence.newBuilder()
                .setProvider(binding.getProvider())
                .setContractVersion(binding.getContractVersion())
                .setVerifiedServiceProfileId(binding.getServiceProfileId())
                .setVerifiedServiceEndpointId(binding.getServiceEndpointId())
                .setCredentialBindingSha256(req.getCredentialBindingSha256())
                .setExternalObjectId(intent.getExternalObjectId())
                .setRequestIntentSha256(req.getIntentSha256())
                .setReceiptSha256("1".repeat(64))
                .setProviderReceiptId(receiptId)
                .setVerifiedAt(VERIFIED_TIME);
    }

    private ExternalProviderEvidence maybeSign(
            ExternalProviderEvidence unsigned,
            ExternalSystemBinding binding,
            String intentSha256,
            RecordSigner signer) {
        if (!signReceipts.get()) {
            return unsigned;
        }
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
                binding,
                intentSha256);
        SignedWorkRecord signed = signer.sign(manifest);
        ByteString signedBytes = signed.toByteString();
        String receiptSha = sha256Hex(signedBytes.toByteArray());
        return unsigned.toBuilder()
                .setReceiptSha256(receiptSha)
                .setSignedWorkRecordBytes(signedBytes)
                .build();
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            return java.util.HexFormat.of().formatHex(
                    java.security.MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (java.security.NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable", impossible);
        }
    }

    private ServerInterceptor authInterceptor() {
        return new ServerInterceptor() {
            @Override
            public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(
                    ServerCall<ReqT, RespT> call,
                    Metadata headers,
                    ServerCallHandler<ReqT, RespT> next) {
                String presented = headers.get(AUTHORIZATION_KEY);
                lastAuthorizationHeader.set(presented);
                String expected = expectedBearerToken.get();
                if (expected != null && !("Bearer " + expected).equals(presented)) {
                    // Deliberately echo presented credential in status and trailers so
                    // tests can prove UpstreamStatus strips it before persisting or replying.
                    Metadata trailers = new Metadata();
                    if (presented != null) {
                        trailers.put(AUTHORIZATION_KEY, presented);
                    }
                    call.close(
                            Status.UNAUTHENTICATED.withDescription(
                                    "rejected presented credential: " + presented),
                            trailers);
                    return new ServerCall.Listener<>() {};
                }
                return Contexts.interceptCall(
                        Context.current().withValue(PRESENTED_AUTH, presented),
                        call,
                        headers,
                        next);
            }
        };
    }

    private final class ServiceImpl
            extends ExternalPublicationProviderServiceGrpc
                    .ExternalPublicationProviderServiceImplBase {

        @Override
        public void executeExternalOperation(
                ExecuteExternalOperationRequest request,
                StreamObserver<ExecuteExternalOperationResponse> responseObserver) {
            executeCalls.incrementAndGet();
            requestByOperation.put(request.getOperationId(), request);
            try {
                var custom = nextExecuteBehavior;
                if (custom != null) {
                    nextExecuteBehavior = null;
                    responseObserver.onNext(custom.apply(request));
                    responseObserver.onCompleted();
                    return;
                }
                ExternalProviderEvidence evidence =
                        request.getIntent().getAction()
                                        == ExternalPublicationAction
                                                .EXTERNAL_PUBLICATION_ACTION_PUBLISH
                                ? buildPublishedEvidence(request, receiptSigner)
                                : buildDeletedEvidence(request, receiptSigner);
                recordedByOperation.put(request.getOperationId(), evidence);
                responseObserver.onNext(
                        ExecuteExternalOperationResponse.newBuilder()
                                .setEvidence(evidence)
                                .build());
                responseObserver.onCompleted();
            } catch (RuntimeException error) {
                responseObserver.onError(error);
            }
        }

        @Override
        public void queryExternalOperationStatus(
                QueryExternalOperationStatusRequest request,
                StreamObserver<QueryExternalOperationStatusResponse> responseObserver) {
            statusCalls.incrementAndGet();
            try {
                var custom = nextStatusBehavior;
                if (custom != null) {
                    nextStatusBehavior = null;
                    responseObserver.onNext(custom.apply(request));
                    responseObserver.onCompleted();
                    return;
                }
                ExternalProviderEvidence recorded =
                        recordedByOperation.get(request.getOperationId());
                if (recorded == null) {
                    responseObserver.onNext(
                            QueryExternalOperationStatusResponse.newBuilder()
                                    .setNoRecordedOutcome(
                                            ExternalProviderNoRecordedOutcome.newBuilder()
                                                    .setDiagnosticMessage(
                                                            "Operation not yet observed by provider"))
                                    .build());
                } else {
                    responseObserver.onNext(
                            QueryExternalOperationStatusResponse.newBuilder()
                                    .setEvidence(recorded)
                                    .build());
                }
                responseObserver.onCompleted();
            } catch (RuntimeException error) {
                responseObserver.onError(error);
            }
        }
    }

    @Override
    public void close() {
        server.shutdownNow();
    }
}
