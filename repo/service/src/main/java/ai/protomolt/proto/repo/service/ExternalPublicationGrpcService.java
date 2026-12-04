package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.authz.AuthenticatedCaller;
import ai.protomolt.proto.authz.grpc.CallerContexts;
import ai.protomolt.proto.repo.accession.external.ExternalBindingStore;
import ai.protomolt.proto.repo.accession.external.ExternalPublicationCoordinator;
import ai.protomolt.proto.repo.external.v1.ExternalPublicationServiceGrpc;
import ai.protomolt.proto.repo.external.v1.ExternalSystemBinding;
import ai.protomolt.proto.repo.external.v1.GetExternalBindingRequest;
import ai.protomolt.proto.repo.external.v1.GetExternalBindingResponse;
import ai.protomolt.proto.repo.external.v1.GetExternalPublicationLedgerRequest;
import ai.protomolt.proto.repo.external.v1.GetExternalPublicationLedgerResponse;
import ai.protomolt.proto.repo.external.v1.GetExternalPublicationOperationRequest;
import ai.protomolt.proto.repo.external.v1.GetExternalPublicationOperationResponse;
import ai.protomolt.proto.repo.external.v1.ListActiveExternalLinksRequest;
import ai.protomolt.proto.repo.external.v1.ListActiveExternalLinksResponse;
import ai.protomolt.proto.repo.external.v1.ListExternalBindingsRequest;
import ai.protomolt.proto.repo.external.v1.ListExternalBindingsResponse;
import ai.protomolt.proto.repo.external.v1.RetireExternalBindingRequest;
import ai.protomolt.proto.repo.external.v1.RetireExternalBindingResponse;
import ai.protomolt.proto.repo.external.v1.SaveExternalBindingRequest;
import ai.protomolt.proto.repo.external.v1.SaveExternalBindingResponse;
import ai.protomolt.proto.repo.spi.RepositoryCaller;
import ai.protomolt.proto.repo.v1.Principal;
import io.grpc.Context;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.Collections;
import java.util.Objects;
import java.util.Set;
import java.util.function.Supplier;

/**
 * Administration and read surface for external-system bindings and their publication
 * ledgers, backed by {@link ExternalBindingStore} and the read side of
 * {@link ExternalPublicationCoordinator}. Registered only when the host configures
 * external publication ({@code PROTOMOLT_EXTERNAL_*}); publication execution itself is
 * not exposed here while no production provider gateway exists.
 *
 * <p>Every call is authorized against the caller's bound accounts, binding mutations
 * require an identity in {@code PROTOMOLT_EXTERNAL_BINDING_WRITERS} before any profile
 * probe or repository write, and both stores forward the caller over the repository's
 * caller-preserving channel so per-document READ and WRITE ACLs remain enforced.
 */
public final class ExternalPublicationGrpcService
        extends ExternalPublicationServiceGrpc.ExternalPublicationServiceImplBase {

    private static final String UNBOUND_ACCOUNT_MESSAGE = "The caller is bound to no account";
    private static final String BINDING_WRITER_DENIED_MESSAGE =
            "The caller is not authorized to modify external bindings";

    private final ExternalBindingStore bindings;
    private final ExternalPublicationCoordinator coordinator;
    private final RepoCallerBindings callers;
    private final Set<Principal> bindingWriters;

    /**
     * @param bindings the versioned binding store
     * @param coordinator the publication coordinator (ledger and operation reads)
     * @param callers the composition's caller binding
     * @param bindingWriters the identities authorized to save or retire external bindings
     */
    ExternalPublicationGrpcService(
            ExternalBindingStore bindings,
            ExternalPublicationCoordinator coordinator,
            RepoCallerBindings callers,
            Set<Principal> bindingWriters) {
        this.bindings = Objects.requireNonNull(bindings, "bindings");
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
        this.callers = Objects.requireNonNull(callers, "callers");
        this.bindingWriters = Set.copyOf(Objects.requireNonNull(bindingWriters, "bindingWriters"));
        if (this.bindingWriters.isEmpty()) {
            throw new IllegalArgumentException("bindingWriters must not be empty");
        }
    }

    @Override
    public void saveExternalBinding(
            SaveExternalBindingRequest request,
            StreamObserver<SaveExternalBindingResponse> observer) {
        GrpcErrors.run(observer, () -> runForAccount(request.getAccountId(), true, () -> {
            ExternalSystemBinding saved = bindings.saveBinding(new ExternalBindingStore.BindingSpec(
                    request.getAccountId(),
                    request.getBindingId(),
                    request.getProvider(),
                    request.getServiceProfileId(),
                    request.getServiceEndpointId(),
                    request.getDataset(),
                    request.getNamespace(),
                    request.getContractVersion(),
                    request.getRetentionPolicy(),
                    request.getRequiredIdentityProof(),
                    request.getLabelsMap(),
                    request.getOperationId()));
            return SaveExternalBindingResponse.newBuilder().setBinding(saved).build();
        }));
    }

    @Override
    public void retireExternalBinding(
            RetireExternalBindingRequest request,
            StreamObserver<RetireExternalBindingResponse> observer) {
        GrpcErrors.run(observer, () -> runForAccount(request.getAccountId(), true, () -> {
            ExternalSystemBinding retired = bindings.retireBinding(
                    request.getAccountId(),
                    request.getBindingId(),
                    request.getReason(),
                    request.getOperationId());
            return RetireExternalBindingResponse.newBuilder().setBinding(retired).build();
        }));
    }

    @Override
    public void getExternalBinding(
            GetExternalBindingRequest request,
            StreamObserver<GetExternalBindingResponse> observer) {
        GrpcErrors.run(observer, () -> runForAccount(request.getAccountId(), false, () -> {
            ExternalSystemBinding binding = (request.getBindingRevision() == 0
                            ? bindings.getCurrentBinding(
                                    request.getAccountId(), request.getBindingId())
                            : bindings.getBindingRevision(
                                    request.getAccountId(),
                                    request.getBindingId(),
                                    request.getBindingRevision()))
                    .orElseThrow(() -> Status.NOT_FOUND
                            .withDescription("External binding not found: "
                                    + request.getBindingId())
                            .asRuntimeException());
            return GetExternalBindingResponse.newBuilder().setBinding(binding).build();
        }));
    }

    @Override
    public void listExternalBindings(
            ListExternalBindingsRequest request,
            StreamObserver<ListExternalBindingsResponse> observer) {
        GrpcErrors.run(observer, () -> runForAccount(request.getAccountId(), false, () -> {
            ExternalBindingStore.BindingPage page = bindings.listBindings(
                    request.getAccountId(), request.getPageSize(), request.getPageToken());
            ListExternalBindingsResponse.Builder response =
                    ListExternalBindingsResponse.newBuilder().addAllBindings(page.bindings());
            if (!page.nextPageToken().isEmpty()) {
                response.setNextPageToken(page.nextPageToken());
            }
            return response.build();
        }));
    }

    @Override
    public void getExternalPublicationLedger(
            GetExternalPublicationLedgerRequest request,
            StreamObserver<GetExternalPublicationLedgerResponse> observer) {
        GrpcErrors.run(observer, () -> runForAccount(
                request.getSource().getAccountId(), false, () -> {
                    var view = coordinator.getLedgerView(
                                    request.getSource(), request.getBindingId())
                            .orElseThrow(() -> Status.NOT_FOUND
                                    .withDescription("External publication ledger not found")
                                    .asRuntimeException());
                    GetExternalPublicationLedgerResponse.Builder response =
                            GetExternalPublicationLedgerResponse.newBuilder()
                                    .setSourceAddress(view.sourceAddress())
                                    .setBindingId(view.bindingId())
                                    .addAllHistoricalLinks(view.historicalLinks())
                                    .addAllOperations(view.operations())
                                    .setHighestFencedSourceRevision(
                                            view.highestFencedSourceRevision())
                                    .setSourcePurged(view.sourcePurged());
                    view.currentLink().ifPresent(response::setCurrentLink);
                    view.tombstonedAtSourceRevision()
                            .ifPresent(response::setTombstonedAtSourceRevision);
                    view.lastPurgeId().ifPresent(response::setLastPurgeId);
                    return response.build();
                }));
    }

    @Override
    public void getExternalPublicationOperation(
            GetExternalPublicationOperationRequest request,
            StreamObserver<GetExternalPublicationOperationResponse> observer) {
        GrpcErrors.run(observer, () -> runForAccount(
                request.getSource().getAccountId(), false, () -> {
                    var operation = coordinator.getOperationRecord(
                                    request.getSource(),
                                    request.getBindingId(),
                                    request.getOperationId())
                            .orElseThrow(() -> Status.NOT_FOUND
                                    .withDescription("External publication operation not found: "
                                            + request.getOperationId())
                                    .asRuntimeException());
                    return GetExternalPublicationOperationResponse.newBuilder()
                            .setOperation(operation)
                            .build();
                }));
    }

    @Override
    public void listActiveExternalLinks(
            ListActiveExternalLinksRequest request,
            StreamObserver<ListActiveExternalLinksResponse> observer) {
        GrpcErrors.run(observer, () -> runForAccount(request.getAccountId(), false, () -> {
            ExternalPublicationCoordinator.ActiveLinksPage page =
                    coordinator.listActiveExternalLinks(
                            request.getAccountId(),
                            request.getBindingId(),
                            request.getPageSize(),
                            request.getPageToken());
            ListActiveExternalLinksResponse.Builder response =
                    ListActiveExternalLinksResponse.newBuilder().addAllLinks(page.links());
            if (!page.nextPageToken().isEmpty()) {
                response.setNextPageToken(page.nextPageToken());
            }
            return response.build();
        }));
    }

    private <T> T runForAccount(
            String accountId, boolean requireBindingWrite, Supplier<T> action) {
        RepositoryCaller caller = callers.current();
        requireAccount(caller, accountId);
        if (requireBindingWrite) {
            requireBindingWriter(caller);
        }
        AuthenticatedCaller authentication = CallerContexts.authentication()
                .map(callers::withBindingWriter)
                .orElse(null);
        Context base = Context.current().withValue(ArchiveCallerHandoff.REPOSITORY_CALLER, caller);
        Context callContext = authentication == null
                ? base
                : base.withValue(CallerContexts.AUTHENTICATED_CALLER, authentication);
        Context previous = callContext.attach();
        try {
            return action.get();
        } finally {
            callContext.detach(previous);
        }
    }

    private static void requireAccount(RepositoryCaller caller, String accountId) {
        if (caller.processAuthority()) {
            return;
        }
        if (caller.accountIds().isEmpty()) {
            throw Status.PERMISSION_DENIED
                    .withDescription(UNBOUND_ACCOUNT_MESSAGE)
                    .asRuntimeException();
        }
        if (accountId == null || accountId.isBlank() || !caller.accountIds().contains(accountId)) {
            throw Status.PERMISSION_DENIED
                    .withDescription("The caller is not bound to account '" + accountId + "'")
                    .asRuntimeException();
        }
    }

    private void requireBindingWriter(RepositoryCaller caller) {
        if (!caller.processAuthority()
                && Collections.disjoint(caller.identities(), bindingWriters)) {
            throw Status.PERMISSION_DENIED
                    .withDescription(BINDING_WRITER_DENIED_MESSAGE)
                    .asRuntimeException();
        }
    }
}
