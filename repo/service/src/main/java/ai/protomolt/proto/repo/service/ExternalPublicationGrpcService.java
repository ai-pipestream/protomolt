package ai.protomolt.proto.repo.service;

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
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.Objects;

/**
 * Administration and read surface for external-system bindings and their publication
 * ledgers, backed by {@link ExternalBindingStore} and the read side of
 * {@link ExternalPublicationCoordinator}. Registered only when the host configures
 * external publication ({@code PROTOMOLT_EXTERNAL_*}); publication execution itself is
 * not exposed here while no production provider gateway exists.
 *
 * <p>Every call is authorized against the caller's bound accounts; the binding store's
 * document ACL and the coordinator's own caller checks remain the enforcement of record.
 */
public final class ExternalPublicationGrpcService
        extends ExternalPublicationServiceGrpc.ExternalPublicationServiceImplBase {

    private final ExternalBindingStore bindings;
    private final ExternalPublicationCoordinator coordinator;
    private final RepoCallerBindings callers;

    /**
     * @param bindings the versioned binding store
     * @param coordinator the publication coordinator (ledger and operation reads)
     * @param callers the composition's caller binding
     */
    public ExternalPublicationGrpcService(
            ExternalBindingStore bindings,
            ExternalPublicationCoordinator coordinator,
            RepoCallerBindings callers) {
        this.bindings = Objects.requireNonNull(bindings, "bindings");
        this.coordinator = Objects.requireNonNull(coordinator, "coordinator");
        this.callers = Objects.requireNonNull(callers, "callers");
    }

    @Override
    public void saveExternalBinding(
            SaveExternalBindingRequest request,
            StreamObserver<SaveExternalBindingResponse> observer) {
        GrpcErrors.run(observer, () -> {
            requireAccount(request.getAccountId());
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
        });
    }

    @Override
    public void retireExternalBinding(
            RetireExternalBindingRequest request,
            StreamObserver<RetireExternalBindingResponse> observer) {
        GrpcErrors.run(observer, () -> {
            requireAccount(request.getAccountId());
            ExternalSystemBinding retired = bindings.retireBinding(
                    request.getAccountId(),
                    request.getBindingId(),
                    request.getReason(),
                    request.getOperationId());
            return RetireExternalBindingResponse.newBuilder().setBinding(retired).build();
        });
    }

    @Override
    public void getExternalBinding(
            GetExternalBindingRequest request,
            StreamObserver<GetExternalBindingResponse> observer) {
        GrpcErrors.run(observer, () -> {
            requireAccount(request.getAccountId());
            ExternalSystemBinding binding = (request.getBindingRevision() == 0
                            ? bindings.getCurrentBinding(request.getAccountId(), request.getBindingId())
                            : bindings.getBindingRevision(
                                    request.getAccountId(),
                                    request.getBindingId(),
                                    request.getBindingRevision()))
                    .orElseThrow(() -> Status.NOT_FOUND
                            .withDescription("External binding not found: "
                                    + request.getBindingId())
                            .asRuntimeException());
            return GetExternalBindingResponse.newBuilder().setBinding(binding).build();
        });
    }

    @Override
    public void listExternalBindings(
            ListExternalBindingsRequest request,
            StreamObserver<ListExternalBindingsResponse> observer) {
        GrpcErrors.run(observer, () -> {
            requireAccount(request.getAccountId());
            return ListExternalBindingsResponse.newBuilder()
                    .addAllBindings(bindings.listBindings(request.getAccountId()))
                    .build();
        });
    }

    @Override
    public void getExternalPublicationLedger(
            GetExternalPublicationLedgerRequest request,
            StreamObserver<GetExternalPublicationLedgerResponse> observer) {
        GrpcErrors.run(observer, () -> {
            requireAccount(request.getSource().getAccountId());
            var view = coordinator.getLedgerView(request.getSource(), request.getBindingId())
                    .orElseThrow(() -> Status.NOT_FOUND
                            .withDescription("External publication ledger not found")
                            .asRuntimeException());
            GetExternalPublicationLedgerResponse.Builder response =
                    GetExternalPublicationLedgerResponse.newBuilder()
                            .setSourceAddress(view.sourceAddress())
                            .setBindingId(view.bindingId())
                            .addAllHistoricalLinks(view.historicalLinks())
                            .addAllOperations(view.operations())
                            .setHighestFencedSourceRevision(view.highestFencedSourceRevision())
                            .setSourcePurged(view.sourcePurged());
            view.currentLink().ifPresent(response::setCurrentLink);
            view.tombstonedAtSourceRevision().ifPresent(response::setTombstonedAtSourceRevision);
            view.lastPurgeId().ifPresent(response::setLastPurgeId);
            return response.build();
        });
    }

    @Override
    public void getExternalPublicationOperation(
            GetExternalPublicationOperationRequest request,
            StreamObserver<GetExternalPublicationOperationResponse> observer) {
        GrpcErrors.run(observer, () -> {
            requireAccount(request.getSource().getAccountId());
            var operation = coordinator.getOperationRecord(
                            request.getSource(), request.getBindingId(), request.getOperationId())
                    .orElseThrow(() -> Status.NOT_FOUND
                            .withDescription("External publication operation not found: "
                                    + request.getOperationId())
                            .asRuntimeException());
            return GetExternalPublicationOperationResponse.newBuilder()
                    .setOperation(operation)
                    .build();
        });
    }

    @Override
    public void listActiveExternalLinks(
            ListActiveExternalLinksRequest request,
            StreamObserver<ListActiveExternalLinksResponse> observer) {
        GrpcErrors.run(observer, () -> {
            requireAccount(request.getAccountId());
            return ListActiveExternalLinksResponse.newBuilder()
                    .addAllLinks(coordinator.listActiveExternalLinks(
                            request.getAccountId(), request.getBindingId()))
                    .build();
        });
    }

    private void requireAccount(String accountId) {
        RepositoryCaller caller = callers.current();
        if (!caller.processAuthority() && !caller.accountIds().contains(accountId)) {
            throw Status.PERMISSION_DENIED
                    .withDescription("caller is not bound to account " + accountId)
                    .asRuntimeException();
        }
    }
}
