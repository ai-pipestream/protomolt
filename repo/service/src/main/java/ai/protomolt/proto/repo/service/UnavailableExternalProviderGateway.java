package ai.protomolt.proto.repo.service;

import ai.protomolt.proto.repo.accession.external.ExternalProviderGateway;
import io.grpc.Status;

/**
 * The provider gateway of a host that wires external bindings and ledger reads before any
 * production provider gateway exists: every execution and status call is refused with
 * {@code UNIMPLEMENTED}, so a publish path can never silently do nothing. The coordinator's
 * read operations (ledger view, operation record, active links, source inspection) do not
 * touch the gateway and work normally with this instance in place.
 */
final class UnavailableExternalProviderGateway implements ExternalProviderGateway {

    @Override
    public ProviderCallResult execute(ProviderCallRequest request) {
        throw Status.UNIMPLEMENTED
                .withDescription("no external provider gateway is configured in this host")
                .asRuntimeException();
    }

    @Override
    public ProviderStatusResult queryStatus(ProviderStatusQuery query) {
        throw Status.UNIMPLEMENTED
                .withDescription("no external provider gateway is configured in this host")
                .asRuntimeException();
    }
}
