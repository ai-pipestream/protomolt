package ai.protomolt.proto.delegation;

import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.delegation.contract.DelegationValidation;
import ai.protomolt.proto.delegation.v1.RequestBinding;
import ai.protomolt.proto.descriptors.MessageFingerprints;
import com.google.protobuf.Message;

import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.util.UUID;

/** Caller-scoped identities for the mutating delegation catalog actions. */
final class DelegationIdempotency {

    private DelegationIdempotency() {
    }

    /** Only the authenticated caller supplies principal identity. */
    static RequestBinding binding(Caller caller, String operation, String scope,
                                  String idempotencyKey, Message request) {
        RequestBinding binding = RequestBinding.newBuilder()
                .setPrincipal(caller.name())
                .setProcessAuthority(caller.unrestricted())
                .setOperation(operation)
                .setScope(scope)
                .setIdempotencyKey(idempotencyKey)
                .setRequestSha256(MessageFingerprints.fingerprint(request))
                .build();
        DelegationValidation.validate(binding);
        return binding;
    }

    /** A changed request must find the original binding before its digest can be compared. */
    static RequestBinding key(RequestBinding binding) {
        return binding.toBuilder().clearRequestSha256().build();
    }

    /** Generated task IDs are stable for the caller's key, even after a lost acknowledgement. */
    static String taskId(String requestedId, RequestBinding binding) {
        if (!requestedId.isEmpty()) {
            return requestedId;
        }
        if (binding == null) {
            return UUID.randomUUID().toString();
        }
        byte[] hash = HexFormat.of().parseHex(MessageFingerprints.fingerprint(key(binding)));
        hash[6] = (byte) ((hash[6] & 0x0f) | 0x50);
        hash[8] = (byte) ((hash[8] & 0x3f) | 0x80);
        ByteBuffer bytes = ByteBuffer.wrap(hash);
        return new UUID(bytes.getLong(), bytes.getLong()).toString();
    }
}
