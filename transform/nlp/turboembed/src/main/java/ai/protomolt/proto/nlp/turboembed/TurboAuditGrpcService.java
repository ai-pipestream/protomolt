package ai.protomolt.proto.nlp.turboembed;

import io.grpc.ServerInterceptors;
import io.grpc.ServerServiceDefinition;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import java.util.Collection;
import java.util.EnumSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import turbo.audit.v1.PiiAccessEvent;
import turbo.audit.v1.PiiAccessForm;
import turbo.audit.v1.PiiAccessKindGrant;
import turbo.audit.v1.PiiAccessMention;
import turbo.audit.v1.RecordPiiAccessRequest;
import turbo.audit.v1.RecordPiiAccessResponse;
import turbo.audit.v1.TurboAuditServiceGrpc;

/**
 * gRPC receiver implementing {@code turbo.audit.v1.TurboAuditService.RecordPiiAccess}.
 *
 * <p>The inbound mTLS peer certificate (from {@link MtlsPeerIdentityInterceptor#PEER_CERT_SHA256})
 * authenticates the <em>audit producer</em> (such as the Turboembed server) against an
 * explicit producer allowlist. Separately, {@code event.service_fingerprint} identifies the
 * <em>release recipient</em> service checked against {@link PiiServiceGrantPolicy}.
 * Every event's {@code event_id} is verified against {@link TurboAuditEventId#compute(PiiAccessEvent)}
 * and persisted durably in {@link PiiAuditStore} before acknowledging {@code event_id}.
 */
public final class TurboAuditGrpcService extends TurboAuditServiceGrpc.TurboAuditServiceImplBase {

    private final PiiAuditStore store;
    private final PiiServiceGrantPolicy grantPolicy;
    private final Set<String> allowedProducerFingerprintsHex;

    /**
     * Creates an audit service backed by {@code store}, {@code grantPolicy}, and an
     * explicit allowlist of 32-byte SHA-256 certificate fingerprints for permitted audit producers.
     */
    public TurboAuditGrpcService(
            PiiAuditStore store,
            PiiServiceGrantPolicy grantPolicy,
            Collection<byte[]> allowedAuditProducers) {
        this.store = Objects.requireNonNull(store, "store");
        this.grantPolicy = Objects.requireNonNull(grantPolicy, "grantPolicy");
        Objects.requireNonNull(allowedAuditProducers, "allowedAuditProducers");
        if (allowedAuditProducers.isEmpty()) {
            throw new IllegalArgumentException("at least one allowed audit producer fingerprint is required");
        }
        Set<String> hexSet = new HashSet<>();
        for (byte[] fp : allowedAuditProducers) {
            if (fp == null || fp.length != HexAndDigestSupport.SHA256_BYTES) {
                throw new IllegalArgumentException("each allowed audit producer fingerprint must be 32 bytes");
            }
            hexSet.add(HexAndDigestSupport.toLowerHex(fp));
        }
        this.allowedProducerFingerprintsHex = Set.copyOf(hexSet);
    }

    /** Returns a service definition wrapped with {@link MtlsPeerIdentityInterceptor}. */
    public ServerServiceDefinition bindWithMtlsIdentity() {
        return ServerInterceptors.intercept(this, new MtlsPeerIdentityInterceptor());
    }

    @Override
    public void recordPiiAccess(
            RecordPiiAccessRequest request,
            StreamObserver<RecordPiiAccessResponse> responseObserver) {
        byte[] verifiedProducer = MtlsPeerIdentityInterceptor.PEER_CERT_SHA256.get();
        if (verifiedProducer == null || verifiedProducer.length != HexAndDigestSupport.SHA256_BYTES) {
            responseObserver.onError(Status.UNAUTHENTICATED
                    .withDescription("verified mTLS client certificate identity is required")
                    .asRuntimeException());
            return;
        }
        if (!allowedProducerFingerprintsHex.contains(HexAndDigestSupport.toLowerHex(verifiedProducer))) {
            responseObserver.onError(Status.PERMISSION_DENIED
                    .withDescription("mTLS peer certificate is not an authorized audit producer")
                    .asRuntimeException());
            return;
        }
        if (request == null || !request.hasEvent()) {
            responseObserver.onError(Status.INVALID_ARGUMENT
                    .withDescription("event is required")
                    .asRuntimeException());
            return;
        }
        PiiAccessEvent event = request.getEvent();
        Status validationError = validateEvent(event);
        if (validationError != null) {
            responseObserver.onError(validationError.asRuntimeException());
            return;
        }
        byte[] recipientFingerprint = event.getServiceFingerprint().toByteArray();
        Status grantError = checkGrants(recipientFingerprint, event);
        if (grantError != null) {
            responseObserver.onError(grantError.asRuntimeException());
            return;
        }
        try {
            store.record(event);
        } catch (NlpRetentionException e) {
            Status status = e.code() == NlpRetentionException.Code.OPERATION_KEY_CONFLICT
                    ? Status.FAILED_PRECONDITION.withDescription(e.getMessage())
                    : Status.INTERNAL.withDescription("failed to persist PII audit event");
            responseObserver.onError(status.asRuntimeException());
            return;
        }
        responseObserver.onNext(RecordPiiAccessResponse.newBuilder()
                .setEventId(event.getEventId())
                .build());
        responseObserver.onCompleted();
    }

    private Status validateEvent(PiiAccessEvent event) {
        // The durable audit record may contain only reviewed, value-free metadata.
        if (!event.getUnknownFields().asMap().isEmpty()) {
            return Status.INVALID_ARGUMENT.withDescription("unsupported audit event fields");
        }
        if (!HexAndDigestSupport.isLowerHex(event.getEventId(), HexAndDigestSupport.SHA256_HEX_LEN)) {
            return Status.INVALID_ARGUMENT.withDescription(
                    "event_id must be 64 lowercase hexadecimal digits");
        }
        if (HexAndDigestSupport.isBlank(event.getOperationKey())
                || HexAndDigestSupport.isBlank(event.getAttemptId())
                || HexAndDigestSupport.isBlank(event.getPolicyId())
                || HexAndDigestSupport.isBlank(event.getDocId())) {
            return Status.INVALID_ARGUMENT.withDescription(
                    "operation_key, attempt_id, policy_id, and doc_id are required");
        }
        if (event.getServiceFingerprint().size() != HexAndDigestSupport.SHA256_BYTES
                || event.getPolicyDigest().size() != HexAndDigestSupport.SHA256_BYTES
                || event.getInputDigest().size() != HexAndDigestSupport.SHA256_BYTES) {
            return Status.INVALID_ARGUMENT.withDescription(
                    "service_fingerprint, policy_digest, and input_digest must each be 32 bytes");
        }
        if (event.getEffectiveCount() == 0) {
            return Status.INVALID_ARGUMENT.withDescription("effective grants must not be empty");
        }
        for (PiiAccessKindGrant grant : event.getEffectiveList()) {
            Status err = validateKindGrant(grant);
            if (err != null) {
                return err;
            }
        }
        if (event.getMentionsCount() == 0) {
            return Status.INVALID_ARGUMENT.withDescription("mentions must not be empty");
        }
        Status mentionErr = validateMentions(event);
        if (mentionErr != null) {
            return mentionErr;
        }
        String canonicalEventId = TurboAuditEventId.compute(event);
        if (!canonicalEventId.equals(event.getEventId())) {
            return Status.INVALID_ARGUMENT.withDescription(
                    "event_id does not match canonical event digest");
        }
        return null;
    }

    private Status validateKindGrant(PiiAccessKindGrant grant) {
        if (!grant.getUnknownFields().asMap().isEmpty()) {
            return Status.INVALID_ARGUMENT.withDescription("unsupported audit grant fields");
        }
        if (!isValidKind(grant.getBuiltinKind(), grant.getCustomKind())) {
            return Status.INVALID_ARGUMENT.withDescription(
                    "effective grant must specify exactly one of builtin_kind or custom_kind");
        }
        if (grant.getFormsCount() == 0) {
            return Status.INVALID_ARGUMENT.withDescription("effective grant forms must not be empty");
        }
        int prevNumber = 0;
        for (PiiAccessForm form : grant.getFormsList()) {
            if (form == PiiAccessForm.PII_ACCESS_FORM_UNSPECIFIED
                    || form == PiiAccessForm.UNRECOGNIZED) {
                return Status.INVALID_ARGUMENT.withDescription("effective grant form must not be UNSPECIFIED");
            }
            if (form.getNumber() <= prevNumber) {
                return Status.INVALID_ARGUMENT.withDescription(
                        "effective grant forms must be strictly ascending and unique");
            }
            prevNumber = form.getNumber();
        }
        return null;
    }

    private Status validateMentions(PiiAccessEvent event) {
        String prevLayer = null;
        long prevIndex = -1;
        for (PiiAccessMention mention : event.getMentionsList()) {
            if (!mention.getUnknownFields().asMap().isEmpty()) {
                return Status.INVALID_ARGUMENT.withDescription("unsupported audit mention fields");
            }
            if (!isValidKind(mention.getBuiltinKind(), mention.getCustomKind())) {
                return Status.INVALID_ARGUMENT.withDescription(
                        "mention must specify exactly one of builtin_kind or custom_kind");
            }
            PiiAccessForm form = mention.getForm();
            if (form == PiiAccessForm.PII_ACCESS_FORM_UNSPECIFIED
                    || form == PiiAccessForm.UNRECOGNIZED) {
                return Status.INVALID_ARGUMENT.withDescription("mention form must not be UNSPECIFIED");
            }
            String layer = mention.getLayerInstance();
            long index = Integer.toUnsignedLong(mention.getIndex());
            if (prevLayer != null) {
                int cmp = layer.compareTo(prevLayer);
                if (cmp < 0 || (cmp == 0 && index <= prevIndex)) {
                    return Status.INVALID_ARGUMENT.withDescription(
                            "mentions must be strictly ordered and unique by (layer_instance, index)");
                }
            }
            prevLayer = layer;
            prevIndex = index;

            Status redactionErr = validateRedactionPolicyFields(mention);
            if (redactionErr != null) {
                return redactionErr;
            }
        }
        return null;
    }

    private static Status validateRedactionPolicyFields(PiiAccessMention mention) {
        int digestLen = mention.getRedactionPolicyDigest().size();
        if (digestLen == 0) {
            if (!mention.getRuleId().isEmpty() || mention.getPolicyRevision() != 0) {
                return Status.INVALID_ARGUMENT.withDescription(
                        "redaction rule_id and policy_revision must be absent without redaction_policy_digest");
            }
        } else if (digestLen != HexAndDigestSupport.SHA256_BYTES) {
            return Status.INVALID_ARGUMENT.withDescription(
                    "redaction_policy_digest must be 32 bytes when present");
        }
        return null;
    }

    private Status checkGrants(byte[] recipientFingerprint, PiiAccessEvent event) {
        if (!grantPolicy.isKnownService(recipientFingerprint)) {
            return Status.PERMISSION_DENIED.withDescription(
                    "release recipient certificate is not granted PII release access");
        }
        Map<PiiServiceGrantPolicy.PiiKindKey, EnumSet<PiiAccessForm>> effective = new HashMap<>();
        for (PiiAccessKindGrant grant : event.getEffectiveList()) {
            PiiServiceGrantPolicy.PiiKindKey key = toKindKey(grant.getBuiltinKind(), grant.getCustomKind());
            if (effective.putIfAbsent(key, EnumSet.copyOf(grant.getFormsList())) != null) {
                return Status.INVALID_ARGUMENT.withDescription("duplicate kind in effective grants");
            }
            for (PiiAccessForm form : grant.getFormsList()) {
                if (!grantPolicy.isGranted(recipientFingerprint, key, form)) {
                    return Status.PERMISSION_DENIED.withDescription(
                            "release recipient lacks grant for requested PII kind and form");
                }
            }
        }
        for (PiiAccessMention mention : event.getMentionsList()) {
            PiiServiceGrantPolicy.PiiKindKey key = toKindKey(mention.getBuiltinKind(), mention.getCustomKind());
            EnumSet<PiiAccessForm> forms = effective.get(key);
            if (forms == null || !forms.contains(mention.getForm())) {
                return Status.PERMISSION_DENIED.withDescription(
                        "mention kind and form must be covered by the effective release grants");
            }
        }
        return null;
    }

    private static boolean isValidKind(int builtinKind, String customKind) {
        boolean hasBuiltin = builtinKind > 0;
        boolean hasCustom = !customKind.isEmpty();
        return hasBuiltin != hasCustom;
    }

    private static PiiServiceGrantPolicy.PiiKindKey toKindKey(int builtinKind, String customKind) {
        return builtinKind > 0
                ? PiiServiceGrantPolicy.PiiKindKey.builtin(builtinKind)
                : PiiServiceGrantPolicy.PiiKindKey.custom(customKind);
    }
}
