package ai.protomolt.proto.nlp.turboembed;

import ai.protomolt.proto.nlp.v1.PiiAuditAckRecord;
import com.google.protobuf.Timestamp;
import io.grpc.StatusRuntimeException;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import turbo.audit.v1.PiiAccessEvent;
import turbo.audit.v1.RecordPiiAccessRequest;
import turbo.audit.v1.RecordPiiAccessResponse;
import turbo.audit.v1.TurboAuditServiceGrpc;

/**
 * Client-side enforcement gate for acknowledged PII value release over mTLS.
 *
 * <p>Before releasing {@code TOKEN}, {@code CIPHERTEXT}, or {@code CLEAR} protected values,
 * callers invoke {@link #authorizeAndRecord(PiiAccessEvent, Duration)} or
 * {@link #releaseProtected(PiiAccessEvent, Duration, Supplier)}. Any timeout, permission
 * denial, transport failure, or mismatched {@code event_id} acknowledgement aborts release
 * with zero protected values exposed. Findings-only paths bypass this gate completely.
 */
public final class PiiReleaseAuditGate {

    /** Result of a gated release carrying both the durable audit acknowledgement and payload. */
    public record AuthorizedRelease<T>(PiiAuditAckRecord ackRecord, T payload) {
    }

    private final TurboMtlsChannelSupport channelSupport;

    /** Creates an audit gate backed by the mTLS channel support. */
    public PiiReleaseAuditGate(TurboMtlsChannelSupport channelSupport) {
        this.channelSupport = Objects.requireNonNull(channelSupport, "channelSupport");
    }

    /**
     * Records {@code event} with {@code TurboAuditService.RecordPiiAccess} over mTLS and
     * verifies that the returned {@code event_id} matches {@code event.getEventId()}.
     */
    public PiiAuditAckRecord authorizeAndRecord(PiiAccessEvent event, Duration timeout) {
        Objects.requireNonNull(event, "event");
        Objects.requireNonNull(timeout, "timeout");
        if (timeout.isNegative() || timeout.isZero()) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.AUDIT_FAILED,
                    "audit timeout must be positive");
        }
        TurboAuditServiceGrpc.TurboAuditServiceBlockingStub stub =
                TurboAuditServiceGrpc.newBlockingStub(channelSupport.channel())
                        .withDeadlineAfter(timeout.toMillis(), TimeUnit.MILLISECONDS);
        RecordPiiAccessResponse response;
        try {
            response = stub.recordPiiAccess(RecordPiiAccessRequest.newBuilder()
                    .setEvent(event)
                    .build());
        } catch (StatusRuntimeException e) {
            NlpRetentionException.Code code = switch (e.getStatus().getCode()) {
                case PERMISSION_DENIED, UNAUTHENTICATED -> NlpRetentionException.Code.PERMISSION_DENIED;
                default -> NlpRetentionException.Code.AUDIT_FAILED;
            };
            throw new NlpRetentionException(
                    code,
                    "PII release audit rejected or failed: " + e.getStatus().getCode(),
                    e);
        }
        if (response == null || !event.getEventId().equals(response.getEventId())) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.AUDIT_FAILED,
                    "PII release audit acknowledgement event_id mismatch; aborting release");
        }
        Instant now = Instant.now();
        return PiiAuditAckRecord.newBuilder()
                .setEventId(response.getEventId())
                .setOperationKey(event.getOperationKey())
                .setAttemptId(event.getAttemptId())
                .setServiceFingerprint(event.getServiceFingerprint())
                .setPolicyId(event.getPolicyId())
                .setPolicyDigest(event.getPolicyDigest())
                .setInputDigest(event.getInputDigest())
                .setAcknowledgedAt(Timestamp.newBuilder()
                        .setSeconds(now.getEpochSecond())
                        .setNanos(now.getNano())
                        .build())
                .build();
    }

    /**
     * Authorizes and durably records {@code event} before invoking {@code valueSupplier}.
     * If the audit call fails, times out, is denied, or mismatches {@code event_id},
     * {@code valueSupplier} is never invoked and zero protected values are returned.
     */
    public <T> AuthorizedRelease<T> releaseProtected(
            PiiAccessEvent event,
            Duration timeout,
            Supplier<T> valueSupplier) {
        Objects.requireNonNull(valueSupplier, "valueSupplier");
        PiiAuditAckRecord ack = authorizeAndRecord(event, timeout);
        return new AuthorizedRelease<>(ack, valueSupplier.get());
    }
}
