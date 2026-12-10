package ai.protomolt.proto.nlp.turboembed;

import java.util.List;
import java.util.Optional;
import turbo.audit.v1.PiiAccessEvent;

/**
 * Durable idempotent persistence contract for {@link PiiAccessEvent} records.
 */
public interface PiiAuditStore {

    /** Outcome of attempting to record an audit event. */
    enum RecordOutcome {
        RECORDED_NEW,
        IDEMPOTENT_REPLAY
    }

    /**
     * Durably persists {@code event} before returning.
     *
     * <p>When {@code event.getEventId()} already exists with identical canonical immutable
     * fields (ignoring {@code attempt_id} and {@code time_unix_nanos}), returns
     * {@link RecordOutcome#IDEMPOTENT_REPLAY} without storing a duplicate record.
     * When immutable fields conflict for the same {@code event_id}, throws
     * {@link NlpRetentionException} with {@link NlpRetentionException.Code#OPERATION_KEY_CONFLICT}.
     */
    RecordOutcome record(PiiAccessEvent event);

    /** Finds a recorded event by its 64-character lowercase hex {@code event_id}. */
    Optional<PiiAccessEvent> findByEventId(String eventId);

    /** Returns all durably retained audit events. */
    List<PiiAccessEvent> listAll();
}
