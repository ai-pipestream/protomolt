package ai.protomolt.proto.delegation.receipt;

import ai.protomolt.proto.receipt.WorkRecordLog;
import java.util.Optional;

/**
 * Persistence boundary for the append-only {@link WorkRecordLog} transparency document
 * (registry subject {@code work-records}).
 */
public interface WorkRecordLogSink {

    /** Canonical registry config subject holding the issued work-record log. */
    String WORK_RECORDS_SUBJECT = "work-records";

    /**
     * Loads the current committed {@link WorkRecordLog}, or {@link Optional#empty()} before
     * any record entry has been published.
     */
    Optional<WorkRecordLog> load();

    /**
     * Atomically stores the updated {@link WorkRecordLog} after validation.
     *
     * @param log validated append-only log document
     */
    void save(WorkRecordLog log);
}
