package ai.protomolt.proto.delegation.receipt;

import ai.protomolt.proto.receipt.WorkRecordLog;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe, process-local {@link WorkRecordLogSink} enforcing declared
 * {@link WorkRecordLog} validation and append-only prefix preservation.
 */
public final class InMemoryWorkRecordLogSink implements WorkRecordLogSink {

    private static final ProtoValidator VALIDATOR = ProtoValidator.create();

    private final ReentrantLock lock = new ReentrantLock();
    private WorkRecordLog current;
    private int writeCount;

    /** Creates an empty in-memory work-record transparency log sink. */
    public InMemoryWorkRecordLogSink() {
    }

    @Override
    public Optional<WorkRecordLog> load() {
        lock.lock();
        try {
            return Optional.ofNullable(current);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void save(WorkRecordLog log) {
        Objects.requireNonNull(log, "log");
        ValidationResult result = VALIDATOR.validate(log);
        if (!result.valid()) {
            throw new IllegalArgumentException("invalid WorkRecordLog: " + result.violations());
        }
        lock.lock();
        try {
            if (current != null) {
                int confirmed = current.getEntriesCount();
                if (log.getEntriesCount() < confirmed
                        || !log.getEntriesList().subList(0, confirmed)
                                .equals(current.getEntriesList())) {
                    throw new IllegalStateException(
                            "work-record transparency log must preserve committed entries");
                }
            }
            current = log;
            writeCount++;
        } finally {
            lock.unlock();
        }
    }

    /** Number of successful {@link #save(WorkRecordLog)} commits observed by this sink. */
    public int writeCount() {
        lock.lock();
        try {
            return writeCount;
        } finally {
            lock.unlock();
        }
    }
}
