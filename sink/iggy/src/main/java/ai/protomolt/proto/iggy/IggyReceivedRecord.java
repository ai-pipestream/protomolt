package ai.protomolt.proto.iggy;

import ai.protomolt.proto.iggy.v1.IggySchemaHeader;
import java.math.BigInteger;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * One binary record polled from an Apache Iggy partition, paired with lazy typed
 * user-header validation and an explicit offset-commit callback.
 */
public final class IggyReceivedRecord {

    private final long partitionId;
    private final BigInteger offset;
    private final byte[] payload;
    private final String recordKey;
    private final Supplier<IggySchemaHeader> schemaHeaderSupplier;
    private final Runnable commitAction;

    IggyReceivedRecord(
            long partitionId,
            BigInteger offset,
            byte[] payload,
            String recordKey,
            Supplier<IggySchemaHeader> schemaHeaderSupplier,
            Runnable commitAction) {
        this.partitionId = partitionId;
        this.offset = Objects.requireNonNull(offset, "offset");
        this.payload = Objects.requireNonNull(payload, "payload");
        this.recordKey = recordKey;
        this.schemaHeaderSupplier = Objects.requireNonNull(schemaHeaderSupplier, "schemaHeaderSupplier");
        this.commitAction = Objects.requireNonNull(commitAction, "commitAction");
    }

    /** The partition identifier within the subscribed topic. */
    public long partitionId() {
        return partitionId;
    }

    /** The zero-based partition offset assigned by Apache Iggy. */
    public BigInteger offset() {
        return offset;
    }

    /** Returns a defensive copy of the bare binary message payload. */
    public byte[] payload() {
        return payload.clone();
    }

    /** Optional logical record key from {@link IggySchemaHeaders#RECORD_KEY_HEADER_KEY}. */
    public Optional<String> recordKey() {
        return Optional.ofNullable(recordKey);
    }

    /**
     * Extracts and validates the {@link IggySchemaHeader} carried in the
     * {@link IggySchemaHeaders#SCHEMA_HEADER_KEY} typed user header.
     *
     * @return the validated schema header
     * @throws IggyTransportException when the header is missing, wrong kind, or invalid
     */
    public IggySchemaHeader schemaHeader() {
        return schemaHeaderSupplier.get();
    }

    /** Commits this record's consumer-group checkpoint to the Iggy server when manual commit is active. */
    public void commit() {
        commitAction.run();
    }
}
