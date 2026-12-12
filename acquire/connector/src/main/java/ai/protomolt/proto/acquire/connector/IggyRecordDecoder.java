package ai.protomolt.proto.acquire.connector;

import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.iggy.IggyReceivedRecord;
import ai.protomolt.proto.iggy.IggySchemaHeaders;
import ai.protomolt.proto.iggy.IggyTransportException;
import ai.protomolt.proto.iggy.v1.IggySchemaHeader;
import ai.protomolt.proto.validate.ProtoValidator;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import com.google.protobuf.Message;
import java.util.Objects;

/**
 * Decodes and validates a bare binary protobuf record polled from Apache Iggy together
 * with its typed {@code protomolt.schema.v1} {@link IggySchemaHeader} user header.
 */
@FunctionalInterface
public interface IggyRecordDecoder {

    /**
     * Decodes one received Apache Iggy record into a validated {@link Message}.
     *
     * @param record the received record carrying bare protobuf bytes and typed user headers
     * @return the decoded protobuf message
     * @throws SourceException when the schema header or binary protobuf payload is invalid
     */
    Message decode(IggyReceivedRecord record);

    /**
     * Decoder pinned to {@code expectedType}, verifying both the full message name and
     * the 32-byte canonical descriptor-closure SHA-256 in {@code protomolt.schema.v1}
     * before parsing bare binary protobuf and enforcing declared validation rules.
     *
     * @param expectedType the expected protobuf message descriptor
     * @return the validating decoder producing {@link DynamicMessage} instances
     */
    static IggyRecordDecoder forDescriptor(Descriptor expectedType) {
        Objects.requireNonNull(expectedType, "expectedType");
        ProtoValidator validator = ProtoValidator.create();
        return record -> {
            verifyHeader(record, expectedType, true);
            final DynamicMessage parsed;
            try {
                parsed = DynamicMessage.parseFrom(expectedType, record.payload());
            } catch (InvalidProtocolBufferException e) {
                throw new SourceException(
                        "payload is not a valid " + expectedType.getFullName(), e);
            }
            validateMessage(validator, parsed, expectedType);
            return parsed;
        };
    }

    /**
     * Decoder pinned to a generated protobuf message {@code prototype}, verifying the
     * {@code protomolt.schema.v1} header and returning typed instances of {@code M}.
     *
     * @param prototype default instance of the generated protobuf type (for example
     *        {@code DocumentEvent.getDefaultInstance()})
     * @param <M> the generated protobuf message class
     * @return the validating decoder producing generated message instances
     */
    static <M extends Message> IggyRecordDecoder forGenerated(M prototype) {
        Objects.requireNonNull(prototype, "prototype");
        Descriptor expectedType = prototype.getDescriptorForType();
        ProtoValidator validator = ProtoValidator.create();
        return record -> {
            verifyHeader(record, expectedType, true);
            final Message parsed;
            try {
                parsed = prototype.getParserForType().parseFrom(record.payload());
            } catch (InvalidProtocolBufferException e) {
                throw new SourceException(
                        "payload is not a valid " + expectedType.getFullName(), e);
            }
            validateMessage(validator, parsed, expectedType);
            return parsed;
        };
    }

    /**
     * Multi-type decoder resolving each record's {@link IggySchemaHeader#getMessageType()}
     * against {@code registry}, optionally verifying the 32-byte descriptor-closure
     * SHA-256 fingerprint before parsing and validating the bare protobuf payload.
     *
     * @param registry descriptor registry containing all admissible message types
     * @param verifyFingerprint whether the 32-byte descriptor-closure SHA-256 must match
     * @return the multi-type validating decoder
     */
    static IggyRecordDecoder forRegistry(
            DescriptorRegistry registry, boolean verifyFingerprint) {
        Objects.requireNonNull(registry, "registry");
        ProtoValidator validator = ProtoValidator.create();
        return record -> {
            final IggySchemaHeader header;
            try {
                header = record.schemaHeader();
            } catch (IggyTransportException e) {
                throw new SourceException(e.getMessage(), e);
            }
            Descriptor descriptor = registry.findDescriptorByFullName(header.getMessageType());
            if (descriptor == null) {
                throw new SourceException("Unknown protobuf message type '"
                        + header.getMessageType() + "' in "
                        + IggySchemaHeaders.SCHEMA_HEADER_KEY);
            }
            try {
                IggySchemaHeaders.verifyMatches(header, descriptor, verifyFingerprint);
            } catch (IggyTransportException e) {
                throw new SourceException(e.getMessage(), e);
            }
            final DynamicMessage parsed;
            try {
                parsed = DynamicMessage.parseFrom(descriptor, record.payload());
            } catch (InvalidProtocolBufferException e) {
                throw new SourceException(
                        "payload is not a valid " + descriptor.getFullName(), e);
            }
            validateMessage(validator, parsed, descriptor);
            return parsed;
        };
    }

    private static void verifyHeader(
            IggyReceivedRecord record, Descriptor expectedType, boolean verifyFingerprint) {
        try {
            IggySchemaHeader header = record.schemaHeader();
            IggySchemaHeaders.verifyMatches(header, expectedType, verifyFingerprint);
        } catch (IggyTransportException e) {
            throw new SourceException(e.getMessage(), e);
        }
    }

    private static void validateMessage(
            ProtoValidator validator, Message parsed, Descriptor descriptor) {
        try {
            validator.validate(parsed).throwIfInvalid();
        } catch (RuntimeException invalid) {
            throw new SourceException(
                    "payload failed validation for " + descriptor.getFullName() + ": "
                            + invalid.getMessage(),
                    invalid);
        }
    }
}
