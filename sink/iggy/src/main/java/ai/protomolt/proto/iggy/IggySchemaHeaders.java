package ai.protomolt.proto.iggy;

import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.iggy.v1.IggySchemaHeader;
import ai.protomolt.proto.validate.ProtoValidator;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.InvalidProtocolBufferException;
import java.util.HexFormat;
import java.util.Objects;

/**
 * Encodes, validates, and verifies the binary protobuf {@link IggySchemaHeader} carried
 * in Apache Iggy typed user headers under {@link #SCHEMA_HEADER_KEY}.
 *
 * <p>Iggy enforces a 255-byte per-entry ceiling on user-header keys and values. Storing
 * the canonical full message name (at most 180 UTF-8 bytes), the raw 32-byte SHA-256
 * descriptor-closure digest, and an optional {@code uint32} schema identifier keeps
 * every valid serialized {@link IggySchemaHeader} within 223 bytes while keeping the
 * message payload itself bare binary protobuf.</p>
 */
public final class IggySchemaHeaders {

    /** User-header key carrying the binary protobuf {@link IggySchemaHeader} ({@code HeaderKind.Raw}). */
    public static final String SCHEMA_HEADER_KEY = "protomolt.schema.v1";

    /** Optional user-header key carrying the logical record key ({@code HeaderKind.String}) when {@code <= 255} UTF-8 bytes. */
    public static final String RECORD_KEY_HEADER_KEY = "protomolt.key.v1";

    /** Maximum serialized byte length Iggy accepts for a single user-header value. */
    public static final int MAX_USER_HEADER_VALUE_BYTES = 255;

    private static final ProtoValidator VALIDATOR = ProtoValidator.create();

    private IggySchemaHeaders() {
    }

    /**
     * Computes the raw 32-byte SHA-256 digest of {@code descriptor}'s canonical
     * {@code FileDescriptorSet} closure.
     *
     * @param descriptor the protobuf message descriptor
     * @return the 32-byte SHA-256 digest
     */
    public static ByteString descriptorSha256(Descriptor descriptor) {
        Objects.requireNonNull(descriptor, "descriptor");
        String hex = DescriptorFingerprints.fingerprintOf(descriptor);
        return ByteString.copyFrom(HexFormat.of().parseHex(hex));
    }

    /**
     * Builds and validates a registry-free {@link IggySchemaHeader} (schema id 0) for
     * {@code descriptor}.
     *
     * @param descriptor the protobuf message descriptor
     * @return the validated schema header
     */
    public static IggySchemaHeader headerFor(Descriptor descriptor) {
        return headerFor(descriptor, 0);
    }

    /**
     * Builds and validates an {@link IggySchemaHeader} for {@code descriptor} with an
     * explicit unsigned 32-bit schema id.
     *
     * @param descriptor the protobuf message descriptor
     * @param schemaId unsigned 32-bit schema id (0 when registry-free)
     * @return the validated schema header
     */
    public static IggySchemaHeader headerFor(Descriptor descriptor, int schemaId) {
        Objects.requireNonNull(descriptor, "descriptor");
        IggySchemaHeader header = IggySchemaHeader.newBuilder()
                .setMessageType(descriptor.getFullName())
                .setDescriptorSha256(descriptorSha256(descriptor))
                .setSchemaId(schemaId)
                .build();
        VALIDATOR.validate(header).throwIfInvalid();
        if (header.getSerializedSize() > MAX_USER_HEADER_VALUE_BYTES) {
            throw new IllegalArgumentException("Serialized IggySchemaHeader exceeds "
                    + MAX_USER_HEADER_VALUE_BYTES + " bytes for " + descriptor.getFullName());
        }
        return header;
    }

    /**
     * Serializes a validated {@link IggySchemaHeader} to raw protobuf bytes suitable for
     * an Iggy {@code HeaderKind.Raw} user-header value.
     *
     * @param header the schema header
     * @return non-empty protobuf bytes of length at most {@link #MAX_USER_HEADER_VALUE_BYTES}
     */
    public static byte[] encode(IggySchemaHeader header) {
        Objects.requireNonNull(header, "header");
        VALIDATOR.validate(header).throwIfInvalid();
        byte[] bytes = header.toByteArray();
        if (bytes.length == 0 || bytes.length > MAX_USER_HEADER_VALUE_BYTES) {
            throw new IllegalArgumentException(
                    "Serialized IggySchemaHeader length must be in 1.."
                            + MAX_USER_HEADER_VALUE_BYTES + ", got " + bytes.length);
        }
        return bytes;
    }

    /**
     * Parses and validates an {@link IggySchemaHeader} from raw user-header bytes.
     *
     * @param rawBytes raw bytes from the {@link #SCHEMA_HEADER_KEY} user header
     * @return the validated {@link IggySchemaHeader}
     * @throws IggyTransportException when the bytes are missing, malformed, or violate schema rules
     */
    public static IggySchemaHeader decode(byte[] rawBytes) {
        if (rawBytes == null || rawBytes.length == 0) {
            throw new IggyTransportException(
                    "Missing or empty " + SCHEMA_HEADER_KEY + " user header");
        }
        final IggySchemaHeader header;
        try {
            header = IggySchemaHeader.parseFrom(rawBytes);
        } catch (InvalidProtocolBufferException malformed) {
            throw new IggyTransportException(
                    "Malformed protobuf in " + SCHEMA_HEADER_KEY + " user header", malformed);
        }
        try {
            VALIDATOR.validate(header).throwIfInvalid();
        } catch (RuntimeException invalid) {
            throw new IggyTransportException(
                    "Invalid " + SCHEMA_HEADER_KEY + " user header: " + invalid.getMessage(),
                    invalid);
        }
        return header;
    }

    /**
     * Verifies that {@code header} names {@code expectedDescriptor} and carries a matching
     * 32-byte canonical descriptor-closure SHA-256 when {@code verifyFingerprint} is true.
     *
     * @param header the decoded schema header
     * @param expectedDescriptor the expected message descriptor
     * @param verifyFingerprint whether the 32-byte SHA-256 closure fingerprint must match
     */
    public static void verifyMatches(
            IggySchemaHeader header, Descriptor expectedDescriptor, boolean verifyFingerprint) {
        Objects.requireNonNull(header, "header");
        Objects.requireNonNull(expectedDescriptor, "expectedDescriptor");
        if (!expectedDescriptor.getFullName().equals(header.getMessageType())) {
            throw new IggyTransportException("Schema header message_type '"
                    + header.getMessageType() + "' does not match expected '"
                    + expectedDescriptor.getFullName() + "'");
        }
        if (verifyFingerprint) {
            ByteString expectedSha = descriptorSha256(expectedDescriptor);
            if (!expectedSha.equals(header.getDescriptorSha256())) {
                throw new IggyTransportException("Schema header descriptor_sha256 for '"
                        + header.getMessageType() + "' does not match expected descriptor fingerprint");
            }
        }
    }
}
