package ai.protomolt.proto.iggy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import ai.protomolt.proto.iggy.v1.IggySchemaHeader;
import ai.protomolt.proto.sources.CompiledProtos;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceSet;
import ai.protomolt.proto.validate.ValidationResult;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Map;
import java.util.UUID;
import org.apache.iggy.message.HeaderKind;
import org.apache.iggy.message.HeaderValue;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.Partitioning;
import org.apache.iggy.message.PartitioningKind;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link IggyAuth}, {@link IggyEndpointConfig}, {@link IggySchemaHeaders},
 * and {@link IggyClients} redaction, binary framing, and fail-fast validation.
 */
class IggyConfigAndHeaderTest {

    @Test
    void credentialsAreRedactedFromToStringAndExceptionMessages() {
        String passwordSecret = "top-secret-pw-9981";
        String patSecret = "pat-secret-token-7712";

        IggyAuth.UsernamePassword up = IggyAuth.usernamePassword(" alice ", passwordSecret);
        assertThat(up.username()).isEqualTo("alice");
        assertThat(up.toString())
                .contains("alice")
                .contains("<redacted>")
                .doesNotContain(passwordSecret);

        IggyAuth.PersonalAccessToken pat = IggyAuth.personalAccessToken(" " + patSecret + " ");
        assertThat(pat.toString())
                .contains("<redacted>")
                .doesNotContain(patSecret);

        IggyEndpointConfig endpoint = new IggyEndpointConfig(
                "127.0.0.1", 8090, up, "protomolt", IggyTlsConfig.plaintext());
        assertThat(endpoint.toString())
                .contains("127.0.0.1")
                .contains("<redacted>")
                .doesNotContain(passwordSecret);

        RuntimeException leaky = new RuntimeException("auth failed with " + passwordSecret);
        IggyTransportException scrubbed = IggyClients.wrapRedacted("connect failed", up, leaky);
        assertThat(scrubbed.getMessage())
                .contains("<redacted>")
                .doesNotContain(passwordSecret);
        assertThat(scrubbed.getCause())
                .as("cause carrying raw secret is stripped so stack traces cannot leak it")
                .isNull();
    }

    @Test
    void endpointConfigRejectsInvalidHostsPortsIdentifiersAndTlsCombinations() {
        IggyAuth auth = IggyAuth.usernamePassword("iggy", "secret");
        assertThatThrownBy(() -> new IggyEndpointConfig("", 8090, auth, "protomolt", null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("host");
        assertThatThrownBy(() -> new IggyEndpointConfig("bad host", 8090, auth, "protomolt", null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("whitespace");
        assertThatThrownBy(() -> new IggyEndpointConfig("127.0.0.1", 0, auth, "protomolt", null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("port");
        assertThatThrownBy(() -> new IggyEndpointConfig("127.0.0.1", 70000, auth, "protomolt", null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("port");
        assertThatThrownBy(() -> new IggyEndpointConfig(
                        "127.0.0.1", 8090, auth, "x".repeat(256), null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("255");
        assertThatThrownBy(() -> new IggyTlsConfig(false, Path.of("/etc/ssl/ca.pem")))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("TLS");
        assertThatThrownBy(() -> IggyAuth.usernamePassword(" ", "pw"))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> IggyAuth.usernamePassword("user", ""))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> IggyAuth.personalAccessToken("  "))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void schemaHeaderRoundTripsWithinIggyUserHeaderByteBudgetAndRefusesCorruption() {
        Descriptor sample = compileSampleDescriptor("sample.events.v1", "OrderPlaced", "order_id");
        IggySchemaHeader header = IggySchemaHeaders.headerFor(sample, 42);
        byte[] encoded = IggySchemaHeaders.encode(header);
        assertThat(encoded.length)
                .isBetween(1, IggySchemaHeaders.MAX_USER_HEADER_VALUE_BYTES);

        IggySchemaHeader decoded = IggySchemaHeaders.decode(encoded);
        assertThat(decoded.getMessageType()).isEqualTo("sample.events.v1.OrderPlaced");
        assertThat(decoded.getDescriptorSha256().size()).isEqualTo(32);
        assertThat(decoded.getSchemaId()).isEqualTo(42);
        IggySchemaHeaders.verifyMatches(decoded, sample, true);

        Descriptor evolved = compileSampleDescriptor("sample.events.v1", "OrderPlaced", "other_field");
        assertThatThrownBy(() -> IggySchemaHeaders.verifyMatches(decoded, evolved, true))
                .isInstanceOf(IggyTransportException.class)
                .hasMessageContaining("descriptor_sha256");

        Descriptor differentType = compileSampleDescriptor("sample.events.v1", "OrderCancelled", "order_id");
        assertThatThrownBy(() -> IggySchemaHeaders.verifyMatches(decoded, differentType, false))
                .isInstanceOf(IggyTransportException.class)
                .hasMessageContaining("does not match expected");

        assertThatThrownBy(() -> IggySchemaHeaders.decode(new byte[0]))
                .isInstanceOf(IggyTransportException.class)
                .hasMessageContaining("Missing or empty");
        assertThatThrownBy(() -> IggySchemaHeaders.decode(new byte[] {(byte) 0xFF, (byte) 0xFF}))
                .isInstanceOf(IggyTransportException.class)
                .hasMessageContaining("Malformed protobuf");

        IggySchemaHeader badDigest = IggySchemaHeader.newBuilder()
                .setMessageType("sample.events.v1.OrderPlaced")
                .setDescriptorSha256(ByteString.copyFrom(new byte[16]))
                .build();
        assertThatThrownBy(() -> IggySchemaHeaders.encode(badDigest))
                .isInstanceOf(ValidationResult.ValidationException.class);
        assertThatThrownBy(() -> IggySchemaHeaders.decode(badDigest.toByteArray()))
                .isInstanceOf(IggyTransportException.class)
                .hasMessageContaining("Invalid");

        assertThatThrownBy(() -> IggyClients.extractRawSchemaHeader(Map.of(
                        IggyClients.SCHEMA_HEADER, HeaderValue.fromString("wrong-kind"))))
                .isInstanceOf(IggyTransportException.class)
                .hasMessageContaining("HeaderKind.Raw");
    }

    @Test
    void binaryMessageAndKeyPartitioningHandleShortLongAndEmptyKeysDeterministically() {
        Descriptor sample = compileSampleDescriptor("sample.events.v1", "OrderPlaced", "order_id");
        byte[] schemaBytes = IggySchemaHeaders.encode(IggySchemaHeaders.headerFor(sample));
        byte[] payload = new byte[] {0x0A, 0x03, 'a', 'b', 'c'};
        UUID id = UUID.randomUUID();

        Message wire = IggyClients.buildBinaryMessage(payload, schemaBytes, "acct/doc-1", id.toString());
        assertThat(wire.payload()).isEqualTo(payload);
        assertThat(wire.userHeaders().get(IggyClients.SCHEMA_HEADER).kind()).isEqualTo(HeaderKind.Raw);
        assertThat(IggyClients.extractOptionalRecordKey(wire.userHeaders())).isEqualTo("acct/doc-1");
        assertThat(wire.header().id().toString()).isEqualTo(id.toString());

        Partitioning balanced = IggyClients.partitioningForKey("");
        assertThat(balanced.kind()).isEqualTo(PartitioningKind.Balanced);

        Partitioning direct = IggyClients.partitioningForKey("acct/doc-1");
        assertThat(direct.kind()).isEqualTo(PartitioningKind.MessagesKey);
        assertThat(direct.value()).isEqualTo("acct/doc-1".getBytes(StandardCharsets.UTF_8));

        String over255 = "acct/" + "d".repeat(300);
        Partitioning hashed1 = IggyClients.partitioningForKey(over255);
        Partitioning hashed2 = IggyClients.partitioningForKey(over255);
        assertThat(hashed1.kind()).isEqualTo(PartitioningKind.MessagesKey);
        assertThat(hashed1.value()).hasSize(32).isEqualTo(hashed2.value());

        Message over255Wire = IggyClients.buildBinaryMessage(payload, schemaBytes, over255, null);
        assertThat(over255Wire.userHeaders()).doesNotContainKey(IggyClients.KEY_HEADER);
    }

    private static Descriptor compileSampleDescriptor(
            String protoPackage, String messageName, String fieldName) {
        String source = "syntax = \"proto3\";\n"
                + "package " + protoPackage + ";\n"
                + "message " + messageName + " { string " + fieldName + " = 1; }\n";
        try {
            CompiledProtos compiled = new ProtoSourceCompiler().compile(
                    ProtoSourceSet.builder().add("sample.proto", source, "test").build());
            return compiled.descriptorFor("sample.proto")
                    .orElseThrow()
                    .findMessageTypeByName(messageName);
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }
}
