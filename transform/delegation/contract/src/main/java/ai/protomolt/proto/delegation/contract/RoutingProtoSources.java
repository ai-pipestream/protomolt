package ai.protomolt.proto.delegation.contract;

import ai.protomolt.proto.delegation.v1.RoutingPolicy;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;

/**
 * Classpath protobuf source texts needed to register {@code routing.proto} in a
 * {@code SchemaRegistryStore} for config-lane gating of {@code ModelProfile},
 * {@code ModelProfileCatalog}, and {@code RoutingPolicy} documents.
 */
public final class RoutingProtoSources {

    /** Classpath resource path for house validation rules proto. */
    public static final String VALIDATE_PROTO_RESOURCE =
            "ai/protomolt/proto/validate/v1/validate.proto";

    /** Classpath resource path for portable Buf protovalidate rules proto. */
    public static final String BUF_VALIDATE_PROTO_RESOURCE =
            "buf/validate/validate.proto";

    /** Portable string rules imported by routing.proto, registered after Buf validation. */
    public static final String VALIDATION_RULES_PROTO_RESOURCE =
            "ai/protomolt/proto/delegation/v1/validation_rules.proto";

    /** Classpath resource path for delegation model profile and routing policy proto. */
    public static final String ROUTING_PROTO_RESOURCE =
            "ai/protomolt/proto/delegation/v1/routing.proto";

    private RoutingProtoSources() {
    }

    /** Returns the UTF-8 protobuf source text for one of the routing schema resources. */
    public static String readResource(String resourcePath) {
        try (InputStream stream =
                     RoutingPolicy.class.getClassLoader().getResourceAsStream(resourcePath)) {
            if (stream == null) {
                throw new IllegalStateException(
                        "Missing classpath proto resource: " + resourcePath);
            }
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException(
                    "Failed reading classpath proto resource: " + resourcePath, e);
        }
    }
}
