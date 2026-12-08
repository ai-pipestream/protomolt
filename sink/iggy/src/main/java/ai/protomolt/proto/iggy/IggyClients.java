package ai.protomolt.proto.iggy;

import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import org.apache.iggy.Iggy;
import org.apache.iggy.client.blocking.tcp.IggyTcpClient;
import org.apache.iggy.client.blocking.tcp.IggyTcpClientBuilder;
import org.apache.iggy.exception.IggyConflictException;
import org.apache.iggy.identifier.ConsumerId;
import org.apache.iggy.identifier.StreamId;
import org.apache.iggy.identifier.TopicId;
import org.apache.iggy.message.HeaderKey;
import org.apache.iggy.message.HeaderKind;
import org.apache.iggy.message.HeaderValue;
import org.apache.iggy.message.Message;
import org.apache.iggy.message.MessageHeader;
import org.apache.iggy.message.MessageId;
import org.apache.iggy.message.Partitioning;
import org.apache.iggy.message.PartitioningKind;
import org.apache.iggy.message.UuidMessageId;

/**
 * Package-private Apache Iggy TCP client dial, login, idempotent metadata readiness,
 * binary message construction, and secret-redacting error translation.
 */
final class IggyClients {

    static final HeaderKey SCHEMA_HEADER = HeaderKey.fromString(IggySchemaHeaders.SCHEMA_HEADER_KEY);
    static final HeaderKey KEY_HEADER = HeaderKey.fromString(IggySchemaHeaders.RECORD_KEY_HEADER_KEY);
    private static final int MAX_KEY_BYTES = 255;

    private IggyClients() {
    }

    static IggyTcpClient connectAndLogin(IggyEndpointConfig endpoint) {
        IggyTcpClientBuilder builder = Iggy.tcpClientBuilder()
                .blocking()
                .host(endpoint.host())
                .port(endpoint.port());
        if (endpoint.tls().enabled()) {
            builder.enableTls();
            if (endpoint.tls().caCertificatePath() != null) {
                builder.tlsCertificate(endpoint.tls().caCertificatePath().toFile());
            }
        }
        if (endpoint.auth() instanceof IggyAuth.UsernamePassword credentials) {
            builder.credentials(credentials.username(), credentials.password());
        }
        IggyTcpClient client = null;
        try {
            client = builder.build();
            client.connect();
            if (endpoint.auth() instanceof IggyAuth.UsernamePassword) {
                client.login();
            } else if (endpoint.auth() instanceof IggyAuth.PersonalAccessToken pat) {
                client.personalAccessTokens().loginWithPersonalAccessToken(pat.token());
            }
            return client;
        } catch (RuntimeException | Error failure) {
            if (client != null) {
                try {
                    client.close();
                } catch (RuntimeException suppressed) {
                    failure.addSuppressed(suppressed);
                }
            }
            if (failure instanceof Error err) {
                throw err;
            }
            throw wrapRedacted(
                    "Failed to connect or authenticate to Apache Iggy TCP endpoint "
                            + endpoint.host() + ":" + endpoint.port(),
                    endpoint.auth(),
                    failure);
        }
    }

    static void ensureStreamAndTopic(
            IggyTcpClient client, IggyEndpointConfig endpoint, IggyTopicSpec topicSpec) {
        StreamId streamId = StreamId.of(endpoint.stream());
        TopicId topicId = TopicId.of(topicSpec.topic());
        try {
            if (client.streams().getStream(streamId).isEmpty()) {
                if (!topicSpec.autoCreate()) {
                    throw new IggyTransportException(
                            "Apache Iggy stream '" + endpoint.stream() + "' does not exist");
                }
                try {
                    client.streams().createStream(endpoint.stream());
                } catch (IggyConflictException concurrent) {
                    // Created concurrently by another publisher or consumer.
                }
            }
            if (client.topics().getTopic(streamId, topicId).isEmpty()) {
                if (!topicSpec.autoCreate()) {
                    throw new IggyTransportException("Apache Iggy topic '" + topicSpec.topic()
                            + "' does not exist in stream '" + endpoint.stream() + "'");
                }
                try {
                    client.topics().createTopic(
                            streamId, topicSpec.topic(), topicSpec.defaultPartitions());
                } catch (IggyConflictException concurrent) {
                    // Created concurrently by another publisher or consumer.
                }
            }
        } catch (IggyTransportException alreadyTranslated) {
            throw alreadyTranslated;
        } catch (RuntimeException failure) {
            throw wrapRedacted(
                    "Failed to verify Apache Iggy stream '" + endpoint.stream()
                            + "' and topic '" + topicSpec.topic() + "'",
                    endpoint.auth(),
                    failure);
        }
    }

    static void ensureConsumerGroup(
            IggyTcpClient client,
            IggyEndpointConfig endpoint,
            IggyTopicSpec topicSpec,
            String consumerGroup) {
        StreamId streamId = StreamId.of(endpoint.stream());
        TopicId topicId = TopicId.of(topicSpec.topic());
        ConsumerId groupId = ConsumerId.of(consumerGroup);
        try {
            if (client.consumerGroups().getConsumerGroup(streamId, topicId, groupId).isEmpty()) {
                if (!topicSpec.autoCreate()) {
                    throw new IggyTransportException("Apache Iggy consumer group '"
                            + consumerGroup + "' does not exist on "
                            + endpoint.stream() + "/" + topicSpec.topic());
                }
                try {
                    client.consumerGroups().createConsumerGroup(streamId, topicId, consumerGroup);
                } catch (IggyConflictException concurrent) {
                    // Created concurrently by another group member.
                }
            }
        } catch (IggyTransportException alreadyTranslated) {
            throw alreadyTranslated;
        } catch (RuntimeException failure) {
            throw wrapRedacted(
                    "Failed to verify Apache Iggy consumer group '" + consumerGroup + "'",
                    endpoint.auth(),
                    failure);
        }
    }

    static Message buildBinaryMessage(
            byte[] payload, byte[] encodedSchemaHeader, String recordKey, String eventId) {
        Map<HeaderKey, HeaderValue> headers = new LinkedHashMap<>(2);
        headers.put(SCHEMA_HEADER, HeaderValue.fromRaw(encodedSchemaHeader));
        if (recordKey != null && !recordKey.isEmpty()) {
            byte[] keyBytes = recordKey.getBytes(StandardCharsets.UTF_8);
            if (keyBytes.length <= MAX_KEY_BYTES) {
                headers.put(KEY_HEADER, HeaderValue.fromString(recordKey));
            }
        }
        MessageId messageId = parseMessageId(eventId);
        MessageHeader placeholder = new MessageHeader(
                BigInteger.ZERO,
                messageId,
                BigInteger.ZERO,
                BigInteger.ZERO,
                BigInteger.ZERO,
                0L,
                (long) payload.length,
                BigInteger.ZERO);
        return new Message(placeholder, payload, Map.of()).withUserHeaders(headers);
    }

    static Partitioning partitioningForKey(String key) {
        if (key == null || key.isEmpty()) {
            return Partitioning.balanced();
        }
        byte[] utf8 = key.getBytes(StandardCharsets.UTF_8);
        if (utf8.length <= MAX_KEY_BYTES) {
            return new Partitioning(PartitioningKind.MessagesKey, utf8);
        }
        try {
            byte[] digest = MessageDigest.getInstance("SHA-256").digest(utf8);
            return new Partitioning(PartitioningKind.MessagesKey, digest);
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 digest unavailable", impossible);
        }
    }

    static byte[] extractRawSchemaHeader(Map<HeaderKey, HeaderValue> userHeaders) {
        if (userHeaders == null || userHeaders.isEmpty()) {
            throw new IggyTransportException(
                    "Missing " + IggySchemaHeaders.SCHEMA_HEADER_KEY + " user header");
        }
        HeaderValue value = userHeaders.get(SCHEMA_HEADER);
        if (value == null) {
            throw new IggyTransportException(
                    "Missing " + IggySchemaHeaders.SCHEMA_HEADER_KEY + " user header");
        }
        if (value.kind() != HeaderKind.Raw) {
            throw new IggyTransportException("Expected HeaderKind.Raw for "
                    + IggySchemaHeaders.SCHEMA_HEADER_KEY + " user header, got " + value.kind());
        }
        return value.asRaw();
    }

    static String extractOptionalRecordKey(Map<HeaderKey, HeaderValue> userHeaders) {
        if (userHeaders == null || userHeaders.isEmpty()) {
            return null;
        }
        HeaderValue value = userHeaders.get(KEY_HEADER);
        if (value == null) {
            return null;
        }
        if (value.kind() == HeaderKind.String) {
            return value.asString();
        }
        if (value.kind() == HeaderKind.Raw) {
            return new String(value.asRaw(), StandardCharsets.UTF_8);
        }
        return null;
    }

    static IggyTransportException wrapRedacted(
            String prefix, IggyAuth auth, Throwable failure) {
        String detail = redact(failure.getMessage(), auth);
        String combined = detail == null || detail.isBlank() ? prefix : prefix + ": " + detail;
        if (containsSecret(failure.getMessage(), auth)) {
            // Avoid attaching a cause whose own getMessage() carries secret material.
            return new IggyTransportException(combined);
        }
        return new IggyTransportException(combined, failure);
    }

    static String redact(String message, IggyAuth auth) {
        if (message == null || auth == null) {
            return message;
        }
        String secret = secretOf(auth);
        if (secret == null || secret.isEmpty()) {
            return message;
        }
        return message.replace(secret, "<redacted>");
    }

    private static boolean containsSecret(String message, IggyAuth auth) {
        if (message == null || auth == null) {
            return false;
        }
        String secret = secretOf(auth);
        return secret != null && !secret.isEmpty() && message.contains(secret);
    }

    private static String secretOf(IggyAuth auth) {
        if (auth instanceof IggyAuth.UsernamePassword up) {
            return up.password();
        }
        if (auth instanceof IggyAuth.PersonalAccessToken pat) {
            return pat.token();
        }
        return null;
    }

    private static MessageId parseMessageId(String eventId) {
        if (eventId == null || eventId.length() != 36) {
            return MessageId.serverGenerated();
        }
        try {
            return new UuidMessageId(UUID.fromString(eventId));
        } catch (IllegalArgumentException nonUuid) {
            return MessageId.serverGenerated();
        }
    }
}
