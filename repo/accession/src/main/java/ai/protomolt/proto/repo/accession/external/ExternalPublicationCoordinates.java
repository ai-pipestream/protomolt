package ai.protomolt.proto.repo.accession.external;

import ai.protomolt.proto.formats.Formats;
import ai.protomolt.proto.repo.v1.NodeAddress;
import io.grpc.Status;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;
import java.util.Objects;

/**
 * Deterministic repository coordinates, collision-free binary source keys,
 * circular-publication graph predicates, and non-regex display URL / label
 * sanitizers for external-system bindings and publication ledgers.
 */
public final class ExternalPublicationCoordinates {

    /** Graph prefix reserved for account-scoped versioned {@code ExternalSystemBinding} documents. */
    public static final String BINDINGS_GRAPH_PREFIX = "external-bindings:";

    /** Graph address coordinate used inside {@code external-bindings:<account_id>}. */
    public static final String BINDINGS_GRAPH_ADDRESS_ID = "bindings";

    /** Graph prefix reserved for account-scoped {@code ExternalPublicationLedger} documents. */
    public static final String PUBLICATIONS_GRAPH_PREFIX = "external-publications:";

    /** Default intake datasource ID used when persisting binding documents without a step owner. */
    public static final String DEFAULT_BINDINGS_DATASOURCE_ID = "ds-external-bindings";

    /** Default intake datasource ID used when persisting publication ledgers without a step owner. */
    public static final String DEFAULT_PUBLICATIONS_DATASOURCE_ID = "ds-external-publications";

    /** Config-lane document prefix under {@code ConfigDocumentStore} (strictly {@code [A-Za-z0-9._-]}). */
    public static final String CONFIG_DOCUMENT_PREFIX = "external-binding.";

    /** Version tag byte prefixing {@link #logicalSourceKey(NodeAddress)}. */
    public static final byte LOGICAL_SOURCE_KEY_VERSION = 1;

    private static final String LEDGER_DOC_ID_PREFIX = "k1.";
    private static final int MAX_LEDGER_DOC_ID_LENGTH = 1024;
    private static final int MAX_BINDING_ID_LENGTH = 128;
    private static final int MAX_CALLER_KEY_LENGTH = 200;

    private ExternalPublicationCoordinates() {
    }

    /**
     * Returns {@code true} if {@code graphId} belongs to the internal external-binding
     * or external-publication ledger namespaces. Publication consumers use this predicate
     * so internal ledger/binding writes never trigger downstream external publication.
     *
     * @param graphId the graph identifier to inspect
     * @return {@code true} when {@code graphId} is an internal external graph
     */
    public static boolean isInternalExternalGraph(String graphId) {
        return graphId != null
                && (graphId.startsWith(BINDINGS_GRAPH_PREFIX)
                        || graphId.startsWith(PUBLICATIONS_GRAPH_PREFIX));
    }

    /**
     * Returns {@code true} if {@code address} targets an internal external-binding
     * or external-publication ledger graph.
     *
     * @param address the repository node address to inspect
     * @return {@code true} when {@code address} lives in an internal external graph
     */
    public static boolean isInternalExternalAddress(NodeAddress address) {
        return address != null && isInternalExternalGraph(address.getGraphId());
    }

    /**
     * Builds the canonical repository address for a versioned {@code ExternalSystemBinding}.
     *
     * @param accountId owning tenant account identifier
     * @param bindingId path-safe binding identifier
     * @return the canonical {@link NodeAddress} in {@code external-bindings:<accountId>}
     */
    public static NodeAddress bindingAddress(String accountId, String bindingId) {
        requireNonBlankCoordinate(accountId, "accountId");
        requireBindingId(bindingId);
        return NodeAddress.newBuilder()
                .setAccountId(accountId)
                .setGraphId(BINDINGS_GRAPH_PREFIX + accountId)
                .setGraphAddressId(BINDINGS_GRAPH_ADDRESS_ID)
                .setDocId(bindingId)
                .build();
    }

    /**
     * Builds the deterministic, collision-free config-lane document name for an
     * account-scoped binding using only {@code [A-Za-z0-9._-]} characters compatible
     * with {@code ConfigDocumentStore}.
     *
     * @param accountId owning tenant account identifier
     * @param bindingId path-safe binding identifier
     * @return the config document name in {@code ConfigDocumentStore}
     */
    public static String configDocumentName(String accountId, String bindingId) {
        requireNonBlankCoordinate(accountId, "accountId");
        requireBindingId(bindingId);
        byte[] accountBytes = accountId.getBytes(StandardCharsets.UTF_8);
        byte[] bindingBytes = bindingId.getBytes(StandardCharsets.UTF_8);
        ByteBuffer buffer = ByteBuffer.allocate(
                (2 * Integer.BYTES) + accountBytes.length + bindingBytes.length);
        putSegment(buffer, accountBytes);
        putSegment(buffer, bindingBytes);
        return CONFIG_DOCUMENT_PREFIX
                + Base64.getUrlEncoder().withoutPadding().encodeToString(buffer.array());
    }

    /**
     * The config-lane document name for one binding revision: {@link #configDocumentName}
     * followed by {@code .r<revision>}. Base64url never emits {@code .}, so the suffix cannot
     * collide with another binding's name.
     *
     * @param accountId owning tenant account identifier
     * @param bindingId path-safe binding identifier
     * @param bindingRevision positive binding revision
     * @return the per-revision config document name in {@code ConfigDocumentStore}
     */
    public static String configRevisionDocumentName(
            String accountId, String bindingId, long bindingRevision) {
        if (bindingRevision <= 0L) {
            throw new IllegalArgumentException("bindingRevision must be > 0");
        }
        return configDocumentName(accountId, bindingId) + ".r" + bindingRevision;
    }

    /**
     * Encodes all four {@link NodeAddress} coordinates into a versioned, length-delimited
     * binary tuple {@code [version=1][account_len][account][graph_len][graph][node_len][node][doc_len][doc]}.
     *
     * <p>This encoding is injective for arbitrary UTF-8 strings, Unicode characters,
     * colons, slashes, and separators without delimiter ambiguity or hash truncation.
     *
     * @param sourceAddress the source repository address
     * @return the canonical binary key bytes
     */
    public static byte[] logicalSourceKey(NodeAddress sourceAddress) {
        Objects.requireNonNull(sourceAddress, "sourceAddress");
        byte[] account = sourceAddress.getAccountId().getBytes(StandardCharsets.UTF_8);
        byte[] graph = sourceAddress.getGraphId().getBytes(StandardCharsets.UTF_8);
        byte[] graphAddress = sourceAddress.getGraphAddressId().getBytes(StandardCharsets.UTF_8);
        byte[] doc = sourceAddress.getDocId().getBytes(StandardCharsets.UTF_8);
        int totalLength = 1 + (4 * Integer.BYTES)
                + account.length + graph.length + graphAddress.length + doc.length;
        ByteBuffer buffer = ByteBuffer.allocate(totalLength);
        buffer.put(LOGICAL_SOURCE_KEY_VERSION);
        putSegment(buffer, account);
        putSegment(buffer, graph);
        putSegment(buffer, graphAddress);
        putSegment(buffer, doc);
        return buffer.array();
    }

    /**
     * Decodes a binary key produced by {@link #logicalSourceKey(NodeAddress)} back into
     * its exact {@link NodeAddress}, rejecting unknown versions, negative/truncated lengths,
     * or trailing bytes.
     *
     * @param key the binary source key bytes
     * @return the reconstructed {@link NodeAddress}
     */
    public static NodeAddress decodeLogicalSourceKey(byte[] key) {
        Objects.requireNonNull(key, "key");
        if (key.length < 1 + (4 * Integer.BYTES)) {
            throw new IllegalArgumentException("logicalSourceKey is too short");
        }
        ByteBuffer buffer = ByteBuffer.wrap(key);
        byte version = buffer.get();
        if (version != LOGICAL_SOURCE_KEY_VERSION) {
            throw new IllegalArgumentException(
                    "Unsupported logicalSourceKey version: " + version);
        }
        String accountId = readSegment(buffer);
        String graphId = readSegment(buffer);
        String graphAddressId = readSegment(buffer);
        String docId = readSegment(buffer);
        if (buffer.hasRemaining()) {
            throw new IllegalArgumentException("logicalSourceKey carries trailing bytes");
        }
        return NodeAddress.newBuilder()
                .setAccountId(accountId)
                .setGraphId(graphId)
                .setGraphAddressId(graphAddressId)
                .setDocId(docId)
                .build();
    }

    /**
     * Computes the collision-free document identifier for an external publication ledger
     * from the bijective Base64url encoding of {@link #logicalSourceKey(NodeAddress)}.
     *
     * @param sourceAddress the non-internal source document address
     * @return the injective ledger {@code doc_id}
     */
    public static String ledgerDocId(NodeAddress sourceAddress) {
        requireSourceAddress(sourceAddress);
        String encoded = LEDGER_DOC_ID_PREFIX
                + Base64.getUrlEncoder()
                        .withoutPadding()
                        .encodeToString(logicalSourceKey(sourceAddress));
        if (encoded.length() > MAX_LEDGER_DOC_ID_LENGTH) {
            throw new IllegalArgumentException(
                    "Encoded source address exceeds ledger doc_id ceiling of "
                            + MAX_LEDGER_DOC_ID_LENGTH + " characters");
        }
        return encoded;
    }

    /**
     * Builds the canonical repository address for an {@code ExternalPublicationLedger}
     * scoped to {@code (accountId, bindingId, sourceAddress)}.
     *
     * @param accountId owning tenant account identifier
     * @param bindingId path-safe binding identifier
     * @param sourceAddress canonical source document address within {@code accountId}
     * @return the ledger {@link NodeAddress} in {@code external-publications:<accountId>}
     */
    public static NodeAddress ledgerAddress(
            String accountId, String bindingId, NodeAddress sourceAddress) {
        requireNonBlankCoordinate(accountId, "accountId");
        requireBindingId(bindingId);
        requireSourceAddress(sourceAddress);
        if (!accountId.equals(sourceAddress.getAccountId())) {
            throw new IllegalArgumentException(
                    "sourceAddress.account_id does not match accountId");
        }
        return NodeAddress.newBuilder()
                .setAccountId(accountId)
                .setGraphId(PUBLICATIONS_GRAPH_PREFIX + accountId)
                .setGraphAddressId(bindingId)
                .setDocId(ledgerDocId(sourceAddress))
                .build();
    }

    /**
     * Validates that {@code sourceAddress} has four non-blank coordinates without NUL
     * bytes and does not target an internal external-binding or ledger graph.
     *
     * @param sourceAddress the source document address to validate
     */
    public static void requireSourceAddress(NodeAddress sourceAddress) {
        Objects.requireNonNull(sourceAddress, "sourceAddress");
        requireNonBlankCoordinate(sourceAddress.getAccountId(), "sourceAddress.account_id");
        requireNonBlankCoordinate(sourceAddress.getGraphId(), "sourceAddress.graph_id");
        requireNonBlankCoordinate(
                sourceAddress.getGraphAddressId(), "sourceAddress.graph_address_id");
        requireNonBlankCoordinate(sourceAddress.getDocId(), "sourceAddress.doc_id");
        if (isInternalExternalAddress(sourceAddress)) {
            throw new IllegalArgumentException(
                    "Internal external-binding and external-publication graphs cannot be published as source documents");
        }
    }

    /**
     * Validates that {@code bindingId} is a non-empty path-safe identifier up to 128 chars.
     *
     * @param bindingId the binding identifier to validate
     */
    public static void requireBindingId(String bindingId) {
        if (bindingId == null
                || bindingId.isEmpty()
                || bindingId.length() > MAX_BINDING_ID_LENGTH
                || !Formats.isPathSafeName(bindingId)) {
            throw new IllegalArgumentException(
                    "bindingId must be a path-safe identifier of 1..128 characters");
        }
    }

    /**
     * Validates an optional non-authoritative {@code display_url} using deterministic
     * character scans (zero regex), rejecting non-http(s) schemes, whitespace/control
     * characters, embedded {@code @} userinfo credentials, and secret/bearer query keys.
     *
     * @param rawUrl the candidate display URL
     */
    public static void validateDisplayUrl(String rawUrl) {
        ExternalTextSanitizers.validateDisplayUrl(rawUrl);
    }

    /**
     * Validates operator labels and non-secret binding text fields so secret keys,
     * bearer tokens, and credentialed URLs are never persisted in binding snapshots.
     *
     * @param labels map of label keys to label values
     */
    public static void validateNonSecretLabels(Map<String, String> labels) {
        ExternalTextSanitizers.validateNonSecretLabels(labels);
    }

    /**
     * Rejects strings that carry NUL characters, bearer/basic auth prefixes, or
     * credentialed URLs ({@code ://} with {@code @} or forbidden query keys).
     *
     * @param text text value to inspect
     * @param fieldName logical field name for error reporting
     * @param maxLength maximum allowed UTF-16 length
     */
    public static void requireNonSecretText(String text, String fieldName, int maxLength) {
        ExternalTextSanitizers.requireNonSecretText(text, fieldName, maxLength);
    }

    /**
     * Validates a key the caller supplies, such as an operation ID or a purge ID. Such a key is
     * stored on the ledger, readable by anyone who may read the source, so beyond being
     * non-blank it must not read as a credential.
     *
     * @return {@code value}
     * @throws io.grpc.StatusRuntimeException INVALID_ARGUMENT when the key is blank, longer than
     *         200 characters, or reads as a credential
     */
    static String requireCallerKey(String value, String fieldName) {
        try {
            requireNonBlankCoordinate(value, fieldName);
            requireNonSecretText(value, fieldName, MAX_CALLER_KEY_LENGTH);
        } catch (IllegalArgumentException invalid) {
            throw Status.INVALID_ARGUMENT
                    .withDescription(invalid.getMessage())
                    .asRuntimeException();
        }
        return value;
    }

    static void requireNonBlankCoordinate(String value, String fieldName) {
        if (value == null || value.isEmpty() || value.indexOf('\0') >= 0) {
            throw new IllegalArgumentException(fieldName + " must be non-blank and free of NUL");
        }
        boolean hasNonWhitespace = false;
        for (int i = 0; i < value.length(); i++) {
            if (!Character.isWhitespace(value.charAt(i))) {
                hasNonWhitespace = true;
                break;
            }
        }
        if (!hasNonWhitespace) {
            throw new IllegalArgumentException(fieldName + " must not be blank");
        }
    }

    static boolean containsCredentialMaterial(String text) {
        return ExternalTextSanitizers.containsCredentialMaterial(text);
    }

    private static void putSegment(ByteBuffer buffer, byte[] utf8) {
        buffer.putInt(utf8.length);
        buffer.put(utf8);
    }

    private static String readSegment(ByteBuffer buffer) {
        if (buffer.remaining() < Integer.BYTES) {
            throw new IllegalArgumentException("Truncated segment length in logicalSourceKey");
        }
        int length = buffer.getInt();
        if (length < 0 || length > buffer.remaining()) {
            throw new IllegalArgumentException("Invalid segment length in logicalSourceKey: " + length);
        }
        byte[] utf8 = new byte[length];
        buffer.get(utf8);
        return new String(utf8, StandardCharsets.UTF_8);
    }
}
