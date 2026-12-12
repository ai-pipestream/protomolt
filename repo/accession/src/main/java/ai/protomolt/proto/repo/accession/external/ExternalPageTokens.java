package ai.protomolt.proto.repo.accession.external;

import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.CatalogPageToken;
import ai.protomolt.proto.repo.v2.DocumentFilter;
import ai.protomolt.proto.repo.v2.DocumentServiceGrpc;
import ai.protomolt.proto.repo.v2.DocumentSort;
import ai.protomolt.proto.repo.v2.DocumentSummary;
import ai.protomolt.proto.repo.v2.ListDocumentsRequest;
import ai.protomolt.proto.repo.v2.ListDocumentsResponse;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Status;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import javax.crypto.Cipher;
import javax.crypto.SecretKey;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;

/**
 * Bounded page-size normalization, per-request row-examination budgets, and
 * scope-authenticated encrypted continuation cursors for external-system binding
 * and active-link listings over {@code DocumentService}.
 *
 * <p>External publication ledger document IDs encode {@code logicalSourceKey(sourceAddress)},
 * and a bounded sparse or empty-result scan can stop at an inactive or unreadable ledger row.
 * External continuation tokens therefore encrypt and authenticate the inner catalog cursor
 * with AES-256-GCM, padded to fixed 256-byte blocks and bound via AAD to
 * {@code (accountId, graphId, graphAddressId)}, so callers cannot recover unreturned source
 * coordinates or forge cross-scope continuations.
 */
final class ExternalPageTokens {

    /** Default page size when {@code page_size} is omitted ({@code 0}). */
    static final int DEFAULT_PAGE_SIZE = 50;

    /** Maximum permitted page size on external binding and active-link listings. */
    static final int MAX_PAGE_SIZE = 200;

    /** Minimum candidate rows examined per request before returning a partial page. */
    static final int MIN_SCAN_BUDGET = 64;

    /** Required AES-256 key size in bytes for sealing external pagination cursors. */
    static final int CURSOR_KEY_BYTES = 32;

    /** Status description returned when a well-formed cursor carries an unrecognized key ID. */
    static final String EXPIRED_OR_ROTATED_TOKEN_MESSAGE =
            "Expired or rotated page token; restart listing from an empty page_token";

    private static final int MAX_LIST_BATCH_SIZE = MAX_PAGE_SIZE + 1;
    private static final int CATALOG_TOKEN_VERSION = 2;
    private static final byte SEALED_CURSOR_VERSION = 1;
    private static final int KEY_ID_BYTES = 4;
    private static final int GCM_NONCE_BYTES = 12;
    private static final int GCM_TAG_BITS = 128;
    private static final int GCM_TAG_BYTES = GCM_TAG_BITS / Byte.SIZE;
    static final int CURSOR_PADDING_BLOCK_BYTES = 256;
    private static final int MAX_CATALOG_TOKEN_PLAINTEXT_BYTES = 4096;
    private static final int MAX_PAGE_TOKEN_LENGTH = 8192;
    private static final byte[] CURSOR_AAD_DOMAIN =
            "protomolt-external-page-cursor-v1".getBytes(StandardCharsets.UTF_8);
    private static final byte[] KEY_ID_DOMAIN =
            "protomolt-external-page-cursor-kid-v1".getBytes(StandardCharsets.UTF_8);

    private static final SecureRandom SECURE_RANDOM = new SecureRandom();

    record Scope(String accountId, String graphId, String graphAddressId) {
        Scope {
            Objects.requireNonNull(accountId, "accountId");
            Objects.requireNonNull(graphId, "graphId");
            Objects.requireNonNull(graphAddressId, "graphAddressId");
        }
    }

    record PageRequest(int pageSize, String pageToken, int maxExaminedRows) {
        PageRequest {
            pageSize = normalizePageSize(pageSize);
            pageToken = pageToken == null ? "" : pageToken;
            if (maxExaminedRows <= 0) {
                throw new IllegalArgumentException("maxExaminedRows must be > 0");
            }
        }

        static PageRequest of(int requestedPageSize, String requestedPageToken) {
            int normalized = normalizePageSize(requestedPageSize);
            return new PageRequest(normalized, requestedPageToken, defaultScanBudget(normalized));
        }
    }

    record Page<T>(List<T> items, String nextPageToken) {
        Page {
            items = List.copyOf(Objects.requireNonNull(items, "items"));
            nextPageToken = Objects.requireNonNull(nextPageToken, "nextPageToken");
        }
    }

    private ExternalPageTokens() {
    }

    static int defaultScanBudget(int normalizedPageSize) {
        return Math.max(MIN_SCAN_BUDGET, normalizedPageSize);
    }

    static SecretKey generateCursorKey() {
        byte[] keyBytes = new byte[CURSOR_KEY_BYTES];
        SECURE_RANDOM.nextBytes(keyBytes);
        try {
            return new SecretKeySpec(keyBytes, "AES");
        } finally {
            Arrays.fill(keyBytes, (byte) 0);
        }
    }

    static SecretKey requireAes256Key(SecretKey cursorKey) {
        Objects.requireNonNull(cursorKey, "cursorKey");
        byte[] encoded = cursorKey.getEncoded();
        if (encoded == null || encoded.length != CURSOR_KEY_BYTES) {
            if (encoded != null) {
                Arrays.fill(encoded, (byte) 0);
            }
            throw new IllegalArgumentException(
                    "cursorKey must encode " + CURSOR_KEY_BYTES + " AES-256 bytes");
        }
        try {
            return new SecretKeySpec(encoded, "AES");
        } finally {
            Arrays.fill(encoded, (byte) 0);
        }
    }

    private static byte[] deriveKeyId(SecretKey cursorKey) {
        byte[] encoded = cursorKey.getEncoded();
        if (encoded == null || encoded.length != CURSOR_KEY_BYTES) {
            if (encoded != null) {
                Arrays.fill(encoded, (byte) 0);
            }
            throw new IllegalArgumentException(
                    "cursorKey must encode " + CURSOR_KEY_BYTES + " AES-256 bytes");
        }
        try {
            MessageDigest digest = sha256();
            digest.update(KEY_ID_DOMAIN);
            digest.update(encoded);
            return Arrays.copyOf(digest.digest(), KEY_ID_BYTES);
        } finally {
            Arrays.fill(encoded, (byte) 0);
        }
    }

    static <T> Page<T> scanPage(
            DocumentServiceGrpc.DocumentServiceBlockingStub documents,
            Scope scope,
            int requestedPageSize,
            String requestedPageToken,
            SecretKey cursorKey,
            Function<NodeAddress, Optional<T>> itemLoader) {
        return scanPage(
                documents,
                scope,
                PageRequest.of(requestedPageSize, requestedPageToken),
                cursorKey,
                itemLoader);
    }

    static <T> Page<T> scanPage(
            DocumentServiceGrpc.DocumentServiceBlockingStub documents,
            Scope scope,
            PageRequest request,
            SecretKey cursorKey,
            Function<NodeAddress, Optional<T>> itemLoader) {
        Objects.requireNonNull(documents, "documents");
        Objects.requireNonNull(scope, "scope");
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(cursorKey, "cursorKey");
        Objects.requireNonNull(itemLoader, "itemLoader");
        int pageSize = request.pageSize();
        int maxExaminedRows = request.maxExaminedRows();
        String catalogCursor = decodeCatalogCursor(request.pageToken(), scope, cursorKey);
        List<T> items = new ArrayList<>(pageSize);
        int examinedRows = 0;
        do {
            int remainingBudget = maxExaminedRows - examinedRows;
            int batchSize = Math.min(MAX_LIST_BATCH_SIZE, remainingBudget + 1);
            ListDocumentsResponse page = documents.listDocuments(
                    ListDocumentsRequest.newBuilder()
                            .setAccountId(scope.accountId())
                            .setGraphId(scope.graphId())
                            .setGraphAddressId(scope.graphAddressId())
                            .setPageSize(batchSize)
                            .setPageToken(catalogCursor)
                            .build());
            List<DocumentSummary> docs = page.getDocumentsList();
            if (docs.isEmpty()) {
                if (!page.getNextPageToken().isEmpty()) {
                    throw Status.INTERNAL
                            .withDescription("Document listing returned an empty page with a continuation token")
                            .asRuntimeException();
                }
                return new Page<>(items, "");
            }
            for (int i = 0; i < docs.size(); i++) {
                NodeAddress candidateAddress = docs.get(i).getAddress();
                examinedRows++;
                itemLoader.apply(candidateAddress).ifPresent(items::add);
                if (items.size() == pageSize || examinedRows == maxExaminedRows) {
                    boolean moreRowsRemain =
                            (i + 1 < docs.size()) || !page.getNextPageToken().isEmpty();
                    String nextToken = moreRowsRemain
                            ? encodeCursor(scope, candidateAddress, cursorKey)
                            : "";
                    return new Page<>(items, nextToken);
                }
            }
            catalogCursor = page.getNextPageToken();
        } while (!catalogCursor.isEmpty());
        return new Page<>(items, "");
    }

    static <T> List<T> scanAll(
            DocumentServiceGrpc.DocumentServiceBlockingStub documents,
            Scope scope,
            SecretKey cursorKey,
            Function<NodeAddress, Optional<T>> itemLoader) {
        List<T> all = new ArrayList<>();
        String pageToken = "";
        do {
            Page<T> page = scanPage(
                    documents, scope, MAX_PAGE_SIZE, pageToken, cursorKey, itemLoader);
            all.addAll(page.items());
            pageToken = page.nextPageToken();
        } while (!pageToken.isEmpty());
        return List.copyOf(all);
    }

    static int normalizePageSize(int requestedPageSize) {
        if (requestedPageSize == 0) {
            return DEFAULT_PAGE_SIZE;
        }
        if (requestedPageSize < 0 || requestedPageSize > MAX_PAGE_SIZE) {
            throw Status.INVALID_ARGUMENT
                    .withDescription("page_size must be between 0 and " + MAX_PAGE_SIZE)
                    .asRuntimeException();
        }
        return requestedPageSize;
    }

    static String encodeCursor(Scope scope, NodeAddress after, SecretKey cursorKey) {
        Objects.requireNonNull(scope, "scope");
        Objects.requireNonNull(after, "after");
        Objects.requireNonNull(cursorKey, "cursorKey");
        byte[] keyId = deriveKeyId(cursorKey);
        CatalogPageToken token = CatalogPageToken.newBuilder()
                .setVersion(CATALOG_TOKEN_VERSION)
                .setAccountId(scope.accountId())
                .setGraphId(scope.graphId())
                .setGraphAddressId(scope.graphAddressId())
                .setIncludeTombstoned(false)
                .setAfter(after)
                .setFilter(DocumentFilter.getDefaultInstance())
                .setSort(DocumentSort.getDefaultInstance())
                .build();
        byte[] rawCatalogBytes = token.toByteArray();
        if (rawCatalogBytes.length == 0
                || rawCatalogBytes.length > MAX_CATALOG_TOKEN_PLAINTEXT_BYTES) {
            throw Status.INTERNAL
                    .withDescription("Encoded catalog cursor outside permitted byte range")
                    .asRuntimeException();
        }
        int unpaddedLen = 2 + rawCatalogBytes.length;
        int paddedLen = ((unpaddedLen + CURSOR_PADDING_BLOCK_BYTES - 1)
                / CURSOR_PADDING_BLOCK_BYTES) * CURSOR_PADDING_BLOCK_BYTES;
        byte[] padded = new byte[paddedLen];
        padded[0] = (byte) (rawCatalogBytes.length >>> 8);
        padded[1] = (byte) rawCatalogBytes.length;
        System.arraycopy(rawCatalogBytes, 0, padded, 2, rawCatalogBytes.length);

        byte[] nonce = new byte[GCM_NONCE_BYTES];
        SECURE_RANDOM.nextBytes(nonce);
        byte[] ciphertext;
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.ENCRYPT_MODE, cursorKey, new GCMParameterSpec(GCM_TAG_BITS, nonce));
            cipher.updateAAD(cursorAad(scope, keyId));
            ciphertext = cipher.doFinal(padded);
        } catch (GeneralSecurityException cryptoFailure) {
            throw Status.INTERNAL
                    .withDescription("Failed sealing pagination cursor")
                    .withCause(cryptoFailure)
                    .asRuntimeException();
        }
        int headerBytes = 1 + KEY_ID_BYTES + GCM_NONCE_BYTES;
        byte[] envelope = new byte[headerBytes + ciphertext.length];
        envelope[0] = SEALED_CURSOR_VERSION;
        System.arraycopy(keyId, 0, envelope, 1, KEY_ID_BYTES);
        System.arraycopy(nonce, 0, envelope, 1 + KEY_ID_BYTES, GCM_NONCE_BYTES);
        System.arraycopy(ciphertext, 0, envelope, headerBytes, ciphertext.length);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(envelope);
    }

    static String decodeCatalogCursor(
            String pageToken, Scope expectedScope, SecretKey cursorKey) {
        Objects.requireNonNull(expectedScope, "expectedScope");
        Objects.requireNonNull(cursorKey, "cursorKey");
        byte[] expectedKeyId = deriveKeyId(cursorKey);
        if (pageToken == null || pageToken.isEmpty()) {
            return "";
        }
        if (pageToken.length() > MAX_PAGE_TOKEN_LENGTH || pageToken.indexOf('=') >= 0) {
            throw invalidPageToken(null);
        }
        byte[] envelope;
        try {
            envelope = Base64.getUrlDecoder().decode(pageToken);
        } catch (IllegalArgumentException malformedBase64) {
            throw invalidPageToken(malformedBase64);
        }
        int headerBytes = 1 + KEY_ID_BYTES + GCM_NONCE_BYTES;
        int minEnvelopeBytes = headerBytes + CURSOR_PADDING_BLOCK_BYTES + GCM_TAG_BYTES;
        if (envelope.length < minEnvelopeBytes || envelope[0] != SEALED_CURSOR_VERSION) {
            throw invalidPageToken(null);
        }
        int ciphertextLen = envelope.length - headerBytes;
        if ((ciphertextLen - GCM_TAG_BYTES) % CURSOR_PADDING_BLOCK_BYTES != 0) {
            throw invalidPageToken(null);
        }
        byte[] tokenKeyId = Arrays.copyOfRange(envelope, 1, 1 + KEY_ID_BYTES);
        if (!MessageDigest.isEqual(tokenKeyId, expectedKeyId)) {
            throw Status.INVALID_ARGUMENT
                    .withDescription(EXPIRED_OR_ROTATED_TOKEN_MESSAGE)
                    .asRuntimeException();
        }
        byte[] padded;
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            GCMParameterSpec gcmSpec =
                    new GCMParameterSpec(GCM_TAG_BITS, envelope, 1 + KEY_ID_BYTES, GCM_NONCE_BYTES);
            cipher.init(Cipher.DECRYPT_MODE, cursorKey, gcmSpec);
            cipher.updateAAD(cursorAad(expectedScope, expectedKeyId));
            padded = cipher.doFinal(envelope, headerBytes, ciphertextLen);
        } catch (GeneralSecurityException authOrDecryptFailure) {
            throw invalidPageToken(authOrDecryptFailure);
        }
        int rawLen = ((padded[0] & 0xFF) << 8) | (padded[1] & 0xFF);
        if (rawLen <= 0
                || rawLen > MAX_CATALOG_TOKEN_PLAINTEXT_BYTES
                || 2 + rawLen > padded.length) {
            throw invalidPageToken(null);
        }
        for (int i = 2 + rawLen; i < padded.length; i++) {
            if (padded[i] != 0) {
                throw invalidPageToken(null);
            }
        }
        byte[] rawCatalogBytes = Arrays.copyOfRange(padded, 2, 2 + rawLen);
        validateCatalogTokenBytes(rawCatalogBytes, expectedScope);
        return Base64.getUrlEncoder().withoutPadding().encodeToString(rawCatalogBytes);
    }

    private static void validateCatalogTokenBytes(byte[] rawCatalogBytes, Scope expectedScope) {
        try {
            CatalogPageToken token = CatalogPageToken.parseFrom(rawCatalogBytes);
            if (token.getVersion() != CATALOG_TOKEN_VERSION
                    || !token.getUnknownFields().asMap().isEmpty()
                    || !token.hasAfter()
                    || !token.getAccountId().equals(expectedScope.accountId())
                    || !token.getGraphId().equals(expectedScope.graphId())
                    || !token.getGraphAddressId().equals(expectedScope.graphAddressId())
                    || token.getIncludeTombstoned()
                    || !token.getFilter().equals(DocumentFilter.getDefaultInstance())
                    || !token.getSort().equals(DocumentSort.getDefaultInstance())
                    || token.hasAfterCommittedAt()
                    || token.hasAfterTitle()) {
                throw invalidPageToken(null);
            }
            NodeAddress after = token.getAfter();
            if (!after.getAccountId().equals(expectedScope.accountId())
                    || !after.getGraphId().equals(expectedScope.graphId())
                    || !after.getGraphAddressId().equals(expectedScope.graphAddressId())
                    || after.getDocId().isBlank()) {
                throw invalidPageToken(null);
            }
        } catch (InvalidProtocolBufferException malformed) {
            throw invalidPageToken(malformed);
        }
    }

    private static byte[] cursorAad(Scope scope, byte[] keyId) {
        MessageDigest digest = sha256();
        digest.update(CURSOR_AAD_DOMAIN);
        digest.update(keyId);
        updateLengthPrefixed(digest, scope.accountId());
        updateLengthPrefixed(digest, scope.graphId());
        updateLengthPrefixed(digest, scope.graphAddressId());
        return digest.digest();
    }

    private static void updateLengthPrefixed(MessageDigest digest, String value) {
        byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
        digest.update((byte) (utf8.length >>> 24));
        digest.update((byte) (utf8.length >>> 16));
        digest.update((byte) (utf8.length >>> 8));
        digest.update((byte) utf8.length);
        digest.update(utf8);
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 unavailable", impossible);
        }
    }

    private static RuntimeException invalidPageToken(Throwable cause) {
        Status status = Status.INVALID_ARGUMENT.withDescription("Invalid page token");
        return (cause == null ? status : status.withCause(cause)).asRuntimeException();
    }
}
