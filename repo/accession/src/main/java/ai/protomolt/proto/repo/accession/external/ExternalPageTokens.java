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
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;

/**
 * Bounded page-size normalization and scope-bound binary continuation tokens for
 * external-system binding and active-link listings over {@code DocumentService}.
 */
final class ExternalPageTokens {

    /** Default page size when {@code page_size} is omitted ({@code 0}). */
    static final int DEFAULT_PAGE_SIZE = 50;

    /** Maximum permitted page size on external binding and active-link listings. */
    static final int MAX_PAGE_SIZE = 200;

    private static final int CATALOG_TOKEN_VERSION = 2;
    // The binary cursor repeats the UTF-8 account in the listing scope and address,
    // and can carry a 1024-byte ledger doc ID before Base64 expansion.
    private static final int MAX_PAGE_TOKEN_LENGTH = 8192;
    private static final int MIN_BATCH_SIZE = 16;
    private static final int MAX_BATCH_SIZE = 100;

    record Page<T>(List<T> items, String nextPageToken) {
        Page {
            items = List.copyOf(Objects.requireNonNull(items, "items"));
            nextPageToken = Objects.requireNonNull(nextPageToken, "nextPageToken");
        }
    }

    private ExternalPageTokens() {
    }

    static <T> Page<T> scanPage(
            DocumentServiceGrpc.DocumentServiceBlockingStub documents,
            String accountId,
            String graphId,
            String graphAddressId,
            int requestedPageSize,
            String requestedPageToken,
            Function<NodeAddress, Optional<T>> itemLoader) {
        int pageSize = normalizePageSize(requestedPageSize);
        String cursorToken = validateCatalogCursor(
                requestedPageToken, accountId, graphId, graphAddressId);
        int batchSize = Math.min(MAX_BATCH_SIZE, Math.max(pageSize + 1, MIN_BATCH_SIZE));
        List<T> items = new ArrayList<>(pageSize);
        NodeAddress lastReturnedAddress = null;
        do {
            ListDocumentsResponse page = documents.listDocuments(
                    ListDocumentsRequest.newBuilder()
                            .setAccountId(accountId)
                            .setGraphId(graphId)
                            .setGraphAddressId(graphAddressId)
                            .setPageSize(batchSize)
                            .setPageToken(cursorToken)
                            .build());
            for (DocumentSummary summary : page.getDocumentsList()) {
                Optional<T> loaded = itemLoader.apply(summary.getAddress());
                if (loaded.isEmpty()) {
                    continue;
                }
                if (items.size() == pageSize) {
                    return new Page<>(
                            items,
                            encodeCursor(accountId, graphId, graphAddressId, lastReturnedAddress));
                }
                items.add(loaded.get());
                lastReturnedAddress = summary.getAddress();
            }
            cursorToken = page.getNextPageToken();
        } while (!cursorToken.isEmpty());
        return new Page<>(items, "");
    }

    static <T> List<T> scanAll(
            DocumentServiceGrpc.DocumentServiceBlockingStub documents,
            String accountId,
            String graphId,
            String graphAddressId,
            Function<NodeAddress, Optional<T>> itemLoader) {
        List<T> all = new ArrayList<>();
        String pageToken = "";
        do {
            Page<T> page = scanPage(
                    documents, accountId, graphId, graphAddressId, MAX_PAGE_SIZE, pageToken, itemLoader);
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

    static String encodeCursor(
            String accountId, String graphId, String graphAddressId, NodeAddress after) {
        Objects.requireNonNull(after, "after");
        CatalogPageToken token = CatalogPageToken.newBuilder()
                .setVersion(CATALOG_TOKEN_VERSION)
                .setAccountId(accountId)
                .setGraphId(graphId)
                .setGraphAddressId(graphAddressId)
                .setIncludeTombstoned(false)
                .setAfter(after)
                .setFilter(DocumentFilter.getDefaultInstance())
                .setSort(DocumentSort.getDefaultInstance())
                .build();
        return Base64.getUrlEncoder().withoutPadding().encodeToString(token.toByteArray());
    }

    static String validateCatalogCursor(
            String pageToken,
            String expectedAccountId,
            String expectedGraphId,
            String expectedGraphAddressId) {
        if (pageToken == null || pageToken.isEmpty()) {
            return "";
        }
        if (pageToken.length() > MAX_PAGE_TOKEN_LENGTH) {
            throw invalidPageToken(null);
        }
        try {
            byte[] decoded = Base64.getUrlDecoder().decode(pageToken);
            CatalogPageToken token = CatalogPageToken.parseFrom(decoded);
            if (token.getVersion() != CATALOG_TOKEN_VERSION
                    || !token.getUnknownFields().asMap().isEmpty()
                    || !token.hasAfter()
                    || !token.getAccountId().equals(expectedAccountId)
                    || !token.getGraphId().equals(expectedGraphId)
                    || !token.getGraphAddressId().equals(expectedGraphAddressId)
                    || token.getIncludeTombstoned()
                    || !token.getFilter().equals(DocumentFilter.getDefaultInstance())
                    || !token.getSort().equals(DocumentSort.getDefaultInstance())
                    || token.hasAfterCommittedAt()
                    || token.hasAfterTitle()) {
                throw invalidPageToken(null);
            }
            NodeAddress after = token.getAfter();
            if (!after.getAccountId().equals(expectedAccountId)
                    || !after.getGraphId().equals(expectedGraphId)
                    || !after.getGraphAddressId().equals(expectedGraphAddressId)
                    || after.getDocId().isBlank()) {
                throw invalidPageToken(null);
            }
            return pageToken;
        } catch (IllegalArgumentException | InvalidProtocolBufferException malformed) {
            throw invalidPageToken(malformed);
        }
    }

    private static RuntimeException invalidPageToken(Throwable cause) {
        Status status = Status.INVALID_ARGUMENT.withDescription("Invalid page token");
        return (cause == null ? status : status.withCause(cause)).asRuntimeException();
    }
}
