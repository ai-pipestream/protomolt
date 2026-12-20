package ai.protomolt.proto.search.service;

import ai.protomolt.proto.repo.v1.NodeAddress;
import java.io.IOException;
import java.util.LinkedHashSet;
import java.util.Set;
import org.apache.lucene.document.Document;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.BooleanClause;
import org.apache.lucene.search.BooleanQuery;
import org.apache.lucene.search.FieldExistsQuery;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.MatchAllDocsQuery;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;

/** Read-side lookup of Lucene block identities, addresses, and legacy doc-id members. */
final class LuceneBlockLookup {

    private LuceneBlockLookup() {}

    static Query legacyDocIdQuery(String docIdField, String docId) {
        return new BooleanQuery.Builder()
                .add(new TermQuery(new Term(docIdField, docId)), BooleanClause.Occur.MUST)
                .add(new FieldExistsQuery(LuceneSearchStore.BLOCK_ID_FIELD), BooleanClause.Occur.MUST_NOT)
                .build();
    }

    static boolean hasLegacyDocId(IndexSearcher searcher, String docIdField, String docId)
            throws IOException {
        return searcher.search(legacyDocIdQuery(docIdField, docId), 1).totalHits.value() > 0;
    }

    static int countLegacyChunks(IndexSearcher searcher, String docIdField, String docId)
            throws IOException {
        int chunks = 0;
        var hits = searcher.search(
                legacyDocIdQuery(docIdField, docId),
                Math.max(1, searcher.getIndexReader().maxDoc()));
        for (var scoreDoc : hits.scoreDocs) {
            Document stored = searcher.storedFields().document(scoreDoc.doc);
            if (stored.get(LuceneSearchStore.CHUNK_ID_FIELD) != null) {
                chunks++;
            }
        }
        return chunks;
    }

    static Set<String> blockIdsForDocId(IndexSearcher searcher, String docIdField, String docId)
            throws IOException {
        Set<String> blockIds = new LinkedHashSet<>();
        var hits = searcher.search(
                new TermQuery(new Term(docIdField, docId)),
                Math.max(1, searcher.getIndexReader().maxDoc()));
        for (var scoreDoc : hits.scoreDocs) {
            Document stored = searcher.storedFields().document(scoreDoc.doc);
            String blockId = stored.get(LuceneSearchStore.BLOCK_ID_FIELD);
            if (blockId != null && !blockId.isBlank()) {
                blockIds.add(blockId);
            }
        }
        return blockIds;
    }

    static Set<NodeAddress> liveAddresses(IndexSearcher searcher) throws IOException {
        Set<NodeAddress> addresses = new LinkedHashSet<>();
        var hits = searcher.search(
                new MatchAllDocsQuery(),
                Math.max(1, searcher.getIndexReader().maxDoc()));
        for (var scoreDoc : hits.scoreDocs) {
            Document stored = searcher.storedFields().document(scoreDoc.doc);
            if (stored.get(LuceneSearchStore.CHUNK_ID_FIELD) != null) {
                continue;
            }
            var bytes = stored.getBinaryValue(LuceneSearchStore.ADDRESS_FIELD);
            if (bytes == null) {
                continue;
            }
            addresses.add(NodeAddress.parseFrom(
                    java.nio.ByteBuffer.wrap(bytes.bytes, bytes.offset, bytes.length)));
        }
        return addresses;
    }
}
