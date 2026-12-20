package ai.protomolt.proto.search.service;

import ai.protomolt.proto.search.embedding.EmbeddingProvider;
import ai.protomolt.proto.search.embedding.EmbeddingProviders;
import ai.protomolt.proto.search.embedding.VectorizationPolicy;
import ai.protomolt.proto.search.index.spi.ResolvedFieldHint;
import ai.protomolt.proto.search.v1.SearchHit;
import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.KeepOnlyLastCommitDeletionPolicy;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.PostingsEnum;
import org.apache.lucene.index.SnapshotDeletionPolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.Terms;
import org.apache.lucene.index.TermsEnum;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.search.ScoreDoc;
import org.apache.lucene.search.SearcherManager;
import org.apache.lucene.store.ByteBuffersDirectory;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.FSDirectory;
import org.apache.lucene.util.Bits;
import org.apache.lucene.util.BytesRef;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Package-private per-subject Lucene state and lifecycle for {@link LuceneSearchStore}.
 *
 * <p>Holds one served mapping subject's Lucene directory, near-real-time
 * {@link SearcherManager}, optional {@link IndexWriter}, optional
 * {@link SnapshotDeletionPolicy}, and resolved chunk-lane {@link EmbeddingProvider}.
 * Encapsulates opening in writer or reader mode, swapping a reader's initial
 * in-memory placeholder for a restored snapshot directory, borrowing searchers,
 * replacing and deleting document blocks, enumerating live document identities,
 * batching durability commits, and closing underlying resources.
 */
final class LuceneSubject {

    private static final Logger LOG = LoggerFactory.getLogger(LuceneSubject.class);

    /**
     * Store-wide dependencies needed to open one subject index.
     *
     * @param indexDir root directory under which each subject owns a subdirectory
     * @param analyzer analyzer configured on writers and placeholder commits
     * @param snapshots optional snapshot coordinator; {@code null} disables snapshots
     * @param vectorization sensitivity policy governing chunk-lane embedding fields
     */
    record OpenContext(
            Path indexDir,
            Analyzer analyzer,
            IndexSnapshots snapshots,
            VectorizationPolicy vectorization) {
    }

    private record IndexHandles(
            IndexWriter writer,
            SnapshotDeletionPolicy snapshotPolicy,
            SearcherManager searchers,
            Directory searcherDir,
            boolean placeholder) {
    }

    private final String name;
    private final Path subjectDir;
    private final ServedMapping served;
    private final EmbeddingProvider embedder;
    private final IndexWriter writer;
    private final SnapshotDeletionPolicy snapshotPolicy;
    // A reader's searcher manager swaps on refresh (placeholder to real
    // index); readers of these fields capture the manager once per read.
    private volatile SearcherManager searchers;
    private volatile Directory searcherDir;
    private volatile boolean placeholder;
    private int pendingWrites;

    private LuceneSubject(
            String name,
            Path subjectDir,
            ServedMapping served,
            EmbeddingProvider embedder,
            IndexHandles handles) {
        this.name = name;
        this.subjectDir = subjectDir;
        this.served = served;
        this.embedder = embedder;
        this.writer = handles.writer();
        this.snapshotPolicy = handles.snapshotPolicy();
        this.searchers = handles.searchers();
        this.searcherDir = handles.searcherDir();
        this.placeholder = handles.placeholder();
    }

    /**
     * Validates vectorization policy clearance, resolves any chunk-lane embedding
     * provider, restores an initial snapshot when configured, and opens the subject
     * in either reader or writer mode.
     *
     * @param name subject identifier
     * @param served mapping and optional chunk lane definition
     * @param context store-level directory, analyzer, snapshots, and vectorization policy
     * @param readOnly {@code true} to open without an {@link IndexWriter}
     * @return opened subject state
     * @throws IOException if opening the Lucene directory, writer, or searcher fails
     */
    static LuceneSubject open(
            String name,
            ServedMapping served,
            OpenContext context,
            boolean readOnly) throws IOException {
        requireVectorizable(name, served, context.vectorization());
        EmbeddingProvider embedder = served.chunkLane() == null
                ? null
                : EmbeddingProviders.forSpec(served.chunkLane().policy().embedding());
        Path subjectDir = context.indexDir().resolve(name);
        if (readOnly) {
            if (context.snapshots() != null) {
                context.snapshots().restoreInto(subjectDir, name, served);
            }
            return openReader(name, subjectDir, served, embedder, context.analyzer());
        }
        return openWriter(name, subjectDir, served, embedder, context);
    }

    /**
     * Refuses a subject whose chunk lane would vectorize content the deployment has not
     * cleared. The lane's source field is an index field name, so the check reads the
     * mapping's declared sensitivity for that name; a lane reading a field the mapping
     * does not declare is left to the mount's own wiring errors.
     */
    private static void requireVectorizable(
            String subjectName,
            ServedMapping served,
            VectorizationPolicy vectorization) {
        ServedMapping.ChunkLane lane = served.chunkLane();
        if (lane == null) {
            return;
        }
        served.mapping().fields().stream()
                .filter(field -> field.fieldName().equals(lane.sourceField()))
                .filter(field -> !vectorization.permits(field.sensitivity()))
                .findFirst()
                .ifPresent(field -> {
                    throw new IllegalArgumentException("subject '" + subjectName
                            + "' chunks '" + field.fieldName() + "', which the schema"
                            + " classifies '" + field.sensitivity() + "', into an"
                            + " embedding provider; permit that class explicitly for this"
                            + " node, drop the subject's chunk lane, or mask the field"
                            + " before it is served");
                });
    }

    /**
     * Opens a reader-mode subject: a searcher manager over the restored directory when
     * it holds a commit, or an empty in-memory placeholder when no snapshot exists yet.
     */
    private static LuceneSubject openReader(
            String name,
            Path subjectDir,
            ServedMapping served,
            EmbeddingProvider embedder,
            Analyzer analyzer) throws IOException {
        Files.createDirectories(subjectDir);
        Directory directory = FSDirectory.open(subjectDir);
        try {
            if (DirectoryReader.indexExists(directory)) {
                IndexHandles handles = new IndexHandles(
                        null, null, new SearcherManager(directory, null), directory, false);
                return new LuceneSubject(name, subjectDir, served, embedder, handles);
            }
        } catch (IOException | RuntimeException e) {
            closeQuietly(directory, e);
            throw e;
        }
        directory.close();
        Directory placeholder = new ByteBuffersDirectory();
        try {
            // An empty commit so the manager has a segment point to open: a reader
            // with no snapshot yet answers empty instead of failing to mount.
            new IndexWriter(placeholder, new IndexWriterConfig(analyzer)).close();
            IndexHandles handles = new IndexHandles(
                    null, null, new SearcherManager(placeholder, null), placeholder, true);
            return new LuceneSubject(name, subjectDir, served, embedder, handles);
        } catch (IOException | RuntimeException e) {
            closeQuietly(placeholder, e);
            throw e;
        }
    }

    /**
     * Opens a writer-mode subject, restoring an initial snapshot into an empty
     * directory when snapshots are configured and releasing partial handles on failure.
     */
    private static LuceneSubject openWriter(
            String name,
            Path subjectDir,
            ServedMapping served,
            EmbeddingProvider embedder,
            OpenContext context) throws IOException {
        SnapshotDeletionPolicy snapshotPolicy = null;
        IndexWriterConfig config = new IndexWriterConfig(context.analyzer());
        if (context.snapshots() != null) {
            context.snapshots().restoreInto(subjectDir, name, served);
            snapshotPolicy = new SnapshotDeletionPolicy(new KeepOnlyLastCommitDeletionPolicy());
            config.setIndexDeletionPolicy(snapshotPolicy);
        }
        Directory writerDir = FSDirectory.open(subjectDir);
        IndexWriter writer = null;
        SearcherManager searchers = null;
        try {
            writer = new IndexWriter(writerDir, config);
            searchers = new SearcherManager(writer, null);
            IndexHandles handles = new IndexHandles(
                    writer, snapshotPolicy, searchers, writerDir, false);
            return new LuceneSubject(name, subjectDir, served, embedder, handles);
        } catch (IOException | RuntimeException e) {
            closeQuietly(searchers, e);
            closeQuietly(writer, e);
            closeQuietly(writerDir, e);
            throw e;
        }
    }

    ServedMapping served() {
        return served;
    }

    EmbeddingProvider embedder() {
        return embedder;
    }

    /** Ensures this subject is writable on this node; refuses reader-mode subjects. */
    void requireWritable() {
        if (writer == null) {
            throw new IllegalStateException("subject '" + name + "' is read-only"
                    + " on this node: the writer indexes, a reader only refreshes");
        }
    }

    /**
     * Pulls the first or a newer snapshot into this reader subject and refreshes
     * its searchers; logs and leaves the serving commit untouched on failure.
     *
     * @param snapshots snapshot coordinator configured for reader pull
     * @return {@code true} when a new commit landed and refreshed
     */
    boolean refreshFromSnapshot(IndexSnapshots snapshots) {
        try {
            if (placeholder) {
                snapshots.restoreInto(subjectDir, name, served);
                Directory directory = FSDirectory.open(subjectDir);
                SearcherManager fresh;
                try {
                    if (!DirectoryReader.indexExists(directory)) {
                        directory.close();
                        return false;
                    }
                    fresh = new SearcherManager(directory, null);
                } catch (IOException | RuntimeException e) {
                    closeQuietly(directory, e);
                    throw e;
                }
                SearcherManager retired = searchers;
                Directory retiredDir = searcherDir;
                searchers = fresh;
                searcherDir = directory;
                placeholder = false;
                try {
                    retired.close();
                } finally {
                    retiredDir.close();
                }
                return true;
            }
            if (snapshots.refreshInto(subjectDir, name, served)) {
                searchers.maybeRefresh();
                return true;
            }
            return false;
        } catch (IOException | RuntimeException e) {
            LOG.warn("cannot refresh '{}'; the previous state keeps serving", name, e);
            return false;
        }
    }

    /**
     * Atomically replaces every block member matching {@code blockId} with {@code block}
     * (children first, parent last) and runs post-write visibility and commit tracking.
     *
     * @param blockId physical block identity
     * @param block ordered Lucene block (chunk children followed by mapped parent)
     * @param maxPending writes accumulated before forcing a durability commit
     */
    void replaceBlock(String blockId, List<Document> block, int maxPending) {
        requireWritable();
        try {
            writer.updateDocuments(new Term(LuceneSearchStore.BLOCK_ID_FIELD, blockId), block);
            afterWrite(maxPending);
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "cannot index '" + blockId + "' under '" + name + "'", e);
        }
    }

    /**
     * Deletes the unique live block for {@code docId}. Refuses when more than
     * one repository address shares that id.
     */
    int deleteByDocId(String docId, int maxPending) {
        requireWritable();
        if (docId == null || docId.isBlank()) {
            throw new IllegalArgumentException(
                    "doc_id is required; cannot delete from '" + name + "'");
        }
        Set<String> blockIds = blockIdsForDocId(docId);
        boolean legacy = hasLegacyDocId(docId);
        if (blockIds.isEmpty() && !legacy) {
            return 0;
        }
        if (blockIds.size() > 1 || (blockIds.size() == 1 && legacy
                && !blockIds.contains(docId))) {
            throw new IllegalArgumentException(
                    "doc_id '" + docId + "' matches more than one repository address under '"
                            + name + "'; delete by address");
        }
        int chunks = 0;
        if (blockIds.size() == 1) {
            chunks += deleteBlock(blockIds.iterator().next(), maxPending);
        }
        if (legacy) {
            chunks += deleteLegacyDocId(docId, maxPending);
        }
        return chunks;
    }

    boolean hasLegacyDocId(String docId) {
        SearcherManager current = searchers;
        try {
            IndexSearcher searcher = current.acquire();
            try {
                return LuceneBlockLookup.hasLegacyDocId(searcher, served.docIdField(), docId);
            } finally {
                current.release(searcher);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot resolve legacy '" + docId + "' under '" + name + "'", e);
        }
    }

    int deleteLegacyDocId(String docId, int maxPending) {
        requireWritable();
        SearcherManager current = searchers;
        IndexSearcher searcher = null;
        try {
            searcher = current.acquire();
            int chunks = LuceneBlockLookup.countLegacyChunks(searcher, served.docIdField(), docId);
            writer.deleteDocuments(LuceneBlockLookup.legacyDocIdQuery(served.docIdField(), docId));
            afterWrite(maxPending);
            return chunks;
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "cannot delete legacy '" + docId + "' from '" + name + "'", e);
        } finally {
            releaseSearcher(current, searcher);
        }
    }

    /**
     * Counts chunk children matching {@code blockId}, deletes the parent and chunk
     * block by identity term, and runs post-write visibility and commit tracking.
     *
     * @param blockId non-blank physical block identity to remove
     * @param maxPending writes accumulated before forcing a durability commit
     * @return number of chunk children removed across all policy digests
     */
    int deleteBlock(String blockId, int maxPending) {
        requireWritable();
        if (blockId == null || blockId.isBlank()) {
            throw new IllegalArgumentException(
                    "block identity is required; cannot delete from '" + name + "'");
        }
        SearcherManager current = searchers;
        IndexSearcher searcher = null;
        try {
            searcher = current.acquire();
            int members = searcher.count(
                    new TermQuery(new Term(LuceneSearchStore.BLOCK_ID_FIELD, blockId)));
            int chunks = members > 0 ? members - 1 : 0;
            writer.deleteDocuments(new Term(LuceneSearchStore.BLOCK_ID_FIELD, blockId));
            afterWrite(maxPending);
            return chunks;
        } catch (IOException e) {
            throw new UncheckedIOException(
                    "cannot delete '" + blockId + "' from '" + name + "'", e);
        } finally {
            releaseSearcher(current, searcher);
        }
    }

    Set<String> blockIdsForDocId(String docId) {
        SearcherManager current = searchers;
        try {
            IndexSearcher searcher = current.acquire();
            try {
                return LuceneBlockLookup.blockIdsForDocId(searcher, served.docIdField(), docId);
            } finally {
                current.release(searcher);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot resolve '" + docId + "' under '" + name + "'", e);
        }
    }

    Set<ai.protomolt.proto.repo.v1.NodeAddress> liveAddresses() {
        SearcherManager current = searchers;
        try {
            IndexSearcher searcher = current.acquire();
            try {
                return LuceneBlockLookup.liveAddresses(searcher);
            } finally {
                current.release(searcher);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot enumerate addresses of '" + name + "'", e);
        }
    }

    /**
     * Enumerates live document identities from the identity field's term dictionary,
     * excluding deleted-but-unmerged blocks.
     *
     * @return live document identities in segment-term encounter order
     */
    Set<String> liveDocIds() {
        SearcherManager current = searchers;
        try {
            IndexSearcher searcher = current.acquire();
            try {
                return collectLiveTerms(searcher, served.docIdField());
            } finally {
                current.release(searcher);
            }
        } catch (IOException e) {
            throw new UncheckedIOException("cannot enumerate '" + name + "'", e);
        }
    }

    private static Set<String> collectLiveTerms(IndexSearcher searcher, String fieldName)
            throws IOException {
        Set<String> ids = new LinkedHashSet<>();
        for (LeafReaderContext leaf : searcher.getIndexReader().leaves()) {
            Terms terms = leaf.reader().terms(fieldName);
            if (terms == null) {
                continue;
            }
            // The term dictionary still lists deleted blocks until a merge
            // reclaims them; only a term with a live posting counts as indexed.
            Bits live = leaf.reader().getLiveDocs();
            TermsEnum iterator = terms.iterator();
            PostingsEnum postings = null;
            BytesRef term;
            while ((term = iterator.next()) != null) {
                postings = iterator.postings(postings, PostingsEnum.NONE);
                int doc;
                while ((doc = postings.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
                    if (live == null || live.get(doc)) {
                        ids.add(term.utf8ToString());
                        break;
                    }
                }
            }
        }
        return ids;
    }

    /**
     * Executes {@code query} against the live near-real-time searcher and decodes
     * up to {@code k} scored documents into {@link SearchHit} values.
     *
     * @param query compiled Lucene query
     * @param k maximum hits to return
     * @return decoded search hits in score order
     */
    List<SearchHit> searchHits(Query query, int k) {
        SearcherManager current = searchers;
        IndexSearcher searcher = null;
        try {
            searcher = current.acquire();
            Map<String, ResolvedFieldHint> hints =
                    StoredHintDecoding.storedHints(served.mapping());
            List<SearchHit> hits = new ArrayList<>();
            for (ScoreDoc scored : searcher.search(query, k).scoreDocs) {
                hits.add(SearchHitDecoding.fromDocument(
                        searcher.storedFields().document(scored.doc),
                        scored.score,
                        served.docIdField(),
                        hints));
            }
            return hits;
        } catch (IOException e) {
            throw new UncheckedIOException("search failed", e);
        } finally {
            releaseSearcher(current, searcher);
        }
    }

    /**
     * Borrows the live near-real-time searcher for a single read callback,
     * ensuring the manager's reference count is always released.
     */
    <T> T withSearcher(LuceneSearchStore.SearcherRead<T> read) {
        SearcherManager current = searchers;
        IndexSearcher searcher;
        try {
            searcher = current.acquire();
        } catch (IOException e) {
            throw new UncheckedIOException("cannot acquire a searcher", e);
        }
        try {
            return read.apply(searcher);
        } catch (IOException e) {
            throw new UncheckedIOException("searcher read failed", e);
        } finally {
            releaseSearcher(current, searcher);
        }
    }

    /**
     * Refreshes the near-real-time searcher after a write and commits when
     * {@code pendingWrites} reaches {@code maxPending}. Visibility is near-real-time
     * while durability commits batch per {@code maxPending} writes (plus periodic
     * flush and close), so a crash loses at most the last interval's writes (replay
     * re-derives them) while a busy subject fsyncs per batch instead of per document.
     */
    private void afterWrite(int maxPending) throws IOException {
        searchers.maybeRefresh();
        boolean commit = false;
        synchronized (this) {
            pendingWrites++;
            if (pendingWrites >= maxPending) {
                pendingWrites = 0;
                commit = true;
            }
        }
        if (commit) {
            writer.commit();
        }
    }

    /** Periodic committer tick for this subject: commits dirty writes and snapshots. */
    void commitPending(IndexSnapshots snapshots) {
        try {
            if (writer.hasUncommittedChanges()) {
                writer.commit();
                synchronized (this) {
                    pendingWrites = 0;
                }
                snapshotIfConfigured(snapshots);
            }
        } catch (IOException | RuntimeException e) {
            // The next tick retries; writes keep accumulating in the
            // writer either way, and close still commits.
            LOG.warn("periodic commit of '{}' failed", name, e);
        }
    }

    /** Commits uncommitted writer state and publishes a final snapshot prior to close. */
    void flushBeforeClose(IndexSnapshots snapshots) {
        if (writer == null) {
            return;
        }
        try {
            if (writer.isOpen() && writer.hasUncommittedChanges()) {
                writer.commit();
            }
        } catch (IOException | RuntimeException e) {
            // The writer close step still commits what it can.
            LOG.warn("final commit of '{}' failed", name, e);
        }
        snapshotIfConfigured(snapshots);
    }

    /**
     * Closes the searcher manager, writer, and directory for this subject,
     * accumulating any close failure onto {@code failure}.
     */
    UncheckedIOException closeResources(UncheckedIOException failure) {
        try {
            searchers.close();
        } catch (IOException e) {
            LOG.warn("cannot close the searcher manager", e);
        }
        if (writer != null) {
            try {
                writer.close();
            } catch (IOException e) {
                failure = recordCloseFailure(failure, e);
            }
        }
        if (searcherDir != null) {
            try {
                searcherDir.close();
            } catch (IOException e) {
                failure = recordCloseFailure(failure, e);
            }
        }
        return failure;
    }

    /** Uploads the latest commit when snapshots are configured; never throws. */
    private void snapshotIfConfigured(IndexSnapshots snapshots) {
        if (snapshots == null || snapshotPolicy == null) {
            return;
        }
        snapshots.snapshot(name, served, snapshotPolicy, subjectDir);
    }

    private static void releaseSearcher(SearcherManager searchers, IndexSearcher searcher) {
        if (searcher != null) {
            try {
                searchers.release(searcher);
            } catch (IOException e) {
                throw new UncheckedIOException("cannot release the searcher", e);
            }
        }
    }

    private static void closeQuietly(Closeable resource, Throwable primary) {
        if (resource == null) {
            return;
        }
        try {
            resource.close();
        } catch (IOException suppressed) {
            primary.addSuppressed(suppressed);
        }
    }

    private static UncheckedIOException recordCloseFailure(
            UncheckedIOException existing, IOException e) {
        // Every subject still gets its close; the first failure is
        // reported after the loop with the rest suppressed.
        UncheckedIOException wrapped =
                new UncheckedIOException("cannot close the search index", e);
        if (existing == null) {
            return wrapped;
        }
        existing.addSuppressed(wrapped);
        return existing;
    }
}
