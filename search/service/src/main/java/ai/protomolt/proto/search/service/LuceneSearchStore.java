package ai.protomolt.proto.search.service;

import ai.protomolt.proto.descriptors.DescriptorRegistry;
import ai.protomolt.proto.mapper.ProtoFieldMapperImpl;
import ai.protomolt.proto.search.chunk.EmbeddingCache;
import ai.protomolt.proto.search.embedding.VectorizationPolicy;
import ai.protomolt.proto.search.index.lucene.ProtoLuceneMapper;
import ai.protomolt.proto.search.v1.SearchHit;
import ai.protomolt.proto.search.v1.SearchRequest;
import ai.protomolt.proto.search.v1.SubjectInfo;
import com.google.protobuf.Message;
import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.apache.lucene.analysis.Analyzer;
import org.apache.lucene.analysis.standard.StandardAnalyzer;
import org.apache.lucene.document.Document;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.SortedDocValuesField;
import org.apache.lucene.document.StoredField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.search.IndexSearcher;

/**
 * The service's Lucene state: one index per served mapping subject, written by
 * the indexing RPC and read by the query RPC. Indexing is idempotent: a
 * document's whole block (chunk children first, parent last) atomically
 * replaces its previous state by identity term. Chunk-lane embedding
 * providers resolve when the store is built, so a subject naming an absent
 * or misconfigured model fails at mount, not on the first document.
 *
 * <p>Visibility and durability are decoupled: every write refreshes the
 * near-real-time searcher, while durability commits batch (per
 * {@link #COMMIT_MAX_PENDING} writes, a periodic flush, and close). A
 * crash loses at most the last interval's writes, which a replay
 * re-derives.
 *
 * <p>Validation errors throw {@link IllegalArgumentException} (the request
 * named something outside the served surface) or
 * {@link IllegalStateException} (the request needs a lane the subject does
 * not serve); the gRPC layer maps them onto statuses.
 */
public final class LuceneSearchStore implements SubjectIndex, SubjectSearch, Closeable {

    /** The most hits one query may ask for; larger k is refused by name. */
    public static final int MAX_K = 10_000;

    /** Derived chunk vectors kept for reuse across documents in this store. */
    private static final int CHUNK_VECTOR_CACHE_ENTRIES = 8_192;

    /** Writes accumulated before a durability commit forces. */
    private static final int COMMIT_MAX_PENDING = 64;

    /** The longest a pending write waits for its durability commit. */
    private static final Duration COMMIT_INTERVAL = Duration.ofSeconds(2);

    /** Maximum wait for an in-flight background commit tick during store shutdown. */
    private static final long COMMITTER_SHUTDOWN_TIMEOUT_SECONDS = 5L;

    /** Background thread name used by the periodic durability committer. */
    private static final String COMMITTER_THREAD_NAME = "search-service-committer";

    /** Index field name of chunk identity on chunk children: {@value}. */
    public static final String CHUNK_ID_FIELD = "chunk_id";

    /** Index field name of stored chunk text on chunk children: {@value}. */
    public static final String CHUNK_TEXT_FIELD = "chunk_text";

    /** Index field name of the physical block identity: {@value}. */
    public static final String BLOCK_ID_FIELD = "_protomolt_block_id";

    /** Stored protobuf {@code NodeAddress} of an addressed source: {@value}. */
    public static final String ADDRESS_FIELD = "_protomolt_address";

    /**
     * What one index call landed.
     *
     * @param docId the indexed document's identity
     * @param chunksIndexed chunk children written
     * @param policyDigest the policy digest chunks derive under; empty when
     *        no chunks were written
     */
    public record IndexResult(String docId, int chunksIndexed, String policyDigest) {
    }

    private final Map<String, LuceneSubject> subjects = new LinkedHashMap<>();
    private final IndexSnapshots snapshots;
    private final boolean readOnly;
    private final ProtoFieldMapperImpl fieldMapper = new ProtoFieldMapperImpl(new DescriptorRegistry());
    private final ProtoLuceneMapper mapper = new ProtoLuceneMapper(fieldMapper);
    private final EmbeddingCache chunkVectorCache =
            EmbeddingCache.inMemory(CHUNK_VECTOR_CACHE_ENTRIES);
    private final Analyzer analyzer = new StandardAnalyzer();
    private final ScheduledExecutorService committer;

    /**
     * Opens one index per subject under {@code indexDir} and resolves every
     * chunk lane's embedding provider.
     *
     * @param indexDir the root directory; each subject indexes in its own
     *        subdirectory
     * @param served the subjects to serve, keyed by subject name
     */
    public LuceneSearchStore(Path indexDir, Map<String, ServedMapping> served) {
        this(indexDir, served, null);
    }

    /**
     * As {@link #LuceneSearchStore(Path, Map)}, with index snapshots to a
     * blob store: each subject restores its latest snapshot on boot (when
     * its local directory is empty and the snapshot's identity matches) and
     * snapshots on the durability-commit cadence and on close.
     *
     * @param indexDir the root directory; each subject indexes in its own
     *        subdirectory
     * @param served the subjects to serve, keyed by subject name
     * @param snapshots the snapshot component; null disables snapshots
     */
    public LuceneSearchStore(
            Path indexDir, Map<String, ServedMapping> served, IndexSnapshots snapshots) {
        this(indexDir, served, snapshots, false);
    }

    /**
     * As {@link #LuceneSearchStore(Path, Map, IndexSnapshots)}, optionally
     * read-only: a reader opens no {@code IndexWriter} (no write lock, no
     * commits, no uploads), serves whatever its directory restores, and
     * pulls newer snapshots through {@link #refreshFromSnapshots()}. Until
     * a first snapshot exists a reader serves an empty in-memory index,
     * swapped for the real one when a restore lands.
     *
     * @param indexDir the root directory; each subject in its own
     *        subdirectory
     * @param served the subjects to serve, keyed by subject name
     * @param snapshots the snapshot component; null disables snapshots
     * @param readOnly whether this store is a reader
     */
    public LuceneSearchStore(Path indexDir, Map<String, ServedMapping> served,
            IndexSnapshots snapshots, boolean readOnly) {
        this(indexDir, served, snapshots, readOnly, VectorizationPolicy.unclassifiedOnly());
    }

    /**
     * As {@link #LuceneSearchStore(Path, Map, IndexSnapshots, boolean)}, with the
     * deployment's vectorization policy. A subject whose chunk lane reads a field the
     * schema marked sensitive fails the mount unless the policy names that class: the
     * lane would otherwise send restricted content to an embedding provider on every
     * index call, and a vector is not the harmless summary it looks like.
     *
     * @param indexDir the root directory; each subject in its own subdirectory
     * @param served the subjects to serve, keyed by subject name
     * @param snapshots the snapshot component; null disables snapshots
     * @param readOnly whether this store is a reader
     * @param vectorization which sensitivity classes may reach an embedding provider
     * @throws IllegalArgumentException if any required argument is invalid or a subject
     *         uses the reserved {@code _protomolt_chunk_evidence} field
     */
    public LuceneSearchStore(Path indexDir, Map<String, ServedMapping> served,
            IndexSnapshots snapshots, boolean readOnly,
            VectorizationPolicy vectorization) {
        if (vectorization == null) {
            throw new IllegalArgumentException("vectorization policy must not be null");
        }
        if (indexDir == null) {
            throw new IllegalArgumentException("indexDir must not be null");
        }
        if (served == null || served.isEmpty()) {
            throw new IllegalArgumentException("at least one served mapping subject is required");
        }
        for (ServedMapping mapping : served.values()) {
            ChunkEvidenceProjection.requireUnreserved(mapping);
        }
        if (readOnly && snapshots != null && !snapshots.readOnly()) {
            throw new IllegalArgumentException("a read-only store must not write snapshots:"
                    + " construct its IndexSnapshots read-only");
        }
        this.snapshots = snapshots;
        this.readOnly = readOnly;
        this.committer = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, COMMITTER_THREAD_NAME);
            thread.setDaemon(true);
            return thread;
        });
        LuceneSubject.OpenContext openContext =
                new LuceneSubject.OpenContext(indexDir, analyzer, snapshots, vectorization);
        try {
            for (Map.Entry<String, ServedMapping> entry : served.entrySet()) {
                subjects.put(entry.getKey(),
                        LuceneSubject.open(entry.getKey(), entry.getValue(), openContext, readOnly));
            }
        } catch (IOException e) {
            close();
            throw new UncheckedIOException("cannot open the search index under " + indexDir, e);
        } catch (RuntimeException e) {
            // A misconfigured chunk lane (an absent embedding provider, a
            // dims mismatch) fails the mount the same way; the subjects
            // already opened must not leak their write locks.
            close();
            throw e;
        }
        if (!readOnly) {
            committer.scheduleWithFixedDelay(this::commitPending,
                    COMMIT_INTERVAL.toMillis(), COMMIT_INTERVAL.toMillis(),
                    TimeUnit.MILLISECONDS);
        }
    }

    /**
     * A reader's pull: for each subject, restore the first snapshot (when
     * the subject still serves its empty placeholder) or pull a newer
     * commit into the live directory and refresh the searchers. Never
     * uploads or prunes anything, locally or in the store; a failed pull
     * leaves the serving commit untouched.
     *
     * @return whether any subject advanced
     */
    public boolean refreshFromSnapshots() {
        if (!readOnly || snapshots == null) {
            throw new IllegalStateException(readOnly
                    ? "this reader has no snapshot store to refresh from"
                    : "refresh is the reader's pull; the writer publishes snapshots"
                            + " on its commit cadence");
        }
        boolean advanced = false;
        for (LuceneSubject subject : subjects.values()) {
            if (subject.refreshFromSnapshot(snapshots)) {
                advanced = true;
            }
        }
        return advanced;
    }

    /** The served subject names, in configuration order. */
    public Set<String> subjectNames() {
        return Set.copyOf(subjects.keySet());
    }

    /** The served surface described for callers, in configuration order. */
    @Override
    public List<SubjectInfo> describeSubjects() {
        List<SubjectInfo> described = new ArrayList<>();
        for (Map.Entry<String, LuceneSubject> entry : subjects.entrySet()) {
            ServedMapping served = entry.getValue().served();
            SubjectInfo.Builder info = SubjectInfo.newBuilder()
                    .setSubject(entry.getKey())
                    .setDocIdField(served.docIdField())
                    .addAllTextFields(SearchQueries.textFields(served.mapping()));
            if (served.chunkLane() != null) {
                info.setHasVectorLane(true)
                        .setPolicyDigest(served.chunkLane().policy().digest());
            }
            described.add(info.build());
        }
        return List.copyOf(described);
    }

    /**
     * (Re-)indexes one document under a subject: the parent under the
     * subject's mapping, chunk children from the chunk lane when present,
     * replacing the document's previous block atomically by identity.
     *
     * @param subjectName the mapping subject
     * @param document the source message
     * @return what landed
     */
    public IndexResult index(String subjectName, Message document) {
        return index(subjectName, document,
                ai.protomolt.proto.search.index.spi.ChunkProvenance.NONE);
    }

    /**
     * (Re-)indexes one document under a subject with optional repository and
     * source provenance attached to derived chunk evidence.
     *
     * @param subjectName the mapping subject
     * @param document the source message
     * @param provenance optional repository provenance ({@code null} treated as
     *        {@link ai.protomolt.proto.search.index.spi.ChunkProvenance#NONE})
     * @return what landed
     */
    public IndexResult index(
            String subjectName,
            Message document,
            ai.protomolt.proto.search.index.spi.ChunkProvenance provenance) {
        LuceneSubject subject = writable(subjectName);
        ServedMapping served = subject.served();
        String docId = served.docId().apply(document);
        if (docId == null || docId.isBlank()) {
            throw new IllegalArgumentException(
                    "the document carries a blank identity; cannot index it under '"
                            + subjectName + "'");
        }
        List<Document> block = new ArrayList<>();
        ChunkEvidenceProjection.ChunkWrite write = new ChunkEvidenceProjection.ChunkWrite(
                served, subject.embedder(), fieldMapper, provenance, chunkVectorCache);
        String digest = ChunkEvidenceProjection.appendChunkChildren(
                write, docId, document, block);
        int chunks = block.size();
        String blockId = blockId(provenance, docId);
        try {
            Document parent = mapper.map(document, served.mapping());
            stampBlockIdentity(parent, blockId, provenance);
            block.add(parent);
        } catch (Exception e) {
            // The proto-to-document mapping refused the message; the mapping
            // and the message disagree, which is a caller problem.
            throw new IllegalArgumentException("cannot map '" + docId + "' under '"
                    + subjectName + "': " + e.getMessage(), e);
        }
        // Children first, parent last: Lucene's block contract. The update
        // deletes every previous block member carrying the identity term and
        // adds the new block in one atomic step.
        subject.replaceBlock(blockId, block, COMMIT_MAX_PENDING);
        if (provenance == null || provenance.address() == null) {
            subject.deleteLegacyDocId(docId, COMMIT_MAX_PENDING);
        }
        return new IndexResult(docId, chunks, digest);
    }

    /**
     * Physical Lucene identity of one indexed block. Addressed sources include
     * the full repository address so two sources that share a {@code doc_id}
     * occupy independent blocks.
     */
    static String blockId(
            ai.protomolt.proto.search.index.spi.ChunkProvenance provenance, String docId) {
        if (provenance != null && provenance.address() != null) {
            return ai.protomolt.proto.search.index.spi.ChunkEvidences.storageKey(
                    provenance.address(), docId);
        }
        return docId;
    }

    static void stampBlockIdentity(
            Document lucene,
            String blockId,
            ai.protomolt.proto.search.index.spi.ChunkProvenance provenance) {
        lucene.add(new StringField(BLOCK_ID_FIELD, blockId, Field.Store.YES));
        lucene.add(new SortedDocValuesField(BLOCK_ID_FIELD, new BytesRef(blockId)));
        if (provenance != null && provenance.address() != null) {
            lucene.add(new StoredField(ADDRESS_FIELD, provenance.address().toByteArray()));
        }
    }

    /** The periodic committer's tick: fsync every subject left dirty. */
    private void commitPending() {
        for (LuceneSubject subject : subjects.values()) {
            subject.commitPending(snapshots);
        }
    }

    /**
     * The doc ids a subject currently serves, walked from the identity
     * field's term dictionary with deleted-but-unmerged blocks excluded.
     *
     * @param subjectName the mapping subject
     * @return the indexed doc ids
     */
    @Override
    public Set<String> indexedDocIds(String subjectName) {
        return subject(subjectName).liveDocIds();
    }

    /**
     * Removes one document's block (parent and chunk children) from a
     * subject's index. Idempotent: deleting an id the index does not hold
     * succeeds; the id is not searchable either way.
     *
     * @param subjectName the mapping subject
     * @param docId the document identity to remove
     * @return the number of chunk children removed, counted across every
     *         policy digest, so a caller can tell a real removal from a
     *         no-op
     */
    @Override
    public int delete(String subjectName, String docId) {
        return writable(subjectName).deleteByDocId(docId, COMMIT_MAX_PENDING);
    }

    /**
     * Removes one addressed source's block. Idempotent when that address is
     * not indexed.
     */
    @Override
    public int delete(String subjectName, ai.protomolt.proto.repo.v1.NodeAddress address) {
        if (address == null) {
            throw new IllegalArgumentException("address is required");
        }
        String blockId = ai.protomolt.proto.search.index.spi.ChunkEvidences.storageKey(
                address, address.getDocId());
        return writable(subjectName).deleteBlock(blockId, COMMIT_MAX_PENDING);
    }

    @Override
    public Set<ai.protomolt.proto.repo.v1.NodeAddress> indexedAddresses(String subjectName) {
        return subject(subjectName).liveAddresses();
    }

    /**
     * Runs one query against a subject.
     *
     * @param subjectName the mapping subject
     * @param request the query; its subject field is not consulted here
     * @return hits, best first
     * @throws UncheckedIOException if reading hits or decoding stored chunk evidence fails
     */
    @Override
    public List<SearchHit> search(String subjectName, SearchRequest request) {
        LuceneSubject subject = subject(subjectName);
        if (request.getQuery().isBlank()) {
            throw new IllegalArgumentException("query must not be blank");
        }
        if (request.getK() <= 0) {
            throw new IllegalArgumentException("k must be positive, got " + request.getK());
        }
        if (request.getK() > MAX_K) {
            throw new IllegalArgumentException(
                    "k must be at most " + MAX_K + ", got " + request.getK());
        }
        return switch (request.getLane()) {
            case SEARCH_LANE_LEXICAL -> subject.searchHits(
                    SearchQueries.lexical(subject.served().mapping(), analyzer, request),
                    request.getK());
            case SEARCH_LANE_VECTOR -> subject.searchHits(
                    SearchQueries.vector(subject.served(), subject.embedder(), request),
                    request.getK());
            case SEARCH_LANE_HYBRID -> SearchQueries.fuse(
                    subject.searchHits(
                            SearchQueries.lexical(subject.served().mapping(), analyzer, request),
                            request.getK()),
                    subject.searchHits(
                            SearchQueries.vector(subject.served(), subject.embedder(), request),
                            request.getK()),
                    request.getK());
            default -> throw new IllegalArgumentException(
                    "lane must be one of SEARCH_LANE_LEXICAL, SEARCH_LANE_VECTOR,"
                            + " SEARCH_LANE_HYBRID; got " + request.getLane());
        };
    }

    /** The subject as a write target; a reader-mode subject refuses. */
    private LuceneSubject writable(String subjectName) {
        LuceneSubject subject = subject(subjectName);
        subject.requireWritable();
        return subject;
    }

    /**
     * Borrows the subject's live near-real-time searcher for one read. The
     * acquire/release pair stays inside the store so a borrower can never
     * leak the manager's reference count; the searcher is valid only within
     * {@code read}. This is the metric executors' read seam: aggregation is
     * a read path over the same index the service serves.
     *
     * @param subjectName the mapping subject
     * @param read the work to run against the searcher
     * @param <T> the read's result type
     * @return what {@code read} returned
     */
    public <T> T withSearcher(String subjectName, SearcherRead<T> read) {
        return subject(subjectName).withSearcher(read);
    }

    /** One read over a borrowed {@link IndexSearcher}. */
    @FunctionalInterface
    public interface SearcherRead<T> {
        T apply(IndexSearcher searcher) throws IOException;
    }

    private LuceneSubject subject(String subjectName) {
        LuceneSubject subject = subjects.get(subjectName);
        if (subject == null) {
            throw new IllegalArgumentException("unknown mapping subject '" + subjectName
                    + "'; served subjects: " + String.join(", ", subjects.keySet()));
        }
        return subject;
    }

    @Override
    public void close() {
        // The committer stops (and its in-flight tick drains) before any
        // writer closes, so a tick never commits against a closed writer.
        // A graceful shutdown, never shutdownNow: interrupting a thread
        // inside writer.commit() is a tragic event that closes the writer
        // under us, and the closes below then throw AlreadyClosed.
        committer.shutdown();
        try {
            committer.awaitTermination(COMMITTER_SHUTDOWN_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        for (LuceneSubject subject : subjects.values()) {
            subject.flushBeforeClose(snapshots);
        }
        UncheckedIOException failure = null;
        for (LuceneSubject subject : subjects.values()) {
            failure = subject.closeResources(failure);
        }
        analyzer.close();
        if (failure != null) {
            throw failure;
        }
    }
}
