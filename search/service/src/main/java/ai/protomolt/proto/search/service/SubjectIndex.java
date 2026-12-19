package ai.protomolt.proto.search.service;

import ai.protomolt.proto.repo.v1.NodeAddress;
import java.util.Set;

/**
 * The slice of the service's index surface reconciliation works through:
 * enumerate what a subject currently serves, and remove what the source of
 * truth no longer has. Both methods refuse an unknown subject by name.
 */
public interface SubjectIndex {

    /**
     * The doc ids currently indexed under a subject.
     *
     * @param subjectName the mapping subject
     * @return the indexed doc ids, deleted-but-unmerged blocks excluded
     */
    Set<String> indexedDocIds(String subjectName);

    /**
     * Removes one document's block from a subject's index. Idempotent:
     * deleting an id the index does not hold succeeds and removes nothing.
     *
     * @param subjectName the mapping subject
     * @param docId the document identity to remove
     * @return the number of chunk children removed; 0 when the document had
     *         no chunks or was never indexed
     */
    int delete(String subjectName, String docId);

    /**
     * The complete repository addresses currently indexed under a subject.
     * Unaddressed in-memory documents are omitted.
     *
     * @param subjectName the mapping subject
     * @return the indexed addresses, deleted-but-unmerged blocks excluded
     */
    default Set<NodeAddress> indexedAddresses(String subjectName) {
        return Set.of();
    }

    /**
     * Removes one addressed source's block from a subject's index. The default
     * implementation deletes by {@code address.doc_id}.
     *
     * @param subjectName the mapping subject
     * @param address the repository address to remove
     * @return the number of chunk children removed
     */
    default int delete(String subjectName, NodeAddress address) {
        return delete(subjectName, address.getDocId());
    }
}
