package ai.protomolt.proto.search.service;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.CatalogContract;
import ai.protomolt.proto.actions.ProtoAction;
import ai.protomolt.proto.actions.Reply;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.DocumentSummary;
import ai.protomolt.proto.repo.v2.ListDocumentsResponse;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import com.google.protobuf.Struct;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Replay pages the listing and rides the submit action: one durable run
 * per stored document, both identities explicit on every submission.
 */
class ReplayActionTest {

    static final ObjectMapper MAPPER = new ObjectMapper();

    /** Records every submission and answers with a synthetic job id. */
    static class RecordingSubmit implements ProtoAction {

        final List<ObjectNode> submissions = new ArrayList<>();

        @Override
        public String name() {
            return "submit-workflow";
        }

        @Override
        public String description() {
            return "records";
        }

        @Override
        public Descriptor requestType() {
            return CatalogContract.request("SubmitWorkflowRequest");
        }

        @Override
        public Descriptor responseType() {
            return CatalogContract.response("SubmitWorkflowResponse");
        }

        @Override
        public Message execute(Message input, ActionContext context)
                throws ActionException {
            submissions.add(CatalogContract.toEnvelope(input, name()));
            return Reply.of(responseType())
                    .set("ok", true)
                    .set("jobId", "job-" + submissions.size())
                    .build();
        }
    }

    /** A map-backed index surface: one subject and its doc ids. */
    static class FakeIndex implements SubjectIndex {

        final String subject;
        final Set<String> ids = new LinkedHashSet<>();
        final Set<NodeAddress> addresses = new LinkedHashSet<>();
        final List<String> deleted = new ArrayList<>();
        final List<NodeAddress> deletedAddresses = new ArrayList<>();

        FakeIndex(String subject, String... initial) {
            this.subject = subject;
            ids.addAll(List.of(initial));
        }

        void add(NodeAddress address) {
            ids.add(address.getDocId());
            addresses.add(address);
        }

        @Override
        public Set<String> indexedDocIds(String subjectName) {
            check(subjectName);
            return new LinkedHashSet<>(ids);
        }

        @Override
        public Set<NodeAddress> indexedAddresses(String subjectName) {
            check(subjectName);
            return new LinkedHashSet<>(addresses);
        }

        @Override
        public int delete(String subjectName, String docId) {
            check(subjectName);
            ids.remove(docId);
            deleted.add(docId);
            return 0;
        }

        @Override
        public int delete(String subjectName, NodeAddress address) {
            check(subjectName);
            addresses.remove(address);
            if (addresses.stream().noneMatch(live -> live.getDocId().equals(address.getDocId()))) {
                ids.remove(address.getDocId());
            }
            deletedAddresses.add(address);
            return 0;
        }

        private void check(String subjectName) {
            if (!subject.equals(subjectName)) {
                throw new IllegalArgumentException(
                        "unknown mapping subject '" + subjectName + "'");
            }
        }
    }

    static ReplayAction replay(DocumentLister lister, ProtoAction submit) {
        return new ReplayAction(lister, submit, new FakeIndex(RepoDocumentMapping.SUBJECT));
    }

    static DocumentSummary document(String docId) {
        return DocumentSummary.newBuilder()
                .setAddress(NodeAddress.newBuilder()
                        .setDocId(docId)
                        .setGraphAddressId("ds-court")
                        .setAccountId("acct")
                        .setGraphId("intake:acct"))
                .setRevision(1)
                .build();
    }

    @Test
    void replaySubmitsOneRunPerDocumentAcrossPages() throws Exception {
        RecordingSubmit submit = new RecordingSubmit();
        ReplayAction replay = replay(request -> {
            // Two pages: the first hands back a continuation token.
            if (request.getPageToken().isEmpty()) {
                assertThat(request.getGraphAddressId()).isEqualTo("ds-court");
                assertThat(request.getAccountId()).isEqualTo("acct");
                assertThat(request.getPageSize()).isEqualTo(100);
                return ListDocumentsResponse.newBuilder()
                        .addDocuments(document("doc-1"))
                        .addDocuments(document("doc-2"))
                        .setNextPageToken("page-2")
                        .build();
            }
            return ListDocumentsResponse.newBuilder()
                    .addDocuments(document("doc-3"))
                    .build();
        }, submit);

        ObjectNode input = MAPPER.createObjectNode();
        input.put("workflowName", "parse-and-index");
        input.put("mappingSubject", RepoDocumentMapping.SUBJECT);
        input.put("accountId", "acct");
        input.put("graphAddressId", "ds-court");
        ObjectNode output = dispatch(replay, input);

        assertThat(output.path("submitted").asInt()).isEqualTo(3);
        assertThat(output.path("jobIds")).hasSize(3);
        assertThat(submit.submissions).hasSize(3);
        ObjectNode first = submit.submissions.getFirst();
        assertThat(first.path("workflowName").asText()).isEqualTo("parse-and-index");
        assertThat(first.path("input").path("mappingSubject").asText())
                .isEqualTo(RepoDocumentMapping.SUBJECT);
        assertThat(first.path("input").path("address").path("docId").asText())
                .isEqualTo("doc-1");
        assertThat(first.path("input").path("address").path("graphId").asText())
                .isEqualTo("intake:acct");
    }

    @Test
    void everyIdentityIsRequiredByName() {
        ReplayAction replay = replay(
                request -> ListDocumentsResponse.getDefaultInstance(), new RecordingSubmit());
        // Violations name the field as it appears in the envelope, so the refusal leads
        // back to the member the caller wrote rather than to its declared spelling.
        Map<String, String> declaredNames = Map.of(
                "workflowName", "workflowName",
                "mappingSubject", "mappingSubject",
                "accountId", "accountId");
        for (String missing : declaredNames.keySet()) {
            ObjectNode input = MAPPER.createObjectNode();
            input.put("workflowName", "parse-and-index");
            input.put("mappingSubject", RepoDocumentMapping.SUBJECT);
            input.put("accountId", "acct");
            input.remove(missing);
            assertThatThrownBy(() -> dispatch(replay, input))
                    .isInstanceOf(ActionException.class)
                    .hasMessageContaining(declaredNames.get(missing));
        }
    }

    @Test
    void anEmptyListingSubmitsNothing() throws Exception {
        RecordingSubmit submit = new RecordingSubmit();
        ReplayAction replay = replay(
                request -> ListDocumentsResponse.getDefaultInstance(), submit);
        ObjectNode input = MAPPER.createObjectNode();
        input.put("workflowName", "parse-and-index");
        input.put("mappingSubject", RepoDocumentMapping.SUBJECT);
        input.put("accountId", "acct");
        ObjectNode output = dispatch(replay, input);
        assertThat(output.path("submitted").asInt()).isZero();
        assertThat(submit.submissions).isEmpty();
    }

    @Test
    void aSubmissionFailureStopsTheReplayAndSurfaces() {
        RecordingSubmit submit = new RecordingSubmit() {
            @Override
            public Message execute(Message input, ActionContext context)
                    throws ActionException {
                if (submissions.size() == 1) {
                    throw new ActionException("submit-refused", "the jobs module refused");
                }
                return super.execute(input, context);
            }
        };
        ReplayAction replay = replay(
                request -> ListDocumentsResponse.newBuilder()
                        .addDocuments(document("doc-1"))
                        .addDocuments(document("doc-2"))
                        .addDocuments(document("doc-3"))
                        .build(),
                submit);
        ObjectNode input = MAPPER.createObjectNode();
        input.put("workflowName", "parse-and-index");
        input.put("mappingSubject", RepoDocumentMapping.SUBJECT);
        input.put("accountId", "acct");
        // The refusal propagates; the run submitted before it stays submitted.
        assertThatThrownBy(() -> dispatch(replay, input))
                .isInstanceOf(ActionException.class)
                .hasMessageContaining("the jobs module refused");
        assertThat(submit.submissions).hasSize(1);
    }

    @Test
    void anEmptyPageStillFollowsItsPageToken() throws Exception {
        RecordingSubmit submit = new RecordingSubmit();
        ReplayAction replay = replay(request -> {
            if (request.getPageToken().isEmpty()) {
                // An empty first page with a continuation: paging continues.
                return ListDocumentsResponse.newBuilder()
                        .setNextPageToken("page-2")
                        .build();
            }
            return ListDocumentsResponse.newBuilder()
                    .addDocuments(document("doc-1"))
                    .build();
        }, submit);
        ObjectNode input = MAPPER.createObjectNode();
        input.put("workflowName", "parse-and-index");
        input.put("mappingSubject", RepoDocumentMapping.SUBJECT);
        input.put("accountId", "acct");
        ObjectNode output = dispatch(replay, input);
        assertThat(output.path("submitted").asInt()).isEqualTo(1);
        assertThat(submit.submissions).hasSize(1);
    }

    @Test
    void anAbsentGraphScopeSendsNoGraphFilter() throws Exception {
        List<String> graphFilters = new ArrayList<>();
        List<String> accountFilters = new ArrayList<>();
        ReplayAction replay = replay(request -> {
            graphFilters.add(request.getGraphAddressId());
            accountFilters.add(request.getAccountId());
            return ListDocumentsResponse.getDefaultInstance();
        }, new RecordingSubmit());
        ObjectNode input = MAPPER.createObjectNode();
        input.put("workflowName", "parse-and-index");
        input.put("mappingSubject", RepoDocumentMapping.SUBJECT);
        input.put("accountId", "acct");
        dispatch(replay, input);
        assertThat(graphFilters).containsExactly("");
        assertThat(accountFilters).containsExactly("acct");
    }

    @Test
    void pruneRemovesIndexedDocumentsTheListingNoLongerContains() throws Exception {
        RecordingSubmit submit = new RecordingSubmit();
        FakeIndex index = new FakeIndex(RepoDocumentMapping.SUBJECT, "doc-1", "doc-stale");
        ReplayAction action = new ReplayAction(request -> {
            // Account-wide by design: prune reconciles the account's whole listing.
            assertThat(request.getGraphAddressId()).isEmpty();
            assertThat(request.getAccountId()).isEqualTo("acct");
            return ListDocumentsResponse.newBuilder()
                    .addDocuments(document("doc-1"))
                    .build();
        }, submit, index);

        ObjectNode input = MAPPER.createObjectNode();
        input.put("workflowName", "parse-and-index");
        input.put("mappingSubject", RepoDocumentMapping.SUBJECT);
        input.put("accountId", "acct");
        input.put("prune", true);
        ObjectNode output = dispatch(action, input);

        assertThat(output.path("submitted").asInt()).isEqualTo(1);
        assertThat(output.path("pruned").asInt()).isEqualTo(1);
        assertThat(output.path("prunedDocIds")).hasSize(1);
        assertThat(output.path("prunedDocIds").get(0).asText()).isEqualTo("doc-stale");
        assertThat(index.deleted).containsExactly("doc-stale");
        assertThat(index.ids).containsExactly("doc-1");
    }

    @Test
    void pruneRemovesOnlyTheMissingAddressWhenTwoSourcesShareADocId() throws Exception {
        NodeAddress first = document("shared").getAddress();
        NodeAddress second = first.toBuilder().setGraphAddressId("source-b").build();
        FakeIndex index = new FakeIndex(RepoDocumentMapping.SUBJECT);
        index.add(first);
        index.add(second);
        ReplayAction action = new ReplayAction(request -> ListDocumentsResponse.newBuilder()
                .addDocuments(DocumentSummary.newBuilder()
                        .setAddress(second)
                        .setRevision(1))
                .build(), new RecordingSubmit(), index);

        ObjectNode input = MAPPER.createObjectNode();
        input.put("workflowName", "parse-and-index");
        input.put("mappingSubject", RepoDocumentMapping.SUBJECT);
        input.put("accountId", "acct");
        input.put("prune", true);
        ObjectNode output = dispatch(action, input);

        assertThat(output.path("pruned").asInt()).isEqualTo(1);
        assertThat(output.path("prunedDocIds").get(0).asText()).isEqualTo("shared");
        assertThat(index.deletedAddresses).containsExactly(first);
        assertThat(index.addresses).containsExactly(second);
        assertThat(index.deleted).isEmpty();
    }

    @Test
    void pruneRefusesAnyScopeByName() {
        ReplayAction action = new ReplayAction(
                request -> ListDocumentsResponse.getDefaultInstance(),
                new RecordingSubmit(),
                new FakeIndex(RepoDocumentMapping.SUBJECT));
        ObjectNode input = MAPPER.createObjectNode();
        input.put("workflowName", "parse-and-index");
        input.put("mappingSubject", RepoDocumentMapping.SUBJECT);
        input.put("accountId", "acct");
        input.put("prune", true);
        input.put("graphAddressId", "ds-court");
        assertThatThrownBy(() -> dispatch(action, input))
                .isInstanceOf(ActionException.class)
                .hasMessageContaining("graphAddressId")
                .hasMessageContaining("prune");
    }

    @Test
    void withoutPruneNothingIsPrunedAndTheOutputReportsNone() throws Exception {
        FakeIndex index = new FakeIndex(RepoDocumentMapping.SUBJECT, "doc-stale");
        ReplayAction action = new ReplayAction(
                request -> ListDocumentsResponse.getDefaultInstance(),
                new RecordingSubmit(), index);
        ObjectNode input = MAPPER.createObjectNode();
        input.put("workflowName", "parse-and-index");
        input.put("mappingSubject", RepoDocumentMapping.SUBJECT);
        input.put("accountId", "acct");
        // The reply carries the shape the response declares, so a replay that reconciled
        // nothing reports nothing pruned rather than leaving the members out.
        ObjectNode output = dispatch(action, input);
        assertThat(output.path("pruned").asInt()).isZero();
        assertThat(output.path("prunedDocIds")).isEmpty();
        assertThat(index.deleted).isEmpty();
        assertThat(index.ids).containsExactly("doc-stale");
    }

    @Test
    void aReplayIdStampsDeterministicRunIdsSoResubmissionDeduplicates() throws Exception {
        RecordingSubmit first = new RecordingSubmit();
        ReplayAction replay = replay(
                request -> ListDocumentsResponse.newBuilder()
                        .addDocuments(document("doc-1"))
                        .addDocuments(document("doc-2"))
                        .build(),
                first);
        ObjectNode input = MAPPER.createObjectNode();
        input.put("workflowName", "parse-and-index");
        input.put("mappingSubject", RepoDocumentMapping.SUBJECT);
        input.put("accountId", "acct");
        input.put("replayId", "policy-change-2026-08");

        dispatch(replay, input);
        assertThat(first.submissions).hasSize(2);
        List<String> firstIds = first.submissions.stream()
                .map(envelope -> envelope.path("jobId").asText())
                .toList();
        // Distinct per document, well-formed uuids, and stable across a
        // resubmission of the same replay: submit-workflow's idempotency key
        // does the dedup.
        assertThat(firstIds).doesNotHaveDuplicates().allSatisfy(id ->
                assertThat(java.util.UUID.fromString(id)).isNotNull());

        RecordingSubmit second = new RecordingSubmit();
        replay = replay(
                request -> ListDocumentsResponse.newBuilder()
                        .addDocuments(document("doc-1"))
                        .addDocuments(document("doc-2"))
                        .build(),
                second);
        dispatch(replay, input);
        assertThat(second.submissions.stream()
                .map(envelope -> envelope.path("jobId").asText())
                .toList())
                .containsExactlyElementsOf(firstIds);
    }

    @Test
    void withoutAReplayIdSubmissionsCarryNoJobId() throws Exception {
        RecordingSubmit submit = new RecordingSubmit();
        ReplayAction replay = replay(
                request -> ListDocumentsResponse.newBuilder()
                        .addDocuments(document("doc-1"))
                        .build(),
                submit);
        ObjectNode input = MAPPER.createObjectNode();
        input.put("workflowName", "parse-and-index");
        input.put("mappingSubject", RepoDocumentMapping.SUBJECT);
        input.put("accountId", "acct");
        dispatch(replay, input);
        assertThat(submit.submissions.getFirst().has("jobId")).isFalse();
    }

    /**
     * Dispatches the way every surface does: through a catalog holding the verb, which is
     * where the request contract is checked.
     */
    private static ObjectNode dispatch(ProtoAction verb, ObjectNode input)
            throws ActionException {
        return ActionCatalog.defaults(ActionContext.create())
                .replace(verb).execute(verb.name(), input);
    }

}
