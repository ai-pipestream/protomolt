package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.receipt.v1.ExportDelegationWorkRecordRequest;
import ai.protomolt.proto.delegation.receipt.v1.ExportDelegationWorkRecordResponse;
import ai.protomolt.proto.delegation.v1.CommitReference;
import ai.protomolt.proto.delegation.v1.RoutingContractMetadata;
import ai.protomolt.proto.delegation.storage.v1.EncryptedRepositoryState;
import ai.protomolt.proto.delegation.storage.v1.RepositoryStateEncryptionAlgorithm;
import ai.protomolt.proto.delegation.v1.AutoReofferPolicy;
import ai.protomolt.proto.delegation.v1.CandidateReviewIdentity;
import ai.protomolt.proto.delegation.v1.OfferTaskRequest;
import ai.protomolt.proto.delegation.v1.RequestBinding;
import ai.protomolt.proto.delegation.v1.ReviewStarted;
import ai.protomolt.proto.delegation.v1.RoutingPolicy;
import ai.protomolt.proto.delegation.v1.WorkspaceResourceLimits;
import ai.protomolt.proto.delegation.v1.WorkspaceTaskResult;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.model.FieldConstraints;
import ai.protomolt.proto.validate.protovalidate.ProtovalidateRuleSource;
import ai.protomolt.proto.validate.source.ProtomoltRuleSource;
import com.google.protobuf.ByteString;
import com.google.protobuf.Duration;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import com.google.protobuf.util.Timestamps;
import java.util.List;
import org.junit.jupiter.api.Test;

import static ai.protomolt.proto.delegation.DelegationFixtures.TASK;
import static ai.protomolt.proto.delegation.DelegationFixtures.WORKER;
import static ai.protomolt.proto.delegation.DelegationFixtures.spec;
import static org.assertj.core.api.Assertions.assertThat;

class DelegationDialectTest {
    private static final ProtomoltRuleSource HOUSE = new ProtomoltRuleSource();
    private static final ProtovalidateRuleSource BUF = new ProtovalidateRuleSource();

    @Test
    void everyAnnotatedDelegationFieldAndMessageHasBothDialects() {
        for (var root : List.of(RequestBinding.getDescriptor(), OfferTaskRequest.getDescriptor(),
                ReviewStarted.getDescriptor(), RoutingPolicy.getDescriptor(),
                WorkspaceResourceLimits.getDescriptor(), EncryptedRepositoryState.getDescriptor(),
                ExportDelegationWorkRecordRequest.getDescriptor())) {
            for (var message : root.getFile().getMessageTypes()) {
                assertThat(BUF.messageConstraints(message).isPresent()).as(message.getFullName())
                        .isEqualTo(HOUSE.messageConstraints(message).isPresent());
                for (var field : message.getFields()) {
                    assertThat(BUF.fieldConstraints(field).isPresent()).as(field.getFullName())
                            .isEqualTo(HOUSE.fieldConstraints(field).isPresent());
                    for (var rules : List.of(HOUSE, BUF)) {
                        rules.fieldConstraints(field).ifPresent(c -> checkNoPattern(field.getFullName(), c));
                    }
                }
            }
        }
    }

    private static void checkNoPattern(String name, FieldConstraints constraints) {
        constraints.string().ifPresent(s -> assertThat(s.pattern()).as(name).isEmpty());
        constraints.repeated().flatMap(r -> r.items()).ifPresent(item -> checkNoPattern(name, item));
        constraints.map().flatMap(m -> m.keys()).ifPresent(key -> checkNoPattern(name, key));
        constraints.map().flatMap(m -> m.values()).ifPresent(value -> checkNoPattern(name, value));
    }

    @Test
    void bothDialectsCheckGeneratedAndDynamicRequestsIndependently() throws Exception {
        var binding = RequestBinding.newBuilder().setPrincipal("operator")
                .setProcessAuthority(true).setScope(WORKER).setOperation("delegation-offer")
                .setIdempotencyKey("sidecar:turn/1._-").setRequestSha256("a".repeat(64)).build();
        var offer = OfferTaskRequest.newBuilder().setWorkerId(WORKER).setSpec(spec("build"))
                .setIdempotencyKey("K".repeat(128)).build();
        var policy = AutoReofferPolicy.newBuilder().setMaxAttempt(1024)
                .setResumeWindow(Duration.newBuilder().setSeconds(604800)).build();
        var limits = WorkspaceResourceLimits.newBuilder().setMaxOutputBytes(16777216)
                .setTimeout(Duration.newBuilder().setNanos(1)).build();
        var result = WorkspaceTaskResult.newBuilder().setResponseText("done")
                .setModelUsed("model:v1/base").build();
        var receipt = ExportDelegationWorkRecordRequest.newBuilder().setTaskId(TASK).build();
        var review = ReviewStarted.newBuilder().setStartedAt(Timestamps.fromSeconds(1))
                .setDeadline(Timestamps.fromSeconds(3601))
                .setIdentity(CandidateReviewIdentity.newBuilder().setTaskId(TASK).setWorkerId(WORKER)
                        .setAttempt(1).setRevision(1).setInvocationId("00000000-0000-4000-8000-000000000002")
                        .setOfferEntrySha256("a".repeat(64)).setCandidateEntrySha256("b".repeat(64))).build();
        var envelope = EncryptedRepositoryState.newBuilder().setFormatVersion(1)
                .setAlgorithm(RepositoryStateEncryptionAlgorithm.REPOSITORY_STATE_ENCRYPTION_ALGORITHM_AES_256_GCM)
                .setKeyRef("env:DELEGATION_KEY").setNonce(ByteString.copyFrom(new byte[12]))
                .setCiphertext(ByteString.copyFromUtf8("encrypted")).setPlaintextSha256("a".repeat(64))
                .setSavedAt(Timestamps.fromSeconds(1)).setContentType("application/x-protobuf").build();
        for (var rules : List.of(HOUSE, BUF)) {
            var validator = ProtoValidator.create(List.of(rules));
            for (var valid : List.of(binding, offer, offer.toBuilder().clearIdempotencyKey().build(),
                    policy, limits, result, receipt, review, envelope)) {
                check(validator, valid, true);
            }
            for (var invalid : List.of(
                    binding.toBuilder().clearPrincipal().build(),
                    binding.toBuilder().setPrincipal("").build(),
                    binding.toBuilder().setRequestSha256("A".repeat(64)).build(),
                    binding.toBuilder().setIdempotencyKey("/bad").build(),
                    offer.toBuilder().setIdempotencyKey("K".repeat(129)).build(),
                    offer.toBuilder().setIdempotencyKey("bad key").build(),
                    offer.toBuilder().setWorkerId("a--b").build(),
                    offer.toBuilder().setLeaseSeconds(86401).build(),
                    policy.toBuilder().setMaxAttempt(1).build(),
                    policy.toBuilder().setResumeWindow(Duration.newBuilder()
                            .setSeconds(604800).setNanos(1)).build(),
                    limits.toBuilder().setMaxOutputBytes(16777217).build(),
                    limits.toBuilder().clearTimeout().build(),
                    result.toBuilder().setModelUsed("bad model").build(),
                    receipt.toBuilder().addMaskClasses("pii").build(),
                    review.toBuilder().setIdentity(review.getIdentity().toBuilder()
                            .setInvocationId("AAAAAAAA-0000-4000-8000-000000000002")).build(),
                    envelope.toBuilder().setKeyRef("env:1key").build(),
                    envelope.toBuilder().setKeyRef("env:S:K").build(),
                    envelope.toBuilder().setKeyRef("a".repeat(33) + ":K").build(),
                    review.toBuilder().setDeadline(Timestamps.fromSeconds(3602)).build(),
                    review.toBuilder().setRetryId(review.getIdentity().getInvocationId()).build(),
                    envelope.toBuilder().setNonce(ByteString.copyFrom(new byte[11])).build(),
                    envelope.toBuilder().setNonce(ByteString.copyFrom(new byte[13])).build(),
                    envelope.toBuilder().setAlgorithmValue(0).build())) {
                check(validator, invalid, false);
            }
        }
    }

    @Test
    void portableFormatsMatchTheNativeRulesAtTheirBoundaries() throws Exception {
        var receipt = ExportDelegationWorkRecordResponse.newBuilder()
                .setRecordId("task.1_a-b").setRecordBase64("YQ==").setTranscriptBase64("YWI")
                .setManifestDigest("a".repeat(64)).build();
        var commit = CommitReference.newBuilder().setRepository("repo").setCommit("a".repeat(40)).build();
        var contract = RoutingContractMetadata.newBuilder().setTypeName("_a.B2").build();
        var offer = OfferTaskRequest.newBuilder().setWorkerId("a".repeat(128))
                .setSpec(spec("test")).setIdempotencyKey("offer-req:1").build();
        for (var rules : List.of(HOUSE, BUF)) {
            var validator = ProtoValidator.create(List.of(rules));
            for (var valid : List.of(receipt, commit, contract, offer,
                    receipt.toBuilder().setTranscriptBase64("YWFh".repeat(4096)).build())) {
                check(validator, valid, true);
            }
            for (String invalid : List.of("a..b", "a-_b", "A", "_x", "x.", "a".repeat(129))) {
                check(validator, offer.toBuilder().setWorkerId(invalid).build(), false);
            }
            for (String invalid : List.of("A", "AB=", "=A==", "AA=A", "A===", "A?==", "😀==")) {
                check(validator, receipt.toBuilder().setRecordBase64(invalid).build(), false);
            }
            for (String invalid : List.of(".a", "a.", "a..b", "a.1x", "na-me", "é")) {
                check(validator, contract.toBuilder().setTypeName(invalid).build(), false);
            }
            for (String invalid : List.of("", "a".repeat(63), "g".repeat(64), "A".repeat(64))) {
                check(validator, receipt.toBuilder().setManifestDigest(invalid).build(), false);
            }
            check(validator, commit.toBuilder().setCommit("F".repeat(40)).build(), false);
        }
    }

    private static void check(ProtoValidator validator, Message message, boolean valid)
            throws Exception {
        var dynamic = DynamicMessage.parseFrom(message.getDescriptorForType(), message.toByteString());
        for (Message value : List.of(message, dynamic)) {
            var result = validator.validate(value);
            assertThat(result.valid()).as("%s %s", value, result.violations()).isEqualTo(valid);
        }
    }
}
