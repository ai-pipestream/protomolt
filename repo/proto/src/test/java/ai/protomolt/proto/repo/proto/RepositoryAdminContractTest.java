package ai.protomolt.proto.repo.proto;

import static org.assertj.core.api.Assertions.assertThat;

import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.http.jsonschema.ProtoJsonSchemaGenerator;
import ai.protomolt.proto.repo.admin.v1.GetOutboxSummaryRequest;
import ai.protomolt.proto.repo.admin.v1.GetOutboxSummaryResponse;
import ai.protomolt.proto.repo.admin.v1.InstallWriterGrantRequest;
import ai.protomolt.proto.repo.admin.v1.InstallWriterGrantResponse;
import ai.protomolt.proto.repo.admin.v1.IntakeGrantScope;
import ai.protomolt.proto.repo.admin.v1.ListRecentOperationOutcomesRequest;
import ai.protomolt.proto.repo.admin.v1.ListRecentOperationOutcomesResponse;
import ai.protomolt.proto.repo.admin.v1.ListWriterCredentialsRequest;
import ai.protomolt.proto.repo.admin.v1.ListWriterCredentialsResponse;
import ai.protomolt.proto.repo.admin.v1.ListWriterGrantsRequest;
import ai.protomolt.proto.repo.admin.v1.ListWriterGrantsResponse;
import ai.protomolt.proto.repo.admin.v1.ListedOperationOutcome;
import ai.protomolt.proto.repo.admin.v1.ListedWriterCredential;
import ai.protomolt.proto.repo.admin.v1.ListedWriterGrant;
import ai.protomolt.proto.repo.admin.v1.OperationOutcomeFilter;
import ai.protomolt.proto.repo.admin.v1.RegisterWriterCredentialRequest;
import ai.protomolt.proto.repo.admin.v1.RegisterWriterCredentialResponse;
import ai.protomolt.proto.repo.admin.v1.RevokeWriterCredentialRequest;
import ai.protomolt.proto.repo.admin.v1.RevokeWriterCredentialResponse;
import ai.protomolt.proto.repo.admin.v1.RevokeWriterGrantRequest;
import ai.protomolt.proto.repo.admin.v1.RevokeWriterGrantResponse;
import ai.protomolt.proto.repo.admin.v1.RotateWriterCredentialRequest;
import ai.protomolt.proto.repo.admin.v1.RotateWriterCredentialResponse;
import ai.protomolt.proto.repo.admin.v1.StepGrantScope;
import ai.protomolt.proto.repo.admin.v1.WriterCredentialRef;
import ai.protomolt.proto.repo.admin.v1.WriterGrantSpec;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.RecordedOutcome;
import ai.protomolt.proto.repo.v2.RejectionReason;
import ai.protomolt.proto.repo.v2.SaveRejection;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.protovalidate.ProtovalidateRuleSource;
import ai.protomolt.proto.validate.source.ProtomoltRuleSource;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.Any;
import com.google.protobuf.Duration;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Dual-dialect validation fixtures for {@code ai.protomolt.proto.repo.admin.v1}, exercising both
 * house {@code validate.v1} and portable {@code buf.validate} rules on generated and dynamic
 * messages.
 */
class RepositoryAdminContractTest {

    private static final ProtoValidator HOUSE_VALIDATOR =
            ProtoValidator.create(List.of(new ProtomoltRuleSource()));
    private static final ProtoValidator PROTOVALIDATE_VALIDATOR =
            ProtoValidator.create(List.of(new ProtovalidateRuleSource()));
    private static final String CRED_UUID = "123e4567-e89b-12d3-a456-426614174000";
    private static final String SHA_64 = "a".repeat(64);
    private static final Timestamp TIME =
            Timestamp.newBuilder().setSeconds(1_760_000_000L).setNanos(123_000).build();

    private static WriterGrantSpec intakeGrant() {
        return WriterGrantSpec.newBuilder()
                .setGrantId("grant-intake-1")
                .setAccountId("tenant-alpha")
                .setCredential(WriterCredentialRef.newBuilder()
                        .setIssuer("connector-fleet")
                        .setCredentialId(CRED_UUID))
                .setIntake(IntakeGrantScope.newBuilder()
                        .setDatasourceId("ds-s3")
                        .setConnectorId("conn-1"))
                .setAllowCreate(true)
                .build();
    }

    private static WriterGrantSpec stepGrant() {
        return WriterGrantSpec.newBuilder()
                .setGrantId("grant-step-1")
                .setAccountId("tenant-alpha")
                .setCredential(WriterCredentialRef.newBuilder()
                        .setIssuer("pipeline-workers")
                        .setCredentialId(CRED_UUID))
                .setStep(StepGrantScope.newBuilder()
                        .setModuleId("grparse-tika")
                        .setNodeId("node-east-1"))
                .addOpaqueTypeUrls("type.googleapis.com/vendor.opaque.v1.RawState")
                .build();
    }

    private static ListedWriterCredential listedCredential() {
        return ListedWriterCredential.newBuilder()
                .setIssuer("connector-fleet")
                .setCredentialId(CRED_UUID)
                .setGeneration(2L)
                .setPrincipal("s3-crawler-alpha")
                .setRevoked(false)
                .build();
    }

    private static void checkBothDialects(Message value, boolean expected) throws Exception {
        for (ProtoValidator validator : List.of(HOUSE_VALIDATOR, PROTOVALIDATE_VALIDATOR)) {
            for (Message candidate : List.of(
                    value,
                    DynamicMessage.parseFrom(value.getDescriptorForType(), value.toByteString()))) {
                var result = validator.validate(candidate);
                assertThat(result.valid())
                        .as("%s violations: %s",
                                candidate.getDescriptorForType().getName(),
                                result.violations())
                        .isEqualTo(expected);
            }
        }
    }

    @Test
    void writerGrantSpecsAndRequestsEnforceScopeUuidAndOpaqueRulesInBothDialects() throws Exception {
        WriterGrantSpec validIntake = intakeGrant();
        WriterGrantSpec validStep = stepGrant();
        checkBothDialects(validIntake, true);
        checkBothDialects(validStep, true);
        checkBothDialects(
                validIntake.toBuilder()
                        .setIntake(validIntake.getIntake().toBuilder().clearConnectorId())
                        .build(),
                true);
        checkBothDialects(
                validStep.toBuilder()
                        .setStep(validStep.getStep().toBuilder().clearNodeId())
                        .build(),
                true);

        // Missing scope, intake with opaque types, duplicate opaque types, bad UUID, blank fields.
        checkBothDialects(validIntake.toBuilder().clearScope().build(), false);
        checkBothDialects(
                validIntake.toBuilder()
                        .addOpaqueTypeUrls("type.googleapis.com/vendor.opaque.v1.RawState")
                        .build(),
                false);
        checkBothDialects(
                validStep.toBuilder()
                        .addOpaqueTypeUrls("type.googleapis.com/vendor.opaque.v1.RawState")
                        .build(),
                false);
        checkBothDialects(validIntake.toBuilder().setGrantId(" ").build(), false);
        checkBothDialects(validIntake.toBuilder().setAccountId("").build(), false);
        checkBothDialects(validIntake.toBuilder().clearCredential().build(), false);
        checkBothDialects(
                validIntake.toBuilder()
                        .setCredential(WriterCredentialRef.newBuilder()
                                .setIssuer(" ")
                                .setCredentialId(CRED_UUID))
                        .build(),
                false);
        checkBothDialects(
                validIntake.toBuilder()
                        .setCredential(WriterCredentialRef.newBuilder()
                                .setIssuer("connector-fleet")
                                .setCredentialId("not-a-uuid"))
                        .build(),
                false);
        checkBothDialects(
                validIntake.toBuilder()
                        .setIntake(IntakeGrantScope.newBuilder().setDatasourceId("ds").setConnectorId(" "))
                        .build(),
                false);

        ListedWriterGrant listed = ListedWriterGrant.newBuilder()
                .setGrant(validIntake)
                .setSnapshotSha256(SHA_64)
                .setRevoked(true)
                .build();
        checkBothDialects(listed, true);
        checkBothDialects(listed.toBuilder().setSnapshotSha256("not-hex").build(), false);
        checkBothDialects(listed.toBuilder().clearGrant().build(), false);

        checkBothDialects(InstallWriterGrantRequest.newBuilder().setGrant(validIntake).build(), true);
        checkBothDialects(InstallWriterGrantRequest.getDefaultInstance(), false);
        checkBothDialects(InstallWriterGrantResponse.newBuilder().setGrant(listed).build(), true);

        RevokeWriterGrantRequest validRevoke = RevokeWriterGrantRequest.newBuilder()
                .setAccountId("tenant-alpha")
                .setGrantId("grant-intake-1")
                .build();
        checkBothDialects(validRevoke, true);
        checkBothDialects(validRevoke.toBuilder().setAccountId(" ").build(), false);
        checkBothDialects(validRevoke.toBuilder().setGrantId("").build(), false);
        checkBothDialects(RevokeWriterGrantResponse.newBuilder().setGrant(listed).build(), true);

        ListWriterGrantsRequest validList = ListWriterGrantsRequest.newBuilder()
                .setAccountId("tenant-alpha")
                .setPageSize(100)
                .setPageToken("tok-1")
                .build();
        checkBothDialects(validList, true);
        checkBothDialects(validList.toBuilder().setPageSize(0).clearPageToken().build(), true);
        checkBothDialects(validList.toBuilder().setPageSize(1000).build(), true);
        checkBothDialects(validList.toBuilder().setPageSize(-1).build(), false);
        checkBothDialects(validList.toBuilder().setPageSize(1001).build(), false);
        checkBothDialects(validList.toBuilder().setPageToken("a".repeat(8193)).build(), false);
        checkBothDialects(
                ListWriterGrantsResponse.newBuilder().addGrants(listed).setNextPageToken("tok-2").build(),
                true);
    }

    @Test
    void writerCredentialMessagesValidateInBothDialects() throws Exception {
        ListedWriterCredential cred = listedCredential();
        checkBothDialects(cred, true);
        checkBothDialects(cred.toBuilder().setGeneration(0L).build(), false);
        checkBothDialects(cred.toBuilder().setCredentialId("bad-uuid").build(), false);
        checkBothDialects(cred.toBuilder().setIssuer("x".repeat(129)).build(), false);
        checkBothDialects(cred.toBuilder().setPrincipal(" ").build(), false);

        ListWriterCredentialsRequest validList = ListWriterCredentialsRequest.newBuilder()
                .setIssuer("connector-fleet")
                .setPageSize(50)
                .build();
        checkBothDialects(validList, true);
        checkBothDialects(validList.toBuilder().setIssuer(" ").build(), false);
        checkBothDialects(validList.toBuilder().setPageSize(1001).build(), false);
        checkBothDialects(ListWriterCredentialsResponse.newBuilder().addCredentials(cred).build(), true);

        RegisterWriterCredentialRequest validReg = RegisterWriterCredentialRequest.newBuilder()
                .setIssuer("connector-fleet")
                .setCredentialId(CRED_UUID)
                .setPrincipal("s3-crawler-alpha")
                .build();
        checkBothDialects(validReg, true);
        checkBothDialects(validReg.toBuilder().setCredentialId("bad").build(), false);
        checkBothDialects(validReg.toBuilder().setPrincipal("   ").build(), false);
        checkBothDialects(RegisterWriterCredentialResponse.newBuilder().setCredential(cred).build(), true);

        RotateWriterCredentialRequest validRot = RotateWriterCredentialRequest.newBuilder()
                .setIssuer("connector-fleet")
                .setCredentialId(CRED_UUID)
                .build();
        checkBothDialects(validRot, true);
        checkBothDialects(validRot.toBuilder().setCredentialId("").build(), false);
        checkBothDialects(RotateWriterCredentialResponse.newBuilder().setCredential(cred).build(), true);

        RevokeWriterCredentialRequest validRev = RevokeWriterCredentialRequest.newBuilder()
                .setIssuer("connector-fleet")
                .setCredentialId(CRED_UUID)
                .build();
        checkBothDialects(validRev, true);
        checkBothDialects(validRev.toBuilder().setIssuer("").build(), false);
        checkBothDialects(RevokeWriterCredentialResponse.newBuilder().setCredential(cred).build(), true);
    }

    @Test
    void outcomeListingAndOutboxSummaryEnforceFilterAndConsistencyRulesInBothDialects()
            throws Exception {
        ListRecentOperationOutcomesRequest validOutcomesReq =
                ListRecentOperationOutcomesRequest.newBuilder()
                        .setAccountId("tenant-alpha")
                        .setFilter(OperationOutcomeFilter.OPERATION_OUTCOME_FILTER_REJECTED)
                        .setPageSize(25)
                        .build();
        checkBothDialects(validOutcomesReq, true);
        checkBothDialects(validOutcomesReq.toBuilder().setFilterValue(0).build(), true);
        checkBothDialects(validOutcomesReq.toBuilder().setFilterValue(99).build(), false);
        checkBothDialects(validOutcomesReq.toBuilder().setPageSize(1001).build(), false);
        checkBothDialects(validOutcomesReq.toBuilder().setAccountId(" ").build(), false);

        RecordedOutcome rejection = RecordedOutcome.newBuilder()
                .setRejection(SaveRejection.newBuilder()
                        .setReason(RejectionReason.REJECTION_REASON_VALIDATION_FAILED)
                        .setMessage("missing title"))
                .setRecordedAt(TIME)
                .build();
        ListedOperationOutcome listedOutcome = ListedOperationOutcome.newBuilder()
                .setAccountId("tenant-alpha")
                .setOperationId("op-101")
                .setIntentSha256(SHA_64)
                .setOutcome(rejection)
                .setRecordedAt(TIME)
                .setTargetAddress(NodeAddress.newBuilder()
                        .setAccountId("tenant-alpha")
                        .setGraphId("intake:tenant-alpha")
                        .setGraphAddressId("ds-s3")
                        .setDocId("doc-101"))
                .setTargetCreate(true)
                .build();
        checkBothDialects(listedOutcome, true);
        checkBothDialects(listedOutcome.toBuilder().setIntentSha256("bad").build(), false);
        checkBothDialects(listedOutcome.toBuilder().clearOutcome().build(), false);
        checkBothDialects(listedOutcome.toBuilder().clearRecordedAt().build(), false);
        checkBothDialects(
                ListRecentOperationOutcomesResponse.newBuilder().addOutcomes(listedOutcome).build(),
                true);

        checkBothDialects(GetOutboxSummaryRequest.newBuilder().setAccountId("tenant-alpha").build(), true);
        checkBothDialects(GetOutboxSummaryRequest.newBuilder().setAccountId(" ").build(), false);

        GetOutboxSummaryResponse emptyOutbox = GetOutboxSummaryResponse.newBuilder()
                .setAccountId("tenant-alpha")
                .setPendingCount(0L)
                .setObservedAt(TIME)
                .setRelayLag(Duration.newBuilder().setSeconds(0))
                .build();
        checkBothDialects(emptyOutbox, true);
        checkBothDialects(emptyOutbox.toBuilder().setOldestPendingAt(TIME).build(), false);

        GetOutboxSummaryResponse pendingOutbox = emptyOutbox.toBuilder()
                .setPendingCount(4L)
                .setOldestPendingAt(TIME)
                .setRelayLag(Duration.newBuilder().setSeconds(18))
                .build();
        checkBothDialects(pendingOutbox, true);
        checkBothDialects(pendingOutbox.toBuilder().clearOldestPendingAt().build(), false);
        checkBothDialects(pendingOutbox.toBuilder().setPendingCount(-1L).build(), false);
        checkBothDialects(
                pendingOutbox.toBuilder()
                        .setRelayLag(Duration.newBuilder().setSeconds(-1))
                        .build(),
                false);
    }

    @Test
    void jsonSchemaProjectionAndTypeIdentitiesRemainStable() {
        var schema = new ObjectMapper().valueToTree(
                ProtoJsonSchemaGenerator.create().generateRooted(WriterGrantSpec.getDescriptor()));
        assertThat(schema.path("required").toString())
                .contains("grantId", "accountId", "credential");
        assertThat(schema.path("x-protomolt-cel").toString())
                .contains("repo_admin.grant.scope_required", "repo_admin.grant.opaque_step_only");
        assertThat(Any.pack(intakeGrant()).getTypeUrl())
                .isEqualTo("type.googleapis.com/ai.protomolt.proto.repo.admin.v1.WriterGrantSpec");
        assertThat(DescriptorFingerprints.fingerprintOf(GetOutboxSummaryResponse.getDescriptor()))
                .hasSize(64);
    }
}
