package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.CandidateReviewer.ReviewContext;
import ai.protomolt.proto.delegation.CandidateReviewer.ReviewDecision;
import ai.protomolt.proto.delegation.lifecycle.ArtifactEvidenceStore;
import ai.protomolt.proto.delegation.lifecycle.EvidenceAccessException;
import ai.protomolt.proto.delegation.lifecycle.RepositoryEvidenceStore;
import ai.protomolt.proto.delegation.lifecycle.RepositoryEvidenceStore.DocumentKey;
import ai.protomolt.proto.delegation.lifecycle.RepositoryEvidenceStore.PartExpectation;
import ai.protomolt.proto.delegation.lifecycle.RepositoryEvidenceStore.StoredDocument;
import ai.protomolt.proto.delegation.lifecycle.RepositoryEvidenceStore.StoredPart;
import ai.protomolt.proto.delegation.v1.AcceptanceCheck;
import ai.protomolt.proto.delegation.v1.CheckEvidence;
import ai.protomolt.proto.delegation.v1.CheckVerdict;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.grpc.workflow.v1.ArtifactReference;
import com.google.protobuf.Timestamp;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Verifies {@link ArtifactEvidenceVerifier} and {@link RepositoryEvidenceVerifier} accept valid
 * store-backed evidence and fail closed on missing, tampered, wrong-revision, or unauthorized
 * evidence without leaking secrets.
 */
class EvidenceVerifiersTest {

    private static final String TASK_ID = UUID.randomUUID().toString();
    private static final String WORKER = "verifier-worker";
    private static final String CHECK_NAME = "evidence-check";

    @Test
    void storeOutagesPropagateWithoutReturningARevisionRequest() throws Exception {
        var outage = new EvidenceAccessException(EvidenceAccessException.Reason.UNAVAILABLE, "offline");
        var candidate = context(candidateWithDummyArtifact());
        var artifacts = new ArtifactEvidenceVerifier(digest -> { throw outage; });
        assertThatThrownBy(() -> artifacts.review(candidate)).isSameAs(outage);
        var claim = new RepositoryEvidenceVerifier.DocumentClaim(
                DocumentKey.of("acct-1", "graph-1", "doc-42", 3L),
                List.of(new PartExpectation("core", "a".repeat(64), 15L)), CHECK_NAME);
        var repository = RepositoryEvidenceVerifier.expecting(key -> { throw outage; }, List.of(claim));
        assertThatThrownBy(() -> repository.review(candidate)).isSameAs(outage);
    }

    @Test
    void optionalArtifactsStillRequireSomethingToVerify() {
        var verifier = new ArtifactEvidenceVerifier(digest -> { throw new AssertionError(); }, false);
        assertThat(verifier.review(context(CompletionCandidate.newBuilder()
                .setAttempt(1).setRevision(1).build()))).isInstanceOf(ReviewDecision.Revise.class);
    }

    @Test
    void artifactVerifierAcceptsValidBytesAndDeniesMissingTamperedOrUnauthorized(@TempDir Path dir)
            throws Exception {
        byte[] payload = "verified test output report".getBytes(StandardCharsets.UTF_8);
        String digest = sha256(payload);
        Files.write(dir.resolve(digest), payload);

        ArtifactReference ref = ArtifactReference.newBuilder()
                .setSha256(digest)
                .setMediaType("text/plain")
                .setSizeBytes(payload.length)
                .build();

        ArtifactEvidenceStore store = new FileSystemArtifactEvidenceStore(dir);
        ArtifactEvidenceVerifier verifier = new ArtifactEvidenceVerifier(store);

        ReviewDecision accepted = verifier.review(context(candidateWith(ref)));
        assertThat(accepted).isInstanceOf(ReviewDecision.Accept.class);

        // Tamper with stored bytes on disk while keeping the filename digest.
        Files.writeString(dir.resolve(digest), "tampered content", StandardCharsets.UTF_8);
        ReviewDecision tampered = verifier.review(context(candidateWith(ref)));
        assertThat(tampered).isInstanceOf(ReviewDecision.Revise.class);
        assertThat(((ReviewDecision.Revise) tampered).feedback())
                .contains("SHA-256 integrity verification");

        // Missing artifact fails closed.
        String missingDigest = sha256("missing".getBytes(StandardCharsets.UTF_8));
        ArtifactReference missingRef = ref.toBuilder().setSha256(missingDigest).build();
        ReviewDecision missing = verifier.review(context(candidateWith(missingRef)));
        assertThat(missing).isInstanceOf(ReviewDecision.Revise.class);
        assertThat(((ReviewDecision.Revise) missing).feedback()).contains("not found");

        // Unauthorized digest fails closed without leaking any secret token.
        Files.write(dir.resolve(digest), payload);
        ArtifactEvidenceStore aclDeniedStore = new FileSystemArtifactEvidenceStore(
                dir, FileSystemArtifactEvidenceStore.DEFAULT_MAX_ARTIFACT_BYTES, d -> false);
        ReviewDecision unauthorized = new ArtifactEvidenceVerifier(aclDeniedStore)
                .review(context(candidateWith(ref)));
        assertThat(unauthorized).isInstanceOf(ReviewDecision.Revise.class);
        assertThat(((ReviewDecision.Revise) unauthorized).feedback())
                .contains("UNAUTHORIZED")
                .doesNotContain("Bearer")
                .doesNotContain("secret");
    }

    @Test
    void repositoryVerifierAcceptsMatchingRevisionAndDeniesTamperWrongRevisionAndUnauthorized()
            throws Exception {
        String coreDigest = sha256("core-part-bytes".getBytes(StandardCharsets.UTF_8));
        DocumentKey key = DocumentKey.of("acct-1", "graph-1", "doc-42", 3L);
        PartExpectation coreExpectation = new PartExpectation("core", coreDigest, 15L);
        RepositoryEvidenceVerifier.DocumentClaim claim =
                new RepositoryEvidenceVerifier.DocumentClaim(
                        key, List.of(coreExpectation), CHECK_NAME);

        // Valid stored document revision + part digest + byte length -> Accept.
        RepositoryEvidenceStore validStore = k -> new StoredDocument(
                k.accountId(), k.graphId(), k.graphAddressId(), k.docId(), 3L, false,
                Map.of("core", new StoredPart("core", true, coreDigest, 15L)));
        ReviewDecision accepted = RepositoryEvidenceVerifier.expecting(validStore, List.of(claim))
                .review(context(candidateWithDummyArtifact()));
        assertThat(accepted).isInstanceOf(ReviewDecision.Accept.class);

        // Wrong revision -> Revise.
        RepositoryEvidenceStore wrongRevStore = k -> new StoredDocument(
                k.accountId(), k.graphId(), k.graphAddressId(), k.docId(), 4L, false,
                Map.of("core", new StoredPart("core", true, coreDigest, 15L)));
        ReviewDecision wrongRev = RepositoryEvidenceVerifier.expecting(wrongRevStore, List.of(claim))
                .review(context(candidateWithDummyArtifact()));
        assertThat(wrongRev).isInstanceOf(ReviewDecision.Revise.class);
        assertThat(((ReviewDecision.Revise) wrongRev).feedback()).contains("revision mismatch");

        // Tampered part digest -> Revise.
        String wrongDigest = sha256("tampered".getBytes(StandardCharsets.UTF_8));
        RepositoryEvidenceStore tamperedStore = k -> new StoredDocument(
                k.accountId(), k.graphId(), k.graphAddressId(), k.docId(), 3L, false,
                Map.of("core", new StoredPart("core", true, wrongDigest, 15L)));
        ReviewDecision tampered = RepositoryEvidenceVerifier.expecting(tamperedStore, List.of(claim))
                .review(context(candidateWithDummyArtifact()));
        assertThat(tampered).isInstanceOf(ReviewDecision.Revise.class);
        assertThat(((ReviewDecision.Revise) tampered).feedback())
                .contains("SHA-256 verification");

        // Unauthorized store failure -> Revise with sanitized message and zero secret leakage.
        RepositoryEvidenceStore deniedStore = k -> {
            throw new EvidenceAccessException(EvidenceAccessException.Reason.UNAUTHORIZED,
                    "access to referenced repository document was denied");
        };
        ReviewDecision denied = RepositoryEvidenceVerifier.expecting(deniedStore, List.of(claim))
                .review(context(candidateWithDummyArtifact()));
        assertThat(denied).isInstanceOf(ReviewDecision.Revise.class);
        assertThat(((ReviewDecision.Revise) denied).feedback())
                .contains("UNAUTHORIZED")
                .doesNotContain("token")
                .doesNotContain("password");
    }

    private static ReviewContext context(CompletionCandidate candidate) {
        TaskSpec spec = TaskSpec.newBuilder()
                .setObjective("verify evidence")
                .addRequiredChecks(AcceptanceCheck.newBuilder()
                        .setName(CHECK_NAME).setDescription("evidence verified"))
                .build();
        return new ReviewContext(TASK_ID, WORKER, spec, candidate);
    }

    private static CompletionCandidate candidateWithDummyArtifact() throws Exception {
        return candidateWith(ArtifactReference.newBuilder()
                .setSha256(sha256("dummy".getBytes(StandardCharsets.UTF_8)))
                .setMediaType("text/plain")
                .setSizeBytes(5)
                .build());
    }

    private static CompletionCandidate candidateWith(ArtifactReference ref) {
        return CompletionCandidate.newBuilder()
                .setAttempt(1)
                .setRevision(1)
                .setSummary("produced verified output")
                .addEvidence(CheckEvidence.newBuilder()
                        .setCheckName(CHECK_NAME)
                        .setVerdict(CheckVerdict.CHECK_VERDICT_PASSED)
                        .setRanAt(Timestamp.newBuilder().setSeconds(1_700_000_000L))
                        .setDetail("passed"))
                .addArtifacts(ref)
                .build();
    }

    private static String sha256(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }
}
