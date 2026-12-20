package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.contract.DeliverableContracts;
import ai.protomolt.proto.delegation.lifecycle.EvidenceAccessException;
import ai.protomolt.proto.delegation.lifecycle.RepositoryEvidenceStore;
import ai.protomolt.proto.delegation.lifecycle.RepositoryEvidenceStore.DocumentKey;
import ai.protomolt.proto.delegation.lifecycle.RepositoryEvidenceStore.PartExpectation;
import ai.protomolt.proto.delegation.lifecycle.RepositoryEvidenceStore.StoredDocument;
import ai.protomolt.proto.delegation.lifecycle.RepositoryEvidenceStore.StoredPart;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Function;

/**
 * Store-backed {@link CandidateReviewer} verifying repository document revisions, part existence,
 * part SHA-256 digests, part byte lengths, and deliverable contract bindings.
 *
 * <p>Fails closed on missing, tombstoned, wrong-revision, tampered, or unauthorized repository
 * evidence with sanitized revision feedback and zero credential leakage.</p>
 */
public final class RepositoryEvidenceVerifier implements CandidateReviewer {

    /** One repository document and part verification claim tied to a completion candidate. */
    public record DocumentClaim(DocumentKey key, List<PartExpectation> requiredParts,
                                String checkName) {
        public DocumentClaim {
            Objects.requireNonNull(key, "key");
            requiredParts = List.copyOf(Objects.requireNonNull(requiredParts, "requiredParts"));
            checkName = checkName == null ? "" : checkName;
        }
    }

    private final RepositoryEvidenceStore store;
    private final Function<ReviewContext, List<DocumentClaim>> claimExtractor;

    /** Creates a repository verifier with a dynamic per-candidate claim extractor. */
    public RepositoryEvidenceVerifier(RepositoryEvidenceStore store,
                                      Function<ReviewContext, List<DocumentClaim>> claimExtractor) {
        this.store = Objects.requireNonNull(store, "store");
        this.claimExtractor = Objects.requireNonNull(claimExtractor, "claimExtractor");
    }

    /** Creates a repository verifier asserting a fixed list of expected document claims. */
    public static RepositoryEvidenceVerifier expecting(RepositoryEvidenceStore store,
                                                       List<DocumentClaim> claims) {
        List<DocumentClaim> immutable = List.copyOf(Objects.requireNonNull(claims, "claims"));
        return new RepositoryEvidenceVerifier(store, context -> immutable);
    }

    @Override
    public ReviewDecision review(ReviewContext context) {
        Objects.requireNonNull(context, "context");
        List<String> failures = new ArrayList<>();
        Set<String> failedChecks = new LinkedHashSet<>();

        verifyDeliverableContract(context, failures);

        List<DocumentClaim> claims = claimExtractor.apply(context);
        if (claims == null || claims.isEmpty()) {
            failures.add("no repository document claims were supplied for verification");
            addAllRequiredChecks(context, failedChecks);
        } else {
            for (DocumentClaim claim : claims) {
                verifyClaim(context, claim, failures, failedChecks);
            }
        }

        if (!failures.isEmpty()) {
            if (failedChecks.isEmpty()) {
                addAllRequiredChecks(context, failedChecks);
            }
            return ReviewDecision.revise(
                    "repository evidence verification failed: " + String.join("; ", failures),
                    List.copyOf(failedChecks));
        }
        return ReviewDecision.accept("verified " + claims.size()
                + " repository document revision(s) and part digests");
    }

    private void verifyClaim(ReviewContext context, DocumentClaim claim,
                             List<String> failures, Set<String> failedChecks) {
        DocumentKey key = claim.key();
        StoredDocument stored;
        try {
            stored = store.fetchDocument(key);
        } catch (EvidenceAccessException e) {
            if (e.reason() == EvidenceAccessException.Reason.UNAVAILABLE) {
                throw e;
            }
            failures.add("document '" + key.docId() + "' rev " + key.expectedRevision()
                    + " denied (" + e.reason() + "): " + e.getMessage());
            recordFailedCheck(context, claim, failedChecks);
            return;
        }
        if (stored.tombstone()) {
            failures.add("document '" + key.docId() + "' rev " + key.expectedRevision()
                    + " is a tombstone");
            recordFailedCheck(context, claim, failedChecks);
            return;
        }
        if (stored.revision() != key.expectedRevision()) {
            failures.add("document '" + key.docId() + "' revision mismatch (expected "
                    + key.expectedRevision() + ", actual " + stored.revision() + ")");
            recordFailedCheck(context, claim, failedChecks);
            return;
        }
        for (PartExpectation part : claim.requiredParts()) {
            StoredPart actual = stored.parts().get(part.partName());
            if (actual == null || !actual.present()) {
                failures.add("document '" + key.docId() + "' missing part '"
                        + part.partName() + "'");
                recordFailedCheck(context, claim, failedChecks);
                continue;
            }
            if (!part.expectedSha256().isEmpty()
                    && !part.expectedSha256().equals(actual.sha256())) {
                failures.add("document '" + key.docId() + "' part '" + part.partName()
                        + "' failed SHA-256 verification");
                recordFailedCheck(context, claim, failedChecks);
            }
            if (part.expectedSizeBytes() > 0 && part.expectedSizeBytes() != actual.sizeBytes()) {
                failures.add("document '" + key.docId() + "' part '" + part.partName()
                        + "' byte length mismatch (expected " + part.expectedSizeBytes()
                        + ", actual " + actual.sizeBytes() + ")");
                recordFailedCheck(context, claim, failedChecks);
            }
        }
    }

    private static void verifyDeliverableContract(ReviewContext context, List<String> failures) {
        if (!context.spec().hasContract()) {
            return;
        }
        if (!context.candidate().hasResult()) {
            failures.add("candidate is missing required typed deliverable result");
            return;
        }
        List<String> violations = DeliverableContracts.check(
                context.spec().getContract(), context.candidate().getResult());
        if (!violations.isEmpty()) {
            failures.add("deliverable contract binding failed: "
                    + String.join(", ", violations));
        }
    }

    private static void recordFailedCheck(ReviewContext context, DocumentClaim claim,
                                          Set<String> failedChecks) {
        if (!claim.checkName().isEmpty()) {
            failedChecks.add(claim.checkName());
        } else {
            addAllRequiredChecks(context, failedChecks);
        }
    }

    private static void addAllRequiredChecks(ReviewContext context, Set<String> target) {
        context.spec().getRequiredChecksList().forEach(c -> target.add(c.getName()));
    }
}
