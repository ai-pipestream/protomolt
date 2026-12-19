package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.contract.DeliverableContracts;
import ai.protomolt.proto.delegation.lifecycle.ArtifactEvidenceStore;
import ai.protomolt.proto.delegation.lifecycle.EvidenceAccessException;
import ai.protomolt.proto.delegation.v1.CheckEvidence;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.grpc.workflow.v1.ArtifactReference;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Store-backed {@link CandidateReviewer} verifying every referenced artifact's presence, live
 * SHA-256 checksum, byte length, media type, and optional deliverable contract binding.
 *
 * <p>Fails closed with sanitized revision feedback on missing, tampered, wrong-length, or
 * unauthorized artifacts without exposing credentials or internal store internals.</p>
 */
public final class ArtifactEvidenceVerifier implements CandidateReviewer {

    private final ArtifactEvidenceStore store;
    private final boolean requireAtLeastOneArtifact;

    /** Creates an artifact verifier that verifies all candidate and check-evidence artifacts. */
    public ArtifactEvidenceVerifier(ArtifactEvidenceStore store) {
        this(store, true);
    }

    /** Creates an artifact verifier with configurable requirement for at least one artifact ref. */
    public ArtifactEvidenceVerifier(ArtifactEvidenceStore store,
                                    boolean requireAtLeastOneArtifact) {
        this.store = Objects.requireNonNull(store, "store");
        this.requireAtLeastOneArtifact = requireAtLeastOneArtifact;
    }

    @Override
    public ReviewDecision review(ReviewContext context) {
        Objects.requireNonNull(context, "context");
        List<String> failures = new ArrayList<>();
        Set<String> failedChecks = new LinkedHashSet<>();

        verifyDeliverableContract(context, failures);

        CompletionCandidate candidate = context.candidate();
        List<ArtifactCheck> checks = collectArtifacts(candidate);
        if (checks.isEmpty() && (requireAtLeastOneArtifact || !context.spec().hasContract())) {
            failures.add("candidate carries no artifact references to verify");
            addAllRequiredChecks(context, failedChecks);
        }

        int verifiedCount = 0;
        for (ArtifactCheck item : checks) {
            String failure = verifyOne(item.reference());
            if (failure != null) {
                failures.add(failure);
                if (!item.checkName().isEmpty()) {
                    failedChecks.add(item.checkName());
                } else {
                    addAllRequiredChecks(context, failedChecks);
                }
            } else {
                verifiedCount++;
            }
        }

        if (!failures.isEmpty()) {
            if (failedChecks.isEmpty()) {
                addAllRequiredChecks(context, failedChecks);
            }
            return ReviewDecision.revise(
                    "artifact evidence verification failed: " + String.join("; ", failures),
                    List.copyOf(failedChecks));
        }
        return ReviewDecision.accept("verified " + verifiedCount
                + " artifact reference(s) and contract bindings");
    }

    private String verifyOne(ArtifactReference ref) {
        String digest = ref.getSha256();
        String shortDigest = digest.length() >= 12 ? digest.substring(0, 12) : digest;
        Optional<ArtifactEvidenceStore.StoredArtifact> loaded;
        try {
            loaded = store.fetchArtifact(digest);
        } catch (EvidenceAccessException e) {
            if (e.reason() == EvidenceAccessException.Reason.UNAVAILABLE) {
                throw e;
            }
            return "artifact " + shortDigest + " denied (" + e.reason() + "): " + e.getMessage();
        }
        if (loaded.isEmpty()) {
            return "artifact " + shortDigest + " was not found in evidence store";
        }
        ArtifactEvidenceStore.StoredArtifact stored = loaded.get();
        byte[] content = stored.content();
        String actualSha256 = sha256Hex(content);
        if (!actualSha256.equals(digest)) {
            return "artifact " + shortDigest + " failed SHA-256 integrity verification";
        }
        if (ref.getSizeBytes() > 0 && ref.getSizeBytes() != content.length) {
            return "artifact " + shortDigest + " byte length mismatch (declared "
                    + ref.getSizeBytes() + ", actual " + content.length + ")";
        }
        if (!stored.declaredMediaType().isEmpty()
                && !ref.getMediaType().isEmpty()
                && !stored.declaredMediaType().equals(ref.getMediaType())) {
            return "artifact " + shortDigest + " media type mismatch";
        }
        return null;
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

    private static List<ArtifactCheck> collectArtifacts(CompletionCandidate candidate) {
        List<ArtifactCheck> list = new ArrayList<>();
        for (ArtifactReference ref : candidate.getArtifactsList()) {
            list.add(new ArtifactCheck("", ref));
        }
        for (CheckEvidence evidence : candidate.getEvidenceList()) {
            for (ArtifactReference ref : evidence.getArtifactsList()) {
                list.add(new ArtifactCheck(evidence.getCheckName(), ref));
            }
        }
        return list;
    }

    private static void addAllRequiredChecks(ReviewContext context, Set<String> target) {
        context.spec().getRequiredChecksList().forEach(c -> target.add(c.getName()));
    }

    private static String sha256Hex(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", e);
        }
    }

    private record ArtifactCheck(String checkName, ArtifactReference reference) {
    }
}
