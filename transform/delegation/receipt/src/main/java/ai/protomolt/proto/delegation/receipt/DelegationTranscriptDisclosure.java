package ai.protomolt.proto.delegation.receipt;

import ai.protomolt.proto.delegation.lifecycle.DelegationWorkerView;
import ai.protomolt.proto.delegation.receipt.DelegationMilestoneAccumulator.WorkerEpoch;
import ai.protomolt.proto.delegation.v1.BlockedReport;
import ai.protomolt.proto.delegation.v1.Cancellation;
import ai.protomolt.proto.delegation.v1.CancelledNotice;
import ai.protomolt.proto.delegation.v1.CheckEvidence;
import ai.protomolt.proto.delegation.v1.Checkpoint;
import ai.protomolt.proto.delegation.v1.CheckpointReference;
import ai.protomolt.proto.delegation.v1.CommitReference;
import ai.protomolt.proto.delegation.v1.CompletionAccepted;
import ai.protomolt.proto.delegation.v1.CompletionCandidate;
import ai.protomolt.proto.delegation.v1.DelegateRequest;
import ai.protomolt.proto.delegation.v1.DelegateResponse;
import ai.protomolt.proto.delegation.v1.DeliverableContract;
import ai.protomolt.proto.delegation.v1.FailureReport;
import ai.protomolt.proto.delegation.v1.LeaseExpired;
import ai.protomolt.proto.delegation.v1.RevisionRequested;
import ai.protomolt.proto.delegation.v1.TaskOffer;
import ai.protomolt.proto.delegation.v1.TaskReject;
import ai.protomolt.proto.delegation.v1.TaskSpec;
import ai.protomolt.proto.delegation.v1.Transcript;
import ai.protomolt.proto.delegation.v1.TranscriptEntry;
import ai.protomolt.proto.formats.Formats;
import ai.protomolt.proto.meta.DescriptorMetadata;
import ai.protomolt.proto.meta.SensitivityMasker;
import ai.protomolt.proto.receipt.Disclosure;
import ai.protomolt.proto.receipt.WorkRecords;
import com.google.protobuf.Any;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.ExtensionRegistry;
import com.google.protobuf.InvalidProtocolBufferException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * Produces disclosure-masked delegation task transcripts and {@link Disclosure} links
 * using {@link SensitivityMasker} over deliverable {@link Any} payloads and schema-declared
 * {@code internal} transcript fields.
 */
final class DelegationTranscriptDisclosure {

    static final String CLASS_COORDINATOR = "coordinator";
    private static final String CLASS_INTERNAL = "internal";
    private static final String MASKED_PROSE_TOKEN = "***";

    private DelegationTranscriptDisclosure() {
    }

    /**
     * Masked task transcript, the worker epochs of the entries that remain, the
     * preserved contract spec digest, masked field paths, and header.
     */
    record DisclosedTask(Transcript taskTranscript, String specSha256,
                         List<String> maskedPaths, Disclosure disclosure,
                         boolean stripInternalProse, List<WorkerEpoch> epochs) {
        DisclosedTask {
            epochs = List.copyOf(Objects.requireNonNull(epochs, "epochs"));
        }
    }

    static DisclosedTask apply(List<TranscriptEntry> taskEntries, List<WorkerEpoch> epochs,
                               List<String> maskClasses, String discloseOf) {
        Objects.requireNonNull(taskEntries, "taskEntries");
        Objects.requireNonNull(epochs, "epochs");
        List<String> normalizedClasses = normalizeClasses(maskClasses, discloseOf);
        Set<String> classSet = new LinkedHashSet<>(normalizedClasses);
        boolean maskInternal = classSet.contains(CLASS_INTERNAL);
        boolean maskCoordinator = classSet.remove(CLASS_COORDINATOR);

        List<String> maskedPaths = new ArrayList<>();
        List<TranscriptEntry> outputEntries = new ArrayList<>(taskEntries.size());
        List<WorkerEpoch> keptEpochs = new ArrayList<>(taskEntries.size());
        DeliverableContract activeContract = null;
        String latestSpecSha256 = "";

        for (int i = 0; i < taskEntries.size(); i++) {
            TranscriptEntry entry = taskEntries.get(i);
            String prefix = "entries[" + i + "]";
            if (entry.hasCoordinatorFrame() && entry.getCoordinatorFrame().hasOffer()) {
                TaskSpec spec = entry.getCoordinatorFrame().getOffer().getSpec();
                latestSpecSha256 = WorkRecords.fingerprint(spec);
                activeContract = spec.hasContract() ? spec.getContract() : null;
            }
            if (maskInternal && isNonMilestoneContext(entry)) {
                maskedPaths.add(prefix);
                continue;
            }
            if (maskCoordinator) {
                if (entry.hasRequestBinding()) {
                    maskedPaths.add(prefix + ".request_binding");
                }
                if (entry.getCoordinatorFrame().getOffer().hasRoutingPolicy()) {
                    maskedPaths.add(prefix + ".coordinator_frame.offer.routing_policy");
                }
                entry = DelegationWorkerView.entry(entry);
            }
            TranscriptEntry maskedEntry = classSet.isEmpty() ? entry
                    : maskDeliverableAny(entry, prefix, classSet, activeContract, maskedPaths);
            if (maskInternal) {
                maskedEntry = scrubInternalFields(maskedEntry, prefix, maskedPaths);
            }
            outputEntries.add(maskedEntry);
            keptEpochs.add(i < epochs.size() ? epochs.get(i) : WorkerEpoch.EMPTY);
        }

        Disclosure disclosure = Disclosure.newBuilder()
                .setSourceManifestSha256(discloseOf)
                .setPolicy("remove " + String.join(", ", normalizedClasses))
                .build();
        return new DisclosedTask(
                Transcript.newBuilder().addAllEntries(outputEntries).build(),
                latestSpecSha256,
                List.copyOf(maskedPaths),
                disclosure,
                maskInternal,
                keptEpochs);
    }

    private static List<String> normalizeClasses(List<String> maskClasses, String discloseOf) {
        boolean hasClasses = maskClasses != null && !maskClasses.isEmpty();
        boolean hasSource = discloseOf != null && !discloseOf.isEmpty();
        if (hasClasses != hasSource) {
            throw new IllegalArgumentException(
                    "a disclosure names both 'maskClasses' and 'discloseOf'");
        }
        if (!hasClasses) {
            throw new IllegalArgumentException("disclosure requires non-empty maskClasses");
        }
        if (!Formats.isSha256Hex(discloseOf)) {
            throw new IllegalArgumentException(
                    "'discloseOf' must be a lowercase SHA-256 digest");
        }
        List<String> classes = new ArrayList<>(maskClasses.size());
        for (String item : maskClasses) {
            if (item == null || item.isBlank()) {
                throw new IllegalArgumentException(
                        "'maskClasses' entries must be non-empty strings");
            }
            classes.add(item);
        }
        return classes;
    }

    private static boolean isNonMilestoneContext(TranscriptEntry entry) {
        if (entry.hasCoordinatorFrame()) {
            DelegateResponse frame = entry.getCoordinatorFrame();
            return frame.hasTaskMessage() || frame.hasRenewal();
        }
        if (entry.hasWorkerFrame()) {
            DelegateRequest frame = entry.getWorkerFrame();
            return frame.hasTaskMessage() || frame.hasProgress() || frame.hasHeartbeat();
        }
        return false;
    }

    private static TranscriptEntry maskDeliverableAny(
            TranscriptEntry entry, String prefix, Set<String> classes,
            DeliverableContract contract, List<String> maskedPaths) {
        if (!entry.hasWorkerFrame() || !entry.getWorkerFrame().hasCompletion()) {
            return entry;
        }
        CompletionCandidate candidate = entry.getWorkerFrame().getCompletion();
        if (!candidate.hasResult()) {
            return entry;
        }
        SensitivityMasker.PayloadResolver resolver = resolverFor(contract);
        SensitivityMasker.MaskResult masked = SensitivityMasker.mask(
                candidate.getResult(), classes, SensitivityMasker.Strategy.REMOVE, null, resolver);
        if (!masked.unresolvedPaths().isEmpty()) {
            throw new IllegalArgumentException(
                    "cannot disclose transcript with unresolved payload paths: "
                            + masked.unresolvedPaths());
        }
        if (masked.maskedPaths().isEmpty()) {
            return entry;
        }
        String resultPrefix = prefix + ".worker_frame.completion.result";
        for (String path : masked.maskedPaths()) {
            maskedPaths.add(resultPrefix + "." + path);
        }
        CompletionCandidate updatedCandidate = candidate.toBuilder()
                .setResult((Any) masked.message())
                .build();
        return entry.toBuilder()
                .setWorkerFrame(entry.getWorkerFrame().toBuilder()
                        .setCompletion(updatedCandidate))
                .build();
    }

    private static TranscriptEntry scrubInternalFields(
            TranscriptEntry entry, String prefix, List<String> maskedPaths) {
        if (entry.hasCoordinatorFrame()) {
            return entry.toBuilder()
                    .setCoordinatorFrame(scrubCoordinator(
                            entry.getCoordinatorFrame(), prefix + ".coordinator_frame", maskedPaths))
                    .build();
        }
        if (entry.hasWorkerFrame()) {
            return entry.toBuilder()
                    .setWorkerFrame(scrubWorker(
                            entry.getWorkerFrame(), prefix + ".worker_frame", maskedPaths))
                    .build();
        }
        return entry;
    }

    private static DelegateResponse scrubCoordinator(
            DelegateResponse frame, String prefix, List<String> maskedPaths) {
        DelegateResponse.Builder out = frame.toBuilder();
        switch (frame.getPayloadCase()) {
            case OFFER -> {
                TaskOffer offer = frame.getOffer();
                TaskSpec spec = offer.getSpec();
                TaskSpec.Builder specOut = spec.toBuilder().setObjective(MASKED_PROSE_TOKEN);
                maskedPaths.add(prefix + ".offer.spec.objective");
                if (spec.getAllowedScopeCount() > 0) {
                    specOut.clearAllowedScope();
                    maskedPaths.add(prefix + ".offer.spec.allowed_scope");
                }
                if (spec.getConstraintsCount() > 0) {
                    specOut.clearConstraints();
                    maskedPaths.add(prefix + ".offer.spec.constraints");
                }
                TaskOffer.Builder offerOut = offer.toBuilder().setSpec(specOut);
                if (offer.hasResumeFrom()) {
                    CheckpointReference resume = offer.getResumeFrom();
                    offerOut.setResumeFrom(resume.toBuilder().setResumeToken(MASKED_PROSE_TOKEN));
                    maskedPaths.add(prefix + ".offer.resume_from.resume_token");
                }
                out.setOffer(offerOut);
            }
            case REVISION_REQUESTED -> {
                RevisionRequested rev = frame.getRevisionRequested();
                out.setRevisionRequested(rev.toBuilder().setFeedback(MASKED_PROSE_TOKEN));
                maskedPaths.add(prefix + ".revision_requested.feedback");
            }
            case ACCEPTED -> {
                CompletionAccepted acc = frame.getAccepted();
                out.setAccepted(acc.toBuilder().setVerdict(MASKED_PROSE_TOKEN));
                maskedPaths.add(prefix + ".accepted.verdict");
            }
            case CANCELLATION -> {
                Cancellation cancel = frame.getCancellation();
                out.setCancellation(cancel.toBuilder().setReason(MASKED_PROSE_TOKEN));
                maskedPaths.add(prefix + ".cancellation.reason");
            }
            case EXPIRED -> {
                LeaseExpired expired = frame.getExpired();
                if (!expired.getReason().isEmpty()) {
                    out.setExpired(expired.toBuilder().setReason(MASKED_PROSE_TOKEN));
                    maskedPaths.add(prefix + ".expired.reason");
                }
            }
            default -> {
            }
        }
        return out.build();
    }

    private static DelegateRequest scrubWorker(
            DelegateRequest frame, String prefix, List<String> maskedPaths) {
        DelegateRequest.Builder out = frame.toBuilder();
        switch (frame.getPayloadCase()) {
            case CHECKPOINT -> {
                Checkpoint cp = frame.getCheckpoint();
                Checkpoint.Builder cpOut = cp.toBuilder().setResumeToken(MASKED_PROSE_TOKEN);
                maskedPaths.add(prefix + ".checkpoint.resume_token");
                if (!cp.getNote().isEmpty()) {
                    cpOut.clearNote();
                    maskedPaths.add(prefix + ".checkpoint.note");
                }
                out.setCheckpoint(cpOut);
            }
            case COMPLETION -> out.setCompletion(scrubCandidate(
                    frame.getCompletion(), prefix + ".completion", maskedPaths));
            case FAILED -> {
                FailureReport failed = frame.getFailed();
                out.setFailed(failed.toBuilder().setError(MASKED_PROSE_TOKEN));
                maskedPaths.add(prefix + ".failed.error");
            }
            case REJECT -> {
                TaskReject reject = frame.getReject();
                out.setReject(reject.toBuilder().setReason(MASKED_PROSE_TOKEN));
                maskedPaths.add(prefix + ".reject.reason");
            }
            case BLOCKED -> {
                BlockedReport blocked = frame.getBlocked();
                BlockedReport.Builder blockedOut = blocked.toBuilder().setReason(MASKED_PROSE_TOKEN);
                maskedPaths.add(prefix + ".blocked.reason");
                if (blocked.getNeedsCount() > 0) {
                    blockedOut.clearNeeds();
                    maskedPaths.add(prefix + ".blocked.needs");
                }
                out.setBlocked(blockedOut);
            }
            case CANCELLED -> {
                CancelledNotice cancelled = frame.getCancelled();
                if (!cancelled.getNote().isEmpty()) {
                    out.setCancelled(cancelled.toBuilder().clearNote());
                    maskedPaths.add(prefix + ".cancelled.note");
                }
            }
            default -> {
            }
        }
        return out.build();
    }

    private static CompletionCandidate scrubCandidate(
            CompletionCandidate candidate, String prefix, List<String> maskedPaths) {
        CompletionCandidate.Builder out = candidate.toBuilder().setSummary(MASKED_PROSE_TOKEN);
        maskedPaths.add(prefix + ".summary");
        for (int i = 0; i < candidate.getEvidenceCount(); i++) {
            CheckEvidence ev = candidate.getEvidence(i);
            if (!ev.getDetail().isEmpty()) {
                out.setEvidence(i, ev.toBuilder().clearDetail().build());
                maskedPaths.add(prefix + ".evidence[" + i + "].detail");
            }
        }
        for (int i = 0; i < candidate.getCommitsCount(); i++) {
            CommitReference commit = candidate.getCommits(i);
            if (!commit.getSubject().isEmpty()) {
                out.setCommits(i, commit.toBuilder().clearSubject().build());
                maskedPaths.add(prefix + ".commits[" + i + "].subject");
            }
        }
        return out.build();
    }

    private static SensitivityMasker.PayloadResolver resolverFor(DeliverableContract contract) {
        if (contract == null || contract.getDescriptorSet().isEmpty()) {
            return typeName -> null;
        }
        ExtensionRegistry registry = ExtensionRegistry.newInstance();
        DescriptorMetadata.registerExtensions(registry);
        FileDescriptorSet set;
        try {
            set = FileDescriptorSet.parseFrom(contract.getDescriptorSet(), registry);
        } catch (InvalidProtocolBufferException e) {
            return typeName -> null;
        }
        Map<String, FileDescriptorProto> byName = new LinkedHashMap<>();
        for (FileDescriptorProto proto : set.getFileList()) {
            byName.put(proto.getName(), proto);
        }
        Map<String, FileDescriptor> linked = new LinkedHashMap<>();
        for (FileDescriptorProto proto : set.getFileList()) {
            if (linkFile(proto.getName(), byName, linked, new LinkedHashSet<>()) == null) {
                return typeName -> null;
            }
        }
        return typeName -> findDescriptor(linked.values(), typeName);
    }

    private static FileDescriptor linkFile(
            String name, Map<String, FileDescriptorProto> byName,
            Map<String, FileDescriptor> linked, Set<String> visiting) {
        FileDescriptor existing = linked.get(name);
        if (existing != null) {
            return existing;
        }
        FileDescriptorProto proto = byName.get(name);
        if (proto == null || !visiting.add(name)) {
            return null;
        }
        FileDescriptor[] deps = new FileDescriptor[proto.getDependencyCount()];
        for (int i = 0; i < proto.getDependencyCount(); i++) {
            FileDescriptor dep = linkFile(proto.getDependency(i), byName, linked, visiting);
            if (dep == null) {
                return null;
            }
            deps[i] = dep;
        }
        visiting.remove(name);
        try {
            FileDescriptor built = FileDescriptor.buildFrom(proto, deps);
            linked.put(name, built);
            return built;
        } catch (DescriptorValidationException e) {
            return null;
        }
    }

    private static Descriptor findDescriptor(Iterable<FileDescriptor> files, String fullName) {
        for (FileDescriptor file : files) {
            for (Descriptor top : file.getMessageTypes()) {
                Descriptor match = findNested(top, fullName);
                if (match != null) {
                    return match;
                }
            }
        }
        return null;
    }

    private static Descriptor findNested(Descriptor descriptor, String fullName) {
        if (descriptor.getFullName().equals(fullName)) {
            return descriptor;
        }
        for (Descriptor nested : descriptor.getNestedTypes()) {
            Descriptor match = findNested(nested, fullName);
            if (match != null) {
                return match;
            }
        }
        return null;
    }
}
