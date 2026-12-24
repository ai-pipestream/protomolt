package ai.protomolt.proto.registry;

import ai.protomolt.proto.compat.CompatibilityChecker;
import ai.protomolt.proto.compat.CompatibilityMode;
import ai.protomolt.proto.compat.CompatibilityResult;
import ai.protomolt.proto.compat.SchemaChange;
import ai.protomolt.proto.registry.FederationPeer.FederatedReference;
import ai.protomolt.proto.registry.FederationPeer.FederatedVersion;
import ai.protomolt.proto.registry.FederationPeer.RegisteredVersion;
import ai.protomolt.proto.registry.FederationSchemaIdentity.CompiledIdentity;
import ai.protomolt.proto.registry.FederationSchemaIdentity.DecomposedBinary;
import ai.protomolt.proto.registry.FederationSchemaIdentity.Schema;
import ai.protomolt.proto.registry.FederationSchemaIdentity.SourceTexts;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.MirrorCounts;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.Options;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.SubjectMirrorOutcome;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.SyncReport;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Package-private stateful fixpoint execution engine for one {@link SelectiveRegistryFederation}
 * synchronization run.
 */
final class SelectiveMirrorSession {

    private static final CompatibilityChecker DEFAULT_CHECKER = CompatibilityChecker.create();

    private record VersionCoord(String subject, String versionLabel) {
    }

    /** What a destination stores once: exact descriptor bytes, or text with its references. */
    private record Content(
            String schemaText,
            List<FederatedReference> references,
            String descriptorSha256,
            String entryFile) {

        static Content ofText(String schemaText, List<FederatedReference> references) {
            return new Content(schemaText, references, "", "");
        }

        static Content ofBinary(DescriptorRegistrationResult.Artifact artifact) {
            return new Content("", List.of(), artifact.descriptorSha256(), artifact.entryFile());
        }

        boolean isStoredAs(FederatedVersion existing) {
            return equals(ofText(existing.schemaText(), existing.references()))
                    || (existing.binaryArtifact() != null
                            && equals(ofBinary(existing.binaryArtifact())));
        }
    }

    /**
     * What the plan holds of one source subject. The history is ordered. A file split out of
     * another subject's binary closure is a snapshot under the same name and has no place in it.
     */
    private static final class PlannedSubject {
        final List<FederatedVersion> history = new ArrayList<>();
        final List<FederatedVersion> splitOut = new ArrayList<>();
    }

    /**
     * One subject's progress. Source versions are not paired with destination versions by
     * position: a destination stores equal content once, and split-out files arrive in whatever
     * order the selection visits them. Instead {@link #cursor} is the oldest destination version
     * that no source version has accounted for yet, and nothing is appended while there is one.
     */
    private static final class SubjectState {
        final String sourceSubject;
        final String targetSubject;
        final boolean dependencyOnly;
        final List<FederatedVersion> history;
        final List<FederatedVersion> pendingSplitOut;
        final List<FederatedVersion> destVersions = new ArrayList<>();
        final List<CompiledIdentity> destCompiled = new ArrayList<>();
        /** The first destination version with these very texts, and with this schema. */
        final Map<SourceTexts, Integer> byTexts = new HashMap<>();
        final Map<Schema, Integer> bySchema = new HashMap<>();
        final BitSet accounted = new BitSet();
        final Map<Content, String> landed = new HashMap<>();
        final List<String> conflicts = new ArrayList<>();
        int cursor;
        int nextIndex;
        int mirrored;
        int alreadyPresent;
        int descriptorsMirrored;
        /** Set with the first conflict: the subject takes no further writes. */
        boolean stopped;

        SubjectState(
                String sourceSubject,
                String targetSubject,
                boolean dependencyOnly,
                PlannedSubject plan) {
            this.sourceSubject = sourceSubject;
            this.targetSubject = targetSubject;
            this.dependencyOnly = dependencyOnly;
            this.history = List.copyOf(plan.history);
            this.pendingSplitOut = new ArrayList<>(plan.splitOut);
        }

        boolean historyFinished() {
            return nextIndex == history.size();
        }

        boolean destinationAccountedFor() {
            return cursor == destVersions.size();
        }

        /** Accounts for destination version {@code index} and returns its label. */
        String account(int index) {
            accounted.set(index);
            cursor = accounted.nextClearBit(cursor);
            FederatedVersion existing = destVersions.get(index);
            String label = existing.versionLabel();
            landed.putIfAbsent(
                    Content.ofText(existing.schemaText(), existing.references()), label);
            if (existing.binaryArtifact() != null) {
                landed.putIfAbsent(Content.ofBinary(existing.binaryArtifact()), label);
            }
            return label;
        }

        void addCompiled(CompiledIdentity identity) {
            int index = destCompiled.size();
            destCompiled.add(identity);
            bySchema.putIfAbsent(identity.schema(), index);
            if (identity.texts() != null) {
                byTexts.putIfAbsent(identity.texts(), index);
            }
        }

        void append(FederatedVersion version, CompiledIdentity identity) {
            destVersions.add(version);
            addCompiled(identity);
            account(destVersions.size() - 1);
        }

        void stop(String conflict) {
            conflicts.add(conflict);
            stopped = true;
        }

        SubjectMirrorOutcome toOutcome() {
            return new SubjectMirrorOutcome(
                    sourceSubject,
                    targetSubject,
                    dependencyOnly,
                    new MirrorCounts(mirrored, alreadyPresent, descriptorsMirrored),
                    conflicts);
        }
    }

    private final FederationPeer source;
    private final FederationPeer destination;
    private final Options options;
    private final Map<String, PlannedSubject> sourcePlan = new LinkedHashMap<>();
    private final Map<VersionCoord, FederatedVersion> sourceLookup = new HashMap<>();
    private final Map<VersionCoord, FederatedVersion> destLookup = new HashMap<>();
    private final Map<VersionCoord, String> mappedVersions = new HashMap<>();
    private final Map<VersionCoord, CompiledIdentity> splitOutIdentities = new HashMap<>();
    private final Map<String, SubjectState> stateBySource = new HashMap<>();
    private final Set<String> explicitlySelected = new LinkedHashSet<>();
    private final Map<String, List<String>> preFailures = new LinkedHashMap<>();
    /** Subjects whose source history could not be read; each one is in {@link #errors}. */
    private final Set<String> unreadable = new HashSet<>();
    private final List<String> errors = new ArrayList<>();

    SelectiveMirrorSession(FederationPeer source, FederationPeer destination, Options options) {
        this.source = source;
        this.destination = destination;
        this.options = options;
    }

    SyncReport execute() {
        discoverSelectedSubjects();
        List<SubjectState> states = buildSubjectStates();
        for (SubjectState state : states) {
            readDestination(state);
        }

        // Histories first: a split-out file that equals a history version is then that version,
        // and the destination keeps the history's own order.
        boolean progressed = true;
        while (progressed) {
            progressed = false;
            for (SubjectState state : states) {
                progressed |= advanceHistory(state);
            }
            if (!progressed) {
                for (SubjectState state : states) {
                    progressed |= advanceSplitOut(state);
                }
            }
        }

        for (SubjectState state : states) {
            if (state.stopped || (state.historyFinished() && state.pendingSplitOut.isEmpty())) {
                continue;
            }
            FederatedVersion stuck = state.historyFinished()
                    ? state.pendingSplitOut.getFirst() : state.history.get(state.nextIndex);
            state.stop(unresolved(stuck, stuck.references()));
        }

        List<SubjectMirrorOutcome> outcomes = new ArrayList<>();
        for (Map.Entry<String, List<String>> failed : preFailures.entrySet()) {
            String targetName = options.subjectMapper().apply(failed.getKey());
            outcomes.add(new SubjectMirrorOutcome(
                    failed.getKey(),
                    targetName,
                    !explicitlySelected.contains(failed.getKey()),
                    new MirrorCounts(0, 0, 0),
                    failed.getValue()));
        }
        for (SubjectState state : states) {
            outcomes.add(state.toOutcome());
        }
        return new SyncReport(source.target(), destination.target(), outcomes, errors);
    }

    private void discoverSelectedSubjects() {
        explicitlySelected.addAll(options.selectedSubjects());
        if (options.subjectFilter() != null) {
            for (String candidate : source.subjects()) {
                if (options.subjectFilter().test(candidate)) {
                    explicitlySelected.add(candidate);
                }
            }
        }

        Deque<String> queue = new ArrayDeque<>(explicitlySelected);
        Set<String> visited = new HashSet<>();
        List<String> withoutHistory = new ArrayList<>();
        while (!queue.isEmpty()) {
            String subject = queue.removeFirst();
            if (!visited.add(subject)) {
                continue;
            }
            List<FederatedVersion> rawHistory;
            try {
                rawHistory = source.history(subject);
            } catch (RegistryStoreException e) {
                errors.add("failed to read source history for '" + subject + "' from "
                        + source.target() + ": " + reason(e));
                unreadable.add(subject);
                continue;
            }
            if (rawHistory.isEmpty()) {
                withoutHistory.add(subject);
                continue;
            }
            StagedPlan staged = new StagedPlan();
            try {
                adaptSourceHistory(rawHistory, staged);
            } catch (RegistryStoreException e) {
                // One source version that no longer passes validation (a tightened rule, say)
                // stops this subject, not the whole mirror.
                preFailures.put(
                        subject,
                        List.of("cannot decompose a binary version of '" + subject
                                + "' for the text-only destination: " + e.getMessage()));
                continue;
            }
            try {
                staged.requireNoConflicts();
            } catch (RegistryStoreException e) {
                preFailures.put(subject, List.of("cannot plan '" + subject + "': " + e.getMessage()));
                continue;
            }
            staged.commit();
            for (FederatedVersion v : staged.versions()) {
                for (FederatedReference ref : v.references()) {
                    if (!visited.contains(ref.subject())) {
                        queue.addLast(ref.subject());
                    }
                }
            }
        }
        // Known only now: a binary closure visited later may still supply such a subject.
        for (String subject : withoutHistory) {
            if (!sourcePlan.containsKey(subject)) {
                preFailures.put(
                        subject,
                        List.of("subject '" + subject + "' was not found in " + source.target()));
            }
        }
        // Another subject's binary closure can plan versions of a subject whose own history
        // fails or cannot be read. Written alone, they would take the places of that history's
        // earlier versions. A failed subject writes nothing and is reported once.
        sourcePlan.keySet().removeAll(preFailures.keySet());
        sourcePlan.keySet().removeAll(unreadable);
    }

    /** Stages the history as the destination can store it, each binary closure split if needed. */
    private void adaptSourceHistory(List<FederatedVersion> rawHistory, StagedPlan staged) {
        for (FederatedVersion version : rawHistory) {
            if (!destination.supportsBinaryDescriptorSets()
                    && version.binaryArtifact() != null
                    && version.references().isEmpty()) {
                DecomposedBinary decomposed =
                        FederationSchemaIdentity.decomposeForTextTarget(version);
                staged.splitOut.addAll(decomposed.dependencyVersions());
                staged.history.add(decomposed.rootVersion());
            } else {
                staged.history.add(version);
            }
        }
    }

    /**
     * The versions one source subject adds to the plan, its own and those split out of its
     * binary closures. They enter the plan together or not at all.
     */
    private final class StagedPlan {
        final List<FederatedVersion> history = new ArrayList<>();
        /** A set: most versions of a binary subject repeat the files the one before imported. */
        final Set<FederatedVersion> splitOut = new LinkedHashSet<>();

        List<FederatedVersion> versions() {
            List<FederatedVersion> all = new ArrayList<>(splitOut);
            all.addAll(history);
            return all;
        }

        void requireNoConflicts() {
            Map<VersionCoord, FederatedVersion> batch = new HashMap<>();
            for (FederatedVersion v : versions()) {
                VersionCoord coord = new VersionCoord(v.subject(), v.versionLabel());
                FederatedVersion existing = sourceLookup.get(coord);
                if (existing == null) {
                    existing = batch.putIfAbsent(coord, v);
                }
                if (existing != null && !existing.equals(v)) {
                    throw new InvalidSchemaException(v.subject(),
                            "conflicting duplicate source coordinate " + v.subject()
                                    + "@" + v.versionLabel());
                }
            }
        }

        void commit() {
            for (FederatedVersion v : splitOut) {
                if (isNew(v)) {
                    planned(v).splitOut.add(v);
                }
            }
            for (FederatedVersion v : history) {
                if (isNew(v)) {
                    planned(v).history.add(v);
                }
            }
        }

        private boolean isNew(FederatedVersion v) {
            return sourceLookup.putIfAbsent(
                    new VersionCoord(v.subject(), v.versionLabel()), v) == null;
        }

        private PlannedSubject planned(FederatedVersion v) {
            return sourcePlan.computeIfAbsent(v.subject(), key -> new PlannedSubject());
        }
    }

    private List<SubjectState> buildSubjectStates() {
        List<SubjectState> states = new ArrayList<>(sourcePlan.size());
        Map<String, String> sourceByTarget = new LinkedHashMap<>();
        for (String srcSubject : sourcePlan.keySet()) {
            String dstSubject = options.subjectMapper().apply(srcSubject);
            RegistrationSupport.requireSubject(dstSubject);
            String other = sourceByTarget.putIfAbsent(dstSubject, srcSubject);
            if (other != null) {
                // Two histories appended to one destination subject would interleave.
                throw new IllegalArgumentException(
                        "subjectMapper maps both '" + other + "' and '" + srcSubject
                                + "' to destination subject '" + dstSubject + "'");
            }
        }
        for (Map.Entry<String, PlannedSubject> entry : sourcePlan.entrySet()) {
            String srcSubject = entry.getKey();
            String dstSubject = options.subjectMapper().apply(srcSubject);
            boolean depOnly = !explicitlySelected.contains(srcSubject);
            SubjectState state = new SubjectState(srcSubject, dstSubject, depOnly, entry.getValue());
            states.add(state);
            stateBySource.put(srcSubject, state);
        }
        return states;
    }

    /**
     * Reads and compiles the destination's versions, and accounts for those a split-out file
     * already landed on.
     */
    private void readDestination(SubjectState state) {
        List<FederatedVersion> existing;
        try {
            existing = destination.history(state.targetSubject);
        } catch (RegistryStoreException e) {
            state.stop("failed to read target history for '" + state.targetSubject
                    + "' from " + destination.target() + ": " + reason(e));
            state.pendingSplitOut.clear();
            return;
        }
        for (FederatedVersion v : existing) {
            destLookup.put(new VersionCoord(state.targetSubject, v.versionLabel()), v);
            state.destVersions.add(v);
        }
        for (FederatedVersion v : existing) {
            try {
                state.addCompiled(FederationSchemaIdentity.compile(v, this::lookupDestVersion));
            } catch (RegistryStoreException e) {
                state.stop("existing target version " + v.versionLabel()
                        + " could not be compiled: " + e.getMessage());
                state.pendingSplitOut.clear();
                return;
            }
        }
        if (!existing.isEmpty()) {
            matchSplitOut(state);
        }
    }

    /**
     * Mirrors the subject's own history in order, as far as its references allow. To stop is
     * progress too: whoever waits for this subject has to stop before a split-out file is written.
     */
    private boolean advanceHistory(SubjectState state) {
        boolean progressed = false;
        while (!state.stopped && !state.historyFinished()) {
            FederatedVersion candidate = state.history.get(state.nextIndex);
            List<FederatedReference> mappedRefs = resolveReferences(state, candidate);
            if (mappedRefs == null) {
                return progressed || state.stopped;
            }
            CompiledIdentity identity;
            try {
                identity = FederationSchemaIdentity.compile(candidate, this::lookupSourceVersion);
            } catch (RegistryStoreException e) {
                state.stop(invalidSource(candidate, e));
                return true;
            }
            Content content = contentOf(candidate, mappedRefs);
            String existing = existingLabel(state, candidate, identity, content);
            if (existing != null) {
                recordPresent(state, candidate, existing);
                state.landed.putIfAbsent(content, existing);
            } else if (!append(state, candidate, identity, mappedRefs)) {
                return true;
            }
            state.nextIndex++;
            progressed = true;
        }
        return progressed;
    }

    /**
     * Mirrors the split-out files that no history version turned out to equal. One whose
     * references are not mirrored yet does not hold up the others.
     */
    private boolean advanceSplitOut(SubjectState state) {
        boolean progressed = matchSplitOut(state);
        Iterator<FederatedVersion> pending = state.pendingSplitOut.iterator();
        while (!state.stopped && pending.hasNext()) {
            if (!state.historyFinished() && !state.destinationAccountedFor()) {
                // The rest of the history may still account for those destination versions.
                return progressed;
            }
            FederatedVersion candidate = pending.next();
            List<FederatedReference> mappedRefs = resolveReferences(state, candidate);
            if (mappedRefs == null) {
                continue;
            }
            CompiledIdentity identity = splitOutIdentities.get(coordinate(candidate));
            if (!append(state, candidate, identity, mappedRefs)) {
                break;
            }
            pending.remove();
            progressed = true;
        }
        if (state.stopped) {
            // The destination holds none of the rest: whoever waits for one of them waits in vain.
            state.pendingSplitOut.clear();
        }
        return progressed;
    }

    /** Settles each pending split-out file whose schema the destination already holds. */
    private boolean matchSplitOut(SubjectState state) {
        boolean progressed = false;
        Iterator<FederatedVersion> pending = state.pendingSplitOut.iterator();
        while (pending.hasNext()) {
            FederatedVersion candidate = pending.next();
            CompiledIdentity identity;
            try {
                identity = splitOutIdentity(candidate);
            } catch (RegistryStoreException e) {
                pending.remove();
                if (!state.stopped) {
                    state.stop(invalidSource(candidate, e));
                }
                continue;
            }
            Integer existing = state.byTexts.get(identity.texts());
            if (existing == null) {
                // A destination that rewrites the text it stores still holds the same schema.
                existing = state.bySchema.get(identity.schema());
            }
            if (existing != null) {
                recordPresent(state, candidate, state.account(existing));
                pending.remove();
                progressed = true;
            }
        }
        return progressed;
    }

    /**
     * The label of the destination version the next history version is already stored as, or
     * null when the destination does not hold it.
     */
    private String existingLabel(
            SubjectState state,
            FederatedVersion candidate,
            CompiledIdentity identity,
            Content content) {
        boolean unaccounted = !state.destinationAccountedFor();
        if (unaccounted && content.isStoredAs(state.destVersions.get(state.cursor))) {
            return state.account(state.cursor);
        }
        String landed = state.landed.get(content);
        if (landed != null) {
            return landed;
        }
        if (!unaccounted) {
            // Equivalent is not equal: a version that only changes a comment is still written.
            return null;
        }
        if (isEquivalent(state, candidate, identity, state.cursor)) {
            return state.account(state.cursor);
        }
        if (writesBinary(candidate)) {
            return null;
        }
        // A destination that rewrites the text it stores may have folded this version into an
        // earlier one.
        for (int i = state.accounted.nextSetBit(0); i >= 0; i = state.accounted.nextSetBit(i + 1)) {
            if (isEquivalent(state, candidate, identity, i)) {
                return state.destVersions.get(i).versionLabel();
            }
        }
        return null;
    }

    /** Whether both compile to one schema; two binary versions are the same only by their bytes. */
    private boolean isEquivalent(
            SubjectState state, FederatedVersion candidate, CompiledIdentity identity, int index) {
        if (writesBinary(candidate) && state.destVersions.get(index).binaryArtifact() != null) {
            return false;
        }
        return identity.schema().equals(state.destCompiled.get(index).schema());
    }

    /** Appends a version the destination lacks, or records why the subject stops here. */
    private boolean append(
            SubjectState state,
            FederatedVersion candidate,
            CompiledIdentity identity,
            List<FederatedReference> mappedRefs) {
        try {
            if (!state.destinationAccountedFor()) {
                recordDivergenceOrIncompatibility(state, candidate, identity);
                return false;
            }
            return checkCompatibilityBeforeWrite(state, candidate, identity)
                    && writeCandidateToDestination(state, candidate, identity, mappedRefs);
        } catch (RegistryStoreException e) {
            // Says nothing about the other subjects, and the report names what is written already.
            state.stop("v" + candidate.versionLabel() + ": failed to write to target '"
                    + state.targetSubject + "' in " + destination.target() + ": " + reason(e));
            return false;
        }
    }

    private void recordPresent(SubjectState state, FederatedVersion candidate, String label) {
        mappedVersions.put(coordinate(candidate), label);
        state.alreadyPresent++;
    }

    private CompiledIdentity splitOutIdentity(FederatedVersion splitOut) {
        VersionCoord coord = coordinate(splitOut);
        CompiledIdentity known = splitOutIdentities.get(coord);
        if (known == null) {
            known = FederationSchemaIdentity.compile(splitOut, this::lookupSourceVersion);
            splitOutIdentities.put(coord, known);
        }
        return known;
    }

    private Content contentOf(FederatedVersion candidate, List<FederatedReference> mappedRefs) {
        return writesBinary(candidate)
                ? Content.ofBinary(candidate.binaryArtifact())
                : Content.ofText(candidate.schemaText(), mappedRefs);
    }

    private boolean writesBinary(FederatedVersion candidate) {
        return candidate.binaryArtifact() != null && destination.supportsBinaryDescriptorSets();
    }

    private static VersionCoord coordinate(FederatedVersion version) {
        return new VersionCoord(version.subject(), version.versionLabel());
    }

    /** The message of a failure, and of what caused it where the message does not say that already. */
    private static String reason(RegistryStoreException failure) {
        StringBuilder reason = new StringBuilder(String.valueOf(failure.getMessage()));
        for (Throwable cause = failure.getCause(); cause != null; cause = cause.getCause()) {
            String message = cause.getMessage() == null
                    ? cause.getClass().getSimpleName() : cause.getMessage();
            if (reason.indexOf(message) < 0) {
                reason.append(": ").append(message);
            }
        }
        return reason.toString();
    }

    private static String invalidSource(FederatedVersion candidate, RegistryStoreException cause) {
        return "v" + candidate.versionLabel() + ": invalid source schema: " + cause.getMessage();
    }

    /**
     * The candidate's references in the destination, or null when one is not mirrored yet. When it
     * will not be, because its own subject stopped, this one stops too. A later version or a
     * split-out file written in the candidate's place would keep it out for good, while a subject
     * that only stopped short is completed by the next run.
     */
    private List<FederatedReference> resolveReferences(
            SubjectState state,
            FederatedVersion candidate) {
        List<FederatedReference> mapped = new ArrayList<>(candidate.references().size());
        for (FederatedReference ref : candidate.references()) {
            if (preFailures.containsKey(ref.subject()) || unreadable.contains(ref.subject())) {
                state.stop("v" + candidate.versionLabel()
                        + ": referenced subject '" + ref.subject() + "' is unavailable");
                return null;
            }
            String targetRefSubject = options.subjectMapper().apply(ref.subject());
            VersionCoord coord = new VersionCoord(ref.subject(), ref.versionLabel());
            String dstVersion = mappedVersions.get(coord);
            if (dstVersion == null) {
                SubjectState owner = stateBySource.get(ref.subject());
                // The destination may still hold a split-out file that nobody looked for yet.
                if (owner.stopped && !owner.pendingSplitOut.contains(sourceLookup.get(coord))) {
                    state.stop(unresolved(candidate, List.of(ref)));
                }
                return null;
            }
            mapped.add(new FederatedReference(ref.name(), targetRefSubject, dstVersion));
        }
        return List.copyOf(mapped);
    }

    private void recordDivergenceOrIncompatibility(
            SubjectState state,
            FederatedVersion candidate,
            CompiledIdentity candidateIdentity) {
        List<String> violations = evaluateCompatibility(state, candidateIdentity);
        FederatedVersion existing = state.destVersions.get(state.cursor);
        if (!violations.isEmpty()) {
            state.stop("v" + candidate.versionLabel()
                    + ": incompatible with existing target '" + state.targetSubject
                    + "' v" + existing.versionLabel() + ": " + String.join("; ", violations));
        } else {
            state.stop("v" + candidate.versionLabel()
                    + ": target subject '" + state.targetSubject
                    + "' history diverged at existing version " + existing.versionLabel());
        }
    }

    private boolean checkCompatibilityBeforeWrite(
            SubjectState state,
            FederatedVersion candidate,
            CompiledIdentity candidateIdentity) {
        if (state.destCompiled.isEmpty()) {
            return true;
        }
        List<String> violations = evaluateCompatibility(state, candidateIdentity);
        if (!violations.isEmpty()) {
            state.stop("v" + candidate.versionLabel()
                    + ": incompatible with target '" + state.targetSubject + "': "
                    + String.join("; ", violations));
            return false;
        }
        return true;
    }

    private List<String> evaluateCompatibility(
            SubjectState state,
            CompiledIdentity candidateIdentity) {
        if (state.destCompiled.isEmpty()) {
            return List.of();
        }
        String modeName = destination.compatibilityMode(state.targetSubject)
                .orElse(options.fallbackCompatibilityMode());
        if (CompatibilityModes.NONE.equals(modeName)) {
            return List.of();
        }
        CompatibilityMode mode = CompatibilityMode.valueOf(modeName);
        List<FileDescriptorSet> historySets = state.destCompiled.stream()
                .map(CompiledIdentity::closureSet)
                .toList();
        CompatibilityResult result = DEFAULT_CHECKER.checkAgainstHistory(
                historySets, candidateIdentity.closureSet(), mode);
        if (result.isCompatible()) {
            return List.of();
        }
        List<String> violations = new ArrayList<>(result.violations().size());
        for (SchemaChange sc : result.violations()) {
            violations.add(sc.ruleId() + " at " + sc.path() + ": " + sc.message());
        }
        return violations;
    }

    private boolean writeCandidateToDestination(
            SubjectState state,
            FederatedVersion candidate,
            CompiledIdentity candidateIdentity,
            List<FederatedReference> mappedRefs) {
        try {
            RegisteredVersion registered;
            boolean wroteBinary = false;
            if (writesBinary(candidate)) {
                String opId = operationId(state.targetSubject, candidate.versionLabel());
                registered = destination.registerBinaryVersion(
                        state.targetSubject, candidate.binaryArtifact(), opId);
                wroteBinary = registered.created();
            } else {
                registered = destination.registerTextVersion(
                        state.targetSubject, candidate.schemaText(), mappedRefs);
            }
            String label = registered.versionLabel();
            mappedVersions.put(coordinate(candidate), label);
            if (registered.created()) {
                state.mirrored++;
                if (wroteBinary) {
                    state.descriptorsMirrored++;
                }
            } else {
                state.alreadyPresent++;
            }
            state.landed.putIfAbsent(contentOf(candidate, mappedRefs), label);
            // A version the destination matched to one it holds is not a new latest version.
            if (destLookup.get(new VersionCoord(state.targetSubject, label)) == null) {
                FederatedVersion landed = new FederatedVersion(
                        state.targetSubject,
                        label,
                        candidate.schemaText(),
                        mappedRefs,
                        candidate.binaryArtifact());
                destLookup.put(coordinate(landed), landed);
                state.append(landed, candidateIdentity);
            }
            return true;
        } catch (IncompatibleRegistrationException e) {
            state.stop("v" + candidate.versionLabel()
                    + ": destination rejected incompatible schema: "
                    + String.join("; ", e.violations()));
            return false;
        } catch (InvalidSchemaException | OperationConflictException e) {
            state.stop("v" + candidate.versionLabel()
                    + ": destination rejected schema: " + e.getMessage());
            return false;
        } catch (ConcurrentRegistrationConflictException e) {
            state.stop("v" + candidate.versionLabel()
                    + ": destination registration raced: " + e.getMessage());
            return false;
        }
    }

    /**
     * The deterministic operation id for one binary write: {@code <prefix>:<subject>:v<label>},
     * or {@code <prefix>:sha256:<hex of subject:v<label>>} when that would exceed
     * {@link DescriptorRegistrationRequest#MAX_OPERATION_ID_LENGTH}. Empty without a prefix.
     */
    private String operationId(String targetSubject, String versionLabel) {
        String prefix = options.operationIdPrefix();
        if (prefix.isEmpty()) {
            return "";
        }
        String natural = prefix + ":" + targetSubject + ":v" + versionLabel;
        if (natural.length() <= DescriptorRegistrationRequest.MAX_OPERATION_ID_LENGTH) {
            return natural;
        }
        return prefix + ":sha256:" + DescriptorSetArtifacts.sha256(
                ByteString.copyFromUtf8(targetSubject + ":v" + versionLabel));
    }

    private Optional<FederatedVersion> lookupSourceVersion(String subject, String versionLabel) {
        return Optional.ofNullable(sourceLookup.get(new VersionCoord(subject, versionLabel)));
    }

    private Optional<FederatedVersion> lookupDestVersion(String subject, String versionLabel) {
        VersionCoord key = new VersionCoord(subject, versionLabel);
        FederatedVersion cached = destLookup.get(key);
        if (cached != null) {
            return Optional.of(cached);
        }
        for (FederatedVersion v : destination.history(subject)) {
            destLookup.put(new VersionCoord(subject, v.versionLabel()), v);
        }
        return Optional.ofNullable(destLookup.get(key));
    }

    private String unresolved(FederatedVersion candidate, List<FederatedReference> references) {
        List<String> names = new ArrayList<>(references.size());
        for (FederatedReference ref : references) {
            VersionCoord coord = new VersionCoord(ref.subject(), ref.versionLabel());
            if (!mappedVersions.containsKey(coord)) {
                names.add(ref.subject() + "@" + ref.versionLabel());
            }
        }
        return "v" + candidate.versionLabel() + ": references unresolved after synchronization: "
                + (names.isEmpty() ? "(none)" : String.join(", ", names));
    }
}
