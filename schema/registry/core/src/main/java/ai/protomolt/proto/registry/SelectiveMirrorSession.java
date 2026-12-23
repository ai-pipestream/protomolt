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
import ai.protomolt.proto.registry.SelectiveRegistryFederation.MirrorCounts;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.Options;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.SubjectMirrorOutcome;
import ai.protomolt.proto.registry.SelectiveRegistryFederation.SyncReport;
import com.google.protobuf.ByteString;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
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

    private static final class SubjectState {
        final String sourceSubject;
        final String targetSubject;
        final boolean dependencyOnly;
        final List<FederatedVersion> sourceVersions;
        final List<FederatedVersion> destVersions = new ArrayList<>();
        final List<CompiledIdentity> destCompiled = new ArrayList<>();
        final List<String> conflicts = new ArrayList<>();
        int nextIndex;
        int mirrored;
        int alreadyPresent;
        int descriptorsMirrored;
        boolean initialized;
        boolean done;

        SubjectState(
                String sourceSubject,
                String targetSubject,
                boolean dependencyOnly,
                List<FederatedVersion> sourceVersions) {
            this.sourceSubject = sourceSubject;
            this.targetSubject = targetSubject;
            this.dependencyOnly = dependencyOnly;
            this.sourceVersions = List.copyOf(sourceVersions);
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
    private final Map<String, List<FederatedVersion>> sourcePlan = new LinkedHashMap<>();
    private final Map<VersionCoord, FederatedVersion> sourceLookup = new HashMap<>();
    private final Map<VersionCoord, FederatedVersion> destLookup = new HashMap<>();
    private final Map<VersionCoord, String> mappedVersions = new HashMap<>();
    private final Set<String> explicitlySelected = new LinkedHashSet<>();
    private final Map<String, List<String>> preFailures = new LinkedHashMap<>();
    private final List<String> errors = new ArrayList<>();

    SelectiveMirrorSession(FederationPeer source, FederationPeer destination, Options options) {
        this.source = source;
        this.destination = destination;
        this.options = options;
    }

    SyncReport execute() {
        discoverSelectedSubjects();
        List<SubjectState> states = buildSubjectStates();

        boolean progressed = true;
        while (progressed) {
            progressed = false;
            for (SubjectState state : states) {
                if (!state.done) {
                    progressed |= advanceSubject(state);
                }
            }
        }

        for (SubjectState state : states) {
            if (!state.done && state.nextIndex < state.sourceVersions.size()) {
                FederatedVersion stuck = state.sourceVersions.get(state.nextIndex);
                state.conflicts.add("v" + stuck.versionLabel()
                        + ": references unresolved after synchronization: "
                        + describeUnresolved(stuck.references()));
                state.done = true;
            }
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
                        + source.target() + ": " + e.getMessage());
                continue;
            }
            if (rawHistory.isEmpty()) {
                if (!sourcePlan.containsKey(subject)) {
                    preFailures.put(
                            subject,
                            List.of("subject '" + subject + "' was not found in "
                                    + source.target()));
                }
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
            for (FederatedVersion v : staged.versions) {
                for (FederatedReference ref : v.references()) {
                    if (!visited.contains(ref.subject())) {
                        queue.addLast(ref.subject());
                    }
                }
            }
        }
        // Another subject's binary closure can plan versions of a subject whose own history
        // fails. A failed subject writes nothing and is reported once.
        sourcePlan.keySet().removeAll(preFailures.keySet());
    }

    /** Stages the history as the destination can store it, each binary closure split if needed. */
    private void adaptSourceHistory(List<FederatedVersion> rawHistory, StagedPlan staged) {
        for (FederatedVersion version : rawHistory) {
            if (!destination.supportsBinaryDescriptorSets()
                    && version.binaryArtifact() != null
                    && version.references().isEmpty()) {
                DecomposedBinary decomposed =
                        FederationSchemaIdentity.decomposeForTextTarget(version);
                staged.versions.addAll(decomposed.dependencyVersions());
                staged.versions.add(decomposed.rootVersion());
            } else {
                staged.versions.add(version);
            }
        }
    }

    /**
     * The versions one source subject adds to the plan, its own and those split out of its
     * binary closures. They enter the plan together or not at all.
     */
    private final class StagedPlan {
        final List<FederatedVersion> versions = new ArrayList<>();

        void requireNoConflicts() {
            Map<VersionCoord, FederatedVersion> batch = new HashMap<>();
            for (FederatedVersion v : versions) {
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
            for (FederatedVersion v : versions) {
                if (sourceLookup.putIfAbsent(
                        new VersionCoord(v.subject(), v.versionLabel()), v) == null) {
                    sourcePlan.computeIfAbsent(v.subject(), key -> new ArrayList<>()).add(v);
                }
            }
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
        for (Map.Entry<String, List<FederatedVersion>> entry : sourcePlan.entrySet()) {
            String srcSubject = entry.getKey();
            String dstSubject = options.subjectMapper().apply(srcSubject);
            boolean depOnly = !explicitlySelected.contains(srcSubject);
            states.add(new SubjectState(srcSubject, dstSubject, depOnly, entry.getValue()));
        }
        return states;
    }

    private boolean advanceSubject(SubjectState state) {
        if (!state.initialized && !initializeDestinationState(state)) {
            state.done = true;
            return false;
        }
        boolean progressed = false;
        while (state.nextIndex < state.sourceVersions.size()) {
            FederatedVersion candidate = state.sourceVersions.get(state.nextIndex);
            List<FederatedReference> mappedRefs = resolveReferences(state, candidate);
            if (mappedRefs == null) {
                return progressed;
            }
            CompiledIdentity candidateIdentity;
            try {
                candidateIdentity = FederationSchemaIdentity.compile(
                        candidate, this::lookupSourceVersion);
            } catch (RegistryStoreException e) {
                state.conflicts.add("v" + candidate.versionLabel()
                        + ": invalid source schema: " + e.getMessage());
                state.done = true;
                return progressed;
            }

            if (state.nextIndex < state.destVersions.size()) {
                if (matchesExistingDestination(state, candidate, candidateIdentity, mappedRefs)) {
                    FederatedVersion existing = state.destVersions.get(state.nextIndex);
                    mappedVersions.put(
                            new VersionCoord(state.sourceSubject, candidate.versionLabel()),
                            existing.versionLabel());
                    state.alreadyPresent++;
                    state.nextIndex++;
                    progressed = true;
                    continue;
                }
                recordDivergenceOrIncompatibility(state, candidate, candidateIdentity);
                state.done = true;
                return progressed;
            }

            if (!checkCompatibilityBeforeWrite(state, candidate, candidateIdentity)) {
                state.done = true;
                return progressed;
            }

            if (!writeCandidateToDestination(state, candidate, candidateIdentity, mappedRefs)) {
                state.done = true;
                return progressed;
            }
            state.nextIndex++;
            progressed = true;
        }
        state.done = true;
        return progressed;
    }

    private boolean initializeDestinationState(SubjectState state) {
        state.initialized = true;
        List<FederatedVersion> existing;
        try {
            existing = destination.history(state.targetSubject);
        } catch (RegistryStoreException e) {
            state.conflicts.add("failed to read target history for '" + state.targetSubject
                    + "' from " + destination.target() + ": " + e.getMessage());
            return false;
        }
        for (FederatedVersion v : existing) {
            destLookup.put(new VersionCoord(state.targetSubject, v.versionLabel()), v);
            state.destVersions.add(v);
        }
        for (FederatedVersion v : existing) {
            try {
                state.destCompiled.add(
                        FederationSchemaIdentity.compile(v, this::lookupDestVersion));
            } catch (RegistryStoreException e) {
                state.conflicts.add("existing target version " + v.versionLabel()
                        + " could not be compiled: " + e.getMessage());
                return false;
            }
        }
        return true;
    }

    private List<FederatedReference> resolveReferences(
            SubjectState state,
            FederatedVersion candidate) {
        List<FederatedReference> mapped = new ArrayList<>(candidate.references().size());
        for (FederatedReference ref : candidate.references()) {
            if (preFailures.containsKey(ref.subject())) {
                state.conflicts.add("v" + candidate.versionLabel()
                        + ": referenced subject '" + ref.subject() + "' is unavailable");
                state.done = true;
                return null;
            }
            String targetRefSubject = options.subjectMapper().apply(ref.subject());
            String dstVersion = mappedVersions.get(
                    new VersionCoord(ref.subject(), ref.versionLabel()));
            if (dstVersion == null) {
                return null;
            }
            mapped.add(new FederatedReference(ref.name(), targetRefSubject, dstVersion));
        }
        return List.copyOf(mapped);
    }

    private boolean matchesExistingDestination(
            SubjectState state,
            FederatedVersion candidate,
            CompiledIdentity candidateIdentity,
            List<FederatedReference> mappedRefs) {
        FederatedVersion existing = state.destVersions.get(state.nextIndex);
        if (candidate.binaryArtifact() != null
                && existing.binaryArtifact() != null
                && destination.supportsBinaryDescriptorSets()) {
            return candidate.binaryArtifact().descriptorSha256()
                    .equals(existing.binaryArtifact().descriptorSha256())
                    && candidate.binaryArtifact().entryFile()
                            .equals(existing.binaryArtifact().entryFile());
        }
        if (candidate.schemaText().equals(existing.schemaText())
                && mappedRefs.equals(existing.references())) {
            return true;
        }
        CompiledIdentity existingIdentity = state.destCompiled.get(state.nextIndex);
        return FederationSchemaIdentity.equivalent(candidateIdentity, existingIdentity);
    }

    private void recordDivergenceOrIncompatibility(
            SubjectState state,
            FederatedVersion candidate,
            CompiledIdentity candidateIdentity) {
        List<String> violations = evaluateCompatibility(state, candidateIdentity);
        FederatedVersion existing = state.destVersions.get(state.nextIndex);
        if (!violations.isEmpty()) {
            state.conflicts.add("v" + candidate.versionLabel()
                    + ": incompatible with existing target '" + state.targetSubject
                    + "' v" + existing.versionLabel() + ": " + String.join("; ", violations));
        } else {
            state.conflicts.add("v" + candidate.versionLabel()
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
            state.conflicts.add("v" + candidate.versionLabel()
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
            if (candidate.binaryArtifact() != null && destination.supportsBinaryDescriptorSets()) {
                String opId = operationId(state.targetSubject, candidate.versionLabel());
                registered = destination.registerBinaryVersion(
                        state.targetSubject, candidate.binaryArtifact(), opId);
                wroteBinary = registered.created();
            } else {
                registered = destination.registerTextVersion(
                        state.targetSubject, candidate.schemaText(), mappedRefs);
            }
            mappedVersions.put(
                    new VersionCoord(state.sourceSubject, candidate.versionLabel()),
                    registered.versionLabel());
            if (registered.created()) {
                state.mirrored++;
                if (wroteBinary) {
                    state.descriptorsMirrored++;
                }
            } else {
                state.alreadyPresent++;
            }
            FederatedVersion landed = new FederatedVersion(
                    state.targetSubject,
                    registered.versionLabel(),
                    candidate.schemaText(),
                    mappedRefs,
                    candidate.binaryArtifact());
            destLookup.put(new VersionCoord(state.targetSubject, registered.versionLabel()), landed);
            state.destVersions.add(landed);
            state.destCompiled.add(candidateIdentity);
            return true;
        } catch (IncompatibleRegistrationException e) {
            state.conflicts.add("v" + candidate.versionLabel()
                    + ": destination rejected incompatible schema: "
                    + String.join("; ", e.violations()));
            return false;
        } catch (InvalidSchemaException | OperationConflictException e) {
            state.conflicts.add("v" + candidate.versionLabel()
                    + ": destination rejected schema: " + e.getMessage());
            return false;
        } catch (ConcurrentRegistrationConflictException e) {
            state.conflicts.add("v" + candidate.versionLabel()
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

    private String describeUnresolved(List<FederatedReference> references) {
        List<String> names = new ArrayList<>(references.size());
        for (FederatedReference ref : references) {
            VersionCoord coord = new VersionCoord(ref.subject(), ref.versionLabel());
            if (!mappedVersions.containsKey(coord)) {
                names.add(ref.subject() + "@" + ref.versionLabel());
            }
        }
        return names.isEmpty() ? "(none)" : String.join(", ", names);
    }
}
