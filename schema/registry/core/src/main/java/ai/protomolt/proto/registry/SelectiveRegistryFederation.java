package ai.protomolt.proto.registry;

import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.UnaryOperator;

/**
 * Bidirectional subject-selective federation coordinator across Git-backed stores, Confluent
 * Schema Registry endpoints, and Apicurio Registry v3 endpoints.
 *
 * <p>Synchronizes only explicitly selected subjects and the transitive reference closure required
 * to link them. Unselected subjects in both source and destination remain untouched. A source
 * version the destination already holds is matched by its content, not by its number, and
 * short-circuits without a version bump; incompatible or diverged target histories report explicit
 * per-subject conflicts without corrupting dependencies or aborting unrelated selected
 * subjects.</p>
 */
public final class SelectiveRegistryFederation {

    private SelectiveRegistryFederation() {
    }

    /**
     * Configuration for one selective synchronization pass.
     *
     * @param selectedSubjects          explicit set of source subject names to mirror (may be combined with {@code subjectFilter})
     * @param subjectFilter             optional predicate applied to {@code source.subjects()} when non-null
     * @param subjectMapper             maps source subject names to destination subject names
     * @param fallbackCompatibilityMode Confluent-vocabulary mode enforced when destination has none configured
     * @param operationIdPrefix         optional prefix for deterministic binary registration operation
     *                                  IDs, at most {@link #MAX_OPERATION_ID_PREFIX_LENGTH} characters
     */
    public record Options(
            Set<String> selectedSubjects,
            Predicate<String> subjectFilter,
            UnaryOperator<String> subjectMapper,
            String fallbackCompatibilityMode,
            String operationIdPrefix) {

        public Options {
            selectedSubjects = selectedSubjects == null
                    ? Set.of()
                    : Set.copyOf(new LinkedHashSet<>(selectedSubjects));
            if (selectedSubjects.isEmpty() && subjectFilter == null) {
                throw new IllegalArgumentException(
                        "selective federation requires explicit selectedSubjects or subjectFilter");
            }
            for (String subject : selectedSubjects) {
                RegistrationSupport.requireSubject(subject);
            }
            subjectMapper = subjectMapper == null ? UnaryOperator.identity() : subjectMapper;
            fallbackCompatibilityMode = fallbackCompatibilityMode == null
                    ? CompatibilityModes.DEFAULT_GLOBAL
                    : CompatibilityModes.requireValid(fallbackCompatibilityMode);
            operationIdPrefix = operationIdPrefix == null ? "" : operationIdPrefix.trim();
            if (operationIdPrefix.length() > MAX_OPERATION_ID_PREFIX_LENGTH) {
                throw new IllegalArgumentException(
                        "operationIdPrefix is " + operationIdPrefix.length()
                                + " characters, over the limit of "
                                + MAX_OPERATION_ID_PREFIX_LENGTH);
            }
        }

        /**
         * Longest operation-id prefix: it leaves room for the hashed form
         * {@code <prefix>:sha256:<64 hex>} within
         * {@link DescriptorRegistrationRequest#MAX_OPERATION_ID_LENGTH}.
         */
        public static final int MAX_OPERATION_ID_PREFIX_LENGTH =
                DescriptorRegistrationRequest.MAX_OPERATION_ID_LENGTH - ":sha256:".length() - 64;

        /** Mirrors the exact named subjects 1:1 with {@code BACKWARD} fallback compatibility. */
        public static Options forSubjects(Collection<String> subjects) {
            Objects.requireNonNull(subjects, "subjects");
            if (subjects.isEmpty()) {
                throw new IllegalArgumentException("subjects must not be empty");
            }
            return new Options(
                    new LinkedHashSet<>(subjects),
                    null,
                    UnaryOperator.identity(),
                    CompatibilityModes.DEFAULT_GLOBAL,
                    "");
        }

        /** Mirrors subjects matching {@code filter} 1:1 with {@code BACKWARD} fallback compatibility. */
        public static Options matching(Predicate<String> filter) {
            return new Options(
                    Set.of(),
                    Objects.requireNonNull(filter, "filter"),
                    UnaryOperator.identity(),
                    CompatibilityModes.DEFAULT_GLOBAL,
                    "");
        }

        /** Returns a copy mapping destination subject names through {@code mapper}. */
        public Options withSubjectMapper(UnaryOperator<String> mapper) {
            return new Options(
                    selectedSubjects,
                    subjectFilter,
                    Objects.requireNonNull(mapper, "mapper"),
                    fallbackCompatibilityMode,
                    operationIdPrefix);
        }

        /** Returns a copy using {@code mode} when the destination peer reports no subject mode. */
        public Options withFallbackCompatibilityMode(String mode) {
            return new Options(
                    selectedSubjects,
                    subjectFilter,
                    subjectMapper,
                    CompatibilityModes.requireValid(mode),
                    operationIdPrefix);
        }

        /** Returns a copy stamping binary descriptor registrations with {@code prefix}. */
        public Options withOperationIdPrefix(String prefix) {
            return new Options(
                    selectedSubjects,
                    subjectFilter,
                    subjectMapper,
                    fallbackCompatibilityMode,
                    Objects.requireNonNull(prefix, "prefix"));
        }
    }

    /**
     * Synchronization counters for one subject.
     *
     * @param versionsMirrored       number of new versions written to destination
     * @param versionsAlreadyPresent number of versions already present and unchanged in destination
     * @param descriptorsMirrored    number of binary {@code FileDescriptorSet} payloads written
     */
    public record MirrorCounts(
            int versionsMirrored,
            int versionsAlreadyPresent,
            int descriptorsMirrored) {
    }

    /**
     * Per-subject synchronization outcome.
     *
     * @param sourceSubject  subject name in the source peer
     * @param targetSubject  mapped subject name in the destination peer
     * @param dependencyOnly {@code true} when included solely as a transitive reference of a selected subject
     * @param counts         version and binary descriptor write/reuse counts
     * @param conflicts      incompatible, diverged, or unresolvable reasons for this subject
     */
    public record SubjectMirrorOutcome(
            String sourceSubject,
            String targetSubject,
            boolean dependencyOnly,
            MirrorCounts counts,
            List<String> conflicts) {

        public SubjectMirrorOutcome {
            Objects.requireNonNull(sourceSubject, "sourceSubject");
            Objects.requireNonNull(targetSubject, "targetSubject");
            Objects.requireNonNull(counts, "counts");
            conflicts = List.copyOf(Objects.requireNonNull(conflicts, "conflicts"));
        }

        /** Number of new versions written to destination. */
        public int versionsMirrored() {
            return counts.versionsMirrored();
        }

        /** Number of versions already present and unchanged in destination. */
        public int versionsAlreadyPresent() {
            return counts.versionsAlreadyPresent();
        }

        /** Number of binary {@code FileDescriptorSet} payloads written. */
        public int descriptorsMirrored() {
            return counts.descriptorsMirrored();
        }
    }

    /**
     * Aggregate report of one subject-selective synchronization pass.
     *
     * @param sourceTarget      sanitized source target identifier
     * @param destinationTarget sanitized destination target identifier
     * @param subjects          per-subject outcomes in deterministic order
     * @param errors            non-subject errors encountered during discovery
     */
    public record SyncReport(
            String sourceTarget,
            String destinationTarget,
            List<SubjectMirrorOutcome> subjects,
            List<String> errors) {

        public SyncReport {
            Objects.requireNonNull(sourceTarget, "sourceTarget");
            Objects.requireNonNull(destinationTarget, "destinationTarget");
            subjects = List.copyOf(Objects.requireNonNull(subjects, "subjects"));
            errors = List.copyOf(Objects.requireNonNull(errors, "errors"));
        }

        /** Whether any subject recorded a conflict or any discovery error occurred. */
        public boolean hasConflicts() {
            return !errors.isEmpty()
                    || subjects.stream().anyMatch(s -> !s.conflicts().isEmpty());
        }

        /** Total versions written across all mirrored subjects. */
        public int totalVersionsMirrored() {
            return subjects.stream().mapToInt(SubjectMirrorOutcome::versionsMirrored).sum();
        }

        /** Total versions skipped as already present across all mirrored subjects. */
        public int totalVersionsAlreadyPresent() {
            return subjects.stream().mapToInt(SubjectMirrorOutcome::versionsAlreadyPresent).sum();
        }
    }

    /**
     * Mirrors the explicitly selected subjects (and their transitive schema references) from
     * {@code source} to {@code destination}.
     *
     * @param source      source registry peer
     * @param destination destination registry peer
     * @param subjects    non-empty explicit set of source subject names to mirror 1:1
     * @return detailed synchronization report; it also holds the writes that failed, so ask it for
     *         {@link SyncReport#hasConflicts()}
     */
    public static SyncReport mirrorSelected(
            FederationPeer source,
            FederationPeer destination,
            Collection<String> subjects) {
        return mirror(source, destination, Options.forSubjects(subjects));
    }

    /**
     * Mirrors subjects selected by {@code options} (and their transitive schema references) from
     * {@code source} to {@code destination}.
     *
     * @param source      source registry peer
     * @param destination destination registry peer
     * @param options     selection, mapping, and compatibility options
     * @return detailed synchronization report; it also holds the writes that failed, so ask it for
     *         {@link SyncReport#hasConflicts()}
     */
    public static SyncReport mirror(
            FederationPeer source,
            FederationPeer destination,
            Options options) {
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(destination, "destination");
        Objects.requireNonNull(options, "options");
        return new SelectiveMirrorSession(source, destination, options).execute();
    }
}
