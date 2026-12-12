package ai.protomolt.proto.registry;

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;

/**
 * Optional storage capability for isolated branch-per-scope registry workflows and atomic scope
 * promotion into the primary {@code HEAD} ({@code main}) branch.
 *
 * <p>Each scope maps to an isolated branch namespace (for example {@code refs/heads/scopes/<scope>}
 * in {@code GitSchemaRegistryStore}). Reads and writes on {@link #forScope(String)} operate solely
 * against that scope's committed state without mutating {@code HEAD} or any sibling scope, so
 * draft or incompatible evolutions remain isolated until explicitly promoted via
 * {@link #promoteScope(ScopePromotionRequest)}.</p>
 */
public interface ScopedSchemaRegistryStore extends SchemaRegistryStore {

    /** Maximum length of a registry scope name in UTF-16 code units. */
    int MAX_SCOPE_NAME_LENGTH = 128;

    /**
     * Summary of one active scope branch.
     *
     * @param scope    validated scope identifier
     * @param commitId current commit SHA of the scope branch
     * @param subjects sorted subjects present on the scope branch
     */
    record ScopeInfo(String scope, String commitId, List<String> subjects) {
        public ScopeInfo {
            requireScopeName(scope);
            Objects.requireNonNull(commitId, "commitId");
            if (commitId.isBlank()) {
                throw new IllegalArgumentException("commitId must not be blank");
            }
            subjects = List.copyOf(Objects.requireNonNull(subjects, "subjects"));
        }
    }

    /**
     * Parameters for promoting candidate versions from an isolated scope branch into {@code HEAD}.
     *
     * @param scope                source scope identifier
     * @param subjects             explicit subject subset to promote (with transitive references),
     *                             or empty to promote all subjects with versions absent from {@code HEAD}
     * @param expectedScopeCommit  optional optimistic-concurrency precondition for the scope tip SHA
     * @param expectedTargetCommit optional optimistic-concurrency precondition for the target {@code HEAD} SHA
     */
    record ScopePromotionRequest(
            String scope,
            Set<String> subjects,
            String expectedScopeCommit,
            String expectedTargetCommit) {

        public ScopePromotionRequest {
            requireScopeName(scope);
            subjects = normalizeSubjects(subjects);
            expectedScopeCommit = normalizeOptionalCommit(expectedScopeCommit);
            expectedTargetCommit = normalizeOptionalCommit(expectedTargetCommit);
        }

        /** Creates a request promoting every changed subject in {@code scope} to {@code HEAD}. */
        public static ScopePromotionRequest allSubjects(String scope) {
            return new ScopePromotionRequest(scope, Set.of(), "", "");
        }

        /** Creates a request promoting {@code subjects} (and transitive references) from {@code scope}. */
        public static ScopePromotionRequest selectedSubjects(
                String scope,
                Collection<String> subjects) {
            Objects.requireNonNull(subjects, "subjects");
            return new ScopePromotionRequest(scope, new LinkedHashSet<>(subjects), "", "");
        }

        private static Set<String> normalizeSubjects(Set<String> raw) {
            if (raw == null || raw.isEmpty()) {
                return Set.of();
            }
            // Sorted, not Set.copyOf: an immutable Set iterates in a per-JVM random order, which
            // would change the promotion order and globalId assignment between runs.
            TreeSet<String> copy = new TreeSet<>();
            for (String subject : raw) {
                RegistrationSupport.requireSubject(subject);
                copy.add(subject);
            }
            return Collections.unmodifiableSortedSet(copy);
        }

        private static String normalizeOptionalCommit(String raw) {
            if (raw == null || raw.isBlank()) {
                return "";
            }
            return raw.trim();
        }
    }

    /**
     * Outcome for one subject version promoted from a scope branch onto {@code HEAD}.
     *
     * @param subject          promoted subject name
     * @param scopeVersion     1-based version number on the source scope branch
     * @param targetVersion    1-based version number committed on {@code HEAD}
     * @param globalId         store-wide schema identifier allocated on {@code HEAD}
     * @param binaryDescriptor whether a preserved binary {@code FileDescriptorSet} was promoted
     */
    record PromotedSubject(
            String subject,
            int scopeVersion,
            int targetVersion,
            int globalId,
            boolean binaryDescriptor) {
        public PromotedSubject {
            RegistrationSupport.requireSubject(subject);
            if (scopeVersion < 1 || targetVersion < 1 || globalId < 1) {
                throw new IllegalArgumentException("versions and globalId must be positive");
            }
        }
    }

    /**
     * Result of an atomic scope promotion into {@code HEAD}.
     *
     * @param scope          source scope identifier
     * @param sourceCommitId source scope commit SHA evaluated during promotion
     * @param targetCommitId post-promotion {@code HEAD} commit SHA (empty only when target remains unborn)
     * @param promoted       ordered subject versions committed in the promotion transaction
     * @param noop           {@code true} when all selected scope versions were already present on {@code HEAD}
     */
    record ScopePromotionResult(
            String scope,
            String sourceCommitId,
            String targetCommitId,
            List<PromotedSubject> promoted,
            boolean noop) {
        public ScopePromotionResult {
            requireScopeName(scope);
            Objects.requireNonNull(sourceCommitId, "sourceCommitId");
            Objects.requireNonNull(targetCommitId, "targetCommitId");
            promoted = List.copyOf(Objects.requireNonNull(promoted, "promoted"));
        }
    }

    /**
     * Validates a single-segment registry scope identifier without regular expressions.
     *
     * <p>Admits {@code [a-z0-9][a-z0-9._-]*} up to {@link #MAX_SCOPE_NAME_LENGTH} characters
     * while rejecting slashes, backslashes, control characters, {@code ..} sequences, trailing
     * dots, {@code .lock} suffixes, and reserved Git ref identifiers ({@code HEAD}, {@code main},
     * {@code master}). Scope names are lowercase: on a case-insensitive filesystem the loose refs
     * {@code scopes/Team} and {@code scopes/team} are one file, so two names differing only in
     * case would share a branch while the authorizer treats them as two scopes.</p>
     *
     * @param scope candidate scope name
     * @throws IllegalArgumentException if {@code scope} is null, blank, or invalid
     */
    static void requireScopeName(String scope) {
        if (scope == null || scope.isEmpty()) {
            throw new IllegalArgumentException("scope name must not be blank");
        }
        if (scope.length() > MAX_SCOPE_NAME_LENGTH) {
            throw new IllegalArgumentException(
                    "scope name exceeds " + MAX_SCOPE_NAME_LENGTH + " characters: '" + scope + "'");
        }
        char first = scope.charAt(0);
        if (!isAsciiAlphaNumeric(first)) {
            throw new IllegalArgumentException(
                    "scope name must start with an ASCII letter or digit: '" + scope + "'");
        }
        if (scope.charAt(scope.length() - 1) == '.') {
            throw new IllegalArgumentException(
                    "scope name must not end with '.': '" + scope + "'");
        }
        String lower = scope.toLowerCase(Locale.ROOT);
        if (lower.endsWith(".lock")) {
            throw new IllegalArgumentException(
                    "scope name must not end with '.lock': '" + scope + "'");
        }
        if (lower.equals("head") || lower.equals("main") || lower.equals("master")) {
            throw new IllegalArgumentException(
                    "scope name '" + scope + "' is reserved for primary branch references");
        }
        for (int i = 0; i < scope.length(); i++) {
            char c = scope.charAt(i);
            if (c >= 'A' && c <= 'Z') {
                throw new IllegalArgumentException(
                        "scope names are lowercase, so they cannot alias on a case-insensitive"
                                + " filesystem: '" + scope + "'");
            }
            if (!isAsciiAlphaNumeric(c) && c != '.' && c != '_' && c != '-') {
                throw new IllegalArgumentException(
                        "scope name uses [a-z0-9._-] without slashes or whitespace: '"
                                + scope + "'");
            }
            if (c == '.' && i + 1 < scope.length() && scope.charAt(i + 1) == '.') {
                throw new IllegalArgumentException(
                        "scope name must not contain '..': '" + scope + "'");
            }
        }
    }

    private static boolean isAsciiAlphaNumeric(char c) {
        return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9');
    }

    /** Returns every existing scope identifier in lexicographical order. */
    List<String> scopes() throws RegistryStoreException;

    /** Returns metadata for {@code scope} when its branch exists. */
    Optional<ScopeInfo> scopeInfo(String scope) throws RegistryStoreException;

    /**
     * Forks {@code scope} from the current {@code HEAD} commit when absent, or returns the
     * existing scope branch metadata idempotently when already created.
     */
    ScopeInfo createScope(String scope) throws RegistryStoreException;

    /**
     * Deletes the named scope branch without affecting {@code HEAD} or sibling scopes.
     *
     * @return {@code true} if the scope branch existed and was removed
     */
    boolean deleteScope(String scope) throws RegistryStoreException;

    /**
     * Returns an isolated {@link SchemaRegistryStore} view bound to {@code scope}.
     *
     * <p>Reads observe {@code scope}'s committed branch state (or {@code HEAD} before the scope's
     * first commit); writes fork from {@code HEAD} on first mutation when absent and advance only
     * {@code scope}'s branch ref atomically.</p>
     */
    SchemaRegistryStore forScope(String scope);

    /**
     * Whether {@code scope}'s branch exists, without loading its index.
     */
    boolean scopeExists(String scope) throws RegistryStoreException;

    /**
     * Returns a view like {@link #forScope(String)} whose writes refuse, with
     * {@link ConcurrentRegistrationConflictException}, when {@code scope}'s branch does not exist
     * at commit time, instead of forking it again from {@code HEAD}. A server serving an
     * existing scope uses it, so a write racing a delete cannot resurrect the scope.
     */
    SchemaRegistryStore forExistingScope(String scope);

    /**
     * Atomically promotes selected or all changed subjects from {@code request.scope()} onto
     * {@code HEAD}, validating transitive references, schema compilation, binary descriptor
     * linkage, and effective target compatibility before advancing {@code HEAD} via
     * compare-and-swap.
     *
     * @throws ScopeNotFoundException                  if the source scope branch does not exist
     * @throws IncompatibleRegistrationException       if any promoted version violates target compatibility
     * @throws InvalidSchemaException                  if any promoted version fails compilation or descriptor linkage
     * @throws ReferenceNotFoundException              if a referenced dependency is missing
     * @throws ConcurrentRegistrationConflictException if {@code HEAD} or the scope tip moved concurrently
     */
    ScopePromotionResult promoteScope(ScopePromotionRequest request) throws RegistryStoreException;
}
