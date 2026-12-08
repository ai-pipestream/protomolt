package ai.protomolt.proto.registry.service;

import ai.protomolt.proto.actions.Caller;
import ai.protomolt.proto.descriptors.ApiStability;
import ai.protomolt.proto.descriptors.StabilityTier;
import ai.protomolt.proto.registry.ScopedSchemaRegistryStore;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Fine-grained branch-scope, {@code main}-branch, promotion, and Maven publication authorization
 * policy for {@link SchemaRegistryServer}.
 *
 * <p>Evaluated after transport authentication and platform {@code schema-read}/{@code schema-write}
 * scope and budget checks. An unrestricted {@link Caller#operator()} always passes. Scoped
 * principals may be bound to specific {@code refs/heads/scopes/<scope>} branches so a caller
 * restricted to {@code team-a} cannot mutate {@code team-b}, write directly to {@code main}, or
 * promote to {@code main} without explicit promotion authority.</p>
 */
@ApiStability(StabilityTier.STABLE)
@FunctionalInterface
public interface RegistryScopeAuthorizer {

    /** Registry branch or publication capability gated per principal. */
    enum AccessKind {
        /** Read schemas and metadata from a named scope branch. */
        READ_SCOPE,
        /** Create, delete, or register schemas on a named scope branch. */
        WRITE_SCOPE,
        /** Register schemas or mutate configuration directly on {@code main} ({@code HEAD}). */
        WRITE_MAIN,
        /** Atomically promote schemas from a named scope branch onto {@code main}. */
        PROMOTE_TO_MAIN,
        /** Export or publish reproducible Maven descriptor artifacts. */
        PUBLISH_MAVEN
    }

    /**
     * Evaluates whether {@code caller} is permitted to perform {@code kind} on {@code scope}
     * (where {@code scope} is {@code ""} for un-scoped {@code main} operations).
     *
     * @param caller authenticated caller
     * @param kind   requested registry branch or publication capability
     * @param scope  target scope identifier, or {@code ""} when targeting {@code main}
     * @return empty when permitted, or a client-safe refusal message (never containing credentials)
     */
    Optional<String> refuse(Caller caller, AccessKind kind, String scope);

    /** Returns {@code true} when {@code caller} is permitted to perform {@code kind} on {@code scope}. */
    default boolean isAuthorized(Caller caller, AccessKind kind, String scope) {
        Objects.requireNonNull(caller, "caller");
        if (caller.unrestricted()) {
            return true;
        }
        return refuse(caller, kind, scope).isEmpty();
    }

    /** Default policy allowing any caller that already holds the route's platform scope. */
    static RegistryScopeAuthorizer unrestricted() {
        return (caller, kind, scope) -> Optional.empty();
    }

    /** Creates a builder for an explicit allow-list {@link RegistryScopeAuthorizer}. */
    static Builder builder() {
        return new Builder();
    }

    /**
     * Explicit allow-list builder binding principal names to permitted scope branches,
     * {@code main}-write authority, promotion authority, and Maven publication authority.
     */
    final class Builder {

        private final Map<String, PrincipalGrants> grantsByPrincipal = new HashMap<>();
        private boolean allowReadAnyScopeByDefault;

        private Builder() {
        }

        /** Allows any authenticated {@code schema-read} principal to read any scope branch. */
        public Builder allowReadAnyScopeByDefault(boolean allow) {
            this.allowReadAnyScopeByDefault = allow;
            return this;
        }

        /** Grants {@code principal} read access on {@code scope}. */
        public Builder grantScopeRead(String principal, String scope) {
            ScopedSchemaRegistryStore.requireScopeName(scope);
            grantsFor(principal).readScopes.add(scope);
            return this;
        }

        /** Grants {@code principal} both read and write access on {@code scope}. */
        public Builder grantScopeWrite(String principal, String scope) {
            ScopedSchemaRegistryStore.requireScopeName(scope);
            PrincipalGrants grants = grantsFor(principal);
            grants.readScopes.add(scope);
            grants.writeScopes.add(scope);
            return this;
        }

        /** Grants {@code principal} direct write access to {@code main} ({@code HEAD}). */
        public Builder grantMainWrite(String principal) {
            grantsFor(principal).writeMain = true;
            return this;
        }

        /** Grants {@code principal} authority to promote {@code scope} into {@code main}. */
        public Builder grantPromotion(String principal, String scope) {
            ScopedSchemaRegistryStore.requireScopeName(scope);
            PrincipalGrants grants = grantsFor(principal);
            grants.readScopes.add(scope);
            grants.promoteScopes.add(scope);
            return this;
        }

        /** Grants {@code principal} authority to promote any scope branch into {@code main}. */
        public Builder grantPromotionAllScopes(String principal) {
            grantsFor(principal).promoteAllScopes = true;
            return this;
        }

        /** Grants {@code principal} authority to publish Maven descriptor artifacts. */
        public Builder grantMavenPublish(String principal) {
            grantsFor(principal).publishMaven = true;
            return this;
        }

        /** Builds an immutable fail-closed {@link RegistryScopeAuthorizer}. */
        public RegistryScopeAuthorizer build() {
            Map<String, ImmutableGrants> snapshot = new HashMap<>();
            grantsByPrincipal.forEach((name, g) -> snapshot.put(name, g.freeze()));
            Map<String, ImmutableGrants> frozen = Collections.unmodifiableMap(snapshot);
            boolean readAll = allowReadAnyScopeByDefault;
            return (caller, kind, scope) -> evaluate(frozen, readAll, caller, kind, scope);
        }

        private PrincipalGrants grantsFor(String principal) {
            if (principal == null || principal.isBlank()) {
                throw new IllegalArgumentException("principal name must not be blank");
            }
            return grantsByPrincipal.computeIfAbsent(principal, ignored -> new PrincipalGrants());
        }

        private static Optional<String> evaluate(
                Map<String, ImmutableGrants> grantsMap,
                boolean readAll,
                Caller caller,
                AccessKind kind,
                String scope) {
            if (caller.unrestricted()) {
                return Optional.empty();
            }
            ImmutableGrants grants = grantsMap.get(caller.name());
            boolean allowed = switch (kind) {
                case READ_SCOPE -> readAll
                        || (grants != null
                                && (grants.promoteAllScopes() || grants.readScopes().contains(scope)));
                case WRITE_SCOPE -> grants != null && grants.writeScopes().contains(scope);
                case WRITE_MAIN -> grants != null && grants.writeMain();
                case PROMOTE_TO_MAIN -> grants != null
                        && (grants.promoteAllScopes() || grants.promoteScopes().contains(scope));
                case PUBLISH_MAVEN -> grants != null && grants.publishMaven();
            };
            if (allowed) {
                return Optional.empty();
            }
            String target = (scope == null || scope.isEmpty()) ? "main" : "scope '" + scope + "'";
            return Optional.of("caller '" + caller.name() + "' is not authorized for "
                    + kind + " on " + target);
        }

        private static final class PrincipalGrants {
            final Set<String> readScopes = new HashSet<>();
            final Set<String> writeScopes = new HashSet<>();
            final Set<String> promoteScopes = new HashSet<>();
            boolean writeMain;
            boolean promoteAllScopes;
            boolean publishMaven;

            ImmutableGrants freeze() {
                return new ImmutableGrants(
                        Set.copyOf(readScopes),
                        Set.copyOf(writeScopes),
                        Set.copyOf(promoteScopes),
                        writeMain,
                        promoteAllScopes,
                        publishMaven);
            }
        }

        private record ImmutableGrants(
                Set<String> readScopes,
                Set<String> writeScopes,
                Set<String> promoteScopes,
                boolean writeMain,
                boolean promoteAllScopes,
                boolean publishMaven) {
        }
    }
}
