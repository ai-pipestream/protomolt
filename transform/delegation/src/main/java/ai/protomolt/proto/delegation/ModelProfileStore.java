package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.contract.DelegationValidation;
import ai.protomolt.proto.delegation.v1.ModelProfile;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Persistence boundary for {@link ModelProfile} declarations and their empirical per-tag
 * scorecards. Implementations may store profiles in memory or project them to a registry
 * config store.
 */
public interface ModelProfileStore {

    /** Validates and persists {@code profile} keyed by {@code profile.getProfileId()}. */
    void save(ModelProfile profile);

    /** Looks up one stored profile by its {@code profile_id}. */
    Optional<ModelProfile> find(String profileId);

    /** Returns every stored profile in deterministic insertion or key order. */
    List<ModelProfile> list();

    /** Creates a thread-safe in-memory {@link ModelProfileStore}. */
    static ModelProfileStore inMemory() {
        return new InMemoryModelProfileStore();
    }
}

final class InMemoryModelProfileStore implements ModelProfileStore {

    private final ReentrantLock lock = new ReentrantLock();
    private final Map<String, ModelProfile> profiles = new LinkedHashMap<>();

    @Override
    public void save(ModelProfile profile) {
        Objects.requireNonNull(profile, "profile");
        DelegationValidation.validate(profile);
        lock.lock();
        try {
            profiles.put(profile.getProfileId(), profile);
        } finally {
            lock.unlock();
        }
    }

    @Override
    public Optional<ModelProfile> find(String profileId) {
        Objects.requireNonNull(profileId, "profileId");
        lock.lock();
        try {
            return Optional.ofNullable(profiles.get(profileId));
        } finally {
            lock.unlock();
        }
    }

    @Override
    public List<ModelProfile> list() {
        lock.lock();
        try {
            return List.copyOf(profiles.values());
        } finally {
            lock.unlock();
        }
    }
}
