package ai.protomolt.proto.agenthost;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.ServiceLoader;
import java.util.Set;

/**
 * Immutable registry of {@link WorkerProviderFactory} adapters discovered through
 * {@link ServiceLoader} and programmatic registration.
 */
public final class WorkerProviderRegistry {

    private final Map<String, WorkerProviderFactory> factories;

    private WorkerProviderRegistry(Map<String, WorkerProviderFactory> factories) {
        this.factories = Collections.unmodifiableMap(new LinkedHashMap<>(factories));
    }

    /** Returns an empty registry for programmatic assembly. */
    public static WorkerProviderRegistry empty() {
        return new WorkerProviderRegistry(Map.of());
    }

    /**
     * Returns a registry pre-populated with all built-in provider adapters plus any
     * {@link WorkerProviderFactory} services discovered on the classpath.
     */
    public static WorkerProviderRegistry defaults() {
        return defaults(WorkerProviderRegistry.class.getClassLoader());
    }

    /** Loads built-in adapters plus {@link ServiceLoader} factories from {@code classLoader}. */
    public static WorkerProviderRegistry defaults(ClassLoader classLoader) {
        Objects.requireNonNull(classLoader, "classLoader");
        Map<String, WorkerProviderFactory> loaded = new LinkedHashMap<>();
        for (WorkerProviderFactory builtin : BuiltInProviderFactories.all()) {
            loaded.put(normalizeName(builtin.name()), builtin);
        }
        for (WorkerProviderFactory discovered
                : ServiceLoader.load(WorkerProviderFactory.class, classLoader)) {
            loaded.put(normalizeName(discovered.name()), discovered);
        }
        return new WorkerProviderRegistry(loaded);
    }

    /** Returns a copy of this registry with {@code factory} registered under its name. */
    public WorkerProviderRegistry register(WorkerProviderFactory factory) {
        Objects.requireNonNull(factory, "factory");
        String key = normalizeName(factory.name());
        Map<String, WorkerProviderFactory> next = new LinkedHashMap<>(factories);
        next.put(key, factory);
        return new WorkerProviderRegistry(next);
    }

    /** Looks up a registered factory by case-insensitive provider name. */
    public Optional<WorkerProviderFactory> find(String name) {
        if (name == null || name.isBlank()) {
            return Optional.empty();
        }
        return Optional.ofNullable(factories.get(name.toLowerCase(Locale.ROOT)));
    }

    /** Resolves a registered factory or throws {@link IllegalArgumentException}. */
    public WorkerProviderFactory require(String name) {
        return find(name).orElseThrow(() -> new IllegalArgumentException(
                "provider must be one of " + names()));
    }

    /** Returns all registered provider names in registration order. */
    public Set<String> names() {
        return factories.keySet();
    }

    private static String normalizeName(String name) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("provider name must not be blank");
        }
        String normalized = name.toLowerCase(Locale.ROOT);
        if (!AgentHost.Config.isIdentity(normalized)) {
            throw new IllegalArgumentException("invalid provider name: " + name);
        }
        return normalized;
    }
}
