package ai.protomolt.proto.graph.spi;

import ai.protomolt.proto.graph.v1.GraphCapability;
import ai.protomolt.proto.graph.v1.GraphProviderCapabilities;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.Set;

/**
 * Explicit-enablement registry over {@link ServiceLoader} and host-configured remote
 * {@link GraphProvider} adapters. Validates every discovered capability declaration
 * fail-closed and refuses duplicate provider names even when disabled.
 */
public final class GraphProviderRegistry implements AutoCloseable {
    private final Map<String, GraphProvider> enabled;

    /** Discovers installed {@link GraphProvider}s from {@code loader} and enables {@code enabledNames}. */
    public static GraphProviderRegistry load(ClassLoader loader, Set<String> enabledNames) {
        Objects.requireNonNull(loader, "loader");
        return new GraphProviderRegistry(ServiceLoader.load(GraphProvider.class, loader), enabledNames);
    }

    /** Constructs a registry from explicit or discovered providers and enables {@code enabledNames}. */
    public GraphProviderRegistry(Iterable<GraphProvider> providers, Set<String> enabledNames) {
        Objects.requireNonNull(providers, "providers");
        Objects.requireNonNull(enabledNames, "enabledNames");
        Map<String, GraphProvider> discovered = new LinkedHashMap<>();
        for (GraphProvider provider : providers) {
            Objects.requireNonNull(provider, "provider");
            GraphProviderCapabilities capabilities =
                    GraphCapabilityGuards.validateCapabilities(provider.capabilities());
            String name = capabilities.getProviderName();
            if (discovered.putIfAbsent(name, provider) != null) {
                throw new IllegalArgumentException("Duplicate graph provider name: " + name);
            }
        }
        Map<String, GraphProvider> selected = new LinkedHashMap<>();
        for (String name : enabledNames) {
            GraphProvider provider = discovered.get(name);
            if (provider == null) {
                throw new IllegalArgumentException("Enabled graph provider is not installed: " + name);
            }
            selected.put(name, provider);
        }
        this.enabled = Map.copyOf(selected);
    }

    /** Returns the capability declarations of enabled providers sorted by {@code provider_name}. */
    public List<GraphProviderCapabilities> capabilities() {
        return enabled.values().stream()
                .map(GraphProvider::capabilities)
                .sorted(Comparator.comparing(GraphProviderCapabilities::getProviderName))
                .toList();
    }

    /** Resolves an enabled provider by {@code providerName} or throws {@link GraphProviderException}. */
    public GraphProvider require(String providerName) {
        Objects.requireNonNull(providerName, "providerName");
        GraphProvider provider = enabled.get(providerName);
        if (provider == null) {
            throw GraphProviderException.notFound("Graph provider is not enabled: " + providerName);
        }
        return provider;
    }

    /** Resolves an enabled provider and verifies it declares {@code requiredCapability} before returning. */
    public GraphProvider require(String providerName, GraphCapability requiredCapability) {
        GraphProvider provider = require(providerName);
        GraphCapabilityGuards.requireCapability(provider.capabilities(), requiredCapability);
        return provider;
    }

    @Override
    public void close() {
        RuntimeException failure = null;
        for (GraphProvider provider : enabled.values()) {
            try {
                provider.close();
            } catch (RuntimeException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }
}
