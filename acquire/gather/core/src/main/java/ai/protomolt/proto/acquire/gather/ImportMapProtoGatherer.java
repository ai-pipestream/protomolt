package ai.protomolt.proto.acquire.gather;

import ai.protomolt.proto.sources.ImportMap;
import ai.protomolt.proto.sources.ImportMapException;
import ai.protomolt.proto.sources.ProtoImports;
import ai.protomolt.proto.sources.ProtoSource;
import ai.protomolt.proto.sources.ProtoSourceCompiler;
import ai.protomolt.proto.sources.ProtoSourceConflictException;
import ai.protomolt.proto.sources.ProtoSourceSet;

import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Offline-first {@link ProtoGatherer} backed by an {@link ImportMap}.
 *
 * <p>Supports three modes through one uniform pipeline:</p>
 * <ul>
 *   <li><b>Standalone import map</b> ({@link #of(ImportMap)}): resolves and verifies every
 *       mapped entry directly into a {@link ProtoSourceSet}.</li>
 *   <li><b>Primary gatherers plus import map</b> ({@link #of(ProtoGatherer, ImportMap)}):
 *       gathers root {@code .proto} files from one or more local gatherers, then resolves all
 *       reachable transitive {@code .proto} and IRI imports through the {@link ImportMap}.</li>
 *   <li><b>Offline override with lazy fallback</b> ({@link Builder#fallback(ProtoGatherer)}):
 *       consults the fallback gatherer only when at least one non-well-known import remains
 *       unmapped and unresolved, pulling only the needed transitive closure of unresolved imports
 *       while keeping the {@link ImportMap} authoritative for any mapped transitive dependency.
 *       When every required import is satisfied by the primary sources and the {@link ImportMap},
 *       the fallback gatherer is never invoked.</li>
 * </ul>
 *
 * <p>Resolution of mapped keys is strictly fail-closed: if a mapped file is missing, unreadable,
 * outside its confined root, oversized, or fails its SHA-256 lock during {@link #gather()}, a
 * {@link GatherException} (with {@link ImportMapException} preserved as {@link Throwable#getCause()})
 * is thrown immediately without ever consulting any configured fallback gatherer.</p>
 */
public final class ImportMapProtoGatherer implements ProtoGatherer {

    private final ImportMap importMap;
    private final List<ProtoGatherer> sources;
    private final ProtoGatherer fallback;
    private final boolean includeAllMappedEntries;

    private ImportMapProtoGatherer(Builder builder) {
        this.importMap = Objects.requireNonNull(builder.importMap, "importMap");
        this.sources = List.copyOf(builder.sources);
        this.fallback = builder.fallback;
        this.includeAllMappedEntries = builder.includeAllMappedEntries;
    }

    /**
     * Creates a gatherer that resolves every entry in {@code importMap} offline.
     *
     * @param importMap offline import map
     * @return standalone offline gatherer
     */
    public static ImportMapProtoGatherer of(ImportMap importMap) {
        return builder().importMap(importMap).build();
    }

    /**
     * Creates a gatherer that collects root {@code .proto} files from {@code source} and
     * resolves their transitive mapped dependencies through {@code importMap}.
     *
     * @param source    primary root gatherer
     * @param importMap offline import map for transitive dependencies
     * @return offline gatherer wrapping {@code source}
     */
    public static ImportMapProtoGatherer of(ProtoGatherer source, ImportMap importMap) {
        return builder().source(source).importMap(importMap).build();
    }

    /**
     * Creates a gatherer that resolves all entries in {@code importMap} first and invokes
     * {@code fallback} only when unmapped transitive imports remain unresolved.
     *
     * @param importMap offline import map
     * @param fallback  lazy fallback gatherer for unmapped transitive dependencies
     * @return offline-first gatherer with lazy fallback
     */
    public static ImportMapProtoGatherer withFallback(ImportMap importMap, ProtoGatherer fallback) {
        return builder().importMap(importMap).fallback(fallback).build();
    }

    /**
     * Creates a new builder for {@link ImportMapProtoGatherer}.
     *
     * @return new builder
     */
    public static Builder builder() {
        return new Builder();
    }

    @Override
    public ProtoSourceSet gather() throws GatherException {
        try {
            ProtoSourceSet current = gatherInitialAndResolveMapped();
            Set<String> unresolved = current.unresolvedImports();
            if (unresolved.isEmpty() || fallback == null) {
                return current;
            }
            return mergeUnmappedFromFallback(current, unresolved);
        } catch (ImportMapException e) {
            throw new GatherException(e.getMessage(), e);
        }
    }

    private ProtoSourceSet gatherInitialAndResolveMapped() throws GatherException {
        if (sources.isEmpty()) {
            ProtoSourceSet allMapped = importMap.resolveAll();
            return resolveTransitiveMapped(allMapped);
        }
        ProtoSourceSet merged = ProtoSourceSet.empty();
        for (ProtoGatherer source : sources) {
            try {
                merged = merged.merge(source.gather());
            } catch (ProtoSourceConflictException e) {
                throw new GatherException(
                        "Conflicting proto sources across gatherers: " + e.getMessage(), e);
            }
        }
        ProtoSourceSet resolved = resolveTransitiveMapped(merged);
        if (includeAllMappedEntries) {
            try {
                resolved = resolveTransitiveMapped(resolved.merge(importMap.resolveAll()));
            } catch (ProtoSourceConflictException e) {
                throw new GatherException(
                        "Conflicting proto sources between primary gatherers and import map: "
                                + e.getMessage(),
                        e);
            }
        }
        return resolved;
    }

    private ProtoSourceSet mergeUnmappedFromFallback(
            ProtoSourceSet current,
            Set<String> unresolved) throws GatherException {
        ProtoSourceSet fallbackSet = fallback.gather();
        ProtoSourceSet.Builder builder = ProtoSourceSet.builder();
        current.sources().forEach(builder::add);
        Set<String> visited = new HashSet<>(current.paths());
        Deque<String> frontier = new ArrayDeque<>(unresolved);
        while (!frontier.isEmpty()) {
            String candidate = frontier.removeFirst();
            if (!visited.add(candidate)) {
                continue;
            }
            // The map comes first: a mapped well-known file must still pass its lock.
            Optional<ProtoSource> mapped = importMap.resolve(candidate);
            if (mapped.isPresent()) {
                ProtoSource mappedSource = mapped.orElseThrow();
                addSource(
                        builder,
                        mappedSource,
                        "Conflicting proto sources while resolving import map: ");
                addImports(frontier, mappedSource);
                continue;
            }
            if (ProtoSourceCompiler.isCompilerSuppliedImport(candidate)) {
                frontier.addAll(ProtoSourceCompiler.importsOfCompilerSupplied(candidate));
                continue;
            }
            Optional<ProtoSource> fromFallback = fallbackSet.get(candidate);
            if (fromFallback.isPresent()) {
                ProtoSource fallbackSource = fromFallback.orElseThrow();
                addSource(
                        builder,
                        fallbackSource,
                        "Conflicting proto sources from fallback gatherer: ");
                addImports(frontier, fallbackSource);
            }
        }
        return builder.build();
    }

    private static void addImports(Deque<String> frontier, ProtoSource source) {
        for (String imported : ProtoImports.of(source.content())) {
            frontier.addLast(ProtoImports.lookupPath(imported));
        }
    }

    private static void addSource(
            ProtoSourceSet.Builder builder,
            ProtoSource source,
            String conflictPrefix) throws GatherException {
        try {
            builder.add(source);
        } catch (ProtoSourceConflictException e) {
            throw new GatherException(conflictPrefix + e.getMessage(), e);
        }
    }

    private ProtoSourceSet resolveTransitiveMapped(ProtoSourceSet set) throws GatherException {
        try {
            return set.resolveImports(importMap);
        } catch (ProtoSourceConflictException e) {
            throw new GatherException(
                    "Conflicting proto sources while resolving import map: " + e.getMessage(), e);
        }
    }

    @Override
    public String origin() {
        StringBuilder out = new StringBuilder("import-map[");
        out.append("base=").append(importMap.baseDir());
        if (!sources.isEmpty()) {
            out.append(", sources=")
                    .append(sources.stream()
                            .map(ProtoGatherer::origin)
                            .collect(Collectors.joining(", ", "[", "]")));
        }
        if (fallback != null) {
            out.append(", fallback=").append(fallback.origin());
        }
        out.append(']');
        return out.toString();
    }

    /**
     * Reports {@code true} whenever all configured primary {@code source} gatherers are available.
     *
     * <p>An unavailable {@code fallback} gatherer (such as a cold-cache remote gatherer in an
     * air-gapped environment) does not mark this gatherer unavailable because offline import-map
     * resolution proceeds without calling the fallback when all required imports are mapped.</p>
     */
    @Override
    public boolean isAvailable() {
        return sources.stream().allMatch(ProtoGatherer::isAvailable);
    }

    /** Builder for {@link ImportMapProtoGatherer}; an {@link ImportMap} is required. */
    public static final class Builder {

        private final List<ProtoGatherer> sources = new ArrayList<>();
        private ImportMap importMap;
        private ProtoGatherer fallback;
        private boolean includeAllMappedEntries;

        private Builder() {
        }

        /**
         * Sets the {@link ImportMap} used for offline resolution and digest verification.
         *
         * @param importMap pre-parsed import map
         * @return this builder
         */
        public Builder importMap(ImportMap importMap) {
            this.importMap = Objects.requireNonNull(importMap, "importMap");
            return this;
        }

        /**
         * Eagerly loads and validates the {@link ImportMap} from a JSON file on disk, confining
         * mapped target paths to the file's parent directory by default.
         *
         * @param importMapFile path to the JSON import-map file
         * @return this builder
         * @throws ImportMapException if the import-map file cannot be read or fails validation
         */
        public Builder importMap(Path importMapFile) {
            this.importMap = ImportMap.load(Objects.requireNonNull(importMapFile, "importMapFile"));
            return this;
        }

        /**
         * Eagerly loads and validates the {@link ImportMap} from a JSON file on disk, confining
         * mapped target paths to {@code confinedRoot}.
         *
         * @param importMapFile path to the JSON import-map file
         * @param confinedRoot  required root directory every mapped target must remain inside
         * @return this builder
         * @throws ImportMapException if the import-map file cannot be read or fails validation
         */
        public Builder importMap(Path importMapFile, Path confinedRoot) {
            this.importMap = ImportMap.load(
                    Objects.requireNonNull(importMapFile, "importMapFile"),
                    Objects.requireNonNull(confinedRoot, "confinedRoot"));
            return this;
        }

        /**
         * Adds a primary gatherer supplying root {@code .proto} files before import-map resolution.
         *
         * @param source primary root gatherer
         * @return this builder
         */
        public Builder source(ProtoGatherer source) {
            sources.add(Objects.requireNonNull(source, "source"));
            return this;
        }

        /**
         * Adds primary gatherers supplying root {@code .proto} files before import-map resolution.
         *
         * @param sources primary root gatherers
         * @return this builder
         */
        public Builder sources(Collection<ProtoGatherer> sources) {
            Objects.requireNonNull(sources, "sources").forEach(this::source);
            return this;
        }

        /**
         * Sets an optional lazy fallback gatherer consulted only when unmapped non-well-known
         * imports remain unresolved after consulting primary sources and the {@link ImportMap}.
         *
         * @param fallback lazy fallback gatherer
         * @return this builder
         */
        public Builder fallback(ProtoGatherer fallback) {
            this.fallback = Objects.requireNonNull(fallback, "fallback");
            return this;
        }

        /**
         * Controls whether every entry in the {@link ImportMap} is staged even when primary
         * {@code source} gatherers are configured and do not transitively import that entry.
         * Defaults to {@code false}.
         *
         * @param includeAllMappedEntries {@code true} to stage all mapped entries unconditionally
         * @return this builder
         */
        public Builder includeAllMappedEntries(boolean includeAllMappedEntries) {
            this.includeAllMappedEntries = includeAllMappedEntries;
            return this;
        }

        /**
         * Builds the immutable {@link ImportMapProtoGatherer}.
         *
         * @return built gatherer
         */
        public ImportMapProtoGatherer build() {
            if (importMap == null) {
                throw new IllegalStateException("importMap is required");
            }
            return new ImportMapProtoGatherer(this);
        }
    }
}
