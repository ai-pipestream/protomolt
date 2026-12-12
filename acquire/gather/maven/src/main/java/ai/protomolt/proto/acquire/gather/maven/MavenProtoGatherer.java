package ai.protomolt.proto.acquire.gather.maven;

import ai.protomolt.proto.acquire.gather.GatherException;
import ai.protomolt.proto.acquire.gather.JarProtoExtraction;
import ai.protomolt.proto.acquire.gather.ProtoGatherer;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import ai.protomolt.proto.grpc.policy.OutboundTransferLimits;
import ai.protomolt.proto.sources.ProtoSourceSet;

import org.apache.maven.repository.internal.MavenRepositorySystemUtils;
import org.eclipse.aether.DefaultRepositorySystemSession;
import org.eclipse.aether.RepositorySystem;
import org.eclipse.aether.artifact.Artifact;
import org.eclipse.aether.artifact.DefaultArtifact;
import org.eclipse.aether.collection.CollectRequest;
import org.eclipse.aether.graph.Dependency;
import org.eclipse.aether.repository.LocalRepository;
import org.eclipse.aether.repository.RemoteRepository;
import org.eclipse.aether.resolution.ArtifactRequest;
import org.eclipse.aether.resolution.ArtifactResult;
import org.eclipse.aether.resolution.DependencyRequest;
import org.eclipse.aether.spi.connector.transport.TransporterFactory;
import org.eclipse.aether.supplier.RepositorySystemSupplier;
import org.eclipse.aether.transport.http.ChecksumExtractor;
import org.eclipse.aether.util.artifact.JavaScopes;
import org.eclipse.aether.util.filter.DependencyFilterUtils;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Gathers {@code .proto} entries from Maven artifacts resolved by coordinate.
 *
 * <p>Artifacts are resolved with the standalone Maven Resolver (no Maven installation needed)
 * against the configured remote repositories (default: Maven Central) through a local
 * repository cache (default: {@code ${user.home}/.m2/repository}), enforcing the configured
 * {@link OutboundChannelPolicy} on every remote HTTP/HTTPS repository connection with no
 * unguarded transport fallback. POMs and jars stream to the local repository under
 * {@link OutboundTransferLimits} (by default the operator's
 * {@link OutboundTransferLimits#fromEnvironment()}), not under the gRPC message cap and deadline.
 * Local {@code file:} repository URLs, including ones declared inside fetched POMs, are
 * admitted only with {@link Builder#allowLocalFileRepositories(boolean)} or a policy that
 * explicitly allows the {@code file} scheme; the local cache location does not admit them.</p>
 *
 * <p>Jar entries are extracted exactly like {@link ai.protomolt.proto.acquire.gather.JarProtoGatherer}
 * does it (shared {@link JarProtoExtraction}): in-jar paths become import paths and
 * {@code google/protobuf/**} entries are skipped by default because the compiler supplies the
 * well-known types. Each file's origin is {@code maven:<coordinate>}.</p>
 */
public final class MavenProtoGatherer implements ProtoGatherer {

    private static final String MAVEN_CENTRAL = "https://repo.maven.apache.org/maven2/";

    private final List<String> coordinates;
    private final List<String> repositories;
    private final Path localRepository;
    private final boolean transitive;
    private final JarProtoExtraction.Options extractionOptions;
    private final OutboundHttpClient httpClient;
    private final boolean allowLocalFileRepositories;
    private final OutboundTransferLimits transferLimits;

    private MavenProtoGatherer(Builder builder) {
        this.coordinates = List.copyOf(builder.coordinates);
        this.repositories = builder.repositories.isEmpty()
                ? List.of(MAVEN_CENTRAL)
                : List.copyOf(builder.repositories);
        this.localRepository = (builder.localRepository != null
                ? builder.localRepository
                : Path.of(System.getProperty("user.home"), ".m2", "repository"))
                .toAbsolutePath().normalize();
        this.transitive = builder.transitive;
        this.extractionOptions = new JarProtoExtraction.Options(
                builder.includeGoogleWellKnownTypes, List.of(), List.of());
        OutboundChannelPolicy effectivePolicy = builder.outboundPolicy != null
                ? builder.outboundPolicy
                : (builder.outboundHttpClient != null
                        ? builder.outboundHttpClient.policy()
                        : OutboundChannelPolicy.defaults());
        this.httpClient = builder.outboundHttpClient != null
                ? builder.outboundHttpClient
                : new OutboundHttpClient(effectivePolicy);
        this.allowLocalFileRepositories =
                builder.allowLocalFileRepositories || this.httpClient.allowsScheme("file");
        this.transferLimits = builder.transferLimits != null
                ? builder.transferLimits
                : OutboundTransferLimits.fromEnvironment();
    }

    public static Builder builder() {
        return new Builder();
    }

    @Override
    public ProtoSourceSet gather() throws GatherException {
        Map<String, Path> jarsByCoordinate = resolve();
        ProtoSourceSet.Builder builder = ProtoSourceSet.builder();
        for (Map.Entry<String, Path> entry : jarsByCoordinate.entrySet()) {
            try {
                JarProtoExtraction.extract(entry.getValue(), "maven:" + entry.getKey(), extractionOptions)
                        .forEach(builder::add);
            } catch (IOException e) {
                throw new GatherException("Failed reading resolved artifact " + entry.getKey()
                        + " (" + entry.getValue() + ")", e);
            } catch (IllegalStateException e) {
                throw new GatherException("Conflicting proto sources: " + e.getMessage(), e);
            }
        }
        return builder.build();
    }

    private record ResolutionContext(RepositorySystem system,
                                     DefaultRepositorySystemSession session,
                                     List<RemoteRepository> remotes) {
    }

    /** Resolved jar per coordinate, insertion-ordered and de-duplicated. */
    private Map<String, Path> resolve() throws GatherException {
        validateConfiguredRepositories();
        RepositorySystem system = createPolicyRepositorySystem();
        try {
            DefaultRepositorySystemSession session = MavenRepositorySystemUtils.newSession();
            session.setLocalRepositoryManager(system.newLocalRepositoryManager(
                    session, new LocalRepository(localRepository.toFile())));
            ResolutionContext ctx = new ResolutionContext(system, session, remoteRepositories());
            Map<String, Path> resolved = new LinkedHashMap<>();
            for (String coordinate : coordinates) {
                Artifact artifact = parse(coordinate);
                if (transitive) {
                    resolveTransitively(ctx, artifact, coordinate, resolved);
                } else {
                    resolveSingle(ctx, artifact, coordinate, resolved);
                }
            }
            return resolved;
        } finally {
            system.shutdown();
        }
    }

    private void validateConfiguredRepositories() throws GatherException {
        for (String repoUrl : repositories) {
            try {
                httpClient.validateRepositoryUri(repoUrl, allowLocalFileRepositories);
            } catch (OutboundChannelPolicyException e) {
                throw new GatherException(
                        "Outbound policy refused Maven repository "
                                + OutboundHttpClient.sanitizeUriText(repoUrl)
                                + ": " + e.getMessage(),
                        e);
            }
        }
    }

    private RepositorySystem createPolicyRepositorySystem() {
        PolicyMavenTransporterFactory factory =
                new PolicyMavenTransporterFactory(
                        httpClient, allowLocalFileRepositories, transferLimits);
        return new RepositorySystemSupplier() {
            @Override
            protected Map<String, TransporterFactory> getTransporterFactories(
                    Map<String, ChecksumExtractor> extractors) {
                return Map.of("protomolt-outbound-policy", factory);
            }
        }.get();
    }

    private static void resolveSingle(ResolutionContext ctx, Artifact artifact,
                                      String coordinate, Map<String, Path> resolved)
            throws GatherException {
        try {
            ArtifactResult result = ctx.system().resolveArtifact(ctx.session(),
                    new ArtifactRequest(artifact, ctx.remotes(), null));
            resolved.putIfAbsent(coordinate, result.getArtifact().getFile().toPath());
        } catch (Exception e) {
            OutboundChannelPolicyException policyCause = findPolicyCause(e);
            String detail = policyCause != null ? ": " + policyCause.getMessage() : "";
            throw new GatherException("Failed resolving Maven artifact " + coordinate + detail, e);
        }
    }

    private static void resolveTransitively(ResolutionContext ctx, Artifact artifact,
                                            String coordinate, Map<String, Path> resolved)
            throws GatherException {
        try {
            CollectRequest collect = new CollectRequest(
                    new Dependency(artifact, JavaScopes.RUNTIME), ctx.remotes());
            DependencyRequest request = new DependencyRequest(collect,
                    DependencyFilterUtils.classpathFilter(JavaScopes.RUNTIME));
            for (ArtifactResult result : ctx.system().resolveDependencies(ctx.session(), request)
                    .getArtifactResults()) {
                Artifact a = result.getArtifact();
                resolved.putIfAbsent(coordinateOf(a), a.getFile().toPath());
            }
        } catch (Exception e) {
            OutboundChannelPolicyException policyCause = findPolicyCause(e);
            String detail = policyCause != null ? ": " + policyCause.getMessage() : "";
            throw new GatherException(
                    "Failed resolving Maven dependency graph of " + coordinate + detail, e);
        }
    }

    private static OutboundChannelPolicyException findPolicyCause(Throwable t) {
        for (Throwable cur = t; cur != null; cur = cur.getCause()) {
            if (cur instanceof OutboundChannelPolicyException policyEx) {
                return policyEx;
            }
        }
        return null;
    }

    private static String coordinateOf(Artifact artifact) {
        String base = artifact.getGroupId() + ":" + artifact.getArtifactId() + ":" + artifact.getVersion();
        return artifact.getClassifier().isEmpty() ? base : base + ":" + artifact.getClassifier();
    }

    private List<RemoteRepository> remoteRepositories() {
        List<RemoteRepository> remotes = new ArrayList<>(repositories.size());
        for (int i = 0; i < repositories.size(); i++) {
            remotes.add(new RemoteRepository.Builder("repo" + i, "default", repositories.get(i)).build());
        }
        return remotes;
    }

    /** Parses {@code group:artifact:version} or {@code group:artifact:version:classifier}. */
    private static Artifact parse(String coordinate) throws GatherException {
        List<String> parts = splitOnColon(coordinate);
        if ((parts.size() != 3 && parts.size() != 4)
                || parts.stream().anyMatch(String::isBlank)) {
            throw new GatherException("Invalid Maven coordinate '" + coordinate
                    + "'; expected group:artifact:version[:classifier]");
        }
        String classifier = parts.size() == 4 ? parts.get(3) : "";
        return new DefaultArtifact(parts.get(0), parts.get(1), classifier, "jar", parts.get(2));
    }

    /**
     * {@link String#split(String)} (limit 0) on {@code ':'} without regex: an empty input is
     * one empty token, trailing empty tokens are dropped, leading and interior empty tokens
     * are kept.
     */
    private static List<String> splitOnColon(String coordinate) {
        if (coordinate.isEmpty()) {
            return List.of("");
        }
        List<String> parts = new ArrayList<>();
        int start = 0;
        int colon;
        while ((colon = coordinate.indexOf(':', start)) >= 0) {
            parts.add(coordinate.substring(start, colon));
            start = colon + 1;
        }
        parts.add(coordinate.substring(start));
        int end = parts.size();
        while (end > 0 && parts.get(end - 1).isEmpty()) {
            end--;
        }
        return parts.subList(0, end);
    }

    @Override
    public String origin() {
        return "maven:" + String.join(",", coordinates);
    }

    /** Builder for {@link MavenProtoGatherer}; at least one coordinate is required. */
    public static final class Builder {

        private final List<String> coordinates = new ArrayList<>();
        private final List<String> repositories = new ArrayList<>();
        private Path localRepository;
        private boolean transitive = false;
        private boolean includeGoogleWellKnownTypes = false;
        private OutboundChannelPolicy outboundPolicy;
        private OutboundHttpClient outboundHttpClient;
        private OutboundTransferLimits transferLimits;
        private boolean allowLocalFileRepositories;

        private Builder() {
        }

        /** Adds a {@code group:artifact:version[:classifier]} coordinate. */
        public Builder coordinate(String coordinate) {
            coordinates.add(Objects.requireNonNull(coordinate, "coordinate"));
            return this;
        }

        /** Adds {@code group:artifact:version[:classifier]} coordinates. */
        public Builder coordinates(List<String> coordinates) {
            Objects.requireNonNull(coordinates, "coordinates").forEach(this::coordinate);
            return this;
        }

        /** Remote repository URLs to resolve from; default is Maven Central. */
        public Builder repositories(List<String> urls) {
            repositories.addAll(Objects.requireNonNull(urls, "urls"));
            return this;
        }

        /** Local repository cache; default {@code ${user.home}/.m2/repository}. */
        public Builder localRepository(Path localRepository) {
            this.localRepository = Objects.requireNonNull(localRepository, "localRepository");
            return this;
        }

        /** When {@code true}, resolves the runtime dependency graph and scans every jar. */
        public Builder transitive(boolean transitive) {
            this.transitive = transitive;
            return this;
        }

        /** Whether to extract {@code google/protobuf/**} entries; see {@link JarProtoExtraction}. */
        public Builder includeGoogleWellKnownTypes(boolean include) {
            this.includeGoogleWellKnownTypes = include;
            return this;
        }

        /** Shared outbound policy enforced on every remote repository request. */
        public Builder outboundPolicy(OutboundChannelPolicy outboundPolicy) {
            this.outboundPolicy = Objects.requireNonNull(outboundPolicy, "outboundPolicy");
            return this;
        }

        /**
         * Budget for each POM and jar download; default
         * {@link OutboundTransferLimits#fromEnvironment()}.
         */
        public Builder transferLimits(OutboundTransferLimits transferLimits) {
            this.transferLimits = Objects.requireNonNull(transferLimits, "transferLimits");
            return this;
        }

        /**
         * Admits local {@code file:} repositories, both configured ones and ones declared in
         * fetched POMs; default {@code false} (a policy allowing the {@code file} scheme also
         * admits them).
         */
        public Builder allowLocalFileRepositories(boolean allow) {
            this.allowLocalFileRepositories = allow;
            return this;
        }

        Builder outboundHttpClient(OutboundHttpClient outboundHttpClient) {
            this.outboundHttpClient = Objects.requireNonNull(outboundHttpClient, "outboundHttpClient");
            return this;
        }

        public MavenProtoGatherer build() {
            if (coordinates.isEmpty()) {
                throw new IllegalStateException("At least one coordinate is required");
            }
            return new MavenProtoGatherer(this);
        }
    }
}
