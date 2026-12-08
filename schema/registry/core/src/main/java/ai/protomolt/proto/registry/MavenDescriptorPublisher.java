package ai.protomolt.proto.registry;

import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;

import java.io.IOException;
import java.net.URI;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.Base64;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Publishes {@link MavenDescriptorArtifact}s to either a local Maven directory layout or a remote
 * HTTP(S) Maven repository guarded by {@link OutboundChannelPolicy}.
 *
 * <p>Every publication enforces write-once release immutability: re-publishing identical bytes for
 * an existing coordinate returns an idempotent {@code replayed = true} outcome, while attempting to
 * overwrite an existing coordinate with different content fails closed with
 * {@link MavenPublicationConflictException}. Remote publications route exclusively through
 * {@link OutboundHttpClient} with zero unguarded transport fallback and never include raw
 * credentials in exceptions, logs, or returned records.</p>
 */
public final class MavenDescriptorPublisher {

    private static final String CONTENT_TYPE_JAR = "application/java-archive";
    private static final String CONTENT_TYPE_XML = "application/xml; charset=utf-8";
    private static final String CONTENT_TYPE_TEXT = "text/plain; charset=utf-8";
    private static final String HEADER_AUTHORIZATION = "Authorization";
    private static final String HEADER_CONTENT_TYPE = "Content-Type";
    private static final String DETERMINISTIC_LAST_UPDATED = "20200101000000";
    private static final String PUBLISH_LOCK_FILE = ".publish.lock";
    private static final ConcurrentMap<Path, ReentrantLock> DIRECTORY_LOCKS =
            new ConcurrentHashMap<>();

    /**
     * Outcome of publishing one {@link MavenDescriptorArtifact}.
     *
     * @param coordinate           published Maven coordinate
     * @param targetRepository     sanitized target repository URI or directory identifier
     * @param jarSha256            lowercase SHA-256 hex digest of the published JAR
     * @param pomSha256            lowercase SHA-256 hex digest of the published POM
     * @param descriptorSha256     lowercase SHA-256 hex digest of {@code descriptor-set.pb}
     * @param canonicalFingerprint canonical {@code DescriptorFingerprints} SHA-256 digest
     * @param replayed             {@code true} when identical bytes were already published
     */
    public record PublicationResult(
            MavenCoordinate coordinate,
            String targetRepository,
            String jarSha256,
            String pomSha256,
            String descriptorSha256,
            String canonicalFingerprint,
            boolean replayed) {
        public PublicationResult {
            Objects.requireNonNull(coordinate, "coordinate");
            Objects.requireNonNull(targetRepository, "targetRepository");
            Objects.requireNonNull(jarSha256, "jarSha256");
            Objects.requireNonNull(pomSha256, "pomSha256");
            Objects.requireNonNull(descriptorSha256, "descriptorSha256");
            Objects.requireNonNull(canonicalFingerprint, "canonicalFingerprint");
        }
    }

    private final OutboundHttpClient httpClient;
    private final String authorizationHeader;

    private MavenDescriptorPublisher(Builder builder) {
        OutboundChannelPolicy effectivePolicy = builder.outboundPolicy != null
                ? builder.outboundPolicy
                : (builder.outboundHttpClient != null
                        ? builder.outboundHttpClient.policy()
                        : OutboundChannelPolicy.defaults());
        this.httpClient = builder.outboundHttpClient != null
                ? builder.outboundHttpClient
                : new OutboundHttpClient(effectivePolicy);
        this.authorizationHeader = builder.authorizationHeader;
    }

    /** Creates a builder for {@link MavenDescriptorPublisher}. */
    public static Builder builder() {
        return new Builder();
    }

    /** Returns the shared {@link OutboundChannelPolicy} enforced on remote HTTP publications. */
    public OutboundChannelPolicy policy() {
        return httpClient.policy();
    }

    /**
     * Publishes {@code artifact} into a local filesystem Maven repository directory layout
     * ({@code <group>/<artifact>/<version>/} plus {@code maven-metadata.xml} and
     * {@code .sha256}/{@code .sha1}/{@code .md5} sidecars).
     *
     * @param repositoryRoot target Maven repository root directory
     * @param artifact       reproducible descriptor artifact to publish
     * @return publication outcome
     * @throws MavenPublicationConflictException if the coordinate exists with different bytes
     * @throws RegistryStoreException            on filesystem I/O failure
     */
    public PublicationResult publishToDirectory(
            Path repositoryRoot,
            MavenDescriptorArtifact artifact) {
        Objects.requireNonNull(repositoryRoot, "repositoryRoot");
        Objects.requireNonNull(artifact, "artifact");
        Path root = repositoryRoot.toAbsolutePath().normalize();
        MavenCoordinate coord = artifact.coordinate();
        Path jarPath = resolveInsideRoot(root, coord.jarRelativePath());
        Path pomPath = resolveInsideRoot(root, coord.pomRelativePath());
        Path metadataPath = resolveInsideRoot(root, coord.metadataRelativePath());
        Path lockPath = metadataPath.getParent().resolve(PUBLISH_LOCK_FILE);
        String targetLabel = root.toUri().toString();
        ReentrantLock jvmLock =
                DIRECTORY_LOCKS.computeIfAbsent(lockPath, ignored -> new ReentrantLock());
        jvmLock.lock();
        try {
            Files.createDirectories(lockPath.getParent());
            try (FileChannel channel = FileChannel.open(
                    lockPath, StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                 FileLock ignored = channel.lock()) {
                return publishToDirectoryLocked(
                        coord, jarPath, pomPath, metadataPath, artifact, targetLabel);
            }
        } catch (MavenPublicationConflictException e) {
            throw e;
        } catch (IOException e) {
            throw new RegistryStoreException(
                    "Failed writing Maven artifact '" + coord.toCanonicalString() + "' to directory",
                    e);
        } finally {
            jvmLock.unlock();
        }
    }

    private PublicationResult publishToDirectoryLocked(
            MavenCoordinate coord,
            Path jarPath,
            Path pomPath,
            Path metadataPath,
            MavenDescriptorArtifact artifact,
            String targetLabel) throws IOException {
        if (Files.exists(jarPath)) {
            String existingJarSha = MavenDescriptorArtifact.sha256(Files.readAllBytes(jarPath));
            if (!existingJarSha.equals(artifact.jarSha256())) {
                throw new MavenPublicationConflictException(
                        coord, existingJarSha, artifact.jarSha256(), "local directory repository");
            }
            if (coord.classifier().isEmpty() && Files.exists(pomPath)) {
                String existingPomSha =
                        MavenDescriptorArtifact.sha256(Files.readAllBytes(pomPath));
                if (!existingPomSha.equals(artifact.pomSha256())) {
                    throw new MavenPublicationConflictException(
                            coord,
                            existingPomSha,
                            artifact.pomSha256(),
                            "local directory POM mismatch");
                }
            }
            return toResult(artifact, targetLabel, true);
        }

        if (coord.classifier().isEmpty() || !Files.exists(pomPath)) {
            byte[] pomBytes = artifact.pomXml().getBytes(StandardCharsets.UTF_8);
            writeFileWithChecksums(
                    pomPath,
                    pomBytes,
                    artifact.pomSha256(),
                    artifact.pomSha1(),
                    artifact.pomMd5());
        }
        writeFileWithChecksums(
                jarPath,
                artifact.jarBytes().toByteArray(),
                artifact.jarSha256(),
                artifact.jarSha1(),
                artifact.jarMd5());

        String existingMetadata = Files.exists(metadataPath)
                ? Files.readString(metadataPath, StandardCharsets.UTF_8)
                : "";
        byte[] mergedMetadata = buildMavenMetadataXml(coord, existingMetadata)
                .getBytes(StandardCharsets.UTF_8);
        writeFileWithChecksums(
                metadataPath,
                mergedMetadata,
                MavenDescriptorArtifact.sha256(mergedMetadata),
                MavenDescriptorArtifact.digest("SHA-1", mergedMetadata),
                MavenDescriptorArtifact.digest("MD5", mergedMetadata));

        return toResult(artifact, targetLabel, false);
    }

    /**
     * Publishes {@code artifact} to a remote HTTP(S) Maven repository through
     * {@link OutboundHttpClient} under the configured {@link OutboundChannelPolicy}.
     *
     * @param repositoryUri remote HTTP or HTTPS Maven repository base URI
     * @param artifact      reproducible descriptor artifact to publish
     * @return publication outcome
     * @throws OutboundChannelPolicyException    if the URI, resolved IP, payload size, or deadline violates policy
     * @throws MavenPublicationConflictException if the coordinate already exists with different bytes or returns HTTP 409
     * @throws RegistryStoreException            if any repository HTTP exchange fails
     */
    public PublicationResult publishToRemote(
            URI repositoryUri,
            MavenDescriptorArtifact artifact) {
        Objects.requireNonNull(repositoryUri, "repositoryUri");
        Objects.requireNonNull(artifact, "artifact");
        URI baseUri = normalizeBaseUri(repositoryUri);
        httpClient.validateHttpUri(baseUri);
        String safeRepo = OutboundHttpClient.sanitizeUriText(baseUri.toString());
        MavenCoordinate coord = artifact.coordinate();

        URI jarUri = resolveRelativeUri(baseUri, coord.jarRelativePath());
        OutboundHttpClient.Response existingJar = executeGet(jarUri, safeRepo);
        if (existingJar.statusCode() == 200) {
            String remoteSha = MavenDescriptorArtifact.sha256(existingJar.body());
            if (remoteSha.equals(artifact.jarSha256())) {
                return toResult(artifact, safeRepo, true);
            }
            throw new MavenPublicationConflictException(
                    coord, remoteSha, artifact.jarSha256(), safeRepo);
        }
        if (existingJar.statusCode() != 404) {
            throw new RegistryStoreException("Remote Maven repository " + safeRepo
                    + " returned HTTP " + existingJar.statusCode()
                    + " while checking coordinate '" + coord.toCanonicalString() + "'");
        }

        URI pomUri = resolveRelativeUri(baseUri, coord.pomRelativePath());
        boolean publishPom = coord.classifier().isEmpty();
        if (!publishPom) {
            OutboundHttpClient.Response existingPom = executeGet(pomUri, safeRepo);
            if (existingPom.statusCode() == 404) {
                publishPom = true;
            } else if (existingPom.statusCode() == 200) {
                publishPom = false;
            } else {
                throw remoteReadFailure(safeRepo, existingPom.statusCode(), coord, "POM");
            }
        }

        URI metadataUri = resolveRelativeUri(baseUri, coord.metadataRelativePath());
        OutboundHttpClient.Response existingMeta = executeGet(metadataUri, safeRepo);
        final String priorXml;
        if (existingMeta.statusCode() == 200) {
            priorXml = existingMeta.bodyUtf8();
        } else if (existingMeta.statusCode() == 404) {
            priorXml = "";
        } else {
            throw remoteReadFailure(safeRepo, existingMeta.statusCode(), coord, "maven-metadata.xml");
        }

        if (publishPom) {
            byte[] pomBytes = artifact.pomXml().getBytes(StandardCharsets.UTF_8);
            putWithChecksums(
                    new RemoteFile(
                            pomUri,
                            CONTENT_TYPE_XML,
                            pomBytes,
                            artifact.pomSha256(),
                            artifact.pomSha1(),
                            artifact.pomMd5()),
                    coord,
                    safeRepo);
        }

        putWithChecksums(
                new RemoteFile(
                        jarUri,
                        CONTENT_TYPE_JAR,
                        artifact.jarBytes().toByteArray(),
                        artifact.jarSha256(),
                        artifact.jarSha1(),
                        artifact.jarMd5()),
                coord,
                safeRepo);

        byte[] metadataBytes = buildMavenMetadataXml(coord, priorXml)
                .getBytes(StandardCharsets.UTF_8);
        putWithChecksums(
                new RemoteFile(
                        metadataUri,
                        CONTENT_TYPE_XML,
                        metadataBytes,
                        MavenDescriptorArtifact.sha256(metadataBytes),
                        MavenDescriptorArtifact.digest("SHA-1", metadataBytes),
                        MavenDescriptorArtifact.digest("MD5", metadataBytes)),
                coord,
                safeRepo);

        return toResult(artifact, safeRepo, false);
    }

    @Override
    public String toString() {
        return "MavenDescriptorPublisher[authenticated=" + (authorizationHeader != null) + "]";
    }

    private record RemoteFile(
            URI uri,
            String contentType,
            byte[] bytes,
            String sha256,
            String sha1,
            String md5) {
    }

    private OutboundHttpClient.Response executeGet(URI target, String safeRepo) {
        OutboundHttpClient.Request.Builder req = OutboundHttpClient.Request.builder("GET", target)
                .followRedirects(true);
        if (authorizationHeader != null) {
            req.header(HEADER_AUTHORIZATION, authorizationHeader);
        }
        try {
            return httpClient.execute(req.build());
        } catch (OutboundChannelPolicyException e) {
            throw e;
        } catch (IOException e) {
            throw new RegistryStoreException(
                    "Failed reading from remote Maven repository " + safeRepo, e);
        }
    }

    private static RegistryStoreException remoteReadFailure(
            String safeRepo, int status, MavenCoordinate coord, String artifactName) {
        return new RegistryStoreException("Remote Maven repository " + safeRepo
                + " returned HTTP " + status
                + " while reading " + artifactName
                + " for coordinate '" + coord.toCanonicalString() + "'");
    }

    private void putWithChecksums(
            RemoteFile file,
            MavenCoordinate coordinate,
            String safeRepo) {
        executePut(file.uri(), file.contentType(), file.bytes(), coordinate, safeRepo);
        executePut(
                URI.create(file.uri().toString() + ".sha256"),
                CONTENT_TYPE_TEXT,
                file.sha256().getBytes(StandardCharsets.UTF_8),
                coordinate,
                safeRepo);
        executePut(
                URI.create(file.uri().toString() + ".sha1"),
                CONTENT_TYPE_TEXT,
                file.sha1().getBytes(StandardCharsets.UTF_8),
                coordinate,
                safeRepo);
        executePut(
                URI.create(file.uri().toString() + ".md5"),
                CONTENT_TYPE_TEXT,
                file.md5().getBytes(StandardCharsets.UTF_8),
                coordinate,
                safeRepo);
    }

    private void executePut(
            URI target,
            String contentType,
            byte[] payload,
            MavenCoordinate coordinate,
            String safeRepo) {
        OutboundHttpClient.Request.Builder req = OutboundHttpClient.Request.builder("PUT", target)
                .header(HEADER_CONTENT_TYPE, contentType)
                .body(payload)
                .followRedirects(false);
        if (authorizationHeader != null) {
            req.header(HEADER_AUTHORIZATION, authorizationHeader);
        }
        OutboundHttpClient.Response response;
        try {
            response = httpClient.execute(req.build());
        } catch (OutboundChannelPolicyException e) {
            throw e;
        } catch (IOException e) {
            throw new RegistryStoreException(
                    "Failed uploading '" + coordinate.toCanonicalString()
                            + "' to remote Maven repository " + safeRepo,
                    e);
        }
        int status = response.statusCode();
        if (status == 409) {
            throw new MavenPublicationConflictException(
                    coordinate,
                    "remote-conflict",
                    MavenDescriptorArtifact.sha256(payload),
                    "remote repository " + safeRepo + " rejected overwrite with HTTP 409");
        }
        if (status < 200 || status >= 300) {
            throw new RegistryStoreException(
                    "Remote Maven repository " + safeRepo + " rejected PUT for '"
                            + coordinate.toCanonicalString() + "' with HTTP " + status);
        }
    }

    private static void writeFileWithChecksums(
            Path target,
            byte[] content,
            String sha256,
            String sha1,
            String md5) throws IOException {
        Path parent = Objects.requireNonNull(target.getParent(), "parent");
        Files.createDirectories(parent);
        atomicWrite(target, content);
        atomicWrite(
                target.resolveSibling(target.getFileName() + ".sha256"),
                sha256.getBytes(StandardCharsets.UTF_8));
        atomicWrite(
                target.resolveSibling(target.getFileName() + ".sha1"),
                sha1.getBytes(StandardCharsets.UTF_8));
        atomicWrite(
                target.resolveSibling(target.getFileName() + ".md5"),
                md5.getBytes(StandardCharsets.UTF_8));
    }

    private static void atomicWrite(Path target, byte[] bytes) throws IOException {
        Path temp = Files.createTempFile(target.getParent(), ".protomolt-mvn-", ".tmp");
        try {
            Files.write(temp, bytes);
            Files.move(temp, target, StandardCopyOption.REPLACE_EXISTING);
        } finally {
            Files.deleteIfExists(temp);
        }
    }

    private static Path resolveInsideRoot(Path root, String relativePath) {
        Path resolved = root.resolve(relativePath).normalize();
        if (!resolved.startsWith(root) || resolved.equals(root)) {
            throw new IllegalArgumentException(
                    "Maven artifact path escapes repository root: " + relativePath);
        }
        return resolved;
    }

    private static URI normalizeBaseUri(URI rawUri) {
        String raw = rawUri.toString();
        if (raw.isBlank() || !raw.equals(raw.trim())) {
            throw new OutboundChannelPolicyException(
                    "outbound Maven repository URI must not be blank or contain whitespace");
        }
        return URI.create(raw.endsWith("/") ? raw : raw + "/");
    }

    private static URI resolveRelativeUri(URI baseUri, String relativePath) {
        if (relativePath.startsWith("/") || relativePath.contains("..")) {
            throw new IllegalArgumentException("Unsafe relative Maven path: " + relativePath);
        }
        return baseUri.resolve(relativePath);
    }

    static String buildMavenMetadataXml(MavenCoordinate coordinate, String existingXml) {
        Set<String> versions = new TreeSet<>();
        extractExistingVersions(existingXml, versions);
        versions.add(coordinate.version());
        // Like the Maven deploy plugin, latest/release track the version just published
        // rather than the lexicographic maximum (so publishing 1.10 after 1.9 records
        // 1.10 even though "1.9" sorts after "1.10" as plain text).
        String latest = coordinate.version();
        StringBuilder xml = new StringBuilder();
        xml.append("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n");
        xml.append("<metadata>\n");
        xml.append("  <groupId>").append(MavenDescriptorArtifact.escapeXml(coordinate.groupId()))
                .append("</groupId>\n");
        xml.append("  <artifactId>")
                .append(MavenDescriptorArtifact.escapeXml(coordinate.artifactId()))
                .append("</artifactId>\n");
        xml.append("  <versioning>\n");
        xml.append("    <latest>").append(MavenDescriptorArtifact.escapeXml(latest))
                .append("</latest>\n");
        xml.append("    <release>").append(MavenDescriptorArtifact.escapeXml(latest))
                .append("</release>\n");
        xml.append("    <versions>\n");
        for (String v : versions) {
            xml.append("      <version>").append(MavenDescriptorArtifact.escapeXml(v))
                    .append("</version>\n");
        }
        xml.append("    </versions>\n");
        xml.append("    <lastUpdated>").append(DETERMINISTIC_LAST_UPDATED)
                .append("</lastUpdated>\n");
        xml.append("  </versioning>\n");
        xml.append("</metadata>\n");
        return xml.toString();
    }

    private static void extractExistingVersions(String xml, Set<String> out) {
        if (xml == null || xml.isEmpty()) {
            return;
        }
        String openTag = "<version>";
        String closeTag = "</version>";
        int cursor = 0;
        while (true) {
            int open = xml.indexOf(openTag, cursor);
            if (open < 0) {
                return;
            }
            int contentStart = open + openTag.length();
            int close = xml.indexOf(closeTag, contentStart);
            if (close < 0) {
                return;
            }
            String candidate = xml.substring(contentStart, close).trim();
            if (isSafeVersionToken(candidate)) {
                out.add(candidate);
            }
            cursor = close + closeTag.length();
        }
    }

    private static boolean isSafeVersionToken(String candidate) {
        if (candidate.isEmpty() || candidate.contains("..")) {
            return false;
        }
        for (int i = 0; i < candidate.length(); i++) {
            char c = candidate.charAt(i);
            boolean ok = (c >= 'A' && c <= 'Z')
                    || (c >= 'a' && c <= 'z')
                    || (c >= '0' && c <= '9')
                    || c == '.'
                    || c == '_'
                    || c == '-'
                    || c == '+';
            if (!ok) {
                return false;
            }
        }
        return true;
    }

    private static PublicationResult toResult(
            MavenDescriptorArtifact artifact,
            String targetRepository,
            boolean replayed) {
        return new PublicationResult(
                artifact.coordinate(),
                targetRepository,
                artifact.jarSha256(),
                artifact.pomSha256(),
                artifact.descriptorSha256(),
                artifact.canonicalFingerprint(),
                replayed);
    }

    /** Builder for {@link MavenDescriptorPublisher}. */
    public static final class Builder {

        private OutboundChannelPolicy outboundPolicy;
        private OutboundHttpClient outboundHttpClient;
        private String authorizationHeader;

        private Builder() {
        }

        /** Sets the shared outbound policy enforced on remote HTTP(S) Maven repositories. */
        public Builder outboundPolicy(OutboundChannelPolicy outboundPolicy) {
            this.outboundPolicy = Objects.requireNonNull(outboundPolicy, "outboundPolicy");
            return this;
        }

        /** Sets an explicit policy-backed {@link OutboundHttpClient} (for custom TLS or DNS). */
        public Builder outboundHttpClient(OutboundHttpClient outboundHttpClient) {
            this.outboundHttpClient =
                    Objects.requireNonNull(outboundHttpClient, "outboundHttpClient");
            return this;
        }

        /** Configures HTTP Bearer token authentication for remote Maven repository uploads. */
        public Builder bearerToken(String token) {
            if (token == null || token.isBlank()) {
                throw new IllegalArgumentException("bearer token must not be blank");
            }
            this.authorizationHeader = "Bearer " + token.trim();
            return this;
        }

        /** Configures HTTP Basic authentication for remote Maven repository uploads. */
        public Builder basicAuth(String username, String password) {
            Objects.requireNonNull(username, "username");
            Objects.requireNonNull(password, "password");
            if (username.isBlank() || username.indexOf(':') >= 0) {
                throw new IllegalArgumentException(
                        "username must be non-blank and must not contain ':'");
            }
            String encoded = Base64.getEncoder().encodeToString(
                    (username + ":" + password).getBytes(StandardCharsets.UTF_8));
            this.authorizationHeader = "Basic " + encoded;
            return this;
        }

        /** Builds an immutable {@link MavenDescriptorPublisher}. */
        public MavenDescriptorPublisher build() {
            return new MavenDescriptorPublisher(this);
        }
    }
}
