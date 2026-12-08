package ai.protomolt.proto.acquire.gather.maven;

import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import org.eclipse.aether.RepositorySystemSession;
import org.eclipse.aether.repository.RemoteRepository;
import org.eclipse.aether.spi.connector.transport.AbstractTransporter;
import org.eclipse.aether.spi.connector.transport.GetTask;
import org.eclipse.aether.spi.connector.transport.PeekTask;
import org.eclipse.aether.spi.connector.transport.PutTask;
import org.eclipse.aether.spi.connector.transport.Transporter;
import org.eclipse.aether.spi.connector.transport.TransporterFactory;

import java.io.ByteArrayInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Objects;
import java.util.Optional;

/**
 * Maven Resolver {@link TransporterFactory} that routes every remote repository request through
 * {@link OutboundHttpClient} with no fallback to Maven Resolver's unguarded HTTP transporter.
 */
final class PolicyMavenTransporterFactory implements TransporterFactory {

    private final OutboundHttpClient httpClient;
    private final boolean allowLocalFileRepos;

    PolicyMavenTransporterFactory(OutboundHttpClient httpClient, boolean allowLocalFileRepos) {
        this.httpClient = Objects.requireNonNull(httpClient, "httpClient");
        this.allowLocalFileRepos = allowLocalFileRepos;
    }

    @Override
    public Transporter newInstance(RepositorySystemSession session, RemoteRepository repository) {
        Objects.requireNonNull(repository, "repository");
        Optional<Path> localRoot = httpClient.validateRepositoryUri(
                repository.getUrl(), allowLocalFileRepos);
        if (localRoot.isPresent()) {
            return new LocalFileTransporter(
                    localRoot.get(), httpClient.policy().maxInboundMessageBytes());
        }
        return new HttpPolicyTransporter(httpClient, normalizeBaseUri(repository.getUrl()));
    }

    @Override
    public float getPriority() {
        return 100.0f;
    }

    private static URI normalizeBaseUri(String rawUrl) {
        String normalized = rawUrl.endsWith("/") ? rawUrl : rawUrl + "/";
        return URI.create(normalized);
    }

    private static final class NotFoundInRepositoryException extends IOException {
        private NotFoundInRepositoryException(String message) {
            super(message);
        }
    }

    private static final class HttpPolicyTransporter extends AbstractTransporter {
        private final OutboundHttpClient httpClient;
        private final URI baseUri;

        private HttpPolicyTransporter(OutboundHttpClient httpClient, URI baseUri) {
            this.httpClient = httpClient;
            this.baseUri = baseUri;
        }

        @Override
        public int classify(Throwable error) {
            return error instanceof NotFoundInRepositoryException
                    ? ERROR_NOT_FOUND : ERROR_OTHER;
        }

        @Override
        protected void implPeek(PeekTask task) throws Exception {
            URI target = resolveTaskUri(task.getLocation());
            OutboundHttpClient.Response response = httpClient.execute(
                    OutboundHttpClient.Request.builder("HEAD", target)
                            .followRedirects(true)
                            .build());
            ensureSuccess(response.statusCode(), target);
        }

        @Override
        protected void implGet(GetTask task) throws Exception {
            URI target = resolveTaskUri(task.getLocation());
            OutboundHttpClient.Response response = httpClient.execute(
                    OutboundHttpClient.Request.builder("GET", target)
                            .followRedirects(true)
                            .build());
            ensureSuccess(response.statusCode(), target);
            byte[] bytes = response.body();
            utilGet(task, new ByteArrayInputStream(bytes), true, bytes.length, false);
        }

        @Override
        protected void implPut(PutTask task) {
            throw new UnsupportedOperationException("MavenProtoGatherer is read-only");
        }

        @Override
        protected void implClose() {
        }

        private URI resolveTaskUri(URI location) throws IOException {
            if (location == null || location.isAbsolute()) {
                throw new IOException("Invalid Maven task location");
            }
            String relative = location.getRawPath();
            if (relative == null || relative.startsWith("/") || containsDotDot(relative)) {
                throw new IOException("Maven task location escapes repository root");
            }
            return baseUri.resolve(relative);
        }

        private static boolean containsDotDot(String rawPath) {
            if (rawPath.contains("..")) {
                return true;
            }
            // Percent-encoded dots evade the literal check, so decode encoded dots
            // before checking; resolver-constructed locations never legitimately
            // contain them.
            StringBuilder decoded = new StringBuilder(rawPath.length());
            for (int i = 0; i < rawPath.length(); i++) {
                char c = rawPath.charAt(i);
                if (c == '%' && i + 2 < rawPath.length()
                        && rawPath.charAt(i + 1) == '2'
                        && (rawPath.charAt(i + 2) == 'e' || rawPath.charAt(i + 2) == 'E')) {
                    decoded.append('.');
                    i += 2;
                } else {
                    decoded.append(c);
                }
            }
            return decoded.toString().contains("..");
        }

        private static void ensureSuccess(int status, URI target) throws IOException {
            if (status >= 200 && status < 300) {
                return;
            }
            String safeUri = OutboundHttpClient.sanitizeUriText(target.toString());
            if (status == 404 || status == 410) {
                throw new NotFoundInRepositoryException("Artifact not found at " + safeUri);
            }
            throw new IOException("Maven repository returned HTTP " + status + " for " + safeUri);
        }
    }

    private static final class LocalFileTransporter extends AbstractTransporter {
        private final Path root;
        private final int maxBytes;

        private LocalFileTransporter(Path root, int maxBytes) {
            this.root = root;
            this.maxBytes = maxBytes;
        }

        @Override
        public int classify(Throwable error) {
            return (error instanceof NoSuchFileException || error instanceof FileNotFoundException)
                    ? ERROR_NOT_FOUND : ERROR_OTHER;
        }

        @Override
        protected void implPeek(PeekTask task) throws Exception {
            Path file = resolveInsideRoot(task.getLocation());
            if (!Files.isRegularFile(file)) {
                throw new NoSuchFileException(file.toString());
            }
        }

        @Override
        protected void implGet(GetTask task) throws Exception {
            Path file = resolveInsideRoot(task.getLocation());
            if (!Files.isRegularFile(file)) {
                throw new NoSuchFileException(file.toString());
            }
            long size = Files.size(file);
            if (size > maxBytes) {
                throw new ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException(
                        "Maven artifact of " + size
                                + " bytes exceeds outbound policy maximum of "
                                + maxBytes + " bytes");
            }
            try (InputStream in = Files.newInputStream(file)) {
                utilGet(task, in, true, size, false);
            }
        }

        @Override
        protected void implPut(PutTask task) {
            throw new UnsupportedOperationException("MavenProtoGatherer is read-only");
        }

        @Override
        protected void implClose() {
        }

        private Path resolveInsideRoot(URI location) throws IOException {
            if (location == null || location.isAbsolute()) {
                throw new IOException("Invalid local Maven location");
            }
            Path resolved = root.resolve(location.getPath()).normalize();
            if (!resolved.startsWith(root)) {
                throw new IOException("Maven artifact path escapes repository root");
            }
            return resolved;
        }
    }
}
