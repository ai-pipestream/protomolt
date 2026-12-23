package ai.protomolt.proto.http.connect.conformance;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.SocketException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.HexFormat;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.zip.GZIPInputStream;

/** Fetches and installs the pinned Connect conformance runner after archive verification. */
final class ConnectConformanceRunner {

    static final String VERSION = "1.0.9";
    private static final String ARCHIVE = "connectconformance-v" + VERSION + "-Linux-x86_64.tar.gz";
    private static final String SHA256 = "c29bea3bacd3c3432253dd93a0dac42314b51bc16de4b402d7b5b962af8a487f";
    private static final URI DOWNLOAD = URI.create(
            "https://github.com/connectrpc/conformance/releases/download/v" + VERSION + "/" + ARCHIVE);
    private static final int MAX_ATTEMPTS = 4;

    private ConnectConformanceRunner() {}

    static Path install() throws Exception {
        return install(Path.of("build", "connect-conformance", VERSION).toAbsolutePath(),
                DOWNLOAD, SHA256, Duration.ofSeconds(60), Duration.ofSeconds(1));
    }

    static Path install(Path directory, URI source, String expectedDigest,
                        Duration requestTimeout, Duration initialBackoff) throws Exception {
        Path binary = directory.resolve("connectconformance");
        if (Files.isExecutable(binary)) {
            return binary;
        }
        byte[] archive = download(source, requestTimeout, initialBackoff);
        String digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(archive));
        if (!digest.equals(expectedDigest)) {
            throw new IOException("SHA-256 mismatch for " + source + ": expected " + expectedDigest
                    + ", received " + digest);
        }
        Files.createDirectories(directory);
        Path partial = Files.createTempFile(directory, "connectconformance-", ".partial");
        try {
            Files.write(partial, tarEntry(archive, "connectconformance"));
            Files.setPosixFilePermissions(partial, PosixFilePermissions.fromString("rwxr-xr-x"));
            Files.move(partial, binary, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
            return binary;
        } finally {
            Files.deleteIfExists(partial);
        }
    }

    private static byte[] download(URI source, Duration requestTimeout, Duration initialBackoff)
            throws IOException, InterruptedException {
        HttpRequest request = HttpRequest.newBuilder(source).timeout(requestTimeout).GET().build();
        try (HttpClient client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(10))
                .followRedirects(HttpClient.Redirect.NORMAL).build()) {
            Duration backoff = initialBackoff;
            for (int attempt = 1; ; attempt++) {
                if (attempt > 1) {
                    Thread.sleep(backoff);
                    backoff = backoff.multipliedBy(2);
                }
                HttpResponse<byte[]> response;
                try {
                    response = send(client, request, requestTimeout);
                } catch (IOException failure) {
                    if (!transientTransportFailure(failure) || attempt == MAX_ATTEMPTS) {
                        throw new IOException("Download of " + source + " failed on attempt " + attempt, failure);
                    }
                    continue;
                }
                int status = response.statusCode();
                if (status == 200) {
                    return response.body();
                }
                if (!transientStatus(status) || attempt == MAX_ATTEMPTS) {
                    throw new IOException("Download of " + source + " returned HTTP " + status
                            + " on attempt " + attempt);
                }
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw interrupted;
        }
    }

    private static HttpResponse<byte[]> send(HttpClient client, HttpRequest request, Duration requestTimeout)
            throws IOException, InterruptedException {
        var pending = client.sendAsync(request, HttpResponse.BodyHandlers.ofByteArray());
        try {
            // The request timeout alone does not cover a stalled response body on JDK 25.
            return pending.get(requestTimeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (TimeoutException timeout) {
            pending.cancel(true);
            HttpTimeoutException failure = new HttpTimeoutException("Timed out downloading " + request.uri());
            failure.initCause(timeout);
            throw failure;
        } catch (InterruptedException interrupted) {
            pending.cancel(true);
            throw interrupted;
        } catch (ExecutionException failure) {
            if (failure.getCause() instanceof IOException io) {
                throw io;
            }
            throw new IOException("Download of " + request.uri() + " failed", failure.getCause());
        }
    }

    private static boolean transientStatus(int status) {
        return switch (status) {
            case 408, 429, 500, 502, 503, 504 -> true;
            default -> false;
        };
    }

    private static boolean transientTransportFailure(IOException failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof HttpTimeoutException || cause instanceof SocketException
                    || cause instanceof EOFException) {
                return true;
            }
        }
        return false;
    }

    /** One regular file's bytes from a gzipped ustar archive. */
    private static byte[] tarEntry(byte[] archive, String name) throws IOException {
        try (InputStream in = new GZIPInputStream(new ByteArrayInputStream(archive))) {
            byte[] header = new byte[512];
            while (in.readNBytes(header, 0, 512) == 512) {
                String entry = field(header, 0, 100);
                if (entry.isEmpty()) {
                    break;
                }
                long size = Long.parseLong(field(header, 124, 12).trim(), 8);
                byte[] body = in.readNBytes((int) size);
                in.skipNBytes((512 - size % 512) % 512);
                if (entry.equals(name) || entry.endsWith("/" + name)) {
                    return body;
                }
            }
        }
        throw new IOException(name + " is not in the conformance runner archive");
    }

    private static String field(byte[] header, int offset, int length) {
        int end = offset;
        while (end < offset + length && header[end] != 0) {
            end++;
        }
        return new String(header, offset, end - offset, StandardCharsets.US_ASCII);
    }
}
