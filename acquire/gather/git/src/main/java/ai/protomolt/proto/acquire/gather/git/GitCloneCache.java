package ai.protomolt.proto.acquire.gather.git;

import ai.protomolt.proto.acquire.gather.GatherException;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import ai.protomolt.proto.grpc.policy.OutboundJGitTransport;

import org.eclipse.jgit.api.CloneCommand;
import org.eclipse.jgit.api.FetchCommand;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.api.ResetCommand;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.transport.CredentialsProvider;
import org.eclipse.jgit.transport.RefSpec;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Comparator;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;

/**
 * Persistent clone cache: clone into the cache directory on first use, {@code fetch} and hard
 * reset to the requested ref on reuse. Concurrent access is serialized with a JVM lock plus a
 * sibling {@code <cache>.lock} file lock, so parallel builds sharing a cache do not corrupt it.
 *
 * <p>Offline behavior: with {@code offline=true} the cached checkout is used as-is and a cold
 * cache fails; with {@code offline=false} every remote operation passes through
 * {@link OutboundJGitTransport}, refusing policy violations immediately without falling back to
 * stale cache state, while ordinary transient fetch I/O errors log a warning and reset to the
 * requested ref from cached refs when already present.</p>
 */
final class GitCloneCache {

    private static final Logger LOG = LoggerFactory.getLogger(GitCloneCache.class);
    private static final ConcurrentMap<Path, ReentrantLock> JVM_LOCKS = new ConcurrentHashMap<>();

    private GitCloneCache() {
    }

    record CheckoutRequest(Path cacheDir, String repoUrl, String ref,
                           CredentialsProvider credentials, boolean offline,
                           OutboundJGitTransport transport) {
    }

    /** Returns the cache directory holding a checkout of {@code request.ref()}. */
    static Path ensureCheckout(CheckoutRequest request) throws GatherException {
        Path cacheDir = request.cacheDir();
        Path lockFile = cacheDir.toAbsolutePath().normalize()
                .resolveSibling(cacheDir.getFileName() + ".lock");
        ReentrantLock jvmLock = JVM_LOCKS.computeIfAbsent(lockFile, path -> new ReentrantLock());
        jvmLock.lock();
        try {
            Files.createDirectories(lockFile.getParent());
            try (FileChannel channel = FileChannel.open(lockFile,
                    StandardOpenOption.CREATE, StandardOpenOption.WRITE);
                    FileLock ignored = channel.lock()) {
                return checkoutLocked(request);
            }
        } catch (IOException e) {
            throw new GatherException("Failed locking git cache " + cacheDir, e);
        } finally {
            jvmLock.unlock();
        }
    }

    private static Path checkoutLocked(CheckoutRequest request) throws GatherException {
        Path cacheDir = request.cacheDir();
        String safeRepo = OutboundHttpClient.sanitizeUriText(request.repoUrl());
        boolean hasGitCheckout = Files.isDirectory(cacheDir.resolve(".git"));
        if (request.offline()) {
            if (hasGitCheckout) {
                return cacheDir;
            }
            throw new GatherException("Offline and no cached checkout for " + safeRepo
                    + "@" + request.ref() + " (cache: " + cacheDir + ")");
        }

        try {
            request.transport().validateRemote(request.repoUrl());
        } catch (OutboundChannelPolicyException e) {
            throw new GatherException(
                    "Outbound policy refused git repository " + safeRepo + ": " + e.getMessage(), e);
        }

        if (!hasGitCheckout) {
            if (Files.exists(cacheDir)) {
                try {
                    deleteRecursively(cacheDir);
                } catch (IOException e) {
                    throw new GatherException("Failed cleaning incomplete git cache " + cacheDir, e);
                }
            }
            cloneRepo(request, safeRepo);
            resetTo(safeRepo, request.ref(), cacheDir);
            return cacheDir;
        }

        try {
            fetch(request);
        } catch (Exception e) {
            OutboundChannelPolicyException policyCause = OutboundJGitTransport.findPolicyCause(e);
            if (policyCause != null) {
                throw new GatherException(
                        "Outbound policy refused git fetch from " + safeRepo
                                + ": " + policyCause.getMessage(), e);
            }
            // Fall through to the reset for transient network outages: the cached refs may
            // already hold the requested ref, and if they do not, resetTo fails.
            LOG.warn("Failed fetching {} - falling back to the refs cached in {}",
                    safeRepo, cacheDir, e);
        }
        resetTo(safeRepo, request.ref(), cacheDir);
        return cacheDir;
    }

    private static void cloneRepo(CheckoutRequest request, String safeRepo) throws GatherException {
        CloneCommand clone = Git.cloneRepository()
                .setURI(request.repoUrl())
                .setDirectory(request.cacheDir().toFile());
        request.transport().configure(clone);
        if (request.credentials() != null) {
            clone.setCredentialsProvider(request.credentials());
        }
        try (Git ignored = clone.call()) {
            // Clone succeeded; close the JGit handle via try-with-resources.
        } catch (Exception e) {
            try {
                deleteRecursively(request.cacheDir());
            } catch (IOException cleanupEx) {
                e.addSuppressed(cleanupEx);
            }
            OutboundChannelPolicyException policyCause = OutboundJGitTransport.findPolicyCause(e);
            if (policyCause != null) {
                throw new GatherException("Outbound policy refused git clone from "
                        + safeRepo + ": " + policyCause.getMessage(), e);
            }
            throw new GatherException("Failed cloning git repo " + safeRepo, e);
        }
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (!Files.exists(root)) {
            return;
        }
        IOException primary = null;
        try (Stream<Path> paths = Files.walk(root)) {
            for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException e) {
                    if (primary == null) {
                        primary = e;
                    } else {
                        primary.addSuppressed(e);
                    }
                }
            }
        } catch (IOException e) {
            if (primary == null) {
                primary = e;
            } else {
                primary.addSuppressed(e);
            }
        }
        if (primary != null) {
            throw primary;
        }
    }

    private static void fetch(CheckoutRequest request) throws Exception {
        try (Git git = Git.open(request.cacheDir().toFile())) {
            String configuredOrigin = git.getRepository().getConfig()
                    .getString("remote", "origin", "url");
            if (configuredOrigin != null) {
                request.transport().validateRemote(configuredOrigin);
            }
            FetchCommand fetch = git.fetch()
                    .setRemote("origin")
                    .setRefSpecs(
                            new RefSpec("+refs/heads/*:refs/remotes/origin/*"),
                            new RefSpec("+refs/tags/*:refs/tags/*"));
            request.transport().configure(fetch);
            if (request.credentials() != null) {
                fetch.setCredentialsProvider(request.credentials());
            }
            fetch.call();
        }
    }

    /** Hard-resets the checkout to {@code ref}: a branch, a tag, or a commit SHA. */
    private static void resetTo(String safeRepo, String ref, Path cacheDir) throws GatherException {
        try (Git git = Git.open(cacheDir.toFile())) {
            ObjectId commit = resolveCommit(git, ref);
            if (commit == null) {
                throw new GatherException("Could not resolve ref " + ref + " on " + safeRepo);
            }
            git.reset()
                    .setMode(ResetCommand.ResetType.HARD)
                    .setRef(commit.getName())
                    .call();
        } catch (GatherException e) {
            throw e;
        } catch (Exception e) {
            throw new GatherException("Failed checking out " + safeRepo + "@" + ref, e);
        }
    }

    private static ObjectId resolveCommit(Git git, String ref) throws IOException {
        for (String candidate : new String[]{"refs/remotes/origin/" + ref, "refs/tags/" + ref, ref}) {
            ObjectId commit = git.getRepository().resolve(candidate + "^{commit}");
            if (commit != null) {
                return commit;
            }
        }
        return null;
    }
}
