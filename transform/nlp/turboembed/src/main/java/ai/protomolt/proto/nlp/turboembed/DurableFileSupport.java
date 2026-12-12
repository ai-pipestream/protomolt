package ai.protomolt.proto.nlp.turboembed;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;
import java.util.stream.Stream;

/**
 * Package-private helper providing cross-process file locking and crash-safe
 * single-file atomic commits (unique temp file -> fsync -> ATOMIC_MOVE -> dir fsync).
 */
final class DurableFileSupport {

    /** Points in a commit where {@link Faults} may fail it. */
    enum Stage {
        /** The temporary file holds the complete, fsynced payload; nothing is renamed yet. */
        TEMP_WRITTEN,
        /** The record has been renamed into place; its directory entry is not yet synced. */
        MOVED,
        /** A directory is about to be fsynced (after a rename, or on an idempotent replay). */
        DIRECTORY_SYNC
    }

    /**
     * Fault seam for tests: the stores call it at each {@link Stage}, and a test
     * implementation throws to simulate a disk or crash failure at that point.
     * Production stores use {@link #NONE}. Permission bits are not used for this
     * because root ignores them.
     */
    @FunctionalInterface
    interface Faults {
        /** Never fails. */
        Faults NONE = stage -> { };

        void at(Stage stage) throws IOException;
    }

    private static final ConcurrentHashMap<Path, ReentrantLock> PROCESS_LOCKS =
            new ConcurrentHashMap<>();

    private DurableFileSupport() {
    }

    /**
     * Executes {@code action} while holding both an intra-JVM lock for {@code lockFile}
     * and an exclusive OS-level {@link FileChannel#lock()} on {@code lockFile}.
     */
    static <T> T withExclusiveLock(Path lockFile, Supplier<T> action) {
        Path normalized = lockFile.toAbsolutePath().normalize();
        ReentrantLock jvmLock = PROCESS_LOCKS.computeIfAbsent(normalized, ignored -> new ReentrantLock());
        jvmLock.lock();
        try (FileChannel channel = FileChannel.open(
                normalized,
                StandardOpenOption.CREATE,
                StandardOpenOption.WRITE);
             FileLock ignored = channel.lock()) {
            return action.get();
        } catch (IOException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to acquire durable store file lock",
                    e);
        } finally {
            jvmLock.unlock();
        }
    }

    /**
     * Atomically writes {@code payload} to {@code target} in {@code target.getParent()}
     * using a unique temporary file, file fsync, atomic rename, and parent directory fsync.
     * An existing {@code target} is replaced in the same rename. A failed directory sync
     * leaves a complete record whose durability a retry must confirm.
     */
    static void writeAtomicDurable(Path target, String tempPrefix, byte[] payload, Faults faults) {
        Path parent = target.getParent();
        if (parent == null) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "durable store target path has no parent directory");
        }
        Path tmp = null;
        boolean moved = false;
        try {
            tmp = Files.createTempFile(parent, tempPrefix, ".tmp");
            try (FileChannel out = FileChannel.open(
                    tmp, StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {
                ByteBuffer buf = ByteBuffer.wrap(payload);
                while (buf.hasRemaining()) {
                    out.write(buf);
                }
                out.force(true);
            }
            faults.at(Stage.TEMP_WRITTEN);
            Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            moved = true;
            faults.at(Stage.MOVED);
            syncDirectory(parent, faults);
        } catch (IOException | UnsupportedOperationException e) {
            NlpRetentionException failure = new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to durably commit store record",
                    e);
            if (!moved && tmp != null) {
                try {
                    Files.deleteIfExists(tmp);
                } catch (IOException cleanup) {
                    // The next store open removes it; the caller still learns it is there.
                    failure.addSuppressed(cleanup);
                }
            }
            throw failure;
        }
    }

    /** A prior attempt may have renamed the record before its directory sync failed. */
    static void syncDirectory(Path dir, Faults faults) {
        try {
            faults.at(Stage.DIRECTORY_SYNC);
            try (FileChannel dirChannel = FileChannel.open(dir, StandardOpenOption.READ)) {
                dirChannel.force(true);
            }
        } catch (IOException | UnsupportedOperationException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to synchronize durable store directory",
                    e);
        }
    }

    /**
     * Creates {@code dir} (and any missing parents) and fsyncs its parent directory.
     * The sync runs every time, not only when the directory was new, so a retry after
     * a failed sync still makes the entry durable.
     */
    static void ensureDirectory(Path dir, Faults faults) {
        try {
            Files.createDirectories(dir);
        } catch (IOException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to create durable store directory",
                    e);
        }
        Path parent = dir.toAbsolutePath().normalize().getParent();
        if (parent != null) {
            syncDirectory(parent, faults);
        }
    }

    /**
     * Deletes temporary files ({@code tempPrefix*.tmp}) that a crash between
     * {@code createTempFile} and the rename left under {@code dir}, down to
     * {@code maxDepth} levels. Must run under the store's exclusive lock, which
     * every writer holds for the whole commit, so no live write is touched.
     *
     * @return the number of files removed
     */
    static int removeStaleTempFiles(Path dir, String tempPrefix, int maxDepth) {
        if (!Files.isDirectory(dir)) {
            return 0;
        }
        List<Path> stale;
        try (Stream<Path> walk = Files.walk(dir, maxDepth)) {
            stale = walk.filter(Files::isRegularFile)
                    .filter(p -> {
                        String name = p.getFileName().toString();
                        return name.startsWith(tempPrefix) && name.endsWith(".tmp");
                    })
                    .toList();
        } catch (IOException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to scan durable store for stale temporary files",
                    e);
        }
        for (Path p : stale) {
            try {
                Files.deleteIfExists(p);
            } catch (IOException e) {
                throw new NlpRetentionException(
                        NlpRetentionException.Code.STORAGE_FAILURE,
                        "failed to remove a stale temporary file left by an interrupted commit",
                        e);
            }
        }
        return stale.size();
    }
}
