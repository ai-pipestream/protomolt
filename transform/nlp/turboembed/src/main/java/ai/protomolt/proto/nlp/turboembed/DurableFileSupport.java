package ai.protomolt.proto.nlp.turboembed;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.Supplier;

/**
 * Package-private helper providing cross-process file locking and crash-safe
 * single-file atomic commits (unique temp file -> fsync -> ATOMIC_MOVE -> dir fsync).
 */
final class DurableFileSupport {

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
     * A failed directory sync leaves a complete record whose durability a retry must confirm.
     */
    static void writeAtomicDurable(Path target, String tempPrefix, byte[] payload) {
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
            Files.move(tmp, target, StandardCopyOption.ATOMIC_MOVE);
            moved = true;
            syncDirectory(parent);
        } catch (IOException | UnsupportedOperationException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to durably commit store record",
                    e);
        } finally {
            if (!moved && tmp != null) {
                try {
                    Files.deleteIfExists(tmp);
                } catch (IOException ignored) {
                    // Best-effort cleanup of failed temp file.
                }
            }
        }
    }

    /** A prior attempt may have renamed the record before its directory sync failed. */
    static void syncDirectory(Path dir) {
        try (FileChannel dirChannel = FileChannel.open(dir, StandardOpenOption.READ)) {
            dirChannel.force(true);
        } catch (IOException | UnsupportedOperationException e) {
            throw new NlpRetentionException(
                    NlpRetentionException.Code.STORAGE_FAILURE,
                    "failed to synchronize durable store directory",
                    e);
        }
    }
}
