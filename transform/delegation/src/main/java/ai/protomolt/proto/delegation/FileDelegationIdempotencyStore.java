package ai.protomolt.proto.delegation;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Durable file-backed {@link DelegationIdempotencyStore} that reloads committed entries on
 * startup and persists updates atomically via temporary-file replacement.
 */
public final class FileDelegationIdempotencyStore implements DelegationIdempotencyStore {

    private static final String HEADER = "protomolt-delegation-idempotency-v1";
    private static final int FIELD_COUNT = 6;

    private final Path storageFile;
    private final ReentrantLock lock = new ReentrantLock();
    private final Map<Key, Entry> entries = new LinkedHashMap<>();

    /** Opens or creates a durable idempotency ledger at {@code storageFile}. */
    public FileDelegationIdempotencyStore(Path storageFile) {
        this.storageFile = Objects.requireNonNull(storageFile, "storageFile")
                .toAbsolutePath().normalize();
        loadExisting();
    }

    @Override
    public Optional<Entry> find(Key key) {
        Objects.requireNonNull(key, "key");
        lock.lock();
        try {
            return Optional.ofNullable(entries.get(key));
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void record(Entry entry) {
        Objects.requireNonNull(entry, "entry");
        lock.lock();
        try {
            Entry existing = entries.get(entry.key());
            if (existing != null) {
                if (!existing.requestSha256().equals(entry.requestSha256())) {
                    throw new IllegalStateException(
                            "idempotency key already used with a different request payload");
                }
                return;
            }
            Map<Key, Entry> candidate = new LinkedHashMap<>(entries);
            candidate.put(entry.key(), entry);
            persistAll(candidate);
            entries.put(entry.key(), entry);
        } finally {
            lock.unlock();
        }
    }

    private void loadExisting() {
        if (!Files.exists(storageFile)) {
            return;
        }
        try {
            List<String> lines = Files.readAllLines(storageFile, StandardCharsets.UTF_8);
            if (lines.isEmpty()) {
                return;
            }
            if (!HEADER.equals(lines.getFirst())) {
                throw new IllegalStateException("corrupt delegation idempotency ledger header");
            }
            for (int i = 1; i < lines.size(); i++) {
                String line = lines.get(i);
                if (line.isEmpty()) {
                    continue;
                }
                Entry entry = parseLine(line);
                entries.put(entry.key(), entry);
            }
        } catch (IOException e) {
            throw new IllegalStateException("failed to load delegation idempotency ledger", e);
        }
    }

    private void persistAll(Map<Key, Entry> candidate) {
        try {
            Path parent = storageFile.getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            StringBuilder out = new StringBuilder(HEADER).append('\n');
            for (Entry entry : candidate.values()) {
                out.append(encodeToken(entry.key().operation())).append('\t')
                        .append(encodeToken(entry.key().scope())).append('\t')
                        .append(encodeToken(entry.key().idempotencyKey())).append('\t')
                        .append(entry.requestSha256()).append('\t')
                        .append(encodeToken(entry.responseTypeName())).append('\t')
                        .append(Base64.getEncoder().encodeToString(entry.responseBytes()))
                        .append('\n');
            }
            Path tmp = storageFile.resolveSibling(storageFile.getFileName() + ".tmp");
            Files.writeString(tmp, out.toString(), StandardCharsets.UTF_8);
            try {
                Files.move(tmp, storageFile,
                        StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(tmp, storageFile, StandardCopyOption.REPLACE_EXISTING);
            }
        } catch (IOException e) {
            throw new IllegalStateException("failed to persist delegation idempotency ledger", e);
        }
    }

    private static Entry parseLine(String line) {
        String[] parts = splitTabs(line);
        if (parts.length != FIELD_COUNT) {
            throw new IllegalStateException("corrupt delegation idempotency ledger entry");
        }
        try {
            Key key = new Key(decodeToken(parts[0]), decodeToken(parts[1]), decodeToken(parts[2]));
            String requestSha256 = parts[3];
            String responseType = decodeToken(parts[4]);
            byte[] responseBytes = Base64.getDecoder().decode(parts[5]);
            return new Entry(key, requestSha256, responseType, responseBytes);
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException("corrupt delegation idempotency ledger entry", e);
        }
    }

    private static String[] splitTabs(String line) {
        String[] result = new String[FIELD_COUNT];
        int start = 0;
        for (int i = 0; i < FIELD_COUNT - 1; i++) {
            int tab = line.indexOf('\t', start);
            if (tab < 0) {
                return new String[0];
            }
            result[i] = line.substring(start, tab);
            start = tab + 1;
        }
        if (line.indexOf('\t', start) >= 0) {
            return new String[0];
        }
        result[FIELD_COUNT - 1] = line.substring(start);
        return result;
    }

    private static String encodeToken(String value) {
        return Base64.getUrlEncoder().withoutPadding()
                .encodeToString(value.getBytes(StandardCharsets.UTF_8));
    }

    private static String decodeToken(String encoded) {
        return new String(Base64.getUrlDecoder().decode(encoded), StandardCharsets.UTF_8);
    }
}
