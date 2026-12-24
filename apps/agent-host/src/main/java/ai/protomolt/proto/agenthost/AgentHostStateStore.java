package ai.protomolt.proto.agenthost;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.PosixFilePermission;
import java.util.Set;
import java.util.UUID;

/** Atomic JSON state file with owner-only permissions where POSIX modes are available. */
class AgentHostStateStore {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Set<PosixFilePermission> OWNER_ONLY = Set.of(
            PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE);

    private final Path path;

    AgentHostStateStore(Path path) {
        this.path = path.toAbsolutePath().normalize();
    }

    Path path() {
        return path;
    }

    AgentHostState loadOrCreate(String identity, AgentRole role, String provider,
                                Path workspace) {
        AgentHostState state;
        if (Files.notExists(path)) {
            state = AgentHostState.initial(identity, role, provider,
                    workspace.toAbsolutePath().normalize().toString());
            save(state);
            return state;
        }
        try {
            state = MAPPER.readValue(path.toFile(), AgentHostState.class);
        } catch (IOException | RuntimeException e) {
            throw new AgentHostException("agent state is unreadable: " + path, e);
        }
        String normalizedWorkspace = workspace.toAbsolutePath().normalize().toString();
        if (!state.identity().equals(identity) || state.role() != role
                || !state.provider().equals(provider)
                || !state.workspace().equals(normalizedWorkspace)) {
            throw new AgentHostException("agent state belongs to a different host identity");
        }
        return state;
    }

    void save(AgentHostState state) {
        write(path, state);
    }

    /**
     * Keeps the next command of the batch, which was given up, in a file of its own, in the directory
     * {@code <state file>.undelivered}, and returns that file. The name comes from the command and
     * from its place, so a host that stops before it has saved its new state writes the same file
     * again, and the same command in the answer to later events gets another file.
     */
    Path keep(AgentHostState.PendingTurn batch, ToolRefusedException refused) {
        ObjectNode kept = MAPPER.valueToTree(batch.commands().get(batch.nextCommand()));
        String place = batch.targetCursor() + " " + batch.targetFrameId() + " " + batch.nextCommand();
        String name = UUID.nameUUIDFromBytes((place + kept).getBytes(StandardCharsets.UTF_8)) + ".json";
        Path file = path.resolveSibling(path.getFileName() + ".undelivered").resolve(name);
        write(file, kept.put("code", refused.code()).put("reason", refused.getMessage()));
        return file;
    }

    private static void write(Path target, Object value) {
        Path parent = target.getParent();
        if (parent == null) {
            throw new AgentHostException("agent state path needs a parent directory");
        }
        Path temporary = parent.resolve(target.getFileName() + ".tmp");
        try {
            Files.createDirectories(parent);
            MAPPER.writerWithDefaultPrettyPrinter().writeValue(temporary.toFile(), value);
            ownerOnly(temporary);
            try {
                Files.move(temporary, target, StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
            } catch (AtomicMoveNotSupportedException e) {
                Files.move(temporary, target, StandardCopyOption.REPLACE_EXISTING);
            }
            ownerOnly(target);
        } catch (IOException e) {
            throw new AgentHostException("could not persist agent state: " + target, e);
        }
    }

    private static void ownerOnly(Path target) throws IOException {
        if (Files.getFileStore(target).supportsFileAttributeView("posix")) {
            Files.setPosixFilePermissions(target, OWNER_ONLY);
        }
    }
}
