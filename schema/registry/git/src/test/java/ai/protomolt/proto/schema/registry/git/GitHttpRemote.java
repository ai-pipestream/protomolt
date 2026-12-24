package ai.protomolt.proto.schema.registry.git;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.eclipse.jgit.api.Git;
import org.eclipse.jgit.lib.Constants;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.transport.PacketLineOut;
import org.eclipse.jgit.transport.ReceiveCommand;
import org.eclipse.jgit.transport.ReceivePack;
import org.eclipse.jgit.transport.RefAdvertiser.PacketLineOutRefAdvertiser;
import org.eclipse.jgit.transport.UploadPack;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.BiConsumer;
import java.util.zip.GZIPInputStream;

/**
 * A bare repository served over smart HTTP on the loopback address, with the rules hosting
 * services add to plain Git: {@code HEAD} can follow the first branch some time after the push
 * that created it, and the branch {@code HEAD} names cannot be deleted.
 */
final class GitHttpRemote implements AutoCloseable {

    private static final String UPLOAD = "git-upload-pack";
    private static final String RECEIVE = "git-receive-pack";

    private final Path dir;
    private final HttpServer server;
    private final ExecutorService requests = Executors.newVirtualThreadPerTaskExecutor();
    private final ScheduledExecutorService headMoves =
            Executors.newSingleThreadScheduledExecutor();
    private volatile Duration headDelay;
    private volatile boolean allowDeletes = true;
    private volatile BiConsumer<Repository, ReceiveCommand> beforeCommand = (repository, command) -> {
    };

    /** Creates and serves a bare repository whose HEAD waits for {@code branch}. */
    GitHttpRemote(Path dir, String branch) throws Exception {
        this.dir = dir;
        Git.init().setDirectory(dir.toFile()).setBare(true).setInitialBranch(branch).call().close();
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.setExecutor(requests);
        server.createContext("/registry.git/", exchange -> {
            try (exchange) {
                serve(exchange);
            }
        });
        server.start();
    }

    String url() {
        return "http://127.0.0.1:" + server.getAddress().getPort() + "/registry.git";
    }

    /** Makes HEAD follow the first branch of the repository this long after the push returned. */
    void moveHeadToTheFirstBranchAfter(Duration delay) {
        headDelay = delay;
    }

    void forbidDeletes() {
        allowDeletes = false;
    }

    /** Runs {@code action} before each command of a push, while the push waits. */
    void beforeEachCommand(BiConsumer<Repository, ReceiveCommand> action) {
        beforeCommand = action;
    }

    /** Points HEAD at {@code branch} after {@code delay}. */
    void moveHead(String branch, Duration delay) {
        headMoves.schedule(() -> {
            try (Git git = Git.open(dir.toFile())) {
                git.getRepository().updateRef(Constants.HEAD).link(Constants.R_HEADS + branch);
            }
            return null;
        }, delay.toMillis(), TimeUnit.MILLISECONDS);
    }

    /** Waits until HEAD made every move it was asked to make. */
    void awaitHeadMoves() throws InterruptedException {
        headMoves.shutdown();
        if (!headMoves.awaitTermination(30, TimeUnit.SECONDS)) {
            throw new IllegalStateException("HEAD did not move in time");
        }
    }

    @Override
    public void close() {
        server.stop(0);
        requests.close();
        headMoves.shutdownNow();
    }

    private void serve(HttpExchange exchange) throws IOException {
        String path = exchange.getRequestURI().getPath();
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        try (Git git = Git.open(dir.toFile())) {
            Repository repository = git.getRepository();
            if (path.endsWith("/info/refs")) {
                String query = exchange.getRequestURI().getQuery();
                String service = query.substring("service=".length());
                if (service.equals(UPLOAD)) {
                    uploadPack(repository, exchange).sendAdvertisedRefs(
                            new PacketLineOutRefAdvertiser(new PacketLineOut(body)), UPLOAD);
                } else {
                    PacketLineOut out = new PacketLineOut(body);
                    out.writeString("# service=" + RECEIVE + "\n");
                    out.end();
                    receivePack(repository).sendAdvertisedRefs(new PacketLineOutRefAdvertiser(out));
                }
                respond(exchange, "application/x-" + service + "-advertisement", body);
            } else if (path.endsWith("/" + UPLOAD)) {
                uploadPack(repository, exchange).upload(requestBody(exchange), body, null);
                respond(exchange, "application/x-" + UPLOAD + "-result", body);
            } else {
                receivePack(repository).receive(requestBody(exchange), body, null);
                respond(exchange, "application/x-" + RECEIVE + "-result", body);
            }
        }
    }

    private static UploadPack uploadPack(Repository repository, HttpExchange exchange) {
        UploadPack upload = new UploadPack(repository);
        upload.setBiDirectionalPipe(false);
        String protocol = exchange.getRequestHeaders().getFirst("Git-Protocol");
        if (protocol != null) {
            upload.setExtraParameters(List.of(protocol));
        }
        return upload;
    }

    private ReceivePack receivePack(Repository repository) throws IOException {
        boolean empty = branches(repository).isEmpty();
        ReceivePack receive = new ReceivePack(repository);
        receive.setBiDirectionalPipe(false);
        receive.setAllowDeletes(allowDeletes);
        receive.setPreReceiveHook((pack, commands) -> commands.forEach(this::check));
        receive.setPostReceiveHook((pack, commands) -> follow(empty, commands));
        return receive;
    }

    private void check(ReceiveCommand command) {
        try (Git git = Git.open(dir.toFile())) {
            beforeCommand.accept(git.getRepository(), command);
            if (command.getType() == ReceiveCommand.Type.DELETE
                    && command.getRefName().equals(git.getRepository().getFullBranch())) {
                command.setResult(ReceiveCommand.Result.REJECTED_OTHER_REASON,
                        "deletion of the current branch prohibited");
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private void follow(boolean wasEmpty, Collection<ReceiveCommand> commands) {
        if (headDelay == null || !wasEmpty) {
            return;
        }
        for (ReceiveCommand command : commands) {
            if (command.getType() == ReceiveCommand.Type.CREATE
                    && command.getResult() == ReceiveCommand.Result.OK) {
                moveHead(command.getRefName().substring(Constants.R_HEADS.length()), headDelay);
            }
        }
    }

    private static List<Ref> branches(Repository repository) throws IOException {
        return repository.getRefDatabase().getRefsByPrefix(Constants.R_HEADS);
    }

    private static InputStream requestBody(HttpExchange exchange) throws IOException {
        return "gzip".equals(exchange.getRequestHeaders().getFirst("Content-Encoding"))
                ? new GZIPInputStream(exchange.getRequestBody())
                : exchange.getRequestBody();
    }

    private static void respond(HttpExchange exchange, String type, ByteArrayOutputStream body)
            throws IOException {
        exchange.getResponseHeaders().add("Content-Type", type);
        exchange.sendResponseHeaders(200, body.size() == 0 ? -1 : body.size());
        body.writeTo(exchange.getResponseBody());
    }
}
