package ai.protomolt.proto.schema.registry.git;

import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundJGitTransport;
import ai.protomolt.proto.registry.ConcurrentRegistrationConflictException;
import ai.protomolt.proto.registry.RegistryStoreException;
import org.eclipse.jgit.api.FetchCommand;
import org.eclipse.jgit.api.LsRemoteCommand;
import org.eclipse.jgit.api.PushCommand;
import org.eclipse.jgit.api.errors.GitAPIException;
import org.eclipse.jgit.lib.Constants;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.transport.PushResult;
import org.eclipse.jgit.transport.RefLeaseSpec;
import org.eclipse.jgit.transport.RefSpec;
import org.eclipse.jgit.transport.RemoteConfig;
import org.eclipse.jgit.transport.RemoteRefUpdate;
import org.eclipse.jgit.transport.URIish;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * The Git requests federation makes to one configured remote: reading its branches, fetching them
 * and moving them. Every request goes through {@link OutboundJGitTransport}, so the outbound
 * policy holds for all of them.
 *
 * @param store     registry whose repository has the remote configured
 * @param transport policy-enforcing transport
 * @param name      configured remote name
 */
record RegistryGitRemote(GitSchemaRegistryStore store, OutboundJGitTransport transport, String name) {

    /**
     * How long a remote may take to point its HEAD at a new branch. Some hosting services do that in
     * the background, a moment after the push returned.
     */
    private static final Duration HEAD_WAIT = Duration.ofSeconds(2);
    private static final Duration FIRST_HEAD_POLL = Duration.ofMillis(25);

    /** Fetches every branch of the remote and says which one its HEAD names. */
    RegistryRemoteBranches fetch() {
        try {
            validateUrls();
            // The refs a fetch advertises leave HEAD out over HTTP once this repository has a
            // commit, so HEAD has to be asked for.
            RegistryRemoteBranches branches = RegistryRemoteBranches.of(name, advertisedRefs());
            FetchCommand fetch = store.git().fetch()
                    .setRemote(name)
                    .setRefSpecs(new RefSpec("+" + Constants.R_HEADS + "*:"
                            + Constants.R_REMOTES + name + "/*"))
                    .setRemoveDeletedRefs(true);
            transport.configure(fetch);
            fetch.call();
            return branches;
        } catch (Exception e) {
            throw failure("Failed fetching registry remote '" + name + "'", e);
        }
    }

    /**
     * Fetches like {@link #fetch()}. A remote that has branches, none of which HEAD names, may be
     * one that just got its first push, so HEAD gets time to follow.
     */
    RegistryRemoteBranches fetchToExtend() {
        RegistryRemoteBranches branches = fetch();
        if (branches.isEmpty() || branches.head() != null || awaitHead().head() == null) {
            return branches;
        }
        return fetch();
    }

    /** Asks the remote for its branches until HEAD names one of them or {@link #HEAD_WAIT} is over. */
    private RegistryRemoteBranches awaitHead() {
        long deadline = System.nanoTime() + HEAD_WAIT.toNanos();
        Duration pause = FIRST_HEAD_POLL;
        try {
            while (true) {
                RegistryRemoteBranches branches = RegistryRemoteBranches.of(name, advertisedRefs());
                long left = deadline - System.nanoTime();
                if (branches.head() != null || left <= 0) {
                    return branches;
                }
                Thread.sleep(Duration.ofNanos(Math.min(left, pause.toNanos())));
                pause = pause.multipliedBy(2);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RegistryStoreException(
                    "Interrupted while waiting for the HEAD of remote '" + name + "'", e);
        } catch (Exception e) {
            throw failure("Failed reading the HEAD of remote '" + name + "'", e);
        }
    }

    /**
     * Moves {@code branch} from {@code base} to {@code commitId}, or creates it when {@code base}
     * is {@code null}. A branch that someone else moved or created first is a conflict.
     */
    void push(String branch, ObjectId base, ObjectId commitId) {
        String ref = Constants.R_HEADS + branch;
        try {
            RemoteRefUpdate update = update(ref, store.git().push()
                    .setRefSpecs(new RefSpec(commitId.getName() + ":" + ref)));
            switch (update.getStatus()) {
                case OK, UP_TO_DATE -> {
                    // The branch is at the commit.
                }
                case REJECTED_NONFASTFORWARD -> throw movedConcurrently(branch, update);
                default -> {
                    // A server that finds the branch taken only says that it could not update it.
                    if (!Objects.equals(base, tip(ref))) {
                        throw movedConcurrently(branch, update);
                    }
                    throw new RegistryStoreException("Remote '" + name + "' rejected push to '"
                            + ref + "': " + reason(update));
                }
            }
        } catch (Exception e) {
            throw failure("Failed pushing selected subjects to remote '" + name + "'", e);
        }
    }

    /**
     * Pushes the first commit of an empty repository. Such a repository does not tell which branch
     * its HEAD waits for, and a hosting service may point HEAD at the first branch it gets, some
     * time after the push. So the likely names are pushed in turn until HEAD names one of them, and
     * the others are removed only then: before that, any of them can still become the one.
     */
    void pushFirst(ObjectId commitId) {
        Set<String> candidates = new LinkedHashSet<>(RegistryRemoteBranches.USUAL_BRANCHES);
        candidates.add(localBranch());
        List<String> tried = new ArrayList<>();
        String head = null;
        try {
            for (String branch : candidates) {
                tried.add(branch);
                push(branch, null, commitId);
                head = awaitHead().head();
                if (head != null) {
                    break;
                }
            }
            if (head != null && !tried.contains(head)) {
                throw movedConcurrently(head, null);
            }
        } catch (RuntimeException e) {
            boolean interrupted = Thread.interrupted(); // so nothing cuts the clean up short
            remove(tried, commitId).ifPresent(e::addSuppressed);
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            throw e;
        }
        tried.remove(head);
        Optional<RegistryStoreException> left = remove(tried, commitId);
        if (head == null) {
            RegistryStoreException failure = new RegistryStoreException("remote '" + name
                    + "' is empty and its HEAD names none of the branches " + candidates
                    + ", so a registry opened there would not see a push; create the branch its"
                    + " HEAD names, or point HEAD at one of these"
                    + left.map(kept -> ". " + kept.getMessage()).orElse(""));
            left.ifPresent(failure::addSuppressed);
            throw failure;
        }
        if (left.isPresent()) {
            throw new RegistryStoreException("The selected subjects are on branch '" + head
                    + "' of remote '" + name + "', which its HEAD names, but the push could not"
                    + " clean up. " + left.get().getMessage(), left.get());
        }
    }

    /**
     * Removes the branches that are at {@code expected}, which leaves those someone else created or
     * moved. The result names the branches the remote did not let go of.
     */
    private Optional<RegistryStoreException> remove(List<String> branches, ObjectId expected) {
        List<String> kept = new ArrayList<>();
        List<Exception> failures = new ArrayList<>();
        for (String branch : branches) {
            String ref = Constants.R_HEADS + branch;
            try {
                RemoteRefUpdate update = update(ref, store.git().push()
                        .setRefSpecs(new RefSpec(":" + ref))
                        .setRefLeaseSpecs(new RefLeaseSpec(ref, expected.getName())));
                switch (update.getStatus()) {
                    case OK, NON_EXISTING, REJECTED_REMOTE_CHANGED -> {
                        // Nothing of this push is left there.
                    }
                    default -> kept.add("'" + branch + "' (" + reason(update) + ")");
                }
            } catch (Exception e) {
                kept.add("'" + branch + "' (the request failed)");
                failures.add(e);
            }
        }
        if (kept.isEmpty()) {
            return Optional.empty();
        }
        RegistryStoreException left = new RegistryStoreException("Remote '" + name
                + "' keeps what the push put on " + String.join(", ", kept)
                + " while it looked for the branch HEAD names; remove it there");
        failures.forEach(left::addSuppressed);
        return Optional.of(left);
    }

    private RemoteRefUpdate update(String ref, PushCommand push) throws GitAPIException {
        transport.configure(push.setRemote(name));
        for (PushResult result : push.call()) {
            RemoteRefUpdate update = result.getRemoteUpdate(ref);
            if (update != null) {
                return update;
            }
        }
        throw new RegistryStoreException(
                "Remote '" + name + "' reported nothing about the push to '" + ref + "'");
    }

    private Collection<Ref> advertisedRefs() throws GitAPIException {
        LsRemoteCommand list = store.git().lsRemote().setRemote(name);
        transport.configure(list);
        return list.call();
    }

    /** The commit a ref of the remote is at now, or {@code null} when it does not exist. */
    private ObjectId tip(String ref) throws GitAPIException {
        for (Ref advertised : advertisedRefs()) {
            if (advertised.getName().equals(ref)) {
                return advertised.getObjectId();
            }
        }
        return null;
    }

    private void validateUrls() throws GitAPIException {
        for (RemoteConfig config : store.git().remoteList().call()) {
            if (config.getName().equals(name)) {
                if (config.getURIs().isEmpty()) {
                    throw new OutboundChannelPolicyException(
                            "remote '" + name + "' has no configured URL");
                }
                for (URIish uri : config.getURIs()) {
                    transport.validateRemote(uri.toPrivateString());
                }
            }
        }
    }

    private String localBranch() {
        try {
            String branch = store.git().getRepository().getFullBranch();
            return branch != null && branch.startsWith(Constants.R_HEADS)
                    ? branch.substring(Constants.R_HEADS.length())
                    : RegistryRemoteBranches.USUAL_BRANCHES.getFirst();
        } catch (IOException e) {
            throw new RegistryStoreException("Failed reading the local registry branch", e);
        }
    }

    private ConcurrentRegistrationConflictException movedConcurrently(
            String branch, RemoteRefUpdate update) {
        return new ConcurrentRegistrationConflictException("Remote '" + name + "' branch '" + branch
                + "' moved concurrently during selective push"
                + (update == null ? "" : ": " + reason(update)), null);
    }

    private static String reason(RemoteRefUpdate update) {
        return update.getMessage() == null
                ? update.getStatus().toString()
                : update.getStatus() + " " + update.getMessage();
    }

    private static RuntimeException failure(String message, Exception cause) {
        OutboundChannelPolicyException policy = OutboundJGitTransport.findPolicyCause(cause);
        if (policy != null) {
            return policy;
        }
        return cause instanceof RegistryStoreException known
                ? known
                : new RegistryStoreException(message, cause);
    }
}
