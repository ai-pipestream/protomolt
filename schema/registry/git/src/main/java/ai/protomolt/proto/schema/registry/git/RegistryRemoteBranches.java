package ai.protomolt.proto.schema.registry.git;

import ai.protomolt.proto.registry.RegistryStoreException;
import org.eclipse.jgit.lib.Constants;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.Ref;
import org.eclipse.jgit.lib.Repository;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;

/**
 * The branches a federation remote advertises, and the one its {@code HEAD} names. A registry
 * opened on the remote reads that branch and no other, so its name comes from the remote instead
 * of a guess.
 *
 * @param remoteName configured remote name
 * @param head       branch the remote's {@code HEAD} names, or {@code null} when it names none that
 *                   exists; an empty repository does not say which branch it waits for
 * @param branches   every branch of the remote
 */
record RegistryRemoteBranches(String remoteName, String head, List<String> branches) {

    /** Branch names a repository usually starts with, for a remote whose HEAD names no branch. */
    static final List<String> USUAL_BRANCHES = List.of("main", "master");

    /** A branch and its fetched tip; the tip of a branch that does not exist yet is {@code null}. */
    record Tip(String branch, ObjectId commitId) {
    }

    static RegistryRemoteBranches of(String remoteName, Collection<Ref> advertised) {
        String head = null;
        List<String> branches = new ArrayList<>();
        for (Ref ref : advertised) {
            if (ref.getName().startsWith(Constants.R_HEADS)) {
                branches.add(ref.getName().substring(Constants.R_HEADS.length()));
            } else if (ref.getName().equals(Constants.HEAD) && ref.isSymbolic()
                    && ref.getTarget().getName().startsWith(Constants.R_HEADS)) {
                head = ref.getTarget().getName().substring(Constants.R_HEADS.length());
            }
        }
        return new RegistryRemoteBranches(
                remoteName, branches.contains(head) ? head : null, List.copyOf(branches));
    }

    boolean isEmpty() {
        return branches.isEmpty();
    }

    /**
     * The fetched tip to read the remote's subjects from. When {@code HEAD} names no branch, the
     * registry data can still be on a branch with a usual name.
     */
    Tip toRead(Repository repository) {
        if (head != null) {
            return fetched(repository, head);
        }
        for (String branch : USUAL_BRANCHES) {
            if (branches.contains(branch)) {
                return fetched(repository, branch);
            }
        }
        throw new RegistryStoreException("remote '" + remoteName + "' has no main or master branch"
                + " to sync from, and its HEAD names no other branch that exists");
    }

    /** The fetched tip a push has to extend, for a remote that has branches. */
    Tip toExtend(Repository repository) {
        if (head == null) {
            throw new RegistryStoreException("remote '" + remoteName + "' has the branches "
                    + branches + ", but its HEAD names none of them, so a registry opened there"
                    + " would not see a push; point its HEAD at the registry's branch first");
        }
        return fetched(repository, head);
    }

    private Tip fetched(Repository repository, String branch) {
        ObjectId tip;
        try {
            tip = repository.resolve(
                    Constants.R_REMOTES + remoteName + "/" + branch + "^{commit}");
        } catch (IOException e) {
            throw new RegistryStoreException(
                    "Failed resolving branch '" + branch + "' of remote '" + remoteName + "'", e);
        }
        if (tip == null) {
            throw new RegistryStoreException("remote '" + remoteName + "' advertised branch '"
                    + branch + "', but the fetch did not bring it");
        }
        return new Tip(branch, tip);
    }
}
