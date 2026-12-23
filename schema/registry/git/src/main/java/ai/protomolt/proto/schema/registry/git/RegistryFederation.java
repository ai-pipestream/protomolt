package ai.protomolt.proto.schema.registry.git;

import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import ai.protomolt.proto.grpc.policy.OutboundJGitTransport;
import ai.protomolt.proto.registry.CompatibilityWriteGate;
import ai.protomolt.proto.registry.IncompatibleRegistrationException;
import ai.protomolt.proto.registry.RegistrationSupport;
import ai.protomolt.proto.registry.RegistryStoreException;
import ai.protomolt.proto.registry.SchemaContents;
import ai.protomolt.proto.registry.SchemaReference;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import ai.protomolt.proto.registry.SelectiveRegistryFederation;
import ai.protomolt.proto.registry.StoredSchema;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import org.eclipse.jgit.api.FetchCommand;
import org.eclipse.jgit.api.errors.GitAPIException;
import org.eclipse.jgit.lib.ObjectId;
import org.eclipse.jgit.lib.Repository;
import org.eclipse.jgit.revwalk.RevWalk;
import org.eclipse.jgit.transport.RefSpec;
import org.eclipse.jgit.transport.RemoteConfig;
import org.eclipse.jgit.transport.URIish;
import org.eclipse.jgit.treewalk.TreeWalk;
import org.eclipse.jgit.treewalk.filter.PathFilterGroup;

import java.net.URISyntaxException;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;

/**
 * Registry federation: another mesh's git-backed registry, added as an ordinary git remote of
 * this registry's repository, synced by fetch plus a compatibility-gated import. Nothing is ever
 * pushed; federation is strictly pull.
 *
 * <p><b>Subjects carry their origin.</b> A remote subject {@code s} imports as
 * {@code <remote>:<s>} — the local remote name is the origin prefix, so a subject federated
 * through two meshes reads as a provenance chain ({@code b:a:s}). References between remote
 * subjects are rewritten to the namespaced names, so imported schemas resolve and compile
 * locally without touching the schema text (import paths in the text are reference
 * <em>names</em>, which do not change). Reference versions are rewritten too: two remote binary
 * versions that derive the same text land on one local version, so the numbers can differ.</p>
 *
 * <p><b>Imports run the full local registration pipeline.</b> Each remote version is registered
 * through {@link GitSchemaRegistryStore#register}, so it is assigned a local global id, compiled
 * against its resolved references, and checked by a {@link CompatibilityWriteGate} under the
 * target subject's effective local mode — the sync path is always gated, even when the store's
 * own write gate is absent. A version that fails the gate is reported with its violations and
 * stops that subject's import (later versions build on it); other subjects continue.</p>
 *
 * <p><b>Descriptor artifacts federate too.</b> {@code descriptors/sha256/*.pb} blobs are
 * content-addressed, so missing ones import verbatim and existing ones are left alone. A subject
 * version recorded as binary whose blob the remote does not carry is reported as an error and its
 * subject is skipped: its derived text alone must not stand in for the binary.</p>
 *
 * <p><b>What never syncs:</b> the remote's {@code registry.json} (global ids and the global
 * compatibility mode are local), per-subject compatibility config (modes are local policy), and
 * workflows (deployment-specific). Remotes live in the repository's git config — node-local
 * deployment facts, not registry content — so adding one is not a commit.</p>
 *
 * <p>Sync is idempotent: re-running reports already-present versions and imports nothing new. A
 * remote whose history diverged from what was already imported (different content in the same
 * place) is refused at the divergence point and reported — registry histories are append-only,
 * and federation never rewrites what it already imported.</p>
 */
public final class RegistryFederation {

    /** Separator between the origin (remote name) and the remote subject name. */
    public static final String ORIGIN_SEPARATOR = ":";

    private static final String SUBJECTS_PREFIX = "subjects/";
    private static final String DESCRIPTORS_PREFIX = "descriptors/sha256/";
    private static final int MAX_BLOB_BYTES = 32 * 1024 * 1024;

    private final GitSchemaRegistryStore store;
    private final OutboundJGitTransport transport;
    private final SchemaRegistryStore.WriteGate syncGate = new CompatibilityWriteGate();
    private final ObjectMapper json = new ObjectMapper();

    private RegistryFederation(GitSchemaRegistryStore store, OutboundJGitTransport transport) {
        this.store = store;
        this.transport = transport;
    }

    /** Federation over the given store's repository using {@link OutboundChannelPolicy#defaults()}. */
    public static RegistryFederation over(GitSchemaRegistryStore store) {
        return over(store, OutboundChannelPolicy.defaults());
    }

    /** Federation over the given store's repository enforcing {@code outboundPolicy}. */
    public static RegistryFederation over(GitSchemaRegistryStore store,
                                          OutboundChannelPolicy outboundPolicy) {
        return over(store, new OutboundHttpClient(
                Objects.requireNonNull(outboundPolicy, "outboundPolicy")));
    }

    static RegistryFederation over(GitSchemaRegistryStore store, OutboundHttpClient httpClient) {
        return new RegistryFederation(
                Objects.requireNonNull(store, "store"),
                new OutboundJGitTransport(Objects.requireNonNull(httpClient, "httpClient")));
    }

    /** A configured remote: its local name (the origin prefix) and its git URL. */
    public record RemoteInfo(String name, String url) {
    }

    /** One subject's sync outcome; {@code rejections} carry gate violations or divergence. */
    public record SubjectSync(String remoteSubject, String localSubject,
                              int imported, int alreadyPresent, List<String> rejections) {
    }

    /** The full outcome of one sync pass. */
    public record SyncReport(String remote, List<SubjectSync> subjects,
                             int descriptorsImported, List<String> errors) {
    }

    // ---------------------------------------------------------------- remotes

    /** Every configured remote, sorted by name. */
    public List<RemoteInfo> remotes() {
        try {
            return store.git().remoteList().call().stream()
                    .map(remote -> new RemoteInfo(remote.getName(),
                            remote.getURIs().isEmpty() ? "" : remote.getURIs().getFirst().toString()))
                    .sorted(Comparator.comparing(RemoteInfo::name))
                    .toList();
        } catch (GitAPIException e) {
            throw new RegistryStoreException("Failed listing registry remotes", e);
        }
    }

    /**
     * Adds a remote registry. The name becomes the origin prefix of every subject imported from
     * it, so it is restricted to {@code [a-z][a-z0-9-]*} and must be new.
     */
    public RemoteInfo addRemote(String name, String url) {
        requireRemoteName(name);
        if (url == null || url.isBlank()) {
            throw new IllegalArgumentException("url is required");
        }
        if (remotes().stream().anyMatch(remote -> remote.name().equals(name))) {
            throw new IllegalArgumentException("remote '" + name + "' already exists");
        }
        transport.validateRemote(url);
        URIish uri;
        try {
            uri = new URIish(url);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException(
                    "url is not a valid git URL: " + OutboundHttpClient.sanitizeUriText(url), e);
        }
        try {
            store.git().remoteAdd().setName(name).setUri(uri).call();
        } catch (GitAPIException e) {
            throw new RegistryStoreException("Failed adding registry remote '" + name + "'", e);
        }
        return new RemoteInfo(name, url);
    }

    /** Removes a remote. Subjects already imported from it stay — imports are local history. */
    public void removeRemote(String name) {
        requireRemoteName(name);
        if (remotes().stream().noneMatch(remote -> remote.name().equals(name))) {
            throw new IllegalArgumentException("unknown remote '" + name + "'");
        }
        try {
            store.git().remoteRemove().setRemoteName(name).call();
        } catch (GitAPIException e) {
            throw new RegistryStoreException("Failed removing registry remote '" + name + "'", e);
        }
    }

    // ---------------------------------------------------------------- sync

    /** Fetches the remote and imports its subjects and descriptor artifacts. */
    public SyncReport sync(String remoteName) {
        requireRemoteName(remoteName);
        if (remotes().stream().noneMatch(remote -> remote.name().equals(remoteName))) {
            throw new IllegalArgumentException(
                    "unknown remote '" + remoteName + "'; add it with registry-remotes first");
        }
        fetch(remoteName);
        RemoteTree tree = readRemoteTree(remoteName, resolveTip(remoteName));

        List<String> errors = new ArrayList<>(tree.errors());
        int descriptorsImported = importDescriptors(tree.descriptors(), errors);
        List<SubjectSync> subjects = importSubjects(remoteName, tree.subjects());
        return new SyncReport(remoteName, subjects, descriptorsImported, List.copyOf(errors));
    }

    /**
     * Fetches {@code remoteName} and pulls only the explicitly selected subjects (plus their
     * transitive schema references and exact binary {@code FileDescriptorSet} blobs) 1:1 into this
     * store, leaving unselected subjects in both repositories untouched.
     *
     * @param remoteName configured remote name
     * @param subjects   non-empty explicit set of subject names to pull
     * @return selective synchronization report
     */
    public SelectiveRegistryFederation.SyncReport pullSelected(
            String remoteName,
            Collection<String> subjects) {
        return pullSelected(remoteName, SelectiveRegistryFederation.Options.forSubjects(subjects));
    }

    /**
     * Fetches {@code remoteName} and pulls subjects matching {@code options} (plus their transitive
     * schema references and exact binary {@code FileDescriptorSet} blobs) into this store.
     *
     * @param remoteName configured remote name
     * @param options    selection, mapping, and compatibility options
     * @return selective synchronization report
     */
    public SelectiveRegistryFederation.SyncReport pullSelected(
            String remoteName,
            SelectiveRegistryFederation.Options options) {
        Objects.requireNonNull(options, "options");
        requireConfiguredRemote(remoteName);
        fetch(remoteName);
        return RegistryGitSelectiveSync.pullSelected(store, transport, remoteName, options);
    }

    /**
     * Pushes only the explicitly selected local subjects (plus their transitive schema references
     * and exact binary {@code FileDescriptorSet} blobs) 1:1 to {@code remoteName} as an atomic
     * fast-forward Git commit without disturbing unselected subjects on the remote tree.
     *
     * @param remoteName configured remote name
     * @param subjects   non-empty explicit set of local subject names to push
     * @return selective synchronization report
     */
    public SelectiveRegistryFederation.SyncReport pushSelected(
            String remoteName,
            Collection<String> subjects) {
        return pushSelected(remoteName, SelectiveRegistryFederation.Options.forSubjects(subjects));
    }

    /**
     * Pushes local subjects matching {@code options} (plus their transitive schema references and
     * exact binary {@code FileDescriptorSet} blobs) to {@code remoteName} as an atomic fast-forward
     * Git commit without disturbing unselected subjects on the remote tree.
     *
     * @param remoteName configured remote name
     * @param options    selection, mapping, and compatibility options
     * @return selective synchronization report
     */
    public SelectiveRegistryFederation.SyncReport pushSelected(
            String remoteName,
            SelectiveRegistryFederation.Options options) {
        Objects.requireNonNull(options, "options");
        requireConfiguredRemote(remoteName);
        fetch(remoteName);
        return RegistryGitSelectiveSync.pushSelected(store, transport, remoteName, options);
    }

    private void requireConfiguredRemote(String remoteName) {
        requireRemoteName(remoteName);
        if (remotes().stream().noneMatch(remote -> remote.name().equals(remoteName))) {
            throw new IllegalArgumentException(
                    "unknown remote '" + remoteName + "'; add it with registry-remotes first");
        }
    }

    private void fetch(String remoteName) {
        try {
            for (RemoteConfig config : store.git().remoteList().call()) {
                if (config.getName().equals(remoteName)) {
                    if (config.getURIs().isEmpty()) {
                        throw new OutboundChannelPolicyException(
                                "remote '" + remoteName + "' has no configured URL");
                    }
                    for (URIish uri : config.getURIs()) {
                        transport.validateRemote(uri.toPrivateString());
                    }
                }
            }
            FetchCommand fetch = store.git().fetch()
                    .setRemote(remoteName)
                    .setRefSpecs(new RefSpec(
                            "+refs/heads/*:refs/remotes/" + remoteName + "/*"))
                    .setRemoveDeletedRefs(true);
            transport.configure(fetch);
            fetch.call();
        } catch (OutboundChannelPolicyException e) {
            throw e;
        } catch (Exception e) {
            OutboundChannelPolicyException policyCause = OutboundJGitTransport.findPolicyCause(e);
            if (policyCause != null) {
                throw policyCause;
            }
            throw new RegistryStoreException(
                    "Failed fetching registry remote '" + remoteName + "'", e);
        }
    }

    private ObjectId resolveTip(String remoteName) {
        Repository repository = store.git().getRepository();
        try {
            for (String branch : List.of("main", "master")) {
                ObjectId tip = repository.resolve(
                        "refs/remotes/" + remoteName + "/" + branch + "^{commit}");
                if (tip != null) {
                    return tip;
                }
            }
        } catch (Exception e) {
            throw new RegistryStoreException(
                    "Failed resolving remote '" + remoteName + "' after fetch", e);
        }
        throw new RegistryStoreException(
                "remote '" + remoteName + "' has no main or master branch to sync from");
    }

    private record RemoteVersion(int version, String schemaText, List<SchemaReference> references) {
    }

    /** What {@code v<N>.json} says of a version; the fingerprint is empty for a text version. */
    private record RemoteMetadata(List<SchemaReference> references, String descriptorSha256) {
    }

    private record RemoteTree(Map<String, List<RemoteVersion>> subjects,
                              Map<String, byte[]> descriptors,
                              List<String> errors) {
    }

    /** Reads subjects and descriptors straight from the fetched git objects — no merge. */
    private RemoteTree readRemoteTree(String remoteName, ObjectId tip) {
        Map<String, TreeMap<Integer, String>> texts = new LinkedHashMap<>();
        Map<String, TreeMap<Integer, RemoteMetadata>> metadata = new LinkedHashMap<>();
        Map<String, byte[]> descriptors = new LinkedHashMap<>();
        List<String> errors = new ArrayList<>();

        Repository repository = store.git().getRepository();
        try (RevWalk revWalk = new RevWalk(repository);
                TreeWalk walk = new TreeWalk(repository)) {
            walk.addTree(revWalk.parseCommit(tip).getTree());
            walk.setRecursive(true);
            walk.setFilter(PathFilterGroup.createFromStrings("subjects", "descriptors/sha256"));
            while (walk.next()) {
                String path = walk.getPathString();
                byte[] bytes;
                try {
                    bytes = repository.open(walk.getObjectId(0)).getBytes(MAX_BLOB_BYTES);
                } catch (Exception e) {
                    errors.add(path + ": unreadable in remote '" + remoteName + "': "
                            + e.getMessage());
                    continue;
                }
                if (path.startsWith(DESCRIPTORS_PREFIX) && path.endsWith(".pb")) {
                    String fingerprint = path.substring(DESCRIPTORS_PREFIX.length(),
                            path.length() - ".pb".length());
                    descriptors.put(fingerprint, bytes);
                    continue;
                }
                if (!path.startsWith(SUBJECTS_PREFIX)) {
                    continue;
                }
                List<String> parts = splitOnSlash(path);
                if (parts.size() != 3) {
                    continue; // the layout is subjects/<encoded>/<file>; anything else is noise
                }
                String subject = URLDecoder.decode(parts.get(1), StandardCharsets.UTF_8);
                String file = parts.get(2);
                String protoDigits = versionDigits(file, ".proto");
                if (protoDigits != null) {
                    texts.computeIfAbsent(subject, key -> new TreeMap<>())
                            .put(Integer.parseInt(protoDigits),
                                    new String(bytes, StandardCharsets.UTF_8));
                    continue;
                }
                String metaDigits = versionDigits(file, ".json");
                if (metaDigits != null) {
                    try {
                        metadata.computeIfAbsent(subject, key -> new TreeMap<>())
                                .put(Integer.parseInt(metaDigits), parseMetadata(bytes));
                    } catch (Exception e) {
                        errors.add(path + ": unparseable metadata in remote '" + remoteName
                                + "': " + e.getMessage());
                    }
                }
                // config.json is local policy on the remote; modes never federate.
            }
        } catch (Exception e) {
            throw new RegistryStoreException(
                    "Failed reading the fetched tree of remote '" + remoteName + "'", e);
        }

        Map<String, List<RemoteVersion>> subjects = new TreeMap<>();
        for (Map.Entry<String, TreeMap<Integer, String>> entry : texts.entrySet()) {
            String subject = entry.getKey();
            List<RemoteVersion> versions = new ArrayList<>();
            for (Map.Entry<Integer, String> version : entry.getValue().entrySet()) {
                RemoteMetadata meta = metadata
                        .getOrDefault(subject, new TreeMap<>())
                        .get(version.getKey());
                if (meta == null) {
                    errors.add("subject '" + subject + "' v" + version.getKey()
                            + " has schema text but no metadata; skipping the subject");
                    versions = null;
                    break;
                }
                if (!meta.descriptorSha256().isEmpty()
                        && !descriptors.containsKey(meta.descriptorSha256())) {
                    errors.add("subject '" + subject + "' v" + version.getKey()
                            + " records binary descriptor " + meta.descriptorSha256()
                            + ", which the remote does not carry; skipping the subject");
                    versions = null;
                    break;
                }
                versions.add(new RemoteVersion(
                        version.getKey(), version.getValue(), meta.references()));
            }
            if (versions != null) {
                subjects.put(subject, List.copyOf(versions));
            }
        }
        return new RemoteTree(subjects, descriptors, errors);
    }

    private RemoteMetadata parseMetadata(byte[] metadataJson) throws Exception {
        JsonNode meta = json.readTree(new String(metadataJson, StandardCharsets.UTF_8));
        List<SchemaReference> references = new ArrayList<>();
        for (JsonNode reference : meta.path("references")) {
            references.add(new SchemaReference(
                    reference.path("name").asText(),
                    reference.path("subject").asText(),
                    reference.path("version").asInt()));
        }
        return new RemoteMetadata(
                List.copyOf(references), meta.path("descriptorSha256").asText(""));
    }

    private int importDescriptors(Map<String, byte[]> descriptors, List<String> errors) {
        int imported = 0;
        for (Map.Entry<String, byte[]> entry : descriptors.entrySet()) {
            try {
                if (store.descriptorSet(entry.getKey()).isPresent()) {
                    continue;
                }
                store.putDescriptorSet(entry.getKey(), ByteString.copyFrom(entry.getValue()));
                imported++;
            } catch (IllegalArgumentException | RegistryStoreException e) {
                errors.add("descriptor " + entry.getKey() + ": " + e.getMessage());
            }
        }
        return imported;
    }

    /** Per-subject import state, advanced across fixpoint passes as references resolve. */
    private static final class SubjectImport {
        final String remoteSubject;
        final String localSubject;
        final List<RemoteVersion> versions;
        final List<String> rejections = new ArrayList<>();
        /**
         * Local version by remote version. The numbers can differ: two remote binary versions
         * may derive the same text, which this registry stores once.
         */
        final Map<Integer, Integer> localVersions = new HashMap<>();
        int next; // index into versions
        int cursor; // index into the local history: what the versions before next landed on
        int imported;
        int alreadyPresent;
        boolean done;

        SubjectImport(String remoteName, String remoteSubject, List<RemoteVersion> versions) {
            this.remoteSubject = remoteSubject;
            this.localSubject = remoteName + ORIGIN_SEPARATOR + remoteSubject;
            this.versions = versions;
        }

        SubjectSync report() {
            return new SubjectSync(remoteSubject, localSubject, imported, alreadyPresent,
                    List.copyOf(rejections));
        }
    }

    /**
     * Imports every subject, iterating to a fixpoint so cross-subject references resolve in
     * dependency order without an explicit topological sort: a version whose rewritten
     * references are not registered yet defers its subject to the next pass.
     */
    private List<SubjectSync> importSubjects(String remoteName,
                                             Map<String, List<RemoteVersion>> remoteSubjects) {
        Map<String, SubjectImport> imports = new LinkedHashMap<>();
        remoteSubjects.forEach((subject, versions) ->
                imports.put(subject, new SubjectImport(remoteName, subject, versions)));

        boolean progressed = true;
        while (progressed) {
            progressed = false;
            for (SubjectImport subject : imports.values()) {
                if (!subject.done) {
                    progressed |= advance(subject, imports);
                }
            }
        }
        for (SubjectImport subject : imports.values()) {
            if (!subject.done) {
                RemoteVersion stuck = subject.versions.get(subject.next);
                subject.rejections.add("v" + stuck.version()
                        + ": references unresolved after import: " + stuck.references().stream()
                                .map(ref -> remoteName + ORIGIN_SEPARATOR + ref.subject()
                                        + " v" + ref.version())
                                .reduce((a, b) -> a + ", " + b).orElse("(none)"));
            }
        }
        return imports.values().stream().map(SubjectImport::report).toList();
    }

    /**
     * The candidate's references as this registry names and numbers them, or null while one of
     * them has not landed.
     */
    private static List<SchemaReference> localReferences(
            RemoteVersion candidate, Map<String, SubjectImport> imports) {
        List<SchemaReference> rewritten = new ArrayList<>(candidate.references().size());
        for (SchemaReference reference : candidate.references()) {
            SubjectImport target = imports.get(reference.subject());
            Integer version = target == null ? null : target.localVersions.get(reference.version());
            if (version == null) {
                return null;
            }
            rewritten.add(new SchemaReference(reference.name(), target.localSubject, version));
        }
        return List.copyOf(rewritten);
    }

    /** The local version that holds this content: the next one in order, or an earlier one. */
    private static StoredSchema present(SubjectImport subject, List<StoredSchema> history,
                                        String schemaText, List<SchemaReference> references) {
        if (subject.cursor < history.size() && SchemaContents.sameContent(
                history.get(subject.cursor), schemaText, references)) {
            return history.get(subject.cursor++);
        }
        for (StoredSchema landed : history.subList(0, subject.cursor)) {
            if (SchemaContents.sameContent(landed, schemaText, references)) {
                return landed;
            }
        }
        return null;
    }

    /** One pass over one subject; returns whether any version advanced. */
    private boolean advance(SubjectImport subject, Map<String, SubjectImport> imports) {
        boolean progressed = false;
        while (subject.next < subject.versions.size()) {
            RemoteVersion candidate = subject.versions.get(subject.next);
            List<SchemaReference> rewritten = localReferences(candidate, imports);
            if (rewritten == null) {
                return progressed; // defer: a referenced import has not landed yet
            }

            List<StoredSchema> history = RegistrationSupport.history(store, subject.localSubject);
            StoredSchema existing = present(subject, history, candidate.schemaText(), rewritten);
            if (existing != null) {
                subject.localVersions.put(candidate.version(), existing.version());
                subject.alreadyPresent++;
                subject.next++;
                progressed = true;
                continue;
            }
            if (subject.cursor < history.size()) {
                subject.rejections.add("v" + candidate.version()
                        + ": remote history diverged from the local import; refusing to rewrite");
                subject.done = true;
                return progressed;
            }
            try {
                RegistrationSupport.enforceWriteGate(syncGate, store, subject.localSubject,
                        history, candidate.schemaText(), rewritten);
                StoredSchema registered = store.register(
                        subject.localSubject, candidate.schemaText(), rewritten);
                subject.localVersions.put(candidate.version(), registered.version());
                subject.imported++;
                subject.cursor++;
                subject.next++;
                progressed = true;
            } catch (IncompatibleRegistrationException e) {
                subject.rejections.add("v" + candidate.version() + ": incompatible with the"
                        + " local import under the effective mode: "
                        + String.join("; ", e.violations()));
                subject.done = true;
                return progressed;
            } catch (RegistryStoreException e) {
                subject.rejections.add("v" + candidate.version() + ": " + e.getMessage());
                subject.done = true;
                return progressed;
            }
        }
        subject.done = true;
        return progressed;
    }

    private static void requireRemoteName(String name) {
        if (name == null || !isRemoteName(name)) {
            throw new IllegalArgumentException(
                    "remote names use [a-z][a-z0-9-]* (max 64 chars); got '" + name + "'");
        }
    }

    /** One {@code a-z} then up to 63 of {@code a-z 0-9 -}. */
    static boolean isRemoteName(String name) {
        if (name.isEmpty() || name.length() > 64 || name.charAt(0) < 'a' || name.charAt(0) > 'z') {
            return false;
        }
        for (int i = 1; i < name.length(); i++) {
            char c = name.charAt(i);
            if (!((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-')) {
                return false;
            }
        }
        return true;
    }

    /**
     * The digits of a {@code v<digits><suffix>} file name, or null when the name is anything
     * else: no other characters, at least one digit, ASCII digits only.
     */
    static String versionDigits(String file, String suffix) {
        if (!file.startsWith("v") || !file.endsWith(suffix)) {
            return null;
        }
        String digits = file.substring(1, file.length() - suffix.length());
        if (digits.isEmpty()) {
            return null;
        }
        for (int i = 0; i < digits.length(); i++) {
            char c = digits.charAt(i);
            if (c < '0' || c > '9') {
                return null;
            }
        }
        return digits;
    }

    /**
     * {@link String#split(String)} (limit 0) on {@code '/'} without regex: an empty input is
     * one empty token, trailing empty tokens are dropped, leading and interior empty tokens
     * are kept.
     */
    static List<String> splitOnSlash(String path) {
        if (path.isEmpty()) {
            return List.of("");
        }
        List<String> parts = new ArrayList<>();
        int start = 0;
        int slash;
        while ((slash = path.indexOf('/', start)) >= 0) {
            parts.add(path.substring(start, slash));
            start = slash + 1;
        }
        parts.add(path.substring(start));
        int end = parts.size();
        while (end > 0 && parts.get(end - 1).isEmpty()) {
            end--;
        }
        return parts.subList(0, end);
    }
}
