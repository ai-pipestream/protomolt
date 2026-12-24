package ai.protomolt.proto.schema.apicurio;

import ai.protomolt.proto.grpc.policy.OutboundChannelPolicy;
import ai.protomolt.proto.grpc.policy.OutboundChannelPolicyException;
import ai.protomolt.proto.grpc.policy.OutboundHttpClient;
import ai.protomolt.proto.registry.CompatibilityModes;
import ai.protomolt.proto.registry.ConcurrentRegistrationConflictException;
import ai.protomolt.proto.registry.FederationPeer;
import ai.protomolt.proto.registry.IncompatibleRegistrationException;
import ai.protomolt.proto.registry.InvalidSchemaException;
import ai.protomolt.proto.registry.RegistrationSupport;
import ai.protomolt.proto.registry.RegistryStoreException;
import com.microsoft.kiota.ApiException;
import io.apicurio.registry.rest.client.RegistryClient;
import io.apicurio.registry.rest.client.models.ArtifactReference;
import io.apicurio.registry.rest.client.models.ArtifactSearchResults;
import io.apicurio.registry.rest.client.models.CreateArtifact;
import io.apicurio.registry.rest.client.models.CreateArtifactResponse;
import io.apicurio.registry.rest.client.models.CreateVersion;
import io.apicurio.registry.rest.client.models.IfArtifactExists;
import io.apicurio.registry.rest.client.models.ProblemDetails;
import io.apicurio.registry.rest.client.models.Rule;
import io.apicurio.registry.rest.client.models.RuleType;
import io.apicurio.registry.rest.client.models.RuleViolationProblemDetails;
import io.apicurio.registry.rest.client.models.SearchedArtifact;
import io.apicurio.registry.rest.client.models.SearchedVersion;
import io.apicurio.registry.rest.client.models.VersionContent;
import io.apicurio.registry.rest.client.models.VersionMetaData;
import io.apicurio.registry.rest.client.models.VersionSearchResults;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;

/**
 * {@link FederationPeer} over Apicurio Registry 3.x (native v3 API), routing all HTTP traffic
 * through {@link PolicyKiotaRequestAdapter} and {@link OutboundChannelPolicy}.
 */
public final class ApicurioFederationPeer implements FederationPeer {

    private static final String PROTOBUF_ARTIFACT_TYPE = "PROTOBUF";
    private static final String PROTOBUF_CONTENT_TYPE = "application/x-protobuf";
    private static final String LATEST_VERSION_EXPRESSION = "branch=latest";
    private static final int PAGE_LIMIT = 100;

    /** The error name Apicurio gives a schema that breaks a configured rule. */
    private static final String RULE_VIOLATION = "RuleViolationException";

    private final RegistryClient client;
    private final String groupId;
    private final String target;

    private ApicurioFederationPeer(RegistryClient client, String groupId, String target) {
        this.client = Objects.requireNonNull(client, "client");
        this.groupId = Objects.requireNonNull(groupId, "groupId");
        this.target = Objects.requireNonNull(target, "target");
    }

    /** Returns a builder for {@link ApicurioFederationPeer}. */
    public static Builder builder() {
        return new Builder();
    }

    /** Artifact group served by this peer. */
    public String groupId() {
        return groupId;
    }

    @Override
    public String target() {
        return target;
    }

    @Override
    public List<String> subjects() {
        String operation = "listing artifacts in group '" + groupId + "'";
        List<String> artifactIds = new ArrayList<>();
        boolean counted = false;
        int offset = 0;
        try {
            while (true) {
                int pageOffset = offset;
                ArtifactSearchResults page = client.search().artifacts().get(cfg -> {
                    cfg.queryParameters.groupId = groupId;
                    cfg.queryParameters.artifactType = PROTOBUF_ARTIFACT_TYPE;
                    cfg.queryParameters.offset = pageOffset;
                    cfg.queryParameters.limit = PAGE_LIMIT;
                });
                List<SearchedArtifact> items = page == null ? null : page.getArtifacts();
                Integer count = page == null ? null : page.getCount();
                requireReadableList(operation, items, count, counted, offset);
                counted = count != null;
                for (SearchedArtifact item : items) {
                    if (item.getArtifactId() != null && !item.getArtifactId().isBlank()) {
                        artifactIds.add(item.getArtifactId());
                    }
                }
                offset += PAGE_LIMIT;
                if (count != null ? offset >= count : items.size() < PAGE_LIMIT) {
                    break;
                }
            }
        } catch (RegistryStoreException e) {
            throw e;
        } catch (Exception e) {
            throw classifyFailure(operation, e);
        }
        Collections.sort(artifactIds);
        return List.copyOf(artifactIds);
    }

    @Override
    public List<FederatedVersion> history(String subject) {
        RegistrationSupport.requireSubject(subject);
        List<SearchedVersion> rawVersions = listArtifactVersions(subject);
        if (rawVersions.isEmpty()) {
            return List.of();
        }
        List<IndexedVersion> indexed = new ArrayList<>(rawVersions.size());
        for (int i = 0; i < rawVersions.size(); i++) {
            indexed.add(new IndexedVersion(i, rawVersions.get(i)));
        }
        indexed.sort(Comparator
                .comparingLong((IndexedVersion iv) ->
                        iv.version().getGlobalId() == null ? Long.MAX_VALUE : iv.version().getGlobalId())
                .thenComparingInt(IndexedVersion::index));

        List<FederatedVersion> out = new ArrayList<>(indexed.size());
        for (IndexedVersion entry : indexed) {
            SearchedVersion sv = entry.version();
            if (sv.getArtifactType() != null
                    && !PROTOBUF_ARTIFACT_TYPE.equals(sv.getArtifactType())) {
                throw new InvalidSchemaException(
                        subject,
                        "artifact '" + groupId + "/" + subject + "' has type "
                                + sv.getArtifactType());
            }
            String verLabel = sv.getVersion();
            out.add(readSingleVersion(subject, verLabel));
        }
        return List.copyOf(out);
    }

    @Override
    public Optional<String> compatibilityMode(String subject) {
        RegistrationSupport.requireSubject(subject);
        Optional<String> artifactMode = readRuleMode(
                "artifact '" + subject + "'",
                () -> client.groups().byGroupId(groupId)
                        .artifacts().byArtifactId(subject)
                        .rules().byRuleType(RuleType.COMPATIBILITY.getValue())
                        .get());
        return artifactMode.isPresent()
                ? artifactMode
                : readRuleMode(
                        "global",
                        () -> client.admin().rules()
                                .byRuleType(RuleType.COMPATIBILITY.getValue())
                                .get());
    }

    @Override
    public RegisteredVersion registerTextVersion(
            String subject,
            String schemaText,
            List<FederatedReference> references) throws RegistryStoreException {
        RegistrationSupport.requireSubject(subject);
        Objects.requireNonNull(schemaText, "schemaText");
        Objects.requireNonNull(references, "references");

        VersionSnapshot before = readLatestSnapshot(subject);
        CreateArtifact createArtifact = buildCreateArtifact(subject, schemaText, references);

        CreateArtifactResponse response;
        try {
            response = client.groups().byGroupId(groupId).artifacts().post(
                    createArtifact,
                    cfg -> cfg.queryParameters.ifExists = IfArtifactExists.FIND_OR_CREATE_VERSION);
        } catch (Exception e) {
            OutboundChannelPolicyException policyEx = PolicyKiotaRequestAdapter.findPolicyCause(e);
            if (policyEx != null) {
                throw policyEx;
            }
            ApiException apiEx = findApiException(e);
            if (apiEx != null) {
                // The error name decides: the client maps every 400 and 409 of this route to
                // RuleViolationProblemDetails, whatever went wrong.
                int status = statusOf(apiEx);
                String name = errorNameOf(apiEx);
                if (RULE_VIOLATION.equals(name) || status == 409 && name.isEmpty()) {
                    throw new IncompatibleRegistrationException(
                            subject, List.of(rejectionMessage(apiEx)));
                }
                if (status == 409) {
                    throw new ConcurrentRegistrationConflictException(
                            rejectionMessage(apiEx), apiEx);
                }
                if (status == 422 || status == 400) {
                    throw new InvalidSchemaException(subject, rejectionMessage(apiEx), apiEx);
                }
            }
            throw classifyFailure("registering artifact '" + groupId + "/" + subject + "'", e);
        }

        VersionMetaData meta = response == null ? null : response.getVersion();
        if (meta == null || meta.getVersion() == null) {
            throw new RegistryStoreException(
                    "Apicurio returned no version metadata for " + groupId + "/" + subject);
        }
        boolean created = isNewlyCreated(before, meta);
        return new RegisteredVersion(meta.getVersion(), created);
    }

    private record IndexedVersion(int index, SearchedVersion version) {
    }

    private record VersionSnapshot(String version, Long globalId) {
    }

    /**
     * Every version of an artifact, or none when Apicurio answers 404 for the first page: there is
     * no artifact.
     */
    private List<SearchedVersion> listArtifactVersions(String artifactId) {
        String operation = "listing versions of artifact '" + groupId + "/" + artifactId + "'";
        List<SearchedVersion> all = new ArrayList<>();
        boolean counted = false;
        int offset = 0;
        try {
            while (true) {
                int pageOffset = offset;
                VersionSearchResults page = client.groups().byGroupId(groupId)
                        .artifacts().byArtifactId(artifactId)
                        .versions().get(cfg -> {
                            cfg.queryParameters.offset = pageOffset;
                            cfg.queryParameters.limit = PAGE_LIMIT;
                        });
                List<SearchedVersion> items = page == null ? null : page.getVersions();
                Integer count = page == null ? null : page.getCount();
                requireReadableList(operation, items, count, counted, offset);
                counted = count != null;
                all.addAll(items);
                offset += PAGE_LIMIT;
                if (count != null ? offset >= count : items.size() < PAGE_LIMIT) {
                    break;
                }
            }
            return all;
        } catch (RegistryStoreException e) {
            throw e;
        } catch (Exception e) {
            if (offset == 0 && isNotFound(e)) {
                return List.of();
            }
            throw classifyFailure(operation, e);
        }
    }

    /**
     * Refuses a page of a listing that does not say what it lists. A page without a list fails the
     * read, and so does an empty page unless its count says that nothing is missing. Read as "no
     * entries", such an answer would let a mirror register over versions it never compared. A later
     * page may be empty without a count: a listing without counts ends that way. If the page before
     * was {@code counted}, a page without a count is broken. The client also reads a count that is
     * not a number, or too large, as none.
     */
    private void requireReadableList(
            String operation, List<?> items, Integer count, boolean counted, int offset) {
        boolean readableCount = count == null ? !counted : count >= 0;
        boolean nothingMissing = count == null ? offset > 0 : offset >= count;
        if (items == null || !readableCount || items.isEmpty() && !nothingMissing) {
            throw new RegistryStoreException(
                    "Apicurio registry " + target + " gave an answer without a readable list while "
                            + operation + " (count " + count + ", offset " + offset + ")");
        }
    }

    private FederatedVersion readSingleVersion(String artifactId, String versionLabel) {
        try {
            InputStream stream = client.groups().byGroupId(groupId)
                    .artifacts().byArtifactId(artifactId)
                    .versions().byVersionExpression(versionLabel)
                    .content().get();
            if (stream == null) {
                throw new RegistryStoreException(
                        "Empty content stream for " + groupId + "/" + artifactId
                                + "@" + versionLabel);
            }
            String text;
            try (stream) {
                text = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
            }
            List<ArtifactReference> rawRefs = client.groups().byGroupId(groupId)
                    .artifacts().byArtifactId(artifactId)
                    .versions().byVersionExpression(versionLabel)
                    .references().get();
            List<FederatedReference> refs = new ArrayList<>();
            if (rawRefs != null) {
                for (ArtifactReference ref : rawRefs) {
                    requireSameGroup(artifactId, versionLabel, ref);
                    refs.add(new FederatedReference(
                            ref.getName(),
                            ref.getArtifactId(),
                            ref.getVersion()));
                }
            }
            return new FederatedVersion(artifactId, versionLabel, text, refs, null);
        } catch (RegistryStoreException e) {
            throw e;
        } catch (Exception e) {
            throw classifyFailure(
                    "reading content of '" + groupId + "/" + artifactId
                            + "@" + versionLabel + "'", e);
        }
    }

    private VersionSnapshot readLatestSnapshot(String artifactId) {
        try {
            VersionMetaData meta = client.groups().byGroupId(groupId)
                    .artifacts().byArtifactId(artifactId)
                    .versions().byVersionExpression(LATEST_VERSION_EXPRESSION)
                    .get();
            return meta == null ? null : new VersionSnapshot(meta.getVersion(), meta.getGlobalId());
        } catch (Exception e) {
            if (isNotFound(e)) {
                return null;
            }
            throw classifyFailure(
                    "reading latest version of '" + groupId + "/" + artifactId + "'", e);
        }
    }

    private CreateArtifact buildCreateArtifact(
            String artifactId,
            String schemaText,
            List<FederatedReference> references) {
        CreateArtifact createArtifact = new CreateArtifact();
        createArtifact.setArtifactId(artifactId);
        createArtifact.setArtifactType(PROTOBUF_ARTIFACT_TYPE);

        VersionContent content = new VersionContent();
        content.setContent(schemaText);
        content.setContentType(PROTOBUF_CONTENT_TYPE);
        if (!references.isEmpty()) {
            List<ArtifactReference> apiRefs = new ArrayList<>(references.size());
            for (FederatedReference ref : references) {
                ArtifactReference ar = new ArtifactReference();
                ar.setName(ref.name());
                ar.setGroupId(groupId);
                ar.setArtifactId(ref.subject());
                ar.setVersion(ref.versionLabel());
                apiRefs.add(ar);
            }
            content.setReferences(apiRefs);
        }
        CreateVersion firstVersion = new CreateVersion();
        firstVersion.setContent(content);
        createArtifact.setFirstVersion(firstVersion);
        return createArtifact;
    }

    private static boolean isNewlyCreated(VersionSnapshot before, VersionMetaData result) {
        if (before == null) {
            return true;
        }
        if (result.getGlobalId() != null && before.globalId() != null) {
            return result.getGlobalId() > before.globalId();
        }
        return !Objects.equals(before.version(), result.getVersion());
    }

    /** The mode of one compatibility rule, or empty when Apicurio answers 404: there is no rule. */
    private Optional<String> readRuleMode(String scope, Supplier<Rule> read) {
        Rule rule;
        try {
            rule = read.get();
        } catch (Exception e) {
            if (isNotFound(e)) {
                return Optional.empty();
            }
            throw classifyFailure("reading the " + scope + " compatibility rule", e);
        }
        return Optional.of(parseRuleMode(rule, scope));
    }

    /**
     * The mode a present compatibility rule names. A rule whose config names no mode, or that is
     * answered with an empty body, fails the read instead of reading as "no rule", which would let
     * the default mode apply.
     */
    private String parseRuleMode(Rule rule, String scope) {
        if (rule == null) {
            throw new RegistryStoreException(
                    "Apicurio registry " + target() + " answered the read of its " + scope
                            + " compatibility rule with an empty body");
        }
        String config = rule.getConfig();
        String candidate = config == null ? "" : config.trim().toUpperCase(Locale.ROOT);
        if (!CompatibilityModes.isValid(candidate)) {
            throw new RegistryStoreException(
                    "Apicurio registry " + target() + " has a " + scope
                            + " compatibility rule whose config '" + config
                            + "' names no compatibility mode");
        }
        return candidate;
    }

    /**
     * A federated reference names a subject, not a group, and is written back into this peer's
     * group; a reference into another group would resolve against the wrong artifact, so it is
     * refused. Apicurio reports the default group as null or {@code default}.
     */
    private void requireSameGroup(String artifactId, String versionLabel, ArtifactReference ref) {
        String refGroup = normalizeGroup(ref.getGroupId());
        if (!refGroup.equals(normalizeGroup(groupId))) {
            throw new InvalidSchemaException(
                    artifactId,
                    "version " + versionLabel + " references '" + ref.getName() + "' in group '"
                            + refGroup + "', outside the federated group '" + groupId
                            + "'; cross-group references are not federated");
        }
    }

    private static String normalizeGroup(String group) {
        return group == null || group.isBlank() ? "default" : group;
    }

    private static boolean isNotFound(Throwable error) {
        ApiException api = findApiException(error);
        return api != null && statusOf(api) == 404;
    }

    private RuntimeException classifyFailure(String operation, Exception error) {
        OutboundChannelPolicyException policyEx = PolicyKiotaRequestAdapter.findPolicyCause(error);
        if (policyEx != null) {
            return policyEx;
        }
        return new RegistryStoreException(
                "Apicurio failure on " + target + " while " + operation, error);
    }

    private static ApiException findApiException(Throwable t) {
        for (Throwable cur = t; cur != null; cur = cur.getCause()) {
            if (cur instanceof ApiException api) {
                return api;
            }
        }
        return null;
    }

    private static int statusOf(ApiException e) {
        Integer status = null;
        if (e instanceof RuleViolationProblemDetails problem) {
            status = problem.getStatus();
        } else if (e instanceof ProblemDetails problem) {
            status = problem.getStatus();
        }
        return status != null && status != 0 ? status : e.getResponseStatusCode();
    }

    /** The exception name Apicurio reports in its problem document, or empty without one. */
    private static String errorNameOf(ApiException e) {
        String name = null;
        if (e instanceof RuleViolationProblemDetails problem) {
            name = problem.getName();
        } else if (e instanceof ProblemDetails problem) {
            name = problem.getName();
        }
        return name == null ? "" : name.trim();
    }

    private static String rejectionMessage(ApiException e) {
        String title = null;
        String detail = null;
        if (e instanceof RuleViolationProblemDetails problem) {
            title = problem.getTitle();
            detail = problem.getDetail();
        } else if (e instanceof ProblemDetails problem) {
            title = problem.getTitle();
            detail = problem.getDetail();
        }
        StringBuilder msg = new StringBuilder("HTTP ").append(statusOf(e));
        if (title != null && !title.isBlank()) {
            msg.append(": ").append(title);
        }
        if (detail != null && !detail.isBlank()) {
            msg.append(" - ").append(detail);
        }
        return msg.toString();
    }

    /** Builder for {@link ApicurioFederationPeer}. */
    public static final class Builder {
        private String registryUrl;
        private String groupId = "default";
        private RegistryClient registryClient;
        private OutboundChannelPolicy outboundPolicy = OutboundChannelPolicy.defaults();
        private OutboundHttpClient outboundHttpClient;

        private Builder() {
        }

        /** Sets the base Apicurio Registry URL ({@code /apis/registry/v3} is appended if absent). */
        public Builder registryUrl(String registryUrl) {
            this.registryUrl = registryUrl;
            return this;
        }

        /** Sets the Apicurio artifact group ID (defaults to {@code "default"}). */
        public Builder groupId(String groupId) {
            this.groupId = groupId;
            return this;
        }

        /** Sets the shared outbound policy enforced on all HTTP requests. */
        public Builder outboundPolicy(OutboundChannelPolicy outboundPolicy) {
            this.outboundPolicy = Objects.requireNonNull(outboundPolicy, "outboundPolicy");
            return this;
        }

        Builder outboundHttpClient(OutboundHttpClient outboundHttpClient) {
            this.outboundHttpClient = Objects.requireNonNull(
                    outboundHttpClient, "outboundHttpClient");
            return this;
        }

        /** Supplies a pre-built {@link RegistryClient}. */
        public Builder registryClient(RegistryClient registryClient) {
            this.registryClient = registryClient;
            return this;
        }

        /** Builds the policy-guarded {@link ApicurioFederationPeer}. */
        public ApicurioFederationPeer build() {
            if (groupId == null || groupId.isBlank()) {
                throw new IllegalArgumentException("groupId is required");
            }
            RegistryClient client = registryClient;
            String labelUrl;
            if (client == null) {
                if (registryUrl == null || registryUrl.isBlank()) {
                    throw new IllegalArgumentException("registryUrl is required");
                }
                OutboundHttpClient http = outboundHttpClient != null
                        ? outboundHttpClient
                        : new OutboundHttpClient(outboundPolicy);
                client = PolicyKiotaRequestAdapter.createClient(registryUrl, http);
                labelUrl = OutboundHttpClient.sanitizeUriText(registryUrl);
            } else {
                labelUrl = registryUrl == null || registryUrl.isBlank()
                        ? "client"
                        : OutboundHttpClient.sanitizeUriText(registryUrl);
            }
            return new ApicurioFederationPeer(
                    client, groupId, "apicurio:" + labelUrl + " group=" + groupId);
        }
    }
}
