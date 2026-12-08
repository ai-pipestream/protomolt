package ai.protomolt.proto.agenthost;

import ai.protomolt.proto.delegation.contract.DelegationValidation;
import ai.protomolt.proto.delegation.contract.RoutingPolicies;
import ai.protomolt.proto.delegation.v1.ModelProfile;
import ai.protomolt.proto.delegation.v1.ModelProfileCatalog;
import ai.protomolt.proto.delegation.v1.RoutingPolicy;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.util.JsonFormat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Validated {@link ModelProfile} declarations and compiled host bid {@link RoutingPolicy}
 * configured on one {@link AgentHost}.
 */
public final class HostRoutingConfig {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final HostRoutingConfig NONE =
            new HostRoutingConfig(List.of(), RoutingPolicy.getDefaultInstance());

    private final Map<String, ModelProfile> profilesById;
    private final RoutingPolicies.CompiledPolicy compiledPolicy;

    /**
     * Validates {@code profiles} and precompiles {@code bidPolicy} against the typed routing
     * CEL environment.
     */
    public HostRoutingConfig(List<ModelProfile> profiles, RoutingPolicy bidPolicy) {
        Objects.requireNonNull(profiles, "profiles");
        Objects.requireNonNull(bidPolicy, "bidPolicy");
        Map<String, ModelProfile> map = new LinkedHashMap<>();
        for (ModelProfile profile : profiles) {
            DelegationValidation.validate(profile);
            if (map.putIfAbsent(profile.getProfileId(), profile) != null) {
                throw new IllegalArgumentException(
                        "duplicate host model profile id: " + profile.getProfileId());
            }
        }
        this.profilesById = Map.copyOf(map);
        this.compiledPolicy = RoutingPolicies.compile(bidPolicy);
    }

    /** Empty host routing configuration preserving single-model legacy worker behavior. */
    public static HostRoutingConfig none() {
        return NONE;
    }

    /**
     * Loads optional proto3-JSON {@link ModelProfileCatalog} (or single {@link ModelProfile})
     * and {@link RoutingPolicy} files.
     */
    public static HostRoutingConfig fromFiles(Path profilesPath, Path policyPath) {
        if (profilesPath == null && policyPath == null) {
            return NONE;
        }
        List<ModelProfile> profiles = profilesPath == null
                ? List.of()
                : readProfiles(profilesPath);
        RoutingPolicy policy = policyPath == null
                ? RoutingPolicy.getDefaultInstance()
                : readPolicy(policyPath);
        return new HostRoutingConfig(profiles, policy);
    }

    public List<ModelProfile> profiles() {
        return List.copyOf(profilesById.values());
    }

    public Map<String, ModelProfile> profilesById() {
        return profilesById;
    }

    public RoutingPolicy bidPolicy() {
        return compiledPolicy.source();
    }

    public RoutingPolicies.CompiledPolicy compiledBidPolicy() {
        return compiledPolicy;
    }

    public boolean hasProfiles() {
        return !profilesById.isEmpty();
    }

    private static List<ModelProfile> readProfiles(Path path) {
        try {
            String json = Files.readString(path);
            JsonNode tree = MAPPER.readTree(json);
            if (tree != null && tree.isObject() && tree.has("profiles")) {
                ModelProfileCatalog.Builder catalog = ModelProfileCatalog.newBuilder();
                JsonFormat.parser().merge(json, catalog);
                DelegationValidation.validate(catalog.build());
                return catalog.getProfilesList();
            }
            ModelProfile.Builder single = ModelProfile.newBuilder();
            JsonFormat.parser().merge(json, single);
            ModelProfile built = single.build();
            DelegationValidation.validate(built);
            return List.of(built);
        } catch (IOException e) {
            throw new IllegalArgumentException("could not read model profiles file: " + path, e);
        }
    }

    private static RoutingPolicy readPolicy(Path path) {
        try {
            String json = Files.readString(path);
            RoutingPolicy.Builder builder = RoutingPolicy.newBuilder();
            JsonFormat.parser().merge(json, builder);
            return builder.build();
        } catch (IOException e) {
            throw new IllegalArgumentException("could not read routing policy file: " + path, e);
        }
    }
}
