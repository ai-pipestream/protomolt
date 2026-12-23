package ai.protomolt.proto.grpc.workspace;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.Fields;
import ai.protomolt.proto.actions.ProtoAction;
import ai.protomolt.proto.actions.Reply;
import ai.protomolt.proto.actions.Scopes;
import ai.protomolt.proto.grpc.invoke.ChannelFactory;
import ai.protomolt.proto.grpc.invoke.ReflectionException;
import ai.protomolt.proto.grpc.profile.ServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import com.google.protobuf.Message;

import com.google.protobuf.Descriptors.Descriptor;
import java.io.IOException;

/** Re-reflects a stored profile and advances its content-addressed schema identity. */
public final class ServiceRefreshAction implements ProtoAction {

    private final ServiceProfileRepository repository;
    private final ProfileStored stored;
    private final ChannelFactory channels;
    private final SchemaRegistryStore registry;
    private final ProfileCredentialResolver credentials;

    public ServiceRefreshAction(ServiceProfileRepository repository, SchemaRegistryStore registry,
                                ChannelFactory channels) {
        this(repository, registry, channels, null, null);
    }

    ServiceRefreshAction(ServiceProfileRepository repository, SchemaRegistryStore registry,
                         ChannelFactory channels, ProfileStored stored) {
        this(repository, registry, channels, stored, null);
    }

    ServiceRefreshAction(ServiceProfileRepository repository, SchemaRegistryStore registry,
                         ChannelFactory channels, ProfileStored stored,
                         ProfileCredentialResolver credentials) {
        this.repository = repository;
        this.registry = registry;
        this.channels = channels;
        this.stored = stored;
        this.credentials = credentials;
    }

    @Override
    public String name() {
        return "service-refresh";
    }

    @Override
    public String requiredScope() {
        return Scopes.SERVICE_INVOKE;
    }

    /** The reflected descriptor set, which the called endpoint chooses, is committed to main. */
    @Override
    public boolean writesRegistryMain() {
        return ServiceActionSupport.supportsDescriptorSets(registry);
    }

    @Override
    public String description() {
        return "Re-reflects a registered service endpoint, stores the descriptor as a "
                + "content-addressed registry artifact, and updates the profile fingerprint.";
    }

    @Override
    public Descriptor requestType() {
        return ServiceActionJson.request("ServiceRefreshRequest");
    }

    @Override
    public Descriptor responseType() {
        return ServiceActionJson.request("ServiceRefreshResponse");
    }

    @Override
    public Message execute(Message input, ActionContext context) throws ActionException {
        ServiceProfileRepository store = ServiceActionSupport.requireRepository(repository);
        // The catalog has already parsed and checked the request.
        String name = Fields.string(input, "name");
        ServiceProfile profile;
        try {
            profile = store.find(name).orElseThrow(() -> ServiceActionSupport.notFound(name));
        } catch (IOException e) {
            throw ServiceActionSupport.storage("read service profile '" + name + "'", e);
        }
        String endpoint = Fields.string(input, "endpoint");
        try {
            ServiceProfile refreshed = ServiceActionSupport.reflectAndStore(profile,
                    endpoint.isEmpty() ? null : endpoint,
                    deadline(input),
                    store, registry, channels, credentials);
            if (stored != null) {
                stored.stored(refreshed);
            }
            Reply result = Reply.of(responseType())
                    .set("ok", true)
                    .set("changed", !refreshed.getSchemaSource().getDescriptorFingerprint()
                            .equals(profile.getSchemaSource().getDescriptorFingerprint()))
                    .set("profile", refreshed);
            ServiceActionSupport.writeServices(result, "services", refreshed, store, registry);
            return result.build();
        } catch (ReflectionException e) {
            return Reply.of(responseType())
                    .set("ok", false).set("error", e.getMessage()).build();
        }
    }

    /** The reflection deadline; zero selects the action default, as the message says. */
    private static int deadline(Message input) {
        int asked = Fields.integer(input, "deadlineMs");
        return asked == 0 ? ServiceActionSupport.DEFAULT_DEADLINE_MS : asked;
    }
}
