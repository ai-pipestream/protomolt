package ai.protomolt.proto.grpc.workspace;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.CatalogContract;
import ai.protomolt.proto.actions.Fields;
import ai.protomolt.proto.actions.ProtoAction;
import ai.protomolt.proto.actions.Reply;
import ai.protomolt.proto.actions.Scopes;
import ai.protomolt.proto.grpc.invoke.ChannelFactory;
import ai.protomolt.proto.grpc.invoke.ReflectionException;
import ai.protomolt.proto.grpc.profile.ServiceProfileRepository;
import ai.protomolt.proto.grpc.profile.v1.ServiceProfile;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;

/** Registers a reflected gRPC service without returning its descriptor bytes to the caller. */
public final class ServiceRegisterAction implements ProtoAction {

    private final ServiceProfileRepository repository;
    private final ChannelFactory channels;
    private final SchemaRegistryStore registry;
    private final ProfileStored stored;
    private final ProfileCredentialResolver credentials;

    public ServiceRegisterAction(ServiceProfileRepository repository, SchemaRegistryStore registry,
                                 ChannelFactory channels) {
        this(repository, registry, channels, null, null);
    }

    ServiceRegisterAction(ServiceProfileRepository repository, SchemaRegistryStore registry,
                          ChannelFactory channels, ProfileStored stored) {
        this(repository, registry, channels, stored, null);
    }

    ServiceRegisterAction(ServiceProfileRepository repository, SchemaRegistryStore registry,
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
        return "service-register";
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
        return "Registers a stable gRPC service profile, reflects one named endpoint, stores the "
                + "descriptor set in the schema registry, and returns only profile and "
                + "schema summaries. Credential and key fields are opaque host references.";
    }

    @Override
    public Descriptor requestType() {
        return ServiceActionJson.request("ServiceRegisterRequest");
    }

    @Override
    public Descriptor responseType() {
        return ServiceActionJson.request("ServiceRegisterResponse");
    }

    @Override
    public Message execute(Message input, ActionContext context) throws ActionException {
        ServiceProfileRepository store = ServiceActionSupport.requireRepository(repository);
        // The catalog has already parsed and checked the request.
        ServiceProfile profile = CatalogContract.as(
                Fields.message(input, "profile"), ServiceProfile.getDefaultInstance(), name());
        String endpoint = Fields.string(input, "endpoint");
        try {
            ServiceProfile saved = ServiceActionSupport.reflectAndStore(profile,
                    endpoint.isEmpty() ? null : endpoint,
                    deadline(input),
                    store, registry, channels, credentials);
            if (stored != null) {
                stored.stored(saved);
            }
            Reply result = Reply.of(responseType()).set("ok", true).set("profile", saved);
            ServiceActionSupport.writeServices(result, "services", saved, store, registry);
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
