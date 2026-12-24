package ai.protomolt.proto.actions;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import com.google.protobuf.Struct;
import com.google.protobuf.Value;
import com.google.protobuf.util.JsonFormat;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowableOfType;

/** Pins the catalog's authorization behavior: scoped refusal before dispatch, filtered listing. */
class ActionCatalogScopeTest {

    private static final Caller READER = Caller.scoped("reader", Set.of(Scopes.SCHEMA_READ));
    private static final Caller INVOKER =
            Caller.scoped("invoker", Set.of(Scopes.SERVICE_INVOKE));

    private final ActionCatalog catalog = ActionCatalog.defaults(TestFixtures.personContext());

    /** The four ways into the catalog. */
    private interface Call {
        List<Call> ALL = List.of(
                (catalog, name, caller) -> catalog.execute(name, JsonNodeFactory.instance.objectNode(), caller),
                (catalog, name, caller) -> catalog.execute(name, Struct.getDefaultInstance(), caller),
                (catalog, name, caller) -> catalog.executeStreaming(
                        name, JsonNodeFactory.instance.objectNode(), caller, reply -> { }),
                (catalog, name, caller) -> catalog.executeStreaming(
                        name, Struct.getDefaultInstance(), caller, reply -> { }));

        void as(ActionCatalog catalog, String name, Caller caller) throws ActionException;
    }

    private static ProtoAction stub(String name, String scope, AtomicBoolean ran) {
        return stub(name, scope, ran, new AtomicInteger());
    }

    private static ProtoAction stub(String name, String scope, AtomicBoolean ran, AtomicInteger typesAsked) {
        return new ProtoAction() {
            @Override
            public String name() {
                return name;
            }

            @Override
            public String description() {
                return "test stub";
            }

            @Override
            public String requiredScope() {
                return scope;
            }

            @Override
            public Descriptor requestType() {
                // Struct accepts any JSON object, so a fixture is not constrained by a
                // contract it is not testing.
                return Struct.getDescriptor();
            }

            @Override
            public Descriptor responseType() {
                // Struct accepts any JSON object, so a fixture is not constrained by a
                // contract it is not testing.
                return Struct.getDescriptor();
            }

            @Override
            public JsonFormat.TypeRegistry typeRegistry(ObjectNode input) {
                typesAsked.incrementAndGet();
                return typeRegistry();
            }

            @Override
            public Message execute(Message input, ActionContext context) {
                ran.set(true);
                return Struct.newBuilder().putFields("ok",
                        Value.newBuilder().setBoolValue(true).build()).build();
            }
        };
    }

    @Test
    void aMissingScopeRefusesByNameBeforeTheActionRuns() {
        AtomicBoolean ran = new AtomicBoolean();
        catalog.register(stub("guarded", Scopes.SCHEMA_WRITE, ran));

        ActionException denied = catchThrowableOfType(ActionException.class, () ->
                catalog.execute("guarded", JsonNodeFactory.instance.objectNode(), READER));

        assertThat(denied.code()).isEqualTo("permission-denied");
        assertThat(denied.getMessage())
                .contains("reader").contains(Scopes.SCHEMA_WRITE).contains("guarded");
        assertThat(ran).isFalse();
        assertThat(denied.details().orElseThrow().path("requiredScope").asText())
                .isEqualTo(Scopes.SCHEMA_WRITE);
    }

    @Test
    void aHeldScopeDispatches() throws Exception {
        AtomicBoolean ran = new AtomicBoolean();
        catalog.register(stub("guarded", Scopes.SCHEMA_WRITE, ran));
        Caller writer = Caller.scoped("writer", Set.of(Scopes.SCHEMA_WRITE));

        ObjectNode result =
                catalog.execute("guarded", JsonNodeFactory.instance.objectNode(), writer);

        assertThat(result.path("ok").asBoolean()).isTrue();
        assertThat(ran).isTrue();
    }

    @Test
    void theRefusalPrecedesEnvelopeValidation() {
        ActionException denied = catchThrowableOfType(ActionException.class, () ->
                catalog.execute("compile", (ObjectNode) null, INVOKER));
        assertThat(denied.code()).isEqualTo("permission-denied");

        ActionException dispatched = catchThrowableOfType(ActionException.class, () ->
                catalog.execute("compile", (ObjectNode) null, READER));
        assertThat(dispatched.code()).isEqualTo("invalid-input");
    }

    @Test
    void anActionWithoutADeclaredScopeRefusesEveryScopedCaller() {
        AtomicBoolean ran = new AtomicBoolean();
        catalog.register(stub("undeclared", "", ran));
        Caller everything = Caller.scoped("everything", Scopes.VOCABULARY);

        ActionException denied = catchThrowableOfType(ActionException.class, () ->
                catalog.execute("undeclared", JsonNodeFactory.instance.objectNode(), everything));

        assertThat(denied.code()).isEqualTo("permission-denied");
        assertThat(denied.getMessage()).contains("declares no required scope");
        assertThat(ran).isFalse();
    }

    @Test
    void theOperatorPathIsUnchanged() throws Exception {
        AtomicBoolean ran = new AtomicBoolean();
        catalog.register(stub("undeclared", "", ran));

        catalog.execute("undeclared", JsonNodeFactory.instance.objectNode());

        assertThat(ran).isTrue();
    }

    @Test
    void listingFiltersToTheCallersScopesAndHidesUndeclaredActions() {
        catalog.register(stub("undeclared", "", new AtomicBoolean()));
        Caller everything = Caller.scoped("everything", Scopes.VOCABULARY);

        assertThat(catalog.list(READER)).hasSize(17);
        assertThat(catalog.list(INVOKER)).isEmpty();
        assertThat(catalog.list(everything)).hasSize(17);
        assertThat(catalog.list()).hasSize(18);
        assertThat(catalog.list(Caller.operator())).hasSize(18);
    }

    @Test
    void aBudgetedCallerExhaustsItsRateAndItsPayloadCapByName() throws Exception {
        AtomicBoolean ran = new AtomicBoolean();
        catalog.register(stub("metered", Scopes.SCHEMA_WRITE, ran));
        Caller budgeted = Caller.scoped("meterme", Set.of(Scopes.SCHEMA_WRITE),
                Map.of(Scopes.SCHEMA_WRITE, new Caller.Budget(2, 0)));

        catalog.execute("metered", JsonNodeFactory.instance.objectNode(), budgeted);
        catalog.execute("metered", JsonNodeFactory.instance.objectNode(), budgeted);
        ActionException exhausted = catchThrowableOfType(ActionException.class, () ->
                catalog.execute("metered", JsonNodeFactory.instance.objectNode(), budgeted));
        assertThat(exhausted.code()).isEqualTo("resource-exhausted");
        assertThat(exhausted.getMessage())
                .contains("meterme").contains("2-per-minute").contains(Scopes.SCHEMA_WRITE);

        ObjectNode oversize = JsonNodeFactory.instance.objectNode()
                .put("padding", "x".repeat(200));
        Caller capped = Caller.scoped("freshly", Set.of(Scopes.SCHEMA_WRITE),
                Map.of(Scopes.SCHEMA_WRITE, new Caller.Budget(0, 64)));
        ran.set(false);
        ActionException tooBig = catchThrowableOfType(ActionException.class, () ->
                catalog.execute("metered", oversize, capped));
        // Not the code of a used-up rate: this request never passes, however long its caller waits.
        assertThat(tooBig.code()).isEqualTo("request-too-large");
        assertThat(tooBig.getMessage()).contains("freshly").contains("64-byte");
        assertThat(tooBig.details().orElseThrow().path("maxPayloadBytes").asLong()).isEqualTo(64);
        assertThat(ran).isFalse();
        // The cap holds on the way that streams its replies too.
        assertThat(catchThrowableOfType(ActionException.class, () ->
                catalog.executeStreaming("metered", oversize, capped, reply -> { })).code())
                .isEqualTo("request-too-large");
        assertThat(ran).isFalse();
    }

    @Test
    void everyCallSpendsTheRateOnceAndIsRefusedBeforeItsTypesAreAskedFor() throws Exception {
        AtomicInteger typesAsked = new AtomicInteger();
        catalog.register(stub("metered", Scopes.SCHEMA_WRITE, new AtomicBoolean(), typesAsked));
        for (int way = 0; way < Call.ALL.size(); way++) {
            Call call = Call.ALL.get(way);
            Caller budgeted = Caller.scoped("way-" + way, Set.of(Scopes.SCHEMA_WRITE),
                    Map.of(Scopes.SCHEMA_WRITE, new Caller.Budget(3, 1_000)));
            for (int i = 0; i < 3; i++) {
                call.as(catalog, "metered", budgeted);
            }
            typesAsked.set(0);
            assertThat(catchThrowableOfType(ActionException.class, () ->
                    call.as(catalog, "metered", budgeted)).code()).isEqualTo("resource-exhausted");
            assertThat(typesAsked).hasValue(0);
        }
    }

    @Test
    void aTypedRequestOverTheCapSpendsNothing() throws Exception {
        catalog.register(stub("metered", Scopes.SCHEMA_WRITE, new AtomicBoolean()));
        Caller capped = Caller.scoped("capped", Set.of(Scopes.SCHEMA_WRITE),
                Map.of(Scopes.SCHEMA_WRITE, new Caller.Budget(1, 64)));
        Struct oversize = Struct.newBuilder().putFields("padding",
                Value.newBuilder().setStringValue("x".repeat(200)).build()).build();

        assertThat(catchThrowableOfType(ActionException.class, () ->
                catalog.execute("metered", oversize, capped)).code()).isEqualTo("request-too-large");
        assertThat(catchThrowableOfType(ActionException.class, () ->
                catalog.executeStreaming("metered", oversize, capped, reply -> { })).code())
                .isEqualTo("request-too-large");
        catalog.execute("metered", Struct.getDefaultInstance(), capped);
        // Used up now, and the cap still answers first.
        assertThat(catchThrowableOfType(ActionException.class, () ->
                catalog.execute("metered", oversize, capped)).code()).isEqualTo("request-too-large");
    }

    @Test
    void streamingDispatchRefusesTheSameWay() {
        List<ObjectNode> emitted = new ArrayList<>();
        ActionException denied = catchThrowableOfType(ActionException.class, () ->
                catalog.executeStreaming("list-types",
                        JsonNodeFactory.instance.objectNode(), INVOKER, emitted::add));
        assertThat(denied.code()).isEqualTo("permission-denied");
        assertThat(emitted).isEmpty();
    }
}
