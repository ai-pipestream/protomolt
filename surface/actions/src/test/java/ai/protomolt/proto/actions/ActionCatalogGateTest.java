package ai.protomolt.proto.actions;

import com.fasterxml.jackson.databind.node.JsonNodeFactory;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import com.google.protobuf.Struct;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A gate a host adds decides on every way into the catalog, and only ever narrows a scope. */
class ActionCatalogGateTest {

    private static final Caller ALICE = Caller.scoped("alice", Set.of(Scopes.SCHEMA_WRITE));
    private static final Caller BOB = Caller.scoped("bob", Set.of(Scopes.SCHEMA_WRITE));
    private static final ActionGate NOT_ALICE = (caller, action) ->
            caller.name().equals("alice") ? Optional.of("alice may not " + action.name())
                    : Optional.empty();

    private final AtomicInteger runs = new AtomicInteger();
    private final ActionCatalog catalog = ActionCatalog.defaults(ActionContext.create())
            .register(new WriteAction());

    @Test
    void everyDispatchPathAsksTheGateBeforeTheActionRuns() {
        catalog.addGate(NOT_ALICE);
        ObjectNode envelope = JsonNodeFactory.instance.objectNode();
        Struct request = Struct.getDefaultInstance();
        List<Object> emitted = new ArrayList<>();

        assertRefused(() -> catalog.execute("write", envelope, ALICE));
        assertRefused(() -> catalog.execute("write", request, ALICE));
        assertRefused(() -> catalog.executeStreaming("write", envelope, ALICE,
                (JsonStreamEmitter) emitted::add));
        assertRefused(() -> catalog.executeStreaming("write", request, ALICE,
                (StreamEmitter) emitted::add));

        assertThat(runs).hasValue(0);
        assertThat(emitted).isEmpty();
    }

    @Test
    void anAdmittedCallerAndTheOperatorStillRun() throws Exception {
        catalog.addGate((caller, action) -> caller.name().equals("bob")
                ? Optional.empty() : Optional.of("only bob"));

        catalog.execute("write", Struct.getDefaultInstance(), BOB);
        catalog.execute("write", Struct.getDefaultInstance(), Caller.operator());

        assertThat(runs).hasValue(2);
    }

    @Test
    void aForkMadeBeforeTheGateWasAddedAsksItToo() {
        ActionCatalog fork = catalog.fork();

        catalog.addGate(NOT_ALICE);

        assertRefused(() -> fork.execute("write", Struct.getDefaultInstance(), ALICE));
        assertThat(names(fork, ALICE)).doesNotContain("write");
        assertThat(runs).hasValue(0);
    }

    @Test
    void theListingHidesWhatTheGateRefuses() {
        catalog.addGate(NOT_ALICE);

        assertThat(names(catalog, ALICE)).doesNotContain("write");
        assertThat(names(catalog, BOB)).contains("write");
        assertThat(names(catalog, Caller.operator())).contains("write");
    }

    @Test
    void theGateCannotGrantAScopeTheCallerLacks() {
        AtomicInteger asked = new AtomicInteger();
        catalog.addGate((caller, action) -> {
            asked.incrementAndGet();
            return Optional.empty();
        });
        Caller reader = Caller.scoped("reader", Set.of(Scopes.SCHEMA_READ));

        assertThatThrownBy(() -> catalog.execute("write", Struct.getDefaultInstance(), reader))
                .isInstanceOf(ActionException.class)
                .hasMessageContaining(Scopes.SCHEMA_WRITE);
        assertThat(asked).hasValue(0);
    }

    @Test
    void onlyAnActionThatNamesRegistryMutationWritesMainByDefault() throws Exception {
        assertThat(catalog.get("write").writesRegistryMain()).isTrue();
        assertThat(catalog.get("list-types").writesRegistryMain()).isFalse();
    }

    private static void assertRefused(ThrowingCallable call) {
        assertThatThrownBy(call)
                .isInstanceOf(ActionException.class)
                .hasMessage("alice may not write")
                .satisfies(refused -> assertThat(((ActionException) refused).code())
                        .isEqualTo("permission-denied"));
    }

    private static List<String> names(ActionCatalog catalog, Caller caller) {
        return catalog.list(caller).findValuesAsText("name");
    }

    /** Struct as both messages accepts any envelope, so no contract gets in the way. */
    private final class WriteAction implements ProtoAction {
        @Override
        public String name() {
            return "write";
        }

        @Override
        public String description() {
            return "test write";
        }

        @Override
        public String requiredScope() {
            return Scopes.SCHEMA_WRITE;
        }

        @Override
        public Descriptor requestType() {
            return Struct.getDescriptor();
        }

        @Override
        public Descriptor responseType() {
            return Struct.getDescriptor();
        }

        @Override
        public Message execute(Message request, ActionContext context) {
            runs.incrementAndGet();
            return Struct.getDefaultInstance();
        }
    }
}
