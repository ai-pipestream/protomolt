package ai.protomolt.proto.agenthost;

import com.fasterxml.jackson.databind.node.ObjectNode;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

/** Offers that pass the host's own check of the model's reply and that no coordinator takes. */
enum RefusedOffer {
    CHECK_NAMED_TWICE {
        @Override
        void spoil(ObjectNode spec) {
            spec.withArray("requiredChecks").addObject().put("name", DelegationDesk.CHECK);
        }
    },
    UNREADABLE_CONTRACT {
        @Override
        void spoil(ObjectNode spec) {
            spec.putObject("contract").put("typeName", "example.v1.Report")
                    .put("descriptorSet", Base64.getEncoder().encodeToString(
                            "no descriptors".getBytes(StandardCharsets.UTF_8)));
        }
    },
    OBJECTIVE_OF_SPACES {
        @Override
        void spoil(ObjectNode spec) {
            spec.put("objective", "   ");
        }
    };

    abstract void spoil(ObjectNode spec);

    AgentTurn.Command of(String task, String worker) {
        AgentTurn.Command offer = DelegationDesk.offer(task, worker);
        spoil((ObjectNode) offer.arguments().path("spec"));
        return offer;
    }
}
