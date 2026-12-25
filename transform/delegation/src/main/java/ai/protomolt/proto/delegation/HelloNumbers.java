package ai.protomolt.proto.delegation;

import ai.protomolt.proto.delegation.v1.HelloRefusal;
import io.grpc.Metadata;
import io.grpc.Status;
import io.grpc.protobuf.ProtoUtils;

import java.util.Optional;

/** Carries a {@link HelloRefusal} in the trailers of a stream. An older coordinator sends none. */
final class HelloNumbers {

    private static final Metadata.Key<HelloRefusal> REFUSAL =
            ProtoUtils.keyForProto(HelloRefusal.getDefaultInstance());

    private HelloNumbers() {
    }

    /**
     * What a worker is told about a hello whose number is wrong. While another stream holds its id,
     * that is not the right number: two programs that both run would push each other out for ever.
     */
    static HelloRefusal refusal(long expected, boolean connected) {
        return HelloRefusal.newBuilder().setExpectedSeq(connected ? 0 : expected)
                .setWorkerConnected(connected).build();
    }

    static Metadata trailers(HelloRefusal refusal) {
        Metadata trailers = new Metadata();
        trailers.put(REFUSAL, refusal);
        return trailers;
    }

    /** Reads the refusal from the error of a stream. One that cannot be read says nothing. */
    static Optional<HelloRefusal> refusal(Throwable error) {
        Metadata trailers = Status.trailersFromThrowable(error);
        try {
            return Optional.ofNullable(trailers == null ? null : trailers.get(REFUSAL));
        } catch (RuntimeException unreadable) {
            return Optional.empty();
        }
    }
}
