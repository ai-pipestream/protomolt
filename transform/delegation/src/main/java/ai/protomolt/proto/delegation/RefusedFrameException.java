package ai.protomolt.proto.delegation;

import io.grpc.Metadata;
import io.grpc.Status;

import java.util.Optional;

/**
 * Says which frame of a worker the coordinator refuses. The coordinator ends the stream then and
 * reads nothing behind that frame, so the worker has to know which of its tasks is to blame. The
 * trailers of the stream carry the id. It is empty when no frame is to blame.
 */
final class RefusedFrameException extends IllegalArgumentException {

    private static final long serialVersionUID = 1L;
    private static final Metadata.Key<String> FRAME_ID =
            Metadata.Key.of("protomolt-refused-frame-id", Metadata.ASCII_STRING_MARSHALLER);

    private final String frameId;

    RefusedFrameException(String frameId, String reason, IllegalArgumentException cause) {
        super(reason, cause);
        this.frameId = frameId;
    }

    Metadata trailers() {
        return trailers(frameId);
    }

    /** The trailers of a stream that ends because another stream or another coordinator came first. */
    static Metadata noFrameToBlame() {
        return trailers("");
    }

    private static Metadata trailers(String frameId) {
        Metadata trailers = new Metadata();
        trailers.put(FRAME_ID, frameId);
        return trailers;
    }

    /** Reads the id from the error of a stream. A coordinator that does not know of it sends none. */
    static Optional<String> frameId(Throwable error) {
        Metadata trailers = Status.trailersFromThrowable(error);
        return Optional.ofNullable(trailers == null ? null : trailers.get(FRAME_ID));
    }
}
