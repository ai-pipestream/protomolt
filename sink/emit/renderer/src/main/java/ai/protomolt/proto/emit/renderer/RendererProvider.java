package ai.protomolt.proto.emit.renderer;

import ai.protomolt.proto.emit.v1.RendererCapability;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import com.google.protobuf.ByteString;
import java.io.IOException;
import java.io.OutputStream;
import java.util.Objects;

/** Trusted installed adapter. Discovery has no storage or publication side effects. */
public interface RendererProvider {
    RendererCapability capability();
    Descriptor optionsDescriptor();
    /** Inspect the actual descriptor and options; names alone never establish compatibility. */
    void check(Message input, Message options) throws RenderFailure;

    /**
     * Inspects the actual input descriptor, payload, and options while honoring cooperative
     * {@code cancellation}; names alone never establish compatibility.
     */
    default void check(Message input, Message options, Cancellation cancellation)
            throws RenderFailure {
        Objects.requireNonNull(cancellation, "cancellation").check();
        check(input, options);
    }

    /** Write exactly one artifact. Output is bounded; interruption cancels the operation. */
    void render(Message input, Message options, OutputStream output, Cancellation cancellation)
            throws IOException;

    /**
     * Validates {@code input} and {@code options} and writes the rendered artifact in a single
     * bounded operation.
     *
     * <p>The default implementation runs {@link #check(Message, Message, Cancellation)} before
     * {@link #render(Message, Message, OutputStream, Cancellation)}. Providers whose
     * {@link #render} enforces all compatibility, validation, and budget checks in one pass
     * override this method to delegate directly to {@link #render}.</p>
     */
    default void checkAndRender(
            Message input, Message options, OutputStream output, Cancellation cancellation)
            throws IOException {
        check(input, options, cancellation);
        cancellation.check();
        render(input, options, output, cancellation);
    }

    /**
     * Optional capability of an output stream that accepts a completed immutable artifact.
     * Supply it once, instead of writing chunks. The target enforces its own output limit.
     */
    interface ArtifactTarget {
        void acceptArtifact(ByteString artifact) throws IOException;
    }

    @FunctionalInterface
    interface Cancellation {
        boolean cancelled();
        default void check() throws RenderFailure {
            if (cancelled() || Thread.currentThread().isInterrupted())
                throw new RenderFailure(RenderFailure.Kind.CANCELLED, "Rendering cancelled");
        }
    }
}
