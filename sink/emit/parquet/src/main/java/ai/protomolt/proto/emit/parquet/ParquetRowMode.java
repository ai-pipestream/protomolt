package ai.protomolt.proto.emit.parquet;

import ai.protomolt.proto.emit.renderer.RenderFailure;
import ai.protomolt.proto.emit.renderer.RendererProvider.Cancellation;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import java.util.Set;

/**
 * How a {@link ParquetRendererProvider} turns one input message into Parquet rows: the input
 * itself as one row, one projected row, or one projected row per element of a declared repeated
 * field. Each mode refuses its own failures; the provider runs the checks common to all modes.
 */
sealed interface ParquetRowMode permits SingleDocumentRows, ProjectedRows, RepeatedProjectedRows {

    /**
     * Refuses an input whose type does not match the source this mode declares.
     *
     * @param providerId provider ID named in the refusal
     * @param inputDescriptor descriptor of the supplied input
     * @throws RenderFailure {@code UNSUPPORTED} when the input type is not the declared source
     */
    void verifySource(String providerId, Descriptor inputDescriptor) throws RenderFailure;

    /**
     * Returns the descriptor of every emitted row.
     *
     * @param inputDescriptor descriptor of the supplied input
     * @return the row descriptor
     */
    Descriptor rowDescriptor(Descriptor inputDescriptor);

    /**
     * Returns the cumulative uncompressed row-payload ceiling in bytes for a render with
     * {@code effectiveMaxOutputBytes} and capability {@code maxInputBytes}. The
     * input allowance accounts for fields projected before column selection.
     * A narrow artifact can fit exactly even when its intermediate rows are wide.
     *
     * @param effectiveMaxOutputBytes effective compressed Parquet output byte ceiling
     * @param maxInputBytes provider maximum serialized input byte ceiling
     * @return maximum cumulative uncompressed serialized row bytes permitted across all rows
     */
    default long maxUncompressedRowBytes(long effectiveMaxOutputBytes, int maxInputBytes) {
        return Math.max(effectiveMaxOutputBytes * 8L, (long) maxInputBytes * 4L);
    }

    /**
     * Builds and checks the rows, one at a time as an iterator over the returned iterable is pulled,
     * so a caller enforcing a write budget stops at the first row exceeding the budget. The input has
     * already passed its unknown-field and rule checks. Pulling a row whose projection, enum or
     * rule checks fail throws {@link UncheckedRenderFailure} wrapping the refusal, because
     * {@link java.util.Iterator} cannot throw it checked.
     *
     * @param input the source message
     * @param selectedColumns columns selected by the options, empty for all columns
     * @param cancellation cooperative cancellation checked between rows
     * @return the rows to write, in order; each iterator is single-pass and a fresh
     *         iterator re-projects from the first row
     * @throws RenderFailure when a check that runs before the first row fails
     */
    Iterable<Message> rows(Message input, Set<String> selectedColumns, Cancellation cancellation)
            throws RenderFailure;

    /** Carries a row's {@link RenderFailure} out of an iterator pull. */
    final class UncheckedRenderFailure extends RuntimeException {
        private static final long serialVersionUID = 1L;

        UncheckedRenderFailure(RenderFailure failure) {
            super(failure.getMessage(), failure);
        }

        /** The wrapped refusal. */
        RenderFailure failure() {
            return (RenderFailure) getCause();
        }
    }
}
