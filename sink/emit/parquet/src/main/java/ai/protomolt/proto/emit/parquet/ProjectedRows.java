package ai.protomolt.proto.emit.parquet;

import static ai.protomolt.proto.emit.parquet.ParquetInputChecks.requireNoUnknownWireFields;
import static ai.protomolt.proto.emit.parquet.ParquetInputChecks.requireRecognizedEnumsInSelectedColumns;
import static ai.protomolt.proto.emit.parquet.ParquetInputChecks.validateMessageRules;
import static ai.protomolt.proto.emit.parquet.ParquetInputChecks.verifyFieldsCompatible;

import ai.protomolt.proto.emit.renderer.RenderFailure;
import ai.protomolt.proto.emit.renderer.RendererProvider.Cancellation;
import ai.protomolt.proto.projection.MessageProjection;
import ai.protomolt.proto.projection.ProjectionException;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;

/**
 * Projects the input, which must be the declared source type, through a compiled {@link
 * MessageProjection} into one Parquet row.
 */
final class ProjectedRows implements ParquetRowMode {

    private final Descriptor declaredSource;
    private final MessageProjection projection;

    ProjectedRows(Descriptor declaredSource, MessageProjection projection) {
        this.declaredSource = Objects.requireNonNull(declaredSource, "declaredSource");
        this.projection = Objects.requireNonNull(projection, "projection");
    }

    @Override
    public void verifySource(String providerId, Descriptor inputDescriptor) throws RenderFailure {
        requireDeclaredSourceType(providerId, declaredSource, inputDescriptor);
        verifyFieldsCompatible(declaredSource, inputDescriptor);
    }

    @Override
    public Descriptor rowDescriptor(Descriptor inputDescriptor) {
        return projection.targetType();
    }

    /**
     * The cumulative projected-row work budget: eight times the artifact ceiling or four times
     * the input ceiling, whichever is larger (#1066). A projected row carries every target
     * field, excluded columns included, so a budget derived from the artifact ceiling alone
     * refused an exact-fit artifact whose rows were wide before column selection.
     */
    @Override
    public long maxUncompressedRowBytes(long effectiveMaxOutputBytes, int maxInputBytes) {
        return Math.max(effectiveMaxOutputBytes * 8L, (long) maxInputBytes * 4L);
    }

    @Override
    public Iterable<Message> rows(
            Message input, Set<String> selectedColumns, Cancellation cancellation)
            throws RenderFailure {
        requireRecognizedEnumsInSelectedColumns(input, Set.of(), cancellation);
        return () -> new Iterator<>() {
            private boolean pending = true;

            @Override
            public boolean hasNext() {
                return pending;
            }

            @Override
            public Message next() {
                if (!pending) {
                    throw new NoSuchElementException();
                }
                pending = false;
                try {
                    Message projectedRow = project(projection, input, -1);
                    requireNoUnknownWireFields(projectedRow, cancellation);
                    requireRecognizedEnumsInSelectedColumns(
                            projectedRow, selectedColumns, cancellation);
                    validateMessageRules(projection.targetType(), projectedRow, 0);
                    return projectedRow;
                } catch (RenderFailure failure) {
                    throw new UncheckedRenderFailure(failure);
                }
            }
        };
    }

    static void requireDeclaredSourceType(
            String providerId, Descriptor declaredSource, Descriptor actualSource)
            throws RenderFailure {
        if (!actualSource.getFullName().equals(declaredSource.getFullName())) {
            throw new RenderFailure(
                    RenderFailure.Kind.UNSUPPORTED,
                    "Provider '" + providerId + "' expects source type '"
                            + declaredSource.getFullName() + "', got '"
                            + actualSource.getFullName() + "'");
        }
    }

    /**
     * Projects one source message, naming the row in the refusal when {@code rowIndex >= 0}.
     */
    static Message project(MessageProjection projection, Message sourceElement, int rowIndex)
            throws RenderFailure {
        try {
            return projection.project(sourceElement);
        } catch (ProjectionException failure) {
            String prefix = rowIndex >= 0
                    ? "Row " + rowIndex + " failed declared projection to "
                            + projection.targetType().getFullName() + ": "
                    : "Source failed declared projection to "
                            + projection.targetType().getFullName() + ": ";
            throw new RenderFailure(
                    RenderFailure.Kind.UNSUPPORTED, prefix + failure.getMessage(), failure);
        }
    }
}
