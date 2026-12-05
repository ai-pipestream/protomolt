package ai.protomolt.proto.emit.parquet;

import static ai.protomolt.proto.emit.parquet.ParquetInputChecks.evaluateRules;
import static ai.protomolt.proto.emit.parquet.ParquetInputChecks.formatValidationFailure;
import static ai.protomolt.proto.emit.parquet.ParquetInputChecks.requireNoUnknownWireFields;
import static ai.protomolt.proto.emit.parquet.ParquetInputChecks.requireRecognizedEnumsInSelectedColumns;
import static ai.protomolt.proto.emit.parquet.ParquetInputChecks.verifyFieldsCompatible;

import ai.protomolt.proto.emit.renderer.RenderFailure;
import ai.protomolt.proto.emit.renderer.RendererProvider.Cancellation;
import ai.protomolt.proto.projection.MessageProjection;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.ValidationResult;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FieldDescriptor;
import com.google.protobuf.Message;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;

/**
 * Projects every element of a declared repeated message field on the source into one Parquet row
 * each. Any element that fails projection, enum or rule checks refuses the whole render.
 */
final class RepeatedProjectedRows implements ParquetRowMode {

    private final Descriptor declaredSource;
    private final FieldDescriptor repeatedRowsField;
    private final MessageProjection projection;

    RepeatedProjectedRows(
            Descriptor declaredSource,
            FieldDescriptor repeatedRowsField,
            MessageProjection projection) {
        this.declaredSource = Objects.requireNonNull(declaredSource, "declaredSource");
        this.repeatedRowsField = Objects.requireNonNull(repeatedRowsField, "repeatedRowsField");
        this.projection = Objects.requireNonNull(projection, "projection");
    }

    @Override
    public void verifySource(String providerId, Descriptor inputDescriptor) throws RenderFailure {
        ProjectedRows.requireDeclaredSourceType(providerId, declaredSource, inputDescriptor);
        FieldDescriptor actualField =
                inputDescriptor.findFieldByNumber(repeatedRowsField.getNumber());
        if (actualField == null
                || !actualField.getName().equals(repeatedRowsField.getName())
                || !actualField.isRepeated()
                || actualField.isMapField()
                || actualField.getJavaType() != FieldDescriptor.JavaType.MESSAGE
                || !actualField.getMessageType().getFullName()
                        .equals(repeatedRowsField.getMessageType().getFullName())) {
            throw new RenderFailure(
                    RenderFailure.Kind.UNSUPPORTED,
                    "Source descriptor '" + inputDescriptor.getFullName()
                            + "' is incompatible with declared repeated row field '"
                            + repeatedRowsField.getName() + "'");
        }
        verifyFieldsCompatible(repeatedRowsField.getMessageType(), actualField.getMessageType());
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
        Descriptor rowDescriptor = projection.targetType();
        FieldDescriptor inputRepeatedField =
                input.getDescriptorForType().findFieldByNumber(repeatedRowsField.getNumber());
        int count = input.getRepeatedFieldCount(inputRepeatedField);
        ProtoValidator rowValidator = ProtoValidator.forMessageType(rowDescriptor);
        // Each pull projects and checks exactly one element, so a writer enforcing its budget
        // row by row never projects (or retains) rows past the one that trips it.
        return () -> new Iterator<>() {
            private int nextIndex;

            @Override
            public boolean hasNext() {
                return nextIndex < count;
            }

            @Override
            public Message next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                int i = nextIndex++;
                try {
                    cancellation.check();
                    Message element = (Message) input.getRepeatedField(inputRepeatedField, i);
                    Message projectedRow = ProjectedRows.project(projection, element, i);
                    requireNoUnknownWireFields(projectedRow, cancellation);
                    requireRecognizedEnumsInSelectedColumns(
                            projectedRow, selectedColumns, cancellation);
                    ValidationResult rowValidation = evaluateRules(rowValidator, projectedRow);
                    if (!rowValidation.valid()) {
                        throw new RenderFailure(
                                RenderFailure.Kind.INVALID,
                                formatValidationFailure(rowDescriptor, i, rowValidation));
                    }
                    return projectedRow;
                } catch (RenderFailure failure) {
                    throw new UncheckedRenderFailure(failure);
                }
            }
        };
    }
}
