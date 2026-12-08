package ai.protomolt.proto.emit.renderer;

import ai.protomolt.proto.emit.v1.RendererCapability;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import java.io.IOException;
import java.io.OutputStream;
import java.util.List;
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

    /**
     * Evaluates whether an incompatibility reported by {@link #check(Message, Message, Cancellation)}
     * for {@code input} and {@code evaluatedOptions} can be resolved by supplying explicit renderer
     * options (such as excluding unsupported top-level columns).
     *
     * @param input source protobuf message inspected during discovery
     * @param evaluatedOptions options instance evaluated by {@link #check}
     * @param failure refusal thrown by {@link #check}
     * @param cancellation cooperative cancellation check
     * @return structured field-incompatibility and option-remediation assessment
     * @throws RenderFailure with {@link RenderFailure.Kind#CANCELLED} if cancelled
     */
    default IncompatibilityAssessment assessIncompatibility(
            Message input, Message evaluatedOptions, RenderFailure failure, Cancellation cancellation)
            throws RenderFailure {
        Objects.requireNonNull(input, "input");
        Objects.requireNonNull(evaluatedOptions, "evaluatedOptions");
        Objects.requireNonNull(failure, "failure");
        Objects.requireNonNull(cancellation, "cancellation").check();
        return IncompatibilityAssessment.NONE;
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

    /**
     * Structured diagnostic describing one field or top-level column rejected during capability
     * inspection.
     *
     * @param optionField option field name on {@link #optionsDescriptor()} controlling inclusion
     *     (for example {@code "columns"}), or empty when not controlled by an option
     * @param topLevelField top-level row field name whose exclusion removes this incompatibility,
     *     or empty when not tied to a single top-level field
     * @param fieldPath full dotted field path where the incompatibility was detected
     * @param reason human-readable diagnostic explaining why the field was refused
     */
    record FieldIncompatibility(
            String optionField, String topLevelField, String fieldPath, String reason) {
        public FieldIncompatibility {
            Objects.requireNonNull(optionField, "optionField");
            Objects.requireNonNull(topLevelField, "topLevelField");
            Objects.requireNonNull(fieldPath, "fieldPath");
            Objects.requireNonNull(reason, "reason");
            if (fieldPath.isBlank()) {
                throw new IllegalArgumentException("fieldPath must not be blank");
            }
            if (reason.isBlank()) {
                throw new IllegalArgumentException("reason must not be blank");
            }
        }
    }

    /**
     * Structured assessment returned when {@link #check(Message, Message, Cancellation)} refuses an
     * input under the evaluated options.
     *
     * @param remediable true when supplying {@code compatibleValues} on {@code optionField} makes
     *     {@link #check} succeed on the inspected input
     * @param optionField option field name on {@link #optionsDescriptor()} resolving the
     *     incompatibility when {@code remediable} is true (for example {@code "columns"})
     * @param compatibleValues ordered compatible option values verified against the input when
     *     {@code remediable} is true
     * @param fieldIncompatibilities per-field incompatibilities detected on the input
     */
    record IncompatibilityAssessment(
            boolean remediable,
            String optionField,
            List<String> compatibleValues,
            List<FieldIncompatibility> fieldIncompatibilities) {
        /** Empty non-remediable assessment with no field-level diagnostics. */
        public static final IncompatibilityAssessment NONE =
                new IncompatibilityAssessment(false, "", List.of(), List.of());

        public IncompatibilityAssessment {
            Objects.requireNonNull(optionField, "optionField");
            compatibleValues = List.copyOf(Objects.requireNonNull(compatibleValues, "compatibleValues"));
            fieldIncompatibilities =
                    List.copyOf(Objects.requireNonNull(fieldIncompatibilities, "fieldIncompatibilities"));
            if (remediable && (optionField.isBlank() || compatibleValues.isEmpty())) {
                throw new IllegalArgumentException(
                        "Remediable assessment requires non-blank optionField and compatibleValues");
            }
        }
    }
}
