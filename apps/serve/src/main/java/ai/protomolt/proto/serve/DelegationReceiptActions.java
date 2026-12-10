package ai.protomolt.proto.serve;

import ai.protomolt.proto.actions.ActionCatalog;
import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.CatalogContract;
import ai.protomolt.proto.actions.ProtoAction;
import ai.protomolt.proto.actions.Scopes;
import ai.protomolt.proto.delegation.lifecycle.TranscriptRepository;
import ai.protomolt.proto.delegation.receipt.DelegationReceiptPipeline;
import ai.protomolt.proto.delegation.receipt.WorkRecordLogSink;
import ai.protomolt.proto.delegation.receipt.v1.ExportDelegationWorkRecordRequest;
import ai.protomolt.proto.delegation.receipt.v1.ExportDelegationWorkRecordResponse;
import ai.protomolt.proto.workflow.RecordSigning;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;
import java.util.Objects;

/**
 * Contributes the delegation-transcript work-record export verb
 * ({@code export-delegation-work-record}) to a host's {@link ActionCatalog}.
 */
public final class DelegationReceiptActions {

    /** Action name contributed to the catalog: {@value}. */
    public static final String EXPORT_ACTION_NAME = "export-delegation-work-record";

    private DelegationReceiptActions() {
    }

    /**
     * Registers {@code export-delegation-work-record} over {@code transcripts} and
     * {@code signing}, publishing issued digests to {@code transparencyLog} when non-null.
     *
     * @param catalog destination action catalog
     * @param transcripts authoritative delegation transcript repository
     * @param signing operator record-signing identity, or null when signing is unconfigured
     * @param transparencyLog optional append-only {@code work-records} transparency sink
     * @return {@code catalog} for chaining
     */
    public static ActionCatalog register(ActionCatalog catalog,
                                         TranscriptRepository transcripts,
                                         RecordSigning signing,
                                         WorkRecordLogSink transparencyLog) {
        DelegationReceiptPipeline pipeline = transcripts != null && signing != null
                ? new DelegationReceiptPipeline(
                        transcripts, signing.issuer(), signing.signer(), transparencyLog)
                : null;
        return register(catalog, transcripts, signing, pipeline);
    }

    /**
     * Registers {@code export-delegation-work-record} over a shared receipt pipeline, so
     * every export surface publishes through the same idempotent transparency-log
     * publication and anti-equivocation gate.
     *
     * @param catalog destination action catalog
     * @param transcripts authoritative delegation transcript repository
     * @param signing operator record-signing identity, or null when signing is unconfigured
     * @param pipeline shared receipt pipeline, or null when export is unavailable
     * @return {@code catalog} for chaining
     */
    public static ActionCatalog register(ActionCatalog catalog,
                                         TranscriptRepository transcripts,
                                         RecordSigning signing,
                                         DelegationReceiptPipeline pipeline) {
        Objects.requireNonNull(catalog, "catalog");
        return catalog.register(new ExportAction(transcripts, signing, pipeline));
    }

    private static final class ExportAction implements ProtoAction {
        private final TranscriptRepository transcripts;
        private final RecordSigning signing;
        private final DelegationReceiptPipeline pipeline;

        private ExportAction(TranscriptRepository transcripts, RecordSigning signing,
                             DelegationReceiptPipeline pipeline) {
            this.transcripts = transcripts;
            this.signing = signing;
            this.pipeline = pipeline;
        }

        @Override
        public String name() {
            return EXPORT_ACTION_NAME;
        }

        @Override
        public String requiredScope() {
            return Scopes.WORKER_COORDINATE;
        }

        @Override
        public String description() {
            return "Projects a terminal delegated task's reduced transcript into a canonical "
                    + "signed work record that verifies offline, optionally emitting a "
                    + "sensitivity-masked disclosure projection and idempotently recording the "
                    + "manifest digest in the work-records transparency log.";
        }

        @Override
        public Descriptor requestType() {
            return ExportDelegationWorkRecordRequest.getDescriptor();
        }

        @Override
        public Descriptor responseType() {
            return ExportDelegationWorkRecordResponse.getDescriptor();
        }

        @Override
        public Message execute(Message input, ActionContext context) throws ActionException {
            if (transcripts == null) {
                throw new ActionException("unavailable",
                        "delegation work-record export is not available: no transcript store is mounted");
            }
            if (signing == null || pipeline == null) {
                throw new ActionException("unavailable",
                        "work-record signing is not configured; set "
                                + RecordSigning.ENV_KEY_FILE + ", "
                                + RecordSigning.ENV_KEY_ID + ", and "
                                + RecordSigning.ENV_ISSUER);
            }
            ExportDelegationWorkRecordRequest request = CatalogContract.as(
                    input, ExportDelegationWorkRecordRequest.getDefaultInstance(), name());
            try {
                return pipeline.export(request);
            } catch (IllegalArgumentException invalid) {
                ActionException failure = new ActionException(
                        "invalid-input", invalid.getMessage());
                failure.initCause(invalid);
                throw failure;
            } catch (IllegalStateException conflict) {
                ActionException failure = new ActionException(
                        "conflict", conflict.getMessage());
                failure.initCause(conflict);
                throw failure;
            }
        }
    }
}
