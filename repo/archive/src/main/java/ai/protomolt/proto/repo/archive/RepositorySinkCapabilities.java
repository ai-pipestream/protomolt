package ai.protomolt.proto.repo.archive;

import static ai.protomolt.proto.repo.archive.RepositorySinkFailures.sanitizeMessage;
import static ai.protomolt.proto.repo.archive.RepositorySinkFailures.truncate;

import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.emit.renderer.RenderFailure;
import ai.protomolt.proto.emit.renderer.RendererProvider;
import ai.protomolt.proto.emit.v1.RendererCapability;
import ai.protomolt.proto.repo.archive.RepositorySinkSources.ResolvedSource;
import ai.protomolt.proto.repo.sink.v1.ListSaveAsCapabilitiesRequest;
import ai.protomolt.proto.repo.sink.v1.ListSaveAsCapabilitiesResponse;
import ai.protomolt.proto.repo.sink.v1.SaveAsCandidateOptions;
import ai.protomolt.proto.repo.sink.v1.SaveAsCapability;
import ai.protomolt.proto.repo.sink.v1.SaveAsCompatibilityStatus;
import ai.protomolt.proto.repo.sink.v1.SaveAsFieldIncompatibility;
import ai.protomolt.proto.repo.sink.v1.SaveAsOptionRemediation;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.Message;
import io.grpc.Context;
import io.grpc.Status;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Evaluates enabled {@link RendererCapability} contracts against an authorized {@link
 * ResolvedSource} for {@link RepositorySink#listSaveAsCapabilities}, supporting optional
 * per-provider {@link SaveAsCandidateOptions} and structured {@link SaveAsOptionRemediation}
 * diagnostics.
 */
final class RepositorySinkCapabilities {
    static final int MAX_INCOMPATIBILITY_REASON_CHARS = 1000;
    private static final int MAX_REMEDIATION_ITEMS = 512;
    private static final int MAX_OPTION_FIELD_CHARS = 128;
    private static final int MAX_FIELD_PATH_CHARS = 1024;

    private RepositorySinkCapabilities() {}

    static ListSaveAsCapabilitiesResponse evaluate(
            ListSaveAsCapabilitiesRequest request,
            ResolvedSource source,
            RepositorySinkRenderers activeRenderers) {
        Objects.requireNonNull(request, "request");
        Objects.requireNonNull(source, "source");
        Objects.requireNonNull(activeRenderers, "activeRenderers");

        List<RendererCapability> capabilities = activeRenderers.registry().capabilities();
        Map<String, SaveAsCandidateOptions> candidatesByProvider =
                indexCandidateOptions(request, capabilities);

        ListSaveAsCapabilitiesResponse.Builder response = ListSaveAsCapabilitiesResponse.newBuilder()
                .setResolvedSourceRevision(source.frozenSourceRevision())
                .setSourceSchemaType(source.schemaType())
                .setSourceSchemaFingerprint(source.schemaFingerprint())
                .setSourceSizeBytes(source.rawPayload().size());

        RendererProvider.Cancellation cancellation =
                () -> Context.current().isCancelled() || Thread.currentThread().isInterrupted();
        for (RendererCapability capability : capabilities) {
            response.addCapabilities(evaluateOne(
                    capability,
                    source,
                    activeRenderers,
                    candidatesByProvider.get(capability.getProviderId()),
                    cancellation));
        }
        ListSaveAsCapabilitiesResponse built = response.build();
        DocumentArchive.requireValidView(built);
        return built;
    }

    private static Map<String, SaveAsCandidateOptions> indexCandidateOptions(
            ListSaveAsCapabilitiesRequest request, List<RendererCapability> capabilities) {
        if (request.getCandidateOptionsCount() == 0) {
            return Map.of();
        }
        Map<String, RendererCapability> capabilitiesById = new LinkedHashMap<>(capabilities.size());
        for (RendererCapability capability : capabilities) {
            capabilitiesById.put(capability.getProviderId(), capability);
        }
        Map<String, SaveAsCandidateOptions> indexed =
                new LinkedHashMap<>(request.getCandidateOptionsCount());
        for (SaveAsCandidateOptions candidate : request.getCandidateOptionsList()) {
            String providerId = candidate.getProviderId();
            if (indexed.containsKey(providerId)) {
                throw ArchiveErrors.invalid(
                        "candidate_options",
                        "duplicate candidate_options entry for provider_id '" + providerId + "'");
            }
            RendererCapability target = capabilitiesById.get(providerId);
            if (target == null) {
                throw ArchiveErrors.invalid(
                        "candidate_options.provider_id",
                        "provider '" + providerId + "' is not enabled");
            }
            if (!candidate.getOptionsType().isEmpty()
                    && !candidate.getOptionsType().equals(target.getOptionsType())) {
                throw ArchiveErrors.invalid(
                        "candidate_options.options_type",
                        "expected '"
                                + target.getOptionsType()
                                + "' for provider '"
                                + providerId
                                + "', got '"
                                + candidate.getOptionsType()
                                + "'");
            }
            indexed.put(providerId, candidate);
        }
        return Map.copyOf(indexed);
    }

    private static SaveAsCapability evaluateOne(
            RendererCapability capability,
            ResolvedSource source,
            RepositorySinkRenderers activeRenderers,
            SaveAsCandidateOptions candidateOptions,
            RendererProvider.Cancellation cancellation) {
        Optional<Descriptor> optionsDescOpt =
                activeRenderers.optionsDescriptor(capability.getProviderId());
        ByteString optionsClosure = optionsDescOpt
                .map(desc -> DescriptorFingerprints.closure(desc).toByteString())
                .orElse(ByteString.EMPTY);
        SaveAsCapability.Builder entry = SaveAsCapability.newBuilder()
                .setCapability(capability)
                .setOptionsDescriptors(optionsClosure);
        if (optionsDescOpt.isEmpty()) {
            return entry.setStatus(
                            SaveAsCompatibilityStatus.SAVE_AS_COMPATIBILITY_STATUS_INCOMPATIBLE)
                    .setIncompatibilityReason("Renderer options descriptor is not registered")
                    .build();
        }
        Descriptor optionsDesc = optionsDescOpt.get();
        Message optionsToEvaluate = resolveOptionsMessage(optionsDesc, candidateOptions, cancellation);
        try {
            activeRenderers.registry().check(
                    capability.getProviderId(),
                    source.message(),
                    optionsToEvaluate,
                    (cap, in, opts) -> {},
                    cancellation);
            entry.setStatus(SaveAsCompatibilityStatus.SAVE_AS_COMPATIBILITY_STATUS_COMPATIBLE);
        } catch (RenderFailure failure) {
            if (failure.kind() == RenderFailure.Kind.CANCELLED) {
                throw cancelledStatus(failure);
            }
            entry.setStatus(SaveAsCompatibilityStatus.SAVE_AS_COMPATIBILITY_STATUS_INCOMPATIBLE)
                    .setIncompatibilityReason(
                            truncate(
                                    sanitizeMessage(failure.getMessage(), failure.kind().name()),
                                    MAX_INCOMPATIBILITY_REASON_CHARS));
            attachRemediation(
                    entry,
                    capability.getProviderId(),
                    source.message(),
                    optionsToEvaluate,
                    failure,
                    activeRenderers,
                    cancellation);
        }
        return entry.build();
    }

    private static Message resolveOptionsMessage(
            Descriptor optionsDesc,
            SaveAsCandidateOptions candidateOptions,
            RendererProvider.Cancellation cancellation) {
        if (candidateOptions == null || candidateOptions.getOptions().isEmpty()) {
            return DynamicMessage.getDefaultInstance(optionsDesc);
        }
        return RepositorySinkDescriptors.decodeMessage(
                candidateOptions.getOptions(), optionsDesc, cancellation);
    }

    private static void attachRemediation(
            SaveAsCapability.Builder entry,
            String providerId,
            Message sourceMessage,
            Message evaluatedOptions,
            RenderFailure failure,
            RepositorySinkRenderers activeRenderers,
            RendererProvider.Cancellation cancellation) {
        RendererProvider.IncompatibilityAssessment assessment;
        try {
            assessment = activeRenderers.registry().assessIncompatibility(
                    providerId, sourceMessage, evaluatedOptions, failure, cancellation);
        } catch (RenderFailure assessFailure) {
            if (assessFailure.kind() == RenderFailure.Kind.CANCELLED) {
                throw cancelledStatus(assessFailure);
            }
            return;
        }
        if (!assessment.remediable() && assessment.fieldIncompatibilities().isEmpty()) {
            return;
        }
        SaveAsOptionRemediation.Builder remediation = SaveAsOptionRemediation.newBuilder();
        if (assessment.remediable()
                && !assessment.optionField().isBlank()
                && !assessment.compatibleValues().isEmpty()) {
            remediation
                    .setRemediable(true)
                    .setOptionField(truncate(assessment.optionField(), MAX_OPTION_FIELD_CHARS))
                    .addAllCompatibleValues(assessment.compatibleValues()
                            .subList(
                                    0,
                                    Math.min(
                                            assessment.compatibleValues().size(),
                                            MAX_REMEDIATION_ITEMS)));
        }
        int limit = Math.min(assessment.fieldIncompatibilities().size(), MAX_REMEDIATION_ITEMS);
        for (int i = 0; i < limit; i++) {
            RendererProvider.FieldIncompatibility item =
                    assessment.fieldIncompatibilities().get(i);
            remediation.addFieldIncompatibilities(SaveAsFieldIncompatibility.newBuilder()
                    .setOptionField(truncate(item.optionField(), MAX_OPTION_FIELD_CHARS))
                    .setTopLevelField(truncate(item.topLevelField(), MAX_OPTION_FIELD_CHARS))
                    .setFieldPath(
                            truncate(
                                    sanitizeMessage(item.fieldPath(), "field"),
                                    MAX_FIELD_PATH_CHARS))
                    .setReason(
                            truncate(
                                    sanitizeMessage(item.reason(), "incompatible field"),
                                    MAX_INCOMPATIBILITY_REASON_CHARS))
                    .build());
        }
        entry.setOptionRemediation(remediation.build());
    }

    private static RuntimeException cancelledStatus(RenderFailure failure) {
        return Status.CANCELLED
                .withDescription(sanitizeMessage(failure.getMessage(), "Cancelled"))
                .withCause(failure)
                .asRuntimeException();
    }
}
