package ai.protomolt.proto.repo.accession;

import ai.protomolt.proto.repo.admission.DocumentAdmissionReservations;
import ai.protomolt.proto.repo.admission.DocumentCandidateAdmission;
import ai.protomolt.proto.repo.admission.DocumentConcepts;
import ai.protomolt.proto.repo.admission.DocumentLinks;
import ai.protomolt.proto.repo.admission.DocumentRetainedDefinitions;
import ai.protomolt.proto.repo.admission.DocumentSchemaAdmission;
import ai.protomolt.proto.repo.admission.DocumentSchemas;
import ai.protomolt.proto.repo.catalog.Catalog;
import ai.protomolt.proto.repo.catalog.CatalogEntries;
import ai.protomolt.proto.repo.catalog.CatalogRecords;
import ai.protomolt.proto.repo.codec.DocumentPartCodec;
import ai.protomolt.proto.repo.spi.RepositoryCaller;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v1.RepositorySchemaAssetReference;
import ai.protomolt.proto.repo.v1.RepositorySchemaOccurrenceStep;
import ai.protomolt.proto.repo.v2.*;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.spi.ConceptSchemeCatalog;
import com.google.protobuf.ByteString;
import com.google.protobuf.Descriptors;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Status;
import java.time.Clock;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Supplier;

/**
 * Resolves container {@code Document} descriptors, runs typed schema and concept
 * validation over candidate fragments, verifies static and dynamic link targets,
 * projects CORE lookup fields, and attaches retained part-schema bindings.
 */
final class SaveCandidateValidator {
    private static final String SEGMENTATIONS_PREFIX = "search_metadata.segmentations[";
    private static final String EMBEDDING_SETS_PREFIX = "search_metadata.embedding_sets[";
    private static final String RULE_CONCEPT_STORABLE = "concept-catalog-storable";
    private static final String RULE_LOOKUP_STORABLE = "catalog-lookup-storable";
    private static final String RULE_LINK_STORABLE = "link-catalog-storable";
    private static final String RULE_LINK_DYNAMIC_REQUIRED = "link-dynamic-filter-required";
    private static final String RULE_LINK_DYNAMIC_CONSISTENT = "link-dynamic-filter-consistent";
    private static final int MAX_CACHED_TYPES = 64;

    private final Catalog catalog;
    private final DocumentSchemas schemas;
    private final DocumentSchemaAdmission.Resolver resolver;
    private final DocumentSchemaAdmission.Limits limits;
    private final DocumentAdmissionReservations reservations;
    private final Clock clock;
    private final Supplier<? extends ConceptSchemeCatalog> conceptSchemes;
    private final Map<String, ByteString> grantArtifacts;
    private final Map<String, Descriptors.Descriptor> types = new ConcurrentHashMap<>();
    private final ThreadLocal<ConceptSchemeCatalog> saveConceptSnapshot = new ThreadLocal<>();
    private final ProtoValidator contentValidator;

    /** Bundles host admission resources for candidate validation. */
    record HostAdmission(
            DocumentAdmissionReservations reservations,
            Clock clock,
            Supplier<? extends ConceptSchemeCatalog> conceptSchemes,
            Map<String, ByteString> grantArtifacts) {}

    /** Registered container schema definition and its compiled {@code Document} descriptor. */
    record ContainerSchema(DocumentSchemaAdmission.Definition definition, Descriptors.Descriptor documentType) {}

    /** Target document context for typed candidate fragment admission. */
    record TypedInput(
            SaveDocumentRequest request,
            NodeAddress address,
            ContainerSchema container,
            Optional<StoredManifest> base,
            OwnershipContext ownership) {}

    /** Fragment buffers, opaque attestations, and carried selectors for typed admission. */
    record TypedSources(
            Map<PartSelector, ByteString> storedFragments,
            Map<PartSelector, ByteString> sourcedBytes,
            Map<OccurrenceLocator, SaveAuthorityGate.ResolvedOpaque> resolvedOpaque,
            Set<PartSelector> carried) {}

    /** Schema artifacts, opaque occurrences, links, and concepts produced by typed admission. */
    record AdmissionArtifacts(
            RepositorySchemaAssetReference fragmentSchema,
            Map<String, ByteString> artifacts,
            List<DocumentCandidateAdmission.OpaqueFound> opaque,
            List<DocumentLinks.Link> coreLinks,
            List<DocumentConcepts.Tag> coreConcepts) {}

    /** Result of typed candidate fragment admission or a recorded rejection. */
    record TypedResult(
            OwnershipContext ownership,
            RevisionValidation.Builder validation,
            AdmissionArtifacts admitted,
            SaveOutcomes.Rejection rejection) {}

    /** Result of projecting and checking CORE lookup fields for catalog storage. */
    record LookupResult(SaveOutcomes.CatalogProjection projection, SaveOutcomes.Rejection rejection) {}

    /**
     * Creates a candidate validator over the host schema registry, limits, and concept schemes.
     */
    SaveCandidateValidator(
            Catalog catalog,
            DocumentSchemas schemas,
            DocumentSchemaAdmission.Resolver resolver,
            DocumentSchemaAdmission.Limits limits,
            HostAdmission host) {
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.schemas = Objects.requireNonNull(schemas, "schemas");
        this.resolver = Objects.requireNonNull(resolver, "resolver");
        this.limits = Objects.requireNonNull(limits, "limits");
        Objects.requireNonNull(host, "host");
        this.reservations = Objects.requireNonNull(host.reservations(), "reservations");
        this.clock = Objects.requireNonNull(host.clock(), "clock");
        this.conceptSchemes = Objects.requireNonNull(host.conceptSchemes(), "conceptSchemes");
        this.grantArtifacts = Map.copyOf(host.grantArtifacts());
        this.contentValidator = DocumentSchemaAdmission.contentValidator(schemeId -> {
            ConceptSchemeCatalog pinned = saveConceptSnapshot.get();
            return (pinned != null ? pinned : this.conceptSchemes.get()).scheme(schemeId);
        });
    }

    /** Loads the latest registered {@code Document} schema and caches its descriptor by SHA-256. */
    ContainerSchema latestContainer() {
        try {
            var container = schemas.latest();
            return new ContainerSchema(container, documentType(container));
        } catch (DocumentCandidateAdmission.SchemaUnavailable unavailable) {
            throw new AccessionException(Status.Code.UNAVAILABLE, "Schema registry unavailable", null, unavailable);
        } catch (DocumentCandidateAdmission.HostFailure host) {
            throw new AccessionException(
                    Status.Code.INTERNAL, "Document schema host failure: " + host.getMessage(), null, host);
        }
    }

    private Descriptors.Descriptor documentType(DocumentSchemaAdmission.Definition container) {
        var digest = container.metadata().getArtifactSha256();
        var cached = types.get(digest);
        if (cached != null) {
            return cached;
        }
        var type = DocumentCandidateAdmission.containerType(container);
        if (types.size() > MAX_CACHED_TYPES) {
            types.clear();
        }
        types.put(digest, type);
        return type;
    }

    /** Admits written and sourced fragments through {@link DocumentCandidateAdmission}. */
    TypedResult admitTyped(TypedInput input, TypedSources sources) {
        var admitted = new ArrayList<DocumentCandidateAdmission.Fragment>();
        var admittedSelectors = new ArrayList<PartSelector>();
        for (var write : input.request().getWritesList()) {
            if (write.getAction() == WriteAction.WRITE_ACTION_PUT) {
                admitted.add(SaveRequestParts.fragment(write.getSelector(), sources.storedFragments().get(write.getSelector())));
                admittedSelectors.add(write.getSelector());
            }
        }
        ByteString sourcedCore = null;
        for (var entry : sources.sourcedBytes().entrySet()) {
            admitted.add(SaveRequestParts.fragment(entry.getKey(), entry.getValue()));
            admittedSelectors.add(entry.getKey());
            if (entry.getKey().equals(SaveRequestParts.CORE_SELECTOR)) {
                sourcedCore = entry.getValue();
            }
        }
        var validation = RevisionValidation.newBuilder()
                .setStatus(ValidationStatus.VALIDATION_STATUS_TYPED_VALID)
                .setValidatorProfile(DocumentCandidateAdmission.PROFILE);
        Map<String, ByteString> artifacts = new HashMap<>(grantArtifacts);
        var ownership = input.ownership();
        AdmissionArtifacts admissionArtifacts = new AdmissionArtifacts(null, artifacts, List.of(), List.of(), List.of());
        if (!admitted.isEmpty()) {
            var checked = runCandidateAdmission(input, sources, admitted, admittedSelectors, sourcedCore);
            if (checked.rejection() != null) {
                return checked;
            }
            ownership = checked.ownership();
            validation = checked.validation();
            admissionArtifacts = checked.admitted();
        }
        final var validationBuilder = validation;
        input.base().ifPresent(stored -> stored.getValidation().getResolvedOccurrencesList().stream()
                .filter(occurrence -> sources.carried().contains(occurrence.getOccurrence().getPart()))
                .forEach(validationBuilder::addResolvedOccurrences));
        return new TypedResult(ownership, validationBuilder, admissionArtifacts, null);
    }

    private TypedResult runCandidateAdmission(
            TypedInput input,
            TypedSources sources,
            List<DocumentCandidateAdmission.Fragment> admitted,
            List<PartSelector> admittedSelectors,
            ByteString sourcedCore) {
        var validation = RevisionValidation.newBuilder()
                .setStatus(ValidationStatus.VALIDATION_STATUS_TYPED_VALID)
                .setValidatorProfile(DocumentCandidateAdmission.PROFILE);
        Map<String, ByteString> artifacts = new HashMap<>(grantArtifacts);
        var attested = new HashSet<DocumentCandidateAdmission.AttestedOpaque>();
        for (var resolved : sources.resolvedOpaque().values()) {
            attested.add(new DocumentCandidateAdmission.AttestedOpaque(
                    SaveRequestParts.fragment(resolved.attestation().getOccurrence().getPart(), ByteString.empty()).part(),
                    resolved.attestation().getOccurrence().getStepsList(),
                    resolved.attestation().getTypeUrl()));
        }
        var ownership = input.ownership();
        saveConceptSnapshot.set(snapshotConcepts(Objects.requireNonNull(conceptSchemes.get(), "conceptSchemes.get()")));
        try (var result = DocumentCandidateAdmission.check(
                new DocumentCandidateAdmission.Request(
                        input.address().getDocId(), admitted, input.container().definition(), attested),
                resolver, limits, reservations, clock.instant(), () -> {}, contentValidator)) {
            if (result instanceof DocumentCandidateAdmission.Rejected rejected) {
                var violations = rejected.violations().stream().map(v -> FieldViolation.newBuilder()
                        .setPart(violated(v, admittedSelectors)).setFieldPath(v.fieldPath())
                        .setRuleId(v.ruleId()).setMessage(v.message()).build()).toList();
                return new TypedResult(ownership, validation, null, new SaveOutcomes.Rejection(
                        RejectionReason.REJECTION_REASON_VALIDATION_FAILED,
                        "The composed document failed validation", violations));
            }
            if (sourcedCore != null) {
                var core = DocumentPartCodec.assemble(List.of(sourcedCore.toByteArray()), Document.getDefaultInstance());
                ownership = SaveAuthorityGate.ownership(core, input.address(), input.base(), true);
                SaveAuthorityGate.requireOwnerMatches(input.request().getOwner(), ownership);
            }
            var accepted = (DocumentCandidateAdmission.Accepted) result;
            for (var occurrence : accepted.occurrences()) {
                validation.addResolvedOccurrences(ResolvedOccurrence.newBuilder()
                        .setOccurrence(OccurrenceLocator.newBuilder()
                                .setPart(PartSelector.newBuilder().setPart(SaveRequestParts.v2(occurrence.part())))
                                .addAllSteps(occurrence.steps()))
                        .setSchema(occurrence.schema())
                        .setPayloadSha256(occurrence.payloadSha256())
                        .setPayloadLength(occurrence.payloadLength()));
            }
            artifacts.putAll(accepted.artifacts());
            var admissionArtifacts = new AdmissionArtifacts(
                    accepted.container(), artifacts, List.copyOf(accepted.opaque()), accepted.links(), accepted.concepts());
            return new TypedResult(ownership, validation, admissionArtifacts, null);
        } catch (DocumentCandidateAdmission.OpaqueMismatch mismatch) {
            return rejectedTyped(RejectionReason.REJECTION_REASON_OPAQUE_UNOWNED, mismatch.getMessage());
        } catch (DocumentCandidateAdmission.SchemaMissing missing) {
            return rejectedTyped(RejectionReason.REJECTION_REASON_SCHEMA_MISSING, missing.getMessage());
        } catch (DocumentCandidateAdmission.InvalidPayload invalid) {
            return rejectedTyped(RejectionReason.REJECTION_REASON_INVALID_BYTES, invalid.getMessage());
        } catch (DocumentCandidateAdmission.SchemaUnavailable unavailable) {
            throw new AccessionException(Status.Code.UNAVAILABLE, "Schema registry unavailable", null, unavailable);
        } catch (DocumentCandidateAdmission.ContentRefused refused) {
            return rejectedTyped(RejectionReason.REJECTION_REASON_VALIDATION_FAILED,
                    "The composed document cannot be admitted: " + refused.getMessage());
        } catch (DocumentCandidateAdmission.BudgetExhausted budget) {
            throw new AccessionException(
                    Status.Code.RESOURCE_EXHAUSTED, "Admission host budget exhausted: " + budget.getMessage(), null, budget);
        } catch (DocumentCandidateAdmission.HostFailure | InvalidProtocolBufferException host) {
            throw new AccessionException(Status.Code.INTERNAL, "Admission host failure: " + host.getMessage(), null, host);
        } finally {
            saveConceptSnapshot.remove();
        }
    }

    private static TypedResult rejectedTyped(RejectionReason reason, String message) {
        return new TypedResult(null, null, null, SaveOutcomes.Rejection.of(reason, message));
    }

    private static ConceptSchemeCatalog snapshotConcepts(ConceptSchemeCatalog live) {
        ConceptSchemeCatalog pinned = Objects.requireNonNull(live.snapshot(), "live.snapshot()");
        Map<String, Optional<ConceptSchemeCatalog.Mounted>> memoizedSchemes = new HashMap<>();
        return schemeId -> memoizedSchemes.computeIfAbsent(schemeId, pinned::scheme);
    }

    /** Verifies static and dynamic CORE links and checks concept-tag catalog index bounds. */
    Optional<SaveOutcomes.Rejection> validateLinksAndConcepts(
            RepositoryCaller caller, String account, AdmissionArtifacts admitted) {
        var linkRejection = linkRefusal(caller, account, admitted.coreLinks());
        if (linkRejection.isPresent()) {
            return linkRejection;
        }
        var unstorableTags = admitted.coreConcepts().stream()
                .flatMap(tag -> CatalogEntries.unstorableConcept(tag.fieldPath()).stream()
                        .map(problem -> FieldViolation.newBuilder()
                                .setPart(SaveRequestParts.CORE_SELECTOR)
                                .setFieldPath(tag.at())
                                .setRuleId(RULE_CONCEPT_STORABLE)
                                .setMessage(problem)
                                .build()))
                .toList();
        if (!unstorableTags.isEmpty()) {
            return Optional.of(new SaveOutcomes.Rejection(
                    RejectionReason.REJECTION_REASON_VALIDATION_FAILED,
                    "A concept tag does not fit the catalog",
                    unstorableTags));
        }
        return Optional.empty();
    }

    /** Projects CORE lookup fields and checks that every lookup string fits catalog storage. */
    static LookupResult projectLookup(
            ByteString coreBytes,
            Descriptors.Descriptor documentType,
            RevisionValidation validation,
            AdmissionArtifacts admitted) {
        var lookup = coreBytes == null
                ? Optional.<DocumentLookup>empty()
                : Optional.of(admittedLookup(
                        CatalogEntries.lookup(SaveRequestParts.parseCore(coreBytes, documentType)), validation));
        var unstorable = lookup.map(CatalogEntries::unstorable).orElse(List.of());
        if (!unstorable.isEmpty()) {
            var violations = unstorable.stream().map(problem -> FieldViolation.newBuilder()
                    .setPart(SaveRequestParts.CORE_SELECTOR)
                    .setFieldPath(problem.fieldPath())
                    .setRuleId(RULE_LOOKUP_STORABLE)
                    .setMessage(problem.message())
                    .build()).toList();
            return new LookupResult(null, new SaveOutcomes.Rejection(
                    RejectionReason.REJECTION_REASON_VALIDATION_FAILED,
                    "The CORE part carries lookup fields the catalog cannot store",
                    violations));
        }
        var projection = new SaveOutcomes.CatalogProjection(
                lookup, DocumentLinkReads.rows(admitted.coreLinks()), conceptRows(admitted.coreConcepts()));
        return new LookupResult(projection, null);
    }

    /** Binds retained or newly admitted part schemas and computes the candidate manifest digest. */
    static void finalizeValidation(
            List<StoredPartEntry> ordered,
            Set<PartSelector> carried,
            Optional<StoredManifest> base,
            RepositorySchemaAssetReference fragmentSchema,
            RevisionValidation.Builder validation) {
        for (var part : ordered) {
            var entry = part.getEntry();
            if (entry.getState() != PartState.PART_STATE_PRESENT) {
                continue;
            }
            var binding = carried.contains(entry.getSelector())
                    ? base.orElseThrow().getValidation().getPartSchemasList().stream()
                            .filter(schema -> schema.getPart().equals(entry.getSelector())).findFirst()
                            .orElseThrow(() -> new AccessionException(
                                    Status.Code.DATA_LOSS, "Carried part has no retained schema binding", null))
                    : PartSchemaBinding.newBuilder()
                            .setPart(entry.getSelector())
                            .setFragmentSchema(Objects.requireNonNull(fragmentSchema, "admitted part schema"))
                            .build();
            validation.addPartSchemas(binding);
        }
        validation.setCandidateSha256(DocumentRetainedDefinitions.candidateDigest(
                ordered.stream().map(StoredPartEntry::getEntry).toList(), () -> {}));
    }

    private Optional<SaveOutcomes.Rejection> linkRefusal(
            RepositoryCaller caller, String account, List<DocumentLinks.Link> links) {
        var violations = new ArrayList<FieldViolation>();
        for (var link : links) {
            var target = link.link().hasStaticTarget()
                    ? Optional.of(link.link().getStaticTarget().getAddress()) : Optional.<NodeAddress>empty();
            CatalogEntries.unstorableLink(link.fieldPath(), link.field().getRelation(), target)
                    .ifPresent(problem -> violations.add(linkViolation(link, RULE_LINK_STORABLE, problem)));
        }
        if (!violations.isEmpty()) {
            return Optional.of(new SaveOutcomes.Rejection(RejectionReason.REJECTION_REASON_VALIDATION_FAILED,
                    "A link does not fit the catalog", List.copyOf(violations)));
        }
        Optional<SaveOutcomes.Rejection> staticRefusal = Optional.empty();
        for (var link : links) {
            if (link.link().hasDynamicTarget()) {
                checkDynamicLink(link, violations);
                continue;
            }
            var refusal = checkStaticLink(caller, account, link);
            if (refusal.isPresent() && staticRefusal.isEmpty()) {
                staticRefusal = refusal;
            }
        }
        if (staticRefusal.isPresent()) {
            return Optional.of(new SaveOutcomes.Rejection(
                    staticRefusal.get().reason(), staticRefusal.get().message(), List.copyOf(violations)));
        }
        return violations.isEmpty() ? Optional.empty() : Optional.of(new SaveOutcomes.Rejection(
                RejectionReason.REJECTION_REASON_VALIDATION_FAILED,
                "A dynamic link's selector is invalid", List.copyOf(violations)));
    }

    private static void checkDynamicLink(DocumentLinks.Link link, List<FieldViolation> violations) {
        var dynamic = link.link().getDynamicTarget();
        if (dynamic.getFilter().equals(DocumentFilter.getDefaultInstance())) {
            violations.add(linkViolation(link, RULE_LINK_DYNAMIC_REQUIRED,
                    "a dynamic link's filter sets at least one field"));
        }
        try {
            DocumentLists.requireConsistentFilter(dynamic.getFilter());
            DocumentLists.requireConsistentSort(dynamic.getSort());
        } catch (AccessionException inconsistent) {
            violations.add(linkViolation(link, RULE_LINK_DYNAMIC_CONSISTENT, inconsistent.getMessage()));
        }
    }

    private Optional<SaveOutcomes.Rejection> checkStaticLink(
            RepositoryCaller caller, String account, DocumentLinks.Link link) {
        var at = link.at();
        var target = link.link().getStaticTarget();
        var address = target.getAddress();
        var pinned = target.hasRevision() ? OptionalLong.of(target.getRevision()) : OptionalLong.empty();
        var found = !address.getAccountId().equals(account) || address.getGraphId().isBlank()
                || address.getGraphAddressId().isBlank() || address.getDocId().isBlank()
                ? Optional.<CatalogRecords.LinkTarget>empty() : catalog.linkTarget(address, pinned);
        if (found.isEmpty() || !DocumentReads.canRead(caller, address, found.get().entry().getOwnership())
                || (pinned.isPresent() && (found.get().pinned().isEmpty() || found.get().pinned().get().tombstone()))) {
            return Optional.of(SaveOutcomes.Rejection.of(
                    RejectionReason.REJECTION_REASON_LINK_TARGET_NOT_FOUND,
                    "The target of link " + at + " is not found"));
        }
        if (link.field().getTargetTypesCount() == 0) {
            return Optional.empty();
        }
        Optional<String> type;
        if (pinned.isPresent()) {
            type = found.get().pinned().get().structuredDataType();
        } else if (found.get().tombstone()) {
            return Optional.empty();
        } else {
            type = found.get().currentType();
        }
        if (type.isEmpty() || !link.field().getTargetTypesList().contains(type.get())) {
            return Optional.of(SaveOutcomes.Rejection.of(
                    RejectionReason.REJECTION_REASON_LINK_TARGET_TYPE,
                    "The target of link " + at + " holds "
                            + type.map(name -> "structured_data " + name).orElse("no structured_data")
                            + ", which the link does not allow"));
        }
        return Optional.empty();
    }

    private static FieldViolation linkViolation(DocumentLinks.Link link, String ruleId, String message) {
        return FieldViolation.newBuilder()
                .setPart(SaveRequestParts.CORE_SELECTOR)
                .setFieldPath(link.at())
                .setRuleId(ruleId)
                .setMessage(message)
                .build();
    }

    /** Converts CORE concept tags into catalog tag rows. */
    static List<CatalogRecords.ConceptTag> conceptRows(List<DocumentConcepts.Tag> tags) {
        return tags.stream().map(tag -> new CatalogRecords.ConceptTag(
                tag.fieldPath(), tag.ordinal(), tag.schemeId(), tag.conceptId())).toList();
    }

    /** Clears {@code structured_data_type} on a lookup when {@code structured_data} was stored opaque. */
    static DocumentLookup admittedLookup(DocumentLookup lookup, RevisionValidation validation) {
        var root = RepositorySchemaOccurrenceStep.newBuilder()
                .setFieldNumber(Document.STRUCTURED_DATA_FIELD_NUMBER).build();
        boolean opaque = validation.getOpaqueOccurrencesList().stream().anyMatch(occurrence ->
                occurrence.getOccurrence().getPart().equals(SaveRequestParts.CORE_SELECTOR)
                        && occurrence.getOccurrence().getStepsList().equals(List.of(root)));
        return opaque ? lookup.toBuilder().clearStructuredDataType().build() : lookup;
    }

    private static PartSelector violated(
            DocumentCandidateAdmission.Violation violation, List<PartSelector> admitted) {
        var part = violation.part();
        if (part != ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_CHUNKS
                && part != ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_EMBEDDINGS) {
            return PartSelector.newBuilder().setPart(SaveRequestParts.v2(part)).build();
        }
        var keyed = admitted.stream().filter(selector ->
                part == ai.protomolt.proto.repo.v1.DocumentPart.DOCUMENT_PART_CHUNKS
                        ? selector.hasSegmentationId() : selector.hasEmbeddingSet()).toList();
        int index = keyedElementIndex(violation.fieldPath());
        if (index >= keyed.size()) {
            throw new AccessionException(Status.Code.INTERNAL,
                    "Validation names element " + index + " of " + keyed.size() + " admitted " + part + " fragments", null);
        }
        return keyed.get(index);
    }

    private static int keyedElementIndex(String fieldPath) {
        int start;
        if (fieldPath.startsWith(SEGMENTATIONS_PREFIX)) {
            start = SEGMENTATIONS_PREFIX.length();
        } else if (fieldPath.startsWith(EMBEDDING_SETS_PREFIX)) {
            start = EMBEDDING_SETS_PREFIX.length();
        } else {
            return 0;
        }
        int end = fieldPath.indexOf(']', start);
        if (end <= start) {
            return 0;
        }
        for (int i = start; i < end; i++) {
            char c = fieldPath.charAt(i);
            if (c < '0' || c > '9') {
                return 0;
            }
        }
        return Integer.parseInt(fieldPath.substring(start, end));
    }
}
