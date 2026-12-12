package ai.protomolt.proto.repo.accession;

import ai.protomolt.proto.repo.admission.BuiltinDocumentSchema;
import ai.protomolt.proto.repo.admission.DocumentAdmissionReservations;
import ai.protomolt.proto.repo.admission.DocumentCandidateAdmission;
import ai.protomolt.proto.repo.admission.DocumentConcepts;
import ai.protomolt.proto.repo.admission.DocumentSchemaAdmission;
import ai.protomolt.proto.repo.admission.DocumentSchemaRetention;
import ai.protomolt.proto.repo.admission.DocumentSchemas;
import ai.protomolt.proto.repo.admission.DocumentSemanticAdmission;
import ai.protomolt.proto.repo.catalog.Catalog;
import ai.protomolt.proto.repo.catalog.CatalogDataLoss;
import ai.protomolt.proto.repo.catalog.CatalogEntries;
import ai.protomolt.proto.repo.catalog.CatalogException;
import ai.protomolt.proto.repo.catalog.CatalogRecords;
import ai.protomolt.proto.repo.spi.RepositoryCaller;
import ai.protomolt.proto.repo.spi.RepositoryException;
import ai.protomolt.proto.repo.stack.Stack;
import ai.protomolt.proto.repo.v1.BlobWrite;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v2.*;
import ai.protomolt.proto.validate.ProtoValidator;
import ai.protomolt.proto.validate.spi.ConceptSchemeCatalog;
import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import com.google.protobuf.Timestamp;
import io.grpc.Status;
import java.io.IOException;
import java.io.InputStream;
import java.time.Clock;
import java.time.Instant;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * The v2 save (requirements §5, §7, §9; change map §3 steps S1-S15). One save
 * changes the parts it lists, carries every other part forward by reference,
 * validates the composed candidate, uploads only new bytes, and commits the
 * revision, outcome and outbox event in one catalog transaction.
 * <p>
 * Parts are CORE, BLOBS and PARSED, one CHUNKS object per segmentation and one
 * EMBEDDINGS object per embedding set (requirements §5). Legacy semantic results
 * (field 13) are refused as unsupported rather than stored in CORE.
 * Explicit opaque occurrences (requirements §9) are accepted only under
 * OPAQUE_ALLOWED with the host policy enabled: each attested occurrence is
 * attributed to a producing step under an active step grant, or carried forward
 * from a previously committed occurrence byte-identically, and is never decoded.
 * <p>
 * Semantic parts are checked over the composed candidate by
 * {@link DocumentSemanticAdmission}. Carried parts are read only where that
 * needs their content (requirements §9, §15.1): a carried CORE, BLOBS or PARSED
 * part when a segmentation being verified sources text from it; a carried CHUNKS
 * part when a written embedding set binds to it (its segment IDs) or when CORE,
 * BLOBS or PARSED changes in this save (its source may be the changed text, and
 * only its content says which part that is). A carried EMBEDDINGS part is never
 * read: its binding is compared by the digests the manifest records.
 */
public final class DocumentSaves {
    static final ProtoValidator VALIDATOR = ProtoValidator.create();
    /** Rule recorded once per opaque occurrence: its payload rules were not evaluated. */
    static final String OPAQUE_NOT_EVALUATED_RULE = "protomolt.opaque/v1:payload-not-evaluated";
    static final PartSelector CORE_SELECTOR = SaveRequestParts.CORE_SELECTOR;
    static final PartSelector BLOBS_SELECTOR = SaveRequestParts.BLOBS_SELECTOR;
    /** Codec order: CORE, BLOBS, CHUNKS by segmentation ID, PARSED, EMBEDDINGS by key, IDs in unsigned UTF-8 order. */
    static final Comparator<PartSelector> CODEC_ORDER = SaveRequestParts.CODEC_ORDER;

    /**
     * Named drives and the {@link Stack} each resolves to, supporting either a fixed
     * host-wide map or dynamic per-account drive resolution backed by a drive ledger.
     */
    public static final class Drives {
        private final String defaultDrive;
        private final Map<String, Stack> stacks;
        private final BiFunction<String, String, Optional<Stack>> byAccountAndDrive;
        private final Function<String, Optional<Stack>> byStackId;
        private final Function<String, Optional<Boolean>> temporaryByStackId;

        /**
         * Creates a static drive table shared across all accounts. Static tables
         * classify their registered stacks as durable; temporary classification needs the
         * dynamic resolver backed by a drive ledger.
         *
         * @param defaultDrive the drive name used when a save request leaves {@code drive} empty
         * @param stacks the configured drive-name to {@link Stack} mappings
         */
        public Drives(String defaultDrive, Map<String, Stack> stacks) {
            this.defaultDrive = Objects.requireNonNull(defaultDrive, "defaultDrive");
            this.stacks = Map.copyOf(stacks);
            if (!this.stacks.containsKey(defaultDrive)) {
                throw new IllegalArgumentException("Default drive has no stack");
            }
            this.byAccountAndDrive = (account, drive) -> Optional.ofNullable(this.stacks.get(drive));
            this.byStackId = stackId -> this.stacks.values().stream()
                    .filter(stack -> stack.stackId().equals(stackId))
                    .findFirst();
            this.temporaryByStackId = stackId -> this.byStackId.apply(stackId).map(stack -> false);
        }

        private Drives(
                String defaultDrive,
                BiFunction<String, String, Optional<Stack>> byAccountAndDrive,
                Function<String, Optional<Stack>> byStackId) {
            this(defaultDrive, byAccountAndDrive, byStackId, stackId -> byStackId.apply(stackId)
                    .filter(stack -> stack.stackId().equals(stackId)).map(stack -> false));
        }

        private Drives(
                String defaultDrive,
                BiFunction<String, String, Optional<Stack>> byAccountAndDrive,
                Function<String, Optional<Stack>> byStackId,
                Function<String, Optional<Boolean>> temporaryByStackId) {
            if (defaultDrive == null || defaultDrive.isBlank()) {
                throw new IllegalArgumentException("Default drive must not be blank");
            }
            this.defaultDrive = defaultDrive;
            this.stacks = Map.of();
            this.byAccountAndDrive = Objects.requireNonNull(byAccountAndDrive, "byAccountAndDrive");
            this.byStackId = Objects.requireNonNull(byStackId, "byStackId");
            this.temporaryByStackId = Objects.requireNonNull(temporaryByStackId, "temporaryByStackId");
        }

        /**
         * Creates a dynamic drive resolver that resolves {@code (accountId, driveName)} on each save
         * and {@code stackId} on each read or purge. This overload declares resolved stacks
         * durable; hosts with expiring objects must supply the explicit classifier.
         *
         * @param defaultDrive the drive name used when a save request leaves {@code drive} empty
         * @param byAccountAndDrive resolves an account ID and effective drive name to a {@link Stack}
         * @param byStackId resolves a recorded stack ID to a {@link Stack}
         * @return the dynamic drive resolver
         */
        public static Drives dynamic(
                String defaultDrive,
                BiFunction<String, String, Optional<Stack>> byAccountAndDrive,
                Function<String, Optional<Stack>> byStackId) {
            return new Drives(defaultDrive, byAccountAndDrive, byStackId);
        }

        /**
         * Creates a dynamic drive resolver that also classifies recorded stacks as
         * temporary (object-expiring) or durable.
         *
         * @param defaultDrive the drive name used when a save request leaves {@code drive} empty
         * @param byAccountAndDrive resolves an account ID and effective drive name to a {@link Stack}
         * @param byStackId resolves a recorded stack ID to a {@link Stack}
         * @param temporaryByStackId resolves a recorded stack ID to whether its objects expire;
         *        an unclassified stack fails with UNAVAILABLE, without recording a save outcome
         * @return the dynamic drive resolver
         */
        public static Drives dynamic(
                String defaultDrive,
                BiFunction<String, String, Optional<Stack>> byAccountAndDrive,
                Function<String, Optional<Stack>> byStackId,
                Function<String, Optional<Boolean>> temporaryByStackId) {
            return new Drives(defaultDrive, byAccountAndDrive, byStackId, temporaryByStackId);
        }

        /**
         * Returns the default drive name used when a save request omits {@code drive}.
         *
         * @return the default drive name
         */
        public String defaultDrive() {
            return defaultDrive;
        }

        /**
         * Returns the static drive table, or an empty map when configured dynamically.
         *
         * @return the static drive map
         */
        public Map<String, Stack> stacks() {
            return stacks;
        }

        Stack resolve(String drive) {
            return resolve("", drive);
        }

        Stack resolve(String account, String drive) {
            var target = drive.isEmpty() ? defaultDrive : drive;
            try {
                return byAccountAndDrive.apply(account, target)
                        .orElseThrow(() -> malformedException("Unknown drive " + drive));
            } catch (CatalogEntries.InvalidStackIdentity invalid) {
                throw rejectionException(rejection(RejectionReason.REJECTION_REASON_VALIDATION_FAILED, invalid.getMessage()));
            }
        }

        Stack byId(String stackId) {
            return byStackId.apply(stackId)
                    .orElseThrow(() -> new AccessionException(Status.Code.UNAVAILABLE,
                            "Stack " + stackId + " is not configured on this host", null));
        }

        /**
         * Whether the given stack is temporary: its objects expire per drive
         * configuration. An unknown classification fails with UNAVAILABLE; a static
         * table explicitly classifies only its registered stacks as durable.
         *
         * @param stack the stack to classify
         * @return true when the stack's objects expire
         */
        public boolean temporary(Stack stack) {
            return temporary(stack.stackId());
        }

        boolean temporary(String stackId) {
            return temporaryByStackId.apply(stackId).orElseThrow(() -> new AccessionException(
                    Status.Code.UNAVAILABLE, "Durability of stack " + stackId + " is unavailable", null));
        }
    }

    private final Catalog catalog;
    private final Drives drives;
    private final DocumentAdmissionReservations reservations;
    private final SaveAuthorityGate authorityGate;
    private final SaveCandidateValidator validator;
    private final SaveBlobStaging blobStaging;
    private final SaveOutcomes outcomes;
    private final SaveUploadExecution uploads;

    /** A host without a schema registry: the compiled contract is the only Document version. */
    public DocumentSaves(Catalog catalog, Drives drives, DocumentSchemaAdmission.Resolver resolver,
            DocumentSchemaAdmission.Limits limits, DocumentAdmissionReservations reservations, Clock clock) {
        this(catalog, drives, resolver, limits, reservations, clock, DocumentSchemas.compiled());
    }

    /**
     * @param schemas the latest registered {@code Document} version, asked on every save
     */
    public DocumentSaves(Catalog catalog, Drives drives, DocumentSchemaAdmission.Resolver resolver,
            DocumentSchemaAdmission.Limits limits, DocumentAdmissionReservations reservations, Clock clock,
            DocumentSchemas schemas) {
        this(catalog, drives, resolver, limits, reservations, clock, schemas, false);
    }

    /** A compiled-schema host with an explicit opaque host policy. */
    public DocumentSaves(Catalog catalog, Drives drives, DocumentSchemaAdmission.Resolver resolver,
            DocumentSchemaAdmission.Limits limits, DocumentAdmissionReservations reservations, Clock clock,
            boolean opaqueAllowed) {
        this(catalog, drives, resolver, limits, reservations, clock, DocumentSchemas.compiled(), opaqueAllowed);
    }

    /**
     * @param schemas the latest registered {@code Document} version, asked on every save
     * @param opaqueAllowed host policy: attested opaque occurrences may be accessioned
     */
    public DocumentSaves(Catalog catalog, Drives drives, DocumentSchemaAdmission.Resolver resolver,
            DocumentSchemaAdmission.Limits limits, DocumentAdmissionReservations reservations, Clock clock,
            DocumentSchemas schemas, boolean opaqueAllowed) {
        this(catalog, drives, resolver, limits, reservations, clock, schemas, opaqueAllowed, ConceptSchemeCatalog.empty());
    }

    /**
     * @param schemas the latest registered {@code Document} version, asked on every save
     * @param opaqueAllowed host policy: attested opaque occurrences may be accessioned
     * @param conceptSchemes the host's mounted concept schemes, which decide the membership
     *        of every concept_schemes-bound value a save admits; with none mounted, a bound
     *        value is refused ({@code concept.unmounted})
     */
    public DocumentSaves(Catalog catalog, Drives drives, DocumentSchemaAdmission.Resolver resolver,
            DocumentSchemaAdmission.Limits limits, DocumentAdmissionReservations reservations, Clock clock,
            DocumentSchemas schemas, boolean opaqueAllowed, ConceptSchemeCatalog conceptSchemes) {
        this(catalog, drives, resolver, limits, reservations, clock, schemas, opaqueAllowed,
                asSupplier(Objects.requireNonNull(conceptSchemes, "conceptSchemes")));
    }

    /**
     * @param schemas the latest registered {@code Document} version, asked on every save
     * @param opaqueAllowed host policy: attested opaque occurrences may be accessioned
     * @param conceptSchemes supplier of the host's mounted concept schemes, sampled once per
     *        save so all {@code concept_schemes}-bound fields in one save evaluate against a
     *        single consistent snapshot
     */
    public DocumentSaves(Catalog catalog, Drives drives, DocumentSchemaAdmission.Resolver resolver,
            DocumentSchemaAdmission.Limits limits, DocumentAdmissionReservations reservations, Clock clock,
            DocumentSchemas schemas, boolean opaqueAllowed,
            Supplier<? extends ConceptSchemeCatalog> conceptSchemes) {
        this.catalog = Objects.requireNonNull(catalog);
        this.drives = Objects.requireNonNull(drives);
        this.reservations = Objects.requireNonNull(reservations);
        Objects.requireNonNull(resolver);
        Objects.requireNonNull(limits);
        Objects.requireNonNull(clock);
        Objects.requireNonNull(schemas);
        Objects.requireNonNull(conceptSchemes, "conceptSchemes");
        var authority = new WriterAuthority(catalog, DocumentSchemaRetention.retain(
                BuiltinDocumentSchema.definition(WriterGrant.getDescriptor())));
        this.authorityGate = new SaveAuthorityGate(catalog, authority, opaqueAllowed);
        var hostAdmission = new SaveCandidateValidator.HostAdmission(
                reservations, clock, conceptSchemes, authority.grantSchema().artifacts());
        this.validator = new SaveCandidateValidator(catalog, schemas, resolver, limits, hostAdmission);
        this.blobStaging = new SaveBlobStaging(drives);
        this.outcomes = new SaveOutcomes(catalog, clock);
        this.uploads = new SaveUploadExecution(catalog, drives, limits, reservations,
                new SaveUploadExecution.Collaborators(authorityGate, validator, outcomes, this::finishSave));
    }

    /** Seam for tests that need another container identity as the only registered version. */
    DocumentSaves(Catalog catalog, Drives drives, DocumentSchemaAdmission.Resolver resolver,
            DocumentSchemaAdmission.Limits limits, DocumentAdmissionReservations reservations, Clock clock,
            DocumentSchemaAdmission.Definition containerDefinition) {
        this(catalog, drives, resolver, limits, reservations, clock, () -> containerDefinition);
    }

    private static Supplier<ConceptSchemeCatalog> asSupplier(ConceptSchemeCatalog catalog) {
        return () -> catalog;
    }

    /** The committed upload response together with the verified payload digest and byte length. */
    record UploadResult(UploadDocumentResponse response, String sha256, long sizeBytes) {}

    /** Pre-validated and pre-authorized upload state ready to consume the payload stream. */
    record PreparedUpload(
            RepositoryCaller caller,
            UploadHeader header,
            SaveDocumentRequest request,
            SaveUploadExecution.TargetContext target,
            SaveUploadExecution.PayloadState payload) {}

    /** One raw blob binding of one part. */
    record BindingKey(PartSelector part, String blobId) {}

    static final class CancelledUploadException extends IOException {
        private static final long serialVersionUID = 1L;
        CancelledUploadException(String message) { super(message); }
    }

    static final class UploadMismatchException extends IOException {
        private static final long serialVersionUID = 1L;
        UploadMismatchException(String message) { super(message); }
    }

    static final class UploadProtocolException extends IOException {
        private static final long serialVersionUID = 1L;
        private final AccessionException accession;
        UploadProtocolException(AccessionException accession) {
            super(accession.getMessage(), accession);
            this.accession = accession;
        }
        AccessionException accession() { return accession; }
    }

    /**
     * Commits one unary document save.
     *
     * @param caller the authenticated repository caller
     * @param request the save request
     * @return the committed save response
     */
    public SaveDocumentResponse save(RepositoryCaller caller, SaveDocumentRequest request) {
        return guarded(() -> saveChecked(caller, request));
    }

    /**
     * Streams a raw blob or an encoded part fragment and commits the save in one
     * accession operation (requirements §11).
     *
     * @param caller the authenticated repository caller
     * @param header the upload header carrying the save request and payload selector
     * @param body the payload stream
     * @return the committed upload response
     */
    public UploadDocumentResponse upload(RepositoryCaller caller, UploadHeader header, InputStream body) {
        return uploadResult(caller, header, body, () -> false).response();
    }

    UploadResult uploadResult(RepositoryCaller caller, UploadHeader header, InputStream body, BooleanSupplier cancelled) {
        Objects.requireNonNull(body, "body");
        Objects.requireNonNull(cancelled, "cancelled");
        var prepared = precheckUpload(caller, header);
        if (header.hasStreamed() && header.getStreamed().getCoreInTrailer()) {
            throw malformedException("This upload surface carries no UploadTrailer");
        }
        return executeUpload(prepared, body, cancelled, () -> null, () -> !cancelled.getAsBoolean());
    }

    PreparedUpload precheckUpload(RepositoryCaller caller, UploadHeader header) {
        return guarded(() -> uploads.precheck(caller, header));
    }

    Optional<SaveDocumentResponse> headerReplay(PreparedUpload prepared) {
        return uploads.headerReplay(prepared);
    }

    PreparedUpload withTrailer(PreparedUpload prepared, UploadTrailer trailer, boolean admit) {
        return uploads.withTrailer(prepared, trailer, admit);
    }

    UploadResult executeUpload(
            PreparedUpload prepared,
            InputStream body,
            BooleanSupplier cancelled,
            Supplier<UploadTrailer> trailer,
            BooleanSupplier commit) {
        return uploads.execute(prepared, body, cancelled, trailer, commit);
    }

    Optional<DocumentSecurity> intakeRevisionSecurity(
            RepositoryCaller caller, String accountId, String datasourceId, String docId, long revision) {
        return guarded(() -> authorityGate.intakeRevisionSecurity(
                caller, SaveRequestParts.intakeAddress(accountId, datasourceId, docId), revision));
    }

    static <T> T guarded(Supplier<T> call) {
        try {
            return call.get();
        } catch (CatalogDataLoss loss) {
            throw new AccessionException(Status.Code.DATA_LOSS, loss.getMessage(), null, loss);
        } catch (CatalogException failure) {
            if (failure.unavailable()) {
                throw new AccessionException(Status.Code.UNAVAILABLE, "Catalog unavailable", null, failure);
            }
            throw failure;
        } catch (RepositoryException failure) {
            throw DocumentReads.translate(failure);
        }
    }

    private SaveDocumentResponse saveChecked(RepositoryCaller caller, SaveDocumentRequest request) {
        var structure = VALIDATOR.validate(request);
        if (!structure.valid()) {
            throw malformedException("Invalid save request: " + structure.violations().getFirst());
        }
        SaveRequestParts.requireNoUnknownCommandFields(request);
        DocumentReads.requireBinding(caller);
        var writes = SaveRequestParts.selectors(request);
        var document = SaveRequestParts.normalizedDocument(request);
        var container = validator.latestContainer();
        var address = SaveRequestParts.resolveAddress(request, document);
        var account = address.getAccountId();
        DocumentReads.requireAccount(caller, account);

        var split = SaveRequestParts.splitUnary(document, container.documentType(), writes);
        long bufferedBytes = 0;
        for (var fragment : split.storedFragments().values()) {
            bufferedBytes += fragment.size();
        }
        for (var raw : split.rawBlobs()) {
            bufferedBytes += raw.data().size();
        }
        try (var reserved = reservations.reserve(bufferedBytes)) {
            Objects.requireNonNull(reserved, "reservation lease");
            drives.resolve(account, request.getDrive());
            var contents = new HashMap<Integer, SaveIntents.Content>();
            for (int index = 0; index < request.getWritesCount(); index++) {
                var write = request.getWrites(index);
                if (write.getAction() != WriteAction.WRITE_ACTION_PUT) {
                    continue;
                }
                var bytes = split.fragments().get(write.getSelector());
                contents.put(index, new SaveIntents.Content(sha256(bytes), bytes.size()));
            }
            var intentSha = SaveIntents.sha256(SaveIntents.intent(request, address, contents));
            var recorded = catalog.outcome(account, request.getOperationId());
            if (recorded.isPresent()) {
                return outcomes.replay(caller, request, intentSha, recorded.get());
            }
            var current = catalog.current(address);
            if (!request.getExpected().hasNone() && current.isEmpty()) {
                return outcomes.conflict(caller, request, intentSha, address);
            }
            var writeAuth = authorityGate.authorizeUnary(caller, request, address, document, current);
            var attempt = new SaveOutcomes.Attempt(caller, request, address, intentSha, writeAuth.authorized());
            var staged = new SaveUploadExecution.StagedFragments(
                    split.storedFragments(), split.storedBlobBag(), split.rawBlobs(), List.of());
            return finishSave(new SaveUploadExecution.FinishContext(attempt, container, writes, writeAuth, staged));
        }
    }

    private SaveDocumentResponse finishSave(SaveUploadExecution.FinishContext ctx) {
        var attempt = ctx.attempt();
        var caller = attempt.caller();
        var request = attempt.request();
        var address = attempt.address();
        var account = address.getAccountId();
        var current = ctx.writeAuth().baseState().current();
        var base = ctx.writeAuth().baseState().base();
        long currentRevision = current.map(CatalogRecords.Current::revision).orElse(0L);
        if (request.getExpected().hasNone() ? current.isPresent() : currentRevision != request.getExpected().getRevision()) {
            return outcomes.conflict(caller, request, attempt.intentSha(), address);
        }
        var staged = ctx.staged();
        var carriedBlobs = SaveBlobStaging.carriedBlobs(
                staged.storedBlobBag(), staged.rawBlobs(), staged.preUploadedBlobs(), base);
        var opaquePlan = authorityGate.resolveOpaqueAttestations(caller, request, account, attempt.authorized());
        if (opaquePlan.rejection() != null) {
            return outcomes.reject(attempt, opaquePlan.rejection());
        }
        if (!opaquePlan.authorized().equals(attempt.authorized())) {
            attempt = new SaveOutcomes.Attempt(caller, request, address, attempt.intentSha(), opaquePlan.authorized());
        }
        long revision = currentRevision + 1;
        var composed = SaveAuthorityGate.ComposedCandidate.fromBase(base);
        var sourceRejection = authorityGate.composeSourcesAndLineage(
                caller, request, account, revision, new SaveAuthorityGate.OpaqueComposition(composed, opaquePlan));
        if (sourceRejection.isPresent()) {
            return outcomes.reject(attempt, sourceRejection.get());
        }
        SaveRequestParts.applyWriteActions(request, revision, staged.storedFragments(), composed);
        authorityGate.checkCarriedProcessAuthority(caller, base, composed.carried());

        var sourcedBytes = new LinkedHashMap<PartSelector, ByteString>();
        for (var entry : composed.sourced().entrySet()) {
            sourcedBytes.put(entry.getKey(), blobStaging.readVerified(entry.getValue()));
        }
        var semanticRejection = blobStaging.validateSemantic(new SaveBlobStaging.SemanticInput(
                ctx.container().documentType(), composed.parts(), ctx.writes(), staged.storedFragments(), sourcedBytes));
        if (semanticRejection.isPresent()) {
            return outcomes.reject(attempt, semanticRejection.get());
        }
        var typed = validator.admitTyped(
                new SaveCandidateValidator.TypedInput(request, address, ctx.container(), base, ctx.writeAuth().ownership()),
                new SaveCandidateValidator.TypedSources(
                        staged.storedFragments(), sourcedBytes, opaquePlan.resolved(), composed.carried()));
        if (typed.rejection() != null) {
            return outcomes.reject(attempt, typed.rejection());
        }
        var opaqueVerdict = authorityGate.reconcileOpaque(
                opaquePlan, base, composed, typed.admitted().opaque(), typed.validation());
        if (opaqueVerdict.isPresent()) {
            return outcomes.reject(attempt, opaqueVerdict.get());
        }
        var linkAndConceptRejection = validator.validateLinksAndConcepts(caller, account, typed.admitted());
        if (linkAndConceptRejection.isPresent()) {
            return outcomes.reject(attempt, linkAndConceptRejection.get());
        }
        return stageAndCommit(ctx, attempt, base, composed,
                new ValidatedSave(currentRevision, typed, sourcedBytes, carriedBlobs, opaquePlan.sourceRefs()));
    }

    private record ValidatedSave(
            long currentRevision,
            SaveCandidateValidator.TypedResult typed,
            Map<PartSelector, ByteString> sourcedBytes,
            List<BlobObjectRef> carriedBlobs,
            List<StackRef> opaqueSourceRefs) {}

    private SaveDocumentResponse stageAndCommit(
            SaveUploadExecution.FinishContext ctx,
            SaveOutcomes.Attempt attempt,
            Optional<StoredManifest> base,
            SaveAuthorityGate.ComposedCandidate composed,
            ValidatedSave validated) {
        var request = attempt.request();
        var account = attempt.address().getAccountId();
        var staged = ctx.staged();
        var blobInputs = new SaveBlobStaging.BlobInputs(
                staged.storedFragments(), staged.storedBlobBag(), staged.rawBlobs(),
                staged.preUploadedBlobs(), validated.carriedBlobs());
        var promotionCheck = blobStaging.checkPromotionTarget(request, account, staged.preUploadedBlobs());
        if (promotionCheck.rejection() != null) {
            return outcomes.rejectWithUploadCleanup(
                    attempt, promotionCheck.resolvedStack(), staged.preUploadedBlobs(), promotionCheck.rejection());
        }
        if (request.getUnchanged() == UnchangedPolicy.UNCHANGED_POLICY_RECORD_OUTCOME
                && SaveBlobStaging.unchanged(request, base, blobInputs)) {
            return outcomes.recordUnchanged(attempt, base.orElseThrow());
        }
        var durabilityCheck = blobStaging.checkInheritedDurability(
                request, account, promotionCheck, composed.parts(), validated.carriedBlobs());
        if (durabilityCheck.rejection() != null) {
            return outcomes.rejectWithUploadCleanup(
                    attempt, durabilityCheck.resolvedStack(), staged.preUploadedBlobs(), durabilityCheck.rejection());
        }
        var stagedObjects = blobStaging.stageObjects(request, durabilityCheck.resolvedStack(), base, composed,
                new SaveBlobStaging.StagingExtras(blobInputs, validated.opaqueSourceRefs()));
        var ordered = composed.parts().values().stream()
                .sorted((left, right) -> CODEC_ORDER.compare(left.getEntry().getSelector(), right.getEntry().getSelector()))
                .toList();
        var typed = validated.typed();
        SaveCandidateValidator.finalizeValidation(
                ordered, composed.carried(), base, typed.admitted().fragmentSchema(), typed.validation());
        attempt.authorized().grant().ifPresent(typed.validation()::setWriterGrant);
        attempt.authorized().process().ifPresent(typed.validation()::setProcessAuthority);
        var builtValidation = typed.validation().build();
        var coreBytes = ctx.writes().get(CORE_SELECTOR) == WriteAction.WRITE_ACTION_PUT
                ? staged.storedFragments().get(CORE_SELECTOR)
                : validated.sourcedBytes().get(CORE_SELECTOR);
        var plan = new SaveOutcomes.RevisionPlan(
                validated.currentRevision(), typed.ownership(), builtValidation, composed.parts(), composed.kinds());
        var payload = new SaveOutcomes.CommitPayload(
                ordered, composed.newBindings(), stagedObjects.newObjects(),
                stagedObjects.carriedObjects(), typed.admitted().artifacts());
        return outcomes.commitRevision(attempt, plan, payload, () -> SaveCandidateValidator.projectLookup(
                coreBytes, ctx.container().documentType(), builtValidation, typed.admitted()));
    }

    static StoredPartEntry stampNewWrites(
            StoredPartEntry part, long revision, BlobWrite written, Set<BindingKey> newBindings) {
        return SaveOutcomes.stampNewWrites(part, revision, written, newBindings);
    }

    static void requireNoUnknownCommandFields(Message root) {
        SaveRequestParts.requireNoUnknownCommandFields(root);
    }

    static List<CatalogRecords.ConceptTag> conceptRows(List<DocumentConcepts.Tag> tags) {
        return SaveCandidateValidator.conceptRows(tags);
    }

    static DocumentLookup admittedLookup(DocumentLookup lookup, RevisionValidation validation) {
        return SaveCandidateValidator.admittedLookup(lookup, validation);
    }

    static void requireGrantEvidenceIntact(WriterGrantEvidence evidence) {
        SaveAuthorityGate.requireGrantEvidenceIntact(evidence);
    }

    static Accession recordedAccession(RecordedOutcome outcome) {
        return SaveOutcomes.recordedAccession(outcome);
    }

    static AccessionException aborted(NodeAddress address, ExpectedRevision expected, long current, boolean tombstone) {
        return SaveOutcomes.aborted(address, expected, current, tombstone);
    }

    static AccessionException rejectionException(SaveRejection rejection) {
        return SaveOutcomes.rejectionException(rejection);
    }

    static SaveRejection rejection(RejectionReason reason, String message) {
        return SaveOutcomes.rejection(reason, message);
    }

    static SaveRejection malformed(String message) {
        return SaveOutcomes.malformed(message);
    }

    static AccessionException malformedException(String message) {
        return SaveOutcomes.malformedException(message);
    }

    static ai.protomolt.proto.repo.v1.DocumentPart v1(DocumentPart part) {
        return SaveRequestParts.v1(part);
    }

    static DocumentCandidateAdmission.Fragment fragment(PartSelector selector, ByteString bytes) {
        return SaveRequestParts.fragment(selector, bytes);
    }

    static String describe(PartSelector selector) {
        return SaveRequestParts.describe(selector);
    }

    static String eventId(NodeAddress address, long revision) {
        return SaveOutcomes.eventId(address, revision);
    }

    static String sha256(ByteString bytes) {
        return SaveOutcomes.sha256(bytes);
    }

    static Timestamp timestamp(Instant instant) {
        return SaveOutcomes.timestamp(instant);
    }
}
