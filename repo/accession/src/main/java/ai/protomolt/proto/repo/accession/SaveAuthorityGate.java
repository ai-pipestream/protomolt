package ai.protomolt.proto.repo.accession;

import ai.protomolt.proto.repo.admission.DocumentCandidateAdmission;
import ai.protomolt.proto.repo.catalog.Catalog;
import ai.protomolt.proto.repo.catalog.CatalogRecords;
import ai.protomolt.proto.repo.spi.DocumentAccessPolicy;
import ai.protomolt.proto.repo.spi.RepositoryCaller;
import ai.protomolt.proto.repo.v1.Access;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v1.WriteProvenance;
import ai.protomolt.proto.repo.v2.*;
import com.google.protobuf.InvalidProtocolBufferException;
import io.grpc.Status;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Enforces document ownership invariants, ACL write gates, writer-grant authorization,
 * source and lineage readability, opaque attestation verification, and retained writer
 * grant snapshot integrity.
 */
final class SaveAuthorityGate {
    private final Catalog catalog;
    private final WriterAuthority authority;
    private final boolean opaqueAllowed;

    /**
     * Creates an authority gate over the catalog, writer-grant evaluator, and host opaque policy.
     *
     * @param catalog the repository catalog
     * @param authority the writer-grant authority evaluator
     * @param opaqueAllowed whether the host allows attested opaque occurrences
     */
    SaveAuthorityGate(Catalog catalog, WriterAuthority authority, boolean opaqueAllowed) {
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.authority = Objects.requireNonNull(authority, "authority");
        this.opaqueAllowed = opaqueAllowed;
    }

    /** Current revision pointer and loaded manifest for an existing target document. */
    record BaseState(Optional<CatalogRecords.Current> current, Optional<StoredManifest> base) {
        static BaseState empty() {
            return new BaseState(Optional.empty(), Optional.empty());
        }
    }

    /** Resolved base state, target ownership context, and verified writer authorization. */
    record AuthorizedWrite(BaseState baseState, OwnershipContext ownership, WriterAuthority.Authorized authorized) {}

    /** One opaque attestation after producer step-grant or carried-source verification. */
    record ResolvedOpaque(
            OpaqueAttestation attestation,
            WriteProvenance owner,
            WriterGrantEvidence grant,
            Optional<OpaqueOccurrence> original) {}

    /** Pre-composition opaque verification state or a recorded rejection. */
    record OpaquePlan(
            boolean opaqueMode,
            WriterAuthority.Authorized authorized,
            Map<OccurrenceLocator, ResolvedOpaque> resolved,
            List<StackRef> sourceRefs,
            SaveOutcomes.Rejection rejection) {}

    /** Mutable part composition state accumulated across carried, sourced, and written parts. */
    record ComposedCandidate(
            Map<PartSelector, StoredPartEntry> parts,
            Set<PartSelector> carried,
            Map<PartSelector, ChangeKind> kinds,
            Map<PartSelector, StackRef> sourced,
            Set<DocumentSaves.BindingKey> newBindings) {
        static ComposedCandidate fromBase(Optional<StoredManifest> base) {
            var parts = new LinkedHashMap<PartSelector, StoredPartEntry>();
            base.ifPresent(stored -> stored.getPartsList()
                    .forEach(part -> parts.put(part.getEntry().getSelector(), part)));
            return new ComposedCandidate(parts, new HashSet<>(parts.keySet()),
                    new LinkedHashMap<>(), new LinkedHashMap<>(), new HashSet<>());
        }
    }

    /** Pairs mutable candidate composition with the resolved opaque plan during source assembly. */
    record OpaqueComposition(ComposedCandidate composed, OpaquePlan opaquePlan) {}

    private record AttestationAccumulator(List<String> grantIds, List<StackRef> sourceRefs) {}

    private static final class OpaqueRefusal extends RuntimeException {
        private static final long serialVersionUID = 1L;
        private final RejectionReason reason;

        OpaqueRefusal(RejectionReason reason, String message) {
            super(message);
            this.reason = reason;
        }
    }

    WriterAuthority writerAuthority() {
        return authority;
    }

    /** Loads the security rules of an exact intake revision when the caller belongs to its account. */
    Optional<DocumentSecurity> intakeRevisionSecurity(RepositoryCaller caller, NodeAddress address, long revision) {
        DocumentReads.requireAccount(caller, address.getAccountId());
        return catalog.manifest(address, revision).map(StoredManifest::getOwnership)
                .filter(OwnershipContext::hasSecurity).map(OwnershipContext::getSecurity);
    }

    /** Verifies read or rejection access when an upload header encounters a pre-existing outcome. */
    void verifyUploadRecordedAccess(RepositoryCaller caller, CatalogRecords.Outcome recorded) {
        if (recorded.outcome().hasRejection()) {
            RejectionAccess.require(catalog, caller, recorded);
            return;
        }
        var outcomeAddress = SaveOutcomes.recordedAccession(recorded.outcome()).getAddress();
        var current = catalog.current(outcomeAddress).flatMap(state -> catalog.manifest(outcomeAddress, state.revision()));
        if (current.isEmpty() || !DocumentReads.canRead(caller, outcomeAddress, current.get().getOwnership())) {
            throw new AccessionException(Status.Code.PERMISSION_DENIED, "The caller may not read this document", null);
        }
    }

    /** Authorizes a unary save against the loaded current revision pointer. */
    AuthorizedWrite authorizeUnary(
            RepositoryCaller caller,
            SaveDocumentRequest request,
            NodeAddress address,
            Document document,
            Optional<CatalogRecords.Current> current) {
        var account = address.getAccountId();
        boolean creating = request.getExpected().hasNone();
        var base = loadBaseManifest(address, current);
        requireWriteAcl(caller, account, base);
        var ownership = ownership(document, address, base, hasCorePut(request));
        requireOwnerMatches(request.getOwner(), ownership);
        var authorized = authority.authorize(caller, request.getOwner(), account, connectorOf(ownership), creating);
        if (caller.processAuthority() && (request.getValidationMode() == ValidationMode.VALIDATION_MODE_OPAQUE_ALLOWED
                || request.getOpaqueAttestationsCount() > 0)) {
            throw WriterAuthority.denied("Process authority may not save opaque content");
        }
        return new AuthorizedWrite(new BaseState(current, base), ownership, authorized);
    }

    /** Authorizes an upload header and checks expected-revision preconditions before streaming. */
    AuthorizedWrite authorizeUploadHeader(
            RepositoryCaller caller,
            UploadHeader header,
            NodeAddress address,
            Document document,
            PartSelector streamedPart) {
        var request = header.getSave();
        var account = address.getAccountId();
        var current = catalog.current(address);
        boolean creating = request.getExpected().hasNone();
        var base = loadBaseManifest(address, current);
        requireWriteAcl(caller, account, base);

        final OwnershipContext ownership;
        final WriterAuthority.Authorized authorized;
        if (header.hasBlobId() || !SaveRequestParts.CORE_SELECTOR.equals(streamedPart)) {
            ownership = ownership(document, address, base, hasCorePut(request));
            requireOwnerMatches(request.getOwner(), ownership);
            authorized = authority.authorize(caller, request.getOwner(), account, connectorOf(ownership), creating);
        } else if (base.isPresent()) {
            ownership = base.get().getOwnership();
            requireOwnerMatches(request.getOwner(), ownership);
            authorized = authority.authorize(caller, request.getOwner(), account, connectorOf(ownership), false);
        } else {
            ownership = document.hasOwnership() ? ownership(document, address, base, true) : null;
            if (ownership != null) {
                requireOwnerMatches(request.getOwner(), ownership);
            }
            authorized = authority.authorize(caller, request.getOwner(), account, preStreamedConnector(request, ownership), true);
        }
        if (caller.processAuthority() && request.getOpaqueAttestationsCount() > 0) {
            throw WriterAuthority.denied("Process authority may not attest opaque content");
        }
        long currentRevision = current.map(CatalogRecords.Current::revision).orElse(0L);
        if ((!creating && current.isEmpty())
                || (creating ? current.isPresent() : currentRevision != request.getExpected().getRevision())) {
            throw SaveOutcomes.aborted(address, request.getExpected(), currentRevision,
                    current.map(CatalogRecords.Current::tombstone).orElse(false));
        }
        return new AuthorizedWrite(new BaseState(current, base), ownership, authorized);
    }

    /** Re-verifies ownership equality and writer authority for a CORE document delivered in a trailer. */
    AuthorizedWrite authorizeTrailer(
            RepositoryCaller caller,
            SaveDocumentRequest request,
            NodeAddress address,
            Document document,
            AuthorizedWrite previous) {
        var ownership = ownership(document, address, previous.baseState().base(), true);
        if (!ownership.equals(previous.ownership())) {
            throw SaveOutcomes.malformedException("The upload trailer changes the document's ownership");
        }
        requireOwnerMatches(request.getOwner(), ownership);
        var authorized = authority.authorize(caller, request.getOwner(), address.getAccountId(),
                connectorOf(ownership), request.getExpected().hasNone());
        return new AuthorizedWrite(previous.baseState(), ownership, authorized);
    }

    /** Authorizes ownership and writer grants once a streamed CORE fragment has been parsed. */
    AuthorizedWrite authorizeStreamedCore(
            RepositoryCaller caller,
            SaveDocumentRequest request,
            NodeAddress address,
            Document parsedFragment,
            BaseState baseState) {
        var ownership = ownership(parsedFragment, address, baseState.base(), true);
        requireOwnerMatches(request.getOwner(), ownership);
        var authorized = authority.authorize(caller, request.getOwner(), address.getAccountId(),
                connectorOf(ownership), request.getExpected().hasNone());
        return new AuthorizedWrite(baseState, ownership, authorized);
    }

    private static boolean hasCorePut(SaveDocumentRequest request) {
        return request.getWritesList().stream().anyMatch(w -> w.getSelector().equals(SaveRequestParts.CORE_SELECTOR)
                && w.getAction() == WriteAction.WRITE_ACTION_PUT);
    }

    private static Optional<String> connectorOf(OwnershipContext ownership) {
        return ownership.hasConnectorId() ? Optional.of(ownership.getConnectorId()) : Optional.empty();
    }

    private static Optional<String> preStreamedConnector(SaveDocumentRequest request, OwnershipContext ownership) {
        if (ownership != null && ownership.hasConnectorId()) {
            return Optional.of(ownership.getConnectorId());
        }
        if (request.getOwner().hasIntake() && request.getOwner().getIntake().hasConnectorId()) {
            return Optional.of(request.getOwner().getIntake().getConnectorId());
        }
        return Optional.empty();
    }

    private Optional<StoredManifest> loadBaseManifest(NodeAddress address, Optional<CatalogRecords.Current> current) {
        return current.map(state -> catalog.manifest(address, state.revision())
                .orElseThrow(() -> new IllegalStateException("Current revision has no manifest")));
    }

    private static void requireWriteAcl(RepositoryCaller caller, String account, Optional<StoredManifest> base) {
        if (base.isPresent() && !DocumentAccessPolicy.allows(
                caller, account, base.get().getOwnership().getSecurity(), null, Access.ACCESS_WRITE)) {
            throw WriterAuthority.denied("The caller may not write this document");
        }
    }

    /** Verifies host opaque policy and resolves all explicit opaque attestations on the request. */
    OpaquePlan resolveOpaqueAttestations(
            RepositoryCaller caller,
            SaveDocumentRequest request,
            String account,
            WriterAuthority.Authorized authorized) {
        boolean opaqueMode = request.getValidationMode() == ValidationMode.VALIDATION_MODE_OPAQUE_ALLOWED;
        if (opaqueMode && !opaqueAllowed) {
            return new OpaquePlan(true, authorized, Map.of(), List.of(), SaveOutcomes.Rejection.of(
                    RejectionReason.REJECTION_REASON_OPAQUE_NOT_ALLOWED, "Host policy does not allow opaque content"));
        }
        var resolvedOpaque = new LinkedHashMap<OccurrenceLocator, ResolvedOpaque>();
        var opaqueSourceRefs = new ArrayList<StackRef>();
        var updatedAuthorized = authorized;
        if (opaqueMode) {
            var accumulator = new AttestationAccumulator(new ArrayList<>(authorized.grantIds()), opaqueSourceRefs);
            try {
                for (var attestation : request.getOpaqueAttestationsList()) {
                    var resolved = resolveAttestation(caller, request, account, attestation, accumulator);
                    if (resolvedOpaque.putIfAbsent(attestation.getOccurrence(), resolved) != null) {
                        throw SaveOutcomes.malformedException("Duplicate opaque attestation occurrence");
                    }
                }
            } catch (OpaqueRefusal refusal) {
                return new OpaquePlan(true, authorized, Map.of(), List.of(),
                        SaveOutcomes.Rejection.of(refusal.reason, refusal.getMessage()));
            }
            if (!accumulator.grantIds().equals(authorized.grantIds())) {
                updatedAuthorized = new WriterAuthority.Authorized(authorized.grant(), authorized.process(),
                        List.copyOf(accumulator.grantIds()), authorized.credential());
            }
        }
        return new OpaquePlan(opaqueMode, updatedAuthorized, resolvedOpaque, opaqueSourceRefs, null);
    }

    /** Composes sourced parts and verifies lineage readability under the current-ownership read gate. */
    Optional<SaveOutcomes.Rejection> composeSourcesAndLineage(
            RepositoryCaller caller,
            SaveDocumentRequest request,
            String account,
            long revision,
            OpaqueComposition opaqueComposition) {
        var composed = opaqueComposition.composed();
        var opaquePlan = opaqueComposition.opaquePlan();
        for (var source : request.getSourcesList()) {
            var selector = source.getSelector();
            var from = readableSource(caller, account, source.getFromAddress(), source.getFromRevision());
            if (from.isEmpty()) {
                return Optional.of(SaveOutcomes.Rejection.of(RejectionReason.REJECTION_REASON_SOURCE_NOT_FOUND,
                        "Source revision " + source.getFromRevision() + " is not readable"));
            }
            var entry = from.get().getPartsList().stream()
                    .filter(p -> p.getEntry().getSelector().equals(selector)).findFirst();
            if (entry.isEmpty()) {
                return Optional.of(SaveOutcomes.Rejection.of(RejectionReason.REJECTION_REASON_SOURCE_NOT_FOUND,
                        "Source revision has no " + SaveRequestParts.describe(selector) + " part"));
            }
            var opaqueRejection = carrySourcedOpaque(caller, source, from.get(), selector, opaquePlan);
            if (opaqueRejection.isPresent()) {
                return opaqueRejection;
            }
            var copied = entry.get().toBuilder();
            copied.getEntryBuilder().setWrittenInRevision(revision).setOwner(request.getOwner())
                    .clearContentIncluded().clearWrittenAt();
            for (int index = 0; index < copied.getBlobRefsCount(); index++) {
                copied.getBlobRefsBuilder(index).clearWritten();
                composed.newBindings().add(new DocumentSaves.BindingKey(selector, copied.getBlobRefs(index).getBlobId()));
            }
            composed.parts().put(selector, copied.build());
            composed.carried().remove(selector);
            if (entry.get().hasRef()) {
                composed.sourced().put(selector, entry.get().getRef());
            }
            composed.kinds().put(selector, ChangeKind.CHANGE_KIND_SOURCED);
        }
        for (var lineage : request.getDerivedFromList()) {
            if (readableSource(caller, account, lineage.getAddress(), lineage.getRevision()).isEmpty()) {
                return Optional.of(SaveOutcomes.Rejection.of(RejectionReason.REJECTION_REASON_SOURCE_NOT_FOUND,
                        "Lineage revision " + lineage.getRevision() + " is not readable"));
            }
        }
        return Optional.empty();
    }

    private Optional<SaveOutcomes.Rejection> carrySourcedOpaque(
            RepositoryCaller caller,
            PartSource source,
            StoredManifest fromManifest,
            PartSelector selector,
            OpaquePlan opaquePlan) {
        var sourcedOpaque = fromManifest.getValidation().getOpaqueOccurrencesList().stream()
                .filter(occurrence -> occurrence.getOccurrence().getPart().equals(selector)).toList();
        if (!sourcedOpaque.isEmpty() && caller.processAuthority()) {
            throw WriterAuthority.denied("Process authority may not save opaque content");
        }
        if (!sourcedOpaque.isEmpty() && !(opaquePlan.opaqueMode() && opaqueAllowed)) {
            return Optional.of(SaveOutcomes.Rejection.of(RejectionReason.REJECTION_REASON_OPAQUE_NOT_ALLOWED,
                    "Host policy does not allow opaque content"));
        }
        for (var original : sourcedOpaque) {
            requireGrantEvidenceIntact(original.getWriterGrant());
            var sourceRev = SourceRevision.newBuilder()
                    .setAddress(source.getFromAddress()).setRevision(source.getFromRevision());
            var synthesized = OpaqueAttestation.newBuilder()
                    .setOccurrence(original.getOccurrence()).setTypeUrl(original.getTypeUrl())
                    .setOwner(original.getOwner())
                    .setCarriedFrom(OpaqueSource.newBuilder().setSource(sourceRev).setOccurrence(original.getOccurrence()))
                    .build();
            opaquePlan.resolved().putIfAbsent(original.getOccurrence(),
                    new ResolvedOpaque(synthesized, original.getOwner(), original.getWriterGrant(), Optional.of(original)));
        }
        return Optional.empty();
    }

    /** Refuses process-authority saves that would carry forward opaque parts from the base revision. */
    void checkCarriedProcessAuthority(RepositoryCaller caller, Optional<StoredManifest> base, Set<PartSelector> carried) {
        if (caller.processAuthority() && base.isPresent() && base.get().getValidation().getOpaqueOccurrencesList().stream()
                .anyMatch(occurrence -> carried.contains(occurrence.getOccurrence().getPart()))) {
            throw WriterAuthority.denied("Process authority may not save opaque content");
        }
    }

    /** Reconciles admitted and carried opaque occurrences and stamps part-level opaque flags. */
    Optional<SaveOutcomes.Rejection> reconcileOpaque(
            OpaquePlan opaquePlan,
            Optional<StoredManifest> base,
            ComposedCandidate composed,
            List<DocumentCandidateAdmission.OpaqueFound> admissionOpaque,
            RevisionValidation.Builder validation) {
        var allOpaque = new ArrayList<OpaqueOccurrence>();
        try {
            var foundByLocator = new HashMap<OccurrenceLocator, DocumentCandidateAdmission.OpaqueFound>();
            for (var found : admissionOpaque) {
                foundByLocator.put(OccurrenceLocator.newBuilder()
                        .setPart(PartSelector.newBuilder().setPart(SaveRequestParts.v2(found.part())))
                        .addAllSteps(found.steps()).build(), found);
            }
            for (var entry : opaquePlan.resolved().entrySet()) {
                var found = foundByLocator.remove(entry.getKey());
                if (found == null) {
                    throw new OpaqueRefusal(RejectionReason.REJECTION_REASON_OPAQUE_UNOWNED,
                            "Attested opaque occurrence is not present in the candidate");
                }
                var resolved = entry.getValue();
                if (resolved.original().isPresent()) {
                    var original = resolved.original().get();
                    if (!found.typeUrl().equals(original.getTypeUrl()) || !found.sha256().equals(original.getSha256())
                            || found.length() != original.getLength()) {
                        throw new OpaqueRefusal(RejectionReason.REJECTION_REASON_OPAQUE_UNOWNED,
                                "Carried opaque bytes differ from their committed source");
                    }
                }
                var occurrence = OpaqueOccurrence.newBuilder().setOccurrence(entry.getKey())
                        .setTypeUrl(found.typeUrl()).setSha256(found.sha256()).setLength(found.length())
                        .setOwner(resolved.owner()).setWriterGrant(resolved.grant());
                if (resolved.attestation().hasCarriedFrom()) {
                    occurrence.setCarriedFrom(resolved.attestation().getCarriedFrom());
                }
                allOpaque.add(occurrence.build());
            }
        } catch (OpaqueRefusal refusal) {
            return Optional.of(SaveOutcomes.Rejection.of(refusal.reason, refusal.getMessage()));
        }
        var carriedOpaque = base.map(stored -> stored.getValidation().getOpaqueOccurrencesList().stream()
                .filter(occurrence -> composed.carried().contains(occurrence.getOccurrence().getPart())).toList())
                .orElse(List.of());
        carriedOpaque.forEach(occurrence -> requireGrantEvidenceIntact(occurrence.getWriterGrant()));
        if (!carriedOpaque.isEmpty() && !(opaquePlan.opaqueMode() && opaqueAllowed)) {
            return Optional.of(SaveOutcomes.Rejection.of(RejectionReason.REJECTION_REASON_OPAQUE_NOT_ALLOWED,
                    "Host policy does not allow opaque content"));
        }
        allOpaque.addAll(carriedOpaque);
        if (!allOpaque.isEmpty()) {
            applyOpaqueValidation(allOpaque, composed.parts(), validation);
        }
        return Optional.empty();
    }

    private static void applyOpaqueValidation(
            List<OpaqueOccurrence> allOpaque,
            Map<PartSelector, StoredPartEntry> parts,
            RevisionValidation.Builder validation) {
        validation.setStatus(ValidationStatus.VALIDATION_STATUS_OPAQUE_ACCEPTED);
        var opaqueParts = new HashSet<PartSelector>();
        for (var occurrence : allOpaque) {
            validation.addOpaqueOccurrences(occurrence);
            validation.addRuleResults(RuleResult.newBuilder()
                    .setRuleId(DocumentSaves.OPAQUE_NOT_EVALUATED_RULE)
                    .setState(RuleResultState.RULE_RESULT_STATE_NOT_EVALUATED));
            opaqueParts.add(occurrence.getOccurrence().getPart());
        }
        for (var part : List.copyOf(parts.keySet())) {
            var rebuilt = parts.get(part).toBuilder();
            rebuilt.getEntryBuilder().setOpaque(opaqueParts.contains(part));
            parts.put(part, rebuilt.build());
        }
    }

    private Optional<StoredManifest> readableSource(
            RepositoryCaller caller, String account, NodeAddress sourceAddress, long revision) {
        if (!sourceAddress.getAccountId().equals(account)) {
            return Optional.empty();
        }
        var current = catalog.current(sourceAddress).flatMap(state -> catalog.manifest(sourceAddress, state.revision()));
        if (current.isEmpty() || current.get().getTombstone()
                || !DocumentReads.canRead(caller, sourceAddress, current.get().getOwnership())) {
            return Optional.empty();
        }
        var target = revision == current.get().getRevision() ? current : catalog.manifest(sourceAddress, revision);
        return target.filter(manifest -> !manifest.getTombstone());
    }

    private ResolvedOpaque resolveAttestation(
            RepositoryCaller caller,
            SaveDocumentRequest request,
            String account,
            OpaqueAttestation attestation,
            AttestationAccumulator accumulator) {
        if (attestation.hasCarriedFrom()) {
            return resolveCarriedAttestation(caller, account, attestation, accumulator.sourceRefs());
        }
        if (!request.getExpected().hasNone()) {
            throw new OpaqueRefusal(RejectionReason.REJECTION_REASON_OPAQUE_UNOWNED,
                    "New opaque content may only be produced when a document is created");
        }
        WriteProvenance owner = attestation.hasOwner() ? attestation.getOwner()
                : request.getOwner().hasStep() ? request.getOwner().getStep() : null;
        if (owner == null) {
            throw new OpaqueRefusal(RejectionReason.REJECTION_REASON_OPAQUE_UNOWNED,
                    "Opaque content needs a producing step owner");
        }
        var producer = authority.authorizeOpaqueProducer(caller, owner, account, attestation.getTypeUrl())
                .orElseThrow(() -> new OpaqueRefusal(RejectionReason.REJECTION_REASON_OPAQUE_UNOWNED,
                        "No active step grant authorizes this opaque producer and type"));
        if (!accumulator.grantIds().contains(producer.grantId())) {
            accumulator.grantIds().add(producer.grantId());
        }
        return new ResolvedOpaque(attestation, owner, producer.evidence(), Optional.empty());
    }

    private ResolvedOpaque resolveCarriedAttestation(
            RepositoryCaller caller, String account, OpaqueAttestation attestation, List<StackRef> sourceRefs) {
        var carriedFrom = attestation.getCarriedFrom();
        var source = readableSource(caller, account, carriedFrom.getSource().getAddress(),
                carriedFrom.getSource().getRevision())
                .orElseThrow(() -> new OpaqueRefusal(RejectionReason.REJECTION_REASON_SOURCE_NOT_FOUND,
                        "Opaque source revision is not readable"));
        var original = source.getValidation().getOpaqueOccurrencesList().stream()
                .filter(occurrence -> occurrence.getOccurrence().equals(carriedFrom.getOccurrence())).findFirst()
                .orElseThrow(() -> new OpaqueRefusal(RejectionReason.REJECTION_REASON_OPAQUE_UNOWNED,
                        "The opaque source revision holds no such occurrence"));
        requireGrantEvidenceIntact(original.getWriterGrant());
        if (!attestation.getTypeUrl().equals(original.getTypeUrl())) {
            throw new OpaqueRefusal(RejectionReason.REJECTION_REASON_OPAQUE_UNOWNED,
                    "Attested opaque type differs from its carried source");
        }
        if (attestation.hasOwner() && !attestation.getOwner().equals(original.getOwner())) {
            throw new OpaqueRefusal(RejectionReason.REJECTION_REASON_OPAQUE_UNOWNED,
                    "Attested opaque owner differs from its carried source");
        }
        source.getPartsList().stream()
                .filter(part -> part.getEntry().getSelector().equals(carriedFrom.getOccurrence().getPart()))
                .filter(StoredPartEntry::hasRef).findFirst()
                .ifPresent(part -> sourceRefs.add(part.getRef()));
        return new ResolvedOpaque(attestation, original.getOwner(), original.getWriterGrant(), Optional.of(original));
    }

    /** Resolves revision ownership and verifies fixed account, datasource, and connector fields. */
    static OwnershipContext ownership(
            Document document, NodeAddress address, Optional<StoredManifest> base, boolean corePut) {
        if (base.isEmpty() && (!corePut || !document.hasOwnership())) {
            throw SaveOutcomes.malformedException("Creating a document needs a CORE PUT with ownership");
        }
        var ownership = corePut ? document.getOwnership() : base.get().getOwnership();
        if (!ownership.getAccountId().equals(address.getAccountId())) {
            throw SaveOutcomes.malformedException("Document ownership names another account");
        }
        if (base.isPresent() && corePut) {
            var fixed = base.get().getOwnership();
            boolean sameConnector = ownership.hasConnectorId() == fixed.hasConnectorId()
                    && (!fixed.hasConnectorId() || ownership.getConnectorId().equals(fixed.getConnectorId()));
            if (!ownership.getAccountId().equals(fixed.getAccountId())
                    || !ownership.getDatasourceId().equals(fixed.getDatasourceId()) || !sameConnector) {
                throw SaveOutcomes.malformedException(
                        "A document's account, datasource and connector are fixed when it is created");
            }
        }
        return ownership;
    }

    static void requireOwnerMatches(SaveOwner owner, OwnershipContext ownership) {
        if (owner.hasIntake() && !owner.getIntake().getDatasourceId().equals(ownership.getDatasourceId())) {
            throw WriterAuthority.denied("The intake owner differs from the document's datasource");
        }
        if (owner.hasIntake() && owner.getIntake().hasConnectorId()
                && (!ownership.hasConnectorId() || !owner.getIntake().getConnectorId().equals(ownership.getConnectorId()))) {
            throw WriterAuthority.denied("The intake owner differs from the document's connector");
        }
    }

    /** Verifies that retained writer-grant evidence matches its digest, payload, and grant ID. */
    static void requireGrantEvidenceIntact(WriterGrantEvidence evidence) {
        if (!SaveOutcomes.sha256(evidence.getGrantSnapshot()).equals(evidence.getWriterGrantSha256())) {
            throw new AccessionException(Status.Code.DATA_LOSS, "Retained writer grant snapshot fails its digest", null);
        }
        final WriterGrant snapshot;
        try {
            snapshot = WriterGrant.parseFrom(evidence.getGrantSnapshot());
        } catch (InvalidProtocolBufferException corrupt) {
            throw new AccessionException(Status.Code.DATA_LOSS, "Retained writer grant snapshot does not decode", null, corrupt);
        }
        if (!snapshot.getGrantId().equals(evidence.getWriterGrantId())) {
            throw new AccessionException(Status.Code.DATA_LOSS, "Retained writer grant snapshot names another grant", null);
        }
    }
}
