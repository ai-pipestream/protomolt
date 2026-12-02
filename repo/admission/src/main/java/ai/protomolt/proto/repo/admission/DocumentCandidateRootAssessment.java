package ai.protomolt.proto.repo.admission;

import ai.protomolt.proto.descriptors.MessageWireBudget;
import ai.protomolt.proto.repo.v1.DocumentPart;
import ai.protomolt.proto.repo.v1.DocumentPublicationSlot;
import ai.protomolt.proto.repo.v1.DocumentSchemaRootLocator;
import ai.protomolt.proto.repo.v1.RepositorySchemaOccurrenceStep;
import ai.protomolt.proto.validate.ProtoValidator;
import com.google.protobuf.Any;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Package-private root-inventory and payload-assessment engine for
 * {@link DocumentCandidateAdmission}. Inspects CORE and PARSED Any roots,
 * checks attested opaque entries, evaluates contextual payload schemas, and
 * records decoded occurrences, links, and concept tags.
 */
final class DocumentCandidateRootAssessment {
    private DocumentCandidateRootAssessment() {}

    /** Lookup identity of one attested occurrence: its part and locator steps. */
    record AttestedKey(DocumentPart part, List<RepositorySchemaOccurrenceStep> steps) {
        AttestedKey { steps = List.copyOf(steps); }
    }

    static final class CheckState {
        final String docId;
        final Descriptor type;
        final DocumentSchemaDefinitions definitions;
        final DocumentSchemaAdmission.Resolver strict;
        final DocumentSchemaAdmission.Limits limits;
        final ProtoValidator validator;
        final Instant evaluatedAt;
        final Runnable active;
        final DocumentLinks.SchemaChecks linkSchemas;
        final DocumentConcepts.SchemaChecks conceptSchemas;
        final Map<AttestedKey, DocumentCandidateAdmission.AttestedOpaque> attested;
        final List<DocumentCandidateAdmission.Occurrence> occurrences = new ArrayList<>();
        final List<DocumentCandidateAdmission.OpaqueFound> opaqueFound = new ArrayList<>();
        final List<DocumentLinks.Link> links = new ArrayList<>();
        final List<DocumentConcepts.Tag> concepts = new ArrayList<>();
        final List<DocumentCandidateAdmission.PartConcept> partConcepts = new ArrayList<>();
        long decodedRemaining;

        CheckState(
                String docId,
                Descriptor type,
                DocumentSchemaDefinitions definitions,
                DocumentSchemaAdmission.Resolver strict,
                DocumentSchemaAdmission.Limits limits,
                ProtoValidator validator,
                Instant evaluatedAt,
                Runnable active,
                DocumentLinks.SchemaChecks linkSchemas,
                DocumentConcepts.SchemaChecks conceptSchemas,
                java.util.Set<DocumentCandidateAdmission.AttestedOpaque> opaque) {
            this.docId = docId;
            this.type = type;
            this.definitions = definitions;
            this.strict = strict;
            this.limits = limits;
            this.validator = validator;
            this.evaluatedAt = evaluatedAt;
            this.active = active;
            this.linkSchemas = linkSchemas;
            this.conceptSchemas = conceptSchemas;
            this.attested = attestedMap(opaque);
            this.decodedRemaining = limits.maxDecodedBytes();
        }
    }

    private static Map<AttestedKey, DocumentCandidateAdmission.AttestedOpaque> attestedMap(
            java.util.Set<DocumentCandidateAdmission.AttestedOpaque> opaque) {
        var attested = new HashMap<AttestedKey, DocumentCandidateAdmission.AttestedOpaque>();
        for (var attestation : opaque) {
            attested.put(new AttestedKey(attestation.part(), attestation.steps()), attestation);
        }
        return attested;
    }

    static void assessPartRoots(
            List<DocumentCandidateAdmission.Fragment> fragments,
            CheckState state,
            List<DocumentCandidateAdmission.Violation> violations) throws InvalidProtocolBufferException {
        for (var fragment : fragments) {
            state.active.run();
            // Only CORE and PARSED may hold Any roots; other parts have already been confined.
            if (fragment.part() != DocumentPart.DOCUMENT_PART_CORE
                    && fragment.part() != DocumentPart.DOCUMENT_PART_PARSED) {
                continue;
            }
            var slot = DocumentPublicationSlot.newBuilder().setPart(fragment.part()).build();
            final DocumentAnyRootInventory.Result inventory;
            try {
                inventory = DocumentAnyRootInventory.inspect(
                        state.definitions.schemas.get(containerSchemaKey(state)), slot, fragment.bytes(), state.docId,
                        new DocumentAnyRootInventory.Limits(Integer.MAX_VALUE, state.limits.maxWireValues(),
                                state.limits.maxWireDepth(), state.limits.maxRoots(), state.limits.maxParserEntries()),
                        state.active);
            } catch (DocumentAnyRootInventory.LimitExceeded | MessageWireBudget.LimitExceededException budget) {
                throw new DocumentCandidateAdmission.BudgetExhausted(
                        fragment.part() + " roots: " + budget.getMessage(), budget);
            } catch (IllegalArgumentException refused) {
                throw new DocumentCandidateAdmission.ContentRefused(
                        fragment.part() + " roots: " + refused.getMessage(), refused);
            }
            for (var root : inventory.roots()) {
                assessSingleRoot(fragment, inventory, root, state, violations);
            }
        }
    }

    private static DocumentPayloadCheck.SchemaKey containerSchemaKey(CheckState state) {
        for (var entry : state.definitions.schemas.entrySet()) {
            if (entry.getValue().type().equals(state.type)) {
                return entry.getKey();
            }
        }
        throw new IllegalStateException("container schema missing from definitions");
    }

    private static void assessSingleRoot(
            DocumentCandidateAdmission.Fragment fragment,
            DocumentAnyRootInventory.Result inventory,
            DocumentAnyRootInventory.Root root,
            CheckState state,
            List<DocumentCandidateAdmission.Violation> violations) throws InvalidProtocolBufferException {
        state.active.run();
        if (state.decodedRemaining < 1) {
            throw new DocumentCandidateAdmission.BudgetExhausted("candidate decoded payload budget exhausted", null);
        }
        var locator = DocumentSchemaRootProjection.project(inventory, root, state.active);
        var envelope = root.envelope();
        var rootAttested = state.attested.get(new AttestedKey(fragment.part(), locator.getAccessList()));
        if (rootAttested != null) {
            if (!rootAttested.typeUrl().equals(envelope.getTypeUrl())) {
                throw new DocumentCandidateAdmission.OpaqueMismatch("Attested opaque type at " + fragment.part()
                        + " is " + rootAttested.typeUrl() + " but the envelope is " + envelope.getTypeUrl());
            }
            state.opaqueFound.add(new DocumentCandidateAdmission.OpaqueFound(
                    fragment.part(), locator.getAccessList(), envelope.getTypeUrl(),
                    DocumentSchemaOccurrences.sha256(envelope.getValue(), state.active), envelope.getValue().size()));
            return;
        }
        var selected = select(state.definitions, state.strict, new DocumentSchemaAdmission.Selection(
                0, locator, envelope.getTypeUrl(), List.of(),
                DocumentSchemaOccurrences.sha256(envelope.getValue(), state.active), envelope.getValue().size()));
        var assessment = assessRootPayload(selected, envelope, locator, fragment.part(), state);
        List<DocumentSchemaOccurrences.Occurrence> found;
        if (assessment instanceof DocumentPayloadAssessment.Accepted accepted) {
            found = recordAcceptedRoot(fragment, root, locator, envelope, accepted, state);
        } else {
            var invalid = (DocumentPayloadAssessment.Invalid) assessment;
            found = invalid.occurrences();
            state.decodedRemaining -= invalid.decodedBytes();
            var failure = invalid.failure();
            violations.add(new DocumentCandidateAdmission.Violation(
                    fragment.part(),
                    DocumentCandidateSupport.failurePath(state.type, root.access(), failure, state.definitions.schemas),
                    failure.ruleId(),
                    "payload rule failed at " + failure.rulePath()));
        }
        recordOccurrences(fragment.part(), locator, found, state);
    }

    private static DocumentPayloadAssessment assessRootPayload(
            DocumentSchemaAssetBinding selected,
            Any envelope,
            DocumentSchemaRootLocator locator,
            DocumentPart part,
            CheckState state) {
        try {
            return DocumentPayloadCheck.assessContextualAssets(
                    selected, envelope, envelope.getTypeUrl(), state.validator,
                    new DocumentPayloadCheck.Limits((int) state.decodedRemaining, state.limits.maxWireValues(),
                            state.limits.maxWireDepth(), 4096, 65536),
                    state.active,
                    nested -> select(state.definitions, state.strict, new DocumentSchemaAdmission.Selection(
                            0, locator, nested.typeUrl(),
                            DocumentSchemaOccurrenceProjection.projectSteps(
                                    nested.prefix(), state.definitions.schemas, state.active),
                            nested.valueSha256(), nested.valueSizeBytes())),
                    DocumentSchemaOccurrences.Limits.DEFAULT, state.evaluatedAt,
                    nested -> {
                        var steps = new ArrayList<>(locator.getAccessList());
                        steps.addAll(DocumentSchemaOccurrenceProjection.projectSteps(
                                nested.prefix(), state.definitions.schemas, state.active));
                        var claim = state.attested.get(new AttestedKey(part, steps));
                        if (claim == null) return false;
                        if (!claim.typeUrl().equals(nested.typeUrl())) {
                            throw new DocumentCandidateAdmission.OpaqueMismatch("Attested opaque type at " + part
                                    + " is " + claim.typeUrl() + " but the envelope is " + nested.typeUrl());
                        }
                        return true;
                    });
        } catch (MessageWireBudget.LimitExceededException budget) {
            throw new DocumentCandidateAdmission.BudgetExhausted(
                    "payload at " + envelope.getTypeUrl() + ": " + budget.getMessage(), budget);
        } catch (DocumentPayloadCheck.ByteBudgetExceeded budget) {
            throw new DocumentCandidateAdmission.BudgetExhausted(
                    "candidate decoded payload budget exhausted", budget);
        } catch (InvalidProtocolBufferException invalid) {
            throw new DocumentCandidateAdmission.InvalidPayload(
                    "Any value does not decode as " + envelope.getTypeUrl(), invalid);
        } catch (IllegalArgumentException refused) {
            throw new DocumentCandidateAdmission.ContentRefused(
                    "payload at " + envelope.getTypeUrl() + ": " + refused.getMessage(), refused);
        }
    }

    private static List<DocumentSchemaOccurrences.Occurrence> recordAcceptedRoot(
            DocumentCandidateAdmission.Fragment fragment,
            DocumentAnyRootInventory.Root root,
            DocumentSchemaRootLocator locator,
            Any envelope,
            DocumentPayloadAssessment.Accepted accepted,
            CheckState state) throws InvalidProtocolBufferException {
        var payload = accepted.checked().payload();
        var found = payload.occurrences();
        var decoded = payload.decoded();
        DocumentCandidateSupport.requireLinks(state.linkSchemas, decoded.getDescriptorForType(), envelope.getTypeUrl());
        var nestedPayloads = DocumentCandidateSupport.nestedPayloads(payload, state.definitions, state.active);
        String rootPath = DocumentCandidateSupport.rootPath(state.type, root.access());
        var rootOccurrence = DocumentCandidateSupport.rootOccurrence(found);
        extractRootLinks(fragment.part(), envelope.getTypeUrl(), decoded, rootPath, rootOccurrence, nestedPayloads, state);
        extractRootTags(fragment, envelope.getTypeUrl(), decoded, rootPath, rootOccurrence, nestedPayloads, state);
        state.decodedRemaining -= payload.decodedBytes();
        for (var terminal : payload.opaqueTerminals()) {
            var steps = new ArrayList<>(locator.getAccessList());
            steps.addAll(DocumentSchemaOccurrenceProjection.projectSteps(
                    terminal.prefix(), state.definitions.schemas, state.active));
            state.opaqueFound.add(new DocumentCandidateAdmission.OpaqueFound(
                    fragment.part(), steps, terminal.typeUrl(),
                    terminal.valueSha256(), terminal.valueSizeBytes()));
        }
        return found;
    }

    private static void extractRootLinks(
            DocumentPart part,
            String typeUrl,
            DynamicMessage decoded,
            String rootPath,
            List<DocumentSchemaOccurrences.Step> rootOccurrence,
            DocumentLinks.Unpacker nestedPayloads,
            CheckState state) throws InvalidProtocolBufferException {
        final List<DocumentLinks.Link> rootLinks;
        try {
            rootLinks = DocumentLinks.extract(decoded, rootPath, rootOccurrence, nestedPayloads, state.linkSchemas);
        } catch (DocumentLinks.SchemaRefused refused) {
            throw new DocumentCandidateAdmission.ContentRefused(
                    "link schema of " + typeUrl + ": " + refused.getMessage(), refused);
        }
        if (!rootLinks.isEmpty() && part != DocumentPart.DOCUMENT_PART_CORE) {
            throw new DocumentCandidateAdmission.ContentRefused(part + " payload " + typeUrl + " holds link "
                    + rootLinks.getFirst().fieldPath() + "; links belong in CORE", null);
        }
        state.links.addAll(rootLinks);
    }

    private static void extractRootTags(
            DocumentCandidateAdmission.Fragment fragment,
            String typeUrl,
            DynamicMessage decoded,
            String rootPath,
            List<DocumentSchemaOccurrences.Step> rootOccurrence,
            DocumentLinks.Unpacker nestedPayloads,
            CheckState state) {
        final List<DocumentConcepts.Tag> rootTags;
        try {
            rootTags = DocumentConcepts.extract(
                    decoded, rootPath, rootOccurrence, nestedPayloads, state.conceptSchemas);
        } catch (DocumentConcepts.TagRefused refused) {
            throw new DocumentCandidateAdmission.ContentRefused(
                    "concept tags of " + typeUrl + ": " + refused.getMessage(), refused);
        }
        if (fragment.part() == DocumentPart.DOCUMENT_PART_CORE) {
            state.concepts.addAll(rootTags);
        }
        rootTags.forEach(tag -> state.partConcepts.add(
                new DocumentCandidateAdmission.PartConcept(fragment.part(), fragment.key(), tag)));
    }

    private static void recordOccurrences(
            DocumentPart part,
            DocumentSchemaRootLocator locator,
            List<DocumentSchemaOccurrences.Occurrence> found,
            CheckState state) {
        for (var occurrence : found) {
            state.active.run();
            var steps = new ArrayList<>(locator.getAccessList());
            steps.addAll(DocumentSchemaOccurrenceProjection.projectSteps(
                    occurrence.path(), state.definitions.schemas, state.active));
            var last = occurrence.path().getLast();
            if (!(last instanceof DocumentSchemaOccurrences.Boundary boundary)) {
                throw new IllegalStateException("occurrence path does not end at an Any boundary");
            }
            var reference = state.definitions.references.get(
                    new DocumentPayloadCheck.SchemaKey(boundary.typeUrl(), boundary.artifactSha256()));
            if (reference == null) {
                throw new IllegalStateException("occurrence schema was not selected");
            }
            state.occurrences.add(new DocumentCandidateAdmission.Occurrence(
                    part, steps, reference.toProto(), boundary.valueSha256(), boundary.valueSizeBytes()));
        }
    }

    /** A resolver's answer is host state: a bad one is a host failure, not a content refusal. */
    private static DocumentSchemaAssetBinding select(
            DocumentSchemaDefinitions definitions,
            DocumentSchemaAdmission.Resolver resolver,
            DocumentSchemaAdmission.Selection selection) {
        try {
            return definitions.select(resolver, selection);
        } catch (DocumentRetainedSchemaAssets.LimitExceeded
                 | ai.protomolt.proto.descriptors.ClosedDescriptorSet.LimitExceededException budget) {
            throw new DocumentCandidateAdmission.BudgetExhausted(
                    "schema resolution for " + selection.typeUrl() + ": " + budget.getMessage(), budget);
        } catch (IllegalArgumentException host) {
            throw new DocumentCandidateAdmission.HostFailure(
                    "schema resolution for " + selection.typeUrl() + ": " + host.getMessage(), host);
        }
    }
}
