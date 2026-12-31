package ai.protomolt.proto.registry.service;

import ai.protomolt.proto.actions.ActionContext;
import ai.protomolt.proto.actions.ActionException;
import ai.protomolt.proto.actions.CatalogContract;
import ai.protomolt.proto.actions.ProtoAction;
import ai.protomolt.proto.actions.Scopes;
import ai.protomolt.proto.registry.DocumentationScore;
import ai.protomolt.proto.registry.RegistrationSupport;
import ai.protomolt.proto.registry.RegistryStoreException;
import ai.protomolt.proto.registry.SchemaRegistryStore;
import ai.protomolt.proto.schema.registry.v1.DocumentationBreakdown;
import ai.protomolt.proto.schema.registry.v1.DocumentationScoreRequest;
import ai.protomolt.proto.schema.registry.v1.DocumentationScoreResponse;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Message;

import java.util.Objects;

/** Reads the evidence captured by this registry when it accepted a schema version. */
public final class DocumentationScoreAction implements ProtoAction {
    /** The action name. */
    public static final String NAME = "documentation-score";

    private final SchemaRegistryStore store;

    /** @param store the registry serving the subject and its versions */
    public DocumentationScoreAction(SchemaRegistryStore store) {
        this.store = Objects.requireNonNull(store, "store");
    }

    @Override
    public String name() {
        return NAME;
    }

    @Override
    public String requiredScope() {
        return Scopes.SCHEMA_READ;
    }

    @Override
    public String description() {
        return "Read a subject version's documentation score at registration, including "
                + "description coverage, metadata completeness and reuse by other subjects.";
    }

    @Override
    public Descriptor requestType() {
        return DocumentationScoreRequest.getDescriptor();
    }

    @Override
    public Descriptor responseType() {
        return DocumentationScoreResponse.getDescriptor();
    }

    @Override
    public Message execute(Message input, ActionContext context) throws ActionException {
        var request = CatalogContract.as(input, DocumentationScoreRequest.getDefaultInstance(), name());
        try {
            RegistrationSupport.requireSubject(request.getSubject());
        } catch (IllegalArgumentException e) {
            throw new ActionException("invalid-input", e.getMessage(), null, e);
        }
        try {
            var schema = store.version(request.getSubject(), request.getVersion())
                    .orElseThrow(() -> new ActionException("version-not-found",
                            "No such schema version in this registry"));
            var response = DocumentationScoreResponse.newBuilder()
                    .setSubject(schema.subject()).setVersion(schema.version());
            schema.documentationScore().ifPresent(score -> response.setScore(breakdown(score)));
            return response.build();
        } catch (RegistryStoreException e) {
            throw new ActionException("score-read-failed", "Could not read the schema version", null, e);
        }
    }

    private static DocumentationBreakdown breakdown(DocumentationScore score) {
        return DocumentationBreakdown.newBuilder()
                .setDocumented(score.documented()).setEligible(score.eligible())
                .setOwner(score.owner()).setLicense(score.license()).setVersionNotes(score.versionNotes())
                .setReusedBy(score.reusedBy())
                .setCoveragePoints(score.coveragePoints())
                .setMetadataPoints(score.metadataPoints())
                .setReusePoints(score.reusePoints())
                .setTotal(score.total()).build();
    }
}
