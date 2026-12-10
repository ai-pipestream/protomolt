package ai.protomolt.proto.graph.worker;

import ai.protomolt.proto.descriptors.DescriptorFingerprints;
import ai.protomolt.proto.repo.admission.DocumentSchemaAdmission;
import ai.protomolt.proto.repo.stack.Stack;
import ai.protomolt.proto.repo.v1.Access;
import ai.protomolt.proto.repo.v1.AccessRule;
import ai.protomolt.proto.repo.v1.Document;
import ai.protomolt.proto.repo.v1.DocumentSecurity;
import ai.protomolt.proto.repo.v1.NodeAddress;
import ai.protomolt.proto.repo.v1.OwnershipContext;
import ai.protomolt.proto.repo.v1.PublicationSchemaCondition;
import ai.protomolt.proto.repo.v1.RepositorySchemaAsset;
import ai.protomolt.proto.repo.v1.SchemaCompilationOrigin;
import ai.protomolt.proto.repo.v1.SchemaCompilationProvenance;
import ai.protomolt.proto.repo.v1.SchemaCompilerEvidence;
import ai.protomolt.proto.repo.v1.SchemaToolIdentity;
import ai.protomolt.proto.repo.v1.SearchMetadata;
import ai.protomolt.proto.repo.v2.DocumentLink;
import ai.protomolt.proto.repo.v2.DocumentPart;
import ai.protomolt.proto.repo.v2.DocumentTarget;
import ai.protomolt.proto.repo.v2.ExpectedRevision;
import ai.protomolt.proto.repo.v2.IntakeOrigin;
import ai.protomolt.proto.repo.v2.LinkField;
import ai.protomolt.proto.repo.v2.LinksProto;
import ai.protomolt.proto.repo.v2.PartSelector;
import ai.protomolt.proto.repo.v2.PartWrite;
import ai.protomolt.proto.repo.v2.SaveDocumentRequest;
import ai.protomolt.proto.repo.v2.SaveOwner;
import ai.protomolt.proto.repo.v2.StackRef;
import ai.protomolt.proto.repo.v2.StaticTarget;
import ai.protomolt.proto.repo.v2.WriteAction;
import ai.protomolt.proto.types.ConceptScheme;
import com.google.protobuf.Any;
import com.google.protobuf.DescriptorProtos.DescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldDescriptorProto;
import com.google.protobuf.DescriptorProtos.FieldOptions;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.DescriptorValidationException;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.InvalidProtocolBufferException;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Shared test builders, schema admission resolver, and in-memory {@link Stack} for graph worker
 * integration tests.
 */
final class GraphWorkerTestFixtures {

    private static final String LINK_TYPE = "." + DocumentLink.getDescriptor().getFullName();
    private static final Descriptor ARTICLE_LINKS = buildArticleLinksDescriptor();
    private static final String ARTICLE_LINKS_URL =
            "type.googleapis.com/" + ARTICLE_LINKS.getFullName();

    private GraphWorkerTestFixtures() {}

    static NodeAddress address(String account, String docId) {
        return NodeAddress.newBuilder()
                .setAccountId(account)
                .setGraphId("intake:" + account)
                .setGraphAddressId("ds-1")
                .setDocId(docId)
                .build();
    }

    static Document docWithPayload(
            String account,
            String docId,
            String title,
            Any structuredPayload,
            List<DocumentLink> links) {
        Document.Builder builder = Document.newBuilder()
                .setDocId(docId)
                .setOwnership(OwnershipContext.newBuilder()
                        .setAccountId(account)
                        .setDatasourceId("ds-1")
                        .setSecurity(DocumentSecurity.newBuilder()
                                .addPermissions(AccessRule.newBuilder()
                                        .setIdentityType("service")
                                        .setIdentity("graph-admin")
                                        .setAccess(Access.ACCESS_READ))
                                .addPermissions(AccessRule.newBuilder()
                                        .setIdentityType("service")
                                        .setIdentity("graph-admin")
                                        .setAccess(Access.ACCESS_WRITE))))
                .setSearchMetadata(SearchMetadata.newBuilder().setTitle(title));
        if (structuredPayload != null) {
            builder.setStructuredData(structuredPayload);
        } else if (!links.isEmpty()) {
            builder.setStructuredData(packArticleLinks(links));
        }
        return builder.build();
    }

    static DocumentLink staticLink(NodeAddress target) {
        return DocumentLink.newBuilder()
                .setStaticTarget(StaticTarget.newBuilder().setAddress(target))
                .build();
    }

    static SaveDocumentRequest saveCreate(
            String operationId, NodeAddress address, Document doc) {
        return SaveDocumentRequest.newBuilder()
                .setOperationId(operationId)
                .setTarget(DocumentTarget.newBuilder().setAddress(address))
                .setExpected(ExpectedRevision.newBuilder().setNone(true))
                .setOwner(SaveOwner.newBuilder()
                        .setIntake(IntakeOrigin.newBuilder().setDatasourceId("ds-1")))
                .setDocument(doc)
                .addWrites(PartWrite.newBuilder()
                        .setSelector(PartSelector.newBuilder().setPart(DocumentPart.DOCUMENT_PART_CORE))
                        .setAction(WriteAction.WRITE_ACTION_PUT))
                .build();
    }

    static DocumentSchemaAdmission.Resolver schemaResolver() {
        String schemeUrl = "type.googleapis.com/" + ConceptScheme.getDescriptor().getFullName();
        String docUrl = "type.googleapis.com/" + Document.getDescriptor().getFullName();
        DocumentSchemaAdmission.Definition schemeDef = definitionFor(ConceptScheme.getDescriptor());
        DocumentSchemaAdmission.Definition articleLinksDef = definitionFor(ARTICLE_LINKS);
        DocumentSchemaAdmission.Definition docDef = definitionFor(Document.getDescriptor());
        return sel -> {
            if (schemeUrl.equals(sel.typeUrl())) {
                return schemeDef;
            }
            if (ARTICLE_LINKS_URL.equals(sel.typeUrl())) {
                return articleLinksDef;
            }
            if (docUrl.equals(sel.typeUrl())) {
                return docDef;
            }
            return null;
        };
    }

    private static DocumentSchemaAdmission.Definition definitionFor(Descriptor descriptor) {
        var closure = DescriptorFingerprints.closure(descriptor);
        var bytes = closure.toByteString();
        String typeUrl = "type.googleapis.com/" + descriptor.getFullName();
        return new DocumentSchemaAdmission.Definition(
                RepositorySchemaAsset.newBuilder()
                        .setTypeUrl(typeUrl)
                        .setArtifactSha256(sha256(bytes.toByteArray()))
                        .setSchema(PublicationSchemaCondition.newBuilder()
                                .setTypeName(descriptor.getFullName())
                                .setDescriptorFingerprint(DescriptorFingerprints.fingerprint(closure)))
                        .setCompilation(SchemaCompilationProvenance.newBuilder()
                                .setOrigin(SchemaCompilationOrigin.SCHEMA_COMPILATION_ORIGIN_IMPORTED_DESCRIPTOR)
                                .setEvidence(SchemaCompilerEvidence.SCHEMA_COMPILER_EVIDENCE_UNKNOWN)
                                .setUnknownCompilerReason("test schema")
                                .setAdmissionRuntime(SchemaToolIdentity.newBuilder()
                                        .setName("protobuf-java")
                                        .setVersion("test")))
                        .build(),
                bytes,
                Optional.empty());
    }

    private static Any packArticleLinks(List<DocumentLink> links) {
        DynamicMessage.Builder msg = DynamicMessage.newBuilder(ARTICLE_LINKS);
        var citesField = ARTICLE_LINKS.findFieldByName("references");
        for (DocumentLink link : links) {
            try {
                msg.addRepeatedField(
                        citesField,
                        DynamicMessage.parseFrom(DocumentLink.getDescriptor(), link.toByteString()));
            } catch (InvalidProtocolBufferException e) {
                throw new IllegalStateException(e);
            }
        }
        return Any.newBuilder()
                .setTypeUrl(ARTICLE_LINKS_URL)
                .setValue(msg.build().toByteString())
                .build();
    }

    private static Descriptor buildArticleLinksDescriptor() {
        FileDescriptorProto file = FileDescriptorProto.newBuilder()
                .setName("graph_worker_test_links.proto")
                .setPackage("test.graphworker.v1")
                .setSyntax("proto3")
                .addDependency(LinksProto.getDescriptor().getName())
                .addMessageType(DescriptorProto.newBuilder()
                        .setName("ArticleLinks")
                        .addField(FieldDescriptorProto.newBuilder()
                                .setName("references")
                                .setNumber(1)
                                .setType(FieldDescriptorProto.Type.TYPE_MESSAGE)
                                .setTypeName(LINK_TYPE)
                                .setLabel(FieldDescriptorProto.Label.LABEL_REPEATED)
                                .setOptions(FieldOptions.newBuilder()
                                        .setExtension(
                                                LinksProto.link,
                                                LinkField.newBuilder().setRelation("references").build()))))
                .build();
        try {
            return FileDescriptor.buildFrom(file, new FileDescriptor[] {LinksProto.getDescriptor()})
                    .findMessageTypeByName("ArticleLinks");
        } catch (DescriptorValidationException e) {
            throw new IllegalStateException(e);
        }
    }

    static String sha256(byte[] data) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(data));
        } catch (Exception e) {
            throw new AssertionError(e);
        }
    }

    static final class MemoryStack implements Stack {
        private final String stackId;
        private final Map<String, byte[]> blobs = new ConcurrentHashMap<>();
        private final AtomicInteger seq = new AtomicInteger();

        MemoryStack(String stackId) {
            this.stackId = stackId;
        }

        @Override
        public String stackId() {
            return stackId;
        }

        @Override
        public StackRef put(InputStream body, long length) throws IOException {
            byte[] bytes = body.readAllBytes();
            if (bytes.length != length) {
                throw new IOException("Expected " + length + " bytes, got " + bytes.length);
            }
            return put(bytes);
        }

        @Override
        public StackRef put(byte[] body) {
            byte[] copy = body.clone();
            String key = "obj-" + seq.incrementAndGet();
            blobs.put(key, copy);
            return StackRef.newBuilder()
                    .setStackId(stackId)
                    .setKey(key)
                    .setLength(copy.length)
                    .setSha256(sha256(copy))
                    .build();
        }

        @Override
        public InputStream open(StackRef ref) throws IOException {
            byte[] data = blobs.get(ref.getKey());
            if (data == null) {
                throw new IOException("Missing stack object: " + ref.getKey());
            }
            return new ByteArrayInputStream(data);
        }

        @Override
        public InputStream openRange(StackRef ref, long offset, long length) throws IOException {
            byte[] data = blobs.get(ref.getKey());
            if (data == null) {
                throw new IOException("Missing stack object: " + ref.getKey());
            }
            return new ByteArrayInputStream(data, (int) offset, (int) length);
        }

        @Override
        public long head(StackRef ref) throws IOException {
            byte[] data = blobs.get(ref.getKey());
            if (data == null) {
                throw new IOException("Missing stack object: " + ref.getKey());
            }
            return data.length;
        }

        @Override
        public void delete(StackRef ref) {
            blobs.remove(ref.getKey());
        }
    }
}
